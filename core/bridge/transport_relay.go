package bridge

import (
	"context"
	"errors"
	"io"
	"net"
	"strings"
	"sync"
	"time"

	"tailscale.com/types/logger"
)

// RelayMapping binds one local loopback port to a peer's TCP port. Target is a
// registry alias or an exact registered tc address, never a DNS name. The relay
// forwards raw bytes, so the remote port may serve any protocol.
type RelayMapping struct {
	Listen string
	Target string
	Port   uint16
}

type RelayConfig struct {
	Peers          map[string]string
	Mappings       []RelayMapping
	MaxConnections int
	DialTimeout    time.Duration
	IdleTimeout    time.Duration
	Logf           logger.Logf
}

// PortRelay forwards local loopback TCP ports to remote node ports through a
// TCPDialer. The caller owns the dialer and closes it after Close.
type PortRelay struct {
	cfg       RelayConfig
	nodes     map[string]string
	mappings  []RelayMapping
	listeners []net.Listener
	dialer    TCPDialer
	ctx       context.Context
	cancel    context.CancelFunc
	errors    chan error
	mu        sync.Mutex
	closed    bool
	started   bool
	active    int
	conns     map[*idleConn]struct{}
	workers   sync.WaitGroup
}

func NewPortRelay(cfg RelayConfig, dialer TCPDialer) (*PortRelay, error) {
	if dialer == nil || len(cfg.Peers) == 0 || len(cfg.Mappings) == 0 {
		return nil, errors.New("relay requires a dialer, peers and mappings")
	}
	if cfg.MaxConnections == 0 {
		cfg.MaxConnections = 64
	}
	if cfg.DialTimeout == 0 {
		cfg.DialTimeout = 10 * time.Second
	}
	if cfg.IdleTimeout == 0 {
		cfg.IdleTimeout = 60 * time.Second
	}
	if cfg.MaxConnections < 1 || cfg.DialTimeout < 0 || cfg.IdleTimeout < 0 {
		return nil, errors.New("invalid relay limits")
	}
	if cfg.Logf == nil {
		cfg.Logf = logger.Discard
	}
	peerCopy := make(map[string]string, len(cfg.Peers))
	for alias, raw := range cfg.Peers {
		peerCopy[alias] = raw
	}
	cfg.Peers = peerCopy
	cfg.Mappings = append([]RelayMapping(nil), cfg.Mappings...)
	r := &PortRelay{
		cfg:    cfg,
		dialer: dialer,
		conns:  make(map[*idleConn]struct{}),
		errors: make(chan error, len(cfg.Mappings)),
	}
	nodes, err := newPeerRegistry(cfg.Peers)
	if err != nil {
		return nil, err
	}
	r.nodes = nodes
	listens := make(map[string]bool)
	for _, mapping := range cfg.Mappings {
		addr, err := loopbackListenAddress(mapping.Listen)
		if err != nil {
			return nil, err
		}
		if listens[addr] {
			return nil, errors.New("duplicate relay listen address")
		}
		listens[addr] = true
		raw, ok := r.nodes[mapping.Target]
		if !ok {
			return nil, errors.New("relay target is not registered")
		}
		if mapping.Port == 0 {
			return nil, errors.New("invalid relay port")
		}
		r.mappings = append(r.mappings, RelayMapping{Listen: addr, Target: raw, Port: mapping.Port})
	}
	r.ctx, r.cancel = context.WithCancel(context.Background())
	return r, nil
}

// Listen binds every mapping before accepting any traffic, so a port conflict
// fails startup instead of leaving a partially configured relay running. It
// holds the relay lock while binding, so Close can never interleave and leak a
// listener.
func (r *PortRelay) Listen() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return errors.New("relay closed")
	}
	if r.started {
		return errors.New("relay already listening")
	}
	for _, mapping := range r.mappings {
		ln, err := net.Listen("tcp", mapping.Listen)
		if err != nil {
			for _, opened := range r.listeners {
				_ = opened.Close()
			}
			r.listeners = nil
			return err
		}
		r.listeners = append(r.listeners, ln)
	}
	r.started = true
	for i, ln := range r.listeners {
		r.workers.Add(1)
		go r.accept(ln, r.mappings[i])
	}
	return nil
}

func (r *PortRelay) accept(ln net.Listener, mapping RelayMapping) {
	defer r.workers.Done()
	for {
		conn, err := ln.Accept()
		if err != nil {
			r.mu.Lock()
			closed := r.closed
			r.mu.Unlock()
			if !closed {
				select {
				case r.errors <- errors.New("relay listener stopped"):
				default:
				}
			}
			return
		}
		r.mu.Lock()
		if r.closed || r.active >= r.cfg.MaxConnections {
			r.mu.Unlock()
			_ = conn.Close()
			continue
		}
		r.active++
		r.workers.Add(1)
		local := r.trackLocked(conn)
		r.mu.Unlock()
		go r.serve(local, mapping)
	}
}

func (r *PortRelay) serve(local *idleConn, mapping RelayMapping) {
	defer func() {
		_ = local.Close()
		r.mu.Lock()
		r.active--
		r.mu.Unlock()
		r.workers.Done()
	}()
	ctx, cancel := context.WithTimeout(r.ctx, r.cfg.DialTimeout)
	up, err := r.dialer.DialTCP(ctx, TransportTarget{Node: mapping.Target, Port: mapping.Port})
	cancel()
	if err != nil {
		// The local listener and remote port identify the mapping; the peer's
		// capability address must never reach a log.
		r.cfg.Logf("mesh: TCP relay %s -> port %d dial failed: %v", mapping.Listen, mapping.Port, err)
		return
	}
	remote, err := r.track(up)
	if err != nil {
		return
	}
	defer remote.Close()
	done := make(chan error, 2)
	copyStream := func(dst net.Conn, src io.Reader) {
		_, err := io.Copy(dst, src)
		if half, ok := dst.(interface{ CloseWrite() error }); ok {
			_ = half.CloseWrite()
		} else {
			_ = dst.Close()
		}
		done <- err
	}
	go copyStream(remote, local)
	go copyStream(local, remote)
	if err := <-done; err != nil {
		_ = remote.Close()
		_ = local.Close()
	}
	<-done
}

func (r *PortRelay) track(conn net.Conn) (*idleConn, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		_ = conn.Close()
		return nil, errors.New("relay closed")
	}
	return r.trackLocked(conn), nil
}

func (r *PortRelay) trackLocked(conn net.Conn) *idleConn {
	c := &idleConn{Conn: conn, idle: r.cfg.IdleTimeout}
	c.remove = func() { r.mu.Lock(); delete(r.conns, c); r.mu.Unlock() }
	r.conns[c] = struct{}{}
	return c
}

// Close stops admission, cancels in-flight dials, closes tracked sockets and
// waits for owned workers within ctx.
func (r *PortRelay) Close(ctx context.Context) error {
	r.mu.Lock()
	r.closed = true
	r.cancel()
	listeners := append([]net.Listener(nil), r.listeners...)
	conns := make([]*idleConn, 0, len(r.conns))
	for c := range r.conns {
		conns = append(conns, c)
	}
	r.mu.Unlock()
	for _, ln := range listeners {
		_ = ln.Close()
	}
	for _, c := range conns {
		_ = c.Close()
	}
	done := make(chan struct{})
	go func() { r.workers.Wait(); close(done) }()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// parseRelayMappings reads "loopback:port=alias:remote-port" entries. Targets
// are resolved against the private peer registry, never through DNS.
func parseRelayMappings(spec string) ([]RelayMapping, error) {
	var mappings []RelayMapping
	for _, entry := range strings.Split(spec, ",") {
		listen, target, ok := strings.Cut(strings.TrimSpace(entry), "=")
		if !ok {
			return nil, errors.New("invalid relay mapping")
		}
		addr, err := loopbackListenAddress(strings.TrimSpace(listen))
		if err != nil {
			return nil, err
		}
		node, port, err := net.SplitHostPort(strings.TrimSpace(target))
		if err != nil || node == "" {
			return nil, errors.New("invalid relay mapping")
		}
		ports, err := parseGatewayPorts(port)
		if err != nil || len(ports) != 1 {
			return nil, errors.New("invalid relay port")
		}
		mappings = append(mappings, RelayMapping{Listen: addr, Target: node, Port: ports[0]})
	}
	if len(mappings) == 0 {
		return nil, errors.New("invalid relay mapping")
	}
	return mappings, nil
}
