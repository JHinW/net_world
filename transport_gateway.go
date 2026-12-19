package main

import (
	"bytes"
	"context"
	"crypto/subtle"
	"errors"
	"io"
	"net"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/tailscale/tailcat"
)

// GatewayConfig is independent of the legacy JSONL control and inbound exposure.
// Peers maps exact, case-sensitive aliases to capability addresses. Raw addresses
// are accepted only if they occur in this registry; there is no DNS fallback.
type GatewayConfig struct {
	Peers                 map[string]string
	Ports                 []uint16
	Token                 string
	MaxConnections        int
	DialTimeout           time.Duration
	ResponseHeaderTimeout time.Duration
	IdleTimeout           time.Duration
}

type gatewayTargetKey struct{}
type gatewayRequestKey struct{}

// TransportGateway exposes HTTP absolute-form requests and CONNECT on a single
// loopback listener. The caller owns the TCPDialer and closes it after Close.
type TransportGateway struct {
	cfg       GatewayConfig
	nodes     map[string]string
	ports     map[uint16]bool
	dialer    TCPDialer
	transport *http.Transport
	ctx       context.Context
	cancel    context.CancelFunc
	mu        sync.Mutex
	closed    bool
	active    int
	conns     map[*gatewayConn]struct{}
	responses map[*gatewayResponseState]struct{}
	workers   sync.WaitGroup
}

func NewTransportGateway(cfg GatewayConfig, dialer TCPDialer) (*TransportGateway, error) {
	if dialer == nil || len(cfg.Token) < 32 || len(cfg.Peers) == 0 || len(cfg.Ports) == 0 {
		return nil, errors.New("gateway requires a dialer, a separate token, peers and ports")
	}
	if cfg.MaxConnections == 0 {
		cfg.MaxConnections = 64
	}
	if cfg.DialTimeout == 0 {
		cfg.DialTimeout = 10 * time.Second
	}
	if cfg.ResponseHeaderTimeout == 0 {
		cfg.ResponseHeaderTimeout = 15 * time.Second
	}
	if cfg.IdleTimeout == 0 {
		cfg.IdleTimeout = 60 * time.Second
	}
	if cfg.MaxConnections < 1 || cfg.DialTimeout < 0 || cfg.ResponseHeaderTimeout < 0 || cfg.IdleTimeout < 0 {
		return nil, errors.New("invalid gateway limits")
	}
	peerCopy := make(map[string]string, len(cfg.Peers))
	for alias, raw := range cfg.Peers {
		peerCopy[alias] = raw
	}
	cfg.Peers = peerCopy
	cfg.Ports = append([]uint16(nil), cfg.Ports...)
	g := &TransportGateway{cfg: cfg, nodes: make(map[string]string), ports: make(map[uint16]bool), dialer: dialer, conns: make(map[*gatewayConn]struct{}), responses: make(map[*gatewayResponseState]struct{})}
	for alias, raw := range cfg.Peers {
		if alias == "" || strings.ContainsAny(alias, ":/@?#\\ \t\r\n") || strings.TrimSpace(raw) != raw {
			return nil, errors.New("invalid gateway peer registry")
		}
		if _, err := tailcat.ParseAddr(tailcat.Addr(raw)); err != nil {
			return nil, errors.New("invalid gateway peer address")
		}
		if old, ok := g.nodes[alias]; ok && old != raw {
			return nil, errors.New("ambiguous gateway peer")
		}
		g.nodes[alias] = raw
		if old, ok := g.nodes[raw]; ok && old != raw {
			return nil, errors.New("ambiguous gateway peer")
		}
		g.nodes[raw] = raw
	}
	for _, p := range cfg.Ports {
		if p == 0 {
			return nil, errors.New("invalid gateway port")
		}
		g.ports[p] = true
	}
	g.ctx, g.cancel = context.WithCancel(context.Background())
	g.transport = &http.Transport{
		// No environment proxy, DNS, redirects, decompression, or pooled-socket
		// retries. A failed POST is never replayed at this transport boundary.
		Proxy: nil, DisableKeepAlives: true, DisableCompression: true,
		ForceAttemptHTTP2: false, ResponseHeaderTimeout: cfg.ResponseHeaderTimeout,
		MaxResponseHeaderBytes: 64 << 10,
		DialContext: func(ctx context.Context, network, _ string) (net.Conn, error) {
			target, ok := ctx.Value(gatewayTargetKey{}).(TransportTarget)
			if !ok || network != "tcp" {
				return nil, errors.New("invalid gateway dial")
			}
			requestCtx, ok := ctx.Value(gatewayRequestKey{}).(context.Context)
			if !ok {
				return nil, errors.New("invalid gateway context")
			}
			return g.dial(requestCtx, target)
		},
	}
	return g, nil
}

func (g *TransportGateway) authorize(r *http.Request) bool {
	values := r.Header.Values("Proxy-Authorization")
	return len(values) == 1 && subtle.ConstantTimeCompare([]byte(values[0]), []byte("Bearer "+g.cfg.Token)) == 1
}

func (g *TransportGateway) target(authority string) (TransportTarget, string, int) {
	if strings.ContainsAny(authority, "/@?#\\ \t\r\n") {
		return TransportTarget{}, "", http.StatusBadRequest
	}
	node, port, err := net.SplitHostPort(authority)
	if err != nil || node == "" || port == "" {
		return TransportTarget{}, "", http.StatusBadRequest
	}
	for _, c := range port {
		if c < '0' || c > '9' {
			return TransportTarget{}, "", http.StatusBadRequest
		}
	}
	n, err := strconv.ParseUint(port, 10, 16)
	if err != nil || n == 0 {
		return TransportTarget{}, "", http.StatusBadRequest
	}
	raw, ok := g.nodes[node]
	if !ok || !g.ports[uint16(n)] {
		return TransportTarget{}, "", http.StatusForbidden
	}
	outHost := node
	if node == raw {
		// A raw capability request gets a stable alias for the upstream virtual
		// host when one is configured; an explicitly requested alias is preserved.
		for alias, registeredRaw := range g.cfg.Peers {
			if registeredRaw == raw && alias != raw && (outHost == raw || alias < outHost) {
				outHost = alias
			}
		}
	}
	return TransportTarget{Node: raw, Port: uint16(n)}, outHost, 0
}

func (g *TransportGateway) reject(w http.ResponseWriter, r *http.Request, status int, message string) {
	if r.Body != nil && r.Body != http.NoBody {
		// Do not spend the response on draining a stalled upload. Closing also
		// guarantees the finite read deadline cannot retain this connection.
		w.Header().Set("Connection", "close")
	}
	http.Error(w, message, status)
}

func (g *TransportGateway) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Body != nil && r.Body != http.NoBody {
		// Bound unread/incomplete uploads even if an error response is returned
		// before forwardHTTP has a chance to install its streaming reader.
		_ = http.NewResponseController(w).SetReadDeadline(time.Now().Add(g.cfg.IdleTimeout))
	}
	if !g.authorize(r) {
		w.Header().Set("Proxy-Authenticate", "Bearer")
		g.reject(w, r, http.StatusProxyAuthRequired, "gateway authentication required")
		return
	}
	if r.Header.Get("Upgrade") != "" {
		g.reject(w, r, http.StatusBadRequest, "use CONNECT for upgraded protocols")
		return
	}
	var authority string
	var target TransportTarget
	var outHost string
	var status int
	if r.Method == http.MethodConnect {
		authority = r.Host
		if strings.Contains(r.RequestURI, "#") || r.URL.User != nil || r.URL.RawQuery != "" || (r.URL.Path != "" && r.URL.Path != authority) {
			g.reject(w, r, http.StatusBadRequest, "invalid CONNECT target")
			return
		}
		target, _, status = g.target(authority)
	} else {
		if strings.Contains(r.RequestURI, "#") || r.URL.Scheme != "http" || r.URL.Host == "" || r.URL.User != nil || r.URL.Opaque != "" || r.URL.Fragment != "" {
			g.reject(w, r, http.StatusBadRequest, "absolute HTTP URL required; use CONNECT for TLS")
			return
		}
		authority = r.URL.Host
		target, outHost, status = g.target(authority)
	}
	if status != 0 {
		g.reject(w, r, status, "gateway target rejected")
		return
	}
	g.mu.Lock()
	if g.closed || g.active >= g.cfg.MaxConnections {
		g.mu.Unlock()
		g.reject(w, r, http.StatusServiceUnavailable, "gateway unavailable")
		return
	}
	g.active++
	g.workers.Add(1)
	state := &gatewayResponseState{controller: http.NewResponseController(w), idle: g.cfg.IdleTimeout}
	g.responses[state] = struct{}{}
	g.mu.Unlock()
	defer func() {
		state.finish()
		g.mu.Lock()
		delete(g.responses, state)
		g.active--
		g.mu.Unlock()
		g.workers.Done()
	}()
	ctx, cancel := context.WithCancel(r.Context())
	stop := context.AfterFunc(g.ctx, cancel)
	defer stop()
	defer cancel()
	if r.Method == http.MethodConnect {
		g.connect(w, r.WithContext(ctx), target)
		return
	}
	g.forwardHTTP(w, r.WithContext(ctx), target, outHost, state)
}

type gatewayResponseState struct {
	mu         sync.Mutex
	controller *http.ResponseController
	idle       time.Duration
	closed     bool
	done       bool
}

func (s *gatewayResponseState) setWriteDeadline(deadline time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.closed && !s.done {
		_ = s.controller.SetWriteDeadline(deadline)
	}
}

func (s *gatewayResponseState) setReadDeadline(deadline time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.closed && !s.done {
		_ = s.controller.SetReadDeadline(deadline)
	}
}

func (s *gatewayResponseState) expire() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.done {
		return
	}
	s.closed = true
	_ = s.controller.SetWriteDeadline(time.Now())
	_ = s.controller.SetReadDeadline(time.Now())
}

func (s *gatewayResponseState) finish() {
	s.mu.Lock()
	s.done = true
	s.mu.Unlock()
}

func stripGatewayHeaders(h http.Header) {
	for _, v := range h.Values("Connection") {
		for _, token := range strings.Split(v, ",") {
			h.Del(strings.TrimSpace(token))
		}
	}
	for name := range h {
		lower := strings.ToLower(name)
		if strings.HasPrefix(lower, "proxy-") || strings.HasPrefix(lower, "x-forwarded-") || lower == "forwarded" {
			h.Del(name)
		}
	}
	for _, name := range []string{"Connection", "Keep-Alive", "TE", "Trailer", "Transfer-Encoding", "Upgrade"} {
		h.Del(name)
	}
}

func (g *TransportGateway) dial(ctx context.Context, target TransportTarget) (net.Conn, error) {
	dctx, cancel := context.WithTimeout(ctx, g.cfg.DialTimeout)
	defer cancel()
	conn, err := g.dialer.DialTCP(dctx, target)
	if err != nil {
		return nil, err
	}
	wrapped, err := g.track(conn)
	if err != nil {
		return nil, err
	}
	context.AfterFunc(ctx, func() { _ = wrapped.Close() })
	return wrapped, nil
}

func (g *TransportGateway) track(conn net.Conn) (*gatewayConn, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.closed {
		_ = conn.Close()
		return nil, errors.New("gateway closed")
	}
	c := &gatewayConn{Conn: conn, gateway: g, idle: g.cfg.IdleTimeout}
	g.conns[c] = struct{}{}
	return c, nil
}

func gatewayErrorStatus(err error) int {
	var nerr net.Error
	if errors.Is(err, context.DeadlineExceeded) || (errors.As(err, &nerr) && nerr.Timeout()) {
		return http.StatusGatewayTimeout
	}
	return http.StatusBadGateway
}

type gatewayInboundBody struct {
	io.ReadCloser
	state *gatewayResponseState
	idle  time.Duration
}

func (b *gatewayInboundBody) Read(p []byte) (int, error) {
	b.state.setReadDeadline(time.Now().Add(b.idle))
	n, err := b.ReadCloser.Read(p)
	if errors.Is(err, io.EOF) {
		b.state.setReadDeadline(time.Time{})
	}
	return n, err
}

func (g *TransportGateway) forwardHTTP(w http.ResponseWriter, r *http.Request, target TransportTarget, outHost string, state *gatewayResponseState) {
	ctx := context.WithValue(r.Context(), gatewayTargetKey{}, target)
	ctx = context.WithValue(ctx, gatewayRequestKey{}, r.Context())
	out := r.Clone(ctx)
	out.RequestURI = ""
	out.Header = r.Header.Clone()
	stripGatewayHeaders(out.Header)
	// Preserve an explicitly requested alias; raw capability targets are mapped
	// to a stable alias without disclosing the capability as a virtual host.
	out.Host = net.JoinHostPort(outHost, strconv.Itoa(int(target.Port)))
	out.Close = true
	out.GetBody = nil
	if r.Body != nil && r.Body != http.NoBody {
		out.Body = &gatewayInboundBody{ReadCloser: r.Body, state: state, idle: g.cfg.IdleTimeout}
	}
	resp, err := g.transport.RoundTrip(out)
	if err != nil {
		// A body read timeout can leave the server deadlines expired. Restore
		// bounded deadlines so the sanitized error response can be delivered.
		state.setWriteDeadline(time.Now().Add(g.cfg.IdleTimeout))
		state.setReadDeadline(time.Now().Add(g.cfg.IdleTimeout))
		g.reject(w, r, gatewayErrorStatus(err), "gateway upstream unavailable")
		return
	}
	defer resp.Body.Close()
	stripGatewayHeaders(resp.Header)
	for key, values := range resp.Header {
		for _, v := range values {
			w.Header().Add(key, v)
		}
	}
	state.setWriteDeadline(time.Now().Add(g.cfg.IdleTimeout))
	w.WriteHeader(resp.StatusCode)
	flusher, _ := w.(http.Flusher)
	if flusher != nil {
		flusher.Flush()
	}
	buf := make([]byte, 32<<10)
	for {
		n, readErr := resp.Body.Read(buf)
		if n > 0 {
			if r.Context().Err() != nil {
				return
			}
			state.setWriteDeadline(time.Now().Add(g.cfg.IdleTimeout))
			if _, err := w.Write(buf[:n]); err != nil {
				return
			}
			if flusher != nil {
				flusher.Flush()
			}
		}
		if readErr != nil {
			if !errors.Is(readErr, io.EOF) {
				// A truncated upstream stream must not become a clean completion
				// after response headers have already been forwarded.
				panic(http.ErrAbortHandler)
			}
			return
		}
	}
}

func (g *TransportGateway) connect(w http.ResponseWriter, r *http.Request, target TransportTarget) {
	hijacker, ok := w.(http.Hijacker)
	if !ok {
		g.reject(w, r, http.StatusNotImplemented, "CONNECT unavailable")
		return
	}
	up, err := g.dial(r.Context(), target)
	if err != nil {
		g.reject(w, r, gatewayErrorStatus(err), "gateway upstream unavailable")
		return
	}
	defer up.Close()
	raw, rw, err := hijacker.Hijack()
	if err != nil {
		return
	}
	_ = raw.SetDeadline(time.Time{})
	down, err := g.track(raw)
	if err != nil {
		return
	}
	defer down.Close()
	stop := context.AfterFunc(r.Context(), func() { _ = down.Close(); _ = up.Close() })
	defer stop()
	// Preserve bytes already consumed by net/http beyond the CONNECT headers.
	buffered := make([]byte, rw.Reader.Buffered())
	if _, err := io.ReadFull(rw.Reader, buffered); err != nil {
		return
	}
	if _, err := rw.WriteString("HTTP/1.1 200 Connection Established\r\n\r\n"); err != nil {
		return
	}
	_ = down.SetWriteDeadline(time.Now().Add(g.cfg.IdleTimeout))
	if err := rw.Flush(); err != nil {
		return
	}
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
	go copyStream(up, io.MultiReader(bytes.NewReader(buffered), down))
	go copyStream(down, up)
	if err := <-done; err != nil {
		_ = up.Close()
		_ = down.Close()
	}
	<-done
}

// Close stops admission, cancels both ordinary HTTP and hijacked tunnels, and
// waits for owned handlers. Repeated calls can finish an earlier bounded drain.
func (g *TransportGateway) Close(ctx context.Context) error {
	g.mu.Lock()
	g.closed = true
	g.cancel()
	conns := make([]*gatewayConn, 0, len(g.conns))
	for c := range g.conns {
		conns = append(conns, c)
	}
	responses := make([]*gatewayResponseState, 0, len(g.responses))
	for response := range g.responses {
		responses = append(responses, response)
	}
	g.mu.Unlock()
	g.transport.CloseIdleConnections()
	for _, response := range responses {
		response.expire()
	}
	for _, c := range conns {
		_ = c.Close()
	}
	done := make(chan struct{})
	go func() { g.workers.Wait(); close(done) }()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

type gatewayConn struct {
	net.Conn
	gateway *TransportGateway
	idle    time.Duration
	once    sync.Once
}

// Activity in either direction keeps a full-duplex tunnel alive, including
// one-way streaming protocols whose reverse direction is deliberately quiet.
func (c *gatewayConn) Read(p []byte) (int, error) {
	_ = c.Conn.SetDeadline(time.Now().Add(c.idle))
	return c.Conn.Read(p)
}
func (c *gatewayConn) Write(p []byte) (int, error) {
	_ = c.Conn.SetDeadline(time.Now().Add(c.idle))
	return c.Conn.Write(p)
}
func (c *gatewayConn) CloseWrite() error {
	if half, ok := c.Conn.(interface{ CloseWrite() error }); ok {
		return half.CloseWrite()
	}
	return c.Close()
}
func (c *gatewayConn) Close() error {
	var err error
	c.once.Do(func() { err = c.Conn.Close(); c.gateway.mu.Lock(); delete(c.gateway.conns, c); c.gateway.mu.Unlock() })
	return err
}

// parseGatewayPeers intentionally does not read legacy peer capability files or
// trust a caller-supplied registry. Configuration is a private process setting.
func parseGatewayPeers(spec string) (map[string]string, error) {
	peers := make(map[string]string)
	for _, entry := range strings.Split(spec, ",") {
		alias, raw, ok := strings.Cut(strings.TrimSpace(entry), "=")
		if !ok || alias == "" || raw == "" {
			return nil, errors.New("invalid gateway peers")
		}
		if _, exists := peers[alias]; exists {
			return nil, errors.New("duplicate gateway peer")
		}
		peers[alias] = raw
	}
	return peers, nil
}

func parseGatewayPorts(spec string) ([]uint16, error) {
	var ports []uint16
	for _, entry := range strings.Split(spec, ",") {
		entry = strings.TrimSpace(entry)
		for _, c := range entry {
			if c < '0' || c > '9' {
				return nil, errors.New("invalid gateway ports")
			}
		}
		n, err := strconv.ParseUint(entry, 10, 16)
		if err != nil || n == 0 {
			return nil, errors.New("invalid gateway ports")
		}
		ports = append(ports, uint16(n))
	}
	return ports, nil
}

func gatewayListenAddress(spec string) (string, error) {
	host, port, err := net.SplitHostPort(spec)
	if err != nil {
		return "", errors.New("gateway listen must be a literal loopback IP and port")
	}
	ip := net.ParseIP(host)
	n, err := strconv.ParseUint(port, 10, 16)
	if ip == nil || !ip.IsLoopback() || err != nil || n == 0 {
		return "", errors.New("gateway listen must be a literal loopback IP and nonzero port")
	}
	return net.JoinHostPort(host, port), nil
}
