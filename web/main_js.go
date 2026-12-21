//go:build js && wasm

// Browser-only transport. Business sessions and authentication belong to lark_bot.
package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"syscall/js"
	"time"

	"github.com/tailscale/tailcat"
	"tailscale.com/tailcfg"
	"tailscale.com/types/key"
	"tailscale.com/types/logger"
)

type browserStream struct {
	conn   net.Conn
	peer   *browserPeer
	readMu sync.Mutex
}

type browserPeer struct {
	gate      chan struct{}
	client    *tailcat.Client
	active    atomic.Int32
	closeOnce sync.Once
	// The following fields are protected by browserTransport.mu.
	pending  int
	owners   map[string]*peerOwner
	detached bool
}

// A lease identity also prevents an old dial from using a reacquired owner.
type peerOwner struct{ token byte }

type pendingDial struct {
	ctx     context.Context
	cancel  context.CancelFunc
	peer    *browserPeer
	peerKey string
	owner   string
	lease   *peerOwner
}

// Never wait for the gate or network in a synchronous JS callback.
func (p *browserPeer) closeAsync() {
	p.closeOnce.Do(func() {
		go func() {
			p.gate <- struct{}{}
			defer func() { <-p.gate }()
			if p.client != nil {
				_ = p.client.Close()
				p.client = nil
			}
		}()
	})
}

// Caller holds t.mu. Identity matters when a detached dial completes after a
// replacement peer has already been cached under the same key.
func (t *browserTransport) detachPeer(peerKey string, p *browserPeer) {
	if t.peers[peerKey] == p {
		delete(t.peers, peerKey)
	}
	p.detached = true
	p.closeAsync()
}

func (t *browserTransport) reclaimIdle(peerKey string, p *browserPeer) {
	if p.pending == 0 && p.active.Load() == 0 {
		t.detachPeer(peerKey, p)
	}
}

// Called by synchronous JS close callbacks: never wait on an in-flight dial.
func (p *browserPeer) release() {
	p.active.Add(-1)
}

type browserTransport struct {
	key       key.NodePrivate
	mu        sync.Mutex
	peers     map[string]*browserPeer
	streams   map[string]*browserStream
	pending   map[string]*pendingDial
	callbacks []js.Func
}

func main() {
	t := &browserTransport{key: key.NewNode(), peers: map[string]*browserPeer{}, streams: map[string]*browserStream{}, pending: map[string]*pendingDial{}}
	t.expose("netWorldDial", t.dial)
	t.expose("netWorldRead", t.read)
	t.expose("netWorldWrite", t.write)
	t.expose("netWorldClose", t.closeStream)
	t.expose("netWorldReleasePeer", t.releasePeer)
	t.expose("netWorldShutdown", t.shutdown)
	if ready := js.Global().Get("onNetWorldReady"); ready.Type() == js.TypeFunction {
		ready.Invoke()
	}
	select {}
}

func (t *browserTransport) expose(name string, fn func(js.Value, []js.Value) any) {
	f := js.FuncOf(fn)
	t.callbacks = append(t.callbacks, f)
	js.Global().Set(name, f)
}

func promise(f func() (any, error)) js.Value {
	var executor js.Func
	executor = js.FuncOf(func(_ js.Value, args []js.Value) any {
		resolve, reject := args[0], args[1]
		go func() {
			defer func() {
				if r := recover(); r != nil {
					reject.Invoke(js.Global().Get("Error").New(fmt.Sprintf("transport panic: %v", r)))
				}
			}()
			value, err := f()
			if err != nil {
				reject.Invoke(js.Global().Get("Error").New(err.Error()))
			} else {
				resolve.Invoke(value)
			}
		}()
		return nil
	})
	p := js.Global().Get("Promise").New(executor)
	executor.Release() // Promise invokes its executor synchronously.
	return p
}

func reject(message string) js.Value {
	return js.Global().Get("Promise").Call("reject", js.Global().Get("Error").New(message))
}

func stringOpt(v js.Value, name string) string {
	if p := v.Get(name); p.Type() == js.TypeString {
		return p.String()
	}
	return ""
}

func candidates(raw string) ([]tailcat.Addr, error) {
	var result []tailcat.Addr
	for _, part := range strings.Split(raw, ",") {
		addr := tailcat.Addr(strings.TrimSpace(part))
		if addr == "" {
			continue
		}
		ci, err := tailcat.ParseAddr(addr)
		if err != nil {
			return nil, errors.New("invalid tailcat address")
		}
		if len(ci.Region) <= 1 {
			result = append(result, addr)
			continue
		}
		for _, region := range ci.Region {
			if region != nil {
				one := tailcat.ConnInfo{ServerPublic: ci.ServerPublic, ServerDiscoPublic: ci.ServerDiscoPublic, PresharedKey: ci.PresharedKey, Region: []*tailcfg.DERPRegion{region}}
				result = append(result, one.Addr())
			}
		}
	}
	if len(result) == 0 {
		return nil, errors.New("missing tailcat address")
	}
	if len(result) > 8 {
		return nil, errors.New("too many DERP candidates")
	}
	return result, nil
}

func (p *browserPeer) connect(ctx context.Context, addrs []tailcat.Addr, mapURL string, priv key.NodePrivate, port uint16) (net.Conn, error) {
	select {
	case p.gate <- struct{}{}:
		defer func() { <-p.gate }()
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	if p.client != nil {
		warm, cancel := context.WithTimeout(ctx, 4*time.Second)
		conn, err := p.client.DialTCPPort(warm, port)
		cancel()
		if err == nil {
			p.active.Add(1)
			return conn, nil
		}
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		// Replace a stale client only when no active streams can be affected.
		if p.active.Load() > 0 {
			return nil, fmt.Errorf("dial remote port %d: %w", port, err)
		}
		_ = p.client.Close()
		p.client = nil
	}
	var last error
	for i, addr := range addrs {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		deadline, _ := ctx.Deadline()
		budget := time.Until(deadline) / time.Duration(len(addrs)-i)
		attempt, cancel := context.WithTimeout(ctx, budget)
		client := &tailcat.Client{Server: addr, Key: priv, DERPMapURL: mapURL, Logf: logger.Discard}
		for attempt.Err() == nil {
			pingCtx, pingCancel := context.WithTimeout(attempt, 3*time.Second)
			_, last = client.Ping(pingCtx)
			pingCancel()
			if last == nil {
				break
			}
		}
		if last == nil {
			conn, dialErr := client.DialTCPPort(attempt, port)
			if dialErr == nil {
				cancel()
				p.client = client
				p.active.Add(1)
				return conn, nil
			}
			last = dialErr
		}
		cancel()
		_ = client.Close()
	}
	if last == nil {
		last = errors.New("DERP handshake timed out")
	}
	return nil, fmt.Errorf("tailcat connection failed: %w", last)
}

func (t *browserTransport) dial(_ js.Value, args []js.Value) any {
	if len(args) != 1 || args[0].Type() != js.TypeObject {
		return reject("dial requires options")
	}
	opts := args[0]
	id := stringOpt(opts, "id")
	addr := stringOpt(opts, "addr")
	mapURL := stringOpt(opts, "derpMapURL")
	owner := stringOpt(opts, "owner")
	if owner == "" {
		return reject("missing transport owner")
	}
	addrs, err := candidates(addr)
	if err != nil {
		return reject(err.Error())
	}
	portValue := opts.Get("port")
	if portValue.Type() != js.TypeNumber {
		return reject("missing port")
	}
	port := portValue.Int()
	if port < 1 || port > 65535 || id == "" {
		return reject("invalid stream id or port")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	t.mu.Lock()
	if len(t.streams)+len(t.pending) >= 32 {
		t.mu.Unlock()
		cancel()
		return reject("too many open streams")
	}
	if _, ok := t.pending[id]; ok {
		t.mu.Unlock()
		cancel()
		return reject("duplicate stream id")
	}
	if _, ok := t.streams[id]; ok {
		t.mu.Unlock()
		cancel()
		return reject("duplicate stream id")
	}
	peerKey := addr + "\n" + mapURL
	peer := t.peers[peerKey]
	if peer == nil {
		if len(t.peers) >= 8 {
			t.mu.Unlock()
			cancel()
			return reject("too many peers; reconnect page")
		}
		peer = &browserPeer{gate: make(chan struct{}, 1), owners: map[string]*peerOwner{}}
		t.peers[peerKey] = peer
	}
	lease := peer.owners[owner]
	if lease == nil {
		lease = &peerOwner{}
		peer.owners[owner] = lease
	}
	call := &pendingDial{ctx: ctx, cancel: cancel, peer: peer, peerKey: peerKey, owner: owner, lease: lease}
	peer.pending++
	t.pending[id] = call
	t.mu.Unlock()
	return promise(func() (any, error) {
		defer cancel()
		conn, err := peer.connect(ctx, addrs, mapURL, t.key, uint16(port))
		if err = t.finishDial(id, call, conn, err); err != nil {
			return nil, err
		}
		return id, nil
	})
}

// The pending reservation remains until connect finishes, including after close
// or shutdown, so canceled calls still count against the 32-stream limit.
func (t *browserTransport) finishDial(id string, call *pendingDial, conn net.Conn, err error) error {
	t.mu.Lock()
	if t.pending[id] == call {
		delete(t.pending, id)
	}
	p := call.peer
	p.pending--
	if err == nil {
		if call.ctx.Err() != nil {
			err = call.ctx.Err()
		} else if p.detached || p.owners[call.owner] != call.lease {
			err = errors.New("transport owner released")
		}
	}
	if err == nil {
		t.streams[id] = &browserStream{conn: conn, peer: p}
	} else {
		if conn != nil {
			p.release()
		}
		t.reclaimIdle(call.peerKey, p)
	}
	t.mu.Unlock()
	if err != nil && conn != nil {
		_ = conn.Close()
	}
	return err
}

func (t *browserTransport) releasePeer(_ js.Value, args []js.Value) any {
	if len(args) != 3 || args[0].Type() != js.TypeString || args[1].Type() != js.TypeString || args[2].Type() != js.TypeString {
		return nil
	}
	owner := args[0].String()
	peerKey := args[1].String() + "\n" + args[2].String()
	t.mu.Lock()
	defer t.mu.Unlock()
	p := t.peers[peerKey]
	if p == nil || p.owners[owner] == nil {
		return nil
	}
	delete(p.owners, owner)
	// JS closes this owner's streams first. Also cancel outstanding calls here
	// defensively; lease identity rejects even a successful, late completion.
	for _, call := range t.pending {
		if call.peer == p && call.owner == owner {
			call.cancel()
		}
	}
	if len(p.owners) == 0 {
		t.detachPeer(peerKey, p)
	}
	return nil
}

func (t *browserTransport) stream(id string) (*browserStream, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	s := t.streams[id]
	if s == nil {
		return nil, errors.New("stream closed")
	}
	return s, nil
}

func (t *browserTransport) read(_ js.Value, args []js.Value) any {
	if len(args) != 1 || args[0].Type() != js.TypeString {
		return reject("read requires stream id")
	}
	s, err := t.stream(args[0].String())
	if err != nil {
		return reject(err.Error())
	}
	return promise(func() (any, error) {
		s.readMu.Lock()
		defer s.readMu.Unlock()
		buf := make([]byte, 64<<10)
		_ = s.conn.SetReadDeadline(time.Now().Add(90 * time.Second))
		n, err := s.conn.Read(buf)
		if n > 0 {
			u8 := js.Global().Get("Uint8Array").New(n)
			js.CopyBytesToJS(u8, buf[:n])
			return u8, nil
		}
		if errors.Is(err, io.EOF) {
			return js.Null(), nil
		}
		return nil, err
	})
}

func (t *browserTransport) write(_ js.Value, args []js.Value) any {
	if len(args) != 2 || args[0].Type() != js.TypeString || !args[1].InstanceOf(js.Global().Get("Uint8Array")) {
		return reject("write requires id and Uint8Array")
	}
	s, err := t.stream(args[0].String())
	if err != nil {
		return reject(err.Error())
	}
	if args[1].Get("byteLength").Int() > 1<<20 {
		return reject("request exceeds 1 MiB")
	}
	b := make([]byte, args[1].Get("byteLength").Int())
	js.CopyBytesToGo(b, args[1])
	return promise(func() (any, error) {
		_ = s.conn.SetWriteDeadline(time.Now().Add(15 * time.Second))
		for len(b) > 0 {
			n, err := s.conn.Write(b)
			if err != nil {
				return nil, err
			}
			if n == 0 {
				return nil, io.ErrShortWrite
			}
			b = b[n:]
		}
		return js.Undefined(), nil
	})
}

func (t *browserTransport) closeStream(_ js.Value, args []js.Value) any {
	if len(args) != 1 || args[0].Type() != js.TypeString {
		return nil
	}
	id := args[0].String()
	t.mu.Lock()
	if call := t.pending[id]; call != nil {
		call.cancel()
	}
	s := t.streams[id]
	delete(t.streams, id)
	if s != nil {
		s.peer.release()
	}
	t.mu.Unlock()
	if s != nil {
		go func() { _ = s.conn.Close() }()
	}
	return nil
}

func (t *browserTransport) shutdown(_ js.Value, _ []js.Value) any {
	t.mu.Lock()
	streams := t.streams
	t.streams = map[string]*browserStream{}
	for _, call := range t.pending {
		call.cancel()
	}
	for _, s := range streams {
		s.peer.release()
	}
	for peerKey, p := range t.peers {
		t.detachPeer(peerKey, p)
	}
	t.mu.Unlock()
	go func() {
		for _, s := range streams {
			_ = s.conn.Close()
		}
	}()
	return nil
}
