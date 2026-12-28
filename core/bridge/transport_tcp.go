package bridge

import (
	"context"
	"errors"
	"io"
	"net"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/JHinW/net_world/core/identity"

	"github.com/tailscale/tailcat"
	"tailscale.com/types/key"
	"tailscale.com/types/logger"
)

// TransportTarget identifies an already authorized, case-sensitive raw Tailcat
// address and a TCP port. It is not a URL, hostname, or peer alias.
type TransportTarget struct {
	Node string
	Port uint16
}

// TCPDialer opens streams without sending or replaying application bytes.
type TCPDialer interface {
	DialTCP(context.Context, TransportTarget) (net.Conn, error)
}

type tailcatTCPClient interface {
	DialTCPPort(context.Context, uint16) (net.Conn, error)
	Close() error
}

const (
	defaultWarmDialTimeout      = 3 * time.Second
	defaultHealFailureThreshold = 3
)

type tcpTransportPeer struct {
	candidates []tailcat.Addr
	preferred  atomic.Int32
}

type tcpTransportCandidate struct {
	// mu protects client/warm. Warm dials hold RLock (concurrent); cold startup
	// and dead-client recreation hold Lock, which drains in-flight warm dials
	// before the client pointer is swapped or closed. failures/stale/active are
	// independent atomics so recording a dial result never blocks behind readers.
	mu       sync.RWMutex
	client   tailcatTCPClient
	warm     bool
	failures atomic.Int32 // consecutive dial failures, reset on success
	stale    atomic.Bool  // client suspected dead; recreate on next cold dial
	active   atomic.Int32 // live streams from this candidate (never kill these)
}

// TailcatTCPDialer owns a bounded peer pool. Cold startup is serialized per
// candidate; once warm, port dials run concurrently so a single hung dial never
// stalls other streams to the same peer. A client that keeps failing dials with
// no live streams is treated as dead (e.g. the remote node restarted) and
// recreated on the next dial, so the pool self-heals without tearing down any
// established stream. It must be constructed with NewTailcatTCPDialer and must
// not be copied.
type TailcatTCPDialer struct {
	mu         sync.Mutex
	maxPeers   int
	peers      map[string]*tcpTransportPeer
	candidates map[tailcat.Addr]*tcpTransportCandidate
	streams    map[*tcpTransportConn]struct{}
	ctx        context.Context
	cancel     context.CancelFunc
	closed     bool
	closeDone  chan struct{}
	closeErr   error
	dials      sync.WaitGroup

	// Tests may replace these before use. Factories must not perform network
	// I/O; client startup belongs in the context-bounded DialTCPPort call.
	newClient            func(tailcat.Addr) (tailcatTCPClient, error)
	warmDialTimeout      time.Duration
	healFailureThreshold int
	vault                *identity.IdentityVault
}

var _ TCPDialer = (*TailcatTCPDialer)(nil)

// NewTailcatTCPDialer creates a gateway-owned pool, never loading a daemon's
// persisted client key. Each candidate gets a dedicated ephemeral identity.
// Non-positive maxPeers is conservatively treated as one; peers are not evicted.
func NewTailcatTCPDialer(vault *identity.IdentityVault, maxPeers int) *TailcatTCPDialer {
	if vault == nil {
		vault = identity.NewIdentityVault("")
	}
	config := *vault
	ctx, cancel := context.WithCancel(context.Background())
	d := &TailcatTCPDialer{
		maxPeers:             max(1, maxPeers),
		peers:                make(map[string]*tcpTransportPeer),
		candidates:           make(map[tailcat.Addr]*tcpTransportCandidate),
		streams:              make(map[*tcpTransportConn]struct{}),
		ctx:                  ctx,
		cancel:               cancel,
		closeDone:            make(chan struct{}),
		warmDialTimeout:      defaultWarmDialTimeout,
		healFailureThreshold: defaultHealFailureThreshold,
		vault:                &config,
	}
	d.newClient = func(addr tailcat.Addr) (tailcatTCPClient, error) {
		return d.vault.NewCandidateClient(addr, key.NewNode(), logger.Discard), nil
	}
	return d
}

func (d *TailcatTCPDialer) validateTarget(target TransportTarget) ([]tailcat.Addr, error) {
	// ParseCandidateAddrs accepts lists and trims whitespace; the transport must
	// instead preserve exactly the single raw address authorized by the frontend.
	if target.Port == 0 || len(target.Node) > 64*1024 ||
		!strings.HasPrefix(target.Node, "tc") || strings.ContainsAny(target.Node, ", \t\r\n") {
		return nil, errors.New("TCP transport invalid target")
	}
	ci, err := tailcat.ParseAddr(tailcat.Addr(target.Node))
	if err != nil || ci.ServerPublic.IsZero() || ci.ServerDiscoPublic.IsZero() ||
		(len(ci.Region) == 0 && ci.RegionID == 0) {
		return nil, errors.New("TCP transport invalid target")
	}
	candidates, err := d.vault.ParseCandidateAddrs(target.Node)
	if err != nil {
		return nil, errors.New("TCP transport invalid target")
	}
	// Duplicate embedded regions must not cause competing clients or retries.
	seen := make(map[tailcat.Addr]bool)
	unique := candidates[:0]
	for _, candidate := range candidates {
		if !seen[candidate] {
			seen[candidate] = true
			unique = append(unique, candidate)
		}
	}
	return unique, nil
}

type tcpDialResult struct {
	conn net.Conn
	err  error
}

func (d *TailcatTCPDialer) DialTCP(ctx context.Context, target TransportTarget) (net.Conn, error) {
	if ctx == nil {
		return nil, errors.New("TCP transport missing context")
	}
	if err := d.dialError(ctx, nil); err != nil {
		return nil, err
	}
	candidates, err := d.validateTarget(target)
	if err != nil {
		return nil, err
	}
	dialCtx, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(d.ctx, cancel)
	defer stop()
	defer cancel()

	d.mu.Lock()
	if d.closed {
		d.mu.Unlock()
		return nil, tcpSafeError("TCP transport closed", net.ErrClosed)
	}
	if err := ctx.Err(); err != nil {
		d.mu.Unlock()
		return nil, tcpSafeError("TCP transport dial canceled", err)
	}
	peer := d.peers[target.Node]
	if peer == nil {
		if len(d.peers) >= d.maxPeers {
			d.mu.Unlock()
			return nil, errors.New("TCP transport peer limit reached")
		}
		peer = &tcpTransportPeer{candidates: candidates}
		d.peers[target.Node] = peer
	}
	// Admission and Add are atomic with respect to Close's Wait.
	d.dials.Add(1)
	d.mu.Unlock()

	result := make(chan tcpDialResult)
	go func() {
		defer d.dials.Done()
		conn, err := d.dialPeer(dialCtx, peer, target.Port)
		// Unbuffered ownership transfer: cancellation can never strand a late
		// socket. The worker retains any cold-start gate and the shutdown lease
		// until SDK dial completion, even if the caller has already returned.
		select {
		case result <- tcpDialResult{conn, err}:
		case <-dialCtx.Done():
			if !isNilConn(conn) {
				_ = conn.Close()
			}
		}
	}()
	select {
	case r := <-result:
		if err := d.dialError(ctx, nil); err != nil {
			if !isNilConn(r.conn) {
				_ = r.conn.Close()
			}
			return nil, err
		}
		return r.conn, r.err
	case <-ctx.Done():
		return nil, d.dialError(ctx, ctx.Err())
	case <-d.ctx.Done():
		return nil, tcpSafeError("TCP transport closed", net.ErrClosed)
	}
}

func (d *TailcatTCPDialer) dialPeer(ctx context.Context, peer *tcpTransportPeer, port uint16) (net.Conn, error) {
	preferred := int(peer.preferred.Load())
	order := make([]int, 0, len(peer.candidates))
	order = append(order, preferred)
	for i := range peer.candidates {
		if i != preferred {
			order = append(order, i)
		}
	}
	var lastErr error
	for attempt, index := range order {
		if err := d.dialError(ctx, nil); err != nil {
			return nil, err
		}
		attemptCtx := ctx
		cancel := func() {}
		if attempt < len(order)-1 {
			if deadline, ok := ctx.Deadline(); ok {
				// Reserve time for fallback, never extending the caller's deadline
				// with a minimum attempt budget (unlike DialWithFailover).
				budget := time.Until(deadline) / time.Duration(len(order)-attempt)
				attemptCtx, cancel = context.WithTimeout(ctx, budget)
			}
		}
		conn, err := d.dialCandidate(attemptCtx, peer.candidates[index], port)
		cancel()
		if err != nil {
			lastErr = err
			continue
		}
		candidate := d.getCandidate(peer.candidates[index])
		d.mu.Lock()
		if d.closed || ctx.Err() != nil {
			d.mu.Unlock()
			_ = conn.Close()
			return nil, d.dialError(ctx, net.ErrClosed)
		}
		candidate.active.Add(1)
		stream := &tcpTransportConn{Conn: conn, owner: d, candidate: candidate}
		d.streams[stream] = struct{}{}
		d.mu.Unlock()
		peer.preferred.Store(int32(index))
		return stream, nil
	}
	return nil, d.dialError(ctx, lastErr)
}

func (d *TailcatTCPDialer) getCandidate(addr tailcat.Addr) *tcpTransportCandidate {
	d.mu.Lock()
	candidate := d.candidates[addr]
	if candidate == nil {
		candidate = &tcpTransportCandidate{}
		d.candidates[addr] = candidate
	}
	d.mu.Unlock()
	return candidate
}

func (d *TailcatTCPDialer) dialCandidate(ctx context.Context, addr tailcat.Addr, port uint16) (net.Conn, error) {
	candidate := d.getCandidate(addr)
	// Warm fast path: concurrent dials under a read lock. Holding RLock across
	// the dial lets a recreating writer drain us before it swaps the client.
	candidate.mu.RLock()
	if candidate.warm && !candidate.stale.Load() {
		conn, err := d.dialWarmCandidate(ctx, candidate.client, port)
		candidate.mu.RUnlock()
		d.recordDialResult(candidate, err)
		return conn, err
	}
	candidate.mu.RUnlock()
	return d.dialColdCandidate(ctx, candidate, addr, port)
}

// dialColdCandidate serializes client creation and dead-client recreation under
// the write lock. A stale client is replaced only when it has no live streams,
// so an established stream is never torn down by healing.
func (d *TailcatTCPDialer) dialColdCandidate(ctx context.Context, candidate *tcpTransportCandidate, addr tailcat.Addr, port uint16) (net.Conn, error) {
	candidate.mu.Lock()
	defer candidate.mu.Unlock()
	if candidate.stale.Load() && candidate.active.Load() == 0 {
		if candidate.client != nil {
			_ = candidate.client.Close()
		}
		candidate.client = nil
		candidate.warm = false
		candidate.stale.Store(false)
		candidate.failures.Store(0)
	}
	if candidate.client == nil {
		client, err := d.newClient(addr)
		// Retain even a partially constructed client for safe shutdown.
		candidate.client = client
		if err != nil || client == nil {
			return nil, errors.New("TCP transport client creation failed")
		}
	}
	conn, err := d.dialClientOnce(ctx, candidate.client, port)
	if err != nil {
		d.recordDialResult(candidate, err)
		return nil, err
	}
	candidate.warm = true
	candidate.failures.Store(0)
	candidate.stale.Store(false)
	return conn, nil
}

// recordDialResult tracks consecutive failures and marks a client stale once it
// has failed enough dials and owns no live streams. It uses only atomics so a
// successful dial never blocks behind a hung dial's read lock.
func (d *TailcatTCPDialer) recordDialResult(candidate *tcpTransportCandidate, err error) {
	if err == nil {
		candidate.failures.Store(0)
		return
	}
	threshold := int32(d.healFailureThreshold)
	if threshold < 1 {
		threshold = 1
	}
	if candidate.failures.Add(1) >= threshold && candidate.active.Load() == 0 {
		candidate.stale.Store(true)
	}
}

func (d *TailcatTCPDialer) dialWarmCandidate(ctx context.Context, client tailcatTCPClient, port uint16) (net.Conn, error) {
	deadline, hasDeadline := ctx.Deadline()
	warmTimeout := d.warmDialTimeout
	if !hasDeadline || warmTimeout <= 0 {
		return d.dialClientOnce(ctx, client, port)
	}
	for attempt := 0; attempt < 2; attempt++ {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		remaining := time.Until(deadline)
		if remaining <= 0 {
			return nil, context.DeadlineExceeded
		}
		attemptCtx := ctx
		cancel := func() {}
		capped := remaining > warmTimeout
		if capped {
			attemptCtx, cancel = context.WithTimeout(ctx, warmTimeout)
		}
		conn, err := d.dialClientOnce(attemptCtx, client, port)
		timedOut := capped && errors.Is(attemptCtx.Err(), context.DeadlineExceeded) && ctx.Err() == nil
		cancel()
		if err == nil {
			return conn, nil
		}
		// Random per-dial netstack hangs self-heal on the next dial; retry once
		// within the caller's remaining budget only when our warm cap fired,
		// never on fast errors or caller cancellation.
		if !timedOut {
			return nil, err
		}
	}
	return nil, context.DeadlineExceeded
}

func (d *TailcatTCPDialer) dialClientOnce(ctx context.Context, client tailcatTCPClient, port uint16) (net.Conn, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	conn, err := client.DialTCPPort(ctx, port)
	if err != nil {
		// A stream that arrives together with an error is never touched: the
		// SDK can hand back a typed-nil net.Conn here, and closing it
		// dereferences nil netstack state and panics the whole process.
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, err
	}
	if ctx.Err() != nil {
		if !isNilConn(conn) {
			_ = conn.Close()
		}
		return nil, ctx.Err()
	}
	if isNilConn(conn) {
		return nil, errors.New("TCP transport dial returned no stream")
	}
	return conn, nil
}

func (d *TailcatTCPDialer) dialError(ctx context.Context, err error) error {
	if d.ctx.Err() != nil {
		return tcpSafeError("TCP transport closed", net.ErrClosed)
	}
	if ctx.Err() != nil {
		return tcpSafeError("TCP transport dial canceled", ctx.Err())
	}
	return tcpSafeError("TCP transport dial failed", err)
}

// isNilConn reports whether a net.Conn interface holds no usable stream. An
// aborted SDK dial can return a typed-nil pointer inside a non-nil interface,
// which a plain `conn != nil` check accepts and every later method call on it
// panics on. Such a value is never closed and never handed to a caller.
func isNilConn(conn net.Conn) bool {
	if conn == nil {
		return true
	}
	value := reflect.ValueOf(conn)
	switch value.Kind() {
	case reflect.Pointer, reflect.Interface, reflect.Map, reflect.Slice, reflect.Func, reflect.Chan:
		return value.IsNil()
	default:
		return false
	}
}

// Close cancels waiters/dials and immediately closes established streams. SDK
// clients are closed only after every in-flight dial has actually finished,
// avoiding Client.Close/init/ensureStarted races. Concurrent calls wait for the
// same shutdown. As with SDK Close, completion requires SDK operations to return.
func (d *TailcatTCPDialer) Close() error {
	d.mu.Lock()
	if d.closed {
		d.mu.Unlock()
		<-d.closeDone
		d.mu.Lock()
		err := d.closeErr
		d.mu.Unlock()
		return err
	}
	d.closed = true
	d.cancel()
	streams := make([]*tcpTransportConn, 0, len(d.streams))
	for stream := range d.streams {
		streams = append(streams, stream)
	}
	d.mu.Unlock()

	var closeErr error
	for _, stream := range streams {
		if err := stream.Close(); err != nil && closeErr == nil {
			closeErr = tcpSafeError("TCP transport close failed", err)
		}
	}
	d.dials.Wait()
	for _, candidate := range d.candidates {
		if candidate.client != nil {
			if err := candidate.client.Close(); err != nil && closeErr == nil {
				closeErr = tcpSafeError("TCP transport close failed", err)
			}
		}
	}
	d.mu.Lock()
	d.closeErr = closeErr
	close(d.closeDone)
	d.mu.Unlock()
	return closeErr
}

// No foreign error is retained, even as an unwrap cause. Only known safe
// sentinels and timeout classification survive SDK or socket error sanitizing.
type tcpTransportError struct {
	message string
	cause   error
	timeout bool
}

func (e *tcpTransportError) Error() string   { return e.message }
func (e *tcpTransportError) Unwrap() error   { return e.cause }
func (e *tcpTransportError) Timeout() bool   { return e.timeout }
func (e *tcpTransportError) Temporary() bool { return false }

func tcpSafeError(message string, err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, io.EOF) {
		return io.EOF
	}
	var cause error
	for _, safe := range []error{context.Canceled, context.DeadlineExceeded, net.ErrClosed, io.ErrUnexpectedEOF} {
		if errors.Is(err, safe) {
			cause = safe
			break
		}
	}
	var netErr net.Error
	timeout := errors.Is(err, context.DeadlineExceeded) || (errors.As(err, &netErr) && netErr.Timeout())
	return &tcpTransportError{message: message, cause: cause, timeout: timeout}
}

type tcpTransportConn struct {
	net.Conn
	owner     *TailcatTCPDialer
	candidate *tcpTransportCandidate
	close     sync.Once
	closeErr  error
}

func (c *tcpTransportConn) Read(b []byte) (int, error) {
	n, err := c.Conn.Read(b)
	return n, tcpSafeError("TCP transport read failed", err)
}

func (c *tcpTransportConn) Write(b []byte) (int, error) {
	n, err := c.Conn.Write(b)
	return n, tcpSafeError("TCP transport write failed", err)
}

func (c *tcpTransportConn) Close() error {
	c.close.Do(func() {
		c.closeErr = tcpSafeError("TCP transport stream close failed", c.Conn.Close())
		if c.candidate != nil {
			c.candidate.active.Add(-1)
		}
		c.owner.mu.Lock()
		delete(c.owner.streams, c)
		c.owner.mu.Unlock()
	})
	return c.closeErr
}

func (c *tcpTransportConn) SetDeadline(t time.Time) error {
	return tcpSafeError("TCP transport deadline failed", c.Conn.SetDeadline(t))
}

func (c *tcpTransportConn) SetReadDeadline(t time.Time) error {
	return tcpSafeError("TCP transport read deadline failed", c.Conn.SetReadDeadline(t))
}

func (c *tcpTransportConn) SetWriteDeadline(t time.Time) error {
	return tcpSafeError("TCP transport write deadline failed", c.Conn.SetWriteDeadline(t))
}

// Preserve half-close support for CONNECT tunnels without exposing SDK errors.
func (c *tcpTransportConn) CloseWrite() error {
	if conn, ok := c.Conn.(interface{ CloseWrite() error }); ok {
		return tcpSafeError("TCP transport half-close failed", conn.CloseWrite())
	}
	return errors.New("TCP transport half-close unavailable")
}

func (c *tcpTransportConn) CloseRead() error {
	if conn, ok := c.Conn.(interface{ CloseRead() error }); ok {
		return tcpSafeError("TCP transport half-close failed", conn.CloseRead())
	}
	return errors.New("TCP transport half-close unavailable")
}
