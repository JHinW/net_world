package bridge

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/JHinW/net_world/core/identity"

	"github.com/tailscale/tailcat"
	"tailscale.com/tailcfg"
)

// All client dials are injected; no test starts a Tailcat network stack.
type tcpTestClient struct {
	dial      func(context.Context, uint16) (net.Conn, error)
	closeErr  error
	calls     atomic.Int32
	active    atomic.Int32
	maxActive atomic.Int32
	closes    atomic.Int32
	closeRace atomic.Bool
}

func (c *tcpTestClient) DialTCPPort(ctx context.Context, port uint16) (net.Conn, error) {
	c.calls.Add(1)
	active := c.active.Add(1)
	defer c.active.Add(-1)
	for old := c.maxActive.Load(); active > old; old = c.maxActive.Load() {
		if c.maxActive.CompareAndSwap(old, active) {
			break
		}
	}
	return c.dial(ctx, port)
}

func (c *tcpTestClient) Close() error {
	if c.active.Load() != 0 {
		c.closeRace.Store(true)
	}
	c.closes.Add(1)
	return c.closeErr
}

type tcpTestAddr string

func (a tcpTestAddr) Network() string { return "tcp" }
func (a tcpTestAddr) String() string  { return string(a) }

type tcpTestConn struct {
	closed     chan struct{}
	once       sync.Once
	closes     atomic.Int32
	reads      atomic.Int32
	writes     atomic.Int32
	halfReads  atomic.Int32
	halfWrites atomic.Int32
	err        error
}

func tcpNewTestConn() *tcpTestConn { return &tcpTestConn{closed: make(chan struct{})} }
func (c *tcpTestConn) Read(b []byte) (int, error) {
	c.reads.Add(1)
	if c.err != nil {
		return 0, c.err
	}
	return 0, io.EOF
}
func (c *tcpTestConn) Write(b []byte) (int, error) {
	c.writes.Add(1)
	if c.err != nil {
		return 0, c.err
	}
	return len(b), nil
}
func (c *tcpTestConn) Close() error {
	c.closes.Add(1)
	c.once.Do(func() { close(c.closed) })
	return c.err
}
func (c *tcpTestConn) LocalAddr() net.Addr              { return tcpTestAddr("local") }
func (c *tcpTestConn) RemoteAddr() net.Addr             { return tcpTestAddr("remote") }
func (c *tcpTestConn) SetDeadline(time.Time) error      { return c.err }
func (c *tcpTestConn) SetReadDeadline(time.Time) error  { return c.err }
func (c *tcpTestConn) SetWriteDeadline(time.Time) error { return c.err }
func (c *tcpTestConn) CloseRead() error                 { c.halfReads.Add(1); return c.err }
func (c *tcpTestConn) CloseWrite() error                { c.halfWrites.Add(1); return c.err }

func tcpTestTarget(t *testing.T, regions int) TransportTarget {
	t.Helper()
	pk := tailcat.NewPrivateKey()
	for i := 0; i < regions; i++ {
		pk.Public.Region = append(pk.Public.Region, &tailcfg.DERPRegion{
			RegionID: tailcfg.DERPRegionID(i + 1),
			Nodes:    []*tailcfg.DERPNode{{HostName: fmt.Sprintf("relay-%d.invalid", i)}},
		})
	}
	return TransportTarget{Node: string(pk.Public.Addr()), Port: 8080}
}

func tcpTestDialer(t *testing.T, maxPeers int, factory func(tailcat.Addr) (tailcatTCPClient, error)) *TailcatTCPDialer {
	t.Helper()
	d := NewTailcatTCPDialer(&identity.IdentityVault{}, maxPeers)
	d.newClient = factory
	t.Cleanup(func() { _ = d.Close() })
	return d
}

func tcpAwait[T any](t *testing.T, ch <-chan T) T {
	t.Helper()
	select {
	case value := <-ch:
		return value
	case <-time.After(3 * time.Second):
		t.Fatal("transport operation did not finish")
		var zero T
		return zero
	}
}

func tcpAssertSafe(t *testing.T, err error, secrets ...string) {
	t.Helper()
	if err == nil {
		t.Fatal("expected an error")
	}
	for cause := err; cause != nil; cause = errors.Unwrap(cause) {
		for _, secret := range secrets {
			if secret != "" && strings.Contains(fmt.Sprintf("%+v", cause), secret) {
				t.Fatal("transport error exposed a secret")
			}
		}
	}
}

func TestTCPTransportDefaultEphemeralIdentity(t *testing.T) {
	vault := &identity.IdentityVault{DERPMapURL: "https://offline.invalid/map"}
	d := NewTailcatTCPDialer(vault, 2)
	defer d.Close()
	target := tcpTestTarget(t, 2)
	candidates, err := vault.ParseCandidateAddrs(target.Node)
	if err != nil {
		t.Fatal(err)
	}
	first, err := d.newClient(candidates[0])
	if err != nil {
		t.Fatal(err)
	}
	second, err := d.newClient(candidates[1])
	if err != nil {
		t.Fatal(err)
	}
	defer first.Close()
	defer second.Close()
	a, b := first.(*tailcat.Client), second.(*tailcat.Client)
	if a.Key.IsZero() || b.Key.IsZero() || a.Key.Equal(b.Key) {
		t.Fatal("candidate clients need distinct dedicated ephemeral keys")
	}
	if a.Server != candidates[0] || b.Server != candidates[1] || a.DERPMapURL != vault.DERPMapURL || a.Logf == nil {
		t.Fatal("default factory did not use vault configuration")
	}
	var logs strings.Builder
	old := log.Writer()
	log.SetOutput(&logs)
	defer log.SetOutput(old)
	a.Logf("secret should be discarded")
	if logs.Len() != 0 {
		t.Fatal("default logger was not Discard")
	}
	defaultDialer := NewTailcatTCPDialer(nil, 0)
	defer defaultDialer.Close()
	if defaultDialer.maxPeers != 1 {
		t.Fatal("non-positive bound must remain finite")
	}
}

func TestTCPTransportDefensiveValidation(t *testing.T) {
	valid := tcpTestTarget(t, 1)
	legacy := tailcat.NewPrivateKey()
	legacy.Public.ServerDiscoPublic = tailcat.DiscoPublic{}
	legacy.Public.RegionID = 1
	targets := []TransportTarget{
		{}, {Node: valid.Node}, {Node: "tcSECRET-invalid", Port: 1},
		{Node: " " + valid.Node, Port: 1}, {Node: valid.Node + "\n", Port: 1},
		{Node: valid.Node + "," + valid.Node, Port: 1},
		{Node: "TC" + valid.Node[2:], Port: 1},
		{Node: strings.Repeat("a", 64*1024+1), Port: 1},
		{Node: string(legacy.Public.Addr()), Port: 1},
	}
	var factories atomic.Int32
	d := tcpTestDialer(t, 1, func(tailcat.Addr) (tailcatTCPClient, error) {
		factories.Add(1)
		return nil, errors.New("must not create")
	})
	for i, target := range targets {
		conn, err := d.DialTCP(t.Context(), target)
		if conn != nil || err == nil {
			t.Fatalf("invalid target %d accepted", i)
		}
		tcpAssertSafe(t, err, target.Node, "SECRET")
	}
	if factories.Load() != 0 || len(d.peers) != 0 {
		t.Fatal("invalid targets consumed pool capacity")
	}
	if _, err := d.DialTCP(nil, valid); err == nil {
		t.Fatal("nil context accepted")
	}
}

func TestTCPTransportPoolReuseAndBound(t *testing.T) {
	var created atomic.Int32
	var portsMu sync.Mutex
	var ports []uint16
	var sockets []*tcpTestConn
	client := &tcpTestClient{dial: func(_ context.Context, port uint16) (net.Conn, error) {
		portsMu.Lock()
		defer portsMu.Unlock()
		ports = append(ports, port)
		socket := tcpNewTestConn()
		sockets = append(sockets, socket)
		return socket, nil
	}}
	d := tcpTestDialer(t, 1, func(tailcat.Addr) (tailcatTCPClient, error) { created.Add(1); return client, nil })
	target := tcpTestTarget(t, 1)
	first, err := d.DialTCP(t.Context(), target)
	if err != nil {
		t.Fatal(err)
	}
	target.Port = 65535
	second, err := d.DialTCP(t.Context(), target)
	if err != nil {
		t.Fatal(err)
	}
	_, err = d.DialTCP(t.Context(), tcpTestTarget(t, 1))
	if err == nil || created.Load() != 1 {
		t.Fatal("peer pool bound or client reuse failed")
	}
	if client.closes.Load() != 0 || sockets[0].closes.Load() != 0 {
		t.Fatal("pool limit evicted an active stream")
	}
	if len(ports) != 2 || ports[0] != 8080 || ports[1] != 65535 {
		t.Fatal("TCP port was not passed unchanged")
	}
	if sockets[0].writes.Load() != 0 || sockets[1].writes.Load() != 0 {
		t.Fatal("dial sent application bytes")
	}
	if err := first.Close(); err != nil {
		t.Fatal(err)
	}
	if err := first.Close(); err != nil {
		t.Fatal(err)
	}
	if sockets[0].closes.Load() != 1 {
		t.Fatal("stream close not idempotent")
	}
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	if client.closes.Load() != 1 || sockets[1].closes.Load() != 1 {
		t.Fatal("shutdown did not close retained resources once")
	}
	_ = second.Close()
	if _, err := d.DialTCP(t.Context(), target); !errors.Is(err, net.ErrClosed) {
		t.Fatal("closed dialer accepted a dial")
	}
}

func TestTCPTransportConcurrentPoolHardBound(t *testing.T) {
	const limit = 3
	var created atomic.Int32
	d := tcpTestDialer(t, limit, func(tailcat.Addr) (tailcatTCPClient, error) {
		created.Add(1)
		return &tcpTestClient{dial: func(ctx context.Context, _ uint16) (net.Conn, error) {
			<-ctx.Done()
			return nil, ctx.Err()
		}}, nil
	})
	results := make(chan error, 20)
	start := make(chan struct{})
	for i := 0; i < cap(results); i++ {
		target := tcpTestTarget(t, 1)
		go func() {
			<-start
			ctx, cancel := context.WithTimeout(t.Context(), 150*time.Millisecond)
			defer cancel()
			_, err := d.DialTCP(ctx, target)
			results <- err
		}()
	}
	close(start)
	limits := 0
	for i := 0; i < cap(results); i++ {
		err := tcpAwait(t, results)
		if err == nil {
			t.Fatal("blocking client unexpectedly connected")
		}
		if err.Error() == "TCP transport peer limit reached" {
			limits++
		}
	}
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	if limits != 17 || len(d.peers) != limit || created.Load() != limit {
		t.Fatal("concurrent admissions exceeded hard peer bound")
	}
}

func TestTCPTransportConcurrentReuse(t *testing.T) {
	var created atomic.Int32
	var coldOverlap atomic.Bool
	coldStarted, coldRelease := make(chan struct{}), make(chan struct{})
	var coldOnce sync.Once
	var coldDone atomic.Bool
	var client *tcpTestClient
	client = &tcpTestClient{dial: func(context.Context, uint16) (net.Conn, error) {
		if !coldDone.Load() {
			if client.active.Load() > 1 {
				coldOverlap.Store(true)
			}
			coldOnce.Do(func() { close(coldStarted) })
			<-coldRelease
			coldDone.Store(true)
		}
		return tcpNewTestConn(), nil
	}}
	d := tcpTestDialer(t, 1, func(tailcat.Addr) (tailcatTCPClient, error) { created.Add(1); return client, nil })
	target := tcpTestTarget(t, 1)
	results := make(chan tcpDialResult, 40)
	for i := 0; i < cap(results); i++ {
		go func() { conn, err := d.DialTCP(t.Context(), target); results <- tcpDialResult{conn, err} }()
	}
	tcpAwait(t, coldStarted)
	close(coldRelease)
	for i := 0; i < cap(results); i++ {
		r := tcpAwait(t, results)
		if r.err != nil {
			t.Fatal(r.err)
		}
		_ = r.conn.Close()
	}
	if created.Load() != 1 || client.calls.Load() != 40 || coldOverlap.Load() {
		t.Fatal("concurrent peer cold startup was not serialized and reused")
	}
}

func TestTCPTransportFailoverAndWarmFailurePreservesStreams(t *testing.T) {
	target := tcpTestTarget(t, 2)
	vault := &identity.IdentityVault{}
	candidates, err := vault.ParseCandidateAddrs(target.Node)
	if err != nil {
		t.Fatal(err)
	}
	var orderMu sync.Mutex
	var order []int
	var created atomic.Int32
	var fallbackFail atomic.Bool
	warm := tcpNewTestConn()
	primary := &tcpTestClient{dial: func(context.Context, uint16) (net.Conn, error) {
		orderMu.Lock()
		order = append(order, 0)
		orderMu.Unlock()
		if !fallbackFail.Load() {
			return nil, errors.New(target.Node + " nodekey:SECRET")
		}
		return tcpNewTestConn(), nil
	}}
	fallback := &tcpTestClient{dial: func(context.Context, uint16) (net.Conn, error) {
		orderMu.Lock()
		order = append(order, 1)
		orderMu.Unlock()
		if fallbackFail.Load() {
			return nil, errors.New(target.Node + " nodekey:SECRET")
		}
		return warm, nil
	}}
	d := tcpTestDialer(t, 1, func(addr tailcat.Addr) (tailcatTCPClient, error) {
		created.Add(1)
		if addr == candidates[0] {
			return primary, nil
		}
		return fallback, nil
	})
	first, err := d.DialTCP(t.Context(), target)
	if err != nil {
		t.Fatal(err)
	}
	fallbackFail.Store(true)
	second, err := d.DialTCP(t.Context(), target)
	if err != nil {
		t.Fatal(err)
	}
	if created.Load() != 2 || len(order) != 4 || order[0] != 0 || order[1] != 1 || order[2] != 1 || order[3] != 0 {
		t.Fatal("ordered failover or warm client reuse failed")
	}
	if fallback.closes.Load() != 0 || warm.closes.Load() != 0 {
		t.Fatal("failed warm port dial destroyed an active stream")
	}
	if warm.writes.Load() != 0 {
		t.Fatal("port retries replayed application bytes")
	}
	if _, err := first.Write([]byte("one application write")); err != nil {
		t.Fatal(err)
	}
	if warm.writes.Load() != 1 {
		t.Fatal("stream write was replayed")
	}
	_ = first.Close()
	_ = second.Close()
}

func TestTCPTransportDeadlineBudgetReservesFailover(t *testing.T) {
	target := tcpTestTarget(t, 2)
	candidates, _ := (&identity.IdentityVault{}).ParseCandidateAddrs(target.Node)
	ctx, cancel := context.WithTimeout(t.Context(), 500*time.Millisecond)
	defer cancel()
	deadline, _ := ctx.Deadline()
	var deadlinesMu sync.Mutex
	var deadlines []time.Time
	d := tcpTestDialer(t, 1, func(addr tailcat.Addr) (tailcatTCPClient, error) {
		return &tcpTestClient{dial: func(attempt context.Context, _ uint16) (net.Conn, error) {
			dl, ok := attempt.Deadline()
			if !ok || dl.After(deadline) {
				return nil, errors.New("invalid attempt deadline")
			}
			deadlinesMu.Lock()
			deadlines = append(deadlines, dl)
			deadlinesMu.Unlock()
			if addr == candidates[0] {
				<-attempt.Done()
				return nil, fmt.Errorf("tcSECRET: %w", attempt.Err())
			}
			return tcpNewTestConn(), nil
		}}, nil
	})
	conn, err := d.DialTCP(ctx, target)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if len(deadlines) != 2 || !deadlines[0].Before(deadlines[1]) || ctx.Err() != nil {
		t.Fatal("primary exhausted fallback's overall deadline budget")
	}
}

func TestTCPTransportOverallDeadlineNeverExtended(t *testing.T) {
	target := tcpTestTarget(t, 3)
	var calls atomic.Int32
	d := tcpTestDialer(t, 1, func(tailcat.Addr) (tailcatTCPClient, error) {
		return &tcpTestClient{dial: func(ctx context.Context, _ uint16) (net.Conn, error) {
			calls.Add(1)
			<-ctx.Done()
			return nil, fmt.Errorf("%s: %w", target.Node, ctx.Err())
		}}, nil
	})
	ctx, cancel := context.WithTimeout(t.Context(), 150*time.Millisecond)
	defer cancel()
	start := time.Now()
	conn, err := d.DialTCP(ctx, target)
	if conn != nil || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal("overall deadline not preserved")
	}
	tcpAssertSafe(t, err, target.Node)
	if time.Since(start) > time.Second {
		t.Fatal("dial extended caller's short deadline")
	}
	_ = d.Close()
	if calls.Load() == 0 || calls.Load() > 3 {
		t.Fatal("unexpected candidate retry count")
	}
}

func TestTCPTransportCancellationRetainsInFlightLease(t *testing.T) {
	started := make(chan struct{})
	release := make(chan struct{})
	var releaseOnce sync.Once
	t.Cleanup(func() { releaseOnce.Do(func() { close(release) }) })
	late := tcpNewTestConn()
	var count atomic.Int32
	client := &tcpTestClient{dial: func(context.Context, uint16) (net.Conn, error) {
		if count.Add(1) == 1 {
			close(started)
			<-release // deliberately simulates SDK init not yet observing cancellation
			return late, nil
		}
		return tcpNewTestConn(), nil
	}}
	d := tcpTestDialer(t, 1, func(tailcat.Addr) (tailcatTCPClient, error) { return client, nil })
	// Release before the dialer's cleanup if an assertion fails.
	t.Cleanup(func() { releaseOnce.Do(func() { close(release) }) })
	target := tcpTestTarget(t, 1)
	ctx, cancel := context.WithCancel(t.Context())
	result := make(chan tcpDialResult, 1)
	go func() { conn, err := d.DialTCP(ctx, target); result <- tcpDialResult{conn, err} }()
	tcpAwait(t, started)
	cancel()
	r := tcpAwait(t, result)
	if r.conn != nil || !errors.Is(r.err, context.Canceled) {
		t.Fatal("cancellation did not unblock caller")
	}
	waitCtx, waitCancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer waitCancel()
	if _, err := d.DialTCP(waitCtx, target); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal("peer gate wait ignored deadline")
	}
	if client.calls.Load() != 1 || client.closes.Load() != 0 {
		t.Fatal("canceled SDK dial lost its serialization/shutdown lease")
	}
	releaseOnce.Do(func() { close(release) })
	tcpAwait(t, late.closed)
	conn, err := d.DialTCP(t.Context(), target)
	if err != nil {
		t.Fatal(err)
	}
	_ = conn.Close()
	if client.maxActive.Load() != 1 || late.writes.Load() != 0 {
		t.Fatal("competing dial or late application write")
	}
}

func TestTCPTransportCloseConcurrentWithDialAndStreams(t *testing.T) {
	warm := tcpNewTestConn()
	var lateMu sync.Mutex
	var lates []*tcpTestConn
	started, canceled, release := make(chan struct{}, 2), make(chan struct{}, 2), make(chan struct{})
	var releaseOnce sync.Once
	client := &tcpTestClient{closeErr: errors.New("tcSECRET nodekey:SECRET"), dial: func(ctx context.Context, port uint16) (net.Conn, error) {
		if port == 8080 {
			return warm, nil
		}
		late := tcpNewTestConn()
		lateMu.Lock()
		lates = append(lates, late)
		lateMu.Unlock()
		started <- struct{}{}
		<-ctx.Done()
		canceled <- struct{}{}
		<-release
		return late, nil
	}}
	d := tcpTestDialer(t, 1, func(tailcat.Addr) (tailcatTCPClient, error) { return client, nil })
	t.Cleanup(func() { releaseOnce.Do(func() { close(release) }) })
	target := tcpTestTarget(t, 1)
	conn, err := d.DialTCP(t.Context(), target)
	if err != nil {
		t.Fatal(err)
	}
	target.Port++
	result := make(chan tcpDialResult, 1)
	go func() { conn, err := d.DialTCP(t.Context(), target); result <- tcpDialResult{conn, err} }()
	tcpAwait(t, started)
	waiter := make(chan tcpDialResult, 1)
	go func() { conn, err := d.DialTCP(t.Context(), target); waiter <- tcpDialResult{conn, err} }()
	tcpAwait(t, started)
	closed := make(chan error, 2)
	go func() { closed <- d.Close() }()
	go func() { closed <- d.Close() }()
	tcpAwait(t, canceled)
	tcpAwait(t, canceled)
	tcpAwait(t, warm.closed)
	for _, ch := range []chan tcpDialResult{result, waiter} {
		r := tcpAwait(t, ch)
		if r.conn != nil || !errors.Is(r.err, net.ErrClosed) {
			t.Fatal("Close did not unblock dial/waiter")
		}
	}
	if client.closes.Load() != 0 {
		t.Fatal("SDK client closed before in-flight dial finished")
	}
	select {
	case <-closed:
		t.Fatal("Close completed before its SDK dial drained")
	default:
	}
	releaseOnce.Do(func() { close(release) })
	for i := 0; i < 2; i++ {
		tcpAssertSafe(t, tcpAwait(t, closed), "tcSECRET", "nodekey:SECRET")
	}
	lateMu.Lock()
	snapshot := append([]*tcpTestConn(nil), lates...)
	lateMu.Unlock()
	if len(snapshot) != 2 {
		t.Fatalf("expected 2 concurrent warm dials, got %d", len(snapshot))
	}
	for _, late := range snapshot {
		tcpAwait(t, late.closed)
		if late.closes.Load() != 1 || late.writes.Load() != 0 {
			t.Fatal("shutdown leaked late socket or replayed bytes")
		}
	}
	if client.closeRace.Load() || client.closes.Load() != 1 {
		t.Fatal("shutdown raced in-flight SDK dials")
	}
	_ = conn.Close()
	if warm.closes.Load() != 1 {
		t.Fatal("active socket closed more than once")
	}
}

func TestTCPTransportDifferentPeersDoNotBlockGlobally(t *testing.T) {
	first, second := tcpTestTarget(t, 1), tcpTestTarget(t, 1)
	started := make(chan struct{})
	d := tcpTestDialer(t, 2, func(addr tailcat.Addr) (tailcatTCPClient, error) {
		return &tcpTestClient{dial: func(ctx context.Context, _ uint16) (net.Conn, error) {
			if string(addr) == first.Node {
				close(started)
				<-ctx.Done()
				return nil, ctx.Err()
			}
			return tcpNewTestConn(), nil
		}}, nil
	})
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	result := make(chan error, 1)
	go func() { _, err := d.DialTCP(ctx, first); result <- err }()
	tcpAwait(t, started)
	secondCtx, secondCancel := context.WithTimeout(t.Context(), time.Second)
	defer secondCancel()
	conn, err := d.DialTCP(secondCtx, second)
	if err != nil {
		t.Fatal("another peer's network dial held a global lock")
	}
	_ = conn.Close()
	cancel()
	if !errors.Is(tcpAwait(t, result), context.Canceled) {
		t.Fatal("first dial did not cancel")
	}
}

func TestTCPTransportSharedCandidateAcrossRawAddresses(t *testing.T) {
	multi := tcpTestTarget(t, 2)
	candidates, _ := (&identity.IdentityVault{}).ParseCandidateAddrs(multi.Node)
	single := TransportTarget{Node: string(candidates[0]), Port: multi.Port}
	started, release := make(chan struct{}), make(chan struct{})
	var releaseOnce sync.Once
	var count atomic.Int32
	var created atomic.Int32
	client := &tcpTestClient{dial: func(context.Context, uint16) (net.Conn, error) {
		if count.Add(1) == 1 {
			close(started)
			<-release
		}
		return tcpNewTestConn(), nil
	}}
	d := tcpTestDialer(t, 2, func(tailcat.Addr) (tailcatTCPClient, error) { created.Add(1); return client, nil })
	t.Cleanup(func() { releaseOnce.Do(func() { close(release) }) })
	result := make(chan tcpDialResult, 1)
	go func() { conn, err := d.DialTCP(t.Context(), multi); result <- tcpDialResult{conn, err} }()
	tcpAwait(t, started)
	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	if _, err := d.DialTCP(ctx, single); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal("shared candidate gate did not honor cancellation")
	}
	if created.Load() != 1 || client.calls.Load() != 1 {
		t.Fatal("duplicate clients competed for the same candidate")
	}
	releaseOnce.Do(func() { close(release) })
	r := tcpAwait(t, result)
	if r.err != nil {
		t.Fatal(r.err)
	}
	_ = r.conn.Close()
	conn, err := d.DialTCP(t.Context(), single)
	if err != nil {
		t.Fatal(err)
	}
	_ = conn.Close()
	if created.Load() != 1 || client.maxActive.Load() != 1 {
		t.Fatal("shared candidate was not reused")
	}
}

func TestTCPTransportErrorsNeverExposeSDKCauses(t *testing.T) {
	target := tcpTestTarget(t, 1)
	secret := "nodekey:PRIVATE-SECRET"
	for _, stage := range []string{"factory", "dial", "close"} {
		t.Run(stage, func(t *testing.T) {
			leak := fmt.Errorf("%s %s: %w", target.Node, secret, context.DeadlineExceeded)
			client := &tcpTestClient{dial: func(context.Context, uint16) (net.Conn, error) {
				if stage == "dial" {
					return nil, leak
				}
				return tcpNewTestConn(), nil
			}}
			if stage == "close" {
				client.closeErr = leak
			}
			d := tcpTestDialer(t, 1, func(tailcat.Addr) (tailcatTCPClient, error) {
				if stage == "factory" {
					return nil, leak
				}
				return client, nil
			})
			conn, err := d.DialTCP(t.Context(), target)
			if stage == "close" {
				if err != nil {
					t.Fatal(err)
				}
				_ = conn.Close()
				err = d.Close()
			}
			tcpAssertSafe(t, err, target.Node, secret)
			if stage == "dial" && !errors.Is(err, context.DeadlineExceeded) {
				t.Fatal("safe timeout classification lost")
			}
		})
	}
}

func TestTCPTransportSocketErrorSanitizationAndHalfClose(t *testing.T) {
	target := tcpTestTarget(t, 1)
	socket := tcpNewTestConn()
	socket.err = fmt.Errorf("%s nodekey:SECRET: %w", target.Node, net.ErrClosed)
	client := &tcpTestClient{dial: func(context.Context, uint16) (net.Conn, error) { return socket, nil }}
	d := tcpTestDialer(t, 1, func(tailcat.Addr) (tailcatTCPClient, error) { return client, nil })
	conn, err := d.DialTCP(t.Context(), target)
	if err != nil {
		t.Fatal(err)
	}
	_, readErr := conn.Read(make([]byte, 1))
	_, writeErr := conn.Write([]byte("application"))
	wrapped := conn.(*tcpTransportConn)
	for _, err := range []error{readErr, writeErr, conn.SetDeadline(time.Now()), conn.SetReadDeadline(time.Now()), conn.SetWriteDeadline(time.Now()), wrapped.CloseRead(), wrapped.CloseWrite(), conn.Close()} {
		tcpAssertSafe(t, err, target.Node, "nodekey:SECRET")
		if !errors.Is(err, net.ErrClosed) {
			t.Fatal("safe closed-stream classification lost")
		}
	}
	if socket.halfReads.Load() != 1 || socket.halfWrites.Load() != 1 {
		t.Fatal("half-close was not delegated")
	}
	if len(d.streams) != 0 {
		t.Fatal("closed socket remained tracked")
	}
	if got := tcpSafeError("read failed", fmt.Errorf("tcSECRET: %w", io.EOF)); got != io.EOF {
		t.Fatal("EOF not preserved for io.Copy")
	}
	var netErr net.Error
	if err := tcpSafeError("dial failed", fmt.Errorf("tcSECRET: %w", context.DeadlineExceeded)); !errors.As(err, &netErr) || !netErr.Timeout() {
		t.Fatal("net.Error timeout classification lost")
	}
}

func TestTCPTransportStreamCarriesOnlyCallerBytes(t *testing.T) {
	local, remote := net.Pipe()
	defer remote.Close()
	client := &tcpTestClient{dial: func(context.Context, uint16) (net.Conn, error) { return local, nil }}
	d := tcpTestDialer(t, 1, func(tailcat.Addr) (tailcatTCPClient, error) { return client, nil })
	conn, err := d.DialTCP(t.Context(), tcpTestTarget(t, 1))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	payload := "CONNECT tunnel bytes, not JSONL"
	written := make(chan error, 1)
	go func() { _, err := conn.Write([]byte(payload)); written <- err }()
	_ = remote.SetReadDeadline(time.Now().Add(time.Second))
	bytes := make([]byte, len(payload))
	if _, err := io.ReadFull(remote, bytes); err != nil || string(bytes) != payload {
		t.Fatal("transport changed or prefixed caller bytes")
	}
	if err := tcpAwait(t, written); err != nil {
		t.Fatal(err)
	}
	go func() { _, err := remote.Write([]byte("reply")); written <- err }()
	_ = conn.SetReadDeadline(time.Now().Add(time.Second))
	bytes = make([]byte, 5)
	if _, err := io.ReadFull(conn, bytes); err != nil || string(bytes) != "reply" {
		t.Fatal("transport changed response bytes")
	}
	if err := tcpAwait(t, written); err != nil {
		t.Fatal(err)
	}
}

// tcpPoisonStream stands in for a stream the transport must never touch: every
// method panics, the way closing a typed-nil netstack connection does.
type tcpPoisonStream struct{}

func (*tcpPoisonStream) Read([]byte) (int, error)         { panic("read on unusable stream") }
func (*tcpPoisonStream) Write([]byte) (int, error)        { panic("write on unusable stream") }
func (*tcpPoisonStream) Close() error                     { panic("close on unusable stream") }
func (*tcpPoisonStream) LocalAddr() net.Addr              { return tcpTestAddr("local") }
func (*tcpPoisonStream) RemoteAddr() net.Addr             { return tcpTestAddr("remote") }
func (*tcpPoisonStream) SetDeadline(time.Time) error      { return nil }
func (*tcpPoisonStream) SetReadDeadline(time.Time) error  { return nil }
func (*tcpPoisonStream) SetWriteDeadline(time.Time) error { return nil }

// Regression: an aborted SDK dial can hand back a stream together with an
// error, including a typed-nil net.Conn. Closing it panics inside the netstack
// and kills the whole bridge process, so such a stream must never be touched.
func TestTCPTransportNeverClosesStreamReturnedWithError(t *testing.T) {
	target := tcpTestTarget(t, 1)
	for name, stream := range map[string]net.Conn{
		"typed nil": (*tcpPoisonStream)(nil),
		"usable":    &tcpPoisonStream{},
	} {
		t.Run(name, func(t *testing.T) {
			client := &tcpTestClient{dial: func(context.Context, uint16) (net.Conn, error) {
				return stream, fmt.Errorf("%s nodekey:SECRET: %w", target.Node, context.DeadlineExceeded)
			}}
			d := tcpTestDialer(t, 1, func(tailcat.Addr) (tailcatTCPClient, error) { return client, nil })
			conn, err := d.DialTCP(t.Context(), target)
			if conn != nil {
				t.Fatal("failed dial handed out a stream")
			}
			tcpAssertSafe(t, err, target.Node, "nodekey:SECRET")
			if !errors.Is(err, context.DeadlineExceeded) {
				t.Fatal("safe timeout classification lost")
			}
			if len(d.streams) != 0 {
				t.Fatal("failed dial left a tracked stream")
			}
		})
	}
}

// Regression: a typed-nil stream returned without an error must be rejected
// instead of being wrapped and handed to the relay, which would panic on it.
func TestTCPTransportRejectsNilStreamFromSuccessfulDial(t *testing.T) {
	target := tcpTestTarget(t, 1)
	client := &tcpTestClient{dial: func(context.Context, uint16) (net.Conn, error) {
		return (*tcpPoisonStream)(nil), nil
	}}
	d := tcpTestDialer(t, 1, func(tailcat.Addr) (tailcatTCPClient, error) { return client, nil })
	conn, err := d.DialTCP(t.Context(), target)
	if conn != nil || err == nil {
		t.Fatal("typed-nil stream must be rejected")
	}
	tcpAssertSafe(t, err, target.Node)
	if len(d.streams) != 0 {
		t.Fatal("rejected stream remained tracked")
	}
}

func TestTCPTransportNilStreamDetection(t *testing.T) {
	if !isNilConn(nil) || !isNilConn((*tcpPoisonStream)(nil)) {
		t.Fatal("nil streams must be detected")
	}
	if isNilConn(&tcpPoisonStream{}) || isNilConn(tcpNewTestConn()) {
		t.Fatal("usable streams must not be treated as nil")
	}
}

// Once a candidate is warm, a hung dial must never block concurrent dials to
// the same peer.
func TestTCPTransportWarmHungDialDoesNotBlockSamePeer(t *testing.T) {
	target := tcpTestTarget(t, 1)
	hungStarted := make(chan struct{})
	var call atomic.Int32
	client := &tcpTestClient{dial: func(ctx context.Context, port uint16) (net.Conn, error) {
		n := call.Add(1)
		if n == 1 {
			return tcpNewTestConn(), nil // warm up
		}
		if port == 9001 {
			close(hungStarted)
			<-ctx.Done()
			return (*tcpPoisonStream)(nil), ctx.Err()
		}
		return tcpNewTestConn(), nil
	}}
	d := tcpTestDialer(t, 1, func(tailcat.Addr) (tailcatTCPClient, error) { return client, nil })
	first, err := d.DialTCP(t.Context(), target)
	if err != nil {
		t.Fatal(err)
	}
	_ = first.Close()

	hungTarget := TransportTarget{Node: target.Node, Port: 9001}
	hungCtx, hungCancel := context.WithCancel(t.Context())
	defer hungCancel()
	hungDone := make(chan error, 1)
	go func() {
		_, err := d.DialTCP(hungCtx, hungTarget)
		hungDone <- err
	}()
	tcpAwait(t, hungStarted)

	fastCtx, fastCancel := context.WithTimeout(t.Context(), 500*time.Millisecond)
	defer fastCancel()
	conn, err := d.DialTCP(fastCtx, target)
	if err != nil {
		t.Fatalf("concurrent warm dial was blocked by hung dial on same peer: %v", err)
	}
	_ = conn.Close()
	if client.maxActive.Load() < 2 {
		t.Fatalf("expected concurrent warm dials, maxActive=%d", client.maxActive.Load())
	}
	hungCancel()
	if !errors.Is(tcpAwait(t, hungDone), context.Canceled) {
		t.Fatal("hung dial did not cancel cleanly")
	}
}

// Warm timeout tiering: a single hung warm attempt times out at warmDialTimeout
// and retries once within the caller's remaining deadline, recovering without
// failing the caller or waiting for the full cold-start timeout.
func TestTCPTransportWarmTimeoutRetriesOnceAndRecovers(t *testing.T) {
	target := tcpTestTarget(t, 1)
	var attempt atomic.Int32
	client := &tcpTestClient{dial: func(ctx context.Context, _ uint16) (net.Conn, error) {
		switch attempt.Add(1) {
		case 1:
			return tcpNewTestConn(), nil // cold start
		case 2:
			<-ctx.Done() // simulate random warm hang
			return (*tcpPoisonStream)(nil), ctx.Err()
		default:
			return tcpNewTestConn(), nil // retry succeeds immediately
		}
	}}
	d := tcpTestDialer(t, 1, func(tailcat.Addr) (tailcatTCPClient, error) { return client, nil })
	d.warmDialTimeout = 40 * time.Millisecond

	warm, err := d.DialTCP(t.Context(), target)
	if err != nil {
		t.Fatal(err)
	}
	_ = warm.Close()

	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	start := time.Now()
	conn, err := d.DialTCP(ctx, target)
	elapsed := time.Since(start)
	if err != nil {
		t.Fatalf("expected warm retry to recover, got error: %v", err)
	}
	_ = conn.Close()
	if client.calls.Load() != 3 {
		t.Fatalf("expected 1 warm-up + 1 hung + 1 retry = 3 calls, got %d", client.calls.Load())
	}
	if elapsed >= 500*time.Millisecond {
		t.Fatalf("warm retry took too long (%v); did not cap warm attempt", elapsed)
	}
}

// When both warm attempts hang, DialTCP fails after two warm caps rather than
// retrying indefinitely or stalling for the full caller timeout.
func TestTCPTransportWarmTimeoutBoundsPersistentHang(t *testing.T) {
	target := tcpTestTarget(t, 1)
	var attempt atomic.Int32
	client := &tcpTestClient{dial: func(ctx context.Context, _ uint16) (net.Conn, error) {
		if attempt.Add(1) == 1 {
			return tcpNewTestConn(), nil
		}
		<-ctx.Done()
		return (*tcpPoisonStream)(nil), ctx.Err()
	}}
	d := tcpTestDialer(t, 1, func(tailcat.Addr) (tailcatTCPClient, error) { return client, nil })
	d.warmDialTimeout = 35 * time.Millisecond

	warm, err := d.DialTCP(t.Context(), target)
	if err != nil {
		t.Fatal(err)
	}
	_ = warm.Close()

	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	start := time.Now()
	conn, err := d.DialTCP(ctx, target)
	elapsed := time.Since(start)
	if conn != nil || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected DeadlineExceeded, got conn=%v err=%v", conn, err)
	}
	if client.calls.Load() != 3 {
		t.Fatalf("expected 1 warm-up + 2 capped attempts = 3 calls, got %d", client.calls.Load())
	}
	if elapsed >= 500*time.Millisecond {
		t.Fatalf("persistent warm hang waited for caller timeout (%v)", elapsed)
	}
}

// Fast non-timeout errors (such as connection refused) must not be retried, and
// short caller deadlines below warmDialTimeout must never be extended.
func TestTCPTransportWarmNoRetryOnFastErrorOrShortDeadline(t *testing.T) {
	t.Run("fast error", func(t *testing.T) {
		target := tcpTestTarget(t, 1)
		var attempt atomic.Int32
		client := &tcpTestClient{dial: func(context.Context, uint16) (net.Conn, error) {
			if attempt.Add(1) == 1 {
				return tcpNewTestConn(), nil
			}
			return nil, errors.New("connection refused")
		}}
		d := tcpTestDialer(t, 1, func(tailcat.Addr) (tailcatTCPClient, error) { return client, nil })
		d.warmDialTimeout = 40 * time.Millisecond
		warm, err := d.DialTCP(t.Context(), target)
		if err != nil {
			t.Fatal(err)
		}
		_ = warm.Close()

		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
		defer cancel()
		if conn, err := d.DialTCP(ctx, target); conn != nil || err == nil {
			t.Fatal("expected fast error to fail")
		}
		if client.calls.Load() != 2 {
			t.Fatalf("fast error must not retry; got %d calls", client.calls.Load())
		}
	})

	t.Run("short caller deadline", func(t *testing.T) {
		target := tcpTestTarget(t, 1)
		var attempt atomic.Int32
		client := &tcpTestClient{dial: func(ctx context.Context, _ uint16) (net.Conn, error) {
			if attempt.Add(1) == 1 {
				return tcpNewTestConn(), nil
			}
			<-ctx.Done()
			return nil, ctx.Err()
		}}
		d := tcpTestDialer(t, 1, func(tailcat.Addr) (tailcatTCPClient, error) { return client, nil })
		d.warmDialTimeout = 500 * time.Millisecond
		warm, err := d.DialTCP(t.Context(), target)
		if err != nil {
			t.Fatal(err)
		}
		_ = warm.Close()

		ctx, cancel := context.WithTimeout(t.Context(), 40*time.Millisecond)
		defer cancel()
		start := time.Now()
		conn, err := d.DialTCP(ctx, target)
		if conn != nil || !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("expected caller DeadlineExceeded, got conn=%v err=%v", conn, err)
		}
		if time.Since(start) >= 300*time.Millisecond {
			t.Fatal("warm dial extended caller's short deadline")
		}
		if client.calls.Load() != 2 {
			t.Fatalf("short caller deadline must not retry; got %d calls", client.calls.Load())
		}
	})
}

// Cold startup keeps the caller's full deadline budget instead of being cut off
// by warmDialTimeout.
func TestTCPTransportColdStartUsesFullCallerBudget(t *testing.T) {
	target := tcpTestTarget(t, 1)
	client := &tcpTestClient{dial: func(ctx context.Context, _ uint16) (net.Conn, error) {
		select {
		case <-time.After(80 * time.Millisecond):
			return tcpNewTestConn(), nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}}
	d := tcpTestDialer(t, 1, func(tailcat.Addr) (tailcatTCPClient, error) { return client, nil })
	d.warmDialTimeout = 20 * time.Millisecond

	ctx, cancel := context.WithTimeout(t.Context(), 500*time.Millisecond)
	defer cancel()
	conn, err := d.DialTCP(ctx, target)
	if err != nil {
		t.Fatalf("cold startup was cut off by warmDialTimeout: %v", err)
	}
	_ = conn.Close()
}

// A client that keeps failing dials with no live streams (e.g. the remote node
// restarted) must be recreated so the pool self-heals.
func TestTCPTransportHealsDeadClient(t *testing.T) {
	target := tcpTestTarget(t, 1)
	var created atomic.Int32
	dead := &tcpTestClient{dial: func(context.Context, uint16) (net.Conn, error) {
		return nil, errors.New("peer restarted")
	}}
	live := &tcpTestClient{dial: func(context.Context, uint16) (net.Conn, error) {
		return tcpNewTestConn(), nil
	}}
	d := tcpTestDialer(t, 1, func(tailcat.Addr) (tailcatTCPClient, error) {
		if created.Add(1) == 1 {
			return dead, nil
		}
		return live, nil
	})
	d.healFailureThreshold = 2
	for i := 0; i < 2; i++ {
		if conn, err := d.DialTCP(t.Context(), target); conn != nil || err == nil {
			t.Fatal("expected failed dial")
		}
	}
	if dead.closes.Load() != 0 {
		t.Fatal("client closed before failure threshold reached")
	}
	conn, err := d.DialTCP(t.Context(), target)
	if err != nil {
		t.Fatalf("healed dial failed: %v", err)
	}
	_ = conn.Close()
	if created.Load() != 2 || dead.closes.Load() != 1 {
		t.Fatalf("dead client not recreated: created=%d dead.closes=%d", created.Load(), dead.closes.Load())
	}
}

// Healing must never tear down a client that still owns a live stream.
func TestTCPTransportHealNeverKillsActiveStream(t *testing.T) {
	target := tcpTestTarget(t, 1)
	var created atomic.Int32
	client := &tcpTestClient{dial: func(_ context.Context, port uint16) (net.Conn, error) {
		if port == 8080 {
			return tcpNewTestConn(), nil
		}
		return nil, errors.New("dead")
	}}
	d := tcpTestDialer(t, 1, func(tailcat.Addr) (tailcatTCPClient, error) {
		created.Add(1)
		return client, nil
	})
	d.healFailureThreshold = 2
	stream, err := d.DialTCP(t.Context(), target)
	if err != nil {
		t.Fatal(err)
	}
	other := TransportTarget{Node: target.Node, Port: 9001}
	for i := 0; i < 3; i++ {
		if conn, err := d.DialTCP(t.Context(), other); conn != nil || err == nil {
			t.Fatal("expected failed dial")
		}
	}
	if created.Load() != 1 || client.closes.Load() != 0 {
		t.Fatal("healing recreated client while a stream was live")
	}
	_ = stream.Close()
	if conn, err := d.DialTCP(t.Context(), other); conn != nil || err == nil {
		t.Fatal("expected failed dial")
	}
	conn, err := d.DialTCP(t.Context(), target)
	if err != nil {
		t.Fatalf("dial after stream closed failed: %v", err)
	}
	_ = conn.Close()
	if created.Load() != 2 {
		t.Fatalf("client not recreated after stream closed: created=%d", created.Load())
	}
}

// A single transient failure below the threshold must not recreate the client.
func TestTCPTransportNoHealBelowThreshold(t *testing.T) {
	target := tcpTestTarget(t, 1)
	var created atomic.Int32
	client := &tcpTestClient{dial: func(context.Context, uint16) (net.Conn, error) {
		return nil, errors.New("transient")
	}}
	d := tcpTestDialer(t, 1, func(tailcat.Addr) (tailcatTCPClient, error) {
		created.Add(1)
		return client, nil
	})
	d.healFailureThreshold = 3
	if conn, err := d.DialTCP(t.Context(), target); conn != nil || err == nil {
		t.Fatal("expected failed dial")
	}
	if created.Load() != 1 || client.closes.Load() != 0 {
		t.Fatal("single failure triggered recreation")
	}
}

// Concurrent dials across a dead->live client transition must converge without
// races or panics (validated under -race).
func TestTCPTransportConcurrentHealConverges(t *testing.T) {
	target := tcpTestTarget(t, 1)
	var created atomic.Int32
	d := tcpTestDialer(t, 1, func(tailcat.Addr) (tailcatTCPClient, error) {
		n := created.Add(1)
		return &tcpTestClient{dial: func(context.Context, uint16) (net.Conn, error) {
			if n == 1 {
				return nil, errors.New("dead")
			}
			return tcpNewTestConn(), nil
		}}, nil
	})
	d.healFailureThreshold = 2
	var wg sync.WaitGroup
	var ok atomic.Int32
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 5; j++ {
				conn, err := d.DialTCP(t.Context(), target)
				if err == nil {
					ok.Add(1)
					_ = conn.Close()
				}
			}
		}()
	}
	wg.Wait()
	if ok.Load() == 0 || created.Load() < 2 {
		t.Fatalf("concurrent heal did not converge: ok=%d created=%d", ok.Load(), created.Load())
	}
}

// Stop at the exact dialCandidate -> dialPeer handoff. The connection is real
// but d.streams does not yet contain it. A failure and another dial must not
// retire its client. Exercise both cold and warm successes.
func TestTCPTransportHealBeforePublication(t *testing.T) {
	for _, mode := range []string{"cold", "warm"} {
		t.Run(mode, func(t *testing.T) {
			target := tcpTestTarget(t, 1)
			var created atomic.Int32
			first := &tcpTestClient{dial: func(_ context.Context, port uint16) (net.Conn, error) {
				if port != target.Port {
					return nil, errors.New("failed probe")
				}
				return tcpNewTestConn(), nil
			}}
			d := tcpTestDialer(t, 1, func(tailcat.Addr) (tailcatTCPClient, error) {
				if created.Add(1) == 1 {
					return first, nil
				}
				return &tcpTestClient{dial: first.dial}, nil
			})
			d.healFailureThreshold = 1
			addrs, err := d.validateTarget(target)
			if err != nil {
				t.Fatal(err)
			}
			dialAndClose := func() {
				t.Helper()
				conn, err := d.DialTCP(t.Context(), target)
				if err != nil {
					t.Fatal(err)
				}
				_ = conn.Close()
			}
			fail := func() {
				t.Helper()
				other := TransportTarget{Node: target.Node, Port: 9001}
				if conn, err := d.DialTCP(t.Context(), other); conn != nil || err == nil {
					t.Fatal("expected probe failure")
				}
			}
			if mode == "warm" {
				dialAndClose()
			}
			pending, err := d.dialCandidate(t.Context(), addrs[0], target.Port)
			if err != nil {
				t.Fatal(err)
			}
			defer pending.Close()
			fail()
			dialAndClose()
			if first.closes.Load() != 0 || created.Load() != 1 {
				t.Fatal("healer retired a client with an unpublished stream")
			}
			c := d.getCandidate(addrs[0])
			if got := c.active.Load(); got != 1 {
				t.Fatalf("active before publication = %d, want 1", got)
			}
			// A canceled handoff must release exactly once, before registration.
			_ = pending.Close()
			_ = pending.Close()
			if got := c.active.Load(); got != 0 {
				t.Fatalf("active after rollback = %d, want 0", got)
			}
			fail()
			dialAndClose()
			if first.closes.Load() != 1 || created.Load() != 2 {
				t.Fatal("healing did not resume after the reservation was released")
			}
		})
	}
}

// Hold the primary across the entire second request. In the cold case the
// waiter needs admission, in the stale case it needs existing dials to drain.
// Only a context-aware wait can spend the remaining budget on the fallback.
func TestTCPTransportCandidateWaitReservesFailover(t *testing.T) {
	for _, mode := range []string{"cold", "stale"} {
		t.Run(mode, func(t *testing.T) {
			multi := tcpTestTarget(t, 2)
			addrs, err := (&identity.IdentityVault{}).ParseCandidateAddrs(multi.Node)
			if err != nil || len(addrs) != 2 {
				t.Fatalf("expected two candidates, got %d, err=%v", len(addrs), err)
			}
			single := TransportTarget{Node: string(addrs[0]), Port: multi.Port}
			started, release := make(chan struct{}), make(chan struct{})
			primary := &tcpTestClient{dial: func(_ context.Context, port uint16) (net.Conn, error) {
				switch port {
				case 9001:
					close(started)
					<-release
				case 9002:
					return nil, errors.New("mark stale")
				}
				return tcpNewTestConn(), nil
			}}
			fallback := &tcpTestClient{dial: func(context.Context, uint16) (net.Conn, error) {
				return tcpNewTestConn(), nil
			}}
			d := tcpTestDialer(t, 2, func(addr tailcat.Addr) (tailcatTCPClient, error) {
				if addr == addrs[0] {
					return primary, nil
				}
				return fallback, nil
			})
			d.healFailureThreshold = 1
			var once sync.Once
			unblock := func() { once.Do(func() { close(release) }) }
			defer unblock()
			if mode == "stale" {
				warm, err := d.DialTCP(t.Context(), single)
				if err != nil {
					t.Fatal(err)
				}
				_ = warm.Close()
			}
			held := make(chan tcpDialResult, 1)
			go func() {
				conn, err := d.DialTCP(t.Context(), TransportTarget{Node: single.Node, Port: 9001})
				held <- tcpDialResult{conn, err}
			}()
			tcpAwait(t, started)
			if mode == "stale" {
				probe := TransportTarget{Node: single.Node, Port: 9002}
				probeCtx, cancel := context.WithTimeout(t.Context(), time.Second)
				defer cancel()
				if _, err := d.DialTCP(probeCtx, probe); err == nil || probeCtx.Err() != nil {
					t.Fatal("warm probe should fail immediately while another dial is running")
				}
			}
			before := primary.calls.Load()
			ctx, cancel := context.WithTimeout(t.Context(), 500*time.Millisecond)
			defer cancel()
			conn, err := d.DialTCP(ctx, multi)
			if err != nil {
				t.Fatalf("primary wait consumed fallback budget: %v", err)
			}
			_ = conn.Close()
			if primary.calls.Load() != before || primary.closes.Load() != 0 || fallback.calls.Load() != 1 {
				t.Fatal("waiter touched the busy primary or skipped the fallback")
			}
			unblock()
			r := tcpAwait(t, held)
			if r.err != nil {
				t.Fatal(r.err)
			}
			_ = r.conn.Close()
			// A late warm success must clear any stale decision made while
			// it was in flight. No timed-out waiter should retire this client.
			next, err := d.DialTCP(t.Context(), single)
			if err != nil {
				t.Fatal(err)
			}
			_ = next.Close()
			if primary.closes.Load() != 0 || primary.closeRace.Load() || primary.calls.Load() != before+1 {
				t.Fatal("successful primary was retired or dialed by an expired waiter")
			}
		})
	}
}

// Hold d.mu after the SDK starts, so dialPeer cannot publish the result.
// Cancel only once the stream owns a reservation. Calling dialPeer directly
// lets us wait for the worker itself, not just DialTCP's outer select.
func TestTCPTransportCancelBeforePublication(t *testing.T) {
	target := tcpTestTarget(t, 1)
	started, release := make(chan struct{}), make(chan struct{})
	raw := tcpNewTestConn()
	client := &tcpTestClient{dial: func(context.Context, uint16) (net.Conn, error) {
		close(started)
		<-release
		return raw, nil
	}}
	d := tcpTestDialer(t, 1, func(tailcat.Addr) (tailcatTCPClient, error) { return client, nil })
	addrs, err := d.validateTarget(target)
	if err != nil {
		t.Fatal(err)
	}
	c := d.getCandidate(addrs[0])
	peer := &tcpTransportPeer{candidates: addrs}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	unblock := sync.OnceFunc(func() { close(release) })
	defer unblock()
	done := make(chan tcpDialResult, 1)
	d.dials.Add(1)
	go func() {
		defer d.dials.Done()
		conn, err := d.dialPeer(ctx, peer, target.Port)
		done <- tcpDialResult{conn, err}
	}()
	tcpAwait(t, started)
	d.mu.Lock()
	unblock()
	limit := time.Now().Add(time.Second)
	for c.active.Load() == 0 && time.Now().Before(limit) {
		time.Sleep(time.Millisecond)
	}
	reserved := c.active.Load()
	cancel()
	d.mu.Unlock()
	r := tcpAwait(t, done)
	if reserved != 1 || r.conn != nil || !errors.Is(r.err, context.Canceled) {
		t.Fatalf("reservation=%d conn=%v err=%v", reserved, r.conn, r.err)
	}
	if raw.closes.Load() != 1 || c.active.Load() != 0 || len(d.streams) != 0 {
		t.Fatal("unpublished stream leaked, was closed twice or remained active")
	}
}
