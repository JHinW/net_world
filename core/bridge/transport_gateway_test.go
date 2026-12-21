package bridge

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/tailscale/tailcat"
)

const (
	gatewayTestProxyAuthorization = "Bearer legacy-proxy-secret"
	gatewayTestPort               = uint16(18080)
	gatewayTestWait               = 10 * time.Second
)

// Every successful test dial goes to an explicitly supplied loopback listener.
// In particular, this fake never resolves target.Node as an ordinary hostname.
type gatewayTestDialer struct {
	mu      sync.Mutex
	targets []TransportTarget
	conns   []net.Conn
	dial    func(context.Context, TransportTarget) (net.Conn, error)
}

func (d *gatewayTestDialer) DialTCP(ctx context.Context, target TransportTarget) (net.Conn, error) {
	d.mu.Lock()
	d.targets = append(d.targets, target)
	d.mu.Unlock()
	if d.dial == nil {
		return nil, errors.New("unexpected test dial")
	}
	conn, err := d.dial(ctx, target)
	if conn != nil {
		d.mu.Lock()
		d.conns = append(d.conns, conn)
		d.mu.Unlock()
	}
	return conn, err
}

func (d *gatewayTestDialer) calls() []TransportTarget {
	d.mu.Lock()
	defer d.mu.Unlock()
	return append([]TransportTarget(nil), d.targets...)
}

func (d *gatewayTestDialer) closeSockets() {
	d.mu.Lock()
	conns := append([]net.Conn(nil), d.conns...)
	d.mu.Unlock()
	for _, conn := range conns {
		_ = conn.Close()
	}
}

func gatewayTestConfig() (GatewayConfig, string) {
	node := string(tailcat.NewPrivateKey().Public.Addr())
	return GatewayConfig{
		Peers: map[string]string{"api": node},
		Ports: []uint16{gatewayTestPort},
	}, node
}

func gatewayTestLoopbackDial(address string) func(context.Context, TransportTarget) (net.Conn, error) {
	return func(ctx context.Context, _ TransportTarget) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, "tcp", address)
	}
}

func gatewayTestAwait[T any](t *testing.T, ch <-chan T, description string) T {
	t.Helper()
	timer := time.NewTimer(gatewayTestWait)
	defer timer.Stop()
	select {
	case value := <-ch:
		return value
	case <-timer.C:
		t.Fatalf("timed out waiting for %s", description)
		var zero T
		return zero
	}
}

func gatewayTestClose(t *testing.T, gateway *TransportGateway) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), gatewayTestWait)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- gateway.Close(ctx) }()
	select {
	case err := <-done:
		if err != nil {
			t.Errorf("Close: %v", err)
		}
	case <-ctx.Done():
		t.Error("Close did not finish within its context deadline")
	}
}

type gatewayTestHarness struct {
	gateway *TransportGateway
	server  *httptest.Server
	client  *http.Client
	done    chan struct{}
}

func gatewayTestStart(t *testing.T, cfg GatewayConfig, dialer *gatewayTestDialer) *gatewayTestHarness {
	t.Helper()
	gateway, err := NewTransportGateway(cfg, dialer)
	if err != nil {
		t.Fatalf("NewTransportGateway: %v", err)
	}
	var _ http.Handler = gateway
	h := &gatewayTestHarness{gateway: gateway, done: make(chan struct{}, 256)}
	h.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer func() { h.done <- struct{}{} }()
		gateway.ServeHTTP(w, r)
	}))
	proxyURL, err := url.Parse(h.server.URL)
	if err != nil {
		t.Fatal(err)
	}
	transport := &http.Transport{
		Proxy:             http.ProxyURL(proxyURL),
		DisableKeepAlives: true,
		DialContext:       (&net.Dialer{Timeout: gatewayTestWait}).DialContext,
	}
	h.client = &http.Client{
		Transport: transport,
		Timeout:   gatewayTestWait,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
	t.Cleanup(func() {
		gatewayTestClose(t, gateway)
		// Bound cleanup even if a failing implementation leaves sockets behind.
		dialer.closeSockets()
		transport.CloseIdleConnections()
		h.server.CloseClientConnections()
		h.server.Close()
	})
	return h
}

func gatewayTestRequest(t *testing.T, method, target string, body io.Reader) *http.Request {
	t.Helper()
	req, err := http.NewRequest(method, target, body)
	if err != nil {
		t.Fatal(err)
	}
	return req
}

func gatewayTestDo(t *testing.T, h *gatewayTestHarness, req *http.Request) (*http.Response, []byte) {
	t.Helper()
	resp, err := h.client.Do(req)
	if err != nil {
		t.Fatalf("%s %s: %v", req.Method, req.URL, err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read response: %v", err)
	}
	return resp, body
}

func gatewayTestAssertCalls(t *testing.T, dialer *gatewayTestDialer, node string, count int) {
	t.Helper()
	calls := dialer.calls()
	if len(calls) != count {
		t.Fatalf("dial calls = %v, want %d", calls, count)
	}
	for _, target := range calls {
		if target.Node != node || target.Port != gatewayTestPort {
			t.Errorf("dial target = %+v, want raw node %q port %d", target, node, gatewayTestPort)
		}
	}
}

// A single write carries both CONNECT headers and the early tunnel payload.
// The returned reader must be retained: it can already contain tunnel bytes.
func gatewayTestRaw(t *testing.T, h *gatewayTestHarness, wire []byte) (net.Conn, *bufio.Reader, *http.Response) {
	t.Helper()
	conn, err := net.DialTimeout("tcp", h.server.Listener.Addr().String(), gatewayTestWait)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	if err := conn.SetDeadline(time.Now().Add(gatewayTestWait)); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.Write(wire); err != nil {
		t.Fatal(err)
	}
	reader := bufio.NewReader(conn)
	resp, err := http.ReadResponse(reader, nil)
	if err != nil {
		t.Fatalf("read raw gateway response: %v", err)
	}
	return conn, reader, resp
}

func gatewayTestWire(method, target, extra string) []byte {
	return []byte(fmt.Sprintf("%s %s HTTP/1.1\r\nHost: api:%d\r\n%s\r\n",
		method, target, gatewayTestPort, extra))
}

func gatewayTestTCPServer(t *testing.T, handle func(*net.TCPConn)) string {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	var mu sync.Mutex
	var sockets []*net.TCPConn
	var closing bool
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			tcp := conn.(*net.TCPConn)
			mu.Lock()
			if closing {
				mu.Unlock()
				_ = tcp.Close()
				return
			}
			sockets = append(sockets, tcp)
			wg.Add(1)
			mu.Unlock()
			go func() {
				defer wg.Done()
				defer tcp.Close()
				_ = tcp.SetDeadline(time.Now().Add(gatewayTestWait))
				handle(tcp)
			}()
		}
	}()
	t.Cleanup(func() {
		mu.Lock()
		closing = true
		mu.Unlock()
		_ = listener.Close()
		mu.Lock()
		for _, conn := range sockets {
			_ = conn.Close()
		}
		mu.Unlock()
		done := make(chan struct{})
		go func() { wg.Wait(); close(done) }()
		gatewayTestAwait(t, done, "loopback TCP server exit")
	})
	return listener.Addr().String()
}

func TestTransportGatewayConfigValidation(t *testing.T) {
	tests := []struct {
		name   string
		change func(*GatewayConfig)
	}{
		{"nil peers", func(c *GatewayConfig) { c.Peers = nil }},
		{"empty peers", func(c *GatewayConfig) { c.Peers = map[string]string{} }},
		{"empty peer address", func(c *GatewayConfig) { c.Peers["api"] = "" }},
		{"invalid tc address", func(c *GatewayConfig) { c.Peers["api"] = "tc_PRIVATE_PEER_MARKER_invalid" }},
		{"DNS peer is not tc", func(c *GatewayConfig) { c.Peers["api"] = "example.invalid" }},
		{"IPv4 peer is not tc", func(c *GatewayConfig) { c.Peers["api"] = "127.0.0.1" }},
		{"IPv6 peer is not tc", func(c *GatewayConfig) { c.Peers["api"] = "::1" }},
		{"one invalid peer poisons map", func(c *GatewayConfig) { c.Peers["bad"] = "PRIVATE_PEER_MARKER" }},
		{"nil ports", func(c *GatewayConfig) { c.Ports = nil }},
		{"empty ports", func(c *GatewayConfig) { c.Ports = []uint16{} }},
		{"zero port", func(c *GatewayConfig) { c.Ports = []uint16{0} }},
		{"mixed zero port", func(c *GatewayConfig) { c.Ports = []uint16{gatewayTestPort, 0} }},
		{"negative capacity", func(c *GatewayConfig) { c.MaxConnections = -1 }},
		{"negative dial timeout", func(c *GatewayConfig) { c.DialTimeout = -time.Second }},
		{"negative header timeout", func(c *GatewayConfig) { c.ResponseHeaderTimeout = -time.Second }},
		{"negative idle timeout", func(c *GatewayConfig) { c.IdleTimeout = -time.Second }},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			cfg, _ := gatewayTestConfig()
			test.change(&cfg)
			dialer := &gatewayTestDialer{}
			gateway, err := NewTransportGateway(cfg, dialer)
			if gateway != nil {
				defer gatewayTestClose(t, gateway)
				t.Error("invalid configuration returned a usable gateway")
			}
			if err == nil {
				t.Fatal("invalid configuration accepted")
			}
			for _, secret := range []string{cfg.Peers["api"], cfg.Peers["bad"], "PRIVATE_PEER_MARKER"} {
				if secret != "" && strings.Contains(err.Error(), secret) {
					t.Errorf("configuration error disclosed private configuration: %q", err)
				}
			}
			if len(dialer.calls()) != 0 {
				t.Error("configuration validation dialed a peer")
			}
		})
	}
	t.Run("nil dialer", func(t *testing.T) {
		cfg, node := gatewayTestConfig()
		gateway, err := NewTransportGateway(cfg, nil)
		if gateway != nil {
			defer gatewayTestClose(t, gateway)
			t.Error("nil dialer returned a usable gateway")
		}
		if err == nil {
			t.Fatal("nil dialer accepted")
		}
		if strings.Contains(err.Error(), node) {
			t.Error("nil-dialer error disclosed private configuration")
		}
	})
	t.Run("no authentication configuration and zero defaults", func(t *testing.T) {
		cfg, _ := gatewayTestConfig()
		gateway, err := NewTransportGateway(cfg, &gatewayTestDialer{})
		if err != nil {
			t.Fatalf("valid config with zero-valued defaults: %v", err)
		}
		gatewayTestClose(t, gateway)
	})
}

func TestTransportGatewayHTTPPostAndHeaderIsolation(t *testing.T) {
	cfg, node := gatewayTestConfig()
	type observed struct {
		method, uri, host, body string
		header                  http.Header
		close                   bool
		err                     error
	}
	seen := make(chan observed, 2)
	// Use a raw response: Go's HTTP server and client both discard a
	// Connection header carrying close/nominated tokens in ways that can hide
	// the response hop-by-hop headers this test must exercise.
	upstream, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = upstream.Close() })
	go func() {
		conn, err := upstream.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		req, err := http.ReadRequest(bufio.NewReader(conn))
		if err != nil {
			seen <- observed{err: err}
			return
		}
		body, readErr := io.ReadAll(req.Body)
		_ = req.Body.Close()
		seen <- observed{req.Method, req.RequestURI, req.Host, string(body), req.Header.Clone(), req.Close, readErr}
		if readErr != nil {
			return
		}
		_, _ = io.WriteString(conn, "HTTP/1.1 201 Created\r\n"+
			"Connection: keep-alive, X-Hop-Response, X-Another-Hop\r\n"+
			"X-Hop-Response: strip-response\r\n"+
			"X-Another-Hop: strip-response-too\r\n"+
			"Keep-Alive: timeout=600\r\n"+
			"Proxy-Authenticate: Basic upstream-secret\r\n"+
			"Proxy-Authorization: Bearer upstream-secret\r\n"+
			"Proxy-Connection: keep-alive\r\n"+
			"Proxy-Custom: private-proxy-metadata\r\n"+
			"Forwarded: for=private\r\n"+
			"X-Forwarded-For: private\r\n"+
			"X-Forwarded-Host: private\r\n"+
			"X-Forwarded-Proto: private\r\n"+
			"X-Forwarded-Custom: private\r\n"+
			"Upgrade: h2c\r\n"+
			"Te: trailers\r\n"+
			"X-End-To-End: kept\r\n"+
			"Set-Cookie: session=destination; HttpOnly\r\n"+
			"Content-Length: 6\r\n\r\nposted")
	}()
	dialer := &gatewayTestDialer{dial: gatewayTestLoopbackDial(upstream.Addr().String())}
	h := gatewayTestStart(t, cfg, dialer)

	// Alias routing still resolves the exact dial target, while the upstream
	// Host matches the destination loopback origin policy.
	h.client.Transport.(*http.Transport).DisableKeepAlives = false
	for _, host := range []string{"api"} {
		target := fmt.Sprintf("http://%s:%d/a%%2Fb?x=one%%2Btwo&x=three", host, gatewayTestPort)
		payload := "{\"message\":\"body preserved\"}\x00\xff"
		req := gatewayTestRequest(t, http.MethodPost, target, strings.NewReader(payload))
		req.Header.Set("Authorization", "Bearer destination-only")
		req.Header.Set("Proxy-Authorization", gatewayTestProxyAuthorization)
		req.Header.Set("Content-Type", "application/octet-stream")
		req.Header.Set("Connection", "keep-alive, X-Hop-Request, X-Another-Hop")
		req.Header.Set("X-Hop-Request", "strip-request")
		req.Header.Set("X-Another-Hop", "strip-request-too")
		req.Header.Set("Keep-Alive", "timeout=600")
		req.Header.Set("Proxy-Connection", "keep-alive")
		req.Header.Set("Proxy-Authenticate", "private")
		req.Header.Set("Proxy-Custom", "private")
		req.Header.Set("Forwarded", "for=private")
		req.Header.Set("X-Forwarded-For", "private")
		req.Header.Set("X-Forwarded-Host", "private")
		req.Header.Set("X-Forwarded-Proto", "private")
		req.Header.Set("X-Forwarded-Custom", "private")
		req.Header.Set("Te", "trailers")
		req.Header.Set("X-End-To-End", "request-kept")
		resp, body := gatewayTestDo(t, h, req)
		if resp.StatusCode != http.StatusCreated || string(body) != "posted" {
			t.Fatalf("POST response = %d %q", resp.StatusCode, body)
		}
		got := gatewayTestAwait(t, seen, "upstream POST")
		if got.err != nil || got.method != http.MethodPost || got.uri != "/a%2Fb?x=one%2Btwo&x=three" ||
			got.host != fmt.Sprintf("127.0.0.1:%d", gatewayTestPort) || got.body != payload {
			t.Errorf("upstream POST changed: %+v", got)
		}
		if got.header.Get("Authorization") != "Bearer destination-only" ||
			got.header.Get("X-End-To-End") != "request-kept" || got.header.Get("Content-Type") != "application/octet-stream" {
			t.Errorf("end-to-end request headers changed: %v", got.header)
		}
		if !got.close {
			t.Error("upstream HTTP keepalive was not disabled")
		}
		for _, headers := range []http.Header{got.header, resp.Header} {
			for name, values := range headers {
				lower := strings.ToLower(name)
				if strings.HasPrefix(lower, "proxy-") || lower == "forwarded" || strings.HasPrefix(lower, "x-forwarded-") ||
					lower == "keep-alive" || lower == "te" || lower == "upgrade" || lower == "trailer" ||
					lower == "x-hop-request" || lower == "x-hop-response" || lower == "x-another-hop" {
					t.Errorf("unsanitized header %s: %v", name, values)
				}
				if strings.Contains(strings.Join(values, ","), gatewayTestProxyAuthorization) {
					t.Errorf("local credential escaped into %s", name)
				}
			}
			// Connection: close may be regenerated legitimately for framing.
			if value := strings.ToLower(headers.Get("Connection")); strings.Contains(value, "x-hop") || strings.Contains(value, "keep-alive") {
				t.Errorf("upstream Connection tokens escaped: %q", value)
			}
		}
		if resp.Header.Get("X-End-To-End") != "kept" || resp.Header.Get("Set-Cookie") != "session=destination; HttpOnly" {
			t.Errorf("end-to-end response headers changed: %v", resp.Header)
		}
	}
	gatewayTestAssertCalls(t, dialer, node, 1)
}

func TestTransportGatewayDoesNotFollowRedirects(t *testing.T) {
	cfg, node := gatewayTestConfig()
	seen := make(chan string, 4)
	location := fmt.Sprintf("http://api:%d/redirect-destination?secret=destination", gatewayTestPort)
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seen <- r.RequestURI
		if r.URL.Path == "/start" {
			w.Header().Set("Location", location)
			w.WriteHeader(http.StatusFound)
			_, _ = w.Write([]byte("redirect body"))
			return
		}
		_, _ = w.Write([]byte("redirect was followed"))
	}))
	t.Cleanup(upstream.Close)
	dialer := &gatewayTestDialer{dial: gatewayTestLoopbackDial(upstream.Listener.Addr().String())}
	h := gatewayTestStart(t, cfg, dialer)
	resp, body := gatewayTestDo(t, h, gatewayTestRequest(t, http.MethodGet,
		fmt.Sprintf("http://api:%d/start", gatewayTestPort), nil))
	if resp.StatusCode != http.StatusFound || resp.Header.Get("Location") != location || string(body) != "redirect body" {
		t.Fatalf("redirect was not passed through: %d %v %q", resp.StatusCode, resp.Header, body)
	}
	if path := gatewayTestAwait(t, seen, "initial redirect request"); path != "/start" {
		t.Errorf("unexpected request %q", path)
	}
	select {
	case path := <-seen:
		t.Errorf("gateway followed redirect to %q", path)
	default:
	}
	gatewayTestAssertCalls(t, dialer, node, 1)
}

func TestTransportGatewayNoPostReplayOrHTTPConnectionReuse(t *testing.T) {
	cfg, node := gatewayTestConfig()
	type observation struct {
		method, body string
		close        bool
		err          error
	}
	seen := make(chan observation, 8)
	address := gatewayTestTCPServer(t, func(conn *net.TCPConn) {
		reader := bufio.NewReader(conn)
		for {
			req, err := http.ReadRequest(reader)
			if err != nil {
				return
			}
			body, err := io.ReadAll(req.Body)
			_ = req.Body.Close()
			seen <- observation{req.Method, string(body), req.Close, err}
			if req.Method == http.MethodPost {
				// The body reached its destination, but the response was lost.
				// Replaying it, even with an Idempotency-Key, is not permitted.
				return
			}
			if _, err := io.WriteString(conn, "HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok"); err != nil {
				return
			}
		}
	})
	dialer := &gatewayTestDialer{dial: gatewayTestLoopbackDial(address)}
	h := gatewayTestStart(t, cfg, dialer)
	// Do not let a frontend Connection: close accidentally hide upstream reuse.
	h.client.Transport.(*http.Transport).DisableKeepAlives = false
	target := fmt.Sprintf("http://api:%d/work", gatewayTestPort)
	resp, body := gatewayTestDo(t, h, gatewayTestRequest(t, http.MethodGet, target, nil))
	if resp.StatusCode != http.StatusOK || string(body) != "ok" {
		t.Fatalf("priming GET: %d %q", resp.StatusCode, body)
	}
	first := gatewayTestAwait(t, seen, "priming GET")
	if first.method != http.MethodGet || !first.close || first.err != nil {
		t.Errorf("priming request was not a one-shot connection: %+v", first)
	}
	req := gatewayTestRequest(t, http.MethodPost, target, strings.NewReader("side-effect-once"))
	// NewRequest supplies GetBody; this header makes the standard transport's
	// reused-connection retry path tempting unless upstream reuse is disabled.
	req.Header.Set("Idempotency-Key", "not-permission-to-replay")
	resp, body = gatewayTestDo(t, h, req)
	if resp.StatusCode != http.StatusBadGateway {
		t.Fatalf("lost POST response: status %d, body %q", resp.StatusCode, body)
	}
	post := gatewayTestAwait(t, seen, "single POST body")
	if post.method != http.MethodPost || post.body != "side-effect-once" || !post.close || post.err != nil {
		t.Errorf("POST changed or reused connection: %+v", post)
	}
	select {
	case extra := <-seen:
		t.Errorf("ambiguous POST replayed: %+v", extra)
	default:
	}
	gatewayTestAssertCalls(t, dialer, node, 2)
}

func TestTransportGatewaySSEFlushesEachEventAndPreservesLastEventID(t *testing.T) {
	cfg, node := gatewayTestConfig()
	next := make(chan struct{})
	finish := make(chan struct{})
	finished := make(chan struct{})
	lastID := make(chan string, 1)
	var nextOnce, finishOnce sync.Once
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer close(finished)
		lastID <- r.Header.Get("Last-Event-ID")
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, "id: 41\ndata: first\n\n")
		w.(http.Flusher).Flush()
		select {
		case <-next:
		case <-r.Context().Done():
			return
		}
		_, _ = io.WriteString(w, "id: 42\ndata: second\n\n")
		w.(http.Flusher).Flush()
		select {
		case <-finish:
		case <-r.Context().Done():
		}
	}))
	t.Cleanup(upstream.Close)
	dialer := &gatewayTestDialer{dial: gatewayTestLoopbackDial(upstream.Listener.Addr().String())}
	h := gatewayTestStart(t, cfg, dialer)
	t.Cleanup(func() {
		nextOnce.Do(func() { close(next) })
		finishOnce.Do(func() { close(finish) })
	})
	req := gatewayTestRequest(t, http.MethodGet, fmt.Sprintf("http://api:%d/events", gatewayTestPort), nil)
	req.Header.Set("Last-Event-ID", "resume-40")
	resp, err := h.client.Do(req)
	if err != nil {
		t.Fatalf("SSE headers were buffered until upstream completion: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK || !strings.HasPrefix(resp.Header.Get("Content-Type"), "text/event-stream") {
		t.Fatalf("SSE response: %d %v", resp.StatusCode, resp.Header)
	}
	if got := gatewayTestAwait(t, lastID, "Last-Event-ID"); got != "resume-40" {
		t.Errorf("Last-Event-ID = %q", got)
	}
	for i, expected := range []string{"id: 41\ndata: first\n\n", "id: 42\ndata: second\n\n"} {
		type readResult struct {
			data string
			err  error
		}
		read := make(chan readResult, 1)
		go func() {
			buf := make([]byte, len(expected))
			_, err := io.ReadFull(resp.Body, buf)
			read <- readResult{string(buf), err}
		}()
		got := gatewayTestAwait(t, read, "individually flushed SSE event")
		if got.err != nil || got.data != expected {
			t.Fatalf("SSE event = %q, err %v, want %q", got.data, got.err, expected)
		}
		select {
		case <-finished:
			t.Fatal("SSE test upstream finished before the event was observed")
		default:
		}
		if i == 0 {
			nextOnce.Do(func() { close(next) })
		}
	}
	finishOnce.Do(func() { close(finish) })
	if remaining, err := io.ReadAll(resp.Body); err != nil || len(remaining) != 0 {
		t.Errorf("SSE termination: %q, %v", remaining, err)
	}
	gatewayTestAwait(t, finished, "SSE upstream completion")
	gatewayTestAssertCalls(t, dialer, node, 1)
}

func TestTransportGatewayCONNECTBufferedBinaryAndClientHalfClose(t *testing.T) {
	for _, useAlias := range []bool{false, true} {
		t.Run(fmt.Sprintf("alias=%t", useAlias), func(t *testing.T) {
			cfg, node := gatewayTestConfig()
			early := []byte{0, 255, '\r', '\n', '\r', '\n', 128, 'A'}
			later := []byte{1, 0, 254, 'Z'}
			ack := []byte{255, 0, 'a', '\n'}
			final := []byte{128, 127, 0, 'f'}
			type result struct {
				early, later []byte
				err          error
			}
			seen := make(chan result, 1)
			address := gatewayTestTCPServer(t, func(conn *net.TCPConn) {
				first := make([]byte, len(early))
				if _, err := io.ReadFull(conn, first); err != nil {
					seen <- result{early: first, err: err}
					return
				}
				if _, err := conn.Write(ack); err != nil {
					seen <- result{early: first, err: err}
					return
				}
				rest, err := io.ReadAll(conn)
				if err == nil {
					_, err = conn.Write(final)
				}
				if err == nil {
					err = conn.CloseWrite()
				}
				seen <- result{first, rest, err}
			})
			dialer := &gatewayTestDialer{dial: gatewayTestLoopbackDial(address)}
			h := gatewayTestStart(t, cfg, dialer)
			host := node
			if useAlias {
				host = "api"
			}
			authority := fmt.Sprintf("%s:%d", host, gatewayTestPort)
			wire := append(gatewayTestWire(http.MethodConnect, authority, ""), early...)
			conn, reader, resp := gatewayTestRaw(t, h, wire)
			if resp.StatusCode != http.StatusOK {
				t.Fatalf("CONNECT status %d", resp.StatusCode)
			}
			gotAck := make([]byte, len(ack))
			if _, err := io.ReadFull(reader, gotAck); err != nil || !bytes.Equal(gotAck, ack) {
				t.Fatalf("early binary bytes lost or full duplex blocked: %x, %v", gotAck, err)
			}
			if _, err := conn.Write(later); err != nil {
				t.Fatal(err)
			}
			if err := conn.(*net.TCPConn).CloseWrite(); err != nil {
				t.Fatal(err)
			}
			gotFinal, err := io.ReadAll(reader)
			if err != nil || !bytes.Equal(gotFinal, final) {
				t.Fatalf("response after client half-close = %x, %v", gotFinal, err)
			}
			got := gatewayTestAwait(t, seen, "upstream binary exchange and EOF")
			if got.err != nil || !bytes.Equal(got.early, early) || !bytes.Equal(got.later, later) {
				t.Errorf("CONNECT bytes changed: %+v", got)
			}
			gatewayTestAssertCalls(t, dialer, node, 1)
		})
	}
}

func TestTransportGatewayCONNECTUpstreamHalfCloseKeepsClientWriteOpen(t *testing.T) {
	cfg, node := gatewayTestConfig()
	greeting := []byte{0, 255, 'h', 'i'}
	payload := []byte{128, 0, 'a', 'f', 't', 'e', 'r', '-', 'e', 'o', 'f'}
	type result struct {
		data []byte
		err  error
	}
	seen := make(chan result, 1)
	address := gatewayTestTCPServer(t, func(conn *net.TCPConn) {
		if _, err := conn.Write(greeting); err != nil {
			seen <- result{err: err}
			return
		}
		if err := conn.CloseWrite(); err != nil {
			seen <- result{err: err}
			return
		}
		data, err := io.ReadAll(conn)
		seen <- result{data, err}
	})
	dialer := &gatewayTestDialer{dial: gatewayTestLoopbackDial(address)}
	h := gatewayTestStart(t, cfg, dialer)
	conn, reader, resp := gatewayTestRaw(t, h,
		gatewayTestWire(http.MethodConnect, fmt.Sprintf("api:%d", gatewayTestPort), ""))
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("CONNECT status %d", resp.StatusCode)
	}
	got, err := io.ReadAll(reader)
	if err != nil || !bytes.Equal(got, greeting) {
		t.Fatalf("upstream half-close was not propagated: %x, %v", got, err)
	}
	if _, err := conn.Write(payload); err != nil {
		t.Fatalf("upstream EOF incorrectly closed client write direction: %v", err)
	}
	if err := conn.(*net.TCPConn).CloseWrite(); err != nil {
		t.Fatal(err)
	}
	upstream := gatewayTestAwait(t, seen, "client bytes after upstream half-close")
	if upstream.err != nil || !bytes.Equal(upstream.data, payload) {
		t.Errorf("opposite half of tunnel was closed prematurely: %x, %v", upstream.data, upstream.err)
	}
	gatewayTestAssertCalls(t, dialer, node, 1)
}

func TestTransportGatewayWithoutProxyAuthentication(t *testing.T) {
	for _, method := range []string{http.MethodGet, http.MethodConnect} {
		for _, test := range []struct {
			name, headers string
		}{
			{"missing", ""},
			{"legacy bearer", "Proxy-Authorization: " + gatewayTestProxyAuthorization + "\r\n"},
			{"wrong token", "Proxy-Authorization: Bearer wrong-secret\r\n"},
			{"Basic", "Proxy-Authorization: Basic legacy-secret\r\n"},
			{"empty bearer", "Proxy-Authorization: Bearer\r\n"},
			{"bare token", "Proxy-Authorization: legacy-secret\r\n"},
			{"extra token", "Proxy-Authorization: Bearer legacy-secret extra\r\n"},
			{"duplicate proxy auth", "Proxy-Authorization: " + gatewayTestProxyAuthorization + "\r\nProxy-Authorization: Bearer wrong-secret\r\n"},
		} {
			t.Run(method+"/"+test.name, func(t *testing.T) {
				cfg, node := gatewayTestConfig()
				seen := make(chan http.Header, 1)
				upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					seen <- r.Header.Clone()
					_, _ = io.WriteString(w, "forwarded")
				}))
				t.Cleanup(upstream.Close)
				dialer := &gatewayTestDialer{dial: gatewayTestLoopbackDial(upstream.Listener.Addr().String())}
				h := gatewayTestStart(t, cfg, dialer)
				target := fmt.Sprintf("api:%d", gatewayTestPort)
				headers := "Connection: close\r\nAuthorization: Bearer destination-only\r\n" + test.headers
				if method == http.MethodGet {
					target = "http://" + target + "/private"
				}
				wire := gatewayTestWire(method, target, headers)
				if method == http.MethodConnect {
					// Only tunnel payload, never CONNECT proxy headers, reaches the peer.
					wire = append(wire, []byte("GET /private HTTP/1.1\r\nHost: destination\r\nConnection: close\r\nAuthorization: Bearer destination-only\r\n\r\n")...)
				}
				_, reader, resp := gatewayTestRaw(t, h, wire)
				if resp.StatusCode != http.StatusOK || resp.Header.Get("Proxy-Authenticate") != "" {
					t.Fatalf("request without proxy authentication = %d %v", resp.StatusCode, resp.Header)
				}
				if method == http.MethodConnect {
					var err error
					resp, err = http.ReadResponse(reader, nil)
					if err != nil {
						t.Fatalf("read tunneled HTTP response: %v", err)
					}
				}
				defer resp.Body.Close()
				body, err := io.ReadAll(resp.Body)
				if err != nil || resp.StatusCode != http.StatusOK || string(body) != "forwarded" {
					t.Fatalf("forwarded response = %d %q, %v", resp.StatusCode, body, err)
				}
				got := gatewayTestAwait(t, seen, "upstream business authorization")
				if got.Get("Authorization") != "Bearer destination-only" {
					t.Errorf("business Authorization changed: %v", got)
				}
				if _, present := got["Proxy-Authorization"]; present {
					t.Errorf("legacy Proxy-Authorization reached upstream: %v", got)
				}
				gatewayTestAssertCalls(t, dialer, node, 1)
			})
		}
	}
}

func TestTransportGatewayRejectsMalformedTargetsAndHeaders(t *testing.T) {
	cfg, _ := gatewayTestConfig()
	dialer := &gatewayTestDialer{}
	h := gatewayTestStart(t, cfg, dialer)
	valid := fmt.Sprintf("http://api:%d/path", gatewayTestPort)
	tests := []struct {
		name, method, target, extra string
	}{
		{"origin form", "GET", "/path", ""},
		{"relative form", "GET", "api:18080/path", ""},
		{"https scheme", "GET", "https://api:18080/path", ""},
		{"ftp scheme", "GET", "ftp://api:18080/path", ""},
		{"missing host", "GET", "http:///path", ""},
		{"userinfo", "GET", "http://user:password@api:18080/path", ""},
		{"missing port", "GET", "http://api/path", ""},
		{"empty port", "GET", "http://api:/path", ""},
		{"zero port", "GET", "http://api:0/path", ""},
		{"out of range port", "GET", "http://api:65536/path", ""},
		{"negative port", "GET", "http://api:-1/path", ""},
		{"nonnumeric port", "GET", "http://api:notaport/path", ""},
		{"extra authority colon", "GET", "http://api:18080:18080/path", ""},
		{"fragment", "GET", "http://api:18080/path#fragment", ""},
		{"invalid escaping", "GET", "http://api:18080/%zz", ""},
		{"escaped alias", "GET", "http://%61pi:18080/path", ""},
		{"invalid header name", "GET", valid, "Bad Header: value\r\n"},
		{"duplicate Host", "GET", valid, "Host: another.invalid\r\n"},
		{"conflicting content lengths", "POST", valid, "Content-Length: 0\r\nContent-Length: 1\r\n"},
		{"WebSocket frontend", "GET", valid, "Connection: Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Version: 13\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n"},
		{"CONNECT missing port", "CONNECT", "api", ""},
		{"CONNECT zero port", "CONNECT", "api:0", ""},
		{"CONNECT out of range port", "CONNECT", "api:65536", ""},
		{"CONNECT nonnumeric port", "CONNECT", "api:bad", ""},
		{"CONNECT userinfo", "CONNECT", "user:password@api:18080", ""},
		{"CONNECT absolute URL", "CONNECT", "http://api:18080", ""},
		{"CONNECT path", "CONNECT", "api:18080/path", ""},
		{"CONNECT query", "CONNECT", "api:18080?x=1", ""},
		{"CONNECT fragment", "CONNECT", "api:18080#fragment", ""},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			_, _, resp := gatewayTestRaw(t, h, gatewayTestWire(test.method, test.target, test.extra))
			defer resp.Body.Close()
			if resp.StatusCode != http.StatusBadRequest {
				body, _ := io.ReadAll(resp.Body)
				t.Fatalf("malformed request status = %d, body %q", resp.StatusCode, body)
			}
		})
	}
	if calls := dialer.calls(); len(calls) != 0 {
		t.Fatalf("malformed requests reached dialer: %v", calls)
	}
}

func TestTransportGatewayExactRegistrationAndRawAddressCase(t *testing.T) {
	cfg, node := gatewayTestConfig()
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, "registered")
	}))
	t.Cleanup(upstream.Close)
	dialer := &gatewayTestDialer{dial: gatewayTestLoopbackDial(upstream.Listener.Addr().String())}
	h := gatewayTestStart(t, cfg, dialer)
	for _, host := range []string{node, "api"} {
		resp, body := gatewayTestDo(t, h, gatewayTestRequest(t, http.MethodGet,
			fmt.Sprintf("http://%s:%d/", host, gatewayTestPort), nil))
		if resp.StatusCode != http.StatusOK || string(body) != "registered" {
			t.Fatalf("registered target rejected: %d %q", resp.StatusCode, body)
		}
	}
	// Change an address payload letter, not the tc prefix. It must not be
	// normalized back to the registered cryptographic address.
	changed := []byte(node)
	flipped := false
	for i := 2; i < len(changed); i++ {
		if changed[i] >= 'A' && changed[i] <= 'Z' {
			changed[i] += 'a' - 'A'
			flipped = true
			break
		}
		if changed[i] >= 'a' && changed[i] <= 'z' {
			changed[i] -= 'a' - 'A'
			flipped = true
			break
		}
	}
	if !flipped {
		t.Fatal("generated tc address has no case-sensitive payload letter")
	}
	unregistered := []string{
		fmt.Sprintf("API:%d", gatewayTestPort),
		fmt.Sprintf("api.:%d", gatewayTestPort),
		fmt.Sprintf("%s:%d", changed, gatewayTestPort),
		fmt.Sprintf("%s:%d", tailcat.NewPrivateKey().Public.Addr(), gatewayTestPort),
		fmt.Sprintf("example.invalid:%d", gatewayTestPort),
		fmt.Sprintf("localhost:%d", gatewayTestPort),
		fmt.Sprintf("127.0.0.1:%d", gatewayTestPort),
		fmt.Sprintf("[::1]:%d", gatewayTestPort),
		"api:18081",
	}
	for _, authority := range unregistered {
		for _, method := range []string{http.MethodGet, http.MethodConnect} {
			t.Run(method+"/"+authority, func(t *testing.T) {
				target := authority
				if method == http.MethodGet {
					target = "http://" + authority + "/"
				}
				_, _, resp := gatewayTestRaw(t, h, gatewayTestWire(method, target, ""))
				defer resp.Body.Close()
				if resp.StatusCode != http.StatusForbidden {
					body, _ := io.ReadAll(resp.Body)
					t.Fatalf("unregistered target status = %d, body %q", resp.StatusCode, body)
				}
			})
		}
	}
	gatewayTestAssertCalls(t, dialer, node, 2)
}

func TestTransportGatewayIgnoresAmbientProxyRouting(t *testing.T) {
	cfg, node := gatewayTestConfig()
	proxyHits := make(chan string, 8)
	trap := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		proxyHits <- r.RequestURI
		w.WriteHeader(http.StatusTeapot)
	}))
	t.Cleanup(trap.Close)
	for _, name := range []string{"HTTP_PROXY", "http_proxy", "HTTPS_PROXY", "https_proxy", "ALL_PROXY", "all_proxy"} {
		t.Setenv(name, trap.URL)
	}
	t.Setenv("NO_PROXY", "")
	t.Setenv("no_proxy", "")
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, "mesh-only")
	}))
	t.Cleanup(upstream.Close)
	dialer := &gatewayTestDialer{dial: gatewayTestLoopbackDial(upstream.Listener.Addr().String())}
	h := gatewayTestStart(t, cfg, dialer)
	resp, body := gatewayTestDo(t, h, gatewayTestRequest(t, http.MethodGet,
		fmt.Sprintf("http://api:%d/", gatewayTestPort), nil))
	if resp.StatusCode != http.StatusOK || string(body) != "mesh-only" {
		t.Fatalf("ambient routing affected HTTP forwarding: %d %q", resp.StatusCode, body)
	}
	select {
	case target := <-proxyHits:
		t.Errorf("ambient HTTP proxy received %q", target)
	default:
	}
	gatewayTestAssertCalls(t, dialer, node, 1)
}

type gatewayTestTimeoutError struct{}

func (gatewayTestTimeoutError) Error() string   { return "PRIVATE_DIAL_TIMEOUT_MARKER" }
func (gatewayTestTimeoutError) Timeout() bool   { return true }
func (gatewayTestTimeoutError) Temporary() bool { return true }

func TestTransportGatewayDialErrorsAreSanitized(t *testing.T) {
	for _, test := range []struct {
		name string
		err  error
		code int
	}{
		{"generic", errors.New("PRIVATE_DIAL_MARKER dial tcp 127.0.0.1:43210"), http.StatusBadGateway},
		{"deadline", context.DeadlineExceeded, http.StatusGatewayTimeout},
		{"network timeout", gatewayTestTimeoutError{}, http.StatusGatewayTimeout},
	} {
		for _, method := range []string{http.MethodGet, http.MethodConnect} {
			t.Run(method+"/"+test.name, func(t *testing.T) {
				cfg, node := gatewayTestConfig()
				dialer := &gatewayTestDialer{dial: func(context.Context, TransportTarget) (net.Conn, error) {
					return nil, test.err
				}}
				h := gatewayTestStart(t, cfg, dialer)
				target := fmt.Sprintf("api:%d", gatewayTestPort)
				if method == http.MethodGet {
					target = "http://" + target + "/"
				}
				_, _, resp := gatewayTestRaw(t, h, gatewayTestWire(method, target, ""))
				defer resp.Body.Close()
				body, err := io.ReadAll(resp.Body)
				if err != nil || resp.StatusCode != test.code {
					t.Fatalf("dial failure response = %d %q, %v; want %d", resp.StatusCode, body, err, test.code)
				}
				wire := fmt.Sprint(resp.Header) + string(body)
				for _, secret := range []string{"PRIVATE_DIAL", "127.0.0.1:43210", gatewayTestProxyAuthorization, node} {
					if strings.Contains(wire, secret) {
						t.Errorf("dial error disclosed private detail %q", secret)
					}
				}
				gatewayTestAssertCalls(t, dialer, node, 1)
			})
		}
	}
}

func TestTransportGatewayConfiguredDialAndHeaderTimeouts(t *testing.T) {
	t.Run("dial context deadline", func(t *testing.T) {
		cfg, node := gatewayTestConfig()
		cfg.DialTimeout = 50 * time.Millisecond
		cancelled := make(chan error, 1)
		dialer := &gatewayTestDialer{dial: func(ctx context.Context, _ TransportTarget) (net.Conn, error) {
			<-ctx.Done()
			cancelled <- ctx.Err()
			return nil, ctx.Err()
		}}
		h := gatewayTestStart(t, cfg, dialer)
		resp, _ := gatewayTestDo(t, h, gatewayTestRequest(t, http.MethodGet,
			fmt.Sprintf("http://api:%d/", gatewayTestPort), nil))
		if resp.StatusCode != http.StatusGatewayTimeout {
			t.Fatalf("dial timeout status %d", resp.StatusCode)
		}
		if err := gatewayTestAwait(t, cancelled, "dial deadline cancellation"); !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("dial context ended with %v", err)
		}
		gatewayTestAssertCalls(t, dialer, node, 1)
	})
	for _, malformed := range []bool{false, true} {
		t.Run(fmt.Sprintf("headers/malformed=%t", malformed), func(t *testing.T) {
			cfg, node := gatewayTestConfig()
			cfg.ResponseHeaderTimeout = 50 * time.Millisecond
			closed := make(chan error, 1)
			address := gatewayTestTCPServer(t, func(conn *net.TCPConn) {
				req, err := http.ReadRequest(bufio.NewReader(conn))
				if err != nil {
					closed <- err
					return
				}
				_ = req.Body.Close()
				if malformed {
					_, _ = io.WriteString(conn, "PRIVATE_HEADER_MARKER not an HTTP status\r\n\r\n")
				}
				_, err = io.Copy(io.Discard, conn)
				closed <- err
			})
			dialer := &gatewayTestDialer{dial: gatewayTestLoopbackDial(address)}
			h := gatewayTestStart(t, cfg, dialer)
			resp, body := gatewayTestDo(t, h, gatewayTestRequest(t, http.MethodGet,
				fmt.Sprintf("http://api:%d/", gatewayTestPort), nil))
			want := http.StatusGatewayTimeout
			if malformed {
				want = http.StatusBadGateway
			}
			if resp.StatusCode != want {
				t.Fatalf("header failure = %d %q, want %d", resp.StatusCode, body, want)
			}
			for _, secret := range []string{"PRIVATE_HEADER_MARKER", address, node, gatewayTestProxyAuthorization} {
				if strings.Contains(fmt.Sprint(resp.Header)+string(body), secret) {
					t.Errorf("header error disclosed private detail %q", secret)
				}
			}
			if err := gatewayTestAwait(t, closed, "failed header connection closure"); err != nil {
				t.Errorf("upstream was not cleanly closed: %v", err)
			}
			gatewayTestAssertCalls(t, dialer, node, 1)
		})
	}
}

func TestTransportGatewayAdmissionAndRequestCancellation(t *testing.T) {
	cfg, node := gatewayTestConfig()
	cfg.MaxConnections = 1
	entered := make(chan struct{}, 1)
	cancelled := make(chan struct{}, 1)
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, "slot released")
	}))
	t.Cleanup(upstream.Close)
	var mu sync.Mutex
	first := true
	dialer := &gatewayTestDialer{dial: func(ctx context.Context, target TransportTarget) (net.Conn, error) {
		mu.Lock()
		block := first
		first = false
		mu.Unlock()
		if block {
			entered <- struct{}{}
			<-ctx.Done()
			cancelled <- struct{}{}
			return nil, ctx.Err()
		}
		return gatewayTestLoopbackDial(upstream.Listener.Addr().String())(ctx, target)
	}}
	h := gatewayTestStart(t, cfg, dialer)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	req := gatewayTestRequest(t, http.MethodGet, fmt.Sprintf("http://api:%d/", gatewayTestPort), nil).WithContext(ctx)
	requestDone := make(chan error, 1)
	go func() {
		resp, err := h.client.Do(req)
		if resp != nil {
			_ = resp.Body.Close()
		}
		requestDone <- err
	}()
	gatewayTestAwait(t, entered, "first admitted dial")
	// HTTP and CONNECT share the same admission budget, before any dial.
	for _, method := range []string{http.MethodGet, http.MethodConnect} {
		target := fmt.Sprintf("api:%d", gatewayTestPort)
		if method == http.MethodGet {
			target = "http://" + target + "/"
		}
		_, _, resp := gatewayTestRaw(t, h, gatewayTestWire(method, target, ""))
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusServiceUnavailable {
			t.Fatalf("exhausted gateway status %d", resp.StatusCode)
		}
		gatewayTestAwait(t, h.done, "rejected handler completion")
	}
	gatewayTestAssertCalls(t, dialer, node, 1)
	cancel()
	gatewayTestAwait(t, cancelled, "downstream cancellation reaching dialer")
	if err := gatewayTestAwait(t, requestDone, "cancelled HTTP request"); !errors.Is(err, context.Canceled) {
		t.Errorf("cancelled client returned %v", err)
	}
	gatewayTestAwait(t, h.done, "cancelled gateway handler exit")
	resp, body := gatewayTestDo(t, h, gatewayTestRequest(t, http.MethodGet,
		fmt.Sprintf("http://api:%d/", gatewayTestPort), nil))
	if resp.StatusCode != http.StatusOK || string(body) != "slot released" {
		t.Errorf("cancelled request did not release admission: %d %q", resp.StatusCode, body)
	}
	gatewayTestAssertCalls(t, dialer, node, 2)
}

func TestTransportGatewayDefaultsCap64AndDial10Seconds(t *testing.T) {
	cfg, node := gatewayTestConfig()
	type deadline struct {
		remaining time.Duration
		present   bool
	}
	entered := make(chan deadline, 64)
	dialer := &gatewayTestDialer{dial: func(ctx context.Context, _ TransportTarget) (net.Conn, error) {
		until, ok := ctx.Deadline()
		entered <- deadline{time.Until(until), ok}
		<-ctx.Done()
		return nil, ctx.Err()
	}}
	h := gatewayTestStart(t, cfg, dialer)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	completed := make(chan struct{}, 64)
	for i := 0; i < 64; i++ {
		req := gatewayTestRequest(t, http.MethodGet, fmt.Sprintf("http://api:%d/hold", gatewayTestPort), nil).WithContext(ctx)
		go func() {
			resp, _ := h.client.Do(req)
			if resp != nil {
				_ = resp.Body.Close()
			}
			completed <- struct{}{}
		}()
	}
	for i := 0; i < 64; i++ {
		got := gatewayTestAwait(t, entered, "default-capacity dial")
		if !got.present || got.remaining < 9*time.Second || got.remaining > 10*time.Second {
			t.Errorf("default dial deadline = %v (present=%t), want 10 seconds", got.remaining, got.present)
		}
	}
	resp, _ := gatewayTestDo(t, h, gatewayTestRequest(t, http.MethodGet,
		fmt.Sprintf("http://api:%d/overflow", gatewayTestPort), nil))
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("65th request status %d, want 503", resp.StatusCode)
	}
	gatewayTestAwait(t, h.done, "default-capacity rejection")
	gatewayTestAssertCalls(t, dialer, node, 64)
	cancel()
	for i := 0; i < 64; i++ {
		gatewayTestAwait(t, completed, "cancelled default-capacity client")
		gatewayTestAwait(t, h.done, "cancelled default-capacity handler")
	}
}

func TestTransportGatewayStreamingCancellationClosesUpstreamAndReleasesSlot(t *testing.T) {
	cfg, node := gatewayTestConfig()
	cfg.MaxConnections = 1
	cancelled := make(chan struct{})
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/events" {
			_, _ = io.WriteString(w, "free")
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, "data: live\n\n")
		w.(http.Flusher).Flush()
		<-r.Context().Done()
		close(cancelled)
	}))
	t.Cleanup(upstream.Close)
	dialer := &gatewayTestDialer{dial: gatewayTestLoopbackDial(upstream.Listener.Addr().String())}
	h := gatewayTestStart(t, cfg, dialer)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	req := gatewayTestRequest(t, http.MethodGet, fmt.Sprintf("http://api:%d/events", gatewayTestPort), nil).WithContext(ctx)
	resp, err := h.client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	first := make([]byte, len("data: live\n\n"))
	if _, err := io.ReadFull(resp.Body, first); err != nil {
		t.Fatal(err)
	}
	cancel()
	_ = resp.Body.Close()
	gatewayTestAwait(t, cancelled, "SSE upstream context cancellation")
	gatewayTestAwait(t, h.done, "cancelled streaming handler exit")
	resp, body := gatewayTestDo(t, h, gatewayTestRequest(t, http.MethodGet,
		fmt.Sprintf("http://api:%d/next", gatewayTestPort), nil))
	if resp.StatusCode != http.StatusOK || string(body) != "free" {
		t.Fatalf("stream cancellation retained slot: %d %q", resp.StatusCode, body)
	}
	gatewayTestAssertCalls(t, dialer, node, 2)
}

func TestTransportGatewayCloseCancelsInflightDialAndRejectsFutureWork(t *testing.T) {
	cfg, node := gatewayTestConfig()
	entered := make(chan struct{}, 1)
	cancelled := make(chan struct{}, 1)
	dialer := &gatewayTestDialer{dial: func(ctx context.Context, _ TransportTarget) (net.Conn, error) {
		entered <- struct{}{}
		<-ctx.Done()
		cancelled <- struct{}{}
		return nil, ctx.Err()
	}}
	h := gatewayTestStart(t, cfg, dialer)
	finished := make(chan struct{}, 1)
	req := gatewayTestRequest(t, http.MethodGet, fmt.Sprintf("http://api:%d/hold", gatewayTestPort), nil)
	go func() {
		resp, _ := h.client.Do(req)
		if resp != nil {
			_ = resp.Body.Close()
		}
		finished <- struct{}{}
	}()
	gatewayTestAwait(t, entered, "inflight dial before Close")
	gatewayTestClose(t, h.gateway)
	gatewayTestAwait(t, cancelled, "Close cancelling inflight dial")
	gatewayTestAwait(t, h.done, "inflight handler exit")
	gatewayTestAwait(t, finished, "inflight client release")
	for _, method := range []string{http.MethodGet, http.MethodConnect} {
		target := fmt.Sprintf("api:%d", gatewayTestPort)
		if method == http.MethodGet {
			target = "http://" + target + "/after-close"
		}
		_, _, resp := gatewayTestRaw(t, h, gatewayTestWire(method, target, ""))
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusServiceUnavailable {
			t.Errorf("closed gateway status = %d, want 503", resp.StatusCode)
		}
	}
	gatewayTestAssertCalls(t, dialer, node, 1)
	gatewayTestClose(t, h.gateway)
}

func TestTransportGatewayCloseReleasesHTTPAndCONNECTAndWaitsHandlers(t *testing.T) {
	cfg, node := gatewayTestConfig()
	cfg.MaxConnections = 2
	cfg.Ports = []uint16{gatewayTestPort, gatewayTestPort + 1}
	httpClosed := make(chan struct{})
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, "data: active\n\n")
		w.(http.Flusher).Flush()
		<-r.Context().Done()
		close(httpClosed)
	}))
	t.Cleanup(upstream.Close)
	tunnelEntered := make(chan struct{}, 1)
	tunnelClosed := make(chan error, 1)
	address := gatewayTestTCPServer(t, func(conn *net.TCPConn) {
		var first [1]byte
		if _, err := io.ReadFull(conn, first[:]); err != nil {
			tunnelClosed <- err
			return
		}
		tunnelEntered <- struct{}{}
		_, err := io.Copy(io.Discard, conn)
		tunnelClosed <- err
	})
	dialer := &gatewayTestDialer{dial: func(ctx context.Context, target TransportTarget) (net.Conn, error) {
		if target.Port == gatewayTestPort {
			return gatewayTestLoopbackDial(upstream.Listener.Addr().String())(ctx, target)
		}
		return gatewayTestLoopbackDial(address)(ctx, target)
	}}
	h := gatewayTestStart(t, cfg, dialer)
	resp, err := h.client.Do(gatewayTestRequest(t, http.MethodGet,
		fmt.Sprintf("http://api:%d/events", gatewayTestPort), nil))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	first := make([]byte, len("data: active\n\n"))
	if _, err := io.ReadFull(resp.Body, first); err != nil {
		t.Fatal(err)
	}
	conn, reader, connected := gatewayTestRaw(t, h, append(gatewayTestWire(http.MethodConnect,
		fmt.Sprintf("api:%d", gatewayTestPort+1), ""), byte(0)))
	if connected.StatusCode != http.StatusOK {
		t.Fatalf("CONNECT status %d", connected.StatusCode)
	}
	gatewayTestAwait(t, tunnelEntered, "active CONNECT upstream")
	gatewayTestClose(t, h.gateway)
	// The wrapper reports completion just after ServeHTTP returns; allow that
	// goroutine to run rather than racing Close's internal waiter.
	for i := 0; i < 2; i++ {
		gatewayTestAwait(t, h.done, "shutdown handler completion")
	}
	gatewayTestAwait(t, httpClosed, "Close releasing HTTP upstream")
	if err := gatewayTestAwait(t, tunnelClosed, "Close releasing CONNECT upstream"); err != nil {
		t.Errorf("CONNECT upstream closure: %v", err)
	}
	if data, err := io.ReadAll(reader); len(data) != 0 || err != nil {
		t.Errorf("CONNECT client not cleanly released: %x, %v", data, err)
	}
	_ = conn.Close()
	// A truncated chunked stream can legitimately end with unexpected EOF.
	if data, _ := io.ReadAll(resp.Body); len(data) != 0 {
		t.Errorf("unexpected HTTP data after Close: %q", data)
	}
	calls := dialer.calls()
	if len(calls) != 2 || calls[0].Node != node || calls[0].Port != gatewayTestPort ||
		calls[1].Node != node || calls[1].Port != gatewayTestPort+1 {
		t.Errorf("shutdown test dial targets: %v", calls)
	}
	gatewayTestClose(t, h.gateway)
}

func TestTransportGatewayCONNECTIdleTimeoutReleasesSocketAndAdmission(t *testing.T) {
	cfg, node := gatewayTestConfig()
	cfg.MaxConnections = 1
	cfg.IdleTimeout = 50 * time.Millisecond
	closed := make(chan error, 2)
	address := gatewayTestTCPServer(t, func(conn *net.TCPConn) {
		_, err := io.Copy(io.Discard, conn)
		closed <- err
	})
	dialer := &gatewayTestDialer{dial: gatewayTestLoopbackDial(address)}
	h := gatewayTestStart(t, cfg, dialer)
	for i := 0; i < 2; i++ {
		_, reader, resp := gatewayTestRaw(t, h,
			gatewayTestWire(http.MethodConnect, fmt.Sprintf("api:%d", gatewayTestPort), ""))
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("CONNECT after idle slot release: %d", resp.StatusCode)
		}
		if data, err := io.ReadAll(reader); len(data) != 0 || err != nil {
			t.Fatalf("idle tunnel did not close cleanly: %x, %v", data, err)
		}
		if err := gatewayTestAwait(t, closed, "idle upstream socket closure"); err != nil {
			t.Errorf("idle upstream socket error: %v", err)
		}
		gatewayTestAwait(t, h.done, "idle tunnel handler completion")
	}
	gatewayTestAssertCalls(t, dialer, node, 2)
}
