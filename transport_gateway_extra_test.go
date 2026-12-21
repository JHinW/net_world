package main

import (
	"bufio"
	"context"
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

func mustReviewProxyURL(t *testing.T, raw string) *url.URL {
	t.Helper()
	u, err := url.Parse(raw)
	if err != nil {
		t.Fatal(err)
	}
	return u
}

type reviewDialer struct {
	mu       sync.Mutex
	upstream string
	targets  []TransportTarget
}

func (d *reviewDialer) DialTCP(ctx context.Context, target TransportTarget) (net.Conn, error) {
	d.mu.Lock()
	d.targets = append(d.targets, target)
	d.mu.Unlock()
	var nd net.Dialer
	return nd.DialContext(ctx, "tcp", d.upstream)
}

func TestGatewayReviewRequestedAliasPreserved(t *testing.T) {
	hostCh := make(chan string, 1)
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hostCh <- r.Host
		w.WriteHeader(http.StatusCreated)
		_, _ = io.WriteString(w, "ok")
	}))
	defer upstream.Close()
	upstreamAddr := strings.TrimPrefix(upstream.URL, "http://")
	raw := string(tailcat.NewPrivateKey().Public.Addr())
	dialer := &reviewDialer{upstream: upstreamAddr}
	gw, err := NewTransportGateway(GatewayConfig{
		Peers: map[string]string{"first": raw, "second": raw},
		Ports: []uint16{19110},
		Token: strings.Repeat("z", 32),
	}, dialer)
	if err != nil {
		t.Fatal(err)
	}
	defer gw.Close(context.Background())
	front := httptest.NewServer(gw)
	defer front.Close()
	conn, err := net.Dial("tcp", strings.TrimPrefix(front.URL, "http://"))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(3 * time.Second))
	_, err = fmt.Fprintf(conn, "GET http://second:19110/check HTTP/1.1\r\nHost: second:19110\r\nProxy-Authorization: Bearer %s\r\nConnection: close\r\n\r\n", strings.Repeat("z", 32))
	if err != nil {
		t.Fatal(err)
	}
	resp, err := http.ReadResponse(bufio.NewReader(conn), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("explicitly requested alias was not routed: %d", resp.StatusCode)
	}
	if host := <-hostCh; host != "127.0.0.1:19110" {
		t.Fatalf("upstream loopback Host policy was not applied: %q", host)
	}
	dialer.mu.Lock()
	defer dialer.mu.Unlock()
	if len(dialer.targets) != 1 || dialer.targets[0].Node != raw || dialer.targets[0].Port != 19110 {
		t.Fatalf("unexpected transport target: %+v", dialer.targets)
	}
}

func TestGatewayReviewIncompleteUploadReleasesAdmission(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		_, _ = io.WriteString(w, "upstream")
	}))
	defer upstream.Close()
	raw := string(tailcat.NewPrivateKey().Public.Addr())
	dialer := &reviewDialer{upstream: strings.TrimPrefix(upstream.URL, "http://")}
	gw, err := NewTransportGateway(GatewayConfig{
		Peers:          map[string]string{"node": raw},
		Ports:          []uint16{19110},
		Token:          strings.Repeat("q", 32),
		MaxConnections: 1,
		IdleTimeout:    120 * time.Millisecond,
	}, dialer)
	if err != nil {
		t.Fatal(err)
	}
	defer gw.Close(context.Background())
	front := httptest.NewServer(gw)
	defer front.Close()
	frontAddr := strings.TrimPrefix(front.URL, "http://")
	slow, err := net.Dial("tcp", frontAddr)
	if err != nil {
		t.Fatal(err)
	}
	defer slow.Close()
	_ = slow.SetDeadline(time.Now().Add(5 * time.Second))
	_, err = fmt.Fprintf(slow, "POST http://node:19110/upload HTTP/1.1\r\nHost: node:19110\r\nProxy-Authorization: Bearer %s\r\nContent-Length: 100\r\nConnection: close\r\n\r\npartial", strings.Repeat("q", 32))
	if err != nil {
		t.Fatal(err)
	}
	resp, err := http.ReadResponse(bufio.NewReader(slow), nil)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusBadGateway && resp.StatusCode != http.StatusGatewayTimeout {
		t.Fatalf("incomplete upload status: %d", resp.StatusCode)
	}
	// The stalled upload must not retain the single admission slot.
	next, err := http.NewRequest(http.MethodGet, "http://node:19110/health", nil)
	if err != nil {
		t.Fatal(err)
	}
	next.Header.Set("Proxy-Authorization", "Bearer "+strings.Repeat("q", 32))
	client := &http.Client{
		Timeout: 2 * time.Second,
		Transport: &http.Transport{
			Proxy: http.ProxyURL(mustReviewProxyURL(t, front.URL)),
		},
	}
	defer client.CloseIdleConnections()
	resp2, err := client.Do(next)
	if err != nil {
		t.Fatal(err)
	}
	defer resp2.Body.Close()
	if resp2.StatusCode != http.StatusOK {
		t.Fatalf("admission slot remained occupied: %d", resp2.StatusCode)
	}
}
