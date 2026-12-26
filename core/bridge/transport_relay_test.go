package bridge

import (
	"context"
	"errors"
	"io"
	"net"
	"testing"
	"time"

	"github.com/tailscale/tailcat"
)

const relayTestPort = uint16(15432)

func relayTestFreePort(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	_ = ln.Close()
	return addr
}

func relayTestConfig(t *testing.T, listen string) (RelayConfig, string) {
	t.Helper()
	node := string(tailcat.NewPrivateKey().Public.Addr())
	return RelayConfig{
		Peers:    map[string]string{"db": node},
		Mappings: []RelayMapping{{Listen: listen, Target: "db", Port: relayTestPort}},
	}, node
}

func relayTestStart(t *testing.T, cfg RelayConfig, dialer *gatewayTestDialer) *PortRelay {
	t.Helper()
	relay, err := NewPortRelay(cfg, dialer)
	if err != nil {
		t.Fatalf("NewPortRelay: %v", err)
	}
	if err := relay.Listen(); err != nil {
		t.Fatalf("Listen: %v", err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), gatewayTestWait)
		defer cancel()
		if err := relay.Close(ctx); err != nil {
			t.Errorf("Close: %v", err)
		}
		dialer.closeSockets()
	})
	return relay
}

func relayTestDial(t *testing.T, relay *PortRelay) net.Conn {
	t.Helper()
	conn, err := net.DialTimeout("tcp", relay.listeners[0].Addr().String(), gatewayTestWait)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	if err := conn.SetDeadline(time.Now().Add(gatewayTestWait)); err != nil {
		t.Fatal(err)
	}
	return conn
}

func relayTestAwaitDial(t *testing.T, dialer *gatewayTestDialer) {
	t.Helper()
	deadline := time.Now().Add(gatewayTestWait)
	for len(dialer.calls()) == 0 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if len(dialer.calls()) == 0 {
		t.Fatal("connection was not forwarded")
	}
}

func TestPortRelayConfigValidation(t *testing.T) {
	node := string(tailcat.NewPrivateKey().Public.Addr())
	base := func() RelayConfig {
		return RelayConfig{
			Peers:    map[string]string{"db": node},
			Mappings: []RelayMapping{{Listen: "127.0.0.1:15432", Target: "db", Port: relayTestPort}},
		}
	}
	tests := []struct {
		name   string
		change func(*RelayConfig)
	}{
		{"nil peers", func(c *RelayConfig) { c.Peers = nil }},
		{"no mappings", func(c *RelayConfig) { c.Mappings = nil }},
		{"unregistered target", func(c *RelayConfig) { c.Mappings[0].Target = "other" }},
		{"unregistered raw address", func(c *RelayConfig) {
			c.Mappings[0].Target = string(tailcat.NewPrivateKey().Public.Addr())
		}},
		{"zero port", func(c *RelayConfig) { c.Mappings[0].Port = 0 }},
		{"non-loopback listen", func(c *RelayConfig) { c.Mappings[0].Listen = "0.0.0.0:15432" }},
		{"hostname listen", func(c *RelayConfig) { c.Mappings[0].Listen = "localhost:15432" }},
		{"zero listen port", func(c *RelayConfig) { c.Mappings[0].Listen = "127.0.0.1:0" }},
		{"duplicate listen", func(c *RelayConfig) { c.Mappings = append(c.Mappings, c.Mappings[0]) }},
		{"negative limit", func(c *RelayConfig) { c.MaxConnections = -1 }},
		{"negative dial timeout", func(c *RelayConfig) { c.DialTimeout = -time.Second }},
		{"invalid peer address", func(c *RelayConfig) { c.Peers["db"] = "not-a-tc-address" }},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			cfg := base()
			test.change(&cfg)
			if _, err := NewPortRelay(cfg, &gatewayTestDialer{}); err == nil {
				t.Errorf("accepted invalid config: %s", test.name)
			}
		})
	}
	if _, err := NewPortRelay(base(), nil); err == nil {
		t.Error("accepted nil dialer")
	}
}

func TestParseRelayMappings(t *testing.T) {
	mappings, err := parseRelayMappings("127.0.0.1:15432=db:5432, [::1]:16379=db:6379")
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	if len(mappings) != 2 || mappings[0].Listen != "127.0.0.1:15432" ||
		mappings[0].Target != "db" || mappings[0].Port != 5432 ||
		mappings[1].Listen != "[::1]:16379" || mappings[1].Port != 6379 {
		t.Fatalf("unexpected mappings: %+v", mappings)
	}
	for _, spec := range []string{
		"", "127.0.0.1:15432", "127.0.0.1:15432=db", "127.0.0.1:15432=db:0",
		"127.0.0.1:15432=db:65536", "127.0.0.1:15432=db:5432-5433",
		"0.0.0.0:15432=db:5432", "localhost:15432=db:5432", "127.0.0.1:0=db:5432",
		"127.0.0.1:15432=:5432",
	} {
		if _, err := parseRelayMappings(spec); err == nil {
			t.Errorf("accepted invalid mapping spec %q", spec)
		}
	}
}

func TestPortRelayForwardsRawBytesBothDirections(t *testing.T) {
	upstream := gatewayTestTCPServer(t, func(conn *net.TCPConn) {
		buf := make([]byte, 4)
		if _, err := io.ReadFull(conn, buf); err != nil {
			return
		}
		_, _ = conn.Write(append([]byte("echo:"), buf...))
	})
	dialer := &gatewayTestDialer{dial: gatewayTestLoopbackDial(upstream)}
	cfg, node := relayTestConfig(t, relayTestFreePort(t))
	relay := relayTestStart(t, cfg, dialer)

	conn := relayTestDial(t, relay)
	if _, err := conn.Write([]byte("ping")); err != nil {
		t.Fatal(err)
	}
	reply := make([]byte, 9)
	if _, err := io.ReadFull(conn, reply); err != nil {
		t.Fatal(err)
	}
	if string(reply) != "echo:ping" {
		t.Fatalf("reply = %q", reply)
	}
	calls := dialer.calls()
	if len(calls) != 1 || calls[0].Node != node || calls[0].Port != relayTestPort {
		t.Fatalf("dial calls = %+v, want raw node %q port %d", calls, node, relayTestPort)
	}
}

func TestPortRelayPreservesClientHalfClose(t *testing.T) {
	upstream := gatewayTestTCPServer(t, func(conn *net.TCPConn) {
		request, err := io.ReadAll(conn)
		if err != nil {
			return
		}
		_, _ = conn.Write(append([]byte("got:"), request...))
		_ = conn.CloseWrite()
	})
	dialer := &gatewayTestDialer{dial: gatewayTestLoopbackDial(upstream)}
	cfg, _ := relayTestConfig(t, relayTestFreePort(t))
	relay := relayTestStart(t, cfg, dialer)

	conn := relayTestDial(t, relay).(*net.TCPConn)
	if _, err := conn.Write([]byte("request")); err != nil {
		t.Fatal(err)
	}
	if err := conn.CloseWrite(); err != nil {
		t.Fatal(err)
	}
	reply, err := io.ReadAll(conn)
	if err != nil {
		t.Fatal(err)
	}
	if string(reply) != "got:request" {
		t.Fatalf("reply = %q", reply)
	}
}

func TestPortRelayDialFailureClosesClient(t *testing.T) {
	dialer := &gatewayTestDialer{dial: func(context.Context, TransportTarget) (net.Conn, error) {
		return nil, errors.New("upstream unavailable")
	}}
	cfg, _ := relayTestConfig(t, relayTestFreePort(t))
	relay := relayTestStart(t, cfg, dialer)

	conn := relayTestDial(t, relay)
	if _, err := conn.Read(make([]byte, 1)); err == nil {
		t.Fatal("client must be closed when the remote dial fails")
	}
}

func TestPortRelayCapsConcurrentConnections(t *testing.T) {
	release := make(chan struct{})
	upstream := gatewayTestTCPServer(t, func(conn *net.TCPConn) {
		<-release
	})
	dialer := &gatewayTestDialer{dial: gatewayTestLoopbackDial(upstream)}
	cfg, _ := relayTestConfig(t, relayTestFreePort(t))
	cfg.MaxConnections = 1
	relay := relayTestStart(t, cfg, dialer)

	first := relayTestDial(t, relay)
	defer first.Close()
	relayTestAwaitDial(t, dialer)
	second := relayTestDial(t, relay)
	if _, err := second.Read(make([]byte, 1)); err == nil {
		t.Fatal("connection above the cap must be closed")
	}
	close(release)
}

func TestPortRelayIdleTimeoutClosesSilentTunnel(t *testing.T) {
	upstream := gatewayTestTCPServer(t, func(conn *net.TCPConn) {
		_, _ = io.Copy(io.Discard, conn)
	})
	dialer := &gatewayTestDialer{dial: gatewayTestLoopbackDial(upstream)}
	cfg, _ := relayTestConfig(t, relayTestFreePort(t))
	cfg.IdleTimeout = 150 * time.Millisecond
	relay := relayTestStart(t, cfg, dialer)

	conn := relayTestDial(t, relay)
	if _, err := conn.Read(make([]byte, 1)); err == nil {
		t.Fatal("idle tunnel must be closed")
	}
}

func TestPortRelayCloseDrainsAndStopsListening(t *testing.T) {
	upstream := gatewayTestTCPServer(t, func(conn *net.TCPConn) {
		_, _ = io.Copy(io.Discard, conn)
	})
	dialer := &gatewayTestDialer{dial: gatewayTestLoopbackDial(upstream)}
	cfg, _ := relayTestConfig(t, relayTestFreePort(t))
	relay, err := NewPortRelay(cfg, dialer)
	if err != nil {
		t.Fatal(err)
	}
	if err := relay.Listen(); err != nil {
		t.Fatal(err)
	}
	addr := relay.listeners[0].Addr().String()
	conn := relayTestDial(t, relay)

	ctx, cancel := context.WithTimeout(context.Background(), gatewayTestWait)
	defer cancel()
	if err := relay.Close(ctx); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if _, err := conn.Read(make([]byte, 1)); err == nil {
		t.Fatal("active tunnel must be closed on shutdown")
	}
	if _, err := net.DialTimeout("tcp", addr, time.Second); err == nil {
		t.Fatal("listener must stop accepting after Close")
	}
	dialer.closeSockets()
}

func TestPortRelayCloseCancelsInflightDial(t *testing.T) {
	dialer := &gatewayTestDialer{dial: func(ctx context.Context, _ TransportTarget) (net.Conn, error) {
		<-ctx.Done()
		return nil, ctx.Err()
	}}
	cfg, _ := relayTestConfig(t, relayTestFreePort(t))
	relay, err := NewPortRelay(cfg, dialer)
	if err != nil {
		t.Fatal(err)
	}
	if err := relay.Listen(); err != nil {
		t.Fatal(err)
	}
	conn := relayTestDial(t, relay)
	relayTestAwaitDial(t, dialer)

	ctx, cancel := context.WithTimeout(context.Background(), gatewayTestWait)
	defer cancel()
	if err := relay.Close(ctx); err != nil {
		t.Fatalf("Close must finish while a dial is in flight: %v", err)
	}
	if _, err := conn.Read(make([]byte, 1)); err == nil {
		t.Fatal("client must be closed when the in-flight dial is canceled")
	}
}

func TestPortRelayRejectsSecondListen(t *testing.T) {
	cfg, _ := relayTestConfig(t, relayTestFreePort(t))
	relay := relayTestStart(t, cfg, &gatewayTestDialer{})
	if err := relay.Listen(); err == nil {
		t.Fatal("second Listen must be rejected")
	}
}

func TestPortRelayListenConflictFailsStartup(t *testing.T) {
	occupied, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer occupied.Close()
	cfg, _ := relayTestConfig(t, occupied.Addr().String())
	relay, err := NewPortRelay(cfg, &gatewayTestDialer{})
	if err != nil {
		t.Fatal(err)
	}
	if err := relay.Listen(); err == nil {
		t.Fatal("expected listener conflict")
	}
	if len(relay.listeners) != 0 {
		t.Fatal("failed Listen must not leave listeners behind")
	}
	ctx, cancel := context.WithTimeout(context.Background(), gatewayTestWait)
	defer cancel()
	_ = relay.Close(ctx)
}

func TestPortRelayRuntimeDisabledByDefault(t *testing.T) {
	runtime, err := (&BridgeApp{}).startPortRelay()
	if err != nil || runtime != nil {
		t.Fatal("default must not create a relay")
	}
}

func TestPortRelayRuntimeStartsAndCloses(t *testing.T) {
	node := string(tailcat.NewPrivateKey().Public.Addr())
	app := &BridgeApp{
		GatewayPeers: "db=" + node,
		RelayMap:     relayTestFreePort(t) + "=db:5432",
	}
	runtime, err := app.startPortRelay()
	if err != nil {
		t.Fatalf("startPortRelay: %v", err)
	}
	if runtime == nil {
		t.Fatal("expected a running relay")
	}
	addr := runtime.relay.listeners[0].Addr().String()
	runtime.Close()
	if _, err := net.DialTimeout("tcp", addr, time.Second); err == nil {
		t.Fatal("relay listener must stop after Close")
	}
}

func TestPortRelayRuntimeRejectsInvalidConfig(t *testing.T) {
	node := string(tailcat.NewPrivateKey().Public.Addr())
	for _, app := range []*BridgeApp{
		{RelayMap: "127.0.0.1:15432=db:5432"},
		{GatewayPeers: "db=" + node, RelayMap: "0.0.0.0:15432=db:5432"},
		{GatewayPeers: "db=" + node, RelayMap: "127.0.0.1:15432=other:5432"},
	} {
		if _, err := app.startPortRelay(); err == nil {
			t.Errorf("accepted invalid relay config: peers=%q map=%q", app.GatewayPeers, app.RelayMap)
		}
	}
}
