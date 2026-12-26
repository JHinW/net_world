package bridge

import (
	"context"
	"io"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/JHinW/net_world/core/identity"

	"github.com/tailscale/tailcat"
)

type gatewayDeadlineSpy struct {
	net.Conn
	deadlines int
}

func (c *gatewayDeadlineSpy) SetDeadline(deadline time.Time) error {
	c.deadlines++
	return c.Conn.SetDeadline(deadline)
}
func (c *gatewayDeadlineSpy) SetReadDeadline(time.Time) error { panic("direction-only read deadline") }
func (c *gatewayDeadlineSpy) SetWriteDeadline(time.Time) error {
	panic("direction-only write deadline")
}

func TestGatewayActivityExtendsBothTunnelDirections(t *testing.T) {
	left, right := net.Pipe()
	defer left.Close()
	defer right.Close()
	spy := &gatewayDeadlineSpy{Conn: left}
	wrapped := &idleConn{Conn: spy, idle: time.Second}
	done := make(chan error, 1)
	go func() { _, err := right.Write([]byte{1}); done <- err }()
	if _, err := wrapped.Read(make([]byte, 1)); err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	go func() { _, err := io.ReadFull(right, make([]byte, 1)); done <- err }()
	if _, err := wrapped.Write([]byte{2}); err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if spy.deadlines != 2 {
		t.Fatal("each I/O must extend the whole connection idle deadline")
	}
}

func TestGatewayRuntimeDisabledByDefault(t *testing.T) {
	runtime, err := (&BridgeApp{}).startTransportGateway()
	if err != nil || runtime != nil {
		t.Fatal("default must not create a gateway")
	}
}

func TestGatewayListenRequiresLiteralLoopback(t *testing.T) {
	for _, addr := range []string{"0.0.0.0:19103", "192.0.2.1:19103", "localhost:19103", "127.0.0.1:0", "127.0.0.1:invalid", "127.0.0.1"} {
		if _, err := loopbackListenAddress(addr); err == nil {
			t.Errorf("unsafe listen accepted: %s", addr)
		}
	}
	for _, addr := range []string{"127.0.0.1:19103", "[::1]:19103"} {
		if _, err := loopbackListenAddress(addr); err != nil {
			t.Errorf("loopback rejected: %s", addr)
		}
	}
}

func TestGatewayRegistryParsersRejectUnsafeDefaults(t *testing.T) {
	for _, spec := range []string{"", "all", "0", "65536", "22-19110", "22,", "22,+80"} {
		if _, err := parseGatewayPorts(spec); err == nil {
			t.Errorf("ports accepted: %s", spec)
		}
	}
	for _, spec := range []string{"", "node", "node=", "=tc", "node=tc,node=tc"} {
		if _, err := parseTransportPeers(spec); err == nil {
			t.Error("invalid peer registry accepted")
		}
	}
	ports, err := parseGatewayPorts("22, 19110")
	if err != nil || len(ports) != 2 {
		t.Fatal("valid ports rejected")
	}
}

func TestGatewayRuntimeListenerConflictIsSanitized(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	raw := string(tailcat.NewPrivateKey().Public.Addr())
	app := &BridgeApp{Vault: identity.NewIdentityVault(""), GatewayListen: ln.Addr().String(), GatewayPeers: "peer=" + raw, GatewayPorts: "19110"}
	runtime, err := app.startTransportGateway()
	if err == nil || runtime != nil || strings.Contains(err.Error(), raw) {
		t.Fatal("listener conflict must fail without capability disclosure")
	}
}

func TestGatewayRuntimeStartStopDoesNotTouchMesh(t *testing.T) {
	probe, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := probe.Addr().String()
	probe.Close()
	app := &BridgeApp{Vault: identity.NewIdentityVault(""), GatewayListen: addr, GatewayPeers: "peer=" + string(tailcat.NewPrivateKey().Public.Addr()), GatewayPorts: "19110"}
	runtime, err := app.startTransportGateway()
	if err != nil {
		t.Fatal(err)
	}
	defer runtime.Close()
	client := &http.Client{Transport: &http.Transport{Proxy: nil}, Timeout: time.Second}
	defer client.CloseIdleConnections()
	resp, err := client.Get("http://" + addr + "/")
	if err != nil {
		t.Fatal(err)
	}
	io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("origin-form request must reach target validation without proxy authentication: %d", resp.StatusCode)
	}
	if resp.Header.Get("Proxy-Authenticate") != "" {
		t.Fatal("gateway must not issue a proxy authentication challenge")
	}
	runtime.Close()
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	if err := runtime.gateway.Close(ctx); err != nil {
		t.Fatal(err)
	}
	rebound, err := net.Listen("tcp", addr)
	if err != nil {
		t.Fatal("gateway listener was not released")
	}
	rebound.Close()
}
