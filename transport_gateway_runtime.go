package main

import (
	"context"
	"errors"
	"log"
	"net"
	"net/http"
	"time"
)

// gatewayRuntime owns only the new HTTP listener, handlers and TCP transport.
// It never borrows the JSONL multiplexer or its persisted client identity.
type gatewayRuntime struct {
	server  *http.Server
	gateway *TransportGateway
	dialer  *TailcatTCPDialer
	errors  chan error
}

func (a *BridgeApp) startTransportGateway() (*gatewayRuntime, error) {
	if a.GatewayListen == "" {
		return nil, nil
	}
	addr, err := gatewayListenAddress(a.GatewayListen)
	if err != nil {
		return nil, err
	}
	peers, err := parseGatewayPeers(a.GatewayPeers)
	if err != nil {
		return nil, err
	}
	ports, err := parseGatewayPorts(a.GatewayPorts)
	if err != nil {
		return nil, err
	}
	dialer := NewTailcatTCPDialer(a.Vault, 32)
	gateway, err := NewTransportGateway(GatewayConfig{Peers: peers, Ports: ports, Token: a.GatewayToken}, dialer)
	if err != nil {
		_ = dialer.Close()
		return nil, err
	}
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		_ = gateway.Close(context.Background())
		_ = dialer.Close()
		return nil, errors.New("transport gateway listener unavailable")
	}
	// net/http's built-in diagnostic may print a URL/capability or header on
	// malformed traffic. Do not pass any request-derived logs to the app logger.
	server := &http.Server{
		Handler: gateway, ReadHeaderTimeout: 10 * time.Second,
		IdleTimeout: 60 * time.Second, MaxHeaderBytes: 64 << 10,
		ErrorLog: log.New(discardGatewayLog{}, "", 0),
	}
	runtime := &gatewayRuntime{server: server, gateway: gateway, dialer: dialer, errors: make(chan error, 1)}
	go func() { runtime.errors <- server.Serve(ln) }()
	a.logf()("mesh: HTTP/CONNECT gateway listening on %s", addr)
	return runtime, nil
}

func (r *gatewayRuntime) Close() {
	// Close the server first, including slow request bodies and downstream HTTP
	// writers. Hijacked CONNECT sockets are separately owned by the gateway.
	_ = r.server.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_ = r.gateway.Close(ctx)
	_ = r.dialer.Close()
}

type discardGatewayLog struct{}

func (discardGatewayLog) Write(p []byte) (int, error) { return len(p), nil }
