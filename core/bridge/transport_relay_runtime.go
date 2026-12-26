package bridge

import (
	"context"
	"errors"
	"time"
)

// portRelayRuntime owns only the relay listeners and their TCP transport. Like
// the HTTP gateway it never borrows the JSONL multiplexer or its client identity.
type portRelayRuntime struct {
	relay  *PortRelay
	dialer *TailcatTCPDialer
	errors chan error
}

func (a *BridgeApp) startPortRelay() (*portRelayRuntime, error) {
	if a.RelayMap == "" {
		return nil, nil
	}
	peers, err := parseTransportPeers(a.GatewayPeers)
	if err != nil {
		return nil, err
	}
	mappings, err := parseRelayMappings(a.RelayMap)
	if err != nil {
		return nil, err
	}
	dialer := NewTailcatTCPDialer(a.Vault, 32)
	relay, err := NewPortRelay(RelayConfig{Peers: peers, Mappings: mappings, Logf: a.logf()}, dialer)
	if err != nil {
		_ = dialer.Close()
		return nil, err
	}
	if err := relay.Listen(); err != nil {
		_ = relay.Close(context.Background())
		_ = dialer.Close()
		return nil, errors.New("port relay listener unavailable")
	}
	for _, ln := range relay.listeners {
		a.logf()("mesh: TCP relay listening on %s", ln.Addr())
	}
	return &portRelayRuntime{relay: relay, dialer: dialer, errors: relay.errors}, nil
}

func (r *portRelayRuntime) Close() {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_ = r.relay.Close(ctx)
	_ = r.dialer.Close()
}
