package bridge

import (
	"bytes"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"tailscale.com/types/key"
)

func TestBuildVersionPropagatesToHealthAndHello(t *testing.T) {
	previous := BuildVersion
	t.Cleanup(func() { SetBuildVersion(previous) })
	SetBuildVersion("test-core-refactor")
	registry := NewAppRegistry("test", 1, time.Second, nil)
	health := registry.LayeredHealth()
	if health["bridge"].(map[string]any)["version"] != BuildVersion || health["transport_report"].(map[string]any)["version"] != BuildVersion {
		t.Fatal("registry health did not use configured build version")
	}
	endpoint := NewBridgeEndpoint("test-only", nil, nil)
	if endpoint.health()["transport_report"].(map[string]any)["version"] != BuildVersion {
		t.Fatal("endpoint health did not use configured build version")
	}
	var output bytes.Buffer
	mux := NewOutboundMultiplexer(nil, key.NodePrivate{}, &output, nil)
	defer mux.CloseAll()
	mux.ServeStdio(strings.NewReader("{\"op\":\"hello\"}\n"))
	var hello map[string]any
	if err := json.Unmarshal(bytes.TrimSpace(output.Bytes()), &hello); err != nil {
		t.Fatal(err)
	}
	if hello["version"] != BuildVersion {
		t.Fatal("mux hello did not use configured build version")
	}
	SetBuildVersion("")
	if BuildVersion != DefaultBuildVersion {
		t.Fatal("empty build version did not restore development default")
	}
}
