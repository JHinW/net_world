package bridge

import (
	"bytes"
	"encoding/json"
	"testing"

	"github.com/JHinW/net_world/core/framing"

	"tailscale.com/types/key"
)

func TestEmitInjectsProtocolVersion(t *testing.T) {
	var buf bytes.Buffer
	m := NewOutboundMultiplexer(nil, key.NodePrivate{}, &buf, func(string, ...any) {})
	m.Emit(map[string]any{"type": "error", "error": "x"})
	var evt map[string]any
	if err := json.Unmarshal(bytes.TrimSpace(buf.Bytes()), &evt); err != nil {
		t.Fatalf("emitted line not json: %v", err)
	}
	if evt["protocol_version"] != float64(framing.ProtocolVersion) {
		t.Fatalf("missing protocol_version: %v", evt)
	}
}
