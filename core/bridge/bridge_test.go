package bridge

import (
	"bytes"
	"encoding/json"
	"strings"
	"testing"

	"github.com/JHinW/net_world/core/identity"
)

func TestOutboundMultiplexerMissingAddrReturnsErrorWithMuxID(t *testing.T) {
	vault := identity.NewIdentityVault("")
	clientKey, _ := vault.LoadClientKey("new")
	var outBuf bytes.Buffer
	mux := NewOutboundMultiplexer(vault, clientKey, &outBuf, nil)

	in := strings.NewReader(`{"mux_id":"m-42","op":"ping","tc_addr":""}` + "\n")
	mux.ServeStdio(in)

	// Wait briefly for the spawned goroutine to emit
	for range 50 {
		if outBuf.Len() > 0 {
			break
		}
	}
	line := strings.TrimSpace(outBuf.String())
	if line == "" {
		t.Fatal("expected error JSON line from multiplexer")
	}
	var resp map[string]any
	if err := json.Unmarshal([]byte(line), &resp); err != nil {
		t.Fatalf("invalid JSON response: %v", err)
	}
	if resp["mux_id"] != "m-42" || resp["type"] != "error" {
		t.Fatalf("unexpected response: %+v", resp)
	}
}

func TestParseServedPorts(t *testing.T) {
	// Default empty spec: SSH (22), LocalPort (19100) and the bridge endpoint (19101)
	ranges, allows := parseServedPorts(19100, "builtin", "")
	if len(ranges) != 3 || allows(18733) {
		t.Fatalf("expected only 22, 19100 and 19101 when empty, got ranges=%+v, allows(18733)=%v", ranges, allows(18733))
	}
	seen := map[uint16]bool{}
	for _, r := range ranges {
		if r.First == r.Last {
			seen[r.First] = true
		}
	}
	if !seen[22] || !seen[19100] || !seen[19101] {
		t.Fatalf("expected served ports 22,19100,19101, got %+v", ranges)
	}

	// Single and range ports in TAILCAT_SERVE_PORTS
	ranges, allows = parseServedPorts(19100, "builtin", "18733, 8080-8082")
	if len(ranges) != 5 {
		t.Fatalf("expected 5 port ranges, got %+v", ranges)
	}
	if !allows(18733) || !allows(8080) || !allows(8081) || !allows(8082) || allows(9090) {
		t.Fatalf("unexpected port matcher behavior for '18733, 8080-8082'")
	}

	// "all" mode
	ranges, allows = parseServedPorts(19100, "builtin", "all")
	if len(ranges) != 1 || ranges[0].First != 1 || ranges[0].Last != 65535 || !allows(18733) {
		t.Fatalf("unexpected 'all' port range: %+v", ranges)
	}
}

func TestNormalizeSSHMode(t *testing.T) {
	if got := normalizeSSHMode(""); got != "builtin" {
		t.Fatalf("expected default builtin, got %s", got)
	}
	if got := normalizeSSHMode("local"); got != "local" {
		t.Fatalf("expected local, got %s", got)
	}
	if got := normalizeSSHMode("off"); got != "off" {
		t.Fatalf("expected off, got %s", got)
	}

}
