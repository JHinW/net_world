package client

import (
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"github.com/JHinW/net_world/core/identity"
)

func TestStandaloneClientSSHProxyAndForwardParsing(t *testing.T) {
	vault := identity.NewIdentityVault("")
	sc := NewStandaloneClient(vault, "/tmp/my.client.private.json", nil)

	proxyCmd, err := sc.buildSSHProxyCommand("/usr/local/bin/mesh-bridge", "tcTestAddr123", "22")
	if err != nil {
		t.Fatalf("buildSSHProxyCommand failed: %v", err)
	}
	if !strings.Contains(proxyCmd, "connect") || !strings.Contains(proxyCmd, "tcTestAddr123") {
		t.Fatalf("unexpected proxy command: %s", proxyCmd)
	}

	host1 := shortSSHDestHost("tcTestAddr123")
	host2 := shortSSHDestHost("tcTestAddr123")
	if host1 != host2 || !strings.HasPrefix(host1, "tailcat-") {
		t.Fatalf("unexpected shortSSHDestHost: %s vs %s", host1, host2)
	}

	if p, err := validateSSHPortSpec("2222"); err != nil || p != "2222" {
		t.Fatalf("validateSSHPortSpec(2222) = %q, %v", p, err)
	}
	if p, err := validateSSHPortSpec("10.0.0.5"); err != nil || p != "10.0.0.5:22" {
		t.Fatalf("validateSSHPortSpec(10.0.0.5) = %q, %v", p, err)
	}

	m1, err := parseForwardMapping("127.0.0.1", "2222:22")
	if err != nil || m1.listenAddr != "127.0.0.1:2222" || m1.port != 22 {
		t.Fatalf("parseForwardMapping(2222:22) = %+v, %v", m1, err)
	}
	m2, err := parseForwardMapping("", "8080")
	if err != nil || m2.listenAddr != "127.0.0.1:8080" || m2.port != 8080 {
		t.Fatalf("parseForwardMapping(8080) = %+v, %v", m2, err)
	}
}

func TestRenderAndUpsertSSHConfig(t *testing.T) {
	tmp := t.TempDir()
	vault := identity.NewIdentityVault("https://derp.example.com/derpmap.json")
	serverKeyPath := filepath.Join(tmp, "srv.private.json")
	tcAddr, err := vault.GenerateServerKey(t.Context(), serverKeyPath, false, true)
	if err != nil {
		t.Fatalf("GenerateServerKey: %v", err)
	}

	sc := NewStandaloneClient(vault, "client-dev", nil)
	sc.SSHIdentityFile = "/Users/dev/.ssh/id_ed25519"

	block1, err := sc.RenderSSHConfigBlock("my-dev", "root@"+string(tcAddr), "22", "/usr/local/bin/net_world")
	if err != nil {
		t.Fatalf("RenderSSHConfigBlock: %v", err)
	}
	wantProxyCmd := "ProxyCommand '/usr/local/bin/net_world' '--client-key=client-dev' '--derpmap-url=https://derp.example.com/derpmap.json' 'connect' '" + string(tcAddr) + "' '22'"
	if runtime.GOOS == "windows" {
		wantProxyCmd = `ProxyCommand "/usr/local/bin/net_world" "--client-key=client-dev" "--derpmap-url=https://derp.example.com/derpmap.json" "connect" "` + string(tcAddr) + `" "22"`
	}
	for _, wantSub := range []string{
		"# BEGIN net_world:my-dev",
		"Host my-dev",
		"User root",
		wantProxyCmd,
		"IdentityFile /Users/dev/.ssh/id_ed25519",
		"# END net_world:my-dev",
	} {
		if !strings.Contains(block1, wantSub) {
			t.Fatalf("generated SSH config block missing %q:\n%s", wantSub, block1)
		}
	}

	cfgPath := filepath.Join(tmp, "ssh_config")
	if err := os.WriteFile(cfgPath, []byte("Host existing\n    HostName 10.0.0.1\n"), 0o600); err != nil {
		t.Fatalf("write initial ssh_config: %v", err)
	}

	if _, err := UpsertSSHConfigFile(cfgPath, "my-dev", block1); err != nil {
		t.Fatalf("UpsertSSHConfigFile insert: %v", err)
	}

	// Update with a new user and verify in-place replacement preserves existing host
	block2, err := sc.RenderSSHConfigBlock("my-dev", "ubuntu@"+string(tcAddr), "2222", "/usr/local/bin/net_world")
	if err != nil {
		t.Fatalf("RenderSSHConfigBlock update: %v", err)
	}
	if _, err := UpsertSSHConfigFile(cfgPath, "my-dev", block2); err != nil {
		t.Fatalf("UpsertSSHConfigFile update: %v", err)
	}

	finalRaw, err := os.ReadFile(cfgPath)
	if err != nil {
		t.Fatalf("read final ssh_config: %v", err)
	}
	finalStr := string(finalRaw)
	if !strings.Contains(finalStr, "Host existing") {
		t.Fatalf("existing Host entry lost:\n%s", finalStr)
	}
	if strings.Count(finalStr, "# BEGIN net_world:my-dev") != 1 {
		t.Fatalf("expected exactly 1 managed block, got:\n%s", finalStr)
	}
	if !strings.Contains(finalStr, "User ubuntu") || strings.Contains(finalStr, "User root") {
		t.Fatalf("expected updated block in ssh_config, got:\n%s", finalStr)
	}
}
