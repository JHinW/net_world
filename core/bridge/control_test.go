package bridge

import (
	"bufio"
	"bytes"
	"encoding/json"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/JHinW/net_world/core/framing"

	"tailscale.com/types/key"
)

func TestServeControlHelloAndOversizeDrop(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	go ServeControl(ln, nil, key.NodePrivate{}, func(string, ...any) {})

	conn, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(10 * time.Second))

	if _, err := conn.Write([]byte(`{"op":"hello","mux_id":"h1"}` + "\n")); err != nil {
		t.Fatal(err)
	}
	r := bufio.NewReader(conn)
	line, err := r.ReadString('\n')
	if err != nil {
		t.Fatal(err)
	}
	var evt map[string]any
	if err := json.Unmarshal([]byte(strings.TrimSpace(line)), &evt); err != nil {
		t.Fatal(err)
	}
	if evt["type"] != "hello" || evt["mux_id"] != "h1" || evt["protocol_version"] != float64(framing.ProtocolVersion) {
		t.Fatalf("bad hello: %v", evt)
	}

	if _, err := conn.Write(append(bytes.Repeat([]byte("z"), 9*1024*1024), '\n')); err != nil {
		t.Fatal(err)
	}
	if _, err := r.ReadString('\n'); err == nil {
		t.Fatal("expected connection drop after oversize frame")
	}
}
