package main

import (
	"bufio"
	"bytes"
	"encoding/json"
	"io"
	"strings"
	"testing"
	"testing/iotest"

	"tailscale.com/types/key"
)

func TestReadLineNormalAndPartialReads(t *testing.T) {
	src := "{\"a\":1}\n{\"b\":2}\n"
	r := bufio.NewReaderSize(iotest.OneByteReader(strings.NewReader(src)), 64)
	for _, want := range []string{"{\"a\":1}\n", "{\"b\":2}\n"} {
		got, err := ReadLine(r, MaxJSONLineBytes)
		if err != nil {
			t.Fatalf("unexpected err: %v", err)
		}
		if string(got) != want {
			t.Fatalf("got %q want %q", got, want)
		}
	}
	if _, err := ReadLine(r, MaxJSONLineBytes); err != io.EOF {
		t.Fatalf("want EOF, got %v", err)
	}
}

func TestReadLineLongerThanBufferUnderLimit(t *testing.T) {
	payload := "{\"x\":\"" + strings.Repeat("y", 200*1024) + "\"}\n"
	r := bufio.NewReaderSize(strings.NewReader(payload), 64*1024)
	got, err := ReadLine(r, MaxJSONLineBytes)
	if err != nil {
		t.Fatalf("unexpected err: %v", err)
	}
	if string(got) != payload {
		t.Fatalf("long line truncated: %d bytes", len(got))
	}
}

func TestReadLineOversizeReturnsSentinel(t *testing.T) {
	payload := strings.Repeat("z", 4096) + "\n"
	r := bufio.NewReaderSize(strings.NewReader(payload), 64)
	if _, err := ReadLine(r, 1024); err != ErrLineTooLong {
		t.Fatalf("want ErrLineTooLong, got %v", err)
	}
}

func TestDiscardLineResyncsTrustedStream(t *testing.T) {
	src := strings.Repeat("z", 4096) + "\n" + "{\"ok\":true}\n"
	r := bufio.NewReaderSize(strings.NewReader(src), 64)
	if _, err := ReadLine(r, 1024); err != ErrLineTooLong {
		t.Fatalf("want ErrLineTooLong, got %v", err)
	}
	if err := DiscardLine(r, MaxJSONLineBytes); err != nil {
		t.Fatalf("discard err: %v", err)
	}
	got, err := ReadLine(r, MaxJSONLineBytes)
	if err != nil || string(got) != "{\"ok\":true}\n" {
		t.Fatalf("resync failed: %q %v", got, err)
	}
}

func TestReadLineEOFWithoutNewline(t *testing.T) {
	r := bufio.NewReaderSize(strings.NewReader("{\"partial\":"), 64)
	if _, err := ReadLine(r, MaxJSONLineBytes); err != io.EOF {
		t.Fatalf("want EOF for trailing partial frame, got %v", err)
	}
}

func TestEmitInjectsProtocolVersion(t *testing.T) {
	var buf bytes.Buffer
	m := NewOutboundMultiplexer(nil, key.NodePrivate{}, &buf, func(string, ...any) {})
	m.Emit(map[string]any{"type": "error", "error": "x"})
	var evt map[string]any
	if err := json.Unmarshal(bytes.TrimSpace(buf.Bytes()), &evt); err != nil {
		t.Fatalf("emitted line not json: %v", err)
	}
	if evt["protocol_version"] != float64(ProtocolVersion) {
		t.Fatalf("missing protocol_version: %v", evt)
	}
}

func TestFramingStatsCountOversize(t *testing.T) {
	_, before := FramingStats()
	r := bufio.NewReaderSize(strings.NewReader(strings.Repeat("z", 2048)+"\n"), 64)
	_, _ = ReadLine(r, 1024)
	_, after := FramingStats()
	if after != before+1 {
		t.Fatalf("oversize counter not incremented: %d -> %d", before, after)
	}
}