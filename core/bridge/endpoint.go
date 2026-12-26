package bridge

import (
	"bufio"
	"crypto/subtle"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/JHinW/net_world/core/framing"

	"tailscale.com/types/logger"
)

// BridgeEndpointPort is the standard bridge-owned inbound endpoint (JSONL + HTTP).
const BridgeEndpointPort uint16 = 19101

const maxHTTPBodyBytes int = framing.MaxJSONLineBytes

type endpointConn struct {
	conn    net.Conn
	writeMu sync.Mutex
}

func (c *endpointConn) send(obj map[string]any) error {
	raw, err := json.Marshal(obj)
	if err != nil {
		return err
	}
	raw = append(raw, '\n')
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	_ = c.conn.SetWriteDeadline(time.Now().Add(5 * time.Second))
	_, err = c.conn.Write(raw)
	return err
}

// BridgeEndpoint [Infrastructure Layer] serves the bridge-owned standard mesh endpoint:
// JSONL (ping/drain/task) and HTTP (/mesh/v1/health, /mesh/v1/task), authenticated with
// MESH_SHARED_TOKEN and backed by the registered AppLink via AppRegistry.
type BridgeEndpoint struct {
	token    string
	registry *AppRegistry
	logf     logger.Logf
	readIdle time.Duration
}

func NewBridgeEndpoint(token string, registry *AppRegistry, logf logger.Logf) *BridgeEndpoint {
	if logf == nil {
		logf = logger.Discard
	}
	return &BridgeEndpoint{
		token:    strings.TrimSpace(token),
		registry: registry,
		logf:     logf,
		readIdle: 180 * time.Second,
	}
}

func (e *BridgeEndpoint) authorized(provided string) bool {
	expected := strings.TrimSpace(e.token)
	if expected == "" {
		return false
	}
	return subtle.ConstantTimeCompare([]byte(strings.TrimSpace(provided)), []byte(expected)) == 1
}

func (e *BridgeEndpoint) nodeID() string {
	if e.registry != nil {
		return e.registry.nodeIDValue()
	}
	return "bridge"
}

func (e *BridgeEndpoint) health() map[string]any {
	if e.registry != nil {
		return e.registry.LayeredHealth()
	}
	return map[string]any{
		"ok":                  true,
		"node_id":             "bridge",
		"app":                 "unknown",
		"maintenance_capable": true,
		"transport":           "up",
		"transport_report": map[string]any{
			"mode":    "bridge_endpoint",
			"version": BuildVersion,
			"port":    int(BridgeEndpointPort),
		},
	}
}

// HandleConn serves one inbound peer connection (JSONL or HTTP).
func (e *BridgeEndpoint) HandleConn(conn net.Conn) {
	defer conn.Close()
	ec := &endpointConn{conn: conn}
	br := bufio.NewReaderSize(conn, 64*1024)

	_ = conn.SetReadDeadline(time.Now().Add(e.readIdle))
	firstRaw, err := framing.ReadLine(br, maxHTTPBodyBytes)
	if err != nil {
		if err == framing.ErrLineTooLong {
			_ = ec.send(map[string]any{"type": "error", "error": "frame_too_large", "protocol_version": framing.ProtocolVersion})
		}
		return
	}
	firstLine := strings.TrimSpace(string(firstRaw))
	if firstLine == "" {
		return
	}
	if strings.HasPrefix(firstLine, "{") {
		e.serveJSONL(ec, br, firstLine)
		return
	}
	e.serveHTTP(ec, br, firstLine)
}

func (e *BridgeEndpoint) emitTo(ec *endpointConn, evt map[string]any) {
	out := make(map[string]any, len(evt)+2)
	for k, v := range evt {
		out[k] = v
	}
	if _, ok := out["node"]; !ok {
		out["node"] = e.nodeID()
	}
	if _, ok := out["protocol_version"]; !ok {
		out["protocol_version"] = framing.ProtocolVersion
	}
	_ = ec.send(out)
}

func (e *BridgeEndpoint) serveJSONL(ec *endpointConn, br *bufio.Reader, firstLine string) {
	currentLine := firstLine
	for currentLine != "" {
		var msg map[string]any
		if err := json.Unmarshal([]byte(currentLine), &msg); err != nil {
			framing.RecordBadLine()
			e.emitTo(ec, map[string]any{"type": "error", "error": "invalid_json"})
			return
		}
		op, _ := msg["op"].(string)
		token, _ := msg["token"].(string)
		if !e.authorized(token) {
			e.emitTo(ec, map[string]any{"type": "error", "error": "unauthorized"})
			return
		}
		switch op {
		case "ping":
			e.emitTo(ec, map[string]any{"type": "pong", "node": e.nodeID(), "health": e.health()})
		case "hello":
			bad, over := framing.FramingStats()
			e.emitTo(ec, map[string]any{
				"type":             "hello",
				"version":          BuildVersion,
				"protocol_version": framing.ProtocolVersion,
				"bad_lines":        bad,
				"oversize_lines":   over,
			})
		case "drain":
			if e.registry == nil {
				e.emitTo(ec, map[string]any{"type": "error", "error": ErrAppUnavailable.Error()})
			} else {
				timeout := 300.0
				if t, ok := msg["timeout"].(float64); ok {
					timeout = t
				}
				reason, _ := msg["reason"].(string)
				if reason == "" {
					reason = "服务正在升级重启"
				}
				resp, err := e.registry.SubmitDrain(timeout, reason)
				if err != nil {
					e.emitTo(ec, map[string]any{"type": "error", "error": err.Error()})
				} else {
					out := map[string]any{"type": "drain_result", "node": e.nodeID()}
					for k, v := range resp {
						out[k] = v
					}
					e.emitTo(ec, out)
				}
			}
		case "task":
			envelope, _ := msg["envelope"].(map[string]any)
			if envelope == nil {
				e.emitTo(ec, map[string]any{"type": "error", "error": "missing_envelope"})
			} else if e.registry == nil {
				e.emitTo(ec, map[string]any{"type": "error", "task_id": envelope["task_id"], "error": ErrAppUnavailable.Error()})
			} else {
				e.registry.SubmitTask(envelope, func(evt map[string]any) {
					e.emitTo(ec, evt)
				})
			}
		default:
			e.emitTo(ec, map[string]any{"type": "error", "error": "unknown_op:" + op})
		}

		_ = ec.conn.SetReadDeadline(time.Now().Add(e.readIdle))
		nextRaw, err := framing.ReadLine(br, maxHTTPBodyBytes)
		if err != nil {
			if err == framing.ErrLineTooLong {
				e.logf("mesh endpoint: oversized peer frame, dropping connection")
				framing.RecordBadLine()
			}
			return
		}
		currentLine = strings.TrimSpace(string(nextRaw))
	}
}

func (e *BridgeEndpoint) serveHTTP(ec *endpointConn, br *bufio.Reader, requestLine string) {
	parts := strings.Fields(requestLine)
	method := "GET"
	path := "/"
	if len(parts) > 0 {
		method = strings.ToUpper(parts[0])
	}
	if len(parts) > 1 {
		path = strings.TrimRight(parts[1], "/")
	}
	headers := map[string]string{}
	for {
		line, err := framing.ReadLine(br, 64*1024)
		if err != nil {
			return
		}
		trimmed := strings.TrimSpace(string(line))
		if trimmed == "" {
			break
		}
		if idx := strings.IndexByte(trimmed, ':'); idx > 0 {
			headers[strings.ToLower(strings.TrimSpace(trimmed[:idx]))] = strings.TrimSpace(trimmed[idx+1:])
		}
	}
	token := headers["x-mesh-token"]
	if token == "" {
		auth := headers["authorization"]
		token = strings.TrimSpace(strings.TrimPrefix(auth, "Bearer "))
	}
	if !e.authorized(token) {
		e.sendHTTP(ec, 401, "Unauthorized", map[string]any{"ok": false, "error": "unauthorized"})
		return
	}
	switch {
	case method == "GET" && path == "/mesh/v1/health":
		e.sendHTTP(ec, 200, "OK", e.health())
	case method == "POST" && path == "/mesh/v1/task":
		if headers["transfer-encoding"] != "" {
			e.sendHTTP(ec, 400, "Bad Request", map[string]any{"ok": false, "error": "unsupported_transfer_encoding"})
			return
		}
		rawLen, ok := headers["content-length"]
		if !ok {
			e.sendHTTP(ec, 411, "Length Required", map[string]any{"ok": false, "error": "content_length_required"})
			return
		}
		length, err := strconv.Atoi(rawLen)
		if err != nil || length <= 0 {
			e.sendHTTP(ec, 400, "Bad Request", map[string]any{"ok": false, "error": "invalid_content_length"})
			return
		}
		if length > maxHTTPBodyBytes {
			e.sendHTTP(ec, 413, "Payload Too Large", map[string]any{"ok": false, "error": "payload_too_large"})
			return
		}
		body := make([]byte, length)
		if _, err := io.ReadFull(br, body); err != nil {
			return
		}
		var envelope map[string]any
		if err := json.Unmarshal(body, &envelope); err != nil || envelope == nil {
			e.sendHTTP(ec, 400, "Bad Request", map[string]any{"ok": false, "error": "invalid_json"})
			return
		}
		if e.registry == nil {
			e.sendHTTP(ec, 503, "Service Unavailable", map[string]any{"ok": false, "error": ErrAppUnavailable.Error()})
			return
		}
		var final map[string]any
		e.registry.SubmitTask(envelope, func(evt map[string]any) {
			etype, _ := evt["type"].(string)
			if etype == "result" {
				if data, ok := evt["data"].(map[string]any); ok {
					final = data
				}
			} else if etype == "error" {
				final = map[string]any{"ok": false, "error": evt["error"]}
			}
		})
		if final == nil {
			final = map[string]any{"ok": false, "error": "empty result"}
		}
		e.sendHTTP(ec, 200, "OK", final)
	default:
		e.sendHTTP(ec, 404, "Not Found", map[string]any{"ok": false, "error": "not_found"})
	}
}

func (e *BridgeEndpoint) sendHTTP(ec *endpointConn, status int, reason string, payload map[string]any) {
	raw, err := json.Marshal(payload)
	if err != nil {
		raw = []byte(`{"ok":false,"error":"encode_failed"}`)
		status = 500
		reason = "Internal Server Error"
	}
	head := fmt.Sprintf("HTTP/1.1 %d %s\r\nContent-Type: application/json; charset=utf-8\r\nContent-Length: %d\r\nConnection: close\r\n\r\n", status, reason, len(raw))
	ec.writeMu.Lock()
	defer ec.writeMu.Unlock()
	_ = ec.conn.SetWriteDeadline(time.Now().Add(5 * time.Second))
	_, _ = ec.conn.Write([]byte(head))
	_, _ = ec.conn.Write(raw)
}
