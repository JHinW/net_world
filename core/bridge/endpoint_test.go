package bridge

import (
	"bufio"
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/JHinW/net_world/core/framing"

	"tailscale.com/types/key"
)

func startTestEndpoint(t *testing.T, registry *AppRegistry, token string) (*BridgeEndpoint, net.Conn) {
	t.Helper()
	endpoint := NewBridgeEndpoint(token, registry, nil)
	server, client := net.Pipe()
	_ = client.SetDeadline(time.Now().Add(5 * time.Second))
	go endpoint.HandleConn(server)
	t.Cleanup(func() { _ = client.Close() })
	return endpoint, client
}

func readJSONLine(t *testing.T, r *bufio.Reader) map[string]any {
	t.Helper()
	line, err := r.ReadString('\n')
	if err != nil {
		t.Fatalf("read line: %v", err)
	}
	var evt map[string]any
	if err := json.Unmarshal([]byte(strings.TrimSpace(line)), &evt); err != nil {
		t.Fatalf("bad json %q: %v", line, err)
	}
	return evt
}

func connectAppLink(t *testing.T, registry *AppRegistry, state string) (net.Conn, *bufio.Reader) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	go ServeControlWithApp(ln, nil, key.NodePrivate{}, registry, nil)
	conn, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
	reg := map[string]any{
		"type":    "app_register",
		"node_id": "test-node",
		"state":   state,
		"health":  map[string]any{"app": "ready", "in_flight_tasks": 0},
	}
	raw, _ := json.Marshal(reg)
	if _, err := conn.Write(append(raw, '\n')); err != nil {
		t.Fatal(err)
	}
	r := bufio.NewReader(conn)
	resp := readJSONLine(t, r)
	if resp["type"] != "app_registered" {
		t.Fatalf("expected app_registered, got %v", resp)
	}
	// The server acknowledges before committing registered state; wait for the
	// commit so tests that immediately submit tasks do not race the acknowledgement.
	deadline := time.Now().Add(2 * time.Second)
	for {
		registry.mu.Lock()
		ready := registry.app != nil && registry.app.registered && registry.state == state
		registry.mu.Unlock()
		if ready {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("app registration was not committed")
		}
		time.Sleep(time.Millisecond)
	}
	return conn, r
}

func TestServeControlWithAppKeepsOutboundMux(t *testing.T) {
	registry := NewAppRegistry("node-a", 0, 0, nil)
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	go ServeControlWithApp(ln, nil, key.NodePrivate{}, registry, nil)
	conn, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	r := bufio.NewReader(conn)
	if _, err := conn.Write([]byte(`{"op":"hello","mux_id":"h1"}` + "\n")); err != nil {
		t.Fatal(err)
	}
	evt := readJSONLine(t, r)
	if evt["type"] != "hello" || evt["mux_id"] != "h1" {
		t.Fatalf("expected mux hello through app-aware control socket, got %v", evt)
	}
}

func TestEndpointAuthAndLayeredHealth(t *testing.T) {
	registry := NewAppRegistry("node-a", 0, 0, nil)
	_, _ = connectAppLink(t, registry, "ready")
	_, conn := startTestEndpoint(t, registry, "secret")

	r := bufio.NewReader(conn)
	if _, err := conn.Write([]byte(`{"op":"ping","token":"wrong"}` + "\n")); err != nil {
		t.Fatal(err)
	}
	if evt := readJSONLine(t, r); evt["error"] != "unauthorized" {
		t.Fatalf("expected unauthorized, got %v", evt)
	}

	_, conn2 := startTestEndpoint(t, registry, "secret")
	r2 := bufio.NewReader(conn2)
	if _, err := conn2.Write([]byte(`{"op":"ping","token":"secret"}` + "\n")); err != nil {
		t.Fatal(err)
	}
	evt := readJSONLine(t, r2)
	if evt["type"] != "pong" {
		t.Fatalf("expected pong, got %v", evt)
	}
	health, _ := evt["health"].(map[string]any)
	if health["app"] != "ready" || health["transport"] != "up" || health["maintenance_capable"] != true {
		t.Fatalf("unexpected layered health: %v", health)
	}
	report, _ := health["transport_report"].(map[string]any)
	if report["mode"] != "bridge_endpoint" || report["port"] != float64(BridgeEndpointPort) {
		t.Fatalf("unexpected transport_report: %v", report)
	}
	if health["in_flight_tasks"] != float64(0) {
		t.Fatalf("cached app health not merged: %v", health)
	}

	// Fail closed without configured token.
	_, conn3 := startTestEndpoint(t, registry, "")
	r3 := bufio.NewReader(conn3)
	if _, err := conn3.Write([]byte(`{"op":"ping","token":""}` + "\n")); err != nil {
		t.Fatal(err)
	}
	if evt := readJSONLine(t, r3); evt["error"] != "unauthorized" {
		t.Fatalf("expected fail-closed unauthorized, got %v", evt)
	}
}

func TestEndpointHTTPHealth(t *testing.T) {
	registry := NewAppRegistry("node-a", 0, 0, nil)
	_, conn := startTestEndpoint(t, registry, "secret")
	req := "GET /mesh/v1/health HTTP/1.1\r\nHost: x\r\nX-Mesh-Token: secret\r\n\r\n"
	if _, err := conn.Write([]byte(req)); err != nil {
		t.Fatal(err)
	}
	all := make([]byte, 0, 4096)
	buf := make([]byte, 4096)
	for {
		n, err := conn.Read(buf)
		all = append(all, buf[:n]...)
		if err != nil || strings.Contains(string(all), "}") {
			break
		}
	}
	text := string(all)
	if !strings.HasPrefix(text, "HTTP/1.1 200 OK") {
		t.Fatalf("unexpected response: %q", text)
	}
	body := text[strings.Index(text, "\r\n\r\n")+4:]
	var health map[string]any
	if err := json.Unmarshal([]byte(body), &health); err != nil {
		t.Fatalf("bad body %q: %v", body, err)
	}
	if health["node_id"] != "node-a" || health["transport"] != "up" {
		t.Fatalf("unexpected health: %v", health)
	}
}

func TestEndpointTaskStreamsStepsFromRegisteredApp(t *testing.T) {
	registry := NewAppRegistry("node-a", 0, 0, nil)
	appConn, appReader := connectAppLink(t, registry, "ready")

	_, peerConn := startTestEndpoint(t, registry, "secret")
	peerReader := bufio.NewReader(peerConn)

	envelope := map[string]any{"task_id": "t-1", "task_type": "fault_analyze", "prompt": "hi"}
	raw, _ := json.Marshal(map[string]any{"op": "task", "token": "secret", "envelope": envelope})
	_, _ = peerConn.Write(append(raw, '\n'))

	// First peer frame is the immediate ack; app_link task_request is dispatched after it.
	ack := readJSONLine(t, peerReader)
	if ack["type"] != "ack" || ack["task_id"] != "t-1" {
		t.Fatalf("expected ack, got %v", ack)
	}
	req := readJSONLine(t, appReader)
	if req["type"] != "task_request" {
		t.Fatalf("expected task_request on app link, got %v", req)
	}
	reqID, _ := req["req_id"].(string)
	if reqID == "" {
		t.Fatalf("missing req_id: %v", req)
	}
	for _, frame := range []map[string]any{
		{"type": "step", "req_id": reqID, "step": map[string]any{"tool": "bash"}},
		{"type": "result", "req_id": reqID, "data": map[string]any{"ok": true, "task_id": "t-1", "report": "done"}},
	} {
		b, _ := json.Marshal(frame)
		if _, err := appConn.Write(append(b, '\n')); err != nil {
			t.Fatal(err)
		}
	}
	step := readJSONLine(t, peerReader)
	if step["type"] != "step" || step["task_id"] != "t-1" || step["protocol_version"] != float64(framing.ProtocolVersion) {
		t.Fatalf("unexpected step: %v", step)
	}
	res := readJSONLine(t, peerReader)
	if res["type"] != "result" {
		t.Fatalf("expected result, got %v", res)
	}
	data, _ := res["data"].(map[string]any)
	if data["ok"] != true {
		t.Fatalf("unexpected result data: %v", data)
	}
}

func TestRegistryQueuesUntilAppReady(t *testing.T) {
	registry := NewAppRegistry("node-a", 4, 5*time.Second, nil)
	events := make(chan map[string]any, 4)
	done := make(chan struct{})
	go func() {
		registry.SubmitTask(map[string]any{"task_id": "q-1"}, func(evt map[string]any) { events <- evt })
		close(done)
	}()
	if ack := readTaskEvent(t, events); ack["type"] != "ack" || ack["queued"] != true {
		t.Fatalf("expected queued ack, got %v", ack)
	}
	if registry.QueueLen() != 1 {
		t.Fatalf("expected queued job, len=%d", registry.QueueLen())
	}

	appConn, appReader := connectAppLink(t, registry, "ready")
	req := readJSONLine(t, appReader)
	if req["type"] != "task_request" {
		t.Fatalf("expected drained task_request, got %v", req)
	}
	reqID, _ := req["req_id"].(string)
	sendAppFrame(t, appConn, map[string]any{"type": "result", "req_id": reqID, "data": map[string]any{"ok": true}})
	if result := readTaskEvent(t, events); result["type"] != "result" {
		t.Fatalf("expected result, got %v", result)
	}
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("queued task did not finish after app ready")
	}
	if registry.QueueLen() != 0 {
		t.Fatalf("expected empty queue, len=%d", registry.QueueLen())
	}
}

func TestRegistryQueueFullAndTimeout(t *testing.T) {
	registry := NewAppRegistry("node-a", 1, 80*time.Millisecond, nil)
	timeoutEvents := make(chan map[string]any, 4)
	go registry.SubmitTask(map[string]any{"task_id": "q-slow"}, func(evt map[string]any) { timeoutEvents <- evt })
	if ack := readTaskEvent(t, timeoutEvents); ack["type"] != "ack" {
		t.Fatalf("expected queued ack, got %v", ack)
	}
	var fullEvents []map[string]any
	registry.SubmitTask(map[string]any{"task_id": "q-full"}, func(evt map[string]any) {
		fullEvents = append(fullEvents, evt)
	})
	if len(fullEvents) == 0 || fullEvents[0]["error"] != ErrQueueFull.Error() {
		t.Fatalf("expected task_queue_full, got %v", fullEvents)
	}
	if timeout := readTaskEvent(t, timeoutEvents); timeout["error"] != ErrQueueTimeout.Error() {
		t.Fatalf("expected task_queue_timeout, got %v", timeout)
	}
	if registry.QueueLen() != 0 {
		t.Fatalf("expected expired job removed, len=%d", registry.QueueLen())
	}
}

func TestRegistryDisconnectFailsPendingTask(t *testing.T) {
	registry := NewAppRegistry("node-a", 0, 0, nil)
	appConn, appReader := connectAppLink(t, registry, "ready")
	_, peerConn := startTestEndpoint(t, registry, "secret")
	peerReader := bufio.NewReader(peerConn)
	raw, _ := json.Marshal(map[string]any{"op": "task", "token": "secret", "envelope": map[string]any{"task_id": "d-1"}})
	_, _ = peerConn.Write(append(raw, '\n'))
	_ = readJSONLine(t, peerReader) // ack first (net.Pipe is synchronous)
	_ = readJSONLine(t, appReader)
	_ = appConn.Close()
	errEvt := readJSONLine(t, peerReader)
	if errEvt["type"] != "error" || errEvt["error"] != "app_link_closed" {
		t.Fatalf("expected app_link_closed, got %v", errEvt)
	}
	if registry.AppState() != "down" {
		t.Fatalf("expected app state down, got %q", registry.AppState())
	}
}

func readTaskEvent(t *testing.T, events <-chan map[string]any) map[string]any {
	t.Helper()
	select {
	case evt := <-events:
		return evt
	case <-time.After(2 * time.Second):
		t.Fatal("task event timed out")
		return nil
	}
}

func sendAppFrame(t *testing.T, conn net.Conn, frame map[string]any) {
	t.Helper()
	raw, err := json.Marshal(frame)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := conn.Write(append(raw, '\n')); err != nil {
		t.Fatal(err)
	}
}

type writeSignalConn struct {
	net.Conn
	writing chan struct{}
	once    sync.Once
}

func (c *writeSignalConn) Write(b []byte) (int, error) {
	c.once.Do(func() { close(c.writing) })
	return c.Conn.Write(b)
}

type failingWriteConn struct {
	net.Conn
	writes int
}

func (c *failingWriteConn) Write([]byte) (int, error) {
	c.writes++
	return 0, io.ErrClosedPipe
}

type readDeadlineConn struct {
	net.Conn
	deadlines chan time.Time
}

func (c *readDeadlineConn) SetReadDeadline(deadline time.Time) error {
	c.deadlines <- deadline
	return c.Conn.SetReadDeadline(deadline)
}

func TestRegistryDisconnectOnlyFailsOwningRequests(t *testing.T) {
	registry := NewAppRegistry("node-a", 0, 0, nil)
	oldServer, oldClient := net.Pipe()
	newServer, newClient := net.Pipe()
	t.Cleanup(func() { _ = oldClient.Close(); _ = newClient.Close(); _ = newServer.Close() })
	oldApp := &appLinkConn{conn: oldServer, registered: true}
	newApp := &appLinkConn{conn: newServer, registered: true}
	oldEvents := make(chan map[string]any, 4)
	newEvents := make(chan map[string]any, 4)
	oldJob := registry.newJobLocked(map[string]any{}, func(evt map[string]any) { oldEvents <- evt }, "old")
	newJob := registry.newJobLocked(map[string]any{}, func(evt map[string]any) { newEvents <- evt }, "new")
	oldDrain := make(chan map[string]any, 1)
	newDrain := make(chan map[string]any, 1)
	registry.app = newApp
	registry.state = "ready"
	registry.pending[oldJob.reqID] = &pendingAppRequest{kind: "task", app: oldApp, job: oldJob}
	registry.pending[newJob.reqID] = &pendingAppRequest{kind: "task", app: newApp, job: newJob}
	registry.pending["old-drain"] = &pendingAppRequest{kind: "drain", app: oldApp, response: oldDrain}
	registry.pending["new-drain"] = &pendingAppRequest{kind: "drain", app: newApp, response: newDrain}

	for _, frame := range []map[string]any{
		{"type": "app_state", "state": "down"},
		{"type": "app_health", "health": map[string]any{"stale": true}},
		{"type": "step", "req_id": newJob.reqID},
		{"type": "result", "req_id": newJob.reqID},
		{"type": "error", "req_id": newJob.reqID},
		{"type": "drain_result", "req_id": "new-drain"},
	} {
		if registry.handleAppFrame(oldApp, frame) {
			t.Fatalf("stale app frame accepted: %v", frame)
		}
	}
	registry.handleAppDisconnected(oldApp)
	if evt := readTaskEvent(t, oldEvents); evt["error"] != "app_link_closed" {
		t.Fatalf("expected old task failure, got %v", evt)
	}
	if resp := readTaskEvent(t, oldDrain); resp["error"] != "app_link_closed" {
		t.Fatalf("expected old drain failure, got %v", resp)
	}
	if registry.app != newApp || registry.AppState() != "ready" || len(registry.pending) != 2 {
		t.Fatal("old disconnect changed the new app or its pending requests")
	}
	select {
	case <-newJob.done:
		t.Fatal("new task was completed by old disconnect")
	default:
	}
	registry.handleAppFrame(newApp, map[string]any{"type": "result", "req_id": newJob.reqID, "data": map[string]any{"ok": true}})
	if evt := readTaskEvent(t, newEvents); evt["type"] != "result" {
		t.Fatalf("new task did not finish normally: %v", evt)
	}
	registry.handleAppFrame(newApp, map[string]any{"type": "drain_result", "req_id": "new-drain", "drained": true})
	if resp := readTaskEvent(t, newDrain); resp["drained"] != true {
		t.Fatalf("new drain did not finish normally: %v", resp)
	}
}

func TestRegistryReplacementClosesOldLink(t *testing.T) {
	registry := NewAppRegistry("node-a", 0, 0, nil)
	_, oldReader := connectAppLink(t, registry, "ready")
	registry.mu.Lock()
	oldApp := registry.app
	registry.mu.Unlock()
	newConn, newReader := connectAppLink(t, registry, "ready")
	if _, err := oldReader.ReadByte(); err == nil {
		t.Fatal("old app connection was not closed on replacement")
	}
	events := make(chan map[string]any, 4)
	go registry.SubmitTask(map[string]any{"task_id": "new-link"}, func(evt map[string]any) { events <- evt })
	_ = readTaskEvent(t, events)
	req := readJSONLine(t, newReader)
	registry.handleAppDisconnected(oldApp)
	sendAppFrame(t, newConn, map[string]any{"type": "result", "req_id": req["req_id"], "data": map[string]any{"ok": true}})
	if evt := readTaskEvent(t, events); evt["type"] != "result" {
		t.Fatalf("new app task failed after stale disconnect: %v", evt)
	}
}

func TestRegistryDispatchedTaskTimeout(t *testing.T) {
	for _, queued := range []bool{false, true} {
		t.Run(strconv.FormatBool(queued), func(t *testing.T) {
			registry := NewAppRegistry("node-a", 4, 100*time.Millisecond, nil)
			registry.taskTimeout = 200 * time.Millisecond
			var conn net.Conn
			var reader *bufio.Reader
			if !queued {
				conn, reader = connectAppLink(t, registry, "ready")
			}
			events := make(chan map[string]any, 4)
			done := make(chan struct{})
			go func() {
				registry.SubmitTask(map[string]any{"task_id": "timeout"}, func(evt map[string]any) { events <- evt })
				close(done)
			}()
			if ack := readTaskEvent(t, events); ack["type"] != "ack" || ack["queued"] != queued {
				t.Fatalf("unexpected ack: %v", ack)
			}
			if queued {
				conn, reader = connectAppLink(t, registry, "ready")
			}
			req := readJSONLine(t, reader)
			if evt := readTaskEvent(t, events); evt["error"] != ErrTaskTimeout.Error() {
				t.Fatalf("expected dispatched task timeout, got %v", evt)
			}
			select {
			case <-done:
			case <-time.After(time.Second):
				t.Fatal("SubmitTask did not return after execution timeout")
			}
			registry.mu.Lock()
			pending := len(registry.pending)
			app := registry.app
			registry.mu.Unlock()
			if pending != 0 || registry.QueueLen() != 0 {
				t.Fatal("timed-out task retained in registry")
			}
			registry.handleAppFrame(app, map[string]any{"type": "step", "req_id": req["req_id"]})
			registry.handleAppFrame(app, map[string]any{"type": "result", "req_id": req["req_id"], "data": map[string]any{"ok": true}})
			select {
			case evt := <-events:
				t.Fatalf("late frame produced another event: %v", evt)
			default:
			}
			_ = conn.Close()
		})
	}
}

func TestRegistryAppHeartbeatExpiry(t *testing.T) {
	registry := NewAppRegistry("node-a", 0, 0, nil)
	registry.appReadIdle = 100 * time.Millisecond
	registry.taskTimeout = time.Second
	_, reader := connectAppLink(t, registry, "ready")
	events := make(chan map[string]any, 4)
	go registry.SubmitTask(map[string]any{"task_id": "heartbeat"}, func(evt map[string]any) { events <- evt })
	_ = readTaskEvent(t, events)
	_ = readJSONLine(t, reader)
	if evt := readTaskEvent(t, events); evt["error"] != "app_link_closed" {
		t.Fatalf("expected app link expiry, got %v", evt)
	}
	health := registry.LayeredHealth()
	report := health["transport_report"].(map[string]any)
	if health["transport"] != "up" || health["app"] != "down" || report["app_registered"] != false {
		t.Fatalf("unexpected health after heartbeat expiry: %v", health)
	}
}

func TestRegistryHeartbeatRefreshesReadDeadline(t *testing.T) {
	registry := NewAppRegistry("node-a", 0, 0, nil)
	server, client := net.Pipe()
	t.Cleanup(func() { _ = client.Close() })
	_ = client.SetDeadline(time.Now().Add(2 * time.Second))
	conn := &readDeadlineConn{Conn: server, deadlines: make(chan time.Time, 4)}
	go registry.ServeAppLink(conn, bufio.NewReader(conn), []byte(`{"type":"app_register","state":"ready"}`))
	_ = readJSONLine(t, bufio.NewReader(client))
	var first time.Time
	select {
	case first = <-conn.deadlines:
	case <-time.After(time.Second):
		t.Fatal("missing initial read deadline")
	}
	// Keep the refresh distinguishable from the initial deadline even when the
	// Windows clock and in-memory pipe complete within one timer tick.
	time.Sleep(2 * time.Millisecond)
	sendAppFrame(t, client, map[string]any{"type": "app_health", "health": map[string]any{"heartbeat": true}})
	select {
	case second := <-conn.deadlines:
		if !second.After(first) {
			t.Fatal("heartbeat did not extend read deadline")
		}
	case <-time.After(time.Second):
		t.Fatal("missing heartbeat read deadline")
	}
	if health := registry.LayeredHealth(); health["app"] != "ready" || health["heartbeat"] != true {
		t.Fatalf("heartbeat health not cached: %v", health)
	}
}

func TestRegistryFlushStopsOnSendFailure(t *testing.T) {
	registry := NewAppRegistry("node-a", 4, 5*time.Second, nil)
	server, client := net.Pipe()
	t.Cleanup(func() { _ = client.Close() })
	conn := &failingWriteConn{Conn: server}
	registry.app = &appLinkConn{conn: conn, registered: true}
	registry.state = "ready"
	events := make(chan map[string]any, 8)
	for _, id := range []string{"first", "second", "third"} {
		job := registry.newJobLocked(map[string]any{"task_id": id}, func(evt map[string]any) { events <- evt }, id)
		close(job.ackSent)
		registry.queue = append(registry.queue, job)
	}
	registry.flushQueue()
	if evt := readTaskEvent(t, events); evt["error"] != ErrAppSendFailed.Error() || evt["task_id"] != "first" {
		t.Fatalf("send failure mislabeled: %v", evt)
	}
	if conn.writes != 1 || registry.QueueLen() != 2 || registry.AppState() != "down" {
		t.Fatalf("flush continued after failure: writes=%d queue=%d", conn.writes, registry.QueueLen())
	}
	appConn, reader := connectAppLink(t, registry, "ready")
	for _, id := range []string{"second", "third"} {
		req := readJSONLine(t, reader)
		if req["envelope"].(map[string]any)["task_id"] != id {
			t.Fatalf("remaining queue order changed: %v", req)
		}
		sendAppFrame(t, appConn, map[string]any{"type": "result", "req_id": req["req_id"], "data": map[string]any{"ok": true}})
		if evt := readTaskEvent(t, events); evt["type"] != "result" || evt["task_id"] != id {
			t.Fatalf("remaining job failed: %v", evt)
		}
	}
}

func TestRegistrySlowDisconnectDoesNotBlockNewApp(t *testing.T) {
	registry := NewAppRegistry("node-a", 0, 0, nil)
	server, client := net.Pipe()
	t.Cleanup(func() { _ = client.Close() })
	oldApp := &appLinkConn{conn: &failingWriteConn{Conn: server}, registered: true}
	registry.app = oldApp
	registry.state = "ready"
	errorStarted := make(chan struct{})
	releaseError := make(chan struct{})
	t.Cleanup(func() {
		select {
		case <-releaseError:
		default:
			close(releaseError)
		}
	})
	oldJob := registry.newJobLocked(map[string]any{}, func(map[string]any) {
		close(errorStarted)
		<-releaseError
	}, "slow-peer")
	registry.pending[oldJob.reqID] = &pendingAppRequest{kind: "task", app: oldApp, job: oldJob}
	failedEvents := make(chan map[string]any, 4)
	failedJob := registry.newJobLocked(map[string]any{}, func(evt map[string]any) { failedEvents <- evt }, "send-failed")
	close(failedJob.ackSent)
	registry.queue = append(registry.queue, failedJob)
	flushed := make(chan struct{})
	go func() { registry.flushQueue(); close(flushed) }()
	select {
	case <-errorStarted:
	case <-time.After(time.Second):
		t.Fatal("old peer error did not start")
	}
	appConn, reader := connectAppLink(t, registry, "ready")
	newEvents := make(chan map[string]any, 4)
	go registry.SubmitTask(map[string]any{"task_id": "new-app"}, func(evt map[string]any) { newEvents <- evt })
	_ = readTaskEvent(t, newEvents)
	req := readJSONLine(t, reader)
	sendAppFrame(t, appConn, map[string]any{"type": "result", "req_id": req["req_id"], "data": map[string]any{"ok": true}})
	if result := readTaskEvent(t, newEvents); result["type"] != "result" {
		t.Fatalf("new app was blocked by old peer: %v", result)
	}
	close(releaseError)
	if failure := readTaskEvent(t, failedEvents); failure["error"] != ErrAppSendFailed.Error() {
		t.Fatalf("unexpected send failure: %v", failure)
	}
	select {
	case <-flushed:
	case <-time.After(time.Second):
		t.Fatal("old flush did not finish")
	}
}

func TestRegistryBlockedWriteDoesNotBlockHealth(t *testing.T) {
	registry := NewAppRegistry("node-a", 0, 0, nil)
	server, client := net.Pipe()
	t.Cleanup(func() { _ = client.Close() })
	conn := &writeSignalConn{Conn: server, writing: make(chan struct{})}
	registry.app = &appLinkConn{conn: conn, registered: true}
	registry.state = "ready"
	events := make(chan map[string]any, 4)
	job := registry.newJobLocked(map[string]any{}, func(evt map[string]any) { events <- evt }, "blocked")
	close(job.ackSent)
	registry.queue = append(registry.queue, job)
	flushed := make(chan struct{})
	go func() { registry.flushQueue(); close(flushed) }()
	select {
	case <-conn.writing:
	case <-time.After(time.Second):
		t.Fatal("task write never started")
	}
	health := make(chan map[string]any, 1)
	go func() { health <- registry.LayeredHealth() }()
	select {
	case <-health:
	case <-time.After(time.Second):
		t.Fatal("blocked app write held the registry health lock")
	}
	_ = client.Close()
	_ = readTaskEvent(t, events)
	select {
	case <-flushed:
	case <-time.After(time.Second):
		t.Fatal("flush did not stop after app disconnect")
	}
}

func TestRegistryWaitsForPeerAckBeforeDispatch(t *testing.T) {
	registry := NewAppRegistry("node-a", 0, 0, nil)
	ackStarted := make(chan struct{})
	releaseAck := make(chan struct{})
	t.Cleanup(func() {
		select {
		case <-releaseAck:
		default:
			close(releaseAck)
		}
	})
	events := make(chan map[string]any, 4)
	go registry.SubmitTask(map[string]any{"task_id": "ack-order"}, func(evt map[string]any) {
		if evt["type"] == "ack" {
			close(ackStarted)
			<-releaseAck
		}
		events <- evt
	})
	select {
	case <-ackStarted:
	case <-time.After(time.Second):
		t.Fatal("peer ack did not start")
	}
	appConn, reader := connectAppLink(t, registry, "ready")
	registry.mu.Lock()
	pending := len(registry.pending)
	registry.mu.Unlock()
	if pending != 0 || registry.QueueLen() != 1 {
		t.Fatal("job dispatched before peer ack completed")
	}
	close(releaseAck)
	req := readJSONLine(t, reader)
	sendAppFrame(t, appConn, map[string]any{"type": "result", "req_id": req["req_id"], "data": map[string]any{"ok": true}})
	if ack := readTaskEvent(t, events); ack["type"] != "ack" {
		t.Fatalf("first event was not ack: %v", ack)
	}
	if result := readTaskEvent(t, events); result["type"] != "result" {
		t.Fatalf("expected result after ack: %v", result)
	}
}

func TestRegistryRegistrationConfirmedBeforeDispatch(t *testing.T) {
	registry := NewAppRegistry("node-a", 0, 0, nil)
	server, client := net.Pipe()
	t.Cleanup(func() { _ = client.Close() })
	_ = client.SetDeadline(time.Now().Add(2 * time.Second))
	conn := &writeSignalConn{Conn: server, writing: make(chan struct{})}
	go registry.ServeAppLink(conn, bufio.NewReader(conn), []byte(`{"type":"app_register","state":"ready"}`))
	select {
	case <-conn.writing:
	case <-time.After(time.Second):
		t.Fatal("registration ack did not start")
	}
	events := make(chan map[string]any, 4)
	go registry.SubmitTask(map[string]any{"task_id": "register-order"}, func(evt map[string]any) { events <- evt })
	if ack := readTaskEvent(t, events); ack["queued"] != true {
		t.Fatalf("unconfirmed app accepted fast-path task: %v", ack)
	}
	reader := bufio.NewReader(client)
	if registered := readJSONLine(t, reader); registered["type"] != "app_registered" {
		t.Fatalf("first app frame was not registration ack: %v", registered)
	}
	req := readJSONLine(t, reader)
	sendAppFrame(t, client, map[string]any{"type": "result", "req_id": req["req_id"], "data": map[string]any{"ok": true}})
	if result := readTaskEvent(t, events); result["type"] != "result" {
		t.Fatalf("expected result, got %v", result)
	}
}

func TestRegistryTerminalEventsSerialized(t *testing.T) {
	registry := NewAppRegistry("node-a", 0, 0, nil)
	events := make(chan map[string]any, 32)
	job := registry.newJobLocked(map[string]any{}, func(evt map[string]any) { events <- evt }, "terminal")
	var wg sync.WaitGroup
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func(n int) {
			defer wg.Done()
			kind := "step"
			if n%3 == 1 {
				kind = "result"
			} else if n%3 == 2 {
				kind = "error"
			}
			registry.emitJobEvent(job, map[string]any{"type": kind, "task_id": job.taskID})
		}(i)
	}
	wg.Wait()
	terminals := 0
	for len(events) > 0 {
		evt := <-events
		if evt["type"] == "step" {
			if terminals > 0 {
				t.Fatal("step emitted after terminal event")
			}
		} else {
			terminals++
		}
	}
	if terminals != 1 {
		t.Fatalf("expected one terminal event, got %d", terminals)
	}
	select {
	case <-job.done:
	default:
		t.Fatal("terminal event did not finish task")
	}
}

func TestEndpointRejectsInvalidHTTPTaskBodies(t *testing.T) {
	for _, tc := range []struct {
		name    string
		headers string
		body    string
		status  int
	}{
		{"missing-length", "", "", 411},
		{"zero-length", "Content-Length: 0\r\n", "", 400},
		{"bad-length", "Content-Length: x\r\n", "", 400},
		{"negative-length", "Content-Length: -1\r\n", "", 400},
		{"overflow-length", "Content-Length: 9223372036854775808\r\n", "", 400},
		{"oversize-length", "Content-Length: " + strconv.Itoa(maxHTTPBodyBytes+1) + "\r\n", "", 413},
		{"chunked", "Transfer-Encoding: chunked\r\n", "", 400},
		{"invalid-json", "Content-Length: 2\r\n", "{]", 400},
		{"null-json", "Content-Length: 4\r\n", "null", 400},
	} {
		t.Run(tc.name, func(t *testing.T) {
			registry := NewAppRegistry("node-a", 0, 0, nil)
			_, conn := startTestEndpoint(t, registry, "secret")
			req := "POST /mesh/v1/task HTTP/1.1\r\nHost: x\r\nX-Mesh-Token: secret\r\n" + tc.headers + "\r\n" + tc.body
			if _, err := conn.Write([]byte(req)); err != nil {
				t.Fatal(err)
			}
			resp, err := http.ReadResponse(bufio.NewReader(conn), nil)
			if err != nil {
				t.Fatal(err)
			}
			defer resp.Body.Close()
			if resp.StatusCode != tc.status || registry.QueueLen() != 0 {
				t.Fatalf("status=%d queue=%d", resp.StatusCode, registry.QueueLen())
			}
		})
	}
}

func TestEndpointHTTPTaskResult(t *testing.T) {
	registry := NewAppRegistry("node-a", 0, 0, nil)
	appConn, appReader := connectAppLink(t, registry, "ready")
	_, peerConn := startTestEndpoint(t, registry, "secret")
	body := `{"task_id":"http-task","instruction":"hello"}`
	req := "POST /mesh/v1/task HTTP/1.1\r\nHost: x\r\nX-Mesh-Token: secret\r\nContent-Length: " + strconv.Itoa(len(body)) + "\r\n\r\n" + body
	if _, err := peerConn.Write([]byte(req)); err != nil {
		t.Fatal(err)
	}
	appReq := readJSONLine(t, appReader)
	sendAppFrame(t, appConn, map[string]any{"type": "step", "req_id": appReq["req_id"], "step": map[string]any{"tool": "bash"}})
	sendAppFrame(t, appConn, map[string]any{"type": "result", "req_id": appReq["req_id"], "data": map[string]any{"ok": true, "report": "done"}})
	resp, err := http.ReadResponse(bufio.NewReader(peerConn), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var result map[string]any
	if err := json.NewDecoder(resp.Body).Decode(&result); err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != 200 || result["ok"] != true || result["report"] != "done" {
		t.Fatalf("unexpected HTTP task result: status=%d result=%v", resp.StatusCode, result)
	}
}

func TestBridgeRejectsConflictingPort(t *testing.T) {
	err := (&BridgeApp{}).RunBridge(context.Background(), BridgeEndpointPort)
	if err == nil || !strings.Contains(err.Error(), "19101") {
		t.Fatalf("expected port conflict error before startup, got %v", err)
	}
}

func TestRegistryHealthNodeFallback(t *testing.T) {
	registry := NewAppRegistry("", 0, 0, nil)
	if health := registry.LayeredHealth(); health["node_id"] != "bridge" {
		t.Fatalf("missing health node fallback: %v", health)
	}
}
