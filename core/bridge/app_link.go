package bridge

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"strings"
	"sync"
	"time"

	"github.com/JHinW/net_world/core/framing"

	"tailscale.com/types/logger"
)

const (
	DefaultTaskQueueMax = 32
	DefaultTaskQueueTTL = 90 * time.Second
	DefaultTaskTimeout  = 15 * time.Minute
	DefaultAppReadIdle  = 45 * time.Second
)

var (
	ErrAppUnavailable = errors.New("app_unavailable")
	ErrQueueFull      = errors.New("task_queue_full")
	ErrQueueTimeout   = errors.New("task_queue_timeout")
	ErrTaskTimeout    = errors.New("task_timeout")
	ErrAppSendFailed  = errors.New("app_send_failed")
)

type appLinkConn struct {
	conn           net.Conn
	writeMu        sync.Mutex
	disconnectOnce sync.Once
	registered     bool
}

func (a *appLinkConn) send(obj map[string]any) error {
	raw, err := json.Marshal(obj)
	if err != nil {
		return err
	}
	raw = append(raw, '\n')
	a.writeMu.Lock()
	defer a.writeMu.Unlock()
	_ = a.conn.SetWriteDeadline(time.Now().Add(5 * time.Second))
	_, err = a.conn.Write(raw)
	return err
}

type taskJob struct {
	reqID      string
	taskID     string
	envelope   map[string]any
	emit       func(map[string]any)
	deadline   time.Time
	ackSent    chan struct{}
	done       chan struct{}
	eventMu    sync.Mutex
	completed  bool
	dispatched bool
	cancelled  bool
}

type pendingAppRequest struct {
	kind     string
	app      *appLinkConn
	job      *taskJob
	response chan map[string]any
}

// AppRegistry owns the registered app connection, cached health and bounded inbound queue.
type AppRegistry struct {
	logf        logger.Logf
	maxQueue    int
	queueTTL    time.Duration
	taskTimeout time.Duration
	appReadIdle time.Duration
	startedAt   time.Time

	mu         sync.Mutex
	dispatchMu sync.Mutex
	app        *appLinkConn
	state      string
	health     map[string]any
	nodeID     string
	lastSeen   time.Time
	seq        int64
	queue      []*taskJob
	pending    map[string]*pendingAppRequest
}

func NewAppRegistry(nodeID string, maxQueue int, queueTTL time.Duration, logf logger.Logf) *AppRegistry {
	if logf == nil {
		logf = logger.Discard
	}
	if maxQueue <= 0 {
		maxQueue = DefaultTaskQueueMax
	}
	if queueTTL <= 0 {
		queueTTL = DefaultTaskQueueTTL
	}
	return &AppRegistry{
		logf:        logf,
		maxQueue:    maxQueue,
		queueTTL:    queueTTL,
		taskTimeout: DefaultTaskTimeout,
		appReadIdle: DefaultAppReadIdle,
		startedAt:   time.Now(),
		state:       "unknown",
		nodeID:      strings.TrimSpace(nodeID),
		pending:     make(map[string]*pendingAppRequest),
	}
}

func (r *AppRegistry) nextReqIDLocked() string {
	r.seq++
	return fmt.Sprintf("app-%d", r.seq)
}

func (r *AppRegistry) nodeIDValueLocked() string {
	if strings.TrimSpace(r.nodeID) != "" {
		return r.nodeID
	}
	return "bridge"
}

func (r *AppRegistry) nodeIDValue() string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.nodeIDValueLocked()
}

func (r *AppRegistry) emitTaskEvent(emit func(map[string]any), evt map[string]any) {
	out := make(map[string]any, len(evt)+3)
	for k, v := range evt {
		out[k] = v
	}
	if _, ok := out["node"]; !ok {
		out["node"] = r.nodeIDValue()
	}
	if _, ok := out["protocol_version"]; !ok {
		out["protocol_version"] = framing.ProtocolVersion
	}
	emit(out)
}

func (r *AppRegistry) emitJobEvent(job *taskJob, evt map[string]any) {
	job.eventMu.Lock()
	defer job.eventMu.Unlock()
	if job.completed {
		return
	}
	terminal := evt["type"] == "result" || evt["type"] == "error"
	if terminal {
		job.completed = true
	}
	r.emitTaskEvent(job.emit, evt)
	if terminal {
		close(job.done)
	}
}

func (r *AppRegistry) newJobLocked(envelope map[string]any, emit func(map[string]any), taskID string) *taskJob {
	return &taskJob{
		reqID:    r.nextReqIDLocked(),
		taskID:   taskID,
		envelope: envelope,
		emit:     emit,
		deadline: time.Now().Add(r.queueTTL),
		ackSent:  make(chan struct{}),
		done:     make(chan struct{}),
	}
}

// SubmitTask streams ack/step/result/error with bounded queue and execution waits.
func (r *AppRegistry) SubmitTask(envelope map[string]any, emit func(map[string]any)) {
	taskID, _ := envelope["task_id"].(string)
	if taskID == "" {
		taskID = "?"
	}
	r.mu.Lock()
	if len(r.queue) >= r.maxQueue {
		r.mu.Unlock()
		r.emitTaskEvent(emit, map[string]any{"type": "error", "task_id": taskID, "error": ErrQueueFull.Error()})
		return
	}
	job := r.newJobLocked(envelope, emit, taskID)
	queued := r.app == nil || !r.app.registered || r.state != "ready" || len(r.queue) != 0
	nodeID := r.nodeIDValueLocked()
	r.queue = append(r.queue, job)
	r.mu.Unlock()

	r.emitTaskEvent(emit, map[string]any{"type": "ack", "task_id": taskID, "queued": queued, "node": nodeID})
	close(job.ackSent)
	go r.flushQueue()
	timer := time.NewTimer(time.Until(job.deadline))
	defer timer.Stop()
	select {
	case <-job.done:
	case <-timer.C:
		r.mu.Lock()
		wasQueued := false
		if !job.dispatched && !job.cancelled {
			for i, q := range r.queue {
				if q == job {
					r.queue = append(r.queue[:i], r.queue[i+1:]...)
					wasQueued = true
					break
				}
			}
			job.cancelled = true
		}
		r.mu.Unlock()
		if wasQueued {
			r.failJobs([]*taskJob{job}, ErrQueueTimeout.Error())
			go r.flushQueue()
		}
		<-job.done
	}
}

// SubmitDrain sends a drain request to the registered app and waits for its result.
func (r *AppRegistry) SubmitDrain(timeout float64, reason string) (map[string]any, error) {
	r.mu.Lock()
	app := r.app
	if app == nil || !app.registered {
		r.mu.Unlock()
		return nil, ErrAppUnavailable
	}
	reqID := r.nextReqIDLocked()
	ch := make(chan map[string]any, 1)
	pend := &pendingAppRequest{kind: "drain", app: app, response: ch}
	r.pending[reqID] = pend
	r.mu.Unlock()
	if err := app.send(map[string]any{
		"type":             "drain_request",
		"protocol_version": framing.ProtocolVersion,
		"req_id":           reqID,
		"timeout":          timeout,
		"reason":           reason,
	}); err != nil {
		r.mu.Lock()
		if r.pending[reqID] == pend {
			delete(r.pending, reqID)
		}
		r.mu.Unlock()
		r.handleAppDisconnected(app)
		return nil, err
	}

	wait := time.Duration(max(1.0, timeout+10.0) * float64(time.Second))
	timer := time.NewTimer(wait)
	defer timer.Stop()
	select {
	case resp := <-ch:
		return resp, nil
	case <-timer.C:
		r.mu.Lock()
		if r.pending[reqID] == pend {
			delete(r.pending, reqID)
		}
		r.mu.Unlock()
		return nil, errors.New("drain_timeout")
	}
}

func (r *AppRegistry) flushQueue() {
	for {
		r.dispatchMu.Lock()
		r.mu.Lock()
		if r.app == nil || !r.app.registered || r.state != "ready" || len(r.queue) == 0 {
			r.mu.Unlock()
			r.dispatchMu.Unlock()
			return
		}
		job := r.queue[0]
		select {
		case <-job.ackSent:
		default:
			r.mu.Unlock()
			r.dispatchMu.Unlock()
			return
		}
		r.queue = r.queue[1:]
		if job.cancelled || !time.Now().Before(job.deadline) {
			job.cancelled = true
			r.mu.Unlock()
			r.dispatchMu.Unlock()
			go r.failJobs([]*taskJob{job}, ErrQueueTimeout.Error())
			continue
		}
		app := r.app
		job.dispatched = true
		r.pending[job.reqID] = &pendingAppRequest{kind: "task", app: app, job: job}
		r.mu.Unlock()

		go r.expireDispatchedTask(job)
		if err := app.send(map[string]any{
			"type":             "task_request",
			"protocol_version": framing.ProtocolVersion,
			"req_id":           job.reqID,
			"envelope":         job.envelope,
		}); err != nil {
			r.mu.Lock()
			pend := r.pending[job.reqID]
			failed := pend != nil && pend.job == job
			if failed {
				delete(r.pending, job.reqID)
			}
			if r.app == app {
				r.app = nil
				r.state = "down"
			}
			r.mu.Unlock()
			r.dispatchMu.Unlock()
			r.handleAppDisconnected(app)
			if failed {
				r.failJobs([]*taskJob{job}, ErrAppSendFailed.Error())
			}
			return
		}
		r.dispatchMu.Unlock()
	}
}

func (r *AppRegistry) expireDispatchedTask(job *taskJob) {
	timer := time.NewTimer(r.taskTimeout)
	defer timer.Stop()
	select {
	case <-job.done:
		return
	case <-timer.C:
	}
	r.mu.Lock()
	pend := r.pending[job.reqID]
	expired := pend != nil && pend.job == job
	if expired {
		delete(r.pending, job.reqID)
	}
	r.mu.Unlock()
	if expired {
		r.failJobs([]*taskJob{job}, ErrTaskTimeout.Error())
	}
}

func (r *AppRegistry) failJobs(jobs []*taskJob, errMsg string) {
	for _, job := range jobs {
		r.emitJobEvent(job, map[string]any{"type": "error", "task_id": job.taskID, "error": errMsg})
	}
}

func (r *AppRegistry) applyAppRegistration(msg map[string]any, app *appLinkConn) bool {
	r.mu.Lock()
	if r.app != app {
		r.mu.Unlock()
		return false
	}
	if nid, _ := msg["node_id"].(string); strings.TrimSpace(nid) != "" {
		r.nodeID = strings.TrimSpace(nid)
	}
	if h, ok := msg["health"].(map[string]any); ok {
		r.health = h
	}
	state, _ := msg["state"].(string)
	state = strings.ToLower(strings.TrimSpace(state))
	if state == "" {
		state = "ready"
	}
	r.state = "unknown"
	app.registered = false
	nodeID := r.nodeIDValueLocked()
	r.mu.Unlock()
	if err := app.send(map[string]any{
		"type":             "app_registered",
		"ok":               true,
		"node_id":          nodeID,
		"protocol_version": framing.ProtocolVersion,
	}); err != nil {
		return false
	}
	r.mu.Lock()
	if r.app != app {
		r.mu.Unlock()
		return false
	}
	app.registered = true
	r.state = state
	r.lastSeen = time.Now()
	r.mu.Unlock()
	go r.flushQueue()
	return true
}

func (r *AppRegistry) applyAppState(msg map[string]any, app *appLinkConn) bool {
	r.mu.Lock()
	if r.app != app || !app.registered {
		r.mu.Unlock()
		return false
	}
	if h, ok := msg["health"].(map[string]any); ok {
		r.health = h
	}
	if state, ok := msg["state"].(string); ok && strings.TrimSpace(state) != "" {
		r.state = strings.ToLower(strings.TrimSpace(state))
	}
	r.mu.Unlock()
	go r.flushQueue()
	return true
}

// ServeAppLink reads app frames until disconnect or heartbeat expiry.
func (r *AppRegistry) ServeAppLink(conn net.Conn, br *bufio.Reader, firstLine []byte) {
	app := &appLinkConn{conn: conn}
	r.mu.Lock()
	previous := r.app
	r.app = app
	r.state = "unknown"
	r.lastSeen = time.Now()
	r.mu.Unlock()
	if previous != nil {
		_ = previous.conn.Close()
	}
	defer r.handleAppDisconnected(app)
	r.logf("mesh endpoint: app link connected")

	line := bytes.TrimSpace(firstLine)
	for len(line) > 0 {
		var msg map[string]any
		if err := json.Unmarshal(line, &msg); err != nil {
			framing.RecordBadLine()
			break
		}
		if !r.handleAppFrame(app, msg) {
			break
		}
		_ = conn.SetReadDeadline(time.Now().Add(r.appReadIdle))
		next, err := framing.ReadLine(br, framing.MaxJSONLineBytes)
		if err != nil {
			if err == framing.ErrLineTooLong {
				r.logf("mesh endpoint: app link frame oversize, dropping connection")
			}
			break
		}
		line = bytes.TrimSpace(next)
	}
}

func (r *AppRegistry) handleAppFrame(app *appLinkConn, msg map[string]any) bool {
	r.mu.Lock()
	if r.app != app {
		r.mu.Unlock()
		return false
	}
	r.lastSeen = time.Now()
	r.mu.Unlock()
	msgType, _ := msg["type"].(string)
	if msgType == "" {
		msgType, _ = msg["op"].(string)
	}
	switch msgType {
	case "app_register":
		return r.applyAppRegistration(msg, app)
	case "app_state":
		return r.applyAppState(msg, app)
	case "app_health":
		r.mu.Lock()
		if r.app != app || !app.registered {
			r.mu.Unlock()
			return false
		}
		if h, ok := msg["health"].(map[string]any); ok {
			r.health = h
		}
		r.mu.Unlock()
		return true
	case "step":
		reqID, _ := msg["req_id"].(string)
		r.mu.Lock()
		pend := r.pending[reqID]
		r.mu.Unlock()
		if pend != nil && pend.app == app && pend.kind == "task" && pend.job != nil {
			stepPayload, _ := msg["step"].(map[string]any)
			r.emitJobEvent(pend.job, map[string]any{"type": "step", "task_id": pend.job.taskID, "step": stepPayload})
		}
		return true
	case "result":
		reqID, _ := msg["req_id"].(string)
		r.mu.Lock()
		pend := r.pending[reqID]
		if pend != nil && pend.app == app && pend.kind == "task" {
			delete(r.pending, reqID)
		} else {
			pend = nil
		}
		r.mu.Unlock()
		if pend != nil && pend.job != nil {
			data, _ := msg["data"].(map[string]any)
			if data == nil {
				data, _ = msg["result"].(map[string]any)
			}
			if data == nil {
				data = map[string]any{"ok": false, "error": "empty result"}
			}
			r.emitJobEvent(pend.job, map[string]any{"type": "result", "task_id": pend.job.taskID, "data": data, "result": data})
		}
		return true
	case "drain_result":
		reqID, _ := msg["req_id"].(string)
		r.mu.Lock()
		pend := r.pending[reqID]
		if pend != nil && pend.app == app && pend.kind == "drain" {
			delete(r.pending, reqID)
		} else {
			pend = nil
		}
		r.mu.Unlock()
		if pend != nil {
			resp := make(map[string]any, len(msg))
			for k, v := range msg {
				if k == "type" || k == "req_id" || k == "protocol_version" {
					continue
				}
				resp[k] = v
			}
			pend.response <- resp
		}
		return true
	case "error":
		reqID, _ := msg["req_id"].(string)
		errMsg, _ := msg["error"].(string)
		if errMsg == "" {
			errMsg = "app error"
		}
		r.mu.Lock()
		pend := r.pending[reqID]
		if pend != nil && pend.app == app {
			delete(r.pending, reqID)
		} else {
			pend = nil
		}
		r.mu.Unlock()
		if pend != nil {
			if pend.kind == "task" && pend.job != nil {
				r.failJobs([]*taskJob{pend.job}, errMsg)
			} else if pend.kind == "drain" {
				pend.response <- map[string]any{"ok": false, "error": errMsg}
			}
		}
		return true
	default:
		return true
	}
}

func (r *AppRegistry) handleAppDisconnected(app *appLinkConn) {
	app.disconnectOnce.Do(func() {
		_ = app.conn.Close()
		var failedJobs []*taskJob
		var failedDrains []chan map[string]any
		r.mu.Lock()
		if r.app == app {
			r.app = nil
			r.state = "down"
			r.lastSeen = time.Now()
		}
		for reqID, pend := range r.pending {
			if pend.app != app {
				continue
			}
			delete(r.pending, reqID)
			if pend.kind == "task" && pend.job != nil {
				failedJobs = append(failedJobs, pend.job)
			} else if pend.kind == "drain" && pend.response != nil {
				failedDrains = append(failedDrains, pend.response)
			}
		}
		r.mu.Unlock()
		for _, ch := range failedDrains {
			ch <- map[string]any{"ok": false, "error": "app_link_closed"}
		}
		r.failJobs(failedJobs, "app_link_closed")
		r.logf("mesh endpoint: app link disconnected")
	})
}

func (r *AppRegistry) LayeredHealth() map[string]any {
	r.mu.Lock()
	defer r.mu.Unlock()
	h := make(map[string]any, len(r.health)+6)
	for k, v := range r.health {
		h[k] = v
	}
	state := r.state
	if state == "" {
		state = "unknown"
	}
	h["ok"] = true
	h["node_id"] = r.nodeIDValueLocked()
	h["app"] = state
	h["maintenance_capable"] = true
	h["transport"] = "up"
	h["transport_report"] = map[string]any{
		"mode":             "bridge_endpoint",
		"version":          BuildVersion,
		"protocol_version": framing.ProtocolVersion,
		"port":             int(BridgeEndpointPort),
		"app_state":        state,
		"app_registered":   r.app != nil && r.app.registered,
		"app_last_seen":    r.lastSeen.Unix(),
		"queue_len":        len(r.queue),
		"queue_max":        r.maxQueue,
		"uptime_s":         time.Since(r.startedAt).Seconds(),
	}
	h["bridge"] = map[string]any{
		"version":          BuildVersion,
		"protocol_version": framing.ProtocolVersion,
		"endpoint_port":    int(BridgeEndpointPort),
	}
	return h
}

func (r *AppRegistry) QueueLen() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.queue)
}

func (r *AppRegistry) AppState() string {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.state == "" {
		return "unknown"
	}
	return r.state
}

func isAppRegisterLine(line []byte) bool {
	var probe struct {
		Type string `json:"type"`
		Op   string `json:"op"`
	}
	if err := json.Unmarshal(line, &probe); err != nil {
		return false
	}
	return probe.Type == "app_register" || probe.Op == "app_register"
}
