//go:build js && wasm

package main

import (
	"context"
	"errors"
	"io"
	"net"
	"syscall/js"
	"testing"
	"time"
)

func lifecycleTransport() *browserTransport {
	return &browserTransport{
		peers:   map[string]*browserPeer{},
		streams: map[string]*browserStream{},
		pending: map[string]*pendingDial{},
	}
}

func lifecyclePeer() *browserPeer {
	return &browserPeer{gate: make(chan struct{}, 1), owners: map[string]*peerOwner{}}
}

func reserveDial(t *browserTransport, id, peerKey, owner string, p *browserPeer) *pendingDial {
	ctx, cancel := context.WithCancel(context.Background())
	lease := p.owners[owner]
	if lease == nil {
		lease = &peerOwner{}
		p.owners[owner] = lease
	}
	call := &pendingDial{ctx: ctx, cancel: cancel, peer: p, peerKey: peerKey, owner: owner, lease: lease}
	p.pending++
	t.pending[id] = call
	return call
}

func releaseOwner(t *browserTransport, owner, addr string) {
	t.releasePeer(js.Undefined(), []js.Value{js.ValueOf(owner), js.ValueOf(addr), js.ValueOf("")})
}

func TestInvalidCandidatesDoNotAllocate(t *testing.T) {
	tr := lifecycleTransport()
	for i := 0; i < 10; i++ {
		result := tr.dial(js.Undefined(), []js.Value{js.ValueOf(map[string]any{
			"id": "invalid", "owner": "owner", "addr": "not-a-tailcat-address", "port": 80,
		})}).(js.Value)
		// Consume the rejection without retaining a Go callback.
		result.Call("catch", js.Global().Get("Function").New("return undefined"))
	}
	if len(tr.peers) != 0 || len(tr.pending) != 0 {
		t.Fatal("invalid candidates allocated cache entries")
	}
}

func TestFailedDialReclaimsOnlyAfterLastPending(t *testing.T) {
	tr := lifecycleTransport()
	p := lifecyclePeer()
	tr.peers["addr\n"] = p
	first := reserveDial(tr, "first", "addr\n", "owner", p)
	second := reserveDial(tr, "second", "addr\n", "owner", p)
	defer first.cancel()
	defer second.cancel()
	failure := errors.New("dial failed")
	if err := tr.finishDial("first", first, nil, failure); err != failure {
		t.Fatal(err)
	}
	if tr.peers["addr\n"] != p || p.pending != 1 {
		t.Fatal("peer with another pending dial was reclaimed")
	}
	tr.finishDial("second", second, nil, failure)
	if len(tr.peers) != 0 || p.pending != 0 || !p.detached {
		t.Fatal("idle failed peer was not reclaimed")
	}
}

func TestRepeatedFailedPeersDoNotExhaustCache(t *testing.T) {
	tr := lifecycleTransport()
	for i := 0; i < 12; i++ {
		p := lifecyclePeer()
		tr.peers["addr\n"] = p
		call := reserveDial(tr, "failed", "addr\n", "owner", p)
		tr.finishDial("failed", call, nil, errors.New("network unavailable"))
		call.cancel()
		if len(tr.peers) != 0 {
			t.Fatal("failed attempt retained a cache slot")
		}
	}
	p := lifecyclePeer()
	tr.peers["addr\n"] = p
	call := reserveDial(tr, "success", "addr\n", "owner", p)
	defer call.cancel()
	conn, remote := net.Pipe()
	defer remote.Close()
	p.active.Add(1)
	if err := tr.finishDial("success", call, conn, nil); err != nil {
		t.Fatal(err)
	}
	if len(tr.streams) != 1 || tr.peers["addr\n"] != p {
		t.Fatal("successful attempt after failures was not retained")
	}
	tr.closeStream(js.Undefined(), []js.Value{js.ValueOf("success")})
	releaseOwner(tr, "owner", "addr")
}

func TestFailedDialPreservesActivePeer(t *testing.T) {
	tr := lifecycleTransport()
	p := lifecyclePeer()
	p.active.Store(1)
	tr.peers["addr\n"] = p
	call := reserveDial(tr, "dial", "addr\n", "owner", p)
	defer call.cancel()
	tr.finishDial("dial", call, nil, context.Canceled)
	if tr.peers["addr\n"] != p || p.detached {
		t.Fatal("failed dial reclaimed an active peer")
	}
	p.release()
	releaseOwner(tr, "owner", "addr")
}

func TestOwnerReleaseIsNonblockingAndShared(t *testing.T) {
	tr := lifecycleTransport()
	p := lifecyclePeer()
	p.owners["first"] = &peerOwner{}
	p.owners["second"] = &peerOwner{}
	tr.peers["addr\n"] = p
	p.gate <- struct{}{} // Simulate a network dial holding the gate.
	releaseOwner(tr, "unknown", "addr")
	releaseOwner(tr, "first", "addr")
	if tr.peers["addr\n"] != p || p.detached {
		t.Fatal("release affected another transport's lease")
	}
	releaseOwner(tr, "second", "addr")
	releaseOwner(tr, "second", "addr")
	tr.shutdown(js.Undefined(), nil)
	if len(tr.peers) != 0 || !p.detached {
		t.Fatal("last owner did not detach peer synchronously")
	}
	<-p.gate
	// The asynchronous closer must eventually leave the gate available.
	select {
	case p.gate <- struct{}{}:
		<-p.gate
	case <-time.After(time.Second):
		t.Fatal("asynchronous close did not release gate")
	}
}

func TestReleasedLateDialCannotRemoveReplacement(t *testing.T) {
	tr := lifecycleTransport()
	old := lifecyclePeer()
	tr.peers["addr\n"] = old
	call := reserveDial(tr, "late", "addr\n", "owner", old)
	defer call.cancel()
	releaseOwner(tr, "owner", "addr")
	if call.ctx.Err() != context.Canceled || len(tr.pending) != 1 {
		t.Fatal("release did not cancel and retain the pending reservation")
	}
	fresh := lifecyclePeer()
	tr.peers["addr\n"] = fresh
	conn, remote := net.Pipe()
	defer remote.Close()
	old.active.Add(1) // connect reports a successful but late connection.
	if err := tr.finishDial("late", call, conn, nil); !errors.Is(err, context.Canceled) {
		t.Fatalf("late dial error = %v", err)
	}
	if tr.peers["addr\n"] != fresh || len(tr.streams) != 0 || old.active.Load() != 0 {
		t.Fatal("late dial registered a stream or removed its replacement")
	}
	if _, err := remote.Write([]byte("closed")); !errors.Is(err, io.ErrClosedPipe) {
		t.Fatalf("late connection was not closed: %v", err)
	}
}

func TestReacquiredOwnerRejectsOldLease(t *testing.T) {
	tr := lifecycleTransport()
	p := lifecyclePeer()
	p.owners["other"] = &peerOwner{}
	tr.peers["addr\n"] = p
	call := reserveDial(tr, "late", "addr\n", "owner", p)
	defer call.cancel()
	// Emulate lease release/reacquisition independently of cancellation, to
	// verify the registration guard rather than just the context guard.
	delete(p.owners, "owner")
	p.owners["owner"] = &peerOwner{}
	conn, remote := net.Pipe()
	defer remote.Close()
	p.active.Add(1)
	if err := tr.finishDial("late", call, conn, nil); err == nil {
		t.Fatal("old lease registered a stream after reacquisition")
	}
	if len(tr.streams) != 0 || p.active.Load() != 0 {
		t.Fatal("old lease leaked an active stream")
	}
}

func TestCloseAndRepeatedShutdownRetainPendingUntilCompletion(t *testing.T) {
	tr := lifecycleTransport()
	p := lifecyclePeer()
	tr.peers["addr\n"] = p
	call := reserveDial(tr, "pending", "addr\n", "owner", p)
	defer call.cancel()
	conn, remote := net.Pipe()
	defer remote.Close()
	p.active.Store(1)
	tr.streams["active"] = &browserStream{conn: conn, peer: p}
	tr.closeStream(js.Undefined(), []js.Value{js.ValueOf("pending")})
	tr.shutdown(js.Undefined(), nil)
	tr.shutdown(js.Undefined(), nil)
	if call.ctx.Err() != context.Canceled || p.pending != 1 || len(tr.pending) != 1 {
		t.Fatal("shutdown lost a pending reservation")
	}
	if p.active.Load() != 0 || len(tr.streams) != 0 || len(tr.peers) != 0 {
		t.Fatal("repeated shutdown released streams incorrectly")
	}
	tr.finishDial("pending", call, nil, context.Canceled)
	if len(tr.pending) != 0 || p.pending != 0 {
		t.Fatal("canceled completion did not clear reservation")
	}
}
