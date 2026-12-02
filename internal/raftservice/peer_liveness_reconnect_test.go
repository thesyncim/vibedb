package raftservice

import (
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/rafttransport"
)

// TestPeerLivenessKeepsBootAcrossDisconnect follows a busy peer through a
// reconnect and a restart as its streams present them: each stream opens with
// a hello carrying the boot incarnation, and every later frame carries none.
// The last known incarnation survives a disconnect, so a reconnect from the
// same process wakes nothing beyond the disconnect itself, and a reconnect
// from a restarted process wakes every group with a member on it at first
// contact.
func TestPeerLivenessKeepsBootAcrossDisconnect(t *testing.T) {
	local, a := livenessNode(1), livenessNode(2)
	sink := &recordingNodeWakeSink{}
	liveness := newPeerLiveness(local, 20*time.Millisecond, []rafttransport.NodeID{a}, []nodeWakeSink{sink})
	stream := func(boot uint64) {
		liveness.observe(a, boot)
		for range 3 {
			liveness.observe(a, 0)
		}
	}
	stream(11)
	if events := sink.take(); len(events) != 0 {
		t.Fatalf("first contact woke %+v", events)
	}
	liveness.disconnect(a)
	sink.take()
	stream(11)
	if events := sink.take(); len(events) != 0 {
		t.Fatalf("same-process reconnect woke %+v, want nothing", events)
	}
	liveness.disconnect(a)
	sink.take()
	stream(12)
	if events := sink.take(); len(events) != 1 || events[0] != (recordedNodeWake{a, nodeWakeMember}) {
		t.Fatalf("restarted peer's reconnect = %+v, want one member-scoped wake", events)
	}
}
