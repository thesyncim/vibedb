package raftservice

import (
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/rafttransport"
)

// TestPeerLivenessStandingLapseCostsNothingPerPulse holds two peers lapsed
// for 100 pulses across two sinks. Each sink hears each lapse once, on its
// edge; while no group on a sink enters quiescence, later pulses report
// nothing. One sink's quiescence entry count then moves: that sink alone hears
// both standing lapses once more, so a group that quiesced under a lapsed
// leader after the first wake is still woken (the level-triggered guarantee).
func TestPeerLivenessStandingLapseCostsNothingPerPulse(t *testing.T) {
	const tick = 20 * time.Millisecond
	local, a, b := livenessNode(1), livenessNode(2), livenessNode(3)
	first, second := &recordingNodeWakeSink{}, &recordingNodeWakeSink{}
	liveness := newPeerLiveness(local, tick, []rafttransport.NodeID{a, b}, []nodeWakeSink{first, second})
	start := liveness.epoch.Add(time.Second)
	pulse := func(from, count int) {
		for index := from; index < from+count; index++ {
			liveness.check(start.Add(time.Duration(index) * tick))
		}
	}
	pulse(0, 100)
	for name, sink := range map[string]*recordingNodeWakeSink{"first": first, "second": second} {
		if events := sink.take(); len(events) != 2 || !containsWake(events, recordedNodeWake{a, nodeWakeLed}) ||
			!containsWake(events, recordedNodeWake{b, nodeWakeLed}) {
			t.Fatalf("%s sink heard %d notifications in 100 pulses with two lapsed peers (%+v), want one per peer",
				name, len(events), events)
		}
	}

	first.entries.Add(1)
	pulse(100, 100)
	if events := first.take(); len(events) != 2 || !containsWake(events, recordedNodeWake{a, nodeWakeLed}) ||
		!containsWake(events, recordedNodeWake{b, nodeWakeLed}) {
		t.Fatalf("sink whose entry count moved heard %+v, want both standing lapses once more", events)
	}
	if events := second.take(); len(events) != 0 {
		t.Fatalf("sink whose entry count stayed heard %+v, want nothing", events)
	}

	// Hearing a peer clears its lapse; silence past the bound again is a new
	// edge, reported even though no entry count moved.
	liveness.observe(a, 0)
	pulse(200, 1)
	pulse(200+int(liveness.lapse/tick)+1, 1)
	for name, sink := range map[string]*recordingNodeWakeSink{"first": first, "second": second} {
		if events := sink.take(); len(events) != 1 || events[0] != (recordedNodeWake{a, nodeWakeLed}) {
			t.Fatalf("%s sink on a's new lapse heard %+v, want a once", name, events)
		}
	}
}

// TestPeerLivenessForgetsRetiredPeer checks that a peer the registry retired
// is dropped: it is never reported lapsed again, whatever the sinks' counts.
func TestPeerLivenessForgetsRetiredPeer(t *testing.T) {
	const tick = 20 * time.Millisecond
	local, a, b := livenessNode(1), livenessNode(2), livenessNode(3)
	sink := &recordingNodeWakeSink{}
	liveness := newPeerLiveness(local, tick, []rafttransport.NodeID{a, b}, []nodeWakeSink{sink})
	start := liveness.epoch.Add(time.Second)
	liveness.check(start)
	sink.take()
	liveness.forget(a)
	if _, ok := (*liveness.peers.Load())[a]; ok {
		t.Fatal("retired peer still tracked")
	}
	for index := 1; index <= 10; index++ {
		sink.entries.Add(1)
		liveness.check(start.Add(time.Duration(index) * tick))
	}
	for _, event := range sink.take() {
		if event.node == a {
			t.Fatalf("retired peer reported lapsed: %+v", event)
		}
	}
}
