package multiraft

import "testing"

// TestThreeRealHostsClockTickWakesQuiescedGroupAndRequiesces pins that a
// stamp-only clock tick, proposed on the leader of a quiesced group, is a
// proposal like any other: it wakes the group on every member, commits and
// applies, and the group re-agrees on a marker naming the new commit.
func TestThreeRealHostsClockTickWakesQuiescedGroupAndRequiesces(t *testing.T) {
	h := newRealQuiescenceHarness(t, DefaultIdleQuiescenceTicks)
	h.settleQuiescent()
	before := h.agreedMarker(0)
	if _, err := h.hosts[0].ProposeClockTick(h.group); err != nil {
		t.Fatalf("ProposeClockTick: %v", err)
	}
	if q, _ := h.hosts[0].IsIdleQuiescent(h.group); q {
		t.Fatal("clock tick left the leader quiesced")
	}
	h.drainAll()
	for i, host := range h.hosts {
		if q, _ := host.IsIdleQuiescent(h.group); q {
			t.Fatalf("host %d still quiesced after the clock tick replicated", i)
		}
		st, err := host.Status(h.group)
		if err != nil || st.Applied <= before.Commit {
			t.Fatalf("host %d applied %d err=%v, want above %d", i, st.Applied, err, before.Commit)
		}
	}
	h.settleQuiescent()
	after := h.agreedMarker(0)
	if after.Term != before.Term || after.Leader != before.Leader || after.Commit <= before.Commit {
		t.Fatalf("re-agreed marker %+v, want same term and leader as %+v with a later commit", after, before)
	}
	for i := range h.hosts {
		if got := h.agreedMarker(i); got != after {
			t.Fatalf("host %d agreed %+v, want %+v", i, got, after)
		}
	}
}
