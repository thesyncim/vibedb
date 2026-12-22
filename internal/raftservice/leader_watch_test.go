package raftservice

import (
	"testing"

	"github.com/thesyncim/vibedb/internal/raftmember"
)

func TestLeaderWatchReportsNewLeadersWhileArmed(t *testing.T) {
	var w LeaderWatch
	reports := 0
	one, two := raftmember.GroupKey{GroupID: [16]byte{1}}, raftmember.GroupKey{GroupID: [16]byte{2}}
	see := func(group raftmember.GroupKey, leader, term uint64, want int) {
		t.Helper()
		if w.active() {
			w.observe(raftmember.RuntimeStatus{LeaderID: leader, Term: term}, group)
		}
		if reports != want {
			t.Fatalf("group %x leader %d term %d: %d reports, want %d", group.GroupID[0], leader, term, reports, want)
		}
	}
	see(one, 1, 1, 0)
	w.Arm(func() { reports++ })
	see(one, 0, 2, 0) // no leader
	see(one, 1, 1, 1)
	see(one, 1, 1, 1)
	see(two, 1, 1, 2)
	see(one, 1, 3, 3) // the same leader was elected again
	see(one, 2, 4, 4)
	w.Arm(func() { reports++ }) // still armed: what it saw stays seen
	see(one, 2, 4, 4)
	w.Disarm()
	see(one, 3, 5, 4)
	w.Arm(func() { reports++ })
	see(one, 3, 5, 5)
}

func TestLeaderWatchIdleTurnDoesNotAllocate(t *testing.T) {
	var none *LeaderWatch
	w := new(LeaderWatch)
	if n := testing.AllocsPerRun(1000, func() {
		if none.active() || w.active() {
			t.Error("an unarmed watch is active")
		}
	}); n != 0 {
		t.Fatalf("unarmed: %v allocs", n)
	}
	w.Arm(func() {})
	status := raftmember.RuntimeStatus{LeaderID: 1, Term: 1}
	w.observe(status, raftmember.GroupKey{})
	if n := testing.AllocsPerRun(1000, func() { w.observe(status, raftmember.GroupKey{}) }); n != 0 {
		t.Fatalf("armed, same leader: %v allocs", n)
	}
}
