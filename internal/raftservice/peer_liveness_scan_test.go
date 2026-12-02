package raftservice

import (
	"testing"

	"github.com/thesyncim/vibedb/internal/multiraft"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/rafttransport"
)

type countingWakeHost struct {
	*activeTickFakeHost
	entries uint64
	scans   int
}

func (host *countingWakeHost) QuiescenceEntries() uint64 { return host.entries }

func (host *countingWakeHost) WakeQuiescentGroups(match multiraft.QuiescentMatch) int {
	host.scans++
	if match(raftmember.GroupKey{}, 1, nil) {
		return 1
	}
	return 0
}

// TestOwnerRepeatedLapseScansOnlyAfterNewQuiescence pins the per-pulse cost
// of a peer that stays lapsed: the level-triggered wake is repeated every
// pulse, but the owner scans its groups again only when some group entered
// quiescence since its last scan for that node.
func TestOwnerRepeatedLapseScansOnlyAfterNewQuiescence(t *testing.T) {
	a, b := livenessNode(2), livenessNode(3)
	host := &countingWakeHost{activeTickFakeHost: &activeTickFakeHost{}, entries: 5}
	owner := &Owner{host: host, wakeAllNotify: make(chan struct{}, 1)}
	owner.nodeWakes.resolver = mapResolver{{0, 1}: a, {0, 2}: b}

	pulse := func(nodes ...rafttransport.NodeID) {
		for _, node := range nodes {
			owner.notifyNodeWake(node, nodeWakeLed)
		}
		owner.applyNodeWakes()
	}
	pulse(a)
	if host.scans != 1 {
		t.Fatalf("first lapse scans = %d, want 1", host.scans)
	}
	for range 10 {
		pulse(a)
	}
	if host.scans != 1 {
		t.Fatalf("repeated lapse with no new quiescence scanned %d times, want 1", host.scans)
	}
	host.entries++
	pulse(a)
	if host.scans != 2 {
		t.Fatalf("lapse after a new quiescence scans = %d, want 2", host.scans)
	}
	pulse(a, b)
	if host.scans != 3 {
		t.Fatalf("a newly lapsed node scans = %d, want 3", host.scans)
	}
	owner.notifyNodeWake(a, nodeWakeMember)
	owner.applyNodeWakes()
	if host.scans != 4 {
		t.Fatalf("a restart event scans = %d, want 4", host.scans)
	}
}
