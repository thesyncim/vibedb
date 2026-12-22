package raftservice

import (
	"testing"

	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftmodel"
)

func TestProgressMetricsPublishDivergence(t *testing.T) {
	known := raftmember.RuntimeIdentity{Group: raftmember.GroupKey{GroupID: [16]byte{1}}, MemberID: 1}
	var reported []uint64
	metrics := &ProgressMetrics{ReplicaDivergence: func(_ raftmember.GroupKey, found raftmodel.ReplicaDivergence) {
		reported = append(reported, found.Checks)
	}}
	if err := metrics.ConfigureGroups([]raftmember.RuntimeIdentity{known}); err != nil {
		t.Fatal(err)
	}
	require := func(divergent, undecided uint64) {
		t.Helper()
		if got := metrics.Snapshot(); got.DivergentReplicas != divergent || got.UndecidedDigestGroups != undecided {
			t.Fatalf("gauges = %d, %d, want %d, %d", got.DivergentReplicas, got.UndecidedDigestGroups, divergent, undecided)
		}
	}
	first := metrics.observeDivergence(known.Group)
	// A group added later has no per-group counters and still counts.
	second := metrics.observeDivergence(raftmember.GroupKey{GroupID: [16]byte{2}})
	first(&raftmodel.ReplicaDivergence{Checks: 1})
	require(0, 1)
	first(&raftmodel.ReplicaDivergence{Checks: 2, Divergent: []uint64{3}})
	second(&raftmodel.ReplicaDivergence{Checks: 1, Divergent: []uint64{2}})
	require(2, 0)
	if _, got, ok := metrics.GroupProgressMetrics(known.Group); !ok || got.DivergentReplicas != 1 {
		t.Fatalf("group gauge = %+v, %t", got, ok)
	}
	first(&raftmodel.ReplicaDivergence{Checks: 3, Divergent: []uint64{3}})
	first(&raftmodel.ReplicaDivergence{Checks: 4, Divergent: []uint64{3}})
	first(nil)
	require(1, 0)
	second(nil)
	require(0, 0)
	if want := []uint64{1, 2, 1, 4}; len(reported) != len(want) {
		t.Fatalf("reported checks %v, want %v", reported, want)
	}
}
