package splitcontroller

import (
	"errors"
	"testing"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"go.etcd.io/raft/v3"
)

func TestPlanRebaseUnrelatedCatalogPublication(t *testing.T) {
	plan, _, _, _ := testPlan(t)
	origCurrent, origNext := plan.CatalogGeneration()

	// Advance catalog by +3 via an unrelated distribution/table addition while
	// keeping the split's own distribution manifest byte-identical.
	otherManifest, err := distribution.NewManifest("unrelated", 1, []distribution.Shard{{
		ID: "u-0", Range: plan.source.Range,
		AllocationGeneration: 1, Epoch: 1,
		Leaders: []distribution.EndpointID{"node-a"},
	}})
	if err != nil {
		t.Fatal(err)
	}
	advanced, err := gateway.NewSnapshot(distribution.ClusterConfig{
		Distributions: []distribution.DistributionSpec{
			{Name: plan.source.Distribution, Arity: 1, MapperVersion: distribution.NativeMapperVersion},
			{Name: "unrelated", Arity: 1, MapperVersion: distribution.NativeMapperVersion},
		},
		Placements: []distribution.TablePlacement{
			{Table: "docs", Distribution: plan.source.Distribution, Columns: []string{"/tenant"}},
			{Table: "unrelated", Distribution: "unrelated", Columns: []string{"/id"}},
		},
		Manifests: []*distribution.Manifest{plan.sourceManifest, otherManifest},
	}, map[distribution.EndpointID]string{
		"node-a": "127.0.0.1:1",
		"node-b": "127.0.0.1:2",
	}, origCurrent+3)
	if err != nil {
		t.Fatal(err)
	}

	rebased, changed, err := plan.RebaseUnrelatedCatalog(advanced)
	if err != nil {
		t.Fatalf("RebaseUnrelatedCatalog: %v", err)
	}
	if !changed {
		t.Fatal("expected changed=true for unrelated catalog advance")
	}
	gotCurrent, gotNext := rebased.CatalogGeneration()
	if gotCurrent != origCurrent+3 || gotNext != origCurrent+4 || origNext != origCurrent+1 {
		t.Fatalf("rebased generations = %d/%d, want %d/%d", gotCurrent, gotNext, origCurrent+3, origCurrent+4)
	}

	// No-op when already at current generation.
	same, changed, err := rebased.RebaseUnrelatedCatalog(advanced)
	if err != nil || changed || same != rebased {
		t.Fatalf("idempotent rebase = (%v, %v, %v)", same, changed, err)
	}

	// Must fail closed if the split's own distribution manifest actually changed.
	mutatedManifest, err := distribution.NewManifest(plan.source.Distribution, plan.sourceManifest.Version()+1, []distribution.Shard{{
		ID: plan.source.Shard, Range: plan.source.Range,
		AllocationGeneration: plan.source.AllocationGeneration + 1,
		Epoch:                plan.source.OwnershipEpoch + 1,
		Leaders:              []distribution.EndpointID{"node-b"},
	}})
	if err != nil {
		t.Fatal(err)
	}
	conflicting, err := gateway.NewSnapshot(distribution.ClusterConfig{
		Distributions: []distribution.DistributionSpec{
			{Name: plan.source.Distribution, Arity: 1, MapperVersion: distribution.NativeMapperVersion},
		},
		Placements: []distribution.TablePlacement{
			{Table: "docs", Distribution: plan.source.Distribution, Columns: []string{"/tenant"}},
		},
		Manifests: []*distribution.Manifest{mutatedManifest},
	}, map[distribution.EndpointID]string{
		"node-a": "127.0.0.1:1",
		"node-b": "127.0.0.1:2",
	}, origCurrent+4)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := plan.RebaseUnrelatedCatalog(conflicting); !errors.Is(err, ErrTopologyConflict) {
		t.Fatalf("conflicting rebase err = %v, want ErrTopologyConflict", err)
	}
}

func TestSelectSourceLeaderReplicaFollowsHighestTermLeader(t *testing.T) {
	// Replica 1 was leader in term 5 (stale); replica 2 won election in term 6.
	statuses := []raftmember.RuntimeStatus{
		{MemberID: 1, LeaderID: 1, Term: 5, RaftState: raft.StateLeader},
		{MemberID: 2, LeaderID: 2, Term: 6, RaftState: raft.StateLeader},
		{MemberID: 3, LeaderID: 2, Term: 6, RaftState: raft.StateFollower},
	}
	leader, ok := SelectSourceLeaderReplica(statuses)
	if !ok || leader != 2 {
		t.Fatalf("SelectSourceLeaderReplica = (%d, %v), want (2, true)", leader, ok)
	}
	// No leader when all followers/candidates.
	if _, ok := SelectSourceLeaderReplica([]raftmember.RuntimeStatus{
		{MemberID: 1, LeaderID: 0, Term: 7, RaftState: raft.StateCandidate},
		{MemberID: 2, LeaderID: 0, Term: 7, RaftState: raft.StateFollower},
	}); ok {
		t.Fatal("expected no leader during election")
	}
}
