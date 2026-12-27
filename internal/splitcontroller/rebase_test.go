package splitcontroller

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"strconv"
	"testing"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/rangesplit"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"go.etcd.io/raft/v3"
)

func TestPlanRebaseUnrelatedCatalogPublication(t *testing.T) {
	plan, catalog, _, _ := testPlan(t)
	origCurrent, origNext := plan.CatalogGeneration()

	// Unrelated +1 catalog advance (gen == origNext while split is NOT yet
	// published) must rebase instead of treating the snapshot as published or
	// failing closed.
	plusOne := snapshotWithUnrelatedTable(t, catalog, "unrelated_one", "unrelated_one", origCurrent+1)
	rebasedOne, changed, err := plan.RebaseUnrelatedCatalog(plusOne)
	if err != nil {
		t.Fatalf("RebaseUnrelatedCatalog(+1): %v", err)
	}
	if !changed {
		t.Fatal("expected changed=true for +1 unrelated catalog advance")
	}
	if cur, next := rebasedOne.CatalogGeneration(); cur != origCurrent+1 || next != origCurrent+2 {
		t.Fatalf("rebased(+1) generations = %d/%d, want %d/%d", cur, next, origCurrent+1, origCurrent+2)
	}
	if rebasedOne.planSourceGeneration() != origCurrent || rebasedOne.planTargetRouteGeneration() != origNext {
		t.Fatalf("origin generations mutated on +1 rebase: %d/%d, want %d/%d",
			rebasedOne.planSourceGeneration(), rebasedOne.planTargetRouteGeneration(), origCurrent, origNext)
	}

	// Advance catalog by +3 via an unrelated distribution/table addition while
	// keeping the split's own distribution manifest byte-identical.
	advanced := snapshotWithUnrelatedTable(t, plusOne, "unrelated", "unrelated", origCurrent+3)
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
	if rebased.OperationID() != plan.OperationID() {
		t.Fatal("rebase changed operation identity")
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

	// Must fail closed if the split table's placement is moved or dropped.
	otherManifest, err := distribution.NewManifest("other_dist", 1, []distribution.Shard{{
		ID: "o-0", Range: plan.source.Range, AllocationGeneration: 1, Epoch: 1,
		Leaders: []distribution.EndpointID{"node-a"},
	}})
	if err != nil {
		t.Fatal(err)
	}
	reassigned, err := gateway.NewSnapshot(distribution.ClusterConfig{
		Distributions: []distribution.DistributionSpec{
			{Name: plan.source.Distribution, Arity: 1, MapperVersion: distribution.NativeMapperVersion},
			{Name: "other_dist", Arity: 1, MapperVersion: distribution.NativeMapperVersion},
		},
		Placements: []distribution.TablePlacement{
			{Table: "docs", Distribution: "other_dist", Columns: []string{"/tenant"}},
		},
		Manifests: []*distribution.Manifest{plan.sourceManifest, otherManifest},
	}, map[distribution.EndpointID]string{
		"node-a": "127.0.0.1:1",
		"node-b": "127.0.0.1:2",
	}, origCurrent+5)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := plan.RebaseUnrelatedCatalog(reassigned); !errors.Is(err, ErrTopologyConflict) {
		t.Fatalf("reassigned table placement err = %v, want ErrTopologyConflict", err)
	}
}

func TestReplicatedPlanRebasePreservesAppliedSourceFenceAndRejectsSourceMutation(t *testing.T) {
	plan, catalog, _ := testReplicatedProjectionPlan(t)
	origCurrent, origNext := plan.CatalogGeneration()
	origIntent, err := AppendPlanIntent(nil, catalog, plan)
	if err != nil {
		t.Fatal(err)
	}
	origDigest := sha256.Sum256(origIntent)

	// Unrelated +1 and +3 table publications on a replicated catalog snapshot.
	cat20 := snapshotWithUnrelatedTable(t, catalog, "unrelated_a", "unrelated_a", origCurrent+1)
	cat22 := snapshotWithUnrelatedTable(t, cat20, "unrelated_b", "unrelated_b", origCurrent+3)

	rebased, changed, err := plan.RebaseUnrelatedCatalog(cat22)
	if err != nil || !changed {
		t.Fatalf("replicated RebaseUnrelatedCatalog = (%v, %v, %v)", rebased, changed, err)
	}
	if cur, next := rebased.CatalogGeneration(); cur != 22 || next != 23 {
		t.Fatalf("rebased generations = %d/%d, want 22/23", cur, next)
	}
	if rebased.planSourceGeneration() != origCurrent || rebased.planTargetRouteGeneration() != origNext {
		t.Fatalf("rebased origin generations = %d/%d, want %d/%d",
			rebased.planSourceGeneration(), rebased.planTargetRouteGeneration(), origCurrent, origNext)
	}

	// Canonical intent bytes and PlanDigest remain identical across rebases.
	rebasedIntent, err := AppendPlanIntent(nil, cat22, rebased)
	if err != nil || !bytes.Equal(rebasedIntent, origIntent) || sha256.Sum256(rebasedIntent) != origDigest {
		t.Fatalf("rebased intent diverged: err=%v equal=%v", err, bytes.Equal(rebasedIntent, origIntent))
	}
	openedPre, err := OpenPlanIntent(origIntent, cat22)
	if err != nil {
		t.Fatalf("OpenPlanIntent(rebased pre-publish): %v", err)
	}
	if cur, next := openedPre.CatalogGeneration(); cur != 22 || next != 23 || openedPre.OperationID() != plan.OperationID() {
		t.Fatalf("openedPre generations=%d/%d opMatch=%v", cur, next, openedPre.OperationID() == plan.OperationID())
	}

	// Projecting replicated split descriptors at rebased generation 23 keeps
	// the retained shard's applied RouteGeneration pinned to origNext (20) so
	// it matches the sealed Raft binding.
	descriptors, err := rebased.projectReplicatedSplitDescriptors(cat22, [32]byte{9})
	if err != nil {
		t.Fatalf("projectReplicatedSplitDescriptors(rebased): %v", err)
	}
	published23, err := gateway.BuildManifestTransitionsWithReplicatedMetadata(
		cat22, []*distribution.Manifest{rebased.targetManifest}, rebased.next, descriptors,
	)
	if err != nil {
		t.Fatalf("BuildManifestTransitionsWithReplicatedMetadata(23): %v", err)
	}
	if stage, err := plan.catalogStage(published23); err != nil || stage != catalogTarget {
		t.Fatalf("catalogStage(published23) = (%d, %v), want catalogTarget", stage, err)
	}

	// Another unrelated DDL after publication (23 -> 25) still resolves cleanly
	// as catalogTarget and survives OpenPlanIntent restart recovery.
	postDDL25 := snapshotWithUnrelatedTable(t, published23, "unrelated_c", "unrelated_c", 25)
	if stage, err := plan.catalogStage(postDDL25); err != nil || stage != catalogTarget {
		t.Fatalf("catalogStage(postDDL25) = (%d, %v), want catalogTarget", stage, err)
	}
	if unchanged, changed, err := plan.RebaseUnrelatedCatalog(postDDL25); err != nil || changed || unchanged != plan {
		t.Fatalf("post-publish RebaseUnrelatedCatalog = (%v, %v, %v), want (plan, false, nil)", unchanged, changed, err)
	}
	openedPost, err := OpenPlanIntent(origIntent, postDDL25)
	if err != nil || openedPost.OperationID() != plan.OperationID() {
		t.Fatalf("OpenPlanIntent(post-publish +2): err=%v", err)
	}
	if again, err := AppendPlanIntent(nil, postDDL25, openedPost); err != nil || !bytes.Equal(again, origIntent) {
		t.Fatalf("AppendPlanIntent(post-publish +2) diverged: err=%v", err)
	}

	// Mutating the split's own replicated source authority (e.g. SchemaGeneration
	// or ReplicaSetVersion) at a newer catalog generation must fail closed.
	for name, mutate := range map[string]func(*gateway.ReplicatedShardDescriptor){
		"schema generation":   func(d *gateway.ReplicatedShardDescriptor) { d.Command.SchemaGeneration++ },
		"replica set version": func(d *gateway.ReplicatedShardDescriptor) { d.Command.ReplicaSetVersion++ },
		"protection epoch":    func(d *gateway.ReplicatedShardDescriptor) { d.Command.ProtectionEpoch++ },
	} {
		t.Run(name, func(t *testing.T) {
			mutated := snapshotWithMutatedReplicatedSource(t, cat22, plan.source.Distribution, plan.source.Shard, 24, mutate)
			if _, _, err := plan.RebaseUnrelatedCatalog(mutated); !errors.Is(err, ErrTopologyConflict) {
				t.Fatalf("mutated %s rebase err = %v, want ErrTopologyConflict", name, err)
			}
			if _, err := OpenPlanIntent(origIntent, mutated); !errors.Is(err, ErrPlanIntent) {
				t.Fatalf("mutated %s OpenPlanIntent err = %v, want ErrPlanIntent", name, err)
			}
		})
	}
}

func snapshotWithUnrelatedTable(
	t testing.TB,
	base *gateway.Snapshot,
	table string,
	dist distribution.DistributionName,
	nextGen uint64,
) *gateway.Snapshot {
	t.Helper()
	var (
		specs      []distribution.DistributionSpec
		placements []distribution.TablePlacement
		manifests  []*distribution.Manifest
		endpoints  = make(map[distribution.EndpointID]string)
	)
	for i := 0; i < base.DistributionCount(); i++ {
		spec, _ := base.DistributionAt(i)
		specs = append(specs, spec)
	}
	for i := 0; i < base.PlacementCount(); i++ {
		placement, _ := base.PlacementAt(i)
		placements = append(placements, placement)
	}
	var leaderEndpoint distribution.EndpointID
	for i := 0; i < base.ManifestCount(); i++ {
		manifest, _ := base.ManifestAt(i)
		manifests = append(manifests, manifest)
		for s := 0; s < manifest.ShardCount(); s++ {
			info, _ := manifest.ShardInfo(s)
			for _, leader := range info.Leaders {
				if leaderEndpoint == "" {
					leaderEndpoint = leader
				}
				if addr, err := base.Address(leader); err == nil {
					endpoints[leader] = addr
				}
			}
		}
	}
	descriptors := base.ReplicatedShardDescriptors()
	for _, d := range descriptors {
		for _, r := range d.Replicas {
			for _, ep := range []distribution.EndpointID{r.Endpoint, r.NativeEndpoint, r.ControlEndpoint} {
				if addr, err := base.Address(ep); err == nil {
					endpoints[ep] = addr
				}
			}
		}
	}
	// Preserve any child target endpoints referenced in base's endpoint table
	// (e.g. node-b..node-d from testPlan / testReplicatedProjectionPlan).
	for _, ep := range []distribution.EndpointID{
		"node-a", "node-b", "node-c", "node-d",
		"node-b-peer", "node-c-peer", "node-d-peer",
		"node-b-native", "node-c-native", "node-d-native",
		"node-b-control", "node-c-control", "node-d-control",
		"source-a", "source-b", "source-c",
		"source-a-native", "source-b-native", "source-c-native",
		"source-a-control", "source-b-control", "source-c-control",
	} {
		if addr, err := base.Address(ep); err == nil {
			endpoints[ep] = addr
		}
	}
	unrelatedManifest, err := distribution.NewManifest(dist, 1, []distribution.Shard{{
		ID:                   distribution.ShardID("u-" + strconv.FormatUint(nextGen, 10)),
		Range:                distribution.KeyRange{End: distribution.KeyspaceEnd{Max: true}},
		AllocationGeneration: 1,
		Epoch:                1,
		Leaders:              []distribution.EndpointID{leaderEndpoint},
	}})
	if err != nil {
		t.Fatal(err)
	}
	specs = append(specs, distribution.DistributionSpec{
		Name: dist, Arity: 1, MapperVersion: distribution.NativeMapperVersion,
	})
	placements = append(placements, distribution.TablePlacement{
		Table: table, Distribution: dist, Columns: []string{"/id"},
	})
	manifests = append(manifests, unrelatedManifest)
	cfg := distribution.ClusterConfig{
		Distributions: specs,
		Placements:    placements,
		Manifests:     manifests,
	}
	if len(descriptors) > 0 {
		snap, err := gateway.NewSnapshotWithReplicatedTableMetadata(
			cfg, endpoints, nextGen, nil, nil, descriptors, base.ReplicatedTableProfiles(),
		)
		if err != nil {
			t.Fatal(err)
		}
		return snap
	}
	snap, err := gateway.NewSnapshot(cfg, endpoints, nextGen)
	if err != nil {
		t.Fatal(err)
	}
	return snap
}

func snapshotWithMutatedReplicatedSource(
	t testing.TB,
	base *gateway.Snapshot,
	dist distribution.DistributionName,
	shard distribution.ShardID,
	nextGen uint64,
	mutate func(*gateway.ReplicatedShardDescriptor),
) *gateway.Snapshot {
	t.Helper()
	var (
		specs      []distribution.DistributionSpec
		placements []distribution.TablePlacement
		manifests  []*distribution.Manifest
		endpoints  = make(map[distribution.EndpointID]string)
	)
	for i := 0; i < base.DistributionCount(); i++ {
		spec, _ := base.DistributionAt(i)
		specs = append(specs, spec)
	}
	for i := 0; i < base.PlacementCount(); i++ {
		placement, _ := base.PlacementAt(i)
		placements = append(placements, placement)
	}
	for i := 0; i < base.ManifestCount(); i++ {
		manifest, _ := base.ManifestAt(i)
		manifests = append(manifests, manifest)
		for s := 0; s < manifest.ShardCount(); s++ {
			info, _ := manifest.ShardInfo(s)
			for _, leader := range info.Leaders {
				if addr, err := base.Address(leader); err == nil {
					endpoints[leader] = addr
				}
			}
		}
	}
	descriptors := base.ReplicatedShardDescriptors()
	profiles := base.ReplicatedTableProfiles()
	mutated := false
	for i := range descriptors {
		for _, r := range descriptors[i].Replicas {
			for _, ep := range []distribution.EndpointID{r.Endpoint, r.NativeEndpoint, r.ControlEndpoint} {
				if addr, err := base.Address(ep); err == nil {
					endpoints[ep] = addr
				}
			}
		}
		if descriptors[i].Distribution == dist && descriptors[i].Shard == shard {
			mutate(&descriptors[i])
			mutated = true
			for p := range profiles {
				if pl, ok := base.Placement(profiles[p].Table); ok && pl.Distribution == dist {
					profiles[p].SchemaGeneration = descriptors[i].Command.SchemaGeneration
				}
			}
		}
	}
	if !mutated {
		t.Fatalf("source descriptor %s/%s not found", dist, shard)
	}
	for _, ep := range []distribution.EndpointID{
		"node-a", "node-b", "node-c", "node-d",
		"node-b-peer", "node-c-peer", "node-d-peer",
		"node-b-control", "node-c-control", "node-d-control",
	} {
		if addr, err := base.Address(ep); err == nil {
			endpoints[ep] = addr
		}
	}
	snap, err := gateway.NewSnapshotWithReplicatedTableMetadata(
		distribution.ClusterConfig{
			Distributions: specs, Placements: placements, Manifests: manifests,
		},
		endpoints, nextGen, nil, nil, descriptors, profiles,
	)
	if err != nil {
		t.Fatal(err)
	}
	return snap
}

func testRetainedPruneCertificateAt(
	t testing.TB, plan *Plan, published *gateway.Snapshot, cutover rangesplit.CutoverCertificate,
) gateway.RetainedPruneCertificate {
	t.Helper()
	member := gateway.ClusterCatalogDrainMember{Node: rafttransport.NodeID{3}, Incarnation: 4}
	trust := rafttransport.TrustDomain{ClusterID: [16]byte{1}, ClusterIncarnation: [16]byte{2}}
	coordinator, err := gateway.NewClusterCatalogDrainCoordinator(
		trust, []gateway.ClusterCatalogDrainMember{member},
		localCatalogDrainCollector{holder: gateway.NewCatalogHolder(published), member: member},
	)
	if err != nil {
		t.Fatal(err)
	}
	digest, err := gateway.CatalogSnapshotDigest(published)
	if err != nil {
		t.Fatal(err)
	}
	drain, err := coordinator.CertifyClusterCatalogDrain(
		context.Background(),
		clusterPlanCatalogDrainRequest(planCatalogDrainRequestAt(plan, published.Generation(), digest)),
	)
	if err != nil {
		t.Fatal(err)
	}
	certificate, err := deriveRetainedPruneCertificate(plan, published, cutover, drain)
	if err != nil {
		t.Fatal(err)
	}
	return certificate
}

func testSourceServingState(
	plan *Plan,
	state replicatedstate.State,
	member, leader, term uint64,
	raftState raft.StateType,
) raftservice.ServingState {
	binding := state.Binding
	return raftservice.ServingState{
		Identity: raftmember.RuntimeIdentity{
			Group: raftmember.GroupKey{
				ClusterID: [16]byte(binding.ClusterID), ClusterIncarnation: [16]byte(binding.ClusterIncarnation),
				TopologyRecoveryEpoch: binding.TopologyRecoveryEpoch,
				ShardIncarnation:      [16]byte(binding.ShardIncarnation), GroupID: [16]byte(binding.GroupID),
			},
			Distribution: binding.Distribution, Shard: binding.Shard,
			AllocationGeneration: binding.AllocationGeneration,
			MemberID:             member, StoreID: [16]byte{byte(member + 7)}, NodeIncarnation: 1,
		},
		Command: raftservice.CommandFence{
			ReplicaSetVersion:      state.ReplicaSetVersion,
			ActivePolicyGeneration: binding.ActivePolicyGeneration, ProtectionEpoch: binding.ProtectionEpoch,
			OwnershipEpoch: binding.OwnershipEpoch, SchemaGeneration: binding.SchemaGeneration,
			RelationManifestDigest: planRelationManifestDigest(plan), RoutingVersion: binding.RoutingVersion,
			RouteGeneration: binding.RouteGeneration,
		},
		Status: raftmember.RuntimeStatus{
			MemberID: member, LeaderID: leader, Term: term,
			Commit: state.Applied, Applied: state.Applied, RaftState: raftState,
		},
	}
}
