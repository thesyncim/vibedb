package gateway

import (
	"context"
	"testing"

	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
)

func archivedAbortFixture(t testing.TB) (*CatalogDurableRequestRouteResolver, DurableRequestLogicalTarget, DurableRequestRecipe) {
	return archivedAbortFixtureWithName(t, false)
}
func archivedAbortFixtureWithName(t testing.TB, reuse bool) (*CatalogDurableRequestRouteResolver, DurableRequestLogicalTarget, DurableRequestRecipe) {
	t.Helper()
	cfg, endpoints, d := testReplicatedCatalogInput(t)
	origin := testReplicatedSplitOrigin(cfg, d)
	target := DurableRequestLogicalTarget{Distribution: d.Distribution, Shard: "gone", Group: origin.ParentGroup, SchemaGeneration: d.Command.SchemaGeneration, RelationManifestDigest: d.Command.RelationManifestDigest, RangeIdentity: d.RangeIdentity, LineageDigest: d.LineageDigest, ForwardingRuleDigest: d.ForwardingRuleDigest, MutationDigest: distributedtxn.Digest{3}}
	if reuse {
		target.Shard = d.Shard
	}
	d.SplitOrigin = &origin
	d.RangeIdentity, d.LineageDigest, d.ForwardingRuleDigest = origin.ChildAuthority(target.RangeIdentity, target.LineageDigest, target.ForwardingRuleDigest)
	snapshot, err := NewSnapshotWithReplicatedMetadata(cfg, endpoints, 5, nil, nil, []ReplicatedShardDescriptor{d})
	if err != nil {
		t.Fatal(err)
	}
	var recipe DurableRequestRecipe
	recipe.Identity.ID[0] = 4
	recipe.TargetCount = 2
	recipe.Contract.PinDigest[0] = 9
	b := replicatedstate.Binding{ClusterID: target.Group.ClusterID, ClusterIncarnation: target.Group.ClusterIncarnation, TopologyRecoveryEpoch: target.Group.TopologyRecoveryEpoch, ShardIncarnation: target.Group.ShardIncarnation, GroupID: target.Group.GroupID, Distribution: string(target.Distribution), Shard: string(target.Shard), SchemaGeneration: target.SchemaGeneration, ProtectionEpoch: d.Command.ProtectionEpoch, ActivePolicyGeneration: d.Command.ActivePolicyGeneration}
	q := (replicatedstate.SplitAbortEvidence{Pin: distributedtxn.Digest(recipe.Contract.PinDigest), Mutation: target.MutationDigest, TargetCount: 2}).Challenge(b, target.RelationManifestDigest, recipe.Identity.ID)
	r, err := NewArchivedRequestRouteResolver(NewCatalogHolder(snapshot), func(_ context.Context, peer ReplicatedEndpoint, g raftmember.GroupKey, got replicatedstate.SplitReceiptChallenge) (int64, bool) {
		return 0, g == target.Group && got == q && peer.Node == d.Replicas[1].Node
	})
	if err != nil {
		t.Fatal(err)
	}
	return r, target, recipe
}
func TestArchivedAbortAfterParentRemoval(t *testing.T) {
	r, target, recipe := archivedAbortFixture(t)
	check := func(want bool) {
		t.Helper()
		if archivedAbort(t.Context(), r, target, recipe, ReplicatedRoute{}, 0) != want {
			t.Fatalf("expected %t", want)
		}
	}
	check(true)
	recipe.TargetCount++
	check(false)
	recipe.TargetCount--
	recipe.Contract.PinDigest[0]++
	check(false)
	recipe.Contract.PinDigest[0]--
	target.MutationDigest[0]++
	check(false)
	target.MutationDigest[0]--
	target.LineageDigest[0]++
	check(false)
	target.LineageDigest[0]--
	check(true)
	r.archive = nil
	check(false)
}
func BenchmarkArchivedAbortAfterParentRemoval(b *testing.B) {
	r, target, recipe := archivedAbortFixture(b)
	ctx := b.Context()
	b.ReportAllocs()
	for b.Loop() {
		if !archivedAbort(ctx, r, target, recipe, ReplicatedRoute{}, 0) {
			b.Fatal("no proof")
		}
	}
}

func TestArchivedAbortRejectsStaleCatalog(t *testing.T) {
	r, target, recipe := archivedAbortFixture(t)
	cfg, endpoints, _ := testReplicatedCatalogInput(t)
	next, err := NewSnapshotWithReplicatedMetadata(cfg, endpoints, 6, nil, nil, r.catalog.Current().ReplicatedShardDescriptors())
	if err != nil {
		t.Fatal(err)
	}
	calls := 0
	r.archive = func(context.Context, ReplicatedEndpoint, raftmember.GroupKey, replicatedstate.SplitReceiptChallenge) (int64, bool) {
		calls++
		if err := r.catalog.publishNewerChecked(next); err != nil {
			t.Fatal(err)
		}
		return 0, true
	}
	if archivedAbort(t.Context(), r, target, recipe, ReplicatedRoute{}, 0) || calls != 1 {
		t.Fatal("accepted stale authority or retried on stale peers")
	}
}

func TestArchivedAbortAfterShardNameReuse(t *testing.T) {
	r, target, recipe := archivedAbortFixtureWithName(t, true)
	s := r.catalog.Current()
	current, ok := s.ResolveReplicatedRoute(target.Distribution, target.Shard, nil)
	if !ok || current.Group == target.Group {
		t.Fatal("need a distinct child group")
	}
	old := current
	old.Group = target.Group
	old.RangeIdentity, old.LineageDigest, old.ForwardingRuleDigest = target.RangeIdentity, target.LineageDigest, target.ForwardingRuleDigest
	if !s.certifiesDirectSplit(old) || DirectMutationRecoverableRoute(old, current) {
		t.Fatal("only receipt lookup should be authorized")
	}
	if !archivedAbort(t.Context(), r, target, recipe, ReplicatedRoute{}, 0) {
		t.Fatal("missing parent receipt")
	}
	old.Group.GroupID[0]++
	target.Group = old.Group
	if s.certifiesDirectSplit(old) || archivedAbort(t.Context(), r, target, recipe, ReplicatedRoute{}, 0) {
		t.Fatal("unrelated group")
	}
}

func TestArchivedAbortSharedReceiptHolders(t *testing.T) {
	r, target, recipe := archivedAbortFixture(t)
	s := r.catalog.Current()
	leaf := s.replicatedShards[0]
	s.replicatedShards = append(s.replicatedShards, leaf)
	calls := 0
	r.archive = func(context.Context, ReplicatedEndpoint, raftmember.GroupKey, replicatedstate.SplitReceiptChallenge) (int64, bool) {
		calls++
		return 0, false
	}
	if archivedAbort(t.Context(), r, target, recipe, ReplicatedRoute{}, 0) || calls != 1+int(leaf.replicaCount) {
		t.Fatalf("shared receipt probes = %d, want local plus each voter once", calls)
	}
}

func BenchmarkArchivedAbortSharedHolders(b *testing.B) {
	r, target, recipe := archivedAbortFixture(b)
	s := r.catalog.Current()
	for len(s.replicatedShards) < 64 {
		s.replicatedShards = append(s.replicatedShards, s.replicatedShards[0])
	}
	r.archive = func(context.Context, ReplicatedEndpoint, raftmember.GroupKey, replicatedstate.SplitReceiptChallenge) (int64, bool) {
		return 0, false
	}
	b.ReportAllocs()
	for b.Loop() {
		if archivedAbort(b.Context(), r, target, recipe, ReplicatedRoute{}, 0) {
			b.Fatal("unexpected proof")
		}
	}
}

func TestArchivedAbortRestartedHolder(t *testing.T) {
	r, target, recipe := archivedAbortFixture(t)
	s := r.catalog.Current()
	leaf := s.replicatedShards[0]
	old := s.replicatedReplicas[leaf.replicaBase]
	current := old
	current.NodeIncarnation++
	leaf.replicaBase = uint32(len(s.replicatedReplicas))
	leaf.replicaCount = 1
	s.replicatedReplicas = append(s.replicatedReplicas, current)
	s.replicatedShards = append(s.replicatedShards, leaf)
	r.archive = func(_ context.Context, peer ReplicatedEndpoint, _ raftmember.GroupKey, _ replicatedstate.SplitReceiptChallenge) (int64, bool) {
		return 0, peer == current
	}
	if !archivedAbort(t.Context(), r, target, recipe, ReplicatedRoute{}, 0) {
		t.Fatal("old incarnation suppressed the restarted receipt holder")
	}
}
