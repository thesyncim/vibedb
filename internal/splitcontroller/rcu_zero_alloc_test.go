package splitcontroller

import (
	"crypto/sha256"
	"sync"
	"testing"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/rangesplit"
	"github.com/thesyncim/vibedb/internal/splitartifact"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

func testRCUCoords() (raftmember.GroupKey, ShardActionTarget, raftservice.CommandFence) {
	group := raftmember.GroupKey{
		ClusterID: [16]byte{1}, ClusterIncarnation: [16]byte{2},
		TopologyRecoveryEpoch: 1, ShardIncarnation: [16]byte{3}, GroupID: [16]byte{4},
	}
	fence := raftservice.CommandFence{
		ReplicaSetVersion: 1, ActivePolicyGeneration: 1, ProtectionEpoch: 1,
		OwnershipEpoch: 1, SchemaGeneration: 1, RelationManifestDigest: [32]byte{1},
		RoutingVersion: 1, RouteGeneration: 1,
	}
	target := ShardActionTarget{
		Group: group, Member: 1, Allocation: 1,
		Authority: sqldriver.ReplicatedAuthorityProfile{
			ActivePolicyGeneration: 1, ProtectionEpoch: 1,
			OwnershipEpoch: 1, SchemaGeneration: 1, RoutingVersion: 1, RouteGeneration: 1,
		},
		RelationManifestDigest: [32]byte{1},
	}
	return group, target, fence
}

func TestSplitControllerRCUZeroAllocs(t *testing.T) {
	op := OperationID{1, 2, 3}
	digest := sha256.Sum256([]byte("rcu-plan"))
	group, target, fence := testRCUCoords()

	// 1. DynamicShardActionGrants.resolve
	grants, err := NewDynamicShardActionGrants(16)
	if err != nil {
		t.Fatal(err)
	}
	gKey := shardActionGrantKey{operation: op, digest: digest, target: target}
	grants.grants[gKey] = ShardActionGrant{Operation: op, PlanDigest: digest, Target: target, Actions: actionBit(ActionCatchUpTail)}
	gSnap := grants.grants
	grants.snap.Store(&gSnap)
	if allocs := testing.AllocsPerRun(100, func() {
		if _, ok := grants.resolve(op, digest, target); !ok {
			panic("expected grant hit")
		}
	}); allocs != 0 {
		t.Fatalf("DynamicShardActionGrants.resolve allocs = %.2f, want 0", allocs)
	}

	// 2. LocalPlanObservationProvider.resolve
	var obsReg RuntimeStoreRegistry
	obsGroup := LocalObservationGroup{
		Identity: raftmember.RuntimeIdentity{
			Group: group, Distribution: "d", Shard: "s", AllocationGeneration: 1,
			MemberID: 1, StoreID: [16]byte{5}, NodeIncarnation: 1,
		},
		Command: fence, Registry: &obsReg,
	}
	provider, err := NewLocalPlanObservationProvider(localObservationOwnerStub{}, []LocalObservationGroup{obsGroup})
	if err != nil {
		t.Fatal(err)
	}
	obsReq := PlanObservationRequest{
		Operation: op, CatalogGeneration: 1, CatalogDigest: digest,
		Distribution: "d", Shard: "s", Allocation: 1,
		Group: group, Command: fence,
		ControlEndpoints: []distribution.EndpointID{"control-a"},
	}
	obsReq.RequestDigest = planObservationRequestDigest(obsReq)
	if allocs := testing.AllocsPerRun(100, func() {
		if _, ok := provider.resolve(obsReq, 1); !ok {
			panic("expected observation hit")
		}
	}); allocs != 0 {
		t.Fatalf("LocalPlanObservationProvider.resolve allocs = %.2f, want 0", allocs)
	}

	// 3. RoutedShardControl.hintedReplica + unchanged rememberLeader
	router := &RoutedShardControl{
		hints: make(map[shardControlHintKey]uint64),
		limit: 16,
	}
	hintKey := shardControlHintKey{group: group, allocation: 1}
	router.rememberLeader(hintKey, 2)
	replicas := []gateway.ReplicatedEndpoint{{Member: 1}, {Member: 2}, {Member: 3}}
	if allocs := testing.AllocsPerRun(100, func() {
		if idx := router.hintedReplica(hintKey, replicas); idx != 1 {
			panic("unexpected replica index")
		}
	}); allocs != 0 {
		t.Fatalf("RoutedShardControl.hintedReplica allocs = %.2f, want 0", allocs)
	}
	if allocs := testing.AllocsPerRun(100, func() {
		router.rememberLeader(hintKey, 2)
	}); allocs != 0 {
		t.Fatalf("RoutedShardControl.rememberLeader (unchanged) allocs = %.2f, want 0", allocs)
	}

	// 4. DynamicSplitData.AuthorizeArtifact & AuthorizeTail (miss path 0 allocs)
	data, err := NewDynamicSplitData(16)
	if err != nil {
		t.Fatal(err)
	}
	var peer rafttransport.PeerIdentity
	var artID splitartifact.Identity
	var tailBind rangesplit.TailStreamBinding
	if allocs := testing.AllocsPerRun(100, func() {
		_ = data.AuthorizeArtifact(peer, artID)
		_ = data.AuthorizeTail(peer, tailBind)
	}); allocs != 0 {
		t.Fatalf("DynamicSplitData authorize miss allocs = %.2f, want 0", allocs)
	}
}

func TestSplitControllerRCUConcurrentStress(t *testing.T) {
	op := OperationID{7}
	digest := sha256.Sum256([]byte("stress"))
	group, target, _ := testRCUCoords()
	grants, _ := NewDynamicShardActionGrants(64)
	router := &RoutedShardControl{
		hints: make(map[shardControlHintKey]uint64),
		limit: 64,
	}
	hintKey := shardControlHintKey{group: group, allocation: 1}
	replicas := []gateway.ReplicatedEndpoint{{Member: 1}, {Member: 2}, {Member: 3}}

	var wg sync.WaitGroup
	for r := range 4 {
		wg.Go(func() {
			for range 2000 {
				_, _ = grants.resolve(op, digest, target)
				_ = router.hintedReplica(hintKey, replicas)
				if r == 0 {
					router.rememberLeader(hintKey, uint64(1+(r%3)))
				}
			}
		})
	}
	wg.Go(func() {
		for i := range 200 {
			k := shardControlHintKey{group: group, allocation: uint64(i + 1)}
			router.rememberLeader(k, uint64(1+(i%3)))
			grants.retire(op, digest)
		}
	})
	wg.Wait()
}

func BenchmarkSplitControllerRCU(b *testing.B) {
	op := OperationID{1, 2, 3}
	digest := sha256.Sum256([]byte("bench-rcu"))
	group, target, fence := testRCUCoords()

	grants, _ := NewDynamicShardActionGrants(64)
	for i := range 16 {
		o := OperationID{byte(i + 1), 2, 3}
		k := shardActionGrantKey{operation: o, digest: digest, target: target}
		grants.grants[k] = ShardActionGrant{Operation: o, PlanDigest: digest, Target: target, Actions: actionBit(ActionCatchUpTail)}
	}
	gSnap := grants.grants
	grants.snap.Store(&gSnap)

	var obsReg RuntimeStoreRegistry
	obsGroups := make([]LocalObservationGroup, 16)
	for i := range 16 {
		gk := group
		gk.GroupID[0] = byte(i + 1)
		obsGroups[i] = LocalObservationGroup{
			Identity: raftmember.RuntimeIdentity{
				Group: gk, Distribution: "d", Shard: "s", AllocationGeneration: 1,
				MemberID: 1, StoreID: [16]byte{5}, NodeIncarnation: 1,
			},
			Command: fence, Registry: &obsReg,
		}
	}
	provider, _ := NewLocalPlanObservationProvider(localObservationOwnerStub{}, obsGroups)
	obsReq := PlanObservationRequest{
		Operation: op, CatalogGeneration: 1, CatalogDigest: digest,
		Distribution: "d", Shard: "s", Allocation: 1,
		Group: obsGroups[8].Identity.Group, Command: fence,
		ControlEndpoints: []distribution.EndpointID{"control-a"},
	}
	obsReq.RequestDigest = planObservationRequestDigest(obsReq)

	router := &RoutedShardControl{hints: make(map[shardControlHintKey]uint64), limit: 64}
	hintKey := shardControlHintKey{group: group, allocation: 1}
	router.rememberLeader(hintKey, 2)
	replicas := []gateway.ReplicatedEndpoint{{Member: 1}, {Member: 2}, {Member: 3}}

	b.Run("grants_resolve", func(b *testing.B) {
		b.ReportAllocs()
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				if _, ok := grants.resolve(op, digest, target); !ok {
					b.Fatal("miss")
				}
			}
		})
	})
	b.Run("obs_resolve", func(b *testing.B) {
		b.ReportAllocs()
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				if _, ok := provider.resolve(obsReq, 1); !ok {
					b.Fatal("miss")
				}
			}
		})
	})
	b.Run("hinted_replica", func(b *testing.B) {
		b.ReportAllocs()
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				if router.hintedReplica(hintKey, replicas) != 1 {
					b.Fatal("bad idx")
				}
			}
		})
	})
}
