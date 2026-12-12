package hotshard

import (
	"context"
	"encoding/binary"
	"fmt"
	"sync"
	"testing"

	"github.com/thesyncim/vibedb/autosplit"
	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/topologyscheduler"
)

func buildScaleHotCatalog(
	t testing.TB,
	distCount int,
	shardsPerDist int,
	nodeCount int,
) (*gateway.Snapshot, []autosplit.SourceIdentity, []raftmember.GroupKey, []topologyscheduler.NodeCapacity) {
	t.Helper()
	totalShards := distCount * shardsPerDist
	endpoints := make(map[distribution.EndpointID]string, nodeCount*3)
	nodes := make([]topologyscheduler.NodeCapacity, nodeCount)
	for i := range nodeCount {
		ep := distribution.EndpointID(fmt.Sprintf("node-%02d", i))
		endpoints[ep] = fmt.Sprintf("127.0.0.1:%d", 10000+i)
		endpoints[ep+"-native"] = fmt.Sprintf("127.0.0.1:%d", 11000+i)
		endpoints[ep+"-control"] = fmt.Sprintf("127.0.0.1:%d", 12000+i)
		nodes[i] = topologyscheduler.NodeCapacity{
			CatalogGeneration: 10,
			Endpoint:          ep,
			FailureDomain:     uint32(i%3 + 1),
			Flags:             topologyscheduler.NodePlacementReady,
			Capacity: autosplit.CapacityVector{
				autosplit.ResourceWriteCPU:  10_000,
				autosplit.ResourceReadCPU:   10_000,
				autosplit.ResourceRequests:  10_000,
				autosplit.ResourceLiveBytes: 10_000,
			},
			Used: autosplit.CapacityVector{
				autosplit.ResourceLiveBytes: 2_000,
			},
			MigrationCapacity: 10_000,
			MaxReceives:       8,
		}
	}

	dists := make([]distribution.DistributionSpec, distCount)
	placements := make([]distribution.TablePlacement, distCount)
	manifests := make([]*distribution.Manifest, distCount)
	sources := make([]autosplit.SourceIdentity, 0, totalShards)
	groups := make([]raftmember.GroupKey, 0, totalShards)
	descriptors := make([]gateway.ReplicatedShardDescriptor, 0, totalShards)

	bucketCount := distribution.VirtualBucketCount(distribution.DefaultVirtualBucketBits)
	bucketsPerShard := bucketCount / uint32(shardsPerDist)

	globalOrdinal := uint32(0)
	for d := range distCount {
		distName := distribution.DistributionName(fmt.Sprintf("dist-%02d", d))
		tableName := fmt.Sprintf("tbl_%02d", d)
		dists[d] = distribution.DistributionSpec{
			Name: distName, Arity: 1, MapperVersion: distribution.NativeMapperVersion,
		}
		placements[d] = distribution.TablePlacement{
			Table: tableName, Distribution: distName, Columns: []string{"/id"},
		}
		shards := make([]distribution.Shard, shardsPerDist)
		for s := range shardsPerDist {
			startBucket := uint32(s) * bucketsPerShard
			startRange, _ := distribution.VirtualBucketRange(distribution.VirtualBucket(startBucket), distribution.DefaultVirtualBucketBits)
			var end distribution.KeyspaceEnd
			if s == shardsPerDist-1 {
				end.Max = true
			} else {
				nextRange, _ := distribution.VirtualBucketRange(distribution.VirtualBucket(startBucket+bucketsPerShard), distribution.DefaultVirtualBucketBits)
				end.Point = nextRange.Start
			}
			keyRange := distribution.KeyRange{Start: startRange.Start, End: end}
			shardID := distribution.ShardID(fmt.Sprintf("s-%02d-%03d", d, s))
			allocGen := distribution.ShardAllocationGeneration(s + 1)

			n0 := int(globalOrdinal) % nodeCount
			n1 := (n0 + 1) % nodeCount
			n2 := (n0 + 2) % nodeCount
			leaders := []distribution.EndpointID{nodes[n0].Endpoint, nodes[n1].Endpoint, nodes[n2].Endpoint}
			shards[s] = distribution.Shard{
				ID: shardID, AllocationGeneration: allocGen,
				Range: keyRange, Leaders: leaders, Epoch: 5,
			}

			var group raftmember.GroupKey
			group.ClusterID[0] = 1
			group.ClusterIncarnation[0] = 1
			group.TopologyRecoveryEpoch = 1
			binary.BigEndian.PutUint32(group.ShardIncarnation[:4], globalOrdinal+1)
			binary.BigEndian.PutUint32(group.GroupID[:4], globalOrdinal+1)

			var replicas [gateway.ServingReplicaCount]gateway.ReplicatedReplicaDescriptor
			for rIdx, nIdx := range [3]int{n0, n1, n2} {
				var nodeID rafttransport.NodeID
				var storeID [16]byte
				binary.LittleEndian.PutUint32(nodeID[:4], uint32(nIdx+1))
				binary.LittleEndian.PutUint32(storeID[:4], uint32(nIdx+100))
				ep := nodes[nIdx].Endpoint
				replicas[rIdx] = gateway.ReplicatedReplicaDescriptor{
					Member: uint64(rIdx + 1), Node: nodeID, StoreID: storeID,
					NodeIncarnation: 1, Endpoint: ep,
					NativeEndpoint: ep + "-native", ControlEndpoint: ep + "-control",
				}
			}
			var rangeID, lineageDigest, forwardingDigest [32]byte
			binary.LittleEndian.PutUint32(rangeID[:4], globalOrdinal+1)
			binary.LittleEndian.PutUint32(lineageDigest[:4], globalOrdinal+10_001)
			binary.LittleEndian.PutUint32(forwardingDigest[:4], globalOrdinal+20_001)
			descriptors = append(descriptors, gateway.ReplicatedShardDescriptor{
				Distribution: distName, Shard: shardID, Group: group,
				AllocationGeneration: allocGen,
				RangeIdentity:        rangeID,
				LineageDigest:        lineageDigest,
				ForwardingRuleDigest: forwardingDigest,
				Command: raftservice.CommandFence{
					ReplicaSetVersion: 1, ActivePolicyGeneration: 1, ProtectionEpoch: 1,
					OwnershipEpoch: 5, SchemaGeneration: 1, RelationManifestDigest: [32]byte{1},
					RoutingVersion: 7, RouteGeneration: 10,
				},
				Replicas: replicas[:],
			})
			sources = append(sources, autosplit.SourceIdentity{
				Distribution: distName, Shard: shardID, AllocationGeneration: allocGen,
				Range: keyRange, BucketBits: distribution.DefaultVirtualBucketBits,
				RoutingVersion: 7, OwnershipEpoch: 5,
			})
			groups = append(groups, group)
			globalOrdinal++
		}
		manifest, err := distribution.NewManifest(distName, 7, shards)
		if err != nil {
			t.Fatal(err)
		}
		manifests[d] = manifest
	}

	catalog, err := gateway.NewSnapshotWithReplicatedMetadata(distribution.ClusterConfig{
		Distributions: dists,
		Placements:    placements,
		Manifests:     manifests,
	}, endpoints, 10, nil, nil, descriptors)
	if err != nil {
		t.Fatal(err)
	}
	return catalog, sources, groups, nodes
}

func makeScaleReport(group raftmember.GroupKey, source autosplit.SourceIdentity, seq uint64, hot bool) Report {
	if !hot {
		return Report{
			Group: group,
			Recommendation: autosplit.Recommendation{
				Source: source, WindowSequence: seq,
				Kind: autosplit.RecommendationNone, Reason: autosplit.ReasonBelowTrigger,
				CurrentPressurePPM: 200_000,
			},
			MigrationBytes: 100,
		}
	}
	start := binary.BigEndian.Uint64(source.Range.Start[:])
	var width uint64
	if source.Range.End.Max {
		width = -start
	} else {
		width = binary.BigEndian.Uint64(source.Range.End.Point[:]) - start
	}
	var boundary distribution.KeyspacePoint
	binary.BigEndian.PutUint64(boundary[:], start+width/2)
	return Report{
		Group:          group,
		MigrationBytes: 100,
		Demand:         autosplit.CapacityVector{autosplit.ResourceLiveBytes: 500},
		Recommendation: autosplit.Recommendation{
			Source: source, WindowSequence: seq,
			Kind: autosplit.RecommendationBinarySplit, BoundaryCount: 1,
			Boundaries: [2]distribution.KeyspacePoint{boundary}, CandidateBin: 32,
			CurrentPressurePPM: 960_000, PredictedPressurePPM: 550_000, BenefitPPM: 410_000,
		},
	}
}

func TestController500RangeSkewAndHotBurst(t *testing.T) {
	catalog, sources, groups, nodes := buildScaleHotCatalog(t, 10, 50, 12)
	if len(sources) != 500 {
		t.Fatalf("expected 500 ranges, got %d", len(sources))
	}
	policy := DefaultPolicy()
	policy.Tracker.WindowCount = 3
	policy.Tracker.RequiredWindows = 3
	policy.Tracker.CooldownWindows = 6
	policy.Split.MaxBatch = 8
	policy.Split.MaxPerDistribution = 2
	policy.MoveCooldownWindows = 4

	controller, err := New(policy)
	if err != nil {
		t.Fatal(err)
	}
	sink := &admissionSink{}

	// Mark 20 skewed hot ranges across 5 distributions (4 per dist -> exceeds MaxPerDistribution=2).
	hotSet := make(map[int]bool, 20)
	for d := range 5 {
		for s := range 4 {
			hotSet[d*50+s] = true
		}
	}

	reports := make([]Report, len(sources))
	totalSplits := 0
	for rev := uint64(1); rev <= 12; rev++ {
		for i := range sources {
			reports[i] = makeScaleReport(groups[i], sources[i], rev, hotSet[i])
		}
		view := View{CatalogGeneration: 10, AuthorityRevision: rev, Reports: reports, Nodes: nodes}
		admission, err := controller.Process(context.Background(), catalog, view, sink)
		if err != nil {
			t.Fatalf("rev %d Process failed: %v", rev, err)
		}
		if admission.SplitCount > policy.Split.MaxBatch {
			t.Fatalf("rev %d SplitCount=%d exceeded MaxBatch=%d", rev, admission.SplitCount, policy.Split.MaxBatch)
		}
		perDist := make(map[distribution.DistributionName]int)
		for i := 0; i < int(admission.SplitCount); i++ {
			d := admission.Splits[i].Candidate.Recommendation.Source.Distribution
			perDist[d]++
			if perDist[d] > int(policy.Split.MaxPerDistribution) {
				t.Fatalf("rev %d dist %s splits=%d exceeded MaxPerDistribution=%d",
					rev, d, perDist[d], policy.Split.MaxPerDistribution)
			}
		}
		totalSplits += int(admission.SplitCount)
	}
	if totalSplits == 0 {
		t.Fatal("expected hot ranges to qualify and split across 500-range burst")
	}
}

func TestControllerSplitAndMoveFailureBackoffAndDiskHeadroomRail(t *testing.T) {
	catalog, source, nodes := hotCatalog(t)
	policy := hotPolicy()
	policy.Tracker.FailureCooldownWindows = 4
	policy.Tracker.MaxFailureCooldownWindows = 16
	policy.MoveCooldownWindows = 3
	policy.MaxTargetDiskPPM = 850_000

	controller, err := New(policy)
	if err != nil {
		t.Fatal(err)
	}
	sink := &admissionSink{}

	// Qualify split at rev 2.
	if _, err := controller.Process(context.Background(), catalog, hotView(source, nodes, 1), sink); err != nil {
		t.Fatal(err)
	}
	adm, err := controller.Process(context.Background(), catalog, hotView(source, nodes, 2), sink)
	if err != nil || adm.SplitCount != 1 {
		t.Fatalf("expected split at rev 2: adm=%+v err=%v", adm, err)
	}

	// Simulate split failure: RecordSplitFailure must apply exponential backoff
	// and suppress split retries across the next 4 windows.
	cooldown := controller.RecordSplitFailure(source)
	if cooldown != 4 {
		t.Fatalf("first split failure cooldown = %d, want 4", cooldown)
	}
	for rev := uint64(3); rev <= 6; rev++ {
		adm, err := controller.Process(context.Background(), catalog, hotView(source, nodes, rev), sink)
		if err != nil || adm.SplitCount != 0 {
			t.Fatalf("rev %d during failure backoff admitted split: %+v err=%v", rev, adm, err)
		}
	}
	// Second failure doubles backoff to 8 windows and survives checkpoint/restore.
	if second := controller.RecordSplitFailure(source); second != 8 {
		t.Fatalf("second split failure cooldown = %d, want 8", second)
	}
	restored, err := Restore(policy, controller.Checkpoint())
	if err != nil {
		t.Fatal(err)
	}
	if gen, rev := restored.Cursor(); gen != 10 || rev != 6 {
		t.Fatalf("restored cursor = (%d, %d), want (10, 6)", gen, rev)
	}

	// Test move cooldown + MaxTargetDiskPPM safety rail.
	movePolicy := hotPolicy()
	movePolicy.Tracker.WindowCount = 8
	movePolicy.Tracker.RequiredWindows = 8
	movePolicy.MoveCooldownWindows = 3
	movePolicy.MaxTargetDiskPPM = 850_000
	moveCtrl, err := New(movePolicy)
	if err != nil {
		t.Fatal(err)
	}
	// Make target node nearly full (86% disk used >= 85% rail) -> move MUST be refused!
	fullNodes := append([]topologyscheduler.NodeCapacity(nil), nodes...)
	fullNodes[2].Used[autosplit.ResourceLiveBytes] = 860
	view := hotView(source, fullNodes, 1)
	view.Reports[0].Demand[autosplit.ResourceLiveBytes] = 100
	refused, err := moveCtrl.Process(context.Background(), catalog, view, sink)
	if err != nil || refused.MoveCount != 0 {
		t.Fatalf("nearly-full target accepted move: adm=%+v err=%v", refused, err)
	}
	if fullNodes[2].Flags&topologyscheduler.NodePlacementReady == 0 {
		t.Fatal("Process mutated caller's view.Nodes slice")
	}

	// With healthy target headroom, move succeeds at rev 2, then MoveCooldownWindows=3
	// suppresses rev 3..5 to prevent move oscillation!
	view2 := hotView(source, nodes, 2)
	view2.Reports[0].Demand[autosplit.ResourceLiveBytes] = 300
	moved, err := moveCtrl.Process(context.Background(), catalog, view2, sink)
	if err != nil || moved.MoveCount != 1 {
		t.Fatalf("healthy target move failed: adm=%+v err=%v", moved, err)
	}
	for rev := uint64(3); rev <= 5; rev++ {
		v := hotView(source, nodes, rev)
		v.Reports[0].Demand[autosplit.ResourceLiveBytes] = 300
		cooled, err := moveCtrl.Process(context.Background(), catalog, v, sink)
		if err != nil || cooled.MoveCount != 0 {
			t.Fatalf("rev %d during move cooldown admitted move: %+v err=%v", rev, cooled, err)
		}
	}
	// RecordMoveFailure engages exponential move backoff.
	if backoff := moveCtrl.RecordMoveFailure(source); backoff != 3 {
		t.Fatalf("first move failure backoff = %d, want 3", backoff)
	}
	if backoff := moveCtrl.RecordMoveFailure(source); backoff != 6 {
		t.Fatalf("second move failure backoff = %d, want 6", backoff)
	}
}

func TestCollector500RangeRotateAndPublishRace(t *testing.T) {
	catalog, sources, _, nodes := buildScaleHotCatalog(t, 10, 50, 12)
	provider := StaticCapacityProvider{
		Capacity: autosplit.CapacityVector{
			autosplit.ResourceWriteCPU: 100, autosplit.ResourceReadCPU: 100,
			autosplit.ResourceScanCPU: 100, autosplit.ResourceIO: 100,
			autosplit.ResourceRequests: 100, autosplit.ResourceLatencyDebt: 100,
			autosplit.ResourceLiveBytes: 100,
		},
		MigrationBytes: 64,
	}
	collector, err := NewCollector(catalog, 1, 4, provider, autosplit.DefaultPolicy())
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for worker := range 8 {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := w; i < len(sources); i += 8 {
				collector.ObservePressure(gateway.PressureObservation{
					Source: sources[i], Write: true,
					AccessScopes: []distributedtxn.IntentScope{{Start: uint32(i % 64), End: uint32(i%64 + 1)}},
				})
			}
		}(worker)
	}
	wg.Wait()

	pub := &pressurePublisher{}
	record, err := collector.Publish(context.Background(), pub, nodes)
	if err != nil || record.AuthorityRevision != 1 {
		t.Fatalf("500-range publish failed: record=%+v err=%v", record, err)
	}
	view, err := OpenView(record.Payload)
	if err != nil || len(view.Reports) != 500 {
		t.Fatalf("opened 500-range view reports=%d err=%v", len(view.Reports), err)
	}
}

func BenchmarkController500RangesProcess(b *testing.B) {
	catalog, sources, groups, nodes := buildScaleHotCatalog(b, 10, 50, 12)
	policy := DefaultPolicy()
	policy.MoveCooldownWindows = 4
	controller, err := New(policy)
	if err != nil {
		b.Fatal(err)
	}
	sink := &admissionSink{}
	reports := make([]Report, len(sources))
	for i := range sources {
		reports[i] = makeScaleReport(groups[i], sources[i], 1, false)
	}
	view := View{CatalogGeneration: 10, AuthorityRevision: 1, Reports: reports, Nodes: nodes}
	// Warm the tracker table once.
	if _, err := controller.Process(context.Background(), catalog, view, sink); err != nil {
		b.Fatal(err)
	}
	rev := uint64(2)
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		view.AuthorityRevision = rev
		for i := range reports {
			reports[i].Recommendation.WindowSequence = rev
		}
		if _, err := controller.Process(context.Background(), catalog, view, sink); err != nil {
			b.Fatal(err)
		}
		rev++
	}
}
