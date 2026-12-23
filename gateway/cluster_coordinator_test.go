package gateway

import (
	"fmt"
	"sync"
	"testing"

	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/replication"
)

func makeChaosLeaves(count int) [][]byte {
	leaves := make([][]byte, count)
	for i := range count {
		leaves[i] = []byte(fmt.Sprintf("leaf-%04d:steady-payload-0123456789abcdef", i))
	}
	return leaves
}

func TestClusterCoordinatorChaosRF3(t *testing.T) {
	const numShards = 4
	const numLeaves = 128
	const initBal = uint64(1000)

	cc, err := NewClusterCoordinator(ClusterCoordinatorConfig{
		NumShards:   numShards,
		CapPerShard: 64,
		LeafPayload: makeChaosLeaves(numLeaves),
		HKConfig:    query.HeavyKeeperConfig{TopK: 16, Depth: 2, Width: 128},
	})
	if err != nil {
		t.Fatalf("new coordinator: %v", err)
	}
	for s := range uint32(numShards) {
		if err := cc.Seed(s, uint64(s), initBal); err != nil {
			t.Fatalf("seed shard %d: %v", s, err)
		}
	}

	var batch replication.DetBatch
	var wire []byte

	// 1. Hot-key skew storm triggers HeavyKeeper automatic shard split.
	for range 250 {
		cc.ObserveKey(4242)
	}
	for i := range uint64(50) {
		cc.ObserveKey(100 + i)
	}
	splits := cc.CheckAndSplitHotShards(100, 1)
	if len(splits) != 1 || splits[0].Key != 4242 {
		t.Fatalf("expected HeavyKeeper auto-split on key 4242, got %+v", splits)
	}

	// 2. Concurrent cross-shard transfers before failover (all 3 replicas apply in 1 RTT).
	for i := range 20 {
		src := uint32(i % numShards)
		dst := uint32((i + 1) % numShards)
		if _, _, err := cc.Submit(replication.DetTxTransfer, 0, []replication.DetOp{
			{Shard: src, Kind: replication.DetOpSub, Key: uint64(src), Val: 10},
			{Shard: dst, Kind: replication.DetOpAdd, Key: uint64(dst), Val: 10},
		}); err != nil {
			t.Fatalf("submit %d: %v", i, err)
		}
	}
	var applied int
	wire, applied, err = cc.CommitEpochInto(&batch, wire[:0], 0)
	if err != nil || applied != 3 {
		t.Fatalf("epoch1 commit: applied=%d err=%v", applied, err)
	}
	d0 := cc.StateDigest(0)
	if cc.StateDigest(1) != d0 || cc.StateDigest(2) != d0 {
		t.Fatalf("epoch1 digest divergence: %x %x %x", d0, cc.StateDigest(1), cc.StateDigest(2))
	}

	// 3. Chaos: drop packets on replica 2 while modifying only 2 of 128 leaves (>98% unchanged!).
	cc.UpdateLeaderLeaf(7, []byte("leaf-0007:mutated-during-packet-drop"), 1<<2)
	cc.UpdateLeaderLeaf(91, []byte("leaf-0091:mutated-during-packet-drop"), 1<<2)
	if cc.LeafRoot(2) == cc.LeafRoot(0) {
		t.Fatal("expected lagging follower 2 Merkle root to differ before catch-up")
	}

	// 4. Simultaneous leader kill (replica 0 dies -> replica 1 becomes leader).
	newLeader, err := cc.KillReplica(0)
	if err != nil || newLeader != 1 {
		t.Fatalf("failover leader = (%d,%v), want (1,nil)", newLeader, err)
	}

	// Execute another epoch under new leader 1 with replica 2 temporarily dropping VDSQ packet.
	if _, _, err := cc.Submit(replication.DetTxTransfer, 0, []replication.DetOp{
		{Shard: 1, Kind: replication.DetOpSub, Key: 1, Val: 25},
		{Shard: 3, Kind: replication.DetOpAdd, Key: 3, Val: 25},
	}); err != nil {
		t.Fatalf("submit post-failover: %v", err)
	}
	if _, applied, err = cc.CommitEpochInto(&batch, wire[:0], 1<<2); err != nil || applied != 1 {
		t.Fatalf("epoch2 commit under chaos: applied=%d err=%v", applied, err)
	}

	// 5. Merkle delta catch-up from new leader 1 -> follower 2 with corrupt + duplicate chaos.
	catchup, err := cc.CatchUpFollowerMerkle(2, true)
	if err != nil {
		t.Fatalf("catchup failed: %v", err)
	}
	if catchup.LeaderRoot != catchup.FollowerRoot {
		t.Fatalf("merkle root mismatch after catchup: leader=%x follower=%x", catchup.LeaderRoot, catchup.FollowerRoot)
	}
	if catchup.FramesCorrupt == 0 || catchup.FramesDuped == 0 {
		t.Fatalf("expected chaos corruption rejection & duplicate skip: %+v", catchup)
	}
	skipRatio := float64(catchup.Diff.LeavesUnchanged) / float64(catchup.Diff.LeavesTotal)
	if skipRatio < 0.95 {
		t.Fatalf("expected >=95%% leaves skipped, got %.2f%% (%+v)", skipRatio*100, catchup.Diff)
	}
	t.Logf("Merkle catch-up skipped %.2f%% (%d/%d leaves unchanged), corruptRejected=%d, dupSkipped=%d",
		skipRatio*100, catchup.Diff.LeavesUnchanged, catchup.Diff.LeavesTotal,
		catchup.FramesCorrupt, catchup.FramesDuped)

	// 6. Verify surviving leader 1 preserves exact global balance conservation.
	var total uint64
	for s := range uint32(numShards) {
		v, ok := cc.ReplicaValue(1, s, uint64(s))
		if !ok {
			t.Fatalf("missing shard %d key on leader 1", s)
		}
		total += v
	}
	if total != numShards*initBal {
		t.Fatalf("conservation violated after failover: got %d, want %d", total, numShards*initBal)
	}

	// 7. Distributed Top-K merge with threshold shard pruning via unified DistPlan.
	topK := NewDistTopKMerge(4, 3)
	rows, report := cc.ExecuteDistPlan(topK, DistExecInput{
		Limit: 3,
		Desc:  true,
		Shards: []DistShardRows{
			{
				Zone: DistShardZoneMap{ShardID: 0, MinSort: 900, MaxSort: 1000, RowCount: 3, SortedDesc: true},
				Rows: []DistRow{{Key: 1, SortKey: 1000}, {Key: 2, SortKey: 950}, {Key: 3, SortKey: 900}},
			},
			{
				Zone: DistShardZoneMap{ShardID: 1, MinSort: 10, MaxSort: 50, RowCount: 3, SortedDesc: true},
				Rows: []DistRow{{Key: 4, SortKey: 50}, {Key: 5, SortKey: 30}, {Key: 6, SortKey: 10}},
			},
			{
				Zone: DistShardZoneMap{ShardID: 2, MinSort: 800, MaxSort: 980, RowCount: 2, SortedDesc: true},
				Rows: []DistRow{{Key: 7, SortKey: 980}, {Key: 8, SortKey: 800}},
			},
		},
	})
	if len(rows) != 3 || rows[0].SortKey != 1000 || rows[1].SortKey != 980 || rows[2].SortKey != 950 {
		t.Fatalf("unexpected Top-K rows: %+v", rows)
	}
	if report.ShardsPruned == 0 {
		t.Fatalf("expected threshold shard pruning, report=%+v", report)
	}

	// 8. Distributed Anti-Join via unified DistPlan.
	anti := NewDistSemiAntiJoin(16, 4, 16)
	antiRows, _ := cc.ExecuteDistPlan(anti, DistExecInput{
		Shards: []DistShardRows{
			{Rows: []DistRow{{Key: 1}, {Key: 2}, {Key: 3}}},
		},
		RightShards: []DistShardRows{
			{Rows: []DistRow{{Key: 2}}},
		},
		JoinParams: DistSemiJoinParams{Kind: DistJoinAnti, IsColocated: true},
	})
	if len(antiRows) != 2 {
		t.Fatalf("expected 2 AntiJoin rows (keys 1,3), got %+v", antiRows)
	}
}

func TestClusterCoordinatorConcurrentRace(t *testing.T) {
	cc, err := NewClusterCoordinator(ClusterCoordinatorConfig{
		NumShards:   4,
		CapPerShard: 64,
		HKConfig:    query.HeavyKeeperConfig{TopK: 16, Depth: 2, Width: 128},
	})
	if err != nil {
		t.Fatal(err)
	}
	for s := range uint32(4) {
		_ = cc.Seed(s, uint64(s), 10_000)
	}

	var wg sync.WaitGroup
	for w := range 8 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			ops := make([]replication.DetOp, 2)
			for i := range 60 {
				src := uint32((id + i) % 4)
				dst := uint32((id + i + 1) % 4)
				cc.ObserveKey(uint64(src*10 + 1))
				ops[0] = replication.DetOp{Shard: src, Kind: replication.DetOpSub, Key: uint64(src), Val: 1}
				ops[1] = replication.DetOp{Shard: dst, Kind: replication.DetOpAdd, Key: uint64(dst), Val: 1}
				_, _, _ = cc.Submit(replication.DetTxTransfer, 0, ops)
				if i%15 == 0 {
					_ = cc.CheckAndSplitHotShards(50, uint64(i))
				}
			}
		}(w)
	}
	wg.Wait()

	var batch replication.DetBatch
	var wire []byte
	if _, applied, err := cc.CommitEpochInto(&batch, wire[:0], 0); err != nil || applied != 3 {
		t.Fatalf("final commit: applied=%d err=%v", applied, err)
	}
	d0 := cc.StateDigest(0)
	if cc.StateDigest(1) != d0 || cc.StateDigest(2) != d0 {
		t.Fatalf("concurrent replica digest mismatch: %x %x %x", d0, cc.StateDigest(1), cc.StateDigest(2))
	}
}

func TestClusterCoordinatorZeroAllocsWarm(t *testing.T) {
	cc, err := NewClusterCoordinator(ClusterCoordinatorConfig{
		NumShards:   4,
		CapPerShard: 64,
		HKConfig:    query.HeavyKeeperConfig{TopK: 16, Depth: 2, Width: 128},
	})
	if err != nil {
		t.Fatal(err)
	}
	for s := range uint32(4) {
		_ = cc.Seed(s, uint64(s), 1_000_000)
	}

	// Warm ObserveKey (HeavyKeeper.Add).
	if a := testing.AllocsPerRun(500, func() {
		cc.ObserveKey(77)
	}); a != 0 {
		t.Fatalf("ObserveKey warm allocs=%.2f, want 0", a)
	}

	// Warm CommitEpochInto (DetSequencer -> VDSQ -> 3 replicas).
	ops := []replication.DetOp{
		{Shard: 0, Kind: replication.DetOpSub, Key: 0, Val: 1},
		{Shard: 1, Kind: replication.DetOpAdd, Key: 1, Val: 1},
	}
	var batch replication.DetBatch
	wire := make([]byte, 0, 1024)
	_, _, _ = cc.Submit(replication.DetTxTransfer, 0, ops)
	wire, _, _ = cc.CommitEpochInto(&batch, wire[:0], 0)
	if a := testing.AllocsPerRun(500, func() {
		if _, _, err := cc.Submit(replication.DetTxTransfer, 0, ops); err != nil {
			t.Fatal(err)
		}
		var err error
		wire, _, err = cc.CommitEpochInto(&batch, wire[:0], 0)
		if err != nil {
			t.Fatal(err)
		}
	}); a != 0 {
		t.Fatalf("CommitEpochInto warm allocs=%.2f, want 0", a)
	}

	// Warm ExecuteDistPlan (DistTopKMerge).
	topK := NewDistTopKMerge(4, 2)
	input := DistExecInput{
		Limit: 2,
		Desc:  true,
		Shards: []DistShardRows{
			{
				Zone: DistShardZoneMap{ShardID: 0, MinSort: 90, MaxSort: 100, RowCount: 2, SortedDesc: true},
				Rows: []DistRow{{Key: 1, SortKey: 100}, {Key: 2, SortKey: 90}},
			},
			{
				Zone: DistShardZoneMap{ShardID: 1, MinSort: 10, MaxSort: 20, RowCount: 2, SortedDesc: true},
				Rows: []DistRow{{Key: 3, SortKey: 20}, {Key: 4, SortKey: 10}},
			},
		},
	}
	cc.ExecuteDistPlan(topK, input)
	if a := testing.AllocsPerRun(500, func() {
		cc.ExecuteDistPlan(topK, input)
	}); a != 0 {
		t.Fatalf("ExecuteDistPlan warm allocs=%.2f, want 0", a)
	}
}
