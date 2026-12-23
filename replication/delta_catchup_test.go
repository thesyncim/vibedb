package replication

import (
	"encoding/binary"
	"math/rand/v2"
	"testing"

	"github.com/thesyncim/vibedb/internal/delta"
	"github.com/thesyncim/vibedb/internal/sim"
)

func TestRF3VerbatimReplicationAndMerkleCatchup(t *testing.T) {
	const (
		numLeaves  = 1000
		leafBytes  = 4096 // 4 MiB full snapshot
		numUpdates = 10000
		hotLeaves  = 20 // 2% of leaves
	)
	cluster := NewRF3DeltaCluster(2026, numLeaves, leafBytes, sim.NetFaultConfig{
		MinDelayNS: 1000,
		MaxDelayNS: 1000,
	})
	// Partition minority follower 2 before updates start.
	cluster.Net().PartitionSymmetric(0, 2)
	cluster.Net().PartitionSymmetric(1, 2)

	var patch [16]byte
	for i := range numUpdates {
		lid := uint32(i % hotLeaves)
		off := uint32((i / hotLeaves) % (leafBytes - len(patch)))
		binary.LittleEndian.PutUint64(patch[0:8], uint64(i+1))
		binary.LittleEndian.PutUint64(patch[8:16], uint64(lid)*0x9e3779b9)
		if err := cluster.ProposePatch(lid, off, patch[:]); err != nil {
			t.Fatalf("ProposePatch(%d): %v", i, err)
		}
		if i%64 == 63 {
			cluster.DeliverStep(5000)
		}
	}
	cluster.DeliverStep(100000)

	// Follower 1 must have received the EXACT same encoded VDR1 bytes (1.000x ratio).
	ratio := float64(cluster.FollowerWireBytes) / float64(cluster.LeaderEncodedBytes)
	t.Logf("verbatim replication ratio=%.4f (leader_enc=%d f1_wire=%d)",
		ratio, cluster.LeaderEncodedBytes, cluster.FollowerWireBytes)
	if ratio != 1.0 {
		t.Fatalf("expected verbatim 1.000x replication to follower 1, got %.4f", ratio)
	}
	if cluster.Replica(1).Digest() != cluster.Replica(0).Digest() {
		t.Fatalf("healthy follower 1 diverged from leader")
	}

	// Heal follower 2 and run Merkle diff + delta catch-up.
	cluster.Net().HealAll()
	stats, catchupBytes, err := cluster.MerkleCatchup(2)
	if err != nil {
		t.Fatalf("MerkleCatchup(2): %v", err)
	}
	fullBytes := cluster.FullSnapshotBytes()
	reduction := float64(fullBytes) / float64(catchupBytes)
	t.Logf("Merkle catch-up: dirty=%d/%d unchanged=%d wire=%d full=%d reduction=%.2fx",
		stats.LeavesDirty, stats.LeavesTotal, stats.LeavesUnchanged, catchupBytes, fullBytes, reduction)
	if stats.LeavesDirty != hotLeaves {
		t.Fatalf("dirty=%d want %d", stats.LeavesDirty, hotLeaves)
	}
	if reduction < 10.0 || reduction > 100.0 {
		t.Fatalf("expected 10x-100x wire reduction, got %.2fx", reduction)
	}
	if err := cluster.VerifyConvergence(); err != nil {
		t.Fatalf("VerifyConvergence: %v", err)
	}
}

func TestRF3Chaos10kStepsAndTornWrites(t *testing.T) {
	const (
		numLeaves  = 128
		leafBytes  = 512
		chaosSteps = 10000
	)
	cluster := NewRF3DeltaCluster(99, numLeaves, leafBytes, sim.NetFaultConfig{
		DropProb:    0.15,
		DupProb:     0.10,
		ReorderProb: 0.25,
		MinDelayNS:  500,
		MaxDelayNS:  5000,
	})
	baseline := make([][]byte, numLeaves)
	for i := range numLeaves {
		baseline[i] = make([]byte, leafBytes)
	}

	rng := rand.New(rand.NewPCG(77, 88))
	var patch [8]byte
	for step := range chaosSteps {
		// Randomly inject asymmetric partitions and heals.
		if step%250 == 0 {
			switch rng.IntN(4) {
			case 0:
				cluster.Net().Partition(0, 1)
			case 1:
				cluster.Net().PartitionSymmetric(0, 2)
			case 2:
				cluster.Net().HealAll()
			}
		}
		// Simulate torn 512B disk crash on follower 2 periodically.
		if step%1000 == 500 {
			cluster.Replica(2).disk.CrashAndRecover(uint64(step), sim.DiskFaultConfig{
				DropProb:    0.20,
				TornProb:    0.35,
				ReorderProb: 0.25,
			})
			if _, err := cluster.RecoverFollowerFromDisk(2, baseline); err != nil {
				t.Fatalf("step %d RecoverFollowerFromDisk(2): %v", step, err)
			}
		}
		lid := uint32(rng.IntN(numLeaves))
		off := uint32(rng.IntN(leafBytes - len(patch)))
		binary.LittleEndian.PutUint64(patch[:], uint64(step+1))
		if err := cluster.ProposePatch(lid, off, patch[:]); err != nil {
			t.Fatalf("step %d ProposePatch: %v", step, err)
		}
		cluster.DeliverStep(2000)

		if step%1500 == 1499 {
			cluster.Net().HealAll()
			cluster.DeliverStep(50000)
			if _, _, err := cluster.MerkleCatchup(1); err != nil {
				t.Fatalf("step %d catchup(1): %v", step, err)
			}
			if _, _, err := cluster.MerkleCatchup(2); err != nil {
				t.Fatalf("step %d catchup(2): %v", step, err)
			}
			if err := cluster.VerifyConvergence(); err != nil {
				t.Fatalf("step %d convergence failed: %v", step, err)
			}
		}
	}

	// Final heal, drain, catch-up, and bit-identical SHA-256 convergence check.
	cluster.Net().HealAll()
	cluster.DeliverStep(100000)
	if _, _, err := cluster.MerkleCatchup(1); err != nil {
		t.Fatal(err)
	}
	if _, _, err := cluster.MerkleCatchup(2); err != nil {
		t.Fatal(err)
	}
	if err := cluster.VerifyConvergence(); err != nil {
		t.Fatalf("final convergence failed: %v", err)
	}
	t.Logf("10k chaos converged: delivered=%d dups=%d gaps=%d catchups=%d",
		cluster.DeliveredDeltaCount, cluster.ReplayedDuplicates, cluster.GapsObserved, cluster.CatchupRuns)
}

func TestRF3DeltaCatchupZeroAllocsWarm(t *testing.T) {
	leader := NewDeltaReplica(0, 64, 512, 1<<20)
	follower := NewDeltaReplica(1, 64, 512, 1<<20)

	patch := encodeDeltaPatchInto(nil, 7, 16, []byte("01234567"))
	wire, err := delta.EncodeRecordInto(nil, delta.Record{
		Header:  delta.Header{LeafID: 3, LSN: 1, CommitTS: 1, OpCount: 1, ColMask: 1},
		Payload: patch,
	})
	if err != nil {
		t.Fatal(err)
	}
	ops := make([]VDSDeltaOp, 0, 64)
	var sc VDSDiffScratch

	// Warm once.
	if _, _, err := leader.ApplyDeltaInto(wire, false); err != nil {
		t.Fatal(err)
	}
	ops, _ = leader.MerkleDiffInto(follower, ops[:0], &sc)

	allocs := testing.AllocsPerRun(50, func() {
		// Apply idempotently (LSN 1) and run MerkleDiffInto.
		_, _, err := leader.ApplyDeltaInto(wire, false)
		if err != nil {
			t.Fatal(err)
		}
		ops, _ = leader.MerkleDiffInto(follower, ops[:0], &sc)
	})
	if allocs != 0 {
		t.Fatalf("ApplyDeltaInto+MerkleDiffInto warm allocs=%.2f, want 0", allocs)
	}
}
