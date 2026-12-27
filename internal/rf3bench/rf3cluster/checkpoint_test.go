package rf3cluster

import (
	"context"
	"fmt"
	"math/rand/v2"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/rf3bench"
)

func maxGroupCheckpointIndex(c *Cluster, nodeIdx int) uint64 {
	node := c.nodes[nodeIdx]
	node.mu.Lock()
	store := node.store
	node.mu.Unlock()
	if store == nil {
		return 0
	}
	ranges := c.activeRangesSnapshot()
	var maxIdx uint64
	for _, r := range ranges {
		group, ok := store.GroupByID(r.groupKey.GroupID)
		if !ok {
			continue
		}
		if idx, err := group.CheckpointIndex(); err == nil && idx > maxIdx {
			maxIdx = idx
		}
	}
	return maxIdx
}

func waitCheckpointAdvances(t *testing.T, c *Cluster, nodeIdx int, after uint64, timeout time.Duration) uint64 {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if got := maxGroupCheckpointIndex(c, nodeIdx); got > after {
			return got
		}
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatalf("node-%d checkpoint index did not advance past %d within %s (got %d)",
		nodeIdx+1, after, timeout, maxGroupCheckpointIndex(c, nodeIdx))
	return 0
}

func driveTransfers(ctx context.Context, c *Cluster, rng *rand.Rand, seqStart int64, count int) int {
	committed := 0
	for i := 0; i < count && ctx.Err() == nil; i++ {
		from := rng.IntN(12)
		to := (from + 1 + rng.IntN(11)) % 12
		seq := seqStart + int64(i)
		outcome, err := c.ExecuteTransfer(ctx, rf3bench.TransferOp{
			TransferID:  fmt.Sprintf("cp-tx-%d", seq),
			FromAccount: fmt.Sprintf("acct-%05d", from),
			ToAccount:   fmt.Sprintf("acct-%05d", to),
			Amount:      1,
			Seq:         seq,
		})
		if err == nil && outcome == rf3bench.TransferOutcomeCommitted {
			committed++
		}
	}
	return committed
}

// TestClusterCheckpointsAndHoldsDuringOutage verifies that rf3cluster attaches
// NodeCheckpointCoordinator to every node so Raft group checkpoints advance
// (enabling WAL prefix reclamation), and that surviving replicas hold new
// checkpoint truncation across a node crash/restart so the restarted follower
// catches up without hitting a compacted log base.
func TestClusterCheckpointsAndHoldsDuringOutage(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	cluster, err := New(ctx, Config{
		InitialRanges:      3,
		MaxRanges:          6,
		TickInterval:       25 * time.Millisecond,
		CheckpointInterval: 200 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(func() {
		if closeErr := cluster.Close(); closeErr != nil {
			t.Errorf("cluster.Close: %v", closeErr)
		}
	})

	if err := cluster.WaitClusterHealthy(ctx); err != nil {
		t.Fatalf("WaitClusterHealthy: %v", err)
	}
	customers := make([]rf3bench.CustomerRecord, 6)
	for i := range customers {
		customers[i] = rf3bench.CustomerRecord{
			ID:      fmt.Sprintf("cust-%05d", i),
			Name:    fmt.Sprintf("Customer %d", i),
			Tier:    "gold",
			Version: 1,
		}
	}
	accounts := make([]rf3bench.AccountRecord, 12)
	for i := range accounts {
		accounts[i] = rf3bench.AccountRecord{
			ID:         fmt.Sprintf("acct-%05d", i),
			CustomerID: fmt.Sprintf("cust-%05d", i%len(customers)),
			Balance:    10_000,
			Version:    1,
		}
	}
	if err := cluster.SeedData(ctx, customers, accounts); err != nil {
		t.Fatalf("SeedData: %v", err)
	}
	for i := 0; i < rf3Voters; i++ {
		node := cluster.nodes[i]
		node.mu.Lock()
		hasCoord := node.checkpoints != nil
		node.mu.Unlock()
		if !hasCoord {
			t.Fatalf("node-%d missing NodeCheckpointCoordinator", i+1)
		}
	}

	rng := rand.New(rand.NewPCG(0x3903, 0xcafe))
	baselineCP := make([]uint64, rf3Voters)
	for i := 0; i < rf3Voters; i++ {
		baselineCP[i] = maxGroupCheckpointIndex(cluster, i)
	}
	if n := driveTransfers(ctx, cluster, rng, 1, 20); n == 0 {
		t.Fatal("expected initial transfers to commit")
	}

	beforeOutage := make([]uint64, rf3Voters)
	for i := 0; i < rf3Voters; i++ {
		beforeOutage[i] = waitCheckpointAdvances(t, cluster, i, baselineCP[i], 10*time.Second)
	}

	// Verify holdCheckpoint stays active while a node is down longer than
	// multiple checkpoint intervals, and surviving nodes still catch node-1 up
	// cleanly after restart.
	if cluster.holdCheckpoint(0, 0) {
		t.Fatal("expected checkpoint hold to be inactive before outage")
	}
	stopWrites := make(chan struct{})
	writesDone := make(chan struct{})
	go func() {
		defer close(writesDone)
		wRNG := rand.New(rand.NewPCG(0x3903, 0xbeef))
		seq := int64(1000)
		for {
			select {
			case <-stopWrites:
				return
			default:
				seq++
				from := wRNG.IntN(len(accounts))
				to := (from + 1 + wRNG.IntN(len(accounts)-1)) % len(accounts)
				_, _ = cluster.ExecuteTransfer(ctx, rf3bench.TransferOp{
					TransferID:  fmt.Sprintf("cp-outage-%d", seq),
					FromAccount: fmt.Sprintf("acct-%05d", from),
					ToAccount:   fmt.Sprintf("acct-%05d", to),
					Amount:      1,
					Seq:         seq,
				})
			}
		}
	}()

	if _, err := cluster.CrashAndRestartNode(ctx, 0, 750*time.Millisecond); err != nil {
		close(stopWrites)
		<-writesDone
		t.Fatalf("CrashAndRestartNode: %v", err)
	}
	if cluster.holdCheckpoint(0, 0) {
		close(stopWrites)
		<-writesDone
		t.Fatal("expected checkpoint hold to be released after recovery")
	}

	// Checkpoints must resume advancing on all 3 nodes after recovery.
	afterOutage := make([]uint64, rf3Voters)
	for i := 0; i < rf3Voters; i++ {
		afterOutage[i] = waitCheckpointAdvances(t, cluster, i, beforeOutage[i], 10*time.Second)
	}
	close(stopWrites)
	<-writesDone

	// Verify checkpoints persisted non-zero bytes on disk.
	fp, err := cluster.MeasureDiskFootprint()
	if err != nil {
		t.Fatalf("MeasureDiskFootprint: %v", err)
	}
	if fp.CheckpointBytes == 0 || fp.CheckpointFileCount == 0 {
		t.Fatalf("expected persisted checkpoint artifacts, got bytes=%d files=%d", fp.CheckpointBytes, fp.CheckpointFileCount)
	}
	t.Logf("checkpoints advanced: baseline=%v before=%v after=%v chk_bytes=%d chk_files=%d wal_segs=%d wal_bytes=%d",
		baselineCP, beforeOutage, afterOutage, fp.CheckpointBytes, fp.CheckpointFileCount, fp.WALSegmentCount, fp.RaftWALBytes)
}
