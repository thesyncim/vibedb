package migrationbudget

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"
)

func TestConcurrencyBudgetEnforcesClusterTableAndNodeCaps(t *testing.T) {
	policy := ConcurrencyPolicy{
		MaxClusterSplits:   3,
		MaxPerTableSplits:  2,
		MaxClusterMoves:    4,
		MaxPerNodeMoves:    2,
		MaxTotalOperations: 4,
	}
	budget, err := NewConcurrencyBudget(policy)
	if err != nil {
		t.Fatal(err)
	}
	defer budget.Close()

	// Single hot table can hold at most MaxPerTableSplits (2).
	s1, err := budget.TryAcquireSplit("orders")
	if err != nil {
		t.Fatal(err)
	}
	s2, err := budget.TryAcquireSplit("orders")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := budget.TryAcquireSplit("orders"); !errors.Is(err, ErrTableConcurrencyLimit) {
		t.Fatalf("3rd split on same table err = %v, want ErrTableConcurrencyLimit", err)
	}

	// Another table can still acquire up to MaxClusterSplits (3).
	s3, err := budget.TryAcquireSplit("users")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := budget.TryAcquireSplit("events"); !errors.Is(err, ErrClusterConcurrencyLimit) {
		t.Fatalf("4th cluster split err = %v, want ErrClusterConcurrencyLimit", err)
	}

	// Combined total operations cap (4) leaves room for 1 move while 3 splits run.
	m1, err := budget.TryAcquireMove("node-1", "node-2")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := budget.TryAcquireMove("node-3", "node-4"); !errors.Is(err, ErrClusterConcurrencyLimit) {
		t.Fatalf("5th total op err = %v, want ErrClusterConcurrencyLimit", err)
	}

	// Release splits and verify per-node move cap (2) across source AND target.
	s1.Release()
	s1.Release() // idempotent
	s2.Release()
	s3.Release()

	m2, err := budget.TryAcquireMove("node-2", "node-3")
	if err != nil {
		t.Fatal(err)
	}
	// node-2 now participates in m1 (target) and m2 (source) -> at cap 2!
	if _, err := budget.TryAcquireMove("node-4", "node-2"); !errors.Is(err, ErrNodeConcurrencyLimit) {
		t.Fatalf("3rd move touching node-2 err = %v, want ErrNodeConcurrencyLimit", err)
	}
	// Disjoint nodes still succeed.
	m3, err := budget.TryAcquireMove("node-4", "node-5")
	if err != nil {
		t.Fatal(err)
	}

	m1.Release()
	m2.Release()
	m3.Release()

	metrics := budget.Metrics()
	if metrics.ActiveSplits != 0 || metrics.ActiveMoves != 0 || metrics.ActiveTables != 0 || metrics.ActiveNodes != 0 {
		t.Fatalf("leaked active permits or map keys: %+v", metrics)
	}
	if metrics.PeakSplits != 3 || metrics.PeakTotal != 4 ||
		metrics.RejectedTableCap != 1 || metrics.RejectedNodeCap != 1 || metrics.RejectedClusterCap != 2 {
		t.Fatalf("unexpected concurrency metrics: %+v", metrics)
	}
}

func TestConcurrencyBudgetPausesUnderDiskAndMemoryPressure(t *testing.T) {
	nodeBudget, err := New(DefaultConfig())
	if err != nil {
		t.Fatal(err)
	}
	defer nodeBudget.Close()

	policy := DefaultConcurrencyPolicy()
	policy.NodeBudget = nodeBudget
	conc, err := NewConcurrencyBudget(policy)
	if err != nil {
		t.Fatal(err)
	}
	defer conc.Close()

	// Baseline healthy sample.
	nodeBudget.ApplyPressure(PressureSample{
		Sequence: 1, Initial: true, QueueCapacity: 100,
		DiskUsedBytes: 500, DiskCapacityBytes: 1000,
		MemoryUsedBytes: 400, MemoryCapacityBytes: 1000,
	})
	lease, err := conc.TryAcquireSplit("orders")
	if err != nil {
		t.Fatalf("healthy acquire failed: %v", err)
	}
	lease.Release()

	// Sustained severe disk utilization (95% for PauseWindows=2) must downshift and pause!
	nodeBudget.ApplyPressure(PressureSample{
		Sequence: 2, QueueCapacity: 100,
		DiskUsedBytes: 950, DiskCapacityBytes: 1000,
	})
	if st := nodeBudget.Pressure(); st.DiskPressurePPM != 950_000 || st.ScalePPM >= PressureScaleMax {
		t.Fatalf("disk high pressure did not downshift: %+v", st)
	}
	nodeBudget.ApplyPressure(PressureSample{
		Sequence: 3, QueueCapacity: 100,
		DiskUsedBytes: 950, DiskCapacityBytes: 1000,
	})
	if !nodeBudget.Pressure().Paused {
		t.Fatalf("sustained 95%% disk usage did not pause budget: %+v", nodeBudget.Pressure())
	}
	if _, err := conc.TryAcquireSplit("orders"); !errors.Is(err, ErrPressurePaused) {
		t.Fatalf("split during disk pause err = %v, want ErrPressurePaused", err)
	}
	if _, err := conc.TryAcquireMove("n1", "n2"); !errors.Is(err, ErrPressurePaused) {
		t.Fatalf("move during disk pause err = %v, want ErrPressurePaused", err)
	}

	// Quiet recovery windows unpause.
	for seq := uint64(4); seq <= 6; seq++ {
		nodeBudget.ApplyPressure(PressureSample{
			Sequence: seq, QueueCapacity: 100,
			DiskUsedBytes: 600, DiskCapacityBytes: 1000,
			MemoryUsedBytes: 500, MemoryCapacityBytes: 1000,
		})
	}
	if nodeBudget.Pressure().Paused {
		t.Fatalf("budget remained paused after recovery: %+v", nodeBudget.Pressure())
	}
	// Sustained severe memory pressure (94%) also pauses.
	for seq := uint64(7); seq <= 8; seq++ {
		nodeBudget.ApplyPressure(PressureSample{
			Sequence: seq, QueueCapacity: 100,
			MemoryUsedBytes: 940, MemoryCapacityBytes: 1000,
		})
	}
	if st := nodeBudget.Pressure(); !st.Paused || st.MemoryPressurePPM != 940_000 {
		t.Fatalf("severe memory pressure did not pause: %+v", st)
	}
	if _, err := conc.TryAcquireSplit("orders"); !errors.Is(err, ErrPressurePaused) {
		t.Fatalf("split during memory pause err = %v, want ErrPressurePaused", err)
	}
}

func TestConcurrencyBudgetBlockingAcquireAndConcurrentStormRace(t *testing.T) {
	policy := ConcurrencyPolicy{
		MaxClusterSplits:   4,
		MaxPerTableSplits:  2,
		MaxClusterMoves:    4,
		MaxPerNodeMoves:    2,
		MaxTotalOperations: 6,
	}
	budget, err := NewConcurrencyBudget(policy)
	if err != nil {
		t.Fatal(err)
	}
	defer budget.Close()

	// Blocking AcquireSplit respects context cancellation when capped.
	l1, _ := budget.TryAcquireSplit("hot")
	l2, _ := budget.TryAcquireSplit("hot")
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if _, err := budget.AcquireSplit(ctx, "hot"); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("blocked AcquireSplit err = %v, want DeadlineExceeded", err)
	}
	l1.Release()
	l2.Release()

	// High-concurrency -race storm across 16 tables and 12 nodes.
	var wg sync.WaitGroup
	for worker := range 24 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			table := fmt.Sprintf("table-%d", id%8)
			src := fmt.Sprintf("node-%d", id%12)
			dst := fmt.Sprintf("node-%d", (id+3)%12)
			for range 100 {
				if lease, err := budget.TryAcquireSplit(table); err == nil {
					m := budget.Metrics()
					if m.ActiveSplits > policy.MaxClusterSplits || m.ActiveTotal > policy.MaxTotalOperations {
						t.Errorf("split cap violated: %+v", m)
					}
					lease.Release()
				}
				if lease, err := budget.TryAcquireMove(src, dst); err == nil {
					m := budget.Metrics()
					if m.ActiveMoves > policy.MaxClusterMoves || m.ActiveTotal > policy.MaxTotalOperations {
						t.Errorf("move cap violated: %+v", m)
					}
					lease.Release()
				}
			}
		}(worker)
	}
	wg.Wait()
	if m := budget.Metrics(); m.ActiveTotal != 0 || m.ActiveTables != 0 || m.ActiveNodes != 0 {
		t.Fatalf("post-storm leaked state: %+v", m)
	}
}
