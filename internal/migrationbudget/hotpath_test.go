package migrationbudget

import (
	"context"
	"sync"
	"testing"
	"time"
)

func TestMigrationBudgetHotPathsZeroAllocs(t *testing.T) {
	budget, err := New(benchConfig())
	if err != nil {
		t.Fatal(err)
	}
	defer budget.Close()
	ctx := context.Background()
	cost := Cost{CPU: 64}

	if allocs := testing.AllocsPerRun(1000, func() {
		if budget.Pressure().Paused {
			panic("unexpected pause")
		}
	}); allocs != 0 {
		t.Fatalf("Pressure() allocs=%v, want 0", allocs)
	}
	if allocs := testing.AllocsPerRun(1000, func() {
		if err := budget.WaitPressure(ctx); err != nil {
			panic(err)
		}
	}); allocs != 0 {
		t.Fatalf("WaitPressure() allocs=%v, want 0", allocs)
	}
	if allocs := testing.AllocsPerRun(1000, func() {
		if budget.Burst(ResourceCPU) == 0 {
			panic("zero burst")
		}
	}); allocs != 0 {
		t.Fatalf("Burst() allocs=%v, want 0", allocs)
	}
	if allocs := testing.AllocsPerRun(1000, func() {
		if err := budget.Consume(ctx, cost); err != nil {
			panic(err)
		}
	}); allocs != 0 {
		t.Fatalf("Consume() allocs=%v, want 0", allocs)
	}
	if allocs := testing.AllocsPerRun(1000, func() {
		if _, err := budget.ConsumeChunk(ctx, cost); err != nil {
			panic(err)
		}
	}); allocs != 0 {
		t.Fatalf("ConsumeChunk() allocs=%v, want 0", allocs)
	}
}

func TestPressureAndConcurrencyWaitersRace(t *testing.T) {
	budget, err := New(benchConfig())
	if err != nil {
		t.Fatal(err)
	}
	defer budget.Close()

	var wg sync.WaitGroup
	stop := make(chan struct{})
	for range 16 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			for {
				select {
				case <-stop:
					return
				default:
				}
				_ = budget.Pressure()
				_ = budget.Burst(ResourceCPU)
				_ = budget.Consume(ctx, Cost{CPU: 1})
			}
		}()
	}
	seq := uint64(1)
	budget.ApplyPressure(PressureSample{Sequence: seq, Initial: true, QueueCapacity: 100})
	for range 100 {
		seq++
		budget.ApplyPressure(PressureSample{Sequence: seq, QueueDepth: 95, QueueCapacity: 100})
		seq++
		budget.ApplyPressure(PressureSample{Sequence: seq, QueueDepth: 95, QueueCapacity: 100})
		for range 3 {
			seq++
			budget.ApplyPressure(PressureSample{Sequence: seq, QueueDepth: 10, QueueCapacity: 100})
		}
	}
	close(stop)
	wg.Wait()

	// Verify ConcurrencyBudget wakeup works when waiters == 1 and returns to uncontended path.
	conc, err := NewConcurrencyBudget(ConcurrencyPolicy{
		MaxClusterSplits:   1,
		MaxPerTableSplits:  1,
		MaxClusterMoves:    1,
		MaxPerNodeMoves:    1,
		MaxTotalOperations: 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer conc.Close()
	held, err := conc.TryAcquireSplit("orders")
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() {
		l, err := conc.AcquireSplit(context.Background(), "orders")
		if err == nil {
			l.Release()
		}
		done <- err
	}()
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		conc.mu.Lock()
		w := conc.waiters
		conc.mu.Unlock()
		if w > 0 {
			break
		}
		time.Sleep(time.Millisecond)
	}
	held.Release()
	if err := <-done; err != nil {
		t.Fatalf("blocked AcquireSplit failed: %v", err)
	}
}
