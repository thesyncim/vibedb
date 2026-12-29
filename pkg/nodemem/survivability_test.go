package nodemem

import (
	"sync"
	"sync/atomic"
	"testing"
)

func TestZeroAllocHotPaths(t *testing.T) {
	ledger := testLedger(t, 1<<30)
	share := ledger.Query

	if allocs := testing.AllocsPerRun(1000, func() {
		if !share.TryReserve(Quantum) {
			panic("refused")
		}
		share.Release(Quantum)
	}); allocs != 0 {
		t.Fatalf("Share.TryReserve/Release allocs = %v, want 0", allocs)
	}

	if allocs := testing.AllocsPerRun(1000, func() {
		if !share.TryReserveOrReclaim(Quantum) {
			panic("refused")
		}
		share.Release(Quantum)
	}); allocs != 0 {
		t.Fatalf("Share.TryReserveOrReclaim allocs = %v, want 0", allocs)
	}

	var r Reservation
	var mark atomic.Int64
	var owned int64
	if allocs := testing.AllocsPerRun(1000, func() {
		mark.Store(0)
		owned = 0
		r.Begin(ledger)
		if err := r.Raise(&mark, Quantum); err != nil {
			panic(err)
		}
		if err := r.Raise(&mark, Quantum); err != nil {
			panic(err)
		}
		if err := r.RaiseOwned(&owned, Quantum); err != nil {
			panic(err)
		}
		r.Release()
	}); allocs != 0 {
		t.Fatalf("Reservation small lifecycle allocs = %v, want 0", allocs)
	}

	// Prime sticky shard assignment once, then verify large statement
	// register/unregister allocates nothing.
	r.Begin(ledger)
	mark.Store(0)
	if err := r.Raise(&mark, registerBytes); err != nil {
		t.Fatal(err)
	}
	r.Release()
	if allocs := testing.AllocsPerRun(1000, func() {
		mark.Store(0)
		r.Begin(ledger)
		if err := r.Raise(&mark, registerBytes); err != nil {
			panic(err)
		}
		r.Release()
	}); allocs != 0 {
		t.Fatalf("Reservation large lifecycle allocs = %v, want 0", allocs)
	}

	if allocs := testing.AllocsPerRun(1000, func() {
		_ = ledger.Stats()
	}); allocs != 0 {
		t.Fatalf("Ledger.Stats allocs = %v, want 0", allocs)
	}

	belowSoft := ledger.Plan().SoftClearBytes() - 1
	if allocs := testing.AllocsPerRun(1000, func() {
		if ledger.Observe(belowSoft) != 0 {
			panic("unexpected shed")
		}
	}); allocs != 0 {
		t.Fatalf("Ledger.Observe normal allocs = %v, want 0", allocs)
	}
}

func TestPressureHysteresisAndProactiveReclaim(t *testing.T) {
	ledger := testLedger(t, 100<<20)
	plan := ledger.Plan()

	var transitions []PressureLevel
	ledger.SetPressureCallback(func(level PressureLevel, _, _ uint64) {
		transitions = append(transitions, level)
	})

	var pageReclaims atomic.Int64
	ledger.PageCache.SetReclaimer(func(target int64) int64 {
		pageReclaims.Add(1)
		return target / 2
	})

	// Below soft trip: stays Normal, no reclaim.
	if shed := ledger.Observe(plan.SoftTripBytes()); shed != 0 || ledger.PressureLevel() != PressureNormal {
		t.Fatalf("at SoftTripBytes: shed=%d level=%v", shed, ledger.PressureLevel())
	}
	if pageReclaims.Load() != 0 {
		t.Fatalf("reclaimed below SoftTripBytes: %d", pageReclaims.Load())
	}

	// Above SoftTripBytes (still below TripBytes): enters PressureSoft,
	// proactively reclaims page cache, does NOT shed queries.
	if shed := ledger.Observe(plan.SoftTripBytes() + 1); shed != 0 || ledger.PressureLevel() != PressureSoft {
		t.Fatalf("above SoftTripBytes: shed=%d level=%v", shed, ledger.PressureLevel())
	}
	if pageReclaims.Load() != 1 || ledger.Stats().Shedding {
		t.Fatalf("reclaims=%d shedding=%v", pageReclaims.Load(), ledger.Stats().Shedding)
	}

	// Inside soft hysteresis band [SoftClearBytes, SoftTripBytes]: stays Soft.
	if shed := ledger.Observe(plan.SoftClearBytes() + 1); shed != 0 || ledger.PressureLevel() != PressureSoft {
		t.Fatalf("soft hysteresis band: shed=%d level=%v", shed, ledger.PressureLevel())
	}

	// Cross TripBytes: enters Critical, reclaims, sheds large query.
	var big Reservation
	var mark atomic.Int64
	big.Begin(ledger)
	if err := big.Raise(&mark, 20<<20); err != nil {
		t.Fatal(err)
	}
	defer big.Release()

	if shed := ledger.Observe(plan.TripBytes() + 1); shed != 1 || ledger.PressureLevel() != PressureCritical || !big.Shed() {
		t.Fatalf("critical trip: shed=%d level=%v big.Shed=%v", shed, ledger.PressureLevel(), big.Shed())
	}

	// Drop below ClearBytes but still above SoftClearBytes: leaves Critical -> Soft.
	if shed := ledger.Observe(plan.ClearBytes() - 1); shed != 0 || ledger.PressureLevel() != PressureSoft || ledger.Stats().Shedding {
		t.Fatalf("below ClearBytes: shed=%d level=%v shedding=%v", shed, ledger.PressureLevel(), ledger.Stats().Shedding)
	}

	// Drop below SoftClearBytes: returns to Normal.
	if shed := ledger.Observe(plan.SoftClearBytes() - 1); shed != 0 || ledger.PressureLevel() != PressureNormal {
		t.Fatalf("below SoftClearBytes: shed=%d level=%v", shed, ledger.PressureLevel())
	}

	want := []PressureLevel{PressureSoft, PressureCritical, PressureSoft, PressureNormal}
	if len(transitions) != len(want) {
		t.Fatalf("transitions = %v, want %v", transitions, want)
	}
	for i := range want {
		if transitions[i] != want[i] {
			t.Fatalf("transitions = %v, want %v", transitions, want)
		}
	}
	if ledger.PageCache.ReclaimedBytes() == 0 || ledger.PageCache.ReclaimRuns() == 0 {
		t.Fatalf("reclaim stats not recorded: bytes=%d runs=%d",
			ledger.PageCache.ReclaimedBytes(), ledger.PageCache.ReclaimRuns())
	}
}

func TestPanickingReclaimerAndCallbackDoNotCrashOrDeadlock(t *testing.T) {
	ledger := testLedger(t, 100<<20)
	plan := ledger.Plan()

	ledger.SetPressureCallback(func(PressureLevel, uint64, uint64) {
		panic("boom callback")
	})
	var calls atomic.Int64
	ledger.PageCache.SetReclaimer(func(int64) int64 {
		calls.Add(1)
		panic("boom reclaimer")
	})

	var big Reservation
	var mark atomic.Int64
	big.Begin(ledger)
	if err := big.Raise(&mark, 20<<20); err != nil {
		t.Fatal(err)
	}
	defer big.Release()

	// Must survive panicking callback & reclaimer AND still shed the large statement.
	if shed := ledger.Observe(plan.TripBytes() + 1); shed != 1 || !big.Shed() {
		t.Fatalf("shed after panic = %d, big.Shed=%v", shed, big.Shed())
	}
	// Reclaiming lock must have been released so subsequent reclaims still run.
	ledger.PageCache.SetReclaimer(func(target int64) int64 {
		calls.Add(1)
		return target
	})
	if got := ledger.PageCache.Reclaim(4096); got != 4096 {
		t.Fatalf("reclaim after panic recovery = %d, want 4096", got)
	}
	if calls.Load() != 2 {
		t.Fatalf("reclaimer calls = %d, want 2", calls.Load())
	}
}

func TestTryReserveOrReclaimFreesSpaceBeforeRefusing(t *testing.T) {
	ledger := testLedger(t, 10<<20) // page cache = 3 MiB
	share := ledger.PageCache
	limit := share.Limit()
	if !share.TryReserve(limit) {
		t.Fatal("initial full reserve failed")
	}
	defer func() {
		if used := share.Used(); used > 0 {
			share.Release(used)
		}
	}()
	share.SetReclaimer(func(target int64) int64 {
		share.Release(target)
		return target
	})
	if !share.TryReserveOrReclaim(Quantum) {
		t.Fatal("TryReserveOrReclaim failed despite reclaimer freeing space")
	}
	if share.Refused() != 0 {
		t.Fatalf("Refused = %d, want 0 after successful reclaim retry", share.Refused())
	}
}

func TestReservationBeginReclaimsLeakedPriorCharge(t *testing.T) {
	ledger := testLedger(t, 100<<20)
	var r Reservation
	var mark atomic.Int64
	r.Begin(ledger)
	if err := r.Raise(&mark, 2<<20); err != nil {
		t.Fatal(err)
	}
	// Simulate caller forgetting Release() after panic and reusing pooled Reservation.
	r.Begin(ledger)
	if used := ledger.Query.Used(); used != 0 {
		t.Fatalf("Begin did not release prior leaked charge: %d", used)
	}
	if stats := ledger.Stats(); stats.RegisteredStatements != 0 {
		t.Fatalf("Begin did not unregister prior statement: %+v", stats)
	}
	r.Release()
}

func TestConcurrentObserveReclaimAndReservationStress(t *testing.T) {
	ledger := testLedger(t, 100<<20)
	plan := ledger.Plan()

	var activeReclaims atomic.Int32
	var maxConcurrentReclaims atomic.Int32
	ledger.PageCache.SetReclaimer(func(target int64) int64 {
		cur := activeReclaims.Add(1)
		defer activeReclaims.Add(-1)
		for {
			prev := maxConcurrentReclaims.Load()
			if cur <= prev || maxConcurrentReclaims.CompareAndSwap(prev, cur) {
				break
			}
		}
		return target / 4
	})

	var wg sync.WaitGroup
	// 32 statement workers growing past registerBytes and releasing concurrently.
	for range 32 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			var r Reservation
			for range 150 {
				r.Begin(ledger)
				var mark atomic.Int64
				_ = r.Raise(&mark, registerBytes+Quantum)
				r.Release()
			}
		}()
	}
	// 8 concurrent OOM observers oscillating across Normal / Soft / Critical.
	for i := range 8 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			samples := []uint64{
				plan.SoftClearBytes() / 2,
				plan.SoftTripBytes() + 1,
				plan.TripBytes() + uint64(id+1)*1024,
				plan.ClearBytes() + 1,
				plan.ClearBytes() - 1,
				plan.SoftClearBytes() - 1,
			}
			for round := range 100 {
				ledger.Observe(samples[(round+id)%len(samples)])
				_ = ledger.Stats()
			}
		}(i)
	}
	wg.Wait()
	ledger.Observe(0)
	if maxConcurrentReclaims.Load() > 1 {
		t.Fatalf("reclaimer ran concurrently (%d times), want non-reentrant (<=1)", maxConcurrentReclaims.Load())
	}
}

func TestNilShareIsSafe(t *testing.T) {
	var s *Share
	if s.Limit() != 0 || s.Used() != 0 || s.Refused() != 0 || s.OverShare() != 0 {
		t.Fatal("nil share reported non-zero stats")
	}
	if !s.TryReserve(1024) || !s.TryReserveOrReclaim(1024) {
		t.Fatal("nil share refused reservation")
	}
	s.Release(1024)
	s.Add(1024)
	s.SetReclaimer(nil)
	if s.Reclaim(1024) != 0 || s.ReclaimedBytes() != 0 || s.ReclaimRuns() != 0 {
		t.Fatal("nil share reclaimed bytes")
	}
	if grant, err := s.ReserveAtLeast(100, 10); err != nil || grant != 100 {
		t.Fatalf("nil ReserveAtLeast = (%d, %v)", grant, err)
	}
}
