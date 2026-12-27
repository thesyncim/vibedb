package nodemem

import (
	"sync"
	"sync/atomic"
	"testing"
)

func TestNodeMemZeroAllocs(t *testing.T) {
	ledger := testLedger(t, 1<<30)
	share := ledger.Query

	if a := testing.AllocsPerRun(1000, func() {
		if !share.TryReserve(Quantum) {
			panic("refused")
		}
		share.Release(Quantum)
	}); a != 0 {
		t.Fatalf("Share.TryReserve/Release warm allocs = %v, want 0", a)
	}

	var r Reservation
	var mark atomic.Int64
	var owned int64
	r.Begin(ledger)
	if err := r.Raise(&mark, registerBytes); err != nil {
		t.Fatal(err)
	}
	r.Release()

	if a := testing.AllocsPerRun(1000, func() {
		mark.Store(0)
		owned = 0
		r.Begin(ledger)
		if err := r.Raise(&mark, Quantum); err != nil {
			panic(err)
		}
		if err := r.RaiseOwned(&owned, Quantum); err != nil {
			panic(err)
		}
		r.Release()
	}); a != 0 {
		t.Fatalf("Reservation warm small lifecycle allocs = %v, want 0", a)
	}

	if a := testing.AllocsPerRun(1000, func() {
		mark.Store(0)
		r.Begin(ledger)
		if err := r.Raise(&mark, registerBytes); err != nil {
			panic(err)
		}
		r.Release()
	}); a != 0 {
		t.Fatalf("Reservation warm large lifecycle allocs = %v, want 0", a)
	}

	if a := testing.AllocsPerRun(1000, func() {
		_ = share.Used()
		_ = ledger.Stats()
	}); a != 0 {
		t.Fatalf("Used/Stats warm allocs = %v, want 0", a)
	}
}

func TestStrictZeroOvershootUnder16CoreCreditStress(t *testing.T) {
	// Small enough (16 MiB query share) that 16 goroutines hammer cache refills,
	// dynamic shrinking at 75%, full drainCredits(), refusals, shedding, and
	// reclaims simultaneously.
	ledger := testLedger(t, 45<<20)
	share := ledger.Query
	limit := share.Limit()
	if share.cacheBatch == 0 {
		t.Fatal("expected credit caching enabled for 45 MiB plan")
	}

	var peakUsed, peakCommitted, refusals, grants atomic.Int64
	record := func() {
		if u := share.Used(); u > peakUsed.Load() {
			for {
				p := peakUsed.Load()
				if u <= p || peakUsed.CompareAndSwap(p, u) {
					break
				}
			}
		}
		if c := share.committed.Load(); c > peakCommitted.Load() {
			for {
				p := peakCommitted.Load()
				if c <= p || peakCommitted.CompareAndSwap(p, c) {
					break
				}
			}
		}
	}

	var wg sync.WaitGroup
	for worker := range 16 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			var r Reservation
			for round := range 400 {
				if (round+id)&1 == 0 {
					// Direct TryReserve / Release crossing stripes.
					sz := Quantum * int64(1+(round+id)%48)
					if share.TryReserve(sz) {
						grants.Add(1)
						record()
						share.Release(sz)
					} else {
						refusals.Add(1)
						record()
					}
					continue
				}
				// Full Reservation Raise / Release (mix of small & registerBytes).
				r.Begin(ledger)
				var mark atomic.Int64
				steps := 1 + (round+id)%4
				for s := range steps {
					target := Quantum * int64(1+s*16)
					if err := r.Raise(&mark, target); err != nil {
						refusals.Add(1)
						record()
						break
					}
					grants.Add(1)
					record()
				}
				r.Release()
			}
		}(worker)
	}
	// Concurrent observer checking Stats & Observe never crash or overshoot.
	stop := make(chan struct{})
	var obsWG sync.WaitGroup
	obsWG.Add(1)
	go func() {
		defer obsWG.Done()
		plan := ledger.Plan()
		for i := 0; ; i++ {
			select {
			case <-stop:
				return
			default:
			}
			record()
			if i%5 == 0 {
				ledger.Observe(plan.TripBytes() + 1)
			} else {
				ledger.Observe(0)
			}
		}
	}()
	wg.Wait()
	close(stop)
	obsWG.Wait()
	ledger.Observe(0)

	if peakUsed.Load() > limit {
		t.Fatalf("ZERO-OVERSHOOT VIOLATED: peakUsed=%d > limit=%d", peakUsed.Load(), limit)
	}
	if peakCommitted.Load() > limit {
		t.Fatalf("ZERO-OVERSHOOT VIOLATED: peakCommitted=%d > limit=%d", peakCommitted.Load(), limit)
	}
	if grants.Load() == 0 {
		t.Fatal("expected grants > 0")
	}
	// Verify exact byte conservation after all callers released.
	var parked int64
	for i := range share.stripes {
		av := share.stripes[i].avail.Load()
		if av < 0 {
			t.Fatalf("stripe %d negative avail=%d", i, av)
		}
		parked += av
	}
	if d := share.direct.Load(); d != 0 {
		t.Fatalf("share.direct=%d after all released, want 0", d)
	}
	var active int64
	for i := range share.stripes {
		active += share.stripes[i].active.Load()
	}
	if active != 0 {
		t.Fatalf("sum(active)=%d after all released, want 0", active)
	}
	if got, want := share.committed.Load(), parked; got != want {
		t.Fatalf("conservation violated: committed=%d parked=%d", got, want)
	}
	if u := share.Used(); u != 0 {
		t.Fatalf("share.Used()=%d after all released, want 0", u)
	}
	// Drain must return committed to exactly 0.
	share.drainCredits()
	if c := share.committed.Load(); c != 0 {
		t.Fatalf("committed=%d after drainCredits, want 0", c)
	}
}

func TestReservationStripeReleaseAboveCacheBatch(t *testing.T) {
	ledger := testLedger(t, 768<<20) // query share ~268 MiB, cacheBatch 4 MiB
	share := ledger.Query
	if share.cacheBatch <= 0 {
		t.Fatal("expected credit caching enabled")
	}
	var r Reservation
	var mark int64
	for range 20 {
		mark = 0
		r.Begin(ledger)
		// Accumulate > cacheBatch via multiple smaller Raises so all bytes
		// are charged through a credit stripe rather than share.direct.
		step := share.cacheBatch / 4
		for used := step; used <= share.cacheBatch+step; used += step {
			if err := r.RaiseOwned(&mark, used); err != nil {
				t.Fatal(err)
			}
		}
		r.Release()
	}
	if d := share.direct.Load(); d != 0 {
		t.Fatalf("share.direct=%d after stripe releases above cacheBatch, want 0", d)
	}
	for i := range share.stripes {
		if a := share.stripes[i].active.Load(); a != 0 {
			t.Fatalf("stripe %d active=%d after release, want 0", i, a)
		}
	}
	if u := share.Used(); u != 0 {
		t.Fatalf("share.Used()=%d after release, want 0", u)
	}
	share.drainCredits()
	if c := share.committed.Load(); c != 0 {
		t.Fatalf("committed=%d after drainCredits, want 0", c)
	}
}

func TestCreditDrainUnblocksFullExactReserve(t *testing.T) {
	ledger := testLedger(t, 100<<20) // query share = 35 MiB
	share := ledger.Query
	limit := share.Limit()

	// Warm credit cache across stripes, then release everything.
	for range 32 {
		if !share.TryReserve(Quantum) {
			t.Fatal("warmup reserve failed")
		}
		share.Release(Quantum)
	}
	if share.Used() != 0 {
		t.Fatalf("used=%d, want 0", share.Used())
	}
	// Full exact reserve must drain parked credits and succeed with 0 refusals.
	if !share.TryReserve(limit) {
		t.Fatalf("full reserve(%d) failed with parked credits", limit)
	}
	if share.Refused() != 0 {
		t.Fatalf("unexpected refusal: %d", share.Refused())
	}
	share.Release(limit)
	if share.Used() != 0 {
		t.Fatalf("used=%d after release", share.Used())
	}
}
