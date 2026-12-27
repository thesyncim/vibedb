package nodemem

import (
	"errors"
	"fmt"
	"math"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/thesyncim/vibedb/internal/memlife"
)

func testLedger(t *testing.T, bound uint64) *Ledger {
	t.Helper()
	ledger := NewLedger(PlanFor(bound))
	if ledger == nil {
		t.Fatal("finite plan built no ledger")
	}
	t.Cleanup(func() {
		if used := ledger.Query.Used(); used != 0 {
			t.Errorf("query share leaked %d bytes", used)
		}
		if used := ledger.PageCache.Used(); used != 0 {
			t.Errorf("page-cache share leaked %d bytes", used)
		}
		if stats := ledger.Stats(); stats.RegisteredStatements != 0 || stats.PendingShedBytes != 0 {
			t.Errorf("registry leaked: %+v", stats)
		}
	})
	return ledger
}

func TestPlanForSharesSumToBound(t *testing.T) {
	for _, bound := range []uint64{0, 1, 99, 100, 1 << 20, 3<<30 + 7, 1 << 62} {
		plan := PlanFor(bound)
		if bound == 0 {
			if plan != (Plan{}) || plan.Finite() || NewLedger(plan) != nil {
				t.Fatalf("no bound produced a plan: %+v", plan)
			}
			continue
		}
		sum := plan.HeadroomBytes
		for _, id := range Shares() {
			sum += plan.Bytes(id)
		}
		if sum != bound || plan.HeadroomBytes < bound/100*10 {
			t.Fatalf("bound %d: shares %+v sum to %d", bound, plan, sum)
		}
		if plan.GoHeapBytes() != bound-plan.Bytes(SharePageCache) || plan.ClearBytes() >= plan.TripBytes() && bound >= 16 {
			t.Fatalf("bound %d: derived levels %+v", bound, plan)
		}
	}
}

func TestReservationConcurrentChargeNeverExceedsShare(t *testing.T) {
	ledger := testLedger(t, 100<<20) // query share 35 MiB
	limit := ledger.Query.Limit()
	// A held statement leaves 6 MiB, so every worker that reaches 8 MiB is
	// refused whatever the scheduling; concurrent workers contend for the
	// remainder.
	var held Reservation
	var heldMark atomic.Int64
	held.Begin(ledger)
	if err := held.Raise(&heldMark, limit-6<<20); err != nil {
		t.Fatal(err)
	}
	defer held.Release()
	var peak atomic.Int64
	var refused atomic.Int64
	var wg sync.WaitGroup
	for worker := 0; worker < 16; worker++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for round := 0; round < 200; round++ {
				var r Reservation
				r.Begin(ledger)
				var mark atomic.Int64
				for used := Quantum; used <= 8<<20; used += 3 * Quantum / 2 {
					err := r.Raise(&mark, used)
					if now := ledger.Query.Used(); now > peak.Load() {
						peak.Store(now)
					}
					if err != nil {
						if !errors.Is(err, ErrQueryMemory) {
							t.Errorf("raise error = %v", err)
						}
						refused.Add(1)
						break
					}
				}
				if r.Bytes() != mark.Load() {
					t.Errorf("reservation bytes %d != mark %d", r.Bytes(), mark.Load())
				}
				r.Release()
			}
		}()
	}
	wg.Wait()
	if peak.Load() > limit {
		t.Fatalf("observed charge %d over share %d", peak.Load(), limit)
	}
	if refused.Load() == 0 {
		t.Fatal("16 workers x 8 MiB over a 35 MiB share were never refused")
	}
}

func TestReservationQuantaAndOwnedMarks(t *testing.T) {
	ledger := testLedger(t, 100<<20)
	var r Reservation
	if r.Active() || r.Raise(new(atomic.Int64), 1<<40) != nil {
		t.Fatal("inactive reservation charged")
	}
	r.Begin(ledger)
	var shared atomic.Int64
	var owned int64
	if err := r.Raise(&shared, 1); err != nil || shared.Load() != Quantum {
		t.Fatalf("first byte mark = %d, %v", shared.Load(), err)
	}
	if err := r.Raise(&shared, Quantum); err != nil || ledger.Query.Used() != Quantum {
		t.Fatalf("growth within a quantum charged again: %d", ledger.Query.Used())
	}
	if err := r.RaiseOwned(&owned, Quantum+1); err != nil || owned != 2*Quantum {
		t.Fatalf("owned mark = %d, %v", owned, err)
	}
	if got := r.Bytes(); got != 3*Quantum || ledger.Query.Used() != got {
		t.Fatalf("reservation %d, share %d", got, ledger.Query.Used())
	}
	over := ledger.Query.Limit() + 1
	var err error
	if err = r.RaiseOwned(&owned, over); !errors.Is(err, ErrQueryMemory) {
		t.Fatalf("over-share raise = %v", err)
	}
	var shareErr *QueryShareError
	if !errors.As(err, &shareErr) || shareErr.SQLState() != SQLStateOutOfMemory || shareErr.Limit != ledger.Query.Limit() {
		t.Fatalf("share error = %#v", err)
	}
	if ledger.Query.Used() != 3*Quantum || ledger.Query.Refused() != 1 {
		t.Fatalf("refused raise left charge %d refused %d", ledger.Query.Used(), ledger.Query.Refused())
	}
	r.Release()
	r.Release()
	if r.Active() || ledger.Query.Used() != 0 {
		t.Fatalf("release left %d", ledger.Query.Used())
	}
}

func TestObserveShedsLargestUntilReleaseThreshold(t *testing.T) {
	ledger := testLedger(t, 100<<20)
	plan := ledger.Plan()
	sizes := []int64{12 << 20, 9 << 20, 2 << 20, 512 << 10, 256 << 10}
	reservations := make([]Reservation, len(sizes))
	marks := make([]atomic.Int64, len(sizes))
	for i, size := range sizes {
		reservations[i].Begin(ledger)
		if err := reservations[i].Raise(&marks[i], size); err != nil {
			t.Fatal(err)
		}
	}
	if shed := ledger.Observe(plan.TripBytes() - 1); shed != 0 || ledger.Stats().Shedding {
		t.Fatalf("below the watermark shed %d", shed)
	}
	// Total 23.75 MiB over a 17.5 MiB release threshold: only the 12 MiB
	// statement is shed.
	if shed := ledger.Observe(plan.TripBytes() + 1); shed != 1 {
		t.Fatalf("trip shed %d statements, want 1", shed)
	}
	if !reservations[0].Shed() || reservations[1].Shed() || reservations[2].Shed() {
		t.Fatal("shed did not pick exactly the largest statement")
	}
	if err := reservations[0].Raise(&marks[0], 13<<20); !errors.Is(err, ErrQueryShed) {
		t.Fatalf("shed statement grew: %v", err)
	}
	// A later sample inside the hysteresis band (above clear, below trip)
	// stays in shedding but has nothing more to shed.
	if shed := ledger.Observe(plan.ClearBytes() + 1); shed != 0 || !ledger.Stats().Shedding {
		t.Fatalf("hysteresis band shed %d", shed)
	}
	// Growth past the threshold while still shedding sheds the next largest.
	if err := reservations[1].Raise(&marks[1], 18<<20); err != nil {
		t.Fatal(err)
	}
	if shed := ledger.Observe(plan.ClearBytes() + 1); shed != 1 || !reservations[1].Shed() {
		t.Fatalf("regrowth shed %d", shed)
	}
	if shed := ledger.Observe(plan.ClearBytes() - 1); shed != 0 || ledger.Stats().Shedding {
		t.Fatal("clear sample did not leave shedding")
	}
	stats := ledger.Stats()
	if stats.ShedTrips != 1 || stats.ShedQueries != 2 || stats.RegisteredStatements != 3 {
		t.Fatalf("stats = %+v", stats)
	}
	for i := range reservations {
		reservations[i].Release()
	}
}

// A trip caused by memory outside the query share (page cache, Raft,
// runtime) still sheds: the target is half the live charge at the trip when
// that is below the plan's release threshold.
func TestObserveShedsWhenShareIsUnderThreshold(t *testing.T) {
	ledger := testLedger(t, 1<<30) // query share ~358 MiB, threshold ~179 MiB
	var large, small Reservation
	var largeMark, smallMark atomic.Int64
	large.Begin(ledger)
	small.Begin(ledger)
	if err := large.Raise(&largeMark, 20<<20); err != nil {
		t.Fatal(err)
	}
	if err := small.Raise(&smallMark, 2<<20); err != nil {
		t.Fatal(err)
	}
	if shed := ledger.Observe(ledger.Plan().TripBytes() + 1); shed != 1 || !large.Shed() || small.Shed() {
		t.Fatalf("shed %d large=%v small=%v", shed, large.Shed(), small.Shed())
	}
	if target := ledger.Stats().ShedTargetBytes; target != 11<<20 {
		t.Fatalf("shed target %d, want half the 22 MiB trip-time charge", target)
	}
	large.Release()
	small.Release()
}

func TestPageCacheReserveAtLeastExceedsShareOnlyByTheMinimum(t *testing.T) {
	ledger := testLedger(t, 100<<20) // page cache 30 MiB
	var logged []string
	ledger.SetLogf(func(format string, args ...any) { logged = append(logged, fmt.Sprintf(format, args...)) })
	share := ledger.PageCache
	first, err := share.ReserveAtLeast(20<<20, 1<<20)
	if err != nil || first != 20<<20 {
		t.Fatalf("first grant = %d, %v", first, err)
	}
	second, err := share.ReserveAtLeast(20<<20, 1<<20)
	if err != nil || second != 10<<20 || share.OverShare() != 0 {
		t.Fatalf("shrunk grant = %d, %v, over %d", second, err, share.OverShare())
	}
	// The share is full: the next table still gets exactly its minimum.
	third, err := share.ReserveAtLeast(20<<20, 3<<20)
	if err != nil || third != 3<<20 || share.OverShare() != 3<<20 || share.Refused() != 1 {
		t.Fatalf("grant past the share = %d, %v, over %d", third, err, share.OverShare())
	}
	fourth, _ := share.ReserveAtLeast(20<<20, 1<<20) // over 4 MiB: no new line
	fifth, _ := share.ReserveAtLeast(20<<20, 2<<20)  // over 6 MiB: doubled
	if len(logged) != 2 || !strings.Contains(logged[1], "a bound of") {
		t.Fatalf("excess-grant log lines = %q", logged)
	}
	if got, want := BoundCovering(uint64(share.Used())), uint64(share.Used())*100/30; got < want || got > want+100 {
		t.Fatalf("covering bound %d, want about %d", got, want)
	}
	if got := BoundCovering(math.MaxUint64); got != math.MaxUint64 {
		t.Fatalf("BoundCovering(MaxUint64) = %d, want MaxUint64", got)
	}
	if _, err := share.ReserveAtLeast(1, 2); err == nil {
		t.Fatal("inverted range accepted")
	}
	for _, grant := range []int64{first, second, third, fourth, fifth} {
		share.Release(grant)
	}
	if share.OverShare() != 0 {
		t.Fatal("release left an excess grant")
	}
}

func TestLedgerStatsIncludesOffHeapMemlife(t *testing.T) {
	ledger := testLedger(t, 128<<20)
	before := ledger.Stats().OffHeap
	const sz = 16 << 10
	memlife.AddLive(memlife.TagStoreIOArena, sz)
	mid := ledger.Stats().OffHeap
	if mid.Tags[memlife.TagStoreIOArena].LiveBytes != before.Tags[memlife.TagStoreIOArena].LiveBytes+sz {
		memlife.SubLive(memlife.TagStoreIOArena, sz)
		t.Fatalf("OffHeap TagStoreIOArena live = %d, want %d", mid.Tags[memlife.TagStoreIOArena].LiveBytes, before.Tags[memlife.TagStoreIOArena].LiveBytes+sz)
	}
	if mid.TotalPeakBytes < mid.TotalLiveBytes {
		memlife.SubLive(memlife.TagStoreIOArena, sz)
		t.Fatalf("OffHeap peak %d < live %d", mid.TotalPeakBytes, mid.TotalLiveBytes)
	}
	memlife.SubLive(memlife.TagStoreIOArena, sz)
	after := ledger.Stats().OffHeap
	if after.Tags[memlife.TagStoreIOArena].LiveBytes != before.Tags[memlife.TagStoreIOArena].LiveBytes {
		t.Fatalf("OffHeap TagStoreIOArena live after SubLive = %d, want %d", after.Tags[memlife.TagStoreIOArena].LiveBytes, before.Tags[memlife.TagStoreIOArena].LiveBytes)
	}
	if a := testing.AllocsPerRun(200, func() { _ = ledger.Stats() }); a != 0 {
		t.Fatalf("Ledger.Stats allocs = %.2f, want 0", a)
	}
}
