package query

import (
	"testing"

	"github.com/thesyncim/vibedb/internal/alloctest"
)

func TestLateMatScratchLeaseWarmZeroAllocAndCap(t *testing.T) {
	// Warm each bounded scratchlease.Pool slot once.
	sp := acquireLateMatScratch()
	releaseLateMatScratch(sp)
	agg := acquireLateMatAggScratch()
	releaseLateMatAggScratch(agg)
	gb := acquireLateMatGroupByScratch()
	releaseLateMatGroupByScratch(gb)

	if a := alloctest.PerRun(200, func() {
		releaseLateMatScratch(acquireLateMatScratch())
	}); a != 0 {
		t.Fatalf("lateMatScratchPool warm allocs = %.2f, want 0", a)
	}
	if a := alloctest.PerRun(200, func() {
		releaseLateMatAggScratch(acquireLateMatAggScratch())
	}); a != 0 {
		t.Fatalf("lateMatAggScratchPool warm allocs = %.2f, want 0", a)
	}
	if a := alloctest.PerRun(200, func() {
		releaseLateMatGroupByScratch(acquireLateMatGroupByScratch())
	}); a != 0 {
		t.Fatalf("lateMatGroupByScratchPool warm allocs = %.2f, want 0", a)
	}

	// Oversized fallback buffers (> 64 KiB) must be declined by release.
	bigAgg := acquireLateMatAggScratch()
	bigAgg.Fallback = make([]byte, maxLateMatFallbackBytes+1)
	releaseLateMatAggScratch(bigAgg)
	nextAgg := acquireLateMatAggScratch()
	if nextAgg == bigAgg {
		t.Fatal("oversized DurableLateMatScratch was retained in pool")
	}
	releaseLateMatAggScratch(nextAgg)

	bigGB := acquireLateMatGroupByScratch()
	bigGB.Fallback = make([]byte, maxLateMatFallbackBytes+1)
	releaseLateMatGroupByScratch(bigGB)
	nextGB := acquireLateMatGroupByScratch()
	if nextGB == bigGB {
		t.Fatal("oversized DurableGroupByScratch was retained in pool")
	}
	releaseLateMatGroupByScratch(nextGB)
}
