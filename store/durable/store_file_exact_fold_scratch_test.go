package durable

import (
	"runtime"
	"testing"

	"github.com/thesyncim/vibedb/internal/alloctest"
	"github.com/thesyncim/vibedb/internal/storeio"
)

func TestPrimaryExactFoldScratchSlotSurvivesGCAndBoundsOversize(t *testing.T) {
	// Drain any previously cached slot for isolation.
	primaryExactFoldScratchSlot.Store(nil)
	t.Cleanup(func() { primaryExactFoldScratchSlot.Store(nil) })

	sc := getPrimaryExactFoldScratch()
	sc.postings = make([]storeio.IndexTermLeafPosting, 128, 16384)
	sc.terms = make([]storeio.IndexTermLeafTerm, 16, 256)
	sc.keyArena = make([]byte, 64, 4096)
	sc.keyOffsets = make([]int, 16, 256)
	putPrimaryExactFoldScratch(sc)

	// Force multiple GCs: unlike sync.Pool, the bounded atomic slot must retain
	// its reusable slabs even under aggressive GOGC.
	runtime.GC()
	runtime.GC()

	got := getPrimaryExactFoldScratch()
	if cap(got.postings) != 16384 || cap(got.terms) != 256 ||
		cap(got.keyArena) != 4096 || cap(got.keyOffsets) != 256 {
		t.Fatalf("scratch lost across GC: caps=(postings=%d terms=%d arena=%d offsets=%d)",
			cap(got.postings), cap(got.terms), cap(got.keyArena), cap(got.keyOffsets))
	}
	if len(got.postings) != 0 || len(got.terms) != 0 || len(got.keyArena) != 0 || len(got.keyOffsets) != 0 {
		t.Fatalf("scratch lengths not reset")
	}
	for i := range 16 {
		if got.terms[:16][i].Postings != nil || got.terms[:16][i].Key.Canonical != nil {
			t.Fatalf("terms[%d] was not cleared", i)
		}
	}

	// Zero-alloc gate on warm get/put cycle.
	putPrimaryExactFoldScratch(got)
	if a := alloctest.PerRun(500, func() {
		s := getPrimaryExactFoldScratch()
		putPrimaryExactFoldScratch(s)
	}); a != 0 {
		t.Fatalf("fold scratch get/put allocs = %.2f, want 0", a)
	}

	// Oversized postings slab must be dropped individually without discarding the
	// other three reusable slabs.
	sc2 := getPrimaryExactFoldScratch()
	sc2.postings = make([]storeio.IndexTermLeafPosting, 0, primaryExactFoldPoolMaxPostings+1)
	putPrimaryExactFoldScratch(sc2)

	sc3 := getPrimaryExactFoldScratch()
	if sc3.postings != nil {
		t.Fatalf("oversized postings cap=%d was retained, want nil", cap(sc3.postings))
	}
	if cap(sc3.terms) != 256 || cap(sc3.keyArena) != 4096 || cap(sc3.keyOffsets) != 256 {
		t.Fatalf("unrelated slabs dropped when only postings exceeded cap: caps=(terms=%d arena=%d offsets=%d)",
			cap(sc3.terms), cap(sc3.keyArena), cap(sc3.keyOffsets))
	}
	putPrimaryExactFoldScratch(sc3)
}
