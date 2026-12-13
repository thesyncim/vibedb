//go:build !race

package sparsevec

import (
	"math/rand"
	"path/filepath"
	"runtime"
	"runtime/debug"
	"testing"

	"github.com/thesyncim/vibedb/internal/filterset"
)

func assertSparseZeroAllocsExact(t *testing.T, name string, runs int, fn func()) {
	t.Helper()
	if allocs := testing.AllocsPerRun(runs, fn); allocs != 0 {
		t.Fatalf("%s allocated %v allocs/op, want 0", name, allocs)
	}
	prev := runtime.GOMAXPROCS(1)
	defer runtime.GOMAXPROCS(prev)
	prevGC := debug.SetGCPercent(-1)
	defer debug.SetGCPercent(prevGC)
	fn()
	var lastDelta uint64
	for range 3 {
		var before, after runtime.MemStats
		runtime.ReadMemStats(&before)
		for range runs {
			fn()
		}
		runtime.ReadMemStats(&after)
		lastDelta = after.Mallocs - before.Mallocs
		if lastDelta == 0 {
			return
		}
		runtime.Gosched()
	}
	t.Fatalf("%s caused %d total mallocs across %d runs, want 0", name, lastDelta, runs)
}

func TestSparseFilterSetZeroAlloc(t *testing.T) {
	const (
		numDocs = 10000
		dim     = uint32(1024)
		topK    = 10
	)
	rng := rand.New(rand.NewSource(6060))
	idx, err := NewIndex(Config{Dim: dim, Quantization: QuantU16, InitialCapacity: numDocs})
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < numDocs; i++ {
		if err := idx.Insert(uint64(i), makeFilterSparseVec(rng, dim, 12, false)); err != nil {
			t.Fatal(err)
		}
	}
	idx.Seal()

	sealedPath := filepath.Join(t.TempDir(), "zeroalloc.vspv2")
	if err := SealV2(sealedPath, idx, WithSealGeneration(2)); err != nil {
		t.Fatal(err)
	}
	sealed, err := OpenSealedV2(sealedPath)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = sealed.Close() }()

	q := makeFilterSparseVec(rng, dim, 16, false)
	fsWindowGap := filterset.New(numDocs)
	fsWindowGap.SetRange(0, 200)
	fsWindowGap.SetRange(9000, 9500)
	fsEmpty := filterset.New(numDocs)

	scMem := NewSearchScratch()
	scV2 := NewSearchScratch()

	// Warm up both scratches.
	if h, err := idx.SearchFilterSetInto(q, topK, fsWindowGap, scMem); err != nil || len(h) == 0 {
		t.Fatalf("warmup mem: len=%d err=%v", len(h), err)
	}
	if h, err := sealed.SearchFilterSetInto(q, topK, fsWindowGap, scV2); err != nil || len(h) == 0 {
		t.Fatalf("warmup v2: len=%d err=%v", len(h), err)
	}

	assertSparseZeroAllocsExact(t, "SparseIndex.SearchFilterSetInto_WindowGap", 100, func() {
		h, err := idx.SearchFilterSetInto(q, topK, fsWindowGap, scMem)
		if err != nil || len(h) == 0 {
			panic("mem filter search failed")
		}
	})
	assertSparseZeroAllocsExact(t, "SealedIndexV2.SearchFilterSetInto_WindowGap", 100, func() {
		h, err := sealed.SearchFilterSetInto(q, topK, fsWindowGap, scV2)
		if err != nil || len(h) == 0 {
			panic("v2 filter search failed")
		}
	})
	assertSparseZeroAllocsExact(t, "SealedIndexV2.SearchFilterSetInto_Empty", 200, func() {
		h, err := sealed.SearchFilterSetInto(q, topK, fsEmpty, scV2)
		if err != nil || len(h) != 0 {
			panic("v2 empty filter search failed")
		}
	})
}
