//go:build !race

package hnsw

import (
	"math/rand"
	"path/filepath"
	"runtime"
	"runtime/debug"
	"testing"

	"github.com/thesyncim/vibedb/internal/filterset"
)

func assertHNSWZeroAllocsExact(t *testing.T, name string, runs int, fn func()) {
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

func TestFilterSetZeroAllocBothBands(t *testing.T) {
	const (
		numDocs = 1024
		dim     = 64
		topK    = 10
	)
	rng := rand.New(rand.NewSource(8080))
	idx, err := New(Config{
		Dim:             dim,
		Metric:          MetricCosine,
		Quantization:    QuantSQ8,
		KeepFloat32:     false,
		M:               16,
		EfConstruction:  64,
		EfSearch:        48,
		InitialCapacity: numDocs,
	})
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < numDocs; i++ {
		if err := idx.Insert(uint64(i), makeFilterTestUnitVec(rng, dim)); err != nil {
			t.Fatal(err)
		}
	}
	idx.Delete(0)

	sealedPath := filepath.Join(t.TempDir(), "zeroalloc.vhnsw2")
	if err := SealV2(sealedPath, idx, WithSealGeneration(3)); err != nil {
		t.Fatal(err)
	}
	sealed, err := OpenSealedV2(sealedPath)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = sealed.Close() }()

	q := makeFilterTestUnitVec(rng, dim)
	sc := NewSearchScratch(dim, QuantSQ8, numDocs)
	dst := make([]SearchResult, 0, topK)
	ordDst := make([]OrdinalResult, 0, topK)

	emptyFS := filterset.New(numDocs)
	narrowFS := filterset.New(numDocs)
	for ord := uint32(1); ord < numDocs; ord += 16 {
		narrowFS.Set(ord)
	}
	broadFS := filterset.New(numDocs)
	for ord := uint32(1); ord < numDocs; ord += 2 {
		broadFS.Set(ord)
	}
	graphOpts := FilterSearchOptions{ExactScanThreshold: 100}

	// Warm up all paths.
	_, _ = idx.SearchFilterSetInto(q, topK, 48, narrowFS, sc, dst)
	_, _ = idx.SearchFilterSetWithOptionsInto(q, topK, 48, broadFS, nil, graphOpts, sc, dst)
	_, _ = idx.SearchFilterSetOrdinalsInto(q, topK, 48, narrowFS, sc, ordDst)
	_, _ = sealed.SearchFilterSetInto(q, topK, 48, narrowFS, sc, dst)
	_, _ = sealed.SearchFilterSetWithOptionsInto(q, topK, 48, broadFS, nil, graphOpts, sc, dst)
	_, _ = sealed.SearchFilterSetOrdinalsInto(q, topK, 48, narrowFS, sc, ordDst)

	assertHNSWZeroAllocsExact(t, "Index.EmptyFilterSet", 200, func() {
		res, err := idx.SearchFilterSetInto(q, topK, 48, emptyFS, sc, dst[:0])
		if err != nil || len(res) != 0 {
			panic("empty failed")
		}
	})
	assertHNSWZeroAllocsExact(t, "Index.ExactScanBand", 100, func() {
		res, err := idx.SearchFilterSetInto(q, topK, 48, narrowFS, sc, dst[:0])
		if err != nil || len(res) != topK {
			panic("exact band failed")
		}
	})
	assertHNSWZeroAllocsExact(t, "Index.HNSWGraphBand", 100, func() {
		res, err := idx.SearchFilterSetWithOptionsInto(q, topK, 48, broadFS, nil, graphOpts, sc, dst[:0])
		if err != nil || len(res) != topK {
			panic("graph band failed")
		}
	})
	assertHNSWZeroAllocsExact(t, "Index.OrdinalsExactBand", 100, func() {
		res, err := idx.SearchFilterSetOrdinalsInto(q, topK, 48, narrowFS, sc, ordDst[:0])
		if err != nil || len(res) != topK {
			panic("ord exact band failed")
		}
	})
	assertHNSWZeroAllocsExact(t, "SealedV2.EmptyFilterSet", 200, func() {
		res, err := sealed.SearchFilterSetInto(q, topK, 48, emptyFS, sc, dst[:0])
		if err != nil || len(res) != 0 {
			panic("sealed empty failed")
		}
	})
	assertHNSWZeroAllocsExact(t, "SealedV2.ExactScanBand", 100, func() {
		res, err := sealed.SearchFilterSetInto(q, topK, 48, narrowFS, sc, dst[:0])
		if err != nil || len(res) != topK {
			panic("sealed exact band failed")
		}
	})
	assertHNSWZeroAllocsExact(t, "SealedV2.HNSWGraphBand", 100, func() {
		res, err := sealed.SearchFilterSetWithOptionsInto(q, topK, 48, broadFS, nil, graphOpts, sc, dst[:0])
		if err != nil || len(res) != topK {
			panic("sealed graph band failed")
		}
	})
	assertHNSWZeroAllocsExact(t, "SealedV2.OrdinalsExactBand", 100, func() {
		res, err := sealed.SearchFilterSetOrdinalsInto(q, topK, 48, narrowFS, sc, ordDst[:0])
		if err != nil || len(res) != topK {
			panic("sealed ord exact band failed")
		}
	})
}
