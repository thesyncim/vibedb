//go:build !race

package hybrid

import (
	"runtime"
	"runtime/debug"
	"testing"

	"github.com/thesyncim/vibedb/internal/colbert"
	"github.com/thesyncim/vibedb/internal/filterset"
)

func assertHybridZeroAllocsExact(t *testing.T, name string, runs int, fn func()) {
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

func TestHybridFilterSetExtraListsSealedV2ZeroAlloc(t *testing.T) {
	fix := buildPushdownFixture(t, 300)
	defer fix.cleanup()

	fs := filterset.New(uint32(fix.numDocs))
	for ord := uint32(0); ord < uint32(fix.numDocs); ord += 2 {
		fs.Set(ord)
	}
	extra := [][]Hit{
		{{DocID: 10, Score: 1.0}, {DocID: 20, Score: 0.8}, {DocID: 42, Score: 0.9}},
		{{DocID: 42, Score: 2.0}, {DocID: 60, Score: 0.5}},
	}
	extraWeights := []float32{1.5, 0.75}

	const nQueryTok = 4
	const colDim = 32

	q := &Query{
		Dense:         fix.targetDense,
		DenseEf:       48,
		Sparse:        fix.targetSparse,
		BM25Query:     &fix.layeredQuery,
		ColBERTTokens: fix.targetColBERT[:nQueryTok*colDim],
		ExtraLists:    extra,
		ExtraWeights:  extraWeights,
		FilterSet:     fs,
		DenseK:        32,
		SparseK:       32,
		BM25K:         32,
		RerankK:       32,
		TopK:          10,
		Fusion:        FusionRRF,
		DenseWeight:   1.0,
		SparseWeight:  1.0,
		BM25Weight:    1.0,
		ColBERTWeight: 0.5,
	}

	sc := NewSearchScratch()
	// Warm up both exact-scan band and graph band.
	if h, err := fix.sealedEngine.SearchInto(q, sc); err != nil || len(h) != 10 {
		t.Fatalf("warmup exact band: len=%d err=%v", len(h), err)
	}

	qGraph := *q
	qGraph.DenseExactScanThreshold = 10
	if h, err := fix.sealedEngine.SearchInto(&qGraph, sc); err != nil || len(h) != 10 {
		t.Fatalf("warmup graph band: len=%d err=%v", len(h), err)
	}

	assertHybridZeroAllocsExact(t, "SealedV2_4Signal_LayeredTIN_FilterSet_ExactBand_ExtraLists", 100, func() {
		h, err := fix.sealedEngine.SearchInto(q, sc)
		if err != nil || len(h) != 10 {
			panic("exact band failed")
		}
	})
	assertHybridZeroAllocsExact(t, "SealedV2_4Signal_LayeredTIN_FilterSet_GraphBand_ExtraLists", 100, func() {
		h, err := fix.sealedEngine.SearchInto(&qGraph, sc)
		if err != nil || len(h) != 10 {
			panic("graph band failed")
		}
	})

	// P2: Prove SealedColBERTAdapter.RerankInto 256-entry stack buffer executes at 0 allocs/op.
	adapter := fix.sealedEngine.ColBERT.(*SealedColBERTAdapter)
	cands := make([]uint64, 64)
	for i := range cands {
		cands[i] = uint64(i * 3)
	}
	colSc := colbert.NewSearchScratch()
	qToks := fix.targetColBERT[:nQueryTok*colDim]
	if h, err := adapter.RerankInto(qToks, cands, 10, colSc); err != nil || len(h) != 10 {
		t.Fatalf("warmup SealedColBERTAdapter.RerankInto: len=%d err=%v", len(h), err)
	}
	assertHybridZeroAllocsExact(t, "SealedColBERTAdapter.RerankInto_StackBuf", 100, func() {
		h, err := adapter.RerankInto(qToks, cands, 10, colSc)
		if err != nil || len(h) != 10 {
			panic("colbert adapter rerank failed")
		}
	})
}
