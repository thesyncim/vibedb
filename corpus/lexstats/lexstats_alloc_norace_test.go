//go:build !race

package lexstats

import (
	"fmt"
	"path/filepath"
	"runtime"
	"runtime/debug"
	"testing"

	"github.com/thesyncim/vibedb/corpus/delta"
)

func assertZeroAllocsExact(t *testing.T, name string, runs int, fn func()) {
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

func TestHotPathsZeroAlloc(t *testing.T) {
	dir := t.TempDir()
	densePath := filepath.Join(dir, "dense.vlxs")
	sparsePath := filepath.Join(dir, "sparse.vlxs")
	deltaPath := filepath.Join(dir, "d1.vdelta")

	// 1. Dense string+ID StatsFile (256 terms, 1000 docs).
	bDense, err := NewBuilder(BuilderConfig{
		BaseGen:         42,
		LiveDocCount:    1000,
		LiveTotalDocLen: 25000,
	})
	if err != nil {
		t.Fatalf("NewBuilder dense: %v", err)
	}
	for i := 0; i < 256; i++ {
		term := fmt.Sprintf("term_%04d", i)
		df := uint64(1 + (i % 100))
		if i == 5 {
			df = 1 // will be killed to 0 by delta overlay
		}
		if err := bDense.AddTerm(term, df); err != nil {
			t.Fatalf("AddTerm(%q): %v", term, err)
		}
	}
	if _, err := bDense.WriteFile(densePath); err != nil {
		t.Fatalf("WriteFile dense: %v", err)
	}
	sfDense, err := Open(densePath, WithExpectedBaseGen(42))
	if err != nil {
		t.Fatalf("Open dense: %v", err)
	}
	defer func() { _ = sfDense.Close() }()

	// 2. Sparse numeric-only StatsFile.
	bSparse, err := NewBuilder(BuilderConfig{
		BaseGen:         42,
		LiveDocCount:    1000,
		LiveTotalDocLen: 25000,
	})
	if err != nil {
		t.Fatalf("NewBuilder sparse: %v", err)
	}
	for i := uint32(0); i < 128; i++ {
		if err := bSparse.AddTermID(i*17+100, uint64(1+i)); err != nil {
			t.Fatalf("AddTermID: %v", err)
		}
	}
	if _, err := bSparse.WriteFile(sparsePath); err != nil {
		t.Fatalf("WriteFile sparse: %v", err)
	}
	sfSparse, err := Open(sparsePath)
	if err != nil {
		t.Fatalf("Open sparse: %v", err)
	}
	defer func() { _ = sfSparse.Close() }()

	// 3. DeltaStack + StatsOverlay over sfDense.
	db, err := delta.NewBuilder(42, 1, delta.BuilderConfig{MinOrdinal: 10000})
	if err != nil {
		t.Fatalf("delta.NewBuilder: %v", err)
	}
	_ = db.ShadowBaseOrdinal(10)
	_ = db.RecordShadowedTermDF("term_0005", 1) // kills term_0005 -> DF 0
	_ = db.RecordShadowedTermDF("term_0010", 1) // modifies term_0010
	_ = db.AddDoc(delta.DeltaDocInput{
		ExternalID: 90001,
		TokenCount: 40,
		Terms: []delta.TermFreq{
			{Term: "term_0010", TF: 3},
			{Term: "term_0020", TF: 2},
			{Term: "z_fresh_term", TF: 4},
		},
	})
	if _, err := db.WriteFile(deltaPath); err != nil {
		t.Fatalf("delta.WriteFile: %v", err)
	}
	stack, err := delta.OpenStack([]string{deltaPath})
	if err != nil {
		t.Fatalf("delta.OpenStack: %v", err)
	}
	defer func() { _ = stack.Close() }()

	docLens := make([]uint32, 1000)
	for i := range docLens {
		docLens[i] = 25
	}
	ov, err := NewOverlay(sfDense, stack, OverlayOptions{DocLens: docLens})
	if err != nil {
		t.Fatalf("NewOverlay: %v", err)
	}
	defer func() { _ = ov.Close() }()

	freshID, ok := ov.LookupTermID("z_fresh_term")
	if !ok {
		t.Fatal("z_fresh_term missing from overlay")
	}

	tfs := []uint32{1, 2, 3, 5, 8, 13, 21, 34}
	dls := []uint32{10, 15, 20, 25, 30, 35, 40, 50}
	scoreDst := make([]float64, 8)

	var (
		sinkU64 uint64
		sinkF64 float64
		sinkU32 uint32
	)

	// Pure scoring functions.
	assertZeroAllocsExact(t, "IDF", 1000, func() {
		sinkF64 += IDF(42, 1000)
	})
	assertZeroAllocsExact(t, "RSJIDF", 1000, func() {
		sinkF64 += RSJIDF(42, 1000)
	})
	assertZeroAllocsExact(t, "BM25", 1000, func() {
		sinkF64 += BM25(3, 25, 2.5, 25.0, DefaultBM25K1, DefaultBM25B)
	})
	assertZeroAllocsExact(t, "BM25Plus", 1000, func() {
		sinkF64 += BM25Plus(3, 25, 2.5, 25.0, DefaultBM25K1, DefaultBM25B, DefaultBM25PlusDelta)
	})
	assertZeroAllocsExact(t, "BM25Batch", 1000, func() {
		out := BM25Batch(tfs, dls, 2.5, 25.0, DefaultBM25K1, DefaultBM25B, scoreDst)
		sinkF64 += out[0]
	})

	// Dense mmap-backed StatsFile hot paths.
	assertZeroAllocsExact(t, "StatsFile.LiveDocCount", 1000, func() {
		sinkU64 += sfDense.LiveDocCount()
	})
	assertZeroAllocsExact(t, "StatsFile.LiveTotalDocLen", 1000, func() {
		sinkU64 += sfDense.LiveTotalDocLen()
	})
	assertZeroAllocsExact(t, "StatsFile.AvgDocLen", 1000, func() {
		sinkF64 += sfDense.AvgDocLen()
	})
	assertZeroAllocsExact(t, "StatsFile.VocabSize", 1000, func() {
		sinkU64 += sfDense.VocabSize()
	})
	assertZeroAllocsExact(t, "StatsFile.Dense.DF_Hit", 1000, func() {
		df := sfDense.DF(42)
		if df == 0 {
			panic("DF miss")
		}
		sinkU64 += df
	})
	assertZeroAllocsExact(t, "StatsFile.Dense.DF_Miss", 1000, func() {
		if sfDense.DF(9999) != 0 {
			panic("DF unexpected hit")
		}
	})
	assertZeroAllocsExact(t, "StatsFile.Dense.IDF", 1000, func() {
		sinkF64 += sfDense.IDF(42)
	})
	assertZeroAllocsExact(t, "StatsFile.Dense.BM25Score", 1000, func() {
		sinkF64 += sfDense.BM25Score(3, 25, 42, DefaultBM25K1, DefaultBM25B)
	})
	assertZeroAllocsExact(t, "StatsFile.Dense.BM25PlusScore", 1000, func() {
		sinkF64 += sfDense.BM25PlusScore(3, 25, 42, DefaultBM25K1, DefaultBM25B, DefaultBM25PlusDelta)
	})
	assertZeroAllocsExact(t, "StatsFile.Dense.BM25ScoreBatch", 1000, func() {
		out := sfDense.BM25ScoreBatch(tfs, dls, 42, DefaultBM25K1, DefaultBM25B, scoreDst)
		sinkF64 += out[0]
	})
	assertZeroAllocsExact(t, "StatsFile.Dense.LookupTermID", 1000, func() {
		id, found := sfDense.LookupTermID("term_0042")
		if !found || id != 42 {
			panic("LookupTermID mismatch")
		}
		sinkU32 += id
	})
	assertZeroAllocsExact(t, "StatsFile.Dense.DFByTerm", 1000, func() {
		sinkU64 += sfDense.DFByTerm("term_0042")
	})
	assertZeroAllocsExact(t, "StatsFile.Dense.IDFByTerm", 1000, func() {
		sinkF64 += sfDense.IDFByTerm("term_0042")
	})
	assertZeroAllocsExact(t, "StatsFile.Dense.BM25ScoreByTerm", 1000, func() {
		sinkF64 += sfDense.BM25ScoreByTerm(3, 25, "term_0042", DefaultBM25K1, DefaultBM25B)
	})
	assertZeroAllocsExact(t, "StatsFile.Dense.BM25ScoreBatchByTerm", 1000, func() {
		out := sfDense.BM25ScoreBatchByTerm(tfs, dls, "term_0042", DefaultBM25K1, DefaultBM25B, scoreDst)
		sinkF64 += out[0]
	})
	assertZeroAllocsExact(t, "StatsFile.Dense.TermStatAt", 1000, func() {
		id, df, found := sfDense.TermStatAt(42)
		if !found {
			panic("TermStatAt miss")
		}
		sinkU64 += uint64(id) + df
	})
	assertZeroAllocsExact(t, "StatsFile.Dense.TermAt", 1000, func() {
		tb, id, df, found := sfDense.TermAt(42)
		if !found || len(tb) == 0 {
			panic("TermAt miss")
		}
		sinkU64 += uint64(id) + df + uint64(tb[0])
	})
	assertZeroAllocsExact(t, "StatsFile.Dense.ForEachTermStat", 200, func() {
		var s uint64
		sfDense.ForEachTermStat(func(id uint32, df uint64) bool {
			s += uint64(id) + df
			return true
		})
		sinkU64 += s
	})
	assertZeroAllocsExact(t, "StatsFile.Dense.ForEachTerm", 200, func() {
		var s uint64
		sfDense.ForEachTerm(func(tb []byte, id uint32, df uint64) bool {
			s += uint64(id) + df + uint64(tb[0])
			return true
		})
		sinkU64 += s
	})
	assertZeroAllocsExact(t, "StatsFile.WithFaultGuard", 1000, func() {
		if err := sfDense.WithFaultGuard(func() error {
			sinkF64 += sfDense.BM25Score(3, 25, 42, DefaultBM25K1, DefaultBM25B)
			return nil
		}); err != nil {
			panic(err)
		}
	})

	// Sparse StatsFile hot paths.
	assertZeroAllocsExact(t, "StatsFile.Sparse.DF_Hit", 1000, func() {
		df := sfSparse.DF(100 + 50*17)
		if df != 51 {
			panic("sparse DF mismatch")
		}
		sinkU64 += df
	})
	assertZeroAllocsExact(t, "StatsFile.Sparse.DF_Miss", 1000, func() {
		if sfSparse.DF(101) != 0 {
			panic("sparse DF unexpected hit")
		}
	})
	assertZeroAllocsExact(t, "StatsFile.Sparse.BM25Score", 1000, func() {
		sinkF64 += sfSparse.BM25Score(2, 30, 100+50*17, DefaultBM25K1, DefaultBM25B)
	})

	// StatsOverlay hot paths (override hit, dead-term override, base fallthrough, fresh delta term).
	assertZeroAllocsExact(t, "StatsOverlay.LiveDocCount", 1000, func() {
		sinkU64 += ov.LiveDocCount()
	})
	assertZeroAllocsExact(t, "StatsOverlay.AvgDocLen", 1000, func() {
		sinkF64 += ov.AvgDocLen()
	})
	assertZeroAllocsExact(t, "StatsOverlay.DF_OverrideHit", 1000, func() {
		sinkU64 += ov.DF(20)
	})
	assertZeroAllocsExact(t, "StatsOverlay.DF_DeadTerm", 1000, func() {
		if ov.DF(5) != 0 {
			panic("dead term DF expected 0")
		}
	})
	assertZeroAllocsExact(t, "StatsOverlay.DF_FreshDeltaTerm", 1000, func() {
		if ov.DF(freshID) != 1 {
			panic("fresh delta term DF mismatch")
		}
	})
	assertZeroAllocsExact(t, "StatsOverlay.DF_BaseFallthrough", 1000, func() {
		sinkU64 += ov.DF(100)
	})
	assertZeroAllocsExact(t, "StatsOverlay.IDF", 1000, func() {
		sinkF64 += ov.IDF(20)
	})
	assertZeroAllocsExact(t, "StatsOverlay.BM25Score", 1000, func() {
		sinkF64 += ov.BM25Score(3, 25, 20, DefaultBM25K1, DefaultBM25B)
	})
	assertZeroAllocsExact(t, "StatsOverlay.BM25ScoreBatch", 1000, func() {
		out := ov.BM25ScoreBatch(tfs, dls, 20, DefaultBM25K1, DefaultBM25B, scoreDst)
		sinkF64 += out[0]
	})
	assertZeroAllocsExact(t, "StatsOverlay.LookupTermID", 1000, func() {
		id, found := ov.LookupTermID("z_fresh_term")
		if !found || id != freshID {
			panic("overlay LookupTermID mismatch")
		}
		sinkU32 += id
	})
	assertZeroAllocsExact(t, "StatsOverlay.DFByTerm_BaseFallthrough", 1000, func() {
		sinkU64 += ov.DFByTerm("term_0100")
	})
	assertZeroAllocsExact(t, "StatsOverlay.BM25ScoreByTerm", 1000, func() {
		sinkF64 += ov.BM25ScoreByTerm(3, 25, "z_fresh_term", DefaultBM25K1, DefaultBM25B)
	})
	assertZeroAllocsExact(t, "StatsOverlay.CheckOpen", 1000, func() {
		if err := ov.CheckOpen(); err != nil {
			panic(err)
		}
	})
	assertZeroAllocsExact(t, "StatsOverlay.DFChecked_BaseFallthrough", 1000, func() {
		df, err := ov.DFChecked(100)
		if err != nil {
			panic(err)
		}
		sinkU64 += df
	})
	assertZeroAllocsExact(t, "StatsOverlay.DFByTermChecked_OverrideHit", 1000, func() {
		df, err := ov.DFByTermChecked("z_fresh_term")
		if err != nil || df != 1 {
			panic("DFByTermChecked mismatch")
		}
		sinkU64 += df
	})
	assertZeroAllocsExact(t, "StatsOverlay.WithFaultGuard", 1000, func() {
		if err := ov.WithFaultGuard(func() error {
			sinkF64 += ov.BM25Score(3, 25, 100, DefaultBM25K1, DefaultBM25B)
			return nil
		}); err != nil {
			panic(err)
		}
	})

	_ = sinkU64
	_ = sinkF64
	_ = sinkU32
}
