package corpus_test

import (
	"context"
	"errors"
	"math"
	"math/rand"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/corpus"
	"github.com/thesyncim/vibegraph/graph"
)

func TestDateConversionAndDayBoundaries(t *testing.T) {
	y, m, d := corpus.DateFromDays(-30000)
	if y != 1887 || m != 11 || d != 12 {
		t.Fatalf("DateFromDays(-30000) = (%d,%d,%d), want (1887,11,12)", y, m, d)
	}
	day1887, err := corpus.DaysFromDate(1887, 11, 12)
	if err != nil || day1887 != -30000 {
		t.Fatalf("DaysFromDate(1887,11,12) = (%d, %v), want (-30000, nil)", day1887, err)
	}
	if _, err := corpus.DaysFromDate(2025, 2, 30); !errors.Is(err, corpus.ErrInvalidDate) {
		t.Fatalf("invalid calendar date err = %v, want ErrInvalidDate", err)
	}

	// Open-ended conversion via DateRangeFromDays never confuses UnknownDay with finite days.
	rOpen, err := corpus.DateRangeFromDays(graph.UnknownDay, day1887)
	if err != nil {
		t.Fatalf("DateRangeFromDays(Unknown, -30000): %v", err)
	}
	if rOpen.Lower != corpus.NegInfDay || rOpen.Upper != -30000 {
		t.Fatalf("rOpen = %+v, want [NegInf, -30000)", rOpen)
	}
	if _, ok := rOpen.LowerDay(); ok {
		t.Fatal("NegInf lower bound must not convert to a finite graph.Day")
	}
	if u, ok := rOpen.UpperDay(); !ok || u != day1887 {
		t.Fatalf("rOpen.UpperDay = (%d, %v), want (%d, true)", u, ok, day1887)
	}

	rTail, err := corpus.DateRangeFromDays(day1887, graph.UnknownDay)
	if err != nil {
		t.Fatalf("DateRangeFromDays(-30000, Unknown): %v", err)
	}
	if rTail.Upper != corpus.PosInfDay {
		t.Fatalf("rTail.Upper = %d, want PosInfDay", rTail.Upper)
	}
	if _, ok := rTail.UpperDay(); ok {
		t.Fatal("PosInf upper bound must not convert to a finite graph.Day")
	}

	// Non-finite sentinel math.MaxInt32 is rejected by DateRangeFromDays.
	if _, err := corpus.DateRangeFromDays(graph.Day(math.MaxInt32), graph.UnknownDay); !errors.Is(err, corpus.ErrInvalidDateRange) {
		t.Fatalf("non-finite lower err = %v, want ErrInvalidDateRange", err)
	}
	if _, err := corpus.DateRangeFromDays(10, 5); !errors.Is(err, corpus.ErrInvalidDateRange) {
		t.Fatalf("inverted range err = %v, want ErrInvalidDateRange", err)
	}
}

func TestPublicFacadeEndToEndHybridAndAtomicSwap(t *testing.T) {
	rng := rand.New(rand.NewSource(2026))
	const (
		numDocs    = 96
		denseDim   = 64
		colbertDim = 32
		nDocTok    = 12
		nQueryTok  = 6
		sparseDim  = uint32(8192)
		targetGen1 = uint64(42)
		targetGen2 = uint64(77)
	)

	targetDense := testUnitVec(rng, denseDim)
	targetSparse := testSparseVec(rng, sparseDim, 20)
	targetColBERT := testUnitTokens(rng, nDocTok, colbertDim)

	day2020, err := corpus.DaysFromDate(2020, 6, 15)
	if err != nil {
		t.Fatal(err)
	}
	day2022, err := corpus.DaysFromDate(2022, 1, 1)
	if err != nil {
		t.Fatal(err)
	}
	day2025, err := corpus.DaysFromDate(2025, 3, 10)
	if err != nil {
		t.Fatal(err)
	}
	targetRange, err := corpus.DateRangeFromDays(day2020, day2025)
	if err != nil {
		t.Fatal(err)
	}
	otherRange, err := corpus.DateRangeFromDays(day2025, graph.UnknownDay)
	if err != nil {
		t.Fatal(err)
	}

	var gen1GraphClosed atomic.Int32
	var gen1HookClosed atomic.Int32

	buildGeneration := func(gen uint64, plantedID uint64, plantedText string, graphCloseCount, hookCloseCount *atomic.Int32) *corpus.Snapshot {
		t.Helper()
		gb := graph.NewMemoryBuilder(gen)
		n0, err := gb.AddNode(graph.NodeMeta{
			KeyHash: 0x1000 + plantedID,
			Kind:    1,
			FromDay: -30000,
			ToDay:   graph.UnknownDay,
		})
		if err != nil {
			t.Fatal(err)
		}
		n1, err := gb.AddNode(graph.NodeMeta{
			KeyHash: 0x2000 + plantedID,
			Kind:    2,
			FromDay: day2020,
			ToDay:   graph.UnknownDay,
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := gb.AddEdge(n0, graph.Edge{
			Target:     n1,
			Span:       graph.InvalidSpanID,
			FromDay:    -30000,
			Type:       3,
			Confidence: 255,
		}); err != nil {
			t.Fatal(err)
		}
		if graphCloseCount != nil {
			if err := gb.SetOnClose(func() error {
				graphCloseCount.Add(1)
				return nil
			}); err != nil {
				t.Fatal(err)
			}
		}
		gr, err := gb.Build()
		if err != nil {
			t.Fatal(err)
		}

		b, err := corpus.NewBuilder(corpus.BuildOptions{
			Generation: gen,
			Dense: &corpus.DenseOptions{
				Dim:             denseDim,
				Metric:          corpus.MetricCosine,
				Quantization:    corpus.DenseQuantSQ8,
				M:               16,
				EfConstruction:  64,
				EfSearch:        48,
				InitialCapacity: numDocs,
			},
			Sparse: &corpus.SparseOptions{
				Dim:             sparseDim,
				Quantization:    corpus.SparseQuantU16,
				InitialCapacity: numDocs,
			},
			ColBERT: &corpus.ColBERTOptions{
				Dim:           colbertDim,
				Quantization:  corpus.ColBERTQuantBinary,
				InitialDocs:   numDocs,
				InitialTokens: numDocs * nDocTok,
			},
			Text:  &corpus.TextOptions{},
			Range: &corpus.RangeOptions{InitialCapacity: numDocs},
			Graph: gr,
		})
		if err != nil {
			t.Fatalf("NewBuilder gen %d: %v", gen, err)
		}
		if hookCloseCount != nil {
			if err := b.OnRelease(func() error {
				hookCloseCount.Add(1)
				return nil
			}); err != nil {
				t.Fatal(err)
			}
		}

		for i := 0; i < numDocs; i++ {
			id := uint64(i + 1)
			doc := corpus.Document{
				ID:            id,
				Text:          "telemetry metrics pipeline scheduler buffer pool throughput",
				Dense:         testUnitVec(rng, denseDim),
				Sparse:        testSparseVec(rng, sparseDim, 20),
				ColBERTTokens: testUnitTokens(rng, nDocTok, colbertDim),
				HasDateRange:  true,
				DateRange:     otherRange,
			}
			if id == plantedID {
				doc.Text = plantedText
				doc.Dense = targetDense
				doc.Sparse = targetSparse
				doc.ColBERTTokens = targetColBERT
				doc.DateRange = targetRange
			}
			if err := b.Add(doc); err != nil {
				t.Fatalf("Add doc %d: %v", id, err)
			}
		}

		// Duplicate document IDs must be rejected with ErrDuplicateDocument.
		if err := b.Add(corpus.Document{ID: 1, Text: "duplicate"}); !errors.Is(err, corpus.ErrDuplicateDocument) {
			t.Fatalf("duplicate Add err = %v, want ErrDuplicateDocument", err)
		}

		// Malformed documents must fail with ErrInvalidDocument and leave no partial writes.
		badCases := []corpus.Document{
			{ID: 9991, Dense: targetDense, ColBERTTokens: []float32{1, 2, 3}},
			{ID: 9992, Sparse: corpus.SparseVector{Dim: sparseDim, Values: []float32{1.0}}},
			{ID: 9993, HasDateRange: true, DateRange: corpus.DateRange{Lower: 100, Upper: 50}},
		}
		for _, bad := range badCases {
			if err := b.Add(bad); !errors.Is(err, corpus.ErrInvalidDocument) {
				t.Fatalf("malformed doc %d err = %v, want ErrInvalidDocument", bad.ID, err)
			}
		}

		snap, err := b.Build()
		if err != nil {
			t.Fatalf("Build gen %d: %v", gen, err)
		}
		if err := b.Add(corpus.Document{ID: 10000}); !errors.Is(err, corpus.ErrBuilderSealed) {
			t.Fatalf("Add after Build err = %v, want ErrBuilderSealed", err)
		}
		return snap
	}

	snap1 := buildGeneration(
		1,
		targetGen1,
		"photonic crystal resonator waveguide optical cavity dispersion",
		&gen1GraphClosed,
		&gen1HookClosed,
	)

	// Verify Stats on gen 1.
	st := snap1.Stats()
	if st.Generation != 1 || !st.HasDense || st.DenseDocs != numDocs ||
		!st.HasSparse || st.SparseDocs != numDocs ||
		!st.HasText || st.TextDocs != numDocs ||
		!st.HasColBERT || st.ColBERTDocs != numDocs ||
		!st.HasRange || st.RangeDocs != numDocs ||
		!st.HasGraph || st.GraphNodes != 2 || st.GraphEdges != 1 {
		t.Fatalf("unexpected gen 1 Stats: %+v", st)
	}

	// Verify disk persistence round-trip (SaveDir -> OpenDir) preserves all 4 signals + range.
	saveDir := filepath.Join(t.TempDir(), "gen1")
	if err := snap1.SaveDir(saveDir); err != nil {
		t.Fatalf("SaveDir: %v", err)
	}

	// Re-saving into an existing corpus directory must fail closed with ErrDirNotEmpty.
	if err := snap1.SaveDir(saveDir); !errors.Is(err, corpus.ErrDirNotEmpty) {
		t.Fatalf("re-SaveDir err = %v, want ErrDirNotEmpty", err)
	}

	reopened, err := corpus.OpenDir(saveDir, corpus.OpenOptions{})
	if err != nil {
		t.Fatalf("OpenDir: %v", err)
	}
	defer reopened.Close()

	reopenedTextQ, err := reopened.ParseTextQuery("photonic resonator optical")
	if err != nil {
		t.Fatalf("ParseTextQuery on reopened: %v", err)
	}
	reopenedHits, err := reopened.Search(&corpus.Query{
		Dense:         targetDense,
		DenseEf:       48,
		Sparse:        targetSparse,
		ParsedText:    &reopenedTextQ,
		ColBERTTokens: targetColBERT[:nQueryTok*colbertDim],
		DenseK:        24,
		SparseK:       24,
		TextK:         24,
		RerankK:       24,
		TopK:          5,
	})
	if err != nil || len(reopenedHits) != 5 || reopenedHits[0].DocID != targetGen1 {
		t.Fatalf("reopened 4-signal search = %+v (err=%v), want top hit %d", reopenedHits, err, targetGen1)
	}
	if pts := reopened.LookupDatePointInto(day2022, nil); len(pts) != 1 || pts[0] != targetGen1 {
		t.Fatalf("reopened LookupDatePointInto(2022) = %v, want [%d]", pts, targetGen1)
	}
	if pts := reopened.LookupDatePointInto(graph.UnknownDay, nil); len(pts) != 0 {
		t.Fatalf("LookupDatePointInto(UnknownDay) = %v, want []", pts)
	}

	// Publish gen 1 into Engine, pin a gen-1 reader, then atomically swap to gen 2.
	eng, err := corpus.NewEngine(snap1, corpus.EngineOptions{
		EnableGenerationLeases: true,
		MaxGenerationLeases:    32,
	})
	if err != nil {
		t.Fatalf("NewEngine: %v", err)
	}

	gen1Reader, err := eng.Acquire()
	if err != nil {
		t.Fatalf("Acquire gen 1: %v", err)
	}

	var gen2GraphClosed atomic.Int32
	snap2 := buildGeneration(
		2,
		targetGen2,
		"photonic crystal resonator waveguide optical cavity dispersion",
		&gen2GraphClosed,
		nil,
	)
	if err := eng.Publish(snap2); err != nil {
		t.Fatalf("Publish gen 2: %v", err)
	}

	if gen1GraphClosed.Load() != 0 || gen1HookClosed.Load() != 0 {
		t.Fatal("gen 1 resources closed while gen1Reader is pinned")
	}

	sc := corpus.NewSearchScratch()
	qGen1 := &corpus.Query{
		Dense:         targetDense,
		DenseEf:       48,
		Sparse:        targetSparse,
		Text:          "photonic resonator optical",
		ColBERTTokens: targetColBERT[:nQueryTok*colbertDim],
		DenseK:        24,
		SparseK:       24,
		TextK:         24,
		RerankK:       24,
		TopK:          5,
		Weights: corpus.ScoringWeights{
			Dense:   1.0,
			Sparse:  1.0,
			Text:    1.0,
			ColBERT: 0.5,
		},
	}
	hits1, err := gen1Reader.SearchInto(qGen1, sc)
	if err != nil || len(hits1) != 5 || hits1[0].DocID != targetGen1 {
		t.Fatalf("pinned gen-1 search = %+v (err=%v), want top hit %d", hits1, err, targetGen1)
	}
	// Graph() returns a read-only graph.Analyzer (no Close method) that runs
	// the graph algorithms without type assertions.
	var gv graph.Analyzer = gen1Reader.Graph()
	if id, ok := gv.LookupByHash(0x1000 + targetGen1); !ok || id != 0 {
		t.Fatalf("gen-1 graph LookupByHash = (%d, %v), want (0, true)", id, ok)
	}
	var sps graph.ShortestPathScratch
	if path, cost, ok := gv.ShortestPathInto(0, 1, graph.DirOut, graph.EdgeFilter{}, nil, &sps, nil); !ok || cost != 1 || !slices.Equal(path, []graph.NodeID{0, 1}) {
		t.Fatalf("gen-1 graph ShortestPathInto(0->1) = (%v, %d, %v), want ([0 1], 1, true)", path, cost, ok)
	}
	var cs graph.ComponentScratch
	if members, offsets := gv.WeaklyConnectedComponentsInto(graph.EdgeFilter{}, &cs, nil, nil); !slices.Equal(members, []graph.NodeID{0, 1}) || !slices.Equal(offsets, []uint32{0, 2}) {
		t.Fatalf("gen-1 graph WeaklyConnectedComponentsInto = (%v, %v), want ([0 1], [0 2])", members, offsets)
	}

	// Verify explicit empty non-nil TextHits suppresses fallback to Query.Text.
	emptyTextHits, err := gen1Reader.Search(&corpus.Query{
		TextHits: []corpus.SearchResult{},
		Text:     "photonic resonator optical",
		TopK:     5,
	})
	if err != nil || len(emptyTextHits) != 0 {
		t.Fatalf("explicit empty TextHits = (%v, %v), want ([], nil)", emptyTextHits, err)
	}

	// Verify query validation errors use public corpus sentinels.
	if _, err := gen1Reader.SearchInto(nil, sc); !errors.Is(err, corpus.ErrInvalidQuery) {
		t.Fatalf("nil Query err = %v, want ErrInvalidQuery", err)
	}
	if _, err := gen1Reader.SearchInto(&corpus.Query{TopK: 0}, sc); !errors.Is(err, corpus.ErrInvalidTopK) {
		t.Fatalf("TopK=0 err = %v, want ErrInvalidTopK", err)
	}
	if _, err := gen1Reader.SearchInto(&corpus.Query{TopK: 1, Fusion: corpus.FusionMode(99)}, sc); !errors.Is(err, corpus.ErrInvalidQuery) {
		t.Fatalf("invalid Fusion err = %v, want ErrInvalidQuery", err)
	}
	if _, err := gen1Reader.SearchInto(&corpus.Query{TopK: 1, ScoreNorm: corpus.ScoreNorm(99)}, sc); !errors.Is(err, corpus.ErrInvalidQuery) {
		t.Fatalf("invalid ScoreNorm err = %v, want ErrInvalidQuery", err)
	}

	// Verify direct per-signal request struct queries on gen 1.
	denseHits, err := gen1Reader.SearchDenseInto(&corpus.DenseQuery{
		Vector: targetDense, TopK: 3, Ef: 48,
	}, sc)
	if err != nil || len(denseHits) == 0 || denseHits[0].DocID != targetGen1 {
		t.Fatalf("SearchDenseInto = %+v (err=%v), want top %d", denseHits, err, targetGen1)
	}
	sparseHits, err := gen1Reader.SearchSparseInto(&corpus.SparseQuery{
		Vector: targetSparse, TopK: 3,
	}, sc)
	if err != nil || len(sparseHits) == 0 || sparseHits[0].DocID != targetGen1 {
		t.Fatalf("SearchSparseInto = %+v (err=%v), want top %d", sparseHits, err, targetGen1)
	}
	textQ1 := gen1Reader.ParseNaturalTextQuery("telemetry metrics")
	// Selective 5% filter (5 matching docs out of 96) must return full TopK=5 without under-filling.
	selectiveHits, err := gen1Reader.SearchTextInto(&corpus.TextSearchQuery{
		Query:  textQ1,
		TopK:   5,
		Filter: func(docID uint64) bool { return docID != targetGen1 && docID%19 == 0 },
	}, sc)
	if err != nil || len(selectiveHits) != 5 {
		t.Fatalf("selective SearchTextInto len=%d err=%v, want 5", len(selectiveHits), err)
	}
	colHits, err := gen1Reader.RerankColBERTInto(&corpus.ColBERTQuery{
		QueryTokens:     targetColBERT[:nQueryTok*colbertDim],
		CandidateDocIDs: []uint64{1, 2, targetGen1, 50},
		TopK:            2,
	}, sc)
	if err != nil || len(colHits) != 2 || colHits[0].DocID != targetGen1 {
		t.Fatalf("RerankColBERTInto = %+v (err=%v), want top %d", colHits, err, targetGen1)
	}

	// Concurrent reuse of a single TextQuery across 8 goroutines against gen 1 (-race).
	var reuseWG sync.WaitGroup
	reuseWG.Add(8)
	for range 8 {
		go func() {
			defer reuseWG.Done()
			localSC := corpus.NewSearchScratch()
			for range 20 {
				h, err := gen1Reader.SearchTextInto(&corpus.TextSearchQuery{
					Query: textQ1, TopK: 5,
				}, localSC)
				if err != nil || len(h) != 5 {
					t.Errorf("concurrent TextQuery reuse: len=%d err=%v", len(h), err)
					return
				}
			}
		}()
	}
	reuseWG.Wait()

	// New reader acquires gen 2 and sees gen 2's target document & graph immediately.
	gen2Reader, err := eng.Acquire()
	if err != nil {
		t.Fatalf("Acquire gen 2: %v", err)
	}
	if gen2Reader.Generation() != 2 {
		t.Fatalf("gen2Reader gen = %d, want 2", gen2Reader.Generation())
	}

	// Passing gen-1's TextQuery to gen-2 MUST fail with ErrTextQueryMismatch.
	if _, err := gen2Reader.SearchInto(&corpus.Query{ParsedText: &textQ1, TopK: 5}, sc); !errors.Is(err, corpus.ErrTextQueryMismatch) {
		t.Fatalf("cross-snapshot SearchInto TextQuery err = %v, want ErrTextQueryMismatch", err)
	}
	if _, err := gen2Reader.SearchTextInto(&corpus.TextSearchQuery{Query: textQ1, TopK: 5}, sc); !errors.Is(err, corpus.ErrTextQueryMismatch) {
		t.Fatalf("cross-snapshot SearchTextInto TextQuery err = %v, want ErrTextQueryMismatch", err)
	}

	hits2, err := gen2Reader.Search(qGen1)
	if err != nil || len(hits2) != 5 || hits2[0].DocID != targetGen2 {
		t.Fatalf("gen-2 search = %+v (err=%v), want top hit %d", hits2, err, targetGen2)
	}
	if id, ok := gen2Reader.Graph().LookupByHash(0x1000 + targetGen2); !ok || id != 0 {
		t.Fatalf("gen-2 graph LookupByHash = (%d, %v), want (0, true)", id, ok)
	}

	// Unpinning gen 1 releases gen 1's graph and hooks exactly once.
	gen1Reader.Release()
	<-snap1.Done()
	if gen1GraphClosed.Load() != 1 || gen1HookClosed.Load() != 1 {
		t.Fatalf("gen 1 close counts = (graph=%d hook=%d), want (1, 1)",
			gen1GraphClosed.Load(), gen1HookClosed.Load())
	}
	if gen2GraphClosed.Load() != 0 {
		t.Fatal("gen 2 graph closed prematurely")
	}

	if err := eng.Close(); err != nil {
		t.Fatalf("Engine.Close: %v", err)
	}
	gen2Reader.Release()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := eng.WaitDrained(ctx); err != nil {
		t.Fatalf("WaitDrained: %v", err)
	}
	if gen2GraphClosed.Load() != 1 {
		t.Fatalf("gen 2 graph close count = %d, want 1", gen2GraphClosed.Load())
	}
}

func TestBuilderDiscardAndSetGraphLifecycle(t *testing.T) {
	var g1Closed, g2Closed, hookClosed atomic.Int32
	gb1 := graph.NewMemoryBuilder(3)
	_ = gb1.SetOnClose(func() error { g1Closed.Add(1); return nil })
	g1, _ := gb1.Build()

	gb2 := graph.NewMemoryBuilder(3)
	_ = gb2.SetOnClose(func() error { g2Closed.Add(1); return nil })
	g2, _ := gb2.Build()

	b, err := corpus.NewBuilder(corpus.BuildOptions{
		Generation: 3,
		Text:       &corpus.TextOptions{},
		Graph:      g1,
		OnRelease:  []func() error{func() error { hookClosed.Add(1); return nil }},
	})
	if err != nil {
		t.Fatal(err)
	}

	// Replacing graph via SetGraph must close previous graph.
	if err := b.SetGraph(g2); err != nil {
		t.Fatalf("SetGraph(g2): %v", err)
	}
	if g1Closed.Load() != 1 || g2Closed.Load() != 0 {
		t.Fatalf("after SetGraph: g1=%d g2=%d, want 1/0", g1Closed.Load(), g2Closed.Load())
	}

	// Discarding builder releases owned g2 and runs hooks once, then seals builder.
	if err := b.Discard(); err != nil {
		t.Fatalf("Discard: %v", err)
	}
	if err := b.Discard(); err != nil {
		t.Fatalf("second Discard: %v", err)
	}
	if g2Closed.Load() != 1 || hookClosed.Load() != 1 {
		t.Fatalf("after Discard: g2=%d hook=%d, want 1/1", g2Closed.Load(), hookClosed.Load())
	}
	if _, err := b.Build(); !errors.Is(err, corpus.ErrBuilderSealed) {
		t.Fatalf("Build after Discard err = %v, want ErrBuilderSealed", err)
	}
}

func TestPersistenceCorruptionPartialAndMismatchGuards(t *testing.T) {
	// Build and save a real 2-sidecar corpus (dense + text) to test manifest integrity.
	g1, _ := graph.NewMemoryBuilder(10).Build()
	b, err := corpus.NewBuilder(corpus.BuildOptions{
		Generation: 10,
		Dense:      &corpus.DenseOptions{Dim: 8, Metric: corpus.MetricCosine},
		Text:       &corpus.TextOptions{},
		Graph:      g1,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := b.Add(corpus.Document{
		ID:    1,
		Text:  "alpha beta gamma",
		Dense: []float32{1, 0, 0, 0, 0, 0, 0, 0},
	}); err != nil {
		t.Fatal(err)
	}
	snap, err := b.Build()
	if err != nil {
		t.Fatal(err)
	}
	defer snap.Close()

	// 1. Partial/dirty directory (sidecar written without manifest) fails OpenDir AND SaveDir.
	dirtyDir := filepath.Join(t.TempDir(), "dirty")
	if err := os.MkdirAll(dirtyDir, 0o750); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dirtyDir, "dense.vhnsw"), []byte("partial"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := corpus.OpenDir(dirtyDir, corpus.OpenOptions{}); err == nil {
		t.Fatal("OpenDir on partial directory without manifest must fail")
	}
	if err := snap.SaveDir(dirtyDir); !errors.Is(err, corpus.ErrDirNotEmpty) {
		t.Fatalf("SaveDir into dirty directory err = %v, want ErrDirNotEmpty", err)
	}

	// 2. Save cleanly into a fresh directory.
	cleanDir := filepath.Join(t.TempDir(), "clean")
	if err := snap.SaveDir(cleanDir); err != nil {
		t.Fatalf("SaveDir clean: %v", err)
	}

	// 3. Mismatched opts.Graph generation fails OpenDir without closing caller's graph.
	var wrongGraphClosed atomic.Int32
	wgb := graph.NewMemoryBuilder(99)
	_ = wgb.SetOnClose(func() error { wrongGraphClosed.Add(1); return nil })
	wrongGraph, _ := wgb.Build()
	if _, err := corpus.OpenDir(cleanDir, corpus.OpenOptions{Graph: wrongGraph}); !errors.Is(err, corpus.ErrInvalidConfig) {
		t.Fatalf("OpenDir mismatched graph err = %v, want ErrInvalidConfig", err)
	}
	if wrongGraphClosed.Load() != 0 {
		t.Fatal("OpenDir must not close caller's Graph on error")
	}
	_ = wrongGraph.Close()

	// 4. Bit-flip in text.vtin triggers SHA-256 mismatch (after valid dense.vhnsw opens).
	tamperedDir := filepath.Join(t.TempDir(), "tampered")
	if err := snap.SaveDir(tamperedDir); err != nil {
		t.Fatal(err)
	}
	textPath := filepath.Join(tamperedDir, "text.vtin")
	rawText, err := os.ReadFile(textPath)
	if err != nil {
		t.Fatal(err)
	}
	rawText[len(rawText)-1] ^= 0xff
	if err := os.WriteFile(textPath, rawText, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := corpus.OpenDir(tamperedDir, corpus.OpenOptions{}); !errors.Is(err, corpus.ErrCorruptManifest) {
		t.Fatalf("OpenDir tampered sidecar err = %v, want ErrCorruptManifest", err)
	}

	// 5. Missing sidecar declared in manifest fails OpenDir with ErrCorruptManifest.
	missingDir := filepath.Join(t.TempDir(), "missing")
	if err := snap.SaveDir(missingDir); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(filepath.Join(missingDir, "text.vtin")); err != nil {
		t.Fatal(err)
	}
	if _, err := corpus.OpenDir(missingDir, corpus.OpenOptions{}); !errors.Is(err, corpus.ErrCorruptManifest) {
		t.Fatalf("OpenDir missing sidecar err = %v, want ErrCorruptManifest", err)
	}

	// 6. Unsafe filenames (traversal, Windows reserved device name, trailing dot, bad version).
	unsafeManifests := []string{
		`{"version":1,"generation":1,"dense":{"file":"../escape.vhnsw","size":1,"sha256":"0000000000000000000000000000000000000000000000000000000000000000"}}`,
		`{"version":1,"generation":1,"dense":{"file":"NUL","size":1,"sha256":"0000000000000000000000000000000000000000000000000000000000000000"}}`,
		`{"version":1,"generation":1,"dense":{"file":"dense.vhnsw.","size":1,"sha256":"0000000000000000000000000000000000000000000000000000000000000000"}}`,
		`{"version":99,"generation":1}`,
	}
	for i, m := range unsafeManifests {
		dir := filepath.Join(t.TempDir(), "unsafe")
		if err := os.MkdirAll(dir, 0o750); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, "manifest.json"), []byte(m), 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := corpus.OpenDir(dir, corpus.OpenOptions{}); !errors.Is(err, corpus.ErrCorruptManifest) {
			t.Fatalf("unsafe manifest %d err = %v, want ErrCorruptManifest", i, err)
		}
	}
}

func TestEmptyCorpusRoundTripAndPunctuationQuery(t *testing.T) {
	b, err := corpus.NewBuilder(corpus.BuildOptions{
		Generation: 5,
		Dense:      &corpus.DenseOptions{Dim: 16, Metric: corpus.MetricCosine},
		Sparse:     &corpus.SparseOptions{Dim: 1024},
		ColBERT:    &corpus.ColBERTOptions{Dim: 16, Quantization: corpus.ColBERTQuantSQ8},
		Text:       &corpus.TextOptions{},
		Range:      &corpus.RangeOptions{},
	})
	if err != nil {
		t.Fatalf("NewBuilder: %v", err)
	}
	snap, err := b.Build()
	if err != nil {
		t.Fatalf("Build: %v", err)
	}
	defer snap.Close()

	dir := filepath.Join(t.TempDir(), "empty-gen5")
	if err := snap.SaveDir(dir); err != nil {
		t.Fatalf("SaveDir empty corpus: %v", err)
	}
	reopened, err := corpus.OpenDir(dir, corpus.OpenOptions{})
	if err != nil {
		t.Fatalf("OpenDir empty corpus: %v", err)
	}
	defer reopened.Close()

	if reopened.Generation() != 5 {
		t.Fatalf("Generation = %d, want 5", reopened.Generation())
	}
	hits, err := reopened.Search(&corpus.Query{
		Text: "   !!! ???   ",
		TopK: 5,
	})
	if err != nil || len(hits) != 0 {
		t.Fatalf("empty punctuation search = (%v, %v), want ([], nil)", hits, err)
	}
}

func testUnitVec(rng *rand.Rand, dim int) []float32 {
	v := make([]float32, dim)
	var sum float64
	for i := range v {
		x := rng.NormFloat64()
		v[i] = float32(x)
		sum += x * x
	}
	inv := float32(1.0 / math.Sqrt(sum))
	for i := range v {
		v[i] *= inv
	}
	return v
}

func testUnitTokens(rng *rand.Rand, nTok, dim int) []float32 {
	out := make([]float32, nTok*dim)
	for t := 0; t < nTok; t++ {
		copy(out[t*dim:(t+1)*dim], testUnitVec(rng, dim))
	}
	return out
}

func testSparseVec(rng *rand.Rand, dim uint32, nnz int) corpus.SparseVector {
	step := int(dim) / nnz
	if step < 1 {
		step = 1
	}
	idx := make([]uint32, nnz)
	val := make([]float32, nnz)
	for i := 0; i < nnz; i++ {
		idx[i] = uint32(i*step + rng.Intn(step))
		val[i] = float32(0.2 + rng.Float64()*2.0)
	}
	return corpus.SparseVector{Dim: dim, Indices: idx, Values: val}
}
