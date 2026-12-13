//go:build !race

package corpus

import (
	"math"
	"math/rand"
	"path/filepath"
	"runtime"
	"runtime/debug"
	"testing"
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

func TestSnapshotGraphNilGen1000ZeroAlloc(t *testing.T) {
	snap := NewSnapshot(SnapshotOptions{Generation: 1000})
	defer func() { _ = snap.Close() }()

	if g := snap.Graph(); g == nil || g.Generation() != 1000 {
		t.Fatalf("warmup Graph() = %v (gen=%d), want non-nil gen 1000", g, g.Generation())
	}

	assertZeroAllocsExact(t, "Snapshot.Graph_NilGraph_Gen1000", 1000, func() {
		g := snap.Graph()
		if g == nil || g.Generation() != 1000 {
			panic("unexpected Graph() result")
		}
	})
}

func TestAcquireReleaseZeroAlloc(t *testing.T) {
	eng, err := NewEngine(NewSnapshot(SnapshotOptions{Generation: 1}), EngineOptions{
		EnableGenerationLeases: true,
		MaxGenerationLeases:    16,
	})
	if err != nil {
		t.Fatalf("NewEngine: %v", err)
	}
	defer eng.Close()

	// Warm up once.
	snap, err := eng.Acquire()
	if err != nil {
		t.Fatalf("warmup Acquire: %v", err)
	}
	snap.Release()

	assertZeroAllocsExact(t, "Engine.Acquire+Snapshot.Release", 1000, func() {
		s, err := eng.Acquire()
		if err != nil {
			panic(err)
		}
		s.Release()
	})
}

func TestPinnedFourSignalSearchIntoZeroAlloc(t *testing.T) {
	rng := rand.New(rand.NewSource(7070))
	const (
		numDocs    = 128
		denseDim   = 64
		colbertDim = 32
		nDocTok    = 8
		nQueryTok  = 4
		sparseDim  = uint32(4096)
	)

	b, err := NewBuilder(BuildOptions{
		Generation: 1,
		Dense: &DenseOptions{
			Dim:             denseDim,
			Metric:          MetricCosine,
			Quantization:    DenseQuantSQ8,
			M:               16,
			EfConstruction:  64,
			EfSearch:        32,
			InitialCapacity: numDocs,
		},
		Sparse: &SparseOptions{
			Dim:             sparseDim,
			Quantization:    SparseQuantU16,
			InitialCapacity: numDocs,
		},
		ColBERT: &ColBERTOptions{
			Dim:           colbertDim,
			Quantization:  ColBERTQuantSQ8,
			InitialDocs:   numDocs,
			InitialTokens: numDocs * nDocTok,
		},
		Text: &TextOptions{},
	})
	if err != nil {
		t.Fatalf("NewBuilder: %v", err)
	}

	for i := 0; i < numDocs; i++ {
		id := uint64(i + 1)
		if err := b.Add(Document{
			ID:            id,
			Text:          "distributed storage engine snapshot query vector index",
			Dense:         allocTestUnitVec(rng, denseDim),
			Sparse:        allocTestSparseVec(rng, sparseDim, 16),
			ColBERTTokens: allocTestUnitTokens(rng, nDocTok, colbertDim),
		}); err != nil {
			t.Fatalf("Add doc %d: %v", id, err)
		}
	}

	snap, err := b.Build()
	if err != nil {
		t.Fatalf("Build: %v", err)
	}
	eng, err := NewEngine(snap, EngineOptions{EnableGenerationLeases: true})
	if err != nil {
		t.Fatalf("NewEngine: %v", err)
	}
	defer eng.Close()

	parsedText, err := snap.ParseTextQuery("storage snapshot")
	if err != nil {
		t.Fatalf("ParseTextQuery: %v", err)
	}

	q := &Query{
		Dense:         allocTestUnitVec(rng, denseDim),
		DenseEf:       32,
		Sparse:        allocTestSparseVec(rng, sparseDim, 12),
		ParsedText:    &parsedText,
		ColBERTTokens: allocTestUnitTokens(rng, nQueryTok, colbertDim),
		DenseK:        32,
		SparseK:       32,
		TextK:         32,
		RerankK:       32,
		TopK:          10,
		Fusion:        FusionRRF,
	}

	sc := NewSearchScratch()
	for range 2 {
		s, err := eng.Acquire()
		if err != nil {
			t.Fatalf("warmup Acquire: %v", err)
		}
		hits, err := s.SearchInto(q, sc)
		s.Release()
		if err != nil || len(hits) != 10 {
			t.Fatalf("warmup SearchInto: len=%d err=%v", len(hits), err)
		}
	}

	// Verify transient caller pointers are cleared in scratch after SearchInto.
	if sc.hybridQuery.Dense != nil || sc.hybridQuery.Filter != nil || sc.hybridQuery.BM25Query != nil {
		t.Fatal("SearchScratch retained caller query pointers after SearchInto returned")
	}

	assertZeroAllocsExact(t, "Acquire+4SignalSearchInto+Release", 100, func() {
		s, err := eng.Acquire()
		if err != nil {
			panic(err)
		}
		hits, err := s.SearchInto(q, sc)
		s.Release()
		if err != nil || len(hits) != 10 {
			panic("search failed")
		}
	})

	// Also verify 0 allocs/op (and 0 total mallocs) with a non-escaping FilterFunc.
	qFiltered := *q
	qFiltered.Filter = func(docID uint64) bool { return docID&1 == 0 }
	for range 2 {
		s, err := eng.Acquire()
		if err != nil {
			t.Fatal(err)
		}
		hits, err := s.SearchInto(&qFiltered, sc)
		s.Release()
		if err != nil || len(hits) != 10 {
			t.Fatalf("warmup filtered SearchInto: len=%d err=%v", len(hits), err)
		}
	}
	if sc.hybridQuery.Filter != nil {
		t.Fatal("SearchScratch retained caller Filter closure after filtered SearchInto")
	}

	assertZeroAllocsExact(t, "Acquire+Filtered4SignalSearchInto+Release", 100, func() {
		s, err := eng.Acquire()
		if err != nil {
			panic(err)
		}
		hits, err := s.SearchInto(&qFiltered, sc)
		s.Release()
		if err != nil || len(hits) != 10 {
			panic("filtered search failed")
		}
	})
}

func TestSealedV2FilterSetExtraListsSearchIntoZeroAlloc(t *testing.T) {
	rng := rand.New(rand.NewSource(8181))
	const (
		numDocs    = 128
		denseDim   = 64
		colbertDim = 32
		nDocTok    = 8
		nQueryTok  = 4
		sparseDim  = uint32(2048)
	)

	b, err := NewBuilder(BuildOptions{
		Generation: 1000,
		Dense: &DenseOptions{
			Dim:             denseDim,
			Metric:          MetricCosine,
			Quantization:    DenseQuantSQ8,
			M:               16,
			EfConstruction:  64,
			EfSearch:        32,
			InitialCapacity: numDocs,
		},
		Sparse: &SparseOptions{
			Dim:             sparseDim,
			Quantization:    SparseQuantU16,
			InitialCapacity: numDocs,
		},
		ColBERT: &ColBERTOptions{
			Dim:           colbertDim,
			Quantization:  ColBERTQuantSQ8,
			InitialDocs:   numDocs,
			InitialTokens: numDocs * nDocTok,
		},
		Text: &TextOptions{},
	})
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < numDocs; i++ {
		if err := b.Add(Document{
			ID:            uint64(i),
			Text:          "distributed storage engine snapshot query vector index",
			Dense:         allocTestUnitVec(rng, denseDim),
			Sparse:        allocTestSparseVec(rng, sparseDim, 16),
			ColBERTTokens: allocTestUnitTokens(rng, nDocTok, colbertDim),
		}); err != nil {
			t.Fatal(err)
		}
	}
	memSnap, err := b.Build()
	if err != nil {
		t.Fatal(err)
	}
	v2Dir := filepath.Join(t.TempDir(), "v2-alloc")
	if err := memSnap.SaveDirWithOptions(v2Dir, SaveOptions{SealedV2: true}); err != nil {
		t.Fatal(err)
	}
	_ = memSnap.Close()

	v2Snap, err := OpenDir(v2Dir, OpenOptions{})
	if err != nil {
		t.Fatal(err)
	}
	eng, err := NewEngine(v2Snap, EngineOptions{EnableGenerationLeases: true})
	if err != nil {
		_ = v2Snap.Close()
		t.Fatal(err)
	}
	defer func() { _ = eng.Close() }()

	parsedText, err := v2Snap.ParseTextQuery("storage OR snapshot")
	if err != nil {
		t.Fatal(err)
	}

	fs := NewFilterSet(numDocs)
	for ord := uint32(0); ord < numDocs; ord += 2 {
		fs.Set(ord)
	}
	extraLists := [][]SearchResult{
		{{DocID: 2, Score: 1.0}, {DocID: 4, Score: 0.9}, {DocID: 6, Score: 0.8}},
	}
	q := &Query{
		Dense:         allocTestUnitVec(rng, denseDim),
		DenseEf:       32,
		Sparse:        allocTestSparseVec(rng, sparseDim, 12),
		ParsedText:    &parsedText,
		ColBERTTokens: allocTestUnitTokens(rng, nQueryTok, colbertDim),
		ExtraLists:    extraLists,
		ExtraWeights:  []float32{1.5},
		FilterSet:     fs,
		DenseK:        32,
		SparseK:       32,
		TextK:         32,
		RerankK:       32,
		TopK:          10,
		Fusion:        FusionRRF,
		Weights:       ScoringWeights{Dense: 1, Sparse: 1, Text: 1, ColBERT: 0.5},
	}

	sc := NewSearchScratch()
	for range 2 {
		s, err := eng.Acquire()
		if err != nil {
			t.Fatal(err)
		}
		hits, err := s.SearchInto(q, sc)
		s.Release()
		if err != nil || len(hits) != 10 {
			t.Fatalf("warmup v2 FilterSet SearchInto: len=%d err=%v", len(hits), err)
		}
	}
	if sc.hybridQuery.FilterSet != nil || len(sc.extraLists) != 0 {
		t.Fatal("SearchScratch retained FilterSet or ExtraLists after SearchInto returned")
	}

	assertZeroAllocsExact(t, "SealedV2_Acquire+FilterSet+ExtraLists+SearchInto+Release", 100, func() {
		s, err := eng.Acquire()
		if err != nil {
			panic(err)
		}
		hits, err := s.SearchInto(q, sc)
		s.Release()
		if err != nil || len(hits) != 10 {
			panic("v2 search failed")
		}
	})

	// Also prove SetFilterSetDocIDs + bound FilterSet SearchInto is 0 allocs/op on warm reuse.
	boundFS, err := v2Snap.NewFilterSet()
	if err != nil {
		t.Fatal(err)
	}
	allowIDs := make([]uint64, 0, numDocs/2)
	for i := 0; i < numDocs; i += 2 {
		allowIDs = append(allowIDs, uint64(i))
	}
	if err := v2Snap.SetFilterSetDocIDs(boundFS, allowIDs); err != nil {
		t.Fatal(err)
	}
	qBound := *q
	qBound.FilterSet = boundFS
	if hits, err := v2Snap.SearchInto(&qBound, sc); err != nil || len(hits) != 10 {
		t.Fatalf("warmup boundFS SearchInto: len=%d err=%v", len(hits), err)
	}
	assertZeroAllocsExact(t, "SealedV2_SetFilterSetDocIDs+BoundSearchInto", 100, func() {
		if err := v2Snap.SetFilterSetDocIDs(boundFS, allowIDs); err != nil {
			panic(err)
		}
		hits, err := v2Snap.SearchInto(&qBound, sc)
		if err != nil || len(hits) != 10 {
			panic("bound v2 search failed")
		}
	})
}

func allocTestUnitVec(rng *rand.Rand, dim int) []float32 {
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

func allocTestUnitTokens(rng *rand.Rand, nTok, dim int) []float32 {
	out := make([]float32, nTok*dim)
	for t := 0; t < nTok; t++ {
		copy(out[t*dim:(t+1)*dim], allocTestUnitVec(rng, dim))
	}
	return out
}

func allocTestSparseVec(rng *rand.Rand, dim uint32, nnz int) SparseVector {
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
	return SparseVector{Dim: dim, Indices: idx, Values: val}
}
