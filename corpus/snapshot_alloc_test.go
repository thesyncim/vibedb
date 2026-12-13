//go:build !race

package corpus

import (
	"math"
	"math/rand"
	"runtime"
	"testing"
)

func assertZeroAllocsExact(t *testing.T, name string, runs int, fn func()) {
	t.Helper()
	if allocs := testing.AllocsPerRun(runs, fn); allocs != 0 {
		t.Fatalf("%s allocated %v allocs/op, want 0", name, allocs)
	}
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	for range runs {
		fn()
	}
	runtime.ReadMemStats(&after)
	if delta := after.Mallocs - before.Mallocs; delta != 0 {
		t.Fatalf("%s caused %d total mallocs across %d runs, want 0", name, delta, runs)
	}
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
