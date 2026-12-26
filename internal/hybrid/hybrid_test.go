package hybrid

import (
	"math"
	"math/rand"
	"sort"
	"testing"

	"github.com/thesyncim/vibedb/internal/colbert"
	"github.com/thesyncim/vibedb/internal/hnsw"
	"github.com/thesyncim/vibedb/internal/sparsevec"
	"github.com/thesyncim/vibedb/internal/tin"
)

func TestFuseRRFAndWeightedCorrectness(t *testing.T) {
	listA := []Hit{{DocID: 10, Score: 0.9}, {DocID: 20, Score: 0.8}, {DocID: 30, Score: 0.5}}
	listB := []Hit{{DocID: 20, Score: 12.0}, {DocID: 40, Score: 10.0}, {DocID: 10, Score: 4.0}}
	listC := []Hit{{DocID: 30, Score: 5.0}, {DocID: 20, Score: 4.5}, {DocID: 50, Score: 2.0}}

	sc := NewFuseScratch()

	// 1. Standard RRF (k=60):
	// doc 20: 1/62 + 1/61 + 1/62
	// doc 10: 1/61 + 1/63
	// doc 30: 1/63 + 1/61
	gotRRF := FuseRRFInto([][]Hit{listA, listB, listC}, 60, 4, sc)
	if len(gotRRF) != 4 {
		t.Fatalf("RRF len = %d, want 4", len(gotRRF))
	}
	if gotRRF[0].DocID != 20 {
		t.Fatalf("RRF top1 = %v, want doc 20", gotRRF[0])
	}
	// Tie between doc 10 and doc 30: ascending DocID breaks tie (10 before 30).
	if gotRRF[1].DocID != 10 || gotRRF[2].DocID != 30 {
		t.Fatalf("RRF tie-break = %v, want doc 10 then doc 30", gotRRF[1:3])
	}
	want20 := float32(1.0/62.0 + 1.0/61.0 + 1.0/62.0)
	if math.Abs(float64(gotRRF[0].Score-want20)) > 1e-6 {
		t.Fatalf("RRF doc 20 score = %v, want %v", gotRRF[0].Score, want20)
	}

	// 2. Weighted RRF giving listC heavy weight makes doc 30 win (rank 0 in C beats rank 1 in C + A,B).
	gotWRRF := FuseWeightedRRFInto([][]Hit{listA, listB, listC}, []float32{0.1, 0.1, 10.0}, 60, 3, sc)
	if len(gotWRRF) != 3 || gotWRRF[0].DocID != 30 {
		t.Fatalf("WeightedRRF top1 = %v, want doc 30", gotWRRF)
	}

	// 3. Weighted MinMax fusion: doc 20 has 0.75 in A, 1.0 in B, 0.8333 in C.
	gotMM := FuseWeightedInto([][]Hit{listA, listB, listC}, []float32{1, 1, 1}, NormMinMax, 3, sc)
	if len(gotMM) != 3 || gotMM[0].DocID != 20 {
		t.Fatalf("WeightedMinMax top1 = %v, want doc 20", gotMM)
	}

	// 4. Weighted ZScore fusion: doc 20 is positive z-score in all 3 lists.
	gotZ := FuseWeightedInto([][]Hit{listA, listB, listC}, []float32{1, 1, 1}, NormZScore, 3, sc)
	if len(gotZ) != 3 || gotZ[0].DocID != 20 {
		t.Fatalf("WeightedZScore top1 = %v, want doc 20", gotZ)
	}

	// 5. Weighted NormNone raw linear combination.
	gotRaw := FuseWeightedInto([][]Hit{listA, listB}, []float32{10.0, 1.0}, NormNone, 2, sc)
	// doc 20: 10*0.8 + 12 = 20; doc 10: 10*0.9 + 4 = 13.
	if len(gotRaw) != 2 || gotRaw[0].DocID != 20 || math.Abs(float64(gotRaw[0].Score-20.0)) > 1e-5 {
		t.Fatalf("WeightedNone = %v, want doc 20 score 20", gotRaw)
	}

	// 6. Generation wraparound safety check.
	sc.gen = math.MaxUint32
	gotWrap := FuseRRFInto([][]Hit{listA, listB}, 60, 2, sc)
	if len(gotWrap) != 2 || gotWrap[0].DocID != 20 {
		t.Fatalf("gen wraparound failed: %v", gotWrap)
	}

	// 7. Extreme finite float32 scores in NormMinMax must not overflow span to +Inf/NaN.
	extreme := [][]Hit{{
		{DocID: 1, Score: -3e38},
		{DocID: 2, Score: 0},
		{DocID: 3, Score: 3e38},
	}}
	gotExt := FuseWeightedInto(extreme, []float32{1}, NormMinMax, 3, sc)
	if len(gotExt) != 3 || gotExt[0].DocID != 3 || gotExt[2].DocID != 1 {
		t.Fatalf("NormMinMax extreme order = %v, want [3, 2, 1]", gotExt)
	}
	for _, h := range gotExt {
		if math.IsNaN(float64(h.Score)) || math.IsInf(float64(h.Score), 0) {
			t.Fatalf("NormMinMax extreme produced non-finite score: %v", h)
		}
	}
	if math.Abs(float64(gotExt[0].Score-1.0)) > 1e-6 || math.Abs(float64(gotExt[1].Score-0.5)) > 1e-6 || gotExt[2].Score != 0 {
		t.Fatalf("NormMinMax extreme scores = %v, want ~[1.0, 0.5, 0.0]", gotExt)
	}
}

func TestHybridEngineEndToEndBGEM3AndPortuguese(t *testing.T) {
	rng := rand.New(rand.NewSource(2028))
	const (
		numDocs    = 120
		denseDim   = 128
		colbertDim = 64
		nDocTok    = 24
		nQueryTok  = 12
	)

	denseIdx, err := hnsw.New(hnsw.Config{
		Dim:             denseDim,
		Metric:          hnsw.MetricCosine,
		Quantization:    hnsw.QuantSQ8,
		KeepFloat32:     false,
		M:               16,
		EfConstruction:  64,
		EfSearch:        48,
		InitialCapacity: numDocs,
	})
	if err != nil {
		t.Fatal(err)
	}
	sparseIdx, err := sparsevec.NewIndex(sparsevec.Config{
		Dim:             sparsevec.DefaultBGEM3Dim,
		Quantization:    sparsevec.QuantU16,
		InitialCapacity: numDocs,
	})
	if err != nil {
		t.Fatal(err)
	}
	textIdx := tin.NewIndexWithAnalyzer(tin.AnalyzerPortuguese)
	colIdx, err := colbert.New(colbert.Config{
		Dim:           colbertDim,
		Quantization:  colbert.QuantSQ8,
		InitialDocs:   numDocs,
		InitialTokens: numDocs * nDocTok,
	})
	if err != nil {
		t.Fatal(err)
	}

	// Build a planted target document (doc 42) that matches strongly across ALL 4 signals.
	targetDense := makeUnitVec(rng, denseDim)
	targetSparse := makeSparseVec(rng, sparsevec.DefaultBGEM3Dim, 32)
	targetColBERT := makeUnitTokens(rng, nDocTok, colbertDim)

	for i := 0; i < numDocs; i++ {
		id := uint64(i + 1)
		var dv []float32
		var sv sparsevec.SparseVec
		var cv []float32
		var txt string
		if id == 42 {
			dv = targetDense
			sv = targetSparse
			cv = targetColBERT
			txt = "Acórdão sobre resolução de contratos de arrendamento e indemnizações civis artigo 483"
		} else {
			dv = makeUnitVec(rng, denseDim)
			sv = makeSparseVec(rng, sparsevec.DefaultBGEM3Dim, 32)
			cv = makeUnitTokens(rng, nDocTok, colbertDim)
			txt = "Processo administrativo genérico sobre licença municipal e registo predial"
		}
		if err := denseIdx.Insert(id, dv); err != nil {
			t.Fatal(err)
		}
		if err := sparseIdx.Insert(id, sv); err != nil {
			t.Fatal(err)
		}
		textIdx.Add(tin.DocID(id), txt)
		if err := colIdx.Insert(id, cv); err != nil {
			t.Fatal(err)
		}
	}
	sparseIdx.Seal()
	textIdx.Seal()

	bm25Q, err := textIdx.ParseTINQL("contrato arrendamento indemnização")
	if err != nil {
		t.Fatal(err)
	}

	eng := &Engine{
		Dense:   denseIdx,
		Sparse:  sparseIdx,
		Text:    textIdx,
		ColBERT: colIdx,
	}

	q := &Query{
		Dense:         targetDense,
		DenseEf:       48,
		Sparse:        targetSparse,
		BM25Query:     &bm25Q,
		ColBERTTokens: targetColBERT[:nQueryTok*colbertDim],
		DenseK:        30,
		SparseK:       30,
		BM25K:         30,
		RerankK:       30,
		TopK:          10,
		Fusion:        FusionRRF,
	}

	sc := NewSearchScratch()
	hits, err := eng.SearchInto(q, sc)
	if err != nil {
		t.Fatalf("SearchInto: %v", err)
	}
	if len(hits) != 10 || hits[0].DocID != 42 {
		t.Fatalf("4-signal hybrid top hit = %v, want doc 42", hits)
	}

	// Test blended Stage-1 + ColBERT rerank mode.
	qBlend := *q
	qBlend.ColBERTWeight = 0.6
	hitsBlend, err := eng.SearchInto(&qBlend, sc)
	if err != nil || len(hitsBlend) != 10 || hitsBlend[0].DocID != 42 {
		t.Fatalf("blended hybrid top hit = %v (err=%v), want doc 42", hitsBlend, err)
	}

	// Test filtered hybrid retrieval excluding doc 42.
	qFiltered := *q
	qFiltered.Filter = func(docID uint64) bool { return docID != 42 && docID%2 == 0 }
	hitsFiltered, err := eng.SearchInto(&qFiltered, sc)
	if err != nil || len(hitsFiltered) == 0 {
		t.Fatalf("filtered hybrid search failed: len=%d err=%v", len(hitsFiltered), err)
	}
	for _, h := range hitsFiltered {
		if h.DocID == 42 || h.DocID%2 != 0 {
			t.Fatalf("filtered hybrid returned forbidden doc %d", h.DocID)
		}
	}
}

func TestZeroAllocFusionAndEndToEndHybrid(t *testing.T) {
	if raceDetectorEnabled {
		t.Skip("skipping zero-alloc assertions under -race")
	}

	rng := rand.New(rand.NewSource(9001))
	list1 := make([]Hit, 100)
	list2 := make([]Hit, 100)
	list3 := make([]Hit, 100)
	for i := 0; i < 100; i++ {
		list1[i] = Hit{DocID: uint64(i + 1), Score: float32(100 - i)}
		list2[i] = Hit{DocID: uint64((i*7)%150 + 1), Score: float32(100-i) * 0.5}
		list3[i] = Hit{DocID: uint64((i*13)%150 + 1), Score: float32(100-i) * 0.25}
	}
	lists := [][]Hit{list1, list2, list3}
	weights := []float32{0.5, 0.3, 0.2}
	fsc := NewFuseScratch()

	// Warm up.
	_ = FuseRRFInto(lists, 60, 20, fsc)
	_ = FuseWeightedRRFInto(lists, weights, 60, 20, fsc)
	_ = FuseWeightedInto(lists, weights, NormMinMax, 20, fsc)
	_ = FuseWeightedInto(lists, weights, NormZScore, 20, fsc)

	check := func(name string, fn func()) {
		t.Helper()
		allocs := testing.AllocsPerRun(100, fn)
		if allocs != 0 {
			t.Errorf("%s allocated %v allocs/op, want 0", name, allocs)
		}
	}

	check("FuseRRFInto", func() {
		if out := FuseRRFInto(lists, 60, 20, fsc); len(out) != 20 {
			panic("unexpected len")
		}
	})
	check("FuseWeightedRRFInto", func() {
		if out := FuseWeightedRRFInto(lists, weights, 60, 20, fsc); len(out) != 20 {
			panic("unexpected len")
		}
	})
	check("FuseWeightedInto_None", func() {
		if out := FuseWeightedInto(lists, weights, NormNone, 20, fsc); len(out) != 20 {
			panic("unexpected len")
		}
	})
	check("FuseWeightedInto_MinMax", func() {
		if out := FuseWeightedInto(lists, weights, NormMinMax, 20, fsc); len(out) != 20 {
			panic("unexpected len")
		}
	})
	check("FuseWeightedInto_ZScore", func() {
		if out := FuseWeightedInto(lists, weights, NormZScore, 20, fsc); len(out) != 20 {
			panic("unexpected len")
		}
	})

	// End-to-end 3-signal (Dense HNSW + Sparse WAND + ColBERT MaxSim) AND
	// 4-signal (+ Portuguese BM25 TIN) zero-alloc checks!
	const (
		numDocs    = 300
		denseDim   = 128
		colbertDim = 64
		nDocTok    = 16
		nQueryTok  = 8
	)
	denseIdx, err := hnsw.New(hnsw.Config{Dim: denseDim, Metric: hnsw.MetricCosine, Quantization: hnsw.QuantSQ8, M: 16, EfConstruction: 64, EfSearch: 48})
	if err != nil {
		t.Fatal(err)
	}
	sparseIdx, err := sparsevec.NewIndex(sparsevec.Config{Dim: sparsevec.DefaultBGEM3Dim, Quantization: sparsevec.QuantU16})
	if err != nil {
		t.Fatal(err)
	}
	textIdx := tin.NewIndexWithAnalyzer(tin.AnalyzerPortuguese)
	colIdx, err := colbert.New(colbert.Config{Dim: colbertDim, Quantization: colbert.QuantSQ8})
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < numDocs; i++ {
		id := uint64(i + 1)
		_ = denseIdx.Insert(id, makeUnitVec(rng, denseDim))
		_ = sparseIdx.Insert(id, makeSparseVec(rng, sparsevec.DefaultBGEM3Dim, 32))
		textIdx.Add(tin.DocID(id), "contrato arrendamento indemnização obrigação prescrição")
		_ = colIdx.Insert(id, makeUnitTokens(rng, nDocTok, colbertDim))
	}
	sparseIdx.Seal()
	textIdx.Seal()
	bm25Q, err := textIdx.ParseTINQL("contrato indemnização")
	if err != nil {
		t.Fatal(err)
	}

	eng := &Engine{Dense: denseIdx, Sparse: sparseIdx, Text: textIdx, ColBERT: colIdx}
	q := &Query{
		Dense:         makeUnitVec(rng, denseDim),
		DenseEf:       48,
		Sparse:        makeSparseVec(rng, sparsevec.DefaultBGEM3Dim, 24),
		BM25Query:     &bm25Q,
		ColBERTTokens: makeUnitTokens(rng, nQueryTok, colbertDim),
		DenseK:        40,
		SparseK:       40,
		BM25K:         40,
		RerankK:       40,
		TopK:          10,
	}
	sc := NewSearchScratch()
	if h, err := eng.SearchInto(q, sc); err != nil || len(h) != 10 {
		t.Fatalf("warmup SearchInto: len=%d err=%v", len(h), err)
	}
	check("Engine_4Signal_SearchInto", func() {
		h, e := eng.SearchInto(q, sc)
		if e != nil || len(h) != 10 {
			panic("hybrid search failed")
		}
	})

	q3 := *q
	q3.BM25Query = nil
	if h, err := eng.SearchInto(&q3, sc); err != nil || len(h) != 10 {
		t.Fatalf("warmup 3-signal: len=%d err=%v", len(h), err)
	}
	check("Engine_3Signal_BGEM3_SearchInto", func() {
		h, e := eng.SearchInto(&q3, sc)
		if e != nil || len(h) != 10 {
			panic("3-signal search failed")
		}
	})
}

func makeUnitVec(rng *rand.Rand, dim int) []float32 {
	v := make([]float32, dim)
	var normSq float64
	for i := 0; i < dim; i++ {
		x := rng.NormFloat64()
		v[i] = float32(x)
		normSq += x * x
	}
	inv := float32(1.0 / math.Sqrt(normSq))
	for i := 0; i < dim; i++ {
		v[i] *= inv
	}
	return v
}

func makeUnitTokens(rng *rand.Rand, nTok, dim int) []float32 {
	out := make([]float32, nTok*dim)
	for t := 0; t < nTok; t++ {
		copy(out[t*dim:(t+1)*dim], makeUnitVec(rng, dim))
	}
	return out
}

func makeSparseVec(rng *rand.Rand, dim uint32, nnz int) sparsevec.SparseVec {
	zipf := rand.NewZipf(rng, 1.25, 25.0, uint64(dim-1))
	seen := make(map[uint32]struct{}, nnz)
	idx := make([]uint32, 0, nnz)
	for len(idx) < nnz {
		t := uint32(zipf.Uint64())
		if _, ok := seen[t]; ok {
			continue
		}
		seen[t] = struct{}{}
		idx = append(idx, t)
	}
	sort.Slice(idx, func(i, j int) bool { return idx[i] < idx[j] })
	val := make([]float32, nnz)
	for i := range val {
		val[i] = float32(0.2 + rng.Float64()*2.0)
	}
	return sparsevec.SparseVec{Dim: dim, Indices: idx, Values: val}
}
