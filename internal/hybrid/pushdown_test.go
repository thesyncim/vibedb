package hybrid

import (
	"bytes"
	"errors"
	"fmt"
	"math"
	"math/rand"
	"path/filepath"
	"sort"
	"testing"

	"github.com/thesyncim/vibedb/internal/colbert"
	"github.com/thesyncim/vibedb/internal/filterset"
	"github.com/thesyncim/vibedb/internal/hnsw"
	"github.com/thesyncim/vibedb/internal/sparsevec"
	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/internal/tin"
)

func pushdownUnitVec(rng *rand.Rand, dim int) []float32 {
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

func pushdownUnitTokens(rng *rand.Rand, nTok, dim int) []float32 {
	out := make([]float32, nTok*dim)
	for t := 0; t < nTok; t++ {
		copy(out[t*dim:(t+1)*dim], pushdownUnitVec(rng, dim))
	}
	return out
}

func pushdownSparseVec(rng *rand.Rand, dim uint32, nnz int) sparsevec.SparseVec {
	seen := make(map[uint32]struct{}, nnz)
	idx := make([]uint32, 0, nnz)
	for len(idx) < nnz {
		t := uint32(rng.Intn(int(dim)))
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

type pushdownFixture struct {
	numDocs       int
	targetOrd     uint32
	targetDense   []float32
	targetSparse  sparsevec.SparseVec
	targetColBERT []float32
	memEngine     *Engine
	sealedEngine  *Engine
	textQuery     tin.Query
	layeredQuery  tin.Query
	cleanup       func()
}

func buildPushdownFixture(t *testing.T, numDocs int) *pushdownFixture {
	t.Helper()
	const (
		denseDim   = 64
		colbertDim = 32
		nDocTok    = 8
		sparseDim  = uint32(2048)
	)
	rng := rand.New(rand.NewSource(4411))
	targetOrd := uint32(42)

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
		Dim:             sparseDim,
		Quantization:    sparsevec.QuantU16,
		InitialCapacity: numDocs,
	})
	if err != nil {
		t.Fatal(err)
	}
	colIdx, err := colbert.New(colbert.Config{
		Dim:           colbertDim,
		Quantization:  colbert.QuantSQ8,
		InitialDocs:   numDocs,
		InitialTokens: numDocs * nDocTok,
	})
	if err != nil {
		t.Fatal(err)
	}
	textIdx := tin.NewIndex()

	targetDense := pushdownUnitVec(rng, denseDim)
	targetSparse := pushdownSparseVec(rng, sparseDim, 16)
	targetColBERT := pushdownUnitTokens(rng, nDocTok, colbertDim)

	for i := 0; i < numDocs; i++ {
		ord := uint64(i)
		dv := pushdownUnitVec(rng, denseDim)
		sv := pushdownSparseVec(rng, sparseDim, 16)
		cv := pushdownUnitTokens(rng, nDocTok, colbertDim)
		txt := fmt.Sprintf("telemetry metrics pipeline router batch_%d", i%11)
		if uint32(i) == targetOrd {
			dv = targetDense
			sv = targetSparse
			cv = targetColBERT
			txt = "photonic crystal waveguide resonator optical cavity"
		}
		if err := denseIdx.Insert(ord, dv); err != nil {
			t.Fatal(err)
		}
		if err := sparseIdx.Insert(ord, sv); err != nil {
			t.Fatal(err)
		}
		if err := colIdx.Insert(ord, cv); err != nil {
			t.Fatal(err)
		}
		textIdx.Add(tin.DocID(ord), txt)
	}
	sparseIdx.Seal()
	textIdx.Seal()

	dir := t.TempDir()
	densePath := filepath.Join(dir, "dense.vhnsw2")
	sparsePath := filepath.Join(dir, "sparse.vspv2")
	colPath := filepath.Join(dir, "colbert.vcolb2")
	if err := hnsw.SealV2(densePath, denseIdx, hnsw.WithSealGeneration(5)); err != nil {
		t.Fatal(err)
	}
	if err := sparsevec.SealV2(sparsePath, sparseIdx, sparsevec.WithSealGeneration(5)); err != nil {
		t.Fatal(err)
	}
	if err := colbert.SealV2(colPath, colIdx, colbert.WithSealGeneration(5)); err != nil {
		t.Fatal(err)
	}

	denseV2, err := hnsw.OpenSealedV2(densePath, hnsw.WithVerifyFullSHA256(true))
	if err != nil {
		t.Fatal(err)
	}
	sparseV2, err := sparsevec.OpenSealedV2(sparsePath, sparsevec.WithVerifyFullSHA256(true))
	if err != nil {
		_ = denseV2.Close()
		t.Fatal(err)
	}
	colV2, err := colbert.OpenSealedV2(colPath, colbert.WithVerifyFullSHA256(true))
	if err != nil {
		_ = denseV2.Close()
		_ = sparseV2.Close()
		t.Fatal(err)
	}

	var tinBuf bytes.Buffer
	if _, err := tin.WriteSealedStream(textIdx, &tinBuf); err != nil {
		_ = denseV2.Close()
		_ = sparseV2.Close()
		_ = colV2.Close()
		t.Fatal(err)
	}
	tinRaw := tinBuf.Bytes()
	sr, err := tin.OpenSealedAt(bytes.NewReader(tinRaw), int64(len(tinRaw)))
	if err != nil {
		_ = denseV2.Close()
		_ = sparseV2.Close()
		_ = colV2.Close()
		t.Fatal(err)
	}
	layered := tin.NewLayered(sr)

	// Compile-time check that *tin.Index and *tin.Layered both satisfy TextSearcher.
	var (
		_ TextSearcher = textIdx
		_ TextSearcher = layered
	)

	textQ, err := textIdx.ParseTINQL("photonic OR telemetry")
	if err != nil {
		t.Fatal(err)
	}
	layeredQ, err := layered.ParseTINQL("photonic OR telemetry")
	if err != nil {
		t.Fatal(err)
	}

	return &pushdownFixture{
		numDocs:       numDocs,
		targetOrd:     targetOrd,
		targetDense:   targetDense,
		targetSparse:  targetSparse,
		targetColBERT: targetColBERT,
		memEngine: &Engine{
			Dense:   denseIdx,
			Sparse:  sparseIdx,
			Text:    textIdx,
			ColBERT: colIdx,
		},
		sealedEngine: &Engine{
			Dense:   denseV2,
			Sparse:  sparseV2,
			Text:    layered,
			ColBERT: NewSealedColBERTAdapter(colV2),
		},
		textQuery:    textQ,
		layeredQuery: layeredQ,
		cleanup: func() {
			_ = denseV2.Close()
			_ = sparseV2.Close()
			_ = colV2.Close()
		},
	}
}

func TestHybridFilterSetExtraListsAndLayeredParity(t *testing.T) {
	fix := buildPushdownFixture(t, 240)
	defer fix.cleanup()

	const nQueryTok = 4
	const colDim = 32

	// 1. FilterSet excluding targetOrd=42 must never return doc 42 across all 4 signals + ExtraLists.
	fsExcludeTarget := filterset.New(uint32(fix.numDocs))
	for ord := uint32(0); ord < uint32(fix.numDocs); ord += 3 {
		if ord != fix.targetOrd {
			fsExcludeTarget.Set(ord)
		}
	}

	extra1 := []Hit{
		{DocID: uint64(fix.targetOrd), Score: 100.0}, // excluded by fsExcludeTarget
		{DocID: 15, Score: 50.0},                     // allowed (15 % 3 == 0)
		{DocID: 30, Score: 40.0},                     // allowed (30 % 3 == 0)
		{DocID: 16, Score: 30.0},                     // excluded (16 % 3 != 0)
	}

	qMem := &Query{
		Dense:         fix.targetDense,
		DenseEf:       48,
		Sparse:        fix.targetSparse,
		BM25Query:     &fix.textQuery,
		ColBERTTokens: fix.targetColBERT[:nQueryTok*colDim],
		ExtraLists:    [][]Hit{extra1},
		ExtraWeights:  []float32{2.0},
		FilterSet:     fsExcludeTarget,
		DenseK:        24,
		SparseK:       24,
		BM25K:         24,
		RerankK:       24,
		TopK:          10,
		Fusion:        FusionRRF,
		DenseWeight:   1.0,
		SparseWeight:  1.0,
		BM25Weight:    1.0,
	}
	qSealed := *qMem
	qSealed.BM25Query = &fix.layeredQuery

	scMem := NewSearchScratch()
	scSealed := NewSearchScratch()

	hitsMem, err := fix.memEngine.SearchInto(qMem, scMem)
	if err != nil || len(hitsMem) != 10 {
		t.Fatalf("memEngine SearchInto: len=%d err=%v", len(hitsMem), err)
	}
	hitsSealed, err := fix.sealedEngine.SearchInto(&qSealed, scSealed)
	if err != nil || len(hitsSealed) != 10 {
		t.Fatalf("sealedEngine SearchInto: len=%d err=%v", len(hitsSealed), err)
	}

	for i := range hitsMem {
		if !fsExcludeTarget.Has(uint32(hitsMem[i].DocID)) {
			t.Fatalf("memEngine returned filtered-out doc %d", hitsMem[i].DocID)
		}
		if !fsExcludeTarget.Has(uint32(hitsSealed[i].DocID)) {
			t.Fatalf("sealedEngine returned filtered-out doc %d", hitsSealed[i].DocID)
		}
		if hitsMem[i].DocID != hitsSealed[i].DocID || math.Abs(float64(hitsMem[i].Score-hitsSealed[i].Score)) > 1e-4 {
			t.Fatalf("mem vs sealed mismatch at rank %d: mem=%+v sealed=%+v", i, hitsMem[i], hitsSealed[i])
		}
	}

	// 2. Verify ExtraLists alone (with heavy weight) promotes a chosen document to rank 0
	// in both FusionRRF and FusionWeighted.
	boostedDoc := uint64(99) // 99 % 3 == 0, allowed by fsExcludeTarget
	extraBoost := []Hit{{DocID: boostedDoc, Score: 10.0}}
	for _, mode := range []FusionMode{FusionRRF, FusionWeighted} {
		qExtra := &Query{
			Dense:        fix.targetDense,
			DenseEf:      48,
			Sparse:       fix.targetSparse,
			BM25Query:    &fix.layeredQuery,
			ExtraLists:   [][]Hit{extraBoost},
			ExtraWeights: []float32{25.0},
			FilterSet:    fsExcludeTarget,
			DenseWeight:  0.5,
			SparseWeight: 0.5,
			BM25Weight:   0.5,
			TopK:         5,
			Fusion:       mode,
			ScoreNorm:    NormMinMax,
		}
		hits, err := fix.sealedEngine.SearchInto(qExtra, scSealed)
		if err != nil || len(hits) == 0 || hits[0].DocID != boostedDoc {
			t.Fatalf("ExtraLists promotion (mode=%v) got %+v (err=%v), want top doc %d", mode, hits, err, boostedDoc)
		}
	}

	// 3. Empty FilterSet short-circuits immediately to 0 hits.
	emptyFS := filterset.New(uint32(fix.numDocs))
	qEmpty := *qSealedCopy(&qSealed, emptyFS)
	hitsEmpty, err := fix.sealedEngine.SearchInto(&qEmpty, scSealed)
	if err != nil || len(hitsEmpty) != 0 {
		t.Fatalf("empty FilterSet got (%+v, %v), want ([], nil)", hitsEmpty, err)
	}
}

func qSealedCopy(q *Query, fs *filterset.FilterSet) *Query {
	cp := *q
	cp.FilterSet = fs
	return &cp
}

func TestHybridExtraWeightsZeroCoreWeightsAndAllZeroWeights(t *testing.T) {
	fix := buildPushdownFixture(t, 120)
	defer fix.cleanup()

	extra := [][]Hit{
		{{DocID: 5, Score: 1.0}, {DocID: 7, Score: 0.8}},
		{{DocID: 9, Score: 1.0}},
	}
	sc := NewSearchScratch()

	// P0-2: ExtraWeights supplied while core weights are all zero must still
	// default core weights to (1, 1, 1) and unspecified extra weights to 1.0.
	qZeroCore := &Query{
		Dense:        fix.targetDense,
		DenseEf:      48,
		Sparse:       fix.targetSparse,
		BM25Query:    &fix.layeredQuery,
		ExtraLists:   extra,
		ExtraWeights: []float32{1.5}, // second extra list must default to 1.0
		TopK:         10,
		Fusion:       FusionRRF,
	}
	qExplicit := *qZeroCore
	qExplicit.DenseWeight = 1.0
	qExplicit.SparseWeight = 1.0
	qExplicit.BM25Weight = 1.0
	qExplicit.ExtraWeights = []float32{1.5, 1.0}

	gotZero, err := fix.sealedEngine.SearchInto(qZeroCore, sc)
	if err != nil || len(gotZero) != 10 {
		t.Fatalf("qZeroCore: len=%d err=%v", len(gotZero), err)
	}
	gotZeroCopy := append([]Hit(nil), gotZero...)

	gotExplicit, err := fix.sealedEngine.SearchInto(&qExplicit, sc)
	if err != nil || len(gotExplicit) != 10 {
		t.Fatalf("qExplicit: len=%d err=%v", len(gotExplicit), err)
	}
	// targetOrd (42) is NOT in extra lists — it can only rank #1 if Dense+Sparse+BM25 contributed!
	if gotZeroCopy[0].DocID != uint64(fix.targetOrd) {
		t.Fatalf("core signals did not contribute with zero core weights + ExtraWeights: top=%+v want doc %d", gotZeroCopy[0], fix.targetOrd)
	}
	for i := range gotExplicit {
		if gotZeroCopy[i].DocID != gotExplicit[i].DocID || math.Float32bits(gotZeroCopy[i].Score) != math.Float32bits(gotExplicit[i].Score) {
			t.Fatalf("mismatch at rank %d: zeroCore=%+v explicit=%+v", i, gotZeroCopy[i], gotExplicit[i])
		}
	}

	// P2: All-zero active weights must NOT fall back into weight-1.0 plain RRF.
	qAllZeroActive := &Query{
		ExtraLists:   [][]Hit{{{DocID: 5, Score: 1.0}, {DocID: 7, Score: 0.9}}},
		ExtraWeights: []float32{0.0},
		TopK:         5,
		Fusion:       FusionRRF,
	}
	gotAllZero, err := fix.sealedEngine.SearchInto(qAllZeroActive, sc)
	if err != nil || len(gotAllZero) != 0 {
		t.Fatalf("all-zero active weights got (%+v, %v), want ([], nil)", gotAllZero, err)
	}
}

func TestHybridTypedNilSafetyAndSealedColBERTAdapterEdgeCases(t *testing.T) {
	// P1-4: Typed-nil sub-indexes must never panic via NewEngine or struct literals.
	var (
		nilHNSW     *hnsw.Index
		nilHNSWV2   *hnsw.SealedIndexV2
		nilSparse   *sparsevec.SparseIndex
		nilSparseV2 *sparsevec.SealedIndexV2
		nilTIN      *tin.Index
		nilLay      *tin.Layered
		nilCol      *colbert.Index
		nilColV2    *SealedColBERTAdapter
	)
	eng1 := NewEngine(nilHNSW, nilSparse, nilTIN, nilCol)
	if eng1.Dense != nil || eng1.Sparse != nil || eng1.Text != nil || eng1.ColBERT != nil {
		t.Fatalf("NewEngine did not normalize typed-nil interfaces: %+v", eng1)
	}
	eng2 := Engine{
		Dense:   nilHNSWV2,
		Sparse:  nilSparseV2,
		Text:    nilLay,
		ColBERT: nilColV2,
	}
	sc := NewSearchScratch()
	q := &Query{
		Dense:         []float32{1, 0, 0, 0},
		Sparse:        sparsevec.SparseVec{Dim: 4, Indices: []uint32{0}, Values: []float32{1}},
		ColBERTTokens: []float32{1, 0, 0, 0},
		TopK:          5,
	}
	if hits, err := eng1.SearchInto(q, sc); err != nil || len(hits) != 0 {
		t.Fatalf("typed-nil eng1 SearchInto = (%v, %v), want ([], nil)", hits, err)
	}
	if hits, err := eng2.SearchInto(q, sc); err != nil || len(hits) != 0 {
		t.Fatalf("typed-nil eng2 SearchInto = (%v, %v), want ([], nil)", hits, err)
	}

	// P2: Nil-safe SealedColBERTAdapter methods + tombstone-aware ResolveOrdinal.
	if _, err := nilColV2.RerankInto([]float32{1, 0}, []uint64{1}, 1, nil); !errors.Is(err, storeio.ErrSealedClosed) {
		t.Fatalf("nil adapter RerankInto err = %v, want ErrSealedClosed", err)
	}
	emptyAdapter := &SealedColBERTAdapter{}
	if _, _, err := emptyAdapter.RerankFilteredInto([]float32{1, 0}, []uint64{1}, 1, nil, nil, nil); !errors.Is(err, storeio.ErrSealedClosed) {
		t.Fatalf("empty adapter RerankFilteredInto err = %v, want ErrSealedClosed", err)
	}
	if _, ok := nilColV2.ResolveOrdinal(0); ok {
		t.Fatal("nil adapter ResolveOrdinal returned ok=true")
	}

	// Build both identity and non-identity sealed ColBERT indexes with tombstones.
	for _, identity := range []bool{true, false} {
		rng := rand.New(rand.NewSource(3131))
		colIdx, err := colbert.New(colbert.Config{Dim: 16, Quantization: colbert.QuantSQ8})
		if err != nil {
			t.Fatal(err)
		}
		for i := 0; i < 20; i++ {
			id := uint64(i)
			if !identity {
				id = uint64(1000 + 7*i)
			}
			if err := colIdx.Insert(id, pushdownUnitTokens(rng, 4, 16)); err != nil {
				t.Fatal(err)
			}
		}
		delID := uint64(5)
		liveID := uint64(6)
		if !identity {
			delID = uint64(1000 + 7*5)
			liveID = uint64(1000 + 7*6)
		}
		colIdx.Delete(delID)

		p := filepath.Join(t.TempDir(), fmt.Sprintf("col_%v.vcolb2", identity))
		if err := colbert.SealV2(p, colIdx, colbert.WithSealGeneration(1)); err != nil {
			t.Fatal(err)
		}
		sv2, err := colbert.OpenSealedV2(p)
		if err != nil {
			t.Fatal(err)
		}
		adapter := NewSealedColBERTAdapter(sv2)
		if _, ok := adapter.ResolveOrdinal(delID); ok {
			t.Fatalf("identity=%v: tombstoned doc %d resolved as live", identity, delID)
		}
		if ord, ok := adapter.ResolveOrdinal(liveID); !ok || ord != 6 {
			t.Fatalf("identity=%v: live doc %d resolved to (%d, %v), want (6, true)", identity, liveID, ord, ok)
		}
		_ = adapter.Close()
	}
}

func TestOrdinalSpaceLazyInitAndZeroMapIdentity(t *testing.T) {
	fix := buildPushdownFixture(t, 120)
	defer fix.cleanup()

	eng := NewEngine(fix.sealedEngine.Dense, fix.sealedEngine.Sparse, fix.sealedEngine.Text, fix.sealedEngine.ColBERT)
	if eng.Ordinals == nil {
		t.Fatal("NewEngine returned nil Ordinals")
	}
	// Before any FilterSet / ordinal lookup, OrdinalSpace must stay lazy (uninitialized).
	if eng.Ordinals.dense == nil || eng.Ordinals.count != 0 || eng.Ordinals.idToOrd != nil {
		t.Fatalf("OrdinalSpace initialized eagerly at NewEngine: count=%d dense=%v mapLen=%d",
			eng.Ordinals.count, eng.Ordinals.dense != nil, eng.Ordinals.idToOrd.len())
	}

	// Unfiltered SearchInto must NOT trigger OrdinalSpace initialization.
	sc := NewSearchScratch()
	if hits, err := eng.SearchInto(&Query{
		Dense:   fix.targetDense,
		DenseEf: 32,
		Sparse:  fix.targetSparse,
		TopK:    5,
	}, sc); err != nil || len(hits) != 5 {
		t.Fatalf("unfiltered SearchInto: len=%d err=%v", len(hits), err)
	}
	if eng.Ordinals.dense == nil || eng.Ordinals.count != 0 {
		t.Fatal("unfiltered SearchInto eagerly initialized OrdinalSpace")
	}

	// First FilterSet query lazily initializes OrdinalSpace in identity mode with ZERO map allocation.
	fs := filterset.NewFull(uint32(fix.numDocs))
	if hits, err := eng.SearchInto(&Query{
		Dense:     fix.targetDense,
		DenseEf:   32,
		Sparse:    fix.targetSparse,
		BM25Query: &fix.layeredQuery,
		FilterSet: fs,
		TopK:      5,
	}, sc); err != nil || len(hits) != 5 {
		t.Fatalf("filtered SearchInto: len=%d err=%v", len(hits), err)
	}
	if !eng.Ordinals.Identity() || eng.Ordinals.Count() != uint32(fix.numDocs) {
		t.Fatalf("post-init OrdinalSpace = (identity=%v, count=%d), want (true, %d)",
			eng.Ordinals.Identity(), eng.Ordinals.Count(), fix.numDocs)
	}
	if eng.Ordinals.idToOrd != nil {
		t.Fatalf("identity OrdinalSpace allocated O(N) idToOrd map of len %d, want nil", eng.Ordinals.idToOrd.len())
	}
	if eng.Ordinals.dense != nil || eng.Ordinals.sparse != nil || eng.Ordinals.colbert != nil || eng.Ordinals.text != nil {
		t.Fatal("OrdinalSpace retained sidecar pointers after lazy build completed")
	}
}

func TestOrdinalSpaceColBERTRealTombstonesAndTextReAdd(t *testing.T) {
	const (
		denseDim   = 16
		sparseDim  = 64
		colbertDim = 16
		nTok       = 4
	)

	// P1-A: Sealed ColBERT as SOLE vector sidecar + 1 tombstone + text-only tail docs + FilterSet.
	t.Run("P1-A_ColBERTSoleVectorWithTombstoneAndTextTail", func(t *testing.T) {
		rng := rand.New(rand.NewSource(4101))
		colIdx, err := colbert.New(colbert.Config{Dim: colbertDim, Quantization: colbert.QuantSQ8})
		if err != nil {
			t.Fatal(err)
		}
		textIdx := tin.NewIndex()
		var tok4 []float32
		for i := 0; i < 10; i++ {
			toks := pushdownUnitTokens(rng, nTok, colbertDim)
			if i == 4 {
				tok4 = toks
			}
			if err := colIdx.Insert(uint64(i), toks); err != nil {
				t.Fatal(err)
			}
			textIdx.Add(tin.DocID(i), fmt.Sprintf("signal common doc_%d", i))
		}
		// Tombstone doc 3 in both ColBERT and text.
		colIdx.Delete(3)
		textIdx.Remove(tin.DocID(3))
		// Add pure text-only tail docs beyond ColBERT ordinal space.
		textIdx.Add(tin.DocID(500), "signal tailalpha unique500")
		textIdx.Add(tin.DocID(501), "signal tailbeta unique501")
		textIdx.Seal()

		p := filepath.Join(t.TempDir(), "p1a.vcolb2")
		if err := colbert.SealV2(p, colIdx, colbert.WithSealGeneration(1)); err != nil {
			t.Fatal(err)
		}
		sv2, err := colbert.OpenSealedV2(p)
		if err != nil {
			t.Fatal(err)
		}
		adapter := NewSealedColBERTAdapter(sv2)
		defer func() { _ = adapter.Close() }()

		eng := NewEngine(nil, nil, textIdx, adapter)
		if err := eng.Ordinals.Err(); err != nil {
			t.Fatalf("Ordinals.Err() = %v, want nil", err)
		}
		if _, ok := eng.Ordinals.ResolveOrdinal(3); ok {
			t.Fatal("tombstoned ColBERT doc 3 resolved as live")
		}
		ord4, ok4 := eng.Ordinals.ResolveOrdinal(4)
		ord500, ok500 := eng.Ordinals.ResolveOrdinal(500)
		ord501, ok501 := eng.Ordinals.ResolveOrdinal(501)
		if !ok4 || ord4 != 4 || !ok500 || ord500 != 10 || !ok501 || ord501 != 11 {
			t.Fatalf("ordinals got doc4=(%d,%v) doc500=(%d,%v) doc501=(%d,%v), want (4,true),(10,true),(11,true)",
				ord4, ok4, ord500, ok500, ord501, ok501)
		}
		fs := filterset.New(eng.Ordinals.Count())
		fs.Set(ord500)
		fs.Set(ord4)

		qText := textIdx.ParseNaturalQuery("signal")
		sc := NewSearchScratch()
		hits, err := eng.SearchInto(&Query{
			BM25Query:     &qText,
			ColBERTTokens: tok4[:2*colbertDim],
			FilterSet:     fs,
			TopK:          5,
		}, sc)
		if err != nil {
			t.Fatalf("SearchInto: %v", err)
		}
		if len(hits) != 1 || hits[0].DocID != 4 {
			t.Fatalf("ColBERT-reranked filtered hits = %+v, want [doc 4]", hits)
		}
		hitsNoCol, err := eng.SearchInto(&Query{
			BM25Query: &qText,
			FilterSet: fs,
			TopK:      5,
		}, sc)
		if err != nil {
			t.Fatalf("SearchInto text-only: %v", err)
		}
		got := make(map[uint64]bool, len(hitsNoCol))
		for _, h := range hitsNoCol {
			got[h.DocID] = true
		}
		if len(got) != 2 || !got[4] || !got[500] || got[3] || got[501] {
			t.Fatalf("filtered hits = %+v, want exactly {4, 500}", hitsNoCol)
		}
	})

	// P1-B.1: Sealed ColBERT longest + delete doc 5 then re-add doc 5 -> Ordinals.Err()==nil and FilterSet selects live re-added ordinal.
	t.Run("P1-B.1_ColBERTLongestDeleteReAdd", func(t *testing.T) {
		rng := rand.New(rand.NewSource(4102))
		colIdx, err := colbert.New(colbert.Config{Dim: colbertDim, Quantization: colbert.QuantSQ8})
		if err != nil {
			t.Fatal(err)
		}
		textIdx := tin.NewIndex()
		for i := 0; i < 10; i++ {
			if err := colIdx.Insert(uint64(i), pushdownUnitTokens(rng, nTok, colbertDim)); err != nil {
				t.Fatal(err)
			}
			textIdx.Add(tin.DocID(i), fmt.Sprintf("signal doc_%d", i))
		}
		colIdx.Delete(5)
		textIdx.Remove(tin.DocID(5))
		tok5New := pushdownUnitTokens(rng, nTok, colbertDim)
		if err := colIdx.Insert(5, tok5New); err != nil {
			t.Fatal(err)
		}
		textIdx.Add(tin.DocID(5), "signal readdedfive")
		textIdx.Seal()

		p := filepath.Join(t.TempDir(), "p1b1.vcolb2")
		if err := colbert.SealV2(p, colIdx, colbert.WithSealGeneration(1)); err != nil {
			t.Fatal(err)
		}
		sv2, err := colbert.OpenSealedV2(p)
		if err != nil {
			t.Fatal(err)
		}
		adapter := NewSealedColBERTAdapter(sv2)
		defer func() { _ = adapter.Close() }()

		eng := NewEngine(nil, nil, textIdx, adapter)
		if err := eng.Ordinals.Err(); err != nil {
			t.Fatalf("Ordinals.Err() = %v, want nil", err)
		}
		ord5, ok := eng.Ordinals.ResolveOrdinal(5)
		if !ok || ord5 != 10 {
			t.Fatalf("re-added doc 5 ResolveOrdinal = (%d, %v), want (10, true)", ord5, ok)
		}
		if adapterOrd, aok := adapter.ResolveOrdinal(5); !aok || adapterOrd != 10 {
			t.Fatalf("adapter.ResolveOrdinal(5) = (%d, %v), want (10, true)", adapterOrd, aok)
		}

		fs := filterset.New(eng.Ordinals.Count())
		fs.Set(ord5)
		qText := textIdx.ParseNaturalQuery("signal")
		sc := NewSearchScratch()
		hits, err := eng.SearchInto(&Query{
			BM25Query:     &qText,
			ColBERTTokens: tok5New[:2*colbertDim],
			FilterSet:     fs,
			TopK:          5,
		}, sc)
		if err != nil || len(hits) != 1 || hits[0].DocID != 5 {
			t.Fatalf("filtered SearchInto re-added doc 5 = (%+v, %v), want [doc 5]", hits, err)
		}
	})

	// P1-B.2: Sealed ColBERT strictly longer than dense & sparse + shared delete on prefix -> Ordinals.Err()==nil;
	// mismatched tombstone ordinal with identical tombstone count -> ErrOrdinalSpaceMismatch!
	t.Run("P1-B.2_ColBERTStrictlyLongerSharedPrefixDelete", func(t *testing.T) {
		rng := rand.New(rand.NewSource(4103))
		denseIdx, err := hnsw.New(hnsw.Config{Dim: denseDim, Metric: hnsw.MetricCosine})
		if err != nil {
			t.Fatal(err)
		}
		sparseIdx, err := sparsevec.NewIndex(sparsevec.Config{Dim: sparseDim, Quantization: sparsevec.QuantU16})
		if err != nil {
			t.Fatal(err)
		}
		colIdx, err := colbert.New(colbert.Config{Dim: colbertDim, Quantization: colbert.QuantSQ8})
		if err != nil {
			t.Fatal(err)
		}
		colBad, err := colbert.New(colbert.Config{Dim: colbertDim, Quantization: colbert.QuantSQ8})
		if err != nil {
			t.Fatal(err)
		}
		for i := 0; i < 12; i++ {
			toks := pushdownUnitTokens(rng, nTok, colbertDim)
			if err := colIdx.Insert(uint64(i), toks); err != nil {
				t.Fatal(err)
			}
			if err := colBad.Insert(uint64(i), toks); err != nil {
				t.Fatal(err)
			}
			if i < 8 {
				if err := denseIdx.Insert(uint64(i), pushdownUnitVec(rng, denseDim)); err != nil {
					t.Fatal(err)
				}
				if err := sparseIdx.Insert(uint64(i), pushdownSparseVec(rng, sparseDim, 4)); err != nil {
					t.Fatal(err)
				}
			}
		}
		// Shared delete on prefix doc 3 across all three vector sidecars.
		denseIdx.Delete(3)
		sparseIdx.Delete(3)
		colIdx.Delete(3)
		// Divergent delete (same count 1, wrong ordinal 4) on colBad.
		colBad.Delete(4)

		dir := t.TempDir()
		pGood := filepath.Join(dir, "good.vcolb2")
		pBad := filepath.Join(dir, "bad.vcolb2")
		if err := colbert.SealV2(pGood, colIdx, colbert.WithSealGeneration(1)); err != nil {
			t.Fatal(err)
		}
		if err := colbert.SealV2(pBad, colBad, colbert.WithSealGeneration(1)); err != nil {
			t.Fatal(err)
		}
		svGood, err := colbert.OpenSealedV2(pGood)
		if err != nil {
			t.Fatal(err)
		}
		adGood := NewSealedColBERTAdapter(svGood)
		defer func() { _ = adGood.Close() }()
		svBad, err := colbert.OpenSealedV2(pBad)
		if err != nil {
			t.Fatal(err)
		}
		adBad := NewSealedColBERTAdapter(svBad)
		defer func() { _ = adBad.Close() }()

		engGood := NewEngine(denseIdx, sparseIdx, nil, adGood)
		if err := engGood.Ordinals.Err(); err != nil {
			t.Fatalf("shared prefix delete Ordinals.Err() = %v, want nil", err)
		}
		if engGood.Ordinals.Count() != 12 {
			t.Fatalf("Count() = %d, want 12", engGood.Ordinals.Count())
		}
		if _, ok := engGood.Ordinals.ResolveOrdinal(3); ok {
			t.Fatal("shared deleted doc 3 resolved as live")
		}
		if ord, ok := engGood.Ordinals.ResolveOrdinal(11); !ok || ord != 11 {
			t.Fatalf("ColBERT tail doc 11 ResolveOrdinal = (%d, %v), want (11, true)", ord, ok)
		}

		engBad := NewEngine(denseIdx, sparseIdx, nil, adBad)
		if err := engBad.Ordinals.Err(); !errors.Is(err, ErrOrdinalSpaceMismatch) {
			t.Fatalf("divergent tombstone ordinal Ordinals.Err() = %v, want ErrOrdinalSpaceMismatch", err)
		}
	})

	// P1-B.3: Add({5, Dense, Text}), Delete(5), Add({5, Text}) -> Ordinals.Err()==nil and doc 5 receives a canonical tail ordinal.
	for _, tc := range []struct {
		name     string
		idOffset uint64
		idStep   uint64
	}{
		{name: "P1-B.3_IdentityBase_DeleteDenseReAddTextOnly", idOffset: 0, idStep: 1},
		{name: "P1-B.3_NonIdentityBase_DeleteDenseReAddTextOnly", idOffset: 1000, idStep: 7},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rng := rand.New(rand.NewSource(4104))
			denseIdx, err := hnsw.New(hnsw.Config{Dim: denseDim, Metric: hnsw.MetricCosine})
			if err != nil {
				t.Fatal(err)
			}
			textIdx := tin.NewIndex()
			const baseN = 10
			var doc5Vec []float32
			for i := 0; i < baseN; i++ {
				id := tc.idOffset + uint64(i)*tc.idStep
				v := pushdownUnitVec(rng, denseDim)
				if i == 5 {
					doc5Vec = v
				}
				if err := denseIdx.Insert(id, v); err != nil {
					t.Fatal(err)
				}
				textIdx.Add(tin.DocID(id), fmt.Sprintf("signal base_%d", i))
			}
			id5 := tc.idOffset + 5*tc.idStep
			denseIdx.Delete(id5)
			textIdx.Remove(tin.DocID(id5))
			// Re-add id5 as text-only (absent/tombstoned in dense).
			textIdx.Add(tin.DocID(id5), "signal readdedtextonly")
			textIdx.Seal()

			eng := NewEngine(denseIdx, nil, textIdx, nil)
			if err := eng.Ordinals.Err(); err != nil {
				t.Fatalf("Ordinals.Err() = %v, want nil", err)
			}
			ord5, ok := eng.Ordinals.ResolveOrdinal(id5)
			if !ok || ord5 != baseN {
				t.Fatalf("re-added text-only doc %d ResolveOrdinal = (%d, %v), want (%d, true)", id5, ord5, ok, baseN)
			}
			if eng.Ordinals.Identity() || eng.Ordinals.TinResolver() == nil {
				t.Fatal("expected non-identity OrdinalSpace with non-nil TinResolver after text-only re-add")
			}

			fs := filterset.New(eng.Ordinals.Count())
			fs.Set(ord5)
			qText := textIdx.ParseNaturalQuery("signal")
			sc := NewSearchScratch()
			hits, err := eng.SearchInto(&Query{
				Dense:     doc5Vec,
				DenseEf:   32,
				BM25Query: &qText,
				FilterSet: fs,
				TopK:      5,
			}, sc)
			if err != nil || len(hits) != 1 || hits[0].DocID != id5 {
				t.Fatalf("SearchInto with FilterSet on text-only re-add = (%+v, %v), want [%d]", hits, err, id5)
			}
		})
	}
}
