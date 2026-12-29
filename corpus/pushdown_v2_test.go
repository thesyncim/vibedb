package corpus

import (
	"errors"
	"fmt"
	"math"
	"math/rand"
	"os"
	"path/filepath"
	"testing"

	"github.com/thesyncim/vibegraph/graph"
)

type panicNilCloser struct{}

func (p *panicNilCloser) Close() error {
	if p == nil {
		panic("Close called on typed-nil pointer")
	}
	return nil
}

func TestMaybePtrCloserNilGuardsTypedNil(t *testing.T) {
	var typedNil *panicNilCloser
	if c := maybePtrCloser(typedNil); c != nil {
		t.Fatalf("maybePtrCloser(typedNil) = %T (%v), want nil", c, c)
	}
	nonNil := &panicNilCloser{}
	c := maybePtrCloser(nonNil)
	if c == nil {
		t.Fatal("maybePtrCloser(nonNil) = nil, want non-nil io.Closer")
	}
	if err := c.Close(); err != nil {
		t.Fatalf("nonNil Close: %v", err)
	}
}

func TestSealedV2RoundTripFilterSetExtraListsAndPolishes(t *testing.T) {
	const (
		numDocs    = 160
		denseDim   = 64
		colbertDim = 32
		nDocTok    = 8
		nQueryTok  = 4
		sparseDim  = uint32(2048)
		targetOrd  = uint32(37)
	)
	rng := rand.New(rand.NewSource(202612))

	unitVec := func(dim int) []float32 {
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
	unitToks := func(nTok, dim int) []float32 {
		out := make([]float32, nTok*dim)
		for i := 0; i < nTok; i++ {
			copy(out[i*dim:(i+1)*dim], unitVec(dim))
		}
		return out
	}
	sparseVec := func(nnz int) SparseVector {
		step := int(sparseDim) / nnz
		idx := make([]uint32, nnz)
		val := make([]float32, nnz)
		for i := 0; i < nnz; i++ {
			idx[i] = uint32(i*step + rng.Intn(step))
			val[i] = float32(0.2 + rng.Float64()*2.0)
		}
		return SparseVector{Dim: sparseDim, Indices: idx, Values: val}
	}

	targetDense := unitVec(denseDim)
	targetSparse := sparseVec(16)
	targetColBERT := unitToks(nDocTok, colbertDim)

	day2020, err := DaysFromDate(2020, 1, 1)
	if err != nil {
		t.Fatal(err)
	}
	day2025, err := DaysFromDate(2025, 1, 1)
	if err != nil {
		t.Fatal(err)
	}
	targetRange, err := DateRangeFromDays(day2020, day2025)
	if err != nil {
		t.Fatal(err)
	}

	b, err := NewBuilder(BuildOptions{
		Generation: 1000,
		Dense: &DenseOptions{
			Dim:             denseDim,
			Metric:          MetricCosine,
			Quantization:    DenseQuantSQ8,
			M:               16,
			EfConstruction:  64,
			EfSearch:        48,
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
		Text:  &TextOptions{},
		Range: &RangeOptions{InitialCapacity: numDocs},
	})
	if err != nil {
		t.Fatalf("NewBuilder: %v", err)
	}

	for i := 0; i < numDocs; i++ {
		doc := Document{
			ID:            uint64(i),
			Text:          fmt.Sprintf("distributed storage router telemetry bucket_%d", i%9),
			Dense:         unitVec(denseDim),
			Sparse:        sparseVec(16),
			ColBERTTokens: unitToks(nDocTok, colbertDim),
		}
		if uint32(i) == targetOrd {
			doc.Text = "photonic optical resonator waveguide cavity"
			doc.Dense = targetDense
			doc.Sparse = targetSparse
			doc.ColBERTTokens = targetColBERT
			doc.HasDateRange = true
			doc.DateRange = targetRange
		}
		if err := b.Add(doc); err != nil {
			t.Fatalf("Add(%d): %v", i, err)
		}
	}

	memSnap, err := b.Build()
	if err != nil {
		t.Fatalf("Build: %v", err)
	}
	defer func() { _ = memSnap.Close() }()

	// Polish #2: Graph() on nil-graph snapshot with Generation >= 256 returns cached View.
	if g := memSnap.Graph(); g == nil || g.Generation() != 1000 || g.NodeCount() != 0 {
		t.Fatalf("memSnap.Graph() = %v (gen=%d), want non-nil EmptyReader gen=1000", g, g.Generation())
	}

	// Persist as Sealed V2 directory (VHNSW002, VSPV002, VCOLB002, tinF, range).
	v2Dir := filepath.Join(t.TempDir(), "gen1000-v2")
	if err := memSnap.SaveDirWithOptions(v2Dir, SaveOptions{
		SealedV2:      true,
		TierACount:    numDocs,
		HasTierACount: true,
	}); err != nil {
		t.Fatalf("SaveDirWithOptions(SealedV2): %v", err)
	}

	for _, name := range []string{denseV2Filename, sparseV2Filename, colbertV2Filename, textStreamFilename, rangeFilename, manifestFilename} {
		if _, err := os.Stat(filepath.Join(v2Dir, name)); err != nil {
			t.Fatalf("expected sealed v2 sidecar %s: %v", name, err)
		}
	}

	// Re-saving into v2 dir must fail closed with ErrDirNotEmpty.
	if err := memSnap.SaveDirWithOptions(v2Dir, SaveOptions{SealedV2: true}); !errors.Is(err, ErrDirNotEmpty) {
		t.Fatalf("re-SaveDirWithOptions err = %v, want ErrDirNotEmpty", err)
	}

	// Polish #3: Mismatched opts.Graph generation on OpenDir returns ErrInvalidConfig.
	wrongGraph, _ := graph.NewMemoryBuilder(777).Build()
	if _, err := OpenDir(v2Dir, OpenOptions{Graph: wrongGraph}); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("OpenDir mismatched graph err = %v, want ErrInvalidConfig", err)
	}
	_ = wrongGraph.Close()

	// Open with matching graph and sealed v2 options.
	goodGraph, _ := graph.NewMemoryBuilder(1000).Build()
	v2Snap, err := OpenDir(v2Dir, OpenOptions{
		Graph:            goodGraph,
		VerifyFullSHA256: true,
		Prewarm:          true,
	})
	if err != nil {
		_ = goodGraph.Close()
		t.Fatalf("OpenDir(v2): %v", err)
	}
	defer func() { _ = v2Snap.Close() }()

	st := v2Snap.Stats()
	if st.Generation != 1000 || !st.HasDense || st.DenseDocs != numDocs ||
		!st.HasSparse || st.SparseDocs != numDocs ||
		!st.HasText || st.TextDocs != numDocs ||
		!st.HasColBERT || st.ColBERTDocs != numDocs ||
		!st.HasRange || st.RangeDocs != 1 || !st.HasGraph {
		t.Fatalf("unexpected v2 Stats: %+v", st)
	}

	// Polish #4: TextQuery uses lightweight identity token; cross-snapshot use returns ErrTextQueryMismatch.
	memTQ, err := memSnap.ParseTextQuery("photonic OR telemetry")
	if err != nil {
		t.Fatalf("memSnap.ParseTextQuery: %v", err)
	}
	v2TQ, err := v2Snap.ParseTextQuery("photonic OR telemetry")
	if err != nil {
		t.Fatalf("v2Snap.ParseTextQuery: %v", err)
	}
	if _, err := v2Snap.Search(&Query{ParsedText: &memTQ, TopK: 5}); !errors.Is(err, ErrTextQueryMismatch) {
		t.Fatalf("cross-snapshot ParsedText err = %v, want ErrTextQueryMismatch", err)
	}
	if _, err := v2Snap.SearchTextInto(&TextSearchQuery{Query: memTQ, TopK: 5}, nil); !errors.Is(err, ErrTextQueryMismatch) {
		t.Fatalf("cross-snapshot SearchTextInto err = %v, want ErrTextQueryMismatch", err)
	}

	// FilterSet + ExtraLists end-to-end parity between memSnap and v2Snap.
	fs := NewFilterSet(numDocs)
	for ord := uint32(0); ord < numDocs; ord += 2 {
		fs.Set(ord)
	}
	fs.Set(targetOrd)

	extraLists := [][]SearchResult{
		{
			{DocID: uint64(targetOrd), Score: 5.0},
			{DocID: 10, Score: 4.0},
			{DocID: 11, Score: 99.0}, // excluded by fs (odd != targetOrd)
		},
	}

	qMem := &Query{
		Dense:         targetDense,
		DenseEf:       48,
		Sparse:        targetSparse,
		ParsedText:    &memTQ,
		ColBERTTokens: targetColBERT[:nQueryTok*colbertDim],
		ExtraLists:    extraLists,
		ExtraWeights:  []float32{2.0},
		FilterSet:     fs,
		DenseK:        24,
		SparseK:       24,
		TextK:         24,
		RerankK:       24,
		TopK:          8,
		Weights:       ScoringWeights{Dense: 1, Sparse: 1, Text: 1, ColBERT: 0.4},
	}
	qV2 := *qMem
	qV2.ParsedText = &v2TQ

	scMem := NewSearchScratch()
	scV2 := NewSearchScratch()

	hitsMem, err := memSnap.SearchInto(qMem, scMem)
	if err != nil || len(hitsMem) != 8 || hitsMem[0].DocID != uint64(targetOrd) {
		t.Fatalf("memSnap SearchInto = (%+v, %v), want top %d", hitsMem, err, targetOrd)
	}
	hitsV2, err := v2Snap.SearchInto(&qV2, scV2)
	if err != nil || len(hitsV2) != 8 || hitsV2[0].DocID != uint64(targetOrd) {
		t.Fatalf("v2Snap SearchInto = (%+v, %v), want top %d", hitsV2, err, targetOrd)
	}
	for i := range hitsMem {
		if !fs.Has(uint32(hitsV2[i].DocID)) {
			t.Fatalf("v2Snap returned disallowed ordinal %d", hitsV2[i].DocID)
		}
		if hitsMem[i].DocID != hitsV2[i].DocID || math.Abs(float64(hitsMem[i].Score-hitsV2[i].Score)) > 1e-4 {
			t.Fatalf("mem vs v2 mismatch at rank %d: mem=%+v v2=%+v", i, hitsMem[i], hitsV2[i])
		}
	}

	// Single-signal FilterSet queries on v2Snap.
	dHits, err := v2Snap.SearchDenseInto(&DenseQuery{Vector: targetDense, TopK: 5, Ef: 48, FilterSet: fs}, scV2)
	if err != nil || len(dHits) != 5 || dHits[0].DocID != uint64(targetOrd) {
		t.Fatalf("v2 SearchDenseInto = (%+v, %v)", dHits, err)
	}
	sHits, err := v2Snap.SearchSparseInto(&SparseQuery{Vector: targetSparse, TopK: 5, FilterSet: fs}, scV2)
	if err != nil || len(sHits) != 5 || sHits[0].DocID != uint64(targetOrd) {
		t.Fatalf("v2 SearchSparseInto = (%+v, %v)", sHits, err)
	}
	tHits, err := v2Snap.SearchTextInto(&TextSearchQuery{Query: v2TQ, TopK: 5, FilterSet: fs}, scV2)
	if err != nil || len(tHits) != 5 || tHits[0].DocID != uint64(targetOrd) {
		t.Fatalf("v2 SearchTextInto = (%+v, %v)", tHits, err)
	}
	cHits, err := v2Snap.RerankColBERTInto(&ColBERTQuery{
		QueryTokens:     targetColBERT[:nQueryTok*colbertDim],
		CandidateDocIDs: []uint64{1, 2, uint64(targetOrd), 11, 20},
		TopK:            3,
		FilterSet:       fs,
	}, scV2)
	if err != nil || len(cHits) != 3 || cHits[0].DocID != uint64(targetOrd) {
		t.Fatalf("v2 RerankColBERTInto = (%+v, %v)", cHits, err)
	}
	for _, h := range cHits {
		if !fs.Has(uint32(h.DocID)) {
			t.Fatalf("v2 RerankColBERTInto returned filtered-out doc %d", h.DocID)
		}
	}

	// Verify tampering a sealed v2 sidecar fails OpenDir cleanly and unwinds earlier mappings.
	tamperDir := filepath.Join(t.TempDir(), "tamper-v2")
	if err := memSnap.SaveDirWithOptions(tamperDir, SaveOptions{SealedV2: true}); err != nil {
		t.Fatal(err)
	}
	colPath := filepath.Join(tamperDir, colbertV2Filename)
	rawCol, err := os.ReadFile(colPath)
	if err != nil {
		t.Fatal(err)
	}
	rawCol[len(rawCol)-1] ^= 0xff
	if err := os.WriteFile(colPath, rawCol, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := OpenDir(tamperDir, OpenOptions{}); !errors.Is(err, ErrCorruptManifest) {
		t.Fatalf("tampered v2 OpenDir err = %v, want ErrCorruptManifest", err)
	}
}

func TestCorpusCanonicalOrdinalSpaceSparseIDsPartialSignalsAndGenerationBinding(t *testing.T) {
	rng := rand.New(rand.NewSource(4411))
	const (
		baseDocs   = 80
		denseDim   = 24
		colbertDim = 16
		nDocTok    = 4
		nQueryTok  = 2
		sparseDim  = uint32(128)
	)

	makeVec := func() []float32 {
		v := make([]float32, denseDim)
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
	makeToks := func(n int) []float32 {
		out := make([]float32, n*colbertDim)
		for tok := 0; tok < n; tok++ {
			var sum float64
			for j := 0; j < colbertDim; j++ {
				x := rng.NormFloat64()
				out[tok*colbertDim+j] = float32(x)
				sum += x * x
			}
			inv := float32(1.0 / math.Sqrt(sum))
			for j := 0; j < colbertDim; j++ {
				out[tok*colbertDim+j] *= inv
			}
		}
		return out
	}

	b, err := NewBuilder(BuildOptions{
		Generation: 10,
		Dense:      &DenseOptions{Dim: denseDim, Metric: MetricCosine, Quantization: DenseQuantSQ8, M: 16, EfConstruction: 48, EfSearch: 32, InitialCapacity: baseDocs + 4},
		Sparse:     &SparseOptions{Dim: sparseDim, Quantization: SparseQuantU16, InitialCapacity: baseDocs + 4},
		ColBERT:    &ColBERTOptions{Dim: colbertDim, Quantization: ColBERTQuantSQ8, InitialDocs: baseDocs + 4, InitialTokens: (baseDocs + 4) * nDocTok},
		Text:       &TextOptions{},
	})
	if err != nil {
		t.Fatal(err)
	}

	// Sparse non-identity DocIDs with non-zero upper 32-bit keys: (1<<33) + 1000 + 7*i.
	const idBase uint64 = (uint64(1) << 33) + 1000
	var targetDense []float32
	var targetSparse SparseVector
	var targetCol []float32
	targetID := idBase + 7*15
	deletedID := idBase + 7*10
	for i := 0; i < baseDocs; i++ {
		id := idBase + uint64(7*i)
		dv := makeVec()
		sv := SparseVector{Dim: sparseDim, Indices: []uint32{uint32(i % 16), uint32(32 + i%16)}, Values: []float32{1.5, 0.8}}
		cv := makeToks(nDocTok)
		txt := fmt.Sprintf("telemetry radar signal bucket_%d", i%8)
		if id == targetID {
			targetDense = append([]float32(nil), dv...)
			targetSparse = SparseVector{Dim: sparseDim, Indices: []uint32{uint32(i % 16), uint32(32 + i%16)}, Values: []float32{1.5, 0.8}}
			targetCol = append([]float32(nil), cv...)
			txt = "telemetry radar signal targetbeacon"
		}
		if err := b.Add(Document{ID: id, Dense: dv, Sparse: sv, ColBERTTokens: cv, Text: txt}); err != nil {
			t.Fatal(err)
		}
	}
	// Delete several docs (tombstones!).
	if err := b.Delete(deletedID); err != nil {
		t.Fatal(err)
	}
	// Add a dense-only doc at the vector tail and a pure text-only doc beyond the vector prefix.
	denseOnlyID := idBase + 900001
	if err := b.Add(Document{ID: denseOnlyID, Dense: makeVec()}); err != nil {
		t.Fatal(err)
	}
	textOnlyID := idBase + 900042
	if err := b.Add(Document{ID: textOnlyID, Text: "telemetry radar signal highbitonly"}); err != nil {
		t.Fatal(err)
	}

	memSnap, err := b.Build()
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = memSnap.Close() }()

	v2Dir := filepath.Join(t.TempDir(), "sparse-ids-v2")
	if err := memSnap.SaveDirWithOptions(v2Dir, SaveOptions{SealedV2: true}); err != nil {
		t.Fatal(err)
	}
	v2Snap, err := OpenDir(v2Dir, OpenOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = v2Snap.Close() }()

	for _, tc := range []struct {
		name string
		snap *Snapshot
	}{
		{"in_memory", memSnap},
		{"sealed_v2", v2Snap},
	} {
		t.Run(tc.name, func(t *testing.T) {
			snap := tc.snap
			if _, ok := snap.OrdinalOf(deletedID); ok {
				t.Fatalf("tombstoned doc %d resolved as live", deletedID)
			}
			if _, ok := snap.OrdinalOf(999999999); ok {
				t.Fatal("unknown doc resolved as live")
			}
			if _, ok := snap.OrdinalOf(denseOnlyID); !ok {
				t.Fatal("dense-only doc failed OrdinalOf")
			}
			if _, ok := snap.OrdinalOf(textOnlyID); !ok {
				t.Fatal("high-bit text-only doc failed OrdinalOf")
			}

			// Allowlist of sparse non-identity DocIDs including targetID, denseOnlyID, textOnlyID,
			// PLUS deletedID and an unknown doc (both must be ignored).
			allowedIDs := []uint64{targetID, idBase + 7*2, idBase + 7*4, idBase + 7*6, idBase + 7*8, denseOnlyID, textOnlyID, deletedID, 888888}
			allowedSet := map[uint64]bool{
				targetID: true, idBase + 7*2: true, idBase + 7*4: true,
				idBase + 7*6: true, idBase + 7*8: true,
				denseOnlyID: true, textOnlyID: true,
			}
			fs, err := snap.NewFilterSetForDocIDs(allowedIDs)
			if err != nil {
				t.Fatalf("NewFilterSetForDocIDs: %v", err)
			}
			if fs.Popcount() != len(allowedSet) {
				t.Fatalf("FilterSet popcount = %d, want %d", fs.Popcount(), len(allowedSet))
			}

			tq, err := snap.ParseTextQuery("telemetry OR targetbeacon OR highbitonly")
			if err != nil {
				t.Fatal(err)
			}
			sc := NewSearchScratch()
			// Pass tombstoned + unknown + disallowed DocIDs inside ExtraLists; all must be rejected.
			hits, err := snap.SearchInto(&Query{
				Dense:         targetDense,
				DenseEf:       32,
				Sparse:        targetSparse,
				ParsedText:    &tq,
				ColBERTTokens: targetCol[:nQueryTok*colbertDim],
				ExtraLists: [][]SearchResult{{
					{DocID: deletedID, Score: 100},
					{DocID: 999999999, Score: 99},
					{DocID: idBase + 7*1, Score: 98}, // live but excluded by fs
					{DocID: targetID, Score: 1.0},
				}},
				FilterSet: fs,
				TopK:      10,
			}, sc)
			if err != nil {
				t.Fatalf("SearchInto: %v", err)
			}
			if len(hits) == 0 || hits[0].DocID != targetID {
				t.Fatalf("SearchInto hits = %+v, want top %d", hits, targetID)
			}
			for _, h := range hits {
				if !allowedSet[h.DocID] {
					t.Fatalf("SearchInto returned disallowed/tombstoned docID %d", h.DocID)
				}
			}

			// Text-only high-64-bit doc must be returned when filtered in by canonical FilterSet.
			tqHigh, err := snap.ParseTextQuery("highbitonly")
			if err != nil {
				t.Fatal(err)
			}
			tHits, err := snap.SearchTextInto(&TextSearchQuery{Query: tqHigh, TopK: 5, FilterSet: fs}, sc)
			if err != nil || len(tHits) != 1 || tHits[0].DocID != textOnlyID {
				t.Fatalf("SearchTextInto high-bit doc = (%+v, %v), want [%d]", tHits, err, textOnlyID)
			}
		})
	}

	// P1-2: Passing FilterSet bound to memSnap into v2Snap must fail with ErrFilterSetMismatch.
	fsMem, err := memSnap.NewFilterSetForDocIDs([]uint64{targetID})
	if err != nil {
		t.Fatal(err)
	}
	fsV2, err := v2Snap.NewFilterSetForDocIDs([]uint64{targetID})
	if err != nil {
		t.Fatal(err)
	}
	sc := NewSearchScratch()
	if _, err := v2Snap.SearchInto(&Query{Dense: targetDense, TopK: 3, FilterSet: fsMem}, sc); !errors.Is(err, ErrFilterSetMismatch) {
		t.Fatalf("cross-snapshot SearchInto err = %v, want ErrFilterSetMismatch", err)
	}
	if _, err := v2Snap.SearchDenseInto(&DenseQuery{Vector: targetDense, TopK: 3, FilterSet: fsMem}, sc); !errors.Is(err, ErrFilterSetMismatch) {
		t.Fatalf("cross-snapshot SearchDenseInto err = %v, want ErrFilterSetMismatch", err)
	}
	if _, err := v2Snap.SearchSparseInto(&SparseQuery{Vector: targetSparse, TopK: 3, FilterSet: fsMem}, sc); !errors.Is(err, ErrFilterSetMismatch) {
		t.Fatalf("cross-snapshot SearchSparseInto err = %v, want ErrFilterSetMismatch", err)
	}
	v2TQ, err := v2Snap.ParseTextQuery("telemetry")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := v2Snap.SearchTextInto(&TextSearchQuery{Query: v2TQ, TopK: 3, FilterSet: fsMem}, sc); !errors.Is(err, ErrFilterSetMismatch) {
		t.Fatalf("cross-snapshot SearchTextInto err = %v, want ErrFilterSetMismatch", err)
	}
	if _, err := v2Snap.RerankColBERTInto(&ColBERTQuery{QueryTokens: targetCol[:nQueryTok*colbertDim], CandidateDocIDs: []uint64{targetID}, TopK: 3, FilterSet: fsMem}, sc); !errors.Is(err, ErrFilterSetMismatch) {
		t.Fatalf("cross-snapshot RerankColBERTInto err = %v, want ErrFilterSetMismatch", err)
	}
	// Combining FilterSets from two different snapshots must fail closed on both.
	combined := NewFilterSet(0)
	AndFilterSetsInto(combined, fsMem, fsV2)
	if _, err := v2Snap.SearchDenseInto(&DenseQuery{Vector: targetDense, TopK: 3, FilterSet: combined}, sc); !errors.Is(err, ErrFilterSetMismatch) {
		t.Fatalf("cross-snapshot AND FilterSet err = %v, want ErrFilterSetMismatch", err)
	}
	// Re-binding via SetFilterSetDocIDs restores usability on v2Snap.
	if err := v2Snap.SetFilterSetDocIDs(combined, []uint64{targetID}); err != nil {
		t.Fatalf("SetFilterSetDocIDs: %v", err)
	}
	if hits, err := v2Snap.SearchDenseInto(&DenseQuery{Vector: targetDense, TopK: 3, FilterSet: combined}, sc); err != nil || len(hits) != 1 || hits[0].DocID != targetID {
		t.Fatalf("rebound SetFilterSetDocIDs SearchDenseInto = (%+v, %v)", hits, err)
	}

	// P0-1 fail-closed: incompatible ordinal spaces across Dense and Sparse
	// (doc 10 dense-only -> Dense ord 0 = 10; doc 20 sparse-only -> Sparse ord 0 = 20).
	bBad, err := NewBuilder(BuildOptions{
		Generation: 11,
		Dense:      &DenseOptions{Dim: denseDim, Metric: MetricCosine},
		Sparse:     &SparseOptions{Dim: sparseDim},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := bBad.Add(Document{ID: 10, Dense: makeVec()}); err != nil {
		t.Fatal(err)
	}
	if err := bBad.Add(Document{ID: 20, Sparse: SparseVector{Dim: sparseDim, Indices: []uint32{1}, Values: []float32{1.0}}}); err != nil {
		t.Fatal(err)
	}
	badSnap, err := bBad.Build()
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = badSnap.Close() }()

	// Unfiltered search works normally.
	if hits, err := badSnap.SearchInto(&Query{Dense: targetDense, TopK: 2}, sc); err != nil || len(hits) != 1 {
		t.Fatalf("unfiltered incompatible snapshot search = (%+v, %v)", hits, err)
	}
	// Any FilterSet construction or FilterSet query MUST fail closed with ErrInvalidConfig.
	if _, err := badSnap.NewFilterSet(); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("badSnap.NewFilterSet err = %v, want ErrInvalidConfig", err)
	}
	if _, err := badSnap.NewFilterSetForDocIDs([]uint64{10}); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("badSnap.NewFilterSetForDocIDs err = %v, want ErrInvalidConfig", err)
	}
	unboundFS := NewFullFilterSet(4)
	if _, err := badSnap.SearchInto(&Query{Dense: targetDense, TopK: 2, FilterSet: unboundFS}, sc); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("badSnap SearchInto with FilterSet err = %v, want ErrInvalidConfig", err)
	}
	if _, err := badSnap.SearchDenseInto(&DenseQuery{Vector: targetDense, TopK: 2, FilterSet: unboundFS}, sc); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("badSnap SearchDenseInto with FilterSet err = %v, want ErrInvalidConfig", err)
	}
}
