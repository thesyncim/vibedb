package corpus

import (
	"errors"
	"fmt"
	"math"
	"math/rand"
	"os"
	"path/filepath"
	"testing"

	"github.com/thesyncim/vibedb/internal/hnsw"
	"github.com/thesyncim/vibedb/internal/hybrid"
	"github.com/thesyncim/vibedb/internal/tin"
)

func TestSaveDirWithOptionsPreconditionsNoDirtyDir(t *testing.T) {
	// 1. P1-3: Non-default TIN analyzer must refuse SealedV2 save with ErrInvalidConfig
	// BEFORE creating or writing any file in dir.
	customText := tin.NewIndexWithAnalyzer(tin.Analyzer(1))
	customText.Add(tin.DocID(1), "telemetry archive index")
	customText.Seal()
	denseIdx, err := hnsw.New(hnsw.Config{Dim: 8, Metric: hnsw.MetricCosine})
	if err != nil {
		t.Fatal(err)
	}
	if err := denseIdx.Insert(1, []float32{1, 0, 0, 0, 0, 0, 0, 0}); err != nil {
		t.Fatal(err)
	}
	snapCustom := newSnapshot(7, hybrid.NewEngine(denseIdx, nil, customText, nil), nil, nil, nil, nil, nil)
	defer func() { _ = snapCustom.Close() }()

	badAnalyzerDir := filepath.Join(t.TempDir(), "non-default-analyzer")
	if err := snapCustom.SaveDirWithOptions(badAnalyzerDir, SaveOptions{SealedV2: true}); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("SealedV2 save with non-default analyzer err = %v, want ErrInvalidConfig", err)
	}
	if _, err := os.Stat(badAnalyzerDir); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("failed SaveDirWithOptions left directory %q behind (stat err=%v)", badAnalyzerDir, err)
	}

	// 2. P2: Mixed snapshot (in-memory Dense + already-sealed Text) must fail type
	// assertion upfront BEFORE creating dir or writing dense sidecar.
	baseText := tin.NewIndex()
	baseText.Add(tin.DocID(1), "alpha beta gamma")
	baseText.Seal()
	tmpTextPath := filepath.Join(t.TempDir(), "base.tinf")
	f, err := os.Create(tmpTextPath)
	if err != nil {
		t.Fatal(err)
	}
	sz, err := tin.WriteSealedStream(baseText, f)
	if err != nil {
		_ = f.Close()
		t.Fatal(err)
	}
	sr, err := tin.OpenSealedAt(f, sz)
	if err != nil {
		_ = f.Close()
		t.Fatal(err)
	}
	mixedSnap := newSnapshot(8, hybrid.NewEngine(denseIdx, nil, tin.NewLayered(sr), nil), nil, nil, nil, nil, nil)
	defer func() {
		_ = mixedSnap.Close()
		_ = f.Close()
	}()

	mixedDir := filepath.Join(t.TempDir(), "mixed-resave")
	if err := mixedSnap.SaveDirWithOptions(mixedDir, SaveOptions{SealedV2: true}); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("mixed snapshot SaveDirWithOptions err = %v, want ErrInvalidConfig", err)
	}
	if _, err := os.Stat(mixedDir); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("mixed snapshot failure left directory %q behind (stat err=%v)", mixedDir, err)
	}
}

func TestBuilderRejectedAddPreservesOrdinalSpaceAndDeleteReAddSealedV2(t *testing.T) {
	rng := rand.New(rand.NewSource(7331))
	const (
		denseDim   = 16
		colbertDim = 16
		nDocTok    = 4
		sparseDim  = uint32(64)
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
	makeToks := func() []float32 {
		out := make([]float32, nDocTok*colbertDim)
		for tok := 0; tok < nDocTok; tok++ {
			copy(out[tok*colbertDim:(tok+1)*colbertDim], makeVec())
		}
		return out
	}

	// 1. P1-1: Rejected Builder.Add calls (invalid sparse, bad dim, NaN, bad ColBERT,
	// bad DateRange, duplicate ID) must leave zero partial mutations/tombstones,
	// and omitting optional in-memory ColBERT on a doc keeps OrdinalSpace valid.
	b, err := NewBuilder(BuildOptions{
		Generation: 20,
		Dense:      &DenseOptions{Dim: denseDim, Metric: MetricCosine, Quantization: DenseQuantSQ8},
		Sparse:     &SparseOptions{Dim: sparseDim, Quantization: SparseQuantU16},
		ColBERT:    &ColBERTOptions{Dim: colbertDim, Quantization: ColBERTQuantSQ8},
		Text:       &TextOptions{},
		Range:      &RangeOptions{},
	})
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 16; i++ {
		doc := Document{
			ID:           uint64(100 + i),
			Dense:        makeVec(),
			Sparse:       SparseVector{Dim: sparseDim, Indices: []uint32{uint32(i % 16)}, Values: []float32{1.2}},
			Text:         fmt.Sprintf("signal node_%d", i),
			HasDateRange: true,
			DateRange:    DateRange{Lower: 100, Upper: 200},
		}
		if i != 7 {
			// Doc 7 intentionally omits optional in-memory ColBERT tokens.
			doc.ColBERTTokens = makeToks()
		}
		if err := b.Add(doc); err != nil {
			t.Fatalf("valid Add %d: %v", i, err)
		}
	}

	// Interleave invalid/duplicate Add attempts: every one must fail cleanly before mutation.
	badDocs := []struct {
		name string
		doc  Document
		want error
	}{
		{
			name: "unsorted_sparse_after_valid_dense",
			doc: Document{
				ID:     900,
				Dense:  makeVec(),
				Sparse: SparseVector{Dim: sparseDim, Indices: []uint32{5, 2}, Values: []float32{1, 1}},
			},
			want: ErrInvalidDocument,
		},
		{
			name: "wrong_sparse_dim_empty_postings",
			doc: Document{
				ID:     901,
				Dense:  makeVec(),
				Sparse: SparseVector{Dim: sparseDim + 1},
			},
			want: ErrInvalidDocument,
		},
		{
			name: "bad_colbert_len_after_valid_dense_sparse",
			doc: Document{
				ID:            902,
				Dense:         makeVec(),
				Sparse:        SparseVector{Dim: sparseDim, Indices: []uint32{1}, Values: []float32{1}},
				ColBERTTokens: []float32{1, 2, 3},
			},
			want: ErrInvalidDocument,
		},
		{
			name: "bad_date_range_after_valid_vectors",
			doc: Document{
				ID:           903,
				Dense:        makeVec(),
				Sparse:       SparseVector{Dim: sparseDim, Indices: []uint32{1}, Values: []float32{1}},
				HasDateRange: true,
				DateRange:    DateRange{Lower: 200, Upper: 100},
			},
			want: ErrInvalidDocument,
		},
		{
			name: "duplicate_doc_id",
			doc: Document{
				ID:     105,
				Dense:  makeVec(),
				Sparse: SparseVector{Dim: sparseDim, Indices: []uint32{1}, Values: []float32{1}},
			},
			want: ErrDuplicateDocument,
		},
	}
	for _, tc := range badDocs {
		if err := b.Add(tc.doc); !errors.Is(err, tc.want) {
			t.Fatalf("bad Add %s: err=%v, want %v", tc.name, err, tc.want)
		}
	}

	// Add one more valid doc after the rejected attempts.
	if err := b.Add(Document{
		ID:            116,
		Dense:         makeVec(),
		Sparse:        SparseVector{Dim: sparseDim, Indices: []uint32{3}, Values: []float32{1.5}},
		ColBERTTokens: makeToks(),
		Text:          "signal postreject",
	}); err != nil {
		t.Fatalf("Add after rejections: %v", err)
	}

	snapMem, err := b.Build()
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = snapMem.Close() }()

	if cnt := snapMem.OrdinalCount(); cnt != 17 {
		t.Fatalf("OrdinalCount after rejected Adds = %d, want 17", cnt)
	}
	fsMem, err := snapMem.NewFilterSetForDocIDs([]uint64{107, 116})
	if err != nil {
		t.Fatalf("NewFilterSetForDocIDs after rejected Adds failed: %v", err)
	}
	if fsMem.Popcount() != 2 {
		t.Fatalf("fsMem popcount = %d, want 2", fsMem.Popcount())
	}

	// 2. P2: Delete + re-add same DocID -> SaveDirWithOptions(SealedV2: true) ->
	// OpenDir -> bound FilterSet must keep tombstones aligned across all 4 sidecars.
	b2, err := NewBuilder(BuildOptions{
		Generation: 21,
		Dense:      &DenseOptions{Dim: denseDim, Metric: MetricCosine, Quantization: DenseQuantSQ8},
		Sparse:     &SparseOptions{Dim: sparseDim, Quantization: SparseQuantU16},
		ColBERT:    &ColBERTOptions{Dim: colbertDim, Quantization: ColBERTQuantSQ8},
		Text:       &TextOptions{},
	})
	if err != nil {
		t.Fatal(err)
	}
	const baseN = 24
	for i := 0; i < baseN; i++ {
		if err := b2.Add(Document{
			ID:            uint64(i),
			Dense:         makeVec(),
			Sparse:        SparseVector{Dim: sparseDim, Indices: []uint32{uint32(i % 16)}, Values: []float32{1.0}},
			ColBERTTokens: makeToks(),
			Text:          fmt.Sprintf("baseline doc_%d", i),
		}); err != nil {
			t.Fatal(err)
		}
	}
	// Delete doc 5 (will be re-added) and doc 12 (stays deleted).
	if err := b2.Delete(5); err != nil {
		t.Fatal(err)
	}
	if err := b2.Delete(12); err != nil {
		t.Fatal(err)
	}
	newVec5 := makeVec()
	newSparse5 := SparseVector{Dim: sparseDim, Indices: []uint32{40, 41}, Values: []float32{3.0, 2.5}}
	newToks5 := makeToks()
	if err := b2.Add(Document{
		ID:            5,
		Dense:         newVec5,
		Sparse:        newSparse5,
		ColBERTTokens: newToks5,
		Text:          "baseline readdedtoken",
	}); err != nil {
		t.Fatalf("re-add doc 5: %v", err)
	}

	snap2Mem, err := b2.Build()
	if err != nil {
		t.Fatal(err)
	}
	v2Dir := filepath.Join(t.TempDir(), "delete-readd-v2")
	if err := snap2Mem.SaveDirWithOptions(v2Dir, SaveOptions{SealedV2: true}); err != nil {
		_ = snap2Mem.Close()
		t.Fatalf("SaveDirWithOptions SealedV2: %v", err)
	}
	_ = snap2Mem.Close()

	v2Snap, err := OpenDir(v2Dir, OpenOptions{})
	if err != nil {
		t.Fatalf("OpenDir: %v", err)
	}
	defer func() { _ = v2Snap.Close() }()

	if _, ok := v2Snap.OrdinalOf(12); ok {
		t.Fatal("permanently deleted doc 12 resolved as live after SealedV2 OpenDir")
	}
	ord5, ok := v2Snap.OrdinalOf(5)
	if !ok || ord5 != baseN {
		t.Fatalf("re-added doc 5 OrdinalOf = (%d, %v), want (%d, true)", ord5, ok, baseN)
	}
	fs2, err := v2Snap.NewFilterSetForDocIDs([]uint64{5, 12, 1, 2})
	if err != nil {
		t.Fatalf("NewFilterSetForDocIDs on delete+readd v2Snap: %v", err)
	}
	if fs2.Popcount() != 3 {
		t.Fatalf("fs2 popcount = %d, want 3 (docs 1, 2, re-added 5; deleted 12 excluded)", fs2.Popcount())
	}
	tqReadd, err := v2Snap.ParseTextQuery("baseline OR readdedtoken")
	if err != nil {
		t.Fatal(err)
	}
	sc := NewSearchScratch()
	hits, err := v2Snap.SearchInto(&Query{
		Dense:         newVec5,
		DenseEf:       32,
		Sparse:        newSparse5,
		ParsedText:    &tqReadd,
		ColBERTTokens: newToks5[:2*colbertDim],
		FilterSet:     fs2,
		TopK:          5,
	}, sc)
	if err != nil {
		t.Fatalf("SearchInto after delete+readd SealedV2: %v", err)
	}
	if len(hits) != 3 || hits[0].DocID != 5 {
		t.Fatalf("SearchInto delete+readd hits = %+v, want 3 hits with doc 5 at rank 0", hits)
	}
	for _, h := range hits {
		if h.DocID == 12 {
			t.Fatal("permanently deleted doc 12 returned by SearchInto")
		}
	}
}

func TestBuilderDeleteVectorDocReAddTextOnlySealedV2(t *testing.T) {
	const denseDim = 16
	rng := rand.New(rand.NewSource(8899))
	makeVec := func() []float32 {
		v := make([]float32, denseDim)
		var norm float64
		for i := range v {
			v[i] = rng.Float32()*2 - 1
			norm += float64(v[i]) * float64(v[i])
		}
		inv := float32(1 / math.Sqrt(norm))
		for i := range v {
			v[i] *= inv
		}
		return v
	}

	b, err := NewBuilder(BuildOptions{
		Generation: 61,
		Dense:      &DenseOptions{Dim: denseDim, Metric: MetricCosine, Quantization: DenseQuantSQ8},
		Text:       &TextOptions{},
	})
	if err != nil {
		t.Fatal(err)
	}
	const baseN = 12
	var vec5 []float32
	for i := 0; i < baseN; i++ {
		v := makeVec()
		if i == 5 {
			vec5 = v
		}
		if err := b.Add(Document{
			ID:    uint64(i),
			Dense: v,
			Text:  fmt.Sprintf("signal corpusdoc_%d", i),
		}); err != nil {
			t.Fatal(err)
		}
	}
	if err := b.Delete(5); err != nil {
		t.Fatal(err)
	}
	// Re-add doc 5 as text-only (no dense vector).
	if err := b.Add(Document{
		ID:   5,
		Text: "signal textonlyreadd5",
	}); err != nil {
		t.Fatal(err)
	}

	memSnap, err := b.Build()
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = memSnap.Close() }()

	v2Dir := filepath.Join(t.TempDir(), "text-readd-v2")
	if err := memSnap.SaveDirWithOptions(v2Dir, SaveOptions{SealedV2: true}); err != nil {
		t.Fatalf("SaveDirWithOptions SealedV2: %v", err)
	}
	v2Snap, err := OpenDir(v2Dir, OpenOptions{})
	if err != nil {
		t.Fatalf("OpenDir: %v", err)
	}
	defer func() { _ = v2Snap.Close() }()

	for _, tc := range []struct {
		name string
		snap *Snapshot
	}{
		{name: "in_memory", snap: memSnap},
		{name: "sealed_v2", snap: v2Snap},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ord5, ok := tc.snap.OrdinalOf(5)
			if !ok || ord5 != baseN {
				t.Fatalf("OrdinalOf(5) = (%d, %v), want (%d, true)", ord5, ok, baseN)
			}
			fs, err := tc.snap.NewFilterSetForDocIDs([]uint64{5})
			if err != nil {
				t.Fatalf("NewFilterSetForDocIDs([5]): %v", err)
			}
			if fs.Popcount() != 1 || !fs.Has(ord5) {
				t.Fatalf("FilterSet = (pop=%d, has(%d)=%v), want (1, true)", fs.Popcount(), ord5, fs.Has(ord5))
			}
			tq, err := tc.snap.ParseTextQuery("signal")
			if err != nil {
				t.Fatal(err)
			}
			sc := NewSearchScratch()
			dHits, err := tc.snap.SearchDenseInto(&DenseQuery{Vector: vec5, TopK: 5, FilterSet: fs}, sc)
			if err != nil || len(dHits) != 0 {
				t.Fatalf("SearchDenseInto text-only doc 5 = (%+v, %v), want ([], nil)", dHits, err)
			}
			tHits, err := tc.snap.SearchTextInto(&TextSearchQuery{Query: tq, TopK: 5, FilterSet: fs}, sc)
			if err != nil || len(tHits) != 1 || tHits[0].DocID != 5 {
				t.Fatalf("SearchTextInto text-only doc 5 = (%+v, %v), want [5]", tHits, err)
			}
			hHits, err := tc.snap.SearchInto(&Query{Dense: vec5, DenseEf: 32, ParsedText: &tq, FilterSet: fs, TopK: 5}, sc)
			if err != nil || len(hHits) != 1 || hHits[0].DocID != 5 {
				t.Fatalf("SearchInto text-only doc 5 = (%+v, %v), want [5]", hHits, err)
			}
		})
	}
}
