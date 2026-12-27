package deltavec

import (
	"errors"
	"math"
	"math/rand/v2"
	"slices"
	"testing"

	"github.com/thesyncim/vibedb/corpus/delta"
)

func TestValidationAndEdgeCases(t *testing.T) {
	// Metric methods.
	if MetricCosine.String() != "cosine" || MetricL2.String() != "l2" ||
		MetricInnerProduct.String() != "inner_product" ||
		MetricCosineSimilarity.String() != "cosine_similarity" ||
		MetricDot.String() != "dot" || Metric(99).String() != "Metric(99)" {
		t.Fatalf("unexpected Metric.String values")
	}
	if !MetricCosine.Valid() || !MetricDot.Valid() || Metric(99).Valid() {
		t.Fatalf("unexpected Metric.Valid values")
	}
	if MetricCosine.HigherIsBetter() || MetricL2.HigherIsBetter() || MetricInnerProduct.HigherIsBetter() ||
		!MetricCosineSimilarity.HigherIsBetter() || !MetricDot.HigherIsBetter() {
		t.Fatalf("unexpected Metric.HigherIsBetter values")
	}

	// Nil and closed stack.
	if _, err := Search(nil, &Query{Vector: []float32{1}, TopK: 1}); !errors.Is(err, delta.ErrClosed) {
		t.Fatalf("nil stack Search err = %v, want delta.ErrClosed", err)
	}
	if _, err := LiveVectorCount(nil); !errors.Is(err, delta.ErrClosed) {
		t.Fatalf("nil stack LiveVectorCount err = %v, want delta.ErrClosed", err)
	}

	emptyStack, err := delta.OpenStackBytes(nil)
	if err != nil {
		t.Fatal(err)
	}
	// Empty stack with valid query returns 0 hits.
	if hits, err := Search(emptyStack, &Query{Vector: []float32{1, 0}, TopK: 3, Metric: MetricCosine}); err != nil || len(hits) != 0 {
		t.Fatalf("empty stack valid query = (%d, %v), want (0, nil)", len(hits), err)
	}
	// Empty stack still validates invalid queries!
	for _, tc := range []struct {
		name string
		q    *Query
		want error
	}{
		{"nil query", nil, ErrInvalidQuery},
		{"topK 0", &Query{Vector: []float32{1}, TopK: 0}, ErrInvalidTopK},
		{"topK -1", &Query{Vector: []float32{1}, TopK: -1}, ErrInvalidQuery},
		{"bad metric", &Query{Vector: []float32{1}, TopK: 1, Metric: Metric(99)}, ErrInvalidQuery},
		{"neg maxLive", &Query{Vector: []float32{1}, TopK: 1, MaxLiveVectors: -5}, ErrInvalidQuery},
		{"empty vec", &Query{Vector: nil, TopK: 1}, ErrInvalidQuery},
		{"NaN query", &Query{Vector: []float32{1, float32(math.NaN())}, TopK: 1, Metric: MetricL2}, ErrInvalidQuery},
		{"+Inf query", &Query{Vector: []float32{float32(math.Inf(1)), 1}, TopK: 1, Metric: MetricDot}, ErrInvalidQuery},
		{"-Inf query", &Query{Vector: []float32{float32(math.Inf(-1)), 1}, TopK: 1, Metric: MetricCosine}, ErrInvalidQuery},
		{"zero norm cosine", &Query{Vector: []float32{0, 0, 0}, TopK: 1, Metric: MetricCosine}, ErrInvalidQuery},
		{"zero norm cosine_sim", &Query{Vector: []float32{0, 0, 0}, TopK: 1, Metric: MetricCosineSimilarity}, ErrInvalidQuery},
	} {
		if _, err := Search(emptyStack, tc.q); !errors.Is(err, tc.want) {
			t.Fatalf("%s: err = %v, want %v", tc.name, err, tc.want)
		}
	}
	_ = emptyStack.Close()
	if _, err := Search(emptyStack, &Query{Vector: []float32{1}, TopK: 1}); !errors.Is(err, delta.ErrClosed) {
		t.Fatalf("closed stack Search err = %v, want delta.ErrClosed", err)
	}

	// QuantFloat32 and QuantSQ8 special vectors: zero vector, constant vector (scale==0),
	// extreme tiny/huge vectors, and dimension mismatch.
	for _, quant := range []delta.QuantKind{delta.QuantFloat32, delta.QuantSQ8} {
		raw := buildDeltaBytes(t, 1, 1, delta.BuilderConfig{
			MinOrdinal: 10,
			VectorDim:  4,
			QuantKind:  quant,
		}, func(b *delta.Builder) {
			_ = b.AddDoc(delta.DeltaDocInput{ExternalID: 1, Vector: []float32{0, 0, 0, 0}})         // zero vector
			_ = b.AddDoc(delta.DeltaDocInput{ExternalID: 2, Vector: []float32{2.5, 2.5, 2.5, 2.5}}) // constant (scale==0 in SQ8)
			_ = b.AddDoc(delta.DeltaDocInput{ExternalID: 3, Vector: []float32{1, 0, 0, 0}})
			_ = b.AddDoc(delta.DeltaDocInput{ExternalID: 4, Vector: []float32{1e-25, 1e-25, 0, 0}})
			_ = b.AddDoc(delta.DeltaDocInput{ExternalID: 5, Vector: []float32{1e25, 0, 0, 0}})
		})
		st, err := delta.OpenStackBytes([][]byte{raw})
		if err != nil {
			t.Fatal(err)
		}

		// Dim mismatch must fail with both ErrInvalidQuery and ErrDimMismatch.
		if _, err := Search(st, &Query{Vector: []float32{1, 2, 3}, TopK: 2}); !errors.Is(err, ErrDimMismatch) || !errors.Is(err, ErrInvalidQuery) {
			t.Fatalf("%s dim mismatch err = %v", quant, err)
		}

		// Zero-norm query succeeds under L2, InnerProduct, Dot.
		for _, m := range []Metric{MetricL2, MetricInnerProduct, MetricDot} {
			hits, err := Search(st, &Query{Vector: []float32{0, 0, 0, 0}, TopK: 5, Metric: m})
			if err != nil || len(hits) != 5 {
				t.Fatalf("%s zero query metric=%s: hits=%d err=%v", quant, m, len(hits), err)
			}
			for _, h := range hits {
				if !isFiniteF32(h.Score) {
					t.Fatalf("%s zero query metric=%s produced non-finite score: %+v", quant, m, h)
				}
			}
		}

		// Normal, tiny (1e-25), and huge (1e25) queries across all 5 metrics produce strictly finite scores!
		for _, qv := range [][]float32{
			{1, 0, 0, 0},
			{1e-25, 1e-25, 0, 0},
			{1e25, 0, 0, 0},
		} {
			for _, m := range allMetrics() {
				hits, err := SearchInto(st, &Query{Vector: qv, TopK: 5, Metric: m}, nil)
				if err != nil || len(hits) != 5 {
					t.Fatalf("%s q=%v metric=%s: hits=%d err=%v", quant, qv, m, len(hits), err)
				}
				for _, h := range hits {
					if !isFiniteF32(h.Score) {
						t.Fatalf("%s q=%v metric=%s produced non-finite score: %+v", quant, qv, m, h)
					}
					if h.ExternalID == 1 {
						if m == MetricCosine && h.Score != 1 {
							t.Fatalf("%s zero doc cosine distance = %g, want 1", quant, h.Score)
						}
						if m == MetricCosineSimilarity && h.Score != 0 {
							t.Fatalf("%s zero doc cosine sim = %g, want 0", quant, h.Score)
						}
					}
				}
			}
		}
		_ = st.Close()
	}

	// Empty-vector segment with VectorDim=8 still rejects dim mismatch.
	rawEmptyVec := buildDeltaBytes(t, 1, 1, delta.BuilderConfig{
		VectorDim: 8,
		QuantKind: delta.QuantSQ8,
	}, func(b *delta.Builder) {
		_ = b.AddDoc(delta.DeltaDocInput{ExternalID: 1}) // no vector
	})
	stEmptyVec, err := delta.OpenStackBytes([][]byte{rawEmptyVec})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = stEmptyVec.Close() }()
	if _, err := Search(stEmptyVec, &Query{Vector: []float32{1, 2}, TopK: 1}); !errors.Is(err, ErrDimMismatch) {
		t.Fatalf("empty-vec segment dim mismatch err = %v, want ErrDimMismatch", err)
	}

	// NewSearchScratch handles negative hints cleanly and grows lazily on reuse.
	sc := NewSearchScratch(-1, -1)
	if sc == nil {
		t.Fatal("NewSearchScratch returned nil")
	}
	rawGrow := buildDeltaBytes(t, 1, 1, delta.BuilderConfig{
		MinOrdinal: 10,
		VectorDim:  8,
		QuantKind:  delta.QuantFloat32,
	}, func(b *delta.Builder) {
		// Identical vectors to verify deterministic ExternalID asc tie-breaking in top-K heap!
		v := []float32{1, 0, 0, 0, 0, 0, 0, 0}
		for _, id := range []uint64{50, 10, 40, 20, 30} {
			_ = b.AddDoc(delta.DeltaDocInput{ExternalID: id, Vector: v})
		}
	})
	stGrow, err := delta.OpenStackBytes([][]byte{rawGrow})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = stGrow.Close() }()
	for _, m := range []Metric{MetricCosine, MetricDot} {
		hits, err := SearchInto(stGrow, &Query{Vector: []float32{1, 0, 0, 0, 0, 0, 0, 0}, TopK: 3, Metric: m}, sc)
		if err != nil || len(hits) != 3 {
			t.Fatalf("tie-break %s: len=%d err=%v", m, len(hits), err)
		}
		if hits[0].ExternalID != 10 || hits[1].ExternalID != 20 || hits[2].ExternalID != 30 {
			t.Fatalf("tie-break %s got IDs [%d,%d,%d], want [10,20,30]", m, hits[0].ExternalID, hits[1].ExternalID, hits[2].ExternalID)
		}
	}

	// Direct SQ8 cancellation-guard and float32-overflow fallback tests:
	// 1. minVal=-128, scale=1, codes=all 128 => exact reconstructed vector is all-zero!
	//    Algebraic normSq == 0 triggers cosineF32U8ExactF64 and must yield 1.0 (Cosine) / 0.0 (CosineSimilarity), never NaN!
	qNorm := []float32{0.5, 0.5, 0.5, 0.5}
	pqCos := preparedQuery{raw: qNorm, qNorm: qNorm, sumQ: 2, sumQNorm: 2, qNormNormSq: 1, metric: MetricCosine}
	if s := scoreSQ8(&pqCos, []uint8{128, 128, 128, 128}, -128, 1); s != 1 {
		t.Fatalf("SQ8 zero-reconstructed Cosine = %g, want 1", s)
	}
	pqCosSim := preparedQuery{raw: qNorm, qNorm: qNorm, sumQ: 2, sumQNorm: 2, qNormNormSq: 1, metric: MetricCosineSimilarity}
	if s := scoreSQ8(&pqCosSim, []uint8{128, 128, 128, 128}, -128, 1); s != 0 {
		t.Fatalf("SQ8 zero-reconstructed CosineSimilarity = %g, want 0", s)
	}
	// 2. Near-total cancellation (v_hat = [0, 0, 0, 1] with minVal=-10000, scale=10000/128)
	//    triggers cosineF32U8ExactF64 and produces exact cosine ~ 0.5!
	if s := scoreSQ8(&pqCosSim, []uint8{128, 128, 128, 129}, -10000, float32(10000.0/128.0)); math.Abs(float64(s-0.5)) > 1e-4 {
		t.Fatalf("SQ8 near-cancellation CosineSimilarity = %g, want ~0.5", s)
	}
	// 3. Extreme float32 query * SQ8 overflow triggers dotF32U8ExactF64 cleanly without NaN!
	qHuge := []float32{1e38, 1e38, 1e38, 1e38}
	pqDot := preparedQuery{raw: qHuge, sumQ: 4e38, metric: MetricDot}
	if s := scoreSQ8(&pqDot, []uint8{255, 255, 255, 255}, 0, 1); !isFiniteF32(s) {
		t.Fatalf("SQ8 huge Dot produced non-finite %g", s)
	}
	pqIP := preparedQuery{raw: qHuge, sumQ: 4e38, metric: MetricInnerProduct}
	if s := scoreSQ8(&pqIP, []uint8{255, 255, 255, 255}, 0, 1); !isFiniteF32(s) {
		t.Fatalf("SQ8 huge IP produced non-finite %g", s)
	}
	pqL2 := preparedQuery{raw: qHuge, metric: MetricL2}
	if s := scoreSQ8(&pqL2, []uint8{0, 0, 0, 0}, -1e38, 0); !isFiniteF32(s) {
		t.Fatalf("SQ8 huge L2 produced non-finite %g", s)
	}
	// 4. Direct float32 overflow fallback tests.
	if s := scoreFloat32(&pqL2, []float32{-1e38, -1e38, -1e38, -1e38}); !isFiniteF32(s) {
		t.Fatalf("F32 huge L2 produced non-finite %g", s)
	}
	if s := scoreFloat32(&pqDot, []float32{1e38, 1e38, 1e38, 1e38}); !isFiniteF32(s) {
		t.Fatalf("F32 huge Dot produced non-finite %g", s)
	}
	if s := scoreFloat32(&pqIP, []float32{1e38, 1e38, 1e38, 1e38}); !isFiniteF32(s) {
		t.Fatalf("F32 huge IP produced non-finite %g", s)
	}
	// 5. Merge table generation wraparound (uint32 Max -> 0 -> clear & reset to 1).
	scWrap := NewSearchScratch(0, 4)
	if !scWrap.ensureMergeTable(8) {
		t.Fatal("ensureMergeTable failed")
	}
	scWrap.mergeGen = math.MaxUint32
	if !scWrap.ensureMergeTable(8) || scWrap.mergeGen != 1 {
		t.Fatalf("mergeGen wraparound failed: gen=%d", scWrap.mergeGen)
	}
	// 6. deltaEntrySupersedes all precedence levels.
	eBase := mergeEntry{hit: MergedHit{Ordinal: 10, DeltaIndex: 1, Score: 0.5, FromDelta: true}, deltaSeq: 2, hasLoc: true}
	eUnloc := mergeEntry{hit: MergedHit{Ordinal: 10, DeltaIndex: 1, Score: 0.9, FromDelta: true}, deltaSeq: 9, hasLoc: false}
	if !deltaEntrySupersedes(eBase, eUnloc, true) || deltaEntrySupersedes(eUnloc, eBase, true) {
		t.Fatal("located delta must beat unlocated delta")
	}
	eNewIdx := eBase
	eNewIdx.hit.DeltaIndex = 2
	if !deltaEntrySupersedes(eNewIdx, eBase, false) {
		t.Fatal("higher DeltaIndex must supersede")
	}
	eNewOrd := eBase
	eNewOrd.hit.Ordinal = 11
	if !deltaEntrySupersedes(eNewOrd, eBase, false) {
		t.Fatal("higher GlobalOrdinal must supersede")
	}
	eBetterDot := eBase
	eBetterDot.hit.Score = 0.8
	if !deltaEntrySupersedes(eBetterDot, eBase, true) || deltaEntrySupersedes(eBetterDot, eBase, false) {
		t.Fatal("score tie-breaker polarity mismatch")
	}
	if deltaEntrySupersedes(eBase, eBase, true) {
		t.Fatal("identical entry must not supersede itself")
	}
}

func TestMergeBaseAndDeltaTopKEdgeCases(t *testing.T) {
	// Validation errors.
	if _, err := MergeBaseAndDeltaTopK(nil, nil, nil, MetricCosine, 0); !errors.Is(err, ErrInvalidTopK) {
		t.Fatalf("topK=0 err = %v", err)
	}
	if _, err := MergeBaseAndDeltaTopK(nil, nil, nil, Metric(99), 5); !errors.Is(err, ErrInvalidQuery) {
		t.Fatalf("bad metric err = %v", err)
	}
	if _, err := MergeBaseAndDeltaTopK(nil, []BaseHit{{BaseOrdinal: 1, Score: float32(math.NaN())}}, nil, MetricCosine, 5); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("NaN base score err = %v, want ErrInvalidInput", err)
	}
	if _, err := MergeBaseAndDeltaTopK(nil, nil, []DeltaHit{{ExternalID: 1, Score: float32(math.Inf(1))}}, MetricDot, 5); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("Inf delta score err = %v, want ErrInvalidInput", err)
	}
	if merged, err := MergeBaseAndDeltaTopK(nil, nil, nil, MetricCosine, 5); err != nil || len(merged) != 0 {
		t.Fatalf("empty merge = (%d, %v), want (0, nil)", len(merged), err)
	}

	// Build a 2-segment stack:
	// - Seg 0 (DeltaSeq=0! tests zero DeltaSeq!): adds extID=0 (legitimate zero ExternalID!), extID=10, shadows baseOrd=1.
	// - Seg 1 (DeltaSeq=1): updates extID=10, tombstones extID=20, shadows baseOrd=2.
	raw0 := buildDeltaBytes(t, 1, 0, delta.BuilderConfig{MinOrdinal: 100, VectorDim: 2, QuantKind: delta.QuantFloat32}, func(b *delta.Builder) {
		_ = b.ShadowBaseOrdinal(1)
		_ = b.AddDoc(delta.DeltaDocInput{ExternalID: 0, Vector: []float32{1, 0}})
		_ = b.AddDoc(delta.DeltaDocInput{ExternalID: 10, Vector: []float32{0, 1}})
	})
	raw1 := buildDeltaBytes(t, 1, 1, delta.BuilderConfig{MinOrdinal: 200, VectorDim: 2, QuantKind: delta.QuantFloat32}, func(b *delta.Builder) {
		_ = b.ShadowBaseOrdinal(2)
		_ = b.TombstoneExternalID(20)
		_ = b.AddDoc(delta.DeltaDocInput{ExternalID: 10, Vector: []float32{1, 1}})
	})
	stack, err := delta.OpenStackBytes([][]byte{raw0, raw1})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = stack.Close() }()

	// Test:
	// 1. Base hits without ExternalID (ExternalID==0, HasExternalID==false) must NOT collide with each other or with delta extID==0.
	// 2. Base hit with ExternalID==0, HasExternalID==true IS shadowed by delta extID==0!
	// 3. Base hit with BaseOrdinal==1 is dropped (shadowed in Seg 0).
	// 4. Base hit with ExternalID==20 is dropped (tombstoned in Seg 1 even though BaseOrdinal==9 is not in base mask).
	// 5. Stale located DeltaHit from Seg 0 for extID=10 is dropped even though its score (0.99) beats Seg 1's score (0.50).
	// 6. Tombstoned DeltaHit for extID=20 is dropped.
	baseHits := []BaseHit{
		{BaseOrdinal: 1, ExternalID: 999, Score: 10.0},                   // dropped: shadowed baseOrd 1
		{BaseOrdinal: 3, ExternalID: 0, HasExternalID: true, Score: 9.0}, // dropped: extID 0 superseded in delta
		{BaseOrdinal: 9, ExternalID: 20, Score: 8.0},                     // dropped: extID 20 tombstoned in delta
		{BaseOrdinal: 4, Score: 0.7},                                     // kept: base-only (no ExternalID)
		{BaseOrdinal: 5, Score: 0.7},                                     // kept: base-only (no ExternalID), must NOT collide with BaseOrdinal 4!
		{BaseOrdinal: 4, Score: 0.6},                                     // duplicate BaseOrdinal 4 with worse score -> keep 0.7
		{BaseOrdinal: 6, ExternalID: 30, Score: 0.8},                     // kept
		{BaseOrdinal: 7, ExternalID: 30, Score: 0.9},                     // duplicate base ExternalID 30 -> keep 0.9
		{BaseOrdinal: 8, ExternalID: 10, Score: 99.0},                    // dropped: superseded in delta
	}
	deltaHits := []DeltaHit{
		{GlobalOrdinal: 100, ExternalID: 0, Score: 0.5, DeltaIndex: 0, LocalOrdinal: 0, DeltaSeq: 0, HasLocation: true},  // live! (DeltaSeq == 0!)
		{GlobalOrdinal: 101, ExternalID: 10, Score: 9.9, DeltaIndex: 0, LocalOrdinal: 1, DeltaSeq: 0, HasLocation: true}, // stale! superseded by Seg 1
		{GlobalOrdinal: 200, ExternalID: 10, Score: 0.4, DeltaIndex: 1, LocalOrdinal: 0, DeltaSeq: 1, HasLocation: true}, // live!
		{GlobalOrdinal: 201, ExternalID: 20, Score: 5.0},                                                                 // dropped: tombstoned
	}

	merged, err := MergeBaseAndDeltaTopK(stack, baseHits, deltaHits, MetricDot, 10)
	if err != nil {
		t.Fatalf("MergeBaseAndDeltaTopK: %v", err)
	}
	// Expected descending Score, tie-break ExternalID asc, Ordinal asc:
	// 1. extID=30, ord=7, score=0.9, FromDelta=false
	// 2. extID=0 (omitted), ord=4, score=0.7, FromDelta=false
	// 3. extID=0 (omitted), ord=5, score=0.7, FromDelta=false
	// 4. extID=0 (delta), ord=100, score=0.5, FromDelta=true
	// 5. extID=10 (delta), ord=200, score=0.4, FromDelta=true
	want := []MergedHit{
		{Ordinal: 7, ExternalID: 30, Score: 0.9, FromDelta: false, DeltaIndex: -1},
		{Ordinal: 4, ExternalID: 0, Score: 0.7, FromDelta: false, DeltaIndex: -1},
		{Ordinal: 5, ExternalID: 0, Score: 0.7, FromDelta: false, DeltaIndex: -1},
		{Ordinal: 100, ExternalID: 0, Score: 0.5, FromDelta: true, DeltaIndex: 0, LocalOrd: 0},
		{Ordinal: 200, ExternalID: 10, Score: 0.4, FromDelta: true, DeltaIndex: 1, LocalOrd: 0},
	}
	if !slices.Equal(merged, want) {
		t.Fatalf("merged =\n%+v\nwant =\n%+v", merged, want)
	}

	// Nil stack merge: deduplicates duplicate delta ExternalIDs (newest DeltaSeq wins)
	// and delta ALWAYS beats base even with worse score, plus tests > 24 elements (heapsort path!).
	var bigBase []BaseHit
	var bigDelta []DeltaHit
	for i := 0; i < 40; i++ {
		bigBase = append(bigBase, BaseHit{BaseOrdinal: uint32(i), ExternalID: uint64(100 + i), Score: 0.5})
	}
	// Delta overrides extID 100..104 with WORSE distance (1.5 vs 0.5) and adds older+newer dup for extID 100.
	bigDelta = append(bigDelta,
		DeltaHit{GlobalOrdinal: 500, ExternalID: 100, Score: 0.01, DeltaIndex: 0, DeltaSeq: 1, HasLocation: true},
		DeltaHit{GlobalOrdinal: 600, ExternalID: 100, Score: 1.5, DeltaIndex: 1, DeltaSeq: 2, HasLocation: true},
	)
	for i := 1; i < 5; i++ {
		bigDelta = append(bigDelta, DeltaHit{GlobalOrdinal: uint32(600 + i), ExternalID: uint64(100 + i), Score: 1.5, DeltaIndex: 1, DeltaSeq: 2, HasLocation: true})
	}
	mergedBig, err := MergeBaseAndDeltaTopK(nil, bigBase, bigDelta, MetricCosine, 40)
	if err != nil {
		t.Fatalf("MergeBaseAndDeltaTopK big: %v", err)
	}
	if len(mergedBig) != 40 {
		t.Fatalf("len(mergedBig) = %d, want 40", len(mergedBig))
	}
	// First 35 hits should be base extIDs 105..139 with score 0.5 in ascending ExternalID order.
	for i := 0; i < 35; i++ {
		if mergedBig[i].ExternalID != uint64(105+i) || mergedBig[i].FromDelta || mergedBig[i].Score != 0.5 {
			t.Fatalf("big[%d] = %+v, want base extID=%d score=0.5", i, mergedBig[i], 105+i)
		}
	}
	// Last 5 hits should be delta extIDs 100..104 with score 1.5 (newest delta won over base AND older delta!).
	for i := 0; i < 5; i++ {
		got := mergedBig[35+i]
		if got.ExternalID != uint64(100+i) || !got.FromDelta || got.Score != 1.5 || got.Ordinal != uint32(600+i) {
			t.Fatalf("big[%d] = %+v, want delta extID=%d ord=%d score=1.5", 35+i, got, 100+i, 600+i)
		}
	}

	// Closed stack fails closed in merge too.
	_ = stack.Close()
	if _, err := MergeBaseAndDeltaTopK(stack, baseHits, deltaHits, MetricDot, 5); !errors.Is(err, delta.ErrClosed) {
		t.Fatalf("closed stack merge err = %v, want delta.ErrClosed", err)
	}
}

type panicOnNilFilter struct {
	allow uint32
}

func (p *panicOnNilFilter) Has(ord uint32) bool {
	return ord == p.allow // panics if p == nil!
}

func (p *panicOnNilFilter) Popcount() int {
	_ = p.allow // panics if p == nil!
	return 1
}

// TestMaxIntTopKNoPanicOrOOM verifies B1: passing TopK = math.MaxInt or 1e9
// never panics, wraps on 386, or OOMs on Search, SearchInto,
// MergeBaseAndDeltaTopK, MergeBaseAndDeltaTopKInto, or NewSearchScratch.
func TestMaxIntTopKNoPanicOrOOM(t *testing.T) {
	scHuge := NewSearchScratch(64, math.MaxInt)
	if scHuge == nil || cap(scHuge.heap) > DefaultMaxLiveVectors {
		t.Fatalf("NewSearchScratch(64, MaxInt) cap=%d exceeds cap %d", cap(scHuge.heap), DefaultMaxLiveVectors)
	}
	scHuge.Reset()
	if scHuge.heap != nil || scHuge.dedupTable != nil {
		t.Fatal("Reset did not release scratch slices")
	}

	emptyStack, err := delta.OpenStackBytes(nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = emptyStack.Close() }()
	for _, topK := range []int{math.MaxInt, 1_000_000_000} {
		if hits, err := Search(emptyStack, &Query{Vector: []float32{1, 2}, TopK: topK}); err != nil || len(hits) != 0 {
			t.Fatalf("emptyStack Search(TopK=%d) = (%d, %v)", topK, len(hits), err)
		}
		if merged, err := MergeBaseAndDeltaTopK(emptyStack, nil, nil, MetricCosine, topK); err != nil || len(merged) != 0 {
			t.Fatalf("empty Merge(TopK=%d) = (%d, %v)", topK, len(merged), err)
		}
	}

	raw := buildDeltaBytes(t, 1, 1, delta.BuilderConfig{
		MinOrdinal: 10,
		VectorDim:  4,
		QuantKind:  delta.QuantSQ8,
	}, func(b *delta.Builder) {
		for i := 0; i < 8; i++ {
			_ = b.AddDoc(delta.DeltaDocInput{ExternalID: uint64(1 + i), Vector: []float32{float32(i + 1), 1, 0, 0}})
		}
	})
	st, err := delta.OpenStackBytes([][]byte{raw})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = st.Close() }()

	sc := NewSearchScratch(4, 0)
	for _, topK := range []int{math.MaxInt, 1_000_000_000} {
		hits, err := Search(st, &Query{Vector: []float32{1, 0, 0, 0}, TopK: topK, Metric: MetricDot})
		if err != nil || len(hits) != 8 {
			t.Fatalf("Search(TopK=%d) = (%d, %v), want (8, nil)", topK, len(hits), err)
		}
		hitsInto, err := SearchInto(st, &Query{Vector: []float32{1, 0, 0, 0}, TopK: topK, Metric: MetricCosine}, sc)
		if err != nil || len(hitsInto) != 8 || cap(sc.heap) > 8 {
			t.Fatalf("SearchInto(TopK=%d): len=%d cap(heap)=%d err=%v", topK, len(hitsInto), cap(sc.heap), err)
		}
		base := []BaseHit{{BaseOrdinal: 0, ExternalID: 100, Score: 0.2}}
		merged, err := MergeBaseAndDeltaTopK(st, base, hitsInto, MetricCosine, topK)
		if err != nil || len(merged) != 9 {
			t.Fatalf("MergeBaseAndDeltaTopK(TopK=%d) = (%d, %v), want (9, nil)", topK, len(merged), err)
		}
		mergedInto, err := MergeBaseAndDeltaTopKInto(st, base, hitsInto, MetricCosine, topK, sc)
		if err != nil || len(mergedInto) != 9 || cap(sc.mergedOut) > 9 {
			t.Fatalf("MergeBaseAndDeltaTopKInto(TopK=%d): len=%d cap(out)=%d err=%v", topK, len(mergedInto), cap(sc.mergedOut), err)
		}
	}
}

// TestSearchAndMergeLiveDefinitionEquivalence verifies B5: Search,
// LiveVectorCount, and MergeBaseAndDeltaTopK agree 100% on which delta
// documents are live across multi-segment supersedes, tombstones, and
// resurrections.
func TestSearchAndMergeLiveDefinitionEquivalence(t *testing.T) {
	const dim = 16
	rng := rand.New(rand.NewPCG(5050, 6060))
	raw0 := buildDeltaBytes(t, 11, 1, delta.BuilderConfig{MinOrdinal: 100, VectorDim: dim, QuantKind: delta.QuantSQ8}, func(b *delta.Builder) {
		for i := uint64(0); i < 20; i++ {
			_ = b.AddDoc(delta.DeltaDocInput{ExternalID: 100 + i, Vector: makeRandVec(rng, dim)})
		}
		_ = b.AddDoc(delta.DeltaDocInput{ExternalID: 999}) // vector-less doc
	})
	raw1 := buildDeltaBytes(t, 11, 2, delta.BuilderConfig{MinOrdinal: 200, VectorDim: dim, QuantKind: delta.QuantSQ8}, func(b *delta.Builder) {
		for i := uint64(0); i < 6; i++ {
			_ = b.AddDoc(delta.DeltaDocInput{ExternalID: 100 + i, Vector: makeRandVec(rng, dim)}) // supersede 100..105
		}
		for i := uint64(6); i < 12; i++ {
			_ = b.TombstoneExternalID(100 + i) // tombstone 106..111
		}
		_ = b.AddDoc(delta.DeltaDocInput{ExternalID: 999, Vector: makeRandVec(rng, dim)}) // attach vector to previously vector-less 999
	})
	raw2 := buildDeltaBytes(t, 11, 3, delta.BuilderConfig{MinOrdinal: 300, VectorDim: dim, QuantKind: delta.QuantSQ8}, func(b *delta.Builder) {
		_ = b.AddDoc(delta.DeltaDocInput{ExternalID: 106, Vector: makeRandVec(rng, dim)}) // resurrect 106
		_ = b.TombstoneExternalID(100)                                                    // tombstone superseded 100
		_ = b.AddDoc(delta.DeltaDocInput{ExternalID: 101})                                // supersede 101 with vector-less doc!
	})

	st, err := delta.OpenStackBytes([][]byte{raw0, raw1, raw2})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = st.Close() }()

	liveCount, err := LiveVectorCount(st)
	if err != nil {
		t.Fatal(err)
	}
	// Expected live vectors:
	// Seg 0: 112..119 (8)
	// Seg 1: 102..105 (4) + 999 (1) = 5  (100 tombstoned in seg 2; 101 superseded by vector-less in seg 2)
	// Seg 2: 106 (1)
	// Total = 14.
	if liveCount != 14 {
		t.Fatalf("LiveVectorCount = %d, want 14", liveCount)
	}

	qVec := makeRandVec(rng, dim)
	for _, m := range allMetrics() {
		hits, err := Search(st, &Query{Vector: qVec, TopK: math.MaxInt, Metric: m})
		if err != nil {
			t.Fatalf("Search(%s): %v", m, err)
		}
		if uint64(len(hits)) != liveCount {
			t.Fatalf("Search(%s) len=%d != LiveVectorCount=%d", m, len(hits), liveCount)
		}
		for _, h := range hits {
			if st.IsDeltaDocShadowed(h.DeltaIndex, h.LocalOrdinal) {
				t.Fatalf("Search returned shadowed doc: %+v", h)
			}
			if st.IsExternalIDTombstoned(h.ExternalID) {
				t.Fatalf("Search returned tombstoned ExternalID: %+v", h)
			}
			li, lo, ok := st.LookupExternalID(h.ExternalID)
			if !ok || li != h.DeltaIndex || lo != h.LocalOrdinal {
				t.Fatalf("Search hit %+v disagrees with LookupExternalID=(%d,%d,%v)", h, li, lo, ok)
			}
		}
		merged, err := MergeBaseAndDeltaTopK(st, nil, hits, m, math.MaxInt)
		if err != nil {
			t.Fatalf("Merge(%s): %v", m, err)
		}
		if len(merged) != len(hits) {
			t.Fatalf("Merge(%s) len=%d != Search len=%d (merge dropped search hits!)", m, len(merged), len(hits))
		}
		for i := range hits {
			if merged[i].ExternalID != hits[i].ExternalID ||
				merged[i].Ordinal != hits[i].GlobalOrdinal ||
				merged[i].Score != hits[i].Score ||
				!merged[i].FromDelta ||
				merged[i].DeltaIndex != hits[i].DeltaIndex ||
				merged[i].LocalOrd != hits[i].LocalOrdinal {
				t.Fatalf("Merge(%s)[%d] = %+v != Search[%d] = %+v", m, i, merged[i], i, hits[i])
			}
		}
	}
}

// TestTypedNilFilterAndFilterPanicPropagation verifies P3-5 and P2-5:
// typed-nil OrdinalFilter is treated as unfiltered without panicking, and
// panics inside FilterFunc re-panic untouched without leaking stack pins.
func TestTypedNilFilterAndFilterPanicPropagation(t *testing.T) {
	raw := buildDeltaBytes(t, 1, 1, delta.BuilderConfig{MinOrdinal: 10, VectorDim: 4, QuantKind: delta.QuantSQ8}, func(b *delta.Builder) {
		_ = b.AddDoc(delta.DeltaDocInput{ExternalID: 1, Vector: []float32{1, 0, 0, 0}})
		_ = b.AddDoc(delta.DeltaDocInput{ExternalID: 2, Vector: []float32{0, 1, 0, 0}})
	})
	st, err := delta.OpenStackBytes([][]byte{raw})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = st.Close() }()

	// Typed-nil custom OrdinalFilter that would panic if dereferenced.
	var typedNil *panicOnNilFilter
	hits, err := Search(st, &Query{
		Vector:    []float32{1, 0, 0, 0},
		TopK:      5,
		Metric:    MetricCosine,
		FilterSet: typedNil,
	})
	if err != nil || len(hits) != 2 {
		t.Fatalf("typed-nil OrdinalFilter: len=%d err=%v, want (2, nil)", len(hits), err)
	}

	// Ordinary panic in FilterFunc must re-panic untouched (NOT ErrFault).
	func() {
		defer func() {
			rec := recover()
			if rec != "user-filter-panic" {
				t.Fatalf("expected user-filter-panic, got %v", rec)
			}
		}()
		_, _ = Search(st, &Query{
			Vector: []float32{1, 0, 0, 0},
			TopK:   5,
			Filter: func(uint32, uint64) bool { panic("user-filter-panic") },
		})
	}()

	// Nil-pointer dereference in FilterFunc must also re-panic untouched (addr=0 out-of-region).
	func() {
		defer func() {
			if rec := recover(); rec == nil {
				t.Fatal("expected nil-pointer panic to re-panic")
			}
		}()
		var p *int
		_, _ = Search(st, &Query{
			Vector: []float32{1, 0, 0, 0},
			TopK:   5,
			Filter: func(uint32, uint64) bool { return *p == 0 },
		})
	}()
}

// TestMergeMixedBaseOrdinalAndTopKSelect verifies P3-8 & P3-9:
// - same BaseOrdinal supplied with and without ExternalID is deduplicated (never emitted twice)
// - if shadowed/superseded under its ExternalID, the ID-less duplicate is also dropped
// - O(N log K) selectTopKMergeEntries matches full sort identically for N >> K.
func TestMergeMixedBaseOrdinalAndTopKSelect(t *testing.T) {
	raw := buildDeltaBytes(t, 1, 1, delta.BuilderConfig{MinOrdinal: 100, VectorDim: 2, QuantKind: delta.QuantFloat32}, func(b *delta.Builder) {
		_ = b.TombstoneExternalID(200)
		_ = b.AddDoc(delta.DeltaDocInput{ExternalID: 300, Vector: []float32{1, 0}})
	})
	st, err := delta.OpenStackBytes([][]byte{raw})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = st.Close() }()

	// BaseOrdinal 5 appears BOTH with ExternalID=105 and without ExternalID (order 1 & reversed).
	// BaseOrdinal 6 appears BOTH with ExternalID=200 (tombstoned!) and without ExternalID -> BOTH dropped!
	// BaseOrdinal 7 appears BOTH with ExternalID=300 (superseded by delta!) and without ExternalID -> base dropped, delta wins!
	baseHits := []BaseHit{
		{BaseOrdinal: 5, Score: 0.95},                  // ID-less duplicate with better score -> merges into BaseOrdinal 5 with ExternalID=105!
		{BaseOrdinal: 5, ExternalID: 105, Score: 0.80}, // live base doc
		{BaseOrdinal: 6, Score: 0.99},                  // ID-less duplicate of tombstoned extID=200 -> MUST be dropped!
		{BaseOrdinal: 6, ExternalID: 200, Score: 0.98}, // tombstoned in delta
		{BaseOrdinal: 7, Score: 0.99},                  // ID-less duplicate of delta-superseded extID=300 -> MUST be dropped!
		{BaseOrdinal: 7, ExternalID: 300, Score: 0.97}, // superseded by delta
	}
	deltaHits := []DeltaHit{
		{GlobalOrdinal: 100, ExternalID: 300, Score: 0.50, DeltaIndex: 0, LocalOrdinal: 0, DeltaSeq: 1, HasLocation: true},
	}

	merged, err := MergeBaseAndDeltaTopK(st, baseHits, deltaHits, MetricDot, 10)
	if err != nil {
		t.Fatalf("Merge mixed BaseOrdinal: %v", err)
	}
	want := []MergedHit{
		{Ordinal: 5, ExternalID: 105, Score: 0.95, FromDelta: false, DeltaIndex: -1},
		{Ordinal: 100, ExternalID: 300, Score: 0.50, FromDelta: true, DeltaIndex: 0, LocalOrd: 0},
	}
	if !slices.Equal(merged, want) {
		t.Fatalf("mixed BaseOrdinal merged =\n%+v\nwant =\n%+v", merged, want)
	}

	// Verify O(N log K) top-K selection matches full sort on N=200, K=7 across all 5 metrics.
	rng := rand.New(rand.NewPCG(12345, 67890))
	manyBase := make([]BaseHit, 200)
	for i := range manyBase {
		manyBase[i] = BaseHit{
			BaseOrdinal: uint32(i),
			ExternalID:  uint64(1000 + i),
			Score:       float32(rng.IntN(25)) * 0.1, // deliberate score ties!
		}
	}
	for _, m := range allMetrics() {
		top7, err := MergeBaseAndDeltaTopK(nil, manyBase, nil, m, 7)
		if err != nil || len(top7) != 7 {
			t.Fatalf("selectTopK(%s): len=%d err=%v", m, len(top7), err)
		}
		all200, err := MergeBaseAndDeltaTopK(nil, manyBase, nil, m, 200)
		if err != nil || len(all200) != 200 {
			t.Fatalf("fullSort(%s): len=%d err=%v", m, len(all200), err)
		}
		if !slices.Equal(top7, all200[:7]) {
			t.Fatalf("selectTopK(%s) != fullSort[:7]:\ngot=%+v\nwant=%+v", m, top7, all200[:7])
		}
	}
}
