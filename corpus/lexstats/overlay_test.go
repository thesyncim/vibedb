package lexstats

import (
	"errors"
	"math"
	"testing"

	"github.com/thesyncim/vibedb/corpus/delta"
)

func TestOverlayReconciliationAndScoringGuards(t *testing.T) {
	// Shared 7-doc base corpus: ord 0..6, extID 100..106.
	baseDocTerms := [][]string{
		{"common", "x"},
		{"common"},
		{"common"},
		{"common"},
		{"common"},
		{"common", "x"}, // ord 5
		{"common", "y"}, // ord 6
	}
	baseDocLens := []uint32{10, 10, 10, 10, 10, 10, 10}
	extToBase := map[uint64]uint32{100: 0, 101: 1, 102: 2, 103: 3, 104: 4, 105: 5, 106: 6}
	baseStats := BaseCorpusStats{
		BaseGen:     88,
		DocCount:    7,
		TotalDocLen: 70,
		Terms: []BaseTermStats{
			{Term: "common", DF: 7},
			{Term: "x", DF: 2},
			{Term: "y", DF: 1},
		},
		DocLens: baseDocLens,
		ResolveExternalID: func(extID uint64) (uint32, bool) {
			ord, ok := extToBase[extID]
			return ord, ok
		},
		BaseDocTermsFn: func(baseOrd uint32, fn func(term string) bool) {
			for _, term := range baseDocTerms[baseOrd] {
				if !fn(term) {
					return
				}
			}
		},
	}
	pureBase, err := BuildCombined(baseStats, nil)
	if err != nil {
		t.Fatalf("BuildCombined pureBase: %v", err)
	}
	defer func() { _ = pureBase.Close() }()
	if !pureBase.IsPureBase() {
		t.Fatal("pureBase.IsPureBase() expected true")
	}

	t.Run("B1_overlapping_section5_across_two_deltas", func(t *testing.T) {
		// D1 shadows base doc 5 via ShadowBaseOrdinal(5) and records Section 5 (x:1, common:1).
		d1, _ := delta.NewBuilder(88, 1, delta.BuilderConfig{MinOrdinal: 1000})
		_ = d1.ShadowBaseOrdinal(5)
		_ = d1.RecordShadowedTermDF("x", 1)
		_ = d1.RecordShadowedTermDF("common", 1)
		_ = d1.AddDoc(delta.DeltaDocInput{ExternalID: 105, TokenCount: 12, Terms: []delta.TermFreq{{Term: "z", TF: 1}}})
		raw1, _, _ := d1.BuildBytes()

		// D2 shadows doc 5 again via TombstoneExternalID(105) AND shadows doc 6 via ordinal 6,
		// recording overlapping Section 5 (x:1, y:1, common:2).
		d2, _ := delta.NewBuilder(88, 2, delta.BuilderConfig{MinOrdinal: 2000})
		_ = d2.TombstoneExternalID(105)
		_ = d2.ShadowBaseOrdinal(6)
		_ = d2.RecordShadowedTermDF("x", 1)
		_ = d2.RecordShadowedTermDF("y", 1)
		_ = d2.RecordShadowedTermDF("common", 2)
		raw2, _, _ := d2.BuildBytes()

		st, err := delta.OpenStackBytes([][]byte{raw1, raw2})
		if err != nil {
			t.Fatalf("OpenStackBytes: %v", err)
		}
		defer func() { _ = st.Close() }()

		// Without BaseDocTermsFn: MUST fail closed (no silent DF undercount!).
		noDocTerms := baseStats
		noDocTerms.BaseDocTermsFn = nil
		if _, err := Reconcile(noDocTerms, st); !errors.Is(err, ErrInvalidStats) {
			t.Fatalf("Reconcile overlapping sec5 without BaseDocTermsFn = %v, want ErrInvalidStats", err)
		}
		if _, err := NewOverlay(pureBase, st, OverlayOptions{
			DocLens:           baseDocLens,
			ResolveExternalID: baseStats.ResolveExternalID,
		}); !errors.Is(err, ErrInvalidStats) {
			t.Fatalf("NewOverlay overlapping sec5 without BaseDocTermsFn = %v, want ErrInvalidStats", err)
		}

		// With BaseDocTermsFn: succeeds with EXACT 0-diff DF (x:1, common:5, y:0, z:0, N:5).
		sf, err := BuildCombined(baseStats, st)
		if err != nil {
			t.Fatalf("BuildCombined with BaseDocTermsFn: %v", err)
		}
		defer func() { _ = sf.Close() }()
		if sf.LiveDocCount() != 5 || sf.DFByTerm("x") != 1 || sf.DFByTerm("common") != 5 || sf.DFByTerm("y") != 0 {
			t.Fatalf("exact B1 result mismatch: N=%d x=%d common=%d y=%d",
				sf.LiveDocCount(), sf.DFByTerm("x"), sf.DFByTerm("common"), sf.DFByTerm("y"))
		}
	})

	t.Run("B2_omitted_and_incomplete_section5", func(t *testing.T) {
		// Case 1: Omitted Section 5 completely when shadowing base doc 5.
		dOmit, _ := delta.NewBuilder(88, 1, delta.BuilderConfig{MinOrdinal: 1000})
		_ = dOmit.ShadowBaseOrdinal(5)
		rawOmit, _, _ := dOmit.BuildBytes()
		stOmit, _ := delta.OpenStackBytes([][]byte{rawOmit})
		defer func() { _ = stOmit.Close() }()

		noDocTerms := baseStats
		noDocTerms.BaseDocTermsFn = nil
		if _, err := Reconcile(noDocTerms, stOmit); !errors.Is(err, ErrInvalidStats) {
			t.Fatalf("Reconcile omitted sec5 = %v, want ErrInvalidStats", err)
		}
		if _, err := NewOverlay(pureBase, stOmit, OverlayOptions{
			DocLens:           baseDocLens,
			ResolveExternalID: baseStats.ResolveExternalID,
		}); !errors.Is(err, ErrInvalidStats) {
			t.Fatalf("NewOverlay omitted sec5 = %v, want ErrInvalidStats", err)
		}

		// Case 2: Partial Section 5 records x:1 but omits common (baseDF=7 > liveDocCount=6).
		dPartial, _ := delta.NewBuilder(88, 1, delta.BuilderConfig{MinOrdinal: 1000})
		_ = dPartial.ShadowBaseOrdinal(5)
		_ = dPartial.RecordShadowedTermDF("x", 1) // omits "common" (df=7 > N=6!)
		rawPartial, _, _ := dPartial.BuildBytes()
		stPartial, _ := delta.OpenStackBytes([][]byte{rawPartial})
		defer func() { _ = stPartial.Close() }()

		if _, err := Reconcile(noDocTerms, stPartial); !errors.Is(err, ErrInvalidStats) || !errors.Is(err, ErrCorruptStats) {
			t.Fatalf("Reconcile incomplete sec5 = %v, want ErrInvalidStats+ErrCorruptStats", err)
		}
		if _, err := NewOverlay(pureBase, stPartial, OverlayOptions{
			DocLens:           baseDocLens,
			ResolveExternalID: baseStats.ResolveExternalID,
		}); !errors.Is(err, ErrInvalidStats) || !errors.Is(err, ErrCorruptStats) {
			t.Fatalf("NewOverlay incomplete sec5 leaving df>N = %v, want ErrInvalidStats+ErrCorruptStats", err)
		}
	})

	t.Run("B3_nil_resolver_with_external_id_tombstones", func(t *testing.T) {
		dTomb, _ := delta.NewBuilder(88, 1, delta.BuilderConfig{MinOrdinal: 1000})
		_ = dTomb.TombstoneExternalID(105)
		rawTomb, _, _ := dTomb.BuildBytes()
		stTomb, _ := delta.OpenStackBytes([][]byte{rawTomb})
		defer func() { _ = stTomb.Close() }()

		noResolver := baseStats
		noResolver.ResolveExternalID = nil
		if _, err := Reconcile(noResolver, stTomb); !errors.Is(err, ErrInvalidStats) {
			t.Fatalf("Reconcile nil ResolveExternalID with ext tombstones = %v, want ErrInvalidStats", err)
		}
		if _, err := NewOverlay(pureBase, stTomb, OverlayOptions{
			DocLens:        baseDocLens,
			BaseDocTermsFn: baseStats.BaseDocTermsFn,
		}); !errors.Is(err, ErrInvalidStats) {
			t.Fatalf("NewOverlay nil ResolveExternalID with ext tombstones = %v, want ErrInvalidStats", err)
		}

		// Against empty base (DocCount == 0), ExternalID tombstones targeting earlier delta docs
		// succeed without ResolveExternalID.
		dA, _ := delta.NewBuilder(88, 1, delta.BuilderConfig{MinOrdinal: 1000})
		_ = dA.AddDoc(delta.DeltaDocInput{ExternalID: 500, TokenCount: 8, Terms: []delta.TermFreq{{Term: "k", TF: 1}}})
		dB, _ := delta.NewBuilder(88, 2, delta.BuilderConfig{MinOrdinal: 2000})
		_ = dB.TombstoneExternalID(500)
		rawA, _, _ := dA.BuildBytes()
		rawB, _, _ := dB.BuildBytes()
		stEmptyBase, _ := delta.OpenStackBytes([][]byte{rawA, rawB})
		defer func() { _ = stEmptyBase.Close() }()

		sfEmpty, err := BuildCombined(BaseCorpusStats{BaseGen: 88, DocCount: 0, TotalDocLen: 0}, stEmptyBase)
		if err != nil {
			t.Fatalf("BuildCombined empty base + delta ext tombstone: %v", err)
		}
		if sfEmpty.LiveDocCount() != 0 || sfEmpty.VocabSize() != 0 {
			t.Fatalf("empty base + tombstoned delta doc mismatch: N=%d V=%d", sfEmpty.LiveDocCount(), sfEmpty.VocabSize())
		}
		_ = sfEmpty.Close()
	})

	t.Run("B5_overlay_rejects_already_reconciled_base", func(t *testing.T) {
		d1, _ := delta.NewBuilder(88, 1, delta.BuilderConfig{MinOrdinal: 1000})
		_ = d1.ShadowBaseOrdinal(5)
		_ = d1.RecordShadowedTermDF("x", 1)
		_ = d1.RecordShadowedTermDF("common", 1)
		_ = d1.AddDoc(delta.DeltaDocInput{ExternalID: 999, TokenCount: 20, Terms: []delta.TermFreq{{Term: "fresh", TF: 2}}})
		raw1, _, _ := d1.BuildBytes()
		st1, _ := delta.OpenStackBytes([][]byte{raw1})
		defer func() { _ = st1.Close() }()

		reconciled, err := BuildCombined(baseStats, st1)
		if err != nil {
			t.Fatalf("BuildCombined: %v", err)
		}
		defer func() { _ = reconciled.Close() }()
		if reconciled.IsPureBase() {
			t.Fatal("reconciled.IsPureBase() expected false")
		}

		// Feeding reconciled output back into NewOverlay MUST fail closed with ErrInvalidStats.
		if _, err := NewOverlay(reconciled, st1, OverlayOptions{
			DocLens:           baseDocLens,
			ResolveExternalID: baseStats.ResolveExternalID,
			BaseDocTermsFn:    baseStats.BaseDocTermsFn,
		}); !errors.Is(err, ErrInvalidStats) {
			t.Fatalf("NewOverlay over reconciled StatsFile = %v, want ErrInvalidStats", err)
		}
		if _, err := NewOverlay(reconciled, nil, OverlayOptions{}); !errors.Is(err, ErrInvalidStats) {
			t.Fatalf("NewOverlay(reconciled, nil) = %v, want ErrInvalidStats", err)
		}

		// Pure base with nil or empty stack keeps DeltaSeq == 0.
		emptyStack, _ := delta.OpenStackBytes(nil, delta.WithExpectedBaseGen(88))
		defer func() { _ = emptyStack.Close() }()
		ovEmpty, err := NewOverlay(pureBase, emptyStack, OverlayOptions{})
		if err != nil {
			t.Fatalf("NewOverlay(pureBase, emptyStack): %v", err)
		}
		if ovEmpty.DeltaSeq() != 0 || ovEmpty.LiveDocCount() != 7 || ovEmpty.VocabSize() != 3 {
			t.Fatalf("ovEmpty mismatch: seq=%d N=%d V=%d", ovEmpty.DeltaSeq(), ovEmpty.LiveDocCount(), ovEmpty.VocabSize())
		}
		_ = ovEmpty.Close()
	})

	t.Run("P2_closed_base_uniform_fail_closed_and_zero_value_overlay", func(t *testing.T) {
		bLocal, err := BuildCombined(baseStats, nil)
		if err != nil {
			t.Fatalf("BuildCombined: %v", err)
		}
		d1, _ := delta.NewBuilder(88, 1, delta.BuilderConfig{MinOrdinal: 1000})
		_ = d1.AddDoc(delta.DeltaDocInput{ExternalID: 999, TokenCount: 15, Terms: []delta.TermFreq{{Term: "x", TF: 1}, {Term: "fresh", TF: 2}}})
		raw1, _, _ := d1.BuildBytes()
		st1, _ := delta.OpenStackBytes([][]byte{raw1})
		defer func() { _ = st1.Close() }()

		ov, err := NewOverlay(bLocal, st1, OverlayOptions{})
		if err != nil {
			t.Fatalf("NewOverlay: %v", err)
		}
		defer func() { _ = ov.Close() }()

		freshID, ok := ov.LookupTermID("fresh")
		if !ok || ov.CheckOpen() != nil {
			t.Fatal("overlay should be open before closing base")
		}
		if df, err := ov.DFChecked(freshID); err != nil || df != 1 {
			t.Fatalf("DFChecked before close = (%d, %v), want (1, nil)", df, err)
		}

		// Close base while overlay is still open -> overlay must fail closed uniformly!
		_ = bLocal.Close()
		if !ov.Closed() {
			t.Fatal("ov.Closed() expected true after base closed")
		}
		if err := ov.CheckOpen(); !errors.Is(err, ErrClosed) {
			t.Fatalf("ov.CheckOpen() = %v, want ErrClosed", err)
		}
		if _, err := ov.DFChecked(freshID); !errors.Is(err, ErrClosed) {
			t.Fatalf("ov.DFChecked(overridden) after base close = %v, want ErrClosed", err)
		}
		if _, err := ov.DFByTermChecked("fresh"); !errors.Is(err, ErrClosed) {
			t.Fatalf("ov.DFByTermChecked(overridden) after base close = %v, want ErrClosed", err)
		}
		if ov.DF(freshID) != 0 || ov.DFByTerm("fresh") != 0 {
			t.Fatal("overlay returned non-zero DF for overridden term after base closed")
		}
		if _, ok := ov.LookupTermID("fresh"); ok {
			t.Fatal("overlay LookupTermID returned true after base closed")
		}
		if _, err := ov.Materialize(); !errors.Is(err, ErrClosed) {
			t.Fatalf("ov.Materialize() after base close = %v, want ErrClosed", err)
		}

		// Zero-value StatsOverlay{} must report Closed() == true and never hang on Close().
		var zeroOV StatsOverlay
		if !zeroOV.Closed() || !errors.Is(zeroOV.CheckOpen(), ErrClosed) || zeroOV.Close() != nil {
			t.Fatal("zero-value StatsOverlay did not fail closed cleanly")
		}
	})

	t.Run("P2_huge_finite_k1_never_produces_Inf_or_NaN", func(t *testing.T) {
		idfVal := IDF(2, 100)
		avg := 25.0
		hugeK1 := 1e308
		s1 := BM25(5, 25, idfVal, avg, hugeK1, DefaultBM25B)
		s2 := BM25Boosted(5, 25, idfVal, avg, 2.0, hugeK1, DefaultBM25B)
		s3 := BM25Plus(5, 25, idfVal, avg, hugeK1, DefaultBM25B, DefaultBM25PlusDelta)
		b1 := BM25Batch([]uint32{5}, []uint32{25}, idfVal, avg, hugeK1, DefaultBM25B, nil)
		b2 := BM25PlusBatch([]uint32{5}, []uint32{25}, idfVal, avg, hugeK1, DefaultBM25B, DefaultBM25PlusDelta, nil)

		// At dl == avg, norm == 1.0, asymptotic limit of f*(k1+1)/(f+k1*1) is f = 5.
		wantBM25 := idfVal * 5.0
		if math.IsNaN(s1) || math.IsInf(s1, 0) || math.Abs(s1-wantBM25) > 1e-12 {
			t.Fatalf("BM25(huge k1) = %v, want finite ~%v", s1, wantBM25)
		}
		if math.IsNaN(s2) || math.IsInf(s2, 0) || math.Abs(s2-2.0*wantBM25) > 1e-12 {
			t.Fatalf("BM25Boosted(huge k1) = %v, want finite ~%v", s2, 2.0*wantBM25)
		}
		if math.IsNaN(s3) || math.IsInf(s3, 0) || math.Abs(s3-idfVal*(5.0+DefaultBM25PlusDelta)) > 1e-12 {
			t.Fatalf("BM25Plus(huge k1) = %v, want finite ~%v", s3, idfVal*(5.0+DefaultBM25PlusDelta))
		}
		if math.Float64bits(b1[0]) != math.Float64bits(s1) || math.Float64bits(b2[0]) != math.Float64bits(s3) {
			t.Fatalf("batch huge-k1 mismatch: b1=%v s1=%v b2=%v s3=%v", b1[0], s1, b2[0], s3)
		}
		// Extreme norm==0 (b==1, dl==0) with MaxFloat64 k1 must stay finite (never Inf/NaN).
		sExtreme := BM25(5, 0, idfVal, avg, math.MaxFloat64, 1.0)
		if math.IsNaN(sExtreme) || math.IsInf(sExtreme, 0) {
			t.Fatalf("BM25(MaxFloat64 k1, norm=0) = %v, must be finite", sExtreme)
		}
	})
}

func TestResidualExternalIDAbsentFromShadowBaseOrdinal(t *testing.T) {
	baseDocLens := []uint32{10, 10, 10, 10}
	baseDocTerms := map[uint32][]string{
		0: {"common", "alpha"},
		1: {"common", "beta"},
		2: {"common", "gamma"},
		3: {"common"},
	}
	extToBase := map[uint64]uint32{100: 0, 101: 1, 102: 2, 103: 3}
	baseStats := BaseCorpusStats{
		BaseGen:     91,
		DocCount:    4,
		TotalDocLen: 40,
		Terms: []BaseTermStats{
			{Term: "common", DF: 4},
			{Term: "alpha", DF: 1},
			{Term: "beta", DF: 1},
			{Term: "gamma", DF: 1},
		},
		DocLens: baseDocLens,
		ResolveExternalID: func(extID uint64) (uint32, bool) {
			ord, ok := extToBase[extID]
			return ord, ok
		},
		BaseDocTermsFn: func(baseOrd uint32, fn func(term string) bool) {
			for _, term := range baseDocTerms[baseOrd] {
				if !fn(term) {
					return
				}
			}
		},
	}
	pureBase, err := BuildCombined(baseStats, nil)
	if err != nil {
		t.Fatalf("BuildCombined pureBase: %v", err)
	}
	defer func() { _ = pureBase.Close() }()

	// Single delta segment shadows ord 0 explicitly (and populates Section 5 for ord 0),
	// PLUS tombstones ExternalID 101 (base ord 1) WITHOUT listing ord 1 in ShadowBaseOrdinal.
	t.Run("tombstone_external_id_absent_from_shadow_base_ordinal", func(t *testing.T) {
		d, err := delta.NewBuilder(91, 1, delta.BuilderConfig{MinOrdinal: 100})
		if err != nil {
			t.Fatalf("NewBuilder: %v", err)
		}
		_ = d.ShadowBaseOrdinal(0)
		_ = d.RecordShadowedTermDF("common", 1)
		_ = d.RecordShadowedTermDF("alpha", 1)
		_ = d.TombstoneExternalID(101)
		raw, _, err := d.BuildBytes()
		if err != nil {
			t.Fatalf("BuildBytes: %v", err)
		}
		st, err := delta.OpenStackBytes([][]byte{raw})
		if err != nil {
			t.Fatalf("OpenStackBytes: %v", err)
		}
		defer func() { _ = st.Close() }()

		noDocTerms := baseStats
		noDocTerms.BaseDocTermsFn = nil
		if _, err := Reconcile(noDocTerms, st); !errors.Is(err, ErrInvalidStats) {
			t.Fatalf("Reconcile without BaseDocTermsFn = %v, want ErrInvalidStats", err)
		}
		if _, err := NewOverlay(pureBase, st, OverlayOptions{
			DocLens:           baseDocLens,
			ResolveExternalID: baseStats.ResolveExternalID,
		}); !errors.Is(err, ErrInvalidStats) {
			t.Fatalf("NewOverlay without BaseDocTermsFn = %v, want ErrInvalidStats", err)
		}

		// With BaseDocTermsFn supplied: succeeds with exact deduplicated DF!
		ov, err := NewOverlay(pureBase, st, OverlayOptions{
			DocLens:           baseDocLens,
			ResolveExternalID: baseStats.ResolveExternalID,
			BaseDocTermsFn:    baseStats.BaseDocTermsFn,
		})
		if err != nil {
			t.Fatalf("NewOverlay with BaseDocTermsFn: %v", err)
		}
		defer func() { _ = ov.Close() }()
		if got := ov.LiveDocCount(); got != 2 {
			t.Fatalf("LiveDocCount = %d, want 2", got)
		}
		if got := ov.DFByTerm("beta"); got != 0 {
			t.Fatalf("DFByTerm(beta) = %d, want 0", got)
		}
		if got := ov.DFByTerm("common"); got != 2 {
			t.Fatalf("DFByTerm(common) = %d, want 2", got)
		}
	})

	// Single delta segment upserts ExternalID 102 (base ord 2) WITHOUT listing ord 2 in ShadowBaseOrdinal.
	t.Run("upsert_external_id_absent_from_shadow_base_ordinal", func(t *testing.T) {
		d, err := delta.NewBuilder(91, 1, delta.BuilderConfig{MinOrdinal: 100})
		if err != nil {
			t.Fatalf("NewBuilder: %v", err)
		}
		_ = d.ShadowBaseOrdinal(0)
		_ = d.RecordShadowedTermDF("common", 1)
		_ = d.RecordShadowedTermDF("alpha", 1)
		_ = d.AddDoc(delta.DeltaDocInput{ExternalID: 102, TokenCount: 8, Terms: []delta.TermFreq{{Term: "fresh", TF: 1}}})
		raw, _, err := d.BuildBytes()
		if err != nil {
			t.Fatalf("BuildBytes: %v", err)
		}
		st, err := delta.OpenStackBytes([][]byte{raw})
		if err != nil {
			t.Fatalf("OpenStackBytes: %v", err)
		}
		defer func() { _ = st.Close() }()

		noDocTerms := baseStats
		noDocTerms.BaseDocTermsFn = nil
		if _, err := Reconcile(noDocTerms, st); !errors.Is(err, ErrInvalidStats) {
			t.Fatalf("Reconcile upsert without BaseDocTermsFn = %v, want ErrInvalidStats", err)
		}
	})
}
