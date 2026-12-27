package lexstats

import (
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"path/filepath"
	"slices"
	"testing"

	"github.com/thesyncim/vibedb/corpus/delta"
)

func TestZeroDoubleCountAcrossStackedDeltasAndOverlay(t *testing.T) {
	// Base corpus: 5 docs (ord 0..4, extID 100..104).
	type doc struct {
		extID  uint64
		docLen uint32
		terms  map[string]uint32
	}
	baseDocs := []doc{
		{100, 10, map[string]uint32{"alpha": 2, "common": 1}},
		{101, 20, map[string]uint32{"beta": 3, "common": 1, "only1": 1}},
		{102, 30, map[string]uint32{"alpha": 1, "gamma": 2, "common": 1}},
		{103, 40, map[string]uint32{"delta": 4, "common": 1}},
		{104, 50, map[string]uint32{"epsilon": 5, "common": 1}},
	}
	extToBase := map[uint64]uint32{100: 0, 101: 1, 102: 2, 103: 3, 104: 4}
	baseDocLens := []uint32{10, 20, 30, 40, 50}
	baseStats := BaseCorpusStats{
		BaseGen:     11,
		DocCount:    5,
		TotalDocLen: 150,
		Terms: []BaseTermStats{
			{Term: "alpha", DF: 2},
			{Term: "beta", DF: 1},
			{Term: "common", DF: 5},
			{Term: "delta", DF: 1},
			{Term: "epsilon", DF: 1},
			{Term: "gamma", DF: 1},
			{Term: "only1", DF: 1},
		},
		DocLens: baseDocLens,
		ResolveExternalID: func(extID uint64) (uint32, bool) {
			ord, ok := extToBase[extID]
			return ord, ok
		},
		BaseDocTermsFn: func(baseOrd uint32, fn func(term string) bool) {
			for term := range baseDocs[baseOrd].terms {
				if !fn(term) {
					return
				}
			}
		},
	}

	// Delta 1:
	// - Updates base doc 1 (extID=101, len 20 -> 25, terms {zeta}) via ShadowBaseOrdinal(1) + AddDoc
	// - Tombstones base doc 2 (extID=102) via TombstoneExternalID ONLY (no ShadowBaseOrdinal)
	// - Inserts fresh doc extID=200 (len 15, terms {fresh_d1, alpha})
	d1, _ := delta.NewBuilder(11, 1, delta.BuilderConfig{MinOrdinal: 1000})
	_ = d1.ShadowBaseOrdinal(1)
	_ = d1.RecordShadowedTermDF("beta", 1)
	_ = d1.RecordShadowedTermDF("common", 1)
	_ = d1.RecordShadowedTermDF("only1", 1)
	_ = d1.AddDoc(delta.DeltaDocInput{
		ExternalID: 101,
		TokenCount: 25,
		Terms:      []delta.TermFreq{{Term: "zeta", TF: 2}},
	})
	_ = d1.TombstoneExternalID(102)
	_ = d1.AddDoc(delta.DeltaDocInput{
		ExternalID: 200,
		TokenCount: 15,
		Terms:      []delta.TermFreq{{Term: "fresh_d1", TF: 1}, {Term: "alpha", TF: 3}},
	})
	raw1, _, err := d1.BuildBytes()
	if err != nil {
		t.Fatalf("d1.BuildBytes: %v", err)
	}

	// Delta 2:
	// - Updates extID=101 again (shadows D1's doc 101 -> len 35, terms {eta})
	// - ALSO calls ShadowBaseOrdinal(2) for base doc 2 (overlapping with D1's TombstoneExternalID(102)!)
	//   -> must NEVER double-subtract base doc 2!
	// - Tombstones D1's fresh doc extID=200 (kills fresh_d1 completely!)
	d2, _ := delta.NewBuilder(11, 2, delta.BuilderConfig{MinOrdinal: 2000})
	_ = d2.AddDoc(delta.DeltaDocInput{
		ExternalID: 101,
		TokenCount: 35,
		Terms:      []delta.TermFreq{{Term: "eta", TF: 4}},
	})
	_ = d2.ShadowBaseOrdinal(2)
	_ = d2.TombstoneExternalID(200)
	raw2, _, err := d2.BuildBytes()
	if err != nil {
		t.Fatalf("d2.BuildBytes: %v", err)
	}

	// Delta 3:
	// - Tombstones extID=101 (kills D2's doc 101; base doc 1 ALREADY shadowed in D1 -> never double-counted!)
	// - Resurrects extID=102 with len 12, terms {resurrected}
	d3, _ := delta.NewBuilder(11, 3, delta.BuilderConfig{MinOrdinal: 3000})
	_ = d3.TombstoneExternalID(101)
	_ = d3.AddDoc(delta.DeltaDocInput{
		ExternalID: 102,
		TokenCount: 12,
		Terms:      []delta.TermFreq{{Term: "resurrected", TF: 2}},
	})
	raw3, _, err := d3.BuildBytes()
	if err != nil {
		t.Fatalf("d3.BuildBytes: %v", err)
	}

	stack, err := delta.OpenStackBytes([][]byte{raw1, raw2, raw3})
	if err != nil {
		t.Fatalf("OpenStackBytes: %v", err)
	}
	defer func() { _ = stack.Close() }()

	// Expected surviving corpus:
	// - Base doc 0 (len 10: alpha, common)
	// - Base doc 3 (len 40: delta, common)
	// - Base doc 4 (len 50: epsilon, common)
	// - Delta 3 doc extID=102 (len 12: resurrected)
	// Total N = 4, TotalDocLen = 112, AvgDocLen = 28.0, VocabSize = 5:
	//   alpha:1, common:3, delta:1, epsilon:1, resurrected:1
	// Dead terms (DF == 0): beta, gamma, only1, zeta, eta, fresh_d1.
	sf, err := BuildCombined(baseStats, stack)
	if err != nil {
		t.Fatalf("BuildCombined: %v", err)
	}
	defer func() { _ = sf.Close() }()

	baseSF, err := BuildCombined(baseStats, nil)
	if err != nil {
		t.Fatalf("BuildCombined base-only: %v", err)
	}
	defer func() { _ = baseSF.Close() }()

	ov, err := NewOverlay(baseSF, stack, OverlayOptions{
		DocLens:           baseDocLens,
		ResolveExternalID: baseStats.ResolveExternalID,
		BaseDocTermsFn:    baseStats.BaseDocTermsFn,
	})
	if err != nil {
		t.Fatalf("NewOverlay: %v", err)
	}
	defer func() { _ = ov.Close() }()

	mat, err := ov.Materialize()
	if err != nil {
		t.Fatalf("ov.Materialize: %v", err)
	}
	defer func() { _ = mat.Close() }()

	wantDF := map[string]uint64{
		"alpha": 1, "common": 3, "delta": 1, "epsilon": 1, "resurrected": 1,
		"beta": 0, "gamma": 0, "only1": 0, "zeta": 0, "eta": 0, "fresh_d1": 0,
	}

	for _, view := range []struct {
		name    string
		n       uint64
		totalDL uint64
		avg     float64
		vocab   uint64
		dfByT   func(string) uint64
		lookup  func(string) (uint32, bool)
		dfByID  func(uint32) uint64
	}{
		{"BuildCombined", sf.LiveDocCount(), sf.LiveTotalDocLen(), sf.AvgDocLen(), sf.VocabSize(), sf.DFByTerm, sf.LookupTermID, sf.DF},
		{"StatsOverlay", ov.LiveDocCount(), ov.LiveTotalDocLen(), ov.AvgDocLen(), ov.VocabSize(), ov.DFByTerm, ov.LookupTermID, ov.DF},
		{"MaterializedOverlay", mat.LiveDocCount(), mat.LiveTotalDocLen(), mat.AvgDocLen(), mat.VocabSize(), mat.DFByTerm, mat.LookupTermID, mat.DF},
	} {
		if view.n != 4 || view.totalDL != 112 || view.avg != 28.0 || view.vocab != 5 {
			t.Fatalf("%s totals mismatch: N=%d DL=%d avg=%v V=%d",
				view.name, view.n, view.totalDL, view.avg, view.vocab)
		}
		for term, expected := range wantDF {
			if got := view.dfByT(term); got != expected {
				t.Fatalf("%s DFByTerm(%q) = %d, want %d", view.name, term, got, expected)
			}
			id, ok := view.lookup(term)
			if expected == 0 {
				if ok {
					t.Fatalf("%s LookupTermID(%q) = (%d,true), want false for dead term", view.name, term, id)
				}
			} else {
				if !ok || view.dfByID(id) != expected {
					t.Fatalf("%s LookupTermID(%q) = (%d,%v) DF=%d, want %d", view.name, term, id, ok, view.dfByID(id), expected)
				}
			}
		}
	}

	// Verify dead base term ID also returns 0 through StatsOverlay.DF(baseID).
	only1BaseID, ok := baseSF.LookupTermID("only1")
	if !ok {
		t.Fatal("only1 missing from base")
	}
	if ov.DF(only1BaseID) != 0 || ov.IDF(only1BaseID) != 0 || ov.BM25Score(2, 10, only1BaseID, 1.2, 0.75) != 0 {
		t.Fatal("StatsOverlay failed to mask dead base termID to 0")
	}
	if ov.BaseDocCount() != 5 || ov.ShadowedBaseDocCount() != 2 || ov.LiveDeltaDocCount() != 1 || ov.DeltaSeq() != 3 {
		t.Fatalf("StatsOverlay provenance mismatch: base=%d shad=%d delta=%d seq=%d",
			ov.BaseDocCount(), ov.ShadowedBaseDocCount(), ov.LiveDeltaDocCount(), ov.DeltaSeq())
	}

	// Verify StatsOverlay.WriteFile round-trips cleanly.
	matPath := filepath.Join(t.TempDir(), "mat.vlxs")
	if _, err := ov.WriteFile(matPath); err != nil {
		t.Fatalf("ov.WriteFile: %v", err)
	}
	reopened, err := Open(matPath, WithExpectedBaseGen(11))
	if err != nil {
		t.Fatalf("Open materialized: %v", err)
	}
	defer func() { _ = reopened.Close() }()
	if reopened.LiveDocCount() != 4 || reopened.LiveTotalDocLen() != 112 || reopened.VocabSize() != 5 {
		t.Fatal("reopened materialized StatsFile mismatch")
	}
}

func TestReconcileUnderflowAndErrorGuards(t *testing.T) {
	// 1. Shadowed base ordinal count exceeds BaseDocCount -> underflow.
	d1, _ := delta.NewBuilder(3, 1, delta.BuilderConfig{MinOrdinal: 100})
	_ = d1.ShadowBaseOrdinal(0)
	_ = d1.ShadowBaseOrdinal(1)
	_ = d1.ShadowBaseOrdinal(2)
	raw1, _, _ := d1.BuildBytes()
	st1, _ := delta.OpenStackBytes([][]byte{raw1})
	defer func() { _ = st1.Close() }()

	if _, err := Reconcile(BaseCorpusStats{
		BaseGen: 3, DocCount: 2, TotalDocLen: 20, DocLens: []uint32{10, 10},
	}, st1); !errors.Is(err, ErrInvalidStats) || !errors.Is(err, ErrCorruptStats) {
		t.Fatalf("shadowed > baseDocCount err = %v, want ErrInvalidStats+ErrCorruptStats", err)
	}

	// 2. Shadowed base doc length exceeds BaseTotalDocLen -> underflow.
	d2, _ := delta.NewBuilder(3, 1, delta.BuilderConfig{MinOrdinal: 100})
	_ = d2.ShadowBaseOrdinal(0)
	raw2, _, _ := d2.BuildBytes()
	st2, _ := delta.OpenStackBytes([][]byte{raw2})
	defer func() { _ = st2.Close() }()

	if _, err := Reconcile(BaseCorpusStats{
		BaseGen: 3, DocCount: 2, TotalDocLen: 5, DocLens: []uint32{10, 10},
	}, st2); !errors.Is(err, ErrInvalidStats) || !errors.Is(err, ErrCorruptStats) {
		t.Fatalf("shadowedDocLen > baseTotalDocLen err = %v, want ErrInvalidStats+ErrCorruptStats", err)
	}

	// 3. Missing DocLens/DocLenFn when baseTotalDocLen > 0.
	if _, err := Reconcile(BaseCorpusStats{
		BaseGen: 3, DocCount: 2, TotalDocLen: 20,
	}, st2); !errors.Is(err, ErrInvalidStats) {
		t.Fatalf("missing DocLens err = %v, want ErrInvalidStats", err)
	}

	// 4. Section 5 shadowed DF exceeds base DF -> underflow.
	d3, _ := delta.NewBuilder(3, 1, delta.BuilderConfig{MinOrdinal: 100})
	_ = d3.ShadowBaseOrdinal(0)
	_ = d3.ShadowBaseOrdinal(1)
	_ = d3.RecordShadowedTermDF("alpha", 2)
	raw3, _, _ := d3.BuildBytes()
	st3, _ := delta.OpenStackBytes([][]byte{raw3})
	defer func() { _ = st3.Close() }()

	if _, err := Reconcile(BaseCorpusStats{
		BaseGen: 3, DocCount: 2, TotalDocLen: 20,
		Terms:   []BaseTermStats{{Term: "alpha", DF: 1}},
		DocLens: []uint32{10, 10},
	}, st3); !errors.Is(err, ErrInvalidStats) || !errors.Is(err, ErrCorruptStats) {
		t.Fatalf("shadowedDF > baseDF err = %v, want ErrInvalidStats+ErrCorruptStats", err)
	}

	// 5. BaseGen mismatch and closed stack.
	if _, err := Reconcile(BaseCorpusStats{BaseGen: 99, DocCount: 2, TotalDocLen: 20}, st2); !errors.Is(err, ErrBaseGenMismatch) {
		t.Fatalf("BaseGen mismatch err = %v, want ErrBaseGenMismatch", err)
	}
	stClosed, _ := delta.OpenStackBytes([][]byte{raw2})
	_ = stClosed.Close()
	if _, err := Reconcile(BaseCorpusStats{BaseGen: 3, DocCount: 2, TotalDocLen: 20}, stClosed); !errors.Is(err, ErrClosed) {
		t.Fatalf("closed stack err = %v, want ErrClosed", err)
	}

	// 6. NewOverlay error guards (nil base, closed base, numeric-only base without term dict).
	if _, err := NewOverlay(nil, st2, OverlayOptions{}); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("NewOverlay nil base err = %v", err)
	}
	bNum, _ := NewBuilder(BuilderConfig{BaseGen: 3, LiveDocCount: 5, LiveTotalDocLen: 50})
	_ = bNum.AddTermID(0, 2)
	sfNum, _ := bNum.Build()
	if _, err := NewOverlay(sfNum, st2, OverlayOptions{DocLens: []uint32{10, 10, 10, 10, 10}}); !errors.Is(err, ErrInvalidStats) {
		t.Fatalf("NewOverlay without term dict err = %v", err)
	}
	_ = sfNum.Close()
	if _, err := NewOverlay(sfNum, st2, OverlayOptions{}); !errors.Is(err, ErrClosed) {
		t.Fatalf("NewOverlay closed base err = %v", err)
	}
}

func TestPreserveBaseTermIDsAndDocLenFn(t *testing.T) {
	d1, _ := delta.NewBuilder(10, 1, delta.BuilderConfig{MinOrdinal: 5000})
	_ = d1.ShadowBaseOrdinal(0)
	_ = d1.RecordShadowedTermDF("alpha", 1)
	_ = d1.AddDoc(delta.DeltaDocInput{
		ExternalID: 777,
		TokenCount: 25,
		Terms:      []delta.TermFreq{{Term: "brand_new", TF: 2}, {Term: "retired_term", TF: 1}},
	})
	raw, _, _ := d1.BuildBytes()
	st, _ := delta.OpenStackBytes([][]byte{raw})
	defer func() { _ = st.Close() }()

	docLenMap := map[uint32]uint32{0: 15, 1: 35}
	sf, err := BuildCombined(BaseCorpusStats{
		BaseGen:             10,
		DocCount:            2,
		TotalDocLen:         50,
		PreserveBaseTermIDs: true,
		Terms: []BaseTermStats{
			{TermID: 42, Term: "alpha", DF: 2},
			{TermID: 7, Term: "beta", DF: 1},
			// Retired DF==0 base terms MUST still reserve their TermIDs:
			// - retired_term resurrected by delta keeps its original ID 99
			// - dead_never_used reserves ID 100 so brand_new gets 101 (never recycles 100)
			{TermID: 99, Term: "retired_term", DF: 0},
			{TermID: 100, Term: "dead_never_used", DF: 0},
		},
		DocLenFn: func(baseOrd uint32) (uint32, bool) {
			dl, ok := docLenMap[baseOrd]
			return dl, ok
		},
	}, st)
	if err != nil {
		t.Fatalf("BuildCombined preserveIDs+docLenFn: %v", err)
	}
	defer func() { _ = sf.Close() }()

	if sf.LiveDocCount() != 2 || sf.LiveTotalDocLen() != 60 || sf.AvgDocLen() != 30.0 {
		t.Fatalf("totals mismatch: N=%d DL=%d avg=%v", sf.LiveDocCount(), sf.LiveTotalDocLen(), sf.AvgDocLen())
	}
	if id, ok := sf.LookupTermID("alpha"); !ok || id != 42 || sf.DF(42) != 1 {
		t.Fatalf("alpha preserved ID failed: id=%d ok=%v df=%d", id, ok, sf.DF(42))
	}
	if id, ok := sf.LookupTermID("beta"); !ok || id != 7 || sf.DF(7) != 1 {
		t.Fatalf("beta preserved ID failed: id=%d ok=%v df=%d", id, ok, sf.DF(7))
	}
	if id, ok := sf.LookupTermID("retired_term"); !ok || id != 99 || sf.DF(99) != 1 {
		t.Fatalf("resurrected retired_term did not retain ID 99: id=%d ok=%v df=%d", id, ok, sf.DF(99))
	}
	if id, ok := sf.LookupTermID("brand_new"); !ok || id != 101 || sf.DF(101) != 1 {
		t.Fatalf("brand_new should be assigned 101 (never recycling 100): id=%d ok=%v df=%d", id, ok, sf.DF(101))
	}
	if _, ok := sf.LookupTermID("dead_never_used"); ok || sf.DF(100) != 0 {
		t.Fatal("dead_never_used should remain absent with DF 0")
	}

	// Out-of-bounds base ordinal (>= BaseDocCount) must fail closed even when DocLenFn returns ok.
	dOOB, _ := delta.NewBuilder(10, 1, delta.BuilderConfig{MinOrdinal: 5000})
	_ = dOOB.ShadowBaseOrdinal(100) // >= DocCount (2)
	_ = dOOB.RecordShadowedTermDF("alpha", 1)
	rawOOB, _, _ := dOOB.BuildBytes()
	stOOB, _ := delta.OpenStackBytes([][]byte{rawOOB})
	defer func() { _ = stOOB.Close() }()

	if _, err := BuildCombined(BaseCorpusStats{
		BaseGen:     10,
		DocCount:    2,
		TotalDocLen: 50,
		Terms:       []BaseTermStats{{Term: "alpha", DF: 2}},
		DocLenFn:    func(uint32) (uint32, bool) { return 10, true },
	}, stOOB); !errors.Is(err, ErrInvalidStats) || !errors.Is(err, ErrCorruptStats) {
		t.Fatalf("DocLenFn with baseOrd >= BaseDocCount err = %v, want ErrInvalidStats+ErrCorruptStats", err)
	}

	// Duplicate base term with DF == 0 must be rejected.
	if _, err := Reconcile(BaseCorpusStats{
		BaseGen:     10,
		DocCount:    2,
		TotalDocLen: 50,
		Terms: []BaseTermStats{
			{Term: "dup_zero", DF: 0},
			{Term: "dup_zero", DF: 0},
		},
	}, nil); !errors.Is(err, ErrInvalidStats) {
		t.Fatalf("duplicate DF==0 base term err = %v, want ErrInvalidStats", err)
	}
}

// TestEquivalenceMultiDeltaVsCompactedGroundTruth verifies exact 0-diff DF,
// LiveDocCount, LiveTotalDocLen, AvgDocLen, VocabSize, and <= 1e-12 (bit-exact)
// BM25 / BM25+ parity across 12,000 randomized queries against a freshly
// ground-truth compacted single-segment corpus over Base + 3 stacked deltas.
func TestEquivalenceMultiDeltaVsCompactedGroundTruth(t *testing.T) {
	rng := rand.New(rand.NewPCG(0x15c0ffee, 0x9e3779b97f4a7c15))
	dir := t.TempDir()

	const (
		numBaseDocs = 180
		numVocab    = 64
		numQueries  = 12000
	)
	vocab := make([]string, numVocab)
	for i := range vocab {
		vocab[i] = fmt.Sprintf("tok_%03d", i)
	}

	type docRecord struct {
		extID  uint64
		docLen uint32
		terms  map[string]uint32
	}

	makeRandomDoc := func(extID uint64, allowEmpty bool) docRecord {
		terms := make(map[string]uint32)
		var dl uint32
		if allowEmpty && rng.IntN(15) == 0 {
			return docRecord{extID: extID, docLen: 0, terms: terms}
		}
		k := 1 + rng.IntN(10)
		for range k {
			term := vocab[rng.IntN(numVocab)]
			tf := uint32(1 + rng.IntN(6))
			terms[term] += tf
			dl += tf
		}
		return docRecord{extID: extID, docLen: dl, terms: terms}
	}

	// Build Base corpus.
	baseDocs := make([]docRecord, numBaseDocs)
	extToBaseOrd := make(map[uint64]uint32, numBaseDocs)
	liveCorpus := make(map[uint64]docRecord, numBaseDocs)
	baseDocLens := make([]uint32, numBaseDocs)
	baseDF := make(map[string]uint64)
	var baseTotalDL uint64

	for i := 0; i < numBaseDocs; i++ {
		extID := uint64(1000 + i)
		d := makeRandomDoc(extID, true)
		baseDocs[i] = d
		extToBaseOrd[extID] = uint32(i)
		liveCorpus[extID] = d
		baseDocLens[i] = d.docLen
		baseTotalDL += uint64(d.docLen)
		for term := range d.terms {
			baseDF[term]++
		}
	}

	baseTerms := make([]BaseTermStats, 0, len(baseDF))
	for term, df := range baseDF {
		baseTerms = append(baseTerms, BaseTermStats{Term: term, DF: df})
	}
	baseStats := BaseCorpusStats{
		BaseGen:     101,
		DocCount:    uint64(numBaseDocs),
		TotalDocLen: baseTotalDL,
		Terms:       baseTerms,
		DocLens:     baseDocLens,
		ResolveExternalID: func(extID uint64) (uint32, bool) {
			ord, ok := extToBaseOrd[extID]
			return ord, ok
		},
		BaseDocTermsFn: func(baseOrd uint32, fn func(term string) bool) {
			for term := range baseDocs[baseOrd].terms {
				if !fn(term) {
					return
				}
			}
		},
	}

	// Build 3 stacked deltas with rich mixes of:
	// - fresh inserts
	// - updates/shadows of base docs
	// - updates of earlier delta docs
	// - tombstones of base docs
	// - tombstones of earlier delta docs
	// - resurrections of tombstoned docs
	deltaPaths := make([]string, 3)
	shadowedBaseOrds := make(map[uint32]bool)
	tombstonedExtIDs := make(map[uint64]bool)
	deltaCreatedExtIDs := make([]uint64, 0, 128)
	nextFreshExtID := uint64(50000)

	for gen := 0; gen < 3; gen++ {
		db, err := delta.NewBuilder(101, uint64(gen+1), delta.BuilderConfig{
			SourceTag:  "prop-stream",
			MinOrdinal: uint32(100000 + gen*10000),
		})
		if err != nil {
			t.Fatalf("delta.NewBuilder[%d]: %v", gen, err)
		}
		usedExt := make(map[uint64]bool)

		addDocToDelta := func(extID uint64) {
			if usedExt[extID] {
				return
			}
			usedExt[extID] = true
			d := makeRandomDoc(extID, true)
			tfs := make([]delta.TermFreq, 0, len(d.terms))
			for term, tf := range d.terms {
				tfs = append(tfs, delta.TermFreq{Term: term, TF: tf})
			}
			if baseOrd, isBase := extToBaseOrd[extID]; isBase && !shadowedBaseOrds[baseOrd] {
				_ = db.ShadowBaseOrdinal(baseOrd)
				shadowedBaseOrds[baseOrd] = true
				for term := range baseDocs[baseOrd].terms {
					_ = db.RecordShadowedTermDF(term, 1)
				}
			}
			if err := db.AddDoc(delta.DeltaDocInput{
				ExternalID: extID,
				TokenCount: d.docLen,
				Terms:      tfs,
			}); err != nil {
				t.Fatalf("AddDoc gen=%d ext=%d: %v", gen, extID, err)
			}
			delete(tombstonedExtIDs, extID)
			liveCorpus[extID] = d
		}

		tombstoneInDelta := func(extID uint64) {
			if usedExt[extID] || tombstonedExtIDs[extID] {
				return
			}
			usedExt[extID] = true
			if err := db.TombstoneExternalID(extID); err != nil {
				t.Fatalf("TombstoneExternalID gen=%d ext=%d: %v", gen, extID, err)
			}
			tombstonedExtIDs[extID] = true
			if baseOrd, isBase := extToBaseOrd[extID]; isBase && !shadowedBaseOrds[baseOrd] {
				_ = db.ShadowBaseOrdinal(baseOrd)
				shadowedBaseOrds[baseOrd] = true
				for term := range baseDocs[baseOrd].terms {
					_ = db.RecordShadowedTermDF(term, 1)
				}
			}
			delete(liveCorpus, extID)
		}

		// 1. Fresh inserts.
		for range 25 {
			extID := nextFreshExtID
			nextFreshExtID++
			addDocToDelta(extID)
			deltaCreatedExtIDs = append(deltaCreatedExtIDs, extID)
		}
		// 2. Updates of base docs (including repeat updates of already-shadowed base docs in later deltas).
		for range 30 {
			extID := uint64(1000 + rng.IntN(numBaseDocs))
			addDocToDelta(extID)
		}
		// 3. Tombstones of base docs.
		for range 20 {
			extID := uint64(1000 + rng.IntN(numBaseDocs))
			tombstoneInDelta(extID)
		}
		// 4. Updates & tombstones of earlier delta docs.
		if len(deltaCreatedExtIDs) > 0 {
			for range 15 {
				extID := deltaCreatedExtIDs[rng.IntN(len(deltaCreatedExtIDs))]
				addDocToDelta(extID)
			}
			for range 12 {
				extID := deltaCreatedExtIDs[rng.IntN(len(deltaCreatedExtIDs))]
				tombstoneInDelta(extID)
			}
		}

		p := filepath.Join(dir, fmt.Sprintf("d%d.vdelta", gen+1))
		if _, err := db.WriteFile(p); err != nil {
			t.Fatalf("delta.WriteFile[%d]: %v", gen, err)
		}
		deltaPaths[gen] = p
	}

	stack, err := delta.OpenStack(deltaPaths, delta.WithExpectedBaseGen(101))
	if err != nil {
		t.Fatalf("delta.OpenStack: %v", err)
	}
	defer func() { _ = stack.Close() }()

	// Build ground-truth freshly compacted single-segment corpus from surviving docs.
	gtN := uint64(len(liveCorpus))
	var gtTotalDL uint64
	gtDF := make(map[string]uint64)
	survivingDocs := make([]docRecord, 0, len(liveCorpus))
	for _, d := range liveCorpus {
		survivingDocs = append(survivingDocs, d)
		gtTotalDL += uint64(d.docLen)
		for term := range d.terms {
			gtDF[term]++
		}
	}
	slices.SortFunc(survivingDocs, func(a, b docRecord) int {
		if a.extID < b.extID {
			return -1
		}
		if a.extID > b.extID {
			return 1
		}
		return 0
	})
	gtAvg := AvgDocLenFrom(gtTotalDL, gtN)
	gtVocab := uint64(len(gtDF))

	// Build ground-truth standalone StatsFile from compacted corpus.
	gtBuilder, err := NewBuilder(BuilderConfig{
		BaseGen:         101,
		LiveDocCount:    gtN,
		LiveTotalDocLen: gtTotalDL,
	})
	if err != nil {
		t.Fatalf("gtBuilder: %v", err)
	}
	for term, df := range gtDF {
		if err := gtBuilder.AddTerm(term, df); err != nil {
			t.Fatalf("gtBuilder.AddTerm: %v", err)
		}
	}
	gtFile, err := gtBuilder.Build()
	if err != nil {
		t.Fatalf("gtBuilder.Build: %v", err)
	}
	defer func() { _ = gtFile.Close() }()

	// View 1: Reconcile (direct BaseDocTermsFn) -> in-memory StatsFile.
	sfDirect, err := BuildCombined(baseStats, stack)
	if err != nil {
		t.Fatalf("BuildCombined direct: %v", err)
	}
	defer func() { _ = sfDirect.Close() }()

	// B1 check: 3 deltas shadow base documents, so BaseDocTermsFn == nil must fail closed.
	baseNoDocTerms := baseStats
	baseNoDocTerms.BaseDocTermsFn = nil
	if _, err := Reconcile(baseNoDocTerms, stack); !errors.Is(err, ErrInvalidStats) {
		t.Fatalf("multi-segment base shadow without BaseDocTermsFn err = %v, want ErrInvalidStats", err)
	}

	// View 2: Reconcile -> disk VLXS0001 -> mmap Open.
	bDisk, err := Reconcile(baseStats, stack)
	if err != nil {
		t.Fatalf("Reconcile disk: %v", err)
	}
	vlxsPath := filepath.Join(dir, "combined.vlxs")
	if _, err := bDisk.WriteFile(vlxsPath); err != nil {
		t.Fatalf("WriteFile combined.vlxs: %v", err)
	}
	sfMmap, err := Open(vlxsPath, WithExpectedBaseGen(101))
	if err != nil {
		t.Fatalf("Open combined.vlxs: %v", err)
	}
	defer func() { _ = sfMmap.Close() }()

	// View 3: StatsOverlay over mmap base StatsFile + DeltaStack, plus Materialized copy.
	basePath := filepath.Join(dir, "base.vlxs")
	bBase, err := Reconcile(baseStats, nil)
	if err != nil {
		t.Fatalf("Reconcile base-only: %v", err)
	}
	if _, err := bBase.WriteFile(basePath); err != nil {
		t.Fatalf("WriteFile base.vlxs: %v", err)
	}
	baseFile, err := Open(basePath, WithExpectedBaseGen(101))
	if err != nil {
		t.Fatalf("Open base.vlxs: %v", err)
	}
	defer func() { _ = baseFile.Close() }()

	overlay, err := NewOverlay(baseFile, stack, OverlayOptions{
		DocLens:           baseDocLens,
		ResolveExternalID: baseStats.ResolveExternalID,
		BaseDocTermsFn:    baseStats.BaseDocTermsFn,
	})
	if err != nil {
		t.Fatalf("NewOverlay: %v", err)
	}
	defer func() { _ = overlay.Close() }()

	matFile, err := overlay.Materialize()
	if err != nil {
		t.Fatalf("overlay.Materialize: %v", err)
	}
	defer func() { _ = matFile.Close() }()

	// 1. Exact 0-diff corpus globals and per-term DF across ALL terms + unknown probes.
	type statsView interface {
		LiveDocCount() uint64
		LiveTotalDocLen() uint64
		AvgDocLen() float64
		VocabSize() uint64
		LookupTermID(string) (uint32, bool)
		DF(uint32) uint64
		IDF(uint32) float64
		DFByTerm(string) uint64
		IDFByTerm(string) float64
		BM25Score(tf, docLen, termID uint32, k1, b float64) float64
		BM25PlusScore(tf, docLen, termID uint32, k1, b, deltaParam float64) float64
		BM25ScoreByTerm(tf, docLen uint32, term string, k1, b float64) float64
		BM25ScoreBatch(tfs, docLens []uint32, termID uint32, k1, b float64, dst []float64) []float64
	}

	views := []struct {
		name string
		v    statsView
	}{
		{"reconcile-direct", sfDirect},
		{"reconcile-sec5-mmap", sfMmap},
		{"overlay", overlay},
		{"overlay-materialized", matFile},
	}

	allProbeTerms := append(slices.Clone(vocab), "nonexistent_term_a", "nonexistent_term_b")
	for _, vw := range views {
		if vw.v.LiveDocCount() != gtN ||
			vw.v.LiveTotalDocLen() != gtTotalDL ||
			vw.v.VocabSize() != gtVocab ||
			math.Float64bits(vw.v.AvgDocLen()) != math.Float64bits(gtAvg) {
			t.Fatalf("%s global mismatch: got (N=%d DL=%d avg=%v V=%d) want (N=%d DL=%d avg=%v V=%d)",
				vw.name, vw.v.LiveDocCount(), vw.v.LiveTotalDocLen(), vw.v.AvgDocLen(), vw.v.VocabSize(),
				gtN, gtTotalDL, gtAvg, gtVocab)
		}
		for _, term := range allProbeTerms {
			wantDF := gtDF[term]
			gotDF := vw.v.DFByTerm(term)
			if gotDF != wantDF {
				t.Fatalf("%s DFByTerm(%q) = %d, want %d", vw.name, term, gotDF, wantDF)
			}
			wantIDF := gtFile.IDFByTerm(term)
			gotIDF := vw.v.IDFByTerm(term)
			if math.Abs(gotIDF-wantIDF) > 1e-12 || math.Float64bits(gotIDF) != math.Float64bits(wantIDF) {
				t.Fatalf("%s IDFByTerm(%q) = %.17g, want %.17g", vw.name, term, gotIDF, wantIDF)
			}
			id, ok := vw.v.LookupTermID(term)
			if wantDF == 0 {
				if ok {
					t.Fatalf("%s LookupTermID(%q) = (%d, true), want false", vw.name, term, id)
				}
			} else {
				if !ok || vw.v.DF(id) != wantDF || math.Float64bits(vw.v.IDF(id)) != math.Float64bits(wantIDF) {
					t.Fatalf("%s TermID(%q -> %d) mismatch", vw.name, term, id)
				}
			}
		}
	}

	// 2. 12,000 randomized BM25 / BM25+ / Batch queries across surviving docs & terms.
	k1Choices := []float64{0.0, 0.9, DefaultBM25K1, 1.5, 2.0}
	bChoices := []float64{0.0, 0.3, 0.5, DefaultBM25B, 1.0}
	batchTF := make([]uint32, 8)
	batchDL := make([]uint32, 8)
	batchDst := make([]float64, 8)

	for q := 0; q < numQueries; q++ {
		d := survivingDocs[rng.IntN(len(survivingDocs))]
		term := vocab[rng.IntN(numVocab)]
		tf := d.terms[term]
		if tf == 0 && rng.IntN(3) == 0 {
			tf = uint32(1 + rng.IntN(5)) // synthetic TF probe for any surviving doc/term
		}
		k1 := k1Choices[rng.IntN(len(k1Choices))]
		bVal := bChoices[rng.IntN(len(bChoices))]

		wantBM25 := gtFile.BM25ScoreByTerm(tf, d.docLen, term, k1, bVal)
		wantPlus := gtFile.BM25PlusScoreByTerm(tf, d.docLen, term, k1, bVal, DefaultBM25PlusDelta)

		for _, vw := range views {
			gotByTerm := vw.v.BM25ScoreByTerm(tf, d.docLen, term, k1, bVal)
			if math.Abs(gotByTerm-wantBM25) > 1e-12 || math.Float64bits(gotByTerm) != math.Float64bits(wantBM25) {
				t.Fatalf("q=%d %s BM25ScoreByTerm(%q) = %.17g, want %.17g", q, vw.name, term, gotByTerm, wantBM25)
			}
			if id, ok := vw.v.LookupTermID(term); ok {
				gotByID := vw.v.BM25Score(tf, d.docLen, id, k1, bVal)
				if math.Abs(gotByID-wantBM25) > 1e-12 || math.Float64bits(gotByID) != math.Float64bits(wantBM25) {
					t.Fatalf("q=%d %s BM25Score(id=%d) = %.17g, want %.17g", q, vw.name, id, gotByID, wantBM25)
				}
				gotPlus := vw.v.BM25PlusScore(tf, d.docLen, id, k1, bVal, DefaultBM25PlusDelta)
				if math.Abs(gotPlus-wantPlus) > 1e-12 || math.Float64bits(gotPlus) != math.Float64bits(wantPlus) {
					t.Fatalf("q=%d %s BM25PlusScore(id=%d) = %.17g, want %.17g", q, vw.name, id, gotPlus, wantPlus)
				}
				if q%100 == 0 {
					for bi := range batchTF {
						bd := survivingDocs[rng.IntN(len(survivingDocs))]
						batchTF[bi] = bd.terms[term]
						batchDL[bi] = bd.docLen
					}
					gotB := vw.v.BM25ScoreBatch(batchTF, batchDL, id, k1, bVal, batchDst)
					for bi := range batchTF {
						wantB := gtFile.BM25ScoreByTerm(batchTF[bi], batchDL[bi], term, k1, bVal)
						if math.Abs(gotB[bi]-wantB) > 1e-12 || math.Float64bits(gotB[bi]) != math.Float64bits(wantB) {
							t.Fatalf("q=%d %s batch[%d] = %.17g, want %.17g", q, vw.name, bi, gotB[bi], wantB)
						}
					}
				}
			}
		}
	}
}
