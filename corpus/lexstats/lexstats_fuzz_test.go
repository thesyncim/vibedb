package lexstats

import (
	"encoding/binary"
	"math"
	"testing"

	"github.com/thesyncim/vibedb/corpus/delta"
)

func resignVLXSImage(img []byte) {
	if uint64(len(img)) < HeaderSize {
		return
	}
	bodyHash := computeBodyXXH64(img[HeaderSize:])
	binary.LittleEndian.PutUint64(img[headerBodyHashOff:headerBodyHashOff+8], bodyHash)
	hdrHash := computeHeaderXXH64(img[:HeaderSize])
	binary.LittleEndian.PutUint64(img[headerHashOff:headerHashEnd], hdrHash)
}

func exerciseOpenedStatsFile(t *testing.T, sf *StatsFile) {
	t.Helper()
	if err := sf.VerifyIntegrity(); err != nil {
		t.Fatalf("VerifyIntegrity failed after OpenBytes succeeded: %v", err)
	}
	n := sf.LiveDocCount()
	totalDL := sf.LiveTotalDocLen()
	avg := sf.AvgDocLen()
	if wantAvg := AvgDocLenFrom(totalDL, n); math.Float64bits(avg) != math.Float64bits(wantAvg) {
		t.Fatalf("AvgDocLen=%v want %v", avg, wantAvg)
	}

	vocab := sf.VocabSize()
	limit := uint32(vocab)
	if limit > 64 {
		limit = 64
	}
	dst := make([]float64, 4)
	tfs := []uint32{1, 2, 3, 4}
	dls := []uint32{1, 10, 20, 50}

	for i := uint32(0); i < limit; i++ {
		id, df, ok := sf.TermStatAt(i)
		if !ok || df == 0 || df > n {
			t.Fatalf("TermStatAt(%d) invalid: id=%d df=%d ok=%v n=%d", i, id, df, ok, n)
		}
		if got := sf.DF(id); got != df {
			t.Fatalf("DF(%d)=%d != %d", id, got, df)
		}
		gotIDF := sf.IDF(id)
		if math.IsNaN(gotIDF) || math.IsInf(gotIDF, 0) || gotIDF <= 0 {
			t.Fatalf("IDF(%d)=%v invalid", id, gotIDF)
		}
		sc := sf.BM25Score(2, 10, id, DefaultBM25K1, DefaultBM25B)
		if math.IsNaN(sc) || math.IsInf(sc, 0) || sc < 0 {
			t.Fatalf("BM25Score(%d)=%v invalid", id, sc)
		}
		out := sf.BM25ScoreBatch(tfs, dls, id, DefaultBM25K1, DefaultBM25B, dst)
		if len(out) != len(tfs) {
			t.Fatalf("BM25ScoreBatch len=%d want %d", len(out), len(tfs))
		}
		if sf.HasTermDict() {
			tb, tid, tdf, tok := sf.TermAt(i)
			if !tok || len(tb) == 0 || cap(tb) != len(tb) {
				t.Fatalf("TermAt(%d) invalid", i)
			}
			ts := string(tb)
			gotID, found := sf.LookupTermID(ts)
			if !found || gotID != tid {
				t.Fatalf("LookupTermID(%q)=(%d,%v) want (%d,true)", ts, gotID, found, tid)
			}
			if gotDF := sf.DFByTerm(ts); gotDF != tdf {
				t.Fatalf("DFByTerm(%q)=%d want %d", ts, gotDF, tdf)
			}
		}
	}
}

func buildFuzzStatsSeed(mode int) []byte {
	switch mode {
	case 0:
		b, _ := NewBuilder(BuilderConfig{BaseGen: 1, LiveDocCount: 0, LiveTotalDocLen: 0})
		raw, _, _ := b.BuildBytes()
		return raw
	case 1:
		b, _ := NewBuilder(BuilderConfig{BaseGen: 2, DeltaSeq: 1, LiveDocCount: 10, LiveTotalDocLen: 120})
		_ = b.AddTerm("alpha", 4)
		_ = b.AddTerm("beta", 10)
		_ = b.AddTerm("gamma", 1)
		raw, _, _ := b.BuildBytes()
		return raw
	case 2:
		b, _ := NewBuilder(BuilderConfig{BaseGen: 3, LiveDocCount: 20, LiveTotalDocLen: 200})
		_ = b.AddTermID(5, 3)
		_ = b.AddTermID(99, 15)
		raw, _, _ := b.BuildBytes()
		return raw
	default:
		b, _ := NewBuilder(BuilderConfig{BaseGen: 4, LiveDocCount: 15, LiveTotalDocLen: 90})
		_ = b.AddTermWithID(100, "zeta", 2)
		_ = b.AddTermWithID(10, "alpha", 7)
		raw, _, _ := b.BuildBytes()
		return raw
	}
}

func FuzzDecodeStats(f *testing.F) {
	s0 := buildFuzzStatsSeed(0)
	s1 := buildFuzzStatsSeed(1)
	s2 := buildFuzzStatsSeed(2)
	s3 := buildFuzzStatsSeed(3)

	f.Add(s0)
	f.Add(s1)
	f.Add(s2)
	f.Add(s3)
	f.Add([]byte{})
	f.Add([]byte("VLXS0001"))
	f.Add(s1[:HeaderSize-1])
	f.Add(s1[:HeaderSize])
	f.Add(s1[:SectionAlign-1])

	f.Fuzz(func(t *testing.T, data []byte) {
		// 1. Fuzz raw bytes (magic, version, truncation, checksum checks).
		if sf, err := OpenBytes(data); err == nil {
			exerciseOpenedStatsFile(t, sf)
			_ = sf.Close()
		}

		// 2. Fuzz checksum-resigned copy so header invariants, padding checks,
		// and Section 0 / Section 1 structural parsers receive deep coverage.
		if uint64(len(data)) >= HeaderSize {
			cp := make([]byte, len(data))
			copy(cp, data)
			resignVLXSImage(cp)
			if sf, err := OpenBytes(cp); err == nil {
				exerciseOpenedStatsFile(t, sf)
				_ = sf.Close()
			}
		}
	})
}

func FuzzMergeStats(f *testing.F) {
	f.Add([]byte{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16})
	f.Add([]byte{0, 0, 0, 0, 255, 128, 64, 32})
	f.Add([]byte{42, 7, 19, 3, 88, 12, 55, 99, 1, 2, 3, 4})

	vocab := []string{"alpha", "beta", "gamma", "delta", "epsilon", "zeta", "eta", "theta"}

	f.Fuzz(func(t *testing.T, script []byte) {
		if len(script) < 4 {
			return
		}
		cursor := 0
		nextByte := func() byte {
			b := script[cursor%len(script)]
			cursor++
			return b
		}

		type docState struct {
			extID  uint64
			docLen uint32
			terms  map[string]uint32
		}

		// Build small base corpus (0..12 docs).
		nBase := int(nextByte() % 13)
		baseDocs := make([]docState, nBase)
		extToBase := make(map[uint64]uint32, nBase)
		live := make(map[uint64]docState, nBase)
		baseDocLens := make([]uint32, nBase)
		baseDF := make(map[string]uint64)
		var baseTotalDL uint64

		for i := 0; i < nBase; i++ {
			extID := uint64(100 + i)
			mask := nextByte()
			terms := make(map[string]uint32)
			var dl uint32
			for ti, term := range vocab {
				if mask&(1<<uint(ti)) != 0 {
					tf := uint32(1 + (nextByte() % 4))
					terms[term] = tf
					dl += tf
					baseDF[term]++
				}
			}
			ds := docState{extID: extID, docLen: dl, terms: terms}
			baseDocs[i] = ds
			extToBase[extID] = uint32(i)
			live[extID] = ds
			baseDocLens[i] = dl
			baseTotalDL += uint64(dl)
		}

		baseTerms := make([]BaseTermStats, 0, len(baseDF))
		for term, df := range baseDF {
			baseTerms = append(baseTerms, BaseTermStats{Term: term, DF: df})
		}
		baseStats := BaseCorpusStats{
			BaseGen:     77,
			DocCount:    uint64(nBase),
			TotalDocLen: baseTotalDL,
			Terms:       baseTerms,
			DocLens:     baseDocLens,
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

		// Build 1..3 stacked deltas from fuzz bytes.
		nDeltas := 1 + int(nextByte()%3)
		blobs := make([][]byte, 0, nDeltas)
		shadowedBaseOrd := make(map[uint32]bool)
		tombstonedExt := make(map[uint64]bool)

		for d := 0; d < nDeltas; d++ {
			db, err := delta.NewBuilder(77, uint64(d+1), delta.BuilderConfig{
				MinOrdinal: uint32(10000 + d*1000),
			})
			if err != nil {
				t.Fatalf("delta.NewBuilder: %v", err)
			}
			usedInThisDelta := make(map[uint64]bool)
			nOps := int(nextByte() % 8)
			for op := 0; op < nOps; op++ {
				kind := nextByte() % 3
				extID := uint64(100 + int(nextByte()%20))
				if usedInThisDelta[extID] {
					continue
				}
				usedInThisDelta[extID] = true

				switch kind {
				case 0: // Tombstone
					if tombstonedExt[extID] {
						continue // DeltaStack rejects redundant re-tombstone
					}
					_ = db.TombstoneExternalID(extID)
					tombstonedExt[extID] = true
					if baseOrd, isBase := extToBase[extID]; isBase && !shadowedBaseOrd[baseOrd] {
						_ = db.ShadowBaseOrdinal(baseOrd)
						shadowedBaseOrd[baseOrd] = true
						for term := range baseDocs[baseOrd].terms {
							_ = db.RecordShadowedTermDF(term, 1)
						}
					}
					delete(live, extID)
				default: // Insert or update/resurrect
					mask := nextByte()
					terms := make(map[string]uint32)
					tfs := make([]delta.TermFreq, 0, len(vocab))
					var dl uint32
					for ti, term := range vocab {
						if mask&(1<<uint(ti)) != 0 {
							tf := uint32(1 + (nextByte() % 4))
							terms[term] = tf
							tfs = append(tfs, delta.TermFreq{Term: term, TF: tf})
							dl += tf
						}
					}
					if baseOrd, isBase := extToBase[extID]; isBase && !shadowedBaseOrd[baseOrd] {
						_ = db.ShadowBaseOrdinal(baseOrd)
						shadowedBaseOrd[baseOrd] = true
						for term := range baseDocs[baseOrd].terms {
							_ = db.RecordShadowedTermDF(term, 1)
						}
					}
					_ = db.AddDoc(delta.DeltaDocInput{
						ExternalID: extID,
						TokenCount: dl,
						Terms:      tfs,
					})
					delete(tombstonedExt, extID)
					live[extID] = docState{extID: extID, docLen: dl, terms: terms}
				}
			}
			raw, _, err := db.BuildBytes()
			if err != nil {
				t.Fatalf("delta.BuildBytes: %v", err)
			}
			blobs = append(blobs, raw)
		}

		stack, err := delta.OpenStackBytes(blobs)
		if err != nil {
			t.Fatalf("OpenStackBytes: %v", err)
		}
		defer func() { _ = stack.Close() }()

		// Ground truth from surviving live docs.
		wantN := uint64(len(live))
		var wantTotalDL uint64
		wantDF := make(map[string]uint64)
		for _, ds := range live {
			wantTotalDL += uint64(ds.docLen)
			for term := range ds.terms {
				wantDF[term]++
			}
		}
		wantAvg := AvgDocLenFrom(wantTotalDL, wantN)
		wantVocab := uint64(len(wantDF))

		// Verify Reconcile (with BaseDocTermsFn) always matches ground truth.
		sf, err := BuildCombined(baseStats, stack)
		if err != nil {
			t.Fatalf("BuildCombined: %v", err)
		}
		defer func() { _ = sf.Close() }()

		// Also verify StatsOverlay over a materialized pure base StatsFile.
		baseOnly, err := BuildCombined(baseStats, nil)
		if err != nil {
			t.Fatalf("BuildCombined baseOnly: %v", err)
		}
		defer func() { _ = baseOnly.Close() }()

		ov, err := NewOverlay(baseOnly, stack, OverlayOptions{
			DocLens:           baseDocLens,
			ResolveExternalID: baseStats.ResolveExternalID,
			BaseDocTermsFn:    baseStats.BaseDocTermsFn,
		})
		if err != nil {
			t.Fatalf("NewOverlay: %v", err)
		}
		defer func() { _ = ov.Close() }()

		type checkView struct {
			name    string
			n       uint64
			totalDL uint64
			avg     float64
			vocab   uint64
			dfFn    func(string) uint64
			bm25Fn  func(uint32, uint32, string) float64
		}
		views := []checkView{
			{
				"reconcile", sf.LiveDocCount(), sf.LiveTotalDocLen(), sf.AvgDocLen(), sf.VocabSize(),
				sf.DFByTerm, func(tf, dl uint32, term string) float64 {
					return sf.BM25ScoreByTerm(tf, dl, term, DefaultBM25K1, DefaultBM25B)
				},
			},
			{
				"overlay", ov.LiveDocCount(), ov.LiveTotalDocLen(), ov.AvgDocLen(), ov.VocabSize(),
				ov.DFByTerm, func(tf, dl uint32, term string) float64 {
					return ov.BM25ScoreByTerm(tf, dl, term, DefaultBM25K1, DefaultBM25B)
				},
			},
		}

		// When Section 5 fast path (BaseDocTermsFn == nil) is invoked:
		// if it succeeds (<= 1 shadowing segment with Section 5 present), it must
		// match ground truth identically; if rejected (B1 multi-segment shadow or
		// B2 empty-doc shadow without Section 5), it must fail closed cleanly.
		baseStatsSec5 := baseStats
		baseStatsSec5.BaseDocTermsFn = nil
		if sfSec5, sec5Err := BuildCombined(baseStatsSec5, stack); sec5Err == nil {
			defer func() { _ = sfSec5.Close() }()
			views = append(views, checkView{
				"sec5", sfSec5.LiveDocCount(), sfSec5.LiveTotalDocLen(), sfSec5.AvgDocLen(), sfSec5.VocabSize(),
				sfSec5.DFByTerm, func(tf, dl uint32, term string) float64 {
					return sfSec5.BM25ScoreByTerm(tf, dl, term, DefaultBM25K1, DefaultBM25B)
				},
			})
		}

		for _, check := range views {
			if check.n != wantN || check.totalDL != wantTotalDL || check.vocab != wantVocab ||
				math.Float64bits(check.avg) != math.Float64bits(wantAvg) {
				t.Fatalf("%s mismatch: got (N=%d DL=%d avg=%v V=%d) want (N=%d DL=%d avg=%v V=%d)",
					check.name, check.n, check.totalDL, check.avg, check.vocab,
					wantN, wantTotalDL, wantAvg, wantVocab)
			}
			for _, term := range vocab {
				gotDF := check.dfFn(term)
				if gotDF != wantDF[term] {
					t.Fatalf("%s DF(%q)=%d want %d", check.name, term, gotDF, wantDF[term])
				}
				wantScore := BM25(2, 10, IDF(wantDF[term], wantN), wantAvg, DefaultBM25K1, DefaultBM25B)
				gotScore := check.bm25Fn(2, 10, term)
				if math.Abs(gotScore-wantScore) > 1e-12 {
					t.Fatalf("%s BM25(%q)=%v want %v", check.name, term, gotScore, wantScore)
				}
			}
		}
	})
}
