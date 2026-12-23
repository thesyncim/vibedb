package pgfts

import (
	"fmt"
	"math"
	"math/rand/v2"
	"strings"
	"testing"
)

func buildBMWTestCorpus(numDocs, numTerms int, seed uint64, skewed bool) (*BP128Index, *BP128BMWIndex, []string) {
	b := NewBP128Builder(ConfigSimple)
	vocab := make([]string, numTerms)
	for i := range vocab {
		vocab[i] = fmt.Sprintf("t%04d", i)
	}
	rng := rand.New(rand.NewPCG(seed, seed^0x9e3779b97f4a7c15))
	var sb strings.Builder
	for d := range numDocs {
		sb.Reset()
		// Vary document length widely to stress BM25 length normalization.
		docTerms := 4 + rng.IntN(20)
		if d%97 == 0 {
			docTerms = 1
		} else if d%53 == 0 {
			docTerms = 48
		}
		for j := range docTerms {
			if j > 0 {
				sb.WriteByte(' ')
			}
			var ti int
			if skewed {
				// Zipf-like skew: hot terms appear in almost every doc, rare terms in few.
				u := rng.Float64()
				ti = int(float64(numTerms) * math.Pow(u, 2.6))
				if ti >= numTerms {
					ti = numTerms - 1
				}
			} else {
				ti = rng.IntN(numTerms)
			}
			sb.WriteString(vocab[ti])
			// Occasional bursty TF spikes to test block-max quantization tightness.
			if rng.IntN(17) == 0 {
				reps := 1 + rng.IntN(6)
				for range reps {
					sb.WriteByte(' ')
					sb.WriteString(vocab[ti])
				}
			}
		}
		b.AddDocBytes([]byte(sb.String()))
	}
	idx := b.Build()
	return idx, BuildBP128BMW(idx), vocab
}

func makeORQuery(terms []string) *TSQuery {
	var q TSQuery
	_ = ParseTSQueryInto(&q, strings.Join(terms, " | "))
	return &q
}

func makeANDQuery(terms []string) *TSQuery {
	var q TSQuery
	_ = ParseTSQueryInto(&q, strings.Join(terms, " & "))
	return &q
}

func assertHitsEqual(t *testing.T, label string, got, want []BM25Hit) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("%s: len got=%d want=%d (got=%v want=%v)", label, len(got), len(want), got, want)
	}
	for i := range want {
		if got[i].DocID != want[i].DocID || math.Float32bits(got[i].Score) != math.Float32bits(want[i].Score) {
			t.Fatalf("%s: hit[%d] got=(%d,%.9g) want=(%d,%.9g)",
				label, i, got[i].DocID, got[i].Score, want[i].DocID, want[i].Score)
		}
	}
}

func TestBP128BMWQuantizationStrictlyConservative(t *testing.T) {
	idx, bmw, _ := buildBMWTestCorpus(2500, 120, 42, true)
	var docs [bp128BlockDocs]uint32
	var tfs [bp128BlockDocs]uint32
	for ti := range idx.NumTerms() {
		bs := int(idx.termBlockOffs[ti])
		be := int(idx.termBlockOffs[ti+1])
		idf := bm25IDF(idx.numDocs, int(idx.termDF[ti]))
		termBound := bmw.TermMaxScore(ti)
		var prev uint32
		hasPrev := false
		for bi := bs; bi < be; bi++ {
			blk := idx.blockMeta[bi]
			cnt := int(blk.count)
			docBytes := bp128PackedBytes(cnt, blk.docBits)
			tfBytes := bp128PackedBytes(cnt, blk.tfBits)
			rawDocs := idx.postings[blk.dataOff : blk.dataOff+uint32(docBytes)]
			rawTFs := idx.postings[blk.dataOff+uint32(docBytes) : blk.dataOff+uint32(docBytes+tfBytes)]
			if cnt == bp128BlockDocs {
				bp128Unpack128Impl(rawDocs, blk.docBits, &docs)
				bp128Unpack128Impl(rawTFs, blk.tfBits, &tfs)
			} else {
				bp128UnpackBlockScalar(rawDocs, cnt, blk.docBits, docs[:cnt])
				bp128UnpackBlockScalar(rawTFs, cnt, blk.tfBits, tfs[:cnt])
			}
			bBound := bmw.BlockMaxScore(ti, bi)
			if bBound > termBound {
				t.Fatalf("ti=%d bi=%d blockBound=%g > termBound=%g", ti, bi, bBound, termBound)
			}
			for i := range cnt {
				if hasPrev {
					prev = prev + docs[i] + 1
				} else {
					prev = docs[i]
					hasPrev = true
				}
				sc := bm25Score(idf, tfs[i]+1, idx.docLens[prev], idx.avgDocLen)
				if sc > bBound {
					t.Fatalf("ti=%d bi=%d doc=%d score=%g > blockBound=%g (q=%d)",
						ti, bi, prev, sc, bBound, bmw.blockMaxQ[bi])
				}
				if sc > termBound {
					t.Fatalf("ti=%d bi=%d doc=%d score=%g > termBound=%g", ti, bi, prev, sc, termBound)
				}
			}
		}
	}
	if bpp := bmw.ExtraBytesPerPosting(); bpp > 0.05 {
		t.Fatalf("unexpectedly high block-max overhead: %.5f B/posting", bpp)
	}
}

func TestBP128BMWParityRandomized1500Queries(t *testing.T) {
	for _, tc := range []struct {
		name   string
		docs   int
		terms  int
		skewed bool
		seed   uint64
	}{
		{"skewed_3000", 3000, 150, true, 101},
		{"uniform_3000", 3000, 150, false, 202},
	} {
		t.Run(tc.name, func(t *testing.T) {
			idx, bmw, vocab := buildBMWTestCorpus(tc.docs, tc.terms, tc.seed, tc.skewed)
			rng := rand.New(rand.NewPCG(tc.seed+7, tc.seed+19))
			var refSc BP128Scratch
			var bmwSc BP128BMWScratch
			bmwSc.RecordStats = true
			var refHits, bmwHits []BM25Hit
			ks := []int{1, 5, 10, 25, 100, tc.docs + 10}

			// 750 random multi-term OR + AND queries per corpus = 1,500 total.
			for qi := range 750 {
				nt := 1 + rng.IntN(7)
				qTerms := make([]string, nt)
				qBytes := make([][]byte, nt)
				for j := range nt {
					if rng.IntN(25) == 0 {
						qTerms[j] = "missingterm"
					} else {
						qTerms[j] = vocab[rng.IntN(len(vocab))]
					}
					qBytes[j] = []byte(qTerms[j])
				}
				k := ks[rng.IntN(len(ks))]
				mode := BMWModeOR
				var tsq *TSQuery
				if qi%2 == 0 {
					tsq = makeORQuery(qTerms)
					refHits, _ = idx.SearchBM25Into(tsq, k, refHits[:0], &refSc)
				} else {
					mode = BMWModeAND
					tsq = makeANDQuery(qTerms)
					var handled bool
					refHits, handled, _ = idx.SearchBM25ExactInto(tsq, k, refHits[:0], &refSc)
					if !handled {
						t.Fatalf("expected AND query %d to be handled", qi)
					}
				}
				bmwHits, _ = bmw.SearchTopKBMWInto(qBytes, mode, k, bmwHits[:0], &bmwSc)
				assertHitsEqual(t, fmt.Sprintf("%s/q%d/mode=%d/k=%d/terms=%v", tc.name, qi, mode, k, qTerms), bmwHits, refHits)

				// Verify SearchTSQueryBMWInto wrapper matches too.
				var wrapHits []BM25Hit
				var handled bool
				wrapHits, handled, _ = bmw.SearchTSQueryBMWInto(tsq, k, wrapHits[:0], &bmwSc)
				if !handled {
					t.Fatalf("SearchTSQueryBMWInto declined q%d", qi)
				}
				assertHitsEqual(t, fmt.Sprintf("%s/wrap/q%d", tc.name, qi), wrapHits, refHits)
			}
		})
	}
}

func TestBP128BMWEdgeCases(t *testing.T) {
	// Identical scores + deterministic DocID tie-break + partial final block (<128).
	b := NewBP128Builder(ConfigSimple)
	for range 300 {
		b.AddDocBytes([]byte("alpha beta gamma"))
	}
	idx := b.Build()
	bmw := BuildBP128BMW(idx)
	var sc BP128BMWScratch
	var refSc BP128Scratch

	// Nil / empty / k=0.
	var nilBMW *BP128BMWIndex
	if got, err := nilBMW.SearchTopKBMWInto([][]byte{[]byte("alpha")}, BMWModeOR, 10, nil, &sc); err != nil || len(got) != 0 {
		t.Fatalf("nil BMW: got=%v err=%v", got, err)
	}
	if got, err := bmw.SearchTopKBMWInto(nil, BMWModeOR, 10, nil, &sc); err != nil || len(got) != 0 {
		t.Fatalf("empty terms: got=%v err=%v", got, err)
	}
	if got, err := bmw.SearchTopKBMWInto([][]byte{[]byte("alpha")}, BMWModeOR, 0, nil, &sc); err != nil || len(got) != 0 {
		t.Fatalf("k=0: got=%v err=%v", got, err)
	}
	// Unknown terms.
	if got, err := bmw.SearchTopKBMWInto([][]byte{[]byte("nope")}, BMWModeOR, 10, nil, &sc); err != nil || len(got) != 0 {
		t.Fatalf("unknown OR: got=%v err=%v", got, err)
	}
	if got, err := bmw.SearchTopKBMWInto([][]byte{[]byte("alpha"), []byte("nope")}, BMWModeAND, 10, nil, &sc); err != nil || len(got) != 0 {
		t.Fatalf("unknown AND: got=%v err=%v", got, err)
	}

	// Duplicate query terms must score once.
	dupTerms := [][]byte{[]byte("alpha"), []byte("alpha"), []byte("beta")}
	qDup := makeORQuery([]string{"alpha", "alpha", "beta"})
	wantDup, _ := idx.SearchBM25Into(qDup, 10, nil, &refSc)
	gotDup, _ := bmw.SearchTopKBMWInto(dupTerms, BMWModeOR, 10, nil, &sc)
	assertHitsEqual(t, "dup_or", gotDup, wantDup)
	// Identical scores: DocIDs must be 0..9 in strictly ascending order!
	for i := range 10 {
		if gotDup[i].DocID != uint32(i) {
			t.Fatalf("tie-break[%d]: got docID=%d want=%d", i, gotDup[i].DocID, i)
		}
	}

	// Duplicate terms in AND mode.
	qDupAND := makeANDQuery([]string{"alpha", "alpha", "beta"})
	wantDupAND, _, _ := idx.SearchBM25ExactInto(qDupAND, 10, nil, &refSc)
	gotDupAND, _ := bmw.SearchTopKBMWInto(dupTerms, BMWModeAND, 10, nil, &sc)
	assertHitsEqual(t, "dup_and", gotDupAND, wantDupAND)

	// k > numDocs.
	gotAll, _ := bmw.SearchTopKBMWInto([][]byte{[]byte("alpha")}, BMWModeOR, 9999, nil, &sc)
	if len(gotAll) != 300 {
		t.Fatalf("k>numDocs len=%d want=300", len(gotAll))
	}

	// Single term with partial final block.
	wantSingle, _ := idx.SearchBM25Into(makeORQuery([]string{"gamma"}), 50, nil, &refSc)
	gotSingle, _ := bmw.SearchTopKBMWInto([][]byte{[]byte("gamma")}, BMWModeOR, 50, nil, &sc)
	assertHitsEqual(t, "single_term", gotSingle, wantSingle)

	// Complex TSQuery shapes decline cleanly (handled=false).
	var qNot, qMixed, qPrefix TSQuery
	_ = ParseTSQueryInto(&qNot, "alpha & !beta")
	_ = ParseTSQueryInto(&qMixed, "(alpha & beta) | gamma")
	_ = ParseTSQueryInto(&qPrefix, "alp:*")
	for _, qc := range []*TSQuery{&qNot, &qMixed, &qPrefix} {
		if _, handled, _ := bmw.SearchTSQueryBMWInto(qc, 10, nil, &sc); handled {
			t.Fatalf("expected complex TSQuery to return handled=false")
		}
	}
}

func TestBP128BMWZeroAllocsWarm(t *testing.T) {
	_, bmw, vocab := buildBMWTestCorpus(2000, 100, 77, true)
	var sc BP128BMWScratch
	dst := make([]BM25Hit, 0, 16)
	terms := [][]byte{[]byte(vocab[2]), []byte(vocab[10]), []byte(vocab[30])}
	single := [][]byte{[]byte(vocab[5])}
	qOR := makeORQuery([]string{vocab[2], vocab[10], vocab[30]})
	qAND := makeANDQuery([]string{vocab[2], vocab[10]})

	// Warmup all paths.
	for range 5 {
		dst, _ = bmw.SearchTopKBMWInto(terms, BMWModeOR, 10, dst, &sc)
		dst, _ = bmw.SearchTopKBMWInto(terms[:2], BMWModeAND, 10, dst, &sc)
		dst, _ = bmw.SearchTopKBMWInto(single, BMWModeOR, 10, dst, &sc)
		dst, _, _ = bmw.SearchTSQueryBMWInto(qOR, 10, dst, &sc)
		dst, _, _ = bmw.SearchTSQueryBMWInto(qAND, 10, dst, &sc)
	}

	checks := []struct {
		name string
		fn   func()
	}{
		{"OR", func() { dst, _ = bmw.SearchTopKBMWInto(terms, BMWModeOR, 10, dst, &sc) }},
		{"AND", func() { dst, _ = bmw.SearchTopKBMWInto(terms[:2], BMWModeAND, 10, dst, &sc) }},
		{"SingleTerm", func() { dst, _ = bmw.SearchTopKBMWInto(single, BMWModeOR, 10, dst, &sc) }},
		{"TSQueryOR", func() { dst, _, _ = bmw.SearchTSQueryBMWInto(qOR, 10, dst, &sc) }},
		{"TSQueryAND", func() { dst, _, _ = bmw.SearchTSQueryBMWInto(qAND, 10, dst, &sc) }},
	}
	for _, ck := range checks {
		if a := testing.AllocsPerRun(100, ck.fn); a != 0 {
			t.Fatalf("%s allocated %.2f times warm, want 0", ck.name, a)
		}
	}
}

func BenchmarkBP128BMWVsExhaustive100k(b *testing.B) {
	const numDocs = 100_000
	idx, bmw, vocab := buildBMWTestCorpus(numDocs, 400, 12345, true)
	b.Logf("corpus: docs=%d terms=%d postings=%d bp128_B/p=%.3f bmw_extra_B/p=%.5f total_extra_B=%d",
		idx.NumDocs(), idx.NumTerms(), idx.TotalPostings(), idx.BytesPerPosting(),
		bmw.ExtraBytesPerPosting(), bmw.ExtraBytes())

	cases := []struct {
		name  string
		terms []string
		mode  BMWMode
		k     int
	}{
		{"skew_or_top10", []string{vocab[1], vocab[5], vocab[25]}, BMWModeOR, 10},
		{"common_or_top10", []string{vocab[0], vocab[1], vocab[2], vocab[3]}, BMWModeOR, 10},
		{"skew_and_top10", []string{vocab[2], vocab[12], vocab[60]}, BMWModeAND, 10},
		{"single_top10", []string{vocab[1]}, BMWModeOR, 10},
	}

	var refSc BP128Scratch
	var bmwSc BP128BMWScratch
	refHits := make([]BM25Hit, 0, 32)
	bmwHits := make([]BM25Hit, 0, 32)

	for _, tc := range cases {
		rawTerms := make([][]byte, len(tc.terms))
		for i, s := range tc.terms {
			rawTerms[i] = []byte(s)
		}
		var tsq *TSQuery
		if tc.mode == BMWModeOR {
			tsq = makeORQuery(tc.terms)
		} else {
			tsq = makeANDQuery(tc.terms)
		}

		// Record exact block-skip percentage once.
		bmwSc.RecordStats = true
		bmwHits, _ = bmw.SearchTopKBMWInto(rawTerms, tc.mode, tc.k, bmwHits, &bmwSc)
		var skipPct float64
		if bmwSc.Stats.BlocksTotal > 0 {
			skipPct = 100.0 * float64(bmwSc.Stats.BlocksSkipped) / float64(bmwSc.Stats.BlocksTotal)
		}
		bmwSc.RecordStats = false

		b.Run(tc.name+"/exhaustive_bp128", func(b *testing.B) {
			b.ReportAllocs()
			for range b.N {
				if tc.mode == BMWModeOR {
					refHits, _ = idx.SearchBM25Into(tsq, tc.k, refHits, &refSc)
				} else {
					refHits, _, _ = idx.SearchBM25ExactInto(tsq, tc.k, refHits, &refSc)
				}
			}
		})

		b.Run(tc.name+"/bmw_wand", func(b *testing.B) {
			b.ReportAllocs()
			for range b.N {
				bmwHits, _ = bmw.SearchTopKBMWInto(rawTerms, tc.mode, tc.k, bmwHits, &bmwSc)
			}
			b.ReportMetric(skipPct, "skip_%")
			b.ReportMetric(bmw.ExtraBytesPerPosting(), "extra_B/p")
		})
	}
}
