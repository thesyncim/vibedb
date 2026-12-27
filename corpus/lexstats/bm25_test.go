package lexstats

import (
	"math"
	"math/rand/v2"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/internal/tin"
)

// referenceTinIDF matches internal/tin/query.go:idf bit-for-bit.
func referenceTinIDF(nDocs, df uint64) float64 {
	return math.Log1p((float64(nDocs-df) + 0.5) / (float64(df) + 0.5))
}

// referenceTinBM25One matches internal/tin/bm25.go:bm25One bit-for-bit.
func referenceTinBM25One(idf, avg, boost, f, dl, k1, b float64) float64 {
	norm := (1 - b) + float64(b*(dl/avg))
	den := f + float64(k1*norm)
	return boost * idf * f * (k1 + 1) / den
}

func TestBM25AndIDFExactTinParity(t *testing.T) {
	// Verify IDF matches internal/tin bit-for-bit across range and boundaries.
	cases := [][2]uint64{
		{1, 1},
		{1, 10},
		{5, 10},
		{10, 10},
		{3, 1000},
		{1, 1_000_000},
		{500_000, 1_000_000},
		{1, math.MaxUint64},
		{math.MaxUint64, math.MaxUint64},
	}
	for _, tc := range cases {
		df, n := tc[0], tc[1]
		got := IDF(df, n)
		want := referenceTinIDF(n, df)
		if math.Float64bits(got) != math.Float64bits(want) {
			t.Fatalf("IDF(%d, %d) = %.17g (0x%x), want %.17g (0x%x)",
				df, n, got, math.Float64bits(got), want, math.Float64bits(want))
		}
		if got <= 0 || math.IsNaN(got) || math.IsInf(got, 0) {
			t.Fatalf("IDF(%d, %d) = %v, want finite > 0", df, n, got)
		}
		// Verify agreement with math.Log(1 + (N-df+0.5)/(df+0.5)) within 1e-12.
		alt := math.Log(1 + (float64(n-df)+0.5)/(float64(df)+0.5))
		if math.Abs(got-alt) > 1e-12 {
			t.Fatalf("IDF(%d, %d) = %v diverges from math.Log(1+...) = %v", df, n, got, alt)
		}
	}

	// Strictly decreasing in df.
	for df := uint64(1); df < 100; df++ {
		if IDF(df+1, 100) >= IDF(df, 100) {
			t.Fatalf("IDF not strictly decreasing at df=%d", df)
		}
	}

	// Guard against 0 and uint64 underflow (df > n).
	for _, bad := range [][2]uint64{{0, 0}, {0, 10}, {1, 0}, {11, 10}, {math.MaxUint64, 1}} {
		if got := IDF(bad[0], bad[1]); got != 0 {
			t.Fatalf("IDF(%d, %d) = %v, want 0", bad[0], bad[1], got)
		}
		if got := RSJIDF(bad[0], bad[1]); got != 0 {
			t.Fatalf("RSJIDF(%d, %d) = %v, want 0", bad[0], bad[1], got)
		}
	}

	// Classic RSJ IDF properties: positive when df < N/2, negative when df > N/2.
	if rsjRare := RSJIDF(1, 100); rsjRare <= 0 {
		t.Fatalf("RSJIDF(1, 100) = %v, want > 0", rsjRare)
	}
	if rsjCommon := RSJIDF(80, 100); rsjCommon >= 0 {
		t.Fatalf("RSJIDF(80, 100) = %v, want < 0", rsjCommon)
	}

	// Exact bit-for-bit BM25 parity against internal/tin.bm25One.
	idfVal := IDF(7, 500)
	avg := AvgDocLenFrom(12345, 500)
	tfs := []uint32{0, 1, 2, 5, 17, 100}
	dls := []uint32{0, 1, 12, 25, 80, 500}
	for _, tf := range tfs {
		for _, dl := range dls {
			got := BM25(tf, dl, idfVal, avg, DefaultBM25K1, DefaultBM25B)
			if tf == 0 {
				if got != 0 {
					t.Fatalf("BM25(tf=0) = %v, want 0", got)
				}
				continue
			}
			want := referenceTinBM25One(idfVal, avg, 1.0, float64(tf), float64(dl), DefaultBM25K1, DefaultBM25B)
			if math.Float64bits(got) != math.Float64bits(want) {
				t.Fatalf("BM25(tf=%d, dl=%d) = %.17g, want %.17g", tf, dl, got, want)
			}

			gotBoosted := BM25Boosted(tf, dl, idfVal, avg, 2.5, DefaultBM25K1, DefaultBM25B)
			wantBoosted := referenceTinBM25One(idfVal, avg, 2.5, float64(tf), float64(dl), DefaultBM25K1, DefaultBM25B)
			if math.Float64bits(gotBoosted) != math.Float64bits(wantBoosted) {
				t.Fatalf("BM25Boosted(tf=%d, dl=%d) = %.17g, want %.17g", tf, dl, gotBoosted, wantBoosted)
			}

			gotPlus := BM25Plus(tf, dl, idfVal, avg, DefaultBM25K1, DefaultBM25B, DefaultBM25PlusDelta)
			if gotPlus <= got {
				t.Fatalf("BM25Plus(%d,%d) = %v should exceed BM25 %v", tf, dl, gotPlus, got)
			}
		}
	}

	// k1 == 0 identity: BM25 == idf for any tf > 0.
	if got := BM25(3, 50, idfVal, avg, 0, DefaultBM25B); math.Abs(got-idfVal) > 1e-12 {
		t.Fatalf("BM25(k1=0) = %v, want %v", got, idfVal)
	}
	// b == 1 with dl == 0 -> norm == 0, den == tf > 0.
	if got := BM25(2, 0, idfVal, avg, DefaultBM25K1, 1.0); math.Abs(got-idfVal*(DefaultBM25K1+1)) > 1e-12 {
		t.Fatalf("BM25(b=1,dl=0) = %v, want %v", got, idfVal*(DefaultBM25K1+1))
	}

	// Batch bit-for-bit parity (both pre-allocated dst reuse and nil dst growth).
	batchTFs := []uint32{0, 1, 3, 7, 15, 2}
	batchDLs := []uint32{10, 20, 30, 40, 50, 0}
	dst := make([]float64, 6)
	gotBatch := BM25Batch(batchTFs, batchDLs, idfVal, avg, DefaultBM25K1, DefaultBM25B, dst)
	gotBatchNil := BM25Batch(batchTFs, batchDLs, idfVal, avg, DefaultBM25K1, DefaultBM25B, nil)
	gotPlusBatch := BM25PlusBatch(batchTFs, batchDLs, idfVal, avg, DefaultBM25K1, DefaultBM25B, DefaultBM25PlusDelta, nil)
	for i := range batchTFs {
		want := BM25(batchTFs[i], batchDLs[i], idfVal, avg, DefaultBM25K1, DefaultBM25B)
		if math.Float64bits(gotBatch[i]) != math.Float64bits(want) || math.Float64bits(gotBatchNil[i]) != math.Float64bits(want) {
			t.Fatalf("BM25Batch[%d] mismatch: got=%v nil=%v want=%v", i, gotBatch[i], gotBatchNil[i], want)
		}
		wantPlus := BM25Plus(batchTFs[i], batchDLs[i], idfVal, avg, DefaultBM25K1, DefaultBM25B, DefaultBM25PlusDelta)
		if math.Float64bits(gotPlusBatch[i]) != math.Float64bits(wantPlus) {
			t.Fatalf("BM25PlusBatch[%d] mismatch: got=%v want=%v", i, gotPlusBatch[i], wantPlus)
		}
	}

	// Mismatched slice lengths & empty slices.
	if short := BM25Batch([]uint32{1, 2, 3}, []uint32{10}, idfVal, avg, DefaultBM25K1, DefaultBM25B, nil); len(short) != 1 {
		t.Fatalf("BM25Batch mismatched len = %d, want 1", len(short))
	}
	if empty := BM25Batch(nil, nil, idfVal, avg, DefaultBM25K1, DefaultBM25B, dst); len(empty) != 0 {
		t.Fatalf("BM25Batch empty len = %d, want 0", len(empty))
	}
	if emptyP := BM25PlusBatch([]uint32{1, 2}, []uint32{10}, idfVal, avg, DefaultBM25K1, DefaultBM25B, 1.0, nil); len(emptyP) != 1 {
		t.Fatalf("BM25PlusBatch mismatched len = %d, want 1", len(emptyP))
	}
	if emptyP0 := BM25PlusBatch(nil, nil, idfVal, avg, DefaultBM25K1, DefaultBM25B, 1.0, dst); len(emptyP0) != 0 {
		t.Fatalf("BM25PlusBatch empty len = %d, want 0", len(emptyP0))
	}

	// Invalid / non-finite parameters fail safe to 0 (never NaN/Inf).
	badParams := [][4]float64{
		{idfVal, 0, 1.2, 0.75},
		{idfVal, -1, 1.2, 0.75},
		{idfVal, math.NaN(), 1.2, 0.75},
		{idfVal, math.Inf(1), 1.2, 0.75},
		{math.NaN(), avg, 1.2, 0.75},
		{math.Inf(1), avg, 1.2, 0.75},
		{idfVal, avg, -0.1, 0.75},
		{idfVal, avg, math.NaN(), 0.75},
		{idfVal, avg, 1.2, -0.1},
		{idfVal, avg, 1.2, 1.1},
		{idfVal, avg, 1.2, math.NaN()},
	}
	for _, p := range badParams {
		if v := BM25(2, 10, p[0], p[1], p[2], p[3]); v != 0 {
			t.Fatalf("BM25 invalid params %v = %v, want 0", p, v)
		}
		if v := BM25Boosted(2, 10, p[0], p[1], 1.0, p[2], p[3]); v != 0 {
			t.Fatalf("BM25Boosted invalid params %v = %v, want 0", p, v)
		}
		if v := BM25Plus(2, 10, p[0], p[1], p[2], p[3], 1.0); v != 0 {
			t.Fatalf("BM25Plus invalid params %v = %v, want 0", p, v)
		}
		out := BM25Batch([]uint32{2}, []uint32{10}, p[0], p[1], p[2], p[3], nil)
		if out[0] != 0 {
			t.Fatalf("BM25Batch invalid params %v = %v, want 0", p, out[0])
		}
		outP := BM25PlusBatch([]uint32{2}, []uint32{10}, p[0], p[1], p[2], p[3], 1.0, nil)
		if outP[0] != 0 {
			t.Fatalf("BM25PlusBatch invalid params %v = %v, want 0", p, outP[0])
		}
	}
	if BM25Boosted(2, 10, idfVal, avg, 0, 1.2, 0.75) != 0 ||
		BM25Boosted(2, 10, idfVal, avg, -1, 1.2, 0.75) != 0 ||
		BM25Boosted(2, 10, idfVal, avg, math.NaN(), 1.2, 0.75) != 0 {
		t.Fatal("BM25Boosted should return 0 for invalid boost")
	}
	if BM25Plus(2, 10, idfVal, avg, 1.2, 0.75, -0.5) != 0 ||
		BM25Plus(2, 10, idfVal, avg, 1.2, 0.75, math.Inf(1)) != 0 {
		t.Fatal("BM25Plus should return 0 for invalid delta")
	}
	// AvgDocLenFrom returns +0.0 (not -0.0) when empty.
	if math.Float64bits(AvgDocLenFrom(0, 0)) != 0 || math.Float64bits(AvgDocLenFrom(0, 10)) != 0 {
		t.Fatal("AvgDocLenFrom zero should return +0.0")
	}
}

// TestCrossPackageTinBitExactParity imports VibeDB's real internal/tin scorer
// and proves bit-for-bit IEEE-754 identity (math.Float64bits) between tin.Index
// BM25 scores and lexstats.StatsFile / lexstats.StatsOverlay scores (both
// default boost=1 and custom boost=2.5) across a multi-document corpus.
func TestCrossPackageTinBitExactParity(t *testing.T) {
	rng := rand.New(rand.NewPCG(0x71071071, 0xabcdef0123456789))
	vocab := []string{
		"alpha", "beta", "gamma", "delta", "epsilon",
		"vector", "matrix", "scalar", "bucket", "stream",
		"signal", "packet", "metric", "sensor", "widget",
	}

	const numDocs = 40
	type docInfo struct {
		id     uint64
		text   string
		docLen uint32
		tf     map[string]uint32
	}

	ix := tin.NewIndex()
	docs := make([]docInfo, numDocs)
	dfMap := make(map[string]uint64)
	var totalTokens uint64

	for i := 0; i < numDocs; i++ {
		nToks := 3 + rng.IntN(25)
		words := make([]string, nToks)
		tf := make(map[string]uint32)
		for j := 0; j < nToks; j++ {
			w := vocab[rng.IntN(len(vocab))]
			words[j] = w
			tf[w]++
		}
		text := strings.Join(words, " ")
		ix.Add(tin.DocID(i+1), text)
		docs[i] = docInfo{id: uint64(i + 1), text: text, docLen: uint32(nToks), tf: tf}
		totalTokens += uint64(nToks)
		for w := range tf {
			dfMap[w]++
		}
	}

	b, err := NewBuilder(BuilderConfig{
		BaseGen:         1,
		LiveDocCount:    numDocs,
		LiveTotalDocLen: totalTokens,
	})
	if err != nil {
		t.Fatalf("NewBuilder: %v", err)
	}
	for w, df := range dfMap {
		if err := b.AddTerm(w, df); err != nil {
			t.Fatalf("AddTerm(%q): %v", w, err)
		}
	}
	sf, err := b.Build()
	if err != nil {
		t.Fatalf("Build: %v", err)
	}
	defer func() { _ = sf.Close() }()

	// Compare every term's BM25 scores bit-for-bit against internal/tin.Index.Score.
	for _, term := range vocab {
		if dfMap[term] == 0 {
			continue
		}
		q, err := ix.ParseTINQL(term)
		if err != nil {
			t.Fatalf("ParseTINQL(%q): %v", term, err)
		}
		hits := ix.Score(q, 0, nil)
		if uint64(len(hits)) != dfMap[term] {
			t.Fatalf("tin hits(%q) = %d, want %d", term, len(hits), dfMap[term])
		}
		termID, ok := sf.LookupTermID(term)
		if !ok {
			t.Fatalf("LookupTermID(%q) missing", term)
		}
		for _, h := range hits {
			d := docs[int(h.Doc)-1]
			got := sf.BM25Score(d.tf[term], d.docLen, termID, DefaultBM25K1, DefaultBM25B)
			if math.Float64bits(got) != math.Float64bits(h.Score) {
				t.Fatalf("bit-exact parity failed for term=%q doc=%d: lexstats=%.17g (0x%x) vs tin=%.17g (0x%x)",
					term, h.Doc, got, math.Float64bits(got), h.Score, math.Float64bits(h.Score))
			}
			gotByTerm := sf.BM25ScoreByTerm(d.tf[term], d.docLen, term, DefaultBM25K1, DefaultBM25B)
			if math.Float64bits(gotByTerm) != math.Float64bits(h.Score) {
				t.Fatalf("BM25ScoreByTerm parity failed for term=%q doc=%d", term, h.Doc)
			}
		}

		// Boosted query bit-exact parity (boost = 2.5).
		qBoost := q
		qBoost.Boost = 2.5
		hitsBoost := ix.Score(qBoost, 0, nil)
		for _, h := range hitsBoost {
			d := docs[int(h.Doc)-1]
			got := sf.BM25BoostedScore(d.tf[term], d.docLen, termID, 2.5, DefaultBM25K1, DefaultBM25B)
			if math.Float64bits(got) != math.Float64bits(h.Score) {
				t.Fatalf("boosted bit-exact parity failed for term=%q doc=%d: lexstats=%.17g (0x%x) vs tin=%.17g (0x%x)",
					term, h.Doc, got, math.Float64bits(got), h.Score, math.Float64bits(h.Score))
			}
		}
	}
}
