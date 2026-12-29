package query

import (
	"fmt"
	"math"
	"math/rand/v2"
	"slices"
	"sort"
	"testing"

	"github.com/thesyncim/vibedb-ext/alloctest"
	exprjit "github.com/thesyncim/vibeexpr"
	"github.com/thesyncim/vibetin/tin"
)

type tinBM25Fixture struct {
	nDocs      int
	k1, b, avg float64
	docIDs     []int64
	docLens    []float64
	tagCol     []int64
	ratingCol  []float64
	prefixCol  []int64
	tfCols     [][]float64
	bitsets    [exprjit.MaxBitsets][]uint64
	slotBits   [exprjit.MaxBitsets]uint64
	terms      []exprjit.BM25TermSpec
	filter     []exprjit.JSONBPredicate
	jsonbSlot  uint8
}

func buildTinBM25Fixture(nDocs, nTerms int, seed uint64, hybrid, withTies bool) tinBM25Fixture {
	rng := rand.New(rand.NewPCG(seed, seed^0x9e3779b97f4a7c15))
	words := (nDocs + 63) >> 6
	f := tinBM25Fixture{
		nDocs:     nDocs,
		k1:        1.2,
		b:         0.75,
		avg:       48.0,
		docIDs:    make([]int64, nDocs),
		docLens:   make([]float64, nDocs),
		tagCol:    make([]int64, nDocs),
		ratingCol: make([]float64, nDocs),
		prefixCol: make([]int64, nDocs),
		tfCols:    make([][]float64, nTerms),
		terms:     make([]exprjit.BM25TermSpec, nTerms),
		jsonbSlot: uint8(exprjit.MaxBitsets - 1),
	}
	prefixes := []string{"news", "docs", "blog", "wiki", "misc"}
	for r := range nDocs {
		f.docIDs[r] = int64(r)
		f.docLens[r] = float64(12 + rng.IntN(96))
		f.tagCol[r] = int64(rng.IntN(16))
		f.ratingCol[r] = float64(rng.IntN(100)) * 0.1
		f.prefixCol[r] = exprjit.EncodePrefixBE(prefixes[rng.IntN(len(prefixes))])
	}
	for ti := range nTerms {
		bm := make([]uint64, words)
		density := 20 + (ti*13)%35
		for r := range nDocs {
			if rng.IntN(100) < density {
				bm[r>>6] |= uint64(1) << uint(r&63)
			}
		}
		f.bitsets[ti] = bm
		f.slotBits[ti] = uint64(nDocs)
		tf := make([]float64, nDocs)
		for r := range nDocs {
			tf[r] = float64(1 + rng.IntN(6))
		}
		f.tfCols[ti] = tf
		tfBase := uint8(2)
		if hybrid {
			tfBase = 5
		}
		f.terms[ti] = exprjit.BM25TermSpec{
			Slot:  uint8(ti),
			TFCol: tfBase + uint8(ti),
			IDF:   0.6 + float64(rng.IntN(25))*0.15,
		}
	}
	if hybrid {
		jbm := make([]uint64, words)
		for r := range nDocs {
			if rng.IntN(100) < 50 {
				jbm[r>>6] |= uint64(1) << uint(r&63)
			}
		}
		f.bitsets[f.jsonbSlot] = jbm
		f.slotBits[f.jsonbSlot] = uint64(nDocs)
		f.filter = []exprjit.JSONBPredicate{
			{Kind: exprjit.JSONBPredBitsetSlot, Slots: []uint8{f.jsonbSlot}},
			{Kind: exprjit.JSONBPredIntRange, Col: 1, IntLo: 3, IntHi: 11},
			{Kind: exprjit.JSONBPredF64Range, Col: 3, F64Lo: 2.0, F64Hi: 8.5},
			{Kind: exprjit.JSONBPredPrefixEq, Col: 4, PrefixVal: "docs", Negate: true},
		}
	}
	if withTies && nDocs >= 16 {
		// Force multiple exact-tie clusters across document ranges.
		for _, r := range []int{3, 7, 11, nDocs / 2, nDocs - 2} {
			f.docLens[r] = 48.0
			f.tagCol[r] = 7
			f.ratingCol[r] = 5.0
			f.prefixCol[r] = exprjit.EncodePrefixBE("news")
			for ti := range nTerms {
				f.bitsets[ti][r>>6] |= uint64(1) << uint(r&63)
				f.tfCols[ti][r] = 3.0
			}
			if hybrid {
				f.bitsets[f.jsonbSlot][r>>6] |= uint64(1) << uint(r&63)
			}
		}
	}
	return f
}

func (f *tinBM25Fixture) request(k, offset int, desc bool) tinBM25TopKRequest {
	in := exprjit.EvalInput{
		RowCount:        f.nDocs,
		Bitsets:         f.bitsets,
		BitsetSlotsBits: f.slotBits,
	}
	numCols := 2 + len(f.terms)
	docLenCol := uint8(1)
	in.Cols[0] = f.docIDs
	if len(f.filter) > 0 {
		numCols = 5 + len(f.terms)
		docLenCol = 2
		in.Cols[1] = f.tagCol
		in.F64Cols[2] = f.docLens
		in.F64Cols[3] = f.ratingCol
		in.Cols[4] = f.prefixCol
		for ti := range f.terms {
			in.F64Cols[5+ti] = f.tfCols[ti]
		}
	} else {
		in.F64Cols[1] = f.docLens
		for ti := range f.terms {
			in.F64Cols[2+ti] = f.tfCols[ti]
		}
	}
	return tinBM25TopKRequest{
		Spec: exprjit.BM25TopKSpec{
			NumCols:   numCols,
			DocIDCol:  0,
			DocLenCol: docLenCol,
			Terms:     f.terms,
			K1:        f.k1,
			B:         f.b,
			AvgDL:     f.avg,
			Filter:    f.filter,
		},
		Input:  in,
		TopK:   k,
		Offset: offset,
		Desc:   desc,
	}
}

// scalarBM25FullOracle mirrors BuildTINBM25TopKProgram's exact arithmetic and
// sorts every matching document for differential verification and benchmarking.
func scalarBM25FullOracle(f *tinBM25Fixture, desc bool, out []tin.Scored) []tin.Scored {
	out = out[:0]
	cBase := f.k1 * (1.0 - f.b)
	cSlope := (f.k1 * f.b) / f.avg
	k1p1 := f.k1 + 1.0
	newsPfx := exprjit.EncodePrefixBE("docs")
	hasHybrid := len(f.filter) > 0
	var weights [exprjit.MaxBitsets]float64
	for ti, tm := range f.terms {
		weights[ti] = tm.IDF * k1p1
	}
	for r := range f.nDocs {
		id := f.docIDs[r]
		if id < 0 || uint64(id) >= uint64(f.nDocs) {
			continue
		}
		wi := uint64(id) >> 6
		bit := uint64(1) << (uint64(id) & 63)
		if hasHybrid {
			if (f.bitsets[f.jsonbSlot][wi] & bit) == 0 {
				continue
			}
			if f.tagCol[r] < 3 || f.tagCol[r] > 11 {
				continue
			}
			if f.ratingCol[r] < 2.0 || f.ratingCol[r] > 8.5 {
				continue
			}
			if f.prefixCol[r] == newsPfx {
				continue
			}
		}
		var ln float64
		if !hasHybrid && desc {
			// Matches vibeexpr tryEvalBM25TopKNoNull's native multiply-add expression.
			ln = cBase + cSlope*f.docLens[r]
		} else {
			// Matches vibeexpr evalSingleRowScore's separate OpF64Mul + OpF64Add.
			ln = cBase + float64(cSlope*f.docLens[r])
		}
		matched := false
		score := 0.0
		for ti := range f.terms {
			if (f.bitsets[ti][wi] & bit) != 0 {
				matched = true
				tf := f.tfCols[ti][r]
				score += (weights[ti] * tf) / (tf + ln)
			}
		}
		if matched && !math.IsNaN(score) {
			out = append(out, tin.Scored{Doc: tin.DocID(id), Score: score})
		}
	}
	slices.SortFunc(out, func(a, b tin.Scored) int {
		if a.Score != b.Score {
			if desc {
				if a.Score > b.Score {
					return -1
				}
				return 1
			}
			if a.Score < b.Score {
				return -1
			}
			return 1
		}
		if a.Doc < b.Doc {
			return -1
		}
		if a.Doc > b.Doc {
			return 1
		}
		return 0
	})
	return out
}

func assertScoredEqual(t *testing.T, label string, got, want []tin.Scored, bitExact bool) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("%s: len got=%d want=%d", label, len(got), len(want))
	}
	for i := range want {
		sameBits := math.Float64bits(got[i].Score) == math.Float64bits(want[i].Score)
		diff := math.Abs(got[i].Score - want[i].Score)
		if got[i].Doc != want[i].Doc || (bitExact && !sameBits) || (!bitExact && diff > 1e-14) {
			t.Fatalf("%s row %d: got=(%d, %.17g) want=(%d, %.17g) diff=%g",
				label, i, got[i].Doc, got[i].Score, want[i].Doc, want[i].Score, diff)
		}
	}
}

func TestTinVibeExprBM25TopKParity(t *testing.T) {
	cases := []struct {
		name     string
		nDocs    int
		nTerms   int
		hybrid   bool
		withTies bool
		ks       []int
	}{
		{"empty_corpus", 0, 2, false, false, []int{0, 1, 10}},
		{"single_term_ties", 400, 1, false, true, []int{0, 1, 10, 100, 1000}},
		{"multi_term_ties", 600, 4, false, true, []int{1, 10, 100, 2000}},
		{"hybrid_single_term", 500, 1, true, true, []int{1, 10, 100, 1000}},
		{"hybrid_multi_term", 800, 3, true, true, []int{1, 10, 100, 5000}},
		{"small_k_gt_docs", 7, 2, false, true, []int{1, 10, 100}},
	}
	for ci, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := buildTinBM25Fixture(tc.nDocs, tc.nTerms, uint64(2026+ci*37), tc.hybrid, tc.withTies)
			for _, desc := range []bool{true, false} {
				full := scalarBM25FullOracle(&f, desc, nil)
				for _, k := range tc.ks {
					for _, offset := range []int{0, 3, 50} {
						if k == 0 && offset > 0 {
							continue
						}
						req := f.request(k, offset, desc)
						got, ok, err := execTinBM25TopK(&req, nil)
						if err != nil {
							t.Fatalf("desc=%v k=%d offset=%d err=%v", desc, k, offset, err)
						}
						if !ok {
							t.Fatalf("desc=%v k=%d offset=%d unexpectedly declined", desc, k, offset)
						}
						from := min(offset, len(full))
						to := min(offset+k, len(full))
						if k == 0 || tc.nDocs == 0 {
							from, to = 0, 0
						}
						label := fmt.Sprintf("desc=%v k=%d off=%d", desc, k, offset)
						// DynamicTopKExecutor (hybrid/ASC) matches unfused IEEE-754 bit-for-bit;
						// unfiltered DESC uses tryEvalBM25TopKNoNull whose multiply-add contraction
						// may differ by up to 1 ULP depending on compiler flags.
						bitExact := tc.hybrid || !desc
						assertScoredEqual(t, label, got, full[from:to], bitExact)
					}
				}
			}
		})
	}
}

func TestTinVibeExprBM25TopKFallbackAndOffHeap(t *testing.T) {
	// Unsupported shapes decline cleanly with ok=false.
	reqBad := tinBM25TopKRequest{TopK: -1}
	if _, ok, err := execTinBM25TopK(&reqBad, nil); ok || err != nil {
		t.Fatalf("negative TopK: ok=%v err=%v", ok, err)
	}
	reqOverflow := tinBM25TopKRequest{TopK: 10, Offset: math.MaxInt, Input: exprjit.EvalInput{RowCount: 10}}
	if _, ok, err := execTinBM25TopK(&reqOverflow, nil); ok || err != nil {
		t.Fatalf("overflow window: ok=%v err=%v", ok, err)
	}
	reqNoTerms := tinBM25TopKRequest{TopK: 5, Input: exprjit.EvalInput{RowCount: 10}}
	if _, ok, err := execTinBM25TopK(&reqNoTerms, nil); ok || err != nil {
		t.Fatalf("zero terms: ok=%v err=%v", ok, err)
	}
	tooMany := make([]exprjit.BM25TermSpec, exprjit.MaxBitsets+1)
	reqTooMany := tinBM25TopKRequest{TopK: 5, Input: exprjit.EvalInput{RowCount: 10}, Spec: exprjit.BM25TopKSpec{Terms: tooMany}}
	if _, ok, err := execTinBM25TopK(&reqTooMany, nil); ok || err != nil {
		t.Fatalf("too many terms: ok=%v err=%v", ok, err)
	}

	// Zero-copy off-heap vibemem-backed columns produce identical Top-K output.
	f := buildTinBM25Fixture(1024, 2, 9991, true, true)
	offIDs, err := exprjit.NewOffHeapInt64Slice(nil, f.nDocs)
	if err != nil {
		t.Fatal(err)
	}
	defer offIDs.Release()
	if err := offIDs.AppendSlice(f.docIDs); err != nil {
		t.Fatal(err)
	}
	offDL, err := exprjit.NewOffHeapFloat64Slice(nil, f.nDocs)
	if err != nil {
		t.Fatal(err)
	}
	defer offDL.Release()
	if err := offDL.AppendSlice(f.docLens); err != nil {
		t.Fatal(err)
	}
	req := f.request(10, 0, true)
	req.Input.Cols[0] = offIDs.Data()
	req.Input.F64Cols[2] = offDL.Data()
	got, ok, err := execTinBM25TopK(&req, nil)
	if err != nil || !ok {
		t.Fatalf("off-heap exec: ok=%v err=%v", ok, err)
	}
	want := scalarBM25FullOracle(&f, true, nil)[:10]
	assertScoredEqual(t, "offheap_hybrid_desc_k10", got, want, true)
}

func TestTinVibeExprRankHitsParity(t *testing.T) {
	// >= exprjit.MorselRows triggers DynamicTopKExecutor over off-heap score buffer.
	const n = 20000
	rng := rand.New(rand.NewPCG(77, 13))
	base := make([]tin.Scored, n)
	for i := range n {
		score := float64(rng.IntN(25)) * 0.25 // dense ties
		base[i] = tin.Scored{Doc: tin.DocID(i * 3), Score: score}
	}
	for _, k := range []int{1, 10, 100, 1024} {
		for _, desc := range []bool{true, false} {
			got := append([]tin.Scored(nil), base...)
			want := append([]tin.Scored(nil), base...)
			got = rankTinTopKHits(got, desc, k)
			sort.SliceStable(want, func(i, j int) bool {
				if desc {
					return want[i].Score > want[j].Score
				}
				return want[i].Score < want[j].Score
			})
			want = want[:k]
			assertScoredEqual(t, fmt.Sprintf("rankHits desc=%v k=%d", desc, k), got, want, true)
		}
	}

	// Warm zero-alloc gate for pooled DynamicTopKExecutor.
	buf := make([]tin.Scored, len(base))
	copy(buf, base)
	_ = rankTinTopKHits(buf, false, 10)
	if a := alloctest.PerRun(50, func() {
		copy(buf, base)
		got := rankTinTopKHits(buf, false, 10)
		if len(got) != 10 {
			panic("short top-k output")
		}
	}); a != 0 {
		t.Fatalf("rankTinTopKHits warm allocs = %v, want 0", a)
	}
}

func BenchmarkTinVibeExprTopK(b *testing.B) {
	const (
		nDocs  = 100_000
		nTerms = 3
		topK   = 10
	)
	f := buildTinBM25Fixture(nDocs, nTerms, 424242, false, true)
	req := f.request(topK, 0, true)
	prog, err := exprjit.BuildTINBM25TopKProgram(req.Spec)
	if err != nil {
		b.Fatal(err)
	}
	cache := exprjit.NewCodeCache(exprjit.DefaultCodeCacheBytes)
	defer func() { _ = cache.Close() }()
	cp, err := cache.Compile(prog)
	if err != nil {
		b.Fatal(err)
	}
	defer cp.Release()

	fHybrid := buildTinBM25Fixture(nDocs, nTerms, 424242, true, true)
	reqHybrid := fHybrid.request(topK, 0, true)
	progHybrid, err := exprjit.BuildTINBM25TopKProgram(reqHybrid.Spec)
	if err != nil {
		b.Fatal(err)
	}
	dynExec, err := exprjit.NewDynamicTopKExecutor(exprjit.DynamicTopKConfig{
		K:     topK,
		Cache: cache,
	})
	if err != nil {
		b.Fatal(err)
	}
	defer func() { _ = dynExec.Close() }()

	idx := make([]int32, topK)
	scores := make([]float64, topK)
	oracleOut := make([]tin.Scored, 0, nDocs)

	b.Run("ScalarGo_100k_K10", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			oracleOut = scalarBM25FullOracle(&f, true, oracleOut)
			if len(oracleOut) < topK {
				b.Fatal("short output")
			}
		}
	})
	b.Run("VibeExprBM25_100k_K10", func(b *testing.B) {
		in := req.Input
		in.TopK = topK
		in.OutTopKIdx = idx
		in.OutTopKScore = scores
		b.ReportAllocs()
		for b.Loop() {
			var res exprjit.EvalResult
			if err := cp.Eval(&in, &res); err != nil {
				b.Fatal(err)
			}
			exprjit.SortTopKF64Desc(idx[:res.Count], scores[:res.Count])
		}
	})
	b.Run("VibeExprHybridDynamicTopK_100k_K10", func(b *testing.B) {
		in := reqHybrid.Input
		b.ReportAllocs()
		for b.Loop() {
			count, _, err := dynExec.EvalTopKF64(progHybrid, &in, idx, scores)
			if err != nil {
				b.Fatal(err)
			}
			exprjit.SortTopKF64Desc(idx[:count], scores[:count])
		}
	})
	hits := scalarBM25FullOracle(&f, true, nil)
	b.Run("RankHitsScalarStable_100k_K10", func(b *testing.B) {
		buf := make([]tin.Scored, len(hits))
		b.ReportAllocs()
		for b.Loop() {
			copy(buf, hits)
			sort.SliceStable(buf, func(i, j int) bool { return buf[i].Score < buf[j].Score })
			_ = buf[:topK]
		}
	})
	b.Run("RankHitsVibeExprDynamic_100k_K10", func(b *testing.B) {
		buf := make([]tin.Scored, len(hits))
		b.ReportAllocs()
		for b.Loop() {
			copy(buf, hits)
			got := rankTinTopKHits(buf, false, topK)
			if len(got) != topK {
				b.Fatal("short output")
			}
		}
	})
}
