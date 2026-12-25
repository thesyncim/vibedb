package query

import (
	"math"
	"math/rand/v2"
	"testing"

	"github.com/thesyncim/vibedb/internal/alloctest"
)

func TestSafeBoundCodecAndFailClosed(t *testing.T) {
	cases := []struct {
		name string
		degs []uint64
	}{
		{"empty", nil},
		{"uniform_1000", []uint64{1, 1, 1, 1, 1, 1, 1, 1}},
		{"skewed_zipf", []uint64{500, 120, 40, 15, 8, 5, 3, 2, 2, 1, 1, 1, 1, 1, 1, 1, 1}},
		{"heavy_hitter_long_tail", func() []uint64 {
			d := make([]uint64, 1000)
			d[0] = 50000
			d[1] = 10000
			for i := 2; i < len(d); i++ {
				d[i] = uint64(max(1, 50/(i)))
			}
			return d
		}()},
	}

	var buf [256]byte
	for _, tc := range cases {
		st := BuildSafeBoundFromDegrees(tc.degs)
		if err := st.Validate(); err != nil {
			t.Fatalf("%s Validate: %v", tc.name, err)
		}
		raw, err := st.AppendMarshal(buf[:0])
		if err != nil {
			t.Fatalf("%s AppendMarshal: %v", tc.name, err)
		}
		got, err := UnmarshalSafeBoundColStats(raw)
		if err != nil {
			t.Fatalf("%s Unmarshal: %v", tc.name, err)
		}
		if got != st {
			t.Fatalf("%s round-trip mismatch:\n got=%+v\nwant=%+v", tc.name, got, st)
		}
		t.Logf("SBF1 %s: %d bytes", tc.name, len(raw))

		// Flip every single byte -> CRC32C must fail closed.
		corrupt := make([]byte, len(raw))
		for i := range raw {
			copy(corrupt, raw)
			corrupt[i] ^= 0x01
			if _, err := UnmarshalSafeBoundColStats(corrupt); err == nil {
				t.Fatalf("%s bit-flip at byte %d was accepted", tc.name, i)
			}
		}
		// Truncation at every prefix -> must fail closed.
		for l := range len(raw) {
			if _, err := UnmarshalSafeBoundColStats(raw[:l]); err == nil {
				t.Fatalf("%s truncation at len %d was accepted", tc.name, l)
			}
		}
	}

	// Direct invariant failures on Validate().
	invalid := []SafeBoundColStats{
		{L1: 0, NDV: 1},
		{L1: 10, NDV: 0, MaxDeg: 1, L2Sq: 10},
		{L1: 10, NDV: 11, MaxDeg: 1, L2Sq: 10},
		{L1: 10, NDV: 5, MaxDeg: 11, L2Sq: 121},
		{L1: 10, NDV: 5, MaxDeg: 5, L2Sq: math.NaN()},
		{L1: 10, NDV: 5, MaxDeg: 5, L2Sq: math.Inf(1)},
		{L1: 10, NDV: 5, MaxDeg: 5, L2Sq: 9},  // < L1
		{L1: 10, NDV: 5, MaxDeg: 5, L2Sq: 20}, // < MaxDeg^2
		{L1: 10, NDV: 2, MaxDeg: 8, L2Sq: 68, TopKCount: 2, TopK: [SafeBoundMaxTopK]uint64{7, 8}},
		{L1: 10, NDV: 2, MaxDeg: 5, L2Sq: 50, TopKCount: 1, TopK: [SafeBoundMaxTopK]uint64{5}, BucketCnt: 1, Buckets: [SafeBoundMaxBuckets]SafeBoundBucket{{EndRank: 2, UpperDeg: 4}}}, // envSum = 9 < L1=10
	}
	for i, bad := range invalid {
		if err := bad.Validate(); err == nil {
			t.Fatalf("invalid[%d] unexpectedly passed Validate: %+v", i, bad)
		}
	}

	// Warm zero-alloc marshal gate.
	skew := BuildSafeBoundFromDegrees(cases[2].degs)
	if allocs := alloctest.PerRun(200, func() {
		out, err := skew.AppendMarshal(buf[:0])
		if err != nil || len(out) == 0 {
			t.Fatal("marshal failed")
		}
	}); allocs != 0 {
		t.Fatalf("AppendMarshal warm allocs=%.2f, want 0", allocs)
	}
}

func randomSkewedDegrees(rng *rand.Rand, domSize int, rows int) []uint64 {
	degs := make([]uint64, domSize)
	alpha := 0.5 + rng.Float64()*2.0
	weights := make([]float64, domSize)
	var sum float64
	for i := range domSize {
		weights[i] = 1.0 / math.Pow(float64(i+1), alpha)
		sum += weights[i]
	}
	// Occasionally concentrate heavily on one random key (adversarial skew/correlation).
	if rng.IntN(3) == 0 {
		hot := rng.IntN(domSize)
		weights[hot] += sum * (1.0 + rng.Float64()*4.0)
		sum = 0
		for _, w := range weights {
			sum += w
		}
	}
	for range rows {
		r := rng.Float64() * sum
		acc := 0.0
		pick := domSize - 1
		for i, w := range weights {
			acc += w
			if r <= acc {
				pick = i
				break
			}
		}
		degs[pick]++
	}
	return degs
}

func TestSafeBoundZeroUnderestimates1200Joins(t *testing.T) {
	rng := rand.New(rand.NewPCG(0x5afe, 0xb00d))

	// 1. 400 random skewed/Zipfian/correlated 2..6-way STAR joins.
	var naiveUnder uint64
	var worstNaiveRatio float64 = 1
	for trial := range 400 {
		nRels := 2 + rng.IntN(5) // 2..6
		dom := 4 + rng.IntN(48)
		cols := make([]SafeBoundColStats, nRels)
		degs := make([][]uint64, nRels)
		// Mix correlated (shared hot key 0) and shifted distributions.
		correlated := rng.IntN(2) == 0
		for r := range nRels {
			rows := 10 + rng.IntN(200)
			d := randomSkewedDegrees(rng, dom, rows)
			if !correlated {
				rng.Shuffle(len(d), func(i, j int) { d[i], d[j] = d[j], d[i] })
			}
			degs[r] = d
			cols[r] = BuildSafeBoundFromDegrees(d)
		}
		var actual uint64
		for k := range dom {
			prod := uint64(1)
			for r := range nRels {
				prod *= degs[r][k]
				if prod == 0 {
					break
				}
			}
			actual += prod
		}
		est := EstimateStarJoinBound(cols)
		if est < actual {
			t.Fatalf("STAR trial %d (n=%d): UNDERESTIMATE est=%d < actual=%d", trial, nRels, est, actual)
		}
		if nRels == 2 {
			naive := EstimateNaiveIndependence(cols[0], cols[1])
			if naive < actual {
				naiveUnder++
				if ratio := float64(actual) / float64(max(uint64(1), naive)); ratio > worstNaiveRatio {
					worstNaiveRatio = ratio
				}
			}
		}
	}
	t.Logf("STAR 400 trials: 0 SafeBound underestimates (naive 2-way underestimated %d times, worst %.1fx)", naiveUnder, worstNaiveRatio)

	// Explicit extreme skew demonstration: naive underestimates > 100x while SafeBound >= actual.
	{
		a := make([]uint64, 1000)
		b := make([]uint64, 1000)
		a[0], b[0] = 5000, 5000
		for i := 1; i < 1000; i++ {
			a[i], b[i] = 1, 1
		}
		sa := BuildSafeBoundFromDegrees(a)
		sb := BuildSafeBoundFromDegrees(b)
		actual := uint64(5000*5000 + 999)
		naive := EstimateNaiveIndependence(sa, sb)
		est := EstimateBinaryJoinBound(sa, sb)
		if est < actual {
			t.Fatalf("extreme skew SafeBound underestimate: est=%d actual=%d", est, actual)
		}
		t.Logf("extreme skew 2-way: actual=%d safeBound=%d (%.2fx) naive=%d (UNDERESTIMATES %.1fx!)",
			actual, est, float64(est)/float64(actual), naive, float64(actual)/float64(max(uint64(1), naive)))
		if float64(actual)/float64(max(uint64(1), naive)) < 100 {
			t.Fatalf("expected naive to underestimate by >100x, got %.1fx", float64(actual)/float64(max(uint64(1), naive)))
		}
	}

	// 2. 400 random skewed 3..6-way CHAIN joins: R0 -a0- R1 -a1- ... - R_{n-1}.
	for trial := range 400 {
		nRels := 3 + rng.IntN(4) // 3..6
		dom := 3 + rng.IntN(12)
		type row struct{ l, r int }
		rels := make([][]row, nRels)
		var q SafeBoundQuery
		q.RelCount = uint8(nRels)
		for ri := range nRels {
			nRows := 5 + rng.IntN(25)
			rows := make([]row, nRows)
			lDeg := make([]uint64, dom)
			rDeg := make([]uint64, dom)
			hot := rng.IntN(dom)
			for i := range nRows {
				var lv, rv int
				if rng.IntN(2) == 0 {
					lv = hot
				} else {
					lv = rng.IntN(dom)
				}
				if rng.IntN(2) == 0 {
					rv = hot
				} else {
					rv = rng.IntN(dom)
				}
				rows[i] = row{l: lv, r: rv}
				lDeg[lv]++
				rDeg[rv]++
			}
			rels[ri] = rows
			q.Rels[ri].ID = uint8(ri)
			q.Rels[ri].Rows = uint64(nRows)
			q.Rels[ri].ColCount = 2
			q.Rels[ri].Cols[0] = BuildSafeBoundFromDegrees(lDeg)
			q.Rels[ri].Cols[1] = BuildSafeBoundFromDegrees(rDeg)
			if ri > 0 {
				q.Edges[q.EdgeCount] = SafeBoundEdge{
					Attr:     uint8(ri - 1),
					LeftRel:  uint8(ri - 1),
					LeftCol:  1,
					RightRel: uint8(ri),
					RightCol: 0,
				}
				q.EdgeCount++
			}
		}
		// Compute exact chain join cardinality via DP over join key value.
		dp := make([]uint64, dom)
		for _, rw := range rels[0] {
			dp[rw.r]++
		}
		for ri := 1; ri < nRels; ri++ {
			next := make([]uint64, dom)
			for _, rw := range rels[ri] {
				if c := dp[rw.l]; c > 0 {
					next[rw.r] += c
				}
			}
			dp = next
		}
		var actual uint64
		for _, c := range dp {
			actual += c
		}
		est := EstimateMultiWayJoinBound(&q)
		if est < actual {
			t.Fatalf("CHAIN trial %d (n=%d): UNDERESTIMATE est=%d < actual=%d", trial, nRels, est, actual)
		}
	}
	t.Log("CHAIN 400 trials: 0 SafeBound underestimates")

	// 3. 400 random skewed cyclic TRIANGLE joins R(A,B) |><| S(B,C) |><| T(C,A)
	//    (half bag semantics with duplicates, half set semantics enabling AGM!).
	for trial := range 400 {
		setSem := trial >= 200
		dom := 3 + rng.IntN(10)
		type edge struct{ u, v int }
		gen := func(nRows int) []edge {
			if !setSem {
				out := make([]edge, nRows)
				hot := rng.IntN(dom)
				for i := range nRows {
					u := rng.IntN(dom)
					v := rng.IntN(dom)
					if rng.IntN(3) == 0 {
						u = hot
					}
					if rng.IntN(3) == 0 {
						v = hot
					}
					out[i] = edge{u, v}
				}
				return out
			}
			seen := make(map[edge]struct{}, nRows)
			out := make([]edge, 0, nRows)
			for range nRows {
				e := edge{rng.IntN(dom), rng.IntN(dom)}
				if _, ok := seen[e]; ok {
					continue
				}
				seen[e] = struct{}{}
				out = append(out, e)
			}
			return out
		}
		eR := gen(6 + rng.IntN(30))
		eS := gen(6 + rng.IntN(30))
		eT := gen(6 + rng.IntN(30))
		if len(eR) == 0 || len(eS) == 0 || len(eT) == 0 {
			continue
		}
		var q SafeBoundQuery
		q.RelCount = 3
		q.EdgeCount = 3
		fillRel := func(idx int, es []edge) {
			uD := make([]uint64, dom)
			vD := make([]uint64, dom)
			for _, e := range es {
				uD[e.u]++
				vD[e.v]++
			}
			q.Rels[idx].ID = uint8(idx)
			q.Rels[idx].Rows = uint64(len(es))
			q.Rels[idx].SetSemantics = setSem
			q.Rels[idx].ColCount = 2
			q.Rels[idx].Cols[0] = BuildSafeBoundFromDegrees(uD)
			q.Rels[idx].Cols[1] = BuildSafeBoundFromDegrees(vD)
		}
		fillRel(0, eR)
		fillRel(1, eS)
		fillRel(2, eT)
		q.Edges[0] = SafeBoundEdge{Attr: 1, LeftRel: 0, LeftCol: 1, RightRel: 1, RightCol: 0} // B
		q.Edges[1] = SafeBoundEdge{Attr: 2, LeftRel: 1, LeftCol: 1, RightRel: 2, RightCol: 0} // C
		q.Edges[2] = SafeBoundEdge{Attr: 0, LeftRel: 2, LeftCol: 1, RightRel: 0, RightCol: 0} // A

		var actual uint64
		for _, r := range eR {
			for _, s := range eS {
				if r.v != s.u {
					continue
				}
				for _, tt := range eT {
					if s.v == tt.u && tt.v == r.u {
						actual++
					}
				}
			}
		}
		est := EstimateMultiWayJoinBound(&q)
		if est < actual {
			t.Fatalf("TRIANGLE trial %d (set=%v): UNDERESTIMATE est=%d < actual=%d", trial, setSem, est, actual)
		}
	}
	t.Log("TRIANGLE 400 trials (200 bag + 200 set/AGM): 0 SafeBound underestimates")
}

func TestSafeBoundWithFilterAdversarial(t *testing.T) {
	// Heavy hitter key=0 has 500 rows; 500 other keys have 1 row each (total 1000).
	// Adversarial filter keeps all 500 rows of key=0 and drops the tail!
	rDeg := make([]uint64, 501)
	sDeg := make([]uint64, 501)
	rDeg[0], sDeg[0] = 500, 500
	for i := 1; i <= 500; i++ {
		rDeg[i], sDeg[i] = 1, 1
	}
	sr := BuildSafeBoundFromDegrees(rDeg).WithFilter(500)
	ss := BuildSafeBoundFromDegrees(sDeg)
	if err := sr.Validate(); err != nil {
		t.Fatalf("filtered stats invalid: %v", err)
	}
	actual := uint64(500 * 500)
	est := EstimateBinaryJoinBound(sr, ss)
	if est < actual {
		t.Fatalf("adversarial filter underestimate: est=%d < actual=%d", est, actual)
	}
	t.Logf("adversarial correlated filter: actual=%d safeBound=%d", actual, est)
}

func TestChooseJoinOrderSafeBoundAndZeroAllocs(t *testing.T) {
	// R0 (ID=0): 1000 rows, extreme skew on attr 0 (maxDeg=900)
	// R1 (ID=1): 1000 rows, extreme skew on attr 0 (maxDeg=900)
	// R2 (ID=2): 1000 rows, PK on attr 0 (maxDeg=1)
	// SafeBound MUST join R2 early (avoiding R0 x R1 = 810,000 blowup!).
	skewDeg := []uint64{900, 50, 25, 15, 10}
	pkDeg := make([]uint64, 1000)
	for i := range pkDeg {
		pkDeg[i] = 1
	}
	sSkew := BuildSafeBoundFromDegrees(skewDeg)
	sPK := BuildSafeBoundFromDegrees(pkDeg)

	var q SafeBoundQuery
	q.RelCount = 3
	q.EdgeCount = 2
	q.Rels[0] = SafeBoundRelation{ID: 0, Rows: 1000, ColCount: 1, Cols: [SafeBoundMaxColsPerRel]SafeBoundColStats{sSkew}}
	q.Rels[1] = SafeBoundRelation{ID: 1, Rows: 1000, ColCount: 1, Cols: [SafeBoundMaxColsPerRel]SafeBoundColStats{sSkew}}
	q.Rels[2] = SafeBoundRelation{ID: 2, Rows: 1000, ColCount: 1, Cols: [SafeBoundMaxColsPerRel]SafeBoundColStats{sPK}}
	q.Edges[0] = SafeBoundEdge{Attr: 0, LeftRel: 0, LeftCol: 0, RightRel: 1, RightCol: 0}
	q.Edges[1] = SafeBoundEdge{Attr: 0, LeftRel: 1, LeftCol: 0, RightRel: 2, RightCol: 0}

	var orderBuf [SafeBoundMaxRels]uint8
	order, cost := ChooseJoinOrderSafeBound(&q, orderBuf[:0])
	if len(order) != 3 {
		t.Fatalf("order len=%d want 3", len(order))
	}
	if order[0] == 0 && order[1] == 1 || order[0] == 1 && order[1] == 0 {
		t.Fatalf("SafeBound picked blowing-up skewed pair first: order=%v cost=%d", order, cost)
	}
	t.Logf("ChooseJoinOrderSafeBound picked order=%v cost=%d (avoided R0xR1=%d)",
		order, cost, EstimateBinaryJoinBound(sSkew, sSkew))

	// Strict zero-alloc warm gates.
	if a := alloctest.PerRun(500, func() {
		if EstimateBinaryJoinBound(sSkew, sPK) == 0 {
			t.Fatal("zero bound")
		}
	}); a != 0 {
		t.Fatalf("EstimateBinaryJoinBound allocs=%.2f, want 0", a)
	}
	if a := alloctest.PerRun(500, func() {
		if EstimateMultiWayJoinBound(&q) == 0 {
			t.Fatal("zero bound")
		}
	}); a != 0 {
		t.Fatalf("EstimateMultiWayJoinBound allocs=%.2f, want 0", a)
	}
	if a := alloctest.PerRun(500, func() {
		ord, _ := ChooseJoinOrderSafeBound(&q, orderBuf[:0])
		if len(ord) != 3 {
			t.Fatal("bad len")
		}
	}); a != 0 {
		t.Fatalf("ChooseJoinOrderSafeBound allocs=%.2f, want 0", a)
	}
}

func BenchmarkSafeBound(b *testing.B) {
	skewDeg := []uint64{5000, 1200, 400, 150, 80, 50, 30, 20, 10, 5, 3, 2, 1, 1, 1, 1}
	pkDeg := make([]uint64, 1000)
	for i := range pkDeg {
		pkDeg[i] = 1
	}
	sSkew := BuildSafeBoundFromDegrees(skewDeg)
	sPK := BuildSafeBoundFromDegrees(pkDeg)

	var star4 [4]SafeBoundColStats
	star4[0], star4[1], star4[2], star4[3] = sSkew, sSkew, sPK, sSkew

	var qTri SafeBoundQuery
	qTri.RelCount = 3
	qTri.EdgeCount = 3
	for i := range 3 {
		qTri.Rels[i] = SafeBoundRelation{
			ID: uint8(i), Rows: sSkew.L1, SetSemantics: true, ColCount: 2,
			Cols: [SafeBoundMaxColsPerRel]SafeBoundColStats{sSkew, sSkew},
		}
	}
	qTri.Edges[0] = SafeBoundEdge{Attr: 1, LeftRel: 0, LeftCol: 1, RightRel: 1, RightCol: 0}
	qTri.Edges[1] = SafeBoundEdge{Attr: 2, LeftRel: 1, LeftCol: 1, RightRel: 2, RightCol: 0}
	qTri.Edges[2] = SafeBoundEdge{Attr: 0, LeftRel: 2, LeftCol: 1, RightRel: 0, RightCol: 0}

	var q4 SafeBoundQuery
	q4.RelCount = 4
	q4.EdgeCount = 3
	for i := range 4 {
		q4.Rels[i] = SafeBoundRelation{ID: uint8(i), Rows: sSkew.L1, ColCount: 1, Cols: [SafeBoundMaxColsPerRel]SafeBoundColStats{sSkew}}
	}
	q4.Rels[2].Cols[0] = sPK
	q4.Rels[2].Rows = sPK.L1
	q4.Edges[0] = SafeBoundEdge{Attr: 0, LeftRel: 0, LeftCol: 0, RightRel: 1, RightCol: 0}
	q4.Edges[1] = SafeBoundEdge{Attr: 0, LeftRel: 1, LeftCol: 0, RightRel: 2, RightCol: 0}
	q4.Edges[2] = SafeBoundEdge{Attr: 0, LeftRel: 2, LeftCol: 0, RightRel: 3, RightCol: 0}

	var buf [128]byte
	var orderBuf [SafeBoundMaxRels]uint8

	b.Run("BinaryJoinBound", func(b *testing.B) {
		b.ReportAllocs()
		for range b.N {
			_ = EstimateBinaryJoinBound(sSkew, sSkew)
		}
	})
	b.Run("Star4JoinBound", func(b *testing.B) {
		b.ReportAllocs()
		for range b.N {
			_ = EstimateStarJoinBound(star4[:])
		}
	})
	b.Run("TriangleAGMJoinBound", func(b *testing.B) {
		b.ReportAllocs()
		for range b.N {
			_ = EstimateMultiWayJoinBound(&qTri)
		}
	})
	b.Run("ChooseJoinOrder4", func(b *testing.B) {
		b.ReportAllocs()
		for range b.N {
			_, _ = ChooseJoinOrderSafeBound(&q4, orderBuf[:0])
		}
	})
	b.Run("AppendMarshal", func(b *testing.B) {
		b.ReportAllocs()
		for range b.N {
			_, err := sSkew.AppendMarshal(buf[:0])
			if err != nil {
				b.Fatal(err)
			}
		}
	})
}
