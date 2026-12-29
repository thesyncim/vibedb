package storeio

import (
	"encoding/binary"
	"fmt"
	"math"
	"math/rand/v2"
	"testing"
)

func buildLane30DFORLeaf(tb testing.TB, n int, maxDelta int) *CompactPrimaryStripeView {
	tb.Helper()
	rng := rand.New(rand.NewPCG(30, 404))
	records := make([]CommonPrimaryLeafRecord, n)
	for i := range n {
		v := 1000 + rng.IntN(maxDelta)
		flag := i & 1
		records[i] = CommonPrimaryLeafRecord{
			Key:   fmt.Appendf(nil, "k%06d", i),
			Value: CommonPrimaryLeafValue{Inline: fmt.Appendf(nil, `{"x":%d,"f":%d}`, v, flag)},
		}
	}
	v := compactProjectionTestView(tb, records)
	return &v
}

func buildLane30DALPDecimalLeaf(tb testing.TB, n int, monotonic bool) *CompactPrimaryStripeView {
	tb.Helper()
	rng := rand.New(rand.NewPCG(30, 505))
	records := make([]CommonPrimaryLeafRecord, n)
	milli := int64(21_500)
	for i := range n {
		var price []byte
		if monotonic {
			milli += int64(rng.IntN(11) - 4)
			price = formatCanonicalDecimal(nil, milli, 3)
		} else {
			cents := int64(50 + rng.IntN(99950))
			price = formatCanonicalDecimal(nil, cents, 2)
		}
		records[i] = CommonPrimaryLeafRecord{
			Key:   fmt.Appendf(nil, "k%06d", i),
			Value: CommonPrimaryLeafValue{Inline: fmt.Appendf(nil, `{"id":%d,"price":%s,"cat":%d}`, i, price, i%8)},
		}
	}
	v := compactProjectionTestView(tb, records)
	return &v
}

func BenchmarkLane30DLateMatAgg(b *testing.B) {
	for8 := buildLane30DFORLeaf(b, 512, 250)
	for16 := buildLane30DFORLeaf(b, 512, 50000)
	for32 := buildLane30DFORLeaf(b, 512, 100_000_000)
	alpFOR := buildLane30DALPDecimalLeaf(b, 512, false)
	alpDelta := buildLane30DALPDecimalLeaf(b, 512, true)
	_, vcc1 := buildTestVCC1Leaf(b, 512, true, false)

	aggX := []LeafAggSpec{
		{Op: LeafAggCountStar},
		{Op: LeafAggSumInt, Key: []byte("x")},
		{Op: LeafAggMinInt, Key: []byte("x")},
		{Op: LeafAggMaxInt, Key: []byte("x")},
	}
	var sc LateMatScratch
	var acc [4]LeafAggAcc

	b.Run("for8_full", func(b *testing.B) {
		q := &LeafQuery{}
		b.ReportAllocs()
		for b.Loop() {
			clear(acc[:])
			if _, ok, err := for8.ExecuteLateMatAgg(q, aggX, acc[:], &sc); err != nil || !ok {
				b.Fatalf("ok=%v err=%v", ok, err)
			}
		}
	})
	b.Run("for16_full", func(b *testing.B) {
		q := &LeafQuery{}
		b.ReportAllocs()
		for b.Loop() {
			clear(acc[:])
			if _, ok, err := for16.ExecuteLateMatAgg(q, aggX, acc[:], &sc); err != nil || !ok {
				b.Fatalf("ok=%v err=%v", ok, err)
			}
		}
	})
	b.Run("for8_masked_flag", func(b *testing.B) {
		q := &LeafQuery{Preds: []LeafPredicate{{Key: []byte("f"), Op: LeafPredEqInt, IntLo: 1}}}
		b.ReportAllocs()
		for b.Loop() {
			clear(acc[:])
			if _, ok, err := for8.ExecuteLateMatAgg(q, aggX, acc[:], &sc); err != nil || !ok {
				b.Fatalf("ok=%v err=%v", ok, err)
			}
		}
	})
	b.Run("for16_masked_flag", func(b *testing.B) {
		q := &LeafQuery{Preds: []LeafPredicate{{Key: []byte("f"), Op: LeafPredEqInt, IntLo: 1}}}
		b.ReportAllocs()
		for b.Loop() {
			clear(acc[:])
			if _, ok, err := for16.ExecuteLateMatAgg(q, aggX, acc[:], &sc); err != nil || !ok {
				b.Fatalf("ok=%v err=%v", ok, err)
			}
		}
	})
	b.Run("for32_masked_flag", func(b *testing.B) {
		q := &LeafQuery{Preds: []LeafPredicate{{Key: []byte("f"), Op: LeafPredEqInt, IntLo: 1}}}
		b.ReportAllocs()
		for b.Loop() {
			clear(acc[:])
			if _, ok, err := for32.ExecuteLateMatAgg(q, aggX, acc[:], &sc); err != nil || !ok {
				b.Fatalf("ok=%v err=%v", ok, err)
			}
		}
	})
	b.Run("for8_range_same_col", func(b *testing.B) {
		q := &LeafQuery{Preds: []LeafPredicate{{Key: []byte("x"), Op: LeafPredRangeInt, IntLo: 1050, IntHi: 1200, LoIncl: true, HiIncl: true}}}
		b.ReportAllocs()
		for b.Loop() {
			clear(acc[:])
			if _, ok, err := for8.ExecuteLateMatAgg(q, aggX, acc[:], &sc); err != nil || !ok {
				b.Fatalf("ok=%v err=%v", ok, err)
			}
		}
	})
	b.Run("for16_range_same_col", func(b *testing.B) {
		q := &LeafQuery{Preds: []LeafPredicate{{Key: []byte("x"), Op: LeafPredRangeInt, IntLo: 10000, IntHi: 40000, LoIncl: true, HiIncl: true}}}
		b.ReportAllocs()
		for b.Loop() {
			clear(acc[:])
			if _, ok, err := for16.ExecuteLateMatAgg(q, aggX, acc[:], &sc); err != nil || !ok {
				b.Fatalf("ok=%v err=%v", ok, err)
			}
		}
	})

	aggPrice2 := []LeafAggSpec{
		{Op: LeafAggCountStar},
		{Op: LeafAggSumDecimal, Key: []byte("price"), Scale: 2},
		{Op: LeafAggMinDecimal, Key: []byte("price"), Scale: 2},
		{Op: LeafAggMaxDecimal, Key: []byte("price"), Scale: 2},
	}
	aggPrice3 := []LeafAggSpec{
		{Op: LeafAggCountStar},
		{Op: LeafAggSumDecimal, Key: []byte("price"), Scale: 3},
		{Op: LeafAggMinDecimal, Key: []byte("price"), Scale: 3},
		{Op: LeafAggMaxDecimal, Key: []byte("price"), Scale: 3},
	}
	b.Run("alp_decimal_for_masked", func(b *testing.B) {
		q := &LeafQuery{Preds: []LeafPredicate{{Key: []byte("cat"), Op: LeafPredRangeInt, IntLo: 0, IntHi: 3, LoIncl: true, HiIncl: true}}}
		b.ReportAllocs()
		for b.Loop() {
			clear(acc[:])
			if _, ok, err := alpFOR.ExecuteLateMatAgg(q, aggPrice2, acc[:], &sc); err != nil || !ok {
				b.Fatalf("ok=%v err=%v", ok, err)
			}
		}
	})
	b.Run("alp_decimal_delta_masked", func(b *testing.B) {
		q := &LeafQuery{Preds: []LeafPredicate{{Key: []byte("cat"), Op: LeafPredRangeInt, IntLo: 0, IntHi: 3, LoIncl: true, HiIncl: true}}}
		b.ReportAllocs()
		for b.Loop() {
			clear(acc[:])
			if _, ok, err := alpDelta.ExecuteLateMatAgg(q, aggPrice3, acc[:], &sc); err != nil || !ok {
				b.Fatalf("ok=%v err=%v", ok, err)
			}
		}
	})

	vccSpecs := []LeafAggSpec{
		{Op: LeafAggCountStar},
		{Op: LeafAggCount, Key: []byte("currency")},
		{Op: LeafAggSumInt, Key: []byte("updated_at")},
		{Op: LeafAggMinInt, Key: []byte("updated_at")},
		{Op: LeafAggMaxInt, Key: []byte("updated_at")},
	}
	var vccAcc [5]LeafAggAcc
	b.Run("vcc1_crossfd_crossdelta_agg", func(b *testing.B) {
		q := &LeafQuery{Preds: []LeafPredicate{{Key: []byte("currency"), Op: LeafPredEqString, Str: []byte("EUR")}}}
		b.ReportAllocs()
		for b.Loop() {
			clear(vccAcc[:])
			if _, ok, err := vcc1.ExecuteLateMatAgg(q, vccSpecs, vccAcc[:], &sc); err != nil || !ok {
				b.Fatalf("ok=%v err=%v", ok, err)
			}
		}
	})
}

func BenchmarkLane30DSumMinMaxSIMD(b *testing.B) {
	rng := rand.New(rand.NewPCG(1, 2))
	buf8 := make([]byte, 4096)
	buf16 := make([]byte, 4096*2)
	for i := range buf8 {
		buf8[i] = byte(rng.Uint32())
	}
	for i := range buf16 {
		buf16[i] = byte(rng.Uint32())
	}
	b.Run("packed8_4096", func(b *testing.B) {
		b.ReportAllocs()
		var s uint64
		for b.Loop() {
			s, _, _ = sumMinMaxPacked8SIMD(buf8, 4096)
		}
		if s == 0 {
			b.Fatal("zero")
		}
	})
	b.Run("packed16_4096", func(b *testing.B) {
		b.ReportAllocs()
		var s uint64
		for b.Loop() {
			s, _, _ = sumMinMaxPacked16SIMD(buf16, 4096)
		}
		if s == 0 {
			b.Fatal("zero")
		}
	})
}

func BenchmarkLane30DALPDecimalFilter(b *testing.B) {
	const n = 4096
	corpora := makeALPCorpora(n)
	var scratch ALPScratch
	sel := make([]uint32, 0, n)
	for _, name := range []string{"prices_2dp", "sensor_monotonic_3dp", "mixed_sci_exceptions"} {
		c := corpora[name]
		buf, _ := EncodeALPDecimalStringsInto(nil, c.decimals, false, &scratch)
		var v ALPView
		if _, err := OpenALP(buf, &v); err != nil {
			b.Fatal(err)
		}
		b.Run(name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				var err error
				sel, err = v.FilterALPDecimalRangeInto(sel, c.decLo, c.decHi, true, true)
				if err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func TestLane30DSumMinMaxPackedParity(t *testing.T) {
	rng := rand.New(rand.NewPCG(30, 909))
	sizes := []int{0, 1, 2, 3, 4, 7, 8, 15, 16, 17, 31, 32, 33, 63, 64, 65, 127, 128, 255, 256, 512, 4096}
	maxBuf := make([]byte, 4096*4)
	for i := range maxBuf {
		maxBuf[i] = byte(rng.Uint32())
	}
	for _, n := range sizes {
		s1, mn1, mx1 := sumMinMaxPacked8SIMD(maxBuf[:n], n)
		s2, mn2, mx2 := sumMinMaxPacked8Scalar(maxBuf[:n], n)
		if s1 != s2 || mn1 != mn2 || mx1 != mx2 {
			t.Fatalf("packed8 n=%d: got (%d,%d,%d) want (%d,%d,%d)", n, s1, mn1, mx1, s2, mn2, mx2)
		}
		p1, pmn1, pmx1 := sumMinMaxPacked16SIMD(maxBuf[:n*2], n)
		p2, pmn2, pmx2 := sumMinMaxPacked16Scalar(maxBuf[:n*2], n)
		if p1 != p2 || pmn1 != pmn2 || pmx1 != pmx2 {
			t.Fatalf("packed16 n=%d: got (%d,%d,%d) want (%d,%d,%d)", n, p1, pmn1, pmx1, p2, pmn2, pmx2)
		}
		q1, qmn1, qmx1 := sumMinMaxPacked32SIMD(maxBuf[:n*4], n)
		q2, qmn2, qmx2 := sumMinMaxPacked32Scalar(maxBuf[:n*4], n)
		if q1 != q2 || qmn1 != qmn2 || qmx1 != qmx2 {
			t.Fatalf("packed32 n=%d: got (%d,%d,%d) want (%d,%d,%d)", n, q1, qmn1, qmx1, q2, qmn2, qmx2)
		}
	}
	// Overflow boundary: all 0xff bytes across > 63*64 bytes (triggers multiple flushes).
	allFF := make([]byte, 8192)
	for i := range allFF {
		allFF[i] = 0xff
	}
	s1, mn1, mx1 := sumMinMaxPacked8SIMD(allFF, len(allFF))
	if s1 != uint64(len(allFF))*255 || mn1 != 255 || mx1 != 255 {
		t.Fatalf("packed8 allFF: got (%d,%d,%d)", s1, mn1, mx1)
	}
	// Overflow boundary for packed16: all 0xffff.
	p1, pmn1, pmx1 := sumMinMaxPacked16SIMD(allFF, len(allFF)/2)
	if p1 != uint64(len(allFF)/2)*65535 || pmn1 != 65535 || pmx1 != 65535 {
		t.Fatalf("packed16 allFFFF: got (%d,%d,%d)", p1, pmn1, pmx1)
	}
	// Overflow boundary for packed32: all 0xffffffff.
	big32 := make([]byte, 512*4)
	for i := range 512 {
		binary.LittleEndian.PutUint32(big32[i*4:], math.MaxUint32)
	}
	q1, qmn1, qmx1 := sumMinMaxPacked32SIMD(big32, 512)
	if q1 != uint64(512)*math.MaxUint32 || qmn1 != math.MaxUint32 || qmx1 != math.MaxUint32 {
		t.Fatalf("packed32 allFFFFFFFF: got (%d,%d,%d)", q1, qmn1, qmx1)
	}
}

func TestLane30DCompactUnpackFORParity(t *testing.T) {
	rng := rand.New(rand.NewPCG(77, 88))
	bases := []int64{0, 1000, -50000, math.MinInt64 / 2, math.MaxInt64 / 2}
	for _, base := range bases {
		var s16 [16]uint8
		var s32 [32]uint8
		var s40 [40]uint8
		var s64 [64]uint8
		for i := range s16 {
			s16[i] = uint8(rng.Uint32())
		}
		for i := range s32 {
			s32[i] = uint8(rng.Uint32())
		}
		for i := range s40 {
			s40[i] = uint8(rng.Uint32())
		}
		for i := range s64 {
			s64[i] = uint8(rng.Uint32())
		}
		var g, w [32]int64
		compactUnpackFOR4x32SIMD(&g, &s16, base)
		compactUnpackFOR4x32Scalar(&w, &s16, base)
		if g != w {
			t.Fatalf("FOR4 base=%d mismatch", base)
		}
		compactUnpackFOR8x32SIMD(&g, &s32, base)
		compactUnpackFOR8x32Scalar(&w, &s32, base)
		if g != w {
			t.Fatalf("FOR8 base=%d mismatch", base)
		}
		compactUnpackFOR10x32SIMD(&g, &s40, base)
		compactUnpackFOR10x32Scalar(&w, &s40, base)
		if g != w {
			t.Fatalf("FOR10 base=%d mismatch", base)
		}
		compactUnpackFOR16x32SIMD(&g, &s64, base)
		compactUnpackFOR16x32Scalar(&w, &s64, base)
		if g != w {
			t.Fatalf("FOR16 base=%d mismatch", base)
		}
	}
}

func TestLane30DALPCountRangeParity(t *testing.T) {
	rng := rand.New(rand.NewPCG(12, 34))
	vals := make([]int64, 260)
	for i := range vals {
		vals[i] = int64(rng.IntN(2000)) - 1000
	}
	for _, n := range []int{0, 1, 7, 8, 9, 15, 16, 63, 64, 255, 256, 260} {
		for _, r := range [][2]int64{{-500, 500}, {-1000, -1000}, {999, 1000}, {2000, 3000}} {
			loU := uint64(r[0])
			span := uint64(r[1]) - loU
			got := alpCountRangeInt64SIMD(vals[:n], loU, span)
			want := 0
			for _, x := range vals[:n] {
				if uint64(x)-loU <= span {
					want++
				}
			}
			if got != want {
				t.Fatalf("n=%d range=%v: got %d want %d", n, r, got, want)
			}
		}
	}
}

func TestLane30DLateMatAggFusionParityAndZeroAllocs(t *testing.T) {
	cases := []struct {
		name  string
		view  *CompactPrimaryStripeView
		query *LeafQuery
		specs []LeafAggSpec
	}{
		{
			name:  "for8_full",
			view:  buildLane30DFORLeaf(t, 512, 250),
			query: &LeafQuery{},
			specs: []LeafAggSpec{{Op: LeafAggCountStar}, {Op: LeafAggSumInt, Key: []byte("x")}, {Op: LeafAggMinInt, Key: []byte("x")}, {Op: LeafAggMaxInt, Key: []byte("x")}},
		},
		{
			name:  "for16_full",
			view:  buildLane30DFORLeaf(t, 512, 50000),
			query: &LeafQuery{},
			specs: []LeafAggSpec{{Op: LeafAggCountStar}, {Op: LeafAggSumInt, Key: []byte("x")}, {Op: LeafAggMinInt, Key: []byte("x")}, {Op: LeafAggMaxInt, Key: []byte("x")}},
		},
		{
			name:  "for32_full",
			view:  buildLane30DFORLeaf(t, 512, 100_000_000),
			query: &LeafQuery{},
			specs: []LeafAggSpec{{Op: LeafAggCountStar}, {Op: LeafAggSumInt, Key: []byte("x")}, {Op: LeafAggMinInt, Key: []byte("x")}, {Op: LeafAggMaxInt, Key: []byte("x")}},
		},
		{
			name:  "for8_masked_flag",
			view:  buildLane30DFORLeaf(t, 512, 250),
			query: &LeafQuery{Preds: []LeafPredicate{{Key: []byte("f"), Op: LeafPredEqInt, IntLo: 1}}},
			specs: []LeafAggSpec{{Op: LeafAggCountStar}, {Op: LeafAggSumInt, Key: []byte("x")}, {Op: LeafAggMinInt, Key: []byte("x")}, {Op: LeafAggMaxInt, Key: []byte("x")}},
		},
		{
			name:  "for8_range_same_col",
			view:  buildLane30DFORLeaf(t, 512, 250),
			query: &LeafQuery{Preds: []LeafPredicate{{Key: []byte("x"), Op: LeafPredRangeInt, IntLo: 1050, IntHi: 1200, LoIncl: true, HiIncl: true}}},
			specs: []LeafAggSpec{{Op: LeafAggCountStar}, {Op: LeafAggSumInt, Key: []byte("x")}, {Op: LeafAggMinInt, Key: []byte("x")}, {Op: LeafAggMaxInt, Key: []byte("x")}},
		},
		{
			name:  "for16_range_same_col",
			view:  buildLane30DFORLeaf(t, 512, 50000),
			query: &LeafQuery{Preds: []LeafPredicate{{Key: []byte("x"), Op: LeafPredRangeInt, IntLo: 10000, IntHi: 40000, LoIncl: true, HiIncl: true}}},
			specs: []LeafAggSpec{{Op: LeafAggCountStar}, {Op: LeafAggSumInt, Key: []byte("x")}, {Op: LeafAggMinInt, Key: []byte("x")}, {Op: LeafAggMaxInt, Key: []byte("x")}},
		},
		{
			name:  "alp_decimal_for_masked",
			view:  buildLane30DALPDecimalLeaf(t, 512, false),
			query: &LeafQuery{Preds: []LeafPredicate{{Key: []byte("cat"), Op: LeafPredRangeInt, IntLo: 0, IntHi: 3, LoIncl: true, HiIncl: true}}},
			specs: []LeafAggSpec{{Op: LeafAggCountStar}, {Op: LeafAggSumDecimal, Key: []byte("price"), Scale: 2}, {Op: LeafAggMinDecimal, Key: []byte("price"), Scale: 2}, {Op: LeafAggMaxDecimal, Key: []byte("price"), Scale: 2}},
		},
		{
			name:  "alp_decimal_delta_masked",
			view:  buildLane30DALPDecimalLeaf(t, 512, true),
			query: &LeafQuery{Preds: []LeafPredicate{{Key: []byte("cat"), Op: LeafPredRangeInt, IntLo: 0, IntHi: 3, LoIncl: true, HiIncl: true}}},
			specs: []LeafAggSpec{{Op: LeafAggCountStar}, {Op: LeafAggSumDecimal, Key: []byte("price"), Scale: 3}, {Op: LeafAggMinDecimal, Key: []byte("price"), Scale: 3}, {Op: LeafAggMaxDecimal, Key: []byte("price"), Scale: 3}},
		},
		{
			name:  "alp_decimal_delta_upscale",
			view:  buildLane30DALPDecimalLeaf(t, 512, true),
			query: &LeafQuery{Preds: []LeafPredicate{{Key: []byte("cat"), Op: LeafPredRangeInt, IntLo: 0, IntHi: 3, LoIncl: true, HiIncl: true}}},
			specs: []LeafAggSpec{{Op: LeafAggCountStar}, {Op: LeafAggSumDecimal, Key: []byte("price"), Scale: 4}, {Op: LeafAggMinDecimal, Key: []byte("price"), Scale: 4}, {Op: LeafAggMaxDecimal, Key: []byte("price"), Scale: 4}},
		},
	}

	var sc LateMatScratch
	var buf []byte
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			acc := make([]LeafAggAcc, len(tc.specs))
			gotM, ok, err := tc.view.ExecuteLateMatAgg(tc.query, tc.specs, acc, &sc)
			if err != nil || !ok {
				t.Fatalf("ExecuteLateMatAgg ok=%v err=%v", ok, err)
			}
			want := make([]LeafAggAcc, len(tc.specs))
			wantM := 0
			for r := range tc.view.rows {
				doc, dOK := tc.view.AppendValue(buf[:0], r)
				if !dOK {
					t.Fatal("AppendValue failed")
				}
				fields := parseTopLevelJSONFields(t, doc)
				match := true
				for i := range tc.query.Preds {
					p := &tc.query.Preds[i]
					if !p.matchesValue(fields[string(p.Key)], fields[string(p.Key)] != nil) {
						match = false
						break
					}
				}
				if !match {
					continue
				}
				wantM++
				for a := range tc.specs {
					sp := &tc.specs[a]
					if sp.Op == LeafAggCountStar {
						want[a].Count++
						continue
					}
					if raw := fields[string(sp.Key)]; raw != nil {
						if !sp.aggregateRaw(raw, &want[a]) {
							t.Fatalf("aggregateRaw failed row=%d agg=%d raw=%q", r, a, raw)
						}
					}
				}
			}
			if gotM != wantM {
				t.Fatalf("matched got=%d want=%d", gotM, wantM)
			}
			for a := range tc.specs {
				if acc[a] != want[a] {
					t.Fatalf("agg[%d] got=%+v want=%+v", a, acc[a], want[a])
				}
			}
			allocs := testing.AllocsPerRun(50, func() {
				clear(acc)
				if _, ok, err := tc.view.ExecuteLateMatAgg(tc.query, tc.specs, acc, &sc); err != nil || !ok {
					t.Fatalf("ok=%v err=%v", ok, err)
				}
			})
			if allocs != 0 {
				t.Fatalf("allocs/run=%v, want 0", allocs)
			}
		})
	}
}
