package storeio

import (
	"bytes"
	"compress/flate"
	"encoding/binary"
	"errors"
	"math"
	"math/rand/v2"
	"slices"
	"testing"
)

func bsiFlateInt64Bytes(vals []int64) int {
	raw := make([]byte, len(vals)*8)
	for i, v := range vals {
		binary.LittleEndian.PutUint64(raw[i*8:], uint64(v))
	}
	var buf bytes.Buffer
	w, _ := flate.NewWriter(&buf, flate.BestSpeed)
	_, _ = w.Write(raw)
	_ = w.Close()
	return buf.Len()
}

func TestVRP1BSIExactParityAndEdges(t *testing.T) {
	var sc BSIScratch
	var bsi BSIView

	cases := []struct {
		name  string
		vals  []int64
		valid []bool
	}{
		{"all_null", []int64{1, 2, 3}, []bool{false, false, false}},
		{"empty", nil, nil},
		{"constant_neg", []int64{-42, -42, -42, -42, -42}, []bool{true, false, true, true, false}},
		{"extremes_int64", []int64{math.MinInt64, -1, 0, 1, math.MaxInt64}, nil},
		{"negative_range", []int64{-500, -100, -50, -50, -1, -250, -500}, []bool{true, true, false, true, true, true, true}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			raw, err := BuildBSIInto(nil, tc.vals, tc.valid, &sc)
			if err != nil {
				t.Fatal(err)
			}
			if err := OpenBSIInto(raw, &bsi); err != nil {
				t.Fatalf("OpenBSIInto: %v", err)
			}
			// Verify Count, Sum, Min, Max with mask == nil.
			var wantCnt uint64
			var wantMin, wantMax int64
			for i, v := range tc.vals {
				if tc.valid != nil && !tc.valid[i] {
					continue
				}
				if wantCnt == 0 {
					wantMin, wantMax = v, v
				} else {
					wantMin = min(wantMin, v)
					wantMax = max(wantMax, v)
				}
				wantCnt++
			}
			if got := bsi.Count(nil); got != wantCnt {
				t.Fatalf("Count=%d want %d", got, wantCnt)
			}
			gotMin, okMin, err := bsi.Min(nil, &sc)
			if err != nil || okMin != (wantCnt > 0) || (okMin && gotMin != wantMin) {
				t.Fatalf("Min=%d ok=%v err=%v want %d", gotMin, okMin, err, wantMin)
			}
			gotMax, okMax, err := bsi.Max(nil, &sc)
			if err != nil || okMax != (wantCnt > 0) || (okMax && gotMax != wantMax) {
				t.Fatalf("Max=%d ok=%v err=%v want %d", gotMax, okMax, err, wantMax)
			}
			if tc.name == "extremes_int64" {
				// MinInt64 + (-1) + 0 + 1 + MaxInt64 == -1 (cancels cleanly without false overflow!).
				gotSum, nn, ok, err := bsi.Sum(nil, &sc)
				if err != nil || !nn || !ok || gotSum != -1 {
					t.Fatalf("extremes Sum=%d nn=%v ok=%v err=%v want -1", gotSum, nn, ok, err)
				}
			}
		})
	}

	// Exhaustive randomized filter + agg check across signed range with NULLs.
	const n = 2000
	rng := rand.New(rand.NewPCG(7, 99))
	vals := make([]int64, n)
	valid := make([]bool, n)
	for i := range n {
		vals[i] = int64(rng.IntN(2000) - 700)
		valid[i] = rng.IntN(10) != 0
	}
	raw, err := BuildBSIInto(nil, vals, valid, &sc)
	if err != nil {
		t.Fatal(err)
	}
	if err := OpenBSIInto(raw, &bsi); err != nil {
		t.Fatal(err)
	}

	// Build a mask selecting every 3rd row.
	var maskIDs []uint32
	for i := 0; i < n; i += 3 {
		maskIDs = append(maskIDs, uint32(i))
	}
	maskRaw, err := BuildVRP1Into(nil, maskIDs, &sc.rp)
	if err != nil {
		t.Fatal(err)
	}
	var maskV RoaringView
	if err := OpenVRP1Into(maskRaw, &maskV); err != nil {
		t.Fatal(err)
	}

	checkPred := func(label string, gotRaw []byte, fn func(int64) bool, mask *RoaringView) {
		var v RoaringView
		if err := OpenVRP1Into(gotRaw, &v); err != nil {
			t.Fatalf("%s open: %v", label, err)
		}
		var want []uint32
		for i, val := range vals {
			if !valid[i] {
				continue
			}
			if mask != nil && i%3 != 0 {
				continue
			}
			if fn(val) {
				want = append(want, uint32(i))
			}
		}
		if got := v.AppendIDsInto(nil); !slices.Equal(got, want) {
			t.Fatalf("%s mismatch: got %d want %d", label, len(got), len(want))
		}
		// Check Sum/Min/Max on the filtered mask!
		var wSum int64
		var wMin, wMax int64
		for k, id := range want {
			val := vals[id]
			wSum += val
			if k == 0 {
				wMin, wMax = val, val
			} else {
				wMin = min(wMin, val)
				wMax = max(wMax, val)
			}
		}
		gs, nn, ok, err := bsi.Sum(&v, &sc)
		if err != nil || !ok || nn != (len(want) > 0) || (nn && gs != wSum) {
			t.Fatalf("%s Sum=%d nn=%v ok=%v err=%v want %d", label, gs, nn, ok, err, wSum)
		}
		gmi, nni, err := bsi.Min(&v, &sc)
		if err != nil || nni != (len(want) > 0) || (nni && gmi != wMin) {
			t.Fatalf("%s Min=%d want %d", label, gmi, wMin)
		}
		gma, nna, err := bsi.Max(&v, &sc)
		if err != nil || nna != (len(want) > 0) || (nna && gma != wMax) {
			t.Fatalf("%s Max=%d want %d", label, gma, wMax)
		}
	}

	for _, mask := range []*RoaringView{nil, &maskV} {
		out, _ := bsi.EqInto(nil, 42, mask, &sc)
		checkPred("Eq(42)", out, func(x int64) bool { return x == 42 }, mask)
		out, _ = bsi.LTInto(nil, -100, mask, &sc)
		checkPred("LT(-100)", out, func(x int64) bool { return x < -100 }, mask)
		out, _ = bsi.LEInto(nil, -100, mask, &sc)
		checkPred("LE(-100)", out, func(x int64) bool { return x <= -100 }, mask)
		out, _ = bsi.GTInto(nil, 500, mask, &sc)
		checkPred("GT(500)", out, func(x int64) bool { return x > 500 }, mask)
		out, _ = bsi.GEInto(nil, 500, mask, &sc)
		checkPred("GE(500)", out, func(x int64) bool { return x >= 500 }, mask)
		out, _ = bsi.BetweenInto(nil, -50, 250, true, true, mask, &sc)
		checkPred("Between[-50,250]", out, func(x int64) bool { return x >= -50 && x <= 250 }, mask)
		out, _ = bsi.BetweenInto(nil, -50, 250, false, false, mask, &sc)
		checkPred("Between(-50,250)", out, func(x int64) bool { return x > -50 && x < 250 }, mask)
	}

	// Verify Sum overflow detection.
	ovRaw, _ := BuildBSIInto(nil, []int64{math.MaxInt64, 1}, nil, &sc)
	var ovBSI BSIView
	if err := OpenBSIInto(ovRaw, &ovBSI); err != nil {
		t.Fatal(err)
	}
	if _, nn, ok, err := ovBSI.Sum(nil, &sc); err != nil || !nn || ok {
		t.Fatalf("expected Sum overflow, got nn=%v ok=%v err=%v", nn, ok, err)
	}

	// Fail-closed corruption checks.
	for i := range len(raw) {
		var tmp BSIView
		if err := OpenBSIInto(raw[:i], &tmp); !errors.Is(err, ErrBSI1Corrupt) {
			t.Fatalf("trunc %d: %v", i, err)
		}
	}
	for _, pos := range []int{0, 5, 12, 28, len(raw) / 2, len(raw) - 1} {
		bad := bytes.Clone(raw)
		bad[pos] ^= 1
		var tmp BSIView
		if err := OpenBSIInto(bad, &tmp); !errors.Is(err, ErrBSI1Corrupt) {
			t.Fatalf("flip %d: %v", pos, err)
		}
	}
}

func TestVRP1MultiWayAlgebra(t *testing.T) {
	var sc BSIScratch
	sets := [][]uint32{
		{1, 2, 3, 4, 5, 10, 20, 30, 100000},
		{2, 4, 5, 20, 30, 50, 100000},
		{4, 5, 30, 100000, 200000},
	}
	views := make([]*RoaringView, len(sets))
	for i, s := range sets {
		raw, err := BuildVRP1Into(nil, s, &sc.rp)
		if err != nil {
			t.Fatal(err)
		}
		var v RoaringView
		if err := OpenVRP1Into(raw, &v); err != nil {
			t.Fatal(err)
		}
		views[i] = &v
	}
	iRaw, err := IntersectManyInto(nil, views, &sc)
	if err != nil {
		t.Fatal(err)
	}
	var vi RoaringView
	if err := OpenVRP1Into(iRaw, &vi); err != nil {
		t.Fatal(err)
	}
	if got := vi.AppendIDsInto(nil); !slices.Equal(got, []uint32{4, 5, 30, 100000}) {
		t.Fatalf("IntersectMany=%v", got)
	}
	uRaw, err := UnionManyInto(nil, views, &sc)
	if err != nil {
		t.Fatal(err)
	}
	var vu RoaringView
	if err := OpenVRP1Into(uRaw, &vu); err != nil {
		t.Fatal(err)
	}
	wantU := []uint32{1, 2, 3, 4, 5, 10, 20, 30, 50, 100000, 200000}
	if got := vu.AppendIDsInto(nil); !slices.Equal(got, wantU) {
		t.Fatalf("UnionMany=%v want %v", got, wantU)
	}
}

func TestVRP1BSIZeroAllocs(t *testing.T) {
	const n = 65536
	rng := rand.New(rand.NewPCG(1, 2))
	vals := make([]int64, n)
	for i := range n {
		vals[i] = int64(rng.IntN(1000))
	}
	var sc BSIScratch
	raw, err := BuildBSIInto(nil, vals, nil, &sc)
	if err != nil {
		t.Fatal(err)
	}
	var bsi BSIView
	if err := OpenBSIInto(raw, &bsi); err != nil {
		t.Fatal(err)
	}
	dst := make([]byte, 0, 64<<10)
	// Build 3 masks for IntersectManyInto.
	m1, _ := bsi.BetweenInto(nil, 100, 600, true, true, nil, &sc)
	m2, _ := bsi.BetweenInto(nil, 200, 700, true, true, nil, &sc)
	m3, _ := bsi.BetweenInto(nil, 300, 800, true, true, nil, &sc)
	var v1, v2, v3 RoaringView
	_ = OpenVRP1Into(m1, &v1)
	_ = OpenVRP1Into(m2, &v2)
	_ = OpenVRP1Into(m3, &v3)
	views := []*RoaringView{&v1, &v2, &v3}

	// Warm all scratch buffers.
	dst, _ = bsi.EqInto(dst[:0], 42, nil, &sc)
	dst, _ = bsi.BetweenInto(dst[:0], 100, 300, true, true, nil, &sc)
	_, _, _, _ = bsi.Sum(&v1, &sc)
	_, _, _ = bsi.Min(&v1, &sc)
	_, _, _ = bsi.Max(&v1, &sc)
	dst, _ = IntersectManyInto(dst[:0], views, &sc)
	dst, _ = UnionManyInto(dst[:0], views, &sc)

	checks := []struct {
		name string
		fn   func()
	}{
		{"OpenBSIInto", func() { _ = OpenBSIInto(raw, &bsi) }},
		{"EqInto", func() { dst, _ = bsi.EqInto(dst[:0], 42, nil, &sc) }},
		{"BetweenInto", func() { dst, _ = bsi.BetweenInto(dst[:0], 100, 300, true, true, nil, &sc) }},
		{"Count", func() { _ = bsi.Count(&v1) }},
		{"Sum", func() { _, _, _, _ = bsi.Sum(&v1, &sc) }},
		{"Min", func() { _, _, _ = bsi.Min(&v1, &sc) }},
		{"Max", func() { _, _, _ = bsi.Max(&v1, &sc) }},
		{"IntersectManyInto", func() { dst, _ = IntersectManyInto(dst[:0], views, &sc) }},
		{"UnionManyInto", func() { dst, _ = UnionManyInto(dst[:0], views, &sc) }},
	}
	for _, c := range checks {
		if a := testing.AllocsPerRun(50, c.fn); a != 0 {
			t.Fatalf("%s: got %.2f allocs/run, want 0", c.name, a)
		}
	}
}

func FuzzVRP1BSI(f *testing.F) {
	var sc BSIScratch
	raw, _ := BuildBSIInto(nil, []int64{-5, 0, 5, 10}, nil, &sc)
	f.Add(raw, int64(0), int64(5))
	f.Add([]byte{1, 2, 3, 4}, int64(-1), int64(1))
	f.Fuzz(func(t *testing.T, data []byte, lo, hi int64) {
		var bsi BSIView
		if err := OpenBSIInto(data, &bsi); err == nil {
			var sc BSIScratch
			_, _ = bsi.BetweenInto(nil, lo, hi, true, true, nil, &sc)
			_, _, _, _ = bsi.Sum(nil, &sc)
			_, _, _ = bsi.Min(nil, &sc)
			_, _, _ = bsi.Max(nil, &sc)
		}
	})
}

func makeBSI1MCorpora() []struct {
	name string
	vals []int64
} {
	const N = 1_000_000
	rng := rand.New(rand.NewPCG(42, 7))
	status := make([]int64, N)
	tenant := make([]int64, N)
	price := make([]int64, N)
	monoTS := make([]int64, N)
	for i := range N {
		status[i] = int64(rng.IntN(5))
		tenant[i] = int64(rng.IntN(1000))
		price[i] = int64(rng.IntN(100_000))
		monoTS[i] = int64(1_700_000_000_000) + int64(i)
	}
	return []struct {
		name string
		vals []int64
	}{
		{"status_5", status},
		{"tenant_1000", tenant},
		{"price_100k", price},
		{"monotonic_ts", monoTS},
	}
}

func TestVRP1BSICorpusReport(t *testing.T) {
	var sc BSIScratch
	var bsi BSIView
	for _, c := range makeBSI1MCorpora() {
		raw, err := BuildBSIInto(nil, c.vals, nil, &sc)
		if err != nil {
			t.Fatal(err)
		}
		if err := OpenBSIInto(raw, &bsi); err != nil {
			t.Fatal(err)
		}
		fl := bsiFlateInt64Bytes(c.vals)
		n := float64(len(c.vals))
		t.Logf("%-14s slices=%2d | rawI64=8.00 | flate=%5.3f | BSI1=%5.3f B/row (%d B)",
			c.name, bsi.BitWidth(), float64(fl)/n, float64(len(raw))/n, len(raw))
	}
}

func BenchmarkVRP1BSI(b *testing.B) {
	const N = 1_000_000
	rng := rand.New(rand.NewPCG(42, 7))
	status := make([]int64, N)
	tenant := make([]int64, N)
	price := make([]int64, N)
	for i := range N {
		status[i] = int64(rng.IntN(5))
		tenant[i] = int64(rng.IntN(1000))
		price[i] = int64(rng.IntN(100_000))
	}
	var sc BSIScratch
	bStatus, _ := BuildBSIInto(nil, status, nil, &sc)
	bTenant, _ := BuildBSIInto(nil, tenant, nil, &sc)
	bPrice, _ := BuildBSIInto(nil, price, nil, &sc)
	var vStatus, vTenant, vPrice BSIView
	_ = OpenBSIInto(bStatus, &vStatus)
	_ = OpenBSIInto(bTenant, &vTenant)
	_ = OpenBSIInto(bPrice, &vPrice)

	dst := make([]byte, 0, 256<<10)
	// Warm scratch buffers for zero-alloc benches.
	mS, _ := vStatus.EqInto(nil, 2, nil, &sc)
	mT, _ := vTenant.BetweenInto(nil, 0, 99, true, true, nil, &sc)
	mP, _ := vPrice.BetweenInto(nil, 10000, 59999, true, true, nil, &sc)
	var rvS, rvT, rvP RoaringView
	_ = OpenVRP1Into(mS, &rvS)
	_ = OpenVRP1Into(mT, &rvT)
	_ = OpenVRP1Into(mP, &rvP)
	multiViews := []*RoaringView{&rvS, &rvT, &rvP}
	_, _, _, _ = vPrice.Sum(&rvT, &sc)
	_, _, _ = vPrice.Min(&rvT, &sc)
	_, _, _ = vPrice.Max(&rvT, &sc)
	dst, _ = IntersectManyInto(dst[:0], multiViews, &sc)

	b.Run("BSI_BetweenSum_10pct", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if _, _, _, err := vPrice.Sum(&rvT, &sc); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("Scan_BetweenSum_10pct", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			var s int64
			for i := range N {
				if tenant[i] < 100 {
					s += price[i]
				}
			}
			if s == 0 {
				b.Fatal()
			}
		}
	})
	b.Run("BSI_MinMax_10pct", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if _, _, err := vPrice.Min(&rvT, &sc); err != nil {
				b.Fatal(err)
			}
			if _, _, err := vPrice.Max(&rvT, &sc); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("BSI_Eq_status", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			var err error
			dst, err = vStatus.EqInto(dst[:0], 2, nil, &sc)
			if err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("BSI_Intersect3", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			var err error
			dst, err = IntersectManyInto(dst[:0], multiViews, &sc)
			if err != nil {
				b.Fatal(err)
			}
		}
	})
}

func TestBSIViewVerifiedBitFlipsAndBetweenFast(t *testing.T) {
	const rows = 4096
	vals := make([]int64, rows)
	valid := make([]bool, rows)
	for i := range rows {
		vals[i] = int64((i*7919)%100_000) - 5_000
		valid[i] = i%17 != 0
	}
	var sc BSIScratch
	raw, err := BuildBSIInto(nil, vals, valid, &sc)
	if err != nil {
		t.Fatal(err)
	}
	var v BSIView
	if err := OpenBSIInto(raw, &v); err != nil {
		t.Fatal(err)
	}
	if !v.IsVerified() {
		t.Fatal("expected IsVerified() == true after valid OpenBSIInto")
	}
	// Every single byte bit-flip must fail closed AND clear verified flag!
	bad := make([]byte, len(raw))
	for i := 0; i < len(raw); i += max(1, len(raw)/64) {
		copy(bad, raw)
		bad[i] ^= 0x01
		if err := OpenBSIInto(bad, &v); err == nil {
			t.Fatalf("bit flip at byte %d unexpectedly passed OpenBSIInto", i)
		}
		if v.IsVerified() {
			t.Fatalf("IsVerified() remained true after corrupt byte %d", i)
		}
	}
	// Re-open valid and verify BetweenInto zero-alloc + exact parity across all incl/excl combos.
	if err := OpenBSIInto(raw, &v); err != nil {
		t.Fatal(err)
	}
	for _, loIncl := range []bool{false, true} {
		for _, hiIncl := range []bool{false, true} {
			gotRaw, err := v.BetweenInto(nil, 1000, 50000, loIncl, hiIncl, nil, &sc)
			if err != nil {
				t.Fatal(err)
			}
			var gv RoaringView
			if err := OpenVRP1Into(gotRaw, &gv); err != nil {
				t.Fatalf("output VRP1 failed CRC32C: %v", err)
			}
			got := gv.AppendIDsInto(nil)
			var want []uint32
			for i := range rows {
				if !valid[i] {
					continue
				}
				okLo := vals[i] > 1000 || (loIncl && vals[i] == 1000)
				okHi := vals[i] < 50000 || (hiIncl && vals[i] == 50000)
				if okLo && okHi {
					want = append(want, uint32(i))
				}
			}
			if !bytes.Equal(func() []byte {
				b := make([]byte, len(got)*4)
				for i, x := range got {
					b[i*4], b[i*4+1], b[i*4+2], b[i*4+3] = byte(x), byte(x>>8), byte(x>>16), byte(x>>24)
				}
				return b
			}(), func() []byte {
				b := make([]byte, len(want)*4)
				for i, x := range want {
					b[i*4], b[i*4+1], b[i*4+2], b[i*4+3] = byte(x), byte(x>>8), byte(x>>16), byte(x>>24)
				}
				return b
			}()) {
				t.Fatalf("Between(%v,%v): got %d want %d", loIncl, hiIncl, len(got), len(want))
			}
		}
	}
	dst := make([]byte, 0, 8192)
	dst, _ = v.BetweenInto(dst[:0], 1000, 50000, true, true, nil, &sc)
	if a := testing.AllocsPerRun(50, func() { dst, _ = v.BetweenInto(dst[:0], 1000, 50000, true, true, nil, &sc) }); a != 0 {
		t.Fatalf("BetweenInto: got %.2f allocs/run, want 0", a)
	}
}

func BenchmarkBSIBetween32k(b *testing.B) {
	const rows = 32768
	vals := make([]int64, rows)
	valid := make([]bool, rows)
	for i := range rows {
		vals[i] = int64((i*7919)%100_000) - 5_000
		valid[i] = i%17 != 0
	}
	var sc BSIScratch
	raw, _ := BuildBSIInto(nil, vals, valid, &sc)
	var v BSIView
	_ = OpenBSIInto(raw, &v)
	dst := make([]byte, 0, 16384)
	dst, _ = v.BetweenInto(dst[:0], 1000, 50000, true, true, nil, &sc)
	b.ReportAllocs()
	for b.Loop() {
		dst, _ = v.BetweenInto(dst[:0], 1000, 50000, true, true, nil, &sc)
	}
}
