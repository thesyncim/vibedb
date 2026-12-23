package storeio

import (
	"errors"
	"math"
	"math/rand/v2"
	"slices"
	"testing"
)

func TestVRP1BSIOLAPExactParity(t *testing.T) {
	const n = 2000
	rng := rand.New(rand.NewPCG(19, 31))
	grp := make([]int64, n)
	agg := make([]int64, n)
	grpValid := make([]bool, n)
	aggValid := make([]bool, n)
	for i := range n {
		grp[i] = int64(rng.IntN(17) - 5) // signed negative..positive, 17 groups
		agg[i] = int64(rng.IntN(5000) - 1000)
		grpValid[i] = rng.IntN(12) != 0
		aggValid[i] = rng.IntN(15) != 0
	}
	var sc BSIScratch
	gRaw, err := BuildBSIInto(nil, grp, grpValid, &sc)
	if err != nil {
		t.Fatal(err)
	}
	aRaw, err := BuildBSIInto(nil, agg, aggValid, &sc)
	if err != nil {
		t.Fatal(err)
	}
	var vG, vA BSIView
	if err := OpenBSIInto(gRaw, &vG); err != nil {
		t.Fatal(err)
	}
	if err := OpenBSIInto(aRaw, &vA); err != nil {
		t.Fatal(err)
	}

	// Build a mask selecting every 2nd row.
	var maskIDs []uint32
	for i := 0; i < n; i += 2 {
		maskIDs = append(maskIDs, uint32(i))
	}
	mRaw, err := BuildVRP1Into(nil, maskIDs, &sc.rp)
	if err != nil {
		t.Fatal(err)
	}
	var maskV RoaringView
	if err := OpenVRP1Into(mRaw, &maskV); err != nil {
		t.Fatal(err)
	}

	for _, mask := range []*RoaringView{nil, &maskV} {
		// 1. Exact Kth & Quantile parity vs sorted slice.
		var nonNullAgg []int64
		for i := range n {
			if !aggValid[i] || (mask != nil && i%2 != 0) {
				continue
			}
			nonNullAgg = append(nonNullAgg, agg[i])
		}
		slices.Sort(nonNullAgg)
		for _, k := range []uint64{0, 1, uint64(len(nonNullAgg) / 4), uint64(len(nonNullAgg) / 2), uint64(len(nonNullAgg) - 1), uint64(len(nonNullAgg))} {
			got, ok, err := vA.Kth(mask, k, &sc)
			if err != nil {
				t.Fatal(err)
			}
			wantOK := k < uint64(len(nonNullAgg))
			if ok != wantOK || (ok && got != nonNullAgg[k]) {
				t.Fatalf("Kth(%d): got=%d ok=%v want=%v ok=%v", k, got, ok, nonNullAgg, wantOK)
			}
		}
		for _, p := range []float64{0.0, 0.25, 0.5, 0.95, 0.99, 1.0} {
			got, ok, err := vA.Quantile(mask, p, &sc)
			if err != nil || !ok {
				t.Fatalf("Quantile(%v): ok=%v err=%v", p, ok, err)
			}
			idx := int(math.Floor(p * float64(len(nonNullAgg)-1)))
			if got != nonNullAgg[idx] {
				t.Fatalf("Quantile(%v): got %d want %d", p, got, nonNullAgg[idx])
			}
		}

		// 2. Exact InSortedInto parity (incl. duplicates & out-of-range values).
		inVals := []int64{-999, -5, -5, -1, 0, 3, 7, 7, 11, 999}
		inRaw, err := vG.InSortedInto(nil, inVals, mask, &sc)
		if err != nil {
			t.Fatal(err)
		}
		var inV RoaringView
		if err := OpenVRP1Into(inRaw, &inV); err != nil {
			t.Fatal(err)
		}
		var wantIn []uint32
		for i := range n {
			if !grpValid[i] || (mask != nil && i%2 != 0) {
				continue
			}
			if slices.Contains(inVals, grp[i]) {
				wantIn = append(wantIn, uint32(i))
			}
		}
		if got := inV.AppendIDsInto(nil); !slices.Equal(got, wantIn) {
			t.Fatalf("InSortedInto mismatch: got %d want %d", len(got), len(wantIn))
		}

		// 3. Exact hash-table-free GroupByCountSum parity (and strictly ascending key order!).
		type gStat struct {
			cnt int
			sum int64
			nn  bool
		}
		wantG := make(map[int64]gStat)
		for i := range n {
			if !grpValid[i] || (mask != nil && i%2 != 0) {
				continue
			}
			st := wantG[grp[i]]
			st.cnt++
			if aggValid[i] {
				st.sum += agg[i]
				st.nn = true
			}
			wantG[grp[i]] = st
		}
		var keys []int64
		for k := range wantG {
			keys = append(keys, k)
		}
		slices.Sort(keys)

		var gotKeys []int64
		err = vG.GroupByCountSum(mask, &vA, &sc, func(key int64, count uint64, sum int64, sumNonNull, sumOK bool) bool {
			want, exists := wantG[key]
			if !exists {
				t.Fatalf("unexpected group key %d", key)
			}
			if !sumOK || int(count) != want.cnt || sumNonNull != want.nn || (sumNonNull && sum != want.sum) {
				t.Fatalf("group %d: got=(%d,%d,%v,%v) want=%+v", key, count, sum, sumNonNull, sumOK, want)
			}
			gotKeys = append(gotKeys, key)
			return true
		})
		if err != nil {
			t.Fatal(err)
		}
		if !slices.Equal(gotKeys, keys) {
			t.Fatalf("group keys order mismatch: got %v want %v", gotKeys, keys)
		}
	}

	// Reject unsorted InSortedInto input fail-closed.
	if _, err := vG.InSortedInto(nil, []int64{5, 3}, nil, &sc); err == nil {
		t.Fatal("accepted unsorted InSortedInto values")
	}
	// Constant column GroupBy & Kth.
	cRaw, _ := BuildBSIInto(nil, []int64{math.MinInt64, math.MinInt64}, nil, &sc)
	var vC BSIView
	if err := OpenBSIInto(cRaw, &vC); err != nil {
		t.Fatal(err)
	}
	if got, ok, err := vC.Kth(nil, 1, &sc); err != nil || !ok || got != math.MinInt64 {
		t.Fatalf("const Kth got=%d ok=%v err=%v", got, ok, err)
	}
	if _, _, err := vC.Quantile(nil, math.NaN(), &sc); err == nil {
		t.Fatal("accepted NaN quantile")
	}
	_ = errors.New
}

func TestVRP1BSIOLAPZeroAllocs(t *testing.T) {
	const n = 65536
	rng := rand.New(rand.NewPCG(7, 11))
	grp := make([]int64, n)
	agg := make([]int64, n)
	for i := range n {
		grp[i] = int64(rng.IntN(16))
		agg[i] = int64(rng.IntN(10000))
	}
	var sc BSIScratch
	gRaw, _ := BuildBSIInto(nil, grp, nil, &sc)
	aRaw, _ := BuildBSIInto(nil, agg, nil, &sc)
	var vG, vA BSIView
	_ = OpenBSIInto(gRaw, &vG)
	_ = OpenBSIInto(aRaw, &vA)
	inVals := []int64{1, 2, 3, 5, 8, 9, 12, 15}
	dst := make([]byte, 0, 64<<10)
	noop := func(int64, uint64, int64, bool, bool) bool { return true }

	// Warm all scratch buffers.
	_, _, _ = vA.Kth(nil, n/2, &sc)
	_, _, _ = vA.Quantile(nil, 0.95, &sc)
	dst, _ = vG.InSortedInto(dst[:0], inVals, nil, &sc)
	_ = vG.GroupByCountSum(nil, &vA, &sc, noop)
	_, _, _ = vA.Min(nil, &sc)
	_, _, _ = vA.Max(nil, &sc)

	checks := []struct {
		name string
		fn   func()
	}{
		{"Kth", func() { _, _, _ = vA.Kth(nil, n/2, &sc) }},
		{"Quantile_p95", func() { _, _, _ = vA.Quantile(nil, 0.95, &sc) }},
		{"InSortedInto", func() { dst, _ = vG.InSortedInto(dst[:0], inVals, nil, &sc) }},
		{"GroupByCountSum", func() { _ = vG.GroupByCountSum(nil, &vA, &sc, noop) }},
		{"Min", func() { _, _, _ = vA.Min(nil, &sc) }},
		{"Max", func() { _, _, _ = vA.Max(nil, &sc) }},
	}
	for _, c := range checks {
		if a := testing.AllocsPerRun(50, c.fn); a != 0 {
			t.Fatalf("%s: got %.2f allocs/run, want 0", c.name, a)
		}
	}
}

func FuzzVRP1BSIOLAP(f *testing.F) {
	var sc BSIScratch
	raw, _ := BuildBSIInto(nil, []int64{-10, -2, 0, 3, 7, 15}, nil, &sc)
	f.Add(raw, uint64(2), int64(-2), int64(7))
	f.Fuzz(func(t *testing.T, data []byte, k uint64, a, b int64) {
		var v BSIView
		if err := OpenBSIInto(data, &v); err == nil {
			var sc BSIScratch
			_, _, _ = v.Kth(nil, k, &sc)
			if a > b {
				a, b = b, a
			}
			_, _ = v.InSortedInto(nil, []int64{a, b}, nil, &sc)
			_ = v.GroupByCountSum(nil, nil, &sc, func(int64, uint64, int64, bool, bool) bool { return true })
		}
	})
}

func BenchmarkVRP1BSIOLAP(b *testing.B) {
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
	bS, _ := BuildBSIInto(nil, status, nil, &sc)
	bT, _ := BuildBSIInto(nil, tenant, nil, &sc)
	bP, _ := BuildBSIInto(nil, price, nil, &sc)
	var vS, vT, vP BSIView
	_ = OpenBSIInto(bS, &vS)
	_ = OpenBSIInto(bT, &vT)
	_ = OpenBSIInto(bP, &vP)

	// 100-value sorted IN list for tenant_1000.
	in100 := make([]int64, 100)
	for i := range 100 {
		in100[i] = int64(i * 3)
	}
	dst := make([]byte, 0, 256<<10)
	mT, _ := vT.BetweenInto(nil, 0, 99, true, true, nil, &sc)
	var rvT RoaringView
	_ = OpenVRP1Into(mT, &rvT)
	sortBuf := make([]int64, N)
	noop := func(int64, uint64, int64, bool, bool) bool { return true }

	// Warm all scratch.
	_, _, _ = vP.Kth(nil, N/2, &sc)
	dst, _ = vT.InSortedInto(dst[:0], in100, nil, &sc)
	_ = vS.GroupByCountSum(nil, &vP, &sc, noop)
	_, _, _ = vP.Min(&rvT, &sc)
	_, _, _ = vP.Max(&rvT, &sc)

	b.Run("BSI_Median_1M", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if _, ok, err := vP.Kth(nil, N/2, &sc); err != nil || !ok {
				b.Fatal(ok, err)
			}
		}
	})
	b.Run("Sort_Median_1M", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			copy(sortBuf, price)
			slices.Sort(sortBuf)
			if sortBuf[N/2] < 0 {
				b.Fatal()
			}
		}
	})
	b.Run("BSI_In100_PrefixShared", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			var err error
			dst, err = vT.InSortedInto(dst[:0], in100, nil, &sc)
			if err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("BSI_GroupByStatusSum_1M", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if err := vS.GroupByCountSum(nil, &vP, &sc, noop); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("Map_GroupByStatusSum_1M", func(b *testing.B) {
		b.ReportAllocs()
		mCnt := make(map[int64]uint64, 8)
		mSum := make(map[int64]int64, 8)
		for b.Loop() {
			clear(mCnt)
			clear(mSum)
			for i := range N {
				k := status[i]
				mCnt[k]++
				mSum[k] += price[i]
			}
			if mCnt[0] == 0 {
				b.Fatal()
			}
		}
	})
	b.Run("BSI_MinMax_10pct_tuned", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if _, _, err := vP.Min(&rvT, &sc); err != nil {
				b.Fatal(err)
			}
			if _, _, err := vP.Max(&rvT, &sc); err != nil {
				b.Fatal(err)
			}
		}
	})
}
