package storeio

import (
	"bytes"
	"container/heap"
	"math"
	"math/rand/v2"
	"slices"
	"testing"
)

func refTopK(vals []int64, valid []bool, mask map[uint32]bool, k int, desc, nullsFirst bool) []BSITopKEntry {
	if k <= 0 {
		return nil
	}
	var all []BSITopKEntry
	for i := range vals {
		id := uint32(i)
		if mask != nil && !mask[id] {
			continue
		}
		var v int64
		if valid[i] {
			v = vals[i]
		}
		all = append(all, BSITopKEntry{RowID: id, Value: v, IsNull: !valid[i]})
	}
	slices.SortFunc(all, func(a, b BSITopKEntry) int {
		if a.IsNull != b.IsNull {
			if nullsFirst {
				if a.IsNull {
					return -1
				}
				return 1
			}
			if a.IsNull {
				return 1
			}
			return -1
		}
		if !a.IsNull && a.Value != b.Value {
			if desc {
				if a.Value > b.Value {
					return -1
				}
				return 1
			}
			if a.Value < b.Value {
				return -1
			}
			return 1
		}
		if a.RowID < b.RowID {
			return -1
		}
		if a.RowID > b.RowID {
			return 1
		}
		return 0
	})
	if len(all) > k {
		all = all[:k]
	}
	return all
}

func TestVRP1BSITopKParityAndEdgeCases(t *testing.T) {
	rng := rand.New(rand.NewPCG(101, 202))
	var sc BSITopKScratch

	cases := []struct {
		name  string
		vals  []int64
		valid []bool
	}{
		{"empty", nil, nil},
		{"all_null", []int64{1, 2, 3, 4}, []bool{false, false, false, false}},
		{"constant", []int64{7, 7, 7, 7, 7, 7}, []bool{true, false, true, true, false, true}},
		{"tie_heavy", func() []int64 {
			v := make([]int64, 500)
			for i := range v {
				v[i] = int64(rng.IntN(5) - 2)
			}
			return v
		}(), func() []bool {
			ok := make([]bool, 500)
			for i := range ok {
				ok[i] = i%7 != 0
			}
			return ok
		}()},
		{"extreme_i64", []int64{math.MinInt64, math.MaxInt64, -1, 0, 1, math.MinInt64, math.MaxInt64, 42},
			[]bool{true, true, true, false, true, true, false, true}},
		{"multi_chunk_80k", func() []int64 {
			v := make([]int64, 80000)
			for i := range v {
				v[i] = int64(rng.IntN(50000) - 10000)
			}
			return v
		}(), func() []bool {
			ok := make([]bool, 80000)
			for i := range ok {
				ok[i] = i%13 != 0
			}
			return ok
		}()},
	}

	for _, tc := range cases {
		raw, err := BuildBSIInto(nil, tc.vals, tc.valid, &sc.bsi)
		if err != nil {
			t.Fatalf("%s build: %v", tc.name, err)
		}
		var bv BSIView
		if err := OpenBSIInto(raw, &bv); err != nil {
			t.Fatalf("%s open: %v", tc.name, err)
		}

		// Optional mask covering ~35% of rows.
		var maskIDs []uint32
		maskSet := make(map[uint32]bool)
		for i := range tc.vals {
			if rng.IntN(3) == 0 {
				maskIDs = append(maskIDs, uint32(i))
				maskSet[uint32(i)] = true
			}
		}
		mRaw, err := BuildVRP1Into(nil, maskIDs, &sc.bsi.rp)
		if err != nil {
			t.Fatal(err)
		}
		var mv RoaringView
		if err := OpenVRP1Into(mRaw, &mv); err != nil {
			t.Fatal(err)
		}

		for _, useMask := range []bool{false, true} {
			var mp *RoaringView
			var ms map[uint32]bool
			if useMask {
				mp, ms = &mv, maskSet
			}
			for _, desc := range []bool{false, true} {
				for _, nf := range []bool{false, true} {
					for _, k := range []int{0, 1, 5, 16, 100, len(tc.vals) + 3} {
						got := bv.TopKInto(nil, mp, k, desc, nf, &sc)
						want := refTopK(tc.vals, tc.valid, ms, k, desc, nf)
						if !slices.Equal(got, want) {
							t.Fatalf("%s mask=%v desc=%v nf=%v k=%d:\ngot  %v\nwant %v",
								tc.name, useMask, desc, nf, k, got[:min(len(got), 8)], want[:min(len(want), 8)])
						}
					}
				}
			}
		}
	}
}

func TestVRP1BSICountDistinctAndCompoundParity(t *testing.T) {
	rng := rand.New(rand.NewPCG(55, 88))
	const rows = 90000 // spans 2 64K chunks!
	countries := []string{"AU", "BR", "CA", "DE", "ES", "FR", "GB", "IN", "JP", "NL", "SG", "US"}
	plans := []string{"free", "starter", "pro", "team", "enterprise"}
	cVals := make([]string, rows)
	cValid := make([]bool, rows)
	pVals := make([]string, rows)
	pValid := make([]bool, rows)
	prices := make([]int64, rows)
	prValid := make([]bool, rows)

	for i := range rows {
		if i%19 != 0 {
			cVals[i] = countries[rng.IntN(len(countries))]
			cValid[i] = true
		}
		if i%23 != 0 {
			pVals[i] = plans[rng.IntN(len(plans))]
			pValid[i] = true
		}
		if i%17 != 0 {
			prices[i] = int64(rng.IntN(10000) - 1000)
			prValid[i] = true
		}
	}

	var dsc DictBSIScratch
	var tsc BSITopKScratch
	cRaw, err := BuildDictBSIFromStringsInto(nil, cVals, cValid, 0, &dsc)
	if err != nil {
		t.Fatal(err)
	}
	pRaw, err := BuildDictBSIFromStringsInto(nil, pVals, pValid, 0, &dsc)
	if err != nil {
		t.Fatal(err)
	}
	prRaw, err := BuildBSIInto(nil, prices, prValid, &dsc.BSI)
	if err != nil {
		t.Fatal(err)
	}
	var cView, pView DictBSIView
	var prView BSIView
	if err := OpenVBD1Into(cRaw, &cView); err != nil {
		t.Fatal(err)
	}
	if err := OpenVBD1Into(pRaw, &pView); err != nil {
		t.Fatal(err)
	}
	if err := OpenBSIInto(prRaw, &prView); err != nil {
		t.Fatal(err)
	}

	// 1. CountDistinct with nil, empty, and sparse mask.
	if got := cView.CountDistinct(nil, &tsc); got != uint64(len(countries)) {
		t.Fatalf("CountDistinct(nil)=%d want %d", got, len(countries))
	}
	var emptyV RoaringView
	if err := OpenVRP1Into(finalizeVRP1(nil, 0, 0, nil, nil), &emptyV); err != nil {
		t.Fatal(err)
	}
	if got := cView.CountDistinct(&emptyV, &tsc); got != 0 {
		t.Fatalf("CountDistinct(empty)=%d want 0", got)
	}
	maskRaw, err := pView.EqStringInto(nil, []byte("enterprise"), nil, &dsc)
	if err != nil {
		t.Fatal(err)
	}
	var maskV RoaringView
	if err := OpenVRP1Into(maskRaw, &maskV); err != nil {
		t.Fatal(err)
	}
	wantSet := make(map[string]struct{})
	for i := range rows {
		if pValid[i] && pVals[i] == "enterprise" && cValid[i] {
			wantSet[cVals[i]] = struct{}{}
		}
	}
	if got := cView.CountDistinct(&maskV, &tsc); got != uint64(len(wantSet)) {
		t.Fatalf("CountDistinct(enterprise)=%d want %d", got, len(wantSet))
	}

	// 2. CompoundCountSum & CompoundCountDistinct (Eq + Prefix + InSorted + Between).
	inPlans := [][]byte{[]byte("enterprise"), []byte("pro"), []byte("team")}
	dictPreds := []CompoundDictPred{
		{View: &cView, Op: DictOpPrefix, Val: []byte("D")}, // DE
		{View: &pView, Op: DictOpInSorted, InVals: inPlans},
	}
	intPreds := []CompoundIntPred{
		{View: &prView, Lo: 500, Hi: 4500},
	}
	gotCnt, gotSum, gotNN, gotOK := CompoundCountSum(dictPreds, intPreds, &prView, &tsc)
	var wantCnt uint64
	var wantSum int64
	var wantNN bool
	for i := range rows {
		if !cValid[i] || !bytes.HasPrefix([]byte(cVals[i]), []byte("D")) {
			continue
		}
		if !pValid[i] || (pVals[i] != "enterprise" && pVals[i] != "pro" && pVals[i] != "team") {
			continue
		}
		if !prValid[i] || prices[i] < 500 || prices[i] > 4500 {
			continue
		}
		wantCnt++
		wantSum += prices[i]
		wantNN = true
	}
	if !gotOK || gotCnt != wantCnt || gotSum != wantSum || gotNN != wantNN {
		t.Fatalf("CompoundCountSum: got (%d,%d,%v,%v) want (%d,%d,%v,true)", gotCnt, gotSum, gotNN, gotOK, wantCnt, wantSum, wantNN)
	}

	// CompoundCountDistinct on /country with plan IN (pro,team) AND price in [2000, 3000].
	cdDict := []CompoundDictPred{{View: &pView, Op: DictOpInSorted, InVals: [][]byte{[]byte("pro"), []byte("team")}}}
	cdInt := []CompoundIntPred{{View: &prView, Lo: 2000, Hi: 3000}}
	gotCD := CompoundCountDistinct(cdDict, cdInt, &cView, &tsc)
	wantCD := make(map[string]struct{})
	for i := range rows {
		if cValid[i] && pValid[i] && (pVals[i] == "pro" || pVals[i] == "team") && prValid[i] && prices[i] >= 2000 && prices[i] <= 3000 {
			wantCD[cVals[i]] = struct{}{}
		}
	}
	if gotCD != uint64(len(wantCD)) {
		t.Fatalf("CompoundCountDistinct: got %d want %d", gotCD, len(wantCD))
	}

	// Dead chunk / disjoint predicate early abort.
	deadPreds := []CompoundDictPred{{View: &cView, Op: DictOpEq, Val: []byte("ZZ")}}
	if cnt, sum, nn, ok := CompoundCountSum(deadPreds, intPreds, &prView, &tsc); cnt != 0 || sum != 0 || nn || !ok {
		t.Fatalf("dead pred: got (%d,%d,%v,%v)", cnt, sum, nn, ok)
	}
	if cd := CompoundCountDistinct(deadPreds, intPreds, &cView, &tsc); cd != 0 {
		t.Fatalf("dead cd: got %d", cd)
	}
}

func TestVRP1BSITopKZeroAllocs(t *testing.T) {
	rng := rand.New(rand.NewPCG(7, 9))
	const rows = 32768
	countries := []string{"AU", "BR", "CA", "DE", "FR", "GB", "JP", "US"}
	cVals := make([]string, rows)
	cValid := make([]bool, rows)
	prices := make([]int64, rows)
	prValid := make([]bool, rows)
	for i := range rows {
		cVals[i] = countries[rng.IntN(len(countries))]
		cValid[i] = i%17 != 0
		prices[i] = int64(rng.IntN(100000) - 5000)
		prValid[i] = i%13 != 0
	}
	var dsc DictBSIScratch
	var tsc BSITopKScratch
	cRaw, _ := BuildDictBSIFromStringsInto(nil, cVals, cValid, 0, &dsc)
	prRaw, _ := BuildBSIInto(nil, prices, prValid, &dsc.BSI)
	var cView DictBSIView
	var prView BSIView
	_ = OpenVBD1Into(cRaw, &cView)
	_ = OpenBSIInto(prRaw, &prView)
	mRaw, _ := cView.EqStringInto(nil, []byte("US"), nil, &dsc)
	var maskV RoaringView
	_ = OpenVRP1Into(mRaw, &maskV)

	out := make([]BSITopKEntry, 0, 32)
	dictPreds := []CompoundDictPred{{View: &cView, Op: DictOpEq, Val: []byte("US")}}
	intPreds := []CompoundIntPred{{View: &prView, Lo: 1000, Hi: 50000}}

	// Warm all scratch buffers.
	out = prView.TopKInto(out[:0], nil, 10, true, false, &tsc)
	out = prView.TopKInto(out[:0], &maskV, 10, false, true, &tsc)
	_ = cView.CountDistinct(&maskV, &tsc)
	_, _, _, _ = CompoundCountSum(dictPreds, intPreds, &prView, &tsc)
	_ = CompoundCountDistinct(dictPreds, intPreds, &cView, &tsc)

	for _, tc := range []struct {
		name string
		fn   func()
	}{
		{"TopK_All_Desc", func() { out = prView.TopKInto(out[:0], nil, 10, true, false, &tsc) }},
		{"TopK_Mask_Asc_NF", func() { out = prView.TopKInto(out[:0], &maskV, 10, false, true, &tsc) }},
		{"CountDistinct", func() { _ = cView.CountDistinct(&maskV, &tsc) }},
		{"CompoundCountSum", func() { _, _, _, _ = CompoundCountSum(dictPreds, intPreds, &prView, &tsc) }},
		{"CompoundCountDistinct", func() { _ = CompoundCountDistinct(dictPreds, intPreds, &cView, &tsc) }},
	} {
		if a := testing.AllocsPerRun(50, tc.fn); a != 0 {
			t.Fatalf("%s: got %.2f allocs/run, want 0", tc.name, a)
		}
	}
}

func FuzzVRP1BSITopK(f *testing.F) {
	f.Add([]byte{1, 2, 3, 255, 0, 128, 7, 7, 7}, uint8(1), uint8(0), uint8(3))
	f.Add([]byte{0, 0, 0, 0, 1}, uint8(0), uint8(1), uint8(10))
	f.Fuzz(func(t *testing.T, data []byte, descB, nfB, kB uint8) {
		n := len(data)
		if n > 256 {
			n = 256
			data = data[:256]
		}
		vals := make([]int64, n)
		valid := make([]bool, n)
		for i, b := range data {
			vals[i] = int64(int8(b))
			valid[i] = (b & 7) != 0
		}
		var sc BSITopKScratch
		raw, err := BuildBSIInto(nil, vals, valid, &sc.bsi)
		if err != nil {
			t.Fatal(err)
		}
		var bv BSIView
		if err := OpenBSIInto(raw, &bv); err != nil {
			t.Fatal(err)
		}
		desc := (descB & 1) == 1
		nf := (nfB & 1) == 1
		k := int(kB % 32)
		got := bv.TopKInto(nil, nil, k, desc, nf, &sc)
		want := refTopK(vals, valid, nil, k, desc, nf)
		if !slices.Equal(got, want) {
			t.Fatalf("desc=%v nf=%v k=%d: got %v want %v", desc, nf, k, got, want)
		}
	})
}

type maxTopKHeap []BSITopKEntry

func (h maxTopKHeap) Len() int           { return len(h) }
func (h maxTopKHeap) Less(i, j int) bool { return topKEntryLess(h[j], h[i], true) }
func (h maxTopKHeap) Swap(i, j int)      { h[i], h[j] = h[j], h[i] }
func (h *maxTopKHeap) Push(x any)        { *h = append(*h, x.(BSITopKEntry)) }
func (h *maxTopKHeap) Pop() any {
	old := *h
	n := len(old)
	x := old[n-1]
	*h = old[:n-1]
	return x
}

func BenchmarkVRP1BSITopK(b *testing.B) {
	rng := rand.New(rand.NewPCG(99, 100))
	for _, rows := range []int{100_000, 1_000_000} {
		vals := make([]int64, rows)
		valid := make([]bool, rows)
		for i := range rows {
			vals[i] = int64(rng.IntN(1_000_000) - 50_000)
			valid[i] = true
		}
		var sc BSITopKScratch
		raw, err := BuildBSIInto(nil, vals, valid, &sc.bsi)
		if err != nil {
			b.Fatal(err)
		}
		var bv BSIView
		if err := OpenBSIInto(raw, &bv); err != nil {
			b.Fatal(err)
		}
		out := make([]BSITopKEntry, 0, 16)
		out = bv.TopKInto(out[:0], nil, 10, true, false, &sc)

		label := "100k"
		if rows == 1_000_000 {
			label = "1M"
		}
		b.Run("BSI_Top10_"+label, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				out = bv.TopKInto(out[:0], nil, 10, true, false, &sc)
			}
		})
		b.Run("Heap_Top10_"+label, func(b *testing.B) {
			h := make(maxTopKHeap, 0, 11)
			b.ReportAllocs()
			for b.Loop() {
				h = h[:0]
				for i, v := range vals {
					e := BSITopKEntry{RowID: uint32(i), Value: v}
					if len(h) < 10 {
						heap.Push(&h, e)
					} else if topKEntryLess(e, h[0], true) {
						h[0] = e
						heap.Fix(&h, 0)
					}
				}
			}
		})
		b.Run("Sort_Top10_"+label, func(b *testing.B) {
			buf := make([]int64, rows)
			b.ReportAllocs()
			for b.Loop() {
				copy(buf, vals)
				slices.Sort(buf)
				_ = buf[rows-10:]
			}
		})
	}
}
