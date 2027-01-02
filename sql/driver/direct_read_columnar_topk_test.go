package driver

import (
	"math"
	"math/rand/v2"
	"slices"
	"testing"
)

func refTopKI64(sel []uint32, scores []int64, k int, desc bool) []uint32 {
	if k <= 0 || len(sel) == 0 {
		return nil
	}
	cp := slices.Clone(sel)
	slices.SortFunc(cp, func(a, b uint32) int {
		sa, sb := scores[a], scores[b]
		if sa != sb {
			if desc {
				if sa > sb {
					return -1
				}
				return 1
			}
			if sa < sb {
				return -1
			}
			return 1
		}
		if int32(a) < int32(b) {
			return -1
		}
		if int32(a) > int32(b) {
			return 1
		}
		return 0
	})
	if len(cp) > k {
		cp = cp[:k]
	}
	return cp
}

func refTopKF64(sel []uint32, scores []float64, k int, desc bool) []uint32 {
	if k <= 0 || len(sel) == 0 {
		return nil
	}
	cp := make([]uint32, 0, len(sel))
	for _, r := range sel {
		if !math.IsNaN(scores[r]) {
			cp = append(cp, r)
		}
	}
	slices.SortFunc(cp, func(a, b uint32) int {
		sa, sb := scores[a], scores[b]
		if sa != sb {
			if desc {
				if sa > sb {
					return -1
				}
				return 1
			}
			if sa < sb {
				return -1
			}
			return 1
		}
		if int32(a) < int32(b) {
			return -1
		}
		if int32(a) > int32(b) {
			return 1
		}
		return 0
	})
	if len(cp) > k {
		cp = cp[:k]
	}
	return cp
}

func TestTopKSelectI64SelParityAndHeapsort(t *testing.T) {
	rng := rand.New(rand.NewPCG(42, 99))
	n := 257 // non-multiple of 4
	sel := make([]uint32, n)
	for i := range n {
		sel[i] = uint32(i)
	}
	patterns := []struct {
		name   string
		scores func(i int) int64
	}{
		{"ascending", func(i int) int64 { return int64(i) * 3 }},
		{"descending", func(i int) int64 { return int64(n-i) * 3 }},
		{"ties_ascending", func(i int) int64 { return int64(i / 5) }},
		{"ties_descending", func(i int) int64 { return int64((n - i) / 5) }},
		{"all_equal", func(i int) int64 { return 7 }},
		{"random_ties", func(i int) int64 { return int64(rng.IntN(17)) - 8 }},
		{"extremes", func(i int) int64 {
			switch i % 4 {
			case 0:
				return math.MinInt64
			case 1:
				return math.MaxInt64
			default:
				return int64(rng.IntN(100) - 50)
			}
		}},
	}
	ks := []int{1, 2, 3, 4, 5, 20, 32, 33, 64, 300}
	for _, pat := range patterns {
		scores := make([]int64, n)
		for i := range n {
			scores[i] = pat.scores(i)
		}
		for _, k := range ks {
			for _, desc := range []bool{false, true} {
				hIdx := make([]int32, k)
				hScore := make([]int64, k)
				out := make([]uint32, k)
				got := topKSelectI64Sel(sel, scores, k, desc, hIdx, hScore, out)
				want := refTopKI64(sel, scores, k, desc)
				if !slices.Equal(got, want) {
					t.Fatalf("pat=%s k=%d desc=%v:\ngot:  %v\nwant: %v", pat.name, k, desc, got, want)
				}
			}
		}
	}
	// Verify reversed sel permutation preserves row-index tie-breaking.
	revSel := slices.Clone(sel)
	slices.Reverse(revSel)
	scores := make([]int64, n)
	for i := range n {
		scores[i] = int64(i / 4)
	}
	for _, k := range []int{1, 7, 45} {
		for _, desc := range []bool{false, true} {
			got := topKSelectI64Sel(revSel, scores, k, desc, make([]int32, k), make([]int64, k), make([]uint32, k))
			want := refTopKI64(revSel, scores, k, desc)
			if !slices.Equal(got, want) {
				t.Fatalf("revSel k=%d desc=%v:\ngot:  %v\nwant: %v", k, desc, got, want)
			}
		}
	}
}

func TestTopKSelectF64SelParityNaNAndHeapsort(t *testing.T) {
	rng := rand.New(rand.NewPCG(7, 123))
	n := 259
	sel := make([]uint32, n)
	scores := make([]float64, n)
	for i := range n {
		sel[i] = uint32(i)
		switch {
		case i < 3 || i%19 == 0:
			scores[i] = math.NaN()
		case i%13 == 0:
			scores[i] = math.Copysign(0, -1)
		case i%11 == 0:
			scores[i] = 0
		default:
			scores[i] = float64(rng.IntN(25)-12) * 0.5
		}
	}
	for _, k := range []int{1, 2, 4, 20, 32, 33, 64, 300} {
		for _, desc := range []bool{false, true} {
			got := topKSelectF64Sel(sel, scores, k, desc, make([]int32, k), make([]float64, k), make([]uint32, k))
			want := refTopKF64(sel, scores, k, desc)
			if !slices.Equal(got, want) {
				t.Fatalf("f64 k=%d desc=%v:\ngot:  %v\nwant: %v", k, desc, got, want)
			}
		}
	}
	// All NaNs returns empty.
	allNaN := make([]float64, 10)
	for i := range allNaN {
		allNaN[i] = math.NaN()
	}
	if got := topKSelectF64Sel(sel[:10], allNaN, 5, true, make([]int32, 5), make([]float64, 5), make([]uint32, 5)); len(got) != 0 {
		t.Fatalf("allNaN got %v, want empty", got)
	}
}

func TestTopKSelectFullHeapsortParity(t *testing.T) {
	rng := rand.New(rand.NewPCG(19, 31))
	n := 150
	sel := make([]uint32, n)
	iScores := make([]int64, n)
	fScores := make([]float64, n)
	nulls := make([]uint64, (n+63)/64)
	for i := range n {
		sel[i] = uint32(i)
		if i%9 == 0 {
			nulls[i>>6] |= uint64(1) << uint(i&63)
			continue
		}
		v := rng.IntN(15) - 7
		iScores[i] = int64(v)
		fScores[i] = float64(v)
	}
	isNull := func(r uint32) bool { return (nulls[r>>6] & (uint64(1) << uint(r&63))) != 0 }
	for _, k := range []int{10, 32, 33, 80} {
		for _, desc := range []bool{false, true} {
			for _, nf := range []bool{false, true} {
				gotI := topKSelectI64SelFull(sel, iScores, nulls, true, k, desc, nf, nil, make([]int32, k), make([]int64, k), make([]bool, k), make([]uint32, k))
				wantI := slices.Clone(sel)
				slices.SortFunc(wantI, func(a, b uint32) int {
					if topKWinnerBetterI64(int32(a), iScores[a], isNull(a), int32(b), iScores[b], isNull(b), desc, nf, nil) {
						return -1
					}
					return 1
				})
				if !slices.Equal(gotI, wantI[:k]) {
					t.Fatalf("fullI64 k=%d desc=%v nf=%v:\ngot:  %v\nwant: %v", k, desc, nf, gotI, wantI[:k])
				}

				gotF := topKSelectF64SelFull(sel, fScores, nulls, true, k, desc, nf, nil, make([]int32, k), make([]float64, k), make([]bool, k), make([]uint32, k))
				wantF := slices.Clone(sel)
				slices.SortFunc(wantF, func(a, b uint32) int {
					if topKWinnerBetterF64(int32(a), fScores[a], isNull(a), int32(b), fScores[b], isNull(b), desc, nf, nil) {
						return -1
					}
					return 1
				})
				if !slices.Equal(gotF, wantF[:k]) {
					t.Fatalf("fullF64 k=%d desc=%v nf=%v:\ngot:  %v\nwant: %v", k, desc, nf, gotF, wantF[:k])
				}
			}
		}
	}
}

func TestSortGroupOrderSpecializations(t *testing.T) {
	rng := rand.New(rand.NewPCG(91, 202))
	const n = 97
	base := make([]uint32, n)
	keys := make([]int64, n)
	u64s := make([]uint64, n)
	cnts := make([]uint64, n)
	iVals := make([]int64, n)
	fVals := make([]int64, n)
	for i := range n {
		base[i] = uint32(i)
		keys[i] = int64(rng.IntN(40) - 20)
		u64s[i] = uint64(rng.IntN(50))
		if i%7 != 0 {
			cnts[i] = uint64(rng.IntN(10) + 1)
		}
		v := rng.IntN(30) - 15
		iVals[i] = int64(v)
		fVals[i] = int64(math.Float64bits(float64(v) * 0.5))
	}
	for _, desc := range []bool{false, true} {
		o := slices.Clone(base)
		sortGroupOrderI64(o, keys, desc)
		for i := 1; i < len(o); i++ {
			if (!desc && keys[o[i-1]] > keys[o[i]]) || (desc && keys[o[i-1]] < keys[o[i]]) {
				t.Fatalf("I64 desc=%v out of order at %d", desc, i)
			}
		}
		o = slices.Clone(base)
		sortGroupOrderU32(o, desc)
		for i := 1; i < len(o); i++ {
			if (!desc && o[i-1] > o[i]) || (desc && o[i-1] < o[i]) {
				t.Fatalf("U32 desc=%v out of order at %d", desc, i)
			}
		}
		o = slices.Clone(base)
		sortGroupOrderU64(o, u64s, desc)
		for i := 1; i < len(o); i++ {
			if (!desc && u64s[o[i-1]] > u64s[o[i]]) || (desc && u64s[o[i-1]] < u64s[o[i]]) {
				t.Fatalf("U64 desc=%v out of order at %d", desc, i)
			}
		}
		o = slices.Clone(base)
		sortGroupOrderAggI64(o, cnts, iVals, desc)
		for i := 1; i < len(o); i++ {
			if cmpGroupAggI64(o[i-1], o[i], cnts, iVals, desc) > 0 {
				t.Fatalf("AggI64 desc=%v out of order at %d", desc, i)
			}
		}
		o = slices.Clone(base)
		sortGroupOrderAggF64(o, cnts, fVals, desc)
		for i := 1; i < len(o); i++ {
			if cmpGroupAggF64(o[i-1], o[i], cnts, fVals, desc) > 0 {
				t.Fatalf("AggF64 desc=%v out of order at %d", desc, i)
			}
		}
	}
}
