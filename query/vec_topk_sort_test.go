package query

import (
	"fmt"
	"math"
	"math/rand/v2"
	"slices"
	"testing"

	"github.com/thesyncim/vibedb/internal/alloctest"
)

func TestVecTopKInt64Parity(t *testing.T) {
	rng := rand.New(rand.NewPCG(11, 29))
	vals := make([]int64, 5000)
	for i := range vals {
		vals[i] = int64(rng.IntN(400) - 200) // lots of ties
	}
	var sc vecTopKScratch
	var got []uint32
	for _, desc := range []bool{false, true} {
		want := make([]uint32, len(vals))
		for i := range want {
			want[i] = uint32(i)
		}
		slices.SortFunc(want, func(a, b uint32) int {
			if vals[a] != vals[b] {
				if desc {
					if vals[a] > vals[b] {
						return -1
					}
					return 1
				}
				if vals[a] < vals[b] {
					return -1
				}
				return 1
			}
			if a < b {
				return -1
			}
			if a > b {
				return 1
			}
			return 0
		})
		for _, k := range []int{0, 1, 2, 7, 16, 64, 500, len(vals), len(vals) + 10} {
			got = vecTopKInt64(got, vals, k, desc, &sc)
			lim := min(k, len(vals))
			if !slices.Equal(got, want[:lim]) {
				t.Fatalf("desc=%v k=%d mismatch: got=%v want=%v", desc, k, got[:min(10, len(got))], want[:min(10, lim)])
			}
		}
	}
}

func TestVecTopKInt64NullableParity(t *testing.T) {
	rng := rand.New(rand.NewPCG(31, 47))
	const n = 4096
	vals := make([]int64, n)
	valid := make([]uint64, (n+63)/64)
	for i := range n {
		if rng.IntN(5) != 0 {
			valid[i>>6] |= uint64(1) << (uint(i) & 63)
			vals[i] = int64(rng.IntN(200) - 100)
		}
	}
	isNull := func(i uint32) bool {
		return (valid[i>>6]>>(uint(i)&63))&1 == 0
	}
	var sc vecTopKScratch
	var got []uint32
	for _, desc := range []bool{false, true} {
		for _, nullsFirst := range []bool{false, true} {
			want := make([]uint32, n)
			for i := range n {
				want[i] = uint32(i)
			}
			slices.SortFunc(want, func(a, b uint32) int {
				an, bn := isNull(a), isNull(b)
				if an != bn {
					if an == nullsFirst {
						return -1
					}
					return 1
				}
				if !an && vals[a] != vals[b] {
					if desc {
						if vals[a] > vals[b] {
							return -1
						}
						return 1
					}
					if vals[a] < vals[b] {
						return -1
					}
					return 1
				}
				if a < b {
					return -1
				}
				if a > b {
					return 1
				}
				return 0
			})
			for _, k := range []int{0, 1, 5, 64, 512, 1200, n} {
				got = vecTopKInt64Nullable(got, vals, valid, k, desc, nullsFirst, &sc)
				if !slices.Equal(got, want[:k]) {
					t.Fatalf("desc=%v nullsFirst=%v k=%d mismatch", desc, nullsFirst, k)
				}
			}
		}
	}
}

func TestVecTopKFloat64Parity(t *testing.T) {
	vals := []float64{3.5, math.NaN(), math.Copysign(0, -1), 0.0, -2.5, math.Inf(-1), math.Inf(1), 3.5, math.NaN(), -2.5}
	var sc vecTopKScratch
	var got []uint32
	for _, desc := range []bool{false, true} {
		want := make([]uint32, len(vals))
		for i := range want {
			want[i] = uint32(i)
		}
		slices.SortFunc(want, func(a, b uint32) int {
			ea := vecTopKFloat64Entry{key: normalizeTopKFloat(vals[a]), idx: a}
			eb := vecTopKFloat64Entry{key: normalizeTopKFloat(vals[b]), idx: b}
			if worseFloat64(ea, eb, desc) {
				return 1
			}
			if worseFloat64(eb, ea, desc) {
				return -1
			}
			return 0
		})
		for _, k := range []int{1, 3, 5, len(vals)} {
			got = vecTopKFloat64(got, vals, k, desc, &sc)
			if !slices.Equal(got, want[:k]) {
				t.Fatalf("float desc=%v k=%d got=%v want=%v", desc, k, got, want[:k])
			}
		}
	}
}

func TestVecTopKSpoolAndParallelParity(t *testing.T) {
	rng := rand.New(rand.NewPCG(71, 83))
	rows := make([][]string, 2000)
	for i := range rows {
		c0 := "null"
		if i%9 != 0 {
			c0 = fmt.Sprintf("%d", rng.IntN(30))
		}
		c1 := fmt.Sprintf(`"s%03d"`, rng.IntN(20))
		rows[i] = []string{c0, c1}
	}
	spool := buildSetTestSpool(t, rows)
	keys := []windowOrderKey{
		{column: 0, descending: true, nulls: windowNullsLast},
		{column: 1, descending: false, nulls: windowNullsFirst},
	}
	var exec windowExecutor
	var frame statementFrame
	if err := frame.begin(ExecOptions{IntermediateBytes: -1}); err != nil {
		t.Fatal(err)
	}
	plan := windowPlan{order: keys}
	shape, err := measureWindowExecution(&spool, &plan, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := exec.prepare(shape, nil); err != nil {
		t.Fatal(err)
	}
	if err := exec.sortRows(&spool, &plan, nil); err != nil {
		t.Fatal(err)
	}
	var sc vecTopKScratch
	var got []int
	for _, k := range []int{1, 10, 50, 250} {
		got = vecTopKSpool(got, &spool, keys, k, &sc)
		if !slices.Equal(got, exec.order[:k]) {
			t.Fatalf("spool topK k=%d mismatch", k)
		}
	}

	// Parallel int64 Top-K parity across 1..16 workers.
	const n = 65536
	vals := make([]int64, n)
	for i := range n {
		vals[i] = int64(rng.IntN(10000))
	}
	want := vecTopKInt64(nil, vals, 100, false, &sc)
	for _, w := range []int{1, 2, 4, 8, 16} {
		gotPar := vecTopKInt64Parallel(nil, vals, 100, false, w)
		if !slices.Equal(gotPar, want) {
			t.Fatalf("parallel topK w=%d mismatch", w)
		}
	}
}

func TestVecTopKZeroAllocs(t *testing.T) {
	rng := rand.New(rand.NewPCG(5, 13))
	const n = 16384
	const k = 100
	vals := make([]int64, n)
	fvals := make([]float64, n)
	valid := make([]uint64, (n+63)/64)
	rows := make([][]string, 2048)
	for i := range n {
		vals[i] = int64(rng.IntN(100000))
		fvals[i] = rng.Float64() * 1000
		if i%7 != 0 {
			valid[i>>6] |= uint64(1) << (uint(i) & 63)
		}
	}
	for i := range rows {
		rows[i] = []string{fmt.Sprintf("%d", rng.IntN(1000))}
	}
	spool := buildSetTestSpool(t, rows)
	keys := []windowOrderKey{{column: 0, descending: false, nulls: windowNullsLast}}

	var sc vecTopKScratch
	dst := make([]uint32, 0, k)
	spoolDst := make([]int, 0, k)
	// Warm once.
	dst = vecTopKInt64(dst, vals, k, false, &sc)
	dst = vecTopKInt64Nullable(dst, vals, valid, k, false, true, &sc)
	dst = vecTopKFloat64(dst, fvals, k, false, &sc)
	spoolDst = vecTopKSpool(spoolDst, &spool, keys, k, &sc)

	if allocs := alloctest.PerRun(50, func() {
		dst = vecTopKInt64(dst, vals, k, false, &sc)
	}); allocs != 0 {
		t.Fatalf("vecTopKInt64 allocated %.2f times per run, want 0", allocs)
	}
	if allocs := alloctest.PerRun(50, func() {
		dst = vecTopKInt64Nullable(dst, vals, valid, k, false, true, &sc)
	}); allocs != 0 {
		t.Fatalf("vecTopKInt64Nullable allocated %.2f times per run, want 0", allocs)
	}
	if allocs := alloctest.PerRun(50, func() {
		dst = vecTopKFloat64(dst, fvals, k, false, &sc)
	}); allocs != 0 {
		t.Fatalf("vecTopKFloat64 allocated %.2f times per run, want 0", allocs)
	}
	if allocs := alloctest.PerRun(50, func() {
		spoolDst = vecTopKSpool(spoolDst, &spool, keys, k, &sc)
	}); allocs != 0 {
		t.Fatalf("vecTopKSpool allocated %.2f times per run, want 0", allocs)
	}
}

func BenchmarkVecTopKVsFullSort(b *testing.B) {
	rng := rand.New(rand.NewPCG(17, 37))
	const n = 262144
	vals := make([]int64, n)
	for i := range n {
		vals[i] = int64(rng.IntN(n * 4))
	}
	idx := make([]uint32, n)
	b.Run("full_sort", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			for i := range n {
				idx[i] = uint32(i)
			}
			slices.SortFunc(idx, func(a, b uint32) int {
				if vals[a] < vals[b] {
					return -1
				}
				if vals[a] > vals[b] {
					return 1
				}
				if a < b {
					return -1
				}
				if a > b {
					return 1
				}
				return 0
			})
		}
		b.ReportMetric(float64(n)*float64(b.N)/b.Elapsed().Seconds(), "rows/s")
	})
	for _, k := range []int{10, 100, 1000} {
		b.Run(fmt.Sprintf("topk_k=%d/w=1", k), func(b *testing.B) {
			var sc vecTopKScratch
			dst := make([]uint32, 0, k)
			dst = vecTopKInt64(dst, vals, k, false, &sc)
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				dst = vecTopKInt64(dst, vals, k, false, &sc)
			}
			b.ReportMetric(float64(n)*float64(b.N)/b.Elapsed().Seconds(), "rows/s")
		})
	}
	for _, w := range []int{2, 4, 8} {
		b.Run(fmt.Sprintf("topk_k=100/w=%d", w), func(b *testing.B) {
			dst := make([]uint32, 0, 100)
			b.ReportAllocs()
			for b.Loop() {
				dst = vecTopKInt64Parallel(dst, vals, 100, false, w)
			}
			b.ReportMetric(float64(n)*float64(b.N)/b.Elapsed().Seconds(), "rows/s")
		})
	}
}

func TestVecTopKSelectScalarsParityAndZeroAllocs(t *testing.T) {
	rng := rand.New(rand.NewPCG(2026, 42))
	const n = 2000
	col := make([]scalar, n)
	baseSel := make([]int, n)
	for i := range n {
		baseSel[i] = i
		if i%10 == 0 {
			col[i] = scalar{kind: kindNull}
		} else {
			col[i] = scalar{kind: kindNumber, isInt: true, ival: int64(rng.IntN(100) - 50)}
		}
	}
	// Also test mostly-null column (exercises hasFullNulls path).
	mostlyNull := make([]scalar, n)
	for i := range n {
		if i%200 == 0 {
			mostlyNull[i] = scalar{kind: kindNumber, isInt: true, ival: int64(i)}
		} else {
			mostlyNull[i] = scalar{kind: kindNull}
		}
	}
	// Also test mixed int64 + decimal fallback (must return ok=false without mutating selected).
	mixed := slices.Clone(col)
	mixed[n/2] = scalar{kind: kindNumber, num: []byte("12.5")}

	var sc vecTopKScratch
	got := make([]int, n)
	want := make([]int, n)
	for _, dataset := range []struct {
		name string
		vals []scalar
	}{{"nullable", col}, {"mostly_null", mostlyNull}} {
		for _, dir := range []Direction{Asc, AscNullsFirst, Desc, DescNullsLast} {
			for _, k := range []int{1, 5, 20, 64, 250} {
				copy(got, baseSel)
				copy(want, baseSel)
				res, ok, err := vecTopKSelectScalars(got, dataset.vals, dir, k, nil, &sc)
				if err != nil || !ok {
					t.Fatalf("%s dir=%d k=%d: ok=%v err=%v", dataset.name, dir, k, ok, err)
				}
				wantRes, err := topNFuncCancelable(want, k, nil, func(a, b int) int {
					if c := compareOrderedScalar(dataset.vals[a], dataset.vals[b], dir); c != 0 {
						return c
					}
					if a < b {
						return -1
					}
					if a > b {
						return 1
					}
					return 0
				})
				if err != nil {
					t.Fatal(err)
				}
				if !slices.Equal(res, wantRes) {
					t.Fatalf("%s dir=%d k=%d mismatch:\ngot  %v\nwant %v", dataset.name, dir, k, res[:min(10, len(res))], wantRes[:min(10, len(wantRes))])
				}
			}
		}
	}
	// Mixed column fallback leaves selected unmodified.
	copy(got, baseSel)
	if _, ok, err := vecTopKSelectScalars(got, mixed, DescNullsLast, 20, nil, &sc); err != nil || ok {
		t.Fatalf("mixed expected ok=false err=nil, got ok=%v err=%v", ok, err)
	}
	if !slices.Equal(got, baseSel) {
		t.Fatal("mixed fallback mutated selected")
	}

	// Zero-NULL warm zero-alloc gate.
	dense := make([]scalar, n)
	for i := range n {
		dense[i] = scalar{kind: kindNumber, isInt: true, ival: int64(rng.IntN(10000))}
	}
	copy(got, baseSel)
	if _, ok, err := vecTopKSelectScalars(got, dense, Desc, 20, nil, &sc); err != nil || !ok {
		t.Fatal(ok, err)
	}
	if allocs := alloctest.PerRun(50, func() {
		copy(got, baseSel)
		_, _, _ = vecTopKSelectScalars(got, dense, Desc, 20, nil, &sc)
	}); allocs != 0 {
		t.Fatalf("vecTopKSelectScalars allocated %.2f times per run, want 0", allocs)
	}
}

func BenchmarkLiveOrderByLimit20(b *testing.B) {
	rng := rand.New(rand.NewPCG(19, 71))
	const n = 10_000 // matches pgcompare DefaultConfig().Items
	col := make([]scalar, n)
	baseSel := make([]int, n)
	descs := make([]orderedRowDesc, n)
	for i := range n {
		v := int64(rng.IntN(1_000_000))
		col[i] = scalar{kind: kindNumber, isInt: true, ival: v}
		baseSel[i] = i
		k, cls := orderedPrimaryKey(col[i], Desc)
		descs[i] = orderedRowDesc{key: k, ordinal: uint64(i), lenAndKey: cls << slabKeyShift}
	}
	sel := make([]int, n)
	b.Run("execute/generic_topN", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			copy(sel, baseSel)
			_, _ = topNFuncCancelable(sel, 20, nil, func(a, b int) int {
				if c := compareOrderedScalar(col[a], col[b], Desc); c != 0 {
					return c
				}
				if a < b {
					return -1
				}
				if a > b {
					return 1
				}
				return 0
			})
		}
	})
	b.Run("execute/vecTopKSelectScalars", func(b *testing.B) {
		var sc vecTopKScratch
		copy(sel, baseSel)
		_, _, _ = vecTopKSelectScalars(sel, col, Desc, 20, nil, &sc)
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			copy(sel, baseSel)
			_, _, _ = vecTopKSelectScalars(sel, col, Desc, 20, nil, &sc)
		}
	})
	dwork := make([]orderedRowDesc, n)
	b.Run("ordered_pages/generic_topN", func(b *testing.B) {
		cmpFn := func(a, b orderedRowDesc) int {
			if a.key < b.key {
				return -1
			}
			if a.key > b.key {
				return 1
			}
			if a.ordinal < b.ordinal {
				return -1
			}
			if a.ordinal > b.ordinal {
				return 1
			}
			return 0
		}
		b.ReportAllocs()
		for b.Loop() {
			copy(dwork, descs)
			_, _ = topNFuncCancelable(dwork, 20, nil, cmpFn)
		}
	})
	b.Run("ordered_pages/trimSingleIntDesc", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			copy(dwork, descs)
			_, _, _ = trimSingleIntDesc(dwork, 20, true, nil)
		}
	})
}
