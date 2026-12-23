package query

import (
	"fmt"
	"math"
	"math/rand/v2"
	"slices"
	"testing"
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

	if allocs := testing.AllocsPerRun(50, func() {
		dst = vecTopKInt64(dst, vals, k, false, &sc)
	}); allocs != 0 {
		t.Fatalf("vecTopKInt64 allocated %.2f times per run, want 0", allocs)
	}
	if allocs := testing.AllocsPerRun(50, func() {
		dst = vecTopKInt64Nullable(dst, vals, valid, k, false, true, &sc)
	}); allocs != 0 {
		t.Fatalf("vecTopKInt64Nullable allocated %.2f times per run, want 0", allocs)
	}
	if allocs := testing.AllocsPerRun(50, func() {
		dst = vecTopKFloat64(dst, fvals, k, false, &sc)
	}); allocs != 0 {
		t.Fatalf("vecTopKFloat64 allocated %.2f times per run, want 0", allocs)
	}
	if allocs := testing.AllocsPerRun(50, func() {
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
