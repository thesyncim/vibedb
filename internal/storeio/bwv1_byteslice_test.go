package storeio

import (
	"math"
	"math/rand/v2"
	"slices"
	"testing"
)

func evalRefInt64(v int64, op BWV1Op, lo, hi int64) bool {
	switch op {
	case BWV1OpEq:
		return v == lo
	case BWV1OpGT:
		return v > lo
	case BWV1OpGE:
		return v >= lo
	case BWV1OpLT:
		return v < lo
	case BWV1OpLE:
		return v <= lo
	case BWV1OpBetween:
		return v >= lo && v <= hi
	default:
		return false
	}
}

func TestBWV1ParityAndEdges(t *testing.T) {
	rng := rand.New(rand.NewPCG(42, 99))
	allOps := []BWV1Op{BWV1OpEq, BWV1OpGT, BWV1OpGE, BWV1OpLT, BWV1OpLE, BWV1OpBetween}

	// Test empty, constant, tiny, aligned, and tail sizes across full signed range.
	for _, n := range []int{0, 1, 2, 15, 16, 17, 31, 32, 33, 65, 257, 1024} {
		vals := make([]int64, n)
		for i := range n {
			switch i % 8 {
			case 0:
				vals[i] = math.MinInt64
			case 1:
				vals[i] = math.MaxInt64
			case 2:
				vals[i] = -1
			case 3:
				vals[i] = 0
			case 4:
				vals[i] = 1
			default:
				vals[i] = int64(rng.Uint64())
			}
		}
		buf, err := EncodeBWV1Int64(nil, vals)
		if err != nil {
			t.Fatalf("n=%d encode: %v", n, err)
		}
		col, err := OpenBWV1View(buf)
		if err != nil {
			t.Fatalf("n=%d open: %v", n, err)
		}
		if col.Count() != n || !col.Signed() {
			t.Fatalf("n=%d metadata mismatch", n)
		}
		for i, want := range vals {
			if got := col.DecodeInt64At(i); got != want {
				t.Fatalf("n=%d idx=%d decode=%d want=%d", n, i, got, want)
			}
		}
		probes := []int64{math.MinInt64, math.MinInt64 + 1, -2, -1, 0, 1, 2, math.MaxInt64 - 1, math.MaxInt64}
		if n > 0 {
			probes = append(probes, vals[0], vals[n/2])
		}
		var dst []uint32
		for _, op := range allOps {
			for _, lo := range probes {
				hi := lo
				if op == BWV1OpBetween {
					hi = math.MaxInt64
					if lo < 0 {
						hi = 0
					}
				}
				var wantIdx []uint32
				for i, v := range vals {
					if evalRefInt64(v, op, lo, hi) {
						wantIdx = append(wantIdx, uint32(i))
					}
				}
				gotCnt, bytesRead := col.CountInt64(op, lo, hi)
				if gotCnt != len(wantIdx) {
					t.Fatalf("n=%d op=%d lo=%d hi=%d count=%d want=%d", n, op, lo, hi, gotCnt, len(wantIdx))
				}
				if bytesRead > col.DataBytes() {
					t.Fatalf("n=%d op=%d read %d > dataBytes %d", n, op, bytesRead, col.DataBytes())
				}
				dst, _ = col.FilterInt64Into(dst, op, lo, hi)
				if !slices.Equal(dst, wantIdx) {
					t.Fatalf("n=%d op=%d lo=%d hi=%d filter mismatch", n, op, lo, hi)
				}
			}
		}
	}

	// Constant column (0 stored banks).
	constVals := make([]int64, 512)
	for i := range constVals {
		constVals[i] = 123456789
	}
	cbuf, err := EncodeBWV1Int64(nil, constVals)
	if err != nil {
		t.Fatal(err)
	}
	ccol, err := OpenBWV1View(cbuf)
	if err != nil {
		t.Fatal(err)
	}
	if ccol.StoredBanks() != 0 || ccol.DataBytes() != 0 {
		t.Fatalf("expected 0 stored banks for constant column, got %d", ccol.StoredBanks())
	}
	if got, br := ccol.CountInt64(BWV1OpEq, 123456789, 0); got != 512 || br != 0 {
		t.Fatalf("constant eq got=%d br=%d", got, br)
	}
	if got, br := ccol.CountInt64(BWV1OpEq, 999, 0); got != 0 || br != 0 {
		t.Fatalf("constant miss got=%d br=%d", got, br)
	}
}

func TestBWV1FailClosedCorruption(t *testing.T) {
	vals := []int64{10, 20, 30, 40, 50}
	buf, err := EncodeBWV1Int64(nil, vals)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := OpenBWV1View(buf[:len(buf)-1]); err == nil {
		t.Fatal("expected truncated input error")
	}
	for i := range buf {
		bad := slices.Clone(buf)
		bad[i] ^= 0x01
		if _, err := OpenBWV1View(bad); err == nil {
			t.Fatalf("bit flip at byte %d was not rejected", i)
		}
	}
}

func TestBWV1ZeroAllocs(t *testing.T) {
	const n = 4096
	rng := rand.New(rand.NewPCG(7, 13))
	vals := make([]int64, n)
	for i := range n {
		vals[i] = rng.Int64()
	}
	buf, err := EncodeBWV1Int64(nil, vals)
	if err != nil {
		t.Fatal(err)
	}
	col, err := OpenBWV1View(buf)
	if err != nil {
		t.Fatal(err)
	}
	dst := make([]uint32, 0, n)
	if allocs := testing.AllocsPerRun(50, func() {
		_, _ = OpenBWV1View(buf)
	}); allocs != 0 {
		t.Fatalf("OpenBWV1View allocated %.2f times/run, want 0", allocs)
	}
	if allocs := testing.AllocsPerRun(50, func() {
		_, _ = col.CountInt64(BWV1OpGT, math.MaxInt64/2, 0)
	}); allocs != 0 {
		t.Fatalf("CountInt64 allocated %.2f times/run, want 0", allocs)
	}
	if allocs := testing.AllocsPerRun(50, func() {
		dst, _ = col.FilterInt64Into(dst, BWV1OpBetween, 0, 1<<60)
	}); allocs != 0 {
		t.Fatalf("FilterInt64Into allocated %.2f times/run, want 0", allocs)
	}
}

func FuzzBWV1Int64Predicates(f *testing.F) {
	f.Add(uint64(1), uint8(0), int64(0), int64(100), uint8(32))
	f.Add(uint64(99), uint8(5), int64(math.MinInt64), int64(math.MaxInt64), uint8(65))
	f.Fuzz(func(t *testing.T, seed uint64, opRaw uint8, lo, hi int64, nRaw uint8) {
		n := int(nRaw)
		op := BWV1Op(opRaw % 6)
		rng := rand.New(rand.NewPCG(seed, seed^0x9e3779b97f4a7c15))
		vals := make([]int64, n)
		for i := range n {
			vals[i] = int64(rng.Uint64())
		}
		buf, err := EncodeBWV1Int64(nil, vals)
		if err != nil {
			t.Fatal(err)
		}
		col, err := OpenBWV1View(buf)
		if err != nil {
			t.Fatal(err)
		}
		wantCnt := 0
		for _, v := range vals {
			if evalRefInt64(v, op, lo, hi) {
				wantCnt++
			}
		}
		gotCnt, _ := col.CountInt64(op, lo, hi)
		if gotCnt != wantCnt {
			t.Fatalf("n=%d op=%d lo=%d hi=%d: got %d want %d", n, op, lo, hi, gotCnt, wantCnt)
		}
		gotIdx, _ := col.FilterInt64Into(nil, op, lo, hi)
		if len(gotIdx) != wantCnt {
			t.Fatalf("filter len mismatch: got %d want %d", len(gotIdx), wantCnt)
		}
		for _, idx := range gotIdx {
			if !evalRefInt64(vals[idx], op, lo, hi) {
				t.Fatalf("false positive at idx=%d val=%d", idx, vals[idx])
			}
		}
	})
}

func BenchmarkBWV1VsFlatInt64(b *testing.B) {
	const n = 1 << 18 // 262,144 rows (2 MiB flat []int64)
	rng := rand.New(rand.NewPCG(101, 202))
	vals := make([]int64, n)
	for i := range n {
		vals[i] = int64(rng.Uint64()) // uniform across full [MinInt64..MaxInt64]
	}
	buf, err := EncodeBWV1Int64(nil, vals)
	if err != nil {
		b.Fatal(err)
	}
	col, err := OpenBWV1View(buf)
	if err != nil {
		b.Fatal(err)
	}
	cases := []struct {
		name   string
		op     BWV1Op
		lo, hi int64
	}{
		{"eq_miss", BWV1OpEq, vals[0] ^ 0xff, 0},
		{"gt_selective_1pct", BWV1OpGT, int64(uint64(math.MaxInt64) - uint64(math.MaxInt64)/50), 0},
		{"between_broad_50pct", BWV1OpBetween, math.MinInt64 / 2, math.MaxInt64 / 2},
		{"gt_50pct", BWV1OpGT, 0, 0},
	}
	for _, tc := range cases {
		b.Run(tc.name+"/flat_int64", func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				hits := 0
				for _, v := range vals {
					if evalRefInt64(v, tc.op, tc.lo, tc.hi) {
						hits++
					}
				}
				if hits < 0 {
					b.Fatal(hits)
				}
			}
			b.ReportMetric(float64(n*8)/float64(n), "B/row")
			b.ReportMetric(float64(n)*float64(b.N)/b.Elapsed().Seconds(), "rows/s")
		})
		b.Run(tc.name+"/bwv1_count", func(b *testing.B) {
			b.ReportAllocs()
			var br int
			for b.Loop() {
				_, br = col.CountInt64(tc.op, tc.lo, tc.hi)
			}
			b.ReportMetric(float64(br)/float64(n), "B/row")
			b.ReportMetric(float64(n)*float64(b.N)/b.Elapsed().Seconds(), "rows/s")
		})
	}
	dst := make([]uint32, 0, n)
	b.Run("filter_1pct/bwv1", func(b *testing.B) {
		lo := int64(uint64(math.MaxInt64) - uint64(math.MaxInt64)/50)
		b.ReportAllocs()
		var br int
		for b.Loop() {
			dst, br = col.FilterInt64Into(dst, BWV1OpGT, lo, 0)
		}
		b.ReportMetric(float64(br)/float64(n), "B/row")
		b.ReportMetric(float64(n)*float64(b.N)/b.Elapsed().Seconds(), "rows/s")
	})
}
