package query

import (
	"math/bits"
	"math/rand/v2"
	"testing"
)

func BenchmarkLane31HSwissMatchKernels(b *testing.B) {
	var ctrls [64][16]byte
	rng := rand.New(rand.NewPCG(31, 0x714))
	for i := range ctrls {
		for j := range 16 {
			if rng.IntN(8) == 0 {
				ctrls[i][j] = swissCtrlEmpty
			} else {
				ctrls[i][j] = byte(rng.IntN(128))
			}
		}
	}
	h2 := byte(42)

	b.Run("match_h2_exact_raw", func(b *testing.B) {
		var sink uint16
		for i := range b.N {
			sink ^= swissMatchH2(&ctrls[i&63], h2)
		}
		_ = sink
	})
	b.Run("match_h2_exact_loop", func(b *testing.B) {
		var sink int
		for i := range b.N {
			for m := swissMatchH2(&ctrls[i&63], h2); m != 0; m &= m - 1 {
				sink ^= bits.TrailingZeros16(m)
			}
		}
		_ = sink
	})
	b.Run("match_h2_probe_loop", func(b *testing.B) {
		var sink int
		for i := range b.N {
			if swissUseSparseSWAR {
				m0, m1 := swissMatchH2Sparse(&ctrls[i&63], h2)
				for ; m0 != 0; m0 &= m0 - 1 {
					sink ^= bits.TrailingZeros64(m0) >> 3
				}
				for ; m1 != 0; m1 &= m1 - 1 {
					sink ^= 8 + (bits.TrailingZeros64(m1) >> 3)
				}
			} else {
				for m := swissMatchH2(&ctrls[i&63], h2); m != 0; m &= m - 1 {
					sink ^= bits.TrailingZeros16(m)
				}
			}
		}
		_ = sink
	})
	b.Run("has_empty", func(b *testing.B) {
		var sink int
		for i := range b.N {
			if swissHasEmpty(&ctrls[i&63]) {
				sink++
			}
		}
		_ = sink
	})
	b.Run("first_empty", func(b *testing.B) {
		var sink int
		for i := range b.N {
			if lane, ok := swissFirstEmpty(&ctrls[i&63]); ok {
				sink ^= lane
			}
		}
		_ = sink
	})
}

func BenchmarkLane31HSwissLookupAndReset(b *testing.B) {
	const groups = 4096
	tbl := NewSwissInt64Agg(groups, true)
	keys := make([]int64, groups)
	vals := make([]int64, groups)
	for i := range groups {
		keys[i] = int64(i) * 1315423911
		vals[i] = int64(i)
	}
	tbl.AddInt64Batch(keys, vals, nil)

	b.Run("int64_lookup_4kg", func(b *testing.B) {
		b.ReportAllocs()
		var sink uint64
		for i := range b.N {
			agg, ok := tbl.LookupInt64(keys[i&(groups-1)])
			if ok {
				sink += agg.Count
			}
		}
		if sink == 0 && b.N > 0 {
			b.Fatal("unreachable")
		}
	})
	b.Run("int64_reset_4kg", func(b *testing.B) {
		b.ReportAllocs()
		for range b.N {
			tbl.Reset()
		}
	})
	b.Run("int64_lookup_miss_4kg", func(b *testing.B) {
		b.ReportAllocs()
		var sink int
		for i := range b.N {
			if _, ok := tbl.LookupInt64(int64(i)*1315423911 + 1); ok {
				sink++
			}
		}
		if sink != 0 {
			b.Fatal("unexpected hit")
		}
	})
}

func BenchmarkLane31HCountInt64SIMD(b *testing.B) {
	const n = 16384
	vals := make([]int64, n)
	rng := rand.New(rand.NewPCG(77, 13))
	for i := range n {
		vals[i] = int64(rng.IntN(1024))
	}
	b.Run("eq", func(b *testing.B) {
		b.ReportAllocs()
		var sink int64
		for range b.N {
			sink += countInt64Order(vals, Eq, 313)
		}
		b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*n), "ns/row")
		_ = sink
	})
	b.Run("lt", func(b *testing.B) {
		b.ReportAllocs()
		var sink int64
		for range b.N {
			sink += countInt64Order(vals, Lt, 512)
		}
		b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*n), "ns/row")
		_ = sink
	})
	b.Run("interval", func(b *testing.B) {
		b.ReportAllocs()
		var sink int64
		for range b.N {
			sink += countInt64Interval(vals, 256, 768, false)
		}
		b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*n), "ns/row")
		_ = sink
	})
}
