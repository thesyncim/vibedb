package pipe

import (
	"math"
	"math/rand/v2"
	"slices"
	"testing"
)

func sortGroupAggs(gs []GroupAgg) {
	slices.SortFunc(gs, func(a, b GroupAgg) int {
		if a.Key < b.Key {
			return -1
		}
		if a.Key > b.Key {
			return 1
		}
		return 0
	})
}

func TestFastRadixGroupSumOracle(t *testing.T) {
	rng := rand.New(rand.NewPCG(0x8a2026, 0x112233))
	cases := []struct {
		name string
		keys []int64
		vals []int64
	}{
		{"empty", nil, nil},
		{"single", []int64{42}, []int64{-7}},
		{"extremes", []int64{math.MinInt64, math.MaxInt64, 0, math.MinInt64, 0}, []int64{10, -5, 3, -2, 7}},
	}
	sk := make([]int64, 512)
	sv := make([]int64, 512)
	for i := range sk {
		sk[i] = int64(rng.IntN(64)) - 32
		sv[i] = int64(rng.IntN(1000)) - 500
	}
	cases = append(cases, struct {
		name string
		keys []int64
		vals []int64
	}{"small_512", sk, sv})

	// High-cardinality + heavy skew exercising both L1 and L2 radix + table grow.
	lk := make([]int64, 120_000)
	lv := make([]int64, 120_000)
	for i := range lk {
		if i%8 == 0 {
			lk[i] = 777_777
		} else {
			lk[i] = int64(rng.IntN(60_000)) - 30_000
		}
		lv[i] = int64(rng.IntN(400)) - 200
	}
	cases = append(cases, struct {
		name string
		keys []int64
		vals []int64
	}{"large_120k_skew", lk, lv})

	var sc FastRadixScratch
	for _, tc := range cases {
		want := make(map[int64]GroupAgg)
		for i, k := range tc.keys {
			v := tc.vals[i]
			ga, ok := want[k]
			if !ok {
				want[k] = GroupAgg{Key: k, Count: 1, Sum: v, Min: v, Max: v}
			} else {
				ga.Count++
				ga.Sum += v
				if v < ga.Min {
					ga.Min = v
				}
				if v > ga.Max {
					ga.Max = v
				}
				want[k] = ga
			}
		}

		got := FastRadixGroupSumInto(tc.keys, tc.vals, &sc)
		if len(got) != len(want) {
			t.Fatalf("%s: got %d groups, want %d", tc.name, len(got), len(want))
		}
		for _, g := range got {
			w, ok := want[g.Key]
			if !ok || g != w {
				t.Fatalf("%s: key %d got %+v, want %+v", tc.name, g.Key, g, w)
			}
		}
	}
}

func TestPartitionMergeExact(t *testing.T) {
	rng := rand.New(rand.NewPCG(0x55aa, 0xaa55))
	const rows = 150_000
	keys := make([]int64, rows)
	vals := make([]int64, rows)
	for i := range rows {
		keys[i] = int64(rng.IntN(75_000))
		vals[i] = int64(rng.IntN(500)) - 250
	}

	var mono FastRadixScratch
	want := append([]GroupAgg(nil), FastRadixGroupSumInto(keys, vals, &mono)...)
	sortGroupAggs(want)

	var sharded FastRadixScratch
	sharded.ScatterInto(keys, vals)
	if sharded.PartitionCount() != fastParts {
		t.Fatalf("PartitionCount=%d, want %d", sharded.PartitionCount(), fastParts)
	}
	var merged []GroupAgg
	for p := range sharded.PartitionCount() {
		var psc FastRadixPartScratch
		var out []GroupAgg
		out = sharded.AggregatePartitionInto(p, out, &psc)
		merged = append(merged, out...)
	}
	sortGroupAggs(merged)
	if !slices.Equal(merged, want) {
		t.Fatalf("partition-sharded merge mismatch: got %d groups, want %d", len(merged), len(want))
	}
}

func TestFastRadixZeroAllocsWarm(t *testing.T) {
	keys := make([]int64, 65_536)
	vals := make([]int64, 65_536)
	for i := range keys {
		keys[i] = int64(i % 32_768)
		vals[i] = int64(i & 127)
	}
	var sc FastRadixScratch
	FastRadixGroupSumInto(keys, vals, &sc)
	if a := testing.AllocsPerRun(50, func() {
		FastRadixGroupSumInto(keys, vals, &sc)
	}); a != 0 {
		t.Fatalf("FastRadixGroupSumInto warm allocs=%.2f, want 0", a)
	}
}

func BenchmarkFastRadixVsAll_2M_1MGroups(b *testing.B) {
	const rows = 2_000_000
	const distinct = 1_000_000
	rng := rand.New(rand.NewPCG(0xabc123, 0xdef456))
	keys := make([]int64, rows)
	vals := make([]int64, rows)
	for i := range rows {
		keys[i] = int64(rng.IntN(distinct))
		vals[i] = int64(i & 255)
	}

	b.Run("FastL1_AoS_SWAR", func(b *testing.B) {
		var sc FastRadixScratch
		FastRadixGroupSumInto(keys, vals, &sc)
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			FastRadixGroupSumInto(keys, vals, &sc)
		}
		b.ReportMetric(float64(rows)/(b.Elapsed().Seconds()/float64(b.N))/1e6, "Mrows/s")
	})

	b.Run("OneLevel_RadixWCB_SWAR", func(b *testing.B) {
		var sc RadixGroupScratch
		RadixGroupSumInto(keys, vals, &sc)
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			RadixGroupSumInto(keys, vals, &sc)
		}
		b.ReportMetric(float64(rows)/(b.Elapsed().Seconds()/float64(b.N))/1e6, "Mrows/s")
	})

	b.Run("NaiveUnpartitioned", func(b *testing.B) {
		var sc RadixGroupScratch
		sc.Groups = make([]GroupAgg, 0, distinct)
		sc.aggregatePartition(keys, vals)
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			sc.Groups = sc.Groups[:0]
			sc.aggregatePartition(keys, vals)
		}
		b.ReportMetric(float64(rows)/(b.Elapsed().Seconds()/float64(b.N))/1e6, "Mrows/s")
	})

	b.Run("GoMap", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			m := make(map[int64]GroupAgg, distinct)
			for i, k := range keys {
				v := vals[i]
				ga, ok := m[k]
				if !ok {
					m[k] = GroupAgg{Key: k, Count: 1, Sum: v, Min: v, Max: v}
				} else {
					ga.Count++
					ga.Sum += v
					if v < ga.Min {
						ga.Min = v
					}
					if v > ga.Max {
						ga.Max = v
					}
					m[k] = ga
				}
			}
			if len(m) == 0 {
				b.Fatal("empty")
			}
		}
		b.ReportMetric(float64(rows)/(b.Elapsed().Seconds()/float64(b.N))/1e6, "Mrows/s")
	})
}
