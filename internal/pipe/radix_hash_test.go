package pipe

import (
	"math"
	"math/rand/v2"
	"slices"
	"testing"
)

func TestRadixGroupSumOracle(t *testing.T) {
	cases := []struct {
		name string
		keys []int64
		vals []int64
	}{
		{"empty", nil, nil},
		{"single", []int64{42}, []int64{-7}},
		{"extremes", []int64{math.MinInt64, math.MaxInt64, 0, math.MinInt64, 0}, []int64{10, -5, 3, -2, 7}},
	}

	rng := rand.New(rand.NewPCG(0x6b2026, 0x0b16))
	// Small path (<= radixSmallGate).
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

	// High-cardinality radix path (50k rows, ~20k groups).
	lk := make([]int64, 50_000)
	lv := make([]int64, 50_000)
	for i := range lk {
		if i%10 == 0 {
			lk[i] = 999_999 // hot skew key
		} else {
			lk[i] = int64(rng.IntN(20_000)) - 10_000
		}
		lv[i] = int64(rng.IntN(200)) - 100
	}
	cases = append(cases, struct {
		name string
		keys []int64
		vals []int64
	}{"large_50k", lk, lv})

	var sc RadixGroupScratch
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

		got := RadixGroupSumInto(tc.keys, tc.vals, &sc)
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

func TestRadixHashJoinOracle(t *testing.T) {
	rng := rand.New(rand.NewPCG(0x1a2b3c, 0x998877))
	cases := []struct {
		name  string
		build []int64
		probe []int64
	}{
		{"empty", nil, []int64{1, 2}},
		{"disjoint", []int64{1, 2, 3}, []int64{4, 5, 6}},
		{"duplicates", []int64{5, 5, math.MinInt64, 7}, []int64{5, 5, 5, math.MinInt64, 9}},
	}
	bLarge := make([]int64, 15_000)
	pLarge := make([]int64, 15_000)
	for i := range bLarge {
		bLarge[i] = int64(rng.IntN(10_000)) - 5_000
	}
	for i := range pLarge {
		pLarge[i] = int64(rng.IntN(10_000)) - 5_000
	}
	cases = append(cases, struct {
		name  string
		build []int64
		probe []int64
	}{"large_15kx15k", bLarge, pLarge})

	var sc RadixJoinScratch
	for _, tc := range cases {
		idx := make(map[int64][]uint32)
		for i, k := range tc.build {
			idx[k] = append(idx[k], uint32(i))
		}
		var want []JoinPair
		for pi, k := range tc.probe {
			for _, bi := range idx[k] {
				want = append(want, JoinPair{BuildRow: bi, ProbeRow: uint32(pi)})
			}
		}

		got := HashJoinInto(tc.build, tc.probe, &sc)
		gotCount := HashJoinCountInto(tc.build, tc.probe, &sc)
		if int64(len(want)) != gotCount {
			t.Fatalf("%s: count=%d, want %d", tc.name, gotCount, len(want))
		}
		if len(got) != len(want) {
			t.Fatalf("%s: pairs=%d, want %d", tc.name, len(got), len(want))
		}
		cmp := func(a, b JoinPair) int {
			if a.BuildRow < b.BuildRow {
				return -1
			}
			if a.BuildRow > b.BuildRow {
				return 1
			}
			if a.ProbeRow < b.ProbeRow {
				return -1
			}
			if a.ProbeRow > b.ProbeRow {
				return 1
			}
			return 0
		}
		slices.SortFunc(got, cmp)
		slices.SortFunc(want, cmp)
		if !slices.Equal(got, want) {
			t.Fatalf("%s: pair mismatch", tc.name)
		}
	}
}

func TestRadixZeroAllocsWarm(t *testing.T) {
	keys := make([]int64, 16_384)
	vals := make([]int64, 16_384)
	probe := make([]int64, 16_384)
	for i := range keys {
		keys[i] = int64(i % 4096)
		vals[i] = int64(i)
		probe[i] = int64((i * 3) % 4096)
	}

	var gsc RadixGroupScratch
	RadixGroupSumInto(keys, vals, &gsc)
	if a := testing.AllocsPerRun(50, func() {
		RadixGroupSumInto(keys, vals, &gsc)
	}); a != 0 {
		t.Fatalf("RadixGroupSumInto warm allocs=%.2f, want 0", a)
	}

	var jsc RadixJoinScratch
	HashJoinCountInto(keys, probe, &jsc)
	if a := testing.AllocsPerRun(50, func() {
		HashJoinCountInto(keys, probe, &jsc)
	}); a != 0 {
		t.Fatalf("HashJoinCountInto warm allocs=%.2f, want 0", a)
	}

	HashJoinInto(keys[:4096], probe[:4096], &jsc)
	if a := testing.AllocsPerRun(50, func() {
		HashJoinInto(keys[:4096], probe[:4096], &jsc)
	}); a != 0 {
		t.Fatalf("HashJoinInto warm allocs=%.2f, want 0", a)
	}
}

func BenchmarkRadixGroupSum_2M_1MGroups(b *testing.B) {
	const rows = 2_000_000
	const distinct = 1_000_000
	rng := rand.New(rand.NewPCG(0xabc123, 0xdef456))
	keys := make([]int64, rows)
	vals := make([]int64, rows)
	for i := range rows {
		keys[i] = int64(rng.IntN(distinct))
		vals[i] = int64(i & 255)
	}

	b.Run("RadixWCB_SWAR", func(b *testing.B) {
		var sc RadixGroupScratch
		RadixGroupSumInto(keys, vals, &sc)
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			RadixGroupSumInto(keys, vals, &sc)
		}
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
	})
}

func BenchmarkRadixHashJoin_1Mx1M(b *testing.B) {
	const n = 1_000_000
	rng := rand.New(rand.NewPCG(0x111222, 0x333444))
	build := make([]int64, n)
	probe := make([]int64, n)
	for i := range n {
		build[i] = int64(rng.IntN(n))
		probe[i] = int64(rng.IntN(n))
	}

	b.Run("RadixWCB_SWAR", func(b *testing.B) {
		var sc RadixJoinScratch
		HashJoinCountInto(build, probe, &sc)
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			if HashJoinCountInto(build, probe, &sc) == 0 {
				b.Fatal("expected matches")
			}
		}
	})

	b.Run("NaiveGoMap", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			m := make(map[int64]uint32, n)
			for i, k := range build {
				m[k] = uint32(i)
			}
			var hits int64
			for _, k := range probe {
				if _, ok := m[k]; ok {
					hits++
				}
			}
			if hits == 0 {
				b.Fatal("expected matches")
			}
		}
	})
}
