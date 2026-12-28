package query

import (
	"math/rand"
	"reflect"
	"slices"
	"sync"
	"testing"
	"unsafe"

	"github.com/thesyncim/vibedb/internal/alloctest"
)

func TestHyperExecStructsPointerFree(t *testing.T) {
	if got := unsafe.Sizeof(HyperAggGroup{}); got != 40 {
		t.Fatalf("sizeof(HyperAggGroup) = %d, want 40", got)
	}
	if got := unsafe.Sizeof(hyperJoinEntry{}); got != 16 {
		t.Fatalf("sizeof(hyperJoinEntry) = %d, want 16", got)
	}
	elemTypes := []struct {
		name string
		typ  reflect.Type
	}{
		{"HyperAggGroup", reflect.TypeOf(HyperAggGroup{})},
		{"hyperJoinTable.ctrls", reflect.TypeOf(uint64(0))},
		{"hyperJoinTable.slots", reflect.TypeOf(uint32(0))},
		{"hyperJoinEntry", reflect.TypeOf(hyperJoinEntry{})},
		{"hyperJoinSpan", reflect.TypeOf(hyperJoinSpan{})},
		{"hyperAggSpan", reflect.TypeOf(hyperAggSpan{})},
		{"hyperRadixBuf.keys", reflect.TypeOf(int64(0))},
		{"hyperRadixBuf.auxU32", reflect.TypeOf(uint32(0))},
		{"hyperRadixBuf.auxI64", reflect.TypeOf(int64(0))},
	}
	for _, tc := range elemTypes {
		if typeHasPointer(tc.typ) {
			t.Fatalf("%s (%s) contains a Go pointer", tc.name, tc.typ)
		}
	}
}

func naiveMapJoinPairs(leftKeys, rightKeys []int64) []uint64 {
	m := make(map[int64][]uint32, len(leftKeys))
	for i, k := range leftKeys {
		m[k] = append(m[k], uint32(i))
	}
	var out []uint64
	for r, k := range rightKeys {
		for _, l := range m[k] {
			out = append(out, (uint64(l)<<32)|uint64(uint32(r)))
		}
	}
	slices.Sort(out)
	return out
}

func hyperJoinPairsSorted(res HyperJoinResult) []uint64 {
	out := make([]uint64, len(res.Left))
	for i := range res.Left {
		out[i] = (uint64(res.Left[i]) << 32) | uint64(res.Right[i])
	}
	slices.Sort(out)
	return out
}

func naiveMapAgg(keys, vals []int64) map[int64]HyperAggGroup {
	m := make(map[int64]HyperAggGroup, len(keys))
	for i, k := range keys {
		v := vals[i]
		g, ok := m[k]
		if !ok {
			m[k] = HyperAggGroup{Key: k, Sum: v, Min: v, Max: v, Count: 1}
			continue
		}
		g.Count++
		g.Sum += v
		if v < g.Min {
			g.Min = v
		}
		if v > g.Max {
			g.Max = v
		}
		m[k] = g
	}
	return m
}

func makeZipfSlice(rng *rand.Rand, n, domain int) []int64 {
	out := make([]int64, n)
	if domain <= 0 {
		return out
	}
	z := rand.NewZipf(rng, 1.35, 1.0, uint64(domain-1))
	for i := range n {
		out[i] = int64(z.Uint64())
	}
	return out
}

func TestHyperExecJoinParityExhaustive(t *testing.T) {
	rng := rand.New(rand.NewSource(42))

	cases := []struct {
		name  string
		left  []int64
		right []int64
		cfg   HyperConfig
	}{
		{
			name:  "empty_both",
			left:  nil,
			right: nil,
		},
		{
			name:  "empty_left",
			left:  nil,
			right: []int64{1, 2, 3},
		},
		{
			name:  "empty_right",
			left:  []int64{1, 2, 3},
			right: nil,
		},
		{
			name:  "single_match",
			left:  []int64{-99},
			right: []int64{-99},
		},
		{
			name:  "single_no_match",
			left:  []int64{1},
			right: []int64{2},
		},
		{
			name:  "no_matches",
			left:  []int64{0, 2, 4, 6, 8, 10, 12, 14},
			right: []int64{1, 3, 5, 7, 9, 11, 13, 15},
		},
		{
			name:  "all_matches_same_key",
			left:  []int64{7, 7, 7, 7, 7, 7, 7, 7},
			right: []int64{7, 7, 7, 7},
		},
		{
			name: "heavy_duplicates_direct",
			left: func() []int64 {
				s := make([]int64, 512)
				for i := range s {
					s[i] = int64(i % 16)
				}
				return s
			}(),
			right: func() []int64 {
				s := make([]int64, 512)
				for i := range s {
					s[i] = int64((i * 3) % 24)
				}
				return s
			}(),
			cfg: HyperConfig{RadixThreshold: 10_000, Workers: 1},
		},
		{
			name: "heavy_duplicates_forced_radix_parallel",
			left: func() []int64 {
				s := make([]int64, 2000)
				for i := range s {
					s[i] = int64(i % 64)
				}
				return s
			}(),
			right: func() []int64 {
				s := make([]int64, 2000)
				for i := range s {
					s[i] = int64((i * 7) % 80)
				}
				return s
			}(),
			cfg: HyperConfig{RadixThreshold: 128, RadixBits: 4, Workers: 4},
		},
		{
			name: "zipf_skew_radix_parallel",
			left: func() []int64 {
				s := make([]int64, 2_000)
				for i := range s {
					s[i] = int64(i)
				}
				return s
			}(),
			right: makeZipfSlice(rng, 20_000, 2_000),
			cfg:   HyperConfig{RadixThreshold: 1_024, RadixBits: 6, Workers: 4},
		},
		{
			name: "100k_unique_auto_radix",
			left: func() []int64 {
				s := make([]int64, 100_000)
				for i := range s {
					s[i] = int64(i * 2)
				}
				return s
			}(),
			right: func() []int64 {
				s := make([]int64, 100_000)
				for i := range s {
					s[i] = int64(i)
				}
				return s
			}(),
			cfg: HyperConfig{Workers: 4},
		},
	}

	var arena HyperJoinArena
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			want := naiveMapJoinPairs(tc.left, tc.right)
			res, err := HyperExecJoin(&arena, tc.left, nil, tc.right, nil, tc.cfg)
			if err != nil {
				t.Fatal(err)
			}
			got := hyperJoinPairsSorted(res)
			if !slices.Equal(got, want) {
				t.Fatalf("parity mismatch: got %d pairs, want %d pairs", len(got), len(want))
			}
			// Verify deterministic output order across repeated runs.
			if len(res.Left) > 0 {
				firstL := slices.Clone(res.Left)
				firstR := slices.Clone(res.Right)
				res2, err := HyperExecJoin(&arena, tc.left, nil, tc.right, nil, tc.cfg)
				if err != nil {
					t.Fatal(err)
				}
				if !slices.Equal(res2.Left, firstL) || !slices.Equal(res2.Right, firstR) {
					t.Fatal("non-deterministic join output order across runs")
				}
			}
		})
	}
}

func TestHyperExecJoinExplicitRowIDs(t *testing.T) {
	leftKeys := []int64{10, 20, 10, 30}
	leftIDs := []uint32{101, 202, 303, 404}
	rightKeys := []int64{20, 10, 99}
	rightIDs := []uint32{500, 600, 700}

	var arena HyperJoinArena
	res, err := HyperExecJoin(&arena, leftKeys, leftIDs, rightKeys, rightIDs, HyperConfig{RadixThreshold: 1, RadixBits: 2, Workers: 2})
	if err != nil {
		t.Fatal(err)
	}
	got := hyperJoinPairsSorted(res)
	want := []uint64{
		(uint64(101) << 32) | 600,
		(uint64(202) << 32) | 500,
		(uint64(303) << 32) | 600,
	}
	slices.Sort(want)
	if !slices.Equal(got, want) {
		t.Fatalf("got %v, want %v", got, want)
	}
}

func TestHyperExecAggParityExhaustive(t *testing.T) {
	rng := rand.New(rand.NewSource(99))

	cases := []struct {
		name string
		keys []int64
		vals []int64
		cfg  HyperConfig
	}{
		{name: "empty"},
		{name: "single", keys: []int64{42}, vals: []int64{-7}},
		{
			name: "all_same_key_neg_pos",
			keys: []int64{5, 5, 5, 5, 5},
			vals: []int64{-100, 50, -3, 200, 0},
		},
		{
			name: "no_duplicates_direct",
			keys: func() []int64 {
				s := make([]int64, 1024)
				for i := range s {
					s[i] = int64(i - 512)
				}
				return s
			}(),
			vals: func() []int64 {
				s := make([]int64, 1024)
				for i := range s {
					s[i] = int64(i*3 - 1000)
				}
				return s
			}(),
			cfg: HyperConfig{RadixThreshold: 10_000, Workers: 1},
		},
		{
			name: "zipf_skew_radix_parallel",
			keys: makeZipfSlice(rng, 100_000, 20_000),
			vals: func() []int64 {
				s := make([]int64, 100_000)
				for i := range s {
					s[i] = int64((i%1999)-999) * 3
				}
				return s
			}(),
			cfg: HyperConfig{Workers: 4},
		},
		{
			name: "100k_distinct_groups",
			keys: func() []int64 {
				s := make([]int64, 200_000)
				for i := range s {
					s[i] = int64(i % 100_000)
				}
				return s
			}(),
			vals: func() []int64 {
				s := make([]int64, 200_000)
				for i := range s {
					s[i] = int64((i*17)%1000) - 500
				}
				return s
			}(),
			cfg: HyperConfig{Workers: 4},
		},
	}

	var arena HyperAggArena
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			want := naiveMapAgg(tc.keys, tc.vals)
			got, err := HyperExecAgg(&arena, tc.keys, tc.vals, tc.cfg)
			if err != nil {
				t.Fatal(err)
			}
			if len(got) != len(want) {
				t.Fatalf("group count mismatch: got %d, want %d", len(got), len(want))
			}
			for _, g := range got {
				w, ok := want[g.Key]
				if !ok {
					t.Fatalf("unexpected group key %d", g.Key)
				}
				if g != w {
					t.Fatalf("key %d mismatch: got %+v, want %+v", g.Key, g, w)
				}
			}
		})
	}
}

func TestHyperExecAgg500kGroups(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping 500k groups test in -short mode")
	}
	const distinct = 500_000
	const rows = 500_000 * 2
	keys := make([]int64, rows)
	vals := make([]int64, rows)
	for i := range rows {
		keys[i] = int64(i % distinct)
		vals[i] = int64(i%97) - 48
	}

	var arena HyperAggArena
	groups, err := HyperExecAgg(&arena, keys, vals, HyperConfig{Workers: 4})
	if err != nil {
		t.Fatal(err)
	}
	if len(groups) != distinct {
		t.Fatalf("got %d groups, want %d", len(groups), distinct)
	}
	if arena.LastRadixBits < 7 {
		t.Fatalf("expected auto radix >= 7 bits for %d rows, got %d", rows, arena.LastRadixBits)
	}
	// Spot-check exact closed-form aggregates across all 500k groups.
	for _, g := range groups {
		k := g.Key
		v0 := (k % 97) - 48
		v1 := ((k + distinct) % 97) - 48
		wantMin, wantMax := v0, v1
		if v1 < v0 {
			wantMin, wantMax = v1, v0
		}
		if g.Count != 2 || g.Sum != v0+v1 || g.Min != wantMin || g.Max != wantMax {
			t.Fatalf("group %d bad agg: got %+v, want count=2 sum=%d min=%d max=%d",
				k, g, v0+v1, wantMin, wantMax)
		}
	}
}

func TestHyperExecConcurrentArenasRace(t *testing.T) {
	const n = 50_000
	left := make([]int64, n)
	right := make([]int64, n)
	vals := make([]int64, n)
	for i := range n {
		left[i] = int64(i % 10_000)
		right[i] = int64((i * 3) % 10_000)
		vals[i] = int64(i%201) - 100
	}

	var wg sync.WaitGroup
	for w := range 4 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			var ja HyperJoinArena
			var aa HyperAggArena
			for range 3 {
				res, err := HyperExecJoin(&ja, left, nil, right, nil, HyperConfig{Workers: 2, RadixBits: 4, RadixThreshold: 1024})
				if err != nil {
					t.Errorf("worker %d join err: %v", id, err)
					return
				}
				if len(res.Left) != n*5 {
					t.Errorf("worker %d join len=%d, want %d", id, len(res.Left), n*5)
					return
				}
				grps, err := HyperExecAgg(&aa, left, vals, HyperConfig{Workers: 2, RadixBits: 4, RadixThreshold: 1024})
				if err != nil {
					t.Errorf("worker %d agg err: %v", id, err)
					return
				}
				if len(grps) != 10_000 {
					t.Errorf("worker %d agg groups=%d, want 10000", id, len(grps))
					return
				}
			}
		}(w)
	}
	wg.Wait()
}

func TestHyperExecWarmZeroAllocs(t *testing.T) {
	const directN = 8_192
	const radixN = 65_536

	makeData := func(n, dom int) ([]int64, []int64, []int64) {
		l := make([]int64, n)
		r := make([]int64, n)
		v := make([]int64, n)
		for i := range n {
			l[i] = int64(i % dom)
			r[i] = int64((i*3 + 1) % (dom * 2))
			v[i] = int64(i%100) - 50
		}
		return l, r, v
	}

	dl, dr, dv := makeData(directN, directN)
	rl, rr, rv := makeData(radixN, radixN)

	var dja, rja HyperJoinArena
	var daa, raa HyperAggArena

	cfg1 := HyperConfig{Workers: 1}

	checks := []struct {
		name string
		fn   func()
	}{
		{"DirectJoin_8k", func() {
			if _, err := HyperExecJoin(&dja, dl, nil, dr, nil, cfg1); err != nil {
				panic(err)
			}
		}},
		{"RadixJoin_64k_1w", func() {
			if _, err := HyperExecJoin(&rja, rl, nil, rr, nil, cfg1); err != nil {
				panic(err)
			}
		}},
		{"DirectAgg_8k", func() {
			if _, err := HyperExecAgg(&daa, dl, dv, cfg1); err != nil {
				panic(err)
			}
		}},
		{"RadixAgg_64k_1w", func() {
			if _, err := HyperExecAgg(&raa, rl, rv, cfg1); err != nil {
				panic(err)
			}
		}},
	}

	for _, tc := range checks {
		tc.fn() // warm
		allocs := alloctest.PerRun(20, tc.fn)
		if allocs != 0 {
			t.Fatalf("%s allocated %.2f times/run warm, want 0.00", tc.name, allocs)
		}
	}
}

func BenchmarkHyperExecJoin(b *testing.B) {
	for _, spec := range []struct {
		name   string
		n      int
		zipf   bool
		domain int
	}{
		{"100k_Uniform", 100_000, false, 100_000},
		{"1M_Uniform", 1_000_000, false, 1_000_000},
		{"1M_Zipf", 1_000_000, true, 50_000},
	} {
		rng := rand.New(rand.NewSource(7))
		var left, right []int64
		if spec.zipf {
			// Classic star-schema Zipf probe: unique dimension table on left,
			// 1M Zipf-skewed fact probes on right.
			left = make([]int64, spec.domain)
			for i := range spec.domain {
				left[i] = int64(i)
			}
			right = makeZipfSlice(rng, spec.n, spec.domain)
		} else {
			left = make([]int64, spec.n)
			right = make([]int64, spec.n)
			for i := range spec.n {
				left[i] = int64(i * 2)
				right[i] = int64(i)
			}
		}

		b.Run(spec.name+"/NaiveGoMap", func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				m := make(map[int64]uint32, len(left))
				for i, k := range left {
					m[k] = uint32(i)
				}
				var matches int
				for _, k := range right {
					if _, ok := m[k]; ok {
						matches++
					}
				}
				if matches == 0 {
					b.Fatal("unexpected 0 matches")
				}
			}
			b.ReportMetric(float64(spec.n*b.N)/b.Elapsed().Seconds(), "rows/s")
		})

		b.Run(spec.name+"/HyperExec_1w", func(b *testing.B) {
			var arena HyperJoinArena
			cfg := HyperConfig{Workers: 1}
			if _, err := HyperExecJoin(&arena, left, nil, right, nil, cfg); err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				res, err := HyperExecJoin(&arena, left, nil, right, nil, cfg)
				if err != nil {
					b.Fatal(err)
				}
				if len(res.Left) == 0 {
					b.Fatal("unexpected 0 matches")
				}
			}
			b.ReportMetric(float64(spec.n*b.N)/b.Elapsed().Seconds(), "rows/s")
		})

		b.Run(spec.name+"/HyperExec_Par", func(b *testing.B) {
			var arena HyperJoinArena
			cfg := HyperConfig{Workers: 0}
			if _, err := HyperExecJoin(&arena, left, nil, right, nil, cfg); err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				res, err := HyperExecJoin(&arena, left, nil, right, nil, cfg)
				if err != nil {
					b.Fatal(err)
				}
				if len(res.Left) == 0 {
					b.Fatal("unexpected 0 matches")
				}
			}
			b.ReportMetric(float64(spec.n*b.N)/b.Elapsed().Seconds(), "rows/s")
		})
	}
}

func BenchmarkHyperExecAgg(b *testing.B) {
	for _, spec := range []struct {
		name   string
		n      int
		groups int
		zipf   bool
	}{
		{"100k_Rows_50k_Groups", 100_000, 50_000, false},
		{"500k_Rows_500k_Groups", 500_000, 500_000, false},
		{"1M_Rows_500k_Groups", 1_000_000, 500_000, false},
		{"1M_Rows_Zipf_50k", 1_000_000, 50_000, true},
	} {
		rng := rand.New(rand.NewSource(11))
		var keys []int64
		if spec.zipf {
			keys = makeZipfSlice(rng, spec.n, spec.groups)
		} else {
			keys = make([]int64, spec.n)
			for i := range spec.n {
				keys[i] = int64(i % spec.groups)
			}
		}
		vals := make([]int64, spec.n)
		for i := range spec.n {
			vals[i] = int64(i%1000) - 500
		}

		b.Run(spec.name+"/NaiveGoMap", func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				m := naiveMapAgg(keys, vals)
				if len(m) == 0 {
					b.Fatal("unexpected 0 groups")
				}
			}
			b.ReportMetric(float64(spec.n*b.N)/b.Elapsed().Seconds(), "rows/s")
		})

		b.Run(spec.name+"/HyperExec_1w", func(b *testing.B) {
			var arena HyperAggArena
			cfg := HyperConfig{Workers: 1}
			if _, err := HyperExecAgg(&arena, keys, vals, cfg); err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				g, err := HyperExecAgg(&arena, keys, vals, cfg)
				if err != nil {
					b.Fatal(err)
				}
				if len(g) == 0 {
					b.Fatal("unexpected 0 groups")
				}
			}
			b.ReportMetric(float64(spec.n*b.N)/b.Elapsed().Seconds(), "rows/s")
		})

		b.Run(spec.name+"/HyperExec_Par", func(b *testing.B) {
			var arena HyperAggArena
			cfg := HyperConfig{Workers: 0}
			if _, err := HyperExecAgg(&arena, keys, vals, cfg); err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				g, err := HyperExecAgg(&arena, keys, vals, cfg)
				if err != nil {
					b.Fatal(err)
				}
				if len(g) == 0 {
					b.Fatal("unexpected 0 groups")
				}
			}
			b.ReportMetric(float64(spec.n*b.N)/b.Elapsed().Seconds(), "rows/s")
		})
	}
}
