package query

import (
	"errors"
	"fmt"
	"math"
	"math/rand"
	"runtime/debug"
	"slices"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/internal/alloctest"
)

// naivePairwiseHashJoin computes the exact multi-way equi-join tuple multiset
// using standard pairwise binary hash joins in BFS order without any semi-join
// pre-reduction. Used as the correctness oracle and benchmark baseline.
func naivePairwiseHashJoin(plan *YannakakisPlan) [][]int {
	if plan.NodeCount == 0 {
		return nil
	}
	parentOf := make([]int, plan.NodeCount)
	for i := range parentOf {
		parentOf[i] = -1
	}
	children := make([][]int, plan.NodeCount)
	for ei := range plan.Edges {
		e := &plan.Edges[ei]
		parentOf[e.Child] = ei
		children[e.Parent] = append(children[e.Parent], ei)
	}
	// BFS edge order from Root.
	order := make([]int, 0, len(plan.Edges))
	queue := []int{plan.Root}
	for head := 0; head < len(queue); head++ {
		u := queue[head]
		for _, ei := range children[u] {
			order = append(order, ei)
			queue = append(queue, plan.Edges[ei].Child)
		}
	}

	isActive := func(node, row int) bool {
		if plan.Active == nil || plan.Active[node] == nil {
			return true
		}
		return (plan.Active[node][row>>6] & (uint64(1) << (row & 63))) != 0
	}
	isNull := func(nulls []uint64, row int) bool {
		if len(nulls) == 0 {
			return false
		}
		return (nulls[row>>6] & (uint64(1) << (row & 63))) != 0
	}

	var cur [][]int
	for r := 0; r < plan.RowCounts[plan.Root]; r++ {
		if !isActive(plan.Root, r) {
			continue
		}
		tuple := make([]int, plan.NodeCount)
		tuple[plan.Root] = r
		cur = append(cur, tuple)
	}
	for _, ei := range order {
		if len(cur) == 0 {
			return nil
		}
		e := &plan.Edges[ei]
		ht := make(map[int64][]int, plan.RowCounts[e.Child])
		for r := 0; r < plan.RowCounts[e.Child]; r++ {
			if !isActive(e.Child, r) || isNull(e.ChildNulls, r) {
				continue
			}
			k := e.ChildKeys[r]
			ht[k] = append(ht[k], r)
		}
		var next [][]int
		for _, tup := range cur {
			pr := tup[e.Parent]
			if isNull(e.ParentNulls, pr) {
				continue
			}
			matches := ht[e.ParentKeys[pr]]
			for _, cr := range matches {
				nt := make([]int, plan.NodeCount)
				copy(nt, tup)
				nt[e.Child] = cr
				next = append(next, nt)
			}
		}
		cur = next
	}
	return cur
}

// naivePairwiseHashJoinCount counts surviving tuples using the exact same
// pairwise binary hash join materialization (used for fair benchmarks).
func naivePairwiseHashJoinCount(plan *YannakakisPlan) int {
	return len(naivePairwiseHashJoin(plan))
}

func canonicalTuples(tuples [][]int) []string {
	out := make([]string, len(tuples))
	var b strings.Builder
	for i, tup := range tuples {
		b.Reset()
		for j, v := range tup {
			if j > 0 {
				b.WriteByte(',')
			}
			fmt.Fprintf(&b, "%d", v)
		}
		out[i] = b.String()
	}
	slices.Sort(out)
	return out
}

func yannakakisCollectTuples(t *testing.T, s *YannakakisScratch, plan *YannakakisPlan) ([][]int, YannakakisStats) {
	t.Helper()
	stats, err := s.Reduce(plan)
	if err != nil {
		t.Fatalf("Reduce failed: %v", err)
	}
	dangling, err := s.VerifyZeroDangling(plan)
	if err != nil {
		t.Fatalf("VerifyZeroDangling failed: %v", err)
	}
	if dangling != 0 {
		t.Fatalf("expected 0 dangling tuples after dual-pass Reduce, got %d (stats=%+v)", dangling, stats)
	}
	var got [][]int
	count, err := s.Enumerate(plan, func(rows []int) bool {
		cp := make([]int, len(rows))
		copy(cp, rows)
		got = append(got, cp)
		return true
	})
	if err != nil {
		t.Fatalf("Enumerate failed: %v", err)
	}
	if count != len(got) {
		t.Fatalf("Enumerate count=%d != collected=%d", count, len(got))
	}
	return got, stats
}

func assertParityWithNaive(t *testing.T, name string, s *YannakakisScratch, plan *YannakakisPlan) YannakakisStats {
	t.Helper()
	want := canonicalTuples(naivePairwiseHashJoin(plan))
	gotRaw, stats := yannakakisCollectTuples(t, s, plan)
	got := canonicalTuples(gotRaw)
	if !slices.Equal(got, want) {
		t.Fatalf("%s: tuple multiset mismatch: got %d tuples, want %d tuples\n  got=%v\n  want=%v",
			name, len(got), len(want), got[:min(len(got), 10)], want[:min(len(want), 10)])
	}
	if stats.Empty && len(want) != 0 {
		t.Fatalf("%s: stats.Empty=true but expected %d tuples", name, len(want))
	}
	if !stats.Empty && len(want) == 0 {
		t.Fatalf("%s: stats.Empty=false but expected 0 tuples", name)
	}
	return stats
}

func makeNullBitset(n int, rows ...int) []uint64 {
	bs := make([]uint64, (n+63)>>6)
	for _, r := range rows {
		bs[r>>6] |= uint64(1) << (r & 63)
	}
	return bs
}

func TestYannakakisStar3Way4Way5WayParity(t *testing.T) {
	var s YannakakisScratch

	// 3-way star: fact(0) -> dim1(1), dim2(2)
	p3 := &YannakakisPlan{
		Root:      0,
		NodeCount: 3,
		RowCounts: []int{6, 3, 3},
		Edges: []YannakakisJoinEdge{
			{Parent: 0, Child: 1, ParentKeys: []int64{1, 2, 3, 1, 99, 2}, ChildKeys: []int64{1, 2, 88}},
			{Parent: 0, Child: 2, ParentKeys: []int64{10, 20, 10, 77, 10, 10}, ChildKeys: []int64{10, 10, 55}},
		},
	}
	st3 := assertParityWithNaive(t, "star3", &s, p3)
	if st3.DenseEdges == 0 {
		t.Fatalf("expected dense bitset mode on compact keys, stats=%+v", st3)
	}

	// 4-way snowflake: fact(0) -> d1(1), d2(2); d1(1) -> d1a(3)
	p4 := &YannakakisPlan{
		Root:      0,
		NodeCount: 4,
		RowCounts: []int{8, 5, 4, 3},
		Edges: []YannakakisJoinEdge{
			{Parent: 0, Child: 1, ParentKeys: []int64{1, 2, 3, 4, 1, 2, 5, 1}, ChildKeys: []int64{1, 2, 3, 9, 1}},
			{Parent: 0, Child: 2, ParentKeys: []int64{10, 10, 20, 30, 10, 40, 10, 20}, ChildKeys: []int64{10, 20, 99, 10}},
			{Parent: 1, Child: 3, ParentKeys: []int64{100, 200, 300, 400, 100}, ChildKeys: []int64{100, 500, 100}},
		},
	}
	assertParityWithNaive(t, "snowflake4", &s, p4)

	// 5-way snowflake: root(0) -> d1(1), d2(2), d3(3); d1(1) -> d1a(4)
	p5 := &YannakakisPlan{
		Root:      0,
		NodeCount: 5,
		RowCounts: []int{10, 6, 4, 5, 3},
		Edges: []YannakakisJoinEdge{
			{Parent: 0, Child: 1, ParentKeys: []int64{0, 1, 2, 3, 4, 0, 1, 2, 3, 0}, ChildKeys: []int64{0, 1, 2, 99, 0, 5}},
			{Parent: 0, Child: 2, ParentKeys: []int64{5, 5, 6, 7, 5, 5, 8, 5, 5, 5}, ChildKeys: []int64{5, 6, 5, 99}},
			{Parent: 0, Child: 3, ParentKeys: []int64{10, 11, 10, 12, 13, 10, 14, 10, 10, 15}, ChildKeys: []int64{10, 10, 11, 88, 99}},
			{Parent: 1, Child: 4, ParentKeys: []int64{20, 21, 22, 23, 20, 24}, ChildKeys: []int64{20, 21, 20}},
		},
	}
	assertParityWithNaive(t, "snowflake5", &s, p5)

	// 5-way chain: r0 -> r1 -> r2 -> r3 -> r4 (exercises multi-hop top-down propagation!)
	pChain := &YannakakisPlan{
		Root:      0,
		NodeCount: 5,
		RowCounts: []int{5, 5, 5, 5, 5},
		Edges: []YannakakisJoinEdge{
			{Parent: 0, Child: 1, ParentKeys: []int64{1, 2, 3, 4, 5}, ChildKeys: []int64{1, 2, 3, 4, 9}},
			{Parent: 1, Child: 2, ParentKeys: []int64{10, 20, 30, 40, 50}, ChildKeys: []int64{10, 20, 30, 99, 99}},
			{Parent: 2, Child: 3, ParentKeys: []int64{100, 200, 300, 400, 500}, ChildKeys: []int64{100, 200, 999, 999, 999}},
			{Parent: 3, Child: 4, ParentKeys: []int64{7, 8, 9, 10, 11}, ChildKeys: []int64{7, 7, 99, 99, 99}},
		},
	}
	stChain := assertParityWithNaive(t, "chain5", &s, pChain)
	if s.ActiveCount(0) != 1 || s.ActiveCount(4) != 2 {
		t.Fatalf("expected chain5 reduced counts root=1 leaf=2, got root=%d leaf=%d (stats=%+v)",
			s.ActiveCount(0), s.ActiveCount(4), stChain)
	}
}

func TestYannakakisNullsEmptyExtremesAndHashMode(t *testing.T) {
	var s YannakakisScratch

	// NULL keys must never match NULL keys.
	pNull := &YannakakisPlan{
		Root:      0,
		NodeCount: 3,
		RowCounts: []int{4, 3, 3},
		Edges: []YannakakisJoinEdge{
			{
				Parent:      0,
				Child:       1,
				ParentKeys:  []int64{0, 1, 2, 0},
				ParentNulls: makeNullBitset(4, 0, 3),
				ChildKeys:   []int64{0, 1, 2},
				ChildNulls:  makeNullBitset(3, 0),
			},
			{
				Parent:      0,
				Child:       2,
				ParentKeys:  []int64{10, 10, 20, 10},
				ChildKeys:   []int64{10, 20, 20},
				ChildNulls:  makeNullBitset(3, 1),
				ParentNulls: makeNullBitset(4, 2),
			},
		},
	}
	assertParityWithNaive(t, "nulls", &s, pNull)

	// Extreme signed int64 keys including MinInt64, MaxInt64, 0, negative keys (forces hash mode).
	pExt := &YannakakisPlan{
		Root:      0,
		NodeCount: 3,
		RowCounts: []int{5, 4, 4},
		Edges: []YannakakisJoinEdge{
			{
				Parent:     0,
				Child:      1,
				ParentKeys: []int64{math.MinInt64, 0, math.MaxInt64, -42, 1 << 50},
				ChildKeys:  []int64{math.MinInt64, math.MaxInt64, 0, 7},
			},
			{
				Parent:     0,
				Child:      2,
				ParentKeys: []int64{math.MaxInt64, -1, math.MinInt64, 1 << 40, -1 << 50},
				ChildKeys:  []int64{math.MaxInt64, math.MinInt64, math.MaxInt64, 999},
			},
		},
	}
	stExt := assertParityWithNaive(t, "extremes-hash", &s, pExt)
	if stExt.HashEdges == 0 {
		t.Fatalf("expected hash mode for extreme sparse int64 keys, stats=%+v", stExt)
	}

	// Empty relation short-circuits cleanly.
	pEmpty := &YannakakisPlan{
		Root:      0,
		NodeCount: 3,
		RowCounts: []int{10, 0, 5},
		Edges: []YannakakisJoinEdge{
			{Parent: 0, Child: 1, ParentKeys: make([]int64, 10), ChildKeys: nil},
			{Parent: 0, Child: 2, ParentKeys: make([]int64, 10), ChildKeys: make([]int64, 5)},
		},
	}
	stEmpty := assertParityWithNaive(t, "empty-leaf", &s, pEmpty)
	if !stEmpty.Empty {
		t.Fatalf("expected Empty=true, got %+v", stEmpty)
	}

	// Disjoint keys.
	pDisjoint := &YannakakisPlan{
		Root:      0,
		NodeCount: 3,
		RowCounts: []int{4, 4, 4},
		Edges: []YannakakisJoinEdge{
			{Parent: 0, Child: 1, ParentKeys: []int64{1, 2, 3, 4}, ChildKeys: []int64{5, 6, 7, 8}},
			{Parent: 0, Child: 2, ParentKeys: []int64{1, 2, 3, 4}, ChildKeys: []int64{1, 2, 3, 4}},
		},
	}
	assertParityWithNaive(t, "disjoint", &s, pDisjoint)

	// Base Active filter bitsets + non-multiple-of-64 lengths (65, 63, 129).
	act0 := make([]uint64, 2)
	act0[0] = 0b10101010101
	act0[1] = 1 // row 64
	act1 := make([]uint64, 1)
	act1[0] = ^uint64(0)
	act2 := make([]uint64, 3)
	act2[0] = 0b1111
	act2[2] = 1 // row 128
	pFilter := &YannakakisPlan{
		Root:      0,
		NodeCount: 3,
		RowCounts: []int{65, 63, 129},
		Active:    [][]uint64{act0, act1, act2},
		Edges: []YannakakisJoinEdge{
			{Parent: 0, Child: 1, ParentKeys: seqMod(65, 17), ChildKeys: seqMod(63, 13)},
			{Parent: 0, Child: 2, ParentKeys: seqMod(65, 11), ChildKeys: seqMod(129, 7)},
		},
	}
	assertParityWithNaive(t, "base-filters-odd-len", &s, pFilter)
}

func TestYannakakisSingleNodeAndInvalidTrees(t *testing.T) {
	var s YannakakisScratch

	// Single node plan.
	single := &YannakakisPlan{
		Root:      0,
		NodeCount: 1,
		RowCounts: []int{70},
		Active:    [][]uint64{{0b1011, 0b11}},
	}
	assertParityWithNaive(t, "single-node", &s, single)

	// Cycle / wrong edge count / bad root / key len mismatch.
	cases := []struct {
		name string
		plan *YannakakisPlan
		want error
	}{
		{"nil-plan", nil, ErrYannakakisInvalidTree},
		{"bad-root", &YannakakisPlan{Root: 2, NodeCount: 2, RowCounts: []int{1, 1}, Edges: []YannakakisJoinEdge{{Parent: 0, Child: 1, ParentKeys: []int64{1}, ChildKeys: []int64{1}}}}, ErrYannakakisInvalidTree},
		{"edge-into-root", &YannakakisPlan{Root: 0, NodeCount: 2, RowCounts: []int{1, 1}, Edges: []YannakakisJoinEdge{{Parent: 1, Child: 0, ParentKeys: []int64{1}, ChildKeys: []int64{1}}}}, ErrYannakakisInvalidTree},
		{"disconnected", &YannakakisPlan{Root: 0, NodeCount: 3, RowCounts: []int{1, 1, 1}, Edges: []YannakakisJoinEdge{
			{Parent: 1, Child: 2, ParentKeys: []int64{1}, ChildKeys: []int64{1}},
			{Parent: 2, Child: 1, ParentKeys: []int64{1}, ChildKeys: []int64{1}},
		}}, ErrYannakakisInvalidTree},
		{"two-parents", &YannakakisPlan{Root: 0, NodeCount: 3, RowCounts: []int{1, 1, 1}, Edges: []YannakakisJoinEdge{
			{Parent: 0, Child: 2, ParentKeys: []int64{1}, ChildKeys: []int64{1}},
			{Parent: 1, Child: 2, ParentKeys: []int64{1}, ChildKeys: []int64{1}},
		}}, ErrYannakakisInvalidTree},
		{"key-len-mismatch", &YannakakisPlan{Root: 0, NodeCount: 2, RowCounts: []int{2, 2}, Edges: []YannakakisJoinEdge{
			{Parent: 0, Child: 1, ParentKeys: []int64{1}, ChildKeys: []int64{1, 2}},
		}}, ErrYannakakisBadKeyLen},
	}
	for _, tc := range cases {
		if _, err := s.Reduce(tc.plan); !errors.Is(err, tc.want) {
			t.Fatalf("%s: got err=%v, want %v", tc.name, err, tc.want)
		}
	}
}

func TestYannakakisRandomizedParity50(t *testing.T) {
	rng := rand.New(rand.NewSource(42))
	var s YannakakisScratch

	for iter := 0; iter < 50; iter++ {
		n := 2 + rng.Intn(4) // 2..5 nodes
		rowCounts := make([]int, n)
		for i := range rowCounts {
			rowCounts[i] = rng.Intn(18) + 1
		}
		sparse := iter%3 == 0
		keyDomain := 6
		if sparse {
			keyDomain = 10_000_000
		}
		edges := make([]YannakakisJoinEdge, n-1)
		for child := 1; child < n; child++ {
			parent := rng.Intn(child)
			pKeys := make([]int64, rowCounts[parent])
			cKeys := make([]int64, rowCounts[child])
			for r := range pKeys {
				pKeys[r] = int64(rng.Intn(keyDomain)) - int64(keyDomain/4)
			}
			for r := range cKeys {
				if sparse && r%2 == 0 && len(pKeys) > 0 {
					cKeys[r] = pKeys[rng.Intn(len(pKeys))]
				} else {
					cKeys[r] = int64(rng.Intn(keyDomain)) - int64(keyDomain/4)
				}
			}
			var pNulls, cNulls []uint64
			if iter%2 == 0 {
				pNulls = make([]uint64, (rowCounts[parent]+63)>>6)
				for r := range pKeys {
					if rng.Intn(6) == 0 {
						pNulls[r>>6] |= uint64(1) << (r & 63)
					}
				}
				cNulls = make([]uint64, (rowCounts[child]+63)>>6)
				for r := range cKeys {
					if rng.Intn(6) == 0 {
						cNulls[r>>6] |= uint64(1) << (r & 63)
					}
				}
			}
			edges[child-1] = YannakakisJoinEdge{
				Parent:      parent,
				Child:       child,
				ParentKeys:  pKeys,
				ParentNulls: pNulls,
				ChildKeys:   cKeys,
				ChildNulls:  cNulls,
			}
		}
		var active [][]uint64
		if iter%4 == 0 {
			active = make([][]uint64, n)
			for i := 0; i < n; i++ {
				bs := make([]uint64, (rowCounts[i]+63)>>6)
				for r := 0; r < rowCounts[i]; r++ {
					if rng.Intn(5) != 0 {
						bs[r>>6] |= uint64(1) << (r & 63)
					}
				}
				active[i] = bs
			}
		}
		plan := &YannakakisPlan{
			Root:      0,
			NodeCount: n,
			RowCounts: rowCounts,
			Edges:     edges,
			Active:    active,
		}
		assertParityWithNaive(t, fmt.Sprintf("rand-%d", iter), &s, plan)
	}
}

func testRaceEnabled() bool {
	info, ok := debug.ReadBuildInfo()
	if !ok {
		return false
	}
	for _, s := range info.Settings {
		if s.Key == "-race" && s.Value == "true" {
			return true
		}
	}
	return false
}

func TestYannakakisZeroAllocsWarm(t *testing.T) {
	if testRaceEnabled() {
		t.Skip("skipping AllocsPerRun check under -race")
	}

	densePlan := buildSkewedSnowflake5(2000, 400, false)
	hashPlan := buildSkewedSnowflake5(2000, 400, true)

	var s YannakakisScratch
	// Warm both dense and hash paths.
	if _, err := s.Reduce(densePlan); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Enumerate(densePlan, nil); err != nil {
		t.Fatal(err)
	}
	allocsDenseReduce := alloctest.PerRun(100, func() {
		if _, err := s.Reduce(densePlan); err != nil {
			t.Fatal(err)
		}
	})
	allocsDenseEnum := alloctest.PerRun(100, func() {
		if _, err := s.Enumerate(densePlan, nil); err != nil {
			t.Fatal(err)
		}
	})
	if allocsDenseReduce != 0 || allocsDenseEnum != 0 {
		t.Fatalf("dense warm allocs: reduce=%.2f enum=%.2f, want 0/0", allocsDenseReduce, allocsDenseEnum)
	}

	if _, err := s.Reduce(hashPlan); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Enumerate(hashPlan, nil); err != nil {
		t.Fatal(err)
	}
	allocsHashReduce := alloctest.PerRun(100, func() {
		if _, err := s.Reduce(hashPlan); err != nil {
			t.Fatal(err)
		}
	})
	allocsHashEnum := alloctest.PerRun(100, func() {
		if _, err := s.Enumerate(hashPlan, nil); err != nil {
			t.Fatal(err)
		}
	})
	if allocsHashReduce != 0 || allocsHashEnum != 0 {
		t.Fatalf("hash warm allocs: reduce=%.2f enum=%.2f, want 0/0", allocsHashReduce, allocsHashEnum)
	}
}

func seqMod(n, mod int) []int64 {
	out := make([]int64, n)
	for i := range out {
		out[i] = int64(i % mod)
	}
	return out
}

// buildSkewedStar4 builds a 4-way star where the first two dims match nearly
// every root row (causing huge intermediate blowup in pairwise binary joins)
// while the last dim selects only ~1% of keys.
func buildSkewedStar4(rootRows, dimRows int) *YannakakisPlan {
	rng := rand.New(rand.NewSource(101))
	const domain = 256
	d1p, d1c := make([]int64, rootRows), make([]int64, dimRows)
	d2p, d2c := make([]int64, rootRows), make([]int64, dimRows)
	d3p, d3c := make([]int64, rootRows), make([]int64, dimRows)
	for i := 0; i < rootRows; i++ {
		d1p[i] = int64(rng.Intn(domain))
		d2p[i] = int64(rng.Intn(domain))
		d3p[i] = int64(rng.Intn(domain))
	}
	for i := 0; i < dimRows; i++ {
		// d1 and d2 cover all keys with duplicates (fanout ~2x-3x each).
		d1c[i] = int64(i % domain)
		d2c[i] = int64(i % domain)
		// d3 selectively keeps only keys {0, 1, 2} (~1.2%).
		d3c[i] = int64(i % 3)
	}
	return &YannakakisPlan{
		Root:      0,
		NodeCount: 4,
		RowCounts: []int{rootRows, dimRows, dimRows, dimRows},
		Edges: []YannakakisJoinEdge{
			{Parent: 0, Child: 1, ParentKeys: d1p, ChildKeys: d1c},
			{Parent: 0, Child: 2, ParentKeys: d2p, ChildKeys: d2c},
			{Parent: 0, Child: 3, ParentKeys: d3p, ChildKeys: d3c},
		},
	}
}

// buildSkewedSnowflake5 builds a 5-way snowflake where d1, d2, d3 fan out in
// naive pairwise join order while leaf d1a eliminates ~99% of surviving trees.
func buildSkewedSnowflake5(rootRows, dimRows int, sparseHash bool) *YannakakisPlan {
	rng := rand.New(rand.NewSource(202))
	const domain = 256
	scale := int64(1)
	if sparseHash {
		scale = 1_000_003
	}
	d1p, d1c := make([]int64, rootRows), make([]int64, dimRows)
	d2p, d2c := make([]int64, rootRows), make([]int64, dimRows)
	d3p, d3c := make([]int64, rootRows), make([]int64, dimRows)
	d4p, d4c := make([]int64, dimRows), make([]int64, dimRows)
	for i := 0; i < rootRows; i++ {
		d1p[i] = int64(rng.Intn(domain)) * scale
		d2p[i] = int64(rng.Intn(domain)) * scale
		d3p[i] = int64(rng.Intn(domain)) * scale
	}
	for i := 0; i < dimRows; i++ {
		d1c[i] = int64(i%domain) * scale
		d2c[i] = int64(i%domain) * scale
		d3c[i] = int64(i%domain) * scale
		d4p[i] = int64(i%domain) * scale
		d4c[i] = int64(i%2) * scale // keeps only 2/256 (~0.8%) of keys!
	}
	return &YannakakisPlan{
		Root:      0,
		NodeCount: 5,
		RowCounts: []int{rootRows, dimRows, dimRows, dimRows, dimRows},
		Edges: []YannakakisJoinEdge{
			{Parent: 0, Child: 1, ParentKeys: d1p, ChildKeys: d1c},
			{Parent: 0, Child: 2, ParentKeys: d2p, ChildKeys: d2c},
			{Parent: 0, Child: 3, ParentKeys: d3p, ChildKeys: d3c},
			{Parent: 1, Child: 4, ParentKeys: d4p, ChildKeys: d4c},
		},
	}
}

func BenchmarkYannakakisVsPairwiseSkewed4Way(b *testing.B) {
	plan := buildSkewedStar4(8192, 1024)
	want := naivePairwiseHashJoinCount(plan)
	b.Run("Yannakakis", func(b *testing.B) {
		var s YannakakisScratch
		// Warm scratch buffers once.
		_, _ = s.Reduce(plan)
		_, _ = s.Enumerate(plan, nil)
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			st, err := s.Reduce(plan)
			if err != nil {
				b.Fatal(err)
			}
			n, err := s.Enumerate(plan, nil)
			if err != nil || n != want {
				b.Fatalf("n=%d want=%d err=%v stats=%+v", n, want, err, st)
			}
		}
	})
	b.Run("PairwiseHashJoin", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if n := naivePairwiseHashJoinCount(plan); n != want {
				b.Fatalf("n=%d want=%d", n, want)
			}
		}
	})
}

func BenchmarkYannakakisVsPairwiseSkewed5Way(b *testing.B) {
	plan := buildSkewedSnowflake5(8192, 1024, false)
	want := naivePairwiseHashJoinCount(plan)
	b.Run("Yannakakis_Dense", func(b *testing.B) {
		var s YannakakisScratch
		_, _ = s.Reduce(plan)
		_, _ = s.Enumerate(plan, nil)
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			st, err := s.Reduce(plan)
			if err != nil {
				b.Fatal(err)
			}
			n, err := s.Enumerate(plan, nil)
			if err != nil || n != want {
				b.Fatalf("n=%d want=%d err=%v stats=%+v", n, want, err, st)
			}
		}
	})
	hashPlan := buildSkewedSnowflake5(8192, 1024, true)
	wantHash := naivePairwiseHashJoinCount(hashPlan)
	b.Run("Yannakakis_Hash", func(b *testing.B) {
		var s YannakakisScratch
		_, _ = s.Reduce(hashPlan)
		_, _ = s.Enumerate(hashPlan, nil)
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			st, err := s.Reduce(hashPlan)
			if err != nil {
				b.Fatal(err)
			}
			n, err := s.Enumerate(hashPlan, nil)
			if err != nil || n != wantHash {
				b.Fatalf("n=%d want=%d err=%v stats=%+v", n, wantHash, err, st)
			}
		}
	})
	b.Run("PairwiseHashJoin", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if n := naivePairwiseHashJoinCount(plan); n != want {
				b.Fatalf("n=%d want=%d", n, want)
			}
		}
	})
}
