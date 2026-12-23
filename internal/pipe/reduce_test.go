package pipe

import (
	"errors"
	"math/rand/v2"
	"slices"
	"testing"
)

// materializeTuples enumerates all full join tuples over the surviving live-row
// masks in sc (stride = len(tree.Relations)) for oracle verification.
func materializeTuples(tree *JoinTree, sc *ReduceScratch) [][]int {
	n := len(tree.Relations)
	live := make([][]int, n)
	for i, rel := range tree.Relations {
		m := sc.LiveRows[i]
		for r := range rel.RowCount {
			if m[r>>6]&(uint64(1)<<uint(r&63)) != 0 {
				live[i] = append(live[i], r)
			}
		}
		if len(live[i]) == 0 {
			return nil
		}
	}
	var out [][]int
	cur := make([]int, n)
	var dfs func(depth int)
	dfs = func(depth int) {
		if depth == n {
			cp := make([]int, n)
			copy(cp, cur)
			out = append(out, cp)
			return
		}
		for _, r := range live[depth] {
			cur[depth] = r
			ok := true
			for _, ed := range tree.Edges {
				if ed.Parent <= depth && ed.Child <= depth && (ed.Parent == depth || ed.Child == depth) {
					pc := getRelCode(tree.Relations[ed.Parent], ed.ParentCol, cur[ed.Parent])
					cc := getRelCode(tree.Relations[ed.Child], ed.ChildCol, cur[ed.Child])
					if pc != cc {
						ok = false
						break
					}
				}
			}
			if ok {
				dfs(depth + 1)
			}
		}
	}
	dfs(0)
	return out
}

func getRelCode(rel *JoinRelation, col, row int) uint32 {
	for li := range rel.Leaves {
		lf := &rel.Leaves[li]
		if row >= lf.RowStart && row < lf.RowEnd {
			return lf.Codes[col][row-lf.RowStart]
		}
	}
	return 0
}

func bruteForceJoin(tree *JoinTree) [][]int {
	n := len(tree.Relations)
	var out [][]int
	cur := make([]int, n)
	var dfs func(depth int)
	dfs = func(depth int) {
		if depth == n {
			cp := make([]int, n)
			copy(cp, cur)
			out = append(out, cp)
			return
		}
		rel := tree.Relations[depth]
		for r := range rel.RowCount {
			if rel.BaseMask != nil && rel.BaseMask[r>>6]&(uint64(1)<<uint(r&63)) == 0 {
				continue
			}
			cur[depth] = r
			ok := true
			for _, ed := range tree.Edges {
				if ed.Parent <= depth && ed.Child <= depth && (ed.Parent == depth || ed.Child == depth) {
					pc := getRelCode(tree.Relations[ed.Parent], ed.ParentCol, cur[ed.Parent])
					cc := getRelCode(tree.Relations[ed.Child], ed.ChildCol, cur[ed.Child])
					if pc != cc {
						ok = false
						break
					}
				}
			}
			if ok {
				dfs(depth + 1)
			}
		}
	}
	dfs(0)
	return out
}

func tuplesEqual(a, b [][]int) bool {
	if len(a) != len(b) {
		return false
	}
	cmp := func(x, y []int) int {
		for i := range x {
			if x[i] < y[i] {
				return -1
			}
			if x[i] > y[i] {
				return 1
			}
		}
		return 0
	}
	slices.SortFunc(a, cmp)
	slices.SortFunc(b, cmp)
	for i := range a {
		if !slices.Equal(a[i], b[i]) {
			return false
		}
	}
	return true
}

func TestReduceJoinOracleRandomTrees(t *testing.T) {
	rng := rand.New(rand.NewPCG(0xf1b5, 0x2026))
	var sc ReduceScratch

	for trial := range 25 {
		numRels := 2 + rng.IntN(4) // 2..5 relations
		domain := uint32(3 + rng.IntN(6))
		rels := make([]*JoinRelation, numRels)
		for r := range numRels {
			rows := 5 + rng.IntN(16)
			numCols := 2
			cols := make([][]uint32, numCols)
			for c := range numCols {
				col := make([]uint32, rows)
				for i := range rows {
					if trial%5 == 0 {
						col[i] = uint32(rng.IntN(int(domain))) + 1000 // large domain (>256)
					} else {
						col[i] = uint32(rng.IntN(int(domain)))
					}
				}
				cols[c] = col
			}
			var bm []uint64
			if rng.IntN(2) == 0 {
				bm = make([]uint64, (rows+63)/64)
				for i := range rows {
					if rng.IntN(4) != 0 {
						bm[i>>6] |= uint64(1) << uint(i&63)
					}
				}
			}
			rels[r] = NewJoinRelation("r", 4, cols, bm)
		}
		edges := make([]JoinEdge, numRels-1)
		for i := 1; i < numRels; i++ {
			p := rng.IntN(i)
			edges[i-1] = JoinEdge{
				Parent:    p,
				ParentCol: rng.IntN(2),
				Child:     i,
				ChildCol:  rng.IntN(2),
			}
		}

		// Test every possible root choice to verify exact root-invariance.
		tree := &JoinTree{Relations: rels, Edges: edges, Root: 0}
		want := bruteForceJoin(tree)
		for root := range numRels {
			tree.Root = root
			st, err := ReduceInto(tree, &sc)
			if err != nil {
				t.Fatalf("trial=%d root=%d err=%v", trial, root, err)
			}
			got := materializeTuples(tree, &sc)
			if !tuplesEqual(got, want) {
				t.Fatalf("trial=%d root=%d mismatch: got %d tuples, want %d (stats=%+v)", trial, root, len(got), len(want), st)
			}
			// Verify zero dangling rows: every surviving row appears in at least one output tuple.
			if !st.Empty {
				seen := make([]map[int]bool, numRels)
				for r := range numRels {
					seen[r] = make(map[int]bool)
				}
				for _, tup := range got {
					for r, row := range tup {
						seen[r][row] = true
					}
				}
				for r := range numRels {
					if len(seen[r]) != st.RowsRemaining[r] {
						t.Fatalf("trial=%d root=%d rel=%d dangling rows: live=%d used=%d", trial, root, r, st.RowsRemaining[r], len(seen[r]))
					}
				}
			}
		}
	}
}

func TestReduceJoinLeafPruningAndCycleDetection(t *testing.T) {
	// 20 leaves x 100 rows = 2000 fact rows; only leaf 3 holds code 42.
	const numLeaves = 20
	const leafSize = 100
	factCol := make([]uint32, numLeaves*leafSize)
	for li := range numLeaves {
		for j := range leafSize {
			factCol[li*leafSize+j] = uint32(li*2 + 1)
		}
	}
	factCol[3*leafSize+17] = 42
	fact := NewJoinRelation("fact", leafSize, [][]uint32{factCol}, nil)
	dim := NewJoinRelation("dim", 16, [][]uint32{{42}}, nil)

	tree := &JoinTree{
		Relations: []*JoinRelation{fact, dim},
		Edges:     []JoinEdge{{Parent: 0, ParentCol: 0, Child: 1, ChildCol: 0}},
		Root:      0,
	}
	var sc ReduceScratch
	st, err := ReduceInto(tree, &sc)
	if err != nil {
		t.Fatalf("reduce: %v", err)
	}
	if st.RowsRemaining[0] != 1 || st.RowsRemaining[1] != 1 {
		t.Fatalf("expected 1 surviving row each, got %+v", st.RowsRemaining)
	}
	prunePct := float64(st.LeavesPruned) * 100.0 / float64(st.LeavesTotal)
	if prunePct <= 80.0 {
		t.Fatalf("expected >80%% leaves pruned, got %.1f%% (%d/%d)", prunePct, st.LeavesPruned, st.LeavesTotal)
	}

	// Triangle cycle A-B-C-A must fail closed with ErrCyclicJoin.
	cRel := NewJoinRelation("c", 8, [][]uint32{{1, 2}}, nil)
	cyclic := &JoinTree{
		Relations: []*JoinRelation{fact, dim, cRel},
		Edges: []JoinEdge{
			{Parent: 0, ParentCol: 0, Child: 1, ChildCol: 0},
			{Parent: 1, ParentCol: 0, Child: 2, ChildCol: 0},
			{Parent: 2, ParentCol: 0, Child: 0, ChildCol: 0},
		},
		Root: 0,
	}
	if cyclic.IsAcyclic() {
		t.Fatal("expected triangle join to be detected as cyclic")
	}
	if _, err := ReduceInto(cyclic, &sc); !errors.Is(err, ErrCyclicJoin) {
		t.Fatalf("expected ErrCyclicJoin, got %v", err)
	}
}

func TestReduceJoinOLTPBudgetGuard(t *testing.T) {
	// Selective 1-row root hits budgeted INLJ without scanning all fact leaves.
	factCol := make([]uint32, 10_000)
	for i := range factCol {
		factCol[i] = uint32(i%50 + 1)
	}
	factCol[500] = 200
	dimCol := make([]uint32, 100)
	for i := range dimCol {
		dimCol[i] = uint32(i + 1)
	}
	dimMask := make([]uint64, (len(dimCol)+63)/64)
	dimMask[0] = 1 // only row 0 (code 1) active

	fact := NewJoinRelation("fact", 256, [][]uint32{factCol}, nil)
	dim := NewJoinRelation("dim", 64, [][]uint32{dimCol}, dimMask)
	tree := &JoinTree{
		Relations: []*JoinRelation{dim, fact},
		Edges:     []JoinEdge{{Parent: 0, ParentCol: 0, Child: 1, ChildCol: 0}},
		Root:      0,
	}

	var sc ReduceScratch
	// Generous budget uses INLJ directly.
	st1, err := ExecuteInto(tree, ReduceConfig{INLJBudget: 20_000}, &sc)
	if err != nil || !st1.UsedINLJ || st1.FellBackToYannakakis {
		t.Fatalf("expected direct INLJ, got %+v err=%v", st1, err)
	}
	// Tiny budget triggers seamless fallback to Yannakakis reduction.
	st2, err := ExecuteInto(tree, ReduceConfig{INLJBudget: 16}, &sc)
	if err != nil || !st2.FellBackToYannakakis || st2.UsedINLJ {
		t.Fatalf("expected fallback to Yannakakis, got %+v err=%v", st2, err)
	}
	if st1.RowsRemaining[1] != st2.RowsRemaining[1] {
		t.Fatalf("INLJ vs Yannakakis mismatch: %+v vs %+v", st1.RowsRemaining, st2.RowsRemaining)
	}
}

func TestReduceJoinZeroAllocsWarm(t *testing.T) {
	a := make([]uint32, 2048)
	b := make([]uint32, 512)
	for i := range a {
		a[i] = uint32(i % 64)
	}
	for i := range b {
		b[i] = uint32(i % 16)
	}
	tree := &JoinTree{
		Relations: []*JoinRelation{
			NewJoinRelation("a", 256, [][]uint32{a}, nil),
			NewJoinRelation("b", 128, [][]uint32{b}, nil),
		},
		Edges: []JoinEdge{{Parent: 0, ParentCol: 0, Child: 1, ChildCol: 0}},
		Root:  0,
	}
	var sc ReduceScratch
	if _, err := ReduceInto(tree, &sc); err != nil {
		t.Fatal(err)
	}
	if allocs := testing.AllocsPerRun(200, func() {
		if _, err := ReduceInto(tree, &sc); err != nil {
			t.Fatal(err)
		}
	}); allocs != 0 {
		t.Fatalf("ReduceInto warm allocs=%.2f, want 0", allocs)
	}
}

func buildFiveTableStar(factRows int) *JoinTree {
	c0 := make([]uint32, factRows)
	c1 := make([]uint32, factRows)
	c2 := make([]uint32, factRows)
	c3 := make([]uint32, factRows)
	for i := range factRows {
		c0[i] = uint32(i % 100)
		c1[i] = uint32((i * 7) % 100)
		c2[i] = uint32((i * 13) % 100)
		c3[i] = uint32((i * 17) % 100)
	}
	makeDim := func(n int, matchMod int) *JoinRelation {
		col := make([]uint32, n)
		for i := range n {
			col[i] = uint32(i)
		}
		bm := make([]uint64, (n+63)/64)
		for i := range n {
			if i%matchMod == 0 {
				bm[i>>6] |= uint64(1) << uint(i&63)
			}
		}
		return NewJoinRelation("d", 64, [][]uint32{col}, bm)
	}
	return &JoinTree{
		Relations: []*JoinRelation{
			NewJoinRelation("fact", 1024, [][]uint32{c0, c1, c2, c3}, nil),
			makeDim(100, 10),
			makeDim(100, 10),
			makeDim(100, 20),
			makeDim(100, 20),
		},
		Edges: []JoinEdge{
			{Parent: 0, ParentCol: 0, Child: 1, ChildCol: 0},
			{Parent: 0, ParentCol: 1, Child: 2, ChildCol: 0},
			{Parent: 0, ParentCol: 2, Child: 3, ChildCol: 0},
			{Parent: 0, ParentCol: 3, Child: 4, ChildCol: 0},
		},
	}
}

func BenchmarkReduceJoinStar100K(b *testing.B) {
	tree := buildFiveTableStar(100_000)
	var sc ReduceScratch
	for _, root := range []struct {
		name string
		idx  int
	}{
		{"BestRoot_Dim", 3},
		{"WorstRoot_Fact", 0},
	} {
		b.Run(root.name, func(b *testing.B) {
			tree.Root = root.idx
			_, _ = ReduceInto(tree, &sc)
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				_, _ = ReduceInto(tree, &sc)
			}
		})
	}
}

func buildAllSurvivingStar131K() *JoinTree {
	const factRows = 131_072
	const dom = 1024
	c0 := make([]uint32, factRows)
	c1 := make([]uint32, factRows)
	c2 := make([]uint32, factRows)
	c3 := make([]uint32, factRows)
	for i := range factRows {
		c0[i] = uint32(i % dom)
		c1[i] = uint32((i * 7) % dom)
		c2[i] = uint32((i * 13) % dom)
		c3[i] = uint32((i * 17) % dom)
	}
	makeDim := func() *JoinRelation {
		col := make([]uint32, dom)
		for i := range dom {
			col[i] = uint32(i)
		}
		return NewJoinRelation("d", 64, [][]uint32{col}, nil)
	}
	return &JoinTree{
		Relations: []*JoinRelation{
			NewJoinRelation("fact", 1024, [][]uint32{c0, c1, c2, c3}, nil),
			makeDim(),
			makeDim(),
			makeDim(),
			makeDim(),
		},
		Edges: []JoinEdge{
			{Parent: 0, ParentCol: 0, Child: 1, ChildCol: 0},
			{Parent: 0, ParentCol: 1, Child: 2, ChildCol: 0},
			{Parent: 0, ParentCol: 2, Child: 3, ChildCol: 0},
			{Parent: 0, ParentCol: 3, Child: 4, ChildCol: 0},
		},
		Root: 0,
	}
}

func BenchmarkReduceJoinStar131K_AllSurviving(b *testing.B) {
	tree := buildAllSurvivingStar131K()
	var sc ReduceScratch
	_, _ = ReduceInto(tree, &sc)
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		_, _ = ReduceInto(tree, &sc)
	}
}
