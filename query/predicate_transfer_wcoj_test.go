package query

import (
	"fmt"
	"math"
	"math/rand"
	"slices"
	"testing"

	exprjit "github.com/thesyncim/vibeexpr"
)

func TestPredicateTransferBloomMatchesVibeExpr(t *testing.T) {
	cases := [][]int64{
		nil,
		{},
		{0},
		{42, 42, 42},
		{math.MinInt64, -1, 0, 1, math.MaxInt64},
	}
	rng := rand.New(rand.NewSource(17))
	for _, n := range []int{15, 16, 17, 128, 1024} {
		keys := make([]int64, n)
		for i := range n {
			keys[i] = rng.Int63()
		}
		cases = append(cases, keys)
	}

	var reusable []uint32
	for _, keys := range cases {
		wantBlocks, wantMask := exprjit.BuildBlockedBloom(keys)
		got := buildPTBloom(reusable, keys)
		if len(keys) == 0 {
			if len(got.blocks) != 0 || got.blockMask != 0 {
				t.Fatalf("empty keys: got len=%d mask=%d, want 0/0", len(got.blocks), got.blockMask)
			}
			continue
		}
		reusable = got.blocks
		if got.blockMask != wantMask || !slices.Equal(got.blocks, wantBlocks) {
			t.Fatalf("keys len=%d: bloom mismatch vs exprjit.BuildBlockedBloom (mask %d vs %d)", len(keys), got.blockMask, wantMask)
		}
		for _, k := range keys {
			if !got.contains(k) {
				t.Fatalf("false negative for key=%d (len=%d)", k, len(keys))
			}
		}
	}
}

// naiveMultiWayHashJoinCount counts exact inner equijoin output tuples over the
// supplied live row subsets (nil liveRows means all rows).
func naiveMultiWayHashJoinCount(rels [][][]int64, nulls [][][]bool, edges []PTJoinEdge, liveRows [][]int32) map[string]int64 {
	// Materialize surviving tuples as [][]int32 (row ID per relation) incrementally.
	if len(rels) == 0 {
		return nil
	}
	rowCount := func(r int) []int32 {
		if liveRows != nil {
			return liveRows[r]
		}
		n := ptRelRowCount(rels[r])
		out := make([]int32, n)
		for i := range n {
			out[i] = int32(i)
		}
		return out
	}

	// Self-edges first.
	initLive := make([][]int32, len(rels))
	for r := range rels {
		rows := rowCount(r)
		for _, e := range edges {
			if e.LeftRel != r || e.RightRel != r {
				continue
			}
			ln, rn := ptNullCol(nulls, r, e.LeftCol), ptNullCol(nulls, r, e.RightCol)
			lc, rc := rels[r][e.LeftCol], rels[r][e.RightCol]
			var kept []int32
			for _, rid := range rows {
				if (ln != nil && ln[rid]) || (rn != nil && rn[rid]) {
					continue
				}
				if lc[rid] == rc[rid] {
					kept = append(kept, rid)
				}
			}
			rows = kept
		}
		initLive[r] = rows
		if len(rows) == 0 {
			return map[string]int64{}
		}
	}

	tuples := make([][]int32, 0, len(initLive[0]))
	for _, rid := range initLive[0] {
		tuples = append(tuples, []int32{rid})
	}

	for r := 1; r < len(rels); r++ {
		var joinEdges []PTJoinEdge
		for _, e := range edges {
			if e.LeftRel == e.RightRel {
				continue
			}
			if (e.LeftRel < r && e.RightRel == r) || (e.RightRel < r && e.LeftRel == r) {
				joinEdges = append(joinEdges, e)
			}
		}
		if len(joinEdges) == 0 {
			// Cross product with initLive[r].
			next := make([][]int32, 0, len(tuples)*len(initLive[r]))
			for _, tup := range tuples {
				for _, rid := range initLive[r] {
					nt := make([]int32, r+1)
					copy(nt, tup)
					nt[r] = rid
					next = append(next, nt)
				}
			}
			tuples = next
			continue
		}

		// Hash join on the first connecting edge, then verify remaining edges.
		e0 := joinEdges[0]
		buildSide := func() (prevRel, prevCol, curCol int) {
			if e0.RightRel == r {
				return e0.LeftRel, e0.LeftCol, e0.RightCol
			}
			return e0.RightRel, e0.RightCol, e0.LeftCol
		}
		prevRel, prevCol, curCol := buildSide()
		ht := make(map[int64][]int32)
		cn := ptNullCol(nulls, r, curCol)
		cc := rels[r][curCol]
		for _, rid := range initLive[r] {
			if cn != nil && cn[rid] {
				continue
			}
			k := cc[rid]
			ht[k] = append(ht[k], rid)
		}

		var next [][]int32
		pn := ptNullCol(nulls, prevRel, prevCol)
		pc := rels[prevRel][prevCol]
		for _, tup := range tuples {
			prid := tup[prevRel]
			if pn != nil && pn[prid] {
				continue
			}
			cands := ht[pc[prid]]
			for _, crid := range cands {
				ok := true
				for _, e := range joinEdges[1:] {
					lr, lc, rr, rc := e.LeftRel, e.LeftCol, e.RightRel, e.RightCol
					lrid, rrid := int32(0), int32(0)
					if lr == r {
						lrid = crid
					} else {
						lrid = tup[lr]
					}
					if rr == r {
						rrid = crid
					} else {
						rrid = tup[rr]
					}
					ln, rn := ptNullCol(nulls, lr, lc), ptNullCol(nulls, rr, rc)
					if (ln != nil && ln[lrid]) || (rn != nil && rn[rrid]) || rels[lr][lc][lrid] != rels[rr][rc][rrid] {
						ok = false
						break
					}
				}
				if ok {
					nt := make([]int32, r+1)
					copy(nt, tup)
					nt[r] = crid
					next = append(next, nt)
				}
			}
		}
		tuples = next
		if len(tuples) == 0 {
			return map[string]int64{}
		}
	}

	out := make(map[string]int64, len(tuples))
	for _, tup := range tuples {
		out[fmt.Sprint(tup)]++
	}
	return out
}

func assertMapsEqual(t *testing.T, label string, got, want map[string]int64) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("%s: result cardinality mismatch: got %d, want %d", label, len(got), len(want))
	}
	for k, wv := range want {
		if gv := got[k]; gv != wv {
			t.Fatalf("%s: key %s mult got %d, want %d", label, k, gv, wv)
		}
	}
}

func TestPredicateTransferDifferentialParity(t *testing.T) {
	rng := rand.New(rand.NewSource(42))
	randCol := func(n int, dom int64, offset int64) []int64 {
		c := make([]int64, n)
		for i := range n {
			c[i] = offset + rng.Int63n(dom)
		}
		return c
	}
	randNulls := func(n int, pct int) []bool {
		m := make([]bool, n)
		for i := range n {
			m[i] = rng.Intn(100) < pct
		}
		return m
	}

	t.Run("chain_4way_dangling_and_nulls", func(t *testing.T) {
		rels := [][][]int64{
			{randCol(120, 40, 0)},
			{randCol(180, 60, 10), randCol(180, 60, 0)},
			{randCol(160, 60, 20), randCol(160, 60, 0)},
			{randCol(200, 80, 30)},
		}
		nulls := [][][]bool{
			{randNulls(120, 15)},
			{randNulls(180, 10), randNulls(180, 10)},
			{randNulls(160, 10), randNulls(160, 10)},
			{randNulls(200, 15)},
		}
		edges := []PTJoinEdge{
			{0, 1, 0, 0},
			{1, 2, 1, 0},
			{2, 3, 1, 0},
		}
		dag := NewPredicateTransferDAG(4, edges)
		res := dag.TransferWithNulls(rels, nulls)
		if res.SurvivingRows >= res.InputRows {
			t.Fatalf("expected pruning: surviving=%d input=%d", res.SurvivingRows, res.InputRows)
		}
		if res.BloomsBuilt != 6 {
			t.Fatalf("expected 6 blooms (3 fwd + 3 bwd), got %d", res.BloomsBuilt)
		}
		want := naiveMultiWayHashJoinCount(rels, nulls, edges, nil)
		got := naiveMultiWayHashJoinCount(rels, nulls, edges, res.LiveRows)
		assertMapsEqual(t, "chain_4way", got, want)
	})

	t.Run("star_4way_skewed", func(t *testing.T) {
		// Hot key 7 appears heavily in fact table and selectively in dims.
		f0, f1, f2 := randCol(250, 50, 0), randCol(250, 50, 0), randCol(250, 50, 0)
		for i := 0; i < 100; i++ {
			f0[i] = 7
		}
		rels := [][][]int64{
			{f0, f1, f2},
			{[]int64{7, 7, 100, 101}},
			{[]int64{1, 2, 3, 4, 5, 7, 12}},
			{[]int64{2, 4, 6, 8, 10}},
		}
		edges := []PTJoinEdge{{0, 1, 0, 0}, {0, 2, 1, 0}, {0, 3, 2, 0}}
		res := NewPredicateTransferDAG(4, edges).Transfer(rels)
		want := naiveMultiWayHashJoinCount(rels, nil, edges, nil)
		got := naiveMultiWayHashJoinCount(rels, nil, edges, res.LiveRows)
		assertMapsEqual(t, "star_4way", got, want)
		if res.SurvivingRows >= res.InputRows {
			t.Fatalf("expected star pruning: %d/%d", res.SurvivingRows, res.InputRows)
		}
	})

	t.Run("snowflake_5way", func(t *testing.T) {
		rels := [][][]int64{
			{randCol(180, 40, 0), randCol(180, 40, 0)},
			{randCol(90, 40, 0), randCol(90, 25, 0)},
			{randCol(30, 25, 10)},
			{randCol(90, 40, 0), randCol(90, 25, 0)},
			{randCol(30, 25, 15)},
		}
		edges := []PTJoinEdge{
			{0, 1, 0, 0},
			{1, 2, 1, 0},
			{0, 3, 1, 0},
			{3, 4, 1, 0},
		}
		res := NewPredicateTransferDAG(5, edges).Transfer(rels)
		want := naiveMultiWayHashJoinCount(rels, nil, edges, nil)
		got := naiveMultiWayHashJoinCount(rels, nil, edges, res.LiveRows)
		assertMapsEqual(t, "snowflake_5way", got, want)
	})

	t.Run("triangle_and_4cycle", func(t *testing.T) {
		tri := [][][]int64{
			{randCol(80, 12, 0), randCol(80, 12, 0)},
			{randCol(80, 12, 0), randCol(80, 12, 0)},
			{randCol(80, 12, 0), randCol(80, 12, 0)},
		}
		triEdges := []PTJoinEdge{{0, 1, 1, 0}, {1, 2, 1, 1}, {0, 2, 0, 0}}
		resTri := NewPredicateTransferDAG(3, triEdges).Transfer(tri)
		assertMapsEqual(t, "triangle", naiveMultiWayHashJoinCount(tri, nil, triEdges, resTri.LiveRows), naiveMultiWayHashJoinCount(tri, nil, triEdges, nil))

		c4 := [][][]int64{
			{randCol(60, 15, 0), randCol(60, 15, 0)},
			{randCol(60, 15, 0), randCol(60, 15, 0)},
			{randCol(60, 15, 0), randCol(60, 15, 0)},
			{randCol(60, 15, 0), randCol(60, 15, 0)},
		}
		c4Edges := []PTJoinEdge{{0, 1, 1, 0}, {1, 2, 1, 0}, {2, 3, 1, 1}, {0, 3, 0, 0}}
		resC4 := NewPredicateTransferDAG(4, c4Edges).Transfer(c4)
		assertMapsEqual(t, "4cycle", naiveMultiWayHashJoinCount(c4, nil, c4Edges, resC4.LiveRows), naiveMultiWayHashJoinCount(c4, nil, c4Edges, nil))
	})

	t.Run("edge_cases_empty_disjoint_self_isolated", func(t *testing.T) {
		// Empty relation short-circuits.
		emptyRes := NewPredicateTransferDAG(2, []PTJoinEdge{{0, 1, 0, 0}}).Transfer([][][]int64{
			{{1, 2, 3}},
			{{}},
		})
		if !emptyRes.ShortCircuited || emptyRes.SurvivingRows != 0 {
			t.Fatalf("expected short-circuit on empty relation, got %+v", emptyRes)
		}

		// Disjoint keys short-circuit.
		disjRes := NewPredicateTransferDAG(2, []PTJoinEdge{{0, 1, 0, 0}}).Transfer([][][]int64{
			{{1, 2, 3}},
			{{100, 200, 300}},
		})
		if !disjRes.ShortCircuited || disjRes.SurvivingRows != 0 {
			t.Fatalf("expected short-circuit on disjoint keys, got %+v", disjRes)
		}

		// Self-edge + isolated relation.
		rels := [][][]int64{
			{{1, 2, 3, 4}, {1, 9, 3, 4}},
			{{10, 20}},
		}
		nulls := [][][]bool{
			{{false, false, true, false}, {false, false, false, false}},
			nil,
		}
		edges := []PTJoinEdge{{0, 0, 0, 1}}
		res := NewPredicateTransferDAG(2, edges).TransferWithNulls(rels, nulls)
		assertMapsEqual(t, "self_isolated", naiveMultiWayHashJoinCount(rels, nulls, edges, res.LiveRows), naiveMultiWayHashJoinCount(rels, nulls, edges, nil))
		if !slices.Equal(res.LiveRows[0], []int32{0, 3}) || !slices.Equal(res.LiveRows[1], []int32{0, 1}) {
			t.Fatalf("unexpected live rows: %+v", res.LiveRows)
		}
	})
}

func TestWCOJLeapfrogIntersect(t *testing.T) {
	naiveCounts := func(lists ...[]int64) map[int64]int64 {
		if len(lists) == 0 {
			return nil
		}
		cur := make(map[int64]int64)
		for _, k := range lists[0] {
			cur[k]++
		}
		for _, l := range lists[1:] {
			c := make(map[int64]int64)
			for _, k := range l {
				if _, ok := cur[k]; ok {
					c[k]++
				}
			}
			next := make(map[int64]int64)
			for k, m := range c {
				next[k] = cur[k] * m
			}
			cur = next
		}
		return cur
	}

	rng := rand.New(rand.NewSource(99))
	randSorted := func(n int, dom int64) []int64 {
		s := make([]int64, n)
		for i := range n {
			s[i] = rng.Int63n(dom)
		}
		slices.Sort(s)
		return s
	}

	samples := [][3][]int64{
		{nil, {1, 2}, {2}},
		{{1, 2, 3}, {4, 5, 6}, {7, 8, 9}},
		{{math.MinInt64, -1, -1, 0, math.MaxInt64}, {math.MinInt64, -1, 0, 0, math.MaxInt64}, {-1, -1, 0, math.MaxInt64}},
		{{1, 2, 2, 2, 1000, 1000, 50000}, {2, 2, 999, 1000, 50000}, {2, 1000, 1000, 1000, 50000}},
		{randSorted(200, 40), randSorted(250, 40), randSorted(180, 40)},
		{randSorted(500, 5000), {42, 2500, 4999}, randSorted(400, 5000)},
	}

	for i, s := range samples {
		got2 := make(map[int64]int64)
		LeapfrogIntersect2(s[0], s[1], func(k, m int64) { got2[k] += m })
		want2 := naiveCounts(s[0], s[1])
		if len(got2) != len(want2) {
			t.Fatalf("sample %d intersect2 len got %d want %d", i, len(got2), len(want2))
		}
		for k, w := range want2 {
			if got2[k] != w {
				t.Fatalf("sample %d intersect2 key %d got %d want %d", i, k, got2[k], w)
			}
		}

		got3 := make(map[int64]int64)
		LeapfrogIntersect3(s[0], s[1], s[2], func(k, m int64) { got3[k] += m })
		want3 := naiveCounts(s[0], s[1], s[2])
		if len(got3) != len(want3) {
			t.Fatalf("sample %d intersect3 len got %d want %d", i, len(got3), len(want3))
		}
		for k, w := range want3 {
			if got3[k] != w {
				t.Fatalf("sample %d intersect3 key %d got %d want %d", i, k, got3[k], w)
			}
		}
	}
}

func naiveTriangleHashJoin(rPairs, sPairs, tPairs []WCOJPair) map[[3]int64]int64 {
	sIdx := make(map[int64][]int64)
	for _, p := range sPairs {
		sIdx[p.First] = append(sIdx[p.First], p.Second)
	}
	tIdx := make(map[WCOJPair]int64)
	for _, p := range tPairs {
		tIdx[p]++
	}
	out := make(map[[3]int64]int64)
	for _, rp := range rPairs {
		for _, c := range sIdx[rp.Second] {
			if tm := tIdx[WCOJPair{rp.First, c}]; tm > 0 {
				out[[3]int64{rp.First, rp.Second, c}] += tm
			}
		}
	}
	return out
}

func TestWCOJTriangleAndGeneralJoinParity(t *testing.T) {
	rng := rand.New(rand.NewSource(123))
	randPairs := func(n int, dom int64) []WCOJPair {
		out := make([]WCOJPair, n)
		for i := range n {
			out[i] = WCOJPair{rng.Int63n(dom), rng.Int63n(dom)}
		}
		return out
	}

	t.Run("triangle_random_and_duplicates", func(t *testing.T) {
		for _, cfg := range []struct {
			n   int
			dom int64
		}{
			{0, 5},
			{40, 4}, // heavy duplicates
			{150, 12},
			{200, 30},
		} {
			rp, sp, tp := randPairs(cfg.n, cfg.dom), randPairs(cfg.n, cfg.dom), randPairs(cfg.n, cfg.dom)
			r, s, tr := NewWCOJBinaryRel(rp), NewWCOJBinaryRel(sp), NewWCOJBinaryRel(tp)
			want := naiveTriangleHashJoin(rp, sp, tp)
			var wantTotal int64
			for _, m := range want {
				wantTotal += m
			}

			got := make(map[[3]int64]int64)
			gotTotal := WCOJTriangleJoin(r, s, tr, func(a, b, c, m int64) {
				got[[3]int64{a, b, c}] += m
			})
			if gotTotal != wantTotal || len(got) != len(want) {
				t.Fatalf("cfg %+v: WCOJTriangleJoin got total=%d distinct=%d, want total=%d distinct=%d", cfg, gotTotal, len(got), wantTotal, len(want))
			}
			for k, w := range want {
				if got[k] != w {
					t.Fatalf("cfg %+v: triple %v got %d want %d", cfg, k, got[k], w)
				}
			}

			// Verify general WCOJJoin matches specialized WCOJTriangleJoin identically.
			gotGen := make(map[[3]int64]int64)
			genTotal, err := WCOJJoin([]WCOJClause{
				{Rel: r, Vars: [2]int{0, 1}},
				{Rel: s, Vars: [2]int{1, 2}},
				{Rel: tr, Vars: [2]int{0, 2}},
			}, 3, func(bind []int64, m int64) {
				gotGen[[3]int64{bind[0], bind[1], bind[2]}] += m
			})
			if err != nil {
				t.Fatalf("WCOJJoin triangle err: %v", err)
			}
			if genTotal != wantTotal || len(gotGen) != len(want) {
				t.Fatalf("cfg %+v: WCOJJoin triangle mismatch got %d/%d want %d/%d", cfg, genTotal, len(gotGen), wantTotal, len(want))
			}
		}
	})

	t.Run("triangle_skewed_hub", func(t *testing.T) {
		var rp, sp, tp []WCOJPair
		// Hub node 0 has 60 incoming a->0 and 60 outgoing 0->c edges, but only 5 real (a,c) matches.
		for i := int64(1); i <= 60; i++ {
			rp = append(rp, WCOJPair{i, 0})
			sp = append(sp, WCOJPair{0, i})
		}
		for i := int64(1); i <= 5; i++ {
			tp = append(tp, WCOJPair{i, i}, WCOJPair{i, i}) // dup multiplicity 2
		}
		r, s, tr := NewWCOJBinaryRel(rp), NewWCOJBinaryRel(sp), NewWCOJBinaryRel(tp)
		total := WCOJTriangleJoin(r, s, tr, nil)
		if total != 10 {
			t.Fatalf("skewed hub total got %d, want 10", total)
		}
	})

	t.Run("four_cycle_and_star_and_chain", func(t *testing.T) {
		rp, sp, tp, up := randPairs(80, 8), randPairs(80, 8), randPairs(80, 8), randPairs(80, 8)
		r, s, tr, u := NewWCOJBinaryRel(rp), NewWCOJBinaryRel(sp), NewWCOJBinaryRel(tp), NewWCOJBinaryRel(up)

		// 4-cycle: R(0,1) ⋈ S(1,2) ⋈ T(2,3) ⋈ U(0,3)
		sIdx := make(map[int64][]int64)
		for _, p := range sp {
			sIdx[p.First] = append(sIdx[p.First], p.Second)
		}
		tIdx := make(map[int64][]int64)
		for _, p := range tp {
			tIdx[p.First] = append(tIdx[p.First], p.Second)
		}
		uIdx := make(map[WCOJPair]int64)
		for _, p := range up {
			uIdx[p]++
		}
		want4 := make(map[[4]int64]int64)
		var want4Total int64
		for _, a := range rp {
			for _, b := range sIdx[a.Second] {
				for _, c := range tIdx[b] {
					if m := uIdx[WCOJPair{a.First, c}]; m > 0 {
						want4[[4]int64{a.First, a.Second, b, c}] += m
						want4Total += m
					}
				}
			}
		}
		got4 := make(map[[4]int64]int64)
		got4Total, err := WCOJJoin([]WCOJClause{
			{Rel: r, Vars: [2]int{0, 1}},
			{Rel: s, Vars: [2]int{1, 2}},
			{Rel: tr, Vars: [2]int{2, 3}},
			{Rel: u, Vars: [2]int{0, 3}},
		}, 4, func(b []int64, m int64) {
			got4[[4]int64{b[0], b[1], b[2], b[3]}] += m
		})
		if err != nil {
			t.Fatalf("4-cycle error: %v", err)
		}
		if got4Total != want4Total || len(got4) != len(want4) {
			t.Fatalf("4-cycle got %d/%d want %d/%d", got4Total, len(got4), want4Total, len(want4))
		}
		for k, w := range want4 {
			if got4[k] != w {
				t.Fatalf("4-cycle %v got %d want %d", k, got4[k], w)
			}
		}

		// 3-way star: R(0,1) ⋈ S(0,2) ⋈ T(0,3)
		wantStar := make(map[[4]int64]int64)
		var wantStarTotal int64
		tByFirst := make(map[int64][]int64)
		for _, p := range tp {
			tByFirst[p.First] = append(tByFirst[p.First], p.Second)
		}
		for _, p := range rp {
			for _, v2 := range sIdx[p.First] {
				for _, v3 := range tByFirst[p.First] {
					wantStar[[4]int64{p.First, p.Second, v2, v3}]++
					wantStarTotal++
				}
			}
		}
		gotStar := make(map[[4]int64]int64)
		gotStarTotal, err := WCOJJoin([]WCOJClause{
			{Rel: r, Vars: [2]int{0, 1}},
			{Rel: s, Vars: [2]int{0, 2}},
			{Rel: tr, Vars: [2]int{0, 3}},
		}, 4, func(b []int64, m int64) {
			gotStar[[4]int64{b[0], b[1], b[2], b[3]}] += m
		})
		if err != nil || gotStarTotal != wantStarTotal || len(gotStar) != len(wantStar) {
			t.Fatalf("star mismatch err=%v got %d/%d want %d/%d", err, gotStarTotal, len(gotStar), wantStarTotal, len(wantStar))
		}

		// Invalid variable ordering returns an error.
		if _, err := WCOJJoin([]WCOJClause{{Rel: r, Vars: [2]int{2, 1}}}, 3, nil); err == nil {
			t.Fatal("expected error for reversed clause variable order")
		}
	})
}

func hashJoin4WayChainCount(rels [][][]int64, live [][]int32) int64 {
	// R(a) ⋈ S(a,b) ⋈ T(b,c) ⋈ U(c)
	rCol := rels[0][0]
	sA, sB := rels[1][0], rels[1][1]
	tB, tC := rels[2][0], rels[2][1]
	uCol := rels[3][0]

	rSet := make(map[int64]int64)
	if live == nil {
		for i := range rCol {
			rSet[rCol[i]]++
		}
	} else {
		for _, rid := range live[0] {
			rSet[rCol[rid]]++
		}
	}

	sMap := make(map[int64]int64)
	if live == nil {
		for i := range sA {
			if m := rSet[sA[i]]; m > 0 {
				sMap[sB[i]] += m
			}
		}
	} else {
		for _, rid := range live[1] {
			if m := rSet[sA[rid]]; m > 0 {
				sMap[sB[rid]] += m
			}
		}
	}

	tMap := make(map[int64]int64)
	if live == nil {
		for i := range tB {
			if m := sMap[tB[i]]; m > 0 {
				tMap[tC[i]] += m
			}
		}
	} else {
		for _, rid := range live[2] {
			if m := sMap[tB[rid]]; m > 0 {
				tMap[tC[rid]] += m
			}
		}
	}

	var total int64
	if live == nil {
		for i := range uCol {
			total += tMap[uCol[i]]
		}
	} else {
		for _, rid := range live[3] {
			total += tMap[uCol[rid]]
		}
	}
	return total
}

func BenchmarkPredicateTransferSnowflake(b *testing.B) {
	const (
		nRows   = 100_000
		survive = 1_000 // 1% surviving, 99% dangling
	)
	rng := rand.New(rand.NewSource(7))
	// R(a) has 100,000 rows: 99% dangling when U(c) is selective.
	rA := make([]int64, nRows)
	for i := range nRows {
		if i < survive {
			rA[i] = int64(i)
		} else {
			rA[i] = 10_000 + int64(rng.Intn(nRows))
		}
	}
	// S(a, b) has 100,000 rows: matching keys on [0..999], plus 99% matching R so
	// unpruned left-to-right hash join builds 100k-entry intermediate maps.
	sA, sB := make([]int64, nRows), make([]int64, nRows)
	for i := range nRows {
		if i < survive {
			sA[i] = int64(i)
			sB[i] = int64(i)
		} else {
			sA[i] = rA[i]
			sB[i] = 200_000 + int64(rng.Intn(nRows))
		}
	}
	// T(b, c) has 100,000 rows: joins with S on b, 99% dangling against U(c).
	tB, tC := make([]int64, nRows), make([]int64, nRows)
	for i := range nRows {
		if i < survive {
			tB[i] = int64(i)
			tC[i] = int64(i)
		} else {
			tB[i] = sB[i]
			tC[i] = 600_000 + int64(rng.Intn(nRows))
		}
	}
	// U(c) has only 1,000 selective keys [0..999].
	uC := make([]int64, survive)
	for i := range survive {
		uC[i] = int64(i)
	}

	rels := [][][]int64{
		{rA},
		{sA, sB},
		{tB, tC},
		{uC},
	}
	edges := []PTJoinEdge{
		{0, 1, 0, 0},
		{1, 2, 1, 0},
		{2, 3, 1, 0},
	}
	dag := NewPredicateTransferDAG(4, edges)
	want := hashJoin4WayChainCount(rels, nil)

	b.Run("unpruned_hash_join", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if got := hashJoin4WayChainCount(rels, nil); got != want {
				b.Fatalf("got %d want %d", got, want)
			}
		}
	})

	b.Run("predicate_transfer_bloom_dag", func(b *testing.B) {
		var res PTTransferResult
		b.ReportAllocs()
		for b.Loop() {
			dag.TransferInto(&res, rels, nil)
			if got := hashJoin4WayChainCount(rels, res.LiveRows); got != want {
				b.Fatalf("got %d want %d", got, want)
			}
		}
	})
}

func BenchmarkWCOJTriangleSkew(b *testing.B) {
	// Heavy hub skew: 25 hubs, each with degree 400 in R(a,0..24) and S(0..24,c).
	// Binary hash join materializes 25 * 400 * 400 = 4,000,000 intermediate pairs;
	// T(a, c) only matches 250 real triangles!
	const (
		hubs   = 25
		degree = 400
	)
	var rp, sp, tp []WCOJPair
	for h := int64(0); h < hubs; h++ {
		base := h * 1000
		for i := int64(0); i < degree; i++ {
			rp = append(rp, WCOJPair{base + i, h})
			sp = append(sp, WCOJPair{h, base + i})
		}
		for i := int64(0); i < 10; i++ {
			tp = append(tp, WCOJPair{base + i, base + i})
		}
	}
	r, s, tr := NewWCOJBinaryRel(rp), NewWCOJBinaryRel(sp), NewWCOJBinaryRel(tp)

	// Precompute hash tables matching a typical binary hash join R ⋈ S ⋈ T.
	binaryHashJoinTriangles := func() int64 {
		sIdx := make(map[int64][]int64, hubs)
		for _, p := range sp {
			sIdx[p.First] = append(sIdx[p.First], p.Second)
		}
		tIdx := make(map[WCOJPair]int64, len(tp))
		for _, p := range tp {
			tIdx[p]++
		}
		var total int64
		for _, p := range rp {
			for _, c := range sIdx[p.Second] {
				total += tIdx[WCOJPair{p.First, c}]
			}
		}
		return total
	}
	want := binaryHashJoinTriangles()

	b.Run("binary_hash_join", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if got := binaryHashJoinTriangles(); got != want {
				b.Fatalf("got %d want %d", got, want)
			}
		}
	})

	b.Run("wcoj_triangle_join", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if got := WCOJTriangleJoin(r, s, tr, nil); got != want {
				b.Fatalf("got %d want %d", got, want)
			}
		}
	})
}
