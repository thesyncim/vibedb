package vgraph

import (
	"fmt"
	"math"
	"math/rand/v2"
	"slices"
	"testing"
)

// ---------------------------------------------------------------------------
// Test-only unidirectional shortest-path oracle.
//
// It applies the documented cost model and tie-break rule from one side only:
// BFS (unit steps) or binary-heap Dijkstra over (weight, hops) keys, where each
// node keeps the smallest-NodeID tight predecessor. All tight predecessors of a
// node carry strictly smaller keys, so they are expanded before the node and
// the parent is final when the node is settled. It is efficient enough to serve
// as the benchmark baseline for the bidirectional search.
// ---------------------------------------------------------------------------

type oraclePathScratch struct {
	epoch  uint32
	state  []uint32 // epoch: labeled, epoch+1: settled
	cost   []uint64
	hops   []uint32
	parent []uint32
	queue  []uint32
	heap   []pathHeapEntry
	edges  []CSREdge

	scanned uint64 // adjacency entries fetched by the last query
}

func (s *oraclePathScratch) next(n uint32) uint32 {
	if len(s.state) < int(n) {
		s.state = make([]uint32, n)
		s.cost = make([]uint64, n)
		s.hops = make([]uint32, n)
		s.parent = make([]uint32, n)
		s.queue = make([]uint32, n)
		s.epoch = 0
	}
	if s.epoch == 0 || s.epoch > math.MaxUint32-4 {
		clear(s.state)
		s.epoch = 1
		return 1
	}
	s.epoch += 2
	return s.epoch
}

// oracleAdj returns u's stored adjacency in one orientation; sealed slices are
// returned raw (needFilter reports whether the caller must filter).
func (s *oraclePathScratch) adj(base *Reader, delta *DeltaOverlay, u uint32, out bool, filter EdgeFilter) ([]CSREdge, bool) {
	edges, nf := oracleAdj(base, delta, u, out, filter, &s.edges)
	s.scanned += uint64(len(edges))
	return edges, nf
}

func oracleAdj(base *Reader, delta *DeltaOverlay, u uint32, out bool, filter EdgeFilter, buf *[]CSREdge) ([]CSREdge, bool) {
	if delta != nil {
		if out {
			*buf = delta.outEdgesIntoUnpinned(u, filter, (*buf)[:0])
		} else {
			*buf = delta.inEdgesIntoUnpinned(u, filter, (*buf)[:0])
		}
		return *buf, false
	}
	if out {
		return base.RawOutEdges(u), !filter.IsZero()
	}
	return base.RawInEdges(u), !filter.IsZero()
}

func oracleShortestPath(
	base *Reader,
	delta *DeltaOverlay,
	src, dst uint32,
	dir Direction,
	filter EdgeFilter,
	weight func(CSREdge) uint64,
	s *oraclePathScratch,
	path []uint32,
) ([]uint32, uint64, bool) {
	if delta != nil {
		if !delta.Pin() {
			return path, 0, false
		}
		defer delta.Unpin()
		base = delta.base
	} else {
		if !base.Pin() {
			return path, 0, false
		}
		defer base.Unpin()
	}
	n := graphNodeCount(base, delta)
	if n == 0 || src >= n || dst >= n {
		return path, 0, false
	}
	if src == dst {
		return append(path, src), 0, true
	}
	if dir == 0 {
		dir = DirOut
	}
	e := s.next(n)
	s.scanned = 0
	settled := e + 1
	state, cost, hops, parent := s.state, s.cost, s.hops, s.parent
	state[src] = e
	cost[src] = 0
	hops[src] = 0
	parent[src] = InvalidNodeID
	orients := [2]bool{dir&DirOut != 0, dir&DirIn != 0}

	if weight == nil {
		q := s.queue
		head, tail := 0, 1
		q[0] = src
		for head < tail && state[dst] < e {
			levelEnd := tail
			for head < levelEnd {
				u := q[head]
				head++
				for k, use := range orients {
					if !use {
						continue
					}
					edges, nf := s.adj(base, delta, u, k == 0, filter)
					for i := range edges {
						if nf && !filter.Matches(edges[i]) {
							continue
						}
						v := edges[i].Target
						if v >= n {
							continue
						}
						if state[v] < e {
							state[v] = e
							hops[v] = hops[u] + 1
							parent[v] = u
							q[tail] = v
							tail++
						} else if hops[v] == hops[u]+1 && u < parent[v] {
							parent[v] = u
						}
					}
				}
			}
		}
		if state[dst] < e {
			return path, 0, false
		}
		return oracleReconstruct(parent, src, dst, path), uint64(hops[dst]), true
	}

	h := pathHeapPush(s.heap[:0], pathHeapEntry{node: src})
	for len(h) > 0 {
		var top pathHeapEntry
		h, top = pathHeapPop(h)
		u := top.node
		if state[u] == settled || top.cost != cost[u] || top.hops != hops[u] {
			continue
		}
		state[u] = settled
		if u == dst {
			break
		}
		for k, use := range orients {
			if !use {
				continue
			}
			edges, nf := s.adj(base, delta, u, k == 0, filter)
			for i := range edges {
				if nf && !filter.Matches(edges[i]) {
					continue
				}
				v := edges[i].Target
				if v >= n || state[v] == settled {
					continue
				}
				w := weight(edges[i])
				if w >= math.MaxUint64-cost[u] {
					continue
				}
				nc, nh := cost[u]+w, hops[u]+1
				switch {
				case state[v] < e || pathKeyLess(nc, uint64(nh), cost[v], uint64(hops[v])):
					state[v] = e
					cost[v] = nc
					hops[v] = nh
					parent[v] = u
					h = pathHeapPush(h, pathHeapEntry{cost: nc, hops: nh, node: v})
				case nc == cost[v] && nh == hops[v] && u < parent[v]:
					parent[v] = u
				}
			}
		}
	}
	s.heap = h[:0]
	if state[dst] != settled {
		return path, 0, false
	}
	return oracleReconstruct(parent, src, dst, path), cost[dst], true
}

func oracleReconstruct(parent []uint32, src, dst uint32, path []uint32) []uint32 {
	start := len(path)
	for v := dst; ; v = parent[v] {
		path = append(path, v)
		if v == src {
			break
		}
	}
	slices.Reverse(path[start:])
	return path
}

// bruteForceShortestPath enumerates every simple path and applies the
// documented rule literally: minimum (weight, hops), then the lexicographically
// smallest node sequence read from dst back to src.
func bruteForceShortestPath(
	base *Reader,
	delta *DeltaOverlay,
	src, dst uint32,
	dir Direction,
	filter EdgeFilter,
	weight func(CSREdge) uint64,
) ([]uint32, uint64, bool) {
	var n uint32
	if delta != nil {
		n = delta.NodeCount()
	} else {
		n = base.NodeCount()
	}
	if src >= n || dst >= n {
		return nil, 0, false
	}
	if src == dst {
		return []uint32{src}, 0, true
	}
	if dir == 0 {
		dir = DirOut
	}
	type step struct {
		to uint32
		w  uint64
	}
	adj := make([][]step, n)
	for u := range n {
		add := func(edges []CSREdge) {
			for _, e := range edges {
				w := uint64(0)
				if weight != nil {
					w = weight(e)
				}
				adj[u] = append(adj[u], step{to: e.Target, w: w})
			}
		}
		if dir&DirOut != 0 {
			if delta != nil {
				add(delta.OutEdgesInto(u, filter, nil))
			} else {
				add(base.OutEdgesInto(u, filter, nil))
			}
		}
		if dir&DirIn != 0 {
			if delta != nil {
				add(delta.InEdgesInto(u, filter, nil))
			} else {
				add(base.InEdgesInto(u, filter, nil))
			}
		}
	}
	var (
		best             []uint32
		bestW, bestH     uint64
		found            bool
		cur              = []uint32{src}
		onPath           = make([]bool, n)
		reverseLexLessFn = func(a, b []uint32) bool {
			for i, j := len(a)-1, len(b)-1; i >= 0 && j >= 0; i, j = i-1, j-1 {
				if a[i] != b[j] {
					return a[i] < b[j]
				}
			}
			return len(a) < len(b)
		}
	)
	onPath[src] = true
	var dfs func(u uint32, w uint64)
	dfs = func(u uint32, w uint64) {
		if u == dst {
			h := uint64(len(cur) - 1)
			if !found || pathKeyLess(w, h, bestW, bestH) ||
				(w == bestW && h == bestH && reverseLexLessFn(cur, best)) {
				best = slices.Clone(cur)
				bestW, bestH, found = w, h, true
			}
			return
		}
		for _, st := range adj[u] {
			if st.to >= n || onPath[st.to] || st.w >= math.MaxUint64-w {
				continue
			}
			onPath[st.to] = true
			cur = append(cur, st.to)
			dfs(st.to, w+st.w)
			cur = cur[:len(cur)-1]
			onPath[st.to] = false
		}
	}
	dfs(src, 0)
	if !found {
		return nil, 0, false
	}
	if weight == nil {
		return best, bestH, true
	}
	return best, bestW, true
}

// ---------------------------------------------------------------------------
// Random graph fixtures.
// ---------------------------------------------------------------------------

// randomAlgoReader seals a random multigraph with n nodes and about m edges:
// several edge types, signed temporal FromDay, confidences, Cond-encoded
// weights in [0, 9] (zero weights included), self loops, parallel edges, and a
// tail of isolated nodes.
func randomAlgoReader(tb testing.TB, rng *rand.Rand, n, m int) *Reader {
	tb.Helper()
	b := NewBuilder(1)
	for range n {
		if _, err := b.AddNode(NodeMeta{}); err != nil {
			tb.Fatal(err)
		}
	}
	active := max(1, n-n/8) // last ~1/8 of nodes stay isolated
	var prev []CSREdge
	var prevSrc []uint32
	for range m {
		if n == 0 {
			break
		}
		var src uint32
		var e CSREdge
		switch r := rng.IntN(10); {
		case r == 0 && len(prev) > 0: // parallel copy of an earlier edge with a new weight
			i := rng.IntN(len(prev))
			src, e = prevSrc[i], prev[i]
			e.Cond = uint16(rng.IntN(10))
		case r == 1: // self loop
			src = uint32(rng.IntN(active))
			e = randomAlgoEdge(rng, src)
		default:
			src = uint32(rng.IntN(active))
			e = randomAlgoEdge(rng, uint32(rng.IntN(active)))
		}
		if err := b.AddEdge(src, e); err != nil {
			tb.Fatal(err)
		}
		prev = append(prev, e)
		prevSrc = append(prevSrc, src)
	}
	raw, err := b.SealBytes()
	if err != nil {
		tb.Fatal(err)
	}
	r, err := OpenBytes(raw)
	if err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(func() { _ = r.Close() })
	return r
}

func randomAlgoEdge(rng *rand.Rand, target uint32) CSREdge {
	return CSREdge{
		Target:  target,
		Span:    InvalidSpanID,
		FromDay: int32(rng.IntN(101) - 50),
		Type:    uint8(1 + rng.IntN(3)),
		Conf:    uint8(rng.IntN(256)),
		Cond:    uint16(rng.IntN(10)),
	}
}

// randomAlgoOverlay layers random tombstones, added nodes, and added edges
// (including edges touching added nodes) over base.
func randomAlgoOverlay(tb testing.TB, rng *rand.Rand, base *Reader) *DeltaOverlay {
	tb.Helper()
	db, err := NewDeltaBuilder(base, 2)
	if err != nil {
		tb.Fatal(err)
	}
	n := base.NodeCount()
	edges := base.EdgeCount()
	for range int(edges / 5) {
		src := uint32(rng.IntN(int(n)))
		s, e, ok := base.OutEdgeRange(src)
		if !ok || s == e {
			continue
		}
		pos := s + uint64(rng.IntN(int(e-s)))
		if err := db.TombstoneBaseEdge(src, pos); err != nil {
			tb.Fatal(err)
		}
	}
	added := 1 + rng.IntN(3)
	for range added {
		if _, err := db.AddNode(NodeMeta{}); err != nil {
			tb.Fatal(err)
		}
	}
	total := int(n) + added
	for range 1 + int(edges/4) {
		src := uint32(rng.IntN(total))
		if err := db.AddEdge(src, randomAlgoEdge(rng, uint32(rng.IntN(total)))); err != nil {
			tb.Fatal(err)
		}
	}
	ov, err := db.Build()
	if err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(func() { _ = ov.Close() })
	return ov
}

var algoFilters = []EdgeFilter{
	{},
	{HasType: true, Type: 2},
	{HasMaxFromDay: true, MaxFromDay: 10},
	{MinConfidence: 100},
}

// algoWeights exercises unit steps, plain weights (with zeros), all-zero
// weights (pure hop tie-break), head-dependent weights (checks that backward
// expansion re-targets edges), and near-overflow weights.
var algoWeights = []struct {
	name string
	fn   func(CSREdge) uint64
}{
	{"unit", nil},
	{"cond", func(e CSREdge) uint64 { return uint64(e.Cond) }},
	{"zero", func(CSREdge) uint64 { return 0 }},
	{"head", func(e CSREdge) uint64 { return uint64(e.Cond%3) + uint64(e.Target%4) }},
	{"huge", func(e CSREdge) uint64 {
		if e.Cond >= 7 {
			return math.MaxUint64 / 3
		}
		return uint64(e.Cond)
	}},
}

var algoDirs = []Direction{0, DirOut, DirIn, DirBoth}

// ---------------------------------------------------------------------------
// ShortestPathInto
// ---------------------------------------------------------------------------

func TestShortestPathIntoMatchesUnidirectionalOracle(t *testing.T) {
	sizes := []struct{ n, m int }{{1, 0}, {2, 3}, {9, 12}, {40, 30}, {40, 120}, {150, 220}, {150, 900}}
	var sp ShortestPathScratch
	var os oraclePathScratch
	for seed := range uint64(6) {
		for _, sz := range sizes {
			rng := rand.New(rand.NewPCG(seed, uint64(sz.n*7919+sz.m)))
			r := randomAlgoReader(t, rng, sz.n, sz.m)
			ov := randomAlgoOverlay(t, rng, r)
			for _, g := range []struct {
				name  string
				base  *Reader
				delta *DeltaOverlay
				n     uint32
			}{{"reader", r, nil, r.NodeCount()}, {"overlay", nil, ov, ov.NodeCount()}} {
				for q := range 25 {
					src := uint32(rng.IntN(int(g.n) + 1)) // includes one out-of-range id
					dst := uint32(rng.IntN(int(g.n) + 1))
					if q == 0 {
						dst = src
					}
					dir := algoDirs[rng.IntN(len(algoDirs))]
					filter := algoFilters[rng.IntN(len(algoFilters))]
					for _, w := range algoWeights {
						var got, want []uint32
						var gotCost, wantCost uint64
						var gotOK, wantOK bool
						if g.delta != nil {
							got, gotCost, gotOK = g.delta.ShortestPathInto(src, dst, dir, filter, w.fn, &sp, nil)
						} else {
							got, gotCost, gotOK = g.base.ShortestPathInto(src, dst, dir, filter, w.fn, &sp, nil)
						}
						want, wantCost, wantOK = oracleShortestPath(g.base, g.delta, src, dst, dir, filter, w.fn, &os, nil)
						if gotOK != wantOK || gotCost != wantCost || !slices.Equal(got, want) {
							t.Fatalf("seed=%d n=%d m=%d %s q=%d %d->%d dir=%d filter=%+v weight=%s: got (%v, %d, %v), oracle (%v, %d, %v)",
								seed, sz.n, sz.m, g.name, q, src, dst, dir, filter, w.name, got, gotCost, gotOK, want, wantCost, wantOK)
						}
					}
				}
			}
		}
	}
}

func TestShortestPathIntoTieBreakRuleBruteForce(t *testing.T) {
	var sp ShortestPathScratch
	for seed := range uint64(40) {
		rng := rand.New(rand.NewPCG(seed, 0xb17e))
		n := 2 + rng.IntN(6)
		r := randomAlgoReader(t, rng, n, rng.IntN(3*n))
		ov := randomAlgoOverlay(t, rng, r)
		for src := range ov.NodeCount() {
			for dst := range ov.NodeCount() {
				for _, dir := range algoDirs {
					for _, w := range algoWeights {
						got, gotCost, gotOK := ov.ShortestPathInto(src, dst, dir, EdgeFilter{}, w.fn, &sp, nil)
						want, wantCost, wantOK := bruteForceShortestPath(nil, ov, src, dst, dir, EdgeFilter{}, w.fn)
						if gotOK != wantOK || gotCost != wantCost || !slices.Equal(got, want) {
							t.Fatalf("seed=%d %d->%d dir=%d weight=%s: got (%v, %d, %v), brute force (%v, %d, %v)",
								seed, src, dst, dir, w.name, got, gotCost, gotOK, want, wantCost, wantOK)
						}
					}
				}
			}
		}
	}
}

func TestShortestPathIntoEdgeCases(t *testing.T) {
	rng := rand.New(rand.NewPCG(7, 7))
	r := randomAlgoReader(t, rng, 30, 80)
	var sp ShortestPathScratch

	// Out-of-range endpoints leave dst untouched.
	prefix := []uint32{9, 9}
	if p, c, ok := r.ShortestPathInto(0, 30, DirOut, EdgeFilter{}, nil, &sp, prefix); ok || c != 0 || !slices.Equal(p, prefix) {
		t.Fatalf("out-of-range dst = (%v, %d, %v)", p, c, ok)
	}
	// src == dst is a one-node path even when the filter matches nothing.
	if p, c, ok := r.ShortestPathInto(4, 4, DirOut, EdgeFilter{HasType: true, Type: 200}, nil, &sp, prefix); !ok || c != 0 || !slices.Equal(p, []uint32{9, 9, 4}) {
		t.Fatalf("src==dst = (%v, %d, %v)", p, c, ok)
	}
	// A filter that matches nothing makes distinct endpoints unreachable.
	if _, _, ok := r.ShortestPathInto(0, 1, DirBoth, EdgeFilter{HasType: true, Type: 200}, nil, &sp, nil); ok {
		t.Fatal("expected unreachable under an empty filter")
	}
	// Results are appended after an existing prefix.
	var os oraclePathScratch
	for dst := range r.NodeCount() {
		want, wc, wok := oracleShortestPath(r, nil, 0, dst, DirBoth, EdgeFilter{}, nil, &os, prefix)
		got, gc, gok := r.ShortestPathInto(0, dst, DirBoth, EdgeFilter{}, nil, &sp, prefix)
		if gok != wok || gc != wc || !slices.Equal(got, want) {
			t.Fatalf("prefixed 0->%d: got (%v, %d, %v), want (%v, %d, %v)", dst, got, gc, gok, want, wc, wok)
		}
	}
	// A nil scratch works (allocating).
	if _, _, ok := r.ShortestPathInto(0, 0, DirOut, EdgeFilter{}, nil, nil, nil); !ok {
		t.Fatal("nil scratch src==dst failed")
	}
	// A closed reader reports no path.
	raw, err := NewBuilder(1).SealBytes()
	if err != nil {
		t.Fatal(err)
	}
	closed, err := OpenBytes(raw)
	if err != nil {
		t.Fatal(err)
	}
	_ = closed.Close()
	if p, _, ok := closed.ShortestPathInto(0, 0, DirOut, EdgeFilter{}, nil, &sp, prefix); ok || !slices.Equal(p, prefix) {
		t.Fatalf("closed reader = (%v, %v)", p, ok)
	}
}

func TestShortestPathScratchEpochWraparoundAcrossSizes(t *testing.T) {
	rng := rand.New(rand.NewPCG(11, 3))
	small := randomAlgoReader(t, rng, 6, 12)
	big := randomAlgoReader(t, rng, 80, 300)
	var os oraclePathScratch
	var sp ShortestPathScratch
	sp.Prepare(big.NodeCount())
	check := func(r *Reader) {
		t.Helper()
		for _, w := range algoWeights {
			for dst := range r.NodeCount() {
				want, wc, wok := oracleShortestPath(r, nil, 0, dst, DirOut, EdgeFilter{}, w.fn, &os, nil)
				got, gc, gok := r.ShortestPathInto(0, dst, DirOut, EdgeFilter{}, w.fn, &sp, nil)
				if gok != wok || gc != wc || !slices.Equal(got, want) {
					t.Fatalf("epoch=%d 0->%d weight=%s: got (%v, %d, %v), want (%v, %d, %v)", sp.epoch, dst, w.name, got, gc, gok, want, wc, wok)
				}
			}
		}
	}
	check(big)
	sp.epoch = math.MaxUint32 - 2*pathEpochStride - 1
	check(small) // wraps during this run
	check(big)   // stale high stamps beyond the small graph must be gone
}

// ---------------------------------------------------------------------------
// Components
// ---------------------------------------------------------------------------

// oracleTarjan is the classic recursive Tarjan over the same logical edge
// order, so its output must match the iterative implementation exactly.
func oracleTarjan(base *Reader, delta *DeltaOverlay, filter EdgeFilter) ([]uint32, []uint32) {
	n := graphNodeCountForTest(base, delta)
	index := make([]uint32, n)
	low := make([]uint32, n)
	onStack := make([]bool, n)
	var stack, members []uint32
	offsets := []uint32{0}
	next := uint32(1)
	var strong func(u uint32)
	strong = func(u uint32) {
		index[u], low[u] = next, next
		next++
		stack = append(stack, u)
		onStack[u] = true
		for _, e := range logicalOutEdges(base, delta, u, filter) {
			v := e.Target
			if v >= n {
				continue
			}
			if index[v] == 0 {
				strong(v)
				low[u] = min(low[u], low[v])
			} else if onStack[v] {
				low[u] = min(low[u], index[v])
			}
		}
		if low[u] == index[u] {
			start := len(members)
			for {
				w := stack[len(stack)-1]
				stack = stack[:len(stack)-1]
				onStack[w] = false
				members = append(members, w)
				if w == u {
					break
				}
			}
			slices.Sort(members[start:])
			offsets = append(offsets, uint32(len(members)))
		}
	}
	for u := range n {
		if index[u] == 0 {
			strong(u)
		}
	}
	return members, offsets
}

// oracleKosaraju returns the SCC partition canonicalised (members ascending,
// components ordered by smallest member).
func oracleKosaraju(base *Reader, delta *DeltaOverlay, filter EdgeFilter) [][]uint32 {
	n := graphNodeCountForTest(base, delta)
	fwd := make([][]uint32, n)
	rev := make([][]uint32, n)
	for u := range n {
		for _, e := range logicalOutEdges(base, delta, u, filter) {
			if e.Target < n {
				fwd[u] = append(fwd[u], e.Target)
				rev[e.Target] = append(rev[e.Target], u)
			}
		}
	}
	seen := make([]bool, n)
	var order []uint32
	var dfs1 func(u uint32)
	dfs1 = func(u uint32) {
		seen[u] = true
		for _, v := range fwd[u] {
			if !seen[v] {
				dfs1(v)
			}
		}
		order = append(order, u)
	}
	for u := range n {
		if !seen[u] {
			dfs1(u)
		}
	}
	comp := make([]int, n)
	for i := range comp {
		comp[i] = -1
	}
	var comps [][]uint32
	var dfs2 func(u uint32, c int)
	dfs2 = func(u uint32, c int) {
		comp[u] = c
		comps[c] = append(comps[c], u)
		for _, v := range rev[u] {
			if comp[v] < 0 {
				dfs2(v, c)
			}
		}
	}
	for i := len(order) - 1; i >= 0; i-- {
		if u := order[i]; comp[u] < 0 {
			comps = append(comps, nil)
			dfs2(u, len(comps)-1)
		}
	}
	return canonicalComponents(comps)
}

func oracleWCC(base *Reader, delta *DeltaOverlay, filter EdgeFilter) ([]uint32, []uint32) {
	n := graphNodeCountForTest(base, delta)
	adj := make([][]uint32, n)
	for u := range n {
		for _, e := range logicalOutEdges(base, delta, u, filter) {
			if e.Target < n {
				adj[u] = append(adj[u], e.Target)
				adj[e.Target] = append(adj[e.Target], u)
			}
		}
	}
	seen := make([]bool, n)
	var members []uint32
	offsets := []uint32{0}
	for s := range n {
		if seen[s] {
			continue
		}
		start := len(members)
		seen[s] = true
		members = append(members, s)
		for i := start; i < len(members); i++ {
			for _, v := range adj[members[i]] {
				if !seen[v] {
					seen[v] = true
					members = append(members, v)
				}
			}
		}
		slices.Sort(members[start:])
		offsets = append(offsets, uint32(len(members)))
	}
	return members, offsets
}

func canonicalComponents(comps [][]uint32) [][]uint32 {
	out := make([][]uint32, len(comps))
	for i, c := range comps {
		out[i] = slices.Sorted(slices.Values(c))
	}
	slices.SortFunc(out, func(a, b []uint32) int { return int(a[0]) - int(b[0]) })
	return out
}

func splitComponents(members, offsets []uint32) [][]uint32 {
	var out [][]uint32
	for i := 0; i+1 < len(offsets); i++ {
		out = append(out, members[offsets[i]:offsets[i+1]])
	}
	return out
}

func graphNodeCountForTest(base *Reader, delta *DeltaOverlay) uint32 {
	if delta != nil {
		return delta.NodeCount()
	}
	return base.NodeCount()
}

func logicalOutEdges(base *Reader, delta *DeltaOverlay, u uint32, filter EdgeFilter) []CSREdge {
	if delta != nil {
		return delta.OutEdgesInto(u, filter, nil)
	}
	return base.OutEdgesInto(u, filter, nil)
}

func TestComponentsIntoMatchOracles(t *testing.T) {
	sizes := []struct{ n, m int }{{1, 0}, {1, 2}, {7, 10}, {40, 40}, {40, 160}, {300, 450}, {300, 1500}}
	var cs ComponentScratch
	members := make([]uint32, 0, 8)
	offsets := make([]uint32, 0, 8)
	for seed := range uint64(5) {
		for _, sz := range sizes {
			rng := rand.New(rand.NewPCG(seed, uint64(sz.n*31+sz.m)))
			r := randomAlgoReader(t, rng, sz.n, sz.m)
			ov := randomAlgoOverlay(t, rng, r)
			for _, g := range []struct {
				name  string
				base  *Reader
				delta *DeltaOverlay
			}{{"reader", r, nil}, {"overlay", nil, ov}} {
				for _, filter := range algoFilters {
					ctx := fmt.Sprintf("seed=%d n=%d m=%d %s filter=%+v", seed, sz.n, sz.m, g.name, filter)
					if g.delta != nil {
						members, offsets = g.delta.StronglyConnectedComponentsInto(filter, &cs, members[:0], offsets[:0])
					} else {
						members, offsets = g.base.StronglyConnectedComponentsInto(filter, &cs, members[:0], offsets[:0])
					}
					wantM, wantO := oracleTarjan(g.base, g.delta, filter)
					if !slices.Equal(members, wantM) || !slices.Equal(offsets, wantO) {
						t.Fatalf("%s: SCC got (%v, %v), recursive Tarjan (%v, %v)", ctx, members, offsets, wantM, wantO)
					}
					gotCanon := canonicalComponents(splitComponents(members, offsets))
					if want := oracleKosaraju(g.base, g.delta, filter); !slices.EqualFunc(gotCanon, want, slices.Equal) {
						t.Fatalf("%s: SCC partition %v, Kosaraju %v", ctx, gotCanon, want)
					}
					assertReverseTopological(t, ctx, g.base, g.delta, filter, members, offsets)

					if g.delta != nil {
						members, offsets = g.delta.WeaklyConnectedComponentsInto(filter, &cs, members[:0], offsets[:0])
					} else {
						members, offsets = g.base.WeaklyConnectedComponentsInto(filter, &cs, members[:0], offsets[:0])
					}
					wantM, wantO = oracleWCC(g.base, g.delta, filter)
					if !slices.Equal(members, wantM) || !slices.Equal(offsets, wantO) {
						t.Fatalf("%s: WCC got (%v, %v), BFS oracle (%v, %v)", ctx, members, offsets, wantM, wantO)
					}
				}
			}
		}
	}
}

// assertReverseTopological checks that every cross-component edge points from
// a later-emitted component to an earlier-emitted one.
func assertReverseTopological(t *testing.T, ctx string, base *Reader, delta *DeltaOverlay, filter EdgeFilter, members, offsets []uint32) {
	t.Helper()
	n := graphNodeCountForTest(base, delta)
	pos := make([]int, n)
	for c := 0; c+1 < len(offsets); c++ {
		for _, v := range members[offsets[c]:offsets[c+1]] {
			pos[v] = c
		}
	}
	for u := range n {
		for _, e := range logicalOutEdges(base, delta, u, filter) {
			if e.Target < n && pos[u] < pos[e.Target] {
				t.Fatalf("%s: edge %d->%d goes from component %d to later component %d", ctx, u, e.Target, pos[u], pos[e.Target])
			}
		}
	}
}

func TestComponentsIntoAppendRelativeOffsets(t *testing.T) {
	rng := rand.New(rand.NewPCG(3, 9))
	r := randomAlgoReader(t, rng, 25, 40)
	freshM, freshO := r.WeaklyConnectedComponentsInto(EdgeFilter{}, nil, nil, nil)
	prefM := []uint32{77, 78, 79}
	prefO := []uint32{5}
	gotM, gotO := r.WeaklyConnectedComponentsInto(EdgeFilter{}, nil, prefM, prefO)
	if !slices.Equal(gotM[:3], prefM) || gotO[0] != 5 || !slices.Equal(gotM[3:], freshM) || !slices.Equal(gotO[1:], freshO) {
		t.Fatalf("appended WCC block mismatch: got (%v, %v), fresh (%v, %v)", gotM, gotO, freshM, freshO)
	}
	freshM, freshO = r.StronglyConnectedComponentsInto(EdgeFilter{}, nil, nil, nil)
	gotM, gotO = r.StronglyConnectedComponentsInto(EdgeFilter{}, nil, prefM, prefO)
	if !slices.Equal(gotM[3:], freshM) || !slices.Equal(gotO[1:], freshO) {
		t.Fatalf("appended SCC block mismatch: got (%v, %v), fresh (%v, %v)", gotM, gotO, freshM, freshO)
	}

	// An empty or closed graph appends a single zero offset (zero components).
	raw, err := NewBuilder(1).SealBytes()
	if err != nil {
		t.Fatal(err)
	}
	empty, err := OpenBytes(raw)
	if err != nil {
		t.Fatal(err)
	}
	if m, o := empty.StronglyConnectedComponentsInto(EdgeFilter{}, nil, nil, nil); len(m) != 0 || !slices.Equal(o, []uint32{0}) {
		t.Fatalf("empty SCC = (%v, %v)", m, o)
	}
	_ = empty.Close()
	if m, o := empty.WeaklyConnectedComponentsInto(EdgeFilter{}, nil, nil, nil); len(m) != 0 || !slices.Equal(o, []uint32{0}) {
		t.Fatalf("closed WCC = (%v, %v)", m, o)
	}
}

func TestMaxKeyedNodesMatchesHashCapacityLimit(t *testing.T) {
	if _, err := computeHashCap(MaxKeyedNodes); err != nil {
		t.Fatalf("computeHashCap(MaxKeyedNodes) = %v, want nil", err)
	}
	if _, err := computeHashCap(MaxKeyedNodes + 1); err == nil {
		t.Fatal("computeHashCap(MaxKeyedNodes+1) succeeded, want ErrTooLarge")
	}
}
