package graph

import (
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"reflect"
	"slices"
	"sync"
	"testing"
)

// analyzerFixture holds one logical graph materialised three ways: a sealed
// VGraphReader, a DeltaOverlay over a different base, and a MemoryReader.
type analyzerFixture struct {
	name    string
	sealed  *VGraphReader
	overlay *DeltaOverlay
	memory  *MemoryReader
}

func (f *analyzerFixture) analyzers() []struct {
	name string
	a    Analyzer
} {
	return []struct {
		name string
		a    Analyzer
	}{
		{"VGraphReader", f.sealed},
		{"DeltaOverlay", f.overlay},
		{"MemoryReader", f.memory},
		{"Handle(DeltaOverlay)", NewHandle(f.overlay)},
		{"Handle(Handle(MemoryReader))", NewHandle(NewHandle(f.memory))},
	}
}

// randomForestTree returns pre-order TreeLinks for n nodes forming a random
// forest (some roots, nesting of random depth), valid for both builders.
func randomForestTree(rng *rand.Rand, n int) []TreeLink {
	parent := make([]NodeID, n)
	var stack []NodeID
	for i := range n {
		if len(stack) > 0 {
			stack = stack[:len(stack)-rng.IntN(len(stack)+1)]
		}
		if len(stack) == 0 || rng.IntN(8) == 0 {
			stack = stack[:0]
			parent[i] = InvalidNodeID
		} else {
			parent[i] = stack[len(stack)-1]
		}
		stack = append(stack, NodeID(i))
	}
	end := make([]NodeID, n)
	for i := n - 1; i >= 0; i-- {
		end[i] = max(end[i], NodeID(i))
		if p := parent[i]; p != InvalidNodeID {
			end[p] = max(end[p], end[i])
		}
	}
	links := make([]TreeLink, n)
	for i := range n {
		links[i] = TreeLink{Parent: parent[i], SubtreeEnd: end[i]}
	}
	return links
}

func randomAnalyzerEdge(rng *rand.Rand, target NodeID) Edge {
	from := Day(rng.IntN(201) - 100)
	if rng.IntN(6) == 0 {
		from = UnknownDay
	}
	return Edge{
		Target:     target,
		Span:       InvalidSpanID,
		FromDay:    from,
		Type:       EdgeType(1 + rng.IntN(3)),
		Confidence: uint8(rng.IntN(256)),
		Condition:  uint16(rng.IntN(10)),
	}
}

// buildAnalyzerFixture builds a random base graph, layers random tombstones,
// added nodes, and added edges over it, and materialises the resulting logical
// graph (read back through the overlay's View) as a sealed VGraphReader and a
// MemoryReader with identical node order and per-node outgoing edge order.
//
// Added edges into a base node u come from sources >= the largest live base
// source into u and are added in source order, so the overlay's incoming order
// (live base edges, then added edges) equals the sealed canonical order; the
// fixture asserts this before returning.
func buildAnalyzerFixture(tb testing.TB, seed uint64, baseN, baseM int) *analyzerFixture {
	tb.Helper()
	rng := rand.New(rand.NewPCG(seed, uint64(baseN)<<20|uint64(baseM)))
	tree := randomForestTree(rng, baseN)

	vb := NewVGraphBuilder(1)
	for i := range baseN {
		meta := NodeMeta{
			Kind:    NodeKind(rng.IntN(4)),
			FromDay: Day(rng.IntN(101) - 50),
			ToDay:   UnknownDay,
			Tree:    tree[i],
		}
		if rng.IntN(3) > 0 {
			meta.KeyHash = uint64(i) + 1
		}
		if _, err := vb.AddNode(meta); err != nil {
			tb.Fatal(err)
		}
	}
	active := max(1, baseN-baseN/8) // the tail stays isolated in the base
	var prior []struct {
		src NodeID
		e   Edge
	}
	for range baseM {
		var src NodeID
		var e Edge
		switch r := rng.IntN(10); {
		case r == 0 && len(prior) > 0: // parallel edge (same endpoints, maybe same fields)
			p := prior[rng.IntN(len(prior))]
			src, e = p.src, p.e
			if rng.IntN(2) == 0 {
				e.Condition = uint16(rng.IntN(10))
			}
		case r == 1: // self loop
			src = NodeID(rng.IntN(active))
			e = randomAnalyzerEdge(rng, src)
		default:
			src = NodeID(rng.IntN(active))
			e = randomAnalyzerEdge(rng, NodeID(rng.IntN(active)))
		}
		if err := vb.AddEdge(src, e); err != nil {
			tb.Fatal(err)
		}
		prior = append(prior, struct {
			src NodeID
			e   Edge
		}{src, e})
	}
	raw, err := vb.SealBytes()
	if err != nil {
		tb.Fatal(err)
	}
	base, err := OpenVGraphBytes(raw)
	if err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(func() { _ = base.Close() })

	db, err := NewDeltaBuilder(base, 2)
	if err != nil {
		tb.Fatal(err)
	}
	// Tombstones at random absolute base positions.
	tomb := make(map[uint64]bool)
	for range baseM / 4 {
		src := NodeID(rng.IntN(baseN))
		s, e, ok := base.OutEdgeRange(src)
		if !ok || s == e {
			continue
		}
		pos := s + uint64(rng.IntN(int(e-s)))
		if tomb[pos] {
			continue
		}
		if err := db.TombstoneBaseEdge(src, pos); err != nil {
			tb.Fatal(err)
		}
		tomb[pos] = true
	}
	// Largest live base source into each base node.
	maxLiveSrc := make([]int, baseN)
	for i := range maxLiveSrc {
		maxLiveSrc[i] = -1
	}
	for u := range NodeID(baseN) {
		s, _, _ := base.OutEdgeRange(u)
		for i, e := range base.OutEdgesInto(u, EdgeFilter{}, nil) {
			if !tomb[s+uint64(i)] {
				maxLiveSrc[e.Target] = int(u)
			}
		}
	}
	added := 1 + rng.IntN(4)
	for range added {
		if _, err := db.AddNode(NodeMeta{Kind: NodeKind(rng.IntN(4)), FromDay: Day(rng.IntN(101) - 50), ToDay: UnknownDay}); err != nil {
			tb.Fatal(err)
		}
	}
	total := baseN + added
	type addedEdge struct {
		src NodeID
		e   Edge
	}
	var adds []addedEdge
	for range 1 + baseM/3 {
		src := NodeID(rng.IntN(total))
		dst := NodeID(rng.IntN(total))
		if int(dst) < baseN && int(src) < maxLiveSrc[dst] {
			src = NodeID(maxLiveSrc[dst] + rng.IntN(total-maxLiveSrc[dst]))
		}
		adds = append(adds, addedEdge{src, randomAnalyzerEdge(rng, dst)})
	}
	slices.SortStableFunc(adds, func(a, b addedEdge) int { return int(a.src) - int(b.src) })
	for _, a := range adds {
		if err := db.AddEdge(a.src, a.e); err != nil {
			tb.Fatal(err)
		}
	}
	ov, err := db.Build()
	if err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(func() { _ = ov.Close() })

	// Materialise the logical graph through the overlay's View.
	n := NodeID(ov.NodeCount())
	cb := NewVGraphBuilder(2)
	mb := NewMemoryBuilder(2)
	for u := range n {
		meta, ok := ov.NodeMeta(u)
		if !ok {
			tb.Fatalf("overlay NodeMeta(%d) missing", u)
		}
		if _, err := cb.AddNode(meta); err != nil {
			tb.Fatal(err)
		}
		if _, err := mb.AddNode(meta); err != nil {
			tb.Fatal(err)
		}
	}
	for u := range n {
		for _, e := range ov.OutEdgesInto(u, EdgeFilter{}, nil) {
			if err := cb.AddEdge(u, e); err != nil {
				tb.Fatal(err)
			}
			if err := mb.AddEdge(u, e); err != nil {
				tb.Fatal(err)
			}
		}
	}
	craw, err := cb.SealBytes()
	if err != nil {
		tb.Fatal(err)
	}
	sealed, err := OpenVGraphBytes(craw)
	if err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(func() { _ = sealed.Close() })
	mem, err := mb.Build()
	if err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(func() { _ = mem.Close() })

	if sealed.EdgeCount() != ov.EdgeCount() {
		tb.Fatalf("edge count: sealed %d, overlay %d", sealed.EdgeCount(), ov.EdgeCount())
	}
	for v := range n {
		if got, want := ov.InEdgesInto(v, EdgeFilter{}, nil), sealed.InEdgesInto(v, EdgeFilter{}, nil); !slices.Equal(got, want) {
			tb.Fatalf("fixture precondition: overlay in-edges of %d = %v, sealed canonical %v", v, got, want)
		}
	}
	return &analyzerFixture{
		name:    fmt.Sprintf("seed=%d n=%d m=%d", seed, baseN, baseM),
		sealed:  sealed,
		overlay: ov,
		memory:  mem,
	}
}

var analyzerFilters = []EdgeFilter{
	{},
	{HasType: true, Type: 2},
	{HasMaxFromDay: true, MaxFromDay: 20},
	{MinConfidence: 120},
}

var analyzerWeights = []func(Edge) uint64{
	nil,
	func(e Edge) uint64 { return uint64(e.Condition) },
	func(Edge) uint64 { return 0 },
	func(e Edge) uint64 { return uint64(e.Condition%3) + uint64(e.Target%5) },
}

var analyzerDirs = []Direction{DirOut, DirIn, DirBoth}

func cloneSignedResult(r SignedResult) SignedResult {
	return SignedResult{
		Nodes:                  slices.Clone(r.Nodes),
		Components:             slices.Clone(r.Components),
		Conflicts:              slices.Clone(r.Conflicts),
		InternalContradictions: slices.Clone(r.InternalContradictions),
		ContradictoryCount:     r.ContradictoryCount,
	}
}

func analyzerWalkDFA() *WalkDFA {
	return &WalkDFA{
		NumStates:  3,
		StartState: 0,
		AcceptMask: 0x06,
		MaxDepth:   4,
		MaxHits:    64,
		Limits:     WalkLimits{MaxVisits: 256, MaxFanoutPerState: 64},
		Transitions: []WalkTransition{
			{FromState: 0, ToState: 1, Dir: DirOut, EdgeTypeMask: 1<<1 | 1<<2},
			{FromState: 1, ToState: 1, Dir: DirOut, EdgeTypeMask: 1 << 1, CondMask: 1, CondEq: 0},
			{FromState: 1, ToState: 2, Dir: DirIn, EdgeTypeMask: 1 << 3, MinConfidence: 60, FreezeDay: true},
			{FromState: 2, ToState: 2, Dir: DirBoth, MatchAllTypes: true},
		},
	}
}

// TestAnalyzerImplementationsAgree runs every Analyzer method over the same
// logical graph held by a VGraphReader, a DeltaOverlay, a MemoryReader, and
// Handles wrapping them, and requires identical results.
func TestAnalyzerImplementationsAgree(t *testing.T) {
	sizes := []struct{ n, m int }{{1, 0}, {3, 4}, {12, 20}, {40, 50}, {40, 200}, {120, 300}, {120, 900}}
	for seed := range uint64(4) {
		for _, sz := range sizes {
			f := buildAnalyzerFixture(t, seed, sz.n, sz.m)
			checkAnalyzersAgree(t, f, rand.New(rand.NewPCG(seed, 99)))
		}
	}
}

func checkAnalyzersAgree(t *testing.T, f *analyzerFixture, rng *rand.Rand) {
	t.Helper()
	as := f.analyzers()
	n := NodeID(f.sealed.NodeCount())
	randNode := func() NodeID { return NodeID(rng.IntN(int(n) + 1)) } // includes one out-of-range id
	randSeeds := func() []NodeID {
		seeds := make([]NodeID, 1+rng.IntN(3))
		for i := range seeds {
			seeds[i] = NodeID(rng.IntN(int(n)))
		}
		return seeds
	}
	// agree evaluates fn on every analyzer and requires DeepEqual results.
	agree := func(what string, fn func(i int, a Analyzer) any) {
		t.Helper()
		want := fn(0, as[0].a)
		for i := 1; i < len(as); i++ {
			if got := fn(i, as[i].a); !reflect.DeepEqual(got, want) {
				t.Fatalf("%s: %s: %s = %+v, %s = %+v", f.name, what, as[i].name, got, as[0].name, want)
			}
		}
	}

	is := make([]IntersectScratch, len(as))
	ts := make([]TraverseScratch, len(as))
	ps := make([]PPRScratch, len(as))
	pps := make([]PushPPRScratch, len(as))
	ws := make([]WalkScratch, len(as))
	ss := make([]SignedScratch, len(as))
	sps := make([]ShortestPathScratch, len(as))
	cs := make([]ComponentScratch, len(as))

	for range 12 {
		anc, node := randNode(), randNode()
		agree(fmt.Sprintf("SubtreeContains(%d, %d)", anc, node), func(_ int, a Analyzer) any {
			return a.SubtreeContains(anc, node)
		})
	}
	for range 6 {
		anchor, root := randNode(), NodeID(rng.IntN(int(n)))
		filter := analyzerFilters[rng.IntN(len(analyzerFilters))]
		dir := analyzerDirs[rng.IntN(len(analyzerDirs))]
		direct := rng.IntN(2) == 0
		agree(fmt.Sprintf("SubtreeUnionIntersectInto(%d, %d, %+v, dir=%d, direct=%v)", anchor, root, filter, dir, direct), func(i int, a Analyzer) any {
			is[i].Dir, is[i].DirectOnly = dir, direct
			return a.SubtreeUnionIntersectInto(anchor, root, filter, &is[i], nil)
		})
	}
	for range 6 {
		seeds := randSeeds()
		hops := rng.IntN(5)
		dir := analyzerDirs[rng.IntN(len(analyzerDirs))]
		filter := analyzerFilters[rng.IntN(len(analyzerFilters))]
		agree(fmt.Sprintf("TraverseTypedInto(%v, %d, %d, %+v)", seeds, hops, dir, filter), func(i int, a Analyzer) any {
			return a.TraverseTypedInto(seeds, hops, dir, filter, &ts[i], nil)
		})
	}
	for range 4 {
		seeds := randSeeds()
		cfg := PPRConfig{TopK: 10, MaxPushes: 4096, Dir: analyzerDirs[rng.IntN(3)], Filter: analyzerFilters[rng.IntN(len(analyzerFilters))]}
		agree(fmt.Sprintf("PPRInto(%v, %+v)", seeds, cfg), func(i int, a Analyzer) any {
			return a.PPRInto(seeds, cfg, &ps[i], nil)
		})
		pcfg := PushPPRConfig{TopK: 10, MaxPushes: 4096, Dir: cfg.Dir, Filter: cfg.Filter}
		agree(fmt.Sprintf("PushPPRInto(%v, %+v)", seeds, pcfg), func(i int, a Analyzer) any {
			return a.PushPPRInto(seeds, pcfg, &pps[i], nil)
		})
	}
	dfa := analyzerWalkDFA()
	for range 4 {
		seeds := randSeeds()
		asOf := Day(rng.IntN(161) - 80)
		if rng.IntN(3) == 0 {
			asOf = UnknownDay
		}
		agree(fmt.Sprintf("TypedWalkInto(%v, asOf=%d)", seeds, asOf), func(i int, a Analyzer) any {
			hits, trunc, err := a.TypedWalkInto(dfa, seeds, asOf, &ws[i], nil)
			return fmt.Sprint(hits, trunc, err)
		})
	}
	for range 3 {
		nodes := make([]NodeID, rng.IntN(int(min(n, 24))+1))
		perm := rng.Perm(int(n))
		for i := range nodes {
			nodes[i] = NodeID(perm[i])
		}
		asOf := Day(rng.IntN(161) - 80)
		agree(fmt.Sprintf("SignedComponentsInto(%v)", nodes), func(i int, a Analyzer) any {
			res, err := a.SignedComponentsInto(nodes, 1<<1, 1<<2, asOf, &ss[i])
			return struct {
				R   SignedResult
				Err error
			}{cloneSignedResult(res), err}
		})
	}
	for range 10 {
		src, dst := randNode(), randNode()
		dir := Direction(rng.IntN(4)) // includes the zero (DirOut) default
		filter := analyzerFilters[rng.IntN(len(analyzerFilters))]
		for wi, w := range analyzerWeights {
			agree(fmt.Sprintf("ShortestPathInto(%d, %d, dir=%d, %+v, weight#%d)", src, dst, dir, filter, wi), func(i int, a Analyzer) any {
				path, cost, ok := a.ShortestPathInto(src, dst, dir, filter, w, &sps[i], nil)
				return fmt.Sprint(path, cost, ok)
			})
		}
	}
	for _, filter := range analyzerFilters {
		agree(fmt.Sprintf("StronglyConnectedComponentsInto(%+v)", filter), func(i int, a Analyzer) any {
			m, o := a.StronglyConnectedComponentsInto(filter, &cs[i], nil, nil)
			return fmt.Sprint(m, o)
		})
		agree(fmt.Sprintf("WeaklyConnectedComponentsInto(%+v)", filter), func(i int, a Analyzer) any {
			m, o := a.WeaklyConnectedComponentsInto(filter, &cs[i], nil, nil)
			return fmt.Sprint(m, o)
		})
	}
}

// TestAnalyzerShortestPathFacadeMatchesBruteForce pins the documented
// tie-break rule at the facade (weights receive facade Edges with Target set
// to the arrival node in both search directions).
func TestAnalyzerShortestPathFacadeMatchesBruteForce(t *testing.T) {
	for seed := range uint64(12) {
		f := buildAnalyzerFixture(t, seed, 6, 10)
		n := NodeID(f.overlay.NodeCount())
		var sp ShortestPathScratch
		for src := range n {
			for dst := range n {
				for _, dir := range analyzerDirs {
					for wi, w := range analyzerWeights {
						got, gc, gok := f.overlay.ShortestPathInto(src, dst, dir, EdgeFilter{}, w, &sp, nil)
						want, wc, wok := bruteForceFacadePath(f.sealed, src, dst, dir, w)
						if gok != wok || gc != wc || !slices.Equal(got, want) {
							t.Fatalf("seed=%d %d->%d dir=%d weight#%d: got (%v, %d, %v), brute force (%v, %d, %v)",
								seed, src, dst, dir, wi, got, gc, gok, want, wc, wok)
						}
					}
				}
			}
		}
	}
}

func bruteForceFacadePath(v View, src, dst NodeID, dir Direction, weight func(Edge) uint64) ([]NodeID, uint64, bool) {
	if src == dst {
		return []NodeID{src}, 0, true
	}
	n := v.NodeCount()
	var steps func(u NodeID) []Edge
	steps = func(u NodeID) []Edge {
		var out []Edge
		if dir&DirOut != 0 {
			out = v.OutEdgesInto(u, EdgeFilter{}, out)
		}
		if dir&DirIn != 0 {
			out = v.InEdgesInto(u, EdgeFilter{}, out)
		}
		return out
	}
	var best, cur []NodeID
	var bestW, bestH uint64
	found := false
	onPath := make([]bool, n)
	cur = append(cur, src)
	onPath[src] = true
	revLess := func(a, b []NodeID) bool {
		for i, j := len(a)-1, len(b)-1; i >= 0 && j >= 0; i, j = i-1, j-1 {
			if a[i] != b[j] {
				return a[i] < b[j]
			}
		}
		return len(a) < len(b)
	}
	var dfs func(u NodeID, w uint64)
	dfs = func(u NodeID, w uint64) {
		if u == dst {
			h := uint64(len(cur) - 1)
			if !found || w < bestW || (w == bestW && (h < bestH || (h == bestH && revLess(cur, best)))) {
				best, bestW, bestH, found = slices.Clone(cur), w, h, true
			}
			return
		}
		for _, e := range steps(u) {
			step := uint64(0)
			if weight != nil {
				step = weight(e)
			}
			if onPath[e.Target] || step >= math.MaxUint64-w {
				continue
			}
			onPath[e.Target] = true
			cur = append(cur, e.Target)
			dfs(e.Target, w+step)
			cur = cur[:len(cur)-1]
			onPath[e.Target] = false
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

func TestAnalyzerOfAndEmptyReader(t *testing.T) {
	f := buildAnalyzerFixture(t, 1, 10, 20)
	for _, tc := range []struct {
		v    View
		want Analyzer
	}{
		{f.sealed, f.sealed},
		{f.overlay, f.overlay},
		{f.memory, f.memory},
		{NewHandle(f.overlay), f.overlay},
		{NewHandle(NewHandle(f.memory)), f.memory},
		{NewHandle(nil), EmptyReader{}},
		{(*Handle)(nil), EmptyReader{}},
		{EmptyReader{Gen: 4}, EmptyReader{Gen: 4}},
	} {
		got, ok := AnalyzerOf(tc.v)
		if !ok || got != tc.want {
			t.Fatalf("AnalyzerOf(%T) = (%T %v, %v), want %T %v", tc.v, got, got, ok, tc.want, tc.want)
		}
	}
	if got, ok := AnalyzerOf(nil); ok || got != nil {
		t.Fatalf("AnalyzerOf(nil) = (%v, %v), want (nil, false)", got, ok)
	}

	var e EmptyReader
	if e.SubtreeContains(0, 0) {
		t.Fatal("EmptyReader.SubtreeContains = true")
	}
	if got := e.SubtreeUnionIntersectInto(0, 0, EdgeFilter{}, nil, []NodeID{7}); !slices.Equal(got, []NodeID{7}) {
		t.Fatalf("EmptyReader.SubtreeUnionIntersectInto = %v", got)
	}
	if got := e.TraverseTypedInto([]NodeID{0}, 3, DirBoth, EdgeFilter{}, nil, nil); len(got) != 0 {
		t.Fatalf("EmptyReader.TraverseTypedInto = %v", got)
	}
	var ps PPRScratch
	_ = f.sealed.PPRInto([]NodeID{0}, PPRConfig{TopK: 3}, &ps, nil)
	if got := e.PPRInto([]NodeID{0}, PPRConfig{TopK: 3}, &ps, nil); len(got) != 0 || ps.LastStats() != (PPRStats{}) {
		t.Fatalf("EmptyReader.PPRInto = %v stats=%+v", got, ps.LastStats())
	}
	if got := e.PushPPRInto([]NodeID{0}, PushPPRConfig{TopK: 3}, nil, nil); len(got) != 0 {
		t.Fatalf("EmptyReader.PushPPRInto = %v", got)
	}
	if _, _, err := e.TypedWalkInto(nil, nil, UnknownDay, nil, nil); !errors.Is(err, ErrInvalidDFA) {
		t.Fatalf("EmptyReader.TypedWalkInto(nil dfa) err = %v, want ErrInvalidDFA", err)
	}
	if hits, trunc, err := e.TypedWalkInto(analyzerWalkDFA(), nil, UnknownDay, nil, nil); err != nil || len(hits) != 0 || trunc != WalkTruncatedNone {
		t.Fatalf("EmptyReader.TypedWalkInto = (%v, %d, %v)", hits, trunc, err)
	}
	if res, err := e.SignedComponentsInto(nil, 1<<1, 1<<2, UnknownDay, nil); err != nil || len(res.Nodes) != 0 {
		t.Fatalf("EmptyReader.SignedComponentsInto(empty) = (%+v, %v)", res, err)
	}
	if _, err := e.SignedComponentsInto([]NodeID{0}, 1<<1, 1<<2, UnknownDay, nil); !errors.Is(err, ErrInvalidNodeID) {
		t.Fatalf("EmptyReader.SignedComponentsInto([0]) err = %v, want ErrInvalidNodeID", err)
	}
	if _, err := e.SignedComponentsInto(nil, 1<<1, 1<<1, UnknownDay, nil); !errors.Is(err, ErrInvalidSignedMasks) {
		t.Fatalf("EmptyReader.SignedComponentsInto(overlapping masks) err = %v, want ErrInvalidSignedMasks", err)
	}
	if p, c, ok := e.ShortestPathInto(0, 0, DirOut, EdgeFilter{}, nil, nil, []NodeID{5}); ok || c != 0 || !slices.Equal(p, []NodeID{5}) {
		t.Fatalf("EmptyReader.ShortestPathInto = (%v, %d, %v)", p, c, ok)
	}
	for name, fn := range map[string]func(EdgeFilter, *ComponentScratch, []NodeID, []uint32) ([]NodeID, []uint32){
		"SCC": e.StronglyConnectedComponentsInto,
		"WCC": e.WeaklyConnectedComponentsInto,
	} {
		if m, o := fn(EdgeFilter{}, nil, []NodeID{1}, []uint32{3}); !slices.Equal(m, []NodeID{1}) || !slices.Equal(o, []uint32{3, 0}) {
			t.Fatalf("EmptyReader %s = (%v, %v)", name, m, o)
		}
	}
}

func TestMemoryReaderLazySealLifecycle(t *testing.T) {
	var closes int
	mb := NewMemoryBuilder(3)
	for range 4 {
		if _, err := mb.AddNode(NodeMeta{}); err != nil {
			t.Fatal(err)
		}
	}
	for _, e := range [][2]NodeID{{0, 1}, {1, 2}, {2, 0}, {3, 3}} {
		if err := mb.AddEdge(e[0], Edge{Target: e[1], Span: InvalidSpanID, Type: 1}); err != nil {
			t.Fatal(err)
		}
	}
	if err := mb.SetOnClose(func() error { closes++; return nil }); err != nil {
		t.Fatal(err)
	}
	mr, err := mb.Build()
	if err != nil {
		t.Fatal(err)
	}
	// Concurrent first calls seal exactly once and agree.
	var wg sync.WaitGroup
	results := make([]string, 8)
	for i := range results {
		wg.Go(func() {
			var cs ComponentScratch
			m, o := mr.StronglyConnectedComponentsInto(EdgeFilter{}, &cs, nil, nil)
			results[i] = fmt.Sprint(m, o)
		})
	}
	wg.Wait()
	for _, r := range results {
		if r != "[0 1 2 3] [0 3 4]" {
			t.Fatalf("concurrent SCC = %q, want [0 1 2 3] [0 3 4]", r)
		}
	}
	sealed := mr.sealed
	if sealed == nil || sealed.Closed() {
		t.Fatal("sealed image missing after first algorithm call")
	}
	if err := mr.Close(); err != nil {
		t.Fatal(err)
	}
	if !sealed.Closed() || closes != 1 {
		t.Fatalf("after Close: sealed closed=%v onClose calls=%d, want true/1", sealed.Closed(), closes)
	}
	if err := mr.Close(); err != nil || closes != 1 {
		t.Fatalf("second Close = %v, onClose calls=%d", err, closes)
	}
	if m, o := mr.WeaklyConnectedComponentsInto(EdgeFilter{}, nil, nil, nil); len(m) != 0 || !slices.Equal(o, []uint32{0}) {
		t.Fatalf("WCC after Close = (%v, %v), want empty", m, o)
	}
	if mr.SubtreeContains(0, 0) {
		t.Fatal("SubtreeContains after Close = true")
	}

	// Closing before any algorithm call never seals.
	mb2 := NewMemoryBuilder(3)
	if _, err := mb2.AddNode(NodeMeta{}); err != nil {
		t.Fatal(err)
	}
	mr2, err := mb2.Build()
	if err != nil {
		t.Fatal(err)
	}
	_ = mr2.Close()
	if p, _, ok := mr2.ShortestPathInto(0, 0, DirOut, EdgeFilter{}, nil, nil, nil); ok || mr2.sealed != nil {
		t.Fatalf("ShortestPathInto after Close = (%v, %v), sealed=%v", p, ok, mr2.sealed)
	}
	if _, _, err := mr2.TypedWalkInto(analyzerWalkDFA(), []NodeID{0}, UnknownDay, nil, nil); err == nil {
		t.Fatal("TypedWalkInto after Close returned nil error")
	}
}

func TestMemoryBuilderMatchesVGraphBuilderRules(t *testing.T) {
	cases := []struct {
		name    string
		nodes   []TreeLink
		docOrds []uint32
		wantErr bool
	}{
		{"forest", []TreeLink{{Parent: InvalidNodeID, SubtreeEnd: 2}, {Parent: 0, SubtreeEnd: 1}, {Parent: 0, SubtreeEnd: 2}, {Parent: InvalidNodeID, SubtreeEnd: 3}}, nil, false},
		{"skip-level parent", []TreeLink{{Parent: InvalidNodeID, SubtreeEnd: 2}, {Parent: 0, SubtreeEnd: 2}, {Parent: 0, SubtreeEnd: 2}}, nil, true},
		{"root inside open subtree", []TreeLink{{Parent: InvalidNodeID, SubtreeEnd: 1}, {Parent: InvalidNodeID, SubtreeEnd: 1}}, nil, true},
		{"child escapes parent", []TreeLink{{Parent: InvalidNodeID, SubtreeEnd: 1}, {Parent: 0, SubtreeEnd: 2}, {Parent: InvalidNodeID, SubtreeEnd: 2}}, nil, true},
		{"subtree end out of range", []TreeLink{{Parent: InvalidNodeID, SubtreeEnd: 5}}, nil, true},
		{"self parent", []TreeLink{{Parent: InvalidNodeID, SubtreeEnd: 1}, {Parent: 1, SubtreeEnd: 1}}, nil, true},
		{"doc span within table", []TreeLink{{Parent: InvalidNodeID, SubtreeEnd: 0, DocSpanStart: 1, DocSpanCount: 2}}, []uint32{9, 8, 7}, false},
		{"doc span beyond table", []TreeLink{{Parent: InvalidNodeID, SubtreeEnd: 0, DocSpanStart: 2, DocSpanCount: 2}}, []uint32{9, 8, 7}, true},
		{"implicit doc span overflow", []TreeLink{{Parent: InvalidNodeID, SubtreeEnd: 0, DocSpanStart: math.MaxUint32, DocSpanCount: 1}}, nil, true},
	}
	for _, tc := range cases {
		mb := NewMemoryBuilder(1)
		vb := NewVGraphBuilder(1)
		for _, tr := range tc.nodes {
			if _, err := mb.AddNode(NodeMeta{Tree: tr}); err != nil {
				t.Fatal(err)
			}
			if _, err := vb.AddNode(NodeMeta{Tree: tr}); err != nil {
				t.Fatal(err)
			}
		}
		if err := mb.SetDocSpans(tc.docOrds); err != nil {
			t.Fatal(err)
		}
		if err := vb.SetDocSpans(tc.docOrds); err != nil {
			t.Fatal(err)
		}
		_, mErr := mb.Build()
		_, vErr := vb.SealBytes()
		if (mErr != nil) != tc.wantErr || (vErr != nil) != tc.wantErr {
			t.Fatalf("%s: MemoryBuilder err=%v, VGraphBuilder err=%v, wantErr=%v", tc.name, mErr, vErr, tc.wantErr)
		}
		if tc.wantErr && (!errors.Is(mErr, ErrInvalidTree) || !errors.Is(vErr, ErrInvalidTree)) {
			t.Fatalf("%s: errors %v / %v do not wrap ErrInvalidTree", tc.name, mErr, vErr)
		}
	}

	mb := NewMemoryBuilder(1)
	if _, err := mb.AddSpan(Span{StartByte: 5, EndByte: 4}); !errors.Is(err, ErrInvalidSpanID) {
		t.Fatalf("AddSpan(start > end) err = %v, want ErrInvalidSpanID", err)
	}
	if err := mb.SetColdRecord(0, []byte("x")); !errors.Is(err, ErrInvalidNodeID) {
		t.Fatalf("SetColdRecord(unknown node) err = %v, want ErrInvalidNodeID", err)
	}
}

func TestMemoryReaderColdDocSpansAndHashSeed(t *testing.T) {
	const seed = 0x1234
	mb := NewMemoryBuilder(5)
	vb := NewVGraphBuilder(5)
	for _, b := range []interface {
		SetHashSeed(uint64) error
		SetDocSpans([]uint32) error
	}{mb, vb} {
		if err := b.SetHashSeed(seed); err != nil {
			t.Fatal(err)
		}
		if err := b.SetDocSpans([]uint32{40, 41, 42, 43}); err != nil {
			t.Fatal(err)
		}
	}
	trees := []TreeLink{
		{Parent: InvalidNodeID, SubtreeEnd: 2, DocSpanStart: 0, DocSpanCount: 3},
		{Parent: 0, SubtreeEnd: 1, DocSpanStart: 1, DocSpanCount: 1},
		{Parent: 0, SubtreeEnd: 2},
	}
	for _, tr := range trees {
		if _, err := mb.AddNode(NodeMeta{Tree: tr}); err != nil {
			t.Fatal(err)
		}
		if _, err := vb.AddNode(NodeMeta{Tree: tr}); err != nil {
			t.Fatal(err)
		}
	}
	for _, rec := range []struct {
		id      NodeID
		payload string
	}{{0, "alpha"}, {2, "gamma"}, {2, ""}, {1, "beta"}} {
		if err := mb.SetColdRecord(rec.id, []byte(rec.payload)); err != nil {
			t.Fatal(err)
		}
		if err := vb.SetColdRecord(rec.id, []byte(rec.payload)); err != nil {
			t.Fatal(err)
		}
	}
	mr, err := mb.Build()
	if err != nil {
		t.Fatal(err)
	}
	defer mr.Close()
	raw, err := vb.SealBytes()
	if err != nil {
		t.Fatal(err)
	}
	vr, err := OpenVGraphBytes(raw)
	if err != nil {
		t.Fatal(err)
	}
	defer vr.Close()

	if mr.HashSeed() != seed || vr.HashSeed() != seed {
		t.Fatalf("HashSeed: memory %#x, sealed %#x, want %#x", mr.HashSeed(), vr.HashSeed(), seed)
	}
	if NewMemoryBuilder(0).hashSeed != defaultVGraphHashSeed(t) {
		t.Fatal("MemoryBuilder default hash seed differs from VGraphBuilder default")
	}
	for id := range NodeID(4) {
		mRec, mOK := mr.ColdRecordInto(id, nil)
		vRec, vOK := vr.ColdRecordInto(id, nil)
		if mOK != vOK || string(mRec) != string(vRec) {
			t.Fatalf("ColdRecordInto(%d): memory (%q, %v), sealed (%q, %v)", id, mRec, mOK, vRec, vOK)
		}
		if got, want := mr.DocSpansInto(id, nil), vr.DocSpansInto(id, nil); !slices.Equal(got, want) {
			t.Fatalf("DocSpansInto(%d): memory %v, sealed %v", id, got, want)
		}
		if got, want := mr.DocOrdsInto(id, nil), vr.DocOrdsInto(id, nil); !slices.Equal(got, want) {
			t.Fatalf("DocOrdsInto(%d): memory %v, sealed %v", id, got, want)
		}
	}
	// The lazily sealed image carries cold records, doc spans, and the seed.
	var cs ComponentScratch
	_, _ = mr.WeaklyConnectedComponentsInto(EdgeFilter{}, &cs, nil, nil)
	if mr.sealed.HashSeed() != seed {
		t.Fatalf("sealed image hash seed %#x, want %#x", mr.sealed.HashSeed(), seed)
	}
	for id := range NodeID(3) {
		got, _ := mr.sealed.ColdRecordInto(id, nil)
		want, _ := mr.ColdRecordInto(id, nil)
		if string(got) != string(want) || !slices.Equal(mr.sealed.DocOrdsInto(id, nil), mr.DocOrdsInto(id, nil)) {
			t.Fatalf("sealed image node %d diverges from MemoryReader", id)
		}
	}
}

func defaultVGraphHashSeed(t *testing.T) uint64 {
	t.Helper()
	raw, err := NewVGraphBuilder(0).SealBytes()
	if err != nil {
		t.Fatal(err)
	}
	r, err := OpenVGraphBytes(raw)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	return r.HashSeed()
}

// TestMemoryReaderSealCarriesFullContent seals a MemoryReader that uses every
// builder feature (payload-width edges, spans referenced by edges and
// hyperedges, hyperedges, cold records, doc spans, a hash seed, a nested tree)
// and requires the sealed image to equal a VGraphReader built by the same calls.
func TestMemoryReaderSealCarriesFullContent(t *testing.T) {
	type builder interface {
		SetHashSeed(uint64) error
		SetEdgePayloadWidth(EdgeType, uint8) error
		AddNode(NodeMeta) (NodeID, error)
		SetColdRecord(NodeID, []byte) error
		AddSpan(Span) (SpanID, error)
		AddEdgeWithPayload(NodeID, Edge, []byte) error
		AddHyper(HyperTuple) error
		SetDocSpans([]uint32) error
	}
	populate := func(b builder) {
		t.Helper()
		must := func(err error) {
			t.Helper()
			if err != nil {
				t.Fatal(err)
			}
		}
		must(b.SetHashSeed(0xabcdef))
		must(b.SetEdgePayloadWidth(2, 4))
		must(b.SetDocSpans([]uint32{10, 11, 12, 13, 14}))
		trees := []TreeLink{
			{Parent: InvalidNodeID, SubtreeEnd: 3, DocSpanStart: 0, DocSpanCount: 4},
			{Parent: 0, SubtreeEnd: 2, DocSpanStart: 1, DocSpanCount: 2},
			{Parent: 1, SubtreeEnd: 2},
			{Parent: 0, SubtreeEnd: 3, DocSpanStart: 3, DocSpanCount: 1},
			{Parent: InvalidNodeID, SubtreeEnd: 4},
		}
		for i, tr := range trees {
			_, err := b.AddNode(NodeMeta{KeyHash: uint64(100 + i), Kind: NodeKind(i), FromDay: Day(i * 3), ToDay: UnknownDay, Tree: tr})
			must(err)
		}
		must(b.SetColdRecord(1, []byte("cold-1")))
		must(b.SetColdRecord(4, []byte("cold-4")))
		s0, err := b.AddSpan(Span{DocOrd: 1, StartByte: 0, EndByte: 9})
		must(err)
		s1, err := b.AddSpan(Span{DocOrd: 2, StartByte: 4, EndByte: 4})
		must(err)
		edges := []struct {
			src     NodeID
			e       Edge
			payload []byte
		}{
			{0, Edge{Target: 1, Span: s0, Type: 1, Confidence: 9}, nil},
			{1, Edge{Target: 2, Span: InvalidSpanID, Type: 2, Confidence: 200}, []byte{1, 2, 3, 4}},
			{2, Edge{Target: 0, Span: s1, Type: 2, Confidence: 50}, []byte{5, 6, 7, 8}},
			{2, Edge{Target: 3, Span: InvalidSpanID, Type: 1}, nil},
			{3, Edge{Target: 3, Span: InvalidSpanID, Type: 3}, nil},
			{4, Edge{Target: 0, Span: s0, Type: 2, FromDay: -4}, []byte{9, 9, 9, 9}},
		}
		for _, ed := range edges {
			must(b.AddEdgeWithPayload(ed.src, ed.e, ed.payload))
		}
		must(b.AddHyper(HyperTuple{Context: 0, Subject: 1, Object: 2, Span: s1}))
		must(b.AddHyper(HyperTuple{Context: 3, Subject: 4, Object: 0, Span: InvalidSpanID}))
	}
	mb := NewMemoryBuilder(9)
	populate(mb)
	mr, err := mb.Build()
	if err != nil {
		t.Fatal(err)
	}
	defer mr.Close()
	vb := NewVGraphBuilder(9)
	populate(vb)
	raw, err := vb.SealBytes()
	if err != nil {
		t.Fatal(err)
	}
	vr, err := OpenVGraphBytes(raw)
	if err != nil {
		t.Fatal(err)
	}
	defer vr.Close()

	var cs ComponentScratch
	gotM, gotO := mr.StronglyConnectedComponentsInto(EdgeFilter{}, &cs, nil, nil)
	if mr.sealErr != nil || mr.sealed == nil {
		t.Fatalf("seal failed: %v", mr.sealErr)
	}
	wantM, wantO := vr.StronglyConnectedComponentsInto(EdgeFilter{}, &cs, nil, nil)
	if !slices.Equal(gotM, wantM) || !slices.Equal(gotO, wantO) {
		t.Fatalf("SCC: memory (%v, %v), sealed (%v, %v)", gotM, gotO, wantM, wantO)
	}
	sealed := mr.sealed
	if sealed.HashSeed() != vr.HashSeed() || sealed.Generation() != vr.Generation() ||
		sealed.NodeCount() != vr.NodeCount() || sealed.EdgeCount() != vr.EdgeCount() {
		t.Fatal("sealed image header differs from the VGraphReader")
	}
	type payloadEdge struct {
		E Edge
		P string
	}
	collect := func(r *VGraphReader, node NodeID, out bool) []payloadEdge {
		var got []payloadEdge
		fn := func(e Edge, p []byte) bool {
			got = append(got, payloadEdge{e, string(p)})
			return true
		}
		if out {
			r.ForEachOutWithPayload(node, AllEdgeTypesMask(), UnknownDay, fn)
		} else {
			r.ForEachInWithPayload(node, AllEdgeTypesMask(), UnknownDay, fn)
		}
		return got
	}
	for id := range NodeID(vr.NodeCount()) {
		for _, out := range []bool{true, false} {
			if got, want := collect(sealed, id, out), collect(vr, id, out); !reflect.DeepEqual(got, want) {
				t.Fatalf("node %d out=%v payload edges: sealed %v, want %v", id, out, got, want)
			}
		}
		gm, _ := sealed.NodeMeta(id)
		wm, _ := vr.NodeMeta(id)
		if gm != wm {
			t.Fatalf("node %d meta: sealed %+v, want %+v", id, gm, wm)
		}
		gc, _ := sealed.ColdRecordInto(id, nil)
		wc, _ := vr.ColdRecordInto(id, nil)
		if string(gc) != string(wc) {
			t.Fatalf("node %d cold: sealed %q, want %q", id, gc, wc)
		}
		if got, want := sealed.HyperByContextInto(id, HyperFilter{}, nil), vr.HyperByContextInto(id, HyperFilter{}, nil); !slices.Equal(got, want) {
			t.Fatalf("node %d hypers: sealed %v, want %v", id, got, want)
		}
		if got, want := sealed.DocOrdsInto(id, nil), vr.DocOrdsInto(id, nil); !slices.Equal(got, want) {
			t.Fatalf("node %d doc ords: sealed %v, want %v", id, got, want)
		}
	}
	for sp := range SpanID(3) {
		gs, gok := sealed.Span(sp)
		ws, wok := vr.Span(sp)
		if gs != ws || gok != wok {
			t.Fatalf("span %d: sealed (%+v, %v), want (%+v, %v)", sp, gs, gok, ws, wok)
		}
	}
}
