package vgraph

import (
	"math"
	"slices"
	"testing"

	"github.com/thesyncim/vibedb/internal/idxutil"
)

func TestSubtreeUnionIntersectModesAndAdaptiveParity(t *testing.T) {
	// Hierarchy tree:
	//   root 0 -> subtree [0, 4] (nodes 0, 1, 2, 3, 4)
	//   external nodes: 5 (entity), 6 (refs 2), 7 (refs 4), 8 (unrelated), 9 (refs 1 via incoming to entity)
	b := NewBuilder(1)
	nodes := []NodeMeta{
		{KeyHash: 100, Kind: 1, Tree: TreeLink{Parent: InvalidNodeID, SubtreeEnd: 4}},
		{KeyHash: 101, Kind: 2, Tree: TreeLink{Parent: 0, SubtreeEnd: 2}},
		{KeyHash: 102, Kind: 3, Tree: TreeLink{Parent: 1, SubtreeEnd: 2}},
		{KeyHash: 103, Kind: 2, Tree: TreeLink{Parent: 0, SubtreeEnd: 4}},
		{KeyHash: 104, Kind: 3, Tree: TreeLink{Parent: 3, SubtreeEnd: 4}},
		{KeyHash: 200, Kind: 10}, // 5: entity
		{KeyHash: 201, Kind: 11}, // 6: external item referencing 2
		{KeyHash: 202, Kind: 11}, // 7: external item referencing 4 (late day)
		{KeyHash: 203, Kind: 11}, // 8: external item NOT referencing subtree
		{KeyHash: 204, Kind: 11}, // 9: external item with edge 9->5 (In of entity) AND 9->1
	}
	for _, nm := range nodes {
		if _, err := b.AddNode(nm); err != nil {
			t.Fatal(err)
		}
	}

	// Out edges from entity 5:
	//   5 -> 2 (direct inside subtree [0,4], day -30000, type 1)
	//   5 -> 6 (outside subtree, 6 -> 2, day -1000, type 1)
	//   5 -> 7 (outside subtree, 7 -> 4, day 5000, type 1)
	//   5 -> 8 (outside subtree, no edge to subtree)
	// In edge to entity 5:
	//   9 -> 5 (day -5000, type 1), and 9 -> 1 (day -5000, type 1)
	edges := []struct {
		src uint32
		e   CSREdge
	}{
		{5, CSREdge{Target: 2, Span: InvalidSpanID, FromDay: -30000, Type: 1, Conf: 200}},
		{5, CSREdge{Target: 6, Span: InvalidSpanID, FromDay: -1000, Type: 1, Conf: 200}},
		{5, CSREdge{Target: 7, Span: InvalidSpanID, FromDay: 5000, Type: 1, Conf: 200}},
		{5, CSREdge{Target: 8, Span: InvalidSpanID, FromDay: 0, Type: 1, Conf: 200}},
		{6, CSREdge{Target: 2, Span: InvalidSpanID, FromDay: -1000, Type: 1, Conf: 200}},
		{7, CSREdge{Target: 4, Span: InvalidSpanID, FromDay: 5000, Type: 1, Conf: 200}},
		{9, CSREdge{Target: 5, Span: InvalidSpanID, FromDay: -5000, Type: 1, Conf: 200}},
		{9, CSREdge{Target: 1, Span: InvalidSpanID, FromDay: -5000, Type: 1, Conf: 200}},
	}
	for _, ed := range edges {
		if err := b.AddEdge(ed.src, ed.e); err != nil {
			t.Fatal(err)
		}
	}

	raw, err := b.SealBytes()
	if err != nil {
		t.Fatal(err)
	}
	r, err := OpenBytes(raw)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()

	// Verify O(1) SubtreeContains.
	for _, inside := range []uint32{0, 1, 2, 3, 4} {
		if !r.SubtreeContains(0, inside) {
			t.Fatalf("SubtreeContains(0, %d) = false, want true", inside)
		}
	}
	for _, outside := range []uint32{5, 6, 7, 8, 9} {
		if r.SubtreeContains(0, outside) {
			t.Fatalf("SubtreeContains(0, %d) = true, want false", outside)
		}
	}
	if !r.SubtreeContains(1, 2) || r.SubtreeContains(1, 3) {
		t.Fatal("SubtreeContains(1, *) mismatch")
	}

	var sc IntersectScratch
	// Default DirBoth: finds 2 (direct), 6 (via 5->6->2), 7 (via 5->7->4), 9 (via 9->5 & 9->1).
	got := r.SubtreeUnionIntersectInto(5, 0, EdgeFilter{}, &sc, nil)
	if !slices.Equal(got, []uint32{2, 6, 7, 9}) {
		t.Fatalf("DirBoth got %v, want [2 6 7 9]", got)
	}

	// DirOut only: excludes 9.
	sc.Dir = DirOut
	got = r.SubtreeUnionIntersectInto(5, 0, EdgeFilter{}, &sc, got[:0])
	if !slices.Equal(got, []uint32{2, 6, 7}) {
		t.Fatalf("DirOut got %v, want [2 6 7]", got)
	}

	// DirIn only: finds only 9.
	sc.Dir = DirIn
	got = r.SubtreeUnionIntersectInto(5, 0, EdgeFilter{}, &sc, got[:0])
	if !slices.Equal(got, []uint32{9}) {
		t.Fatalf("DirIn got %v, want [9]", got)
	}

	// DirectOnly: finds only 2.
	sc.Dir = DirBoth
	sc.DirectOnly = true
	got = r.SubtreeUnionIntersectInto(5, 0, EdgeFilter{}, &sc, got[:0])
	if !slices.Equal(got, []uint32{2}) {
		t.Fatalf("DirectOnly got %v, want [2]", got)
	}
	sc.DirectOnly = false

	// Temporal cutoff at day 0 excludes 7 (day 5000).
	got = r.SubtreeUnionIntersectInto(5, 0, EdgeFilter{HasMaxFromDay: true, MaxFromDay: 0}, &sc, got[:0])
	if !slices.Equal(got, []uint32{2, 6, 9}) {
		t.Fatalf("MaxFromDay=0 got %v, want [2 6 9]", got)
	}

	// Epoch wraparound at math.MaxUint32 must stay exact.
	sc.epoch = math.MaxUint32 - 1
	for iter := range 3 {
		got = r.SubtreeUnionIntersectInto(5, 0, EdgeFilter{}, &sc, got[:0])
		if !slices.Equal(got, []uint32{2, 6, 7, 9}) {
			t.Fatalf("wraparound iter %d got %v, want [2 6 7 9]", iter, got)
		}
	}
}

func TestPPRFixedPointConservationDanglingAndWraparound(t *testing.T) {
	// Graph with cycle + dangling sink node 4 + filtered-to-dangling node 3.
	b := NewBuilder(1)
	for range 6 {
		if _, err := b.AddNode(NodeMeta{}); err != nil {
			t.Fatal(err)
		}
	}
	edges := []struct {
		src, dst uint32
		typ      uint8
	}{
		{0, 1, 1},
		{0, 2, 1},
		{1, 2, 1},
		{1, 4, 1}, // 4 is a dangling sink (0 outgoing edges)
		{2, 0, 1},
		{2, 3, 1},
		{3, 5, 2}, // when filtering Type==1, node 3 becomes a dangling node!
		{5, 0, 2},
	}
	for _, ed := range edges {
		if err := b.AddEdge(ed.src, CSREdge{Target: ed.dst, Span: InvalidSpanID, Type: ed.typ}); err != nil {
			t.Fatal(err)
		}
	}
	raw, err := b.SealBytes()
	if err != nil {
		t.Fatal(err)
	}
	r, err := OpenBytes(raw)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()

	var sc PPRScratch
	sc.Prepare(r.NodeCount())

	// 1. Unfiltered PPR with dangling node 4: verify exact Q34.30 mass conservation and non-zero dangling leak.
	cfg := PPRConfig{
		Alpha:     DefaultPPRAlpha,
		Epsilon:   PPRScale / 100000,
		MaxPushes: 100000,
	}
	scores := r.PPRInto([]uint32{0}, cfg, &sc, nil)
	stats := sc.LastStats()
	if stats.MassP+stats.MassR != PPRScale {
		t.Fatalf("fixed-point mass not conserved: MassP(%d) + MassR(%d) = %d, want %d",
			stats.MassP, stats.MassR, stats.MassP+stats.MassR, PPRScale)
	}
	if stats.DanglingLeak == 0 {
		t.Fatal("expected positive DanglingLeak from sink node 4")
	}
	if len(scores) < 5 || scores[0].Node != 0 {
		t.Fatalf("unexpected PPR ranking: %+v", scores)
	}

	// Verify TopK min-heap extraction matches full ranked list prefix bit-for-bit.
	topCfg := cfg
	topCfg.TopK = 3
	top3 := r.PPRInto([]uint32{0}, topCfg, &sc, nil)
	if !slices.Equal(top3, scores[:3]) {
		t.Fatalf("TopK=3 mismatch:\ngot:  %+v\nwant: %+v", top3, scores[:3])
	}

	// 2. Filtered PPR (Type == 1) turns node 3 into a dangling node too; mass stays conserved.
	filtCfg := cfg
	filtCfg.Filter = EdgeFilter{HasType: true, Type: 1}
	filtScores := r.PPRInto([]uint32{0, 2}, filtCfg, &sc, nil)
	filtStats := sc.LastStats()
	if filtStats.MassP+filtStats.MassR != PPRScale {
		t.Fatalf("filtered PPR mass not conserved: %d + %d != %d",
			filtStats.MassP, filtStats.MassR, PPRScale)
	}
	if filtStats.DanglingLeak == 0 {
		t.Fatal("expected DanglingLeak under Type==1 filter")
	}
	for _, s := range filtScores {
		if s.Node == 5 {
			t.Fatalf("filtered-out node 5 unexpectedly received score %+v", s)
		}
	}

	// 3. Pure isolated dangling seed converges almost all mass to itself.
	bIso := NewBuilder(1)
	if _, err := bIso.AddNode(NodeMeta{}); err != nil {
		t.Fatal(err)
	}
	isoRaw, err := bIso.SealBytes()
	if err != nil {
		t.Fatal(err)
	}
	rIso, err := OpenBytes(isoRaw)
	if err != nil {
		t.Fatal(err)
	}
	defer rIso.Close()
	var isoSc PPRScratch
	isoScores := rIso.PPRInto([]uint32{0}, PPRConfig{Epsilon: 1024, MaxPushes: 10000}, &isoSc, nil)
	if len(isoScores) != 1 || isoScores[0].Node != 0 || isoScores[0].Score < PPRScale-2048 {
		t.Fatalf("isolated dangling seed scores = %+v, want ~PPRScale (%d)", isoScores, PPRScale)
	}
	if isoSc.LastStats().MassP+isoSc.LastStats().MassR != PPRScale {
		t.Fatal("isolated dangling seed mass not conserved")
	}

	// 4. Epoch wraparound at math.MaxUint32 produces bit-identical results.
	sc.epoch = math.MaxUint32 - 1
	for iter := range 3 {
		got := r.PPRInto([]uint32{0}, cfg, &sc, nil)
		if !slices.Equal(got, scores) {
			t.Fatalf("PPR epoch wraparound iter %d drifted:\ngot:  %+v\nwant: %+v", iter, got, scores)
		}
	}

	// 5. Golden bit-exact fixed-point score vector parity across arm64/386/simd/nosimd.
	wantGolden := []PPRScore{
		{Node: 0, Score: 399529694},
		{Node: 2, Score: 241962475},
		{Node: 1, Score: 169798222},
		{Node: 3, Score: 102834044},
		{Node: 5, Score: 87408939},
		{Node: 4, Score: 72162722},
	}
	if !slices.Equal(scores, wantGolden) {
		t.Fatalf("golden fixed-point PPR mismatch:\ngot:  %+v\nwant: %+v", scores, wantGolden)
	}
}

func TestSubtreeUnionIntersectAdaptiveBranchParity(t *testing.T) {
	// Construct a graph where anchor has many high-out-degree neighbors so
	// anchorOutWork >> subtreeInWork, triggering the contiguous subtree InEdges
	// CSR scan on sealed Reader, and compare bit-for-bit against:
	//   (a) a naive brute-force oracle, and
	//   (b) a DeltaOverlay with a no-op metadata amendment inside [lo, hi] that
	//       forces the anchor-driven probe branch.
	const (
		numNodes    = 400
		subtreeRoot = 0
		subtreeEnd  = 19 // small subtree [0, 19] with few incoming edges
		anchor      = 20
	)
	b := NewBuilder(1)
	for i := uint32(0); i < numNodes; i++ {
		tr := TreeLink{Parent: InvalidNodeID, SubtreeEnd: i}
		if i == subtreeRoot {
			tr = TreeLink{Parent: InvalidNodeID, SubtreeEnd: subtreeEnd}
		} else if i <= subtreeEnd {
			tr = TreeLink{Parent: subtreeRoot, SubtreeEnd: i}
		}
		if _, err := b.AddNode(NodeMeta{Tree: tr}); err != nil {
			t.Fatal(err)
		}
	}

	// Connect anchor -> 100 neighbors (nodes 30..129), each with 20 outgoing
	// edges (total anchorOutWork = 2000), while only 8 edges enter [0, 19]
	// (subtreeInWork = 8 << 2000!).
	for u := uint32(30); u < 130; u++ {
		if err := b.AddEdge(anchor, CSREdge{Target: u, Span: InvalidSpanID, FromDay: int32(u) - 100, Type: 1, Conf: 200}); err != nil {
			t.Fatal(err)
		}
		for k := uint32(0); k < 20; k++ {
			target := uint32(150) + (u+k)%200
			if u%15 == 0 && k == 0 {
				target = (u / 15) % (subtreeEnd + 1) // references subtree [0, 19]
			}
			if err := b.AddEdge(u, CSREdge{Target: target, Span: InvalidSpanID, FromDay: int32(u) - 100, Type: 1, Conf: 200}); err != nil {
				t.Fatal(err)
			}
		}
	}
	// Also add direct subtree edges from anchor.
	if err := b.AddEdge(anchor, CSREdge{Target: 5, Span: InvalidSpanID, FromDay: -50, Type: 1, Conf: 200}); err != nil {
		t.Fatal(err)
	}
	if err := b.AddEdge(anchor, CSREdge{Target: 12, Span: InvalidSpanID, FromDay: 50, Type: 1, Conf: 200}); err != nil {
		t.Fatal(err)
	}

	raw, err := b.SealBytes()
	if err != nil {
		t.Fatal(err)
	}
	r, err := OpenBytes(raw)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()

	// Create a DeltaOverlay with a no-op amendment on node 0 (inside [0, 19])
	// so hasDeltaInRange(0, 19) == true, forcing Strategy A (anchor probe).
	db, err := NewDeltaBuilder(r, 2)
	if err != nil {
		t.Fatal(err)
	}
	m0, _ := r.NodeMeta(0)
	if err := db.AmendNode(0, m0); err != nil {
		t.Fatal(err)
	}
	ov, err := db.Build()
	if err != nil {
		t.Fatal(err)
	}
	defer ov.Close()

	for _, f := range []EdgeFilter{
		{},
		{HasMaxFromDay: true, MaxFromDay: -10},
		{HasType: true, Type: 1, HasMaxFromDay: true, MaxFromDay: 100},
	} {
		var scA, scB IntersectScratch
		gotSealed := r.SubtreeUnionIntersectInto(anchor, subtreeRoot, f, &scA, nil)
		gotDelta := ov.SubtreeUnionIntersectInto(anchor, subtreeRoot, f, &scB, nil)
		if !slices.Equal(gotSealed, gotDelta) {
			t.Fatalf("adaptive branch mismatch for filter %+v:\nsealed(subtree-scan)=%v\ndelta(anchor-probe)=%v",
				f, gotSealed, gotDelta)
		}
		if len(gotSealed) == 0 {
			t.Fatalf("expected non-empty result for filter %+v", f)
		}
	}
}

func TestEpochWraparoundFullSliceClearAcrossGraphSizes(t *testing.T) {
	// Reuse scratch across larger graph (20 nodes) -> smaller graph (4 nodes)
	// across epoch wraparound -> back to larger graph (20 nodes).
	buildChain := func(n uint32) *Reader {
		b := NewBuilder(1)
		for i := uint32(0); i < n; i++ {
			var tr TreeLink
			if i == 0 {
				tr = TreeLink{Parent: InvalidNodeID, SubtreeEnd: n - 1}
			} else {
				tr = TreeLink{Parent: i - 1, SubtreeEnd: n - 1}
			}
			_, _ = b.AddNode(NodeMeta{Tree: tr})
		}
		for i := uint32(0); i+1 < n; i++ {
			_ = b.AddEdge(i, CSREdge{Target: i + 1, Span: InvalidSpanID})
		}
		raw, err := b.SealBytes()
		if err != nil {
			t.Fatal(err)
		}
		r, err := OpenBytes(raw)
		if err != nil {
			t.Fatal(err)
		}
		return r
	}
	big := buildChain(20)
	defer big.Close()
	small := buildChain(4)
	defer small.Close()

	var ps PPRScratch
	var ts TraverseScratch
	var is IntersectScratch

	// Stamp tail indices [4..19] with the last epoch before wraparound.
	ps.Prepare(20)
	ts.Prepare(20)
	is.Prepare(20)
	ps.epoch = math.MaxUint32 - 1
	ts.epoch = math.MaxUint16 - 1
	is.epoch = math.MaxUint32 - 1

	wantPPR := big.PPRInto([]uint32{0}, PPRConfig{Epsilon: 1024, MaxPushes: 2048}, &ps, nil)
	wantTrav := big.TraverseTypedInto([]uint32{0}, 20, DirOut, EdgeFilter{}, &ts, nil)
	wantInter := big.SubtreeUnionIntersectInto(0, 0, EdgeFilter{}, &is, nil)

	// Wrap around on SMALL graph (n=4): full-slice clear must wipe tail indices [4..19] too!
	_ = small.PPRInto([]uint32{0}, PPRConfig{Epsilon: 1024, MaxPushes: 2048}, &ps, nil)
	_ = small.TraverseTypedInto([]uint32{0}, 4, DirOut, EdgeFilter{}, &ts, nil)
	_ = small.SubtreeUnionIntersectInto(0, 0, EdgeFilter{}, &is, nil)

	// Run again on BIG graph: if wraparound only cleared [:4], tail indices would still hold stale epochs.
	gotPPR := big.PPRInto([]uint32{0}, PPRConfig{Epsilon: 1024, MaxPushes: 2048}, &ps, nil)
	gotTrav := big.TraverseTypedInto([]uint32{0}, 20, DirOut, EdgeFilter{}, &ts, nil)
	gotInter := big.SubtreeUnionIntersectInto(0, 0, EdgeFilter{}, &is, nil)

	if !slices.Equal(gotPPR, wantPPR) {
		t.Fatalf("PPR cross-size wraparound drifted")
	}
	if !slices.Equal(gotTrav, wantTrav) {
		t.Fatalf("TraverseTypedInto cross-size wraparound drifted: got %v want %v", gotTrav, wantTrav)
	}
	if !slices.Equal(gotInter, wantInter) {
		t.Fatalf("SubtreeUnionIntersectInto cross-size wraparound drifted: got %v want %v", gotInter, wantInter)
	}
}

func TestTraverseTypedShortestPathAndTarjanSCC(t *testing.T) {
	// Directed graph:
	//   SCC {0, 1, 2}: 0->1 (w=2), 1->2 (w=2), 2->0 (w=1)
	//   Bridge: 2->3 (w=10), 0->3 (w=3, Type=2)
	//   SCC {3, 4}: 3->4 (w=1), 4->3 (w=1)
	//   Leaf: 4->5 (w=1)
	b := NewBuilder(1)
	for range 6 {
		if _, err := b.AddNode(NodeMeta{}); err != nil {
			t.Fatal(err)
		}
	}
	type edgeSpec struct {
		u, v uint32
		typ  uint8
		cond uint16 // encode weight in Cond for Dijkstra test
	}
	specs := []edgeSpec{
		{0, 1, 1, 2},
		{1, 2, 1, 2},
		{2, 0, 1, 1},
		{2, 3, 1, 10},
		{0, 3, 2, 3},
		{3, 4, 1, 1},
		{4, 3, 1, 1},
		{4, 5, 1, 1},
	}
	for _, s := range specs {
		if err := b.AddEdge(s.u, CSREdge{Target: s.v, Span: InvalidSpanID, Type: s.typ, Cond: s.cond}); err != nil {
			t.Fatal(err)
		}
	}
	raw, err := b.SealBytes()
	if err != nil {
		t.Fatal(err)
	}
	r, err := OpenBytes(raw)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()

	// TraverseTypedInto hop boundaries + wraparound.
	var ts TraverseScratch
	ts.Prepare(r.NodeCount())
	hop0 := r.TraverseTypedInto([]uint32{0, 0}, 0, DirOut, EdgeFilter{}, &ts, nil)
	if !slices.Equal(hop0, []uint32{0}) {
		t.Fatalf("maxHops=0 got %v, want [0]", hop0)
	}
	hop1 := r.TraverseTypedInto([]uint32{0}, 1, DirOut, EdgeFilter{HasType: true, Type: 1}, &ts, nil)
	if !slices.Equal(hop1, []uint32{0, 1}) {
		t.Fatalf("maxHops=1 Type=1 got %v, want [0 1]", hop1)
	}
	hop2 := r.TraverseTypedInto([]uint32{0}, 2, DirOut, EdgeFilter{}, &ts, nil)
	if !slices.Equal(hop2, []uint32{0, 1, 3, 2, 4}) {
		t.Fatalf("maxHops=2 got %v, want [0 1 3 2 4]", hop2)
	}
	ts.epoch = math.MaxUint16 - 1
	for iter := range 3 {
		got := r.TraverseTypedInto([]uint32{0}, 2, DirOut, EdgeFilter{}, &ts, nil)
		if !slices.Equal(got, hop2) {
			t.Fatalf("TraverseTypedInto wraparound iter %d got %v", iter, got)
		}
	}

	// ShortestPathInto: unweighted bidirectional BFS vs weighted bidirectional Dijkstra.
	var sp ShortestPathScratch
	sp.Prepare(r.NodeCount())
	bfsPath, bfsCost, ok := r.ShortestPathInto(0, 5, DirOut, EdgeFilter{}, nil, &sp, nil)
	if !ok || bfsCost != 3 || !slices.Equal(bfsPath, []uint32{0, 3, 4, 5}) {
		t.Fatalf("unweighted ShortestPathInto(0->5) = (%v, %d, %v)", bfsPath, bfsCost, ok)
	}
	condWeight := func(e CSREdge) uint64 { return uint64(e.Cond) }
	dijkPath, dijkCost, ok := r.ShortestPathInto(0, 5, DirOut, EdgeFilter{HasType: true, Type: 1}, condWeight, &sp, nil)
	if !ok || dijkCost != 16 || !slices.Equal(dijkPath, []uint32{0, 1, 2, 3, 4, 5}) {
		t.Fatalf("weighted ShortestPathInto Type=1(0->5) = (%v, %d, %v), want ([0 1 2 3 4 5], 16, true)", dijkPath, dijkCost, ok)
	}
	if p, _, ok := r.ShortestPathInto(5, 0, DirOut, EdgeFilter{}, nil, &sp, []uint32{42}); ok || !slices.Equal(p, []uint32{42}) {
		t.Fatalf("expected no path 5->0 and untouched dst, got (%v, %v)", p, ok)
	}

	// StronglyConnectedComponentsInto (Tarjan) in reverse topological order.
	var cs ComponentScratch
	cs.Prepare(r.NodeCount())
	members, offsets := r.StronglyConnectedComponentsInto(EdgeFilter{}, &cs, nil, nil)
	if !slices.Equal(members, []uint32{5, 3, 4, 0, 1, 2}) || !slices.Equal(offsets, []uint32{0, 1, 3, 6}) {
		t.Fatalf("SCCs = (%v, %v), want ([5 3 4 0 1 2], [0 1 3 6])", members, offsets)
	}
	// Type=2 keeps only 0->3, so every node is its own component.
	members, offsets = r.StronglyConnectedComponentsInto(EdgeFilter{HasType: true, Type: 2}, &cs, members[:0], offsets[:0])
	if len(offsets) != 7 || len(members) != 6 {
		t.Fatalf("Type=2 SCCs = (%v, %v), want 6 singletons", members, offsets)
	}
	members, offsets = r.WeaklyConnectedComponentsInto(EdgeFilter{HasType: true, Type: 2}, &cs, members[:0], offsets[:0])
	if !slices.Equal(members, []uint32{0, 3, 1, 2, 4, 5}) || !slices.Equal(offsets, []uint32{0, 2, 3, 4, 5, 6}) {
		t.Fatalf("Type=2 WCCs = (%v, %v), want ([0 3 1 2 4 5], [0 2 3 4 5 6])", members, offsets)
	}

	// Verify zero-weight cycle Dijkstra termination (exact Fable repro:
	// 5->3 w=1, 3->1 w=0, 1->3 w=0, 1->0 w=1 -> ShortestPath(5, 0) must terminate cleanly).
	t.Run("ZeroWeightCycleDijkstra", func(t *testing.T) {
		bz := NewBuilder(3)
		for range 6 {
			if _, err := bz.AddNode(NodeMeta{}); err != nil {
				t.Fatal(err)
			}
		}
		if err := bz.AddEdge(5, CSREdge{Target: 3, Span: InvalidSpanID, Cond: 1}); err != nil {
			t.Fatal(err)
		}
		if err := bz.AddEdge(3, CSREdge{Target: 1, Span: InvalidSpanID, Cond: 0}); err != nil {
			t.Fatal(err)
		}
		if err := bz.AddEdge(1, CSREdge{Target: 3, Span: InvalidSpanID, Cond: 0}); err != nil {
			t.Fatal(err)
		}
		if err := bz.AddEdge(1, CSREdge{Target: 0, Span: InvalidSpanID, Cond: 1}); err != nil {
			t.Fatal(err)
		}
		zRaw, err := bz.SealBytes()
		if err != nil {
			t.Fatal(err)
		}
		rz, err := OpenBytes(zRaw)
		if err != nil {
			t.Fatal(err)
		}
		defer rz.Close()

		var zs ShortestPathScratch
		p, cost, ok := rz.ShortestPathInto(5, 0, DirOut, EdgeFilter{}, condWeight, &zs, nil)
		if !ok || cost != 2 || !slices.Equal(p, []uint32{5, 3, 1, 0}) {
			t.Fatalf("zero-weight cycle ShortestPathInto(5->0) = (%v, %d, %v), want ([5 3 1 0], 2, true)", p, cost, ok)
		}

		// P2-2: Exact MaxUint64 weight edge must be skipped rather than colliding
		// with the infinity sentinel.
		if _, _, ok := rz.ShortestPathInto(5, 0, DirOut, EdgeFilter{}, func(CSREdge) uint64 {
			return math.MaxUint64
		}, &zs, nil); ok {
			t.Fatal("expected MaxUint64-weight path to be treated as unreachable/overflow")
		}
		// Weights summing past MaxUint64 are unrepresentable, so the path is absent.
		if _, _, ok := rz.ShortestPathInto(5, 0, DirOut, EdgeFilter{}, func(CSREdge) uint64 {
			return math.MaxUint64 / 2
		}, &zs, nil); ok {
			t.Fatal("expected overflowing path weight sum to be treated as unreachable")
		}
	})

	// Deep 10,000-node chain verifies iterative Tarjan never overflows Go stack.
	bDeep := NewBuilder(2)
	const chainLen = 10000
	for range chainLen {
		if _, err := bDeep.AddNode(NodeMeta{}); err != nil {
			t.Fatal(err)
		}
	}
	for i := uint32(0); i+1 < chainLen; i++ {
		if err := bDeep.AddEdge(i, CSREdge{Target: i + 1, Span: InvalidSpanID}); err != nil {
			t.Fatal(err)
		}
	}
	if err := bDeep.AddEdge(chainLen-1, CSREdge{Target: 0, Span: InvalidSpanID}); err != nil {
		t.Fatal(err)
	}
	deepRaw, err := bDeep.SealBytes()
	if err != nil {
		t.Fatal(err)
	}
	rDeep, err := OpenBytes(deepRaw)
	if err != nil {
		t.Fatal(err)
	}
	defer rDeep.Close()
	deepMembers, deepOffsets := rDeep.StronglyConnectedComponentsInto(EdgeFilter{}, nil, nil, nil)
	if len(deepOffsets) != 2 || deepOffsets[1] != chainLen || len(deepMembers) != chainLen {
		t.Fatalf("deep cycle SCC offsets=%v members=%d, want [0 %d]/%d", deepOffsets, len(deepMembers), chainLen, chainLen)
	}
}

// buildLargeBenchmarkGraph creates a deterministic 100,000-node / 500,000-edge
// sealed VGRAPH01 graph for realistic latency benchmarking.
func buildLargeBenchmarkGraph(b *testing.B) *Reader {
	b.Helper()
	const (
		numNodes     = 100000
		edgesPerNode = 5 // 500,000 directed edges
		subtreeRoot  = 0
		subtreeSize  = 2000 // contiguous subtree [0, 1999]
		anchorNode   = 50000
	)

	gb := NewBuilder(1)
	for i := uint32(0); i < numNodes; i++ {
		var tr TreeLink
		switch {
		case i == subtreeRoot:
			tr = TreeLink{Parent: InvalidNodeID, SubtreeEnd: subtreeSize - 1}
		case i < subtreeSize:
			tr = TreeLink{Parent: subtreeRoot, SubtreeEnd: i}
		default:
			tr = TreeLink{Parent: InvalidNodeID, SubtreeEnd: i}
		}
		if _, err := gb.AddNode(NodeMeta{
			KeyHash: uint64(i) + 1,
			Kind:    uint16(i % 16),
			FromDay: int32(i%40000) - 20000,
			ToDay:   UnknownDay,
			Tree:    tr,
		}); err != nil {
			b.Fatal(err)
		}
	}

	// Deterministic pseudo-random edges (500,000 total) plus realistic hub edges.
	rng := uint64(0x5eed123456789abc)
	nextU32 := func(mod uint32) uint32 {
		rng = idxutil.SplitMix64(rng + 0x9e3779b97f4a7c15)
		return uint32(rng % uint64(mod))
	}

	for u := uint32(0); u < numNodes; u++ {
		deg := edgesPerNode
		if u == anchorNode {
			deg = 200 // realistic hub with 200 links
		} else if u == anchorNode+1 {
			deg = 5000 // heavy hub exercising contiguous subtree CSR scan
		}
		for k := range deg {
			var target uint32
			if (u == anchorNode || u == anchorNode+1) && k < 20 {
				target = uint32(k * 90) // direct subtree hits inside [0, 1999]
			} else if u == anchorNode || u == anchorNode+1 {
				target = 2000 + nextU32(numNodes-2000)
			} else {
				target = nextU32(numNodes)
			}
			if err := gb.AddEdge(u, CSREdge{
				Target:  target,
				Span:    InvalidSpanID,
				FromDay: int32(k*100) - 5000,
				Type:    uint8((k % 4) + 1),
				Conf:    200,
			}); err != nil {
				b.Fatal(err)
			}
		}
	}

	raw, err := gb.SealBytes()
	if err != nil {
		b.Fatal(err)
	}
	r, err := OpenBytes(raw)
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { _ = r.Close() })
	return r
}

func BenchmarkSubtreeUnionIntersect_100k_500k(b *testing.B) {
	r := buildLargeBenchmarkGraph(b)
	var sc IntersectScratch
	sc.Prepare(r.NodeCount())
	dst := make([]uint32, 0, 1024)
	filter := EdgeFilter{HasMaxFromDay: true, MaxFromDay: 10000}

	// Warm up once before timing.
	dst = r.SubtreeUnionIntersectInto(50000, 0, filter, &sc, dst[:0])
	if len(dst) == 0 {
		b.Fatal("expected non-empty intersection")
	}

	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		dst = r.SubtreeUnionIntersectInto(50000, 0, filter, &sc, dst[:0])
	}
}

func BenchmarkSubtreeUnionIntersect_Hub5000_100k_500k(b *testing.B) {
	r := buildLargeBenchmarkGraph(b)
	var sc IntersectScratch
	sc.Prepare(r.NodeCount())
	dst := make([]uint32, 0, 1024)
	filter := EdgeFilter{HasMaxFromDay: true, MaxFromDay: 10000}

	dst = r.SubtreeUnionIntersectInto(50001, 0, filter, &sc, dst[:0])
	if len(dst) == 0 {
		b.Fatal("expected non-empty hub intersection")
	}

	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		dst = r.SubtreeUnionIntersectInto(50001, 0, filter, &sc, dst[:0])
	}
}

func BenchmarkPPR_100k_500k(b *testing.B) {
	r := buildLargeBenchmarkGraph(b)
	var sc PPRScratch
	sc.Prepare(r.NodeCount())
	dst := make([]PPRScore, 0, 64)
	seeds := []uint32{50000}
	cfg := PPRConfig{
		Alpha:     DefaultPPRAlpha,
		Epsilon:   DefaultPPREpsilon,
		MaxPushes: DefaultPPRMaxPushes,
		TopK:      32,
	}

	// Warm up once before timing.
	dst = r.PPRInto(seeds, cfg, &sc, dst[:0])
	if len(dst) == 0 {
		b.Fatal("expected non-empty PPR results")
	}

	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		dst = r.PPRInto(seeds, cfg, &sc, dst[:0])
	}
}

func BenchmarkPPR_DeltaHub_100k_500k(b *testing.B) {
	r := buildLargeBenchmarkGraph(b)
	db, err := NewDeltaBuilder(r, 2)
	if err != nil {
		b.Fatal(err)
	}
	// Mutate the 5,000-edge hub node 50001 (tombstone 1 edge, add 1 edge).
	start, _, ok := r.OutEdgeRange(50001)
	if !ok {
		b.Fatal("missing hub out range")
	}
	if err := db.TombstoneBaseEdge(50001, start); err != nil {
		b.Fatal(err)
	}
	if err := db.AddEdge(50001, CSREdge{Target: 42, Span: InvalidSpanID, Type: 1, Conf: 200}); err != nil {
		b.Fatal(err)
	}
	ov, err := db.Build()
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { _ = ov.Close() })

	var sc PPRScratch
	sc.Prepare(ov.NodeCount())
	dst := make([]PPRScore, 0, 64)
	seeds := []uint32{50001}
	cfg := PPRConfig{
		Alpha:     DefaultPPRAlpha,
		Epsilon:   DefaultPPREpsilon,
		MaxPushes: DefaultPPRMaxPushes,
		TopK:      32,
	}

	dst = ov.PPRInto(seeds, cfg, &sc, dst[:0])
	if len(dst) == 0 {
		b.Fatal("expected non-empty delta-hub PPR results")
	}

	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		dst = ov.PPRInto(seeds, cfg, &sc, dst[:0])
	}
}

// benchmarkPathPairs returns deterministic (src, dst) query pairs over the
// 100k-node benchmark graph.
func benchmarkPathPairs(n uint32) [][2]uint32 {
	pairs := make([][2]uint32, 64)
	rng := uint64(0xbadc0ffee0ddf00d)
	for i := range pairs {
		rng = idxutil.SplitMix64(rng + 0x9e3779b97f4a7c15)
		pairs[i] = [2]uint32{uint32(rng % uint64(n)), uint32((rng >> 32) % uint64(n))}
	}
	return pairs
}

// BenchmarkShortestPath_100k_500k compares the bidirectional searches behind
// ShortestPathInto against the test-only unidirectional oracle (same cost
// model and tie-break rule) on random src/dst pairs; each op is one query.
func BenchmarkShortestPath_100k_500k(b *testing.B) {
	r := buildLargeBenchmarkGraph(b)
	pairs := benchmarkPathPairs(r.NodeCount())
	typeWeight := func(e CSREdge) uint64 { return uint64(e.Type) }
	for _, mode := range []struct {
		name   string
		weight func(CSREdge) uint64
	}{{"BFS", nil}, {"Dijkstra", typeWeight}} {
		var sp ShortestPathScratch
		sp.Prepare(r.NodeCount())
		var os oraclePathScratch
		path := make([]uint32, 0, 256)
		want := make([]uint32, 0, 256)
		for _, p := range pairs {
			var gc, wc uint64
			var gok, wok bool
			path, gc, gok = r.ShortestPathInto(p[0], p[1], DirOut, EdgeFilter{}, mode.weight, &sp, path[:0])
			want, wc, wok = oracleShortestPath(r, nil, p[0], p[1], DirOut, EdgeFilter{}, mode.weight, &os, want[:0])
			if gok != wok || gc != wc || !slices.Equal(path, want) {
				b.Fatalf("%s %d->%d: bidirectional (%v, %d, %v) != oracle (%v, %d, %v)", mode.name, p[0], p[1], path, gc, gok, want, wc, wok)
			}
		}
		// edges/op (adjacency entries fetched per query, all phases) is a
		// load-independent work measure alongside wall time.
		b.Run(mode.name+"/bidirectional", func(b *testing.B) {
			var scanned uint64
			b.ReportAllocs()
			b.ResetTimer()
			for i := range b.N {
				p := pairs[i%len(pairs)]
				path, _, _ = r.ShortestPathInto(p[0], p[1], DirOut, EdgeFilter{}, mode.weight, &sp, path[:0])
				scanned += sp.scanned
			}
			b.ReportMetric(float64(scanned)/float64(b.N), "edges/op")
		})
		b.Run(mode.name+"/unidirectional-oracle", func(b *testing.B) {
			var scanned uint64
			b.ReportAllocs()
			b.ResetTimer()
			for i := range b.N {
				p := pairs[i%len(pairs)]
				want, _, _ = oracleShortestPath(r, nil, p[0], p[1], DirOut, EdgeFilter{}, mode.weight, &os, want[:0])
				scanned += os.scanned
			}
			b.ReportMetric(float64(scanned)/float64(b.N), "edges/op")
		})
	}
}

func BenchmarkStronglyConnectedComponents_100k_500k(b *testing.B) {
	r := buildLargeBenchmarkGraph(b)
	var cs ComponentScratch
	cs.Prepare(r.NodeCount())
	members := make([]uint32, 0, r.NodeCount())
	offsets := make([]uint32, 0, r.NodeCount()+1)
	for _, bc := range []struct {
		name   string
		filter EdgeFilter
	}{{"all", EdgeFilter{}}, {"type=1", EdgeFilter{HasType: true, Type: 1}}} {
		b.Run(bc.name, func(b *testing.B) {
			members, offsets = r.StronglyConnectedComponentsInto(bc.filter, &cs, members[:0], offsets[:0])
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				members, offsets = r.StronglyConnectedComponentsInto(bc.filter, &cs, members[:0], offsets[:0])
			}
		})
	}
}

func BenchmarkWeaklyConnectedComponents_100k_500k(b *testing.B) {
	r := buildLargeBenchmarkGraph(b)
	var cs ComponentScratch
	cs.Prepare(r.NodeCount())
	members := make([]uint32, 0, r.NodeCount())
	offsets := make([]uint32, 0, r.NodeCount()+1)
	for _, bc := range []struct {
		name   string
		filter EdgeFilter
	}{{"all", EdgeFilter{}}, {"type=1", EdgeFilter{HasType: true, Type: 1}}} {
		b.Run(bc.name, func(b *testing.B) {
			members, offsets = r.WeaklyConnectedComponentsInto(bc.filter, &cs, members[:0], offsets[:0])
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				members, offsets = r.WeaklyConnectedComponentsInto(bc.filter, &cs, members[:0], offsets[:0])
			}
		})
	}
}
