//go:build !race

package graph

import (
	"runtime"
	"runtime/debug"
	"testing"
)

// assertGraphZeroAlloc requires fn to allocate nothing: 0 allocs/op from
// testing.AllocsPerRun, then a window of runs calls with zero process-wide heap
// mallocs. The window runs on one P with GC disabled, and is retried up to
// three times, because the runtime itself occasionally mallocs outside fn (for
// example when it starts an OS thread); an fn that allocates on any call can
// never produce a clean window.
func assertGraphZeroAlloc(t *testing.T, name string, runs int, fn func()) {
	t.Helper()
	fn()

	allocs := testing.AllocsPerRun(runs, fn)
	if allocs != 0 {
		t.Fatalf("%s allocated %v allocs/op, want 0", name, allocs)
	}

	prev := runtime.GOMAXPROCS(1)
	defer runtime.GOMAXPROCS(prev)
	prevGC := debug.SetGCPercent(-1)
	defer debug.SetGCPercent(prevGC)
	var delta uint64
	for range 3 {
		var before, after runtime.MemStats
		runtime.ReadMemStats(&before)
		for range runs {
			fn()
		}
		runtime.ReadMemStats(&after)
		if delta = after.Mallocs - before.Mallocs; delta == 0 {
			return
		}
		runtime.Gosched()
	}
	t.Fatalf("%s caused %d total heap mallocs across %d runs, want 0", name, delta, runs)
}

func TestVGraphAndDeltaHotPathsZeroAlloc(t *testing.T) {
	const seed uint64 = 0xfeedfacecafebeef
	vb := NewVGraphBuilder(1)
	if err := vb.SetHashSeed(seed); err != nil {
		t.Fatal(err)
	}
	sp0, err := vb.AddSpan(Span{DocOrd: 7, StartByte: 0, EndByte: 24})
	if err != nil {
		t.Fatal(err)
	}
	k0 := HashKey(seed, []byte("n0"))
	k1 := HashKey(seed, []byte("n1"))
	k2 := HashKey(seed, []byte("n2"))
	k3 := HashKey(seed, []byte("n3"))

	n0, err := vb.AddNode(NodeMeta{
		KeyHash: k0, Kind: 1, FromDay: -30000, ToDay: UnknownDay,
		Tree: TreeLink{Parent: InvalidNodeID, SubtreeEnd: 1, DocSpanStart: 0, DocSpanCount: 2},
	})
	if err != nil {
		t.Fatal(err)
	}
	n1, err := vb.AddNode(NodeMeta{
		KeyHash: k1, Kind: 2, FromDay: -1461, ToDay: UnknownDay,
		Tree: TreeLink{Parent: n0, SubtreeEnd: 1, DocSpanStart: 1, DocSpanCount: 1},
	})
	if err != nil {
		t.Fatal(err)
	}
	n2, err := vb.AddNode(NodeMeta{KeyHash: k2, Kind: 3, FromDay: 0, ToDay: UnknownDay})
	if err != nil {
		t.Fatal(err)
	}
	n3, err := vb.AddNode(NodeMeta{KeyHash: k3, Kind: 4, FromDay: 100, ToDay: UnknownDay})
	if err != nil {
		t.Fatal(err)
	}
	if err := vb.AddEdge(n0, Edge{Target: n1, Span: sp0, FromDay: -30000, Type: 2, Confidence: 200}); err != nil {
		t.Fatal(err)
	}
	if err := vb.AddEdge(n2, Edge{Target: n1, Span: sp0, FromDay: -1461, Type: 2, Confidence: 200}); err != nil {
		t.Fatal(err)
	}
	if err := vb.AddEdge(n2, Edge{Target: n3, Span: sp0, FromDay: -100, Type: 2, Confidence: 200}); err != nil {
		t.Fatal(err)
	}
	if err := vb.AddEdge(n3, Edge{Target: n1, Span: sp0, FromDay: 0, Type: 2, Confidence: 200}); err != nil {
		t.Fatal(err)
	}
	if err := vb.AddHyper(HyperTuple{Context: n0, Subject: n2, Object: n1, Span: sp0, FromDay: -1461, Type: 4, Role: 1}); err != nil {
		t.Fatal(err)
	}
	if err := vb.SetColdRecord(n0, []byte("zero-alloc-cold-payload")); err != nil {
		t.Fatal(err)
	}

	raw, err := vb.SealBytes()
	if err != nil {
		t.Fatal(err)
	}
	vr, err := OpenVGraphBytes(raw)
	if err != nil {
		t.Fatal(err)
	}
	defer vr.Close()

	// Build a DeltaOverlay mutating n3 while leaving n0/n1/n2 fast-path or mixed.
	db, err := NewDeltaBuilder(vr, 2)
	if err != nil {
		t.Fatal(err)
	}
	if err := db.AppendDocSpan(n3, DocSpanRange{Start: 90, Count: 2, Source: DocSpanSourceImplicit}); err != nil {
		t.Fatal(err)
	}
	if err := db.AddEdge(n3, Edge{Target: n0, Span: sp0, FromDay: 0, Type: 2, Confidence: 200}); err != nil {
		t.Fatal(err)
	}
	ov, err := db.Build()
	if err != nil {
		t.Fatal(err)
	}
	defer ov.Close()

	edges := make([]Edge, 0, 16)
	hypers := make([]HyperTuple, 0, 16)
	nodes := make([]NodeID, 0, 16)
	spans := make([]DocSpanRange, 0, 8)
	scores := make([]PPRScore, 0, 16)
	cold := make([]byte, 0, 64)

	var is IntersectScratch
	is.Prepare(vr.NodeCount())
	var ts TraverseScratch
	ts.Prepare(vr.NodeCount())
	var ps PPRScratch
	ps.Prepare(vr.NodeCount())

	ef := EdgeFilter{HasType: true, Type: 2, HasMaxFromDay: true, MaxFromDay: 0}
	hf := HyperFilter{HasType: true, Type: 4, HasRole: true, Role: 1}
	seeds := []NodeID{n2}
	pprCfg := PPRConfig{TopK: 4, MaxPushes: 512}

	assertGraphZeroAlloc(t, "VGraphReader.View+Traversals", 200, func() {
		if id, ok := vr.LookupByHash(k0); !ok || id != n0 {
			panic("lookup")
		}
		if _, ok := vr.NodeMeta(n0); !ok {
			panic("meta")
		}
		edges = vr.OutEdgesInto(n0, ef, edges[:0])
		edges = vr.InEdgesInto(n1, ef, edges[:0])
		hypers = vr.HyperByContextInto(n0, hf, hypers[:0])
		spans = vr.DocSpansInto(n0, spans[:0])
		var okCold bool
		cold, okCold = vr.ColdRecordInto(n0, cold[:0])
		nodes = vr.SubtreeUnionIntersectInto(n2, n0, ef, &is, nodes[:0])
		scores = vr.PPRInto(seeds, pprCfg, &ps, scores[:0])
		nodes = vr.TraverseTypedInto(seeds, 2, DirBoth, ef, &ts, nodes[:0])
		if !okCold || len(cold) == 0 || len(edges) == 0 || len(hypers) == 0 || len(spans) == 0 || len(nodes) == 0 || len(scores) == 0 {
			panic("empty")
		}
	})

	assertGraphZeroAlloc(t, "DeltaOverlay.View+Traversals", 200, func() {
		if id, ok := ov.LookupByHash(k0); !ok || id != n0 {
			panic("delta lookup")
		}
		if _, ok := ov.NodeMeta(n1); !ok {
			panic("delta meta fast")
		}
		// Unmodified fast-path node n2 & mutated node n3.
		edges = ov.OutEdgesInto(n2, ef, edges[:0])
		edges = ov.OutEdgesInto(n3, ef, edges[:0])
		edges = ov.InEdgesInto(n1, ef, edges[:0])
		edges = ov.InEdgesInto(n0, ef, edges[:0])
		hypers = ov.HyperByContextInto(n0, hf, hypers[:0])
		spans = ov.DocSpansInto(n3, spans[:0])
		var okCold bool
		cold, okCold = ov.ColdRecordInto(n0, cold[:0])
		nodes = ov.SubtreeUnionIntersectInto(n2, n0, ef, &is, nodes[:0])
		scores = ov.PPRInto(seeds, pprCfg, &ps, scores[:0])
		nodes = ov.TraverseTypedInto(seeds, 2, DirBoth, ef, &ts, nodes[:0])
		if !okCold || len(cold) == 0 || len(edges) == 0 || len(hypers) == 0 || len(spans) == 0 || len(nodes) == 0 || len(scores) == 0 {
			panic("delta empty")
		}
	})
}

func TestVGraphAndDeltaPR5PrimitivesZeroAlloc(t *testing.T) {
	const seed uint64 = 0xfeedface12345678
	vb := NewVGraphBuilder(1)
	if err := vb.SetHashSeed(seed); err != nil {
		t.Fatal(err)
	}
	sp0, err := vb.AddSpan(Span{DocOrd: 7, StartByte: 10, EndByte: 40, Flags: 1})
	if err != nil {
		t.Fatal(err)
	}
	n0, _ := vb.AddNode(NodeMeta{KeyHash: HashKey(seed, []byte("r")), Tree: TreeLink{Parent: InvalidNodeID, SubtreeEnd: 1}})
	n1, _ := vb.AddNode(NodeMeta{KeyHash: HashKey(seed, []byte("c")), Tree: TreeLink{Parent: n0, SubtreeEnd: 1}})
	n2, _ := vb.AddNode(NodeMeta{KeyHash: HashKey(seed, []byte("a"))})
	n3, _ := vb.AddNode(NodeMeta{KeyHash: HashKey(seed, []byte("b"))})
	_ = vb.AddEdge(n2, Edge{Target: n1, Span: sp0, FromDay: 100, Type: 1, Confidence: 200})
	_ = vb.AddEdge(n1, Edge{Target: n3, Span: sp0, FromDay: 110, Type: 2, Confidence: 200, Condition: 1})
	_ = vb.AddEdge(n3, Edge{Target: n2, Span: sp0, FromDay: 105, Type: 1, Confidence: 200})

	raw, err := vb.SealBytes()
	if err != nil {
		t.Fatal(err)
	}
	vr, err := OpenVGraphBytes(raw)
	if err != nil {
		t.Fatal(err)
	}
	defer vr.Close()

	db, err := NewDeltaBuilder(vr, 2)
	if err != nil {
		t.Fatal(err)
	}
	nX, err := db.AddNode(NodeMeta{KeyHash: HashKey(seed, []byte("x"))})
	if err != nil {
		t.Fatal(err)
	}
	if err := db.SetAddedNodeBaseAncestor(nX, n0); err != nil {
		t.Fatal(err)
	}
	if err := db.AddEdge(n2, Edge{Target: nX, Span: sp0, FromDay: 100, Type: 1, Confidence: 200}); err != nil {
		t.Fatal(err)
	}
	ov, err := db.Build()
	if err != nil {
		t.Fatal(err)
	}
	defer ov.Close()

	var (
		is  IntersectScratch
		pps PushPPRScratch
		ws  WalkScratch
		ss  SignedScratch
	)
	is.Prepare(ov.NodeCount())
	pps.Prepare(64)
	ws.Prepare(64)
	ss.Prepare(16)

	nodeBuf := make([]NodeID, 0, 16)
	scoreBuf := make([]PPRScore, 0, 16)
	hitBuf := make([]WalkHit, 0, 16)
	seeds := []NodeID{n2}
	signedBase := []NodeID{n1, n2, n3}
	signedOv := []NodeID{n1, n2, n3, nX}

	var weights [256]uint32
	weights[1] = 2
	weights[2] = 3
	hubTable := NewHubVectorTable([]HubVectorInput{
		{Node: n1, Entries: []HubVectorEntry{{Node: n1, WeightQ30: PPRScale / 2}, {Node: n3, WeightQ30: PPRScale / 4}}},
	})
	pprCfg := PushPPRConfig{TopK: 4, Dir: DirOut, TypeWeights: &weights, HubTable: hubTable}
	dfa := &WalkDFA{
		NumStates:  2,
		StartState: 0,
		AcceptMask: 0x03,
		MaxDepth:   3,
		Limits:     WalkLimits{MaxVisits: 64, MaxFanoutPerState: 32},
		Transitions: []WalkTransition{
			{FromState: 0, ToState: 0, Dir: DirOut, EdgeTypeMask: (1 << 1) | (1 << 2), CondMask: 1, CondEq: 0},
			{FromState: 0, ToState: 1, Dir: DirOut, EdgeTypeMask: (1 << 1) | (1 << 2), CondMask: 1, CondEq: 1, FreezeDay: true},
			{FromState: 1, ToState: 1, Dir: DirOut, EdgeTypeMask: (1 << 1) | (1 << 2)},
		},
	}

	assertGraphZeroAlloc(t, "VGraphReader.PR5", 200, func() {
		scoreBuf = vr.PushPPRInto(seeds, pprCfg, &pps, scoreBuf[:0])
		var err error
		hitBuf, _, err = vr.TypedWalkInto(dfa, seeds, 200, &ws, hitBuf[:0])
		if err != nil {
			panic(err)
		}
		res, err := vr.SignedComponentsInto(signedBase, 1<<1, 1<<2, 200, &ss)
		if err != nil || len(res.Nodes) == 0 || len(scoreBuf) == 0 || len(hitBuf) == 0 {
			panic("reader pr5 failed")
		}
	})

	assertGraphZeroAlloc(t, "DeltaOverlay.PR5", 200, func() {
		nodeBuf = ov.SubtreeUnionIntersectInto(n2, n0, EdgeFilter{}, &is, nodeBuf[:0])
		scoreBuf = ov.PushPPRInto(seeds, pprCfg, &pps, scoreBuf[:0])
		var err error
		hitBuf, _, err = ov.TypedWalkInto(dfa, seeds, 200, &ws, hitBuf[:0])
		if err != nil {
			panic(err)
		}
		res, err := ov.SignedComponentsInto(signedOv, 1<<1, 1<<2, 200, &ss)
		if err != nil || len(res.Nodes) == 0 || len(nodeBuf) == 0 || len(scoreBuf) == 0 || len(hitBuf) == 0 {
			panic("overlay pr5 failed")
		}
	})

	// Cached hubBridge on graph.PushPPRScratch eliminates per-call closure allocations!
	hubEntries := []HubVectorEntry{{Node: n1, WeightQ30: PPRScale / 2}, {Node: n3, WeightQ30: PPRScale / 4}}
	hubLookupCfg := PushPPRConfig{
		TopK:        4,
		Dir:         DirOut,
		TypeWeights: &weights,
		HubLookup: func(node NodeID) ([]HubVectorEntry, bool) {
			if node == n1 {
				return hubEntries, true
			}
			return nil, false
		},
	}
	assertGraphZeroAlloc(t, "VGraphReader.PushPPRInto(HubLookup_ZeroClosureAlloc)", 200, func() {
		scoreBuf = vr.PushPPRInto(seeds, hubLookupCfg, &pps, scoreBuf[:0])
		if len(scoreBuf) == 0 {
			panic("hub lookup ppr empty")
		}
	})
}

func TestGraphEdgePayloadHotPathsZeroAlloc(t *testing.T) {
	vb := NewVGraphBuilder(1)
	if err := vb.SetEdgePayloadWidth(1, 8); err != nil {
		t.Fatal(err)
	}
	if err := vb.SetEdgePayloadWidth(128, 32); err != nil {
		t.Fatal(err)
	}
	for i := range 4 {
		if _, err := vb.AddNode(NodeMeta{KeyHash: uint64(i + 1)}); err != nil {
			t.Fatal(err)
		}
	}
	p8 := []byte("01234567")
	p32 := []byte("0123456789abcdef0123456789abcdef")
	if err := vb.AddEdgeWithPayload(0, Edge{Target: 1, Span: InvalidSpanID, FromDay: -10, Type: 1, Confidence: 200}, p8); err != nil {
		t.Fatal(err)
	}
	if err := vb.AddEdgeWithPayload(0, Edge{Target: 2, Span: InvalidSpanID, FromDay: 0, Type: 128, Confidence: 200}, p32); err != nil {
		t.Fatal(err)
	}
	if err := vb.AddEdge(2, Edge{Target: 3, Span: InvalidSpanID, FromDay: 0, Type: 5, Confidence: 200}); err != nil {
		t.Fatal(err)
	}
	raw, err := vb.SealBytes()
	if err != nil {
		t.Fatal(err)
	}
	vr, err := OpenVGraphBytes(raw)
	if err != nil {
		t.Fatal(err)
	}
	defer vr.Close()

	db, err := NewDeltaBuilder(vr, 2)
	if err != nil {
		t.Fatal(err)
	}
	if err := db.AddEdgeWithPayload(0, Edge{Target: 1, Span: InvalidSpanID, FromDay: 5, Type: 1, Confidence: 220}, []byte("abcdefgh")); err != nil {
		t.Fatal(err)
	}
	ov, err := db.Build()
	if err != nil {
		t.Fatal(err)
	}
	defer ov.Close()

	mb := NewMemoryBuilder(1)
	_ = mb.SetEdgePayloadWidth(1, 8)
	_, _ = mb.AddNode(NodeMeta{})
	_, _ = mb.AddNode(NodeMeta{})
	_ = mb.AddEdgeWithPayload(0, Edge{Target: 1, Span: InvalidSpanID, Type: 1}, p8)
	mr, err := mb.Build()
	if err != nil {
		t.Fatal(err)
	}
	defer mr.Close()

	h := NewHandle(vr)
	defer h.Close()

	var dstBuf [MaxEdgePayloadWidth]byte
	mask := EdgeTypeMaskOf(1, 5, 128)
	var sink byte

	assertGraphZeroAlloc(t, "VGraphReader.EdgePayloads", 200, func() {
		if vr.PayloadWidth(128) != 32 {
			panic("width")
		}
		if !vr.OutEdgePayloadCopy(0, dstBuf[:]) {
			panic("out copy 0")
		}
		sink ^= dstBuf[0]
		if !vr.OutEdgePayloadCopy(1, dstBuf[:]) {
			panic("out copy 1")
		}
		if !vr.InEdgePayloadCopy(0, dstBuf[:]) {
			panic("in copy 0")
		}
		sink ^= dstBuf[0]
		if !vr.InEdgePayloadCopy(1, dstBuf[:]) {
			panic("in copy 1")
		}
		cnt := 0
		vr.ForEachOutWithPayload(0, mask, 20, func(_ Edge, pay []byte) bool {
			cnt++
			if len(pay) > 0 {
				sink ^= pay[0]
			}
			return true
		})
		vr.ForEachInWithPayload(1, mask, 20, func(_ Edge, pay []byte) bool {
			cnt++
			if len(pay) > 0 {
				sink ^= pay[0]
			}
			return true
		})
		if cnt != 3 {
			panic("count")
		}
	})

	assertGraphZeroAlloc(t, "DeltaOverlay.EdgePayloads", 200, func() {
		if ov.PayloadWidth(1) != 8 {
			panic("delta width")
		}
		if !ov.OutEdgePayloadCopy(0, dstBuf[:]) {
			panic("delta out copy 0")
		}
		sink ^= dstBuf[0]
		if !ov.OutEdgePayloadCopy(1, dstBuf[:]) {
			panic("delta out copy 1")
		}
		if !ov.InEdgePayloadCopy(0, dstBuf[:]) {
			panic("delta in copy 0")
		}
		if !ov.InEdgePayloadCopy(1, dstBuf[:]) {
			panic("delta in copy 1")
		}
		cnt := 0
		ov.ForEachOutWithPayload(0, mask, 20, func(_ Edge, pay []byte) bool {
			cnt++
			if len(pay) > 0 {
				sink ^= pay[0]
			}
			return true
		})
		ov.ForEachOutWithPayload(2, mask, 20, func(_ Edge, pay []byte) bool {
			cnt++
			if len(pay) > 0 {
				sink ^= pay[0]
			}
			return true
		})
		ov.ForEachInWithPayload(1, mask, 20, func(_ Edge, pay []byte) bool {
			cnt++
			if len(pay) > 0 {
				sink ^= pay[0]
			}
			return true
		})
		if cnt != 6 {
			panic("delta count")
		}
	})

	assertGraphZeroAlloc(t, "MemoryReader.ForEachWithPayload", 200, func() {
		cnt := 0
		mr.ForEachOutWithPayload(0, mask, 20, func(_ Edge, pay []byte) bool {
			cnt++
			if len(pay) > 0 {
				sink ^= pay[0]
			}
			return true
		})
		mr.ForEachInWithPayload(1, mask, 20, func(_ Edge, pay []byte) bool {
			cnt++
			if len(pay) > 0 {
				sink ^= pay[0]
			}
			return true
		})
		if cnt != 2 {
			panic("mem count")
		}
	})

	// Reusable callback across Handle's interface-delegated View dispatch allocates 0 B/op.
	var handleCnt int
	handleCB := func(_ Edge, pay []byte) bool {
		handleCnt++
		if len(pay) > 0 {
			sink ^= pay[0]
		}
		return true
	}
	assertGraphZeroAlloc(t, "Handle.ForEachWithPayload", 200, func() {
		handleCnt = 0
		h.ForEachOutWithPayload(0, mask, 20, handleCB)
		h.ForEachInWithPayload(1, mask, 20, handleCB)
		if handleCnt != 3 {
			panic("handle count")
		}
	})
	_ = sink
}

func TestAnalyzerShortestPathAndComponentsZeroAlloc(t *testing.T) {
	f := buildAnalyzerFixture(t, 3, 500, 2000)
	n := f.sealed.NodeCount()
	weight := func(e Edge) uint64 { return uint64(e.Condition) }
	filter := EdgeFilter{MinConfidence: 30}
	pathBuf := make([]NodeID, 0, 1024)
	members := make([]NodeID, 0, n)
	offsets := make([]uint32, 0, n+1)

	for _, g := range []struct {
		name string
		a    Analyzer
	}{
		{"VGraphReader", f.sealed},
		{"DeltaOverlay", f.overlay},
		{"MemoryReader", f.memory},
		{"Handle(DeltaOverlay)", NewHandle(f.overlay)},
	} {
		var sp ShortestPathScratch
		sp.Prepare(n)
		var cs ComponentScratch
		cs.Prepare(n)

		var dst NodeID
		for d := NodeID(n - 1); d > 0; d-- {
			if p, _, ok := g.a.ShortestPathInto(0, d, DirBoth, filter, weight, &sp, pathBuf[:0]); ok && len(p) >= 4 {
				dst = d
				break
			}
		}
		if dst == 0 {
			t.Fatalf("%s: no reachable target with a 3+ hop path", g.name)
		}
		for _, dir := range []Direction{DirOut, DirBoth} {
			assertGraphZeroAlloc(t, g.name+".ShortestPathInto(BFS)", 200, func() {
				pathBuf, _, _ = g.a.ShortestPathInto(0, dst, dir, filter, nil, &sp, pathBuf[:0])
			})
			assertGraphZeroAlloc(t, g.name+".ShortestPathInto(Dijkstra)", 200, func() {
				pathBuf, _, _ = g.a.ShortestPathInto(0, dst, dir, filter, weight, &sp, pathBuf[:0])
			})
		}
		for _, ef := range []EdgeFilter{{}, filter} {
			assertGraphZeroAlloc(t, g.name+".StronglyConnectedComponentsInto", 50, func() {
				members, offsets = g.a.StronglyConnectedComponentsInto(ef, &cs, members[:0], offsets[:0])
				if len(members) != int(n) {
					panic("scc lost nodes")
				}
			})
			assertGraphZeroAlloc(t, g.name+".WeaklyConnectedComponentsInto", 50, func() {
				members, offsets = g.a.WeaklyConnectedComponentsInto(ef, &cs, members[:0], offsets[:0])
				if len(members) != int(n) {
					panic("wcc lost nodes")
				}
			})
		}
	}
}
