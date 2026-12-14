//go:build !race

package vgraph

import (
	"math/rand/v2"
	"runtime"
	"runtime/debug"
	"testing"
)

// assertZeroAllocsAndMallocs requires fn to allocate nothing: 0 allocs/op
// from testing.AllocsPerRun, then a window of runs calls with zero
// process-wide heap mallocs. The window runs on one P with GC disabled, and is
// retried up to three times, because the runtime itself occasionally mallocs
// outside fn (for example when it starts an OS thread); an fn that allocates
// on any call can never produce a clean window.
func assertZeroAllocsAndMallocs(t *testing.T, name string, runs int, fn func()) {
	t.Helper()
	// Warm up once before measuring.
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

func TestSealedAndDeltaHotPathsZeroAlloc(t *testing.T) {
	raw := buildCanonicalFixture(t)
	r, err := OpenBytes(raw)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()

	// Build a DeltaOverlay mutating node 3/4 while leaving node 0/1/5/6 on sealed fast path.
	db, err := NewDeltaBuilder(r, 8)
	if err != nil {
		t.Fatal(err)
	}
	out3Start, _, _ := r.OutEdgeRange(3)
	if err := db.TombstoneBaseEdge(3, out3Start); err != nil {
		t.Fatal(err)
	}
	if err := db.AddEdge(3, CSREdge{Target: 2, Span: InvalidSpanID, FromDay: -1000, Type: 2, Conf: 200}); err != nil {
		t.Fatal(err)
	}
	if err := db.AppendDocSpan(4, DocSpanRange{Start: 0, Count: 2, Source: DocSpanSourceBaseTable}); err != nil {
		t.Fatal(err)
	}
	delta, err := db.Build()
	if err != nil {
		t.Fatal(err)
	}
	defer delta.Close()

	m0, _ := r.NodeMeta(0)
	key0 := m0.KeyHash

	edgeBuf := make([]CSREdge, 0, 16)
	hyperBuf := make([]HyperTuple, 0, 16)
	nodeBuf := make([]uint32, 0, 16)
	spanBuf := make([]DocSpanRange, 0, 8)
	pprBuf := make([]PPRScore, 0, 16)
	coldBuf := make([]byte, 0, 64)

	var is IntersectScratch
	is.Prepare(r.NodeCount())
	var ts TraverseScratch
	ts.Prepare(r.NodeCount())
	var ps PPRScratch
	ps.Prepare(r.NodeCount())

	seeds := []uint32{3}
	ef := EdgeFilter{HasMaxFromDay: true, MaxFromDay: 0}
	hf := HyperFilter{HasMaxFromDay: true, MaxFromDay: 0}
	pprCfg := PPRConfig{TopK: 4, MaxPushes: 1024}

	// Sealed Reader hot paths.
	assertZeroAllocsAndMallocs(t, "Reader.LookupByHash", 200, func() {
		if id, ok := r.LookupByHash(key0); !ok || id != 0 {
			panic("lookup failed")
		}
	})
	assertZeroAllocsAndMallocs(t, "Reader.NodeMeta", 200, func() {
		if _, ok := r.NodeMeta(0); !ok {
			panic("meta failed")
		}
	})
	assertZeroAllocsAndMallocs(t, "Reader.OutEdgesInto", 200, func() {
		edgeBuf = r.OutEdgesInto(0, ef, edgeBuf[:0])
		if len(edgeBuf) == 0 {
			panic("out edges empty")
		}
	})
	assertZeroAllocsAndMallocs(t, "Reader.InEdgesInto", 200, func() {
		edgeBuf = r.InEdgesInto(1, ef, edgeBuf[:0])
		if len(edgeBuf) == 0 {
			panic("in edges empty")
		}
	})
	assertZeroAllocsAndMallocs(t, "Reader.HyperByContextInto", 200, func() {
		hyperBuf = r.HyperByContextInto(0, hf, hyperBuf[:0])
		if len(hyperBuf) == 0 {
			panic("hypers empty")
		}
	})
	assertZeroAllocsAndMallocs(t, "Reader.SubtreeUnionIntersectInto", 200, func() {
		nodeBuf = r.SubtreeUnionIntersectInto(3, 0, ef, &is, nodeBuf[:0])
		if len(nodeBuf) == 0 {
			panic("intersect empty")
		}
	})
	assertZeroAllocsAndMallocs(t, "Reader.PPRInto", 200, func() {
		pprBuf = r.PPRInto(seeds, pprCfg, &ps, pprBuf[:0])
		if len(pprBuf) == 0 {
			panic("ppr empty")
		}
	})
	assertZeroAllocsAndMallocs(t, "Reader.TraverseTypedInto", 200, func() {
		nodeBuf = r.TraverseTypedInto(seeds, 2, DirBoth, ef, &ts, nodeBuf[:0])
		if len(nodeBuf) == 0 {
			panic("traverse empty")
		}
	})
	assertZeroAllocsAndMallocs(t, "Reader.DocSpansInto", 200, func() {
		spanBuf = r.DocSpansInto(0, spanBuf[:0])
		if len(spanBuf) == 0 {
			panic("doc spans empty")
		}
	})
	assertZeroAllocsAndMallocs(t, "Reader.ColdRecordInto", 200, func() {
		var ok bool
		coldBuf, ok = r.ColdRecordInto(0, coldBuf[:0])
		if !ok || len(coldBuf) == 0 {
			panic("cold record empty")
		}
	})

	// DeltaOverlay fast-path (unmodified nodes 0, 5) AND mutated-node path (nodes 3, 4).
	assertZeroAllocsAndMallocs(t, "DeltaOverlay.LookupByHash", 200, func() {
		if id, ok := delta.LookupByHash(key0); !ok || id != 0 {
			panic("delta lookup failed")
		}
	})
	assertZeroAllocsAndMallocs(t, "DeltaOverlay.NodeMeta(fast)", 200, func() {
		if _, ok := delta.NodeMeta(0); !ok {
			panic("delta meta failed")
		}
	})
	assertZeroAllocsAndMallocs(t, "DeltaOverlay.OutEdgesInto(fast)", 200, func() {
		edgeBuf = delta.OutEdgesInto(0, ef, edgeBuf[:0])
		if len(edgeBuf) == 0 {
			panic("delta out fast empty")
		}
	})
	assertZeroAllocsAndMallocs(t, "DeltaOverlay.OutEdgesInto(delta)", 200, func() {
		edgeBuf = delta.OutEdgesInto(3, ef, edgeBuf[:0])
		if len(edgeBuf) == 0 {
			panic("delta out mutated empty")
		}
	})
	assertZeroAllocsAndMallocs(t, "DeltaOverlay.InEdgesInto(fast)", 200, func() {
		edgeBuf = delta.InEdgesInto(6, EdgeFilter{}, edgeBuf[:0])
		if len(edgeBuf) == 0 {
			panic("delta in fast empty")
		}
	})
	assertZeroAllocsAndMallocs(t, "DeltaOverlay.InEdgesInto(delta)", 200, func() {
		edgeBuf = delta.InEdgesInto(2, ef, edgeBuf[:0])
		if len(edgeBuf) == 0 {
			panic("delta in mutated empty")
		}
	})
	assertZeroAllocsAndMallocs(t, "DeltaOverlay.HyperByContextInto(fast)", 200, func() {
		hyperBuf = delta.HyperByContextInto(0, hf, hyperBuf[:0])
		if len(hyperBuf) == 0 {
			panic("delta hyper fast empty")
		}
	})
	assertZeroAllocsAndMallocs(t, "DeltaOverlay.SubtreeUnionIntersectInto", 200, func() {
		nodeBuf = delta.SubtreeUnionIntersectInto(3, 0, ef, &is, nodeBuf[:0])
		if len(nodeBuf) == 0 {
			panic("delta intersect empty")
		}
	})
	assertZeroAllocsAndMallocs(t, "DeltaOverlay.PPRInto", 200, func() {
		pprBuf = delta.PPRInto(seeds, pprCfg, &ps, pprBuf[:0])
		if len(pprBuf) == 0 {
			panic("delta ppr empty")
		}
	})
	assertZeroAllocsAndMallocs(t, "DeltaOverlay.TraverseTypedInto", 200, func() {
		nodeBuf = delta.TraverseTypedInto(seeds, 2, DirBoth, ef, &ts, nodeBuf[:0])
		if len(nodeBuf) == 0 {
			panic("delta traverse empty")
		}
	})
	assertZeroAllocsAndMallocs(t, "DeltaOverlay.DocSpansInto(delta)", 200, func() {
		spanBuf = delta.DocSpansInto(4, spanBuf[:0])
		if len(spanBuf) == 0 {
			panic("delta doc spans empty")
		}
	})
	assertZeroAllocsAndMallocs(t, "DeltaOverlay.ColdRecordInto", 200, func() {
		var ok bool
		coldBuf, ok = delta.ColdRecordInto(0, coldBuf[:0])
		if !ok || len(coldBuf) == 0 {
			panic("delta cold record empty")
		}
	})
}

func TestPR5PrimitivesZeroAlloc(t *testing.T) {
	raw := buildCanonicalFixture(t)
	r, err := OpenBytes(raw)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()

	// Build DeltaOverlay adding an overlay node X attached to root 0 (BaseAncestor = 0)
	// plus an edge from anchor 3 -> X and an edge with a provenance span.
	db, err := NewDeltaBuilder(r, 9)
	if err != nil {
		t.Fatal(err)
	}
	nodeX, err := db.AddNode(NodeMeta{KeyHash: 0xdeadbeef0001, Kind: 5})
	if err != nil {
		t.Fatal(err)
	}
	if err := db.SetAddedNodeBaseAncestor(nodeX, 0); err != nil {
		t.Fatal(err)
	}
	spOv, err := db.AddSpan(ProvenanceSpan{DocOrd: 7, StartByte: 4, EndByte: 20, Flags: 1})
	if err != nil {
		t.Fatal(err)
	}
	if err := db.AddEdge(3, CSREdge{Target: nodeX, Span: spOv, FromDay: -1000, Type: 2, Conf: 200, Cond: 1}); err != nil {
		t.Fatal(err)
	}
	if err := db.AddEdge(nodeX, CSREdge{Target: 2, Span: spOv, FromDay: -1000, Type: 1, Conf: 200}); err != nil {
		t.Fatal(err)
	}
	delta, err := db.Build()
	if err != nil {
		t.Fatal(err)
	}
	defer delta.Close()

	var is IntersectScratch
	is.Prepare(delta.NodeCount())
	var pps PushPPRScratch
	pps.Prepare(64)
	var ws WalkScratch
	ws.Prepare(64)
	var ss SignedScratch
	ss.Prepare(16)

	nodeBuf := make([]uint32, 0, 16)
	pprBuf := make([]PPRScore, 0, 16)
	hitBuf := make([]WalkHit, 0, 32)
	seeds := []uint32{3}
	signedNodes := []uint32{0, 1, 2, 3, 4}
	signedDeltaNodes := []uint32{0, 1, 2, 3, 4, nodeX}

	var weights [256]uint32
	weights[1] = 2
	weights[2] = 5

	hubTable := NewHubVectorTable([]HubVectorInput{
		{Node: 1, Entries: []HubVectorEntry{{Node: 1, WeightQ30: PPRScale / 2}, {Node: 2, WeightQ30: PPRScale / 4}}},
	})
	pushCfgUnweighted := PushPPRConfig{TopK: 4, MaxPushes: 1024, Dir: DirOut}
	pushCfgWeighted := PushPPRConfig{TopK: 4, MaxPushes: 1024, Dir: DirBoth, TypeWeights: &weights, HubTable: hubTable}

	stickyDFA := &WalkDFA{
		NumStates:  2,
		StartState: 0,
		AcceptMask: 0x03,
		MaxDepth:   4,
		MaxHits:    16,
		Limits:     WalkLimits{MaxVisits: 128, MaxFanoutPerState: 64},
		Transitions: []WalkTransition{
			{FromState: 0, ToState: 0, Dir: DirOut, EdgeTypeMask: (1 << 1) | (1 << 2), CondMask: 1, CondEq: 0},
			{FromState: 0, ToState: 1, Dir: DirOut, EdgeTypeMask: (1 << 1) | (1 << 2), CondMask: 1, CondEq: 1, FreezeDay: true},
			{FromState: 1, ToState: 1, Dir: DirOut, EdgeTypeMask: (1 << 1) | (1 << 2)},
		},
	}
	spanDFA := &WalkDFA{
		NumStates:  2,
		StartState: 0,
		AcceptMask: 1 << 1,
		MaxDepth:   3,
		Limits:     WalkLimits{MaxVisits: 128, MaxFanoutPerState: 64},
		Transitions: []WalkTransition{
			{
				FromState:    0,
				ToState:      1,
				Dir:          DirIn,
				EdgeTypeMask: (1 << 1) | (1 << 2),
				SpanFilter: SpanFilter{
					Active:      true,
					MatchAnyDoc: true,
					StartByte:   0,
					EndByte:     100,
				},
			},
			{FromState: 1, ToState: 1, Dir: DirIn, EdgeTypeMask: (1 << 1) | (1 << 2)},
		},
	}

	assertZeroAllocsAndMallocs(t, "DeltaOverlay.SubtreeUnionIntersectInto(BaseAncestor)", 200, func() {
		nodeBuf = delta.SubtreeUnionIntersectInto(3, 0, EdgeFilter{}, &is, nodeBuf[:0])
		if len(nodeBuf) == 0 {
			panic("delta base ancestor intersect empty")
		}
	})
	assertZeroAllocsAndMallocs(t, "Reader.PushPPRInto(unweighted)", 200, func() {
		pprBuf = r.PushPPRInto(seeds, pushCfgUnweighted, &pps, pprBuf[:0])
		if len(pprBuf) == 0 {
			panic("push ppr empty")
		}
	})
	assertZeroAllocsAndMallocs(t, "Reader.PushPPRInto(TypeWeights+HubTable+DirBoth)", 200, func() {
		pprBuf = r.PushPPRInto(seeds, pushCfgWeighted, &pps, pprBuf[:0])
		if len(pprBuf) == 0 {
			panic("weighted push ppr empty")
		}
	})
	assertZeroAllocsAndMallocs(t, "DeltaOverlay.PushPPRInto(TypeWeights+HubTable)", 200, func() {
		pprBuf = delta.PushPPRInto(seeds, pushCfgWeighted, &pps, pprBuf[:0])
		if len(pprBuf) == 0 {
			panic("delta push ppr empty")
		}
	})
	assertZeroAllocsAndMallocs(t, "Reader.TypedWalkInto(sticky)", 200, func() {
		var walkErr error
		hitBuf, _, walkErr = r.TypedWalkInto(stickyDFA, seeds, 0, &ws, hitBuf[:0])
		if walkErr != nil || len(hitBuf) == 0 {
			panic("reader sticky walk failed")
		}
	})
	assertZeroAllocsAndMallocs(t, "DeltaOverlay.TypedWalkInto(sticky)", 200, func() {
		var walkErr error
		hitBuf, _, walkErr = delta.TypedWalkInto(stickyDFA, seeds, 0, &ws, hitBuf[:0])
		if walkErr != nil || len(hitBuf) == 0 {
			panic("delta sticky walk failed")
		}
	})
	assertZeroAllocsAndMallocs(t, "DeltaOverlay.TypedWalkInto(span-overlap)", 200, func() {
		var walkErr error
		hitBuf, _, walkErr = delta.TypedWalkInto(spanDFA, []uint32{nodeX}, 0, &ws, hitBuf[:0])
		if walkErr != nil || len(hitBuf) == 0 {
			panic("delta span walk failed")
		}
	})
	assertZeroAllocsAndMallocs(t, "Reader.SignedComponentsInto(Davis)", 200, func() {
		res, sErr := r.SignedComponentsInto(signedNodes, 1<<1, 1<<2, 0, &ss)
		if sErr != nil || len(res.Nodes) != len(signedNodes) {
			panic("reader signed failed")
		}
	})
	assertZeroAllocsAndMallocs(t, "DeltaOverlay.SignedComponentsInto(Davis)", 200, func() {
		res, sErr := delta.SignedComponentsInto(signedDeltaNodes, 1<<1, 1<<2, 0, &ss)
		if sErr != nil || len(res.Nodes) != len(signedDeltaNodes) {
			panic("delta signed failed")
		}
	})

	// P1-8 zero-alloc verification: 200 negative edges with FixedCapacity == true
	// after PrepareWithEdgeCap(64, 256) allocates strictly 0 B/op and 0 mallocs!
	bNeg := NewBuilder(1)
	negNodes := make([]uint32, 40)
	for i := range 40 {
		_, _ = bNeg.AddNode(NodeMeta{KeyHash: uint64(i) + 1})
		negNodes[i] = uint32(i)
	}
	for i := uint32(0); i < 19; i++ {
		_ = bNeg.AddEdge(i, CSREdge{Target: i + 1, Span: InvalidSpanID, FromDay: 100, Type: 1})
	}
	for s := uint32(0); s < 10; s++ {
		for d := uint32(10); d < 30; d++ {
			_ = bNeg.AddEdge(s, CSREdge{Target: d, Span: InvalidSpanID, FromDay: 100, Type: 2})
		}
	}
	negRaw, err := bNeg.SealBytes()
	if err != nil {
		t.Fatal(err)
	}
	rNeg, err := OpenBytes(negRaw)
	if err != nil {
		t.Fatal(err)
	}
	defer rNeg.Close()

	var fixedNegSc SignedScratch
	fixedNegSc.PrepareWithEdgeCap(64, 256)
	fixedNegSc.FixedCapacity = true
	assertZeroAllocsAndMallocs(t, "Reader.SignedComponentsInto(200NegEdges_FixedCapacity)", 200, func() {
		res, sErr := rNeg.SignedComponentsInto(negNodes, 1<<1, 1<<2, 200, &fixedNegSc)
		if sErr != nil || len(res.Conflicts)+len(res.InternalContradictions) != 200 {
			panic("200 neg edges signed failed")
		}
	})

	// P0-1 zero-alloc verification: overlay-added ancestor subtree query (nodeX -> nodeY)
	dbNested, err := DeriveDeltaBuilder(delta, 10)
	if err != nil {
		t.Fatal(err)
	}
	nodeY, err := dbNested.AddNode(NodeMeta{KeyHash: 0xdeadbeef0002, Kind: 5})
	if err != nil {
		t.Fatal(err)
	}
	if err := dbNested.SetAddedNodeBaseAncestor(nodeY, nodeX); err != nil {
		t.Fatal(err)
	}
	if err := dbNested.AddEdge(3, CSREdge{Target: nodeY, Span: spOv, FromDay: -1000, Type: 2, Conf: 200}); err != nil {
		t.Fatal(err)
	}
	deltaNested, err := dbNested.Build()
	if err != nil {
		t.Fatal(err)
	}
	defer deltaNested.Close()
	is.Prepare(deltaNested.NodeCount())
	assertZeroAllocsAndMallocs(t, "DeltaOverlay.SubtreeUnionIntersectInto(OverlayAncestor)", 200, func() {
		nodeBuf = deltaNested.SubtreeUnionIntersectInto(3, nodeX, EdgeFilter{}, &is, nodeBuf[:0])
		if len(nodeBuf) != 2 {
			panic("overlay ancestor intersect unexpected len")
		}
	})
}

func TestEdgePayloadHotPathsZeroAlloc(t *testing.T) {
	b := NewBuilder(100)
	if err := b.SetEdgePayloadWidth(1, 8); err != nil {
		t.Fatal(err)
	}
	if err := b.SetEdgePayloadWidth(64, 32); err != nil {
		t.Fatal(err)
	}
	for i := range 6 {
		if _, err := b.AddNode(NodeMeta{KeyHash: uint64(i + 1)}); err != nil {
			t.Fatal(err)
		}
	}
	p8 := []byte("01234567")
	p32 := []byte("0123456789abcdef0123456789abcdef")
	if err := b.AddEdgeWithPayload(0, CSREdge{Target: 1, Span: InvalidSpanID, FromDay: -100, Type: 1, Conf: 200}, p8); err != nil {
		t.Fatal(err)
	}
	if err := b.AddEdgeWithPayload(0, CSREdge{Target: 2, Span: InvalidSpanID, FromDay: 0, Type: 64, Conf: 200}, p32); err != nil {
		t.Fatal(err)
	}
	if err := b.AddEdge(0, CSREdge{Target: 3, Span: InvalidSpanID, FromDay: 0, Type: 2, Conf: 200}); err != nil {
		t.Fatal(err)
	}
	if err := b.AddEdgeWithPayload(4, CSREdge{Target: 5, Span: InvalidSpanID, FromDay: -50, Type: 1, Conf: 200}, p8); err != nil {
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

	// Build a DeltaOverlay mutating node 0/1 while leaving node 4/5 on sealed fast path.
	db, err := NewDeltaBuilder(r, 101)
	if err != nil {
		t.Fatal(err)
	}
	if err := db.AddEdgeWithPayload(0, CSREdge{Target: 1, Span: InvalidSpanID, FromDay: 10, Type: 1, Conf: 220}, []byte("abcdefgh")); err != nil {
		t.Fatal(err)
	}
	delta, err := db.Build()
	if err != nil {
		t.Fatal(err)
	}
	defer delta.Close()

	var dstBuf [MaxEdgePayloadWidth]byte
	mask := EdgeTypeMaskOf(1, 2, 64)
	var sinkByte byte

	assertZeroAllocsAndMallocs(t, "Reader.PayloadWidth", 200, func() {
		if r.PayloadWidth(64) != 32 || r.PayloadWidth(2) != 0 {
			panic("width mismatch")
		}
	})
	assertZeroAllocsAndMallocs(t, "Reader.RawOutEdgePayload(pinned)", 200, func() {
		if !r.Pin() {
			panic("pin")
		}
		p, ok := r.RawOutEdgePayload(0)
		if !ok || len(p) != 8 {
			r.Unpin()
			panic("out payload")
		}
		sinkByte ^= p[0]
		r.Unpin()
	})
	assertZeroAllocsAndMallocs(t, "Reader.OutEdgePayloadCopy", 200, func() {
		if !r.OutEdgePayloadCopy(1, dstBuf[:]) {
			panic("out payload copy")
		}
		sinkByte ^= dstBuf[0]
	})
	assertZeroAllocsAndMallocs(t, "Reader.RawInEdgePayload(pinned)", 200, func() {
		if !r.Pin() {
			panic("pin")
		}
		p, ok := r.RawInEdgePayload(0)
		if !ok || len(p) != 8 {
			r.Unpin()
			panic("in payload")
		}
		sinkByte ^= p[0]
		r.Unpin()
	})
	assertZeroAllocsAndMallocs(t, "Reader.InEdgePayloadCopy", 200, func() {
		if !r.InEdgePayloadCopy(1, dstBuf[:]) {
			panic("in payload copy")
		}
		sinkByte ^= dstBuf[0]
	})
	assertZeroAllocsAndMallocs(t, "Reader.ForEachOutWithPayload", 200, func() {
		cnt := 0
		r.ForEachOutWithPayload(0, mask, 50, func(_ CSREdge, p []byte) bool {
			cnt++
			if len(p) > 0 {
				sinkByte ^= p[0]
			}
			return true
		})
		if cnt != 3 {
			panic("forEach out count")
		}
	})
	assertZeroAllocsAndMallocs(t, "Reader.ForEachInWithPayload", 200, func() {
		cnt := 0
		r.ForEachInWithPayload(1, mask, 50, func(_ CSREdge, p []byte) bool {
			cnt++
			if len(p) > 0 {
				sinkByte ^= p[0]
			}
			return true
		})
		if cnt != 1 {
			panic("forEach in count")
		}
	})

	assertZeroAllocsAndMallocs(t, "DeltaOverlay.PayloadWidth", 200, func() {
		if delta.PayloadWidth(1) != 8 || delta.PayloadWidth(64) != 32 {
			panic("delta width")
		}
	})
	assertZeroAllocsAndMallocs(t, "DeltaOverlay.RawOutEdgePayload(pinned)", 200, func() {
		if !delta.Pin() {
			panic("delta pin")
		}
		p, ok := delta.RawOutEdgePayload(0)
		if !ok || len(p) != 8 {
			delta.Unpin()
			panic("delta out payload")
		}
		sinkByte ^= p[0]
		delta.Unpin()
	})
	assertZeroAllocsAndMallocs(t, "DeltaOverlay.OutEdgePayloadCopy", 200, func() {
		if !delta.OutEdgePayloadCopy(1, dstBuf[:]) {
			panic("delta out copy")
		}
		sinkByte ^= dstBuf[0]
	})
	assertZeroAllocsAndMallocs(t, "DeltaOverlay.RawInEdgePayload(pinned)", 200, func() {
		if !delta.Pin() {
			panic("delta pin")
		}
		p, ok := delta.RawInEdgePayload(0)
		if !ok || len(p) != 8 {
			delta.Unpin()
			panic("delta in payload")
		}
		sinkByte ^= p[0]
		delta.Unpin()
	})
	assertZeroAllocsAndMallocs(t, "DeltaOverlay.InEdgePayloadCopy", 200, func() {
		if !delta.InEdgePayloadCopy(1, dstBuf[:]) {
			panic("delta in copy")
		}
		sinkByte ^= dstBuf[0]
	})
	assertZeroAllocsAndMallocs(t, "DeltaOverlay.ForEachOutWithPayload(fast)", 200, func() {
		cnt := 0
		delta.ForEachOutWithPayload(4, mask, 50, func(_ CSREdge, p []byte) bool {
			cnt++
			if len(p) > 0 {
				sinkByte ^= p[0]
			}
			return true
		})
		if cnt != 1 {
			panic("delta fast out count")
		}
	})
	assertZeroAllocsAndMallocs(t, "DeltaOverlay.ForEachOutWithPayload(delta)", 200, func() {
		cnt := 0
		delta.ForEachOutWithPayload(0, mask, 50, func(_ CSREdge, p []byte) bool {
			cnt++
			if len(p) > 0 {
				sinkByte ^= p[0]
			}
			return true
		})
		if cnt != 4 {
			panic("delta mutated out count")
		}
	})
	assertZeroAllocsAndMallocs(t, "DeltaOverlay.ForEachInWithPayload(fast)", 200, func() {
		cnt := 0
		delta.ForEachInWithPayload(5, mask, 50, func(_ CSREdge, p []byte) bool {
			cnt++
			if len(p) > 0 {
				sinkByte ^= p[0]
			}
			return true
		})
		if cnt != 1 {
			panic("delta fast in count")
		}
	})
	assertZeroAllocsAndMallocs(t, "DeltaOverlay.ForEachInWithPayload(delta)", 200, func() {
		cnt := 0
		delta.ForEachInWithPayload(1, mask, 50, func(_ CSREdge, p []byte) bool {
			cnt++
			if len(p) > 0 {
				sinkByte ^= p[0]
			}
			return true
		})
		if cnt != 2 {
			panic("delta mutated in count")
		}
	})
	_ = sinkByte
}

func TestShortestPathAndComponentsZeroAlloc(t *testing.T) {
	rng := rand.New(rand.NewPCG(42, 7))
	r := randomAlgoReader(t, rng, 600, 2400)
	delta := randomAlgoOverlay(t, rng, r)

	weight := func(e CSREdge) uint64 { return uint64(e.Cond) }
	filter := EdgeFilter{MinConfidence: 30}
	pathBuf := make([]uint32, 0, 1024)
	members := make([]uint32, 0, delta.NodeCount())
	offsets := make([]uint32, 0, delta.NodeCount()+1)

	for _, g := range []struct {
		name string
		sp   func(src, dst uint32, dir Direction, w func(CSREdge) uint64, s *ShortestPathScratch, path []uint32) ([]uint32, uint64, bool)
		scc  func(EdgeFilter, *ComponentScratch, []uint32, []uint32) ([]uint32, []uint32)
		wcc  func(EdgeFilter, *ComponentScratch, []uint32, []uint32) ([]uint32, []uint32)
		n    uint32
	}{
		{"Reader", func(src, dst uint32, dir Direction, w func(CSREdge) uint64, s *ShortestPathScratch, path []uint32) ([]uint32, uint64, bool) {
			return r.ShortestPathInto(src, dst, dir, filter, w, s, path)
		}, r.StronglyConnectedComponentsInto, r.WeaklyConnectedComponentsInto, r.NodeCount()},
		{"DeltaOverlay", func(src, dst uint32, dir Direction, w func(CSREdge) uint64, s *ShortestPathScratch, path []uint32) ([]uint32, uint64, bool) {
			return delta.ShortestPathInto(src, dst, dir, filter, w, s, path)
		}, delta.StronglyConnectedComponentsInto, delta.WeaklyConnectedComponentsInto, delta.NodeCount()},
	} {
		var sp ShortestPathScratch
		sp.Prepare(g.n)
		var cs ComponentScratch
		cs.Prepare(g.n)

		// Pick a far reachable target so both search frontiers do real work.
		var dst uint32
		for d := g.n - 1; d > 0; d-- {
			if p, _, ok := g.sp(0, d, DirBoth, weight, &sp, pathBuf[:0]); ok && len(p) >= 4 {
				dst = d
				break
			}
		}
		if dst == 0 {
			t.Fatalf("%s: no reachable target with a 3+ hop path", g.name)
		}
		for _, dir := range []Direction{DirOut, DirBoth} {
			assertZeroAllocsAndMallocs(t, g.name+".ShortestPathInto(BFS)", 200, func() {
				pathBuf, _, _ = g.sp(0, dst, dir, nil, &sp, pathBuf[:0])
			})
			assertZeroAllocsAndMallocs(t, g.name+".ShortestPathInto(Dijkstra)", 200, func() {
				pathBuf, _, _ = g.sp(0, dst, dir, weight, &sp, pathBuf[:0])
			})
		}
		if p, _, ok := g.sp(0, dst, DirBoth, weight, &sp, pathBuf[:0]); !ok || len(p) < 2 {
			t.Fatalf("%s: measured path vanished", g.name)
		}
		for _, f := range []EdgeFilter{{}, filter} {
			assertZeroAllocsAndMallocs(t, g.name+".StronglyConnectedComponentsInto", 50, func() {
				members, offsets = g.scc(f, &cs, members[:0], offsets[:0])
				if len(members) != int(g.n) {
					panic("scc lost nodes")
				}
			})
			assertZeroAllocsAndMallocs(t, g.name+".WeaklyConnectedComponentsInto", 50, func() {
				members, offsets = g.wcc(f, &cs, members[:0], offsets[:0])
				if len(members) != int(g.n) {
					panic("wcc lost nodes")
				}
			})
		}
	}
}
