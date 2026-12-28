package graph

import (
	"errors"
	"slices"
	"testing"
)

func TestDeltaOverlayWalkPageRankAndSignedComponents(t *testing.T) {
	// Build sealed base graph:
	//   Root 0 covering [0, 5] (nodes 0..5)
	//   Anchor 6
	//   Signed nodes 7, 8, 9: 7 + 8 (type 1), 8 + 9 (type 1), 9 - 7 (type 2) -> internal contradiction
	//   3-way split nodes 10, 11, 12: 10 - 11, 11 - 12, 12 - 10 -> Davis clusterable (3 camps, 3 conflicts, 0 contradictions)
	const seed uint64 = 0x123456789abcdef0
	vb := NewVGraphBuilder(1)
	if err := vb.SetHashSeed(seed); err != nil {
		t.Fatal(err)
	}
	sp0, err := vb.AddSpan(Span{DocOrd: 11, StartByte: 50, EndByte: 150, Flags: 1})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := vb.AddNode(NodeMeta{
		KeyHash: HashKey(seed, []byte("root")),
		Tree:    TreeLink{Parent: InvalidNodeID, SubtreeEnd: 5},
	}); err != nil {
		t.Fatal(err)
	}
	for i := uint32(1); i <= 5; i++ {
		if _, err := vb.AddNode(NodeMeta{
			KeyHash: HashKey(seed, []byte{'c', byte('0' + i)}),
			Tree:    TreeLink{Parent: 0, SubtreeEnd: NodeID(i)},
		}); err != nil {
			t.Fatal(err)
		}
	}
	for i := uint32(6); i <= 12; i++ {
		if _, err := vb.AddNode(NodeMeta{
			KeyHash: HashKey(seed, []byte{'n', byte('a' + i - 6)}),
		}); err != nil {
			t.Fatal(err)
		}
	}

	// Anchor 6 -> 2 (inside subtree), using high uint8 type 200 to verify TypeClass support too.
	_ = vb.AddEdge(6, Edge{Target: 2, Span: sp0, FromDay: 100, Type: 200, Confidence: 200})
	// Sticky walk chain: 2 -> 3 (frozen at day 120), 3 -> 4 (day 110, kept), 3 -> 5 (day 150, excluded)
	_ = vb.AddEdge(2, Edge{Target: 3, Span: sp0, FromDay: 120, Type: 200, Confidence: 200, Condition: 1})
	_ = vb.AddEdge(3, Edge{Target: 4, Span: sp0, FromDay: 110, Type: 200, Confidence: 200})
	_ = vb.AddEdge(3, Edge{Target: 5, Span: sp0, FromDay: 150, Type: 200, Confidence: 200})

	// Internal contradiction cycle: 7 + 8, 8 + 9, 9 - 7
	_ = vb.AddEdge(7, Edge{Target: 8, Span: InvalidSpanID, FromDay: 100, Type: 1, Confidence: 200})
	_ = vb.AddEdge(8, Edge{Target: 9, Span: InvalidSpanID, FromDay: 100, Type: 1, Confidence: 200})
	_ = vb.AddEdge(9, Edge{Target: 7, Span: InvalidSpanID, FromDay: 100, Type: 2, Confidence: 200})

	// 3-way split: 10 - 11, 11 - 12, 12 - 10
	_ = vb.AddEdge(10, Edge{Target: 11, Span: InvalidSpanID, FromDay: 100, Type: 2, Confidence: 200})
	_ = vb.AddEdge(11, Edge{Target: 12, Span: InvalidSpanID, FromDay: 100, Type: 2, Confidence: 200})
	_ = vb.AddEdge(12, Edge{Target: 10, Span: InvalidSpanID, FromDay: 100, Type: 2, Confidence: 200})

	raw, err := vb.SealBytes()
	if err != nil {
		t.Fatal(err)
	}
	vr, err := OpenVGraphBytes(raw)
	if err != nil {
		t.Fatal(err)
	}
	defer vr.Close()

	// 1. DeltaOverlay with nested overlay nodes X -> root 0, Y -> X (nested!),
	//    and tombstoning 8 + 9 to resolve the internal contradiction into a 2-camp conflict!
	db, err := NewDeltaBuilder(vr, 2)
	if err != nil {
		t.Fatal(err)
	}
	nodeX, err := db.AddNode(NodeMeta{KeyHash: HashKey(seed, []byte("added-x"))})
	if err != nil {
		t.Fatal(err)
	}
	nodeY, err := db.AddNode(NodeMeta{KeyHash: HashKey(seed, []byte("added-y"))})
	if err != nil {
		t.Fatal(err)
	}
	if err := db.SetAddedNodeBaseAncestor(nodeX, 0); err != nil {
		t.Fatal(err)
	}
	if err := db.SetAddedNodeBaseAncestor(nodeY, nodeX); err != nil {
		t.Fatal(err)
	}
	if err := db.AddEdge(6, Edge{Target: nodeY, Span: sp0, FromDay: 100, Type: 200, Confidence: 200}); err != nil {
		t.Fatal(err)
	}
	okRem, err := db.TombstoneBaseEdgeMatching(8, Edge{Target: 9, Span: InvalidSpanID, FromDay: 100, Type: 1, Confidence: 200})
	if err != nil || !okRem {
		t.Fatalf("TombstoneBaseEdgeMatching = (%v, %v)", okRem, err)
	}
	ov, err := db.Build()
	if err != nil {
		t.Fatal(err)
	}
	defer ov.Close()

	if anc, ok := ov.AddedNodeBaseAncestor(nodeY); !ok || anc != 0 {
		t.Fatalf("nested AddedNodeBaseAncestor(nodeY) = (%d, %v), want (0, true)", anc, ok)
	}
	if p, ok := ov.AddedNodeParent(nodeY); !ok || p != nodeX {
		t.Fatalf("AddedNodeParent(nodeY) = (%d, %v), want (%d, true)", p, ok, nodeX)
	}
	if !ov.SubtreeContains(0, nodeY) {
		t.Fatal("ov.SubtreeContains(0, nodeY) = false, want true")
	}
	// P0-1: overlay-added ancestor nodeX must contain explicit child nodeY!
	if !ov.SubtreeContains(nodeX, nodeY) {
		t.Fatal("ov.SubtreeContains(nodeX, nodeY) = false, want true")
	}
	if ov.SubtreeContains(nodeY, nodeX) {
		t.Fatal("ov.SubtreeContains(nodeY, nodeX) = true, want false")
	}
	h := NewHandle(ov)
	if !h.SubtreeContains(0, nodeY) || !h.SubtreeContains(nodeX, nodeY) {
		t.Fatal("Handle(ov).SubtreeContains failed for nested overlay ancestor")
	}
	nested := NewHandle(h)
	if !nested.SubtreeContains(nodeX, nodeY) {
		t.Fatal("nested Handle.SubtreeContains = false, want true")
	}
	if a, ok := AnalyzerOf(nested); !ok || a != Analyzer(ov) {
		t.Fatalf("AnalyzerOf(nested handle) = (%T, %v), want the overlay", a, ok)
	}
	// P1-5: nil views / nil handles / typed nils must NEVER panic.
	var nilHandle *Handle
	var nilOverlay *DeltaOverlay
	var nilReader *VGraphReader
	if a, ok := AnalyzerOf(nil); ok || a != nil {
		t.Fatalf("AnalyzerOf(nil) = (%v, %v), want (nil, false)", a, ok)
	}
	if nilHandle.SubtreeContains(0, 0) ||
		(&Handle{}).SubtreeContains(0, 0) ||
		NewHandle(nil).SubtreeContains(0, 0) ||
		NewHandle(nilOverlay).SubtreeContains(0, 0) ||
		NewHandle(nilReader).SubtreeContains(0, 0) {
		t.Fatal("nil/empty SubtreeContains must return false without panicking")
	}
	var is IntersectScratch
	is.Prepare(ov.NodeCount())
	gotInter := ov.SubtreeUnionIntersectInto(6, 0, EdgeFilter{}, &is, nil)
	if !slices.Equal(gotInter, []NodeID{2, nodeY}) {
		t.Fatalf("ov.SubtreeUnionIntersectInto(6, 0) = %v, want [2 %d]", gotInter, nodeY)
	}
	gotOvAnc := ov.SubtreeUnionIntersectInto(6, nodeX, EdgeFilter{}, &is, nil)
	if !slices.Equal(gotOvAnc, []NodeID{nodeY}) {
		t.Fatalf("ov.SubtreeUnionIntersectInto(6, nodeX) = %v, want [%d]", gotOvAnc, nodeY)
	}

	// Verify RemoveAddedEdgeMatching on graph.DeltaBuilder (CoW child overlay).
	dbChild, err := DeriveDeltaBuilder(ov, 3)
	if err != nil {
		t.Fatal(err)
	}
	if ok, err := dbChild.RemoveAddedEdgeMatching(6, Edge{Target: nodeY, Span: sp0, FromDay: 100, Type: 200, Confidence: 200}); err != nil || !ok {
		t.Fatalf("RemoveAddedEdgeMatching = (%v, %v), want (true, nil)", ok, err)
	}
	ovChild, err := dbChild.Build()
	if err != nil {
		t.Fatal(err)
	}
	defer ovChild.Close()
	if gotChild := ovChild.SubtreeUnionIntersectInto(6, nodeX, EdgeFilter{}, &is, nil); len(gotChild) != 0 {
		t.Fatalf("ovChild after RemoveAddedEdgeMatching = %v, want empty", gotChild)
	}

	// 2. PushPPRInto with TypeWeights + HubVectorTable on VGraphReader and DeltaOverlay.
	var pps PushPPRScratch
	pps.Prepare(64)
	var weights [256]uint32
	weights[200] = 3
	hubTable := NewHubVectorTable([]HubVectorInput{
		{Node: 2, Entries: []HubVectorEntry{{Node: 2, WeightQ30: PPRScale / 2}, {Node: 3, WeightQ30: PPRScale / 4}}},
	})
	pprCfg := PushPPRConfig{TopK: 8, Dir: DirOut, TypeWeights: &weights, HubTable: hubTable}
	scoresR := vr.PushPPRInto([]NodeID{6}, pprCfg, &pps, nil)
	if st := pps.LastStats(); st.MassP+st.MassR+st.Lost != PPRScale || st.HubMass == 0 || len(scoresR) == 0 {
		t.Fatalf("vr.PushPPRInto stats=%+v scores=%+v", st, scoresR)
	}
	scoresOv := ov.PushPPRInto([]NodeID{6}, pprCfg, &pps, nil)
	if st := pps.LastStats(); st.MassP+st.MassR+st.Lost != PPRScale || len(scoresOv) == 0 {
		t.Fatalf("ov.PushPPRInto stats=%+v scores=%+v", st, scoresOv)
	}

	// 3. TypedWalkInto (sticky-day DFA + full uint8 TypeClass + WalkLimits).
	var typeClass [256]uint8
	for i := range typeClass {
		typeClass[i] = 255
	}
	typeClass[200] = 0
	dfa := &WalkDFA{
		NumStates:  2,
		StartState: 0,
		AcceptMask: 0x03,
		MaxDepth:   4,
		Limits:     WalkLimits{MaxVisits: 64, MaxFanoutPerState: 32},
		TypeClass:  &typeClass,
		Transitions: []WalkTransition{
			{FromState: 0, ToState: 0, Dir: DirOut, EdgeTypeMask: 1 << 0, CondMask: 1, CondEq: 0},
			{FromState: 0, ToState: 1, Dir: DirOut, EdgeTypeMask: 1 << 0, CondMask: 1, CondEq: 1, FreezeDay: true},
			{FromState: 1, ToState: 1, Dir: DirOut, EdgeTypeMask: 1 << 0},
		},
	}
	var ws WalkScratch
	ws.Prepare(32)
	hits, trunc, err := vr.TypedWalkInto(dfa, []NodeID{6}, 200, &ws, nil)
	if err != nil || trunc != WalkTruncatedNone {
		t.Fatalf("vr.TypedWalkInto: trunc=0x%x err=%v", trunc, err)
	}
	if len(hits) != 3 || hits[0].Node != 2 || hits[1].Node != 3 || hits[1].EffectiveDay != 120 ||
		hits[2].Node != 4 || hits[2].EffectiveDay != 120 {
		t.Fatalf("vr.TypedWalkInto hits = %+v", hits)
	}
	ovHits, ovTrunc, err := ov.TypedWalkInto(dfa, []NodeID{6}, 200, &ws, nil)
	if err != nil || ovTrunc != WalkTruncatedNone {
		t.Fatalf("ov.TypedWalkInto: trunc=0x%x err=%v", ovTrunc, err)
	}
	if len(ovHits) != 4 || ovHits[1].Node != nodeY {
		t.Fatalf("ov.TypedWalkInto hits = %+v, want 4 hits including nodeY", ovHits)
	}

	// 4. SignedComponentsInto (Davis clusterability): 3-way split + internal contradiction + tombstone fix.
	var ss SignedScratch
	ss.Grow(16)
	res3Way, err := vr.SignedComponentsInto([]NodeID{10, 11, 12}, 1<<1, 1<<2, 200, &ss)
	if err != nil {
		t.Fatalf("vr.SignedComponentsInto(3-way): %v", err)
	}
	if !res3Way.Clusterable() || len(res3Way.Components) != 3 || len(res3Way.Conflicts) != 3 || len(res3Way.InternalContradictions) != 0 {
		t.Fatalf("3-way split = %+v, want 3 clusterable comps + 3 conflicts", res3Way)
	}

	resBase, err := vr.SignedComponentsInto([]NodeID{7, 8, 9}, 1<<1, 1<<2, 200, &ss)
	if err != nil {
		t.Fatalf("vr.SignedComponentsInto(contradiction): %v", err)
	}
	if resBase.Clusterable() || resBase.ContradictoryCount != 1 || len(resBase.InternalContradictions) != 1 {
		t.Fatalf("base contradiction = %+v, want 1 internal contradiction", resBase)
	}

	resOv, err := ov.SignedComponentsInto([]NodeID{7, 8, 9}, 1<<1, 1<<2, 200, &ss)
	if err != nil {
		t.Fatalf("ov.SignedComponentsInto: %v", err)
	}
	if !resOv.Clusterable() || len(resOv.Components) != 2 || len(resOv.Conflicts) != 1 || len(resOv.InternalContradictions) != 0 {
		t.Fatalf("overlay tombstoned cycle = %+v, want 2 clusterable camps with 1 conflict", resOv)
	}

	// FixedCapacity overflow returns ErrScratchTooSmall.
	var fixedSS SignedScratch
	fixedSS.FixedCapacity = true
	if _, err := vr.SignedComponentsInto([]NodeID{7, 8, 9}, 1<<1, 1<<2, 200, &fixedSS); !errors.Is(err, ErrScratchTooSmall) {
		t.Fatalf("fixed scratch overflow err = %v, want ErrScratchTooSmall", err)
	}
	// TypeClass on graph.SignedScratch + PrepareWithEdgeCap.
	var signedTC [256]uint8
	for i := range signedTC {
		signedTC[i] = 255
	}
	signedTC[200] = 3
	var tcSS SignedScratch
	tcSS.PrepareWithEdgeCap(64, 128)
	tcSS.FixedCapacity = true
	tcSS.TypeClass = &signedTC
	if tcSS.EdgeCapacity() < 128 {
		t.Fatalf("graph.SignedScratch.EdgeCapacity() = %d, want >= 128", tcSS.EdgeCapacity())
	}
	resTC, err := vr.SignedComponentsInto([]NodeID{2, 3, 4}, 1<<3, 0, 200, &tcSS)
	if err != nil || len(resTC.Components) != 1 || resTC.Components[0].Size != 3 {
		t.Fatalf("TypeClass SignedComponentsInto = (%+v, %v), want 1 component of size 3", resTC, err)
	}
	if _, err := vr.SignedComponentsInto([]NodeID{7}, 1<<1, 1<<1, 200, &ss); !errors.Is(err, ErrInvalidSignedMasks) {
		t.Fatalf("overlap err = %v, want ErrInvalidSignedMasks", err)
	}
	if _, _, err := vr.TypedWalkInto(nil, []NodeID{6}, 200, &ws, nil); !errors.Is(err, ErrInvalidDFA) {
		t.Fatalf("nil dfa err = %v, want ErrInvalidDFA", err)
	}
}
