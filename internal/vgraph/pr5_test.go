package vgraph

import (
	"errors"
	"math"
	"slices"
	"sync"
	"testing"

	"github.com/thesyncim/vibedb/internal/idxutil"
)

func TestDeltaOverlayAddedNodeBaseAncestorSubtreeUnionIntersect(t *testing.T) {
	// Base graph:
	//   root R=0 with subtree [0, 5] (nodes 0..5; node 2 is a child leaf)
	//   anchor A=6
	//   external E1=7 (connected to A)
	//   external E2=8 (connected to A)
	//   heavy hub H=9 (connected to 64 unrelated nodes + E1 + X to exercise useSubtreeScan)
	//   unrelated nodes 10..73
	const (
		rootR  uint32 = 0
		sub2   uint32 = 2
		ancA   uint32 = 6
		extE1  uint32 = 7
		extE2  uint32 = 8
		hubH   uint32 = 9
		extraN uint32 = 64
	)
	baseTotal := uint32(10) + extraN

	buildBase := func() *Builder {
		b := NewBuilder(1)
		if _, err := b.AddNode(NodeMeta{
			KeyHash: 1000,
			Tree:    TreeLink{Parent: InvalidNodeID, SubtreeEnd: 5},
		}); err != nil {
			t.Fatal(err)
		}
		for i := uint32(1); i <= 5; i++ {
			if _, err := b.AddNode(NodeMeta{
				KeyHash: 1000 + uint64(i),
				Tree:    TreeLink{Parent: rootR, SubtreeEnd: i},
			}); err != nil {
				t.Fatal(err)
			}
		}
		for i := uint32(6); i < baseTotal; i++ {
			if _, err := b.AddNode(NodeMeta{KeyHash: 1000 + uint64(i)}); err != nil {
				t.Fatal(err)
			}
		}
		if err := b.AddEdge(ancA, CSREdge{Target: 3, Span: InvalidSpanID, FromDay: 100, Type: 1, Conf: 200}); err != nil {
			t.Fatal(err)
		}
		if err := b.AddEdge(ancA, CSREdge{Target: extE1, Span: InvalidSpanID, FromDay: 100, Type: 1, Conf: 200}); err != nil {
			t.Fatal(err)
		}
		if err := b.AddEdge(ancA, CSREdge{Target: extE2, Span: InvalidSpanID, FromDay: 200, Type: 1, Conf: 200}); err != nil {
			t.Fatal(err)
		}
		if err := b.AddEdge(hubH, CSREdge{Target: extE1, Span: InvalidSpanID, FromDay: 100, Type: 1, Conf: 200}); err != nil {
			t.Fatal(err)
		}
		for i := uint32(10); i < baseTotal; i++ {
			if err := b.AddEdge(hubH, CSREdge{Target: i, Span: InvalidSpanID, FromDay: 100, Type: 1, Conf: 200}); err != nil {
				t.Fatal(err)
			}
			for k := uint32(0); k < 4; k++ {
				target := uint32(10) + ((i - 10 + k + 1) % extraN)
				if err := b.AddEdge(i, CSREdge{Target: target, Span: InvalidSpanID, FromDay: 100, Type: 1, Conf: 200}); err != nil {
					t.Fatal(err)
				}
			}
		}
		return b
	}

	rawBase, err := buildBase().SealBytes()
	if err != nil {
		t.Fatal(err)
	}
	base, err := OpenBytes(rawBase)
	if err != nil {
		t.Fatal(err)
	}
	defer base.Close()

	// Build DeltaOverlay:
	//   - Add node X (ord >= baseTotal) with BaseAncestor = R (0), edges A -> X (day 100) and E1 -> X (day 100)
	//   - Add nested overlay chain: Y -> sub2 (explicit), Z -> Y (Tree.Parent), W -> Z (explicit overlay ancestor!)
	//     So W -> Z -> Y -> sub2 tests multi-level nested overlay chain resolution to nearest base ancestor!
	const (
		keyX uint64 = 9001
		keyY uint64 = 9002
		keyZ uint64 = 9003
		keyW uint64 = 9004
	)
	db, err := NewDeltaBuilder(base, 2)
	if err != nil {
		t.Fatal(err)
	}
	if err := db.SetAddedNodeBaseAncestor(rootR, rootR); !errors.Is(err, ErrInvalidNodeID) {
		t.Fatalf("base node as addedID err = %v, want ErrInvalidNodeID", err)
	}
	nodeX, err := db.AddNode(NodeMeta{KeyHash: keyX, Kind: 7})
	if err != nil {
		t.Fatal(err)
	}
	if nodeX != baseTotal {
		t.Fatalf("nodeX = %d, want %d", nodeX, baseTotal)
	}
	if err := db.SetAddedNodeBaseAncestor(nodeX, nodeX); !errors.Is(err, ErrInvalidTree) {
		t.Fatalf("self ancestor err = %v, want ErrInvalidTree", err)
	}
	if err := db.SetAddedNodeBaseAncestor(nodeX, baseTotal+99); !errors.Is(err, ErrInvalidNodeID) {
		t.Fatalf("out-of-range ancestor err = %v, want ErrInvalidNodeID", err)
	}
	if err := db.SetAddedNodeBaseAncestor(nodeX, rootR); err != nil {
		t.Fatal(err)
	}

	nodeY, err := db.AddNode(NodeMeta{
		KeyHash: keyY,
		Kind:    7,
		Tree:    TreeLink{Parent: InvalidNodeID, SubtreeEnd: baseTotal + 2},
	})
	if err != nil {
		t.Fatal(err)
	}
	nodeZ, err := db.AddNode(NodeMeta{
		KeyHash: keyZ,
		Kind:    7,
		Tree:    TreeLink{Parent: nodeY, SubtreeEnd: baseTotal + 2},
	})
	if err != nil {
		t.Fatal(err)
	}
	// Separate overlay leaf W explicitly attached to overlay node Z (3-level nested chain W -> Z -> Y -> sub2).
	nodeW, err := db.AddNode(NodeMeta{KeyHash: keyW, Kind: 7})
	if err != nil {
		t.Fatal(err)
	}
	if err := db.SetAddedNodeBaseAncestor(nodeY, sub2); err != nil {
		t.Fatal(err)
	}
	if err := db.SetAddedNodeBaseAncestor(nodeW, nodeZ); err != nil {
		t.Fatal(err)
	}

	if err := db.AddEdge(ancA, CSREdge{Target: nodeX, Span: InvalidSpanID, FromDay: 100, Type: 1, Conf: 200}); err != nil {
		t.Fatal(err)
	}
	if err := db.AddEdge(extE1, CSREdge{Target: nodeX, Span: InvalidSpanID, FromDay: 100, Type: 1, Conf: 200}); err != nil {
		t.Fatal(err)
	}
	if err := db.AddEdge(extE2, CSREdge{Target: nodeW, Span: InvalidSpanID, FromDay: 200, Type: 1, Conf: 200}); err != nil {
		t.Fatal(err)
	}
	if err := db.AddEdge(nodeY, CSREdge{Target: ancA, Span: InvalidSpanID, FromDay: 150, Type: 1, Conf: 200}); err != nil {
		t.Fatal(err)
	}
	if err := db.AddEdge(hubH, CSREdge{Target: nodeX, Span: InvalidSpanID, FromDay: 100, Type: 1, Conf: 200}); err != nil {
		t.Fatal(err)
	}

	delta, err := db.Build()
	if err != nil {
		t.Fatal(err)
	}
	defer delta.Close()

	// Verify nested chain resolution on DeltaOverlay.
	if anc, ok := delta.AddedNodeBaseAncestor(nodeX); !ok || anc != rootR {
		t.Fatalf("AddedNodeBaseAncestor(X) = (%d, %v), want (%d, true)", anc, ok, rootR)
	}
	if anc, ok := delta.AddedNodeBaseAncestor(nodeY); !ok || anc != sub2 {
		t.Fatalf("AddedNodeBaseAncestor(Y) = (%d, %v), want (%d, true)", anc, ok, sub2)
	}
	if anc, ok := delta.AddedNodeBaseAncestor(nodeZ); !ok || anc != sub2 {
		t.Fatalf("AddedNodeBaseAncestor(Z) = (%d, %v), want (%d, true)", anc, ok, sub2)
	}
	if anc, ok := delta.AddedNodeBaseAncestor(nodeW); !ok || anc != sub2 {
		t.Fatalf("AddedNodeBaseAncestor(W nested) = (%d, %v), want (%d, true)", anc, ok, sub2)
	}
	if !delta.SubtreeContains(rootR, nodeX) || !delta.SubtreeContains(rootR, nodeW) {
		t.Fatal("root R must contain X and nested W")
	}
	if !delta.SubtreeContains(sub2, nodeY) || !delta.SubtreeContains(sub2, nodeZ) || !delta.SubtreeContains(sub2, nodeW) {
		t.Fatal("sub2 must contain Y, Z, and nested W")
	}
	if delta.SubtreeContains(sub2, nodeX) || delta.SubtreeContains(1, nodeX) {
		t.Fatal("sub2/1 must not contain X (attached to rootR)")
	}
	// P0-1: overlay-added ancestors (nodeY and nodeZ) MUST contain explicit nested descendant nodeW!
	if !delta.SubtreeContains(nodeY, nodeZ) || !delta.SubtreeContains(nodeY, nodeW) || !delta.SubtreeContains(nodeZ, nodeW) {
		t.Fatal("overlay-added ancestors nodeY and nodeZ must contain nested descendant nodeW")
	}
	if delta.SubtreeContains(nodeW, nodeZ) || delta.SubtreeContains(nodeZ, nodeY) || delta.SubtreeContains(nodeY, nodeX) {
		t.Fatal("unexpected inverse or sibling subtree containment among overlay nodes")
	}
	if p, ok := delta.AddedNodeParent(nodeW); !ok || p != nodeZ {
		t.Fatalf("AddedNodeParent(W) = (%d, %v), want (%d, true)", p, ok, nodeZ)
	}
	if p, ok := delta.AddedNodeParent(nodeZ); !ok || p != nodeY {
		t.Fatalf("AddedNodeParent(Z) = (%d, %v), want (%d, true)", p, ok, nodeY)
	}
	if p, ok := delta.AddedNodeParent(nodeY); !ok || p != sub2 {
		t.Fatalf("AddedNodeParent(Y) = (%d, %v), want (%d, true)", p, ok, sub2)
	}

	// Build exact compacted resealed VGRAPH01 where X sits under R and Y->Z->W sit under sub2.
	cb := NewBuilder(2)
	addComp := func(kh uint64, tr TreeLink) uint32 {
		id, err := cb.AddNode(NodeMeta{KeyHash: kh, Tree: tr})
		if err != nil {
			t.Fatal(err)
		}
		return id
	}
	cR := addComp(1000, TreeLink{Parent: InvalidNodeID, SubtreeEnd: 9})
	addComp(1001, TreeLink{Parent: cR, SubtreeEnd: 1})
	cSub2 := addComp(1002, TreeLink{Parent: cR, SubtreeEnd: 5})
	cY := addComp(keyY, TreeLink{Parent: cSub2, SubtreeEnd: 5})
	cZ := addComp(keyZ, TreeLink{Parent: cY, SubtreeEnd: 5})
	cW := addComp(keyW, TreeLink{Parent: cZ, SubtreeEnd: 5})
	c3 := addComp(1003, TreeLink{Parent: cR, SubtreeEnd: 6})
	addComp(1004, TreeLink{Parent: cR, SubtreeEnd: 7})
	addComp(1005, TreeLink{Parent: cR, SubtreeEnd: 8})
	cX := addComp(keyX, TreeLink{Parent: cR, SubtreeEnd: 9})
	cA := addComp(1006, TreeLink{})
	cE1 := addComp(1007, TreeLink{})
	cE2 := addComp(1008, TreeLink{})
	cH := addComp(1009, TreeLink{})
	cExtraStart := cH + 1
	for i := uint32(10); i < baseTotal; i++ {
		addComp(1000+uint64(i), TreeLink{})
	}

	compEdges := []struct {
		src uint32
		e   CSREdge
	}{
		{cA, CSREdge{Target: c3, Span: InvalidSpanID, FromDay: 100, Type: 1, Conf: 200}},
		{cA, CSREdge{Target: cE1, Span: InvalidSpanID, FromDay: 100, Type: 1, Conf: 200}},
		{cA, CSREdge{Target: cE2, Span: InvalidSpanID, FromDay: 200, Type: 1, Conf: 200}},
		{cA, CSREdge{Target: cX, Span: InvalidSpanID, FromDay: 100, Type: 1, Conf: 200}},
		{cE1, CSREdge{Target: cX, Span: InvalidSpanID, FromDay: 100, Type: 1, Conf: 200}},
		{cE2, CSREdge{Target: cW, Span: InvalidSpanID, FromDay: 200, Type: 1, Conf: 200}},
		{cY, CSREdge{Target: cA, Span: InvalidSpanID, FromDay: 150, Type: 1, Conf: 200}},
		{cH, CSREdge{Target: cE1, Span: InvalidSpanID, FromDay: 100, Type: 1, Conf: 200}},
		{cH, CSREdge{Target: cX, Span: InvalidSpanID, FromDay: 100, Type: 1, Conf: 200}},
	}
	for _, ce := range compEdges {
		if err := cb.AddEdge(ce.src, ce.e); err != nil {
			t.Fatal(err)
		}
	}
	for i := uint32(0); i < extraN; i++ {
		u := cExtraStart + i
		if err := cb.AddEdge(cH, CSREdge{Target: u, Span: InvalidSpanID, FromDay: 100, Type: 1, Conf: 200}); err != nil {
			t.Fatal(err)
		}
		for k := uint32(0); k < 4; k++ {
			target := cExtraStart + ((i + k + 1) % extraN)
			if err := cb.AddEdge(u, CSREdge{Target: target, Span: InvalidSpanID, FromDay: 100, Type: 1, Conf: 200}); err != nil {
				t.Fatal(err)
			}
		}
	}
	rawComp, err := cb.SealBytes()
	if err != nil {
		t.Fatal(err)
	}
	comp, err := OpenBytes(rawComp)
	if err != nil {
		t.Fatal(err)
	}
	defer comp.Close()

	keysOfDelta := func(ids []uint32) []uint64 {
		out := make([]uint64, len(ids))
		for i, id := range ids {
			m, ok := delta.NodeMeta(id)
			if !ok {
				t.Fatalf("delta.NodeMeta(%d) missing", id)
			}
			out[i] = m.KeyHash
		}
		slices.Sort(out)
		return out
	}
	keysOfComp := func(ids []uint32) []uint64 {
		out := make([]uint64, len(ids))
		for i, id := range ids {
			m, ok := comp.NodeMeta(id)
			if !ok {
				t.Fatalf("comp.NodeMeta(%d) missing", id)
			}
			out[i] = m.KeyHash
		}
		slices.Sort(out)
		return out
	}

	// P0-1: Verify all-pairs SubtreeContains parity between DeltaOverlay and compacted reseal,
	// including overlay-added ancestors Y and Z!
	deltaPairNodes := []uint32{rootR, 1, sub2, 3, nodeX, nodeY, nodeZ, nodeW}
	compPairNodes := []uint32{cR, 1, cSub2, c3, cX, cY, cZ, cW}
	for i := range deltaPairNodes {
		for j := range deltaPairNodes {
			gotD := delta.SubtreeContains(deltaPairNodes[i], deltaPairNodes[j])
			gotC := comp.SubtreeContains(compPairNodes[i], compPairNodes[j])
			if gotD != gotC {
				t.Fatalf("SubtreeContains parity mismatch pair (%d,%d): delta(%d,%d)=%v comp(%d,%d)=%v",
					i, j, deltaPairNodes[i], deltaPairNodes[j], gotD, compPairNodes[i], compPairNodes[j], gotC)
			}
		}
	}

	var scDelta, scComp IntersectScratch
	scDelta.Prepare(delta.NodeCount())
	scComp.Prepare(comp.NodeCount())

	cases := []struct {
		name         string
		deltaAnchor  uint32
		deltaRoot    uint32
		compAnchor   uint32
		compRoot     uint32
		dir          Direction
		directOnly   bool
		filter       EdgeFilter
		mustContainK []uint64
	}{
		{
			name:         "anchor_A_root_R_DirBoth",
			deltaAnchor:  ancA,
			deltaRoot:    rootR,
			compAnchor:   cA,
			compRoot:     cR,
			dir:          DirBoth,
			mustContainK: []uint64{1003, 1007, 1008, keyX, keyY},
		},
		{
			name:         "anchor_A_root_R_DirectOnly",
			deltaAnchor:  ancA,
			deltaRoot:    rootR,
			compAnchor:   cA,
			compRoot:     cR,
			dir:          DirBoth,
			directOnly:   true,
			mustContainK: []uint64{1003, keyX, keyY},
		},
		{
			name:         "anchor_A_root_R_DirOut",
			deltaAnchor:  ancA,
			deltaRoot:    rootR,
			compAnchor:   cA,
			compRoot:     cR,
			dir:          DirOut,
			mustContainK: []uint64{1003, 1007, 1008, keyX},
		},
		{
			name:         "anchor_A_root_R_DirIn",
			deltaAnchor:  ancA,
			deltaRoot:    rootR,
			compAnchor:   cA,
			compRoot:     cR,
			dir:          DirIn,
			mustContainK: []uint64{keyY},
		},
		{
			name:         "anchor_A_root_R_AsOf150",
			deltaAnchor:  ancA,
			deltaRoot:    rootR,
			compAnchor:   cA,
			compRoot:     cR,
			dir:          DirBoth,
			filter:       EdgeFilter{HasMaxFromDay: true, MaxFromDay: 150},
			mustContainK: []uint64{1003, 1007, keyX, keyY},
		},
		{
			name:         "anchor_A_sub2_DirBoth_nested_W",
			deltaAnchor:  ancA,
			deltaRoot:    sub2,
			compAnchor:   cA,
			compRoot:     cSub2,
			dir:          DirBoth,
			mustContainK: []uint64{1008, keyY},
		},
		{
			name:         "anchor_A_overlayAncestor_Y_DirBoth",
			deltaAnchor:  ancA,
			deltaRoot:    nodeY,
			compAnchor:   cA,
			compRoot:     cY,
			dir:          DirBoth,
			mustContainK: []uint64{1008, keyY},
		},
		{
			name:         "anchor_A_overlayAncestor_Y_DirOut",
			deltaAnchor:  ancA,
			deltaRoot:    nodeY,
			compAnchor:   cA,
			compRoot:     cY,
			dir:          DirOut,
			mustContainK: []uint64{1008},
		},
		{
			name:         "anchor_A_overlayAncestor_Y_DirIn",
			deltaAnchor:  ancA,
			deltaRoot:    nodeY,
			compAnchor:   cA,
			compRoot:     cY,
			dir:          DirIn,
			mustContainK: []uint64{keyY},
		},
		{
			name:         "anchor_A_overlayAncestor_Y_DirectOnly",
			deltaAnchor:  ancA,
			deltaRoot:    nodeY,
			compAnchor:   cA,
			compRoot:     cY,
			dir:          DirBoth,
			directOnly:   true,
			mustContainK: []uint64{keyY},
		},
		{
			name:         "anchor_A_overlayAncestor_Z_DirBoth_reaches_W",
			deltaAnchor:  ancA,
			deltaRoot:    nodeZ,
			compAnchor:   cA,
			compRoot:     cZ,
			dir:          DirBoth,
			mustContainK: []uint64{1008},
		},
		{
			name:         "heavy_hub_H_root_R_useSubtreeScan",
			deltaAnchor:  hubH,
			deltaRoot:    rootR,
			compAnchor:   cH,
			compRoot:     cR,
			dir:          DirOut,
			mustContainK: []uint64{1007, keyX},
		},
	}

	if delta.hasDeltaInRange(rootR, 5) {
		t.Fatal("expected base range [0,5] to have zero delta bits so hub H exercises useSubtreeScan")
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			scDelta.Dir = tc.dir
			scDelta.DirectOnly = tc.directOnly
			scComp.Dir = tc.dir
			scComp.DirectOnly = tc.directOnly

			gotDelta := delta.SubtreeUnionIntersectInto(tc.deltaAnchor, tc.deltaRoot, tc.filter, &scDelta, nil)
			gotComp := comp.SubtreeUnionIntersectInto(tc.compAnchor, tc.compRoot, tc.filter, &scComp, nil)

			dk := keysOfDelta(gotDelta)
			ck := keysOfComp(gotComp)
			if !slices.Equal(dk, ck) {
				t.Fatalf("DeltaOverlay vs compacted reseal mismatch:\ndelta keys: %v (ids=%v)\ncomp  keys: %v (ids=%v)",
					dk, gotDelta, ck, gotComp)
			}
			for _, wantK := range tc.mustContainK {
				if !slices.Contains(dk, wantK) {
					t.Fatalf("result %v missing expected key %d", dk, wantK)
				}
			}
		})
	}

	// Verify nested overlay cycle & dangling explicit chain are rejected at Build time.
	dbCyc, err := NewDeltaBuilder(base, 4)
	if err != nil {
		t.Fatal(err)
	}
	c1, _ := dbCyc.AddNode(NodeMeta{})
	c2, _ := dbCyc.AddNode(NodeMeta{})
	_ = dbCyc.SetAddedNodeBaseAncestor(c1, c2)
	_ = dbCyc.SetAddedNodeBaseAncestor(c2, c1)
	if _, err := dbCyc.Build(); !errors.Is(err, ErrInvalidTree) {
		t.Fatalf("cyclic overlay ancestors err = %v, want ErrInvalidTree", err)
	}

	dbDang, err := NewDeltaBuilder(base, 5)
	if err != nil {
		t.Fatal(err)
	}
	u1, _ := dbDang.AddNode(NodeMeta{})
	u2, _ := dbDang.AddNode(NodeMeta{})
	_ = dbDang.SetAddedNodeBaseAncestor(u2, u1) // u1 has no base ancestor
	if _, err := dbDang.Build(); !errors.Is(err, ErrInvalidTree) {
		t.Fatalf("dangling overlay ancestor chain err = %v, want ErrInvalidTree", err)
	}

	// Verify chained DeriveDeltaBuilder preserves nested attachments and allows clearing.
	db2, err := DeriveDeltaBuilder(delta, 3)
	if err != nil {
		t.Fatal(err)
	}
	if err := db2.SetAddedNodeBaseAncestor(nodeX, InvalidNodeID); err != nil {
		t.Fatal(err)
	}
	d2, err := db2.Build()
	if err != nil {
		t.Fatal(err)
	}
	defer d2.Close()

	if _, ok := d2.AddedNodeBaseAncestor(nodeX); ok {
		t.Fatal("nodeX base ancestor should have been cleared in d2")
	}
	if anc, ok := d2.AddedNodeBaseAncestor(nodeW); !ok || anc != sub2 {
		t.Fatalf("nodeW nested base ancestor in d2 = (%d, %v), want (%d, true)", anc, ok, sub2)
	}
}

func TestPushPPRMassConservationClosedFormDanglingTypeWeightsAndParity(t *testing.T) {
	// 1. Closed-form dangling absorption on an isolated sink node:
	//    absorbs 100% of PPRScale in a single O(1) push!
	bIso := NewBuilder(1)
	_, _ = bIso.AddNode(NodeMeta{KeyHash: 1})
	isoRaw, err := bIso.SealBytes()
	if err != nil {
		t.Fatal(err)
	}
	rIso, err := OpenBytes(isoRaw)
	if err != nil {
		t.Fatal(err)
	}
	defer rIso.Close()

	var sc PushPPRScratch
	sc.Prepare(64)
	isoScores := rIso.PushPPRInto([]uint32{0}, PushPPRConfig{Alpha: DefaultPPRAlpha, Epsilon: DefaultPPREpsilon}, &sc, nil)
	isoSt := sc.LastStats()
	if isoSt.Pushes != 1 || len(isoScores) != 1 || isoScores[0].Score != PPRScale || isoSt.MassP != PPRScale || isoSt.MassR != 0 || isoSt.Lost != 0 {
		t.Fatalf("closed-form dangling absorption failed: scores=%+v stats=%+v", isoScores, isoSt)
	}

	// 2. Main graph with self-loop, dangling sink, type weights, and type-9 hub fanout exclusion.
	b := NewBuilder(1)
	for i := range 56 {
		if _, err := b.AddNode(NodeMeta{KeyHash: uint64(i) + 1}); err != nil {
			t.Fatal(err)
		}
	}
	coreEdges := []struct {
		src, dst uint32
		typ      uint8
	}{
		{0, 1, 1},
		{0, 2, 2},
		{0, 0, 1}, // self-loop testing exact conservation
		{1, 2, 1},
		{1, 4, 1}, // dangling sink (absorbed closed-form!)
		{2, 0, 1},
		{2, 3, 1},
		{3, 5, 2},
		{5, 0, 2},
	}
	for _, e := range coreEdges {
		if err := b.AddEdge(e.src, CSREdge{Target: e.dst, Span: InvalidSpanID, Type: e.typ, Conf: 200}); err != nil {
			t.Fatal(err)
		}
	}
	for dst := uint32(6); dst < 56; dst++ {
		if err := b.AddEdge(0, CSREdge{Target: dst, Span: InvalidSpanID, Type: 9, Conf: 200}); err != nil {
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

	var weights [256]uint32
	weights[1] = 1
	weights[2] = 5
	// weights[9] == 0 -> all 50 hub edges 0 -> 6..55 MUST be skipped!

	cfg := PushPPRConfig{
		Alpha:       DefaultPPRAlpha,
		Epsilon:     PPRScale / 100000,
		MaxPushes:   100000,
		Dir:         DirOut,
		TypeWeights: &weights,
	}
	scores := r.PushPPRInto([]uint32{0}, cfg, &sc, nil)
	stats := sc.LastStats()
	if stats.MassP+stats.MassR+stats.Lost != PPRScale {
		t.Fatalf("weighted PushPPR mass not conserved: MassP(%d)+MassR(%d)+Lost(%d) != %d",
			stats.MassP, stats.MassR, stats.Lost, PPRScale)
	}
	if stats.DanglingAbsorbed == 0 || stats.DanglingLeak != 0 || stats.Touches == 0 {
		t.Fatalf("expected positive DanglingAbsorbed, zero DanglingLeak, positive Touches, got %+v", stats)
	}
	scoreMap := make(map[uint32]uint64, len(scores))
	for _, s := range scores {
		scoreMap[s.Node] = s.Score
		if s.Node >= 6 {
			t.Fatalf("zero-weight hub type 9 leaked mass to node %d (score=%d)", s.Node, s.Score)
		}
	}
	if scoreMap[2] <= scoreMap[1]*2 {
		t.Fatalf("expected type-2 (weight 5) neighbor 2 (%d) >> type-1 (weight 1) neighbor 1 (%d)",
			scoreMap[2], scoreMap[1])
	}
	// Verify sparse slot reset left zero dirty entries.
	for i, sl := range sc.slots {
		if sl.nodePlusOne != 0 {
			t.Fatalf("PushPPRScratch slot[%d] = %+v after query, want empty", i, sl)
		}
	}

	// TopK min-heap matches full ranked prefix bit-for-bit.
	topCfg := cfg
	topCfg.TopK = 3
	top3 := r.PushPPRInto([]uint32{0}, topCfg, &sc, nil)
	if !slices.Equal(top3, scores[:3]) {
		t.Fatalf("TopK=3 mismatch:\ngot:  %+v\nwant: %+v", top3, scores[:3])
	}

	// Uniform TypeWeights (all 1s) matches TypeWeights == nil bit-for-bit.
	var allOnes [256]uint32
	for i := range allOnes {
		allOnes[i] = 1
	}
	unweighted := r.PushPPRInto([]uint32{0}, PushPPRConfig{
		Alpha: DefaultPPRAlpha, Epsilon: PPRScale / 50000, MaxPushes: 100000, Dir: DirOut,
	}, &sc, nil)
	if st := sc.LastStats(); st.MassP+st.MassR+st.Lost != PPRScale {
		t.Fatalf("unweighted mass not conserved: %+v", st)
	}
	uniformWeighted := r.PushPPRInto([]uint32{0}, PushPPRConfig{
		Alpha: DefaultPPRAlpha, Epsilon: PPRScale / 50000, MaxPushes: 100000, Dir: DirOut, TypeWeights: &allOnes,
	}, &sc, nil)
	if !slices.Equal(unweighted, uniformWeighted) {
		t.Fatalf("TypeWeights=all-1s drifted from TypeWeights=nil:\nnil:  %+v\nones: %+v", unweighted, uniformWeighted)
	}

	// DirIn and DirBoth conserve exact Q30 mass.
	for _, dir := range []Direction{DirIn, DirBoth} {
		dirCfg := PushPPRConfig{
			Alpha:       DefaultPPRAlpha,
			Epsilon:     PPRScale / 50000,
			MaxPushes:   100000,
			Dir:         dir,
			TypeWeights: &weights,
		}
		res := r.PushPPRInto([]uint32{2}, dirCfg, &sc, nil)
		st := sc.LastStats()
		if st.MassP+st.MassR+st.Lost != PPRScale || len(res) == 0 {
			t.Fatalf("dir=%d mass conservation failed: stats=%+v len=%d", dir, st, len(res))
		}
	}

	// DeltaOverlay parity vs compacted reseal (bit-for-bit!).
	db, err := NewDeltaBuilder(r, 2)
	if err != nil {
		t.Fatal(err)
	}
	okRem, err := db.TombstoneBaseEdgeMatching(1, CSREdge{Target: 4, Span: InvalidSpanID, Type: 1, Conf: 200})
	if err != nil || !okRem {
		t.Fatalf("TombstoneBaseEdgeMatching = (%v, %v)", okRem, err)
	}
	if err := db.AddEdge(1, CSREdge{Target: 5, Span: InvalidSpanID, Type: 2, Conf: 200}); err != nil {
		t.Fatal(err)
	}
	ov, err := db.Build()
	if err != nil {
		t.Fatal(err)
	}
	defer ov.Close()

	cb := NewBuilder(2)
	for i := range 56 {
		if _, err := cb.AddNode(NodeMeta{KeyHash: uint64(i) + 1}); err != nil {
			t.Fatal(err)
		}
	}
	for _, e := range coreEdges {
		if e.src == 1 && e.dst == 4 {
			continue
		}
		if err := cb.AddEdge(e.src, CSREdge{Target: e.dst, Span: InvalidSpanID, Type: e.typ, Conf: 200}); err != nil {
			t.Fatal(err)
		}
	}
	if err := cb.AddEdge(1, CSREdge{Target: 5, Span: InvalidSpanID, Type: 2, Conf: 200}); err != nil {
		t.Fatal(err)
	}
	for dst := uint32(6); dst < 56; dst++ {
		if err := cb.AddEdge(0, CSREdge{Target: dst, Span: InvalidSpanID, Type: 9, Conf: 200}); err != nil {
			t.Fatal(err)
		}
	}
	compRaw, err := cb.SealBytes()
	if err != nil {
		t.Fatal(err)
	}
	compR, err := OpenBytes(compRaw)
	if err != nil {
		t.Fatal(err)
	}
	defer compR.Close()

	ovScores := ov.PushPPRInto([]uint32{0}, cfg, &sc, nil)
	compScores := compR.PushPPRInto([]uint32{0}, cfg, &sc, nil)
	if !slices.Equal(ovScores, compScores) {
		t.Fatalf("DeltaOverlay PushPPRInto != compacted reseal:\ndelta: %+v\ncomp:  %+v", ovScores, compScores)
	}
}

// powerIterPPR computes exact float64 power-iteration PPR on a Reader over
// outgoing edges with closed-form absorbing dangling nodes (implicit self-loop
// P(u,u)=1 when active weight == 0) matching PushPPRInto exactly.
func powerIterPPR(r *Reader, seed uint32, alpha float64, typeWeights *[256]uint32, iters int, topK int) ([]uint32, []float64) {
	n := int(r.header.NodeCount)
	cur := make([]float64, n)
	next := make([]float64, n)
	cur[seed] = 1.0

	active := make([]uint32, 0, 4096)
	active = append(active, seed)
	nextActive := make([]uint32, 0, 4096)
	seen := make([]uint32, n)
	var epoch uint32

	outOffsets := r.outOffsets
	outEdges := r.outEdges

	for range iters {
		epoch++
		nextActive = nextActive[:0]

		for _, u := range active {
			pu := cur[u]
			cur[u] = 0
			if pu == 0 {
				continue
			}
			edges := outEdges[outOffsets[u]:outOffsets[u+1]]
			if typeWeights == nil {
				deg := len(edges)
				if deg == 0 {
					// Closed-form absorbing dangling sink: implicit self-loop P(u,u)=1.
					if seen[u] != epoch {
						seen[u] = epoch
						nextActive = append(nextActive, u)
					}
					next[u] += (1.0 - alpha) * pu
					continue
				}
				share := (1.0 - alpha) * pu / float64(deg)
				for i := range edges {
					v := edges[i].Target
					if seen[v] != epoch {
						seen[v] = epoch
						nextActive = append(nextActive, v)
					}
					next[v] += share
				}
			} else {
				var totalW float64
				for i := range edges {
					totalW += float64(typeWeights[edges[i].Type])
				}
				if totalW == 0 {
					if seen[u] != epoch {
						seen[u] = epoch
						nextActive = append(nextActive, u)
					}
					next[u] += (1.0 - alpha) * pu
					continue
				}
				scale := (1.0 - alpha) * pu / totalW
				for i := range edges {
					w := typeWeights[edges[i].Type]
					if w == 0 {
						continue
					}
					v := edges[i].Target
					if seen[v] != epoch {
						seen[v] = epoch
						nextActive = append(nextActive, v)
					}
					next[v] += scale * float64(w)
				}
			}
		}

		// Teleport back to seed.
		if seen[seed] != epoch {
			seen[seed] = epoch
			nextActive = append(nextActive, seed)
		}
		next[seed] += alpha

		cur, next = next, cur
		active, nextActive = nextActive, active
	}

	type pair struct {
		node  uint32
		score float64
	}
	ranked := make([]pair, 0, len(active))
	for _, u := range active {
		if cur[u] > 0 {
			ranked = append(ranked, pair{node: u, score: cur[u]})
		}
	}
	slices.SortFunc(ranked, func(a, b pair) int {
		if a.score > b.score {
			return -1
		}
		if a.score < b.score {
			return 1
		}
		if a.node < b.node {
			return -1
		}
		if a.node > b.node {
			return 1
		}
		return 0
	})
	if topK > 0 && len(ranked) > topK {
		ranked = ranked[:topK]
	}
	outNodes := make([]uint32, len(ranked))
	outScores := make([]float64, len(ranked))
	for i, p := range ranked {
		outNodes[i] = p.node
		outScores[i] = p.score
	}
	return outNodes, outScores
}

func topKOverlap(got []PPRScore, want []uint32, k int) float64 {
	if k == 0 {
		return 1.0
	}
	limit := min(k, len(want))
	wantSet := make(map[uint32]struct{}, limit)
	for i := range limit {
		wantSet[want[i]] = struct{}{}
	}
	hits := 0
	gotLimit := min(k, len(got))
	for i := range gotLimit {
		if _, ok := wantSet[got[i].Node]; ok {
			hits++
		}
	}
	return float64(hits) / float64(limit)
}

// buildHeavyTailHubCSR builds a deterministic synthetic heavy-tailed hub graph with
// a super-hub node 0 (out-degree = 5,500) plus 64 ranked authority hubs (1..64)
// receiving Zipf-distributed incoming links from the 5,500 hub neighbors, plus
// local cluster cycles and dangling leaves.
func buildHeavyTailHubCSR(tb testing.TB) *Reader {
	tb.Helper()
	const (
		numNodes    uint32 = 8000
		hubNode     uint32 = 0
		hubDeg      uint32 = 5500
		numAuths    uint32 = 64
		authStart   uint32 = 1
		spokeStart  uint32 = 100
		regularSeed uint32 = 250
	)
	_ = regularSeed

	// Precompute exact edge list per node.
	var totalEdges uint64
	outDeg := make([]uint32, numNodes)
	outDeg[hubNode] = hubDeg
	for a := uint32(0); a < numAuths; a++ {
		outDeg[authStart+a] = 4
	}
	for i := uint32(0); i < hubDeg; i++ {
		u := spokeStart + i
		if u < numNodes {
			if i%50 == 49 {
				outDeg[u] = 0 // 2% dangling sinks
			} else {
				outDeg[u] = 3
			}
		}
	}
	for u := spokeStart + hubDeg; u < numNodes; u++ {
		outDeg[u] = 2
	}
	for _, d := range outDeg {
		totalEdges += uint64(d)
	}

	outOffsets := make([]uint64, numNodes+1)
	outEdges := make([]CSREdge, totalEdges)
	var cur uint64

	// Hub 0 -> 5,500 distinct spokes [spokeStart .. spokeStart+hubDeg-1].
	outOffsets[hubNode] = cur
	for i := uint32(0); i < hubDeg; i++ {
		outEdges[cur] = CSREdge{
			Target:  spokeStart + i,
			Span:    InvalidSpanID,
			FromDay: 100,
			Type:    1,
			Conf:    200,
		}
		cur++
	}

	// Build a Zipf-like CDF over authorities 0..63 so top-50 authorities have
	// strictly separated, well-conditioned stationary PPR scores!
	zipfPrefix := make([]uint32, numAuths)
	var zipfSum uint32
	for a := uint32(0); a < numAuths; a++ {
		// Weight inversely proportional to rank (a+1) with strong separation.
		w := uint32(6400 / (a + 2))
		zipfSum += w
		zipfPrefix[a] = zipfSum
	}
	pickAuth := func(x uint32) uint32 {
		r := x % zipfSum
		lo, hi := 0, int(numAuths)-1
		for lo < hi {
			mid := (lo + hi) >> 1
			if zipfPrefix[mid] <= r {
				lo = mid + 1
			} else {
				hi = mid
			}
		}
		return authStart + uint32(lo)
	}

	rng := uint64(0x9a1b2c3d4e5f6071)
	nextU32 := func() uint32 {
		rng = idxutil.SplitMix64(rng + 0x9e3779b97f4a7c15)
		return uint32(rng)
	}

	for u := uint32(1); u < numNodes; u++ {
		outOffsets[u] = cur
		deg := outDeg[u]
		if deg == 0 {
			continue
		}
		if u >= authStart && u < authStart+numAuths {
			// Authorities cross-link to nearby authorities and back to hub 0.
			for k := uint32(0); k < deg; k++ {
				var target uint32
				if k == 0 {
					target = hubNode
				} else {
					target = authStart + ((u - authStart + k) % numAuths)
				}
				outEdges[cur] = CSREdge{Target: target, Span: InvalidSpanID, FromDay: 100, Type: 1, Conf: 200}
				cur++
			}
			continue
		}
		// Spokes link strongly to Zipf authorities + local spoke ring.
		for k := uint32(0); k < deg; k++ {
			var target uint32
			switch k {
			case 0:
				target = pickAuth(nextU32())
			case 1:
				target = pickAuth(nextU32())
			default:
				target = spokeStart + ((u - spokeStart + 1) % hubDeg)
			}
			outEdges[cur] = CSREdge{Target: target, Span: InvalidSpanID, FromDay: 100, Type: 1, Conf: 200}
			cur++
		}
	}
	outOffsets[numNodes] = cur

	// Mirror InCSR.
	inDeg := make([]uint32, numNodes)
	for i := range outEdges {
		inDeg[outEdges[i].Target]++
	}
	inOffsets := make([]uint64, numNodes+1)
	var acc uint64
	for u := uint32(0); u < numNodes; u++ {
		inOffsets[u] = acc
		acc += uint64(inDeg[u])
	}
	inOffsets[numNodes] = acc
	inEdges := make([]CSREdge, totalEdges)
	wPos := make([]uint64, numNodes)
	copy(wPos, inOffsets[:numNodes])
	for u := uint32(0); u < numNodes; u++ {
		for pos := outOffsets[u]; pos < outOffsets[u+1]; pos++ {
			ed := outEdges[pos]
			dst := ed.Target
			ed.Target = u
			w := wPos[dst]
			inEdges[w] = ed
			wPos[dst] = w + 1
		}
	}

	return &Reader{
		header: FileHeader{
			Version:      FormatVersion,
			NodeCount:    numNodes,
			OutEdgeCount: totalEdges,
			InEdgeCount:  totalEdges,
		},
		outOffsets: outOffsets,
		outEdges:   outEdges,
		inOffsets:  inOffsets,
		inEdges:    inEdges,
	}
}

func TestPushPPRHeavyTailHubRecall50AndLivelockGuards(t *testing.T) {
	r := buildHeavyTailHubCSR(t)

	const (
		hubSeed     uint32 = 0
		regularSeed uint32 = 250
		alpha20     uint64 = (20 * PPRScale) / 100  // alpha = 0.2
		eps4e4      uint64 = (4 * PPRScale) / 10000 // eps = 4e-4 (Round-2 hub starvation point!)
	)

	var sc PushPPRScratch
	sc.Prepare(8192)

	// Exact power-iteration ground truth at alpha = 0.2 for hub seed (deg = 5,500) and regular seed.
	wantHubNodes, wantHubScores := powerIterPPR(r, hubSeed, 0.2, nil, 80, 64)
	wantRegNodes, _ := powerIterPPR(r, regularSeed, 0.2, nil, 80, 50)

	// (a) Direct PushPPRInto seeding the deg=5,500 hub node (no hub table):
	//     Verify Recall@50 >= 0.95 vs exact power iteration and exact mass conservation!
	gotHubDirect := r.PushPPRInto([]uint32{hubSeed}, PushPPRConfig{
		Alpha:     alpha20,
		Epsilon:   PPRScale / 200000, // 5e-6: resolves 2-3 hops past 5,500-degree hub
		MaxPushes: 200000,
		TopK:      50,
		Dir:       DirOut,
	}, &sc, nil)
	stDirect := sc.LastStats()
	if stDirect.MassP+stDirect.MassR+stDirect.Lost != PPRScale {
		t.Fatalf("hub direct mass conservation failed: %+v", stDirect)
	}
	recallHubDirect := topKOverlap(gotHubDirect, wantHubNodes, 50)
	if recallHubDirect < 0.95 {
		t.Fatalf("hub seed (deg=5500) direct Recall@50 = %.3f < 0.95", recallHubDirect)
	}

	// (b) Round-2 Hub Starvation test: seeding deg=5,500 hub at alpha=0.2, eps=4e-4 WITHOUT hub table
	//     MUST NOT return empty! Seed pushes once, getting teleport mass p[0] = alpha.
	gotHubStarve := r.PushPPRInto([]uint32{hubSeed}, PushPPRConfig{
		Alpha:     alpha20,
		Epsilon:   eps4e4,
		MaxPushes: 65536,
		TopK:      50,
		Dir:       DirOut,
	}, &sc, nil)
	stStarve := sc.LastStats()
	if stStarve.MassP+stStarve.MassR+stStarve.Lost != PPRScale {
		t.Fatalf("hub seed (eps=4e-4) mass conservation failed: %+v", stStarve)
	}
	if len(gotHubStarve) == 0 || gotHubStarve[0].Node != hubSeed || gotHubStarve[0].Score < alpha20-1024 {
		t.Fatalf("hub seed starved at alpha=0.2 eps=4e-4: got=%+v stats=%+v", gotHubStarve, stStarve)
	}

	// (c) Sealed HubVectorTable substitution at alpha=0.2, eps=4e-4 on BOTH hubSeed and regularSeed:
	//     Achieves Recall@50 >= 0.95 in O(K) pushes with HubMass > 0 and exact MassP+MassR+Lost == PPRScale!
	hubVec := make([]HubVectorEntry, 0, len(wantHubNodes))
	var sumW uint64
	for i := range wantHubNodes {
		w := uint64(wantHubScores[i] * float64(PPRScale))
		if sumW+w > PPRScale {
			w = PPRScale - sumW
		}
		if w == 0 {
			continue
		}
		sumW += w
		hubVec = append(hubVec, HubVectorEntry{Node: wantHubNodes[i], WeightQ30: w})
	}
	hubTable := NewHubVectorTable([]HubVectorInput{{Node: hubSeed, Entries: hubVec}})

	gotHubSubst := r.PushPPRInto([]uint32{hubSeed}, PushPPRConfig{
		Alpha:    alpha20,
		Epsilon:  eps4e4,
		TopK:     50,
		Dir:      DirOut,
		HubTable: hubTable,
	}, &sc, nil)
	stSubst := sc.LastStats()
	if stSubst.MassP+stSubst.MassR+stSubst.Lost != PPRScale {
		t.Fatalf("hub-substituted mass conservation failed: %+v", stSubst)
	}
	if stSubst.HubMass != PPRScale || stSubst.Pushes != 1 {
		t.Fatalf("expected 1 O(K) hub substitution with HubMass=PPRScale, got stats=%+v", stSubst)
	}
	recallHubSubst := topKOverlap(gotHubSubst, wantHubNodes, 50)
	if recallHubSubst < 0.95 {
		t.Fatalf("hub-substituted Recall@50 = %.3f < 0.95", recallHubSubst)
	}

	// Regular non-hub seed on the heavy-tailed hub graph with HubTable enabled:
	gotReg := r.PushPPRInto([]uint32{regularSeed}, PushPPRConfig{
		Alpha:     alpha20,
		Epsilon:   PPRScale / 200000,
		MaxPushes: 200000,
		TopK:      50,
		Dir:       DirOut,
		HubTable:  hubTable,
	}, &sc, nil)
	stReg := sc.LastStats()
	if stReg.MassP+stReg.MassR+stReg.Lost != PPRScale {
		t.Fatalf("regular seed mass conservation failed: %+v", stReg)
	}
	if stReg.HubMass == 0 {
		t.Fatalf("expected regular seed diffusion through hub 0 to record HubMass > 0, got %+v", stReg)
	}
	recallReg := topKOverlap(gotReg, wantRegNodes, 50)
	if recallReg < 0.95 {
		t.Fatalf("regular seed on heavy-tailed hub graph Recall@50 = %.3f < 0.95", recallReg)
	}

	// (d) P1-6: Bounded MaxHubDegree cap vs seed anti-starvation exemption.
	//     Seeding deg=5,500 hub with MaxHubDegree=2048 MUST still execute its initial
	//     anti-starvation push (never returning empty or prematurely capping the seed).
	gotCappedSeed := r.PushPPRInto([]uint32{hubSeed}, PushPPRConfig{
		Alpha:        alpha20,
		Epsilon:      eps4e4,
		TopK:         50,
		Dir:          DirOut,
		MaxHubDegree: 2048,
	}, &sc, nil)
	stCappedSeed := sc.LastStats()
	if stCappedSeed.MassP+stCappedSeed.MassR+stCappedSeed.Lost != PPRScale {
		t.Fatalf("capped hub seed mass conservation failed: %+v", stCappedSeed)
	}
	if len(gotCappedSeed) == 0 || gotCappedSeed[0].Node != hubSeed || stCappedSeed.Touches != 5500 || stCappedSeed.Pushes != 1 {
		t.Fatalf("hub seed with MaxHubDegree=2048 should perform initial push: scores=%+v stats=%+v", gotCappedSeed, stCappedSeed)
	}

	// At eps=2e-5, the initial hub seed push diffuses to all 5,500 spokes (deg=3)
	// and authorities, which push mass back to hubSeed where MaxHubDegree=2048 caps
	// subsequent hub pushes!
	gotCappedSeedDiffuse := r.PushPPRInto([]uint32{hubSeed}, PushPPRConfig{
		Alpha:        alpha20,
		Epsilon:      PPRScale / 50000,
		MaxPushes:    200000,
		TopK:         50,
		Dir:          DirOut,
		MaxHubDegree: 2048,
	}, &sc, nil)
	stCappedDiffuse := sc.LastStats()
	if stCappedDiffuse.MassP+stCappedDiffuse.MassR+stCappedDiffuse.Lost != PPRScale {
		t.Fatalf("capped hub seed (diffuse) mass conservation failed: %+v", stCappedDiffuse)
	}
	if len(gotCappedSeedDiffuse) <= 1 || stCappedDiffuse.HubMass == 0 || stCappedDiffuse.Lost == 0 {
		t.Fatalf("hub seed (diffuse) expected multi-node result + subsequent cap: len=%d stats=%+v",
			len(gotCappedSeedDiffuse), stCappedDiffuse)
	}

	// Non-seed traversal hitting hubSeed (deg=5,500 > MaxHubDegree=2048) caps hubSeed
	// immediately on first visit without scanning its 5,500 edges.
	gotCappedReg := r.PushPPRInto([]uint32{regularSeed}, PushPPRConfig{
		Alpha:        alpha20,
		Epsilon:      PPRScale / 200000,
		MaxPushes:    200000,
		TopK:         50,
		Dir:          DirOut,
		MaxHubDegree: 2048,
	}, &sc, nil)
	stCappedReg := sc.LastStats()
	if stCappedReg.MassP+stCappedReg.MassR+stCappedReg.Lost != PPRScale {
		t.Fatalf("capped non-seed mass conservation failed: %+v", stCappedReg)
	}
	if len(gotCappedReg) == 0 || stCappedReg.HubMass == 0 || stCappedReg.Lost == 0 {
		t.Fatalf("regular seed hitting capped hub expected HubMass>0 & Lost>0: len=%d stats=%+v",
			len(gotCappedReg), stCappedReg)
	}

	// (e) Adversarial q == 0 livelock guard test (both unweighted eps=1 on deg=5500 and extreme weights).
	gotTinyEps := r.PushPPRInto([]uint32{hubSeed}, PushPPRConfig{
		Alpha:     alpha20,
		Epsilon:   1, // minimal integer threshold where small residuals hit q = rem/deg == 0
		MaxPushes: 25000,
		TopK:      20,
		Dir:       DirOut,
	}, &sc, nil)
	stTiny := sc.LastStats()
	if stTiny.MassP+stTiny.MassR+stTiny.Lost != PPRScale || len(gotTinyEps) == 0 {
		t.Fatalf("tiny-eps q==0 guard failed: len=%d stats=%+v", len(gotTinyEps), stTiny)
	}

	// Extreme weighted disparity where (rem * maxW) / totalW == 0 at low residual.
	bExt := NewBuilder(1)
	for range 3 {
		_, _ = bExt.AddNode(NodeMeta{})
	}
	_ = bExt.AddEdge(0, CSREdge{Target: 1, Span: InvalidSpanID, Type: 1})
	_ = bExt.AddEdge(0, CSREdge{Target: 2, Span: InvalidSpanID, Type: 2})
	_ = bExt.AddEdge(1, CSREdge{Target: 0, Span: InvalidSpanID, Type: 1})
	extRaw, _ := bExt.SealBytes()
	rExt, _ := OpenBytes(extRaw)
	defer rExt.Close()
	var extW [256]uint32
	extW[1] = 1
	extW[2] = 1 << 30
	_ = rExt.PushPPRInto([]uint32{0}, PushPPRConfig{
		Alpha:       PPRScale - 1, // rem is tiny
		Epsilon:     1,
		MaxPushes:   1000,
		TypeWeights: &extW,
	}, &sc, nil)
	if st := sc.LastStats(); st.MassP+st.MassR+st.Lost != PPRScale {
		t.Fatalf("extreme weight q==0 mass conservation failed: %+v", st)
	}
}

func TestPushPPRPowerIterationOverlap(t *testing.T) {
	// Fast 20,000-node / 50,000-edge synthetic CSR verifying >= 0.95 top-20 overlap
	// vs float64 power iteration in normal test runs.
	r := buildSyntheticClusteredCSR(t, 20000, 50000)

	var sc PushPPRScratch
	sc.Prepare(4096)

	const seed uint32 = 4096
	cfg := PushPPRConfig{
		Alpha:     DefaultPPRAlpha,
		Epsilon:   PPRScale / 100000,
		MaxPushes: 200000,
		TopK:      20,
		Dir:       DirOut,
	}
	got := r.PushPPRInto([]uint32{seed}, cfg, &sc, nil)
	if st := sc.LastStats(); st.MassP+st.MassR+st.Lost != PPRScale {
		t.Fatalf("mass not conserved: %+v", st)
	}
	want, _ := powerIterPPR(r, seed, 0.15, nil, 60, 20)
	overlap := topKOverlap(got, want, 20)
	if overlap < 0.95 {
		t.Fatalf("unweighted top-20 overlap = %.3f < 0.95 (got=%v want=%v)", overlap, got, want)
	}

	var weights [256]uint32
	weights[1] = 3
	weights[2] = 2
	weights[3] = 1
	wCfg := cfg
	wCfg.TypeWeights = &weights
	gotW := r.PushPPRInto([]uint32{seed}, wCfg, &sc, nil)
	if st := sc.LastStats(); st.MassP+st.MassR+st.Lost != PPRScale {
		t.Fatalf("weighted mass not conserved: %+v", st)
	}
	wantW, _ := powerIterPPR(r, seed, 0.15, &weights, 60, 20)
	overlapW := topKOverlap(gotW, wantW, 20)
	if overlapW < 0.95 {
		t.Fatalf("weighted top-20 overlap = %.3f < 0.95 (got=%v want=%v)", overlapW, gotW, wantW)
	}
}

func TestTypedWalkStickyDayTypeClassAndWalkLimits(t *testing.T) {
	const (
		stateDynamic uint8  = 0
		stateFrozen  uint8  = 1
		edgeRef      uint8  = 200 // >= 64, verifying full uint8 edge-type support via TypeClass!
		edgeAux      uint8  = 255
		condFrozen   uint16 = 0x0001
	)

	b := NewBuilder(1)
	for i := range 8 {
		if _, err := b.AddNode(NodeMeta{KeyHash: uint64(i) + 10}); err != nil {
			t.Fatal(err)
		}
	}
	edges := []struct {
		src, dst uint32
		day      int32
		typ      uint8
		cond     uint16
	}{
		{0, 1, 1000, edgeRef, 0},
		{1, 0, 900, edgeRef, 0},           // cycle in Dynamic state
		{1, 2, 1500, edgeRef, condFrozen}, // freezes effectiveDay to 1500!
		{2, 3, 1200, edgeAux, 0},          // valid at 1500 -> REACHED (type 255!)
		{2, 4, 1800, edgeRef, 0},          // > frozen 1500 -> EXCLUDED!
		{3, 5, 1400, edgeRef, 0},          // valid at 1500 -> REACHED
		{3, 6, 1600, edgeRef, 0},          // > frozen 1500 -> EXCLUDED!
		{5, 2, 1100, edgeRef, 0},          // cycle in Frozen state -> MUST terminate!
	}
	for _, ed := range edges {
		if err := b.AddEdge(ed.src, CSREdge{
			Target:  ed.dst,
			Span:    InvalidSpanID,
			FromDay: ed.day,
			Type:    ed.typ,
			Conf:    200,
			Cond:    ed.cond,
		}); err != nil {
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

	// Map full uint8 edge types 200 -> class 0, 255 -> class 1; all other types -> 255 (excluded).
	var typeClass [256]uint8
	for i := range typeClass {
		typeClass[i] = 255
	}
	typeClass[edgeRef] = 0
	typeClass[edgeAux] = 1

	dfa := &WalkDFA{
		NumStates:  2,
		StartState: stateDynamic,
		AcceptMask: (1 << stateDynamic) | (1 << stateFrozen),
		MaxDepth:   20,
		TypeClass:  &typeClass,
		Transitions: []WalkTransition{
			{
				FromState:    stateDynamic,
				ToState:      stateDynamic,
				Dir:          DirOut,
				EdgeTypeMask: 1 << 0,
				CondMask:     condFrozen,
				CondEq:       0,
			},
			{
				FromState:    stateDynamic,
				ToState:      stateFrozen,
				Dir:          DirOut,
				EdgeTypeMask: 1 << 0,
				CondMask:     condFrozen,
				CondEq:       condFrozen,
				FreezeDay:    true,
			},
			{
				FromState:    stateFrozen,
				ToState:      stateFrozen,
				Dir:          DirOut,
				EdgeTypeMask: (1 << 0) | (1 << 1),
			},
		},
	}

	var sc WalkScratch
	sc.Prepare(32)

	hits, trunc, err := r.TypedWalkInto(dfa, []uint32{0}, 2000, &sc, nil)
	if err != nil {
		t.Fatalf("TypedWalkInto: %v", err)
	}
	if trunc != WalkTruncatedNone {
		t.Fatalf("unexpected truncation = 0x%x, want 0", trunc)
	}

	wantNodes := []uint32{1, 2, 3, 5}
	wantStates := []uint8{stateDynamic, stateFrozen, stateFrozen, stateFrozen}
	wantEffDays := []int32{2000, 1500, 1500, 1500}
	wantDepths := []uint32{1, 2, 3, 4}

	if len(hits) != len(wantNodes) {
		t.Fatalf("hits len = %d (%+v), want %d", len(hits), hits, len(wantNodes))
	}
	for i, h := range hits {
		if h.Node != wantNodes[i] || h.State != wantStates[i] || h.EffectiveDay != wantEffDays[i] || h.Depth != wantDepths[i] {
			t.Fatalf("hit[%d] = %+v, want node=%d state=%d effDay=%d depth=%d",
				i, h, wantNodes[i], wantStates[i], wantEffDays[i], wantDepths[i])
		}
	}

	// Exact MaxVisits == 5 (seed 0 + 4 reachable nodes) must NOT falsely trigger truncation on cycle back-edges!
	dfaExact := *dfa
	dfaExact.Limits = WalkLimits{MaxVisits: 5, MaxFanoutPerState: 64}
	hitsExact, truncExact, err := r.TypedWalkInto(&dfaExact, []uint32{0}, 2000, &sc, nil)
	if err != nil || len(hitsExact) != 4 || truncExact != WalkTruncatedNone || sc.LastVisits() != 5 {
		t.Fatalf("exact MaxVisits=5 got len=%d trunc=0x%x visits=%d err=%v", len(hitsExact), truncExact, sc.LastVisits(), err)
	}

	// Tight MaxVisits == 3 truncates cleanly with WalkTruncatedMaxVisits!
	dfaVisitsCap := *dfa
	dfaVisitsCap.Limits = WalkLimits{MaxVisits: 3, MaxFanoutPerState: 64}
	hitsCap, truncCap, err := r.TypedWalkInto(&dfaVisitsCap, []uint32{0}, 2000, &sc, nil)
	if err != nil || truncCap&WalkTruncatedMaxVisits == 0 || sc.LastVisits() != 3 || len(hitsCap) != 2 {
		t.Fatalf("MaxVisits=3 got len=%d trunc=0x%x visits=%d err=%v", len(hitsCap), truncCap, sc.LastVisits(), err)
	}

	// Verify MaxHits and IncludeSeeds.
	dfaLimited := *dfa
	dfaLimited.IncludeSeeds = true
	dfaLimited.MaxHits = 2
	limHits, limTrunc, err := r.TypedWalkInto(&dfaLimited, []uint32{0}, 2000, &sc, nil)
	if err != nil {
		t.Fatalf("limited TypedWalkInto: %v", err)
	}
	if len(limHits) != 2 || limTrunc&WalkTruncatedMaxHits == 0 || limHits[0].Node != 0 || limHits[1].Node != 1 {
		t.Fatalf("limited hits = %+v trunc=0x%x", limHits, limTrunc)
	}

	// Verify MaxFanoutPerState bounds a 500-edge hub node!
	bHub := NewBuilder(1)
	for range 501 {
		_, _ = bHub.AddNode(NodeMeta{})
	}
	for dst := uint32(1); dst <= 500; dst++ {
		_ = bHub.AddEdge(0, CSREdge{Target: dst, Span: InvalidSpanID, FromDay: 100, Type: 1, Conf: 200})
	}
	hubRaw, _ := bHub.SealBytes()
	rHub, _ := OpenBytes(hubRaw)
	defer rHub.Close()

	hubDFA := &WalkDFA{
		NumStates:  1,
		StartState: 0,
		AcceptMask: 1,
		MaxDepth:   1,
		Limits:     WalkLimits{MaxVisits: 500, MaxFanoutPerState: 32},
		Transitions: []WalkTransition{
			{FromState: 0, ToState: 0, Dir: DirOut, EdgeTypeMask: 1 << 1},
		},
	}
	hubHits, hubTrunc, err := rHub.TypedWalkInto(hubDFA, []uint32{0}, 200, &sc, nil)
	if err != nil || hubTrunc&WalkTruncatedMaxFanout == 0 || len(hubHits) != 32 {
		t.Fatalf("hub fanout cap failed: len=%d trunc=0x%x err=%v", len(hubHits), hubTrunc, err)
	}

	// Validation error paths.
	if _, _, err := r.TypedWalkInto(nil, []uint32{0}, 2000, &sc, nil); !errors.Is(err, ErrInvalidDFA) {
		t.Fatalf("nil DFA err = %v, want ErrInvalidDFA", err)
	}
	badDFA := *dfa
	badDFA.NumStates = MaxWalkStates + 1
	if _, _, err := r.TypedWalkInto(&badDFA, []uint32{0}, 2000, &sc, nil); !errors.Is(err, ErrInvalidDFA) {
		t.Fatalf("too many states err = %v, want ErrInvalidDFA", err)
	}

	// Verify sparse bucket reset left zero dirty entries.
	for i, v := range sc.buckets {
		if v != 0 {
			t.Fatalf("WalkScratch bucket[%d] = %d after query, want 0", i, v)
		}
	}
}

func TestTypedWalkSpanOverlapReverseBlastRadius(t *testing.T) {
	b := NewBuilder(1)
	for i := range 8 {
		if _, err := b.AddNode(NodeMeta{KeyHash: uint64(i) + 100}); err != nil {
			t.Fatal(err)
		}
	}
	spA, _ := b.AddSpan(ProvenanceSpan{DocOrd: 7, StartByte: 150, EndByte: 250, Flags: 0x01})
	spB, _ := b.AddSpan(ProvenanceSpan{DocOrd: 7, StartByte: 50, EndByte: 100, Flags: 0x01})
	spC, _ := b.AddSpan(ProvenanceSpan{DocOrd: 7, StartByte: 200, EndByte: 300, Flags: 0x01})
	spD, _ := b.AddSpan(ProvenanceSpan{DocOrd: 8, StartByte: 120, EndByte: 180, Flags: 0x01})
	spF, _ := b.AddSpan(ProvenanceSpan{DocOrd: 42, StartByte: 0, EndByte: 50, Flags: 0x02})

	const edgeDep uint8 = 3
	_ = b.AddEdge(1, CSREdge{Target: 0, Span: spA, FromDay: 100, Type: edgeDep, Conf: 200})
	_ = b.AddEdge(2, CSREdge{Target: 0, Span: spB, FromDay: 100, Type: edgeDep, Conf: 200})
	_ = b.AddEdge(3, CSREdge{Target: 0, Span: spC, FromDay: 100, Type: edgeDep, Conf: 200})
	_ = b.AddEdge(4, CSREdge{Target: 0, Span: spD, FromDay: 100, Type: edgeDep, Conf: 200})
	_ = b.AddEdge(5, CSREdge{Target: 0, Span: InvalidSpanID, FromDay: 100, Type: edgeDep, Conf: 200})
	_ = b.AddEdge(6, CSREdge{Target: 1, Span: spF, FromDay: 200, Type: edgeDep, Conf: 200})
	_ = b.AddEdge(7, CSREdge{Target: 2, Span: spF, FromDay: 200, Type: edgeDep, Conf: 200})

	raw, err := b.SealBytes()
	if err != nil {
		t.Fatal(err)
	}
	r, err := OpenBytes(raw)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()

	blastDFA := &WalkDFA{
		NumStates:  2,
		StartState: 0,
		AcceptMask: 1 << 1,
		MaxDepth:   4,
		Transitions: []WalkTransition{
			{
				FromState:    0,
				ToState:      1,
				Dir:          DirIn,
				EdgeTypeMask: 1 << edgeDep,
				SpanFilter: SpanFilter{
					Active:        true,
					DocOrd:        7,
					StartByte:     100,
					EndByte:       200,
					RequiredFlags: 0x01,
				},
			},
			{
				FromState:    1,
				ToState:      1,
				Dir:          DirIn,
				EdgeTypeMask: 1 << edgeDep,
			},
		},
	}

	var sc WalkScratch
	hits, trunc, err := r.TypedWalkInto(blastDFA, []uint32{0}, 1000, &sc, nil)
	if err != nil || trunc != WalkTruncatedNone {
		t.Fatalf("blast radius TypedWalkInto: trunc=0x%x err=%v", trunc, err)
	}
	if len(hits) != 2 || hits[0].Node != 1 || hits[0].Depth != 1 || hits[0].Dir != DirIn || hits[0].Span != spA ||
		hits[1].Node != 6 || hits[1].Depth != 2 || hits[1].Dir != DirIn || hits[1].Span != spF {
		t.Fatalf("blast radius hits = %+v", hits)
	}

	// DeltaOverlay parity vs compacted reseal.
	db, err := NewDeltaBuilder(r, 2)
	if err != nil {
		t.Fatal(err)
	}
	spOverlay, err := db.AddSpan(ProvenanceSpan{DocOrd: 7, StartByte: 110, EndByte: 130, Flags: 0x01})
	if err != nil {
		t.Fatal(err)
	}
	n8, err := db.AddNode(NodeMeta{KeyHash: 108})
	if err != nil {
		t.Fatal(err)
	}
	_ = db.AddEdge(n8, CSREdge{Target: 0, Span: spOverlay, FromDay: 250, Type: edgeDep, Conf: 200})
	okRem, err := db.TombstoneBaseEdgeMatching(6, CSREdge{Target: 1, Span: spF, FromDay: 200, Type: edgeDep, Conf: 200})
	if err != nil || !okRem {
		t.Fatalf("tombstone 6->1 = (%v, %v)", okRem, err)
	}
	ov, err := db.Build()
	if err != nil {
		t.Fatal(err)
	}
	defer ov.Close()

	cb := NewBuilder(2)
	for i := range 9 {
		_, _ = cb.AddNode(NodeMeta{KeyHash: uint64(i) + 100})
	}
	cSpA, _ := cb.AddSpan(ProvenanceSpan{DocOrd: 7, StartByte: 150, EndByte: 250, Flags: 0x01})
	cSpB, _ := cb.AddSpan(ProvenanceSpan{DocOrd: 7, StartByte: 50, EndByte: 100, Flags: 0x01})
	cSpC, _ := cb.AddSpan(ProvenanceSpan{DocOrd: 7, StartByte: 200, EndByte: 300, Flags: 0x01})
	cSpD, _ := cb.AddSpan(ProvenanceSpan{DocOrd: 8, StartByte: 120, EndByte: 180, Flags: 0x01})
	cSpF, _ := cb.AddSpan(ProvenanceSpan{DocOrd: 42, StartByte: 0, EndByte: 50, Flags: 0x02})
	cSpOv, _ := cb.AddSpan(ProvenanceSpan{DocOrd: 7, StartByte: 110, EndByte: 130, Flags: 0x01})
	_ = cb.AddEdge(1, CSREdge{Target: 0, Span: cSpA, FromDay: 100, Type: edgeDep, Conf: 200})
	_ = cb.AddEdge(2, CSREdge{Target: 0, Span: cSpB, FromDay: 100, Type: edgeDep, Conf: 200})
	_ = cb.AddEdge(3, CSREdge{Target: 0, Span: cSpC, FromDay: 100, Type: edgeDep, Conf: 200})
	_ = cb.AddEdge(4, CSREdge{Target: 0, Span: cSpD, FromDay: 100, Type: edgeDep, Conf: 200})
	_ = cb.AddEdge(5, CSREdge{Target: 0, Span: InvalidSpanID, FromDay: 100, Type: edgeDep, Conf: 200})
	_ = cb.AddEdge(7, CSREdge{Target: 2, Span: cSpF, FromDay: 200, Type: edgeDep, Conf: 200})
	_ = cb.AddEdge(8, CSREdge{Target: 0, Span: cSpOv, FromDay: 250, Type: edgeDep, Conf: 200})
	compRaw, _ := cb.SealBytes()
	compR, _ := OpenBytes(compRaw)
	defer compR.Close()

	ovHits, ovTrunc, err := ov.TypedWalkInto(blastDFA, []uint32{0}, 1000, &sc, nil)
	if err != nil {
		t.Fatalf("ov.TypedWalkInto: %v", err)
	}
	compHits, compTrunc, err := compR.TypedWalkInto(blastDFA, []uint32{0}, 1000, &sc, nil)
	if err != nil {
		t.Fatalf("compR.TypedWalkInto: %v", err)
	}
	if ovTrunc != compTrunc || !slices.Equal(ovHits, compHits) {
		t.Fatalf("DeltaOverlay TypedWalkInto != compacted reseal:\ndelta: %+v (0x%x)\ncomp:  %+v (0x%x)",
			ovHits, ovTrunc, compHits, compTrunc)
	}
}

func TestSignedComponentsDavisClusterabilityAndDeltaTombstone(t *testing.T) {
	const (
		edgePos uint8  = 1
		edgeNeg uint8  = 2
		posMask uint64 = 1 << edgePos
		negMask uint64 = 1 << edgeNeg
	)

	// Graph testing Davis clusterability:
	//   3-way mutually opposing split (CLUSTERABLE! Breaks 2-coloring, passes Davis!):
	//     Cluster 0: {0, 1}  (0 + 1)
	//     Cluster 1: {2, 3}  (2 + 3)
	//     Cluster 2: {4, 5}  (4 + 5)
	//     Inter-cluster conflicts: 1 - 2, 3 - 4, 5 - 0
	//   Internal contradiction 3-cycle (NOT clusterable):
	//     Cluster 3: {6, 7, 8} via 6 + 7 (day 100), 7 + 8 (day 100), 8 - 6 (day 200)
	//   Isolated singleton: node 9
	//   Negative self-loop: 10 - 10
	//   External bridge node 11 (excluded from induced subset)
	b := NewBuilder(1)
	for i := range 12 {
		if _, err := b.AddNode(NodeMeta{KeyHash: uint64(i) + 1}); err != nil {
			t.Fatal(err)
		}
	}
	edges := []struct {
		src, dst uint32
		typ      uint8
		day      int32
	}{
		{0, 1, edgePos, 100},
		{2, 3, edgePos, 100},
		{4, 5, edgePos, 100},
		{1, 2, edgeNeg, 100},
		{3, 4, edgeNeg, 100},
		{5, 0, edgeNeg, 100},
		{6, 7, edgePos, 100},
		{7, 8, edgePos, 100},
		{8, 6, edgeNeg, 200},
		{10, 10, edgeNeg, 100},
		{5, 11, edgePos, 100},
		{11, 6, edgePos, 100},
	}
	for _, ed := range edges {
		if err := b.AddEdge(ed.src, CSREdge{Target: ed.dst, Span: InvalidSpanID, FromDay: ed.day, Type: ed.typ, Conf: 200}); err != nil {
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

	var sc SignedScratch
	sc.Grow(32)

	// (a) 3-way split {0..5}: 3 distinct (+)-clusters, 3 inter-cluster Conflicts, 0 InternalContradictions!
	res3Way, err := r.SignedComponentsInto([]uint32{5, 3, 1, 4, 2, 0, 2}, posMask, negMask, 300, &sc)
	if err != nil {
		t.Fatalf("3-way SignedComponentsInto: %v", err)
	}
	if !res3Way.Clusterable() || len(res3Way.InternalContradictions) != 0 || res3Way.ContradictoryCount != 0 {
		t.Fatalf("3-way split MUST be Davis-clusterable: %+v", res3Way)
	}
	if len(res3Way.Components) != 3 || len(res3Way.Conflicts) != 3 {
		t.Fatalf("3-way split got %d comps / %d conflicts, want 3 / 3: %+v",
			len(res3Way.Components), len(res3Way.Conflicts), res3Way)
	}
	for i, wantRoot := range []uint32{0, 2, 4} {
		c := res3Way.Components[i]
		if c.ID != uint32(i) || c.RootNode != wantRoot || c.Size != 2 || c.HasContradiction {
			t.Fatalf("3-way comp[%d] = %+v, want id=%d root=%d size=2", i, c, i, wantRoot)
		}
	}

	// (b) Full subset {0..9} (omitting bridge 11): 5 (+)-clusters, 3 Conflicts, 1 InternalContradiction on cluster {6,7,8}!
	subset := []uint32{9, 8, 7, 6, 5, 4, 3, 2, 1, 0}
	res, err := r.SignedComponentsInto(subset, posMask, negMask, 300, &sc)
	if err != nil {
		t.Fatalf("SignedComponentsInto: %v", err)
	}
	if res.Clusterable() || res.ContradictoryCount != 1 || len(res.InternalContradictions) != 1 || len(res.Conflicts) != 3 {
		t.Fatalf("unexpected mixed Davis result: %+v", res)
	}
	ic := res.InternalContradictions[0]
	if ic.Src != 8 || ic.Dst != 6 || ic.CompSrc != 3 || ic.CompDst != 3 {
		t.Fatalf("InternalContradiction = %+v, want 8->6 in comp 3", ic)
	}
	if !res.Components[3].HasContradiction || res.Components[3].ContradictionCount != 1 || res.Components[3].Size != 3 {
		t.Fatalf("comp 3 = %+v", res.Components[3])
	}
	if res.Components[4].RootNode != 9 || res.Components[4].Size != 1 || res.Components[4].HasContradiction {
		t.Fatalf("singleton comp 4 = %+v", res.Components[4])
	}

	// Temporal cutoff asOf=150 excludes late edge 8-6 (day 200), making {6,7,8} clusterable!
	resEarly, err := r.SignedComponentsInto(subset, posMask, negMask, 150, &sc)
	if err != nil || !resEarly.Clusterable() || len(resEarly.InternalContradictions) != 0 {
		t.Fatalf("asOf=150 expected clusterable: res=%+v err=%v", resEarly, err)
	}

	// Negative self-loop 10 - 10 is an internal contradiction.
	resSelf, err := r.SignedComponentsInto([]uint32{10}, posMask, negMask, 300, &sc)
	if err != nil || resSelf.Clusterable() || len(resSelf.InternalContradictions) != 1 {
		t.Fatalf("negative self-loop = %+v err=%v", resSelf, err)
	}

	// (c) DeltaOverlay tombstone breaks the contradiction:
	//     tombstoning 7 + 8 splits {6,7} and {8}, turning 8 - 6 into an inter-cluster Conflict!
	db, err := NewDeltaBuilder(r, 2)
	if err != nil {
		t.Fatal(err)
	}
	okRem, err := db.TombstoneBaseEdgeMatching(7, CSREdge{Target: 8, Span: InvalidSpanID, FromDay: 100, Type: edgePos, Conf: 200})
	if err != nil || !okRem {
		t.Fatalf("TombstoneBaseEdgeMatching(7->8) = (%v, %v)", okRem, err)
	}
	ov, err := db.Build()
	if err != nil {
		t.Fatal(err)
	}
	defer ov.Close()

	ovRes, err := ov.SignedComponentsInto([]uint32{6, 7, 8}, posMask, negMask, 300, &sc)
	if err != nil {
		t.Fatalf("ov.SignedComponentsInto: %v", err)
	}
	if !ovRes.Clusterable() || len(ovRes.Components) != 2 || len(ovRes.Conflicts) != 1 || len(ovRes.InternalContradictions) != 0 {
		t.Fatalf("tombstoned cluster = %+v, want 2 clusterable camps with 1 conflict", ovRes)
	}
	if ovRes.Conflicts[0].CompSrc == ovRes.Conflicts[0].CompDst {
		t.Fatalf("conflict must link distinct clusters: %+v", ovRes.Conflicts[0])
	}

	// (d) Scale & Scratch Sizing: len(nodes) = 1,000 (> 500!) grows cleanly with ZERO silent truncation,
	//     and FixedCapacity returns ErrScratchTooSmall!
	bBig := NewBuilder(1)
	const bigN = 1000
	bigNodes := make([]uint32, bigN)
	for i := range bigN {
		_, _ = bBig.AddNode(NodeMeta{})
		bigNodes[i] = uint32(i)
	}
	for i := uint32(0); i+1 < bigN; i += 2 {
		_ = bBig.AddEdge(i, CSREdge{Target: i + 1, Span: InvalidSpanID, Type: edgePos})
	}
	bigRaw, _ := bBig.SealBytes()
	rBig, _ := OpenBytes(bigRaw)
	defer rBig.Close()

	var autoSc SignedScratch
	bigRes, err := rBig.SignedComponentsInto(bigNodes, posMask, negMask, 300, &autoSc)
	if err != nil {
		t.Fatalf("auto-grow 1000 nodes failed: %v", err)
	}
	if len(bigRes.Nodes) != bigN || len(bigRes.Components) != bigN/2 {
		t.Fatalf("1000-node result truncated: nodes=%d comps=%d, want %d / %d",
			len(bigRes.Nodes), len(bigRes.Components), bigN, bigN/2)
	}

	var fixedSc SignedScratch
	fixedSc.Grow(64)
	fixedSc.FixedCapacity = true
	if _, err := rBig.SignedComponentsInto(bigNodes[:100], posMask, negMask, 300, &fixedSc); !errors.Is(err, ErrScratchTooSmall) {
		t.Fatalf("fixed capacity overflow err = %v, want ErrScratchTooSmall", err)
	}

	// Validation errors.
	if _, err := r.SignedComponentsInto([]uint32{0}, posMask, posMask, 300, &sc); !errors.Is(err, ErrInvalidSignedMasks) {
		t.Fatalf("overlapping masks err = %v, want ErrInvalidSignedMasks", err)
	}
	if _, err := r.SignedComponentsInto([]uint32{999}, posMask, negMask, 300, &sc); !errors.Is(err, ErrInvalidNodeID) {
		t.Fatalf("invalid node err = %v, want ErrInvalidNodeID", err)
	}

	// Verify sparse bucket reset left zero dirty entries.
	for i, v := range sc.buckets {
		if v != 0 {
			t.Fatalf("SignedScratch bucket[%d] = %d after query, want 0", i, v)
		}
	}
}

// buildSyntheticClusteredCSR constructs a deterministic flat bidirectional CSR
// Reader with exact nodeCount nodes and edgeCount directed edges (2.5 avg out-degree
// for 2M/5M) in ~150ms without per-node slice allocations.
func buildSyntheticClusteredCSR(tb testing.TB, nodeCount uint32, edgeCount uint64) *Reader {
	tb.Helper()
	if nodeCount < 64 || edgeCount < uint64(nodeCount)*2 {
		tb.Fatalf("invalid synthetic CSR params: nodes=%d edges=%d", nodeCount, edgeCount)
	}

	outOffsets := make([]uint64, uint64(nodeCount)+1)
	outEdges := make([]CSREdge, edgeCount)
	inDeg := make([]uint32, nodeCount)

	baseDeg := edgeCount / uint64(nodeCount)
	extraEdges := edgeCount % uint64(nodeCount)
	rng := uint64(0x2026c0de5eed1234)
	nextU32 := func() uint32 {
		rng = idxutil.SplitMix64(rng + 0x9e3779b97f4a7c15)
		return uint32(rng)
	}

	var cur uint64
	for u := uint32(0); u < nodeCount; u++ {
		outOffsets[u] = cur
		deg := baseDeg
		if ((uint64(u)+1)*extraEdges)/uint64(nodeCount) > (uint64(u)*extraEdges)/uint64(nodeCount) {
			deg++
		}
		clusterBase := u &^ 63
		for k := uint64(0); k < deg; k++ {
			var target uint32
			var typ uint8
			var cond uint16
			switch k {
			case 0:
				target = clusterBase + ((u + 1) & 63)
				if target >= nodeCount {
					target = 0
				}
				typ = 1
			case 1:
				step := uint32(2 + (u % 5))
				target = clusterBase + ((u + step) & 63)
				if target >= nodeCount {
					target = u % 63
				}
				typ = 2
				if (u & 7) == 0 {
					cond = 1
				}
			default:
				target = nextU32() % nodeCount
				if (u & 3) == 0 {
					typ = 4
				} else {
					typ = 3
				}
			}
			outEdges[cur] = CSREdge{
				Target:  target,
				Span:    InvalidSpanID,
				FromDay: int32((u+uint32(k)*31)%3000) - 1000,
				Type:    typ,
				Conf:    200,
				Cond:    cond,
			}
			inDeg[target]++
			cur++
		}
	}
	outOffsets[nodeCount] = cur

	inOffsets := make([]uint64, uint64(nodeCount)+1)
	var acc uint64
	for u := uint32(0); u < nodeCount; u++ {
		inOffsets[u] = acc
		acc += uint64(inDeg[u])
	}
	inOffsets[nodeCount] = acc
	inEdges := make([]CSREdge, edgeCount)
	writePos := make([]uint64, nodeCount)
	copy(writePos, inOffsets[:nodeCount])
	for u := uint32(0); u < nodeCount; u++ {
		s, e := outOffsets[u], outOffsets[u+1]
		for pos := s; pos < e; pos++ {
			ed := outEdges[pos]
			dst := ed.Target
			ed.Target = u
			w := writePos[dst]
			inEdges[w] = ed
			writePos[dst] = w + 1
		}
	}

	return &Reader{
		header: FileHeader{
			Version:      FormatVersion,
			NodeCount:    nodeCount,
			OutEdgeCount: edgeCount,
			InEdgeCount:  edgeCount,
		},
		outOffsets: outOffsets,
		outEdges:   outEdges,
		inOffsets:  inOffsets,
		inEdges:    inEdges,
	}
}

func TestPushPPRAndWalkAndSignedClosedErrors(t *testing.T) {
	raw := buildCanonicalFixture(t)
	r, err := OpenBytes(raw)
	if err != nil {
		t.Fatal(err)
	}
	if err := r.Close(); err != nil {
		t.Fatal(err)
	}

	var psc PushPPRScratch
	if got := r.PushPPRInto([]uint32{0}, PushPPRConfig{}, &psc, nil); len(got) != 0 {
		t.Fatalf("closed PushPPRInto returned %+v", got)
	}
	var wsc WalkScratch
	dfa := &WalkDFA{NumStates: 1, AcceptMask: 1, MaxDepth: 1}
	if _, _, err := r.TypedWalkInto(dfa, []uint32{0}, UnknownDay, &wsc, nil); !errors.Is(err, ErrClosed) {
		t.Fatalf("closed TypedWalkInto err = %v, want ErrClosed", err)
	}
	var ssc SignedScratch
	if _, err := r.SignedComponentsInto([]uint32{0}, 1, 2, UnknownDay, &ssc); !errors.Is(err, ErrClosed) {
		t.Fatalf("closed SignedComponentsInto err = %v, want ErrClosed", err)
	}
	if effectiveDayOrder(UnknownDay) != math.MaxInt32 {
		t.Fatal("UnknownDay must order as +infinity (MaxInt32)")
	}
}

func TestDeltaOverlayImplicitAttachmentIndependence(t *testing.T) {
	// P1-2: Attaching an unrelated overlay node X via SetAddedNodeBaseAncestor
	// MUST NEVER mutate AddedNodeBaseAncestor / SubtreeContains for unrelated
	// overlay nodes Y (whether Y attaches via Tree.Parent into base or is detached).
	b := NewBuilder(1)
	if _, err := b.AddNode(NodeMeta{
		KeyHash: 10,
		Tree:    TreeLink{Parent: InvalidNodeID, SubtreeEnd: 2},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := b.AddNode(NodeMeta{
		KeyHash: 11,
		Tree:    TreeLink{Parent: 0, SubtreeEnd: 1},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := b.AddNode(NodeMeta{
		KeyHash: 12,
		Tree:    TreeLink{Parent: 0, SubtreeEnd: 2},
	}); err != nil {
		t.Fatal(err)
	}
	raw, err := b.SealBytes()
	if err != nil {
		t.Fatal(err)
	}
	base, err := OpenBytes(raw)
	if err != nil {
		t.Fatal(err)
	}
	defer base.Close()

	buildOverlay := func(attachX bool) (*DeltaOverlay, uint32, uint32, uint32, uint32) {
		db, err := NewDeltaBuilder(base, 2)
		if err != nil {
			t.Fatal(err)
		}
		// Extend base node 0's Tree.SubtreeEnd to include added node Y (ord 3) with Tree.Parent = 0.
		if err := db.AmendNode(0, NodeMeta{
			KeyHash: 10,
			Tree:    TreeLink{Parent: InvalidNodeID, SubtreeEnd: 3},
		}); err != nil {
			t.Fatal(err)
		}
		nodeY, err := db.AddNode(NodeMeta{
			KeyHash: 20,
			Tree:    TreeLink{Parent: 0, SubtreeEnd: 3},
		})
		if err != nil {
			t.Fatal(err)
		}
		// Detached overlay subtree A -> B (neither attached to base).
		nodeA, err := db.AddNode(NodeMeta{
			KeyHash: 21,
			Tree:    TreeLink{Parent: InvalidNodeID, SubtreeEnd: 5},
		})
		if err != nil {
			t.Fatal(err)
		}
		nodeB, err := db.AddNode(NodeMeta{
			KeyHash: 22,
			Tree:    TreeLink{Parent: nodeA, SubtreeEnd: 5},
		})
		if err != nil {
			t.Fatal(err)
		}
		// Unrelated node X.
		nodeX, err := db.AddNode(NodeMeta{KeyHash: 23})
		if err != nil {
			t.Fatal(err)
		}
		if attachX {
			if err := db.SetAddedNodeBaseAncestor(nodeX, 1); err != nil {
				t.Fatal(err)
			}
		}
		ov, err := db.Build()
		if err != nil {
			t.Fatal(err)
		}
		return ov, nodeY, nodeA, nodeB, nodeX
	}

	ovWithout, y0, a0, b0, x0 := buildOverlay(false)
	defer ovWithout.Close()
	ovWith, y1, a1, b1, x1 := buildOverlay(true)
	defer ovWith.Close()

	// Y (via Tree.Parent = 0) resolves identically to base ancestor 0 in BOTH overlays.
	anc0, ok0 := ovWithout.AddedNodeBaseAncestor(y0)
	anc1, ok1 := ovWith.AddedNodeBaseAncestor(y1)
	if !ok0 || anc0 != 0 || !ok1 || anc1 != 0 {
		t.Fatalf("Y base ancestor drifted: without=(%d,%v) with=(%d,%v), want (0,true)", anc0, ok0, anc1, ok1)
	}
	if !ovWithout.SubtreeContains(0, y0) || !ovWith.SubtreeContains(0, y1) {
		t.Fatal("base root 0 must contain Y in both overlays")
	}

	// Detached subtree A -> B stays completely detached in BOTH overlays.
	for _, tc := range []struct {
		name string
		ov   *DeltaOverlay
		a, b uint32
	}{
		{"withoutX", ovWithout, a0, b0},
		{"withX", ovWith, a1, b1},
	} {
		if anc, ok := tc.ov.AddedNodeBaseAncestor(tc.a); ok {
			t.Fatalf("%s: detached A unexpectedly got base ancestor %d", tc.name, anc)
		}
		if anc, ok := tc.ov.AddedNodeBaseAncestor(tc.b); ok {
			t.Fatalf("%s: detached B unexpectedly got base ancestor %d", tc.name, anc)
		}
		if tc.ov.SubtreeContains(0, tc.a) || tc.ov.SubtreeContains(0, tc.b) {
			t.Fatalf("%s: base root 0 must not contain detached A/B", tc.name)
		}
		if !tc.ov.SubtreeContains(tc.a, tc.b) {
			t.Fatalf("%s: overlay root A must contain Tree.Parent child B", tc.name)
		}
	}

	// Only X differs between the two overlays.
	if _, ok := ovWithout.AddedNodeBaseAncestor(x0); ok {
		t.Fatal("withoutX: X must not have a base ancestor")
	}
	if anc, ok := ovWith.AddedNodeBaseAncestor(x1); !ok || anc != 1 || !ovWith.SubtreeContains(1, x1) {
		t.Fatalf("withX: X expected base ancestor 1, got (%d,%v)", anc, ok)
	}
}

func TestDeltaOverlaySubtreeScanVsProbeLivenessParity(t *testing.T) {
	// P1-4: Add u -> X and v -> X in parent overlay, remove u -> X in child overlay,
	// force BOTH useSubtreeScan (clean base range [0,5]) AND probe path (delta bit
	// in [0,5]), and assert identical results matching a compacted reseal.
	const (
		rootR  uint32 = 0
		hubH   uint32 = 6
		nodeU  uint32 = 7
		nodeV  uint32 = 8
		extraN uint32 = 64
	)
	baseTotal := uint32(9) + extraN

	b := NewBuilder(1)
	_, _ = b.AddNode(NodeMeta{KeyHash: 5000, Tree: TreeLink{Parent: InvalidNodeID, SubtreeEnd: 5}})
	for i := uint32(1); i <= 5; i++ {
		_, _ = b.AddNode(NodeMeta{KeyHash: 5000 + uint64(i), Tree: TreeLink{Parent: rootR, SubtreeEnd: i}})
	}
	for i := uint32(6); i < baseTotal; i++ {
		_, _ = b.AddNode(NodeMeta{KeyHash: 5000 + uint64(i)})
	}
	_ = b.AddEdge(hubH, CSREdge{Target: nodeU, Span: InvalidSpanID, FromDay: 100, Type: 1, Conf: 200})
	_ = b.AddEdge(hubH, CSREdge{Target: nodeV, Span: InvalidSpanID, FromDay: 100, Type: 1, Conf: 200})
	for i := uint32(9); i < baseTotal; i++ {
		_ = b.AddEdge(hubH, CSREdge{Target: i, Span: InvalidSpanID, FromDay: 100, Type: 1, Conf: 200})
		for k := uint32(0); k < 4; k++ {
			dst := uint32(9) + ((i - 9 + k + 1) % extraN)
			_ = b.AddEdge(i, CSREdge{Target: dst, Span: InvalidSpanID, FromDay: 100, Type: 1, Conf: 200})
		}
	}
	raw, err := b.SealBytes()
	if err != nil {
		t.Fatal(err)
	}
	base, err := OpenBytes(raw)
	if err != nil {
		t.Fatal(err)
	}
	defer base.Close()

	// Parent overlay: add X attached to rootR, add u -> X (day 100) and v -> X (day 120).
	db1, err := NewDeltaBuilder(base, 2)
	if err != nil {
		t.Fatal(err)
	}
	nodeX, err := db1.AddNode(NodeMeta{KeyHash: 9999})
	if err != nil {
		t.Fatal(err)
	}
	if err := db1.SetAddedNodeBaseAncestor(nodeX, rootR); err != nil {
		t.Fatal(err)
	}
	edgeUX := CSREdge{Target: nodeX, Span: InvalidSpanID, FromDay: 100, Type: 1, Conf: 200}
	edgeVX := CSREdge{Target: nodeX, Span: InvalidSpanID, FromDay: 120, Type: 1, Conf: 200}
	if err := db1.AddEdge(nodeU, edgeUX); err != nil {
		t.Fatal(err)
	}
	if err := db1.AddEdge(nodeV, edgeVX); err != nil {
		t.Fatal(err)
	}
	ov1, err := db1.Build()
	if err != nil {
		t.Fatal(err)
	}
	defer ov1.Close()

	// Child overlay (scan path): derive from ov1 and remove u -> X.
	db2, err := DeriveDeltaBuilder(ov1, 3)
	if err != nil {
		t.Fatal(err)
	}
	removed, err := db2.RemoveAddedEdgeMatching(nodeU, edgeUX)
	if err != nil || !removed {
		t.Fatalf("RemoveAddedEdgeMatching(u->X) = (%v, %v), want (true, nil)", removed, err)
	}
	ov2Scan, err := db2.Build()
	if err != nil {
		t.Fatal(err)
	}
	defer ov2Scan.Close()

	if ov2Scan.hasDeltaInRange(rootR, 5) {
		t.Fatal("ov2Scan must keep [0,5] clean so hubH exercises useSubtreeScan")
	}

	// Child overlay (probe path): derive from ov2Scan with a no-op AmendNode on rootR
	// to force hasDeltaInRange(0,5)==true -> path B (candidate probing).
	db3, err := DeriveDeltaBuilder(ov2Scan, 4)
	if err != nil {
		t.Fatal(err)
	}
	metaR, _ := ov2Scan.NodeMeta(rootR)
	if err := db3.AmendNode(rootR, metaR); err != nil {
		t.Fatal(err)
	}
	ov2Probe, err := db3.Build()
	if err != nil {
		t.Fatal(err)
	}
	defer ov2Probe.Close()

	if !ov2Probe.hasDeltaInRange(rootR, 5) {
		t.Fatal("ov2Probe must have delta bit in [0,5] so hubH exercises probe path")
	}

	var sc IntersectScratch
	sc.Prepare(ov2Probe.NodeCount())
	sc.Dir = DirOut

	// Parent overlay still sees BOTH u and v (CoW isolation!).
	gotParent := ov1.SubtreeUnionIntersectInto(hubH, rootR, EdgeFilter{}, &sc, nil)
	if !slices.Equal(gotParent, []uint32{nodeU, nodeV}) {
		t.Fatalf("parent ov1 got %v, want [%d %d]", gotParent, nodeU, nodeV)
	}

	// Scan path and probe path in child overlay MUST agree identically (only v, NOT u!).
	for _, f := range []EdgeFilter{
		{},
		{HasMaxFromDay: true, MaxFromDay: 150},
		{HasMaxFromDay: true, MaxFromDay: 110}, // excludes v -> X (day 120), yields empty
	} {
		gotScan := ov2Scan.SubtreeUnionIntersectInto(hubH, rootR, f, &sc, nil)
		gotProbe := ov2Probe.SubtreeUnionIntersectInto(hubH, rootR, f, &sc, nil)
		if !slices.Equal(gotScan, gotProbe) {
			t.Fatalf("filter %+v scan vs probe mismatch: scan=%v probe=%v", f, gotScan, gotProbe)
		}
		if f.HasMaxFromDay && f.MaxFromDay == 110 {
			if len(gotScan) != 0 {
				t.Fatalf("filter day<=110 got %v, want empty", gotScan)
			}
		} else {
			if !slices.Equal(gotScan, []uint32{nodeV}) {
				t.Fatalf("filter %+v got %v, want [%d]", f, gotScan, nodeV)
			}
		}
	}
}

func TestPushPPRBatchVsNonBatchVsGeneralBitEquality(t *testing.T) {
	// P2 differential test + P1-6/P1-7 equivalence across ALL PushPPR execution paths:
	//   1. Batch fast path (Reader, filterZero, !hasHubHook, single dir)
	//   2. Non-batch sealed CSR fast path (Reader with noop HubLookup -> hasHubHook=true)
	//   3. General path (empty DeltaOverlay AND match-all EdgeFilter -> filterZero=false)
	// Build a genuine sealed VGRAPH01 graph with a hub (deg=200 > MaxHubDegree=64),
	// small-deg nodes (<= 8), large-deg nodes (> 8), self-loops, and dangling sinks.
	b := NewBuilder(1)
	const numNodes uint32 = 240
	for i := range numNodes {
		if _, err := b.AddNode(NodeMeta{KeyHash: uint64(i) + 1}); err != nil {
			t.Fatal(err)
		}
	}
	// Hub 0 -> 200 spokes (nodes 1..200), exercising > MaxHubDegree=64 and !small (>8) weighted loop.
	for dst := uint32(1); dst <= 200; dst++ {
		typ := uint8(1 + (dst % 3))
		_ = b.AddEdge(0, CSREdge{Target: dst, Span: InvalidSpanID, FromDay: 100, Type: typ, Conf: 200})
	}
	// Self-loop on hub 0.
	_ = b.AddEdge(0, CSREdge{Target: 0, Span: InvalidSpanID, FromDay: 100, Type: 1, Conf: 200})
	// Spokes link back to authorities (201..210) and ring neighbors; leave 220..239 as dangling sinks.
	for u := uint32(1); u <= 200; u++ {
		if u%20 == 0 {
			_ = b.AddEdge(u, CSREdge{Target: 220 + (u/20 - 1), Span: InvalidSpanID, FromDay: 100, Type: 2, Conf: 200})
			continue
		}
		_ = b.AddEdge(u, CSREdge{Target: 201 + (u % 10), Span: InvalidSpanID, FromDay: 100, Type: 1, Conf: 200})
		_ = b.AddEdge(u, CSREdge{Target: 1 + (u % 200), Span: InvalidSpanID, FromDay: 100, Type: 2, Conf: 200})
	}
	for a := uint32(201); a <= 210; a++ {
		_ = b.AddEdge(a, CSREdge{Target: 0, Span: InvalidSpanID, FromDay: 100, Type: 1, Conf: 200})
		_ = b.AddEdge(a, CSREdge{Target: 201 + ((a - 201 + 1) % 10), Span: InvalidSpanID, FromDay: 100, Type: 3, Conf: 200})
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

	db, err := NewDeltaBuilder(r, 2)
	if err != nil {
		t.Fatal(err)
	}
	emptyOv, err := db.Build()
	if err != nil {
		t.Fatal(err)
	}
	defer emptyOv.Close()

	noopHub := func(uint32) ([]HubVectorEntry, bool) { return nil, false }
	matchAllFilter := EdgeFilter{MinConfidence: 1} // all edges have Conf=200

	var weights [256]uint32
	weights[1] = 3
	weights[2] = 2
	weights[3] = 5

	var sc1, sc2, sc3, sc4 PushPPRScratch
	sc1.Prepare(512)
	sc2.Prepare(512)
	sc3.Prepare(512)
	sc4.Prepare(512)

	cases := []struct {
		name  string
		seeds []uint32
		cfg   PushPPRConfig
	}{
		{
			name:  "unweighted_DirOut_regular",
			seeds: []uint32{5},
			cfg: PushPPRConfig{
				Alpha:     (20 * PPRScale) / 100,
				Epsilon:   PPRScale / 50000,
				MaxPushes: 100000,
				TopK:      32,
				Dir:       DirOut,
			},
		},
		{
			name:  "unweighted_DirIn_auth",
			seeds: []uint32{201},
			cfg: PushPPRConfig{
				Alpha:     (20 * PPRScale) / 100,
				Epsilon:   PPRScale / 20000,
				MaxPushes: 100000,
				TopK:      32,
				Dir:       DirIn,
			},
		},
		{
			name:  "weighted_DirOut_smallAndLarge",
			seeds: []uint32{5, 0},
			cfg: PushPPRConfig{
				Alpha:       (20 * PPRScale) / 100,
				Epsilon:     PPRScale / 20000,
				MaxPushes:   100000,
				TopK:        32,
				Dir:         DirOut,
				TypeWeights: &weights,
			},
		},
		{
			name:  "hubSeed_MaxHubDegree_64",
			seeds: []uint32{0},
			cfg: PushPPRConfig{
				Alpha:        (20 * PPRScale) / 100,
				Epsilon:      PPRScale / 50000,
				MaxPushes:    100000,
				TopK:         32,
				Dir:          DirOut,
				MaxHubDegree: 64,
			},
		},
		{
			name:  "weighted_hubSeed_MaxHubDegree_64",
			seeds: []uint32{0},
			cfg: PushPPRConfig{
				Alpha:        (20 * PPRScale) / 100,
				Epsilon:      PPRScale / 50000,
				MaxPushes:    100000,
				TopK:         32,
				Dir:          DirOut,
				TypeWeights:  &weights,
				MaxHubDegree: 64,
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfgBatch := tc.cfg
			cfgNonBatch := tc.cfg
			cfgNonBatch.HubLookup = noopHub
			cfgOverlay := tc.cfg
			cfgGeneral := tc.cfg
			cfgGeneral.Filter = matchAllFilter

			gotBatch := r.PushPPRInto(tc.seeds, cfgBatch, &sc1, nil)
			gotNonBatch := r.PushPPRInto(tc.seeds, cfgNonBatch, &sc2, nil)
			gotOverlay := emptyOv.PushPPRInto(tc.seeds, cfgOverlay, &sc3, nil)
			gotGeneral := emptyOv.PushPPRInto(tc.seeds, cfgGeneral, &sc4, nil)

			if !slices.Equal(gotBatch, gotNonBatch) {
				t.Fatalf("batch vs non-batch mismatch:\nbatch:    %+v\nnonbatch: %+v", gotBatch, gotNonBatch)
			}
			if !slices.Equal(gotBatch, gotOverlay) {
				t.Fatalf("batch vs empty-overlay mismatch:\nbatch:   %+v\noverlay: %+v", gotBatch, gotOverlay)
			}
			if !slices.Equal(gotBatch, gotGeneral) {
				t.Fatalf("batch vs general mismatch:\nbatch:   %+v\ngeneral: %+v", gotBatch, gotGeneral)
			}
			st1, st2, st3, st4 := sc1.LastStats(), sc2.LastStats(), sc3.LastStats(), sc4.LastStats()
			if st1 != st2 || st1 != st3 || st1 != st4 {
				t.Fatalf("stats mismatch:\nbatch:    %+v\nnonbatch: %+v\noverlay:  %+v\ngeneral:  %+v", st1, st2, st3, st4)
			}
		})
	}

	// P1-7: Out-of-range target 0xFFFFFFFF (where v+1 == 0 empty sentinel!) must
	// NEVER corrupt the flat hash table on batch unweighted, batch weighted (small &
	// large), non-batch, or general paths, and must conserve exact Q30 mass!
	for _, numValid := range []int{2, 12} { // exercises both small (<=8) and !small (>8) weighted loops
		nNodes := uint32(numValid + 2)
		outEdges := make([]CSREdge, 0, numValid+1)
		outEdges = append(outEdges, CSREdge{Target: math.MaxUint32, Span: InvalidSpanID, Type: 1, Conf: 200})
		for v := uint32(1); v <= uint32(numValid); v++ {
			outEdges = append(outEdges, CSREdge{Target: v, Span: InvalidSpanID, Type: 1, Conf: 200})
		}
		outOffsets := make([]uint64, nNodes+1)
		outOffsets[0] = 0
		for i := uint32(1); i <= nNodes; i++ {
			outOffsets[i] = uint64(len(outEdges))
		}
		synth := &Reader{
			header:     FileHeader{Version: FormatVersion, NodeCount: nNodes, OutEdgeCount: uint64(len(outEdges))},
			outOffsets: outOffsets,
			outEdges:   outEdges,
		}
		for _, tw := range []*[256]uint32{nil, &weights} {
			cfgB := PushPPRConfig{Alpha: DefaultPPRAlpha, Epsilon: DefaultPPREpsilon, Dir: DirOut, TypeWeights: tw}
			cfgNB := cfgB
			cfgNB.HubLookup = noopHub
			cfgG := cfgB
			cfgG.Filter = matchAllFilter

			sB := synth.PushPPRInto([]uint32{0}, cfgB, &sc1, nil)
			sNB := synth.PushPPRInto([]uint32{0}, cfgNB, &sc2, nil)
			sG := synth.PushPPRInto([]uint32{0}, cfgG, &sc3, nil)

			if st := sc1.LastStats(); st.MassP+st.MassR+st.Lost != PPRScale {
				t.Fatalf("0xFFFFFFFF target broke batch mass conservation (numValid=%d tw=%v): %+v", numValid, tw != nil, st)
			}
			if !slices.Equal(sB, sNB) || !slices.Equal(sB, sG) {
				t.Fatalf("0xFFFFFFFF target path drift (numValid=%d tw=%v):\nbatch=%+v\nnonbatch=%+v\ngeneral=%+v",
					numValid, tw != nil, sB, sNB, sG)
			}
			for i, sl := range sc1.slots {
				if sl.nodePlusOne != 0 {
					t.Fatalf("dirty slot[%d]=%+v after 0xFFFFFFFF target", i, sl)
				}
			}
		}
	}
}

func TestPushPPRHubWeightClampingAndLookupPanicRecovery(t *testing.T) {
	b := NewBuilder(1)
	for i := range 4 {
		_, _ = b.AddNode(NodeMeta{KeyHash: uint64(i) + 1})
	}
	_ = b.AddEdge(0, CSREdge{Target: 1, Span: InvalidSpanID, Type: 1, Conf: 200})
	_ = b.AddEdge(1, CSREdge{Target: 2, Span: InvalidSpanID, Type: 1, Conf: 200})
	_ = b.AddEdge(2, CSREdge{Target: 3, Span: InvalidSpanID, Type: 1, Conf: 200})
	raw, err := b.SealBytes()
	if err != nil {
		t.Fatal(err)
	}
	r, err := OpenBytes(raw)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()

	// 1. NewHubVectorTable clamps WeightQ30 > PPRScale (preventing uint64 overflow).
	tbl := NewHubVectorTable([]HubVectorInput{
		{Node: 1, Entries: []HubVectorEntry{{Node: 2, WeightQ30: math.MaxUint64}}},
	})
	ents, ok := tbl.Lookup(1)
	if !ok || len(ents) != 1 || ents[0].WeightQ30 != PPRScale {
		t.Fatalf("NewHubVectorTable did not clamp WeightQ30: ents=%+v ok=%v", ents, ok)
	}

	var sc PushPPRScratch
	sc.Prepare(64)
	scoresTbl := r.PushPPRInto([]uint32{0}, PushPPRConfig{HubTable: tbl}, &sc, nil)
	if st := sc.LastStats(); st.MassP+st.MassR+st.Lost != PPRScale || st.HubMass == 0 {
		t.Fatalf("clamped HubTable conservation failed: scores=%+v stats=%+v", scoresTbl, st)
	}

	// Custom HubLookup returning unvalidated WeightQ30 = math.MaxUint64 is also clamped safely.
	scoresLookup := r.PushPPRInto([]uint32{0}, PushPPRConfig{
		HubLookup: func(node uint32) ([]HubVectorEntry, bool) {
			if node == 1 {
				return []HubVectorEntry{{Node: 2, WeightQ30: math.MaxUint64}}, true
			}
			return nil, false
		},
	}, &sc, nil)
	if !slices.Equal(scoresTbl, scoresLookup) {
		t.Fatalf("clamped HubTable vs HubLookup mismatch:\ntbl:    %+v\nlookup: %+v", scoresTbl, scoresLookup)
	}

	// 2. Panic inside HubLookup must clean all touched slots on unwind so the
	//    next PushPPRInto call using the same scratch is completely unaffected.
	wantClean := r.PushPPRInto([]uint32{0}, PushPPRConfig{}, &sc, nil)
	panicked := false
	func() {
		defer func() {
			if rec := recover(); rec != nil {
				panicked = true
			}
		}()
		_ = r.PushPPRInto([]uint32{0}, PushPPRConfig{
			HubLookup: func(node uint32) ([]HubVectorEntry, bool) {
				if node == 1 {
					panic("boom in hub lookup")
				}
				return nil, false
			},
		}, &sc, nil)
	}()
	if !panicked {
		t.Fatal("expected HubLookup panic")
	}
	for i, sl := range sc.slots {
		if sl.nodePlusOne != 0 {
			t.Fatalf("slot[%d] = %+v left dirty after HubLookup panic", i, sl)
		}
	}
	gotAfterPanic := r.PushPPRInto([]uint32{0}, PushPPRConfig{}, &sc, nil)
	if !slices.Equal(gotAfterPanic, wantClean) {
		t.Fatalf("post-panic PushPPRInto drifted:\ngot:  %+v\nwant: %+v", gotAfterPanic, wantClean)
	}
}

func TestTypedWalkRevisitDedupPerDirFanoutAndValidation(t *testing.T) {
	// 1. Day-improved revisit deduplication:
	//    0 -> 1 (day 1000, freezes to 1000), 1 -> 3 (day 900)  => first visit (3, state 1, effDay=1000)
	//    0 -> 2 (day 1500, freezes to 1500), 2 -> 3 (day 1400) => day-improved revisit (3, state 1, effDay=1500)
	//    3 -> 4 (day 1200) => unlocked ONLY by the improved revisit!
	b := NewBuilder(1)
	for i := range 5 {
		_, _ = b.AddNode(NodeMeta{KeyHash: uint64(i) + 1})
	}
	_ = b.AddEdge(0, CSREdge{Target: 1, Span: InvalidSpanID, FromDay: 1000, Type: 1, Conf: 200, Cond: 1})
	_ = b.AddEdge(0, CSREdge{Target: 2, Span: InvalidSpanID, FromDay: 1500, Type: 1, Conf: 200, Cond: 1})
	_ = b.AddEdge(1, CSREdge{Target: 3, Span: InvalidSpanID, FromDay: 900, Type: 1, Conf: 200})
	_ = b.AddEdge(2, CSREdge{Target: 3, Span: InvalidSpanID, FromDay: 1400, Type: 1, Conf: 200})
	_ = b.AddEdge(3, CSREdge{Target: 4, Span: InvalidSpanID, FromDay: 1200, Type: 1, Conf: 200})
	raw, err := b.SealBytes()
	if err != nil {
		t.Fatal(err)
	}
	r, err := OpenBytes(raw)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()

	dfa := &WalkDFA{
		NumStates:  2,
		StartState: 0,
		AcceptMask: 1 << 1,
		MaxDepth:   4,
		Transitions: []WalkTransition{
			{FromState: 0, ToState: 1, Dir: DirOut, EdgeTypeMask: 1 << 1, CondMask: 1, CondEq: 1, FreezeDay: true},
			{FromState: 1, ToState: 1, Dir: DirOut, EdgeTypeMask: 1 << 1},
		},
	}
	var sc WalkScratch
	hits, trunc, err := r.TypedWalkInto(dfa, []uint32{0}, 2000, &sc, nil)
	if err != nil || trunc != WalkTruncatedNone {
		t.Fatalf("revisit dedup walk: trunc=0x%x err=%v", trunc, err)
	}
	node3Count := 0
	var node3Hit WalkHit
	sawNode4 := false
	for _, h := range hits {
		if h.Node == 3 && h.State == 1 {
			node3Count++
			node3Hit = h
		}
		if h.Node == 4 {
			sawNode4 = true
		}
	}
	if node3Count != 1 {
		t.Fatalf("expected exactly 1 deduplicated hit for (node=3, state=1), got %d in %+v", node3Count, hits)
	}
	if node3Hit.EffectiveDay != 1500 || node3Hit.Parent != 2 {
		t.Fatalf("node=3 hit was not updated in place to improved day 1500 / parent 2: %+v", node3Hit)
	}
	if !sawNode4 {
		t.Fatalf("expected improved revisit to unlock downstream node 4, got %+v", hits)
	}

	// 2. Per-direction MaxFanoutPerState: DirOut hub (100 edges) must NOT starve DirIn (10 edges).
	bFan := NewBuilder(1)
	for range 111 {
		_, _ = bFan.AddNode(NodeMeta{})
	}
	for dst := uint32(1); dst <= 100; dst++ {
		_ = bFan.AddEdge(0, CSREdge{Target: dst, Span: InvalidSpanID, FromDay: 100, Type: 1, Conf: 200})
	}
	for src := uint32(101); src <= 110; src++ {
		_ = bFan.AddEdge(src, CSREdge{Target: 0, Span: InvalidSpanID, FromDay: 100, Type: 1, Conf: 200})
	}
	rawFan, err := bFan.SealBytes()
	if err != nil {
		t.Fatal(err)
	}
	rFan, err := OpenBytes(rawFan)
	if err != nil {
		t.Fatal(err)
	}
	defer rFan.Close()

	fanDFA := &WalkDFA{
		NumStates:  1,
		StartState: 0,
		AcceptMask: 1,
		MaxDepth:   1,
		Limits:     WalkLimits{MaxVisits: 500, MaxFanoutPerState: 16},
		Transitions: []WalkTransition{
			{FromState: 0, ToState: 0, Dir: DirBoth, EdgeTypeMask: 1 << 1},
		},
	}
	fanHits, fanTrunc, err := rFan.TypedWalkInto(fanDFA, []uint32{0}, 200, &sc, nil)
	if err != nil || fanTrunc&WalkTruncatedMaxFanout == 0 {
		t.Fatalf("per-dir fanout walk: trunc=0x%x err=%v", fanTrunc, err)
	}
	var outCnt, inCnt int
	for _, h := range fanHits {
		if h.Dir == DirOut {
			outCnt++
		} else if h.Dir == DirIn {
			inCnt++
		}
	}
	if outCnt != 16 || inCnt != 10 {
		t.Fatalf("per-dir fanout got out=%d in=%d, want out=16 in=10 (no DirIn starvation!)", outCnt, inCnt)
	}

	// 3. Validation error MUST clear stale LastTruncated and LastVisits, and dead
	//    transitions (EdgeTypeMask==0 && !MatchAllTypes) MUST be rejected.
	if sc.LastTruncated() == WalkTruncatedNone || sc.LastVisits() == 0 {
		t.Fatalf("expected non-zero truncation/visits before error check: trunc=0x%x visits=%d",
			sc.LastTruncated(), sc.LastVisits())
	}
	deadTransDFA := &WalkDFA{
		NumStates:  1,
		StartState: 0,
		AcceptMask: 1,
		MaxDepth:   1,
		Transitions: []WalkTransition{
			{FromState: 0, ToState: 0, Dir: DirOut, EdgeTypeMask: 0, MatchAllTypes: false},
		},
	}
	if _, truncErr, err := rFan.TypedWalkInto(deadTransDFA, []uint32{0}, 200, &sc, nil); !errors.Is(err, ErrInvalidDFA) || truncErr != WalkTruncatedNone {
		t.Fatalf("dead transition err=%v trunc=0x%x, want ErrInvalidDFA & 0", err, truncErr)
	}
	if sc.LastTruncated() != WalkTruncatedNone || sc.LastVisits() != 0 {
		t.Fatalf("stale scratch stats after validation error: trunc=0x%x visits=%d, want 0/0",
			sc.LastTruncated(), sc.LastVisits())
	}

	// MatchAllTypes == true with EdgeTypeMask == 0 IS valid.
	matchAllDFA := &WalkDFA{
		NumStates:  1,
		StartState: 0,
		AcceptMask: 1,
		MaxDepth:   1,
		Transitions: []WalkTransition{
			{FromState: 0, ToState: 0, Dir: DirOut, EdgeTypeMask: 0, MatchAllTypes: true},
		},
	}
	if _, _, err := r.TypedWalkInto(matchAllDFA, []uint32{0}, 2000, &sc, nil); err != nil {
		t.Fatalf("MatchAllTypes DFA unexpectedly rejected: %v", err)
	}
}

func TestSignedComponentsFixedCapacity200NegEdgesAndTypeClass(t *testing.T) {
	// P1-8: 40 nodes + 200 negative edges (100 inter-cluster conflicts + 100
	// intra-cluster contradictions) using high uint8 types 200 (pos) and 201 (neg)
	// via SignedScratch.TypeClass.
	const (
		numNodes     = 40
		edgePosHigh  = uint8(200)
		edgeNegHigh  = uint8(201)
		posClassBit  = uint64(1) << 1
		negClassBit  = uint64(1) << 2
		wantNegEdges = 200
	)
	b := NewBuilder(1)
	nodes := make([]uint32, numNodes)
	for i := range numNodes {
		_, _ = b.AddNode(NodeMeta{KeyHash: uint64(i) + 1})
		nodes[i] = uint32(i)
	}
	// Two positive clusters: [0..19] and [20..39].
	for i := uint32(0); i < 19; i++ {
		_ = b.AddEdge(i, CSREdge{Target: i + 1, Span: InvalidSpanID, FromDay: 100, Type: edgePosHigh})
	}
	for i := uint32(20); i < 39; i++ {
		_ = b.AddEdge(i, CSREdge{Target: i + 1, Span: InvalidSpanID, FromDay: 100, Type: edgePosHigh})
	}
	// 100 intra-cluster contradictions inside [0..19] (10 sources * 10 targets).
	for s := uint32(0); s < 10; s++ {
		for d := uint32(10); d < 20; d++ {
			_ = b.AddEdge(s, CSREdge{Target: d, Span: InvalidSpanID, FromDay: 100, Type: edgeNegHigh})
		}
	}
	// 100 inter-cluster conflicts from [0..9] to [20..29].
	for s := uint32(0); s < 10; s++ {
		for d := uint32(20); d < 30; d++ {
			_ = b.AddEdge(s, CSREdge{Target: d, Span: InvalidSpanID, FromDay: 100, Type: edgeNegHigh})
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

	var tc [256]uint8
	for i := range tc {
		tc[i] = 255
	}
	tc[edgePosHigh] = 1
	tc[edgeNegHigh] = 2

	// 1. FixedCapacity with edge cap 64 (< 200 negative edges) MUST return ErrScratchTooSmall
	//    without growing pendingNeg/outConflicts/outContradictions and leave buckets clean.
	var smallSc SignedScratch
	smallSc.PrepareWithEdgeCap(64, 64)
	smallSc.FixedCapacity = true
	smallSc.TypeClass = &tc
	if smallSc.EdgeCapacity() != 64 {
		t.Fatalf("EdgeCapacity = %d, want 64", smallSc.EdgeCapacity())
	}
	if _, err := r.SignedComponentsInto(nodes, posClassBit, negClassBit, 200, &smallSc); !errors.Is(err, ErrScratchTooSmall) {
		t.Fatalf("FixedCapacity 200 neg edges with cap=64 err = %v, want ErrScratchTooSmall", err)
	}
	if cap(smallSc.pendingNeg) != 64 || cap(smallSc.outConflicts) != 64 || cap(smallSc.outContradictions) != 64 {
		t.Fatalf("FixedCapacity grew edge buffers unexpectedly: pending=%d conf=%d contra=%d",
			cap(smallSc.pendingNeg), cap(smallSc.outConflicts), cap(smallSc.outContradictions))
	}
	for i, v := range smallSc.buckets {
		if v != 0 {
			t.Fatalf("dirty bucket[%d]=%d after ErrScratchTooSmall", i, v)
		}
	}

	// 2. FixedCapacity with PrepareWithEdgeCap(64, 256) succeeds with all 200 negative edges!
	var fitSc SignedScratch
	fitSc.PrepareWithEdgeCap(64, 256)
	fitSc.FixedCapacity = true
	fitSc.TypeClass = &tc
	res, err := r.SignedComponentsInto(nodes, posClassBit, negClassBit, 200, &fitSc)
	if err != nil {
		t.Fatalf("FixedCapacity PrepareWithEdgeCap(64,256) failed: %v", err)
	}
	if len(res.Components) != 2 || len(res.Conflicts) != 100 || len(res.InternalContradictions) != 100 ||
		len(res.Conflicts)+len(res.InternalContradictions) != wantNegEdges || res.ContradictoryCount != 1 {
		t.Fatalf("unexpected 200-neg-edge result: comps=%d conf=%d contra=%d contraComps=%d",
			len(res.Components), len(res.Conflicts), len(res.InternalContradictions), res.ContradictoryCount)
	}
	if res.Conflicts[0].EdgeType != edgeNegHigh || res.InternalContradictions[0].EdgeType != edgeNegHigh {
		t.Fatalf("raw EdgeType not preserved under TypeClass: conf=%d contra=%d",
			res.Conflicts[0].EdgeType, res.InternalContradictions[0].EdgeType)
	}

	// 3. Auto-grow (FixedCapacity == false) succeeds with all 200 negative edges from cold scratch.
	var autoSc SignedScratch
	autoSc.TypeClass = &tc
	resAuto, err := r.SignedComponentsInto(nodes, posClassBit, negClassBit, 200, &autoSc)
	if err != nil {
		t.Fatalf("auto-grow 200 neg edges failed: %v", err)
	}
	if len(resAuto.Conflicts) != 100 || len(resAuto.InternalContradictions) != 100 {
		t.Fatalf("auto-grow mismatch: conf=%d contra=%d", len(resAuto.Conflicts), len(resAuto.InternalContradictions))
	}

	// 4. DeltaOverlay edgeBuf cap under FixedCapacity == true:
	//    Add 260 overlay out-edges on node 0 (exceeding default edgeBuf cap 256).
	db, err := NewDeltaBuilder(r, 2)
	if err != nil {
		t.Fatal(err)
	}
	for k := range 260 {
		_ = db.AddEdge(0, CSREdge{Target: uint32(1 + (k % 19)), Span: InvalidSpanID, FromDay: 100, Type: 99})
	}
	ov, err := db.Build()
	if err != nil {
		t.Fatal(err)
	}
	defer ov.Close()

	var deltaSmall SignedScratch
	deltaSmall.PrepareWithEdgeCap(64, 256) // edgeBuf cap = 256 < liveOutDeg(0) = 281
	deltaSmall.FixedCapacity = true
	deltaSmall.TypeClass = &tc
	if _, err := ov.SignedComponentsInto(nodes, posClassBit, negClassBit, 200, &deltaSmall); !errors.Is(err, ErrScratchTooSmall) {
		t.Fatalf("delta edgeBuf overflow err = %v, want ErrScratchTooSmall", err)
	}
	if cap(deltaSmall.edgeBuf) != 256 {
		t.Fatalf("FixedCapacity grew edgeBuf to %d, want 256", cap(deltaSmall.edgeBuf))
	}
	deltaSmall.PrepareWithEdgeCap(64, 320) // edgeBuf cap = 320 >= 281
	if resOv, err := ov.SignedComponentsInto(nodes, posClassBit, negClassBit, 200, &deltaSmall); err != nil ||
		len(resOv.Conflicts) != 100 || len(resOv.InternalContradictions) != 100 {
		t.Fatalf("delta PrepareWithEdgeCap(64,320) got err=%v conf=%d contra=%d",
			err, len(resOv.Conflicts), len(resOv.InternalContradictions))
	}
}

func TestDeriveDeltaRemoveInheritedEdgeConcurrentParentReaderRace(t *testing.T) {
	b := NewBuilder(1)
	for i := range uint32(4) {
		if _, err := b.AddNode(NodeMeta{KeyHash: uint64(i) + 1}); err != nil {
			t.Fatal(err)
		}
	}
	raw, err := b.SealBytes()
	if err != nil {
		t.Fatal(err)
	}
	base, err := OpenBytes(raw)
	if err != nil {
		t.Fatal(err)
	}
	defer base.Close()

	db1, err := NewDeltaBuilder(base, 2)
	if err != nil {
		t.Fatal(err)
	}
	e1 := CSREdge{Target: 1, Span: InvalidSpanID, FromDay: 100, Type: 1, Conf: 200}
	e2 := CSREdge{Target: 2, Span: InvalidSpanID, FromDay: 110, Type: 1, Conf: 200}
	if err := db1.AddEdge(0, e1); err != nil {
		t.Fatal(err)
	}
	if err := db1.AddEdge(0, e2); err != nil {
		t.Fatal(err)
	}
	parent, err := db1.Build()
	if err != nil {
		t.Fatal(err)
	}
	defer parent.Close()

	stop := make(chan struct{})
	var wg sync.WaitGroup
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			var buf []CSREdge
			for {
				select {
				case <-stop:
					return
				default:
				}
				out := parent.OutEdgesInto(0, EdgeFilter{}, buf[:0])
				if len(out) != 2 || out[0] != e1 || out[1] != e2 {
					t.Errorf("parent OutEdges mutated concurrently: got %+v", out)
					return
				}
				in1 := parent.InEdgesInto(1, EdgeFilter{}, buf[:0])
				if len(in1) != 1 || in1[0].Target != 0 {
					t.Errorf("parent InEdges(1) mutated concurrently: got %+v", in1)
					return
				}
			}
		}()
	}

	db2, err := DeriveDeltaBuilder(parent, 3)
	if err != nil {
		close(stop)
		wg.Wait()
		t.Fatal(err)
	}
	ok, err := db2.RemoveAddedEdgeMatching(0, e1)
	if err != nil || !ok {
		close(stop)
		wg.Wait()
		t.Fatalf("RemoveAddedEdgeMatching = (%v, %v)", ok, err)
	}
	child, err := db2.Build()
	if err != nil {
		close(stop)
		wg.Wait()
		t.Fatal(err)
	}
	defer child.Close()

	close(stop)
	wg.Wait()

	if got := child.OutEdgesInto(0, EdgeFilter{}, nil); len(got) != 1 || got[0] != e2 {
		t.Fatalf("child OutEdges = %+v, want [%+v]", got, e2)
	}
	if got := parent.OutEdgesInto(0, EdgeFilter{}, nil); len(got) != 2 || got[0] != e1 || got[1] != e2 {
		t.Fatalf("parent OutEdges = %+v, want [%+v, %+v]", got, e1, e2)
	}
}
