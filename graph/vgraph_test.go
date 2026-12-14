package graph

import (
	"path/filepath"
	"slices"
	"sync/atomic"
	"testing"
)

// TestVGraphAndDeltaParityWithMemoryReader validates that VGraphReader and
// DeltaOverlay implement graph.View / graph.Reader with exact parity against
// PR-0's MemoryReader, including negative historical days, UnknownDay, spans,
// 3-ary hyperedges, traversals, multi-span DocSpans, and Handle lifecycle.
func TestVGraphAndDeltaParityWithMemoryReader(t *testing.T) {
	mb := NewMemoryBuilder(10)
	vb := NewVGraphBuilder(10)
	const seed uint64 = 0xabcdef0123456789
	if err := vb.SetHashSeed(seed); err != nil {
		t.Fatal(err)
	}

	sp0 := Span{DocOrd: 42, StartByte: 10, EndByte: 60, Flags: 1}
	sp1 := Span{DocOrd: 43, StartByte: 0, EndByte: 25, Flags: 2}
	for _, sp := range []Span{sp0, sp1} {
		if _, err := mb.AddSpan(sp); err != nil {
			t.Fatal(err)
		}
		if _, err := vb.AddSpan(sp); err != nil {
			t.Fatal(err)
		}
	}

	nodes := []NodeMeta{
		{
			KeyHash: HashKey(seed, []byte("root")), Kind: 1, ScopeMask: 0x07,
			FromDay: -30000, ToDay: UnknownDay,
			Tree: TreeLink{Parent: InvalidNodeID, SubtreeEnd: 2, DocSpanStart: 0, DocSpanCount: 2},
		},
		{
			KeyHash: HashKey(seed, []byte("child-1")), Kind: 2, ScopeMask: 0x01,
			FromDay: -29900, ToDay: -3287,
			Tree: TreeLink{Parent: 0, SubtreeEnd: 1, DocSpanStart: 0, DocSpanCount: 1},
		},
		{
			KeyHash: HashKey(seed, []byte("child-2")), Kind: 2, ScopeMask: 0x02,
			FromDay: -1461, ToDay: 0,
			Tree: TreeLink{Parent: 0, SubtreeEnd: 2, DocSpanStart: 1, DocSpanCount: 1},
		},
		{
			KeyHash: HashKey(seed, []byte("entity-a")), Kind: 5, ScopeMask: 0x04,
			FromDay: 0, ToDay: UnknownDay,
		},
		{
			KeyHash: HashKey(seed, []byte("item-b")), Kind: 6,
			FromDay: UnknownDay, ToDay: UnknownDay,
		},
	}
	for _, nm := range nodes {
		if _, err := mb.AddNode(nm); err != nil {
			t.Fatal(err)
		}
		if _, err := vb.AddNode(nm); err != nil {
			t.Fatal(err)
		}
	}
	if err := vb.SetDocSpans([]uint32{1000, 1001}); err != nil {
		t.Fatal(err)
	}
	if err := vb.SetColdRecord(0, []byte("root-meta-blob")); err != nil {
		t.Fatal(err)
	}

	edges := []struct {
		src NodeID
		e   Edge
	}{
		{0, Edge{Target: 1, Span: 0, FromDay: -30000, Type: 1, Confidence: 240, Condition: 1}},
		{0, Edge{Target: 2, Span: 1, FromDay: -29900, Type: 1, Confidence: 200, Condition: 2}},
		{3, Edge{Target: 1, Span: 0, FromDay: -3287, Type: 2, Confidence: 190}},
		{3, Edge{Target: 4, Span: InvalidSpanID, FromDay: -1461, Type: 2, Confidence: 180}},
		{4, Edge{Target: 2, Span: 1, FromDay: 0, Type: 2, Confidence: 170}},
	}
	for _, ed := range edges {
		if err := mb.AddEdge(ed.src, ed.e); err != nil {
			t.Fatal(err)
		}
		if err := vb.AddEdge(ed.src, ed.e); err != nil {
			t.Fatal(err)
		}
	}

	hypers := []HyperTuple{
		{Context: 0, Subject: 3, Object: 1, Span: 0, FromDay: -3287, Type: 7, Role: 1, Flags: 3},
		{Context: 0, Subject: 4, Object: 2, Span: 1, FromDay: 0, Type: 8, Role: 2, Flags: 4},
	}
	for _, h := range hypers {
		if err := mb.AddHyper(h); err != nil {
			t.Fatal(err)
		}
		if err := vb.AddHyper(h); err != nil {
			t.Fatal(err)
		}
	}

	mr, err := mb.Build()
	if err != nil {
		t.Fatal(err)
	}
	defer mr.Close()

	path := filepath.Join(t.TempDir(), "public.vgraph")
	sha, err := vb.SealToFile(path)
	if err != nil {
		t.Fatal(err)
	}
	vr, err := OpenVGraph(path)
	if err != nil {
		t.Fatal(err)
	}
	defer vr.Close()

	if vr.BaseContentSHA256() != sha {
		t.Fatal("BaseContentSHA256 mismatch")
	}
	if err := vr.VerifyFullSHA256(); err != nil {
		t.Fatalf("VerifyFullSHA256: %v", err)
	}

	// Exact View parity between MemoryReader and VGraphReader.
	if vr.Generation() != mr.Generation() || vr.NodeCount() != mr.NodeCount() || vr.EdgeCount() != mr.EdgeCount() {
		t.Fatalf("header mismatch: vr=(%d,%d,%d) mr=(%d,%d,%d)",
			vr.Generation(), vr.NodeCount(), vr.EdgeCount(),
			mr.Generation(), mr.NodeCount(), mr.EdgeCount())
	}
	for id := NodeID(0); id < NodeID(mr.NodeCount()); id++ {
		mm, okM := mr.NodeMeta(id)
		vm, okV := vr.NodeMeta(id)
		if okM != okV || mm != vm {
			t.Fatalf("NodeMeta(%d) mismatch: vr=%+v mr=%+v", id, vm, mm)
		}
		if mm.KeyHash != 0 {
			mID, mOK := mr.LookupByHash(mm.KeyHash)
			vID, vOK := vr.LookupByHash(mm.KeyHash)
			if mOK != vOK || mID != vID {
				t.Fatalf("LookupByHash(%x) mismatch: vr=(%d,%v) mr=(%d,%v)", mm.KeyHash, vID, vOK, mID, mOK)
			}
		}
		if mr.SubtreeContains(0, id) != vr.SubtreeContains(0, id) {
			t.Fatalf("SubtreeContains(0, %d) mismatch", id)
		}
		for _, f := range []EdgeFilter{
			{},
			{HasType: true, Type: 2},
			{HasMaxFromDay: true, MaxFromDay: -2000},
			{MinConfidence: 185},
		} {
			mOut := mr.OutEdgesInto(id, f, nil)
			vOut := vr.OutEdgesInto(id, f, nil)
			if !slices.Equal(mOut, vOut) {
				t.Fatalf("OutEdgesInto(%d, %+v) mismatch: vr=%+v mr=%+v", id, f, vOut, mOut)
			}
			mIn := mr.InEdgesInto(id, f, nil)
			vIn := vr.InEdgesInto(id, f, nil)
			if !slices.Equal(mIn, vIn) {
				t.Fatalf("InEdgesInto(%d, %+v) mismatch: vr=%+v mr=%+v", id, f, vIn, mIn)
			}
		}
		mHyp := mr.HyperByContextInto(id, HyperFilter{}, nil)
		vHyp := vr.HyperByContextInto(id, HyperFilter{}, nil)
		if !slices.Equal(mHyp, vHyp) {
			t.Fatalf("HyperByContextInto(%d) mismatch: vr=%+v mr=%+v", id, vHyp, mHyp)
		}
	}
	for spID := SpanID(0); spID < 2; spID++ {
		ms, mOK := mr.Span(spID)
		vs, vOK := vr.Span(spID)
		if mOK != vOK || ms != vs {
			t.Fatalf("Span(%d) mismatch", spID)
		}
	}

	// Verify traversals on VGraphReader.
	var is IntersectScratch
	inter := vr.SubtreeUnionIntersectInto(3, 0, EdgeFilter{}, &is, nil)
	if !slices.Equal(inter, []NodeID{1, 4}) {
		t.Fatalf("VGraphReader.SubtreeUnionIntersectInto(3,0) = %v, want [1 4]", inter)
	}
	var ps PPRScratch
	scores := vr.PPRInto([]NodeID{3}, PPRConfig{TopK: 5}, &ps, nil)
	if len(scores) == 0 || ps.LastStats().MassP+ps.LastStats().MassR != PPRScale {
		t.Fatalf("VGraphReader.PPRInto = %+v stats=%+v", scores, ps.LastStats())
	}
	var ts TraverseScratch
	trav := vr.TraverseTypedInto([]NodeID{3}, 2, DirOut, EdgeFilter{}, &ts, nil)
	if !slices.Equal(trav, []NodeID{3, 1, 4, 2}) {
		t.Fatalf("VGraphReader.TraverseTypedInto = %v, want [3 1 4 2]", trav)
	}
	if p, cost, ok := vr.ShortestPathInto(3, 2, DirOut, EdgeFilter{}, nil, nil, nil); !ok || cost != 2 || !slices.Equal(p, []NodeID{3, 4, 2}) {
		t.Fatalf("ShortestPathInto(3->2) = (%v, %d, %v)", p, cost, ok)
	}
	if _, offsets := vr.StronglyConnectedComponentsInto(EdgeFilter{}, nil, nil, nil); len(offsets)-1 != 5 {
		t.Fatalf("SCC count = %d, want 5", len(offsets)-1)
	}

	// Verify DeltaOverlay implements Reader and integrates with Handle.
	db, err := NewDeltaBuilderWithExpectedBase(vr, sha, 11)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.TombstoneBaseEdgeMatching(3, edges[2].e); err != nil {
		t.Fatal(err)
	}
	if err := db.AppendDocSpan(0, DocSpanRange{Start: 1, Count: 1, Source: DocSpanSourceBaseTable}); err != nil {
		t.Fatal(err)
	}
	var overlayClosed atomic.Int32
	if err := db.SetOnClose(func() error {
		overlayClosed.Add(1)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	overlay, err := db.Build()
	if err != nil {
		t.Fatal(err)
	}
	if err := overlay.ValidateBase(vr); err != nil {
		t.Fatalf("overlay.ValidateBase: %v", err)
	}

	h := NewHandle(overlay)
	if h.Generation() != 11 || h.EdgeCount() != 4 {
		t.Fatalf("Handle(overlay) gen=%d edges=%d, want 11/4", h.Generation(), h.EdgeCount())
	}
	docSpans0 := overlay.DocSpansInto(0, nil)
	wantDocSpans0 := []DocSpanRange{
		{Start: 0, Count: 2, Source: DocSpanSourceBaseTable},
		{Start: 1, Count: 1, Source: DocSpanSourceBaseTable},
	}
	if !slices.Equal(docSpans0, wantDocSpans0) {
		t.Fatalf("overlay.DocSpansInto(0) = %+v, want %+v", docSpans0, wantDocSpans0)
	}
	// Verify P2 polish: empty-seed PPRInto resets LastStats instead of retaining stale stats.
	_ = overlay.PPRInto(nil, PPRConfig{}, &ps, nil)
	if ps.LastStats() != (PPRStats{}) {
		t.Fatalf("empty-seed PPRInto left stale LastStats: %+v", ps.LastStats())
	}
	interDelta := overlay.SubtreeUnionIntersectInto(3, 0, EdgeFilter{}, &is, nil)
	if !slices.Equal(interDelta, []NodeID{4}) {
		t.Fatalf("overlay.SubtreeUnionIntersectInto(3,0) = %v, want [4]", interDelta)
	}

	if err := h.Close(); err != nil {
		t.Fatal(err)
	}
	if err := h.Close(); err != nil {
		t.Fatal(err)
	}
	if overlayClosed.Load() != 1 {
		t.Fatalf("overlay close hook ran %d times, want 1", overlayClosed.Load())
	}
	// Base VGraphReader remains open when DeltaOverlay closes (independent pin released).
	if vr.Closed() {
		t.Fatal("closing DeltaOverlay unexpectedly closed shared base VGraphReader")
	}
}

// TestDeltaOverlayEdgesAndColdRecordAfterBaseClose verifies P0-1, P1-1, and P1-2
// on the public graph package API:
//   - OutEdgesInto and InEdgesInto on a mutated delta node stay identical after base.Close().
//   - Chained DeriveDeltaBuilder -> Build works after base.Close().
//   - ColdRecord and ColdRecordInto remain safely readable after base.Close() and overlay.Close().
func TestDeltaOverlayEdgesAndColdRecordAfterBaseClose(t *testing.T) {
	vb := NewVGraphBuilder(1)
	for range 4 {
		if _, err := vb.AddNode(NodeMeta{}); err != nil {
			t.Fatal(err)
		}
	}
	if err := vb.SetColdRecord(1, []byte("cold-node-1-bytes")); err != nil {
		t.Fatal(err)
	}
	e1to2 := Edge{Target: 2, Span: InvalidSpanID, FromDay: -1000, Type: 1, Confidence: 200}
	e1to3 := Edge{Target: 3, Span: InvalidSpanID, FromDay: -500, Type: 1, Confidence: 180}
	e0to1 := Edge{Target: 1, Span: InvalidSpanID, FromDay: -2000, Type: 2, Confidence: 220}
	e2to1 := Edge{Target: 1, Span: InvalidSpanID, FromDay: -300, Type: 2, Confidence: 190}
	for _, ed := range []struct {
		src NodeID
		e   Edge
	}{{1, e1to2}, {1, e1to3}, {0, e0to1}, {2, e2to1}} {
		if err := vb.AddEdge(ed.src, ed.e); err != nil {
			t.Fatal(err)
		}
	}

	path := filepath.Join(t.TempDir(), "delta_after_base_close.vgraph")
	if _, err := vb.SealToFile(path); err != nil {
		t.Fatal(err)
	}
	base, err := OpenVGraph(path)
	if err != nil {
		t.Fatal(err)
	}

	// Build overlay mutating node 1: tombstone 1->2 and 2->1, add 1->0 and 3->1.
	db, err := NewDeltaBuilder(base, 2)
	if err != nil {
		t.Fatal(err)
	}
	if ok, err := db.TombstoneBaseEdgeMatching(1, e1to2); err != nil || !ok {
		t.Fatalf("tombstone 1->2 = (%v, %v)", ok, err)
	}
	if ok, err := db.TombstoneBaseEdgeMatching(2, e2to1); err != nil || !ok {
		t.Fatalf("tombstone 2->1 = (%v, %v)", ok, err)
	}
	e1to0 := Edge{Target: 0, Span: InvalidSpanID, FromDay: 0, Type: 3, Confidence: 250}
	e3to1 := Edge{Target: 1, Span: InvalidSpanID, FromDay: 10, Type: 3, Confidence: 240}
	if err := db.AddEdge(1, e1to0); err != nil {
		t.Fatal(err)
	}
	if err := db.AddEdge(3, e3to1); err != nil {
		t.Fatal(err)
	}
	ov, err := db.Build()
	if err != nil {
		t.Fatal(err)
	}

	wantOut := ov.OutEdgesInto(1, EdgeFilter{}, nil)
	wantIn := ov.InEdgesInto(1, EdgeFilter{}, nil)
	if len(wantOut) != 2 || len(wantIn) != 2 {
		t.Fatalf("pre-close edges len=(out=%d in=%d), want (2, 2)", len(wantOut), len(wantIn))
	}

	// Close base while overlay is open (real OS munmap deferred until overlay closes).
	if err := base.Close(); err != nil {
		t.Fatalf("base.Close: %v", err)
	}

	// P0-1 regression check: delta-node OutEdgesInto and InEdgesInto must NOT drop base edges!
	gotOut := ov.OutEdgesInto(1, EdgeFilter{}, nil)
	gotIn := ov.InEdgesInto(1, EdgeFilter{}, nil)
	if !slices.Equal(gotOut, wantOut) {
		t.Fatalf("OutEdgesInto(1) after base.Close:\ngot:  %+v\nwant: %+v", gotOut, wantOut)
	}
	if !slices.Equal(gotIn, wantIn) {
		t.Fatalf("InEdgesInto(1) after base.Close:\ngot:  %+v\nwant: %+v", gotIn, wantIn)
	}

	// P1-1: Chained DeriveDeltaBuilder works after base.Close(), plus Discard() safety.
	abandoned, err := DeriveDeltaBuilder(ov, 3)
	if err != nil {
		t.Fatalf("DeriveDeltaBuilder for discard after base.Close: %v", err)
	}
	abandoned.Discard()

	db2, err := DeriveDeltaBuilder(ov, 4)
	if err != nil {
		t.Fatalf("DeriveDeltaBuilder after base.Close: %v", err)
	}
	ov2, err := db2.Build()
	if err != nil {
		t.Fatalf("db2.Build after base.Close: %v", err)
	}
	if err := ov.Close(); err != nil {
		t.Fatalf("ov.Close: %v", err)
	}

	// ov2 still sees all edges and cold records after BOTH base.Close() and ov.Close().
	if got := ov2.OutEdgesInto(1, EdgeFilter{}, nil); !slices.Equal(got, wantOut) {
		t.Fatalf("ov2.OutEdgesInto(1) mismatch: %+v", got)
	}
	if got := ov2.InEdgesInto(1, EdgeFilter{}, nil); !slices.Equal(got, wantIn) {
		t.Fatalf("ov2.InEdgesInto(1) mismatch: %+v", got)
	}

	// P1-2: ColdRecord and ColdRecordInto return safe owned bytes that remain valid
	// even after ov2.Close() triggers the final munmap!
	coldOwned, ok := ov2.ColdRecord(1)
	if !ok || string(coldOwned) != "cold-node-1-bytes" {
		t.Fatalf("ov2.ColdRecord(1) = (%q, %v)", coldOwned, ok)
	}
	coldCopied, ok := ov2.ColdRecordInto(1, make([]byte, 0, 32))
	if !ok || string(coldCopied) != "cold-node-1-bytes" {
		t.Fatalf("ov2.ColdRecordInto(1) = (%q, %v)", coldCopied, ok)
	}

	if err := ov2.Close(); err != nil {
		t.Fatalf("ov2.Close: %v", err)
	}
	// Reading returned bytes AFTER final munmap must succeed with zero SIGSEGV!
	if string(coldOwned) != "cold-node-1-bytes" || string(coldCopied) != "cold-node-1-bytes" {
		t.Fatalf("post-close cold bytes corrupted: %q / %q", coldOwned, coldCopied)
	}
}
