package graph

import (
	"errors"
	"math"
	"sync/atomic"
	"testing"
)

func TestUnknownDayAndNegativeDays(t *testing.T) {
	if UnknownDay != Day(math.MinInt32) {
		t.Fatalf("UnknownDay = %d, want math.MinInt32 (%d)", UnknownDay, math.MinInt32)
	}
	if UnknownDay.IsKnown() || UnknownDay.IsFinite() {
		t.Fatalf("UnknownDay reported IsKnown=%v IsFinite=%v, want false/false",
			UnknownDay.IsKnown(), UnknownDay.IsFinite())
	}
	if Day(math.MaxInt32).IsFinite() {
		t.Fatal("math.MaxInt32 must not be considered a finite Day")
	}

	// Verify negative, zero, and positive calendar days across the finite range
	// are strictly distinct from UnknownDay and report both IsKnown and IsFinite.
	days := []Day{
		MinFiniteDay,
		-30000,
		-5000,
		-100,
		-1,
		0,
		1,
		20000,
		MaxFiniteDay,
	}
	for _, d := range days {
		if d == UnknownDay {
			t.Fatalf("finite day %d collided with UnknownDay", d)
		}
		if !d.IsKnown() || !d.IsFinite() {
			t.Fatalf("finite day %d reported IsKnown=%v IsFinite=%v, want true/true",
				d, d.IsKnown(), d.IsFinite())
		}
	}

	// Zero-value EdgeFilter must match negative, zero, positive, and unknown days.
	var zeroFilter EdgeFilter
	for _, d := range append(days, UnknownDay) {
		e := Edge{Target: 1, FromDay: d, Type: 2, Confidence: 50}
		if !zeroFilter.Matches(e) {
			t.Fatalf("zero EdgeFilter rejected edge with FromDay=%d", d)
		}
	}

	// Historical cutoff at -30000 keeps older (-35000), exact (-30000), and UnknownDay,
	// while filtering out newer negative (-29999, -1), zero (0), and positive days.
	histFilter := EdgeFilter{
		HasMaxFromDay: true,
		MaxFromDay:    -30000,
	}
	if !histFilter.Matches(Edge{FromDay: -35000}) {
		t.Fatal("expected -35000 <= -30000 to match")
	}
	if !histFilter.Matches(Edge{FromDay: -30000}) {
		t.Fatal("expected -30000 <= -30000 to match")
	}
	if !histFilter.Matches(Edge{FromDay: UnknownDay}) {
		t.Fatal("expected UnknownDay edge to remain visible under MaxFromDay")
	}
	for _, excluded := range []Day{-29999, -1, 0, 1, 20000} {
		if histFilter.Matches(Edge{FromDay: excluded}) {
			t.Fatalf("expected FromDay=%d > -30000 to be excluded", excluded)
		}
	}

	// Cutoff at day 0 (1970-01-01) works cleanly with HasMaxFromDay=true.
	epochFilter := EdgeFilter{
		HasMaxFromDay: true,
		MaxFromDay:    0,
	}
	if !epochFilter.Matches(Edge{FromDay: -30000}) || !epochFilter.Matches(Edge{FromDay: 0}) {
		t.Fatal("epoch filter must include <= 0")
	}
	if epochFilter.Matches(Edge{FromDay: 1}) {
		t.Fatal("epoch filter must exclude day 1")
	}
}

func TestEmptyReaderContract(t *testing.T) {
	var r Reader = EmptyReader{Gen: 7}
	if r.Generation() != 7 {
		t.Fatalf("Generation = %d, want 7", r.Generation())
	}
	if r.NodeCount() != 0 || r.EdgeCount() != 0 {
		t.Fatalf("counts = (%d, %d), want (0, 0)", r.NodeCount(), r.EdgeCount())
	}
	if id, ok := r.LookupByHash(42); ok || id != InvalidNodeID {
		t.Fatalf("LookupByHash = (%d, %v), want (InvalidNodeID, false)", id, ok)
	}
	if _, ok := r.NodeMeta(0); ok {
		t.Fatal("NodeMeta(0) unexpectedly found")
	}
	if _, ok := r.Span(0); ok {
		t.Fatal("Span(0) unexpectedly found")
	}
	if got := r.OutEdgesInto(0, EdgeFilter{}, nil); len(got) != 0 {
		t.Fatalf("OutEdgesInto len = %d, want 0", len(got))
	}
	if got := r.InEdgesInto(0, EdgeFilter{}, nil); len(got) != 0 {
		t.Fatalf("InEdgesInto len = %d, want 0", len(got))
	}
	if got := r.HyperByContextInto(0, HyperFilter{}, nil); len(got) != 0 {
		t.Fatalf("HyperByContextInto len = %d, want 0", len(got))
	}
	if err := r.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
}

func TestMemoryReaderAndHandleContract(t *testing.T) {
	b := NewMemoryBuilder(42)

	sp0, err := b.AddSpan(Span{DocOrd: 100, StartByte: 12, EndByte: 48, Flags: 3})
	if err != nil || sp0 != 0 {
		t.Fatalf("AddSpan = (%d, %v), want (0, nil)", sp0, err)
	}

	rootID, err := b.AddNode(NodeMeta{
		KeyHash:   0xdeadbeef01,
		Kind:      1,
		ScopeMask: 0x05,
		FromDay:   -30000,
		ToDay:     UnknownDay,
		Tree: TreeLink{
			Parent:       InvalidNodeID,
			SubtreeEnd:   2,
			DocSpanStart: 0,
			DocSpanCount: 3,
		},
	})
	if err != nil || rootID != 0 {
		t.Fatalf("AddNode root = (%d, %v)", rootID, err)
	}
	childA, err := b.AddNode(NodeMeta{
		KeyHash: 0xdeadbeef02,
		Kind:    2,
		FromDay: -1400,
		ToDay:   20000,
		Tree:    TreeLink{Parent: rootID, SubtreeEnd: 1},
	})
	if err != nil || childA != 1 {
		t.Fatalf("AddNode childA = (%d, %v)", childA, err)
	}
	childB, err := b.AddNode(NodeMeta{
		KeyHash: 0xdeadbeef03,
		Kind:    2,
		FromDay: 1000,
		ToDay:   UnknownDay,
		Tree:    TreeLink{Parent: rootID, SubtreeEnd: 2},
	})
	if err != nil || childB != 2 {
		t.Fatalf("AddNode childB = (%d, %v)", childB, err)
	}
	// Standalone node with zero TreeLink must normalize to {InvalidNodeID, id}.
	leafID, err := b.AddNode(NodeMeta{KeyHash: 0xdeadbeef04, Kind: 3, FromDay: 0, ToDay: UnknownDay})
	if err != nil || leafID != 3 {
		t.Fatalf("AddNode leaf = (%d, %v)", leafID, err)
	}
	if _, err := b.AddNode(NodeMeta{KeyHash: 0xdeadbeef02}); !errors.Is(err, ErrDuplicateKeyHash) {
		t.Fatalf("duplicate KeyHash err = %v, want ErrDuplicateKeyHash", err)
	}

	if err := b.AddEdge(rootID, Edge{
		Target:     childA,
		Span:       sp0,
		FromDay:    -30000,
		Type:       1,
		Confidence: 200,
		Condition:  7,
	}); err != nil {
		t.Fatalf("AddEdge 1: %v", err)
	}
	if err := b.AddEdge(rootID, Edge{
		Target:     childB,
		Span:       InvalidSpanID,
		FromDay:    1000,
		Type:       2,
		Confidence: 80,
	}); err != nil {
		t.Fatalf("AddEdge 2: %v", err)
	}
	if err := b.AddEdge(rootID, Edge{Target: 99}); !errors.Is(err, ErrInvalidNodeID) {
		t.Fatalf("AddEdge out-of-range err = %v, want ErrInvalidNodeID", err)
	}

	if err := b.AddHyper(HyperTuple{
		Context: rootID,
		Subject: childA,
		Object:  childB,
		Span:    sp0,
		FromDay: -1400,
		Type:    9,
		Role:    1,
	}); err != nil {
		t.Fatalf("AddHyper 1: %v", err)
	}
	if err := b.AddHyper(HyperTuple{
		Context: rootID,
		Subject: childB,
		Object:  leafID,
		Span:    InvalidSpanID,
		FromDay: 2000,
		Type:    10,
		Role:    2,
	}); err != nil {
		t.Fatalf("AddHyper 2: %v", err)
	}

	var readerClosed atomic.Int32
	if err := b.SetOnClose(func() error {
		readerClosed.Add(1)
		return nil
	}); err != nil {
		t.Fatalf("SetOnClose: %v", err)
	}

	mr, err := b.Build()
	if err != nil {
		t.Fatalf("Build: %v", err)
	}
	if _, err := b.AddNode(NodeMeta{}); !errors.Is(err, ErrBuilderBuilt) {
		t.Fatalf("AddNode after Build err = %v, want ErrBuilderBuilt", err)
	}
	if err := b.SetOnClose(nil); !errors.Is(err, ErrBuilderBuilt) {
		t.Fatalf("SetOnClose after Build err = %v, want ErrBuilderBuilt", err)
	}

	var hookClosed atomic.Int32
	h := NewHandle(mr, func() error {
		hookClosed.Add(1)
		return nil
	})

	if h.Generation() != 42 || h.NodeCount() != 4 || h.EdgeCount() != 2 {
		t.Fatalf("meta = (gen=%d nodes=%d edges=%d), want (42, 4, 2)",
			h.Generation(), h.NodeCount(), h.EdgeCount())
	}

	if id, ok := h.LookupByHash(0); ok || id != InvalidNodeID {
		t.Fatalf("LookupByHash(0) = (%d, %v), want (InvalidNodeID, false)", id, ok)
	}
	gotID, ok := h.LookupByHash(0xdeadbeef02)
	if !ok || gotID != childA {
		t.Fatalf("LookupByHash = (%d, %v), want (%d, true)", gotID, ok, childA)
	}
	meta, ok := h.NodeMeta(rootID)
	if !ok || meta.FromDay != -30000 || meta.ToDay != UnknownDay || meta.Tree.Parent != InvalidNodeID {
		t.Fatalf("NodeMeta(root) = (%+v, %v)", meta, ok)
	}
	leafMeta, ok := h.NodeMeta(leafID)
	if !ok || leafMeta.Tree.Parent != InvalidNodeID || leafMeta.Tree.SubtreeEnd != leafID {
		t.Fatalf("normalized leaf TreeLink = %+v, want {Parent:InvalidNodeID SubtreeEnd:%d}",
			leafMeta.Tree, leafID)
	}
	sp, ok := h.Span(sp0)
	if !ok || sp.DocOrd != 100 || sp.Len() != 36 || sp.Empty() {
		t.Fatalf("Span(0) = (%+v, %v)", sp, ok)
	}
	if _, ok := h.Span(InvalidSpanID); ok {
		t.Fatal("Span(InvalidSpanID) unexpectedly found")
	}

	out := h.OutEdgesInto(rootID, EdgeFilter{}, nil)
	if len(out) != 2 {
		t.Fatalf("all OutEdges len = %d, want 2", len(out))
	}
	filtered := h.OutEdgesInto(rootID, EdgeFilter{
		HasType:       true,
		Type:          1,
		HasMaxFromDay: true,
		MaxFromDay:    -20000,
		MinConfidence: 150,
	}, out[:0])
	if len(filtered) != 1 || filtered[0].Target != childA || filtered[0].FromDay != -30000 {
		t.Fatalf("filtered OutEdges = %+v", filtered)
	}

	in := h.InEdgesInto(childA, EdgeFilter{}, nil)
	if len(in) != 1 || in[0].Target != rootID {
		t.Fatalf("InEdges(childA) = %+v, want [target=0]", in)
	}

	allHypers := h.HyperByContextInto(rootID, HyperFilter{}, nil)
	if len(allHypers) != 2 {
		t.Fatalf("all HyperByContext len = %d, want 2", len(allHypers))
	}
	filteredHypers := h.HyperByContextInto(rootID, HyperFilter{
		HasType:       true,
		Type:          9,
		HasRole:       true,
		Role:          1,
		HasMaxFromDay: true,
		MaxFromDay:    0,
	}, nil)
	if len(filteredHypers) != 1 || filteredHypers[0].Subject != childA || filteredHypers[0].Object != childB {
		t.Fatalf("filtered HyperByContext = %+v", filteredHypers)
	}

	// Idempotent Close on Handle & Reader.
	if err := h.Close(); err != nil {
		t.Fatalf("first Close: %v", err)
	}
	if err := h.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
	if readerClosed.Load() != 1 || hookClosed.Load() != 1 || !h.Closed() || !mr.Closed() {
		t.Fatalf("close counts = (reader=%d hook=%d), want (1, 1)",
			readerClosed.Load(), hookClosed.Load())
	}

	// Nil Handle behaves safely like EmptyReader.
	var nilHandle *Handle
	if nilHandle.NodeCount() != 0 || nilHandle.Close() != nil || !nilHandle.Closed() {
		t.Fatal("nil Handle did not behave safely")
	}
}

func TestMemoryBuilderValidation(t *testing.T) {
	t.Run("InvalidParentSelf", func(t *testing.T) {
		b := NewMemoryBuilder(1)
		if _, err := b.AddNode(NodeMeta{Tree: TreeLink{Parent: 0, SubtreeEnd: 0, DocSpanCount: 1}}); err != nil {
			t.Fatal(err)
		}
		if _, err := b.Build(); !errors.Is(err, ErrInvalidTree) {
			t.Fatalf("Build self-parent err = %v, want ErrInvalidTree", err)
		}
	})

	t.Run("SubtreeEndOutOfBounds", func(t *testing.T) {
		b := NewMemoryBuilder(1)
		if _, err := b.AddNode(NodeMeta{Tree: TreeLink{Parent: InvalidNodeID, SubtreeEnd: 5}}); err != nil {
			t.Fatal(err)
		}
		if _, err := b.Build(); !errors.Is(err, ErrInvalidTree) {
			t.Fatalf("Build out-of-bounds subtree err = %v, want ErrInvalidTree", err)
		}
	})

	t.Run("ChildExceedsParentSubtree", func(t *testing.T) {
		b := NewMemoryBuilder(1)
		if _, err := b.AddNode(NodeMeta{Tree: TreeLink{Parent: InvalidNodeID, SubtreeEnd: 1}}); err != nil {
			t.Fatal(err)
		}
		if _, err := b.AddNode(NodeMeta{Tree: TreeLink{Parent: 0, SubtreeEnd: 2}}); err != nil {
			t.Fatal(err)
		}
		if _, err := b.AddNode(NodeMeta{}); err != nil {
			t.Fatal(err)
		}
		if _, err := b.Build(); !errors.Is(err, ErrInvalidTree) {
			t.Fatalf("Build child-exceeds-parent err = %v, want ErrInvalidTree", err)
		}
	})

	t.Run("InvalidEdgeSpan", func(t *testing.T) {
		b := NewMemoryBuilder(1)
		n0, _ := b.AddNode(NodeMeta{})
		n1, _ := b.AddNode(NodeMeta{})
		if err := b.AddEdge(n0, Edge{Target: n1, Span: 42}); err != nil {
			t.Fatal(err)
		}
		if _, err := b.Build(); !errors.Is(err, ErrInvalidSpanID) {
			t.Fatalf("Build invalid edge span err = %v, want ErrInvalidSpanID", err)
		}
	})

	t.Run("InvalidHyperSpan", func(t *testing.T) {
		b := NewMemoryBuilder(1)
		n0, _ := b.AddNode(NodeMeta{})
		if err := b.AddHyper(HyperTuple{Context: n0, Subject: n0, Object: n0, Span: 7}); err != nil {
			t.Fatal(err)
		}
		if _, err := b.Build(); !errors.Is(err, ErrInvalidSpanID) {
			t.Fatalf("Build invalid hyper span err = %v, want ErrInvalidSpanID", err)
		}
	})
}

func TestHandleCloseJoinsErrors(t *testing.T) {
	errReader := errors.New("reader close failed")
	errHook := errors.New("hook close failed")

	b := NewMemoryBuilder(1)
	if err := b.SetOnClose(func() error { return errReader }); err != nil {
		t.Fatal(err)
	}
	mr, err := b.Build()
	if err != nil {
		t.Fatal(err)
	}
	h := NewHandle(mr, func() error { return errHook })

	err = h.Close()
	if !errors.Is(err, errReader) || !errors.Is(err, errHook) {
		t.Fatalf("Close err = %v, want both errReader and errHook", err)
	}
	if err := h.Close(); err != nil {
		t.Fatalf("second Close err = %v, want nil", err)
	}
}
