package vgraph

import (
	"errors"
	"testing"
)

func TestDeepTreeParentWalk(t *testing.T) {
	const n = 1 << 16
	// A chain followed by a sibling of its second node and a new root.
	at := func(id uint32) TreeLink {
		link := TreeLink{Parent: id - 1, SubtreeEnd: n - 3}
		switch id {
		case 0:
			link.SubtreeEnd = n - 2
		case n - 2:
			link = TreeLink{Parent: 0, SubtreeEnd: id}
		case n - 1:
			link = TreeLink{Parent: InvalidNodeID, SubtreeEnd: id}
		}
		return link
	}
	if a := testing.AllocsPerRun(3, func() {
		if err := ValidateTreeLinks(n, at, 0); err != nil {
			t.Fatal(err)
		}
	}); a != 0 {
		t.Fatalf("validation allocated %g times", a)
	}
	err := ValidateTreeLinks(n, func(id uint32) TreeLink {
		link := at(id)
		if id == n-2 {
			link.Parent = n - 3
		}
		return link
	}, 0)
	if !errors.Is(err, ErrInvalidTree) {
		t.Fatalf("expired parent: %v", err)
	}
}

func TestMappedMirrorChecks(t *testing.T) {
	r := &Reader{}
	r.header.NodeCount = 3
	r.outOffsets = []uint64{0, 2, 2, 3}
	r.inOffsets = []uint64{0, 0, 3, 3}
	for i, src := range []uint32{0, 0, 2} {
		edge := CSREdge{Span: InvalidSpanID, Conf: uint8(i), Target: 1}
		r.outEdges = append(r.outEdges, edge)
		edge.Target = src
		r.inEdges = append(r.inEdges, edge)
	}
	check := func() error { return r.checkMappedMirrors(r.inOffsets[:3]) }
	if err := check(); errors.Is(err, errors.ErrUnsupported) {
		t.Skip(err)
	} else if err != nil {
		t.Fatal(err)
	}
	if r.inOffsets[1] != 0 {
		t.Fatal("validation mutated the input")
	}
	r.inEdges[0], r.inEdges[1] = r.inEdges[1], r.inEdges[0]
	if err := check(); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("reordered parallel edges: %v", err)
	}
	r.inEdges[0], r.inEdges[1] = r.inEdges[1], r.inEdges[0]
	r.outEdges[2].Target = 2
	if err := check(); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("mirror degree overflow: %v", err)
	}
}

func TestLargeMappedOpenCursor(t *testing.T) {
	const n = maxHeapCursorNodes + 1
	r := &Reader{mapped: true}
	r.header.NodeCount = n
	r.inOffsets = make([]uint64, n+1)
	r.outOffsets = make([]uint64, n+1)
	r.inOffsets[n], r.outOffsets[n] = 1, 1
	r.inEdges = []CSREdge{{Target: n - 1, Span: InvalidSpanID}}
	r.outEdges = []CSREdge{{Target: n - 1, Span: InvalidSpanID}}
	if err := r.checkMirrors(r.inOffsets[:n]); err != nil {
		t.Fatal(err)
	}
	// An unavailable temp directory must fail cleanly before validation,
	// without silently allocating the whole array on the Go heap.
	t.Setenv("TMPDIR", t.TempDir()+"/missing")
	err := r.checkMappedMirrors(r.inOffsets[:n])
	if errors.Is(err, errors.ErrUnsupported) {
		t.Skip(err)
	}
	if err == nil {
		t.Fatal("missing temporary directory accepted")
	}
	if err := r.checkMirrors(r.inOffsets[:n]); err == nil {
		t.Fatal("unexpected heap fallback")
	}
}

func BenchmarkDeepTreeValidation(b *testing.B) {
	const n = 1 << 16
	at := func(id uint32) TreeLink { return TreeLink{Parent: id - 1, SubtreeEnd: n - 1} }
	b.ReportAllocs()
	for b.Loop() {
		if err := ValidateTreeLinks(n, at, 0); err != nil {
			b.Fatal(err)
		}
	}
}
