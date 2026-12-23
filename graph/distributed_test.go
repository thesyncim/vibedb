package graph

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"slices"
	"testing"
)

func splitTraversal(t testing.TB, v View, parts int, remote bool) *DistributedTraversal {
	t.Helper()
	var routes []TraversalRoute
	for i := range parts {
		shard, err := NewTraversalShard(v, NodeID(i*int(v.NodeCount())/parts), NodeID((i+1)*int(v.NodeCount())/parts))
		if err != nil {
			t.Fatal(err)
		}
		var client Expander = shard
		if remote {
			a, b := net.Pipe()
			go func() { defer a.Close(); _ = shard.ServeTraversal(a) }()
			t.Cleanup(func() { b.Close() })
			client = NewTraversalClient(b)
		}
		routes = append(routes, TraversalRoute{shard.Range(), client})
	}
	d, err := NewDistributedTraversal(v.Generation(), v.NodeCount(), routes)
	if err != nil {
		t.Fatal(err)
	}
	return d
}

func TestDistributedTraversalParity(t *testing.T) {
	f := buildAnalyzerFixture(t, 77, 800, 6400)
	var s DistributedScratch
	for _, a := range f.analyzers() {
		d := splitTraversal(t, a.a, 5, false)
		seeds := []NodeID{300, 0, 290, 0, InvalidNodeID, 12, 399, 1}
		for _, dir := range []Direction{0, DirOut, DirIn, DirBoth} {
			for _, filter := range []EdgeFilter{{}, {HasType: true, Type: 1}, {MinConfidence: 120, HasMaxFromDay: true, MaxFromDay: -1}} {
				for _, hops := range []int{-1, 0, 1, 2, 6} {
					want := a.a.TraverseTypedInto(seeds, hops, dir, filter, nil, []NodeID{12})
					got, err := d.TraverseTypedInto(t.Context(), seeds, hops, dir, filter, &s, []NodeID{12})
					if err != nil || !slices.Equal(got, want) {
						t.Fatalf("%s dir=%d filter=%+v hops=%d: %v, got %v want %v", a.name, dir, filter, hops, err, got, want)
					}
				}
			}
		}
	}
}

func TestDistributedTraversalRPC(t *testing.T) {
	b := NewMemoryBuilder(9)
	for range 12 {
		if _, err := b.AddNode(NodeMeta{}); err != nil {
			t.Fatal(err)
		}
	}
	add := func(u, v NodeID, k EdgeType) {
		if err := b.AddEdge(u, Edge{Target: v, Span: InvalidSpanID, Type: k}); err != nil {
			t.Fatal(err)
		}
	}
	add(0, 7, 2)
	for range 2 * expansionPage {
		add(1, 11, 1)
	}
	add(1, 8, 2)
	add(7, 3, 2)
	add(8, 10, 2)
	add(10, 1, 2)
	d0, err := b.Build()
	if err != nil {
		t.Fatal(err)
	}
	defer d0.Close()
	d := splitTraversal(t, d0, 3, true)
	var s DistributedScratch
	for _, dir := range []Direction{DirOut, DirIn, DirBoth} {
		for _, filter := range []EdgeFilter{{HasType: true, Type: 2}, {}} {
			seeds := []NodeID{0, 7, 1, 2}
			want := d0.TraverseTypedInto(seeds, 4, dir, filter, nil, nil)
			got, err := d.TraverseTypedInto(t.Context(), seeds, 4, dir, filter, &s, nil)
			if err != nil || !slices.Equal(got, want) {
				t.Fatalf("dir=%d filter=%+v: %v, got %v want %v", dir, filter, err, got, want)
			}
		}
	}
}

type expandFunc func(*Expansion, *ExpansionPage) error

func (f expandFunc) Expand(q *Expansion, p *ExpansionPage) error { return f(q, p) }

func TestDistributedTraversalFailure(t *testing.T) {
	v := buildAnalyzerFixture(t, 11, 80, 400).sealed
	d := splitTraversal(t, v, 2, false)
	if _, err := NewDistributedTraversal(v.Generation(), v.NodeCount(), d.routes[1:]); !errors.Is(err, ErrTraversalRange) {
		t.Fatal(err)
	}
	original := d.routes[1].Client
	seeds := []NodeID{0, 70, 1}
	var s DistributedScratch
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := d.TraverseTypedInto(ctx, seeds, 2, 0, EdgeFilter{}, &s, nil); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	for _, bad := range []Expander{
		d.routes[0].Client,
		expandFunc(func(*Expansion, *ExpansionPage) error { return nil }),
		expandFunc(func(q *Expansion, p *ExpansionPage) error { p.IDs = []NodeID{d.count, InvalidNodeID}; return nil }),
		expandFunc(func(q *Expansion, p *ExpansionPage) error { p.Next = 1; return nil }),
	} {
		d.routes[1].Client = bad
		got, err := d.TraverseTypedInto(t.Context(), seeds, 2, 0, EdgeFilter{}, &s, []NodeID{99})
		if err == nil || !slices.Equal(got, []NodeID{99}) {
			t.Fatalf("invalid result %v %v", got, err)
		}
		d.routes[1].Client = original
		got, err = d.TraverseTypedInto(t.Context(), seeds, 2, 0, EdgeFilter{}, &s, nil)
		if err != nil || !slices.Equal(got, v.TraverseTypedInto(seeds, 2, 0, EdgeFilter{}, nil, nil)) {
			t.Fatalf("reuse after failure: %v %v", got, err)
		}
	}
}

func BenchmarkDistributedTraversal(b *testing.B) {
	v := buildAnalyzerFixture(b, 731, 32768, 196608).sealed
	for _, remote := range []bool{false, true} {
		name := "direct"
		if remote {
			name = "stream"
		}
		b.Run(name, func(b *testing.B) {
			d := splitTraversal(b, v, 4, remote)
			seeds := []NodeID{0, 1, 2, 3}
			var s DistributedScratch
			dst := make([]NodeID, 0, v.NodeCount())
			run := func() {
				var err error
				dst, err = d.TraverseTypedInto(b.Context(), seeds, 8, DirOut, EdgeFilter{}, &s, dst[:0])
				if err != nil {
					b.Fatal(err)
				}
			}
			run()
			b.ReportAllocs()
			for b.Loop() {
				run()
			}
			b.ReportMetric(float64(len(dst)), "nodes/op")
		})
	}
}

func TestTraversalStreamBounds(t *testing.T) {
	var frame [requestHeader]byte
	binary.LittleEndian.PutUint32(frame[:], traversalMagic)
	binary.LittleEndian.PutUint32(frame[4:], expansionBatch+1)
	shard := &TraversalShard{}
	if err := shard.ServeTraversal(bytes.NewBuffer(frame[:])); !errors.Is(err, ErrExpansion) {
		t.Fatal(err)
	}
	binary.LittleEndian.PutUint32(frame[4:], 2)
	if err := shard.ServeTraversal(bytes.NewBuffer(frame[:])); !errors.Is(err, io.EOF) {
		t.Fatal(err)
	}
	v := buildAnalyzerFixture(t, 44, 32, 200).sealed
	d := splitTraversal(t, v, 2, true)
	d.routes[0].Range.Generation++
	if _, err := d.TraverseTypedInto(t.Context(), []NodeID{0}, 1, DirOut, EdgeFilter{}, nil, nil); !errors.Is(err, ErrTraversalRange) {
		t.Fatal(err)
	}
}

func TestTraversalSharedStreams(t *testing.T) {
	v := buildAnalyzerFixture(t, 11, 101, 1100).sealed
	d := splitTraversal(t, v, 3, true)
	for i := range 6 {
		t.Run(string(rune('a'+i)), func(t *testing.T) {
			t.Parallel()
			seeds := []NodeID{NodeID(i), 70, 91}
			f := EdgeFilter{HasMaxFromDay: true, MaxFromDay: -3, MinConfidence: 33}
			got, err := d.TraverseTypedInto(t.Context(), seeds, 4, DirBoth, f, nil, nil)
			if err != nil || !slices.Equal(got, v.TraverseTypedInto(seeds, 4, DirBoth, f, nil, nil)) {
				t.Fatalf("shared stream: %v %v", got, err)
			}
		})
	}
}

type shortRead struct{ io.Reader }

func (s shortRead) Read(b []byte) (int, error) { return s.Reader.Read(b[:min(3, len(b))]) }

func TestTraversalFragmentedFrames(t *testing.T) {
	var buf bytes.Buffer
	scratch := make([]byte, 256)
	ids := []NodeID{1, 2, InvalidNodeID, 5}
	if err := writeIDs(&buf, scratch, responseHeader, ids); err != nil {
		t.Fatal(err)
	}
	got, _, err := readIDs(shortRead{&buf}, scratch, responseHeader, nil, 16, nil)
	if err != nil || !slices.Equal(got, ids) {
		t.Fatal(got, err)
	}
}

func TestTraversalChainRequests(t *testing.T) {
	const n = 4096
	calls := 0
	client := expandFunc(func(q *Expansion, p *ExpansionPage) error {
		calls++
		for _, u := range q.Sources {
			if u+1 < n {
				p.IDs = append(p.IDs, u+1)
			}
			p.IDs = append(p.IDs, InvalidNodeID)
		}
		return nil
	})
	d, err := NewDistributedTraversal(7, n, []TraversalRoute{{TraversalRange{7, 0, n}, client}})
	if err != nil {
		t.Fatal(err)
	}
	var s DistributedScratch
	for _, hops := range []int{n, 13, n} {
		calls = 0
		got, err := d.TraverseTypedInto(t.Context(), []NodeID{0}, hops, DirOut, EdgeFilter{}, &s, nil)
		if err != nil || len(got) != min(n, hops+1) {
			t.Fatal(len(got), err)
		}
		for i, id := range got {
			if int(id) != i {
				t.Fatalf("node %d at %d", id, i)
			}
		}
		if calls > 1+(len(got)+blockRows-1)/blockRows {
			t.Fatalf("%d calls for %d nodes", calls, len(got))
		}
	}
}

func TestExpansionRowBudget(t *testing.T) {
	for _, stride := range []int{1, 4} {
		p := ExpansionPage{IDs: make([]NodeID, 3*stride+1)}
		p.IDs[stride] = InvalidNodeID
		for _, next := range []uint64{0, 1, 2, 3, 4, 5} {
			p.Next = next
			if got := p.validRows(2, 1, stride+1, 4*stride, stride, 9); got != (next == 2 || next == 3) {
				t.Fatalf("stride %d continuation %d accepted %v", stride, next, got)
			}
		}
		p.IDs = p.IDs[:0]
		p.Next = 10
		if !p.validRows(1, 0, 0, 4*stride, stride, 9) || p.validRows(1, 0, 0, 4*stride, stride, 10) {
			t.Fatal("filtered continuation")
		}
	}
}
