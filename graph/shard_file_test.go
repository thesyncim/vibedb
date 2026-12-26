package graph

import (
	"context"
	"errors"
	"os"
	"slices"
	"testing"

	"github.com/thesyncim/vibedb/internal/memlife"
	"github.com/thesyncim/vibedb/internal/vgraph"
)

func fileShard(t testing.TB, dir string, v TraversalSource, start, end NodeID) *FileTraversalShard {
	t.Helper()
	s, err := NewFileTraversalShard(t.Context(), dir, v, start, end)
	if errors.Is(err, errors.ErrUnsupported) {
		t.Skip(err)
	}
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := s.Close(); err != nil {
			t.Error(err)
		}
	})
	return s
}

func diskRoutes(t testing.TB, v TraversalSource) *DistributedTraversal {
	t.Helper()
	dir := t.TempDir()
	var routes []TraversalRoute
	for i := range 4 {
		s := fileShard(t, dir, v, NodeID(uint64(i)*uint64(v.NodeCount())/4), NodeID(uint64(i+1)*uint64(v.NodeCount())/4))
		routes = append(routes, TraversalRoute{s.Range(), s})
	}
	entries, err := os.ReadDir(dir)
	if err != nil || len(entries) != 0 {
		t.Fatal("temporary files must be unlinked", entries, err)
	}
	d, err := NewDistributedTraversal(v.Generation(), v.NodeCount(), routes)
	if err != nil {
		t.Fatal(err)
	}
	return d
}

func TestFileShardParity(t *testing.T) {
	v, _ := mappedGraph(t, 149)
	d := diskRoutes(t, v)
	w := fileWork(t, v.NodeCount())
	checkAnalysis(t, v, d, &w.Analysis)
	tcpTraversal(t, d)
	checkAnalysis(t, v, d, &w.Analysis)
	var read ReadScratch
	if _, err := d.EdgeCount(t.Context(), &read); !errors.Is(err, ErrMissingView) {
		t.Fatal(err)
	}
	for _, id := range []NodeID{0, 1, 37, 148} {
		got, err := d.OutEdgesInto(t.Context(), id, EdgeFilter{}, &read, nil)
		if err != nil || !slices.Equal(got, v.OutEdgesInto(id, EdgeFilter{}, nil)) {
			t.Fatal(id, err)
		}
		got, err = d.InEdgesInto(t.Context(), id, EdgeFilter{}, &read, nil)
		if err != nil || !slices.Equal(got, v.InEdgesInto(id, EdgeFilter{}, nil)) {
			t.Fatal(id, err)
		}
	}
}

type fileSource struct {
	diskRing
	bad bool
}

func (s fileSource) OutEdgesInto(u NodeID, _ EdgeFilter, dst []Edge) []Edge {
	if s.bad {
		return append(dst, Edge{Target: InvalidNodeID})
	}
	return dst
}
func (s fileSource) InEdgesInto(_ NodeID, _ EdgeFilter, dst []Edge) []Edge { return dst }

func TestFileShardLifetime(t *testing.T) {
	dir := t.TempDir()
	src := fileSource{diskRing: 8}
	s := fileShard(t, dir, src, 1, 4)
	q := Expansion{Range: s.Range(), Sources: []NodeID{1, 2, 3}, Direction: DirBoth}
	var p ExpansionPage
	if err := s.Expand(&q, &p); err != nil || !slices.Equal(p.IDs, []NodeID{InvalidNodeID, InvalidNodeID, InvalidNodeID}) {
		t.Fatal(err, p)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := NewFileTraversalShard(ctx, dir, src, 0, 1); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if _, err := NewFileTraversalShard(t.Context(), dir, src, 0, 9); !errors.Is(err, ErrTraversalRange) {
		t.Fatal(err)
	}
	src.bad = true
	if _, err := NewFileTraversalShard(t.Context(), dir, src, 0, 1); !errors.Is(err, ErrInvalidNodeID) {
		t.Fatal(err)
	}
	alias := *s
	done := make(chan error, 1)
	go func() {
		var page ExpansionPage
		for {
			if err := alias.Expand(&q, &page); err != nil {
				done <- err
				return
			}
		}
	}()
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if err := <-done; !errors.Is(err, ErrTraversalRange) {
		t.Fatal(err)
	}
	if err := alias.Close(); err != nil {
		t.Fatal(err)
	}
	if err := alias.Expand(&q, &p); !errors.Is(err, ErrTraversalRange) {
		t.Fatal(err)
	}
}

func TestFileShardLargeRow(t *testing.T) {
	// Exercise a partial final encoding block and a second index buffer.
	const n = 8193
	b := NewMemoryBuilder(1)
	for range n {
		if _, err := b.AddNode(NodeMeta{}); err != nil {
			t.Fatal(err)
		}
	}
	for i := range n {
		if err := b.AddEdge(1, Edge{Target: NodeID(i), Span: InvalidSpanID, Condition: uint16(i)}); err != nil {
			t.Fatal(err)
		}
	}
	v, err := b.Build()
	if err != nil {
		t.Fatal(err)
	}
	s := fileShard(t, t.TempDir(), v, 0, n)
	d, err := NewDistributedTraversal(v.Generation(), n, []TraversalRoute{{Range: s.Range(), Client: s}})
	if err != nil {
		t.Fatal(err)
	}
	want := v.OutEdgesInto(1, EdgeFilter{}, nil)
	if err := v.Close(); err != nil {
		t.Fatal(err)
	}
	last, err := d.InEdgesInto(t.Context(), n-1, EdgeFilter{}, nil, nil)
	if err != nil || len(last) != 1 || last[0].Target != 1 || last[0].Condition != n-1 {
		t.Fatal(last, err)
	}
	got, err := d.OutEdgesInto(t.Context(), 1, EdgeFilter{}, nil, nil)
	if err != nil || !slices.Equal(got, want) {
		t.Fatal(err, len(got), len(want))
	}
}

func TestMapShardFileAndGraphWorkMemLifecycle(t *testing.T) {
	disable := memlife.EnableDebugTracking()
	defer disable()
	before := memlife.Snapshot()

	dir := t.TempDir()
	f, err := newShardFile(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	buf := make([]byte, 4096)
	if _, err := f.Write(buf); err != nil {
		t.Fatal(err)
	}
	_, releaseShard, err := mapShardFile(f, len(buf))
	if err != nil {
		t.Fatal(err)
	}
	if got := memlife.LiveBytes(memlife.TagVGraph); got < before.Tags[memlife.TagVGraph].LiveBytes+uint64(len(buf)) {
		_ = releaseShard()
		t.Fatalf("TagVGraph after mapShardFile = %d", got)
	}
	if err := releaseShard(); err != nil {
		t.Fatal(err)
	}
	// Second release must be idempotent and not double-free.
	if err := releaseShard(); err != nil {
		t.Fatal(err)
	}

	_, releaseWork, err := vgraph.MapGraphWork(dir, 4096)
	if err != nil {
		t.Fatal(err)
	}
	if err := releaseWork(); err != nil {
		t.Fatal(err)
	}
	if err := releaseWork(); err != nil {
		t.Fatal(err)
	}
	memlife.AssertDeltaZero(t, before, memlife.TagVGraph)
}
