package graph

import (
	"context"
	"errors"
	"io"
	"math"
	"net"
	"slices"
	"testing"
)

func graphWeight(e Edge) uint64 {
	if e.Type == 3 {
		return math.MaxUint64
	}
	return (uint64(e.Target) + uint64(e.Span) + uint64(e.Type) + uint64(e.Confidence) + uint64(e.Condition) + uint64(uint32(e.FromDay))) % 7
}
func checkAnalysis(t *testing.T, v Analyzer, d *DistributedTraversal, s *AnalysisScratch) {
	t.Helper()
	ctx := t.Context()
	for _, f := range []EdgeFilter{{}, {HasType: true, Type: 1}, {MinConfidence: 120, HasMaxFromDay: true, MaxFromDay: -2}} {
		for _, strong := range []bool{false, true} {
			local, remote := v.WeaklyConnectedComponentsInto, d.WeaklyConnectedComponentsInto
			if strong {
				local, remote = v.StronglyConnectedComponentsInto, d.StronglyConnectedComponentsInto
			}
			wm, wo := local(f, nil, []NodeID{8}, []uint32{11})
			gm, goff, err := remote(ctx, f, s, []NodeID{8}, []uint32{11})
			if err != nil || !slices.Equal(gm, wm) || !slices.Equal(goff, wo) {
				t.Fatalf("strong=%v filter=%v err=%v lengths=%d/%d offsets=%v/%v", strong, f, err, len(gm), len(wm), goff, wo)
			}
		}
		for _, dir := range []Direction{0, DirIn, DirBoth} {
			for _, weight := range []func(Edge) uint64{nil, graphWeight} {
				for _, pair := range [][2]NodeID{{0, 1}, {5, 3}, {17, 9}, {44, 77}, {0, 0}, {InvalidNodeID, 0}} {
					a, b := pair[0], pair[1]
					wp, wc, wok := v.ShortestPathInto(a, b, dir, f, weight, nil, []NodeID{12})
					gp, gc, gok, err := d.ShortestPathInto(ctx, a, b, dir, f, weight, s, []NodeID{12})
					if err != nil || wc != gc || wok != gok || !slices.Equal(wp, gp) {
						t.Fatalf("path %d->%d dir=%d weighted=%v filter=%v: %v %d %v want %v %d %v err=%v", a, b, dir, weight != nil, f, gp, gc, gok, wp, wc, wok, err)
					}
				}
			}
			for _, cfg := range []PPRConfig{{TopK: 7}, {Epsilon: 1, MaxPushes: 33}, {TopK: 1, Alpha: PPRScale}, {MaxPushes: 2}} {
				cfg.Filter, cfg.Dir = f, dir
				seeds := []NodeID{1, 1, 2, 9, InvalidNodeID}
				var ls PPRScratch
				wp := v.PPRInto(seeds, cfg, &ls, []PPRScore{{Node: 9}})
				gp, err := d.PPRInto(ctx, seeds, cfg, s, []PPRScore{{Node: 9}})
				if err != nil || !slices.Equal(wp, gp) || s.LastStats() != ls.LastStats() {
					t.Fatalf("ppr cfg=%v err=%v got %v want %v stats=%+v/%+v", cfg, err, gp, wp, s.LastStats(), ls.LastStats())
				}
			}
		}
	}
}

func TestDistributedAnalysis(t *testing.T) {
	f := buildAnalyzerFixture(t, 77, 137, 1210)
	var s AnalysisScratch
	for _, v := range []Analyzer{f.sealed, f.overlay, f.memory} {
		checkAnalysis(t, v, splitTraversal(t, v, 3, v == f.sealed), &s)
	}
}
func TestAnalysisFailure(t *testing.T) {
	v := buildAnalyzerFixture(t, 9, 103, 620).sealed
	d := splitTraversal(t, v, 2, false)
	var s AnalysisScratch
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, _, _, err := d.ShortestPathInto(ctx, 0, 1, 0, EdgeFilter{}, nil, &s, nil); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	bad := expandFunc(func(q *Expansion, p *ExpansionPage) error { return context.Canceled })
	d.routes[1].Client = bad
	if m, o, err := d.StronglyConnectedComponentsInto(t.Context(), EdgeFilter{}, &s, []NodeID{1}, []uint32{4}); !errors.Is(err, context.Canceled) || len(m) != 1 || len(o) != 1 {
		t.Fatal(m, o, err)
	}
	if _, err := d.PPRInto(t.Context(), []NodeID{88}, PPRConfig{}, &s, nil); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}
func tcpTraversal(t testing.TB, d *DistributedTraversal) {
	t.Helper()
	ln, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	for i, route := range d.routes {
		c, err := net.Dial("tcp4", ln.Addr().String())
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { c.Close() })
		a, err := ln.Accept()
		if err != nil {
			t.Fatal(err)
		}
		server := route.Client.(interface{ ServeTraversal(io.ReadWriter) error })
		go func() { defer a.Close(); _ = server.ServeTraversal(a) }()
		d.routes[i].Client = NewTraversalClient(c)
	}
}

func mappedGraph(t testing.TB, n int) (*VGraphReader, *DistributedTraversal) {
	t.Helper()
	b := NewVGraphBuilder(122)
	for i := range n {
		if _, err := b.AddNode(NodeMeta{Tree: TreeLink{Parent: InvalidNodeID, SubtreeEnd: NodeID(i)}}); err != nil {
			t.Fatal(err)
		}
	}
	for i := range n {
		for j := range 5 {
			target := (i + 1 + j*j) % n
			if err := b.AddEdge(NodeID(i), Edge{Target: NodeID(target), Span: InvalidSpanID, Condition: uint16(i + j), FromDay: -7, Type: EdgeType(j), Confidence: 150}); err != nil {
				t.Fatal(err)
			}
		}
	}
	for j := range 2*expansionPage + 21 {
		if err := b.AddEdge(1, Edge{Target: NodeID(j % n), Type: 2, Span: InvalidSpanID}); err != nil {
			t.Fatal(err)
		}
	}
	path := t.TempDir() + "/graph"
	if _, err := b.SealToFile(path); err != nil {
		t.Fatal(err)
	}
	v, err := OpenVGraph(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { v.Close() })
	var routes []TraversalRoute
	for i := range 4 {
		shard, err := NewReaderTraversalShard(v, NodeID(i*n/4), NodeID((i+1)*n/4))
		if err != nil {
			t.Fatal(err)
		}
		routes = append(routes, TraversalRoute{shard.Range(), shard})
	}
	d, err := NewDistributedTraversal(v.Generation(), v.NodeCount(), routes)
	if err != nil {
		t.Fatal(err)
	}
	return v, d
}

func fileWork(t testing.TB, n uint32) *FileWorkspace {
	t.Helper()
	w, err := NewFileWorkspace(t.TempDir(), n)
	if errors.Is(err, errors.ErrUnsupported) {
		t.Skip(err)
	}
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := w.Close(); err != nil {
			t.Error(err)
		}
	})
	return w
}

func TestMappedAnalysis(t *testing.T) {
	v, d := mappedGraph(t, 149)
	w := fileWork(t, v.NodeCount())
	checkAnalysis(t, v, d, &w.Analysis)
	seeds := []NodeID{0, 1, 7}
	got, err := d.TraverseTypedInto(t.Context(), seeds, 4, DirBoth, EdgeFilter{}, &w.Traversal, w.Nodes)
	if err != nil || !slices.Equal(got, v.TraverseTypedInto(seeds, 4, DirBoth, EdgeFilter{}, nil, nil)) {
		t.Fatal(err, got)
	}
	if err := v.Close(); err != nil {
		t.Fatal(err)
	}
	if _, _, err := d.WeaklyConnectedComponentsInto(t.Context(), EdgeFilter{}, &w.Analysis, w.Nodes, w.Offsets); !errors.Is(err, ErrTraversalRange) {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	if _, _, err := d.WeaklyConnectedComponentsInto(t.Context(), EdgeFilter{}, &w.Analysis, nil, nil); !errors.Is(err, ErrAnalysisCapacity) {
		t.Fatal(err)
	}
}

func TestAnalysisPageEviction(t *testing.T) {
	v, d := mappedGraph(t, 8193)
	w := fileWork(t, v.NodeCount())
	want, off := v.StronglyConnectedComponentsInto(EdgeFilter{}, nil, nil, nil)
	got, o, err := d.StronglyConnectedComponentsInto(t.Context(), EdgeFilter{}, &w.Analysis, w.Nodes, w.Offsets)
	if err != nil || !slices.Equal(got, want) || !slices.Equal(off, o) {
		t.Fatal(err, len(got), len(o))
	}
	if &got[0] != &w.Nodes[:1][0] || &o[0] != &w.Offsets[:1][0] {
		t.Fatal("mapped output escaped")
	}
}
func TestAnalysisTCP(t *testing.T) {
	v, d := mappedGraph(t, 141)
	tcpTraversal(t, d)
	checkAnalysis(t, v, d, &AnalysisScratch{})
}

func TestWorkspaceNodeLimit(t *testing.T) {
	v, d := mappedGraph(t, 48)
	w := fileWork(t, 47)
	if _, _, err := d.WeaklyConnectedComponentsInto(t.Context(), EdgeFilter{}, &w.Analysis, w.Nodes, w.Offsets); !errors.Is(err, ErrAnalysisCapacity) {
		t.Fatal(err)
	}
	if _, err := d.TraverseTypedInto(t.Context(), []NodeID{0}, 1, 0, EdgeFilter{}, &w.Traversal, w.Nodes); !errors.Is(err, ErrAnalysisCapacity) {
		t.Fatal(err)
	}
	if err := v.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := NewTraversalShard(v, 0, 48); !errors.Is(err, ErrTraversalRange) {
		t.Fatal(err)
	}
}

func TestAnalysisInvalidPages(t *testing.T) {
	v := buildAnalyzerFixture(t, 74, 45, 250).sealed
	d := splitTraversal(t, v, 1, false)
	var s AnalysisScratch
	original := d.routes[0].Client
	for _, page := range []ExpansionPage{
		{IDs: []NodeID{0, 1, InvalidNodeID}},
		{IDs: []NodeID{d.count, 0, 0, 0, InvalidNodeID}},
		{IDs: []NodeID{0, 0, 0, 0}},
		{Next: expansionPage + 1},
	} {
		d.routes[0].Client = expandFunc(func(q *Expansion, p *ExpansionPage) error { *p = page; return nil })
		path, _, ok, err := d.ShortestPathInto(t.Context(), 0, 1, DirOut, EdgeFilter{}, graphWeight, &s, []NodeID{17})
		if !errors.Is(err, ErrExpansion) || ok || !slices.Equal(path, []NodeID{17}) {
			t.Fatalf("page %+v got %v %v %v", page, path, ok, err)
		}
	}
	d.routes[0].Client = original
	checkAnalysis(t, v, d, &s)
}

func TestDenseRankReusesFilteredContinuations(t *testing.T) {
	v, d := mappedGraph(t, 128)
	client := d.routes[0].Client
	continuations := 0
	d.routes[0].Client = expandFunc(func(q *Expansion, p *ExpansionPage) error {
		if q.Skip != 0 {
			continuations++
		}
		return client.Expand(q, p)
	})
	// Filtered pages may be empty even when there is another raw page.
	cfg := PPRConfig{MaxPushes: 1, Filter: EdgeFilter{MinConfidence: 1}}
	seeds := []NodeID{1}
	want := v.PPRInto(seeds, cfg, nil, nil)
	got, err := d.PPRInto(t.Context(), seeds, cfg, nil, nil)
	if err != nil || !slices.Equal(got, want) || continuations != 2 {
		t.Fatalf("got %v, %v, want %v and two continuations, saw %d", got, err, want, continuations)
	}
}

func TestCompactAnalysisBuffers(t *testing.T) {
	const n = 8193
	v, d := mappedGraph(t, n)
	ctx := t.Context()
	prefix := []NodeID{42}
	for _, strong := range []bool{false, true} {
		fn, local, width := d.WeaklyConnectedComponentsInto, v.WeaklyConnectedComponentsInto, 8
		if strong {
			fn, local, width = d.StronglyConnectedComponentsInto, v.StronglyConnectedComponentsInto, 24
		}
		s := &AnalysisScratch{}
		members := make([]NodeID, 1, n+1)
		members[0] = 42
		for _, f := range []EdgeFilter{{}, {HasType: true, Type: 99}} {
			m, o, err := fn(ctx, f, s, members, []uint32{7})
			wm, wo := local(f, nil, slices.Clone(prefix), []uint32{7})
			if err != nil || !slices.Equal(m, wm) || !slices.Equal(o, wo) || &members[0] != &m[0] || len(s.work) != width*n {
				t.Fatalf("strong=%v filter=%v bytes=%d error=%v", strong, f, len(s.work), err)
			}
			if !strong {
				for i := 1; i < len(s.pages); i++ {
					if cap(s.pages[i].page.IDs) != 0 {
						t.Fatal("weak scan retained more than one page")
					}
				}
			}
		}
	}
	w := fileWork(t, n)
	if len(w.Analysis.work) != 24*n {
		t.Fatal(len(w.Analysis.work))
	}
}

func TestShortestHopsLayerTies(t *testing.T) {
	// Discover 5 before 3, then encounter the smaller predecessor last.
	// An edge back to the previous layer must not change its parent.
	b := NewMemoryBuilder(1)
	for range 7 {
		if _, err := b.AddNode(NodeMeta{}); err != nil {
			t.Fatal(err)
		}
	}
	for _, pair := range [][2]NodeID{{0, 1}, {0, 2}, {1, 5}, {2, 3}, {5, 6}, {3, 6}, {3, 1}, {0, 0}} {
		if err := b.AddEdge(pair[0], Edge{Target: pair[1], Span: InvalidSpanID}); err != nil {
			t.Fatal(err)
		}
	}
	v, err := b.Build()
	if err != nil {
		t.Fatal(err)
	}
	defer v.Close()
	d := fullRoutes(t, v, true)
	var s AnalysisScratch
	for _, dst := range []NodeID{6, 4, 1, 6} {
		got, cost, ok, err := d.ShortestPathInto(t.Context(), 0, dst, DirOut, EdgeFilter{}, nil, &s, []NodeID{9})
		want, wc, wok := v.ShortestPathInto(0, dst, DirOut, EdgeFilter{}, nil, nil, []NodeID{9})
		if err != nil || ok != wok || wc != cost || !slices.Equal(got, want) || len(s.work) != 7*8 {
			t.Fatalf("dst=%d got %v %d %v %v want %v %d %v", dst, got, cost, ok, err, want, wc, wok)
		}
	}
}

func sparseChain(t testing.TB, n int) *DistributedTraversal {
	t.Helper()
	b := NewMemoryBuilder(1)
	for range n {
		if _, err := b.AddNode(NodeMeta{}); err != nil {
			t.Fatal(err)
		}
	}
	for i := 1; i < n; i++ {
		if err := b.AddEdge(NodeID(i-1), Edge{Target: NodeID(i), Span: InvalidSpanID}); err != nil {
			t.Fatal(err)
		}
	}
	v, err := b.Build()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { v.Close() })
	return splitTraversal(t, v, 1, false)
}

func TestWeightedBatchRequests(t *testing.T) {
	const n = 2048
	v, d := mappedGraph(t, n)
	for _, tc := range []struct {
		d           *DistributedTraversal
		maxRequests int
	}{
		{sparseChain(t, n), n / blockRows},
		{d, 3 * n / blockRows},
	} {
		calls := 0
		for i, route := range tc.d.routes {
			tc.d.routes[i].Client = expandFunc(func(q *Expansion, p *ExpansionPage) error {
				calls++
				return route.Client.Expand(q, p)
			})
		}
		path, cost, ok, err := tc.d.ShortestPathInto(t.Context(), 0, n-1, DirOut, EdgeFilter{}, graphWeight, nil, nil)
		if !ok || err != nil || calls > tc.maxRequests {
			t.Fatalf("%v %v %d requests, budget %d", err, ok, calls, tc.maxRequests)
		}
		if tc.d == d {
			want, wc, _ := v.ShortestPathInto(0, n-1, DirOut, EdgeFilter{}, graphWeight, nil, nil)
			if cost != wc || !slices.Equal(path, want) {
				t.Fatalf("path mismatch: %v vs %v", path, want)
			}
		} else if len(path) != n {
			t.Fatal(len(path))
		}
	}
}
