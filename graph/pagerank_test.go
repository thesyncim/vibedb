package graph

import (
	"context"
	"errors"
	"math"
	"slices"
	"testing"
)

// Use incoming rows and cached degrees as an independent reference for
// the production outgoing-only, two-vector iteration.
func referenceRank(v View, cfg PageRankConfig) []float64 {
	n := int(v.NodeCount())
	degree := make([]int, n)
	rank := make([]float64, n)
	var row []Edge
	for i := range n {
		row = v.OutEdgesInto(NodeID(i), cfg.Filter, row[:0])
		degree[i] = len(row)
		rank[i] = 1 / float64(n)
	}
	for range cfg.MaxIterations {
		next := make([]float64, n)
		var dangling float64
		for i, val := range rank {
			if degree[i] == 0 {
				dangling += val
			}
		}
		for i := range n {
			row = v.InEdgesInto(NodeID(i), cfg.Filter, row[:0])
			sum := dangling / float64(n)
			for _, e := range row {
				sum += rank[e.Target] / float64(degree[e.Target])
			}
			next[i] = (1-cfg.Damping)/float64(n) + cfg.Damping*sum
		}
		rank = next
	}
	return rank
}

func TestGlobalPageRank(t *testing.T) {
	v, _ := mappedGraph(t, 149)
	for _, remote := range []bool{false, true} {
		d := diskRoutes(t, v)
		if remote {
			tcpTraversal(t, d)
		}
		w := fileWork(t, v.NodeCount())
		for _, filter := range []EdgeFilter{{}, {MinConfidence: 120}, {HasType: true, Type: 99}, {HasType: true, Type: 2}} {
			cfg := PageRankConfig{Damping: .71, Tolerance: 1e-14, MaxIterations: 8, Filter: filter}
			got, stats, err := d.PageRank(t.Context(), cfg, &w.Analysis)
			if err != nil || stats.Iterations == 0 || !stats.Converged && stats.Iterations != 8 || len(got) != int(v.NodeCount()) {
				t.Fatal(stats, err, len(got))
			}
			cfg.MaxIterations = stats.Iterations
			want := referenceRank(v, cfg)
			var total float64
			for i, x := range got {
				if math.IsNaN(x) || math.Abs(x-want[i]) > 1e-12 {
					t.Fatalf("node %d got %v want %v", i, x, want[i])
				}
				total += x
			}
			if math.Abs(total-1) > 1e-12 {
				t.Fatal(total)
			}
		}
	}
}

func TestGlobalPageRankErrors(t *testing.T) {
	v, d := mappedGraph(t, 77)
	ctx := t.Context()
	var scratch AnalysisScratch
	for _, cfg := range []PageRankConfig{{Damping: 1}, {Damping: math.NaN()}, {Tolerance: -1}, {Tolerance: math.Inf(1)}, {MaxIterations: -1}} {
		if _, _, err := d.PageRank(ctx, cfg, nil); !errors.Is(err, ErrPageRankConfig) {
			t.Fatal(cfg, err)
		}
	}
	stopped, cancel := context.WithCancel(ctx)
	cancel()
	if _, _, err := d.PageRank(stopped, PageRankConfig{}, nil); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	empty, _ := NewDistributedTraversal(1, 0, nil)
	if got, stats, err := empty.PageRank(ctx, PageRankConfig{}, nil); err != nil || len(got) != 0 || !stats.Converged {
		t.Fatal(got, stats, err)
	}
	old := d.routes[1].Client
	d.routes[1].Client = expandFunc(func(*Expansion, *ExpansionPage) error { return ErrTraversalRange })
	if got, _, err := d.PageRank(ctx, PageRankConfig{}, &scratch); got != nil || !errors.Is(err, ErrTraversalRange) {
		t.Fatal(err)
	}
	d.routes[1].Client = old
	got, stats, err := d.PageRank(ctx, PageRankConfig{MaxIterations: 1}, &scratch)
	if err != nil || stats.Converged || stats.Iterations != 1 || len(got) != 77 || len(scratch.work) != 16*int(v.NodeCount()) {
		t.Fatal(stats, err)
	}
}

func TestBulkPageParity(t *testing.T) {
	v, d := mappedGraph(t, 149)
	tcpTraversal(t, d)
	s := &AnalysisScratch{BulkPages: true}
	s.ReservePages()
	checkAnalysis(t, v, d, s)
	// Switch back to a small frame on the same connection.
	s.BulkPages = false
	s.ReleasePages()
	got, _, err := d.PageRank(t.Context(), PageRankConfig{}, s)
	if err != nil || len(got) != 149 {
		t.Fatal(len(got), err)
	}
	first := got[0]
	before := s.WorkingBytes()
	s.ReleasePages()
	if got[0] != first || s.WorkingBytes() >= before {
		t.Fatal("release changed the score vector or retained pages")
	}
}

func splitHub(t *testing.T) (*MemoryReader, *DistributedTraversal) {
	const n = 10
	b := NewMemoryBuilder(1)
	for range n {
		if _, err := b.AddNode(NodeMeta{}); err != nil {
			t.Fatal(err)
		}
	}
	for i := range scanPage + 7 {
		e := Edge{Target: NodeID(1 + i%3), Span: InvalidSpanID}
		if i >= scanPage {
			e.Type = 1
		}
		if err := b.AddEdge(0, e); err != nil {
			t.Fatal(err)
		}
	}
	v, err := b.Build()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { v.Close() })
	d := splitTraversal(t, v, 1, false)
	tcpTraversal(t, d)
	return v, d
}

func TestBulkRankSplitRows(t *testing.T) {
	v, d := splitHub(t)
	n := int(v.NodeCount())
	var s AnalysisScratch
	for _, mode := range []ReadOperation{readEdges, ReadBulkEdges, ReadScanEdges, readEdges} {
		s.BulkPages = mode == ReadBulkEdges
		s.ScanPages = mode == ReadScanEdges
		for _, f := range []EdgeFilter{{}, {HasType: true, Type: 1}, {HasType: true, Type: 2}} {
			cfg := PageRankConfig{Damping: .85, Filter: f, MaxIterations: 4}
			scores, stats, err := d.PageRank(t.Context(), cfg, &s)
			if err != nil || len(scores) != n {
				t.Fatal(err, len(scores))
			}
			cfg.MaxIterations = stats.Iterations
			want := referenceRank(v, cfg)
			for i, x := range scores {
				if math.Abs(x-want[i]) > 1e-11 {
					t.Fatalf("node %d got %v want %v", i, x, want[i])
				}
			}
		}
	}
}

func TestLocalPageRank(t *testing.T) {
	ctx := t.Context()
	v, _ := mappedGraph(t, 149)
	db, err := NewDeltaBuilder(v, 123)
	if err != nil {
		t.Fatal(err)
	}
	e := v.OutEdgesInto(0, EdgeFilter{}, nil)[0]
	if ok, err := db.TombstoneBaseEdgeMatching(0, e); err != nil || !ok {
		t.Fatal(ok, err)
	}
	e.Target = 7
	if err := db.AddEdge(1, e); err != nil {
		t.Fatal(err)
	}
	overlay, err := db.Build()
	if err != nil {
		t.Fatal(err)
	}
	defer overlay.Close()
	memory, _ := splitHub(t)
	var s AnalysisScratch
	for _, a := range []Analyzer{v, memory, overlay, NewHandle(overlay), EmptyReader{}} {
		for _, f := range []EdgeFilter{{}, {HasType: true, Type: 0}, {MinConfidence: 151}} {
			cfg := PageRankConfig{Damping: .78, MaxIterations: 5, Filter: f}
			scores, stats, err := a.PageRank(ctx, cfg, &s)
			if err != nil || len(scores) != int(a.NodeCount()) {
				t.Fatal(err, len(scores))
			}
			cfg.MaxIterations = stats.Iterations
			for i, val := range referenceRank(a, cfg) {
				if math.Abs(scores[i]-val) > 1e-11 {
					t.Fatalf("%T node %d got %v want %v", a, i, scores[i], val)
				}
			}
		}
	}
	if err := v.Close(); err != nil {
		t.Fatal(err)
	}
	if _, _, err := v.PageRank(ctx, PageRankConfig{}, &s); err == nil {
		t.Fatal("closed reader")
	}
	if _, _, err := overlay.PageRank(ctx, PageRankConfig{}, &s); err != nil {
		t.Fatal(err)
	}
}

func BenchmarkLocalGlobalRank(b *testing.B) {
	v, _ := mappedGraph(b, 65540)
	var s AnalysisScratch
	ctx := b.Context()
	run := func() {
		if _, _, err := v.PageRank(ctx, PageRankConfig{MaxIterations: 10}, &s); err != nil {
			b.Fatal(err)
		}
	}
	run()
	b.ReportAllocs()
	for b.Loop() {
		run()
	}
	b.ReportMetric(float64(s.WorkingBytes()), "array-bytes")
}

func TestPageRankWorkspace(t *testing.T) {
	v, d := mappedGraph(t, 149)
	ctx := t.Context()
	w, err := NewPageRankWorkspace(t.TempDir(), v.NodeCount())
	if errors.Is(err, errors.ErrUnsupported) {
		t.Skip(err)
	}
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	if w.Analysis.WorkingBytes() != 16*149 {
		t.Fatal(w.Analysis.WorkingBytes())
	}
	cfg := PageRankConfig{MaxIterations: 5}
	local, _, err := v.PageRank(ctx, cfg, &w.Analysis)
	if err != nil {
		t.Fatal(err)
	}
	want := slices.Clone(local)
	got, _, err := d.PageRank(ctx, cfg, &w.Analysis)
	if err != nil || !slices.Equal(got, want) {
		t.Fatal("local and distributed vectors differ", err)
	}
	if _, _, _, err := d.ShortestPathInto(ctx, 0, 1, DirOut, EdgeFilter{}, graphWeight, &w.Analysis, nil); !errors.Is(err, ErrAnalysisCapacity) {
		t.Fatal(err)
	}
	top, err := TopPageRankInto(ctx, got, 3, nil)
	if err != nil || len(top) != 3 {
		t.Fatal(top, err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	if _, _, err := v.PageRank(ctx, cfg, &w.Analysis); !errors.Is(err, ErrAnalysisCapacity) {
		t.Fatal(err)
	}
	for _, sc := range top {
		if sc.Score != want[sc.Node] {
			t.Fatal(sc)
		}
	}
}

func TestTopPageRank(t *testing.T) {
	scores := []float64{.1, .2, .05, .2, .25, .2}
	want := []PageRankScore{{4, .25}, {1, .2}, {3, .2}, {5, .2}, {0, .1}, {2, .05}}
	for k := -1; k <= len(scores)+1; k++ {
		prefix := PageRankScore{InvalidNodeID, 5}
		dst := make([]PageRankScore, 1, 1+max(k, 0))
		dst[0] = prefix
		got, err := TopPageRankInto(t.Context(), scores, k, dst)
		if err != nil || got[0] != prefix || !slices.Equal(got[1:], want[:max(0, min(k, len(want)))]) {
			t.Fatal(k, got, err)
		}
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	got, err := TopPageRankInto(ctx, scores, 1, want[:1])
	if len(got) != 1 || !errors.Is(err, context.Canceled) {
		t.Fatal(got, err)
	}
}

func BenchmarkTopPageRank(b *testing.B) {
	scores := make([]float64, 1<<20)
	for i := range scores {
		scores[i] = float64((i*37)%131071) / 131071
	}
	dst := make([]PageRankScore, 0, 10)
	ctx := b.Context()
	b.ReportAllocs()
	for b.Loop() {
		if result, err := TopPageRankInto(ctx, scores, 10, dst); err != nil || len(result) != 10 {
			b.Fatal(err)
		}
	}
}
