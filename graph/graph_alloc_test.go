//go:build !race

package graph

import (
	"runtime"
	"testing"
)

func TestMemoryReaderHotPathsZeroAlloc(t *testing.T) {
	b := NewMemoryBuilder(1)
	sp0, err := b.AddSpan(Span{DocOrd: 7, StartByte: 0, EndByte: 24})
	if err != nil {
		t.Fatal(err)
	}
	n0, err := b.AddNode(NodeMeta{KeyHash: 0xabc1, Kind: 1, FromDay: -30000, ToDay: UnknownDay})
	if err != nil {
		t.Fatal(err)
	}
	n1, err := b.AddNode(NodeMeta{KeyHash: 0xabc2, Kind: 2, FromDay: 0, ToDay: UnknownDay})
	if err != nil {
		t.Fatal(err)
	}
	if err := b.AddEdge(n0, Edge{Target: n1, Span: sp0, FromDay: -30000, Type: 2, Confidence: 200}); err != nil {
		t.Fatal(err)
	}
	if err := b.AddHyper(HyperTuple{Context: n0, Subject: n0, Object: n1, Span: sp0, FromDay: -30000, Type: 4, Role: 1}); err != nil {
		t.Fatal(err)
	}
	mr, err := b.Build()
	if err != nil {
		t.Fatal(err)
	}
	defer mr.Close()

	var v View = mr
	edges := make([]Edge, 0, 8)
	hypers := make([]HyperTuple, 0, 8)
	filter := EdgeFilter{HasType: true, Type: 2, HasMaxFromDay: true, MaxFromDay: -10000}
	hFilter := HyperFilter{HasType: true, Type: 4, HasRole: true, Role: 1}

	run := func() {
		id, ok := v.LookupByHash(0xabc1)
		if !ok || id != n0 {
			panic("lookup failed")
		}
		if _, ok := v.NodeMeta(id); !ok {
			panic("meta failed")
		}
		if _, ok := v.Span(sp0); !ok {
			panic("span failed")
		}
		edges = v.OutEdgesInto(n0, filter, edges[:0])
		if len(edges) != 1 {
			panic("out edges failed")
		}
		edges = v.InEdgesInto(n1, filter, edges[:0])
		if len(edges) != 1 {
			panic("in edges failed")
		}
		hypers = v.HyperByContextInto(n0, hFilter, hypers[:0])
		if len(hypers) != 1 {
			panic("hyper failed")
		}
	}

	// Warm up once before measuring.
	run()

	allocs := testing.AllocsPerRun(200, run)
	if allocs != 0 {
		t.Fatalf("graph.View hot-path queries allocated %v allocs/op, want 0", allocs)
	}

	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	for range 200 {
		run()
	}
	runtime.ReadMemStats(&after)
	if delta := after.Mallocs - before.Mallocs; delta != 0 {
		t.Fatalf("graph.View hot-path queries caused %d total mallocs across 200 runs, want 0", delta)
	}
}

func TestDistributedTraversalZeroAlloc(t *testing.T) {
	v := buildAnalyzerFixture(t, 55, 400, 4000).sealed
	d := splitTraversal(t, v, 4, false)
	var s DistributedScratch
	seeds := []NodeID{9, 300, 1}
	dst := make([]NodeID, 0, v.NodeCount())
	if n := testing.AllocsPerRun(100, func() {
		got, err := d.TraverseTypedInto(t.Context(), seeds, 5, DirBoth, EdgeFilter{}, &s, dst)
		if err != nil || len(got) < 10 {
			t.Fatal(err)
		}
	}); n != 0 {
		t.Fatalf("got %g allocs per traversal", n)
	}
}

func TestAnalysisNetworkZeroAlloc(t *testing.T) {
	v, d := mappedGraph(t, 257)
	tcpTraversal(t, d)
	w := fileWork(t, v.NodeCount())
	for _, op := range analysisCases {
		t.Run(op, func(t *testing.T) {
			run := analysisCase(t, d, op, w)
			if n := testing.AllocsPerRun(10, run); n != 0 {
				t.Fatalf("%s: %g allocations per TCP call", op, n)
			}
		})
	}
}

func TestBulkNetworkZeroAlloc(t *testing.T) { testBigPageAlloc(t, false) }
func TestScanNetworkZeroAlloc(t *testing.T) { testBigPageAlloc(t, true) }
func testBigPageAlloc(t *testing.T, scan bool) {
	v, d := splitHub(t)
	w := fileWork(t, v.NodeCount())
	w.Analysis.BulkPages = true
	w.Analysis.ScanPages = scan
	w.Analysis.ReservePages()
	for _, op := range []string{"Weighted", "GlobalRank10", "PageRank"} {
		t.Run(op, func(t *testing.T) {
			run := analysisCase(t, d, op, w)
			if op == "PageRank" {
				seed := []NodeID{0}
				dst := make([]PPRScore, 0, v.NodeCount())
				run = func() {
					if _, err := d.PPRInto(t.Context(), seed, PPRConfig{Epsilon: 1, MaxPushes: 4}, &w.Analysis, dst); err != nil {
						t.Fatal(err)
					}
				}
			}
			if a := testing.AllocsPerRun(5, run); a != 0 {
				t.Fatalf("%g allocations per call", a)
			}
		})
	}
	if len(w.Analysis.bulkNeighbors) <= expansionPage {
		t.Fatal("missing bulk PPR replay")
	}
}

func TestPagedNetworkAllocations(t *testing.T) {
	v := richView(t)
	d := fullRoutes(t, v, true)
	for _, op := range pageOps {
		t.Run(op, func(t *testing.T) {
			run := pagedOperation(t, d, op)
			if a := testing.AllocsPerRun(30, run); a != 0 {
				t.Fatalf("%g allocations per call", a)
			}
		})
	}
}

func TestFileShardAnalysisZeroAlloc(t *testing.T) {
	v, _ := mappedGraph(t, 257)
	d := diskRoutes(t, v)
	tcpTraversal(t, d)
	w := fileWork(t, v.NodeCount())
	for _, op := range analysisCases {
		t.Run(op, func(t *testing.T) {
			run := analysisCase(t, d, op, w)
			if a := testing.AllocsPerRun(10, run); a != 0 {
				t.Fatalf("%g allocations per call", a)
			}
		})
	}
}

func TestLocalPageRankZeroAlloc(t *testing.T) {
	v, _ := mappedGraph(t, 149)
	var s AnalysisScratch
	ctx := t.Context()
	assertGraphZeroAlloc(t, "local PageRank", 20, func() {
		if _, _, err := v.PageRank(ctx, PageRankConfig{MaxIterations: 5}, &s); err != nil {
			t.Fatal(err)
		}
	})
}
