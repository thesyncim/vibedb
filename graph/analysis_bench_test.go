package graph

import "testing"

var analysisCases = []string{"BFS", "Shortest", "Weighted", "PageRank", "GlobalRank10", "Weak", "Strong"}

// All transports run identical searches, including the same high-degree hub.
// Timings exclude shard setup, mapping, connections and one warmup query.
func analysisCase(t testing.TB, d *DistributedTraversal, op string, w *FileWorkspace) func() {
	ctx := t.Context()
	s := &w.Analysis
	seeds := []NodeID{0, 7, 9}
	scores := make([]PPRScore, 0, 10)
	return func() {
		var err error
		switch op {
		case "BFS":
			_, err = d.TraverseTypedInto(ctx, seeds, 4, DirOut, EdgeFilter{}, &w.Traversal, w.Nodes)
		case "Shortest", "Weighted":
			var weight func(Edge) uint64
			if op == "Weighted" {
				weight = graphWeight
			}
			_, _, _, err = d.ShortestPathInto(ctx, 0, d.count-1, DirOut, EdgeFilter{}, weight, s, w.Nodes)
		case "PageRank":
			_, err = d.PPRInto(ctx, seeds, PPRConfig{TopK: 10}, s, scores)
		case "GlobalRank10":
			_, _, err = d.PageRank(ctx, PageRankConfig{MaxIterations: 10}, s)
		case "Weak":
			_, _, err = d.WeaklyConnectedComponentsInto(ctx, EdgeFilter{}, s, w.Nodes, w.Offsets)
		case "Strong":
			_, _, err = d.StronglyConnectedComponentsInto(ctx, EdgeFilter{}, s, w.Nodes, w.Offsets)
		}
		if err != nil {
			t.Fatal(err)
		}
	}
}
func BenchmarkGraphAnalysis(b *testing.B) { benchmarkGraphSize(b, 2048) }

// Cross the page-cache capacity and lazy bitmap boundary on four shards.
func BenchmarkLargeGraphAnalysis(b *testing.B) { benchmarkGraphSize(b, 65540) }

func benchmarkGraphSize(b *testing.B, nodes int) {
	for _, mode := range []string{"direct", "tcp", "tcpFile", "tcpDiskShard", "tcpDiskBulk", "tcpDiskScan"} {
		b.Run(mode, func(b *testing.B) {
			v, d := mappedGraph(b, nodes)
			if mode == "tcpDiskShard" || mode == "tcpDiskBulk" || mode == "tcpDiskScan" {
				d = diskRoutes(b, v)
			}
			if mode != "direct" {
				tcpTraversal(b, d)
			}
			var requests uint64
			for i, route := range d.routes {
				d.routes[i].Client = expandFunc(func(q *Expansion, p *ExpansionPage) error {
					requests++
					return route.Client.Expand(q, p)
				})
			}
			for _, op := range analysisCases {
				b.Run(op, func(b *testing.B) {
					w := &FileWorkspace{Nodes: make([]NodeID, 0, v.NodeCount()), Offsets: make([]uint32, 0, v.NodeCount()+1)}
					if mode == "tcpFile" || mode == "tcpDiskShard" || mode == "tcpDiskBulk" || mode == "tcpDiskScan" {
						w = fileWork(b, v.NodeCount())
					}
					w.Analysis.BulkPages = mode == "tcpDiskBulk"
					w.Analysis.ScanPages = mode == "tcpDiskScan"
					run := analysisCase(b, d, op, w)
					run()
					requests = 0
					b.ReportAllocs()
					for b.Loop() {
						run()
					}
					b.ReportMetric(float64(requests)/float64(b.N), "requests/op")
					b.ReportMetric(float64(w.Analysis.WorkingBytes()+8*cap(w.Traversal.visited)), "array-bytes")
				})
			}
		})
	}
}

func BenchmarkWeightedSparseChain(b *testing.B) {
	const n = 2048
	d := sparseChain(b, n)
	tcpTraversal(b, d)
	w := &FileWorkspace{Nodes: make([]NodeID, 0, n)}
	run := analysisCase(b, d, "Weighted", w)
	run()
	b.ReportAllocs()
	for b.Loop() {
		run()
	}
	b.ReportMetric(float64(w.Analysis.WorkingBytes()), "array-bytes")
}
