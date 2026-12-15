package graph

import "testing"

var analysisCases = []string{"BFS", "Shortest", "Weighted", "PageRank", "Weak", "Strong"}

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
func BenchmarkGraphAnalysis(b *testing.B) {
	for _, mode := range []string{"direct", "tcp", "tcpFile"} {
		b.Run(mode, func(b *testing.B) {
			v, d := mappedGraph(b, 2048)
			if mode != "direct" {
				tcpTraversal(b, d)
			}
			for _, op := range analysisCases {
				b.Run(op, func(b *testing.B) {
					w := &FileWorkspace{Nodes: make([]NodeID, 0, v.NodeCount()), Offsets: make([]uint32, 0, v.NodeCount()+1)}
					if mode == "tcpFile" {
						w = fileWork(b, v.NodeCount())
					}
					run := analysisCase(b, d, op, w)
					run()
					b.ReportAllocs()
					for b.Loop() {
						run()
					}
					b.ReportMetric(float64(w.Analysis.WorkingBytes()+8*cap(w.Traversal.visited)), "array-bytes")
				})
			}
		})
	}
}
