package graph

import "testing"

func BenchmarkTypedTraversal(b *testing.B) {
	r := buildAnalyzerFixture(b, 731, 32768, 196608).sealed
	seeds := []NodeID{0, 1, 2, 3}
	for _, tc := range []struct {
		name string
		hops int
	}{{"near", 2}, {"wide", 8}} {
		b.Run(tc.name, func(b *testing.B) {
			var s TraverseScratch
			s.Prepare(r.NodeCount())
			dst := make([]NodeID, 0, r.NodeCount())
			b.ReportAllocs()
			for b.Loop() {
				dst = r.TraverseTypedInto(seeds, tc.hops, DirOut, EdgeFilter{}, &s, dst[:0])
			}
			b.ReportMetric(float64(len(dst)), "nodes/op")
		})
	}
}
