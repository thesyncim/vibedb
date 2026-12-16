package graph

import "testing"

var pageOps = []string{"Contains", "Intersect", "SparseRank", "WeightedSparseRank", "TypedWalk", "Signed", "OutEdges", "InEdges", "Node", "Hash", "Count", "Span", "Hyper", "Cold", "PayloadWidth", "OutPayload", "InPayload"}

func pagedOperation(t testing.TB, d *DistributedTraversal, op string) func() {
	ctx := t.Context()
	var push PushPPRScratch
	weights := &[256]uint32{2: 3}
	var walk WalkScratch
	var signed SignedScratch
	var intersect IntersectScratch
	var read ReadScratch
	nodes := []NodeID{0, 1, 2, 3, 4, 5}
	seeds := nodes[:1]
	scores := make([]PPRScore, 0, 6)
	hits := make([]WalkHit, 0, 64)
	dfa := analyzerWalkDFA()
	edges := make([]Edge, 0, 513)
	hyper := make([]HyperTuple, 0, 513)
	cold := make([]byte, 0, 12000)
	ids := make([]NodeID, 0, 6)
	visit := func(Edge, []byte) bool { return true }
	return func() {
		var err error
		switch op {
		case "Contains":
			_, err = d.SubtreeContains(ctx, 0, 5, &read)
		case "Intersect":
			_, err = d.SubtreeUnionIntersectInto(ctx, 0, 5, EdgeFilter{}, &intersect, ids)
		case "SparseRank":
			_, err = d.PushPPRInto(ctx, seeds, PushPPRConfig{}, &push, scores)
		case "WeightedSparseRank":
			_, err = d.PushPPRInto(ctx, seeds, PushPPRConfig{TypeWeights: weights}, &push, scores)
		case "TypedWalk":
			_, _, err = d.TypedWalkInto(ctx, dfa, seeds, UnknownDay, &walk, hits)
		case "Signed":
			_, err = d.SignedComponentsInto(ctx, nodes, 2, 4, UnknownDay, &signed)
		case "OutEdges":
			_, err = d.OutEdgesInto(ctx, 0, EdgeFilter{}, &read, edges)
		case "InEdges":
			_, err = d.InEdgesInto(ctx, 5, EdgeFilter{}, &read, edges)
		case "Node":
			_, _, err = d.NodeMeta(ctx, 5, &read)
		case "Hash":
			_, _, err = d.LookupByHash(ctx, 0x1234567800000005, &read)
		case "Count":
			_, err = d.EdgeCount(ctx, &read)
		case "Span":
			_, _, err = d.Span(ctx, 0, &read)
		case "Hyper":
			_, err = d.HyperByContextInto(ctx, 2, HyperFilter{}, &read, hyper)
		case "Cold":
			_, _, err = d.ColdRecordInto(ctx, 4, &read, cold)
		case "PayloadWidth":
			_, err = d.PayloadWidth(ctx, 2, &read)
		case "OutPayload":
			err = d.ForEachOutWithPayload(ctx, 0, AllEdgeTypesMask(), UnknownDay, &read, visit)
		case "InPayload":
			err = d.ForEachInWithPayload(ctx, 5, AllEdgeTypesMask(), UnknownDay, &read, visit)
		default:
			t.Fatal(op)
		}
		if err != nil {
			t.Fatal(err)
		}
	}
}

func BenchmarkPagedGraph(b *testing.B) {
	v := richView(b)
	for _, mode := range []string{"direct", "tcp"} {
		d := fullRoutes(b, v, mode == "tcp")
		for _, op := range pageOps {
			b.Run(mode+"/"+op, func(b *testing.B) {
				run := pagedOperation(b, d, op)
				run()
				b.ReportAllocs()
				for b.Loop() {
					run()
				}
			})
		}
	}
}
