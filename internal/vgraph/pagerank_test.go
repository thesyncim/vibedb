package vgraph

import (
	"context"
	"math"
	"testing"
)

func TestAccumulatePageRankSealedMatchesDeltaAndZeroAlloc(t *testing.T) {
	b := NewBuilder(1)
	for i := range uint32(6) {
		if _, err := b.AddNode(NodeMeta{}); err != nil {
			t.Fatalf("AddNode(%d): %v", i, err)
		}
	}
	edges := []struct {
		src uint32
		e   CSREdge
	}{
		{0, CSREdge{Target: 1, Type: 1, Conf: 200, Span: InvalidSpanID}},
		{0, CSREdge{Target: 2, Type: 2, Conf: 200, Span: InvalidSpanID}},
		{1, CSREdge{Target: 0, Type: 1, Conf: 150, Span: InvalidSpanID}},
		{1, CSREdge{Target: 3, Type: 1, Conf: 50, Span: InvalidSpanID}},
		{2, CSREdge{Target: 3, Type: 2, Conf: 250, Span: InvalidSpanID}},
		// Nodes 3, 4, and 5 are dangling.
	}
	for _, item := range edges {
		if err := b.AddEdge(item.src, item.e); err != nil {
			t.Fatalf("AddEdge(%d -> %d): %v", item.src, item.e.Target, err)
		}
	}
	data, err := b.SealBytes()
	if err != nil {
		t.Fatalf("SealBytes: %v", err)
	}
	r, err := OpenBytes(data)
	if err != nil {
		t.Fatalf("OpenBytes: %v", err)
	}
	defer r.Close()

	// Empty overlay forces the cursor fallback path for exact parity comparison.
	db, err := NewDeltaBuilder(r, 2)
	if err != nil {
		t.Fatalf("NewDeltaBuilder: %v", err)
	}
	overlay, err := db.Build()
	if err != nil {
		t.Fatalf("DeltaBuilder.Build: %v", err)
	}
	defer overlay.Close()

	rank := []float64{0.3, 0.0, 0.25, 0.2, 0.15, 0.1}
	nextSealed := make([]float64, len(rank))
	nextDelta := make([]float64, len(rank))

	filters := []struct {
		name string
		f    EdgeFilter
	}{
		{name: "all", f: EdgeFilter{}},
		{name: "type1", f: EdgeFilter{HasType: true, Type: 1}},
		{name: "type2_conf200", f: EdgeFilter{HasType: true, Type: 2, MinConfidence: 200}},
		{name: "type9_empty", f: EdgeFilter{HasType: true, Type: 9}},
	}

	ctx := context.Background()
	for _, tc := range filters {
		clear(nextSealed)
		clear(nextDelta)
		ds, err := AccumulatePageRank(ctx, r, nil, tc.f, rank, nextSealed)
		if err != nil {
			t.Fatalf("%s sealed: %v", tc.name, err)
		}
		dd, err := AccumulatePageRank(ctx, r, overlay, tc.f, rank, nextDelta)
		if err != nil {
			t.Fatalf("%s delta: %v", tc.name, err)
		}
		if math.Float64bits(ds) != math.Float64bits(dd) {
			t.Fatalf("%s dangling mismatch: sealed=%v delta=%v", tc.name, ds, dd)
		}
		for i := range nextSealed {
			if math.Float64bits(nextSealed[i]) != math.Float64bits(nextDelta[i]) {
				t.Fatalf("%s next[%d] mismatch: sealed=%v delta=%v", tc.name, i, nextSealed[i], nextDelta[i])
			}
		}
	}

	allocs := testing.AllocsPerRun(50, func() {
		clear(nextSealed)
		if _, err := AccumulatePageRank(ctx, r, nil, EdgeFilter{}, rank, nextSealed); err != nil {
			t.Fatalf("AccumulatePageRank: %v", err)
		}
	})
	if allocs != 0 {
		t.Fatalf("AccumulatePageRank sealed unfiltered allocs = %v, want 0", allocs)
	}
	allocs = testing.AllocsPerRun(50, func() {
		clear(nextSealed)
		if _, err := AccumulatePageRank(ctx, r, nil, EdgeFilter{HasType: true, Type: 1}, rank, nextSealed); err != nil {
			t.Fatalf("AccumulatePageRank filtered: %v", err)
		}
	})
	if allocs != 0 {
		t.Fatalf("AccumulatePageRank sealed filtered allocs = %v, want 0", allocs)
	}
}
