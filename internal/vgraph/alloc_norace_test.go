//go:build !race

package vgraph

import (
	"runtime"
	"testing"
)

func assertZeroAllocsAndMallocs(t *testing.T, name string, runs int, fn func()) {
	t.Helper()
	// Warm up once before measuring.
	fn()

	allocs := testing.AllocsPerRun(runs, fn)
	if allocs != 0 {
		t.Fatalf("%s allocated %v allocs/op, want 0", name, allocs)
	}

	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	for range runs {
		fn()
	}
	runtime.ReadMemStats(&after)
	if delta := after.Mallocs - before.Mallocs; delta != 0 {
		t.Fatalf("%s caused %d total heap mallocs across %d runs, want 0", name, delta, runs)
	}
}

func TestSealedAndDeltaHotPathsZeroAlloc(t *testing.T) {
	raw := buildCanonicalFixture(t)
	r, err := OpenBytes(raw)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()

	// Build a DeltaOverlay mutating node 3/4 while leaving node 0/1/5/6 on sealed fast path.
	db, err := NewDeltaBuilder(r, 8)
	if err != nil {
		t.Fatal(err)
	}
	out3Start, _, _ := r.OutEdgeRange(3)
	if err := db.TombstoneBaseEdge(3, out3Start); err != nil {
		t.Fatal(err)
	}
	if err := db.AddEdge(3, CSREdge{Target: 2, Span: InvalidSpanID, FromDay: -1000, Type: 2, Conf: 200}); err != nil {
		t.Fatal(err)
	}
	if err := db.AppendDocSpan(4, DocSpanRange{Start: 0, Count: 2, Source: DocSpanSourceBaseTable}); err != nil {
		t.Fatal(err)
	}
	delta, err := db.Build()
	if err != nil {
		t.Fatal(err)
	}
	defer delta.Close()

	m0, _ := r.NodeMeta(0)
	key0 := m0.KeyHash

	edgeBuf := make([]CSREdge, 0, 16)
	hyperBuf := make([]HyperTuple, 0, 16)
	nodeBuf := make([]uint32, 0, 16)
	spanBuf := make([]DocSpanRange, 0, 8)
	pprBuf := make([]PPRScore, 0, 16)
	coldBuf := make([]byte, 0, 64)

	var is IntersectScratch
	is.Prepare(r.NodeCount())
	var ts TraverseScratch
	ts.Prepare(r.NodeCount())
	var ps PPRScratch
	ps.Prepare(r.NodeCount())

	seeds := []uint32{3}
	ef := EdgeFilter{HasMaxFromDay: true, MaxFromDay: 0}
	hf := HyperFilter{HasMaxFromDay: true, MaxFromDay: 0}
	pprCfg := PPRConfig{TopK: 4, MaxPushes: 1024}

	// Sealed Reader hot paths.
	assertZeroAllocsAndMallocs(t, "Reader.LookupByHash", 200, func() {
		if id, ok := r.LookupByHash(key0); !ok || id != 0 {
			panic("lookup failed")
		}
	})
	assertZeroAllocsAndMallocs(t, "Reader.NodeMeta", 200, func() {
		if _, ok := r.NodeMeta(0); !ok {
			panic("meta failed")
		}
	})
	assertZeroAllocsAndMallocs(t, "Reader.OutEdgesInto", 200, func() {
		edgeBuf = r.OutEdgesInto(0, ef, edgeBuf[:0])
		if len(edgeBuf) == 0 {
			panic("out edges empty")
		}
	})
	assertZeroAllocsAndMallocs(t, "Reader.InEdgesInto", 200, func() {
		edgeBuf = r.InEdgesInto(1, ef, edgeBuf[:0])
		if len(edgeBuf) == 0 {
			panic("in edges empty")
		}
	})
	assertZeroAllocsAndMallocs(t, "Reader.HyperByContextInto", 200, func() {
		hyperBuf = r.HyperByContextInto(0, hf, hyperBuf[:0])
		if len(hyperBuf) == 0 {
			panic("hypers empty")
		}
	})
	assertZeroAllocsAndMallocs(t, "Reader.SubtreeUnionIntersectInto", 200, func() {
		nodeBuf = r.SubtreeUnionIntersectInto(3, 0, ef, &is, nodeBuf[:0])
		if len(nodeBuf) == 0 {
			panic("intersect empty")
		}
	})
	assertZeroAllocsAndMallocs(t, "Reader.PPRInto", 200, func() {
		pprBuf = r.PPRInto(seeds, pprCfg, &ps, pprBuf[:0])
		if len(pprBuf) == 0 {
			panic("ppr empty")
		}
	})
	assertZeroAllocsAndMallocs(t, "Reader.TraverseTypedInto", 200, func() {
		nodeBuf = r.TraverseTypedInto(seeds, 2, DirBoth, ef, &ts, nodeBuf[:0])
		if len(nodeBuf) == 0 {
			panic("traverse empty")
		}
	})
	assertZeroAllocsAndMallocs(t, "Reader.DocSpansInto", 200, func() {
		spanBuf = r.DocSpansInto(0, spanBuf[:0])
		if len(spanBuf) == 0 {
			panic("doc spans empty")
		}
	})
	assertZeroAllocsAndMallocs(t, "Reader.ColdRecordInto", 200, func() {
		var ok bool
		coldBuf, ok = r.ColdRecordInto(0, coldBuf[:0])
		if !ok || len(coldBuf) == 0 {
			panic("cold record empty")
		}
	})

	// DeltaOverlay fast-path (unmodified nodes 0, 5) AND mutated-node path (nodes 3, 4).
	assertZeroAllocsAndMallocs(t, "DeltaOverlay.LookupByHash", 200, func() {
		if id, ok := delta.LookupByHash(key0); !ok || id != 0 {
			panic("delta lookup failed")
		}
	})
	assertZeroAllocsAndMallocs(t, "DeltaOverlay.NodeMeta(fast)", 200, func() {
		if _, ok := delta.NodeMeta(0); !ok {
			panic("delta meta failed")
		}
	})
	assertZeroAllocsAndMallocs(t, "DeltaOverlay.OutEdgesInto(fast)", 200, func() {
		edgeBuf = delta.OutEdgesInto(0, ef, edgeBuf[:0])
		if len(edgeBuf) == 0 {
			panic("delta out fast empty")
		}
	})
	assertZeroAllocsAndMallocs(t, "DeltaOverlay.OutEdgesInto(delta)", 200, func() {
		edgeBuf = delta.OutEdgesInto(3, ef, edgeBuf[:0])
		if len(edgeBuf) == 0 {
			panic("delta out mutated empty")
		}
	})
	assertZeroAllocsAndMallocs(t, "DeltaOverlay.InEdgesInto(fast)", 200, func() {
		edgeBuf = delta.InEdgesInto(6, EdgeFilter{}, edgeBuf[:0])
		if len(edgeBuf) == 0 {
			panic("delta in fast empty")
		}
	})
	assertZeroAllocsAndMallocs(t, "DeltaOverlay.InEdgesInto(delta)", 200, func() {
		edgeBuf = delta.InEdgesInto(2, ef, edgeBuf[:0])
		if len(edgeBuf) == 0 {
			panic("delta in mutated empty")
		}
	})
	assertZeroAllocsAndMallocs(t, "DeltaOverlay.HyperByContextInto(fast)", 200, func() {
		hyperBuf = delta.HyperByContextInto(0, hf, hyperBuf[:0])
		if len(hyperBuf) == 0 {
			panic("delta hyper fast empty")
		}
	})
	assertZeroAllocsAndMallocs(t, "DeltaOverlay.SubtreeUnionIntersectInto", 200, func() {
		nodeBuf = delta.SubtreeUnionIntersectInto(3, 0, ef, &is, nodeBuf[:0])
		if len(nodeBuf) == 0 {
			panic("delta intersect empty")
		}
	})
	assertZeroAllocsAndMallocs(t, "DeltaOverlay.PPRInto", 200, func() {
		pprBuf = delta.PPRInto(seeds, pprCfg, &ps, pprBuf[:0])
		if len(pprBuf) == 0 {
			panic("delta ppr empty")
		}
	})
	assertZeroAllocsAndMallocs(t, "DeltaOverlay.TraverseTypedInto", 200, func() {
		nodeBuf = delta.TraverseTypedInto(seeds, 2, DirBoth, ef, &ts, nodeBuf[:0])
		if len(nodeBuf) == 0 {
			panic("delta traverse empty")
		}
	})
	assertZeroAllocsAndMallocs(t, "DeltaOverlay.DocSpansInto(delta)", 200, func() {
		spanBuf = delta.DocSpansInto(4, spanBuf[:0])
		if len(spanBuf) == 0 {
			panic("delta doc spans empty")
		}
	})
	assertZeroAllocsAndMallocs(t, "DeltaOverlay.ColdRecordInto", 200, func() {
		var ok bool
		coldBuf, ok = delta.ColdRecordInto(0, coldBuf[:0])
		if !ok || len(coldBuf) == 0 {
			panic("delta cold record empty")
		}
	})
}
