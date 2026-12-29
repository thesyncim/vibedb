//go:build !noext

package query

import (
	"fmt"
	"math"
	"math/rand"
	"slices"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/alloctest"
	"github.com/thesyncim/vibedb/internal/storeio"
	vgraph "github.com/thesyncim/vibegraph"
	"github.com/thesyncim/vibetin/pgfts"
	"github.com/thesyncim/vibevec/hnsw"
	"github.com/thesyncim/vibevec/hybrid"
)

type mmFixture struct {
	n      int
	dim    int
	vecs   []float32
	query  []float32
	rbq    *hnsw.RaBitQExStore
	ivf    *hnsw.IVFRaBitQEx
	bm25   *pgfts.BP128Index
	tsq    pgfts.TSQuery
	graph  *vgraph.Reader
	adj    map[uint32][]uint32
	bsi    storeio.BSIView
	bsiRaw []byte
	masks  map[string]storeio.RoaringView
	mRaw   map[string][]byte
	exec   MultiModalExecutor
}

func buildMMFixture(tb testing.TB, n, dim int) *mmFixture {
	tb.Helper()
	rng := rand.New(rand.NewSource(42))

	vecs := make([]float32, n*dim)
	docIDs := make([]uint64, n)
	for i := range n {
		docIDs[i] = uint64(i)
		var normSq float64
		for d := range dim {
			v := float32(rng.NormFloat64())
			vecs[i*dim+d] = v
			normSq += float64(v * v)
		}
		inv := float32(1.0 / math.Sqrt(normSq))
		for d := range dim {
			vecs[i*dim+d] *= inv
		}
	}
	qVec := make([]float32, dim)
	var qNorm float64
	for d := range dim {
		v := float32(rng.NormFloat64())
		qVec[d] = v
		qNorm += float64(v * v)
	}
	invQ := float32(1.0 / math.Sqrt(qNorm))
	for d := range dim {
		qVec[d] *= invQ
	}

	rbq, err := hnsw.NewRaBitQExStore(dim, 4, hnsw.MetricL2, 12345, nil)
	if err != nil {
		tb.Fatal(err)
	}
	rbq.Reserve(n)
	var addSc hnsw.RaBitQExScratch
	for i := range n {
		if _, err := rbq.Add(vecs[i*dim:(i+1)*dim], &addSc); err != nil {
			tb.Fatal(err)
		}
	}

	kLists := 16
	ivf, err := hnsw.BuildIVFRaBitQEx(vecs, docIDs, dim, 4, kLists, 6, hnsw.MetricL2, 12345)
	if err != nil {
		tb.Fatal(err)
	}

	// Build BP128 BM25 index.
	fb := pgfts.NewBP128Builder(pgfts.ConfigSimple)
	for i := range n {
		switch {
		case i%20 == 0:
			fb.AddDocBytes([]byte("quantum vector database planner"))
		case i%5 == 0:
			fb.AddDocBytes([]byte("vector index roaring bsi"))
		case i%3 == 0:
			fb.AddDocBytes([]byte("database graph traversal"))
		default:
			fb.AddDocBytes([]byte("storage engine stripe cache"))
		}
	}
	bm25 := fb.Build()
	var tsq pgfts.TSQuery
	if err := pgfts.ParseTSQueryInto(&tsq, "vector & database"); err != nil {
		tb.Fatal(err)
	}

	// Build compact vgraph CSR with small local neighborhoods (avg deg ~3).
	gb := vgraph.NewBuilder(1)
	adj := make(map[uint32][]uint32, n)
	for i := range n {
		_, err := gb.AddNode(vgraph.NodeMeta{
			KeyHash: uint64(i) + 1,
			ID:      uint32(i),
			Kind:    1,
			Tree:    vgraph.TreeLink{Parent: vgraph.InvalidNodeID, SubtreeEnd: uint32(i)},
		})
		if err != nil {
			tb.Fatal(err)
		}
	}
	for i := range n {
		for step := 1; step <= 2; step++ {
			dst := uint32((i + step*7) % n)
			if err := gb.AddEdge(uint32(i), vgraph.CSREdge{Target: dst, Span: vgraph.InvalidSpanID, Type: 1, Conf: 200}); err != nil {
				tb.Fatal(err)
			}
			adj[uint32(i)] = append(adj[uint32(i)], dst)
			adj[dst] = append(adj[dst], uint32(i))
		}
	}
	graphBytes, err := gb.SealBytes()
	if err != nil {
		tb.Fatal(err)
	}
	graph, err := vgraph.OpenBytes(graphBytes)
	if err != nil {
		tb.Fatal(err)
	}

	// Build BSI1 column with bucket values 0..999 so exact ranges yield 0.1%, 5%, 50%, 95%.
	vals := make([]int64, n)
	valid := make([]bool, n)
	for i := range n {
		vals[i] = int64((i * 1000) / n)
		valid[i] = true
	}
	var bsiSc storeio.BSIScratch
	bsiRaw, err := storeio.BuildBSIInto(nil, vals, valid, &bsiSc)
	if err != nil {
		tb.Fatal(err)
	}
	var bsiView storeio.BSIView
	if err := storeio.OpenBSIInto(bsiRaw, &bsiView); err != nil {
		tb.Fatal(err)
	}

	regimes := []struct {
		name string
		hi   int64
	}{
		{"0.1%", 0},
		{"1%", 9},
		{"5%", 49},
		{"50%", 499},
		{"95%", 949},
	}
	masks := make(map[string]storeio.RoaringView, len(regimes))
	mRaw := make(map[string][]byte, len(regimes))
	for _, r := range regimes {
		raw, err := bsiView.BetweenInto(nil, 0, r.hi, true, true, nil, &bsiSc)
		if err != nil {
			tb.Fatal(err)
		}
		var mv storeio.RoaringView
		if err := storeio.OpenVRP1Into(raw, &mv); err != nil {
			tb.Fatal(err)
		}
		mRaw[r.name] = raw
		masks[r.name] = mv
	}

	exec := MultiModalExecutor{
		RaBitQ: rbq,
		IVF:    ivf,
		BM25:   bm25,
		Graph:  graph,
		Fusion: &hybrid.FilteredFusionEngine{
			RaBitQ: rbq,
			BM25:   bm25,
		},
		Params: DefaultMultiModalCostParams(),
	}

	return &mmFixture{
		n: n, dim: dim, vecs: vecs, query: qVec,
		rbq: rbq, ivf: ivf, bm25: bm25, tsq: tsq,
		graph: graph, adj: adj,
		bsi: bsiView, bsiRaw: bsiRaw,
		masks: masks, mRaw: mRaw,
		exec: exec,
	}
}

func (f *mmFixture) close() {
	if f.graph != nil {
		_ = f.graph.Close()
	}
}

func TestMultiModalSelectivityMeasurement(t *testing.T) {
	f := buildMMFixture(t, 4096, 32)
	defer f.close()

	var bsiSc storeio.BSIScratch
	var buf []byte
	cases := []struct {
		name  string
		hi    int64
		wantS float64
	}{
		{"0.1%", 0, 0.001},
		{"1%", 9, 0.01},
		{"5%", 49, 0.05},
		{"50%", 499, 0.50},
		{"95%", 949, 0.95},
	}
	for _, tc := range cases {
		cnt, sel, out, err := MeasureBSIRangeSelectivity(&f.bsi, 0, tc.hi, true, true, nil, buf, &bsiSc)
		if err != nil {
			t.Fatal(err)
		}
		buf = out
		mv := f.masks[tc.name]
		start := time.Now()
		const iters = 1000
		var rCnt uint64
		var rSel float64
		for range iters {
			rCnt, rSel = MeasureRoaringSelectivity(&mv, uint64(f.n))
		}
		perCall := time.Since(start) / iters
		if rCnt != cnt || rSel != sel {
			t.Fatalf("%s mismatch: roaring=(%d,%.6f) bsi=(%d,%.6f)", tc.name, rCnt, rSel, cnt, sel)
		}
		if math.Abs(sel-tc.wantS) > 0.002 {
			t.Fatalf("%s selectivity %.4f too far from %.4f", tc.name, sel, tc.wantS)
		}
		t.Logf("regime=%s exact_count=%d sel=%.4f roaring_measure=%v", tc.name, cnt, sel, perCall)
	}

	df, fsel := MeasureBP128TermSelectivity(f.bm25, []byte("vector"))
	if df == 0 || fsel <= 0 {
		t.Fatalf("expected non-zero BP128 TermDF for 'vector', got df=%d sel=%.4f", df, fsel)
	}
}

func TestMultiModalPlannerRegimeSelection(t *testing.T) {
	params := DefaultMultiModalCostParams()
	const N = 100_000

	cases := []struct {
		name string
		spec MultiModalQuerySpec
		want MultiModalStrategy
	}{
		{
			name: "0.1%_vector_bsi",
			spec: MultiModalQuerySpec{
				CorpusRows: N, TopK: 10,
				HasRelFilter: true, RelExactCount: 100,
				HasVector: true, VectorDim: 64,
				HasIVF: true, IVFLists: 64, IVFNProbe: 8,
			},
			want: MMPlanBSIPreFilterRaBitQ,
		},
		{
			name: "1%_vector_bsi",
			spec: MultiModalQuerySpec{
				CorpusRows: N, TopK: 10,
				HasRelFilter: true, RelExactCount: 1_000,
				HasVector: true, VectorDim: 64,
				HasIVF: true, IVFLists: 64, IVFNProbe: 8,
			},
			want: MMPlanBSIPreFilterRaBitQ,
		},
		{
			name: "5%_vector_bsi",
			spec: MultiModalQuerySpec{
				CorpusRows: N, TopK: 10,
				HasRelFilter: true, RelExactCount: 5_000,
				HasVector: true, VectorDim: 64,
				HasIVF: true, IVFLists: 64, IVFNProbe: 8,
			},
			want: MMPlanBSIPreFilterRaBitQ,
		},
		{
			name: "50%_vector_ivf_bsi",
			spec: MultiModalQuerySpec{
				CorpusRows: N, TopK: 10,
				HasRelFilter: true, RelExactCount: 50_000,
				HasVector: true, VectorDim: 64,
				HasIVF: true, IVFLists: 64, IVFNProbe: 8,
			},
			want: MMPlanIVFRaBitQPostFilter,
		},
		{
			name: "95%_vector_ivf_bsi",
			spec: MultiModalQuerySpec{
				CorpusRows: N, TopK: 10,
				HasRelFilter: true, RelExactCount: 95_000,
				HasVector: true, VectorDim: 64,
				HasIVF: true, IVFLists: 64, IVFNProbe: 8,
			},
			want: MMPlanIVFRaBitQPostFilter,
		},
		{
			name: "hybrid_bp128_rabitq_fusion",
			spec: MultiModalQuerySpec{
				CorpusRows: N, TopK: 10,
				HasRelFilter: true, RelExactCount: 5_000,
				HasVector: true, VectorDim: 64,
				HasIVF: true, IVFLists: 64, IVFNProbe: 8,
				HasFTS: true, FTSTermCount: 2, FTSMinDF: 2_000, FTSUnionDF: 6_000,
			},
			want: MMPlanHybridBP128RaBitQFusion,
		},
		{
			name: "graph_first_small_frontier",
			spec: MultiModalQuerySpec{
				CorpusRows: N, TopK: 10,
				HasRelFilter: true, RelExactCount: 5_000,
				HasVector: true, VectorDim: 64,
				HasIVF: true, IVFLists: 64, IVFNProbe: 8,
				HasGraph: true, GraphSeedCount: 2, GraphMaxHops: 2, GraphAvgDegree: 3, GraphNodeCount: N,
			},
			want: MMPlanGraphFirstExpand,
		},
		{
			name: "graph_huge_frontier_loses_to_ivf",
			spec: MultiModalQuerySpec{
				CorpusRows: N, TopK: 10,
				HasRelFilter: true, RelExactCount: 95_000,
				HasVector: true, VectorDim: 64,
				HasIVF: true, IVFLists: 64, IVFNProbe: 8,
				HasGraph: true, GraphSeedCount: 5_000, GraphMaxHops: 3, GraphAvgDegree: 10, GraphNodeCount: N,
			},
			want: MMPlanIVFRaBitQPostFilter,
		},
	}

	for _, tc := range cases {
		got := PlanMultiModal(tc.spec, params)
		t.Logf("%-32s -> %-28s (bsiPre=%.0f ivfPost=%.0f hybrid=%.0f graph=%.0f)",
			tc.name, got.Strategy, got.CostBSIPre, got.CostIVFPost, got.CostHybridFuse, got.CostGraphFirst)
		if got.Strategy != tc.want {
			t.Fatalf("%s: got %s, want %s (costs: bsi=%.1f ivf=%.1f hybrid=%.1f graph=%.1f)",
				tc.name, got.Strategy, tc.want, got.CostBSIPre, got.CostIVFPost, got.CostHybridFuse, got.CostGraphFirst)
		}
		allocs := alloctest.PerRun(100, func() {
			_ = PlanMultiModal(tc.spec, params)
		})
		if allocs != 0 {
			t.Fatalf("%s: PlanMultiModal allocated %.2f times/run, want 0.00", tc.name, allocs)
		}
	}
}

func TestMultiModalEndToEndParityAcrossRegimes(t *testing.T) {
	f := buildMMFixture(t, 4096, 32)
	defer f.close()

	const topK = 10
	sc := NewMultiModalScratch()
	var rbqQ hnsw.RaBitQExQuery
	if err := f.rbq.PrepareQueryInto(&rbqQ, f.query); err != nil {
		t.Fatal(err)
	}
	refDists := f.rbq.BatchDistancesInto(nil, &rbqQ)

	// 1. Parity of BSIPreFilter->RaBitQEx (TopKSubsetInto + TopKBitsetInto) and IVFRaBitQExPostFilter across 0.1%, 1%, 5%, 50%, 95%.
	for _, regime := range []string{"0.1%", "1%", "5%", "50%", "95%"} {
		mv := f.masks[regime]
		q := &MultiModalQuery{
			Dense:     f.query,
			IVFNProbe: f.ivf.Lists(), // full probe for exact IVF parity verification
			TopK:      topK,
			Filter:    hybrid.DocFilter{Roaring: &mv},
		}

		// Brute-force filtered RaBitQEx reference.
		var ref []hybrid.Hit
		for id, d := range refDists {
			if mv.Contains(uint32(id)) {
				ref = mmInsertTopK(ref, topK, hybrid.Hit{DocID: uint64(id), Score: -d})
			}
		}

		// 1a) Roaring -> TopKSubsetInto sparse block-skipping FastScan.
		t0 := time.Now()
		gotPre, err := f.exec.ExecuteForcedInto(MMPlanBSIPreFilterRaBitQ, q, sc)
		dPre := time.Since(t0)
		if err != nil {
			t.Fatal(err)
		}
		if !slices.Equal(gotPre, ref) {
			t.Fatalf("regime %s BSIPreFilter (TopKSubsetInto) parity mismatch:\n  got=%v\n  ref=%v", regime, gotPre, ref)
		}

		// 1b) DocBitset -> TopKBitsetInto sparse word+block skipping FastScan.
		bs := make([]uint64, (f.n+63)>>6)
		for _, id := range mv.AppendIDsInto(nil) {
			bs[id>>6] |= uint64(1) << uint(id&63)
		}
		qBit := &MultiModalQuery{
			Dense:  f.query,
			TopK:   topK,
			Filter: hybrid.DocFilter{DocBitset: bs},
		}
		gotBit, err := f.exec.ExecuteForcedInto(MMPlanBSIPreFilterRaBitQ, qBit, sc)
		if err != nil {
			t.Fatal(err)
		}
		if !slices.Equal(gotBit, ref) {
			t.Fatalf("regime %s BSIPreFilter (TopKBitsetInto) parity mismatch:\n  got=%v\n  ref=%v", regime, gotBit, ref)
		}

		// Exact IVFRaBitQEx reference.
		var ivfSc hnsw.IVFRaBitQExScratch
		ivfRefRaw, err := f.ivf.SearchInto(f.query, f.ivf.Lists(), topK, func(docID uint64) bool {
			return mv.Contains(uint32(docID))
		}, &ivfSc, nil)
		if err != nil {
			t.Fatal(err)
		}
		ivfRef := make([]hybrid.Hit, len(ivfRefRaw))
		for i, r := range ivfRefRaw {
			ivfRef[i] = hybrid.Hit{DocID: r.ID, Score: -r.Distance}
		}

		t1 := time.Now()
		gotIVF, err := f.exec.ExecuteForcedInto(MMPlanIVFRaBitQPostFilter, q, sc)
		dIVF := time.Since(t1)
		if err != nil {
			t.Fatal(err)
		}
		if !slices.Equal(gotIVF, ivfRef) {
			t.Fatalf("regime %s IVFRaBitQEx parity mismatch:\n  got=%v\n  ref=%v", regime, gotIVF, ivfRef)
		}

		t.Logf("regime=%-4s matches=%-4d topK=%d bsiPre=%v ivfFull=%v",
			regime, mv.Count(), len(gotPre), dPre, dIVF)
	}

	// 2. Parity of Hybrid BP128 + RaBitQ-ex Fusion against direct FilteredFusionEngine (#1481).
	mv5 := f.masks["5%"]
	qHybrid := &MultiModalQuery{
		Dense:     f.query,
		BM25Query: &f.tsq,
		TopK:      topK,
		Filter:    hybrid.DocFilter{Roaring: &mv5},
		Fusion:    hybrid.FusionRRF,
	}
	gotFuse, planFuse, err := f.exec.ExecuteInto(qHybrid, sc)
	if err != nil {
		t.Fatal(err)
	}
	if planFuse.Strategy != MMPlanHybridBP128RaBitQFusion {
		t.Fatalf("expected HybridBP128+RaBitQExFusion plan, got %s", planFuse.Strategy)
	}
	fSc := hybrid.NewFilteredFusionScratch()
	refFuse, err := f.exec.Fusion.SearchInto(&hybrid.FilteredFusionQuery{
		Dense:     f.query,
		BM25Query: &f.tsq,
		TopK:      topK,
		Filter:    hybrid.DocFilter{Roaring: &mv5},
		Fusion:    hybrid.FusionRRF,
	}, fSc)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(gotFuse, refFuse) {
		t.Fatalf("hybrid fusion parity mismatch:\n  got=%v\n  ref=%v", gotFuse, refFuse)
	}

	// 3. Parity of Graph-first CSR expansion -> filter -> RaBitQ-ex scoring.
	mv50 := f.masks["50%"]
	seeds := []uint32{5, 19}
	qGraph := &MultiModalQuery{
		Dense:        f.query,
		TopK:         topK,
		Filter:       hybrid.DocFilter{Roaring: &mv50},
		GraphSeeds:   seeds,
		GraphMaxHops: 2,
		GraphDir:     vgraph.DirBoth,
	}
	gotGraph, planGraph, err := f.exec.ExecuteInto(qGraph, sc)
	if err != nil {
		t.Fatal(err)
	}
	if planGraph.Strategy != MMPlanGraphFirstExpand {
		t.Fatalf("expected GraphFirstExpand plan, got %s", planGraph.Strategy)
	}

	// Reference 2-hop BFS on adjacency map.
	visited := map[uint32]bool{}
	frontier := append([]uint32(nil), seeds...)
	for _, s := range seeds {
		visited[s] = true
	}
	for range 2 {
		var next []uint32
		for _, u := range frontier {
			for _, v := range f.adj[u] {
				if !visited[v] {
					visited[v] = true
					next = append(next, v)
				}
			}
		}
		frontier = next
	}
	var refGraph []hybrid.Hit
	for nid := range visited {
		if mv50.Contains(nid) {
			refGraph = mmInsertTopK(refGraph, topK, hybrid.Hit{DocID: uint64(nid), Score: -refDists[nid]})
		}
	}
	if !slices.Equal(gotGraph, refGraph) {
		t.Fatalf("graph-first parity mismatch:\n  got=%v\n  ref=%v", gotGraph, refGraph)
	}
}

func TestMultiModalWarmZeroAllocs(t *testing.T) {
	f := buildMMFixture(t, 2048, 32)
	defer f.close()

	sc := NewMultiModalScratch()
	mv5 := f.masks["5%"]
	mv95 := f.masks["95%"]

	qPre := &MultiModalQuery{
		Dense:  f.query,
		TopK:   10,
		Filter: hybrid.DocFilter{Roaring: &mv5},
	}
	qIVF := &MultiModalQuery{
		Dense:     f.query,
		IVFNProbe: 4,
		TopK:      10,
		Filter:    hybrid.DocFilter{Roaring: &mv95},
	}
	qFuse := &MultiModalQuery{
		Dense:     f.query,
		BM25Query: &f.tsq,
		TopK:      10,
		Filter:    hybrid.DocFilter{Roaring: &mv5},
		Fusion:    hybrid.FusionRRF,
	}
	qGraph := &MultiModalQuery{
		Dense:        f.query,
		TopK:         10,
		Filter:       hybrid.DocFilter{Roaring: &mv95},
		GraphSeeds:   []uint32{1, 13},
		GraphMaxHops: 2,
		GraphDir:     vgraph.DirBoth,
	}

	bs5 := make([]uint64, (f.n+63)>>6)
	for _, id := range mv5.AppendIDsInto(nil) {
		bs5[id>>6] |= uint64(1) << uint(id&63)
	}
	qPreBit := &MultiModalQuery{
		Dense:  f.query,
		TopK:   10,
		Filter: hybrid.DocFilter{DocBitset: bs5},
	}
	checks := []struct {
		name string
		fn   func()
	}{
		{"MeasureRoaringSelectivity", func() { _, _ = MeasureRoaringSelectivity(&mv5, uint64(f.n)) }},
		{"BSIPreFilter->TopKSubsetInto", func() {
			if _, err := f.exec.ExecuteForcedInto(MMPlanBSIPreFilterRaBitQ, qPre, sc); err != nil {
				panic(err)
			}
		}},
		{"BSIPreFilter->TopKBitsetInto", func() {
			if _, err := f.exec.ExecuteForcedInto(MMPlanBSIPreFilterRaBitQ, qPreBit, sc); err != nil {
				panic(err)
			}
		}},
		{"IVFRaBitQExPostFilter", func() {
			if _, err := f.exec.ExecuteForcedInto(MMPlanIVFRaBitQPostFilter, qIVF, sc); err != nil {
				panic(err)
			}
		}},
		{"HybridBP128+RaBitQExFusion", func() {
			if _, err := f.exec.ExecuteForcedInto(MMPlanHybridBP128RaBitQFusion, qFuse, sc); err != nil {
				panic(err)
			}
		}},
		{"GraphFirstExpand", func() {
			if _, err := f.exec.ExecuteForcedInto(MMPlanGraphFirstExpand, qGraph, sc); err != nil {
				panic(err)
			}
		}},
	}
	for _, tc := range checks {
		tc.fn() // warm
		allocs := alloctest.PerRun(50, tc.fn)
		if allocs != 0 {
			t.Fatalf("%s allocated %.2f times/run warm, want 0.00", tc.name, allocs)
		}
	}
}

func BenchmarkMultiModalPlanOnly(b *testing.B) {
	params := DefaultMultiModalCostParams()
	spec := MultiModalQuerySpec{
		CorpusRows: 100_000, TopK: 10,
		HasRelFilter: true, RelExactCount: 5_000,
		HasVector: true, VectorDim: 64,
		HasIVF: true, IVFLists: 64, IVFNProbe: 8,
		HasFTS: true, FTSTermCount: 2, FTSMinDF: 2_000, FTSUnionDF: 6_000,
		HasGraph: true, GraphSeedCount: 4, GraphMaxHops: 2, GraphAvgDegree: 3, GraphNodeCount: 100_000,
	}
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		_ = PlanMultiModal(spec, params)
	}
}

func BenchmarkMultiModalSelectivityRegimes(b *testing.B) {
	f := buildMMFixture(b, 8192, 32)
	defer f.close()

	sc := NewMultiModalScratch()
	for _, regime := range []string{"0.1%", "1%", "5%", "50%", "95%"} {
		mv := f.masks[regime]
		q := &MultiModalQuery{
			Dense:     f.query,
			IVFNProbe: 4,
			TopK:      10,
			Filter:    hybrid.DocFilter{Roaring: &mv},
		}
		b.Run(fmt.Sprintf("BSIPreFilter/%s", regime), func(b *testing.B) {
			_, _ = f.exec.ExecuteForcedInto(MMPlanBSIPreFilterRaBitQ, q, sc)
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				if _, err := f.exec.ExecuteForcedInto(MMPlanBSIPreFilterRaBitQ, q, sc); err != nil {
					b.Fatal(err)
				}
			}
		})
		b.Run(fmt.Sprintf("IVFPostFilter/%s", regime), func(b *testing.B) {
			_, _ = f.exec.ExecuteForcedInto(MMPlanIVFRaBitQPostFilter, q, sc)
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				if _, err := f.exec.ExecuteForcedInto(MMPlanIVFRaBitQPostFilter, q, sc); err != nil {
					b.Fatal(err)
				}
			}
		})
	}

	mv5 := f.masks["5%"]
	qFuse := &MultiModalQuery{
		Dense:     f.query,
		BM25Query: &f.tsq,
		TopK:      10,
		Filter:    hybrid.DocFilter{Roaring: &mv5},
		Fusion:    hybrid.FusionRRF,
	}
	b.Run("HybridBP128RaBitQFusion/5%", func(b *testing.B) {
		_, _ = f.exec.ExecuteForcedInto(MMPlanHybridBP128RaBitQFusion, qFuse, sc)
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			if _, err := f.exec.ExecuteForcedInto(MMPlanHybridBP128RaBitQFusion, qFuse, sc); err != nil {
				b.Fatal(err)
			}
		}
	})

	qGraph := &MultiModalQuery{
		Dense:        f.query,
		TopK:         10,
		Filter:       hybrid.DocFilter{Roaring: &mv5},
		GraphSeeds:   []uint32{5, 19},
		GraphMaxHops: 2,
		GraphDir:     vgraph.DirBoth,
	}
	b.Run("GraphFirstExpand/5%", func(b *testing.B) {
		_, _ = f.exec.ExecuteForcedInto(MMPlanGraphFirstExpand, qGraph, sc)
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			if _, err := f.exec.ExecuteForcedInto(MMPlanGraphFirstExpand, qGraph, sc); err != nil {
				b.Fatal(err)
			}
		}
	})
}

func TestMultiModalPlannerVVR1AndZeroAllocs(t *testing.T) {
	const (
		n   = 512
		dim = 64
	)
	rng := rand.New(rand.NewSource(17))
	vecs := make([]float32, n*dim)
	for i := range vecs {
		vecs[i] = float32(rng.NormFloat64())
	}
	vvr, err := hnsw.BuildVamanaRaBitQ(hnsw.VamanaRaBitQConfig{
		Dim:       dim,
		Metric:    hnsw.MetricCosine,
		Bits:      4,
		MaxDegree: 24,
		LBuild:    48,
	}, vecs)
	if err != nil {
		t.Fatal(err)
	}
	docIDs := make([]uint64, n)
	for i := range n {
		docIDs[i] = uint64(i)*10 + 7
	}
	qVec := vecs[:dim]

	// Ensure PlanMultiModal picks MMPlanVVR1Vamana for unfiltered vector query
	// when VVR1 is available, and preserves MMPlanBSIPreFilterRaBitQ when filtered.
	unfiltered := PlanMultiModal(MultiModalQuerySpec{
		CorpusRows:    100000,
		TopK:          10,
		HasVector:     true,
		VectorDim:     dim,
		HasVVR1:       true,
		VVR1MaxDegree: 24,
		VVR1Ef:        64,
	}, DefaultMultiModalCostParams())
	if unfiltered.Strategy != MMPlanVVR1Vamana {
		t.Fatalf("expected MMPlanVVR1Vamana for unfiltered 100k corpus, got %s", unfiltered.Strategy)
	}
	filtered := PlanMultiModal(MultiModalQuerySpec{
		CorpusRows:    100000,
		TopK:          10,
		HasRelFilter:  true,
		RelExactCount: 500,
		HasVector:     true,
		VectorDim:     dim,
		HasVVR1:       true,
		VVR1MaxDegree: 24,
		VVR1Ef:        64,
	}, DefaultMultiModalCostParams())
	if filtered.Strategy != MMPlanBSIPreFilterRaBitQ {
		t.Fatalf("expected MMPlanBSIPreFilterRaBitQ for selective filtered query, got %s", filtered.Strategy)
	}

	exec := MultiModalExecutor{
		VVR1:       vvr,
		VVR1DocIDs: docIDs,
		VVR1Ef:     64,
	}
	sc := NewMultiModalScratch()
	q := &MultiModalQuery{Dense: qVec, TopK: 10}
	hits, plan, err := exec.ExecuteInto(q, sc)
	if err != nil {
		t.Fatal(err)
	}
	if plan.Strategy != MMPlanVVR1Vamana {
		t.Fatalf("ExecuteInto picked %s, want MMPlanVVR1Vamana", plan.Strategy)
	}
	if len(hits) != 10 {
		t.Fatalf("got %d hits, want 10", len(hits))
	}
	// Verify docID mapping matches VVR1 ordinal 0 -> 7.
	if hits[0].DocID != 7 {
		t.Fatalf("expected top hit DocID=7 (self), got %d", hits[0].DocID)
	}
	// Verify parity vs direct VVR1.SearchInto.
	var directSc hnsw.VamanaRaBitQScratch
	dIDs, dDists, err := vvr.SearchInto(qVec, 10, 64, &directSc, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	for i := range hits {
		if hits[i].DocID != docIDs[dIDs[i]] || hits[i].Score != -dDists[i] {
			t.Fatalf("hit %d mismatch: got=%+v want=(%d,%v)", i, hits[i], docIDs[dIDs[i]], -dDists[i])
		}
	}
}

func TestMultiModalPlannerVVR1ZeroAllocs(t *testing.T) {
	const (
		n   = 512
		dim = 64
	)
	rng := rand.New(rand.NewSource(17))
	vecs := make([]float32, n*dim)
	for i := range vecs {
		vecs[i] = float32(rng.NormFloat64())
	}
	vvr, err := hnsw.BuildVamanaRaBitQ(hnsw.VamanaRaBitQConfig{
		Dim:       dim,
		Metric:    hnsw.MetricCosine,
		Bits:      4,
		MaxDegree: 24,
		LBuild:    48,
	}, vecs)
	if err != nil {
		t.Fatal(err)
	}
	exec := MultiModalExecutor{VVR1: vvr, VVR1Ef: 64}
	sc := NewMultiModalScratch()
	q := &MultiModalQuery{Dense: vecs[:dim], TopK: 10}
	for range 5 {
		if _, _, err := exec.ExecuteInto(q, sc); err != nil {
			t.Fatal(err)
		}
	}
	if allocs := alloctest.PerRun(50, func() {
		if _, _, err := exec.ExecuteInto(q, sc); err != nil {
			t.Fatal(err)
		}
	}); allocs != 0 {
		t.Fatalf("MMPlanVVR1Vamana warm allocs = %.2f, want 0", allocs)
	}
}

func mmBetterHit(a, b hybrid.Hit) bool {
	if a.Score != b.Score {
		return a.Score > b.Score
	}
	return a.DocID < b.DocID
}

func mmInsertTopK(dst []hybrid.Hit, k int, item hybrid.Hit) []hybrid.Hit {
	if k <= 0 {
		return dst[:0]
	}
	if len(dst) == k && !mmBetterHit(item, dst[k-1]) {
		return dst
	}
	pos := len(dst)
	for pos > 0 && mmBetterHit(item, dst[pos-1]) {
		pos--
	}
	if len(dst) < k {
		dst = append(dst, hybrid.Hit{})
	}
	copy(dst[pos+1:], dst[pos:])
	dst[pos] = item
	return dst
}
