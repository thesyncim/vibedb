package hybrid

import (
	"fmt"
	"math"
	"math/rand"
	"sort"
	"testing"

	"github.com/thesyncim/vibedb/internal/filterset"
	"github.com/thesyncim/vibedb/internal/hnsw"
	"github.com/thesyncim/vibedb/internal/pgfts"
	"github.com/thesyncim/vibedb/internal/sparsevec"
	"github.com/thesyncim/vibedb/internal/storeio"
)

type filteredFixture struct {
	numDocs    int
	dim        int
	rbq2       *hnsw.RaBitQExStore
	rbq4       *hnsw.RaBitQExStore
	ivf4       *hnsw.IVFRaBitQEx
	bm25       *pgfts.BP128Index
	sparse     *sparsevec.SparseIndex
	qDense     []float32
	qSparse    sparsevec.SparseVec
	bm25Query  pgfts.TSQuery
	fs         *filterset.FilterSet
	roaring    *storeio.RoaringView
	docBitset  []uint64
	roaringRaw []byte
}

func buildFilteredFixture(t testing.TB, numDocs, dim int, seed int64) *filteredFixture {
	t.Helper()
	rng := rand.New(rand.NewSource(seed))
	centroid := make([]float32, dim)
	vecs := make([]float32, numDocs*dim)
	docIDs := make([]uint64, numDocs)

	rbq2, err := hnsw.NewRaBitQExStore(dim, 2, hnsw.MetricCosine, 42, centroid)
	if err != nil {
		t.Fatalf("NewRaBitQExStore(2): %v", err)
	}
	rbq4, err := hnsw.NewRaBitQExStore(dim, 4, hnsw.MetricCosine, 42, centroid)
	if err != nil {
		t.Fatalf("NewRaBitQExStore(4): %v", err)
	}
	rbq2.Reserve(numDocs)
	rbq4.Reserve(numDocs)

	bm25Builder := pgfts.NewBP128Builder(pgfts.ConfigEnglish)
	sparseIdx, err := sparsevec.NewIndex(sparsevec.Config{
		Dim:             1024,
		Quantization:    sparsevec.QuantU16,
		InitialCapacity: numDocs,
	})
	if err != nil {
		t.Fatalf("sparsevec.NewIndex: %v", err)
	}

	corpus := []string{
		"distributed consensus raft linearizable transaction log replication",
		"columnar compression bitpacking simd neon avx2 zero allocation",
		"hybrid vector search rabitq quantization bm25 roaring bitmap filter",
		"postgres wire protocol prepared statement streaming cursor execution",
		"secondary index postings delta encoding prefix dictionary lookup",
		"full text ranking inverted list block max wand topk fusion",
		"sparse lexical retrieval learned weights inverted posting list",
		"memory pool slab allocator pointer free garbage collection pause",
	}

	var rbqScratch hnsw.RaBitQExScratch
	for i := range numDocs {
		v := makeUnitVec(rng, dim)
		copy(vecs[i*dim:(i+1)*dim], v)
		docIDs[i] = uint64(i)
		if _, err := rbq2.Add(v, &rbqScratch); err != nil {
			t.Fatalf("rbq2.Add(%d): %v", i, err)
		}
		if _, err := rbq4.Add(v, &rbqScratch); err != nil {
			t.Fatalf("rbq4.Add(%d): %v", i, err)
		}
		text := fmt.Sprintf("%s doc%d", corpus[i%len(corpus)], i%37)
		bm25Builder.AddDocBytes([]byte(text))
		if err := sparseIdx.Insert(uint64(i), makeSparseVec(rng, 1024, 12)); err != nil {
			t.Fatalf("sparse.Insert(%d): %v", i, err)
		}
	}
	sparseIdx.Seal()
	bm25 := bm25Builder.Build()

	ivf4, err := hnsw.BuildIVFRaBitQEx(vecs, docIDs, dim, 4, 8, 6, hnsw.MetricCosine, 42)
	if err != nil {
		t.Fatalf("BuildIVFRaBitQEx: %v", err)
	}

	var bm25Query pgfts.TSQuery
	if err := pgfts.ToTSQueryInto(&bm25Query, pgfts.ConfigEnglish, "hybrid | bitmap | compression"); err != nil {
		t.Fatalf("ToTSQueryInto: %v", err)
	}

	// Build three overlapping filters so AND intersection is non-trivial.
	fs := filterset.New(uint32(numDocs))
	var roaringIDs []uint32
	docBitset := make([]uint64, (numDocs+63)/64)
	for i := range numDocs {
		if i%2 == 0 {
			fs.Set(uint32(i))
		}
		if i%3 == 0 {
			roaringIDs = append(roaringIDs, uint32(i))
		}
		if i%5 != 0 {
			docBitset[i>>6] |= uint64(1) << uint(i&63)
		}
	}
	var rsc storeio.RoaringScratch
	roaringRaw, err := storeio.BuildVRP1Into(nil, roaringIDs, &rsc)
	if err != nil {
		t.Fatalf("BuildVRP1Into: %v", err)
	}
	roaring := new(storeio.RoaringView)
	if err := storeio.OpenVRP1Into(roaringRaw, roaring); err != nil {
		t.Fatalf("OpenVRP1Into: %v", err)
	}

	return &filteredFixture{
		numDocs:    numDocs,
		dim:        dim,
		rbq2:       rbq2,
		rbq4:       rbq4,
		ivf4:       ivf4,
		bm25:       bm25,
		sparse:     sparseIdx,
		qDense:     makeUnitVec(rng, dim),
		qSparse:    makeSparseVec(rng, 1024, 10),
		bm25Query:  bm25Query,
		fs:         fs,
		roaring:    roaring,
		docBitset:  docBitset,
		roaringRaw: roaringRaw,
	}
}

func naiveFuseRef(lists [][]Hit, weights []float32, mode FusionMode, norm ScoreNorm, kRRF float32, topK int) []Hit {
	if topK <= 0 {
		return nil
	}
	if kRRF <= 0 {
		kRRF = DefaultRRFK
	}
	scores := make(map[uint64]float32)
	for i, list := range lists {
		if len(list) == 0 {
			continue
		}
		w := float32(1.0)
		if i < len(weights) {
			w = weights[i]
		}
		if w == 0 {
			continue
		}
		if mode != FusionWeighted {
			for rank, h := range list {
				scores[h.DocID] += w / (kRRF + float32(rank+1))
			}
			continue
		}
		switch norm {
		case NormMinMax:
			minV, maxV := list[0].Score, list[0].Score
			for _, h := range list[1:] {
				if h.Score < minV {
					minV = h.Score
				}
				if h.Score > maxV {
					maxV = h.Score
				}
			}
			span := maxV - minV
			if span <= 0 {
				for _, h := range list {
					scores[h.DocID] += w
				}
			} else {
				invSpan := w / span
				for _, h := range list {
					scores[h.DocID] += (h.Score - minV) * invSpan
				}
			}
		case NormZScore:
			var sum, sumSq float64
			for _, h := range list {
				v := float64(h.Score)
				sum += v
				sumSq += v * v
			}
			invN := 1.0 / float64(len(list))
			mean := sum * invN
			variance := sumSq*invN - mean*mean
			if variance <= 1e-24 {
				for _, h := range list {
					scores[h.DocID] += 0
				}
			} else {
				invStd := float64(w) / math.Sqrt(variance)
				for _, h := range list {
					scores[h.DocID] += float32((float64(h.Score) - mean) * invStd)
				}
			}
		default:
			for _, h := range list {
				scores[h.DocID] += w * h.Score
			}
		}
	}
	out := make([]Hit, 0, len(scores))
	for id, sc := range scores {
		out = append(out, Hit{DocID: id, Score: sc})
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Score != out[j].Score {
			return out[i].Score > out[j].Score
		}
		return out[i].DocID < out[j].DocID
	})
	if len(out) > topK {
		out = out[:topK]
	}
	return out
}

func naiveFilteredReference(t testing.TB, fx *filteredFixture, eng *FilteredFusionEngine, q *FilteredFusionQuery) []Hit {
	t.Helper()
	if q.Filter.IsEmpty() {
		return nil
	}
	defaultK := max(q.TopK*4, 64)
	denseK := q.DenseK
	if denseK <= 0 {
		denseK = defaultK
	}
	sparseK := q.SparseK
	if sparseK <= 0 {
		sparseK = defaultK
	}
	bm25K := q.BM25K
	if bm25K <= 0 {
		bm25K = defaultK
	}
	denseW, sparseW, bm25W := q.DenseWeight, q.SparseWeight, q.BM25Weight
	if denseW == 0 {
		denseW = 1
	}
	if sparseW == 0 {
		sparseW = 1
	}
	if bm25W == 0 {
		bm25W = 1
	}
	hasFilter := q.Filter.HasAny()
	allow := func(id uint64) bool { return !hasFilter || q.Filter.Allows(id) }

	var lists [][]Hit
	var weights []float32

	if len(q.Dense) > 0 && (eng.IVFRaBitQ != nil || eng.RaBitQ != nil) {
		var dense []Hit
		if eng.IVFRaBitQ != nil {
			res, err := eng.IVFRaBitQ.SearchInto(q.Dense, q.IVFNProbe, denseK, allow, nil, nil)
			if err != nil {
				t.Fatalf("ref IVFRaBitQ: %v", err)
			}
			for _, r := range res {
				dense = append(dense, Hit{DocID: r.ID, Score: -r.Distance})
			}
		} else if eng.RaBitQ.Len() > 0 {
			var rq hnsw.RaBitQExQuery
			if err := eng.RaBitQ.PrepareQueryInto(&rq, q.Dense); err != nil {
				t.Fatalf("ref PrepareQueryInto: %v", err)
			}
			dists := eng.RaBitQ.BatchDistancesInto(nil, &rq)
			for i, d := range dists {
				id := uint64(i)
				if allow(id) {
					dense = append(dense, Hit{DocID: id, Score: -d})
				}
			}
			sort.Slice(dense, func(i, j int) bool {
				if dense[i].Score != dense[j].Score {
					return dense[i].Score > dense[j].Score
				}
				return dense[i].DocID < dense[j].DocID
			})
			if len(dense) > denseK {
				dense = dense[:denseK]
			}
		}
		if len(dense) > 0 {
			lists = append(lists, dense)
			weights = append(weights, denseW)
		}
	}

	if eng.Sparse != nil && q.Sparse.NNZ() > 0 {
		hits, err := eng.Sparse.SearchWithOptionsInto(q.Sparse, sparseK, allow, q.SparseOptions, sparsevec.NewSearchScratch())
		if err != nil {
			t.Fatalf("ref sparse: %v", err)
		}
		if len(hits) > 0 {
			sp := make([]Hit, len(hits))
			for i, h := range hits {
				sp[i] = Hit{DocID: h.DocID, Score: h.Score}
			}
			lists = append(lists, sp)
			weights = append(weights, sparseW)
		}
	}

	if eng.BM25 != nil && q.BM25Query != nil && eng.BM25.NumDocs() > 0 {
		fetchK := bm25K
		if hasFilter {
			if q.BM25FilterFetchK > 0 {
				fetchK = q.BM25FilterFetchK
			} else {
				fetchK = max(bm25K*8, 256)
			}
			if fetchK > eng.BM25.NumDocs() {
				fetchK = eng.BM25.NumDocs()
			}
		}
		raw, err := eng.BM25.SearchBM25Into(q.BM25Query, fetchK, nil, &pgfts.BP128Scratch{})
		if err != nil {
			t.Fatalf("ref bm25: %v", err)
		}
		var bm []Hit
		for _, h := range raw {
			id := uint64(h.DocID)
			if !allow(id) {
				continue
			}
			bm = append(bm, Hit{DocID: id, Score: h.Score})
			if len(bm) == bm25K {
				break
			}
		}
		if len(bm) > 0 {
			lists = append(lists, bm)
			weights = append(weights, bm25W)
		}
	}

	return naiveFuseRef(lists, weights, q.Fusion, q.ScoreNorm, q.KRRf, q.TopK)
}

func assertHitsEqual(t testing.TB, got, want []Hit, label string) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("%s: len(got)=%d want=%d (got=%v want=%v)", label, len(got), len(want), got, want)
	}
	for i := range got {
		diff := math.Abs(float64(got[i].Score - want[i].Score))
		if got[i].DocID != want[i].DocID || diff > 1e-5 {
			t.Fatalf("%s: [%d] got=%+v want=%+v (diff=%g)", label, i, got[i], want[i], diff)
		}
	}
}

func TestFilteredFusionParity(t *testing.T) {
	fx := buildFilteredFixture(t, 512, 64, 12345)
	sc := NewFilteredFusionScratch()

	emptyFS := filterset.New(uint32(fx.numDocs))
	var emptyRoaring storeio.RoaringView
	emptyRaw, err := storeio.BuildVRP1Into(nil, nil, nil)
	if err != nil {
		t.Fatalf("empty roaring: %v", err)
	}
	if err := storeio.OpenVRP1Into(emptyRaw, &emptyRoaring); err != nil {
		t.Fatalf("open empty roaring: %v", err)
	}

	// Sparse roaring filter to also exercise AppendIDsInto fast path (< 25% selectivity).
	var sparseRoaringIDs []uint32
	for i := 0; i < fx.numDocs; i += 17 {
		sparseRoaringIDs = append(sparseRoaringIDs, uint32(i))
	}
	sparseRaw, err := storeio.BuildVRP1Into(nil, sparseRoaringIDs, nil)
	if err != nil {
		t.Fatalf("sparse roaring: %v", err)
	}
	var sparseRoaring storeio.RoaringView
	if err := storeio.OpenVRP1Into(sparseRaw, &sparseRoaring); err != nil {
		t.Fatalf("open sparse roaring: %v", err)
	}

	filters := []struct {
		name string
		f    DocFilter
	}{
		{"unfiltered", DocFilter{}},
		{"filterset", DocFilter{FilterSet: fx.fs}},
		{"roaring_dense", DocFilter{Roaring: fx.roaring}},
		{"roaring_sparse", DocFilter{Roaring: &sparseRoaring}},
		{"docbitset", DocFilter{DocBitset: fx.docBitset}},
		{"all_and", DocFilter{FilterSet: fx.fs, Roaring: fx.roaring, DocBitset: fx.docBitset}},
		{"empty_filterset", DocFilter{FilterSet: emptyFS, Roaring: fx.roaring}},
		{"empty_roaring", DocFilter{Roaring: &emptyRoaring}},
		{"empty_docbitset", DocFilter{DocBitset: make([]uint64, 4)}},
	}

	engines := []struct {
		name string
		eng  *FilteredFusionEngine
	}{
		{"rbq2_bm25_sparse", &FilteredFusionEngine{RaBitQ: fx.rbq2, BM25: fx.bm25, Sparse: fx.sparse}},
		{"rbq4_bm25_sparse", &FilteredFusionEngine{RaBitQ: fx.rbq4, BM25: fx.bm25, Sparse: fx.sparse}},
		{"ivf4_bm25_sparse", &FilteredFusionEngine{IVFRaBitQ: fx.ivf4, BM25: fx.bm25, Sparse: fx.sparse}},
	}

	modes := []struct {
		name   string
		fusion FusionMode
		norm   ScoreNorm
	}{
		{"rrf", FusionRRF, NormNone},
		{"weighted_none", FusionWeighted, NormNone},
		{"weighted_minmax", FusionWeighted, NormMinMax},
		{"weighted_zscore", FusionWeighted, NormZScore},
	}

	for _, ec := range engines {
		for _, fc := range filters {
			for _, mc := range modes {
				q := &FilteredFusionQuery{
					Dense:            fx.qDense,
					IVFNProbe:        4,
					Sparse:           fx.qSparse,
					BM25Query:        &fx.bm25Query,
					BM25FilterFetchK: fx.numDocs,
					Filter:           fc.f,
					DenseK:           32,
					SparseK:          32,
					BM25K:            32,
					TopK:             15,
					Fusion:           mc.fusion,
					ScoreNorm:        mc.norm,
					KRRf:             60,
					DenseWeight:      1.2,
					SparseWeight:     0.8,
					BM25Weight:       0.6,
				}
				label := fmt.Sprintf("%s/%s/%s", ec.name, fc.name, mc.name)
				got, err := ec.eng.SearchInto(q, sc)
				if err != nil {
					t.Fatalf("%s: SearchInto error: %v", label, err)
				}
				want := naiveFilteredReference(t, fx, ec.eng, q)
				assertHitsEqual(t, got, want, label)
				if fc.f.HasAny() {
					for _, h := range got {
						if !fc.f.Allows(h.DocID) {
							t.Fatalf("%s: returned disallowed docID=%d", label, h.DocID)
						}
					}
				}
			}
		}
	}
}

func TestFilteredFusionDeterministicTieBreak(t *testing.T) {
	dists := []float32{0.5, 0.5, 0.5, 0.25, 0.5, 0.25, 0.5}
	got, _ := selectFilteredTopKFromDists(dists, DocFilter{}, false, 4, nil, nil, nil)
	want := []Hit{
		{DocID: 3, Score: -0.25},
		{DocID: 5, Score: -0.25},
		{DocID: 0, Score: -0.5},
		{DocID: 1, Score: -0.5},
	}
	assertHitsEqual(t, got, want, "tiebreak")

	// With DocBitset keeping {1, 4, 5, 6}.
	bs := []uint64{(1 << 1) | (1 << 4) | (1 << 5) | (1 << 6)}
	got, _ = selectFilteredTopKFromDists(dists, DocFilter{DocBitset: bs}, true, 3, nil, nil, nil)
	want = []Hit{
		{DocID: 5, Score: -0.25},
		{DocID: 1, Score: -0.5},
		{DocID: 4, Score: -0.5},
	}
	assertHitsEqual(t, got, want, "tiebreak_bitset")
}

func TestFilteredFusionZeroAllocsWarm(t *testing.T) {
	fx := buildFilteredFixture(t, 1024, 64, 999)
	sc := NewFilteredFusionScratch()

	// Ensure roaring sparse path also stays 0 allocs warm.
	var sparseIDs []uint32
	for i := 0; i < fx.numDocs; i += 8 {
		sparseIDs = append(sparseIDs, uint32(i))
	}
	sparseRaw, err := storeio.BuildVRP1Into(nil, sparseIDs, nil)
	if err != nil {
		t.Fatalf("BuildVRP1Into: %v", err)
	}
	var sparseRoaring storeio.RoaringView
	if err := storeio.OpenVRP1Into(sparseRaw, &sparseRoaring); err != nil {
		t.Fatalf("OpenVRP1Into: %v", err)
	}

	cases := []struct {
		name string
		eng  *FilteredFusionEngine
		q    FilteredFusionQuery
	}{
		{
			name: "rbq4_bm25_sparse_rrf_filterset",
			eng:  &FilteredFusionEngine{RaBitQ: fx.rbq4, BM25: fx.bm25, Sparse: fx.sparse},
			q: FilteredFusionQuery{
				Dense: fx.qDense, Sparse: fx.qSparse, BM25Query: &fx.bm25Query,
				Filter: DocFilter{FilterSet: fx.fs},
				DenseK: 32, SparseK: 32, BM25K: 32, TopK: 10, Fusion: FusionRRF,
			},
		},
		{
			name: "rbq4_bm25_sparse_weighted_roaring_sparse",
			eng:  &FilteredFusionEngine{RaBitQ: fx.rbq4, BM25: fx.bm25, Sparse: fx.sparse},
			q: FilteredFusionQuery{
				Dense: fx.qDense, Sparse: fx.qSparse, BM25Query: &fx.bm25Query,
				Filter: DocFilter{Roaring: &sparseRoaring},
				DenseK: 32, SparseK: 32, BM25K: 32, TopK: 10,
				Fusion: FusionWeighted, ScoreNorm: NormMinMax,
				DenseWeight: 0.5, SparseWeight: 0.3, BM25Weight: 0.2,
			},
		},
		{
			name: "rbq2_bm25_sparse_rrf_docbitset",
			eng:  &FilteredFusionEngine{RaBitQ: fx.rbq2, BM25: fx.bm25, Sparse: fx.sparse},
			q: FilteredFusionQuery{
				Dense: fx.qDense, Sparse: fx.qSparse, BM25Query: &fx.bm25Query,
				Filter: DocFilter{DocBitset: fx.docBitset},
				DenseK: 32, SparseK: 32, BM25K: 32, TopK: 10, Fusion: FusionRRF,
			},
		},
		{
			name: "rbq4_bm25_sparse_rrf_all_and",
			eng:  &FilteredFusionEngine{RaBitQ: fx.rbq4, BM25: fx.bm25, Sparse: fx.sparse},
			q: FilteredFusionQuery{
				Dense: fx.qDense, Sparse: fx.qSparse, BM25Query: &fx.bm25Query,
				Filter: DocFilter{FilterSet: fx.fs, Roaring: fx.roaring, DocBitset: fx.docBitset},
				DenseK: 32, SparseK: 32, BM25K: 32, TopK: 10, Fusion: FusionRRF,
			},
		},
		{
			name: "ivf4_bm25_sparse_rrf_filterset",
			eng:  &FilteredFusionEngine{IVFRaBitQ: fx.ivf4, BM25: fx.bm25, Sparse: fx.sparse},
			q: FilteredFusionQuery{
				Dense: fx.qDense, IVFNProbe: 4, Sparse: fx.qSparse, BM25Query: &fx.bm25Query,
				Filter: DocFilter{FilterSet: fx.fs},
				DenseK: 32, SparseK: 32, BM25K: 32, TopK: 10, Fusion: FusionRRF,
			},
		},
	}

	for _, tc := range cases {
		// Warm up.
		if _, err := tc.eng.SearchInto(&tc.q, sc); err != nil {
			t.Fatalf("%s warmup: %v", tc.name, err)
		}
		allocs := testing.AllocsPerRun(50, func() {
			if _, err := tc.eng.SearchInto(&tc.q, sc); err != nil {
				panic(err)
			}
		})
		if allocs != 0 {
			t.Errorf("%s allocated %.2f allocs/run, want 0", tc.name, allocs)
		}
	}

	if raceDetectorEnabled {
		t.Log("skipping sync.Pool zero-alloc assertion under -race (race detector drops pool items)")
		return
	}
	// Verify pooled scratch reuse.
	psc := AcquireFilteredFusionScratch()
	q := cases[0].q
	if _, err := cases[0].eng.SearchInto(&q, psc); err != nil {
		t.Fatalf("pool warmup: %v", err)
	}
	ReleaseFilteredFusionScratch(psc)
	poolAllocs := testing.AllocsPerRun(50, func() {
		s := AcquireFilteredFusionScratch()
		if _, err := cases[0].eng.SearchInto(&q, s); err != nil {
			ReleaseFilteredFusionScratch(s)
			panic(err)
		}
		ReleaseFilteredFusionScratch(s)
	})
	if poolAllocs != 0 {
		t.Errorf("pooled Acquire/SearchInto/Release allocated %.2f allocs/run, want 0", poolAllocs)
	}
}

func FuzzFilteredFusion(f *testing.F) {
	f.Add(uint8(0), uint8(1), uint8(10), uint8(3), uint64(0x5555555555555555))
	f.Add(uint8(1), uint8(2), uint8(7), uint8(5), uint64(0xaaaaaaaaaaaaaaaa))
	f.Add(uint8(3), uint8(0), uint8(20), uint8(1), uint64(0xffffffffffffffff))
	f.Add(uint8(2), uint8(3), uint8(12), uint8(7), uint64(0x0000000000000001))

	fx := buildFilteredFixture(f, 128, 32, 31415)
	sc := NewFilteredFusionScratch()
	eng := &FilteredFusionEngine{RaBitQ: fx.rbq4, BM25: fx.bm25, Sparse: fx.sparse}

	f.Fuzz(func(t *testing.T, filterMask, modeByte, topKByte, stepByte uint8, bitWord uint64) {
		topK := int(topKByte%32) + 1
		var flt DocFilter
		if filterMask&1 != 0 {
			fs := filterset.New(uint32(fx.numDocs))
			step := int(stepByte%7) + 1
			for i := 0; i < fx.numDocs; i += step {
				fs.Set(uint32(i))
			}
			flt.FilterSet = fs
		}
		if filterMask&2 != 0 {
			var ids []uint32
			for i := range fx.numDocs {
				if (bitWord>>uint(i&63))&1 != 0 {
					ids = append(ids, uint32(i))
				}
			}
			raw, err := storeio.BuildVRP1Into(nil, ids, nil)
			if err != nil {
				t.Fatalf("roaring: %v", err)
			}
			var rv storeio.RoaringView
			if err := storeio.OpenVRP1Into(raw, &rv); err != nil {
				t.Fatalf("open roaring: %v", err)
			}
			flt.Roaring = &rv
		}
		if filterMask&4 != 0 {
			flt.DocBitset = []uint64{bitWord, ^bitWord}
		}

		fusion := FusionRRF
		norm := NormNone
		switch modeByte % 4 {
		case 1:
			fusion = FusionWeighted
			norm = NormNone
		case 2:
			fusion = FusionWeighted
			norm = NormMinMax
		case 3:
			fusion = FusionWeighted
			norm = NormZScore
		}

		q := &FilteredFusionQuery{
			Dense:            fx.qDense,
			Sparse:           fx.qSparse,
			BM25Query:        &fx.bm25Query,
			BM25FilterFetchK: fx.numDocs,
			Filter:           flt,
			DenseK:           24,
			SparseK:          24,
			BM25K:            24,
			TopK:             topK,
			Fusion:           fusion,
			ScoreNorm:        norm,
			KRRf:             float32(10 + (modeByte%5)*15),
			DenseWeight:      1.0,
			SparseWeight:     0.7,
			BM25Weight:       0.5,
		}
		got, err := eng.SearchInto(q, sc)
		if err != nil {
			t.Fatalf("SearchInto: %v", err)
		}
		want := naiveFilteredReference(t, fx, eng, q)
		assertHitsEqual(t, got, want, "fuzz")
	})
}

func BenchmarkFilteredFusion_RaBitQ_BP128_Sparse(b *testing.B) {
	fx := buildFilteredFixture(b, 4096, 64, 2026)

	var sparseIDs []uint32
	for i := 0; i < fx.numDocs; i += 10 {
		sparseIDs = append(sparseIDs, uint32(i))
	}
	sparseRaw, err := storeio.BuildVRP1Into(nil, sparseIDs, nil)
	if err != nil {
		b.Fatal(err)
	}
	var sparseRoaring storeio.RoaringView
	if err := storeio.OpenVRP1Into(sparseRaw, &sparseRoaring); err != nil {
		b.Fatal(err)
	}

	engRBQ4 := &FilteredFusionEngine{RaBitQ: fx.rbq4, BM25: fx.bm25, Sparse: fx.sparse}
	engIVF4 := &FilteredFusionEngine{IVFRaBitQ: fx.ivf4, BM25: fx.bm25, Sparse: fx.sparse}

	runBench := func(name string, eng *FilteredFusionEngine, q FilteredFusionQuery, cold bool) {
		b.Run(name, func(b *testing.B) {
			b.ReportAllocs()
			if cold {
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					sc := NewFilteredFusionScratch()
					if _, err := eng.SearchInto(&q, sc); err != nil {
						b.Fatal(err)
					}
				}
				return
			}
			sc := NewFilteredFusionScratch()
			if _, err := eng.SearchInto(&q, sc); err != nil {
				b.Fatal(err)
			}
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if _, err := eng.SearchInto(&q, sc); err != nil {
					b.Fatal(err)
				}
			}
		})
	}

	runBench("RBQ4_Cold_FilterSet_RRF", engRBQ4, FilteredFusionQuery{
		Dense: fx.qDense, Sparse: fx.qSparse, BM25Query: &fx.bm25Query,
		Filter: DocFilter{FilterSet: fx.fs},
		DenseK: 32, SparseK: 32, BM25K: 32, TopK: 10, Fusion: FusionRRF,
	}, true)
	runBench("RBQ4_Warm_Unfiltered_RRF", engRBQ4, FilteredFusionQuery{
		Dense: fx.qDense, Sparse: fx.qSparse, BM25Query: &fx.bm25Query,
		DenseK: 32, SparseK: 32, BM25K: 32, TopK: 10, Fusion: FusionRRF,
	}, false)
	runBench("RBQ4_Warm_FilterSet_RRF", engRBQ4, FilteredFusionQuery{
		Dense: fx.qDense, Sparse: fx.qSparse, BM25Query: &fx.bm25Query,
		Filter: DocFilter{FilterSet: fx.fs},
		DenseK: 32, SparseK: 32, BM25K: 32, TopK: 10, Fusion: FusionRRF,
	}, false)
	runBench("RBQ4_Warm_RoaringSparse_MinMax", engRBQ4, FilteredFusionQuery{
		Dense: fx.qDense, Sparse: fx.qSparse, BM25Query: &fx.bm25Query,
		Filter: DocFilter{Roaring: &sparseRoaring},
		DenseK: 32, SparseK: 32, BM25K: 32, TopK: 10,
		Fusion: FusionWeighted, ScoreNorm: NormMinMax,
		DenseWeight: 0.5, SparseWeight: 0.3, BM25Weight: 0.2,
	}, false)
	runBench("RBQ4_Warm_AllAnd_RRF", engRBQ4, FilteredFusionQuery{
		Dense: fx.qDense, Sparse: fx.qSparse, BM25Query: &fx.bm25Query,
		Filter: DocFilter{FilterSet: fx.fs, Roaring: fx.roaring, DocBitset: fx.docBitset},
		DenseK: 32, SparseK: 32, BM25K: 32, TopK: 10, Fusion: FusionRRF,
	}, false)
	runBench("IVF4_Warm_FilterSet_RRF", engIVF4, FilteredFusionQuery{
		Dense: fx.qDense, IVFNProbe: 4, Sparse: fx.qSparse, BM25Query: &fx.bm25Query,
		Filter: DocFilter{FilterSet: fx.fs},
		DenseK: 32, SparseK: 32, BM25K: 32, TopK: 10, Fusion: FusionRRF,
	}, false)
}
