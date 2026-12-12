package hnsw

import (
	"bytes"
	"errors"
	"math"
	"math/rand"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
)

func exactDistance(metric Metric, a, b []float32) float32 {
	switch metric {
	case MetricCosine:
		return CosineF32(a, b)
	case MetricL2:
		return float32(math.Sqrt(float64(L2SqF32(a, b))))
	case MetricInnerProduct:
		return -DotF32(a, b)
	default:
		panic("unknown metric")
	}
}

func bruteForceTopK(metric Metric, ids []uint64, vecs [][]float32, query []float32, k int, filter func(uint64) bool) []SearchResult {
	res := make([]SearchResult, 0, len(vecs))
	for i, v := range vecs {
		id := ids[i]
		if filter != nil && !filter(id) {
			continue
		}
		res = append(res, SearchResult{
			ID:       id,
			Distance: exactDistance(metric, query, v),
		})
	}
	sort.Slice(res, func(i, j int) bool {
		if res[i].Distance != res[j].Distance {
			return res[i].Distance < res[j].Distance
		}
		return res[i].ID < res[j].ID
	})
	if len(res) > k {
		res = res[:k]
	}
	return res
}

func computeRecallAtK(got, truth []SearchResult) float64 {
	if len(truth) == 0 {
		if len(got) == 0 {
			return 1
		}
		return 0
	}
	truthSet := make(map[uint64]struct{}, len(truth))
	for _, r := range truth {
		truthSet[r.ID] = struct{}{}
	}
	hits := 0
	for _, r := range got {
		if _, ok := truthSet[r.ID]; ok {
			hits++
		}
	}
	return float64(hits) / float64(len(truth))
}

func makeDatasetWithQueries(numVecs, numQueries, dim, clusters int, noise float64, seed int64) (ids []uint64, vecs [][]float32, queries [][]float32) {
	all := makeClusteredVectors(numVecs+numQueries, dim, clusters, noise, seed)
	vecs = all[:numVecs]
	queries = all[numVecs:]
	ids = make([]uint64, numVecs)
	for i := range ids {
		ids[i] = uint64(i + 1)
	}
	return ids, vecs, queries
}

func TestRecallAt10_128D_AllMetricsAndModes(t *testing.T) {
	const (
		dim        = 128
		numVecs    = 2000
		numQueries = 40
		k          = 10
		efSearch   = 80
	)
	ids, vecs, queries := makeDatasetWithQueries(numVecs, numQueries, dim, 20, 0.35, 2026)

	cases := []struct {
		name      string
		cfg       Config
		minRecall float64
	}{
		{
			name:      "Cosine_F32",
			cfg:       Config{Dim: dim, Metric: MetricCosine, Quantization: QuantNone, M: 16, EfConstruction: 100, EfSearch: efSearch, InitialCapacity: numVecs},
			minRecall: 0.95,
		},
		{
			name:      "L2_F32",
			cfg:       Config{Dim: dim, Metric: MetricL2, Quantization: QuantNone, M: 16, EfConstruction: 100, EfSearch: efSearch, InitialCapacity: numVecs},
			minRecall: 0.95,
		},
		{
			name:      "InnerProduct_F32",
			cfg:       Config{Dim: dim, Metric: MetricInnerProduct, Quantization: QuantNone, M: 16, EfConstruction: 100, EfSearch: efSearch, InitialCapacity: numVecs},
			minRecall: 0.95,
		},
		{
			name:      "Cosine_SQ8_Rerank",
			cfg:       Config{Dim: dim, Metric: MetricCosine, Quantization: QuantSQ8, KeepFloat32: true, RerankFactor: 4, M: 16, EfConstruction: 100, EfSearch: efSearch, InitialCapacity: numVecs},
			minRecall: 0.95,
		},
		{
			name:      "L2_SQ8_Rerank",
			cfg:       Config{Dim: dim, Metric: MetricL2, Quantization: QuantSQ8, KeepFloat32: true, RerankFactor: 4, M: 16, EfConstruction: 100, EfSearch: efSearch, InitialCapacity: numVecs},
			minRecall: 0.95,
		},
		{
			name:      "InnerProduct_SQ8_Rerank",
			cfg:       Config{Dim: dim, Metric: MetricInnerProduct, Quantization: QuantSQ8, KeepFloat32: true, RerankFactor: 4, M: 16, EfConstruction: 100, EfSearch: efSearch, InitialCapacity: numVecs},
			minRecall: 0.95,
		},
		{
			name:      "Cosine_SQ8_Pure",
			cfg:       Config{Dim: dim, Metric: MetricCosine, Quantization: QuantSQ8, KeepFloat32: false, M: 16, EfConstruction: 100, EfSearch: efSearch, InitialCapacity: numVecs},
			minRecall: 0.94,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			idx, err := New(tc.cfg)
			if err != nil {
				t.Fatalf("New: %v", err)
			}
			if err := idx.InsertBatch(ids, vecs); err != nil {
				t.Fatalf("InsertBatch: %v", err)
			}

			var totalRecall float64
			dst := make([]SearchResult, 0, k)
			for _, q := range queries {
				truth := bruteForceTopK(tc.cfg.Metric, ids, vecs, q, k, nil)
				dst, err = idx.SearchInto(q, k, efSearch, dst)
				if err != nil {
					t.Fatalf("SearchInto: %v", err)
				}
				if len(dst) != k {
					t.Fatalf("got %d results, want %d", len(dst), k)
				}
				for i := 1; i < len(dst); i++ {
					if dst[i].Distance < dst[i-1].Distance {
						t.Fatalf("results not sorted ascending: %+v", dst)
					}
				}
				totalRecall += computeRecallAtK(dst, truth)
			}
			avgRecall := totalRecall / float64(len(queries))
			t.Logf("%s: recall@10 = %.4f (stats: vectorBytes=%d graphBytes=%d)", tc.name, avgRecall, idx.Stats().VectorBytes, idx.Stats().GraphBytes)
			if avgRecall < tc.minRecall {
				t.Fatalf("%s recall@10 = %.4f < %.4f", tc.name, avgRecall, tc.minRecall)
			}
		})
	}
}

func TestRecallAt10_1024D_RealisticEmbeddings(t *testing.T) {
	const (
		dim        = 1024
		numVecs    = 2000
		numQueries = 25
		k          = 10
		efSearch   = 80
	)
	ids, vecs, queries := makeDatasetWithQueries(numVecs, numQueries, dim, 25, 0.35, 9001)

	cases := []struct {
		name      string
		cfg       Config
		minRecall float64
	}{
		{
			name:      "1024D_Cosine_F32",
			cfg:       Config{Dim: dim, Metric: MetricCosine, Quantization: QuantNone, M: 16, EfConstruction: 100, EfSearch: efSearch, InitialCapacity: numVecs},
			minRecall: 0.95,
		},
		{
			name:      "1024D_Cosine_SQ8_Rerank",
			cfg:       Config{Dim: dim, Metric: MetricCosine, Quantization: QuantSQ8, KeepFloat32: true, RerankFactor: 4, M: 16, EfConstruction: 100, EfSearch: efSearch, InitialCapacity: numVecs},
			minRecall: 0.94,
		},
		{
			name:      "1024D_Cosine_SQ8_Pure",
			cfg:       Config{Dim: dim, Metric: MetricCosine, Quantization: QuantSQ8, KeepFloat32: false, M: 16, EfConstruction: 100, EfSearch: efSearch, InitialCapacity: numVecs},
			minRecall: 0.94,
		},
		{
			name:      "1024D_L2_SQ8_Rerank",
			cfg:       Config{Dim: dim, Metric: MetricL2, Quantization: QuantSQ8, KeepFloat32: true, RerankFactor: 4, M: 16, EfConstruction: 100, EfSearch: efSearch, InitialCapacity: numVecs},
			minRecall: 0.94,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			idx, err := New(tc.cfg)
			if err != nil {
				t.Fatalf("New: %v", err)
			}
			if err := idx.InsertBatch(ids, vecs); err != nil {
				t.Fatalf("InsertBatch: %v", err)
			}

			var totalRecall float64
			for _, q := range queries {
				truth := bruteForceTopK(tc.cfg.Metric, ids, vecs, q, k, nil)
				got, err := idx.Search(q, k, efSearch)
				if err != nil {
					t.Fatalf("Search: %v", err)
				}
				totalRecall += computeRecallAtK(got, truth)
			}
			avgRecall := totalRecall / float64(len(queries))
			st := idx.Stats()
			t.Logf("%s: recall@10 = %.4f, vectorBytes/vec = %.1f, totalRAM/vec = %.1f",
				tc.name, avgRecall, float64(st.VectorBytes)/float64(numVecs), float64(st.EstimatedRAM)/float64(numVecs))
			if avgRecall < tc.minRecall {
				t.Fatalf("%s recall@10 = %.4f < %.4f", tc.name, avgRecall, tc.minRecall)
			}
			// Verify Pure SQ8 vector footprint is ~4x smaller than F32 (1024 + 16 = 1040 B/vec vs 4096 B/vec).
			if tc.cfg.Quantization == QuantSQ8 && !tc.cfg.KeepFloat32 {
				wantVecBytes := int64(numVecs) * (dim + sq8MetaBytes)
				if st.VectorBytes != wantVecBytes {
					t.Fatalf("Pure SQ8 VectorBytes = %d, want %d", st.VectorBytes, wantVecBytes)
				}
			}
			// Verify Pure SQ4 vector footprint is ~8x smaller than F32 (512 + 8 = 520 B/vec vs 4096 B/vec).
			if tc.cfg.Quantization == QuantSQ4 && !tc.cfg.KeepFloat32 {
				wantVecBytes := int64(numVecs) * (int64(sq4PackedLen(dim)) + sq4MetaBytes)
				if st.VectorBytes != wantVecBytes {
					t.Fatalf("Pure SQ4 VectorBytes = %d, want %d", st.VectorBytes, wantVecBytes)
				}
			}
		})
	}
}

// makeBGEM3SemanticDataset generates realistic 1024-dim semantic embeddings modeling
// real transformer spaces such as LexSimplex BGE-M3 legal embeddings: each document
// combines a primary legal domain prototype, a secondary sub-topic prototype, sparse
// semantic concept features, and document-level variation so cosine similarities span
// a realistic spectrum (~0.60..0.97 within domain) rather than flat cluster clones.
func makeBGEM3SemanticDataset(numVecs, numQueries, dim int, seed int64) (ids []uint64, vecs [][]float32, queries [][]float32) {
	rng := rand.New(rand.NewSource(seed))
	const (
		numDomains  = 40
		numConcepts = 256
	)
	// Scale sub-topic granularity with corpus size (Heaps' law: ~8 docs per fine sub-topic)
	// so queries draw from a stationary semantic manifold at both 2K and 10K+ scales.
	numSubtopics := numVecs / (numDomains * 8)
	if numSubtopics < 6 {
		numSubtopics = 6
	}
	if numSubtopics > numConcepts {
		numSubtopics = numConcepts
	}
	unitVec := func() []float32 {
		v := make([]float32, dim)
		var nsq float64
		for d := 0; d < dim; d++ {
			x := rng.NormFloat64()
			v[d] = float32(x)
			nsq += x * x
		}
		inv := float32(1.0 / math.Sqrt(nsq))
		for d := range v {
			v[d] *= inv
		}
		return v
	}

	domains := make([][]float32, numDomains)
	for i := range domains {
		domains[i] = unitVec()
	}
	concepts := make([][]float32, numConcepts)
	for i := range concepts {
		concepts[i] = unitVec()
	}

	total := numVecs + numQueries
	all := make([][]float32, total)
	noiseScale := 0.12 / math.Sqrt(float64(dim))

	for i := 0; i < total; i++ {
		dom := domains[i%numDomains]
		// Combine a stationary sub-topic + 3 sparse semantic concepts with decaying
		// weights and document-level residual so queries draw from the same semantic
		// manifold as the indexed corpus regardless of corpus size.
		c0 := concepts[(i/numDomains)%numSubtopics]
		c1 := concepts[(i*7+13)%numConcepts]
		c2 := concepts[(i*17+31)%numConcepts]
		c3 := concepts[(i*29+53)%numConcepts]
		w0 := float32(0.55 + 0.25*rng.Float64())
		w1 := float32(0.35 + 0.20*rng.Float64())
		w2 := float32(0.22 + 0.15*rng.Float64())
		w3 := float32(0.15 + 0.10*rng.Float64())

		v := make([]float32, dim)
		var nsq float64
		for d := 0; d < dim; d++ {
			val := dom[d] + w0*c0[d] + w1*c1[d] + w2*c2[d] + w3*c3[d] + float32(rng.NormFloat64()*noiseScale)
			v[d] = val
			nsq += float64(val) * float64(val)
		}
		inv := float32(1.0 / math.Sqrt(nsq))
		for d := range v {
			v[d] *= inv
		}
		all[i] = v
	}

	vecs = all[:numVecs]
	queries = all[numVecs:]
	ids = make([]uint64, numVecs)
	for i := range ids {
		ids[i] = uint64(i + 1)
	}
	return ids, vecs, queries
}

func TestRecallAt10_1024D_SQ4_AllMetricsAndModes(t *testing.T) {
	const (
		dim        = 1024
		numVecs    = 2000
		numQueries = 30
		k          = 10
		efSearch   = 80
	)
	ids, vecs, queries := makeBGEM3SemanticDataset(numVecs, numQueries, dim, 202604)

	cases := []struct {
		name      string
		cfg       Config
		minRecall float64
	}{
		{
			name:      "1024D_Cosine_SQ4_Pure",
			cfg:       Config{Dim: dim, Metric: MetricCosine, Quantization: QuantSQ4, KeepFloat32: false, M: 16, EfConstruction: 100, EfSearch: efSearch, InitialCapacity: numVecs},
			minRecall: 0.97,
		},
		{
			name:      "1024D_Cosine_SQ4_Rerank",
			cfg:       Config{Dim: dim, Metric: MetricCosine, Quantization: QuantSQ4, KeepFloat32: true, RerankFactor: 4, M: 16, EfConstruction: 100, EfSearch: efSearch, InitialCapacity: numVecs},
			minRecall: 0.995,
		},
		{
			name:      "1024D_L2_SQ4_Pure",
			cfg:       Config{Dim: dim, Metric: MetricL2, Quantization: QuantSQ4, KeepFloat32: false, M: 16, EfConstruction: 100, EfSearch: efSearch, InitialCapacity: numVecs},
			minRecall: 0.97,
		},
		{
			name:      "1024D_L2_SQ4_Rerank",
			cfg:       Config{Dim: dim, Metric: MetricL2, Quantization: QuantSQ4, KeepFloat32: true, RerankFactor: 4, M: 16, EfConstruction: 100, EfSearch: efSearch, InitialCapacity: numVecs},
			minRecall: 0.995,
		},
		{
			name:      "1024D_IP_SQ4_Pure",
			cfg:       Config{Dim: dim, Metric: MetricInnerProduct, Quantization: QuantSQ4, KeepFloat32: false, M: 16, EfConstruction: 100, EfSearch: efSearch, InitialCapacity: numVecs},
			minRecall: 0.97,
		},
		{
			name:      "1024D_IP_SQ4_Rerank",
			cfg:       Config{Dim: dim, Metric: MetricInnerProduct, Quantization: QuantSQ4, KeepFloat32: true, RerankFactor: 4, M: 16, EfConstruction: 100, EfSearch: efSearch, InitialCapacity: numVecs},
			minRecall: 0.995,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			idx, err := New(tc.cfg)
			if err != nil {
				t.Fatalf("New: %v", err)
			}
			if err := idx.InsertBatch(ids, vecs); err != nil {
				t.Fatalf("InsertBatch: %v", err)
			}

			var totalRecall float64
			for _, q := range queries {
				truth := bruteForceTopK(tc.cfg.Metric, ids, vecs, q, k, nil)
				got, err := idx.Search(q, k, efSearch)
				if err != nil {
					t.Fatalf("Search: %v", err)
				}
				if len(got) != k {
					t.Fatalf("got %d results, want %d", len(got), k)
				}
				totalRecall += computeRecallAtK(got, truth)
			}
			avgRecall := totalRecall / float64(len(queries))
			st := idx.Stats()
			t.Logf("%s: recall@10 = %.4f, vectorBytes/vec = %.1f, totalRAM/vec = %.1f",
				tc.name, avgRecall, float64(st.VectorBytes)/float64(numVecs), float64(st.EstimatedRAM)/float64(numVecs))
			if avgRecall < tc.minRecall {
				t.Fatalf("%s recall@10 = %.4f < %.4f", tc.name, avgRecall, tc.minRecall)
			}
			if !tc.cfg.KeepFloat32 {
				wantVecBytes := int64(numVecs) * (int64(sq4PackedLen(dim)) + sq4MetaBytes)
				if st.VectorBytes != wantVecBytes {
					t.Fatalf("Pure SQ4 VectorBytes = %d, want %d", st.VectorBytes, wantVecBytes)
				}
			}
		})
	}
}

func TestDeleteTombstonesAndUpsert(t *testing.T) {
	const (
		dim     = 64
		numVecs = 500
		k       = 10
	)
	ids, vecs, queries := makeDatasetWithQueries(numVecs, 20, dim, 10, 0.30, 777)

	idx, err := New(Config{Dim: dim, Metric: MetricCosine, M: 16, EfConstruction: 80, EfSearch: 64})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := idx.InsertBatch(ids, vecs); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}
	if idx.Len() != numVecs || idx.TotalNodes() != numVecs {
		t.Fatalf("Len=%d TotalNodes=%d, want %d", idx.Len(), idx.TotalNodes(), numVecs)
	}

	// Delete half the vectors, explicitly including the entry point's docID.
	epDocID := idx.docIDs[idx.entryPoint]
	deletedSet := make(map[uint64]bool)
	for i := 0; i < numVecs; i += 2 {
		id := ids[i]
		if !idx.Delete(id) {
			t.Fatalf("Delete(%d) returned false", id)
		}
		deletedSet[id] = true
	}
	if !deletedSet[epDocID] {
		if !idx.Delete(epDocID) {
			t.Fatalf("Delete(entryPoint docID %d) returned false", epDocID)
		}
		deletedSet[epDocID] = true
	}
	// Deleting again must be idempotent and return false.
	if idx.Delete(epDocID) {
		t.Fatalf("second Delete(%d) returned true", epDocID)
	}
	if idx.Contains(epDocID) {
		t.Fatalf("Contains(%d) = true after Delete", epDocID)
	}
	if idx.Len() != numVecs-len(deletedSet) {
		t.Fatalf("Len() = %d, want %d", idx.Len(), numVecs-len(deletedSet))
	}

	// Build live-only ground truth and check zero tombstones leaked + high recall.
	var liveIDs []uint64
	var liveVecs [][]float32
	for i, id := range ids {
		if !deletedSet[id] {
			liveIDs = append(liveIDs, id)
			liveVecs = append(liveVecs, vecs[i])
		}
	}

	var totalRecall float64
	for _, q := range queries {
		got, err := idx.Search(q, k, 80)
		if err != nil {
			t.Fatalf("Search: %v", err)
		}
		if len(got) != k {
			t.Fatalf("got %d results, want %d", len(got), k)
		}
		for _, r := range got {
			if deletedSet[r.ID] {
				t.Fatalf("Search returned tombstoned docID %d", r.ID)
			}
		}
		truth := bruteForceTopK(MetricCosine, liveIDs, liveVecs, q, k, nil)
		totalRecall += computeRecallAtK(got, truth)
	}
	avgRecall := totalRecall / float64(len(queries))
	if avgRecall < 0.94 {
		t.Fatalf("post-delete recall@10 = %.4f < 0.94", avgRecall)
	}

	// Upsert an existing live docID to match queries[0] exactly.
	targetID := liveIDs[0]
	beforeLen := idx.Len()
	if err := idx.Insert(targetID, queries[0]); err != nil {
		t.Fatalf("upsert Insert: %v", err)
	}
	if idx.Len() != beforeLen {
		t.Fatalf("Len after upsert = %d, want %d", idx.Len(), beforeLen)
	}
	got, err := idx.Search(queries[0], 5, 64)
	if err != nil {
		t.Fatalf("Search after upsert: %v", err)
	}
	if len(got) == 0 || got[0].ID != targetID || got[0].Distance > 1e-4 {
		t.Fatalf("expected upserted docID %d at distance ~0, got %+v", targetID, got)
	}
	// Ensure no duplicate docIDs in results.
	seen := make(map[uint64]bool)
	for _, r := range got {
		if seen[r.ID] {
			t.Fatalf("duplicate docID %d in results: %+v", r.ID, got)
		}
		seen[r.ID] = true
	}

	// Delete all remaining vectors -> search returns empty slice cleanly.
	for _, id := range liveIDs {
		idx.Delete(id)
	}
	if idx.Len() != 0 {
		t.Fatalf("Len() = %d after deleting all, want 0", idx.Len())
	}
	emptyRes, err := idx.Search(queries[0], k, 64)
	if err != nil || len(emptyRes) != 0 {
		t.Fatalf("Search on all-deleted index = (%v, %v), want empty nil err", emptyRes, err)
	}
}

func TestSearchFiltered(t *testing.T) {
	const (
		dim     = 64
		numVecs = 1000
		k       = 10
	)
	ids, vecs, queries := makeDatasetWithQueries(numVecs, 20, dim, 12, 0.30, 555)

	for _, quant := range []Quantization{QuantNone, QuantSQ8, QuantSQ4} {
		idx, err := New(Config{
			Dim:            dim,
			Metric:         MetricCosine,
			Quantization:   quant,
			KeepFloat32:    true,
			RerankFactor:   4,
			M:              16,
			EfConstruction: 80,
			EfSearch:       64,
		})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		if err := idx.InsertBatch(ids, vecs); err != nil {
			t.Fatalf("InsertBatch: %v", err)
		}

		// 10% selectivity predicate (simulating e.g. WHERE court = 'STJ').
		pred10 := func(docID uint64) bool { return docID%10 == 3 }
		var totalRecall float64
		for _, q := range queries {
			got, err := idx.SearchFiltered(q, k, 64, pred10)
			if err != nil {
				t.Fatalf("SearchFiltered: %v", err)
			}
			if len(got) != k {
				t.Fatalf("quant=%s got %d results, want %d", quant, len(got), k)
			}
			for _, r := range got {
				if !pred10(r.ID) {
					t.Fatalf("quant=%s SearchFiltered returned non-matching docID %d", quant, r.ID)
				}
			}
			truth := bruteForceTopK(MetricCosine, ids, vecs, q, k, pred10)
			totalRecall += computeRecallAtK(got, truth)
		}
		avgRecall := totalRecall / float64(len(queries))
		if avgRecall < 0.94 {
			t.Fatalf("quant=%s filtered recall@10 = %.4f < 0.94", quant, avgRecall)
		}

		// Selective predicate with fewer than k matches (5 total matches).
		pred5 := func(docID uint64) bool { return docID <= 5 }
		got5, err := idx.SearchFiltered(queries[0], k, 32, pred5)
		if err != nil {
			t.Fatalf("SearchFiltered(5): %v", err)
		}
		if len(got5) != 5 {
			t.Fatalf("expected 5 matching results, got %d", len(got5))
		}

		// 0% selectivity predicate returns empty cleanly.
		predNone := func(docID uint64) bool { return false }
		gotNone, err := idx.SearchFiltered(queries[0], k, 32, predNone)
		if err != nil || len(gotNone) != 0 {
			t.Fatalf("expected 0 matching results, got len=%d err=%v", len(gotNone), err)
		}
	}
}

func TestConcurrentReadWriteRace(t *testing.T) {
	const (
		dim     = 64
		initial = 200
	)
	ids, vecs, queries := makeDatasetWithQueries(initial+200, 16, dim, 8, 0.30, 888)

	idx, err := New(Config{
		Dim:            dim,
		Metric:         MetricCosine,
		Quantization:   QuantSQ8,
		KeepFloat32:    true,
		M:              12,
		EfConstruction: 48,
		EfSearch:       32,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := idx.InsertBatch(ids[:initial], vecs[:initial]); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}

	var stop atomic.Bool
	var readerWG sync.WaitGroup
	var writerWG sync.WaitGroup

	// 4 concurrent readers (SearchInto + SearchFilteredInto + Stats + Contains).
	for r := 0; r < 4; r++ {
		readerWG.Add(1)
		go func(worker int) {
			defer readerWG.Done()
			dst := make([]SearchResult, 0, 10)
			for i := 0; !stop.Load() || i < 20; i++ {
				q := queries[(worker+i)%len(queries)]
				var err error
				if i%2 == 0 {
					dst, err = idx.SearchInto(q, 10, 32, dst)
				} else {
					dst, err = idx.SearchFilteredInto(q, 10, 32, func(id uint64) bool { return id%2 == 0 }, dst)
				}
				if err != nil {
					t.Errorf("reader %d search error: %v", worker, err)
					return
				}
				if i%10 == 0 {
					_ = idx.Stats()
					_ = idx.Contains(uint64(i + 1))
				}
			}
		}(r)
	}

	// 1 concurrent snapshotter (WriteTo).
	readerWG.Add(1)
	go func() {
		defer readerWG.Done()
		var buf bytes.Buffer
		for i := 0; i < 4; i++ {
			buf.Reset()
			if _, err := idx.WriteTo(&buf); err != nil {
				t.Errorf("WriteTo: %v", err)
				return
			}
		}
	}()

	// 2 concurrent writers inserting and deleting while readers hammer the index.
	for w := 0; w < 2; w++ {
		writerWG.Add(1)
		go func(worker int) {
			defer writerWG.Done()
			start := initial + worker*100
			for i := 0; i < 100; i++ {
				if err := idx.Insert(ids[start+i], vecs[start+i]); err != nil {
					t.Errorf("writer %d Insert: %v", worker, err)
					return
				}
				if i%5 == 0 {
					idx.Delete(ids[worker*50+i/5])
				}
			}
		}(w)
	}

	writerWG.Wait()
	stop.Store(true)
	readerWG.Wait()
}

func TestEdgeCasesAndValidation(t *testing.T) {
	// Invalid configs.
	if _, err := New(Config{Dim: 0}); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("Dim=0 err = %v, want ErrInvalidConfig", err)
	}
	if _, err := New(Config{Dim: maxAllowedDim + 1}); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("Dim>max err = %v, want ErrInvalidConfig", err)
	}
	if _, err := New(Config{Dim: 8, Metric: Metric(99)}); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("bad metric err = %v, want ErrInvalidConfig", err)
	}
	if _, err := New(Config{Dim: 8, Quantization: Quantization(99)}); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("bad quant err = %v, want ErrInvalidConfig", err)
	}
	if _, err := New(Config{Dim: 8, M: 1}); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("M=1 err = %v, want ErrInvalidConfig", err)
	}

	idx, err := New(Config{Dim: 4, Metric: MetricCosine})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	// Empty index search.
	res, err := idx.Search([]float32{1, 0, 0, 0}, 5, 10)
	if err != nil || len(res) != 0 {
		t.Fatalf("empty search = (%v, %v), want empty nil", res, err)
	}

	// Invalid k.
	if _, err := idx.Search([]float32{1, 0, 0, 0}, 0, 10); !errors.Is(err, ErrInvalidK) {
		t.Fatalf("k=0 err = %v, want ErrInvalidK", err)
	}

	// Dimension mismatch.
	if err := idx.Insert(1, []float32{1, 2}); !errors.Is(err, ErrDimMismatch) {
		t.Fatalf("Insert dim mismatch err = %v", err)
	}
	if _, err := idx.Search([]float32{1, 2}, 1, 10); !errors.Is(err, ErrDimMismatch) {
		t.Fatalf("Search dim mismatch err = %v", err)
	}

	// NaN and Inf rejected.
	if err := idx.Insert(1, []float32{1, float32(math.NaN()), 0, 0}); !errors.Is(err, ErrInvalidVector) {
		t.Fatalf("Insert NaN err = %v, want ErrInvalidVector", err)
	}
	if err := idx.Insert(1, []float32{1, float32(math.Inf(1)), 0, 0}); !errors.Is(err, ErrInvalidVector) {
		t.Fatalf("Insert Inf err = %v, want ErrInvalidVector", err)
	}
	if _, err := idx.Search([]float32{1, float32(math.NaN()), 0, 0}, 1, 10); !errors.Is(err, ErrInvalidVector) {
		t.Fatalf("Search NaN err = %v, want ErrInvalidVector", err)
	}

	// Zero vector on MetricCosine inserts and searches without NaN.
	if err := idx.Insert(10, []float32{0, 0, 0, 0}); err != nil {
		t.Fatalf("Insert zero vec: %v", err)
	}
	if err := idx.Insert(11, []float32{1, 0, 0, 0}); err != nil {
		t.Fatalf("Insert unit vec: %v", err)
	}
	res, err = idx.Search([]float32{1, 0, 0, 0}, 5, 10)
	if err != nil || len(res) != 2 {
		t.Fatalf("Search with zero vec: res=%+v err=%v", res, err)
	}
	if res[0].ID != 11 || math.IsNaN(float64(res[1].Distance)) {
		t.Fatalf("unexpected zero vec search results: %+v", res)
	}

	// InsertBatch length mismatch and bad vector leaves index unchanged.
	before := idx.Len()
	if err := idx.InsertBatch([]uint64{1, 2}, [][]float32{{1, 0, 0, 0}}); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("InsertBatch mismatch err = %v", err)
	}
	if err := idx.InsertBatch([]uint64{20, 21}, [][]float32{{1, 0, 0, 0}, {float32(math.NaN()), 0, 0, 0}}); !errors.Is(err, ErrInvalidVector) {
		t.Fatalf("InsertBatch NaN err = %v", err)
	}
	if idx.Len() != before {
		t.Fatalf("failed InsertBatch mutated index: len=%d want=%d", idx.Len(), before)
	}

	// Verify deterministic level generation with identical seed.
	rng := rand.New(rand.NewSource(1))
	a, _ := New(Config{Dim: 8, Seed: 12345})
	b, _ := New(Config{Dim: 8, Seed: 12345})
	for i := 0; i < 30; i++ {
		v := make([]float32, 8)
		for j := range v {
			v[j] = float32(rng.NormFloat64())
		}
		_ = a.Insert(uint64(i+1), v)
		_ = b.Insert(uint64(i+1), v)
	}
	if !bytes.Equal(a.nodeLevels, b.nodeLevels) {
		t.Fatalf("deterministic seeded level generation diverged")
	}
}
