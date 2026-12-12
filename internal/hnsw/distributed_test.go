package hnsw

import (
	"context"
	"errors"
	"math"
	"sync"
	"sync/atomic"
	"testing"
)

func TestDistributedShardOverfetchK(t *testing.T) {
	if got := ShardOverfetchK(0, 8); got != 0 {
		t.Fatalf("ShardOverfetchK(0, 8) = %d, want 0", got)
	}
	if got := ShardOverfetchK(10, 1); got != 10 {
		t.Fatalf("ShardOverfetchK(10, 1) = %d, want 10", got)
	}
	if got := ShardOverfetchK(1, 8); got != 1 {
		t.Fatalf("ShardOverfetchK(1, 8) = %d, want 1", got)
	}
	// Small k across 8 shards must fetch enough to tolerate severe skew (>= 8 for k=10).
	k10s8 := ShardOverfetchK(10, 8)
	if k10s8 < 8 || k10s8 > 10 {
		t.Fatalf("ShardOverfetchK(10, 8) = %d, want in [8, 10]", k10s8)
	}
	// Large k across 8 shards must over-fetch above uniform mean (12.5) while saving fan-in (< 100).
	k100s8 := ShardOverfetchK(100, 8)
	if k100s8 <= 20 || k100s8 >= 60 {
		t.Fatalf("ShardOverfetchK(100, 8) = %d, want in (20, 60)", k100s8)
	}
	// Monotonicity in globalK.
	for _, s := range []int{2, 4, 8, 16, 32} {
		prev := 0
		for _, k := range []int{1, 5, 10, 20, 50, 100, 500} {
			got := ShardOverfetchK(k, s)
			if got < prev || got < 1 || got > k {
				t.Fatalf("non-monotonic/out-of-bounds ShardOverfetchK(%d, %d) = %d (prev=%d)", k, s, got, prev)
			}
			prev = got
		}
	}
}

func makeLocalShards(t testing.TB, numShards int, cfg Config) []ShardSearcher {
	t.Helper()
	shards := make([]ShardSearcher, numShards)
	for i := 0; i < numShards; i++ {
		c := cfg
		if c.Seed == 0 {
			c.Seed = DefaultSeed
		}
		c.Seed += uint64(i) * 0x9e3779b97f4a7c15
		idx, err := New(c)
		if err != nil {
			t.Fatalf("New shard %d: %v", i, err)
		}
		shards[i] = NewLocalShardAdapter(uint32(i), idx)
	}
	return shards
}

func TestDistributedRoutingConsistentHashAndRange(t *testing.T) {
	const (
		numShards = 8
		numDocs   = 800
		dim       = 32
	)
	ids, vecs, queries := makeDatasetWithQueries(numDocs, 5, dim, 8, 0.25, 1001)

	// 1. Consistent Hash Routing: verify uniform distribution and CRUD operations.
	shardsCH := makeLocalShards(t, numShards, Config{Dim: dim, Metric: MetricCosine, Quantization: QuantSQ4, M: 12, EfConstruction: 48, EfSearch: 32})
	distCH, err := NewDistributedIndex(DistributedConfig{Routing: RoutingConsistentHash}, shardsCH)
	if err != nil {
		t.Fatalf("NewDistributedIndex(CH): %v", err)
	}
	defer distCH.Close()

	if err := distCH.InsertBatch(ids, vecs); err != nil {
		t.Fatalf("InsertBatch(CH): %v", err)
	}
	if distCH.Len() != numDocs {
		t.Fatalf("Len() = %d, want %d", distCH.Len(), numDocs)
	}
	// Check reasonable shard balance (expected 100/shard; allow [55, 145]).
	for i := 0; i < numShards; i++ {
		n := shardsCH[i].(*LocalShardAdapter).Len()
		if n < 55 || n > 145 {
			t.Fatalf("consistent hash shard %d unbalanced: len=%d (expected ~100)", i, n)
		}
	}

	// Update docID 42 to match queries[0] exactly, then verify top-1 hit.
	if err := distCH.Update(42, queries[0]); err != nil {
		t.Fatalf("Update(42): %v", err)
	}
	if distCH.Len() != numDocs {
		t.Fatalf("Len() after Update = %d, want %d", distCH.Len(), numDocs)
	}
	res, meta, err := distCH.Search(context.Background(), queries[0], 5, nil)
	if err != nil {
		t.Fatalf("Search after Update: %v", err)
	}
	if meta.Partial || meta.SucceededShards != numShards {
		t.Fatalf("unexpected meta: %+v", meta)
	}
	if len(res) == 0 || res[0].ID != 42 {
		t.Fatalf("expected updated docID 42 at rank 0, got %+v", res)
	}

	// Delete docID 42 and confirm it no longer appears.
	deleted, err := distCH.Delete(42)
	if err != nil || !deleted {
		t.Fatalf("Delete(42) = (%v, %v), want (true, nil)", deleted, err)
	}
	if distCH.Len() != numDocs-1 {
		t.Fatalf("Len() after Delete = %d, want %d", distCH.Len(), numDocs-1)
	}
	res, _, err = distCH.Search(context.Background(), queries[0], 10, nil)
	if err != nil {
		t.Fatalf("Search after Delete: %v", err)
	}
	for _, r := range res {
		if r.ID == 42 {
			t.Fatalf("deleted docID 42 returned in results: %+v", res)
		}
	}

	// 2. Range-Partitioned Routing with explicit split bounds.
	bounds := []uint64{101, 201, 301, 401, 501, 601, 701}
	shardsR := makeLocalShards(t, numShards, Config{Dim: dim, Metric: MetricCosine, Quantization: QuantSQ4, M: 12, EfConstruction: 48, EfSearch: 32})
	distR, err := NewDistributedIndex(DistributedConfig{
		Routing:     RoutingRange,
		RangeBounds: bounds,
	}, shardsR)
	if err != nil {
		t.Fatalf("NewDistributedIndex(Range): %v", err)
	}
	defer distR.Close()

	if err := distR.InsertBatch(ids, vecs); err != nil {
		t.Fatalf("InsertBatch(Range): %v", err)
	}
	for i := 0; i < numShards; i++ {
		if got := shardsR[i].(*LocalShardAdapter).Len(); got != 100 {
			t.Fatalf("range shard %d len = %d, want 100", i, got)
		}
	}
	if s := distR.RouteShard(1); s != 0 {
		t.Fatalf("RouteShard(1) = %d, want 0", s)
	}
	if s := distR.RouteShard(100); s != 0 {
		t.Fatalf("RouteShard(100) = %d, want 0", s)
	}
	if s := distR.RouteShard(101); s != 1 {
		t.Fatalf("RouteShard(101) = %d, want 1", s)
	}
	if s := distR.RouteShard(800); s != 7 {
		t.Fatalf("RouteShard(800) = %d, want 7", s)
	}

	// Invalid range bounds rejected.
	if _, err := NewDistributedIndex(DistributedConfig{Routing: RoutingRange, RangeBounds: []uint64{200, 100}}, shardsR[:3]); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("unsorted RangeBounds err = %v, want ErrInvalidConfig", err)
	}
}

// TestDistributed8Shards10K1024DRecall validates 8-shard x 10,000 x 1024-dim
// LexSimplex BGE-M3 distributed recall@10 comparing distributed SQ4, SQ4+F32
// 2-phase rerank, SQ8, and skewed range partitioning against exact ground truth.
func TestDistributed8Shards10K1024DRecall(t *testing.T) {
	const (
		numShards  = 8
		numVecs    = 10000
		numQueries = 24
		dim        = 1024
		k          = 10
		efSearch   = 64
	)
	ids, vecs, queries := makeBGEM3SemanticDataset(numVecs, numQueries, dim, 20261208)

	truth := make([][]SearchResult, numQueries)
	for qi, q := range queries {
		truth[qi] = bruteForceTopK(MetricCosine, ids, vecs, q, k, nil)
	}

	buildParallel := func(t *testing.T, dist *DistributedIndex, shardAdapters []ShardSearcher) {
		t.Helper()
		perShardIDs := make([][]uint64, numShards)
		perShardVecs := make([][][]float32, numShards)
		for i, id := range ids {
			s := dist.RouteShard(id)
			perShardIDs[s] = append(perShardIDs[s], id)
			perShardVecs[s] = append(perShardVecs[s], vecs[i])
		}
		var wg sync.WaitGroup
		errs := make([]error, numShards)
		for s := 0; s < numShards; s++ {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				errs[idx] = shardAdapters[idx].(*LocalShardAdapter).Index().InsertBatch(perShardIDs[idx], perShardVecs[idx])
			}(s)
		}
		wg.Wait()
		for s, err := range errs {
			if err != nil {
				t.Fatalf("shard %d InsertBatch: %v", s, err)
			}
		}
	}

	cases := []struct {
		name      string
		idxCfg    Config
		distCfg   DistributedConfig
		minRecall float64
	}{
		{
			name: "8Shards_SQ4_Pure_Sequential",
			idxCfg: Config{
				Dim: dim, Metric: MetricCosine, Quantization: QuantSQ4, KeepFloat32: false,
				M: 16, EfConstruction: 80, EfSearch: efSearch, InitialCapacity: numVecs/numShards + 256,
			},
			distCfg:   DistributedConfig{Routing: RoutingConsistentHash, ParallelWorkers: 0, DefaultEfSearch: efSearch},
			minRecall: 0.97,
		},
		{
			name: "8Shards_SQ4_Pure_Parallel8",
			idxCfg: Config{
				Dim: dim, Metric: MetricCosine, Quantization: QuantSQ4, KeepFloat32: false,
				M: 16, EfConstruction: 80, EfSearch: efSearch, InitialCapacity: numVecs/numShards + 256,
			},
			distCfg:   DistributedConfig{Routing: RoutingConsistentHash, ParallelWorkers: 8, DefaultEfSearch: efSearch},
			minRecall: 0.97,
		},
		{
			name: "8Shards_SQ4_F32_TwoPhaseRerank_Parallel8",
			idxCfg: Config{
				Dim: dim, Metric: MetricCosine, Quantization: QuantSQ4, KeepFloat32: true, RerankFactor: 4,
				M: 16, EfConstruction: 80, EfSearch: efSearch, InitialCapacity: numVecs/numShards + 256,
			},
			distCfg: DistributedConfig{
				Routing: RoutingConsistentHash, ParallelWorkers: 8, DefaultEfSearch: efSearch,
				TwoPhaseRerank: true, RerankFactor: 4,
			},
			minRecall: 0.995,
		},
		{
			name: "8Shards_SQ8_Pure_Parallel8",
			idxCfg: Config{
				Dim: dim, Metric: MetricCosine, Quantization: QuantSQ8, KeepFloat32: false,
				M: 16, EfConstruction: 80, EfSearch: efSearch, InitialCapacity: numVecs/numShards + 256,
			},
			distCfg:   DistributedConfig{Routing: RoutingConsistentHash, ParallelWorkers: 8, DefaultEfSearch: efSearch},
			minRecall: 0.985,
		},
		{
			name: "8Shards_SkewedRange_SQ4_F32_TwoPhase",
			idxCfg: Config{
				Dim: dim, Metric: MetricCosine, Quantization: QuantSQ4, KeepFloat32: true, RerankFactor: 4,
				M: 16, EfConstruction: 80, EfSearch: efSearch, InitialCapacity: numVecs/2 + 256,
			},
			// Heavily skewed range partition: shard 0 holds 40% of all docs!
			distCfg: DistributedConfig{
				Routing:         RoutingRange,
				RangeBounds:     []uint64{4001, 5001, 6001, 7001, 8001, 9001, 9501},
				ParallelWorkers: 8,
				DefaultEfSearch: efSearch,
				TwoPhaseRerank:  true,
				RerankFactor:    4,
			},
			minRecall: 0.99,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			shards := makeLocalShards(t, numShards, tc.idxCfg)
			dist, err := NewDistributedIndex(tc.distCfg, shards)
			if err != nil {
				t.Fatalf("NewDistributedIndex: %v", err)
			}
			defer dist.Close()

			buildParallel(t, dist, shards)
			if dist.Len() != numVecs {
				t.Fatalf("Len() = %d, want %d", dist.Len(), numVecs)
			}

			scratch := NewDistributedScratchFor(dist, k)
			var totalRecall float64
			for qi, q := range queries {
				got, err := dist.SearchInto(context.Background(), q, k, nil, scratch)
				if err != nil {
					t.Fatalf("SearchInto[%d]: %v", qi, err)
				}
				if len(got) != k {
					t.Fatalf("query %d len=%d, want %d", qi, len(got), k)
				}
				for i := 1; i < len(got); i++ {
					if got[i].Distance < got[i-1].Distance {
						t.Fatalf("query %d results unsorted: %+v", qi, got)
					}
				}
				totalRecall += computeRecallAtK(got, truth[qi])
			}
			avgRecall := totalRecall / float64(numQueries)
			t.Logf("%s: 8-shard 10K 1024D recall@10 = %.4f (lastMeta=%+v)", tc.name, avgRecall, scratch.LastMeta())
			if avgRecall < tc.minRecall {
				t.Fatalf("%s recall@10 = %.4f < %.4f", tc.name, avgRecall, tc.minRecall)
			}
		})
	}
}

func TestDistributedCrossShardDeduplication(t *testing.T) {
	const (
		numShards = 4
		dim       = 64
		k         = 10
	)
	ids, vecs, queries := makeDatasetWithQueries(400, 10, dim, 8, 0.25, 7771)

	shards := makeLocalShards(t, numShards, Config{
		Dim: dim, Metric: MetricCosine, Quantization: QuantSQ4, KeepFloat32: true,
		M: 12, EfConstruction: 48, EfSearch: 48,
	})
	dist, err := NewDistributedIndex(DistributedConfig{
		Routing:         RoutingConsistentHash,
		ParallelWorkers: 4,
		DefaultEfSearch: 48,
	}, shards)
	if err != nil {
		t.Fatalf("NewDistributedIndex: %v", err)
	}
	defer dist.Close()

	// Insert all docs normally via router.
	if err := dist.InsertBatch(ids, vecs); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}

	// Simulate an active shard split / migration overlap: duplicate EVERY doc from
	// shard 0 onto shard 1 as well, and also insert an exact-match copy of docID 1
	// onto shard 2 with zero distance to queries[0] while shard 0/1 have a noisier version.
	s0 := shards[0].(*LocalShardAdapter).Index()
	s1 := shards[1].(*LocalShardAdapter).Index()
	s2 := shards[2].(*LocalShardAdapter).Index()
	for i, id := range ids {
		if dist.RouteShard(id) == 0 {
			if err := s1.Insert(id, vecs[i]); err != nil {
				t.Fatalf("overlap insert to shard 1: %v", err)
			}
		}
	}
	// Put docID 999999 on BOTH shard 0 (farther) and shard 2 (exact match to queries[0]).
	if err := s0.Insert(999999, vecs[0]); err != nil {
		t.Fatalf("insert 999999 on shard 0: %v", err)
	}
	if err := s2.Insert(999999, queries[0]); err != nil {
		t.Fatalf("insert 999999 on shard 2: %v", err)
	}

	scratch := NewDistributedScratchFor(dist, k)
	totalDedup := 0
	for qi, q := range queries {
		got, err := dist.SearchInto(context.Background(), q, k, nil, scratch)
		if err != nil {
			t.Fatalf("SearchInto[%d]: %v", qi, err)
		}
		if len(got) != k {
			t.Fatalf("query %d got %d results, want %d", qi, len(got), k)
		}
		seen := make(map[uint64]bool, k)
		for _, r := range got {
			if seen[r.ID] {
				t.Fatalf("query %d returned duplicate docID %d: %+v", qi, r.ID, got)
			}
			seen[r.ID] = true
		}
		totalDedup += scratch.LastMeta().Deduplicated
		if qi == 0 {
			if got[0].ID != 999999 || got[0].Distance > 1e-4 {
				t.Fatalf("expected closest duplicate copy of docID 999999 at rank 0 (dist ~0), got %+v", got[0])
			}
		}
	}
	if totalDedup == 0 {
		t.Fatalf("expected cross-shard duplicates to be collapsed, got Deduplicated=0")
	}
}

func TestDistributedFilteredSearch(t *testing.T) {
	const (
		numShards = 8
		numVecs   = 1600
		dim       = 128
		k         = 10
	)
	ids, vecs, queries := makeBGEM3SemanticDataset(numVecs, 20, dim, 5151)

	shards := makeLocalShards(t, numShards, Config{
		Dim: dim, Metric: MetricCosine, Quantization: QuantSQ4, KeepFloat32: true,
		M: 16, EfConstruction: 80, EfSearch: 64,
	})
	dist, err := NewDistributedIndex(DistributedConfig{
		Routing:         RoutingConsistentHash,
		ParallelWorkers: 8,
		DefaultEfSearch: 64,
		TwoPhaseRerank:  true,
		RerankFactor:    4,
	}, shards)
	if err != nil {
		t.Fatalf("NewDistributedIndex: %v", err)
	}
	defer dist.Close()

	if err := dist.InsertBatch(ids, vecs); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}

	pred10 := func(docID uint64) bool { return docID%10 == 3 }
	scratch := NewDistributedScratchFor(dist, k)
	var totalRecall float64
	for qi, q := range queries {
		got, err := dist.SearchInto(context.Background(), q, k, pred10, scratch)
		if err != nil {
			t.Fatalf("SearchInto[%d]: %v", qi, err)
		}
		if len(got) != k {
			t.Fatalf("query %d got %d results, want %d", qi, len(got), k)
		}
		for _, r := range got {
			if !pred10(r.ID) {
				t.Fatalf("filtered distributed search leaked non-matching docID %d", r.ID)
			}
		}
		truth := bruteForceTopK(MetricCosine, ids, vecs, q, k, pred10)
		totalRecall += computeRecallAtK(got, truth)
	}
	avgRecall := totalRecall / float64(len(queries))
	if avgRecall < 0.96 {
		t.Fatalf("filtered distributed recall@10 = %.4f < 0.96", avgRecall)
	}

	// 0% selectivity returns empty cleanly.
	gotNone, err := dist.SearchInto(context.Background(), queries[0], k, func(uint64) bool { return false }, scratch)
	if err != nil || len(gotNone) != 0 {
		t.Fatalf("0%% filter got (%v, %v), want empty nil", gotNone, err)
	}
}

type failingShardWrapper struct {
	ShardSearcher
	failPhase1  error
	failPhase2  error
	coarseCalls atomic.Int64
	exactCalls  atomic.Int64
	exactDocs   atomic.Int64
}

func (f *failingShardWrapper) SearchShardInto(ctx context.Context, query []float32, k, ef int, filter func(uint64) bool, scratch *SearchScratch, dst []SearchResult) ([]SearchResult, error) {
	if f.failPhase1 != nil {
		return dst[:0], f.failPhase1
	}
	return f.ShardSearcher.SearchShardInto(ctx, query, k, ef, filter, scratch, dst)
}

func (f *failingShardWrapper) SearchCoarseInto(ctx context.Context, query []float32, k, ef int, filter func(uint64) bool, scratch *SearchScratch, dst []SearchResult) ([]SearchResult, error) {
	f.coarseCalls.Add(1)
	if f.failPhase1 != nil {
		return dst[:0], f.failPhase1
	}
	return f.ShardSearcher.(ShardExactScorer).SearchCoarseInto(ctx, query, k, ef, filter, scratch, dst)
}

func (f *failingShardWrapper) ScoreExactBatch(ctx context.Context, query []float32, docIDs []uint64, scratch *SearchScratch, outDists []float32, outFound []bool) error {
	f.exactCalls.Add(1)
	f.exactDocs.Add(int64(len(docIDs)))
	if f.failPhase2 != nil {
		return f.failPhase2
	}
	return f.ShardSearcher.(ShardExactScorer).ScoreExactBatch(ctx, query, docIDs, scratch, outDists, outFound)
}

func TestDistributedPartialShardFailureAndTwoPhaseAccounting(t *testing.T) {
	const (
		numShards = 8
		numVecs   = 800
		dim       = 64
		k         = 10
	)
	ids, vecs, queries := makeDatasetWithQueries(numVecs, 5, dim, 8, 0.25, 9191)

	base := makeLocalShards(t, numShards, Config{
		Dim: dim, Metric: MetricCosine, Quantization: QuantSQ4, KeepFloat32: true, RerankFactor: 4,
		M: 12, EfConstruction: 48, EfSearch: 48,
	})
	wrapped := make([]ShardSearcher, numShards)
	wrappers := make([]*failingShardWrapper, numShards)
	for i := 0; i < numShards; i++ {
		w := &failingShardWrapper{ShardSearcher: base[i]}
		wrappers[i] = w
		wrapped[i] = w
	}

	// Populate base shards using consistent hash routing.
	initDist, err := NewDistributedIndex(DistributedConfig{Routing: RoutingConsistentHash}, base)
	if err != nil {
		t.Fatalf("NewDistributedIndex: %v", err)
	}
	if err := initDist.InsertBatch(ids, vecs); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}
	initDist.Close()

	// 1. Healthy 2-phase distributed F32 rerank: verify Phase 2 scores <= k*RerankFactor total docs across all 8 shards!
	distTwoPhase, err := NewDistributedIndex(DistributedConfig{
		Routing:         RoutingConsistentHash,
		ParallelWorkers: 8,
		DefaultEfSearch: 48,
		TwoPhaseRerank:  true,
		RerankFactor:    4,
	}, wrapped)
	if err != nil {
		t.Fatalf("NewDistributedIndex(twoPhase): %v", err)
	}
	defer distTwoPhase.Close()

	res, meta, err := distTwoPhase.Search(context.Background(), queries[0], k, nil)
	if err != nil {
		t.Fatalf("two-phase Search: %v", err)
	}
	if len(res) != k || meta.Partial || meta.SucceededShards != numShards {
		t.Fatalf("unexpected healthy two-phase result: len=%d meta=%+v", len(res), meta)
	}
	var totalCoarse, totalExactDocs int64
	for _, w := range wrappers {
		totalCoarse += w.coarseCalls.Load()
		totalExactDocs += w.exactDocs.Load()
	}
	if totalCoarse != numShards {
		t.Fatalf("Phase-1 coarse calls = %d, want %d", totalCoarse, numShards)
	}
	if totalExactDocs == 0 || totalExactDocs > int64(k*4) {
		t.Fatalf("Phase-2 exact F32 docs scored = %d, want in (0, %d]", totalExactDocs, k*4)
	}
	if meta.RerankCandidates != int(totalExactDocs) {
		t.Fatalf("meta.RerankCandidates = %d, want %d", meta.RerankCandidates, totalExactDocs)
	}

	// 2. Fail 2 shards (1 timeout, 1 RPC error): strict mode MUST fail.
	errTimeout := context.DeadlineExceeded
	errRPC := errors.New("rpc shard unavailable")
	wrappers[2].failPhase1 = errTimeout
	wrappers[5].failPhase1 = errRPC

	if _, _, err := distTwoPhase.Search(context.Background(), queries[0], k, nil); err == nil {
		t.Fatalf("strict mode succeeded despite 2 failed shards")
	}

	// 3. Degraded mode (AllowPartialShards: true): succeeds with PartialResult metadata.
	distPartial, err := NewDistributedIndex(DistributedConfig{
		Routing:            RoutingConsistentHash,
		ParallelWorkers:    8,
		DefaultEfSearch:    48,
		AllowPartialShards: true,
		TwoPhaseRerank:     true,
		RerankFactor:       4,
	}, wrapped)
	if err != nil {
		t.Fatalf("NewDistributedIndex(partial): %v", err)
	}
	defer distPartial.Close()

	resP, metaP, err := distPartial.Search(context.Background(), queries[0], k, nil)
	if err != nil {
		t.Fatalf("AllowPartialShards search failed: %v", err)
	}
	if len(resP) != k {
		t.Fatalf("partial search len = %d, want %d", len(resP), k)
	}
	if !metaP.Partial || metaP.TotalShards != 8 || metaP.SucceededShards != 6 || metaP.FailedShards != 2 || len(metaP.Errors) != 2 {
		t.Fatalf("unexpected PartialResult metadata: %+v", metaP)
	}

	// 4. Phase-2 partial failure fallback: clear Phase-1 failures, inject Phase-2 failure on shard 0.
	wrappers[2].failPhase1 = nil
	wrappers[5].failPhase1 = nil
	wrappers[0].failPhase2 = errors.New("phase-2 F32 fetch timeout")
	resP2, metaP2, err := distPartial.Search(context.Background(), queries[0], k, nil)
	if err != nil || len(resP2) != k {
		t.Fatalf("Phase-2 partial fallback failed: len=%d err=%v", len(resP2), err)
	}
	if wrappers[0].exactCalls.Load() > 0 && !metaP2.Partial && len(metaP2.Errors) > 0 {
		t.Fatalf("expected Partial=true when Phase-2 error recorded: %+v", metaP2)
	}
	wrappers[0].failPhase2 = nil

	// 5. All shards failing MUST still return ErrAllShardsFail even with AllowPartialShards: true.
	for _, w := range wrappers {
		w.failPhase1 = errRPC
	}
	_, metaAllFail, err := distPartial.Search(context.Background(), queries[0], k, nil)
	if !errors.Is(err, ErrAllShardsFail) {
		t.Fatalf("all shards failing err = %v, want ErrAllShardsFail", err)
	}
	if metaAllFail.SucceededShards != 0 || metaAllFail.FailedShards != numShards {
		t.Fatalf("all-fail meta = %+v", metaAllFail)
	}
}

func TestZeroAllocDistributedSearch(t *testing.T) {
	if raceDetectorEnabled {
		t.Skip("skipping zero-alloc assertions under -race")
	}

	const (
		numShards = 8
		numVecs   = 800
		dim       = 128
		k         = 10
		ef        = 48
	)
	ids, vecs, queries := makeDatasetWithQueries(numVecs, 4, dim, 12, 0.25, 3333)
	query := queries[0]
	ctx := context.Background()
	filterFn := func(docID uint64) bool { return docID%3 == 0 }

	cases := []struct {
		name    string
		idxCfg  Config
		distCfg DistributedConfig
		filter  func(uint64) bool
		overlap bool
	}{
		{
			name:    "Seq_8Shards_SQ4_Pure",
			idxCfg:  Config{Dim: dim, Metric: MetricCosine, Quantization: QuantSQ4, KeepFloat32: false, M: 16, EfConstruction: 64, EfSearch: ef},
			distCfg: DistributedConfig{Routing: RoutingConsistentHash, ParallelWorkers: 0, DefaultEfSearch: ef},
		},
		{
			name:    "Seq_8Shards_SQ4_Filtered",
			idxCfg:  Config{Dim: dim, Metric: MetricCosine, Quantization: QuantSQ4, KeepFloat32: false, M: 16, EfConstruction: 64, EfSearch: ef},
			distCfg: DistributedConfig{Routing: RoutingConsistentHash, ParallelWorkers: 0, DefaultEfSearch: ef},
			filter:  filterFn,
		},
		{
			name:    "Seq_8Shards_SQ4_F32_TwoPhaseRerank",
			idxCfg:  Config{Dim: dim, Metric: MetricCosine, Quantization: QuantSQ4, KeepFloat32: true, RerankFactor: 4, M: 16, EfConstruction: 64, EfSearch: ef},
			distCfg: DistributedConfig{Routing: RoutingConsistentHash, ParallelWorkers: 0, DefaultEfSearch: ef, TwoPhaseRerank: true, RerankFactor: 4},
		},
		{
			name:    "Seq_8Shards_CrossShardDedup",
			idxCfg:  Config{Dim: dim, Metric: MetricCosine, Quantization: QuantSQ4, KeepFloat32: false, M: 16, EfConstruction: 64, EfSearch: ef},
			distCfg: DistributedConfig{Routing: RoutingConsistentHash, ParallelWorkers: 0, DefaultEfSearch: ef},
			overlap: true,
		},
		{
			name:    "Parallel8_8Shards_SQ4_Pure",
			idxCfg:  Config{Dim: dim, Metric: MetricCosine, Quantization: QuantSQ4, KeepFloat32: false, M: 16, EfConstruction: 64, EfSearch: ef},
			distCfg: DistributedConfig{Routing: RoutingConsistentHash, ParallelWorkers: 8, DefaultEfSearch: ef},
		},
		{
			name:    "Parallel8_8Shards_SQ4_F32_TwoPhaseRerank",
			idxCfg:  Config{Dim: dim, Metric: MetricCosine, Quantization: QuantSQ4, KeepFloat32: true, RerankFactor: 4, M: 16, EfConstruction: 64, EfSearch: ef},
			distCfg: DistributedConfig{Routing: RoutingConsistentHash, ParallelWorkers: 8, DefaultEfSearch: ef, TwoPhaseRerank: true, RerankFactor: 4},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			shards := makeLocalShards(t, numShards, tc.idxCfg)
			dist, err := NewDistributedIndex(tc.distCfg, shards)
			if err != nil {
				t.Fatalf("NewDistributedIndex: %v", err)
			}
			defer dist.Close()

			if err := dist.InsertBatch(ids, vecs); err != nil {
				t.Fatalf("InsertBatch: %v", err)
			}
			if tc.overlap {
				// Duplicate shard 0 docs onto shard 1 to exercise zero-alloc dedup path.
				s1 := shards[1].(*LocalShardAdapter).Index()
				for i, id := range ids {
					if dist.RouteShard(id) == 0 {
						_ = s1.Insert(id, vecs[i])
					}
				}
			}

			scratch := NewDistributedScratchFor(dist, k)
			// Warm up all scratch buffers and worker goroutines.
			for w := 0; w < 5; w++ {
				res, err := dist.SearchInto(ctx, query, k, tc.filter, scratch)
				if err != nil || len(res) != k {
					t.Fatalf("warmup SearchInto: len=%d err=%v", len(res), err)
				}
			}

			allocs := testing.AllocsPerRun(100, func() {
				res, err := dist.SearchInto(ctx, query, k, tc.filter, scratch)
				if err != nil || len(res) != k {
					t.Fatalf("SearchInto: len=%d err=%v", len(res), err)
				}
			})
			if allocs != 0 {
				t.Fatalf("%s allocated %v allocs/op, want 0", tc.name, allocs)
			}
		})
	}

	// Verify RouteShard is 0 allocs/op.
	shards := makeLocalShards(t, numShards, Config{Dim: 8})
	distCH, _ := NewDistributedIndex(DistributedConfig{Routing: RoutingConsistentHash}, shards)
	defer distCH.Close()
	var sink int
	if allocs := testing.AllocsPerRun(100, func() { sink += distCH.RouteShard(123456789) }); allocs != 0 {
		t.Fatalf("RouteShard(CH) allocated %v allocs/op, want 0", allocs)
	}
	_ = sink
}

func TestDistributedConcurrentReadWriteCloseRace(t *testing.T) {
	const (
		numShards = 4
		dim       = 64
		initial   = 200
	)
	ids, vecs, queries := makeDatasetWithQueries(initial+200, 12, dim, 8, 0.25, 4444)

	shards := makeLocalShards(t, numShards, Config{
		Dim: dim, Metric: MetricCosine, Quantization: QuantSQ4, KeepFloat32: true, RerankFactor: 4,
		M: 12, EfConstruction: 48, EfSearch: 32,
	})
	dist, err := NewDistributedIndex(DistributedConfig{
		Routing:         RoutingConsistentHash,
		ParallelWorkers: 4,
		DefaultEfSearch: 32,
		TwoPhaseRerank:  true,
		RerankFactor:    4,
	}, shards)
	if err != nil {
		t.Fatalf("NewDistributedIndex: %v", err)
	}
	if err := dist.InsertBatch(ids[:initial], vecs[:initial]); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}

	var stop atomic.Bool
	var readerWG sync.WaitGroup
	var writerWG sync.WaitGroup

	for r := 0; r < 4; r++ {
		readerWG.Add(1)
		go func(worker int) {
			defer readerWG.Done()
			scratch := NewDistributedScratchFor(dist, 10)
			for i := 0; !stop.Load() || i < 15; i++ {
				q := queries[(worker+i)%len(queries)]
				var filter func(uint64) bool
				if i%2 == 1 {
					filter = func(id uint64) bool { return id%2 == 0 }
				}
				res, err := dist.SearchInto(context.Background(), q, 10, filter, scratch)
				if err != nil {
					t.Errorf("reader %d SearchInto: %v", worker, err)
					return
				}
				for j := 1; j < len(res); j++ {
					if res[j].Distance < res[j-1].Distance || math.IsNaN(float64(res[j].Distance)) {
						t.Errorf("reader %d invalid ordering: %+v", worker, res)
						return
					}
				}
			}
		}(r)
	}

	for w := 0; w < 2; w++ {
		writerWG.Add(1)
		go func(worker int) {
			defer writerWG.Done()
			start := initial + worker*100
			for i := 0; i < 100; i++ {
				if err := dist.Insert(ids[start+i], vecs[start+i]); err != nil {
					t.Errorf("writer %d Insert: %v", worker, err)
					return
				}
				if i%7 == 0 {
					if _, err := dist.Delete(ids[worker*50+i/7]); err != nil {
						t.Errorf("writer %d Delete: %v", worker, err)
						return
					}
				}
			}
		}(w)
	}

	writerWG.Wait()
	stop.Store(true)
	readerWG.Wait()

	// Closing must be idempotent and allow safe fallback sequential reads afterward.
	if err := dist.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err := dist.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
	res, _, err := dist.Search(context.Background(), queries[0], 5, nil)
	if err != nil || len(res) != 5 {
		t.Fatalf("Search after Close = (len=%d, err=%v), want (5, nil)", len(res), err)
	}
}
