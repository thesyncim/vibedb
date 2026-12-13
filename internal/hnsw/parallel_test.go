package hnsw

import (
	"bytes"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"testing"
	"time"
)

// parallelTestConfigs covers every metric and every quantization mode
// (F32, SQ8/SQ4 with and without the float32 rerank slab).
func parallelTestConfigs(dim int) []struct {
	name string
	cfg  Config
} {
	type tc = struct {
		name string
		cfg  Config
	}
	var out []tc
	for _, m := range []Metric{MetricCosine, MetricL2, MetricInnerProduct} {
		for _, q := range []struct {
			name  string
			quant Quantization
			keep  bool
		}{
			{"F32", QuantNone, true},
			{"SQ8_Rerank", QuantSQ8, true},
			{"SQ8_Pure", QuantSQ8, false},
			{"SQ4_Rerank", QuantSQ4, true},
			{"SQ4_Pure", QuantSQ4, false},
		} {
			out = append(out, tc{
				name: m.String() + "_" + q.name,
				cfg:  Config{Dim: dim, Metric: m, Quantization: q.quant, KeepFloat32: q.keep, M: 12, EfConstruction: 64, EfSearch: 64},
			})
		}
	}
	return out
}

func mustNew(t testing.TB, cfg Config) *Index {
	t.Helper()
	idx, err := New(cfg)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return idx
}

func serializeIndex(t testing.TB, idx *Index) []byte {
	t.Helper()
	var buf bytes.Buffer
	if _, err := idx.WriteTo(&buf); err != nil {
		t.Fatalf("WriteTo: %v", err)
	}
	return buf.Bytes()
}

// TestParallelBuildOneWorkerIdenticalToSerial checks that the parallel code
// path with a single worker produces a byte-identical persisted index (same
// levels, PRNG state, graph, vectors, docIDs and tombstones) as the serial
// InsertBatch/Insert path, across multiple batches, upserts and duplicates.
func TestParallelBuildOneWorkerIdenticalToSerial(t *testing.T) {
	const dim = 24
	n := 900
	if raceDetectorEnabled {
		n = 400
	}
	ids, vecs, _ := makeDatasetWithQueries(n, 0, dim, 9, 0.4, 77)
	// Batch 3 upserts existing docIDs and repeats one docID within the batch.
	upIDs := []uint64{ids[3], ids[10], 999001, ids[10], 999002}
	upVecs := [][]float32{vecs[50], vecs[51], vecs[52], vecs[53], vecs[54]}

	for _, tc := range parallelTestConfigs(dim) {
		t.Run(tc.name, func(t *testing.T) {
			serial := mustNew(t, tc.cfg)
			par := mustNew(t, tc.cfg)
			b := par.NewParallelBuilder(1)
			cut := n / 3
			if err := serial.InsertBatch(ids[:cut], vecs[:cut]); err != nil {
				t.Fatal(err)
			}
			if err := b.InsertBatch(ids[:cut], vecs[:cut]); err != nil {
				t.Fatal(err)
			}
			for i := cut; i < n; i++ {
				if err := serial.Insert(ids[i], vecs[i]); err != nil {
					t.Fatal(err)
				}
			}
			if err := b.InsertBatch(ids[cut:], vecs[cut:]); err != nil {
				t.Fatal(err)
			}
			if err := serial.InsertBatch(upIDs, upVecs); err != nil {
				t.Fatal(err)
			}
			if err := b.InsertBatch(upIDs, upVecs); err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(serializeIndex(t, serial), serializeIndex(t, par)) {
				t.Fatalf("one-worker parallel build differs from serial build")
			}
			if serial.Len() != par.Len() || par.Stats().DeletedNodes != 3 {
				t.Fatalf("live/deleted mismatch: serial=%+v parallel=%+v", serial.Stats(), par.Stats())
			}
		})
	}
}

// recallOf returns the mean recall@k of idx over queries against brute force.
func recallOf(t testing.TB, idx *Index, metric Metric, ids []uint64, vecs, queries [][]float32, k, ef int) float64 {
	t.Helper()
	return recallAgainst(t, idx, queries, exactTopK(metric, ids, vecs, queries, k), k, ef)
}

// exactTopK returns the brute-force top-k of every query. A recall test
// computes it once per data set and metric and reuses it for every index
// built from that data, so a larger query set costs searches, not scans.
func exactTopK(metric Metric, ids []uint64, vecs, queries [][]float32, k int) [][]SearchResult {
	truth := make([][]SearchResult, len(queries))
	for i, q := range queries {
		truth[i] = slices.Clone(bruteForceTopK(metric, ids, vecs, q, k, nil))
	}
	return truth
}

// recallAgainst returns the mean recall@k of idx over queries against truth.
func recallAgainst(t testing.TB, idx *Index, queries [][]float32, truth [][]SearchResult, k, ef int) float64 {
	t.Helper()
	var total float64
	for i, q := range queries {
		got, err := idx.Search(q, k, ef)
		if err != nil {
			t.Fatalf("Search: %v", err)
		}
		total += computeRecallAtK(got, truth[i])
	}
	return total / float64(len(queries))
}

// parallelRecallQueries is the size of the query set the serial-vs-parallel
// recall comparisons use. Two graphs of the same quality built from the same
// vectors disagree on a small query set by far more than any real defect:
// over 100 queries, twelve serial insertion orders of the cluster-contiguous
// 64-dim set measured recall@10 from 0.914 to 0.953, and a parallel build
// that averages the serial mean landed at 0.902-0.915 on those 100 queries
// while measuring 0.923-0.928 on 2,000 (serial orders: 0.920-0.935). The
// comparison therefore uses enough queries that the measurement, not the
// sample, decides it.
func parallelRecallQueries() int {
	if raceDetectorEnabled {
		return 400
	}
	return 2000
}

// parallelRecallWorkers are the worker counts the recall comparisons build
// with: fewer than, about as many as, and several times more workers than a
// CI runner has cores. The counts are fixed rather than derived from
// runtime.NumCPU because the size of the serially linked seed, and with it the
// link order, depends on the worker count; with a fixed list a result does
// not depend on how many cores the machine running the test has.
func parallelRecallWorkers() []int {
	if raceDetectorEnabled {
		return []int{4, 11}
	}
	return []int{4, 11, 35}
}

// parallelRecallMargin is the largest recall@10 shortfall tolerated between
// a parallel build and the serial baseline (serialRecallBaseline) of the same
// data. HNSW recall depends on insertion order, and a parallel build links in
// a seeded pseudo-random order, so a single serial order is not a meaningful
// reference; the baseline is the worst of five serial orders. Over the query
// sets above, 738 parallel-vs-baseline comparisons (three runs of both recall
// tests at GOMAXPROCS 4 and 16, and three under the race detector) fell short
// of that worst serial order by at most 0.003; the margin is about three times
// that. A lost-update bug is far outside it: with one in four back-links to
// full neighbor lists dropped during a parallel build, all 27 comparisons
// fell short by 0.15-0.26.
const parallelRecallMargin = 0.010

// serialRecallBaseline returns the lowest recall@k among serial builds of the
// same (id, vector) pairs in input order and four seeded shuffles.
func serialRecallBaseline(t testing.TB, cfg Config, ids []uint64, vecs, queries [][]float32, truth [][]SearchResult, k int) float64 {
	t.Helper()
	worst := 2.0
	const orders = 5
	for o := 0; o < orders; o++ {
		oids, ovecs := ids, vecs
		if o > 0 {
			oids = append([]uint64(nil), ids...)
			ovecs = append([][]float32(nil), vecs...)
			rand.New(rand.NewSource(int64(o))).Shuffle(len(oids), func(i, j int) {
				oids[i], oids[j] = oids[j], oids[i]
				ovecs[i], ovecs[j] = ovecs[j], ovecs[i]
			})
		}
		idx := mustNew(t, cfg)
		if err := idx.InsertBatch(oids, ovecs); err != nil {
			t.Fatal(err)
		}
		worst = min(worst, recallAgainst(t, idx, queries, truth, k, k))
	}
	return worst
}

// TestParallelBuildRecallMatchesSerial builds the same clustered data set
// serially and in parallel with 1, 4 and more-than-CPU workers for every
// metric and quantization mode, and checks recall@10 against brute force.
func TestParallelBuildRecallMatchesSerial(t *testing.T) {
	const k = 10
	dim, n, nq := 64, 5000, parallelRecallQueries()
	workerCounts := append([]int{1}, parallelRecallWorkers()...)
	if raceDetectorEnabled {
		// Keep -race runs bounded; one worker is covered bit-for-bit by
		// TestParallelBuildOneWorkerIdenticalToSerial.
		dim, n = 32, 1000
		workerCounts = workerCounts[1:]
	}
	// Overlapping clusters (noise norm ~1.1 around unit centers) and a lean
	// graph (M=8, efConstruction=40) searched at ef=k keep recall well below
	// 1, so graph-quality differences show up instead of saturating.
	ids, vecs, queries := makeDatasetWithQueries(n, nq, dim, 50, 1.1, 4242)
	truth := map[Metric][][]SearchResult{}

	for _, tc := range parallelTestConfigs(dim) {
		tc.cfg.M, tc.cfg.EfConstruction = 8, 40
		if truth[tc.cfg.Metric] == nil {
			truth[tc.cfg.Metric] = exactTopK(tc.cfg.Metric, ids, vecs, queries, k)
		}
		exact := truth[tc.cfg.Metric]
		t.Run(tc.name, func(t *testing.T) {
			base := serialRecallBaseline(t, tc.cfg, ids, vecs, queries, exact, k)
			for _, w := range workerCounts {
				par := mustNew(t, tc.cfg)
				if err := par.InsertBatchParallel(ids, vecs, w); err != nil {
					t.Fatal(err)
				}
				got := recallAgainst(t, par, queries, exact, k, k)
				t.Logf("workers=%d recall@10 parallel=%.4f serial=%.4f", w, got, base)
				if got < base-parallelRecallMargin {
					t.Fatalf("workers=%d recall@10 %.4f < serial %.4f - %.3f", w, got, base, parallelRecallMargin)
				}
				checkGraphInvariants(t, par)
			}
		})
	}
}

// TestParallelBuildRecallClusterContiguousOrder is the adversarial insertion
// order for a parallel build: the generators above interleave clusters
// (vector i belongs to cluster i % clusters), so concurrently linked nodes are
// rarely near each other. Here each cluster's vectors are adjacent, as
// near-duplicate rows often are in a table scan, so the up to workers-1 nodes
// a concurrent insert cannot see are exactly its nearest neighbours.
func TestParallelBuildRecallClusterContiguousOrder(t *testing.T) {
	const k, clusters = 10, 50
	dim, n, nq := 64, 5000, parallelRecallQueries()
	if raceDetectorEnabled {
		dim, n = 32, 1000
	}
	_, mixed, queries := makeDatasetWithQueries(n, nq, dim, clusters, 1.1, 4242)
	vecs := make([][]float32, 0, n)
	for c := 0; c < clusters; c++ {
		for i := c; i < n; i += clusters {
			vecs = append(vecs, mixed[i])
		}
	}
	ids := make([]uint64, n)
	for i := range ids {
		ids[i] = uint64(i + 1)
	}
	truth := map[Metric][][]SearchResult{}
	for _, tc := range parallelTestConfigs(dim) {
		if tc.cfg.Quantization == QuantSQ4 && tc.cfg.KeepFloat32 {
			continue // SQ4 traversal is covered by SQ4_Pure; keep runtime bounded
		}
		tc.cfg.M, tc.cfg.EfConstruction = 8, 40
		if truth[tc.cfg.Metric] == nil {
			truth[tc.cfg.Metric] = exactTopK(tc.cfg.Metric, ids, vecs, queries, k)
		}
		exact := truth[tc.cfg.Metric]
		t.Run(tc.name, func(t *testing.T) {
			base := serialRecallBaseline(t, tc.cfg, ids, vecs, queries, exact, k)
			for _, w := range parallelRecallWorkers() {
				par := mustNew(t, tc.cfg)
				if err := par.InsertBatchParallel(ids, vecs, w); err != nil {
					t.Fatal(err)
				}
				got := recallAgainst(t, par, queries, exact, k, k)
				t.Logf("workers=%d recall@10 parallel=%.4f serial=%.4f", w, got, base)
				if got < base-parallelRecallMargin {
					t.Fatalf("workers=%d recall@10 %.4f < serial %.4f - %.3f", w, got, base, parallelRecallMargin)
				}
			}
		})
	}
}

// TestParallelBuildRecall1024DSQLDefault checks the configuration CREATE INDEX
// ... USING hnsw uses by default (cosine, SQ8 + float32 rerank, M=16,
// efConstruction=100) on 1024-dim semantic-style embeddings.
func TestParallelBuildRecall1024DSQLDefault(t *testing.T) {
	if raceDetectorEnabled {
		t.Skip("1024-dim recall check is too slow under -race; covered at small dim")
	}
	const dim, n, nq, k = 1024, 3000, 40, 10
	ids, vecs, queries := makeBGEM3SemanticDataset(n, nq, dim, 515)
	cfg := Config{Dim: dim, Metric: MetricCosine, Quantization: QuantSQ8, KeepFloat32: true, InitialCapacity: n}
	serial := mustNew(t, cfg)
	if err := serial.InsertBatch(ids, vecs); err != nil {
		t.Fatal(err)
	}
	base := recallOf(t, serial, cfg.Metric, ids, vecs, queries, k, k)
	par := mustNew(t, cfg)
	if err := par.InsertBatchParallel(ids, vecs, 0); err != nil {
		t.Fatal(err)
	}
	got := recallOf(t, par, cfg.Metric, ids, vecs, queries, k, k)
	t.Logf("recall@10 parallel(GOMAXPROCS=%d)=%.4f serial=%.4f", runtime.GOMAXPROCS(0), got, base)
	if got < base-parallelRecallMargin {
		t.Fatalf("recall@10 %.4f < serial %.4f - %.3f", got, base, parallelRecallMargin)
	}
}

// graphReachableL0 counts nodes reachable at layer 0 from the entry point.
func graphReachableL0(idx *Index) int {
	if idx.entryPoint < 0 {
		return 0
	}
	seen := make([]bool, idx.store.count)
	stack := []uint32{uint32(idx.entryPoint)}
	seen[idx.entryPoint] = true
	count := 0
	for len(stack) > 0 {
		u := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		count++
		for _, v := range idx.neighborsAt(u, 0) {
			if !seen[v] {
				seen[v] = true
				stack = append(stack, v)
			}
		}
	}
	return count
}

// checkGraphInvariants verifies structural invariants a torn or lost
// neighbor-list update would break: every neighbor id is a valid node, no
// self-links, no duplicates within a list, degrees within their layer bounds,
// upper-layer neighbors exist at that layer, and the entry point sits at the
// maximum level. It finishes with a save/LoadFromFile round trip, whose strict
// validator rejects the same corruptions independently.
func checkGraphInvariants(t testing.TB, idx *Index) {
	t.Helper()
	idx.mu.RLock()
	n := idx.store.count
	if n == 0 {
		idx.mu.RUnlock()
		return
	}
	maxLv := 0
	seen := make(map[uint32]struct{}, idx.maxM0)
	for u := 0; u < n; u++ {
		lv := int(idx.nodeLevels[u])
		if lv > maxLv {
			maxLv = lv
		}
		for l := 0; l <= lv; l++ {
			nbrs := idx.neighborsAt(uint32(u), l)
			if len(nbrs) > idx.layerMaxDegree(l) {
				t.Fatalf("node %d layer %d degree %d > %d", u, l, len(nbrs), idx.layerMaxDegree(l))
			}
			clear(seen)
			for _, v := range nbrs {
				if int(v) >= n {
					t.Fatalf("node %d layer %d neighbor %d out of range %d", u, l, v, n)
				}
				if int(v) == u {
					t.Fatalf("node %d layer %d self-link", u, l)
				}
				if int(idx.nodeLevels[v]) < l {
					t.Fatalf("node %d layer %d neighbor %d has level %d", u, l, v, idx.nodeLevels[v])
				}
				if _, dup := seen[v]; dup {
					t.Fatalf("node %d layer %d duplicate neighbor %d", u, l, v)
				}
				seen[v] = struct{}{}
			}
		}
	}
	if int(idx.maxLevel) != maxLv || int(idx.nodeLevels[idx.entryPoint]) != maxLv {
		t.Fatalf("entry point %d level %d, maxLevel %d, observed max %d", idx.entryPoint, idx.nodeLevels[idx.entryPoint], idx.maxLevel, maxLv)
	}
	idx.mu.RUnlock()

	data := serializeIndex(t, idx)
	if _, err := ReadFrom(bytes.NewReader(data)); err != nil {
		t.Fatalf("reload of built index failed validation: %v", err)
	}
}

// TestParallelBuildStressGraphInvariants hammers the per-node locking with
// many workers, a tiny M (so almost every back-link prunes a full list) and
// low dimension (so distance work is short and contention high), over several
// batches through one builder. Besides the structural invariants it checks
// layer-0 reachability from the entry point: pruning can legitimately orphan
// a node in any HNSW build (serial included), so the check compares the
// parallel build's unreachable count with the serial build's on the same data
// instead of demanding zero.
func TestParallelBuildStressGraphInvariants(t *testing.T) {
	const dim = 8
	n, batches := 6000, 4
	if raceDetectorEnabled {
		n = 2400
	}
	ids, vecs, _ := makeDatasetWithQueries(n, 0, dim, 12, 0.6, 9)
	for _, quant := range []Quantization{QuantNone, QuantSQ8, QuantSQ4} {
		t.Run(quant.String(), func(t *testing.T) {
			cfg := Config{Dim: dim, Metric: MetricL2, Quantization: quant, M: 3, EfConstruction: 16}
			serial := mustNew(t, cfg)
			if err := serial.InsertBatch(ids, vecs); err != nil {
				t.Fatal(err)
			}
			serialUnreach := n - graphReachableL0(serial)
			for round := 0; round < 3; round++ {
				par := mustNew(t, cfg)
				b := par.NewParallelBuilder(4*runtime.NumCPU() + 1)
				per := n / batches
				for i := 0; i < n; i += per {
					end := min(i+per, n)
					if err := b.InsertBatch(ids[i:end], vecs[i:end]); err != nil {
						t.Fatal(err)
					}
				}
				checkGraphInvariants(t, par)
				unreach := n - graphReachableL0(par)
				t.Logf("round %d: unreachable at layer 0 parallel=%d serial=%d", round, unreach, serialUnreach)
				if limit := serialUnreach + n/200 + 5; unreach > limit {
					t.Fatalf("parallel build left %d nodes unreachable at layer 0 (serial %d, limit %d)", unreach, serialUnreach, limit)
				}
			}
		})
	}
}

// TestParallelBuildPersistRoundTrip saves a parallel-built index (with
// tombstones from upserts), reloads it, and checks the reloaded index answers
// every query exactly like the in-memory one, and that levels match the
// serial build of the same input.
func TestParallelBuildPersistRoundTrip(t *testing.T) {
	const dim, k = 48, 10
	n := 2000
	if raceDetectorEnabled {
		n = 800
	}
	// Upserts get fresh vectors: reusing indexed vectors would create exact
	// distance ties, whose order at the k boundary legitimately depends on
	// traversal order (which reloading changes by sorting neighbor lists).
	ids, all, queries := makeDatasetWithQueries(n+n/10, 20, dim, 16, 0.4, 2718)
	ids, vecs, upVecs := ids[:n], all[:n], all[n:]
	dir := t.TempDir()
	for _, tc := range parallelTestConfigs(dim) {
		t.Run(tc.name, func(t *testing.T) {
			par := mustNew(t, tc.cfg)
			b := par.NewParallelBuilder(8)
			if err := b.InsertBatch(ids, vecs); err != nil {
				t.Fatal(err)
			}
			if err := b.InsertBatch(ids[:n/10], upVecs); err != nil { // upserts
				t.Fatal(err)
			}
			serial := mustNew(t, tc.cfg)
			if err := serial.InsertBatch(ids, vecs); err != nil {
				t.Fatal(err)
			}
			if err := serial.InsertBatch(ids[:n/10], upVecs); err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(serial.nodeLevels, par.nodeLevels) || serial.rngState != par.rngState {
				t.Fatalf("parallel level assignment differs from serial")
			}

			path := filepath.Join(dir, tc.name+".vhnsw")
			if err := par.SaveToFileWithOptions(path, SaveOptions{CompressLZ4: true}); err != nil {
				t.Fatal(err)
			}
			loaded, err := LoadFromFile(path)
			if err != nil {
				t.Fatalf("LoadFromFile: %v", err)
			}
			if a, b := par.Stats(), loaded.Stats(); a.LiveNodes != b.LiveNodes || a.DeletedNodes != b.DeletedNodes || a.MaxLevel != b.MaxLevel {
				t.Fatalf("stats mismatch: %+v vs %+v", a, b)
			}
			for qi, q := range queries {
				want, err := par.Search(q, k, 48)
				if err != nil {
					t.Fatal(err)
				}
				got, err := loaded.Search(q, k, 48)
				if err != nil {
					t.Fatal(err)
				}
				if len(got) != len(want) {
					t.Fatalf("query %d: %d results, want %d", qi, len(got), len(want))
				}
				for i := range want {
					if got[i] != want[i] {
						t.Fatalf("query %d result %d: got %+v want %+v", qi, i, got[i], want[i])
					}
				}
			}
		})
	}
}

func TestParallelBuildValidationLeavesIndexUnchanged(t *testing.T) {
	idx := mustNew(t, Config{Dim: 4})
	if err := idx.InsertBatchParallel([]uint64{1, 2}, [][]float32{{1, 2, 3, 4}}, 2); err == nil {
		t.Fatal("expected length mismatch error")
	}
	if err := idx.InsertBatchParallel([]uint64{1, 2}, [][]float32{{1, 2, 3, 4}, {1, 2, 3}}, 2); err == nil {
		t.Fatal("expected dimension error")
	}
	if idx.TotalNodes() != 0 {
		t.Fatalf("index mutated by rejected batch: %d nodes", idx.TotalNodes())
	}
	if err := idx.InsertBatchParallel(nil, nil, 4); err != nil {
		t.Fatal(err)
	}
}

// TestParallelBuildBenchmark is a manual benchmark (skipped unless
// HNSW_PAR_BENCH is set) timing a 1024-dim build with the SQL default
// configuration. HNSW_PAR_BENCH holds the worker count; 0 selects the serial
// InsertBatch path. HNSW_PAR_BENCH_N overrides the vector count (default
// 50000); HNSW_PAR_BENCH_SHUFFLE=<seed> shuffles the insertion order. Run one configuration per process, e.g.
//
//	HNSW_PAR_BENCH=8 go test -run TestParallelBuildBenchmark -v ./internal/hnsw/
func TestParallelBuildBenchmark(t *testing.T) {
	spec := os.Getenv("HNSW_PAR_BENCH")
	if spec == "" {
		t.Skip("set HNSW_PAR_BENCH=<workers> (0 = serial) to run")
	}
	workers, err := strconv.Atoi(spec)
	if err != nil {
		t.Fatal(err)
	}
	n := 50000
	if s := os.Getenv("HNSW_PAR_BENCH_N"); s != "" {
		if n, err = strconv.Atoi(s); err != nil {
			t.Fatal(err)
		}
	}
	const dim, nq, k = 1024, 200, 10
	ids, vecs, queries := makeBGEM3SemanticDataset(n, nq, dim, 20261213)
	if s := os.Getenv("HNSW_PAR_BENCH_SHUFFLE"); s != "" {
		// Serial-order sensitivity: shuffle the (id, vector) pairs.
		seed, err := strconv.ParseInt(s, 10, 64)
		if err != nil {
			t.Fatal(err)
		}
		rand.New(rand.NewSource(seed)).Shuffle(n, func(i, j int) {
			ids[i], ids[j] = ids[j], ids[i]
			vecs[i], vecs[j] = vecs[j], vecs[i]
		})
	}
	cfg := Config{Dim: dim, Metric: MetricCosine, Quantization: QuantSQ8, KeepFloat32: true, InitialCapacity: n}
	idx := mustNew(t, cfg)
	runtime.GC()
	start := time.Now()
	if workers == 0 {
		err = idx.InsertBatch(ids, vecs)
	} else {
		err = idx.InsertBatchParallel(ids, vecs, workers)
	}
	if err != nil {
		t.Fatal(err)
	}
	elapsed := time.Since(start)
	recall := recallOf(t, idx, cfg.Metric, ids, vecs, queries, k, 64)
	mode := "serial"
	if workers > 0 {
		mode = fmt.Sprintf("parallel-%d", workers)
	}
	t.Logf("BENCH mode=%s n=%d dim=%d build=%.2fs (%.0f vec/s) recall@10(ef=64)=%.4f",
		mode, n, dim, elapsed.Seconds(), float64(n)/elapsed.Seconds(), recall)
}
