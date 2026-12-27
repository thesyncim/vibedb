package hnsw

import (
	"math/rand"
	"os"
	"path/filepath"
	"sync"
	"testing"
)

func TestMain(m *testing.M) {
	code := m.Run()
	if fixture10K.dir != "" {
		_ = os.RemoveAll(fixture10K.dir)
	}
	if fixtureBGEM3.dir != "" {
		_ = os.RemoveAll(fixtureBGEM3.dir)
	}
	os.Exit(code)
}

// --- SIMD Distance Kernel Microbenchmarks (1024-dim) -------------------------

func BenchmarkDistanceKernels1024D(b *testing.B) {
	const dim = 1024
	rng := rand.New(rand.NewSource(12345))
	af := make([]float32, dim)
	bf := make([]float32, dim)
	au := make([]uint8, dim)
	bu := make([]uint8, dim)
	as := make([]byte, dim)
	bs := make([]byte, dim)
	for i := 0; i < dim; i++ {
		af[i] = float32(rng.NormFloat64())
		bf[i] = float32(rng.NormFloat64())
		au[i] = uint8(rng.Intn(256))
		bu[i] = uint8(rng.Intn(256))
		as[i] = byte(int8(rng.Intn(255) - 127))
		bs[i] = byte(int8(rng.Intn(255) - 127))
	}

	b.Run("DotF32", func(b *testing.B) {
		b.ReportAllocs()
		var sink float32
		for i := 0; i < b.N; i++ {
			sink += DotF32(af, bf)
		}
		_ = sink
	})
	b.Run("L2SqF32", func(b *testing.B) {
		b.ReportAllocs()
		var sink float32
		for i := 0; i < b.N; i++ {
			sink += L2SqF32(af, bf)
		}
		_ = sink
	})
	b.Run("CosineF32", func(b *testing.B) {
		b.ReportAllocs()
		var sink float32
		for i := 0; i < b.N; i++ {
			sink += CosineF32(af, bf)
		}
		_ = sink
	})
	b.Run("DotSQ8", func(b *testing.B) {
		b.ReportAllocs()
		var sink uint32
		for i := 0; i < b.N; i++ {
			sink += DotSQ8(au, bu)
		}
		_ = sink
	})
	b.Run("L2SqSQ8", func(b *testing.B) {
		b.ReportAllocs()
		var sink uint32
		for i := 0; i < b.N; i++ {
			sink += L2SqSQ8(au, bu)
		}
		_ = sink
	})
	b.Run("DotSQ8SignedBytes", func(b *testing.B) {
		b.ReportAllocs()
		var sink int32
		for i := 0; i < b.N; i++ {
			sink += dotSQ8SignedBytes(as, bs)
		}
		_ = sink
	})

	pa := make([]byte, sq4PackedLen(dim))
	pb := make([]byte, sq4PackedLen(dim))
	qEven := make([]byte, sq4PackedLen(dim))
	qOdd := make([]byte, sq4PackedLen(dim))
	QuantizeSQ4(af, pa)
	QuantizeSQ4(bf, pb)
	quantizeQuerySymI8Split(af, qEven, qOdd)

	b.Run("DotSQ4", func(b *testing.B) {
		b.ReportAllocs()
		var sink uint32
		for i := 0; i < b.N; i++ {
			sink += DotSQ4(pa, pb, dim)
		}
		_ = sink
	})
	b.Run("DotI8SQ4Split", func(b *testing.B) {
		b.ReportAllocs()
		var sink int32
		for i := 0; i < b.N; i++ {
			sink += dotI8SQ4Split(qEven, qOdd, pb, dim)
		}
		_ = sink
	})
	b.Run("DotF32SQ4", func(b *testing.B) {
		b.ReportAllocs()
		var sink float32
		for i := 0; i < b.N; i++ {
			sink += DotF32SQ4(af, pb, dim)
		}
		_ = sink
	})
	b.Run("L2SqF32SQ4", func(b *testing.B) {
		b.ReportAllocs()
		var sink float32
		for i := 0; i < b.N; i++ {
			sink += L2SqF32SQ4(af, pb, dim, -0.5, 0.1)
		}
		_ = sink
	})
}

// --- Shared 10,000 x 1024-dim Fixture (LexSimplex bge-m3 Dimensionality) -----

type benchFixture10K struct {
	once        sync.Once
	ids         []uint64
	vecs        [][]float32
	queries     [][]float32
	truthTop10  [][]SearchResult
	idxF32      *Index
	idxSQ8Pure  *Index
	idxSQ8Rer   *Index
	dir         string
	pathF32     string
	pathSQ8Pure string
	pathSQ8Rer  string
	diskF32     int64
	diskSQ8Pure int64
	diskSQ8Rer  int64
	err         error
}

var fixture10K benchFixture10K

const (
	bench10KCount   = 10000
	bench10KDim     = 1024
	bench10KQueries = 32
	bench10KK       = 10
	bench10KEf      = 64
)

func getFixture10K(b *testing.B) *benchFixture10K {
	b.Helper()
	fixture10K.once.Do(func() {
		f := &fixture10K
		f.ids, f.vecs, f.queries = makeDatasetWithQueries(bench10KCount, bench10KQueries, bench10KDim, 50, 0.35, 202612)

		f.truthTop10 = make([][]SearchResult, bench10KQueries)
		for i, q := range f.queries {
			f.truthTop10[i] = bruteForceTopK(MetricCosine, f.ids, f.vecs, q, bench10KK, nil)
		}

		var err error
		f.idxF32, err = New(Config{
			Dim:             bench10KDim,
			Metric:          MetricCosine,
			Quantization:    QuantNone,
			M:               16,
			EfConstruction:  100,
			EfSearch:        bench10KEf,
			InitialCapacity: bench10KCount,
		})
		if err != nil {
			f.err = err
			return
		}
		if err = f.idxF32.InsertBatch(f.ids, f.vecs); err != nil {
			f.err = err
			return
		}

		f.idxSQ8Pure, err = New(Config{
			Dim:             bench10KDim,
			Metric:          MetricCosine,
			Quantization:    QuantSQ8,
			KeepFloat32:     false,
			M:               16,
			EfConstruction:  100,
			EfSearch:        bench10KEf,
			InitialCapacity: bench10KCount,
		})
		if err != nil {
			f.err = err
			return
		}
		if err = f.idxSQ8Pure.InsertBatch(f.ids, f.vecs); err != nil {
			f.err = err
			return
		}

		f.idxSQ8Rer, err = New(Config{
			Dim:             bench10KDim,
			Metric:          MetricCosine,
			Quantization:    QuantSQ8,
			KeepFloat32:     true,
			RerankFactor:    4,
			M:               16,
			EfConstruction:  100,
			EfSearch:        bench10KEf,
			InitialCapacity: bench10KCount,
		})
		if err != nil {
			f.err = err
			return
		}
		if err = f.idxSQ8Rer.InsertBatch(f.ids, f.vecs); err != nil {
			f.err = err
			return
		}

		f.dir, err = os.MkdirTemp("", "hnsw-bench-10k-*")
		if err != nil {
			f.err = err
			return
		}
		f.pathF32 = filepath.Join(f.dir, "10k_1024d_f32.vhnsw")
		f.pathSQ8Pure = filepath.Join(f.dir, "10k_1024d_sq8.vhnsw")
		f.pathSQ8Rer = filepath.Join(f.dir, "10k_1024d_sq8rerank.vhnsw")

		if err = f.idxF32.SaveToFile(f.pathF32); err != nil {
			f.err = err
			return
		}
		if err = f.idxSQ8Pure.SaveToFileWithOptions(f.pathSQ8Pure, SaveOptions{CompressLZ4: true}); err != nil {
			f.err = err
			return
		}
		if err = f.idxSQ8Rer.SaveToFile(f.pathSQ8Rer); err != nil {
			f.err = err
			return
		}
		if st, err := os.Stat(f.pathF32); err == nil {
			f.diskF32 = st.Size()
		}
		if st, err := os.Stat(f.pathSQ8Pure); err == nil {
			f.diskSQ8Pure = st.Size()
		}
		if st, err := os.Stat(f.pathSQ8Rer); err == nil {
			f.diskSQ8Rer = st.Size()
		}
	})
	if fixture10K.err != nil {
		b.Fatalf("fixture setup failed: %v", fixture10K.err)
	}
	return &fixture10K
}

func runSearchBench10K(b *testing.B, idx *Index, queries [][]float32, truth [][]SearchResult, diskBytes int64, filter func(uint64) bool) {
	b.Helper()
	dst := make([]SearchResult, 0, bench10KK)

	// Measure recall@10 across all queries and warm up pooled scratch buffers.
	var recallSum float64
	for i, q := range queries {
		var err error
		dst, err = idx.SearchFilteredInto(q, bench10KK, bench10KEf, filter, dst)
		if err != nil {
			b.Fatalf("SearchFilteredInto: %v", err)
		}
		if truth != nil {
			recallSum += computeRecallAtK(dst, truth[i])
		}
	}
	avgRecall := recallSum / float64(len(queries))
	st := idx.Stats()

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		q := queries[i%len(queries)]
		var err error
		dst, err = idx.SearchFilteredInto(q, bench10KK, bench10KEf, filter, dst)
		if err != nil {
			b.Fatalf("SearchFilteredInto: %v", err)
		}
	}
	b.StopTimer()

	sec := b.Elapsed().Seconds()
	if sec > 0 {
		b.ReportMetric(float64(b.N)/sec, "qps")
		b.ReportMetric((sec*1e6)/float64(b.N), "us/op")
	}
	if truth != nil {
		b.ReportMetric(avgRecall, "recall@10")
	}
	b.ReportMetric(float64(st.EstimatedRAM)/float64(st.TotalNodes), "ram_B/vec")
	if diskBytes > 0 {
		b.ReportMetric(float64(diskBytes)/float64(st.TotalNodes), "disk_B/vec")
	}
}

func BenchmarkHNSWSearch1024D_10K_F32(b *testing.B) {
	f := getFixture10K(b)
	runSearchBench10K(b, f.idxF32, f.queries, f.truthTop10, f.diskF32, nil)
}

func BenchmarkHNSWSearch1024D_10K_SQ8(b *testing.B) {
	f := getFixture10K(b)
	runSearchBench10K(b, f.idxSQ8Pure, f.queries, f.truthTop10, f.diskSQ8Pure, nil)
}

func BenchmarkHNSWSearch1024D_10K_SQ8Rerank(b *testing.B) {
	f := getFixture10K(b)
	runSearchBench10K(b, f.idxSQ8Rer, f.queries, f.truthTop10, f.diskSQ8Rer, nil)
}

func BenchmarkHNSWSearchFiltered1024D_10K_F32(b *testing.B) {
	f := getFixture10K(b)
	// Use a coprime modulo (~9.1% selectivity, independent of the 50 semantic clusters,
	// simulating e.g. WHERE court = 'STJ' across legal topics).
	filter := func(docID uint64) bool { return docID%11 == 3 }
	filteredTruth := make([][]SearchResult, len(f.queries))
	for i, q := range f.queries {
		filteredTruth[i] = bruteForceTopK(MetricCosine, f.ids, f.vecs, q, bench10KK, filter)
	}
	runSearchBench10K(b, f.idxF32, f.queries, filteredTruth, f.diskF32, filter)
}

func BenchmarkHNSWInsert1024D(b *testing.B) {
	f := getFixture10K(b)
	b.Run("F32", func(b *testing.B) {
		idx, err := New(Config{
			Dim:             bench10KDim,
			Metric:          MetricCosine,
			Quantization:    QuantNone,
			M:               16,
			EfConstruction:  100,
			EfSearch:        bench10KEf,
			InitialCapacity: 2048,
		})
		if err != nil {
			b.Fatalf("New: %v", err)
		}
		// Pre-populate 1,000 vectors so timed inserts reflect realistic graph traversal.
		if err := idx.InsertBatch(f.ids[:1000], f.vecs[:1000]); err != nil {
			b.Fatalf("InsertBatch: %v", err)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			vec := f.vecs[(1000+i)%len(f.vecs)]
			if err := idx.Insert(uint64(100000+i), vec); err != nil {
				b.Fatalf("Insert: %v", err)
			}
		}
	})
	b.Run("SQ8", func(b *testing.B) {
		idx, err := New(Config{
			Dim:             bench10KDim,
			Metric:          MetricCosine,
			Quantization:    QuantSQ8,
			KeepFloat32:     false,
			M:               16,
			EfConstruction:  100,
			EfSearch:        bench10KEf,
			InitialCapacity: 2048,
		})
		if err != nil {
			b.Fatalf("New: %v", err)
		}
		if err := idx.InsertBatch(f.ids[:1000], f.vecs[:1000]); err != nil {
			b.Fatalf("InsertBatch: %v", err)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			vec := f.vecs[(1000+i)%len(f.vecs)]
			if err := idx.Insert(uint64(100000+i), vec); err != nil {
				b.Fatalf("Insert: %v", err)
			}
		}
	})
	b.Run("SQ4", func(b *testing.B) {
		idx, err := New(Config{
			Dim:             bench10KDim,
			Metric:          MetricCosine,
			Quantization:    QuantSQ4,
			KeepFloat32:     false,
			M:               16,
			EfConstruction:  100,
			EfSearch:        bench10KEf,
			InitialCapacity: 2048,
		})
		if err != nil {
			b.Fatalf("New: %v", err)
		}
		if err := idx.InsertBatch(f.ids[:1000], f.vecs[:1000]); err != nil {
			b.Fatalf("InsertBatch: %v", err)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			vec := f.vecs[(1000+i)%len(f.vecs)]
			if err := idx.Insert(uint64(100000+i), vec); err != nil {
				b.Fatalf("Insert: %v", err)
			}
		}
	})
}

func BenchmarkHNSWLoad1024D(b *testing.B) {
	f := getFixture10K(b)
	b.Run("F32_10K", func(b *testing.B) {
		b.ReportAllocs()
		b.SetBytes(f.diskF32)
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			idx, err := LoadFromFile(f.pathF32)
			if err != nil {
				b.Fatalf("LoadFromFile: %v", err)
			}
			if idx.Len() != bench10KCount {
				b.Fatalf("Len=%d want %d", idx.Len(), bench10KCount)
			}
		}
	})
	b.Run("SQ8_10K_LZ4", func(b *testing.B) {
		b.ReportAllocs()
		b.SetBytes(f.diskSQ8Pure)
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			idx, err := LoadFromFile(f.pathSQ8Pure)
			if err != nil {
				b.Fatalf("LoadFromFile: %v", err)
			}
			if idx.Len() != bench10KCount {
				b.Fatalf("Len=%d want %d", idx.Len(), bench10KCount)
			}
		}
	})
	b.Run("SQ4_10K_LZ4", func(b *testing.B) {
		fb := getFixtureBGEM3(b)
		path := filepath.Join(fb.dir, "sq4_lz4.vhnsw")
		b.ReportAllocs()
		b.SetBytes(fb.diskSQ4LZ4)
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			idx, err := LoadFromFile(path)
			if err != nil {
				b.Fatalf("LoadFromFile: %v", err)
			}
			if idx.Len() != bench10KCount {
				b.Fatalf("Len=%d want %d", idx.Len(), bench10KCount)
			}
		}
	})
}

// --- 10,000 x 1024-dim LexSimplex BGE-M3 Semantic Suite: F32 vs SQ8 vs SQ4 vs SQ4+F32 & 8-Shard Distributed ---

type benchFixtureBGEM3 struct {
	once        sync.Once
	ids         []uint64
	vecs        [][]float32
	queries     [][]float32
	truthTop10  [][]SearchResult
	idxF32      *Index
	idxSQ8Pure  *Index
	idxSQ4Pure  *Index
	idxSQ4Rer   *Index
	dir         string
	diskF32     int64
	diskSQ8Pure int64
	diskSQ4Raw  int64
	diskSQ4LZ4  int64
	diskSQ4Rer  int64
	err         error
}

var fixtureBGEM3 benchFixtureBGEM3

func getFixtureBGEM3(b *testing.B) *benchFixtureBGEM3 {
	b.Helper()
	fixtureBGEM3.once.Do(func() {
		f := &fixtureBGEM3
		f.ids, f.vecs, f.queries = makeBGEM3SemanticDataset(bench10KCount, bench10KQueries, bench10KDim, 20261212)

		f.truthTop10 = make([][]SearchResult, bench10KQueries)
		for i, q := range f.queries {
			f.truthTop10[i] = bruteForceTopK(MetricCosine, f.ids, f.vecs, q, bench10KK, nil)
		}

		var err error
		buildSingle := func(cfg Config) (*Index, error) {
			idx, err := New(cfg)
			if err != nil {
				return nil, err
			}
			if err := idx.InsertBatch(f.ids, f.vecs); err != nil {
				return nil, err
			}
			return idx, nil
		}

		// Build the 4 single-shard 10K indexes concurrently for fast benchmark setup.
		var wg sync.WaitGroup
		var errs [4]error
		wg.Add(4)
		go func() {
			defer wg.Done()
			f.idxF32, errs[0] = buildSingle(Config{
				Dim: bench10KDim, Metric: MetricCosine, Quantization: QuantNone,
				M: 16, EfConstruction: 100, EfSearch: bench10KEf, InitialCapacity: bench10KCount,
			})
		}()
		go func() {
			defer wg.Done()
			f.idxSQ8Pure, errs[1] = buildSingle(Config{
				Dim: bench10KDim, Metric: MetricCosine, Quantization: QuantSQ8, KeepFloat32: false,
				M: 16, EfConstruction: 100, EfSearch: bench10KEf, InitialCapacity: bench10KCount,
			})
		}()
		go func() {
			defer wg.Done()
			f.idxSQ4Pure, errs[2] = buildSingle(Config{
				Dim: bench10KDim, Metric: MetricCosine, Quantization: QuantSQ4, KeepFloat32: false,
				M: 16, EfConstruction: 100, EfSearch: bench10KEf, InitialCapacity: bench10KCount,
			})
		}()
		go func() {
			defer wg.Done()
			f.idxSQ4Rer, errs[3] = buildSingle(Config{
				Dim: bench10KDim, Metric: MetricCosine, Quantization: QuantSQ4, KeepFloat32: true, RerankFactor: 4,
				M: 16, EfConstruction: 100, EfSearch: bench10KEf, InitialCapacity: bench10KCount,
			})
		}()
		wg.Wait()
		for _, e := range errs {
			if e != nil {
				f.err = e
				return
			}
		}

		f.dir, err = os.MkdirTemp("", "hnsw-bgem3-10k-*")
		if err != nil {
			f.err = err
			return
		}
		saveAndStat := func(idx *Index, name string, opts SaveOptions) (int64, error) {
			p := filepath.Join(f.dir, name)
			if err := idx.SaveToFileWithOptions(p, opts); err != nil {
				return 0, err
			}
			st, err := os.Stat(p)
			if err != nil {
				return 0, err
			}
			return st.Size(), nil
		}
		if f.diskF32, err = saveAndStat(f.idxF32, "f32.vhnsw", SaveOptions{}); err != nil {
			f.err = err
			return
		}
		if f.diskSQ8Pure, err = saveAndStat(f.idxSQ8Pure, "sq8.vhnsw", SaveOptions{CompressLZ4: true}); err != nil {
			f.err = err
			return
		}
		if f.diskSQ4Raw, err = saveAndStat(f.idxSQ4Pure, "sq4_raw.vhnsw", SaveOptions{}); err != nil {
			f.err = err
			return
		}
		if f.diskSQ4LZ4, err = saveAndStat(f.idxSQ4Pure, "sq4_lz4.vhnsw", SaveOptions{CompressLZ4: true}); err != nil {
			f.err = err
			return
		}
		if f.diskSQ4Rer, err = saveAndStat(f.idxSQ4Rer, "sq4_rerank.vhnsw", SaveOptions{}); err != nil {
			f.err = err
			return
		}
	})
	if fixtureBGEM3.err != nil {
		b.Fatalf("BGEM3 fixture setup failed: %v", fixtureBGEM3.err)
	}
	return &fixtureBGEM3
}

func BenchmarkHNSWSearch1024D_10K_BGEM3_F32(b *testing.B) {
	f := getFixtureBGEM3(b)
	runSearchBench10K(b, f.idxF32, f.queries, f.truthTop10, f.diskF32, nil)
}

func BenchmarkHNSWSearch1024D_10K_BGEM3_SQ8(b *testing.B) {
	f := getFixtureBGEM3(b)
	runSearchBench10K(b, f.idxSQ8Pure, f.queries, f.truthTop10, f.diskSQ8Pure, nil)
}

func BenchmarkHNSWSearch1024D_10K_BGEM3_SQ4(b *testing.B) {
	f := getFixtureBGEM3(b)
	runSearchBench10K(b, f.idxSQ4Pure, f.queries, f.truthTop10, f.diskSQ4Raw, nil)
	b.ReportMetric(float64(f.diskSQ4LZ4)/float64(bench10KCount), "disk_lz4_B/vec")
}

func BenchmarkHNSWSearch1024D_10K_BGEM3_SQ4Rerank(b *testing.B) {
	f := getFixtureBGEM3(b)
	runSearchBench10K(b, f.idxSQ4Rer, f.queries, f.truthTop10, f.diskSQ4Rer, nil)
}
