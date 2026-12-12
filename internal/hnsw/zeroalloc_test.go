package hnsw

import (
	"math"
	"math/rand"
	"testing"
)

func TestZeroAllocDistanceKernels(t *testing.T) {
	if raceDetectorEnabled {
		t.Skip("skipping zero-alloc assertions under -race")
	}
	rng := rand.New(rand.NewSource(99))
	const dim = 1024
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

	var sinkF32 float32
	var sinkU32 uint32
	var sinkI32 int32

	check := func(name string, fn func()) {
		t.Helper()
		allocs := testing.AllocsPerRun(100, fn)
		if allocs != 0 {
			t.Errorf("%s allocated %v allocs/op, want 0", name, allocs)
		}
	}

	check("DotF32", func() { sinkF32 = DotF32(af, bf) })
	check("L2SqF32", func() { sinkF32 = L2SqF32(af, bf) })
	check("CosineF32", func() { sinkF32 = CosineF32(af, bf) })
	check("NormSqF32", func() { sinkF32 = NormSqF32(af) })
	check("DotSQ8", func() { sinkU32 = DotSQ8(au, bu) })
	check("L2SqSQ8", func() { sinkU32 = L2SqSQ8(au, bu) })
	check("dotSQ8SignedBytes", func() { sinkI32 = dotSQ8SignedBytes(as, bs) })
	check("dotF32SQ8SignedBytes", func() { sinkF32 = dotF32SQ8SignedBytes(af, bs) })
	check("l2SqF32SQ8SignedBytes", func() { sinkF32 = l2SqF32SQ8SignedBytes(af, bs, 0.1, 0.01) })

	pa := make([]byte, sq4PackedLen(dim))
	pb := make([]byte, sq4PackedLen(dim))
	qEven := make([]byte, sq4PackedLen(dim))
	qOdd := make([]byte, sq4PackedLen(dim))
	recon := make([]float32, dim)
	QuantizeSQ4(af, pa)
	QuantizeSQ4(bf, pb)
	quantizeQuerySymI8Split(af, qEven, qOdd)

	check("QuantizeSQ4", func() {
		m, s := QuantizeSQ4(af, pa)
		sinkF32 = m + s
	})
	check("DecompressSQ4", func() { DecompressSQ4(pa, dim, -0.5, 0.1, recon) })
	check("DotSQ4", func() { sinkU32 = DotSQ4(pa, pb, dim) })
	check("dotAndSumSQ4", func() {
		d, sa, sb := dotAndSumSQ4(pa, pb, dim)
		sinkU32 = d + sa + sb
	})
	check("dotI8SQ4Split", func() { sinkI32 = dotI8SQ4Split(qEven, qOdd, pb, dim) })
	check("DotF32SQ4", func() { sinkF32 = DotF32SQ4(af, pb, dim) })
	check("L2SqF32SQ4", func() { sinkF32 = L2SqF32SQ4(af, pb, dim, -0.5, 0.1) })
	check("l2SqSQ4Nodes", func() { sinkF32 = l2SqSQ4Nodes(pa, pb, dim, -0.5, 0.1, -0.4, 0.1) })
	_, _, _ = sinkF32, sinkU32, sinkI32
}

func TestZeroAllocSearch(t *testing.T) {
	if raceDetectorEnabled {
		t.Skip("skipping zero-alloc assertions under -race")
	}

	const (
		dim  = 128
		numV = 600
		k    = 10
		ef   = 48
	)
	vecs := makeClusteredVectors(numV, dim, 12, 0.25, 1234)
	query := makeClusteredVectors(1, dim, 12, 0.25, 5678)[0]

	cases := []struct {
		name string
		cfg  Config
		del  bool
	}{
		{
			name: "Cosine_F32",
			cfg:  Config{Dim: dim, Metric: MetricCosine, Quantization: QuantNone, M: 16, EfConstruction: 64, EfSearch: ef},
		},
		{
			name: "L2_F32",
			cfg:  Config{Dim: dim, Metric: MetricL2, Quantization: QuantNone, M: 16, EfConstruction: 64, EfSearch: ef},
		},
		{
			name: "InnerProduct_F32",
			cfg:  Config{Dim: dim, Metric: MetricInnerProduct, Quantization: QuantNone, M: 16, EfConstruction: 64, EfSearch: ef},
		},
		{
			name: "Cosine_SQ8_Rerank",
			cfg:  Config{Dim: dim, Metric: MetricCosine, Quantization: QuantSQ8, KeepFloat32: true, RerankFactor: 4, M: 16, EfConstruction: 64, EfSearch: ef},
		},
		{
			name: "L2_SQ8_Rerank",
			cfg:  Config{Dim: dim, Metric: MetricL2, Quantization: QuantSQ8, KeepFloat32: true, RerankFactor: 4, M: 16, EfConstruction: 64, EfSearch: ef},
		},
		{
			name: "Cosine_SQ8_Pure",
			cfg:  Config{Dim: dim, Metric: MetricCosine, Quantization: QuantSQ8, KeepFloat32: false, M: 16, EfConstruction: 64, EfSearch: ef},
		},
		{
			name: "Cosine_SQ4_Pure",
			cfg:  Config{Dim: dim, Metric: MetricCosine, Quantization: QuantSQ4, KeepFloat32: false, M: 16, EfConstruction: 64, EfSearch: ef},
		},
		{
			name: "L2_SQ4_Pure",
			cfg:  Config{Dim: dim, Metric: MetricL2, Quantization: QuantSQ4, KeepFloat32: false, M: 16, EfConstruction: 64, EfSearch: ef},
		},
		{
			name: "InnerProduct_SQ4_Pure",
			cfg:  Config{Dim: dim, Metric: MetricInnerProduct, Quantization: QuantSQ4, KeepFloat32: false, M: 16, EfConstruction: 64, EfSearch: ef},
		},
		{
			name: "Cosine_SQ4_Rerank",
			cfg:  Config{Dim: dim, Metric: MetricCosine, Quantization: QuantSQ4, KeepFloat32: true, RerankFactor: 4, M: 16, EfConstruction: 64, EfSearch: ef},
		},
		{
			name: "L2_SQ4_Rerank",
			cfg:  Config{Dim: dim, Metric: MetricL2, Quantization: QuantSQ4, KeepFloat32: true, RerankFactor: 4, M: 16, EfConstruction: 64, EfSearch: ef},
		},
		{
			name: "Cosine_SQ4_WithTombstones",
			cfg:  Config{Dim: dim, Metric: MetricCosine, Quantization: QuantSQ4, KeepFloat32: false, M: 16, EfConstruction: 64, EfSearch: ef},
			del:  true,
		},
		{
			name: "Cosine_F32_WithTombstones",
			cfg:  Config{Dim: dim, Metric: MetricCosine, Quantization: QuantNone, M: 16, EfConstruction: 64, EfSearch: ef},
			del:  true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			idx, err := New(tc.cfg)
			if err != nil {
				t.Fatalf("New: %v", err)
			}
			for i, v := range vecs {
				if err := idx.Insert(uint64(i+1), v); err != nil {
					t.Fatalf("Insert(%d): %v", i, err)
				}
			}
			if tc.del {
				for i := 0; i < numV; i += 4 {
					idx.Delete(uint64(i + 1))
				}
			}

			dst := make([]SearchResult, 0, k)
			// Warm up scratch buffers.
			var searchErr error
			dst, searchErr = idx.SearchInto(query, k, ef, dst)
			if searchErr != nil || len(dst) != k {
				t.Fatalf("warmup SearchInto: len=%d err=%v", len(dst), searchErr)
			}

			allocs := testing.AllocsPerRun(100, func() {
				var err error
				dst, err = idx.SearchInto(query, k, ef, dst)
				if err != nil {
					t.Fatalf("SearchInto: %v", err)
				}
			})
			if allocs != 0 {
				t.Fatalf("SearchInto allocated %v allocs/op, want 0", allocs)
			}

			filterFn := func(docID uint64) bool { return docID%3 == 0 }
			dst, searchErr = idx.SearchFilteredInto(query, k, ef, filterFn, dst)
			if searchErr != nil || len(dst) != k {
				t.Fatalf("warmup SearchFilteredInto: len=%d err=%v", len(dst), searchErr)
			}

			filteredAllocs := testing.AllocsPerRun(100, func() {
				var err error
				dst, err = idx.SearchFilteredInto(query, k, ef, filterFn, dst)
				if err != nil {
					t.Fatalf("SearchFilteredInto: %v", err)
				}
			})
			if filteredAllocs != 0 {
				t.Fatalf("SearchFilteredInto allocated %v allocs/op, want 0", filteredAllocs)
			}
		})
	}
}

// makeClusteredVectors generates realistic clustered unit-like embeddings
// (similar to semantic text embeddings such as bge-m3).
func makeClusteredVectors(n, dim, clusters int, noise float64, seed int64) [][]float32 {
	rng := rand.New(rand.NewSource(seed))
	centers := make([][]float32, clusters)
	for c := 0; c < clusters; c++ {
		v := make([]float32, dim)
		var normSq float64
		for d := 0; d < dim; d++ {
			x := rng.NormFloat64()
			v[d] = float32(x)
			normSq += x * x
		}
		inv := float32(1.0 / math.Sqrt(normSq))
		for d := 0; d < dim; d++ {
			v[d] *= inv
		}
		centers[c] = v
	}

	out := make([][]float32, n)
	noiseScale := noise / math.Sqrt(float64(dim))
	for i := 0; i < n; i++ {
		center := centers[i%clusters]
		v := make([]float32, dim)
		for d := 0; d < dim; d++ {
			v[d] = center[d] + float32(rng.NormFloat64()*noiseScale)
		}
		out[i] = v
	}
	return out
}
