package hnsw

import (
	"errors"
	"math"
	"testing"
)

func TestRegression_NormalizeL2TinyAndCosineExtremeParity(t *testing.T) {
	// Subnormal/tiny vector must not overflow invNorm to +Inf and produce [+Inf, NaN].
	src := []float32{1e-40, 0, 0, 0}
	dst := make([]float32, 4)
	normalizeL2Into(src, dst)
	for i, v := range dst {
		if !isFiniteF32(v) {
			t.Fatalf("normalizeL2Into tiny dst[%d] = %v", i, v)
		}
	}
	if math.Abs(float64(dst[0]-1)) > 1e-6 || dst[1] != 0 {
		t.Fatalf("normalizeL2Into tiny = %v, want [1 0 0 0]", dst)
	}

	// CosineF32 SIMD/scalar parity on large (1e20) and tiny (1e-25) finite vectors.
	big := make([]float32, 32)
	tiny := make([]float32, 32)
	for i := range 32 {
		big[i] = 1e20
		tiny[i] = 1e-25
	}
	if d := CosineF32(big, big); math.IsNaN(float64(d)) || d > 1e-5 {
		t.Fatalf("CosineF32(big, big) = %v, want ~0", d)
	}
	if d := CosineF32(tiny, tiny); math.IsNaN(float64(d)) || d > 1e-5 {
		t.Fatalf("CosineF32(tiny, tiny) = %v, want ~0", d)
	}
}

func TestRegression_ConfigBoundsAndRerankKOverflow(t *testing.T) {
	if _, err := New(Config{Dim: 8, M: 8, EfConstruction: maxAllowedEf + 1}); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("expected ErrInvalidConfig for huge EfConstruction, got %v", err)
	}
	if _, err := New(Config{Dim: 8, M: 8, EfSearch: maxAllowedEf + 1}); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("expected ErrInvalidConfig for huge EfSearch, got %v", err)
	}
	if _, err := New(Config{Dim: 8, M: 8, Quantization: QuantSQ8, KeepFloat32: true, RerankFactor: maxAllowedRerankFactor + 1}); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("expected ErrInvalidConfig for huge RerankFactor, got %v", err)
	}

	// Pure SQ8 SearchInto with k = math.MaxInt/2 must return all 40 live nodes, not clamp to 24.
	idx, err := New(Config{Dim: 8, M: 16, Metric: MetricL2, Quantization: QuantSQ8, KeepFloat32: false, EfConstruction: 64, EfSearch: 64})
	if err != nil {
		t.Fatal(err)
	}
	v := make([]float32, 8)
	for i := range 40 {
		for d := range 8 {
			v[d] = float32(((i*3 + d*5) % 19) + 1)
		}
		if err := idx.Insert(uint64(i+1), v); err != nil {
			t.Fatal(err)
		}
	}
	res, err := idx.SearchInto(v, math.MaxInt/2, 64, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(res) <= 24 {
		t.Fatalf("SearchInto(MaxInt/2) on 40-node pure SQ8 returned %d results, want > 24 (not clamped)", len(res))
	}
}

func TestRegression_NaNTopKAndLUTScalarBounds(t *testing.T) {
	// rabitqLUTScan16Scalar must zero output and not panic on short blk/lut.
	var out [16]uint32
	out[0] = 99
	rabitqLUTScan16Scalar(nil, nil, 4, &out)
	if out != ([16]uint32{}) {
		t.Fatalf("rabitqLUTScan16Scalar short buf did not clear out: %v", out)
	}

	// NaN insertion guards must not panic.
	ids, dists, worst := insertTopK([]uint32{1}, []float32{0.5}, 1, 2, float32(math.NaN()))
	if len(ids) != 1 || ids[0] != 1 || dists[0] != 0.5 || worst != 0.5 {
		t.Fatalf("insertTopK NaN corrupted result: ids=%v dists=%v worst=%v", ids, dists, worst)
	}
	w := float32(0.5)
	ri, rd := rabitqExTopKInsert(1, 2, float32(math.NaN()), &w, []int{1}, []float32{0.5})
	if len(ri) != 1 || ri[0] != 1 || rd[0] != 0.5 {
		t.Fatalf("rabitqExTopKInsert NaN corrupted result: ids=%v dists=%v", ri, rd)
	}
	top := insertHybridTopK([]HybridResult{{ID: 1, Score: 0.5}}, 1, HybridResult{ID: 2, Score: float32(math.NaN())})
	if len(top) != 1 || top[0].ID != 1 {
		t.Fatalf("insertHybridTopK NaN corrupted result: %+v", top)
	}

	// maxHammingThreshold must return dim+1 on NaN (matching amd64/arm64).
	if h := maxHammingThreshold(64, 0.0, 1.0, []ivfCandidate{{score: float32(math.NaN())}}, 1); h != 65 {
		t.Fatalf("maxHammingThreshold(NaN) = %d, want 65", h)
	}

	// mergeEntryLess strict weak ordering on NaN.
	a := mergeEntry{res: SearchResult{ID: 1, Distance: float32(math.NaN())}}
	b := mergeEntry{res: SearchResult{ID: 2, Distance: 1.0}}
	if !mergeEntryLess(b, a) || mergeEntryLess(a, b) {
		t.Fatal("mergeEntryLess NaN ordering violated")
	}
}

func TestRegression_HybridCascadeSingleVectorRoundTrip(t *testing.T) {
	vec := []float32{1, 2, 3, 4, 5, 6, 7, 8}
	hc, err := BuildHybridCascade([]uint32{42}, vec, 8)
	if err != nil {
		t.Fatalf("BuildHybridCascade 1-vec: %v", err)
	}
	raw, err := hc.MarshalInto(nil)
	if err != nil {
		t.Fatalf("MarshalInto 1-vec: %v", err)
	}
	dec, err := OpenHybridCascade(raw)
	if err != nil {
		t.Fatalf("OpenHybridCascade 1-vec: %v", err)
	}
	if dec.Len() != 1 {
		t.Fatalf("decoded Len = %d, want 1", dec.Len())
	}
}

func TestRegression_FilteredVVRSmallDegreeSeedPanic(t *testing.T) {
	const n, dim = 40, 16
	vecs := make([]float32, n*dim)
	for i := range n {
		vecs[i*dim] = float32(i + 1)
		vecs[i*dim+1] = float32((i * 7) % 13)
	}
	idx, err := BuildVamanaRaBitQ(VamanaRaBitQConfig{
		Dim:       dim,
		Metric:    MetricL2,
		Bits:      4,
		MaxDegree: 4,
		LBuild:    16,
		Alpha:     1.2,
		Seed:      DefaultSeed,
	}, vecs)
	if err != nil {
		t.Fatal(err)
	}
	bitset := []uint64{(uint64(1) << 20) - 1}
	var sc FilteredVVRScratch
	_, _, _, err = idx.SearchFilteredInto(vecs[:dim], bitset, 4, FilteredSearchOptions{
		Ef:          16,
		TwoHopGamma: 2,
		Mode:        FilteredModeACORN,
	}, &sc, nil, nil)
	if err != nil {
		t.Fatalf("SearchFilteredInto small maxDegree/TwoHopGamma: %v", err)
	}
}

func TestRegression_IVFRaBitQCosineCrossTermAndOverflowGuards(t *testing.T) {
	const n, dim = 64, 32
	vecs, _, centers := makeClusteredGaussians(n, dim, 101, 4, nil)
	idx, err := BuildIVFRaBitQ(vecs, n, dim, 4, 6, MetricCosine, 77)
	if err != nil {
		t.Fatal(err)
	}
	if len(idx.dotXC) != n {
		t.Fatalf("MetricCosine dotXC len = %d, want %d", len(idx.dotXC), n)
	}
	raw := idx.MarshalAppend(nil)
	dec, err := UnmarshalIVFRaBitQ(raw)
	if err != nil {
		t.Fatalf("UnmarshalIVFRaBitQ: %v", err)
	}
	if len(dec.dotXC) != n {
		t.Fatalf("decoded dotXC len = %d, want %d", len(dec.dotXC), n)
	}
	_ = centers

	// Overflow guards on u64TableCap and ensureDedupCap.
	if got := u64TableCap(math.MaxInt); got <= 0 {
		t.Fatalf("u64TableCap(MaxInt) = %d", got)
	}
}
