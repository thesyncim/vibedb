package hnsw

import (
	"math"
	"math/rand"
	"path/filepath"
	"sort"
	"testing"

	"github.com/thesyncim/vibedb/internal/filterset"
)

func makeFilterTestUnitVec(rng *rand.Rand, dim int) []float32 {
	v := make([]float32, dim)
	var sum float64
	for i := range v {
		x := rng.NormFloat64()
		v[i] = float32(x)
		sum += x * x
	}
	inv := float32(1.0 / math.Sqrt(sum))
	for i := range v {
		v[i] *= inv
	}
	return v
}

func bruteForceExactScan(
	t *testing.T,
	idx *Index,
	query []float32,
	k int,
	fs *filterset.FilterSet,
	sc *SearchScratch,
) []SearchResult {
	t.Helper()
	n := idx.TotalNodes()
	ords := make([]uint32, 0, n)
	for u := uint32(0); u < uint32(n); u++ {
		if fs == nil || fs.Has(u) {
			ords = append(ords, u)
		}
	}
	dists := make([]float32, len(ords))
	found := make([]bool, len(ords))
	if err := idx.ScoreExactOrdinalsBatchWithScratch(query, ords, sc, dists, found); err != nil {
		t.Fatalf("ScoreExactOrdinalsBatchWithScratch: %v", err)
	}
	all := make([]SearchResult, 0, len(ords))
	for i, ord := range ords {
		if !found[i] {
			continue
		}
		all = append(all, SearchResult{
			ID:       idx.docIDs[ord],
			Distance: dists[i],
		})
	}
	sort.Slice(all, func(i, j int) bool {
		if all[i].Distance != all[j].Distance {
			return all[i].Distance < all[j].Distance
		}
		return all[i].ID < all[j].ID
	})
	if len(all) > k {
		all = all[:k]
	}
	return all
}

func recallAtK(got, want []SearchResult) float64 {
	if len(want) == 0 {
		if len(got) == 0 {
			return 1.0
		}
		return 0.0
	}
	wantSet := make(map[uint64]struct{}, len(want))
	for _, w := range want {
		wantSet[w.ID] = struct{}{}
	}
	hits := 0
	for _, g := range got {
		if _, ok := wantSet[g.ID]; ok {
			hits++
		}
	}
	return float64(hits) / float64(len(want))
}

func TestFilterSetTwoBandRecallAndParity(t *testing.T) {
	const (
		numDocs = 4000
		dim     = 64
		topK    = 10
	)
	rng := rand.New(rand.NewSource(202604))

	configs := []struct {
		name  string
		quant Quantization
		keep  bool
		met   Metric
	}{
		{name: "F32_Cosine", quant: QuantNone, keep: true, met: MetricCosine},
		{name: "SQ8_Cosine", quant: QuantSQ8, keep: false, met: MetricCosine},
		{name: "SQ8_KeepF32_L2", quant: QuantSQ8, keep: true, met: MetricL2},
	}

	for _, tc := range configs {
		t.Run(tc.name, func(t *testing.T) {
			idx, err := New(Config{
				Dim:             dim,
				Metric:          tc.met,
				Quantization:    tc.quant,
				KeepFloat32:     tc.keep,
				M:               16,
				EfConstruction:  64,
				EfSearch:        64,
				InitialCapacity: numDocs,
			})
			if err != nil {
				t.Fatalf("New: %v", err)
			}

			for i := 0; i < numDocs; i++ {
				extID := uint64(1000 + i*3)
				if err := idx.Insert(extID, makeFilterTestUnitVec(rng, dim)); err != nil {
					t.Fatalf("Insert %d: %v", i, err)
				}
			}
			// Soft-delete 5% of documents to verify tombstone handling in both bands.
			for i := 0; i < numDocs; i += 20 {
				idx.Delete(uint64(1000 + i*3))
			}

			sealedPath := filepath.Join(t.TempDir(), tc.name+".vhnsw2")
			if err := SealV2(sealedPath, idx, WithSealGeneration(7)); err != nil {
				t.Fatalf("SealV2: %v", err)
			}
			sealed, err := OpenSealedV2(sealedPath, WithVerifyFullSHA256(true))
			if err != nil {
				t.Fatalf("OpenSealedV2: %v", err)
			}
			defer func() { _ = sealed.Close() }()

			sc := NewSearchScratch(dim, tc.quant, numDocs)
			q := makeFilterTestUnitVec(rng, dim)

			// 0. Empty FilterSet returns 0 hits immediately.
			emptyFS := filterset.New(numDocs)
			if res, err := idx.SearchFilterSetInto(q, topK, 64, emptyFS, sc, nil); err != nil || len(res) != 0 {
				t.Fatalf("empty Index SearchFilterSetInto = (%d, %v), want (0, nil)", len(res), err)
			}
			if res, err := sealed.SearchFilterSetInto(q, topK, 64, emptyFS, sc, nil); err != nil || len(res) != 0 {
				t.Fatalf("empty SealedV2 SearchFilterSetInto = (%d, %v), want (0, nil)", len(res), err)
			}

			// Test selectivity tiers: 5% (200 docs), 1% (40 docs), 0.1% (4 docs).
			selectivities := []struct {
				name string
				step uint32
			}{
				{name: "5pct", step: 20},
				{name: "1pct", step: 100},
				{name: "0.1pct", step: 1000},
			}

			for _, sel := range selectivities {
				t.Run(sel.name, func(t *testing.T) {
					fs := filterset.New(numDocs)
					// Offset by 1 so survivors do not collide with every 20th tombstone.
					for ord := uint32(1); ord < numDocs; ord += sel.step {
						fs.Set(ord)
					}
					// Also include a tombstoned ordinal to confirm it is never returned.
					fs.Set(0)

					want := bruteForceExactScan(t, idx, q, topK, fs, sc)
					if len(want) == 0 {
						t.Fatal("expected non-empty brute-force results")
					}

					// Band 1: Exact scan (< ExactScanThreshold = 10000).
					gotIdx, err := idx.SearchFilterSetInto(q, topK, 64, fs, sc, nil)
					if err != nil {
						t.Fatalf("Index exact band: %v", err)
					}
					gotSealed, err := sealed.SearchFilterSetInto(q, topK, 64, fs, sc, nil)
					if err != nil {
						t.Fatalf("SealedV2 exact band: %v", err)
					}
					if r := recallAtK(gotIdx, want); r != 1.0 {
						t.Fatalf("Index exact-band recall@%d = %.4f, want 1.0000", topK, r)
					}
					if r := recallAtK(gotSealed, want); r != 1.0 {
						t.Fatalf("SealedV2 exact-band recall@%d = %.4f, want 1.0000", topK, r)
					}
					if len(gotIdx) != len(want) || len(gotSealed) != len(want) {
						t.Fatalf("len mismatch: idx=%d sealed=%d want=%d", len(gotIdx), len(gotSealed), len(want))
					}
					for i := range want {
						if gotIdx[i].ID != want[i].ID || gotSealed[i].ID != want[i].ID {
							t.Fatalf("rank %d ID mismatch: idx=%d sealed=%d want=%d", i, gotIdx[i].ID, gotSealed[i].ID, want[i].ID)
						}
						if math.Abs(float64(gotIdx[i].Distance-want[i].Distance)) > 1e-6 ||
							math.Abs(float64(gotSealed[i].Distance-want[i].Distance)) > 1e-6 {
							t.Fatalf("rank %d dist mismatch: idx=%v sealed=%v want=%v",
								i, gotIdx[i].Distance, gotSealed[i].Distance, want[i].Distance)
						}
					}

					// Verify SearchFilterSetOrdinalsInto matches on both Index and SealedV2.
					ordIdx, err := idx.SearchFilterSetOrdinalsInto(q, topK, 64, fs, sc, nil)
					if err != nil {
						t.Fatalf("Index SearchFilterSetOrdinalsInto: %v", err)
					}
					ordSealed, err := sealed.SearchFilterSetOrdinalsInto(q, topK, 64, fs, sc, nil)
					if err != nil {
						t.Fatalf("SealedV2 SearchFilterSetOrdinalsInto: %v", err)
					}
					if len(ordIdx) != len(want) || len(ordSealed) != len(want) {
						t.Fatalf("ordinal len mismatch: idx=%d sealed=%d want=%d", len(ordIdx), len(ordSealed), len(want))
					}
					for i := range want {
						if ordIdx[i].Ordinal != ordSealed[i].Ordinal || ordIdx[i].DocID != want[i].ID || ordSealed[i].DocID != want[i].ID {
							t.Fatalf("ordinal rank %d mismatch: idx=%+v sealed=%+v want=%+v", i, ordIdx[i], ordSealed[i], want[i])
						}
						if !fs.Has(ordIdx[i].Ordinal) || ordIdx[i].Ordinal == 0 {
							t.Fatalf("returned disallowed/tombstoned ordinal %d", ordIdx[i].Ordinal)
						}
					}

					// Band 2: Force HNSW graph traversal with FilterSet pushdown (threshold = 1).
					graphOpts := FilterSearchOptions{ExactScanThreshold: 1}
					gotGraphIdx, err := idx.SearchFilterSetWithOptionsInto(q, topK, 96, fs, nil, graphOpts, sc, nil)
					if err != nil {
						t.Fatalf("Index graph band: %v", err)
					}
					gotGraphSealed, err := sealed.SearchFilterSetWithOptionsInto(q, topK, 96, fs, nil, graphOpts, sc, nil)
					if err != nil {
						t.Fatalf("SealedV2 graph band: %v", err)
					}
					if len(gotGraphIdx) != len(want) || len(gotGraphSealed) != len(want) {
						t.Fatalf("graph band len mismatch: idx=%d sealed=%d want=%d",
							len(gotGraphIdx), len(gotGraphSealed), len(want))
					}
					for i := range gotGraphIdx {
						if gotGraphIdx[i].ID != gotGraphSealed[i].ID {
							t.Fatalf("graph band Index vs SealedV2 mismatch at %d: %d vs %d",
								i, gotGraphIdx[i].ID, gotGraphSealed[i].ID)
						}
						ord, ok := sealed.ResolveOrdinal(gotGraphSealed[i].ID)
						if !ok || !fs.Has(ord) {
							t.Fatalf("graph band returned non-matching ID %d (ord=%d ok=%v)", gotGraphSealed[i].ID, ord, ok)
						}
					}
					if sel.name == "5pct" {
						if r := recallAtK(gotGraphSealed, want); r < 0.80 {
							t.Fatalf("graph band 5pct recall@%d = %.3f, want >= 0.80", topK, r)
						}
					}
				})
			}
		})
	}
}

func TestHNSWFilterSetBandHandoffFallbackAndLargeK(t *testing.T) {
	// 1. Verify selectivity-aware exact routing policy directly.
	if !shouldUseExactScan(15000, 1_000_000, FilterSearchOptions{}) {
		t.Fatal("1.5% selectivity (<2% and <50k) should route to exact scan by default")
	}
	if shouldUseExactScan(15000, 500_000, FilterSearchOptions{}) {
		t.Fatal("3.0% selectivity (>=10k and >=2%) should route to HNSW graph traversal")
	}
	if shouldUseExactScan(60000, 10_000_000, FilterSearchOptions{}) {
		t.Fatal("60k survivors (>=50k cap) should transition to scaled-ef HNSW graph traversal")
	}
	if shouldUseExactScan(500, 1000, FilterSearchOptions{ExactScanThreshold: -1}) {
		t.Fatal("ExactScanThreshold < 0 must force graph traversal")
	}

	// 2. Build a 3,000-node SQ8 index + SealedIndexV2 with sparse non-identity
	// IDs and tombstones, and verify:
	//   - High recall right at the band handoff boundary (graph band with scaled ef),
	//   - Under-fill exact fallback (small survivor set with forced graph threshold=1),
	//   - k = 100 (> 64) exact parity on both Index and SealedIndexV2.
	const (
		numDocs = 3000
		dim     = 32
	)
	rng := rand.New(rand.NewSource(20261213))
	idx, err := New(Config{
		Dim:             dim,
		Metric:          MetricCosine,
		Quantization:    QuantSQ8,
		KeepFloat32:     false,
		M:               16,
		EfConstruction:  64,
		EfSearch:        32,
		InitialCapacity: numDocs,
	})
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < numDocs; i++ {
		if err := idx.Insert(uint64(1000+7*i), makeFilterTestUnitVec(rng, dim)); err != nil {
			t.Fatal(err)
		}
	}
	for i := 0; i < numDocs; i += 29 {
		idx.Delete(uint64(1000 + 7*i))
	}

	sealedPath := filepath.Join(t.TempDir(), "handoff.vhnsw2")
	if err := SealV2(sealedPath, idx, WithSealGeneration(3)); err != nil {
		t.Fatal(err)
	}
	sealed, err := OpenSealedV2(sealedPath)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = sealed.Close() }()

	query := makeFilterTestUnitVec(rng, dim)
	sc := NewSearchScratch(dim, QuantSQ8, numDocs)

	// Band handoff at ~2.5% selectivity (75 survivors, custom threshold=50 -> graph band).
	fsHandoff := filterset.New(numDocs)
	for ord := uint32(0); ord < numDocs; ord += 40 {
		fsHandoff.Set(ord)
	}
	exactRef, err := idx.SearchFilterSetWithOptionsInto(query, 10, 32, fsHandoff, nil, FilterSearchOptions{ExactScanThreshold: numDocs + 1}, sc, nil)
	if err != nil || len(exactRef) != 10 {
		t.Fatalf("exactRef: len=%d err=%v", len(exactRef), err)
	}
	graphMem, err := idx.SearchFilterSetWithOptionsInto(query, 10, 32, fsHandoff, nil, FilterSearchOptions{ExactScanThreshold: 50}, sc, nil)
	if err != nil || len(graphMem) != 10 {
		t.Fatalf("graphMem handoff: len=%d err=%v", len(graphMem), err)
	}
	graphSealed, err := sealed.SearchFilterSetWithOptionsInto(query, 10, 32, fsHandoff, nil, FilterSearchOptions{ExactScanThreshold: 50}, sc, nil)
	if err != nil || len(graphSealed) != 10 {
		t.Fatalf("graphSealed handoff: len=%d err=%v", len(graphSealed), err)
	}
	if r := recallAtK(graphMem, exactRef); r < 0.90 {
		t.Fatalf("mem handoff recall@10 = %.3f, want >= 0.90", r)
	}
	if r := recallAtK(graphSealed, exactRef); r < 0.90 {
		t.Fatalf("sealed handoff recall@10 = %.3f, want >= 0.90", r)
	}

	// Large k > 64 (k = 100) exact parity across Index and SealedIndexV2.
	fsLargeK := filterset.New(numDocs)
	for ord := uint32(0); ord < numDocs; ord += 5 {
		fsLargeK.Set(ord)
	}
	want100, err := idx.SearchFilterSetInto(query, 100, 32, fsLargeK, sc, nil)
	if err != nil || len(want100) != 100 {
		t.Fatalf("mem k=100: len=%d err=%v", len(want100), err)
	}
	got100, err := sealed.SearchFilterSetInto(query, 100, 32, fsLargeK, sc, nil)
	if err != nil || len(got100) != 100 {
		t.Fatalf("sealed k=100: len=%d err=%v", len(got100), err)
	}
	gotOrd100, err := sealed.SearchFilterSetOrdinalsInto(query, 100, 32, fsLargeK, sc, nil)
	if err != nil || len(gotOrd100) != 100 {
		t.Fatalf("sealed ordinals k=100: len=%d err=%v", len(gotOrd100), err)
	}
	for i := range want100 {
		if got100[i].ID != want100[i].ID || math.Abs(float64(got100[i].Distance-want100[i].Distance)) > 1e-5 {
			t.Fatalf("k=100 mismatch at %d: got=%+v want=%+v", i, got100[i], want100[i])
		}
		if gotOrd100[i].DocID != want100[i].ID {
			t.Fatalf("ordinals k=100 mismatch at %d: got=%+v want=%+v", i, gotOrd100[i], want100[i])
		}
	}

	// Under-fill fallback: tiny live subset (5 live docs, k=10) with threshold=1
	// so graph runs first and exact fallback recovers every live survivor.
	fsTiny := filterset.New(numDocs)
	liveWant := 0
	for _, ord := range []uint32{1, 29, 58, 700, 1400, 2100, 2999} {
		fsTiny.Set(ord)
		if ord%29 != 0 {
			liveWant++
		}
	}
	gotTinyMem, err := idx.SearchFilterSetWithOptionsInto(query, 10, 16, fsTiny, nil, FilterSearchOptions{ExactScanThreshold: 1}, sc, nil)
	if err != nil || len(gotTinyMem) != liveWant {
		t.Fatalf("under-fill fallback mem: len=%d want=%d err=%v", len(gotTinyMem), liveWant, err)
	}
	gotTinySealed, err := sealed.SearchFilterSetWithOptionsInto(query, 10, 16, fsTiny, nil, FilterSearchOptions{ExactScanThreshold: 1}, sc, nil)
	if err != nil || len(gotTinySealed) != liveWant {
		t.Fatalf("under-fill fallback sealed: len=%d want=%d err=%v", len(gotTinySealed), liveWant, err)
	}
	for i := range gotTinyMem {
		if gotTinyMem[i].ID != gotTinySealed[i].ID {
			t.Fatalf("under-fill fallback mismatch at %d: mem=%+v sealed=%+v", i, gotTinyMem[i], gotTinySealed[i])
		}
	}

	// P2: When a legacy closure Filter is supplied alongside a large FilterSet,
	// under-fill must NOT trigger an exact scan over the whole FilterSet.
	rejectAllCalls := 0
	fsWide := filterset.NewFull(numDocs)
	gotClosure, err := idx.SearchFilterSetWithOptionsInto(
		query,
		10,
		16,
		fsWide,
		func(uint64) bool {
			rejectAllCalls++
			return false
		},
		FilterSearchOptions{ExactScanThreshold: 1},
		sc,
		nil,
	)
	if err != nil || len(gotClosure) != 0 {
		t.Fatalf("legacy reject-all closure got (%d, %v), want (0, nil)", len(gotClosure), err)
	}
	if rejectAllCalls >= numDocs {
		t.Fatalf("legacy closure triggered full exact-scan fallback (%d calls >= %d docs)", rejectAllCalls, numDocs)
	}
}

func TestHNSWFilterSetRandomizedDifferential(t *testing.T) {
	const (
		numDocs = 600
		dim     = 24
		topK    = 12
	)
	rng := rand.New(rand.NewSource(424242))
	idx, err := New(Config{
		Dim:             dim,
		Metric:          MetricCosine,
		Quantization:    QuantNone,
		KeepFloat32:     true,
		M:               16,
		EfConstruction:  64,
		EfSearch:        48,
		InitialCapacity: numDocs,
	})
	if err != nil {
		t.Fatal(err)
	}
	vecs := make([][]float32, numDocs)
	for i := 0; i < numDocs; i++ {
		v := makeFilterTestUnitVec(rng, dim)
		vecs[i] = v
		if err := idx.Insert(uint64(500+3*i), v); err != nil {
			t.Fatal(err)
		}
	}
	deleted := make([]bool, numDocs)
	for i := 0; i < numDocs; i += 19 {
		idx.Delete(uint64(500 + 3*i))
		deleted[i] = true
	}

	sealedPath := filepath.Join(t.TempDir(), "diff.vhnsw2")
	if err := SealV2(sealedPath, idx, WithSealGeneration(9)); err != nil {
		t.Fatal(err)
	}
	sealed, err := OpenSealedV2(sealedPath)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = sealed.Close() }()

	sc := NewSearchScratch(dim, QuantNone, numDocs)
	maxOrds := []uint32{numDocs - 120, numDocs, numDocs + 200}
	densities := []struct {
		name string
		kind int // 0=empty, 1=single, 2=sparse~2%, 3=half~50%, 4=full
	}{
		{"empty", 0},
		{"single", 1},
		{"sparse2pct", 2},
		{"half50pct", 3},
		{"full100pct", 4},
	}

	for _, maxOrd := range maxOrds {
		for _, dens := range densities {
			fs := filterset.New(maxOrd)
			switch dens.kind {
			case 0:
			case 1:
				ord := uint32(rng.Intn(int(maxOrd)))
				for ord < numDocs && deleted[ord] {
					ord = (ord + 1) % maxOrd
				}
				fs.Set(ord)
			case 2:
				for ord := uint32(0); ord < maxOrd; ord++ {
					if rng.Intn(50) == 0 {
						fs.Set(ord)
					}
				}
			case 3:
				for ord := uint32(0); ord < maxOrd; ord++ {
					if rng.Intn(2) == 0 {
						fs.Set(ord)
					}
				}
			case 4:
				fs.SetAll()
			}

			q := makeFilterTestUnitVec(rng, dim)

			// Brute-force post-filtered exact reference using idx's own exact scorer.
			var refOrds []uint32
			for ord := uint32(0); ord < numDocs; ord++ {
				if !deleted[ord] && fs.Has(ord) {
					refOrds = append(refOrds, ord)
				}
			}
			refDists := make([]float32, len(refOrds))
			refFound := make([]bool, len(refOrds))
			if err := idx.ScoreExactOrdinalsBatchWithScratch(q, refOrds, sc, refDists, refFound); err != nil {
				t.Fatal(err)
			}
			ref := make([]SearchResult, 0, len(refOrds))
			for i, ord := range refOrds {
				if refFound[i] {
					ref = append(ref, SearchResult{ID: uint64(500 + 3*int(ord)), Distance: refDists[i]})
				}
			}
			sortResults(ref)
			if len(ref) > topK {
				ref = ref[:topK]
			}

			// 1. Exact band: must be bit-exact against reference on both Index and SealedIndexV2.
			for _, tc := range []struct {
				name string
				fn   func(opts FilterSearchOptions) ([]SearchResult, error)
			}{
				{"mem", func(opts FilterSearchOptions) ([]SearchResult, error) {
					return idx.SearchFilterSetWithOptionsInto(q, topK, 48, fs, nil, opts, sc, nil)
				}},
				{"sealed", func(opts FilterSearchOptions) ([]SearchResult, error) {
					return sealed.SearchFilterSetWithOptionsInto(q, topK, 48, fs, nil, opts, sc, nil)
				}},
			} {
				gotExact, err := tc.fn(FilterSearchOptions{ExactScanThreshold: int(maxOrd) + 10})
				if err != nil {
					t.Fatalf("%s maxOrd=%d %s exact: %v", tc.name, maxOrd, dens.name, err)
				}
				if len(gotExact) != len(ref) {
					t.Fatalf("%s maxOrd=%d %s exact: len=%d want=%d", tc.name, maxOrd, dens.name, len(gotExact), len(ref))
				}
				for i := range ref {
					if gotExact[i].ID != ref[i].ID || math.Float32bits(gotExact[i].Distance) != math.Float32bits(ref[i].Distance) {
						t.Fatalf("%s maxOrd=%d %s exact[%d]: got=%+v want=%+v", tc.name, maxOrd, dens.name, i, gotExact[i], ref[i])
					}
				}

				// 2. Graph band (with threshold=1 enabling under-fill fallback):
				// must return exact count and strictly valid live filtered members.
				gotGraph, err := tc.fn(FilterSearchOptions{ExactScanThreshold: 1})
				if err != nil {
					t.Fatalf("%s maxOrd=%d %s graph: %v", tc.name, maxOrd, dens.name, err)
				}
				if len(gotGraph) != len(ref) {
					t.Fatalf("%s maxOrd=%d %s graph: len=%d want=%d", tc.name, maxOrd, dens.name, len(gotGraph), len(ref))
				}
				for _, r := range gotGraph {
					ord, ok := idx.ResolveOrdinal(r.ID)
					if !ok || !fs.Has(ord) {
						t.Fatalf("%s maxOrd=%d %s graph returned invalid docID %d (ord=%d ok=%v)", tc.name, maxOrd, dens.name, r.ID, ord, ok)
					}
				}
			}
		}
	}
}

func BenchmarkHNSWExactScanNarrowFilter1024SQ8(b *testing.B) {
	const (
		numDocs = 10000
		dim     = 1024
		topK    = 10
	)
	rng := rand.New(rand.NewSource(777))
	idx, err := New(Config{
		Dim:             dim,
		Metric:          MetricCosine,
		Quantization:    QuantSQ8,
		KeepFloat32:     false,
		M:               16,
		EfConstruction:  32,
		EfSearch:        32,
		InitialCapacity: numDocs,
	})
	if err != nil {
		b.Fatal(err)
	}
	vec := make([]float32, dim)
	for i := 0; i < numDocs; i++ {
		var sum float64
		for j := range vec {
			x := rng.NormFloat64()
			vec[j] = float32(x)
			sum += x * x
		}
		inv := float32(1.0 / math.Sqrt(sum))
		for j := range vec {
			vec[j] *= inv
		}
		if err := idx.Insert(uint64(i), vec); err != nil {
			b.Fatal(err)
		}
	}
	sealedPath := filepath.Join(b.TempDir(), "bench.vhnsw2")
	if err := SealV2(sealedPath, idx, WithSealGeneration(1)); err != nil {
		b.Fatal(err)
	}
	sealed, err := OpenSealedV2(sealedPath)
	if err != nil {
		b.Fatal(err)
	}
	defer func() { _ = sealed.Close() }()

	query := makeFilterTestUnitVec(rng, dim)

	for _, survivors := range []int{100, 1000, 5000} {
		fs := filterset.New(numDocs)
		step := uint32(numDocs / survivors)
		for ord := uint32(0); ord < numDocs && fs.Popcount() < survivors; ord += step {
			fs.Set(ord)
		}
		name := "Survivors_" + string(rune('0'+survivors/1000)) + "k"
		if survivors == 100 {
			name = "Survivors_100"
		}
		b.Run("SealedV2_"+name, func(b *testing.B) {
			sc := NewSearchScratch(dim, QuantSQ8, numDocs)
			dst := make([]SearchResult, 0, topK)
			var err error
			dst, err = sealed.SearchFilterSetInto(query, topK, 32, fs, sc, dst)
			if err != nil || len(dst) != topK {
				b.Fatalf("warmup: len=%d err=%v", len(dst), err)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				dst, err = sealed.SearchFilterSetInto(query, topK, 32, fs, sc, dst[:0])
				if err != nil || len(dst) != topK {
					b.Fatalf("search failed: len=%d err=%v", len(dst), err)
				}
			}
		})
	}
}
