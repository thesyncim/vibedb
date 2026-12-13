package sparsevec

import (
	"math"
	"math/rand"
	"path/filepath"
	"sort"
	"testing"

	"github.com/thesyncim/vibedb/internal/filterset"
)

func makeFilterSparseVec(rng *rand.Rand, dim uint32, nnz int, allowNeg bool) SparseVec {
	seen := make(map[uint32]struct{}, nnz)
	idx := make([]uint32, 0, nnz)
	for len(idx) < nnz {
		t := uint32(rng.Intn(int(dim)))
		if _, ok := seen[t]; ok {
			continue
		}
		seen[t] = struct{}{}
		idx = append(idx, t)
	}
	sort.Slice(idx, func(i, j int) bool { return idx[i] < idx[j] })
	val := make([]float32, nnz)
	for i := range val {
		v := float32(0.1 + rng.Float64()*3.0)
		if allowNeg && rng.Intn(4) == 0 {
			v = -v
		}
		val[i] = v
	}
	return SparseVec{Dim: dim, Indices: idx, Values: val}
}

func assertHitsBitExact(t *testing.T, label string, got, want []Hit) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("%s: len=%d, want %d\ngot:  %v\nwant: %v", label, len(got), len(want), got, want)
	}
	for i := range want {
		if got[i].DocID != want[i].DocID || math.Float32bits(got[i].Score) != math.Float32bits(want[i].Score) {
			t.Fatalf("%s[%d]: got %+v (bits 0x%x), want %+v (bits 0x%x)",
				label, i, got[i], math.Float32bits(got[i].Score), want[i], math.Float32bits(want[i].Score))
		}
	}
}

func TestSparseFilterSetWindowPushdownParity(t *testing.T) {
	// 12,500 docs spans 4 full 4096-doc windows, exercising multi-window skipping,
	// 128-doc block skipping, deferred non-essential refinement, and exact ties.
	const (
		numDocs = 12500
		dim     = uint32(512)
		topK    = 15
	)

	modes := []struct {
		name     string
		quant    Quantization
		allowNeg bool
	}{
		{name: "QuantU16_Positive", quant: QuantU16, allowNeg: false},
		{name: "QuantU8_Positive", quant: QuantU8, allowNeg: false},
		{name: "QuantU16_Signed", quant: QuantU16, allowNeg: true},
	}

	for _, tc := range modes {
		t.Run(tc.name, func(t *testing.T) {
			rng := rand.New(rand.NewSource(9911 + int64(tc.quant)))
			idx, err := NewIndex(Config{
				Dim:             dim,
				Quantization:    tc.quant,
				InitialCapacity: numDocs,
			})
			if err != nil {
				t.Fatalf("NewIndex: %v", err)
			}

			extIDs := make([]uint64, numDocs)
			for i := 0; i < numDocs; i++ {
				extID := uint64(5000 + i*5)
				extIDs[i] = extID
				if err := idx.Insert(extID, makeFilterSparseVec(rng, dim, 10, tc.allowNeg)); err != nil {
					t.Fatalf("Insert %d: %v", i, err)
				}
			}
			for i := 0; i < numDocs; i += 37 {
				idx.Delete(extIDs[i])
			}
			idx.Seal()

			sealedPath := filepath.Join(t.TempDir(), tc.name+".vspv2")
			if err := SealV2(sealedPath, idx, WithSealGeneration(11)); err != nil {
				t.Fatalf("SealV2: %v", err)
			}
			sealed, err := OpenSealedV2(sealedPath, WithVerifyFullSHA256(true))
			if err != nil {
				t.Fatalf("OpenSealedV2: %v", err)
			}
			defer func() { _ = sealed.Close() }()

			// Build FilterSets exercising:
			//   - empty
			//   - gap across middle two 4096-doc windows (only docs in [0,200) and [12000,12500))
			//   - 0.1% (~12 docs), 1% (~125 docs), 5% (~625 docs), 50%
			fsEmpty := filterset.New(numDocs)

			fsWindowGap := filterset.New(numDocs)
			fsWindowGap.SetRange(10, 180)
			fsWindowGap.SetRange(12100, 12450)

			fs01 := filterset.New(numDocs)
			for ord := uint32(7); ord < numDocs; ord += 1000 {
				fs01.Set(ord)
			}

			fs1 := filterset.New(numDocs)
			for ord := uint32(3); ord < numDocs; ord += 100 {
				fs1.Set(ord)
			}

			fs5 := filterset.New(numDocs)
			for ord := uint32(1); ord < numDocs; ord += 20 {
				fs5.Set(ord)
			}

			fs50 := filterset.New(numDocs)
			for ord := uint32(0); ord < numDocs; ord += 2 {
				fs50.Set(ord)
			}

			filters := []struct {
				name string
				fs   *filterset.FilterSet
			}{
				{name: "Empty", fs: fsEmpty},
				{name: "WindowGap", fs: fsWindowGap},
				{name: "0.1pct", fs: fs01},
				{name: "1pct", fs: fs1},
				{name: "5pct", fs: fs5},
				{name: "50pct", fs: fs50},
			}

			scRef := NewSearchScratch()
			scMem := NewSearchScratch()
			scV2 := NewSearchScratch()

			for qi := 0; qi < 5; qi++ {
				q := makeFilterSparseVec(rng, dim, 14, tc.allowNeg)
				for _, fc := range filters {
					// Reference: post-filtering via closure matching the exact same ordinal bitset.
					closure := func(docID uint64) bool {
						ord, ok := idx.ResolveOrdinal(docID)
						return ok && fc.fs.Has(ord)
					}
					wantRef, err := idx.SearchInto(q, topK, closure, scRef)
					if err != nil {
						t.Fatalf("ref SearchInto: %v", err)
					}
					want := append([]Hit(nil), wantRef...)

					gotMem, err := idx.SearchFilterSetInto(q, topK, fc.fs, scMem)
					if err != nil {
						t.Fatalf("%s q%d mem SearchFilterSetInto: %v", fc.name, qi, err)
					}
					gotV2, err := sealed.SearchFilterSetInto(q, topK, fc.fs, scV2)
					if err != nil {
						t.Fatalf("%s q%d v2 SearchFilterSetInto: %v", fc.name, qi, err)
					}

					assertHitsBitExact(t, fc.name+"/mem", gotMem, want)
					assertHitsBitExact(t, fc.name+"/v2", gotV2, want)
				}
			}
		})
	}
}

func TestSparseFilterSetF32LaneAndClearSealedRefsCap(t *testing.T) {
	// 1. Direct unit test of scatterWindowFilterSet on a pure F32 posting list
	// (w8 == nil && w16 == nil) verifying F32 lane is used and never touches U8/U16.
	pl := &postingList{
		termID:      7,
		maxWeight:   3.5,
		docIDs:      []uint32{0, 2, 5, 10, 4095, 4096},
		wF32:        []float32{1.25, -0.5, 2.0, 3.5, 1.0, 9.0},
		blockMaxDoc: []uint32{4096},
		blockMaxW:   []float32{9.0},
		blockScale:  []float32{1.0},
	}
	var c listCursor
	c.init(pl, 2.0)
	fs := filterset.New(4097)
	fs.Set(0)
	fs.Set(5)
	fs.Set(4095)
	var scores [searchWinSize]float32
	c.scatterWindowFilterSet(0, searchWinSize, scores[:], QuantU8, 0, fs)
	if scores[0] != 2.5 || scores[2] != 0 || scores[5] != 4.0 || scores[10] != 0 || scores[4095] != 2.0 {
		t.Fatalf("scatterWindowFilterSet F32 scores = [%v, %v, %v, %v, %v], want [2.5, 0, 4, 0, 2]",
			scores[0], scores[2], scores[5], scores[10], scores[4095])
	}

	// 2. PR-1 P2-a hardening: assert SearchScratch.clearSealedRefs zeroes backing
	// arrays up to full capacity (not just len) after shrinking query term count.
	const dim = uint32(64)
	idx, err := NewIndex(Config{Dim: dim, Quantization: QuantU16, InitialCapacity: 64})
	if err != nil {
		t.Fatal(err)
	}
	for d := 0; d < 32; d++ {
		inds := make([]uint32, 12)
		vals := make([]float32, 12)
		for j := range inds {
			inds[j] = uint32(j)
			vals[j] = float32(d+j+1) * 0.1
		}
		if err := idx.Insert(uint64(d), SparseVec{Dim: dim, Indices: inds, Values: vals}); err != nil {
			t.Fatal(err)
		}
	}
	idx.Seal()
	p := filepath.Join(t.TempDir(), "clearrefs.vspv2")
	if err := SealV2(p, idx, WithSealGeneration(1)); err != nil {
		t.Fatal(err)
	}
	sealed, err := OpenSealedV2(p)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = sealed.Close() }()

	sc := NewSearchScratch()
	qLong := SparseVec{
		Dim:     dim,
		Indices: []uint32{0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11},
		Values:  []float32{1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1},
	}
	if _, err := sealed.SearchInto(qLong, 5, nil, sc); err != nil {
		t.Fatal(err)
	}
	qShort := SparseVec{Dim: dim, Indices: []uint32{0, 1}, Values: []float32{1, 1}}
	if _, err := sealed.SearchInto(qShort, 5, nil, sc); err != nil {
		t.Fatal(err)
	}
	fullCurs := sc.cursors[:cap(sc.cursors)]
	for i, cur := range fullCurs {
		if cur.pl != nil {
			t.Fatalf("scratch.cursors[%d].pl non-nil after sealed search return (len=%d cap=%d)", i, len(sc.cursors), cap(sc.cursors))
		}
	}
	fullLists := sc.sealedLists[:cap(sc.sealedLists)]
	for i, sl := range fullLists {
		if sl.docIDs != nil || sl.w8 != nil || sl.w16 != nil || sl.wF32 != nil || sl.blockMaxDoc != nil || sl.blockMaxW != nil || sl.blockScale != nil {
			t.Fatalf("scratch.sealedLists[%d] retains mmap slice header after sealed search return (cap=%d)", i, cap(sc.sealedLists))
		}
	}
}

func TestSparseFilterSetRandomizedDifferential(t *testing.T) {
	const (
		numDocs = 5200 // spans 2 4096-doc windows + partial tail
		dim     = uint32(192)
		topK    = 12
	)
	configs := []struct {
		name     string
		quant    Quantization
		allowNeg bool
	}{
		{"U8_WAND", QuantU8, false},
		{"U16_MaxScore", QuantU16, false},
		{"U16_SignedDAAT", QuantU16, true},
	}
	maxOrds := []uint32{numDocs - 700, numDocs, numDocs + 900}
	densities := []struct {
		name string
		kind int
	}{
		{"empty", 0},
		{"single", 1},
		{"sparse2pct", 2},
		{"half50pct", 3},
		{"full100pct", 4},
	}

	for _, cfg := range configs {
		t.Run(cfg.name, func(t *testing.T) {
			rng := rand.New(rand.NewSource(71717 + int64(cfg.quant)*31))
			idx, err := NewIndex(Config{
				Dim:             dim,
				Quantization:    cfg.quant,
				InitialCapacity: numDocs,
			})
			if err != nil {
				t.Fatal(err)
			}
			extIDs := make([]uint64, numDocs)
			for i := 0; i < numDocs; i++ {
				extID := uint64(10000 + i*7)
				extIDs[i] = extID
				if err := idx.Insert(extID, makeFilterSparseVec(rng, dim, 8, cfg.allowNeg)); err != nil {
					t.Fatal(err)
				}
			}
			for i := 0; i < numDocs; i += 43 {
				idx.Delete(extIDs[i])
			}
			idx.Seal()

			p := filepath.Join(t.TempDir(), "diff.vspv2")
			if err := SealV2(p, idx, WithSealGeneration(2)); err != nil {
				t.Fatal(err)
			}
			sealed, err := OpenSealedV2(p)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = sealed.Close() }()

			scRef := NewSearchScratch()
			scMem := NewSearchScratch()
			scSealed := NewSearchScratch()

			for _, maxOrd := range maxOrds {
				for _, dens := range densities {
					fs := filterset.New(maxOrd)
					switch dens.kind {
					case 0:
					case 1:
						fs.Set(uint32(rng.Intn(int(maxOrd))))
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

					q := makeFilterSparseVec(rng, dim, 6, cfg.allowNeg)

					// Unfiltered-then-post-filtered reference (bit-exact ground truth).
					allHits, err := idx.SearchWithOptionsInto(q, numDocs, nil, SearchOptions{}, scRef)
					if err != nil {
						t.Fatal(err)
					}
					want := make([]Hit, 0, topK)
					for _, h := range allHits {
						if ord, ok := idx.ResolveOrdinal(h.DocID); ok && fs.Has(ord) {
							want = append(want, h)
							if len(want) == topK {
								break
							}
						}
					}

					gotMem, err := idx.SearchFilterSetInto(q, topK, fs, scMem)
					if err != nil {
						t.Fatalf("mem maxOrd=%d %s: %v", maxOrd, dens.name, err)
					}
					if len(gotMem) != len(want) {
						t.Fatalf("mem maxOrd=%d %s: len=%d want=%d", maxOrd, dens.name, len(gotMem), len(want))
					}
					for i := range want {
						tol := float32(1e-5) * float32(math.Max(1.0, math.Abs(float64(want[i].Score))))
						if gotMem[i].DocID != want[i].DocID || float32(math.Abs(float64(gotMem[i].Score-want[i].Score))) > tol {
							t.Fatalf("mem maxOrd=%d %s[%d]: got=%+v want=%+v (tol=%v)", maxOrd, dens.name, i, gotMem[i], want[i], tol)
						}
					}

					gotSealed, err := sealed.SearchFilterSetInto(q, topK, fs, scSealed)
					if err != nil {
						t.Fatalf("sealed maxOrd=%d %s: %v", maxOrd, dens.name, err)
					}
					assertHitsBitExact(t, "sealed_vs_mem_"+dens.name, gotSealed, gotMem)
				}
			}
		})
	}
}

func TestSparseFilterSetAlphaLessThanOneDifferential(t *testing.T) {
	// P1-4: Verify FilterSet enforcement across both full-scatter and deferred
	// non-essential paths when Seismic/BMW alpha < 1.0 (approximate pruning).
	const (
		numDocs = 6000
		dim     = uint32(192)
		topK    = 15
	)
	rng := rand.New(rand.NewSource(88123))
	idx, err := NewIndex(Config{
		Dim:             dim,
		Quantization:    QuantU16,
		InitialCapacity: numDocs,
	})
	if err != nil {
		t.Fatal(err)
	}
	extIDs := make([]uint64, numDocs)
	for i := 0; i < numDocs; i++ {
		extID := uint64(3000 + 3*i)
		extIDs[i] = extID
		if err := idx.Insert(extID, makeFilterSparseVec(rng, dim, 12, false)); err != nil {
			t.Fatal(err)
		}
	}
	for i := 0; i < numDocs; i += 31 {
		idx.Delete(extIDs[i])
	}
	idx.Seal()

	p := filepath.Join(t.TempDir(), "alpha.vspv2")
	if err := SealV2(p, idx, WithSealGeneration(4)); err != nil {
		t.Fatal(err)
	}
	sealed, err := OpenSealedV2(p)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = sealed.Close() }()

	scMem := NewSearchScratch()
	scSealed := NewSearchScratch()
	for _, alpha := range []float32{0.8, 0.5} {
		for _, step := range []uint32{2, 17, 97} {
			fs := filterset.New(numDocs)
			for ord := uint32(1); ord < numDocs; ord += step {
				fs.Set(ord)
			}
			q := makeFilterSparseVec(rng, dim, 10, false)
			opts := SearchOptions{PruningFactor: alpha}

			gotMem, err := idx.SearchFilterSetWithOptionsInto(q, topK, fs, nil, opts, scMem)
			if err != nil {
				t.Fatalf("mem alpha=%v step=%d: %v", alpha, step, err)
			}
			gotSealed, err := sealed.SearchFilterSetWithOptionsInto(q, topK, fs, nil, opts, scSealed)
			if err != nil {
				t.Fatalf("sealed alpha=%v step=%d: %v", alpha, step, err)
			}
			assertHitsBitExact(t, "alpha_sealed_vs_mem", gotSealed, gotMem)
			for _, h := range gotMem {
				ord, ok := idx.ResolveOrdinal(h.DocID)
				if !ok || !fs.Has(ord) {
					t.Fatalf("alpha=%v step=%d leaked filtered/deleted docID=%d (ord=%d ok=%v)", alpha, step, h.DocID, ord, ok)
				}
			}
		}
	}
}
