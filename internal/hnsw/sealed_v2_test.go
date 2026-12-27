package hnsw

import (
	"encoding/binary"
	"errors"
	"math"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"unsafe"

	"github.com/thesyncim/vibedb/internal/idxutil/sealed"
	"github.com/thesyncim/vibedb/internal/memlife"
	"github.com/thesyncim/vibedb/internal/storeio"
)

func recomputeContainerCRCs(b []byte) {
	if len(b) < storeio.SectionAlign {
		return
	}
	secCount := binary.LittleEndian.Uint32(b[20:24])
	if secCount > storeio.MaxSealedSections {
		return
	}
	for i := uint32(0); i < secCount; i++ {
		off := storeio.SealedHeaderSize + int(i)*storeio.SealedSectionDescSize
		if off+storeio.SealedSectionDescSize > storeio.SectionAlign {
			break
		}
		secOff := binary.LittleEndian.Uint64(b[off+8 : off+16])
		secLen := binary.LittleEndian.Uint64(b[off+16 : off+24])
		if secLen > 0 && secOff <= uint64(len(b)) && secLen <= uint64(len(b))-secOff {
			crc := storeio.CRC32C(b[secOff : secOff+secLen])
			binary.LittleEndian.PutUint32(b[off+24:off+28], crc)
		}
	}
	var pageNoCRC [storeio.SectionAlign - 4]byte
	copy(pageNoCRC[0:52], b[0:52])
	copy(pageNoCRC[52:], b[56:storeio.SectionAlign])
	binary.LittleEndian.PutUint32(b[52:56], storeio.CRC32C(pageNoCRC[:]))
}

func TestSealedV2LayoutSizesAndOffsets(t *testing.T) {
	if got := unsafe.Sizeof(vhnswV2Meta{}); got != vhnswV2MetaSize {
		t.Fatalf("sizeof(vhnswV2Meta) = %d, want %d", got, vhnswV2MetaSize)
	}
	if got := unsafe.Sizeof(sq8Meta{}); got != sq8MetaBytes {
		t.Fatalf("sizeof(sq8Meta) = %d, want %d", got, sq8MetaBytes)
	}
	if got := unsafe.Sizeof(sq4Meta{}); got != sq4MetaBytes {
		t.Fatalf("sizeof(sq4Meta) = %d, want %d", got, sq4MetaBytes)
	}
	if got := unsafe.Offsetof(sq8Meta{}.sumR); got != 8 {
		t.Fatalf("offsetof(sq8Meta.sumR) = %d, want 8", got)
	}
}

func assertSealedHNSWCapEqLen(t *testing.T, s *SealedIndexV2) {
	t.Helper()
	if cap(s.ordinals.ExternalIDs()) != len(s.ordinals.ExternalIDs()) {
		t.Fatalf("extIDs cap=%d != len=%d", cap(s.ordinals.ExternalIDs()), len(s.ordinals.ExternalIDs()))
	}
	if cap(s.deleted) != len(s.deleted) {
		t.Fatalf("deleted cap=%d != len=%d", cap(s.deleted), len(s.deleted))
	}
	if cap(s.nodeLevels) != len(s.nodeLevels) {
		t.Fatalf("nodeLevels cap=%d != len=%d", cap(s.nodeLevels), len(s.nodeLevels))
	}
	if cap(s.l0Count) != len(s.l0Count) {
		t.Fatalf("l0Count cap=%d != len=%d", cap(s.l0Count), len(s.l0Count))
	}
	if cap(s.l0Neighbors) != len(s.l0Neighbors) {
		t.Fatalf("l0Neighbors cap=%d != len=%d", cap(s.l0Neighbors), len(s.l0Neighbors))
	}
	if cap(s.upperOffset) != len(s.upperOffset) {
		t.Fatalf("upperOffset cap=%d != len=%d", cap(s.upperOffset), len(s.upperOffset))
	}
	if cap(s.upperCounts) != len(s.upperCounts) {
		t.Fatalf("upperCounts cap=%d != len=%d", cap(s.upperCounts), len(s.upperCounts))
	}
	if cap(s.upperNeighbors) != len(s.upperNeighbors) {
		t.Fatalf("upperNeighbors cap=%d != len=%d", cap(s.upperNeighbors), len(s.upperNeighbors))
	}
	if cap(s.store.f32) != len(s.store.f32) {
		t.Fatalf("store.f32 cap=%d != len=%d", cap(s.store.f32), len(s.store.f32))
	}
	if cap(s.store.sq8) != len(s.store.sq8) {
		t.Fatalf("store.sq8 cap=%d != len=%d", cap(s.store.sq8), len(s.store.sq8))
	}
	if cap(s.store.meta) != len(s.store.meta) {
		t.Fatalf("store.meta cap=%d != len=%d", cap(s.store.meta), len(s.store.meta))
	}
	if cap(s.store.sq4) != len(s.store.sq4) {
		t.Fatalf("store.sq4 cap=%d != len=%d", cap(s.store.sq4), len(s.store.sq4))
	}
	if cap(s.store.sq4Meta) != len(s.store.sq4Meta) {
		t.Fatalf("store.sq4Meta cap=%d != len=%d", cap(s.store.sq4Meta), len(s.store.sq4Meta))
	}
}

func TestSealedV2ParityAndBitExactSumR(t *testing.T) {
	const (
		numV = 300
		k    = 10
		ef   = 48
	)

	cases := []struct {
		name string
		cfg  Config
		del  bool
	}{
		{
			name: "SQ8_Pure_Cosine",
			cfg:  Config{Dim: 128, Metric: MetricCosine, Quantization: QuantSQ8, KeepFloat32: false, M: 16, EfConstruction: 64, EfSearch: ef, Seed: 7},
		},
		{
			name: "SQ8_Pure_L2_Tombstones",
			cfg:  Config{Dim: 128, Metric: MetricL2, Quantization: QuantSQ8, KeepFloat32: false, M: 16, EfConstruction: 64, EfSearch: ef, Seed: 11},
			del:  true,
		},
		{
			name: "SQ8_Rerank_Cosine",
			cfg:  Config{Dim: 128, Metric: MetricCosine, Quantization: QuantSQ8, KeepFloat32: true, RerankFactor: 4, M: 16, EfConstruction: 64, EfSearch: ef, Seed: 13},
		},
		{
			name: "SQ8_Pure_IP",
			cfg:  Config{Dim: 96, Metric: MetricInnerProduct, Quantization: QuantSQ8, KeepFloat32: false, M: 12, EfConstruction: 48, EfSearch: ef, Seed: 17},
		},
		{
			name: "SQ4_OddDim_Cosine",
			cfg:  Config{Dim: 127, Metric: MetricCosine, Quantization: QuantSQ4, KeepFloat32: false, M: 16, EfConstruction: 64, EfSearch: ef, Seed: 19},
		},
		{
			name: "SQ4_Rerank_L2",
			cfg:  Config{Dim: 64, Metric: MetricL2, Quantization: QuantSQ4, KeepFloat32: true, RerankFactor: 4, M: 12, EfConstruction: 48, EfSearch: ef, Seed: 23},
			del:  true,
		},
		{
			name: "F32_Cosine",
			cfg:  Config{Dim: 64, Metric: MetricCosine, Quantization: QuantNone, M: 16, EfConstruction: 64, EfSearch: ef, Seed: 29},
		},
	}

	dir := t.TempDir()
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			vecs := makeClusteredVectors(numV, tc.cfg.Dim, 10, 0.25, 1001)
			queries := makeClusteredVectors(5, tc.cfg.Dim, 10, 0.25, 2002)

			idx, err := New(tc.cfg)
			if err != nil {
				t.Fatalf("New: %v", err)
			}
			for i, v := range vecs {
				if err := idx.Insert(uint64(1000+i*7), v); err != nil {
					t.Fatalf("Insert(%d): %v", i, err)
				}
			}
			if tc.del {
				for i := 0; i < numV; i += 5 {
					idx.Delete(uint64(1000 + i*7))
				}
			}

			path := filepath.Join(dir, tc.name+".vhnsw2")
			tierA := uint32(numV / 2)
			if err := SealV2(path, idx, WithSealGeneration(99), WithSealTierACount(tierA)); err != nil {
				t.Fatalf("SealV2: %v", err)
			}

			// Mismatched expected generation fails closed.
			if _, err := OpenSealedV2(path, WithExpectedGeneration(98)); !errors.Is(err, storeio.ErrOrdinalSpaceMismatch) {
				t.Fatalf("mismatched generation got %v, want ErrOrdinalSpaceMismatch", err)
			}

			sealed, err := OpenSealedV2(path,
				WithVerifyFullSHA256(true),
				WithPrewarm(true),
				WithMlock(true),
				WithExpectedGeneration(99),
			)
			if err != nil {
				t.Fatalf("OpenSealedV2: %v", err)
			}
			defer func() { _ = sealed.Close() }()

			// Re-open with matching and mismatched OrdinalFingerprint.
			fp := sealed.OrdinalFingerprint()
			sealed2, err := OpenSealedV2(path, WithExpectedOrdinalFingerprint(fp))
			if err != nil {
				t.Fatalf("OpenSealedV2(matching fp): %v", err)
			}
			if !sealed.SameOrdinalSpace(sealed2) {
				t.Fatal("expected SameOrdinalSpace(sealed2) to be true")
			}
			_ = sealed2.Close()
			badFP := fp
			badFP.ExtIDsCRC ^= 1
			if _, err := OpenSealedV2(path, WithExpectedOrdinalFingerprint(badFP)); !errors.Is(err, storeio.ErrOrdinalSpaceMismatch) {
				t.Fatalf("mismatched fp got %v, want ErrOrdinalSpaceMismatch", err)
			}

			assertSealedHNSWCapEqLen(t, sealed)

			om := sealed.OrdinalMeta()
			if om.Generation != 99 || om.Count != uint32(numV) || om.TierACount != tierA {
				t.Fatalf("ordinal meta mismatch: %+v", om)
			}
			if extID, ok := sealed.ExternalID(0); !ok || extID != uint64(1000) {
				t.Fatalf("ExternalID(0) = (%d, %v), want (1000, true)", extID, ok)
			}
			if _, ok := sealed.ExternalID(uint32(numV)); ok {
				t.Fatalf("ExternalID(%d) unexpectedly succeeded", numV)
			}
			if err := sealed.WithOrdinals(func(ords storeio.OrdinalTable) error {
				if ords.Count() != uint32(numV) {
					t.Fatalf("WithOrdinals count=%d want=%d", ords.Count(), numV)
				}
				return nil
			}); err != nil {
				t.Fatalf("WithOrdinals: %v", err)
			}
			if sealed.Len() != idx.Len() || sealed.TotalNodes() != idx.TotalNodes() {
				t.Fatalf("counts mismatch: sealed=(%d,%d) idx=(%d,%d)", sealed.Len(), sealed.TotalNodes(), idx.Len(), idx.TotalNodes())
			}

			// Verify bit-exact SQ8Meta (including SumR!) for every ordinal.
			if tc.cfg.Quantization == QuantSQ8 {
				for u := 0; u < numV; u++ {
					want := idx.store.meta[u]
					gotO, gotS, gotSumR, gotNorm, ok := sealed.SQ8MetaAt(uint32(u))
					if !ok {
						t.Fatalf("SQ8MetaAt(%d) returned ok=false", u)
					}
					if math.Float32bits(gotO) != math.Float32bits(want.offset) ||
						math.Float32bits(gotS) != math.Float32bits(want.scale) ||
						math.Float32bits(gotSumR) != math.Float32bits(want.sumR) ||
						math.Float32bits(gotNorm) != math.Float32bits(want.normSqR) {
						t.Fatalf("ord %d sq8Meta bit mismatch: got=(%v,%v,%v,%v) want=%+v", u, gotO, gotS, gotSumR, gotNorm, want)
					}
				}
			}

			// Verify ScoreExactBatchWithScratch requires explicit BuildDocIDLookup opt-in.
			batchOrds := []uint32{0, 1, uint32(numV / 2), uint32(numV - 1), uint32(numV + 5)}
			batchDocIDs := make([]uint64, len(batchOrds))
			for i, o := range batchOrds {
				if id, ok := sealed.ExternalID(o); ok {
					batchDocIDs[i] = id
				} else {
					batchDocIDs[i] = 999999999
				}
			}
			wantDists := make([]float32, len(batchOrds))
			wantFound := make([]bool, len(batchOrds))
			gotOrdDists := make([]float32, len(batchOrds))
			gotOrdFound := make([]bool, len(batchOrds))
			gotDocDists := make([]float32, len(batchOrds))
			gotDocFound := make([]bool, len(batchOrds))

			scratch := NewSearchScratch(tc.cfg.Dim, tc.cfg.Quantization, numV)
			if err := sealed.ScoreExactBatchWithScratch(queries[0], batchDocIDs, scratch, gotDocDists, gotDocFound); !errors.Is(err, ErrDocIDLookupNotBuilt) {
				t.Fatalf("ScoreExactBatchWithScratch before BuildDocIDLookup got %v, want ErrDocIDLookupNotBuilt", err)
			}
			if err := sealed.BuildDocIDLookup(); err != nil {
				t.Fatalf("BuildDocIDLookup: %v", err)
			}

			// Verify exact search parity (unfiltered + filtered + ordinals + ScoreExactBatch).
			wantDst := make([]SearchResult, 0, k)
			gotDst := make([]SearchResult, 0, k)
			ordDst := make([]OrdinalResult, 0, k)

			for qi, q := range queries {
				wantDst, err = idx.SearchInto(q, k, ef, wantDst)
				if err != nil {
					t.Fatalf("idx.SearchInto(%d): %v", qi, err)
				}
				gotDst, err = sealed.SearchInto(q, k, ef, gotDst)
				if err != nil {
					t.Fatalf("sealed.SearchInto(%d): %v", qi, err)
				}
				if len(gotDst) != len(wantDst) {
					t.Fatalf("q=%d len=%d want=%d", qi, len(gotDst), len(wantDst))
				}
				for i := range wantDst {
					if gotDst[i].ID != wantDst[i].ID || math.Float32bits(gotDst[i].Distance) != math.Float32bits(wantDst[i].Distance) {
						t.Fatalf("q=%d hit[%d] mismatch: got=%+v want=%+v", qi, i, gotDst[i], wantDst[i])
					}
				}

				ordDst, err = sealed.SearchOrdinalsInto(q, k, ef, nil, scratch, ordDst)
				if err != nil {
					t.Fatalf("sealed.SearchOrdinalsInto(%d): %v", qi, err)
				}
				if len(ordDst) != len(wantDst) {
					t.Fatalf("q=%d ordDst len=%d want=%d", qi, len(ordDst), len(wantDst))
				}
				for i := range wantDst {
					extID, extOK := sealed.ExternalID(ordDst[i].Ordinal)
					if ordDst[i].DocID != wantDst[i].ID ||
						!extOK || extID != ordDst[i].DocID ||
						math.Float32bits(ordDst[i].Distance) != math.Float32bits(wantDst[i].Distance) {
						t.Fatalf("q=%d ordHit[%d] mismatch: got=%+v want=%+v", qi, i, ordDst[i], wantDst[i])
					}
				}

				filterFn := func(docID uint64) bool { return docID%2 == 0 }
				wantDst, err = idx.SearchFilteredInto(q, k, ef, filterFn, wantDst)
				if err != nil {
					t.Fatalf("idx.SearchFilteredInto(%d): %v", qi, err)
				}
				gotDst, err = sealed.SearchFilteredInto(q, k, ef, filterFn, gotDst)
				if err != nil {
					t.Fatalf("sealed.SearchFilteredInto(%d): %v", qi, err)
				}
				if len(gotDst) != len(wantDst) {
					t.Fatalf("q=%d filtered len=%d want=%d", qi, len(gotDst), len(wantDst))
				}
				for i := range wantDst {
					if gotDst[i].ID != wantDst[i].ID || math.Float32bits(gotDst[i].Distance) != math.Float32bits(wantDst[i].Distance) {
						t.Fatalf("q=%d filtered hit[%d] mismatch: got=%+v want=%+v", qi, i, gotDst[i], wantDst[i])
					}
				}

				if err := idx.ScoreExactBatchWithScratch(q, batchDocIDs, scratch, wantDists, wantFound); err != nil {
					t.Fatalf("idx.ScoreExactBatchWithScratch: %v", err)
				}
				if err := sealed.ScoreExactOrdinalsBatchWithScratch(q, batchOrds, scratch, gotOrdDists, gotOrdFound); err != nil {
					t.Fatalf("sealed.ScoreExactOrdinalsBatchWithScratch: %v", err)
				}
				if err := sealed.ScoreExactBatchWithScratch(q, batchDocIDs, scratch, gotDocDists, gotDocFound); err != nil {
					t.Fatalf("sealed.ScoreExactBatchWithScratch: %v", err)
				}
				for i := range batchOrds {
					if gotOrdFound[i] != wantFound[i] || math.Float32bits(gotOrdDists[i]) != math.Float32bits(wantDists[i]) {
						t.Fatalf("q=%d ord batch[%d] mismatch: got=(%v,%v) want=(%v,%v)", qi, i, gotOrdFound[i], gotOrdDists[i], wantFound[i], wantDists[i])
					}
					if gotDocFound[i] != wantFound[i] || math.Float32bits(gotDocDists[i]) != math.Float32bits(wantDists[i]) {
						t.Fatalf("q=%d doc batch[%d] mismatch: got=(%v,%v) want=(%v,%v)", qi, i, gotDocFound[i], gotDocDists[i], wantFound[i], wantDists[i])
					}
				}
			}

			// Verify idempotent Close and post-Close rejection.
			if err := sealed.Close(); err != nil {
				t.Fatalf("Close 1: %v", err)
			}
			if err := sealed.Close(); err != nil {
				t.Fatalf("Close 2: %v", err)
			}
			if _, err := sealed.SearchInto(queries[0], k, ef, gotDst); !errors.Is(err, storeio.ErrSealedClosed) {
				t.Fatalf("post-Close SearchInto err = %v, want ErrSealedClosed", err)
			}
			if _, ok := sealed.ExternalID(0); ok {
				t.Fatal("post-Close ExternalID(0) unexpectedly succeeded")
			}
			if err := sealed.WithOrdinals(func(storeio.OrdinalTable) error { return nil }); !errors.Is(err, storeio.ErrSealedClosed) {
				t.Fatalf("post-Close WithOrdinals err = %v, want ErrSealedClosed", err)
			}
			if sealed.OrdinalFingerprint() != fp || sealed.OrdinalMeta() != om {
				t.Fatal("post-Close cached OrdinalFingerprint/OrdinalMeta drifted")
			}
		})
	}
}

func TestSealedV2ConcurrentCloseAndSearch(t *testing.T) {
	const (
		dim  = 64
		numV = 128
		k    = 8
		ef   = 32
	)
	vecs := makeClusteredVectors(numV, dim, 6, 0.25, 31337)
	query := makeClusteredVectors(1, dim, 6, 0.25, 41414)[0]
	idx, err := New(Config{Dim: dim, Metric: MetricCosine, Quantization: QuantSQ8, M: 16, EfConstruction: 48, EfSearch: ef, Seed: 5})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	for i, v := range vecs {
		if err := idx.Insert(uint64(i+1), v); err != nil {
			t.Fatalf("Insert: %v", err)
		}
	}
	path := filepath.Join(t.TempDir(), "race.vhnsw2")
	if err := SealV2(path, idx); err != nil {
		t.Fatalf("SealV2: %v", err)
	}

	for iter := 0; iter < 6; iter++ {
		sealed, err := OpenSealedV2(path)
		if err != nil {
			t.Fatalf("OpenSealedV2: %v", err)
		}
		var wg sync.WaitGroup
		start := make(chan struct{})
		for g := 0; g < 8; g++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				dst := make([]SearchResult, 0, k)
				sc := NewSearchScratch(dim, QuantSQ8, numV)
				outD := make([]float32, 2)
				outF := make([]bool, 2)
				<-start
				for j := 0; j < 100; j++ {
					var e error
					dst, e = sealed.SearchFilteredWithScratch(query, k, ef, nil, sc, dst)
					if e != nil && !errors.Is(e, storeio.ErrSealedClosed) {
						t.Errorf("unexpected Search error: %v", e)
						return
					}
					if e := sealed.ScoreExactOrdinalsBatchWithScratch(query, []uint32{0, numV - 1}, sc, outD, outF); e != nil && !errors.Is(e, storeio.ErrSealedClosed) {
						t.Errorf("unexpected ScoreExact error: %v", e)
						return
					}
					_ = sealed.OrdinalFingerprint()
					_ = sealed.OrdinalMeta()
					if id, ok := sealed.ExternalID(uint32(j % numV)); ok && id != uint64((j%numV)+1) {
						t.Errorf("unexpected ExternalID: got %d", id)
						return
					}
					if e := sealed.WithOrdinals(func(ords storeio.OrdinalTable) error {
						if id, ok := ords.ExternalID(0); !ok || id != 1 {
							return errors.New("unexpected ordinal 0 id")
						}
						return nil
					}); e != nil && !errors.Is(e, storeio.ErrSealedClosed) {
						t.Errorf("unexpected WithOrdinals error: %v", e)
						return
					}
				}
			}()
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			_ = sealed.Close()
		}()
		close(start)
		wg.Wait()
	}
}

func TestSealedV2GoldenCrossKernelParity(t *testing.T) {
	// Deterministic fixture verifying identical top-k doc IDs and cross-kernel
	// score parity under BOTH GOEXPERIMENT=simd and non-SIMD builds.
	const (
		dim  = 64
		numV = 64
		k    = 5
		ef   = 32
	)
	vecs := makeClusteredVectors(numV, dim, 4, 0.2, 12345)
	query := makeClusteredVectors(1, dim, 4, 0.2, 67890)[0]

	cases := []struct {
		name string
		cfg  Config
		tol  float32
	}{
		{name: "SQ8_Pure_Cosine", cfg: Config{Dim: dim, Metric: MetricCosine, Quantization: QuantSQ8, KeepFloat32: false, M: 12, EfConstruction: 48, EfSearch: ef, Seed: 77}, tol: 1e-5},
		{name: "SQ8_Rerank_L2", cfg: Config{Dim: dim, Metric: MetricL2, Quantization: QuantSQ8, KeepFloat32: true, RerankFactor: 4, M: 12, EfConstruction: 48, EfSearch: ef, Seed: 77}, tol: 1e-5},
		{name: "SQ4_Pure_Cosine", cfg: Config{Dim: dim, Metric: MetricCosine, Quantization: QuantSQ4, KeepFloat32: false, M: 12, EfConstruction: 48, EfSearch: ef, Seed: 77}, tol: 1e-5},
		{name: "F32_Cosine", cfg: Config{Dim: dim, Metric: MetricCosine, Quantization: QuantNone, M: 12, EfConstruction: 48, EfSearch: ef, Seed: 77}, tol: 1e-5},
	}

	dir := t.TempDir()
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			idx, err := New(tc.cfg)
			if err != nil {
				t.Fatalf("New: %v", err)
			}
			for i, v := range vecs {
				if err := idx.Insert(uint64(i+1), v); err != nil {
					t.Fatalf("Insert: %v", err)
				}
			}
			path := filepath.Join(dir, tc.name+".vhnsw2")
			if err := SealV2(path, idx); err != nil {
				t.Fatalf("SealV2: %v", err)
			}
			sealed, err := OpenSealedV2(path, WithVerifyFullSHA256(true))
			if err != nil {
				t.Fatalf("OpenSealedV2: %v", err)
			}
			defer func() { _ = sealed.Close() }()

			got, err := sealed.SearchInto(query, k, ef, nil)
			if err != nil || len(got) != k {
				t.Fatalf("SearchInto: len=%d err=%v", len(got), err)
			}

			// Compare sealed SIMD/scalar scores directly against portable scalar oracle
			// over the exact same sealed vectors and query!
			qf := append([]float32(nil), query...)
			if tc.cfg.Metric == MetricCosine {
				normalizeL2Into(query, qf)
			}
			var sumQ float64
			for _, v := range qf {
				sumQ += float64(v)
			}
			for i, hit := range got {
				ord := uint32(hit.ID - 1)
				var want float32
				switch {
				case tc.cfg.KeepFloat32 || tc.cfg.Quantization == QuantNone:
					v := sealed.store.vecF32(ord)
					if tc.cfg.Metric == MetricCosine {
						d := 1 - dotF32Scalar(qf, v)
						if d < 0 {
							d = 0
						}
						want = d
					} else {
						want = float32(math.Sqrt(float64(l2SqF32Scalar(qf, v))))
					}
				case tc.cfg.Quantization == QuantSQ8:
					m := sealed.store.meta[ord]
					code := sealed.store.vecSQ8(ord)
					dot := m.offset*float32(sumQ) + m.scale*dotF32SQ8SignedScalar(qf, code)
					d := 1 - dot
					if d < 0 {
						d = 0
					}
					want = d
				case tc.cfg.Quantization == QuantSQ4:
					m := sealed.store.sq4Meta[ord]
					packed := sealed.store.vecSQ4(ord)
					dot := m.minVal*float32(sumQ) + m.scale*dotF32SQ4Scalar(qf, packed, dim)
					d := 1 - dot
					if d < 0 {
						d = 0
					}
					want = d
				}
				diff := float32(math.Abs(float64(hit.Distance - want)))
				if diff > tc.tol {
					t.Fatalf("hit[%d] (id=%d): sealed=%g scalar_oracle=%g diff=%g > tol=%g", i, hit.ID, hit.Distance, want, diff, tc.tol)
				}
			}
		})
	}
}

func TestSealedV2EmptyIndex(t *testing.T) {
	idx, err := New(Config{Dim: 32, Metric: MetricCosine, Quantization: QuantSQ8})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	path := filepath.Join(t.TempDir(), "empty.vhnsw2")
	if err := SealV2(path, idx); err != nil {
		t.Fatalf("SealV2(empty): %v", err)
	}
	sealed, err := OpenSealedV2(path, WithVerifyFullSHA256(true))
	if err != nil {
		t.Fatalf("OpenSealedV2(empty): %v", err)
	}
	defer func() { _ = sealed.Close() }()

	assertSealedHNSWCapEqLen(t, sealed)
	res, err := sealed.SearchInto(make([]float32, 32), 5, 16, nil)
	if err != nil || len(res) != 0 {
		t.Fatalf("empty search got (%v, %v), want empty nil", res, err)
	}
}

func TestSealedV2CorruptionAndCanonicalChecks(t *testing.T) {
	dir := t.TempDir()
	idx, err := New(Config{Dim: 32, Metric: MetricCosine, Quantization: QuantSQ8, M: 8, EfConstruction: 32, Seed: 3})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	vecs := makeClusteredVectors(32, 32, 4, 0.2, 55)
	for i, v := range vecs {
		if err := idx.Insert(uint64(i+1), v); err != nil {
			t.Fatalf("Insert: %v", err)
		}
	}
	goodPath := filepath.Join(dir, "good.vhnsw2")
	if err := SealV2(goodPath, idx); err != nil {
		t.Fatalf("SealV2: %v", err)
	}
	good, err := os.ReadFile(goodPath)
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}

	writeCorrupt := func(name string, b []byte) string {
		p := filepath.Join(dir, name)
		if err := os.WriteFile(p, b, 0o600); err != nil {
			t.Fatalf("WriteFile: %v", err)
		}
		return p
	}
	findSec := func(b []byte, wantID uint32) (descOff int, secOff, secLen uint64, ok bool) {
		secCount := binary.LittleEndian.Uint32(b[20:24])
		for i := uint32(0); i < secCount; i++ {
			off := storeio.SealedHeaderSize + int(i)*storeio.SealedSectionDescSize
			if binary.LittleEndian.Uint32(b[off:off+4]) == wantID {
				return off, binary.LittleEndian.Uint64(b[off+8 : off+16]), binary.LittleEndian.Uint64(b[off+16 : off+24]), true
			}
		}
		return 0, 0, 0, false
	}

	// 1. Bad magic.
	badMagic := append([]byte(nil), good...)
	badMagic[0] = 'X'
	if _, err := OpenSealedV2(writeCorrupt("bad_magic", badMagic)); !errors.Is(err, ErrBadMagic) {
		t.Fatalf("bad magic got %v, want ErrBadMagic", err)
	}

	// 2. Truncated file.
	if _, err := OpenSealedV2(writeCorrupt("trunc", good[:storeio.SectionAlign])); !errors.Is(err, ErrCorruptFile) {
		t.Fatalf("truncated got %v, want ErrCorruptFile", err)
	}

	// 3. Flipped byte in SQ8 section -> checksum mismatch.
	flipped := append([]byte(nil), good...)
	flipped[len(flipped)-storeio.SectionAlign+4] ^= 0x04
	if _, err := OpenSealedV2(writeCorrupt("flip", flipped)); !errors.Is(err, ErrChecksumMismatch) {
		t.Fatalf("flipped got %v, want ErrChecksumMismatch", err)
	}

	// 4. Forged out-of-range L0 neighbor ID with recomputed CRCs.
	forged := append([]byte(nil), good...)
	if _, secOff, _, ok := findSec(forged, vhnswSecL0Neighbors); ok {
		binary.LittleEndian.PutUint32(forged[secOff:secOff+4], 9999)
		recomputeContainerCRCs(forged)
	}
	if _, err := OpenSealedV2(writeCorrupt("forged_nbr", forged)); !errors.Is(err, ErrCorruptFile) {
		t.Fatalf("forged out-of-range neighbor got %v, want ErrCorruptFile", err)
	}

	// 5. SQ8 code -128 rejected fail-closed.
	badSQ8 := append([]byte(nil), good...)
	if _, secOff, _, ok := findSec(badSQ8, vhnswSecSQ8Vectors); ok {
		badSQ8[secOff] = 0x80 // int8(-128)
		recomputeContainerCRCs(badSQ8)
	}
	if _, err := OpenSealedV2(writeCorrupt("sq8_neg128", badSQ8)); !errors.Is(err, ErrCorruptFile) {
		t.Fatalf("SQ8 -128 got %v, want ErrCorruptFile", err)
	}

	// 6. Non-zero unused L0 neighbor slot rejected fail-closed.
	dirtySlot := append([]byte(nil), good...)
	mutatedDirtySlot := false
	if _, cntOff, _, okCnt := findSec(dirtySlot, vhnswSecL0Count); okCnt {
		if _, nbrOff, _, okNbr := findSec(dirtySlot, vhnswSecL0Neighbors); okNbr {
			maxM0 := int(idx.maxM0)
			for u := 0; u < 32; u++ {
				degOff := cntOff + uint64(u)*2
				deg := int(binary.LittleEndian.Uint16(dirtySlot[degOff : degOff+2]))
				if deg < maxM0 {
					slotOff := nbrOff + uint64(u*maxM0+deg)*4
					binary.LittleEndian.PutUint32(dirtySlot[slotOff:slotOff+4], 1)
					mutatedDirtySlot = true
					break
				}
			}
			if !mutatedDirtySlot {
				// All nodes reached maxM0; reduce node 0's degree by 1 and write a non-zero
				// sentinel into the now-unused slot.
				deg := int(binary.LittleEndian.Uint16(dirtySlot[cntOff : cntOff+2]))
				if deg > 0 {
					newDeg := deg - 1
					binary.LittleEndian.PutUint16(dirtySlot[cntOff:cntOff+2], uint16(newDeg))
					slotOff := nbrOff + uint64(newDeg)*4
					binary.LittleEndian.PutUint32(dirtySlot[slotOff:slotOff+4], 1)
					mutatedDirtySlot = true
				}
			}
		}
	}
	if !mutatedDirtySlot {
		t.Fatal("failed to construct dirty L0 unused slot fixture")
	}
	recomputeContainerCRCs(dirtySlot)
	if _, err := OpenSealedV2(writeCorrupt("dirty_l0_slot", dirtySlot)); !errors.Is(err, ErrCorruptFile) {
		t.Fatalf("non-zero unused l0 slot got %v, want ErrCorruptFile", err)
	}

	// 7. Wrong desc.ElemSize rejected fail-closed.
	badElem := append([]byte(nil), good...)
	if descOff, _, _, ok := findSec(badElem, vhnswSecExtIDs); ok {
		binary.LittleEndian.PutUint32(badElem[descOff+28:descOff+32], 4)
		recomputeContainerCRCs(badElem)
	}
	if _, err := OpenSealedV2(writeCorrupt("bad_elem", badElem)); !errors.Is(err, ErrCorruptFile) {
		t.Fatalf("wrong ElemSize got %v, want ErrCorruptFile", err)
	}

	// 8. EfSearch exceeding safe upper bound (386 int safety).
	badEf := append([]byte(nil), good...)
	secCount := int(binary.LittleEndian.Uint32(badEf[20:24]))
	metaStart := storeio.SealedHeaderSize + secCount*storeio.SealedSectionDescSize
	binary.LittleEndian.PutUint32(badEf[metaStart+16:metaStart+20], math.MaxUint32)
	recomputeContainerCRCs(badEf)
	if _, err := OpenSealedV2(writeCorrupt("bad_ef", badEf)); !errors.Is(err, ErrCorruptFile) {
		t.Fatalf("excessive EfSearch got %v, want ErrCorruptFile", err)
	}

	// 9. Duplicate live external IDs fail BuildDocIDLookup cleanly.
	dupIDs := append([]byte(nil), good...)
	if _, secOff, _, ok := findSec(dupIDs, vhnswSecExtIDs); ok {
		id0 := binary.LittleEndian.Uint64(dupIDs[secOff : secOff+8])
		binary.LittleEndian.PutUint64(dupIDs[secOff+8:secOff+16], id0)
		recomputeContainerCRCs(dupIDs)
	}
	sealedDup, err := OpenSealedV2(writeCorrupt("dup_extids", dupIDs))
	if err != nil {
		t.Fatalf("OpenSealedV2(dup_extids): %v", err)
	}
	defer func() { _ = sealedDup.Close() }()
	if err := sealedDup.BuildDocIDLookup(); !errors.Is(err, ErrCorruptFile) {
		t.Fatalf("BuildDocIDLookup on duplicate extIDs got %v, want ErrCorruptFile", err)
	}
}

func FuzzOpenSealedV2HNSW(f *testing.F) {
	dir := f.TempDir()
	seedConfigs := []struct {
		cfg   Config
		count int
	}{
		{Config{Dim: 16, Metric: MetricCosine, Quantization: QuantSQ8, M: 4, EfConstruction: 16}, 8},
		{Config{Dim: 16, Metric: MetricL2, Quantization: QuantNone, M: 4, EfConstruction: 16}, 6},
		{Config{Dim: 15, Metric: MetricCosine, Quantization: QuantSQ4, M: 4, EfConstruction: 16}, 6},
		{Config{Dim: 8, Metric: MetricCosine, Quantization: QuantSQ8, M: 4, EfConstruction: 16}, 0},
	}
	for i, sc := range seedConfigs {
		idx, err := New(sc.cfg)
		if err != nil {
			f.Fatalf("New seed %d: %v", i, err)
		}
		if sc.count > 0 {
			vecs := makeClusteredVectors(sc.count, sc.cfg.Dim, 2, 0.2, int64(100+i))
			for j, v := range vecs {
				if err := idx.Insert(uint64(j+1), v); err != nil {
					f.Fatalf("Insert seed: %v", err)
				}
			}
		}
		p := filepath.Join(dir, "seed.vhnsw2")
		if err := SealV2(p, idx); err != nil {
			f.Fatalf("SealV2 seed: %v", err)
		}
		raw, err := os.ReadFile(p)
		if err != nil {
			f.Fatalf("ReadFile seed: %v", err)
		}
		f.Add(raw, false)
		f.Add(raw, true)
		if len(raw) > storeio.SectionAlign {
			f.Add(raw[:storeio.SectionAlign], true)
		}
	}
	f.Add([]byte("VHNSW002"), false)
	f.Add([]byte{}, false)

	f.Fuzz(func(t *testing.T, data []byte, fixCRCs bool) {
		if len(data) == 0 || len(data) > 4<<20 {
			return
		}
		aligned := make([]byte, len(data))
		copy(aligned, data)
		if fixCRCs {
			recomputeContainerCRCs(aligned)
		}
		region, err := storeio.NewReadOnlyRegionFromBytes(aligned)
		if err != nil {
			return
		}
		sealed, err := openSealedV2FromRegion(region)
		if err != nil {
			return
		}
		defer func() { _ = sealed.Close() }()

		q := make([]float32, sealed.Config().Dim)
		for i := range q {
			q[i] = 0.25
		}
		_, _ = sealed.SearchInto(q, 4, 8, nil)
		if sealed.TotalNodes() > 0 {
			outD := make([]float32, 1)
			outF := make([]bool, 1)
			_ = sealed.ScoreExactOrdinalsBatchWithScratch(q, []uint32{uint32(sealed.TotalNodes() - 1)}, nil, outD, outF)
		}
	})
}

func TestSealedV2MemlifeAndCloseIdempotent(t *testing.T) {
	disable := memlife.EnableDebugTracking()
	defer disable()
	before := memlife.Snapshot()

	idx, err := New(Config{Dim: 8, M: 8, EfConstruction: 32, Metric: MetricL2, KeepFloat32: true})
	if err != nil {
		t.Fatal(err)
	}
	vec := make([]float32, 8)
	for i := range uint64(32) {
		vec[0] = float32(i)
		if err := idx.Insert(i, vec); err != nil {
			t.Fatal(err)
		}
	}
	dir := t.TempDir()
	path := filepath.Join(dir, "memlife.vhnsw")
	if err := SealV2(path, idx); err != nil {
		t.Fatal(err)
	}
	sealed, err := OpenSealedV2(path)
	if err != nil {
		t.Fatal(err)
	}
	if memlife.LiveBytes(memlife.TagVGraph) <= before.Tags[memlife.TagVGraph].LiveBytes {
		t.Fatal("expected TagVGraph LiveBytes to increase while SealedIndexV2 is open")
	}
	if err := sealed.BuildDocIDLookup(); err != nil {
		t.Fatal(err)
	}
	// Populate fastScratch before closing.
	if _, err := sealed.SearchInto(vec, 4, 16, nil); err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := sealed.Close(); err != nil {
				t.Errorf("concurrent Close: %v", err)
			}
		}()
	}
	wg.Wait()
	if sealed.idToOrd.Load() != nil {
		t.Fatal("expected idToOrd cleared on Close")
	}
	if sealed.fastScratch.Load() != nil {
		t.Fatal("expected fastScratch cleared on Close")
	}
	if err := sealed.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
	// Open failure on corrupt file must not leak TagVGraph accounting.
	badPath := filepath.Join(dir, "bad.vhnsw")
	if err := os.WriteFile(badPath, []byte("not-a-valid-vhnsw"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := OpenSealedV2(badPath); err == nil {
		t.Fatal("expected OpenSealedV2 error on corrupt file")
	}
	memlife.AssertDeltaZero(t, before, memlife.TagVGraph)
}

// openSealedV2FromRegion validates a VHNSW002 container backed by an existing
// MmapRegion (used by fuzz and guard-page tests). Closes region on error.
func openSealedV2FromRegion(region *storeio.MmapRegion, opts ...OpenV2Option) (*SealedIndexV2, error) {
	oc := openConfig(opts)
	container, err := storeio.OpenSealedV2Region(region, VHNSW002Magic, oc.SealedOpenOptions)
	if err != nil {
		return nil, sealed.MapStoreIOErr(err, ErrBadMagic, ErrBadVersion, ErrChecksumMismatch, ErrCorruptFile)
	}
	return openSealedV2Container(container, oc)
}
