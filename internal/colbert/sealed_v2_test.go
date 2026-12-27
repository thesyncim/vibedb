package colbert

import (
	"encoding/binary"
	"errors"
	"math"
	"math/rand"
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

func makeRandomTokens(rng *rand.Rand, nTok, dim int) []float32 {
	out := make([]float32, nTok*dim)
	for t := 0; t < nTok; t++ {
		var normSq float64
		base := t * dim
		for d := 0; d < dim; d++ {
			v := rng.NormFloat64()
			out[base+d] = float32(v)
			normSq += v * v
		}
		inv := float32(1.0 / math.Sqrt(normSq))
		for d := 0; d < dim; d++ {
			out[base+d] *= inv
		}
	}
	return out
}

func TestSealedV2LayoutSizesAndOffsets(t *testing.T) {
	if got := unsafe.Sizeof(vcolbV2Meta{}); got != vcolbV2MetaSize {
		t.Fatalf("sizeof(vcolbV2Meta) = %d, want %d", got, vcolbV2MetaSize)
	}
	if got := unsafe.Sizeof(SQ8Meta{}); got != 12 {
		t.Fatalf("sizeof(SQ8Meta) = %d, want 12", got)
	}
	if got := unsafe.Sizeof(Q2Meta{}); got != 12 {
		t.Fatalf("sizeof(Q2Meta) = %d, want 12", got)
	}
	if got := unsafe.Offsetof(SQ8Meta{}.SumR); got != 8 {
		t.Fatalf("offsetof(SQ8Meta.SumR) = %d, want 8", got)
	}
}

func TestBitplaneBytesForDimAtLeast8(t *testing.T) {
	for _, dim := range []int{1, 2, 7, 8, 9, 15, 16, 17, 63, 64, 127, 128, 130, 1024} {
		pb := bitplaneBytesForDim(dim)
		if pb < 8 || pb%16 != 0 {
			t.Fatalf("bitplaneBytesForDim(%d) = %d, want >= 8 and multiple of 16", dim, pb)
		}
	}
}

func assertSealedColBERTCapEqLen(t *testing.T, s *SealedIndexV2) {
	t.Helper()
	if cap(s.ordinals.ExternalIDs()) != len(s.ordinals.ExternalIDs()) {
		t.Fatalf("extIDs cap=%d != len=%d", cap(s.ordinals.ExternalIDs()), len(s.ordinals.ExternalIDs()))
	}
	if cap(s.docOffsets) != len(s.docOffsets) {
		t.Fatalf("docOffsets cap=%d != len=%d", cap(s.docOffsets), len(s.docOffsets))
	}
	if cap(s.deleted) != len(s.deleted) {
		t.Fatalf("deleted cap=%d != len=%d", cap(s.deleted), len(s.deleted))
	}
	if cap(s.f32Tokens) != len(s.f32Tokens) {
		t.Fatalf("f32Tokens cap=%d != len=%d", cap(s.f32Tokens), len(s.f32Tokens))
	}
	if cap(s.sq8Codes) != len(s.sq8Codes) {
		t.Fatalf("sq8Codes cap=%d != len=%d", cap(s.sq8Codes), len(s.sq8Codes))
	}
	if cap(s.sq8Meta) != len(s.sq8Meta) {
		t.Fatalf("sq8Meta cap=%d != len=%d", cap(s.sq8Meta), len(s.sq8Meta))
	}
	if cap(s.q2Planes) != len(s.q2Planes) {
		t.Fatalf("q2Planes cap=%d != len=%d", cap(s.q2Planes), len(s.q2Planes))
	}
	if cap(s.q2Meta) != len(s.q2Meta) {
		t.Fatalf("q2Meta cap=%d != len=%d", cap(s.q2Meta), len(s.q2Meta))
	}
	if cap(s.binPlanes) != len(s.binPlanes) {
		t.Fatalf("binPlanes cap=%d != len=%d", cap(s.binPlanes), len(s.binPlanes))
	}
	if cap(s.binScale) != len(s.binScale) {
		t.Fatalf("binScale cap=%d != len=%d", cap(s.binScale), len(s.binScale))
	}
}

func TestSealedV2BitExactMaxSimParity(t *testing.T) {
	cases := []struct {
		name string
		cfg  Config
		del  bool
	}{
		{name: "Binary_128", cfg: Config{Dim: 128, Quantization: QuantBinary}},
		{name: "Binary_130_Tombstones", cfg: Config{Dim: 130, Quantization: QuantBinary}, del: true},
		{name: "SQ8_128", cfg: Config{Dim: 128, Quantization: QuantSQ8}},
		{name: "SQ8_Asym_130", cfg: Config{Dim: 130, Quantization: QuantSQ8, AsymmetricQuery: true}, del: true},
		{name: "2Bit_128", cfg: Config{Dim: 128, Quantization: Quant2Bit}},
		{name: "2Bit_130", cfg: Config{Dim: 130, Quantization: Quant2Bit}},
		{name: "F32_128", cfg: Config{Dim: 128, Quantization: QuantF32}},
		{name: "F32_130", cfg: Config{Dim: 130, Quantization: QuantF32}},
	}

	dir := t.TempDir()
	for ci, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rng := rand.New(rand.NewSource(int64(3000 + ci)))
			idx, err := New(tc.cfg)
			if err != nil {
				t.Fatalf("New: %v", err)
			}
			const numDocs = 48
			extIDs := make([]uint64, numDocs)
			for i := 0; i < numDocs; i++ {
				extIDs[i] = uint64(5000 + i*13)
				nTok := 4 + (i % 15)
				if err := idx.Insert(extIDs[i], makeRandomTokens(rng, nTok, tc.cfg.Dim)); err != nil {
					t.Fatalf("Insert(%d): %v", i, err)
				}
			}
			if tc.del {
				for i := 0; i < numDocs; i += 6 {
					idx.Delete(extIDs[i])
				}
			}

			path := filepath.Join(dir, tc.name+".vcolb2")
			if err := SealV2(path, idx, WithSealGeneration(21), WithSealTierACount(24)); err != nil {
				t.Fatalf("SealV2: %v", err)
			}

			if _, err := OpenSealedV2(path, WithExpectedGeneration(20)); !errors.Is(err, storeio.ErrOrdinalSpaceMismatch) {
				t.Fatalf("mismatched generation got %v, want ErrOrdinalSpaceMismatch", err)
			}

			sealed, err := OpenSealedV2(path,
				WithVerifyFullSHA256(true),
				WithPrewarm(true),
				WithMlock(true),
				WithExpectedGeneration(21),
			)
			if err != nil {
				t.Fatalf("OpenSealedV2: %v", err)
			}
			defer func() { _ = sealed.Close() }()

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

			assertSealedColBERTCapEqLen(t, sealed)
			om := sealed.OrdinalMeta()
			if om.Generation != 21 || om.Count != numDocs || om.TierACount != 24 {
				t.Fatalf("unexpected ordinal meta: %+v", om)
			}
			if id, ok := sealed.ExternalID(0); !ok || id != extIDs[0] {
				t.Fatalf("ExternalID(0) = (%d, %v), want (%d, true)", id, ok, extIDs[0])
			}
			if err := sealed.WithOrdinals(func(ords storeio.OrdinalTable) error {
				if ords.Count() != numDocs {
					t.Fatalf("WithOrdinals count=%d want=%d", ords.Count(), numDocs)
				}
				return nil
			}); err != nil {
				t.Fatalf("WithOrdinals: %v", err)
			}
			if tc.cfg.Quantization == QuantBinary && tc.cfg.Dim == 128 && sealed.planeBytes != 16 {
				t.Fatalf("128-dim binary planeBytes = %d, want 16", sealed.planeBytes)
			}

			qTokens := makeRandomTokens(rng, 12, tc.cfg.Dim)
			scIdx := NewSearchScratch()
			scSealed := NewSearchScratch()

			allOrds := make([]uint32, 0, numDocs+2)
			for i := 0; i < numDocs; i++ {
				allOrds = append(allOrds, uint32(i))
				wantScore, wantOK, err := idx.ScoreDoc(qTokens, extIDs[i], scIdx)
				if err != nil {
					t.Fatalf("idx.ScoreDoc(%d): %v", i, err)
				}
				gotScore, gotOK, err := sealed.ScoreOrdinal(qTokens, uint32(i), scSealed)
				if err != nil {
					t.Fatalf("sealed.ScoreOrdinal(%d): %v", i, err)
				}
				if gotOK != wantOK || math.Float32bits(gotScore) != math.Float32bits(wantScore) {
					t.Fatalf("ord %d score mismatch: got=(%v,%v) want=(%v,%v)", i, gotScore, gotOK, wantScore, wantOK)
				}
			}
			if _, ok, err := sealed.ScoreOrdinal(qTokens, numDocs+10, scSealed); err != nil || ok {
				t.Fatalf("out-of-range ScoreOrdinal got (ok=%v, err=%v), want (false, nil)", ok, err)
			}

			allOrds = append(allOrds, numDocs+1, numDocs+99)
			candDocIDs := append(append([]uint64(nil), extIDs...), 9999999, 8888888)
			wantHits, err := idx.RerankInto(qTokens, candDocIDs, 10, scIdx)
			if err != nil {
				t.Fatalf("idx.RerankInto: %v", err)
			}
			gotHits, err := sealed.RerankOrdinalsInto(qTokens, allOrds, 10, scSealed)
			if err != nil {
				t.Fatalf("sealed.RerankOrdinalsInto: %v", err)
			}
			if len(gotHits) != len(wantHits) {
				t.Fatalf("rerank len=%d want=%d", len(gotHits), len(wantHits))
			}
			for i := range wantHits {
				if gotHits[i].DocID != wantHits[i].DocID || math.Float32bits(gotHits[i].Score) != math.Float32bits(wantHits[i].Score) {
					t.Fatalf("hit[%d] mismatch: got=%+v want=%+v", i, gotHits[i], wantHits[i])
				}
			}

			if err := sealed.Close(); err != nil {
				t.Fatalf("Close 1: %v", err)
			}
			if err := sealed.Close(); err != nil {
				t.Fatalf("Close 2: %v", err)
			}
			if _, _, err := sealed.ScoreOrdinal(qTokens, 0, scSealed); !errors.Is(err, storeio.ErrSealedClosed) {
				t.Fatalf("post-Close ScoreOrdinal err = %v, want ErrSealedClosed", err)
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

func TestSealedV2ConcurrentCloseAndRerank(t *testing.T) {
	rng := rand.New(rand.NewSource(4444))
	idx, err := New(Config{Dim: 128, Quantization: QuantBinary})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	const numDocs = 32
	ords := make([]uint32, numDocs)
	for i := 0; i < numDocs; i++ {
		ords[i] = uint32(i)
		if err := idx.Insert(uint64(i+1), makeRandomTokens(rng, 10, 128)); err != nil {
			t.Fatalf("Insert: %v", err)
		}
	}
	q := makeRandomTokens(rng, 8, 128)
	path := filepath.Join(t.TempDir(), "race.vcolb2")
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
				sc := NewSearchScratch()
				<-start
				for j := 0; j < 100; j++ {
					if _, _, e := sealed.ScoreOrdinal(q, uint32(j%numDocs), sc); e != nil && !errors.Is(e, storeio.ErrSealedClosed) {
						t.Errorf("unexpected ScoreOrdinal error: %v", e)
						return
					}
					if _, e := sealed.RerankOrdinalsInto(q, ords, 5, sc); e != nil && !errors.Is(e, storeio.ErrSealedClosed) {
						t.Errorf("unexpected RerankOrdinalsInto error: %v", e)
						return
					}
					_ = sealed.OrdinalFingerprint()
					_ = sealed.OrdinalMeta()
					if id, ok := sealed.ExternalID(uint32(j % numDocs)); ok && id != uint64((j%numDocs)+1) {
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
	// Verifies sealed MaxSim matches the portable scalar oracle identically across
	// both GOEXPERIMENT=simd (NEON/AVX2) and non-SIMD builds.
	cases := []struct {
		name string
		cfg  Config
		tol  float32
	}{
		{name: "Binary_128", cfg: Config{Dim: 128, Quantization: QuantBinary}, tol: 1e-5},
		{name: "SQ8_128", cfg: Config{Dim: 128, Quantization: QuantSQ8}, tol: 1e-4},
		{name: "2Bit_128", cfg: Config{Dim: 128, Quantization: Quant2Bit}, tol: 1e-4},
		{name: "F32_128", cfg: Config{Dim: 128, Quantization: QuantF32}, tol: 1e-4},
	}

	dir := t.TempDir()
	for ci, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rng := rand.New(rand.NewSource(int64(22200 + ci)))
			idx, err := New(tc.cfg)
			if err != nil {
				t.Fatalf("New: %v", err)
			}
			const numDocs = 20
			ords := make([]uint32, numDocs)
			for i := 0; i < numDocs; i++ {
				ords[i] = uint32(i)
				if err := idx.Insert(uint64(i+1), makeRandomTokens(rng, 6+(i%5), tc.cfg.Dim)); err != nil {
					t.Fatalf("Insert: %v", err)
				}
			}
			q := makeRandomTokens(rng, 8, tc.cfg.Dim)
			nQ := len(q) / tc.cfg.Dim

			path := filepath.Join(dir, tc.name+".vcolb2")
			if err := SealV2(path, idx); err != nil {
				t.Fatalf("SealV2: %v", err)
			}
			sealed, err := OpenSealedV2(path, WithVerifyFullSHA256(true))
			if err != nil {
				t.Fatalf("OpenSealedV2: %v", err)
			}
			defer func() { _ = sealed.Close() }()

			sc := NewSearchScratch()
			sealed.prepareQuery(q, nQ, sc)
			for ord := uint32(0); ord < numDocs; ord++ {
				got, ok, err := sealed.ScoreOrdinal(q, ord, sc)
				if err != nil || !ok {
					t.Fatalf("ScoreOrdinal(%d): ok=%v err=%v", ord, ok, err)
				}
				tokStart := int(sealed.docOffsets[ord])
				tokEnd := int(sealed.docOffsets[ord+1])
				nD := tokEnd - tokStart
				var want float32
				switch tc.cfg.Quantization {
				case QuantBinary:
					pb := sealed.planeBytes
					want = maxSimBinaryStridedScalar(sc.qBinPlane, sc.qBinScale, sealed.binPlanes[tokStart*pb:tokEnd*pb], sealed.binScale[tokStart:tokEnd], nQ, nD, sealed.dim, pb)
				case QuantSQ8:
					st := sealed.sq8Stride
					want = maxSimSQ8StridedScalar(sc.qSQ8Codes, sc.qSQ8Meta, sealed.sq8Codes[tokStart*st:tokEnd*st], sealed.sq8Meta[tokStart:tokEnd], nQ, nD, sealed.dim, st)
				case Quant2Bit:
					pb := sealed.planeBytes
					tb := 2 * pb
					want = maxSim2BitStridedScalar(sc.q2Planes, sc.q2Meta, sealed.q2Planes[tokStart*tb:tokEnd*tb], sealed.q2Meta[tokStart:tokEnd], nQ, nD, sealed.dim, pb)
				case QuantF32:
					st := sealed.f32Stride
					want = maxSimF32StridedScalar(q, sealed.f32Tokens[tokStart*st:tokEnd*st], nQ, nD, sealed.dim, st)
				}
				if diff := float32(math.Abs(float64(got - want))); diff > tc.tol {
					t.Fatalf("ord %d: sealed=%g scalar_oracle=%g diff=%g > tol=%g", ord, got, want, diff, tc.tol)
				}
			}
		})
	}
}

func TestSealedV2EmptyIndex(t *testing.T) {
	idx, err := New(Config{Dim: 128, Quantization: QuantBinary})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	path := filepath.Join(t.TempDir(), "empty.vcolb2")
	if err := SealV2(path, idx); err != nil {
		t.Fatalf("SealV2(empty): %v", err)
	}
	sealed, err := OpenSealedV2(path, WithVerifyFullSHA256(true))
	if err != nil {
		t.Fatalf("OpenSealedV2(empty): %v", err)
	}
	defer func() { _ = sealed.Close() }()

	assertSealedColBERTCapEqLen(t, sealed)
	hits, err := sealed.RerankOrdinalsInto(make([]float32, 128), []uint32{0}, 5, NewSearchScratch())
	if err != nil || len(hits) != 0 {
		t.Fatalf("empty rerank got (%v, %v), want empty nil", hits, err)
	}
}

func TestSealedV2CorruptionDetection(t *testing.T) {
	dir := t.TempDir()
	rng := rand.New(rand.NewSource(707))
	idx, err := New(Config{Dim: 128, Quantization: QuantBinary})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	for i := 0; i < 8; i++ {
		if err := idx.Insert(uint64(i+1), makeRandomTokens(rng, 5, 128)); err != nil {
			t.Fatalf("Insert: %v", err)
		}
	}
	goodPath := filepath.Join(dir, "good.vcolb2")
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

	// Bad magic.
	badMagic := append([]byte(nil), good...)
	badMagic[0] = 'Z'
	if _, err := OpenSealedV2(writeCorrupt("bad_magic", badMagic)); !errors.Is(err, ErrBadMagic) {
		t.Fatalf("bad magic got %v, want ErrBadMagic", err)
	}

	// Truncated.
	if _, err := OpenSealedV2(writeCorrupt("trunc", good[:storeio.SectionAlign])); !errors.Is(err, ErrCorruptFile) {
		t.Fatalf("truncated got %v, want ErrCorruptFile", err)
	}

	// Flipped token payload byte -> checksum mismatch.
	flipped := append([]byte(nil), good...)
	flipped[len(flipped)-storeio.SectionAlign+1] ^= 0x10
	if _, err := OpenSealedV2(writeCorrupt("flip", flipped)); !errors.Is(err, ErrChecksumMismatch) {
		t.Fatalf("flipped got %v, want ErrChecksumMismatch", err)
	}

	// Forged non-monotonic docOffsets with recomputed CRCs.
	forged := append([]byte(nil), good...)
	secCount := binary.LittleEndian.Uint32(forged[20:24])
	for i := uint32(0); i < secCount; i++ {
		off := storeio.SealedHeaderSize + int(i)*storeio.SealedSectionDescSize
		if binary.LittleEndian.Uint32(forged[off:off+4]) == vcolbSecDocOffsets {
			secOff := binary.LittleEndian.Uint64(forged[off+8 : off+16])
			v1 := binary.LittleEndian.Uint64(forged[secOff+8 : secOff+16])
			v2 := binary.LittleEndian.Uint64(forged[secOff+16 : secOff+24])
			binary.LittleEndian.PutUint64(forged[secOff+8:secOff+16], v2)
			binary.LittleEndian.PutUint64(forged[secOff+16:secOff+24], v1)
			break
		}
	}
	recomputeContainerCRCs(forged)
	if _, err := OpenSealedV2(writeCorrupt("forged_off", forged)); !errors.Is(err, ErrCorruptFile) {
		t.Fatalf("forged docOffsets got %v, want ErrCorruptFile", err)
	}

	// Wrong ElemSize on docOffsets rejected fail-closed.
	badElem := append([]byte(nil), good...)
	for i := uint32(0); i < secCount; i++ {
		off := storeio.SealedHeaderSize + int(i)*storeio.SealedSectionDescSize
		if binary.LittleEndian.Uint32(badElem[off:off+4]) == vcolbSecDocOffsets {
			binary.LittleEndian.PutUint32(badElem[off+28:off+32], 4)
			break
		}
	}
	recomputeContainerCRCs(badElem)
	if _, err := OpenSealedV2(writeCorrupt("bad_elem", badElem)); !errors.Is(err, ErrCorruptFile) {
		t.Fatalf("wrong ElemSize got %v, want ErrCorruptFile", err)
	}
}

func FuzzOpenSealedV2ColBERT(f *testing.F) {
	dir := f.TempDir()
	rng := rand.New(rand.NewSource(909))
	seedConfigs := []struct {
		cfg  Config
		docs int
	}{
		{Config{Dim: 16, Quantization: QuantBinary}, 4},
		{Config{Dim: 16, Quantization: QuantSQ8}, 4},
		{Config{Dim: 16, Quantization: Quant2Bit}, 4},
		{Config{Dim: 16, Quantization: QuantF32}, 4},
		{Config{Dim: 16, Quantization: QuantBinary}, 0},
	}
	for i, sc := range seedConfigs {
		idx, err := New(sc.cfg)
		if err != nil {
			f.Fatalf("New seed %d: %v", i, err)
		}
		for d := 0; d < sc.docs; d++ {
			if err := idx.Insert(uint64(d+1), makeRandomTokens(rng, 3, sc.cfg.Dim)); err != nil {
				f.Fatalf("Insert seed: %v", err)
			}
		}
		p := filepath.Join(dir, "seed.vcolb2")
		if err := SealV2(p, idx); err != nil {
			f.Fatalf("SealV2 seed: %v", err)
		}
		raw, err := os.ReadFile(p)
		if err != nil {
			f.Fatalf("ReadFile seed: %v", err)
		}
		f.Add(raw, false)
		f.Add(raw, true)
	}
	f.Add([]byte("VCOLB002"), false)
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
			q[i] = 0.5
		}
		sc := NewSearchScratch()
		if sealed.TotalDocs() > 0 {
			last := uint32(sealed.TotalDocs() - 1)
			_, _, _ = sealed.ScoreOrdinal(q, last, sc)
			_, _ = sealed.RerankOrdinalsInto(q, []uint32{0, last}, 2, sc)
		}
	})
}

func TestSealedV2WithOrdinalViewAndIsLiveOrdinal(t *testing.T) {
	rng := rand.New(rand.NewSource(9091))
	idx, err := New(Config{Dim: 16, Quantization: QuantSQ8})
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 16; i++ {
		toks := make([]float32, 3*16)
		for j := range toks {
			toks[j] = rng.Float32() - 0.5
		}
		if err := idx.Insert(uint64(100+i), toks); err != nil {
			t.Fatal(err)
		}
	}
	idx.Delete(103)
	idx.Delete(111)

	p := filepath.Join(t.TempDir(), "ordview.vcolb2")
	if err := SealV2(p, idx, WithSealGeneration(2)); err != nil {
		t.Fatal(err)
	}
	sealed, err := OpenSealedV2(p)
	if err != nil {
		t.Fatal(err)
	}

	var gotCount int
	var gotDel3, gotDel11, gotDel4 bool
	if err := sealed.WithOrdinalView(func(extIDs []uint64, deleted []uint64) error {
		gotCount = len(extIDs)
		if len(deleted) == 0 {
			return errors.New("expected non-nil deleted bitmap")
		}
		gotDel3 = (deleted[3>>6] & (uint64(1) << (3 & 63))) != 0
		gotDel11 = (deleted[11>>6] & (uint64(1) << (11 & 63))) != 0
		gotDel4 = (deleted[4>>6] & (uint64(1) << (4 & 63))) != 0
		return nil
	}); err != nil {
		t.Fatalf("WithOrdinalView: %v", err)
	}
	if gotCount != 16 || !gotDel3 || !gotDel11 || gotDel4 {
		t.Fatalf("WithOrdinalView got count=%d del3=%v del11=%v del4=%v", gotCount, gotDel3, gotDel11, gotDel4)
	}

	if sealed.IsLiveOrdinal(3) || sealed.IsLiveOrdinal(11) || sealed.IsLiveOrdinal(16) {
		t.Fatal("IsLiveOrdinal returned true for tombstoned or out-of-range ordinal")
	}
	if !sealed.IsLiveOrdinal(0) || !sealed.IsLiveOrdinal(4) || !sealed.IsLiveOrdinal(15) {
		t.Fatal("IsLiveOrdinal returned false for live ordinal")
	}

	if err := sealed.Close(); err != nil {
		t.Fatal(err)
	}
	if err := sealed.WithOrdinalView(func([]uint64, []uint64) error { return nil }); !errors.Is(err, storeio.ErrSealedClosed) {
		t.Fatalf("closed WithOrdinalView err = %v, want ErrSealedClosed", err)
	}
	if sealed.IsLiveOrdinal(0) {
		t.Fatal("closed IsLiveOrdinal returned true")
	}
}

func TestSealedV2MemlifeAndCloseIdempotent(t *testing.T) {
	disable := memlife.EnableDebugTracking()
	defer disable()
	before := memlife.Snapshot()

	idx, err := New(Config{Dim: 8})
	if err != nil {
		t.Fatal(err)
	}
	toks := make([]float32, 16)
	toks[0] = 1
	toks[8] = 1
	for i := range uint64(8) {
		if err := idx.Insert(i, toks); err != nil {
			t.Fatal(err)
		}
	}
	dir := t.TempDir()
	path := filepath.Join(dir, "memlife.vcolb")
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
	if err := sealed.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
	badPath := filepath.Join(dir, "bad.vcolb")
	if err := os.WriteFile(badPath, []byte("not-a-valid-vcolb"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := OpenSealedV2(badPath); err == nil {
		t.Fatal("expected OpenSealedV2 error on corrupt file")
	}
	memlife.AssertDeltaZero(t, before, memlife.TagVGraph)
}

// openSealedV2FromRegion validates a VCOLB002 container backed by region.
func openSealedV2FromRegion(region *storeio.MmapRegion, opts ...OpenV2Option) (*SealedIndexV2, error) {
	oc := openConfig(opts)
	container, err := storeio.OpenSealedV2Region(region, VCOLB002Magic, oc.SealedOpenOptions)
	if err != nil {
		return nil, sealed.MapStoreIOErr(err, ErrBadMagic, ErrBadVersion, ErrChecksumMismatch, ErrCorruptFile)
	}
	return openSealedV2Container(container, oc)
}
