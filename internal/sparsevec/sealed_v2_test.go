package sparsevec

import (
	"encoding/binary"
	"errors"
	"math"
	"math/rand"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"testing"
	"unsafe"

	"github.com/thesyncim/vibedb/internal/idxutil"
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

// buildP0OverflowExploitBytes constructs the exact forged VSPV002 payload that
// exploits unchecked `count * 4` uint64 wraparound (`(1<<62)*4 == 0`) with valid
// section & header CRC32C checksums.
func buildP0OverflowExploitBytes() []byte {
	const totalFileSize = 3 * storeio.SectionAlign
	buf := make([]byte, totalFileSize)

	// Section 1: ExtIDs at offset 65536, len 8 (1 doc: ID 1).
	sec1Off := uint64(storeio.SectionAlign)
	binary.LittleEndian.PutUint64(buf[sec1Off:sec1Off+8], 1)

	// Section 3: TermDict at offset 131072, len 48 (1 signed term, PostingCount=1, BlockCount=1).
	sec3Off := uint64(2 * storeio.SectionAlign)
	encodeVSPVTermEntry(buf[sec3Off:sec3Off+vspvTermEntrySize], vspvTermEntry{
		TermID:        0,
		Flags:         vspvTermFlagSigned,
		MaxWeight:     1.0,
		PostingCount:  1,
		PostingOffset: 0,
		WeightOffset:  0,
		BlockOffset:   0,
		BlockCount:    1,
	})

	// Header at offset 0.
	copy(buf[0:8], VSPV002Magic[:])
	binary.LittleEndian.PutUint32(buf[8:12], storeio.SealedContainerVersion)
	binary.LittleEndian.PutUint32(buf[12:16], 0)
	binary.LittleEndian.PutUint32(buf[16:20], storeio.SectionAlign)
	binary.LittleEndian.PutUint32(buf[20:24], 7) // 7 section descriptors
	binary.LittleEndian.PutUint64(buf[24:32], 1) // generation
	binary.LittleEndian.PutUint32(buf[32:36], 1) // ordinal count
	binary.LittleEndian.PutUint32(buf[36:40], 1) // tierA count
	binary.LittleEndian.PutUint64(buf[40:48], totalFileSize)
	binary.LittleEndian.PutUint32(buf[48:52], vspvV2MetaSize)

	writeDesc := func(idx int, id uint32, off, length uint64, elem uint32) {
		p := storeio.SealedHeaderSize + idx*storeio.SealedSectionDescSize
		binary.LittleEndian.PutUint32(buf[p:p+4], id)
		binary.LittleEndian.PutUint32(buf[p+4:p+8], 0)
		binary.LittleEndian.PutUint64(buf[p+8:p+16], off)
		binary.LittleEndian.PutUint64(buf[p+16:p+24], length)
		binary.LittleEndian.PutUint32(buf[p+28:p+32], elem)
	}
	writeDesc(0, vspvSecExtIDs, sec1Off, 8, 8)
	writeDesc(1, vspvSecTermDict, sec3Off, vspvTermEntrySize, vspvTermEntrySize)
	// Forged zero-length sections 4/5/6/7/10 matching (1<<62)*4 == 0 wraparound.
	writeDesc(2, vspvSecBlkMaxDoc, 0, 0, 4)
	writeDesc(3, vspvSecBlkMaxW, 0, 0, 4)
	writeDesc(4, vspvSecBlkScale, 0, 0, 4)
	writeDesc(5, vspvSecPostDocs, 0, 0, 4)
	writeDesc(6, vspvSecPostWF32, 0, 0, 4)

	metaOff := storeio.SealedHeaderSize + 7*storeio.SealedSectionDescSize
	const huge uint64 = 1 << 62
	encodeVSPVMetaV2(buf[metaOff:metaOff+vspvV2MetaSize], vspvV2Meta{
		Dim:            16,
		NumDocs:        1,
		DeletedCount:   0,
		NumTerms:       1,
		TotalPostings:  huge,
		TotalBlocks:    huge,
		SignedPostings: huge,
		QuantPostings:  0,
		Quantization:   uint8(QuantU16),
		BlockSize:      uint8(BlockSize),
		HasNegative:    1,
	})

	recomputeContainerCRCs(buf)
	return buf
}

func TestSealedV2P0OverflowExploitRejected(t *testing.T) {
	exploit := buildP0OverflowExploitBytes()
	path := filepath.Join(t.TempDir(), "p0_exploit.vspv2")
	if err := os.WriteFile(path, exploit, 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	if _, err := OpenSealedV2(path); !errors.Is(err, ErrCorruptFile) {
		t.Fatalf("P0 overflow exploit got %v, want ErrCorruptFile", err)
	}

	// Also verify a variant where all sections are non-empty (so it passes container
	// non-empty check) but metadata claims TotalPostings = SignedPostings = TotalBlocks = 1<<62.
	const totalFileSize2 = 8 * storeio.SectionAlign
	buf2 := make([]byte, totalFileSize2)
	binary.LittleEndian.PutUint64(buf2[storeio.SectionAlign:storeio.SectionAlign+8], 1)
	encodeVSPVTermEntry(buf2[2*storeio.SectionAlign:2*storeio.SectionAlign+vspvTermEntrySize], vspvTermEntry{
		TermID: 0, Flags: vspvTermFlagSigned, MaxWeight: 1.0, PostingCount: 1, BlockCount: 1,
	})
	binary.LittleEndian.PutUint32(buf2[4*storeio.SectionAlign:4*storeio.SectionAlign+4], math.Float32bits(1.0))
	binary.LittleEndian.PutUint32(buf2[5*storeio.SectionAlign:5*storeio.SectionAlign+4], math.Float32bits(1.0))
	binary.LittleEndian.PutUint32(buf2[7*storeio.SectionAlign:7*storeio.SectionAlign+4], math.Float32bits(-1.0))

	copy(buf2[0:8], VSPV002Magic[:])
	binary.LittleEndian.PutUint32(buf2[8:12], storeio.SealedContainerVersion)
	binary.LittleEndian.PutUint32(buf2[16:20], storeio.SectionAlign)
	binary.LittleEndian.PutUint32(buf2[20:24], 7)
	binary.LittleEndian.PutUint64(buf2[24:32], 1)
	binary.LittleEndian.PutUint32(buf2[32:36], 1)
	binary.LittleEndian.PutUint32(buf2[36:40], 1)
	binary.LittleEndian.PutUint64(buf2[40:48], totalFileSize2)
	binary.LittleEndian.PutUint32(buf2[48:52], vspvV2MetaSize)

	descs2 := []struct {
		id       uint32
		off, len uint64
		elem     uint32
	}{
		{vspvSecExtIDs, 1 * storeio.SectionAlign, 8, 8},
		{vspvSecTermDict, 2 * storeio.SectionAlign, vspvTermEntrySize, vspvTermEntrySize},
		{vspvSecBlkMaxDoc, 3 * storeio.SectionAlign, 4, 4},
		{vspvSecBlkMaxW, 4 * storeio.SectionAlign, 4, 4},
		{vspvSecBlkScale, 5 * storeio.SectionAlign, 4, 4},
		{vspvSecPostDocs, 6 * storeio.SectionAlign, 4, 4},
		{vspvSecPostWF32, 7 * storeio.SectionAlign, 4, 4},
	}
	for i, d := range descs2 {
		p := storeio.SealedHeaderSize + i*storeio.SealedSectionDescSize
		binary.LittleEndian.PutUint32(buf2[p:p+4], d.id)
		binary.LittleEndian.PutUint64(buf2[p+8:p+16], d.off)
		binary.LittleEndian.PutUint64(buf2[p+16:p+24], d.len)
		binary.LittleEndian.PutUint32(buf2[p+28:p+32], d.elem)
	}
	metaOff2 := storeio.SealedHeaderSize + 7*storeio.SealedSectionDescSize
	const huge2 uint64 = (1 << 62) + 1 // (huge2 * 4) wraps to 4!
	encodeVSPVMetaV2(buf2[metaOff2:metaOff2+vspvV2MetaSize], vspvV2Meta{
		Dim:            16,
		NumDocs:        1,
		NumTerms:       1,
		TotalPostings:  huge2,
		TotalBlocks:    huge2,
		SignedPostings: huge2,
		Quantization:   uint8(QuantU16),
		BlockSize:      uint8(BlockSize),
		HasNegative:    1,
	})
	recomputeContainerCRCs(buf2)
	path2 := filepath.Join(t.TempDir(), "p0_exploit_wrap4.vspv2")
	if err := os.WriteFile(path2, buf2, 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	if _, err := OpenSealedV2(path2); !errors.Is(err, ErrCorruptFile) {
		t.Fatalf("P0 wrap-to-4 exploit got %v, want ErrCorruptFile", err)
	}
}

func makeRandomSparseVec(rng *rand.Rand, dim uint32, nnz int, allowNeg bool) SparseVec {
	if nnz > int(dim) {
		nnz = int(dim)
	}
	used := make(map[uint32]struct{}, nnz)
	indices := make([]uint32, 0, nnz)
	for len(indices) < nnz {
		t := uint32(rng.Intn(int(dim)))
		if _, exists := used[t]; exists {
			continue
		}
		used[t] = struct{}{}
		indices = append(indices, t)
	}
	sort.Slice(indices, func(i, j int) bool { return indices[i] < indices[j] })
	vals := make([]float32, len(indices))
	for i := range vals {
		v := float32(0.1 + rng.Float64()*3.0)
		if allowNeg && rng.Intn(5) == 0 {
			v = -v
		}
		vals[i] = v
	}
	return SparseVec{Dim: dim, Indices: indices, Values: vals}
}

func TestSealedV2LayoutSizesAndOffsets(t *testing.T) {
	if got := unsafe.Sizeof(vspvV2Meta{}); got != vspvV2MetaSize {
		t.Fatalf("sizeof(vspvV2Meta) = %d, want %d", got, vspvV2MetaSize)
	}
	if got := unsafe.Sizeof(vspvTermEntry{}); got != vspvTermEntrySize {
		t.Fatalf("sizeof(vspvTermEntry) = %d, want %d", got, vspvTermEntrySize)
	}
	if got := unsafe.Offsetof(vspvTermEntry{}.PostingOffset); got != 16 {
		t.Fatalf("offsetof(vspvTermEntry.PostingOffset) = %d, want 16", got)
	}
}

func assertSealedSparseCapEqLen(t *testing.T, s *SealedIndexV2) {
	t.Helper()
	if cap(s.ordinals.ExternalIDs()) != len(s.ordinals.ExternalIDs()) {
		t.Fatalf("extIDs cap=%d != len=%d", cap(s.ordinals.ExternalIDs()), len(s.ordinals.ExternalIDs()))
	}
	if cap(s.deleted) != len(s.deleted) {
		t.Fatalf("deleted cap=%d != len=%d", cap(s.deleted), len(s.deleted))
	}
	if cap(s.terms) != len(s.terms) {
		t.Fatalf("terms cap=%d != len=%d", cap(s.terms), len(s.terms))
	}
	if cap(s.blkMaxDoc) != len(s.blkMaxDoc) {
		t.Fatalf("blkMaxDoc cap=%d != len=%d", cap(s.blkMaxDoc), len(s.blkMaxDoc))
	}
	if cap(s.blkMaxW) != len(s.blkMaxW) {
		t.Fatalf("blkMaxW cap=%d != len=%d", cap(s.blkMaxW), len(s.blkMaxW))
	}
	if cap(s.blkScale) != len(s.blkScale) {
		t.Fatalf("blkScale cap=%d != len=%d", cap(s.blkScale), len(s.blkScale))
	}
	if cap(s.postDocIDs) != len(s.postDocIDs) {
		t.Fatalf("postDocIDs cap=%d != len=%d", cap(s.postDocIDs), len(s.postDocIDs))
	}
	if cap(s.postW16) != len(s.postW16) {
		t.Fatalf("postW16 cap=%d != len=%d", cap(s.postW16), len(s.postW16))
	}
	if cap(s.postW8) != len(s.postW8) {
		t.Fatalf("postW8 cap=%d != len=%d", cap(s.postW8), len(s.postW8))
	}
	if cap(s.postWF32) != len(s.postWF32) {
		t.Fatalf("postWF32 cap=%d != len=%d", cap(s.postWF32), len(s.postWF32))
	}
}

func TestSealedV2AllNegativeSignedListRoundtrip(t *testing.T) {
	dir := t.TempDir()
	for _, q := range []Quantization{QuantU16, QuantU8} {
		t.Run(q.String(), func(t *testing.T) {
			idx, err := NewIndex(Config{Dim: 64, Quantization: q})
			if err != nil {
				t.Fatalf("NewIndex: %v", err)
			}
			// Every single posting weight across the entire index is strictly negative.
			for i := 0; i < 200; i++ {
				vec := SparseVec{
					Dim:     64,
					Indices: []uint32{uint32(i % 8), uint32(16 + i%8), 63},
					Values:  []float32{-float32(i%7+1) * 0.5, -float32(i%5+1) * 0.25, -1.75},
				}
				if err := idx.Insert(uint64(100+i), vec); err != nil {
					t.Fatalf("Insert(%d): %v", i, err)
				}
			}

			path := filepath.Join(dir, "allneg_"+q.String()+".vspv2")
			if err := SealV2(path, idx); err != nil {
				t.Fatalf("SealV2: %v", err)
			}
			sealed, err := OpenSealedV2(path, WithVerifyFullSHA256(true))
			if err != nil {
				t.Fatalf("OpenSealedV2: %v", err)
			}
			defer func() { _ = sealed.Close() }()
			assertSealedSparseCapEqLen(t, sealed)

			queries := []SparseVec{
				{Dim: 64, Indices: []uint32{0, 16, 63}, Values: []float32{-2.0, -1.0, -0.5}},
				{Dim: 64, Indices: []uint32{1, 17, 63}, Values: []float32{1.5, -3.0, 0.25}},
				{Dim: 64, Indices: []uint32{2, 63}, Values: []float32{1.0, 2.0}},
			}
			scIdx := NewSearchScratch()
			scSealed := NewSearchScratch()
			for qi, qry := range queries {
				want, err := idx.SearchInto(qry, 10, nil, scIdx)
				if err != nil {
					t.Fatalf("idx.SearchInto(%d): %v", qi, err)
				}
				got, err := sealed.SearchInto(qry, 10, nil, scSealed)
				if err != nil {
					t.Fatalf("sealed.SearchInto(%d): %v", qi, err)
				}
				if len(got) != len(want) {
					t.Fatalf("q=%d len=%d want=%d", qi, len(got), len(want))
				}
				for i := range want {
					if got[i].DocID != want[i].DocID || math.Float32bits(got[i].Score) != math.Float32bits(want[i].Score) {
						t.Fatalf("q=%d hit[%d] mismatch: got=%+v want=%+v", qi, i, got[i], want[i])
					}
				}
			}
		})
	}
}

func TestSealedV2ExactParityAndCapEqLen(t *testing.T) {
	cases := []struct {
		name     string
		cfg      Config
		numDocs  int
		del      bool
		allowNeg bool
	}{
		{name: "U16_MultiBlock", cfg: Config{Dim: 256, Quantization: QuantU16}, numDocs: 320},
		{name: "U8_MultiBlock_Tombstones", cfg: Config{Dim: 256, Quantization: QuantU8}, numDocs: 320, del: true},
		{name: "U16_Signed", cfg: Config{Dim: 128, Quantization: QuantU16}, numDocs: 180, del: true, allowNeg: true},
		{name: "U8_Signed", cfg: Config{Dim: 128, Quantization: QuantU8}, numDocs: 180, allowNeg: true},
	}

	dir := t.TempDir()
	for ci, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rng := rand.New(rand.NewSource(int64(6100 + ci)))
			idx, err := NewIndex(tc.cfg)
			if err != nil {
				t.Fatalf("NewIndex: %v", err)
			}
			for i := 0; i < tc.numDocs; i++ {
				v := makeRandomSparseVec(rng, tc.cfg.Dim, 14, tc.allowNeg)
				if err := idx.Insert(uint64(10000+i*11), v); err != nil {
					t.Fatalf("Insert(%d): %v", i, err)
				}
			}
			if tc.del {
				for i := 0; i < tc.numDocs; i += 7 {
					idx.Delete(uint64(10000 + i*11))
				}
			}

			path := filepath.Join(dir, tc.name+".vspv2")
			tierA := uint32(tc.numDocs / 2)
			if err := SealV2(path, idx, WithSealGeneration(33), WithSealTierACount(tierA)); err != nil {
				t.Fatalf("SealV2: %v", err)
			}

			if _, err := OpenSealedV2(path, WithExpectedGeneration(32)); !errors.Is(err, storeio.ErrOrdinalSpaceMismatch) {
				t.Fatalf("mismatched generation got %v, want ErrOrdinalSpaceMismatch", err)
			}

			sealed, err := OpenSealedV2(path,
				WithVerifyFullSHA256(true),
				WithPrewarm(true),
				WithMlock(true),
				WithExpectedGeneration(33),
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

			assertSealedSparseCapEqLen(t, sealed)
			om := sealed.OrdinalMeta()
			if om.Generation != 33 || om.Count != uint32(tc.numDocs) || om.TierACount != tierA {
				t.Fatalf("ordinal meta mismatch: %+v", om)
			}
			if id, ok := sealed.ExternalID(0); !ok || id != uint64(10000) {
				t.Fatalf("ExternalID(0) = (%d, %v), want (10000, true)", id, ok)
			}
			if err := sealed.WithOrdinals(func(ords storeio.OrdinalTable) error {
				if ords.Count() != uint32(tc.numDocs) {
					t.Fatalf("WithOrdinals count=%d want=%d", ords.Count(), tc.numDocs)
				}
				return nil
			}); err != nil {
				t.Fatalf("WithOrdinals: %v", err)
			}
			if sealed.Len() != idx.Len() {
				t.Fatalf("Len=%d want=%d", sealed.Len(), idx.Len())
			}

			scIdx := NewSearchScratch()
			scSealed := NewSearchScratch()
			filterFn := func(docID uint64) bool { return docID%2 == 0 }

			for qi := 0; qi < 8; qi++ {
				q := makeRandomSparseVec(rng, tc.cfg.Dim, 10, tc.allowNeg && qi%2 == 0)

				wantHits, err := idx.SearchInto(q, 12, nil, scIdx)
				if err != nil {
					t.Fatalf("idx.SearchInto(%d): %v", qi, err)
				}
				gotHits, err := sealed.SearchInto(q, 12, nil, scSealed)
				if err != nil {
					t.Fatalf("sealed.SearchInto(%d): %v", qi, err)
				}
				if len(gotHits) != len(wantHits) {
					t.Fatalf("q=%d len=%d want=%d", qi, len(gotHits), len(wantHits))
				}
				for i := range wantHits {
					if gotHits[i].DocID != wantHits[i].DocID || math.Float32bits(gotHits[i].Score) != math.Float32bits(wantHits[i].Score) {
						t.Fatalf("q=%d hit[%d] mismatch: got=%+v want=%+v", qi, i, gotHits[i], wantHits[i])
					}
				}

				wantHits, err = idx.SearchInto(q, 10, filterFn, scIdx)
				if err != nil {
					t.Fatalf("idx.SearchInto(filtered): %v", err)
				}
				gotHits, err = sealed.SearchInto(q, 10, filterFn, scSealed)
				if err != nil {
					t.Fatalf("sealed.SearchInto(filtered): %v", err)
				}
				if len(gotHits) != len(wantHits) {
					t.Fatalf("q=%d filtered len=%d want=%d", qi, len(gotHits), len(wantHits))
				}
				for i := range wantHits {
					if gotHits[i].DocID != wantHits[i].DocID || math.Float32bits(gotHits[i].Score) != math.Float32bits(wantHits[i].Score) {
						t.Fatalf("q=%d filtered hit[%d] mismatch: got=%+v want=%+v", qi, i, gotHits[i], wantHits[i])
					}
				}

				opts := SearchOptions{PruningFactor: 0.9, QueryMassCut: 0.85, MaxQueryTerms: 6}
				wantHits, err = idx.SearchWithOptionsInto(q, 8, nil, opts, scIdx)
				if err != nil {
					t.Fatalf("idx.SearchWithOptionsInto: %v", err)
				}
				gotHits, err = sealed.SearchWithOptionsInto(q, 8, nil, opts, scSealed)
				if err != nil {
					t.Fatalf("sealed.SearchWithOptionsInto: %v", err)
				}
				if len(gotHits) != len(wantHits) {
					t.Fatalf("q=%d opts len=%d want=%d", qi, len(gotHits), len(wantHits))
				}
				for i := range wantHits {
					if gotHits[i].DocID != wantHits[i].DocID || math.Float32bits(gotHits[i].Score) != math.Float32bits(wantHits[i].Score) {
						t.Fatalf("q=%d opts hit[%d] mismatch: got=%+v want=%+v", qi, i, gotHits[i], wantHits[i])
					}
				}
			}

			if err := sealed.Close(); err != nil {
				t.Fatalf("Close 1: %v", err)
			}
			if err := sealed.Close(); err != nil {
				t.Fatalf("Close 2: %v", err)
			}
			q := makeRandomSparseVec(rng, tc.cfg.Dim, 4, false)
			if _, err := sealed.SearchInto(q, 5, nil, scSealed); !errors.Is(err, storeio.ErrSealedClosed) {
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
	rng := rand.New(rand.NewSource(5555))
	idx, err := NewIndex(Config{Dim: 256, Quantization: QuantU16})
	if err != nil {
		t.Fatalf("NewIndex: %v", err)
	}
	for i := 0; i < 200; i++ {
		if err := idx.Insert(uint64(i+1), makeRandomSparseVec(rng, 256, 12, false)); err != nil {
			t.Fatalf("Insert: %v", err)
		}
	}
	q := makeRandomSparseVec(rng, 256, 8, false)
	path := filepath.Join(t.TempDir(), "race.vspv2")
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
					if _, e := sealed.SearchInto(q, 10, nil, sc); e != nil && !errors.Is(e, storeio.ErrSealedClosed) {
						t.Errorf("unexpected SearchInto error: %v", e)
						return
					}
					if len(sc.sealedLists) != 0 || len(sc.cursors) != 0 {
						t.Errorf("scratch retained sealed references after SearchInto: lists=%d cursors=%d", len(sc.sealedLists), len(sc.cursors))
						return
					}
					_ = sealed.OrdinalFingerprint()
					_ = sealed.OrdinalMeta()
					if id, ok := sealed.ExternalID(uint32(j % 200)); ok && id != uint64((j%200)+1) {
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
	// Verifies sealed SIMD/scalar windowed Block-Max WAND matches an exact scalar
	// reference scan identically under BOTH GOEXPERIMENT=simd and non-SIMD builds.
	dir := t.TempDir()
	for ci, quant := range []Quantization{QuantU16, QuantU8} {
		t.Run(quant.String(), func(t *testing.T) {
			rng := rand.New(rand.NewSource(int64(33300 + ci)))
			const (
				dim     = uint32(128)
				numDocs = 200
				k       = 10
			)
			idx, err := NewIndex(Config{Dim: dim, Quantization: quant})
			if err != nil {
				t.Fatalf("NewIndex: %v", err)
			}
			for i := 0; i < numDocs; i++ {
				if err := idx.Insert(uint64(i+1), makeRandomSparseVec(rng, dim, 12, false)); err != nil {
					t.Fatalf("Insert: %v", err)
				}
			}
			q := makeRandomSparseVec(rng, dim, 10, false)

			path := filepath.Join(dir, "golden_"+quant.String()+".vspv2")
			if err := SealV2(path, idx); err != nil {
				t.Fatalf("SealV2: %v", err)
			}
			sealed, err := OpenSealedV2(path, WithVerifyFullSHA256(true))
			if err != nil {
				t.Fatalf("OpenSealedV2: %v", err)
			}
			defer func() { _ = sealed.Close() }()

			got, err := sealed.SearchInto(q, k, nil, NewSearchScratch())
			if err != nil || len(got) == 0 {
				t.Fatalf("SearchInto: len=%d err=%v", len(got), err)
			}

			// Compute exact scalar reference scores over the sealed postings.
			refScores := make([]float32, numDocs)
			for qi, termID := range q.Indices {
				qv := q.Values[qi]
				ti, ok := sealed.lookupTerm(termID)
				if !ok {
					continue
				}
				te := sealed.terms[ti]
				pStart := int(te.PostingOffset)
				wStart := int(te.WeightOffset)
				bStart := int(te.BlockOffset)
				for p := 0; p < int(te.PostingCount); p++ {
					doc := sealed.postDocIDs[pStart+p]
					sc := sealed.blkScale[bStart+p/BlockSize]
					var w float32
					if quant == QuantU8 {
						w = float32(sealed.postW8[wStart+p]) * sc
					} else {
						w = float32(sealed.postW16[wStart+p]) * sc
					}
					refScores[doc] += qv * w
				}
			}
			var want []Hit
			for ord := uint32(0); ord < numDocs; ord++ {
				if refScores[ord] > 0 {
					want = append(want, Hit{DocID: sealed.ordinals.MustExternalID(ord), Score: refScores[ord]})
				}
			}
			sort.Slice(want, func(i, j int) bool { return idxutil.NaNLast.Better(want[i], want[j]) })
			if len(want) > k {
				want = want[:k]
			}
			if len(got) != len(want) {
				t.Fatalf("len=%d want=%d", len(got), len(want))
			}
			for i := range want {
				if got[i].DocID != want[i].DocID {
					t.Fatalf("hit[%d] DocID=%d want=%d (gotScore=%g wantScore=%g)", i, got[i].DocID, want[i].DocID, got[i].Score, want[i].Score)
				}
				if diff := float32(math.Abs(float64(got[i].Score - want[i].Score))); diff > 1e-5 {
					t.Fatalf("hit[%d] Score=%g want=%g diff=%g", i, got[i].Score, want[i].Score, diff)
				}
			}
		})
	}
}

func TestSealedV2EmptyIndex(t *testing.T) {
	idx, err := NewIndex(Config{Dim: 128, Quantization: QuantU16})
	if err != nil {
		t.Fatalf("NewIndex: %v", err)
	}
	path := filepath.Join(t.TempDir(), "empty.vspv2")
	if err := SealV2(path, idx); err != nil {
		t.Fatalf("SealV2(empty): %v", err)
	}
	sealed, err := OpenSealedV2(path, WithVerifyFullSHA256(true))
	if err != nil {
		t.Fatalf("OpenSealedV2(empty): %v", err)
	}
	defer func() { _ = sealed.Close() }()

	assertSealedSparseCapEqLen(t, sealed)
	hits, err := sealed.SearchInto(SparseVec{Dim: 128, Indices: []uint32{1}, Values: []float32{1.0}}, 5, nil, NewSearchScratch())
	if err != nil || len(hits) != 0 {
		t.Fatalf("empty search got (%v, %v), want empty nil", hits, err)
	}
}

func TestSealedV2CorruptionDetection(t *testing.T) {
	dir := t.TempDir()
	rng := rand.New(rand.NewSource(717))
	idx, err := NewIndex(Config{Dim: 128, Quantization: QuantU16})
	if err != nil {
		t.Fatalf("NewIndex: %v", err)
	}
	for i := 0; i < 32; i++ {
		if err := idx.Insert(uint64(i+1), makeRandomSparseVec(rng, 128, 8, false)); err != nil {
			t.Fatalf("Insert: %v", err)
		}
	}
	goodPath := filepath.Join(dir, "good.vspv2")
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
	badMagic[0] = 'Q'
	if _, err := OpenSealedV2(writeCorrupt("bad_magic", badMagic)); !errors.Is(err, ErrBadMagic) {
		t.Fatalf("bad magic got %v, want ErrBadMagic", err)
	}

	// Truncated.
	if _, err := OpenSealedV2(writeCorrupt("trunc", good[:storeio.SectionAlign])); !errors.Is(err, ErrCorruptFile) {
		t.Fatalf("truncated got %v, want ErrCorruptFile", err)
	}

	// Flipped posting byte -> checksum mismatch.
	flipped := append([]byte(nil), good...)
	flipped[len(flipped)-storeio.SectionAlign+2] ^= 0x20
	if _, err := OpenSealedV2(writeCorrupt("flip", flipped)); !errors.Is(err, ErrChecksumMismatch) {
		t.Fatalf("flipped got %v, want ErrChecksumMismatch", err)
	}

	// Forged out-of-range posting docID with recomputed CRCs.
	forged := append([]byte(nil), good...)
	secCount := binary.LittleEndian.Uint32(forged[20:24])
	for i := uint32(0); i < secCount; i++ {
		off := storeio.SealedHeaderSize + int(i)*storeio.SealedSectionDescSize
		if binary.LittleEndian.Uint32(forged[off:off+4]) == vspvSecPostDocs {
			secOff := binary.LittleEndian.Uint64(forged[off+8 : off+16])
			binary.LittleEndian.PutUint32(forged[secOff:secOff+4], 99999)
			break
		}
	}
	recomputeContainerCRCs(forged)
	if _, err := OpenSealedV2(writeCorrupt("forged_doc", forged)); !errors.Is(err, ErrCorruptFile) {
		t.Fatalf("forged out-of-range posting docID got %v, want ErrCorruptFile", err)
	}

	// Wrong ElemSize on term dictionary rejected fail-closed.
	badElem := append([]byte(nil), good...)
	for i := uint32(0); i < secCount; i++ {
		off := storeio.SealedHeaderSize + int(i)*storeio.SealedSectionDescSize
		if binary.LittleEndian.Uint32(badElem[off:off+4]) == vspvSecTermDict {
			binary.LittleEndian.PutUint32(badElem[off+28:off+32], 16)
			break
		}
	}
	recomputeContainerCRCs(badElem)
	if _, err := OpenSealedV2(writeCorrupt("bad_elem", badElem)); !errors.Is(err, ErrCorruptFile) {
		t.Fatalf("wrong ElemSize got %v, want ErrCorruptFile", err)
	}
}

func FuzzOpenSealedV2SparseVec(f *testing.F) {
	dir := f.TempDir()
	rng := rand.New(rand.NewSource(919))
	seedConfigs := []struct {
		cfg  Config
		docs int
		neg  bool
	}{
		{Config{Dim: 32, Quantization: QuantU16}, 10, false},
		{Config{Dim: 32, Quantization: QuantU8}, 10, false},
		{Config{Dim: 32, Quantization: QuantU16}, 8, true},
		{Config{Dim: 32, Quantization: QuantU16}, 0, false},
	}
	for i, sc := range seedConfigs {
		idx, err := NewIndex(sc.cfg)
		if err != nil {
			f.Fatalf("NewIndex seed %d: %v", i, err)
		}
		for d := 0; d < sc.docs; d++ {
			if err := idx.Insert(uint64(d+1), makeRandomSparseVec(rng, sc.cfg.Dim, 5, sc.neg)); err != nil {
				f.Fatalf("Insert seed: %v", err)
			}
		}
		p := filepath.Join(dir, "seed.vspv2")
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
	// Exact P0-1 overflow exploit seed!
	f.Add(buildP0OverflowExploitBytes(), true)
	f.Add([]byte("VSPV002\x00"), false)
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

		dim := sealed.Config().Dim
		q := SparseVec{Dim: dim}
		if sealed.ActiveTerms() > 0 {
			first := sealed.terms[0].TermID
			last := sealed.terms[len(sealed.terms)-1].TermID
			if first == last {
				q.Indices = []uint32{first}
				q.Values = []float32{1.0}
			} else {
				q.Indices = []uint32{first, last}
				q.Values = []float32{1.0, 2.0}
			}
		}
		_, _ = sealed.SearchInto(q, 4, nil, NewSearchScratch())
	})
}

func TestSealedV2MemlifeAndCloseIdempotent(t *testing.T) {
	disable := memlife.EnableDebugTracking()
	defer disable()
	before := memlife.Snapshot()

	idx, err := NewIndex(Config{Dim: 64})
	if err != nil {
		t.Fatal(err)
	}
	for i := range uint64(16) {
		sv := SparseVec{Dim: 64, Indices: []uint32{uint32(i)}, Values: []float32{1.0}}
		if err := idx.Insert(100+i, sv); err != nil {
			t.Fatal(err)
		}
	}
	dir := t.TempDir()
	path := filepath.Join(dir, "memlife.vspv")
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
	// Trigger non-identity reverse lookup map build.
	if _, ok := sealed.ResolveOrdinal(105); !ok {
		t.Fatal("expected docID 105 to resolve")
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
	if sealed.idToOrd.Bytes() != 0 || sealed.idMode.Load() != 0 {
		t.Fatal("expected idToOrd and idMode cleared on Close")
	}
	badPath := filepath.Join(dir, "bad.vspv")
	if err := os.WriteFile(badPath, []byte("not-a-valid-vspv"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := OpenSealedV2(badPath); err == nil {
		t.Fatal("expected OpenSealedV2 error on corrupt file")
	}
	memlife.AssertDeltaZero(t, before, memlife.TagVGraph)
}

// openSealedV2FromRegion validates a VSPV002 container backed by region.
func openSealedV2FromRegion(region *storeio.MmapRegion, opts ...OpenV2Option) (*SealedIndexV2, error) {
	oc := openConfig(opts)
	container, err := storeio.OpenSealedV2Region(region, VSPV002Magic, oc.SealedOpenOptions)
	if err != nil {
		return nil, sealed.MapStoreIOErr(err, ErrBadMagic, ErrBadVersion, ErrChecksumMismatch, ErrCorruptFile)
	}
	return openSealedV2Container(container, oc)
}
