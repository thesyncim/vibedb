package storeio

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"math"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"unsafe"
)

type badPtrRecord struct {
	A uint64
	P *byte
}

func (badPtrRecord) SealedRecordMarker() {}

type badBoolRecord struct {
	A uint64
	B bool
	_ [7]byte
}

func (badBoolRecord) SealedRecordMarker() {}

type badIntRecord struct {
	A int
}

func (badIntRecord) SealedRecordMarker() {}

type badUintRecord struct {
	A uint
}

func (badUintRecord) SealedRecordMarker() {}

type badUintptrRecord struct {
	A uintptr
}

func (badUintptrRecord) SealedRecordMarker() {}

type goodPodRecord struct {
	A uint64
	B uint32
	C uint32
}

func (goodPodRecord) SealedRecordMarker() {}

func TestSealedV2LayoutSizesAndOffsets(t *testing.T) {
	if got := unsafe.Sizeof(SealedHeaderV2{}); got != SealedHeaderSize {
		t.Fatalf("sizeof(SealedHeaderV2) = %d, want %d", got, SealedHeaderSize)
	}
	if got := unsafe.Sizeof(SealedSectionDesc{}); got != SealedSectionDescSize {
		t.Fatalf("sizeof(SealedSectionDesc) = %d, want %d", got, SealedSectionDescSize)
	}
	if got := unsafe.Sizeof(OrdinalMeta{}); got != 16 {
		t.Fatalf("sizeof(OrdinalMeta) = %d, want 16", got)
	}
	if got := unsafe.Offsetof(SealedHeaderV2{}.FileSHA256); got != 64 {
		t.Fatalf("offsetof(FileSHA256) = %d, want 64", got)
	}
	if got := unsafe.Offsetof(SealedSectionDesc{}.Offset); got != 8 {
		t.Fatalf("offsetof(SealedSectionDesc.Offset) = %d, want 8", got)
	}
	if got := unsafe.Offsetof(OrdinalMeta{}.TierACount); got != 12 {
		t.Fatalf("offsetof(OrdinalMeta.TierACount) = %d, want 12", got)
	}
}

func TestSealedV2RoundtripAndCapEqLen(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "test.vseal")
	magic := [8]byte{'V', 'T', 'E', 'S', 'T', '0', '0', '2'}

	extIDs := []uint64{101, 202, 303, 404, 505}
	valsU32 := []uint32{11, 22, 33, 44}
	valsF32 := []float32{1.25, -2.5, 3.75}
	valsU16 := []uint16{7, 8, 9, 10, 11}
	sidecarMeta := []byte("sidecar-fixed-meta-block-0123456")

	// Seal-time invalid OrdinalMeta returns ErrInvalidOrdinalMeta (not ErrSealedCorrupt).
	badMeta := OrdinalMeta{Generation: 1, Count: 2, TierACount: 3}
	if err := WriteSealedV2Atomic(path, magic, 0, badMeta, sidecarMeta, nil); !errors.Is(err, ErrInvalidOrdinalMeta) {
		t.Fatalf("invalid OrdinalMeta got %v, want ErrInvalidOrdinalMeta", err)
	}

	meta := OrdinalMeta{
		Generation: 42,
		Count:      uint32(len(extIDs)),
		TierACount: 3,
	}

	sections := []SealedSectionInput{
		{
			ID:       1,
			ElemSize: 8,
			Length:   uint64(len(extIDs) * 8),
			Write: func(w io.Writer) error {
				buf := make([]byte, 0, len(extIDs)*8)
				for _, id := range extIDs {
					buf = binary.LittleEndian.AppendUint64(buf, id)
				}
				_, err := w.Write(buf)
				return err
			},
		},
		{
			ID:       2,
			ElemSize: 4,
			Length:   uint64(len(valsU32) * 4),
			Write: func(w io.Writer) error {
				buf := make([]byte, 0, len(valsU32)*4)
				for _, v := range valsU32 {
					buf = binary.LittleEndian.AppendUint32(buf, v)
				}
				_, err := w.Write(buf)
				return err
			},
		},
		{
			ID:       3,
			ElemSize: 4,
			Length:   0, // empty section is omitted from the section table
		},
		{
			ID:       4,
			ElemSize: 4,
			Length:   uint64(len(valsF32) * 4),
			Write: func(w io.Writer) error {
				buf := make([]byte, 0, len(valsF32)*4)
				for _, v := range valsF32 {
					buf = binary.LittleEndian.AppendUint32(buf, math.Float32bits(v))
				}
				_, err := w.Write(buf)
				return err
			},
		},
		{
			ID:       5,
			ElemSize: 2,
			Length:   uint64(len(valsU16) * 2),
			Write: func(w io.Writer) error {
				buf := make([]byte, 0, len(valsU16)*2)
				for _, v := range valsU16 {
					buf = binary.LittleEndian.AppendUint16(buf, v)
				}
				_, err := w.Write(buf)
				return err
			},
		},
	}

	if err := WriteSealedV2Atomic(path, magic, 0x5, meta, sidecarMeta, sections); err != nil {
		t.Fatalf("WriteSealedV2Atomic: %v", err)
	}

	// Expected generation mismatch fails closed.
	if _, err := OpenSealedV2(path, magic, SealedOpenOptions{
		HasExpectedGeneration: true,
		ExpectedGeneration:    41,
	}); !errors.Is(err, ErrOrdinalSpaceMismatch) {
		t.Fatalf("mismatched generation got %v, want ErrOrdinalSpaceMismatch", err)
	}

	c, err := OpenSealedV2(path, magic, SealedOpenOptions{
		VerifyFullSHA256:      true,
		Prewarm:               true,
		Mlock:                 true,
		HasExpectedGeneration: true,
		ExpectedGeneration:    42,
	})
	if err != nil {
		t.Fatalf("OpenSealedV2: %v", err)
	}

	// Verify 64 KiB section alignment on all present sections and omission of empty section 3.
	if _, _, ok := c.Section(3); ok {
		t.Fatal("expected zero-length section 3 to be omitted")
	}
	for _, d := range c.Sections() {
		if d.Length == 0 || d.Offset%SectionAlign != 0 {
			t.Fatalf("section %d length=%d offset=%d invalid", d.ID, d.Length, d.Offset)
		}
	}

	// Verify cap == len on region, sidecarMeta, section bytes, typed views, and OrdinalTable.
	raw := c.Region().Bytes()
	if cap(raw) != len(raw) {
		t.Fatalf("Region.Bytes cap=%d != len=%d", cap(raw), len(raw))
	}
	gotMeta := c.SidecarMeta()
	if cap(gotMeta) != len(gotMeta) || !bytes.Equal(gotMeta, sidecarMeta) {
		t.Fatalf("SidecarMeta mismatch or cap!=len (cap=%d len=%d)", cap(gotMeta), len(gotMeta))
	}

	// Verify accidental append on a clamped read-only mmap slice allocates a new
	// backing array instead of writing into read-only mapped memory (no SIGBUS).
	appended := append(gotMeta, 0xFF)
	if len(appended) != len(sidecarMeta)+1 {
		t.Fatalf("append len = %d, want %d", len(appended), len(sidecarMeta)+1)
	}

	d1, s1, ok := c.Section(1)
	if !ok || cap(s1) != len(s1) {
		t.Fatalf("section 1 missing or cap!=len (ok=%v cap=%d len=%d)", ok, cap(s1), len(s1))
	}
	off1, al1 := SectionAlignedExtent(d1)
	if err := c.Region().MadviseRandomRange(off1, al1); err != nil {
		t.Fatalf("MadviseRandomRange: %v", err)
	}
	if err := c.Region().MadviseSequentialRange(off1, al1); err != nil {
		t.Fatalf("MadviseSequentialRange: %v", err)
	}
	ordTable, err := NewOrdinalTableFromBytes(c.OrdinalMeta(), s1)
	if err != nil {
		t.Fatalf("NewOrdinalTableFromBytes: %v", err)
	}
	if cap(ordTable.ExternalIDs()) != len(ordTable.ExternalIDs()) {
		t.Fatalf("OrdinalTable.ExternalIDs cap=%d != len=%d", cap(ordTable.ExternalIDs()), len(ordTable.ExternalIDs()))
	}
	if ordTable.Generation() != 42 || ordTable.Count() != 5 || ordTable.TierACount() != 3 {
		t.Fatalf("unexpected ordinal meta: %+v", ordTable.Meta())
	}

	// Cross-sidecar OrdinalFingerprint / SameSpace checks.
	sameTable, err := NewOrdinalTable(meta, extIDs)
	if err != nil {
		t.Fatalf("NewOrdinalTable: %v", err)
	}
	if !ordTable.SameSpace(sameTable) || !ordTable.EqualFingerprint(sameTable.Fingerprint()) {
		t.Fatal("expected identical ordinal tables to match SameSpace/Fingerprint")
	}
	diffIDs := []uint64{101, 202, 303, 404, 999}
	diffTable, err := NewOrdinalTable(meta, diffIDs)
	if err != nil {
		t.Fatalf("NewOrdinalTable(diff): %v", err)
	}
	if ordTable.SameSpace(diffTable) || ordTable.EqualFingerprint(diffTable.Fingerprint()) {
		t.Fatal("expected distinct external IDs to fail SameSpace/Fingerprint")
	}

	for i, wantID := range extIDs {
		gotID, found := ordTable.ExternalID(uint32(i))
		if !found || gotID != wantID || ordTable.MustExternalID(uint32(i)) != wantID {
			t.Fatalf("ord %d: got (%d, %v), want (%d, true)", i, gotID, found, wantID)
		}
		if ordTable.IsTierA(uint32(i)) != (i < 3) {
			t.Fatalf("ord %d IsTierA=%v, want %v", i, ordTable.IsTierA(uint32(i)), i < 3)
		}
	}
	if _, found := ordTable.ExternalID(5); found {
		t.Fatal("expected out-of-range ordinal lookup to return false")
	}

	_, s2, ok := c.Section(2)
	if !ok {
		t.Fatal("section 2 missing")
	}
	u32View, err := ViewUint32(s2)
	if err != nil || cap(u32View) != len(u32View) || len(u32View) != len(valsU32) {
		t.Fatalf("ViewUint32 err=%v cap=%d len=%d", err, cap(u32View), len(u32View))
	}
	for i, want := range valsU32 {
		if u32View[i] != want {
			t.Fatalf("u32[%d] = %d, want %d", i, u32View[i], want)
		}
	}

	_, s4, ok := c.Section(4)
	if !ok {
		t.Fatal("section 4 missing")
	}
	f32View, err := ViewFloat32(s4)
	if err != nil || cap(f32View) != len(f32View) || len(f32View) != len(valsF32) {
		t.Fatalf("ViewFloat32 err=%v cap=%d len=%d", err, cap(f32View), len(f32View))
	}
	for i, want := range valsF32 {
		if f32View[i] != want {
			t.Fatalf("f32[%d] = %v, want %v", i, f32View[i], want)
		}
	}

	_, s5, ok := c.Section(5)
	if !ok {
		t.Fatal("section 5 missing")
	}
	u16View, err := ViewUint16(s5)
	if err != nil || cap(u16View) != len(u16View) || len(u16View) != len(valsU16) {
		t.Fatalf("ViewUint16 err=%v cap=%d len=%d", err, cap(u16View), len(u16View))
	}
	for i, want := range valsU16 {
		if u16View[i] != want {
			t.Fatalf("u16[%d] = %v, want %v", i, u16View[i], want)
		}
	}

	// Idempotent Close and post-Close guard.
	if err := c.Close(); err != nil {
		t.Fatalf("Close 1: %v", err)
	}
	if err := c.Close(); err != nil {
		t.Fatalf("Close 2: %v", err)
	}
	if _, err := c.Region().Slice(0, 8); !errors.Is(err, ErrSealedClosed) {
		t.Fatalf("post-Close Slice err = %v, want ErrSealedClosed", err)
	}
}

func TestSealedV2ErrTooLargeAndTypeSafetyGuards(t *testing.T) {
	if _, err := CheckMmapSizeLimit(uint64(1)<<31, (uint64(1)<<31)-1); !errors.Is(err, ErrTooLarge) {
		t.Fatalf("CheckMmapSizeLimit err = %v, want ErrTooLarge", err)
	}
	if _, err := CheckMmapSize(math.MaxUint64); !errors.Is(err, ErrTooLarge) {
		t.Fatalf("CheckMmapSize(MaxUint64) err = %v, want ErrTooLarge", err)
	}
	aligned := make([]byte, 32)
	if _, err := ViewSliceN[uint64](aligned, math.MaxUint64); !errors.Is(err, ErrTooLarge) {
		t.Fatalf("ViewSliceN(MaxUint64) err = %v, want ErrTooLarge", err)
	}
	if _, err := ViewUint64(aligned[1:9]); !errors.Is(err, ErrSealedMisaligned) {
		t.Fatalf("ViewUint64(misaligned) err = %v, want ErrSealedMisaligned", err)
	}
	if _, err := ViewUint64(aligned[:7]); !errors.Is(err, ErrSealedCorrupt) {
		t.Fatalf("ViewUint64(odd length) err = %v, want ErrSealedCorrupt", err)
	}
	if _, err := ViewRecords[badPtrRecord](aligned); !errors.Is(err, ErrSealedCorrupt) {
		t.Fatalf("ViewRecords[badPtrRecord] err = %v, want ErrSealedCorrupt", err)
	}
	if _, err := ViewRecords[badBoolRecord](aligned); !errors.Is(err, ErrSealedCorrupt) {
		t.Fatalf("ViewRecords[badBoolRecord] err = %v, want ErrSealedCorrupt", err)
	}
	if _, err := ViewRecords[badIntRecord](aligned); !errors.Is(err, ErrSealedCorrupt) {
		t.Fatalf("ViewRecords[badIntRecord] err = %v, want ErrSealedCorrupt", err)
	}
	if _, err := ViewRecords[badUintRecord](aligned); !errors.Is(err, ErrSealedCorrupt) {
		t.Fatalf("ViewRecords[badUintRecord] err = %v, want ErrSealedCorrupt", err)
	}
	if _, err := ViewRecords[badUintptrRecord](aligned); !errors.Is(err, ErrSealedCorrupt) {
		t.Fatalf("ViewRecords[badUintptrRecord] err = %v, want ErrSealedCorrupt", err)
	}
	recs, err := ViewRecords[goodPodRecord](aligned)
	if err != nil || len(recs) != 2 || cap(recs) != 2 {
		t.Fatalf("ViewRecords[goodPodRecord] got (len=%d, cap=%d, err=%v)", len(recs), cap(recs), err)
	}
	// Overflow-safe SectionLenMatches check (1<<62 * 4 must NOT wrap to 0!).
	if SectionLenMatches(nil, uint64(1)<<62, 4) {
		t.Fatal("SectionLenMatches wrapped uint64 multiplication")
	}
	// Unbalanced MmapRegion.Unpin must panic both before and after Close.
	reg, err := NewReadOnlyRegionFromBytes(aligned)
	if err != nil {
		t.Fatalf("NewReadOnlyRegionFromBytes: %v", err)
	}
	assertPanics := func(name string, fn func()) {
		t.Helper()
		defer func() {
			if recover() == nil {
				t.Fatalf("%s: expected panic", name)
			}
		}()
		fn()
	}
	assertPanics("unbalanced Unpin open", func() { reg.Unpin() })
	if err := reg.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	assertPanics("unbalanced Unpin closed", func() { reg.Unpin() })
}

func TestSealedV2ConcurrentCloseAndRead(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "race.vseal")
	magic := [8]byte{'V', 'R', 'A', 'C', '0', '0', '0', '2'}
	payload := bytes.Repeat([]byte{0x42, 0x24, 0x13, 0x37}, 4096)
	if err := WriteSealedV2Atomic(path, magic, 0, OrdinalMeta{Generation: 1, Count: 1, TierACount: 1}, nil, []SealedSectionInput{
		{
			ID:       1,
			ElemSize: 4,
			Length:   uint64(len(payload)),
			Write:    func(w io.Writer) error { _, err := w.Write(payload); return err },
		},
	}); err != nil {
		t.Fatalf("WriteSealedV2Atomic: %v", err)
	}

	for iter := 0; iter < 8; iter++ {
		c, err := OpenSealedV2(path, magic, SealedOpenOptions{})
		if err != nil {
			t.Fatalf("OpenSealedV2: %v", err)
		}
		reg := c.Region()
		var wg sync.WaitGroup
		start := make(chan struct{})
		for g := 0; g < 8; g++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				for j := 0; j < 200; j++ {
					if !reg.Pin() {
						return
					}
					b, err := reg.Slice(SectionAlign, 64)
					if err == nil && len(b) == 64 {
						_ = b[0] ^ b[63]
					}
					reg.Unpin()
				}
			}()
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			_ = c.Close()
		}()
		close(start)
		wg.Wait()
	}
}

func TestSealedV2CorruptionDetection(t *testing.T) {
	dir := t.TempDir()
	basePath := filepath.Join(dir, "base.vseal")
	magic := [8]byte{'V', 'C', 'O', 'R', '0', '0', '0', '2'}

	payload := bytes.Repeat([]byte{0xA5, 0x5A, 0x11, 0x22}, 1024)
	err := WriteSealedV2Atomic(basePath, magic, 0, OrdinalMeta{Generation: 1, Count: 1, TierACount: 1}, []byte("meta"), []SealedSectionInput{
		{
			ID:       1,
			ElemSize: 4,
			Length:   uint64(len(payload)),
			Write: func(w io.Writer) error {
				_, err := w.Write(payload)
				return err
			},
		},
	})
	if err != nil {
		t.Fatalf("WriteSealedV2Atomic: %v", err)
	}
	goodBytes, err := os.ReadFile(basePath)
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}

	writeMutated := func(name string, mutate func(b []byte) []byte) string {
		t.Helper()
		cp := make([]byte, len(goodBytes))
		copy(cp, goodBytes)
		cp = mutate(cp)
		p := filepath.Join(dir, name)
		if err := os.WriteFile(p, cp, 0o600); err != nil {
			t.Fatalf("WriteFile(%s): %v", name, err)
		}
		return p
	}
	rehashHeaderCRC := func(b []byte) {
		binary.LittleEndian.PutUint32(b[52:56], computeHeaderPageCRC32C(b[:SectionAlign]))
	}

	t.Run("BadMagic", func(t *testing.T) {
		p := writeMutated("bad_magic", func(b []byte) []byte { b[0] ^= 0xFF; return b })
		if _, err := OpenSealedV2(p, magic, SealedOpenOptions{}); !errors.Is(err, ErrSealedBadMagic) {
			t.Fatalf("got %v, want ErrSealedBadMagic", err)
		}
	})

	t.Run("BadVersion", func(t *testing.T) {
		p := writeMutated("bad_ver", func(b []byte) []byte {
			binary.LittleEndian.PutUint32(b[8:12], 99)
			rehashHeaderCRC(b)
			return b
		})
		if _, err := OpenSealedV2(p, magic, SealedOpenOptions{}); !errors.Is(err, ErrSealedBadVersion) {
			t.Fatalf("got %v, want ErrSealedBadVersion", err)
		}
	})

	t.Run("Truncated", func(t *testing.T) {
		p := writeMutated("trunc", func(b []byte) []byte { return b[:SectionAlign/2] })
		if _, err := OpenSealedV2(p, magic, SealedOpenOptions{}); !errors.Is(err, ErrSealedCorrupt) {
			t.Fatalf("got %v, want ErrSealedCorrupt", err)
		}
	})

	t.Run("UnalignedFileSize", func(t *testing.T) {
		p := writeMutated("unaligned_len", func(b []byte) []byte { return append(b, 0x00) })
		if _, err := OpenSealedV2(p, magic, SealedOpenOptions{}); !errors.Is(err, ErrSealedMisaligned) {
			t.Fatalf("got %v, want ErrSealedMisaligned", err)
		}
	})

	t.Run("FlippedHeaderByte", func(t *testing.T) {
		p := writeMutated("flip_hdr", func(b []byte) []byte { b[24] ^= 0x01; return b })
		if _, err := OpenSealedV2(p, magic, SealedOpenOptions{}); !errors.Is(err, ErrSealedChecksum) {
			t.Fatalf("got %v, want ErrSealedChecksum", err)
		}
	})

	t.Run("FlippedSectionByte", func(t *testing.T) {
		p := writeMutated("flip_sec", func(b []byte) []byte { b[SectionAlign+17] ^= 0x80; return b })
		if _, err := OpenSealedV2(p, magic, SealedOpenOptions{}); !errors.Is(err, ErrSealedChecksum) {
			t.Fatalf("got %v, want ErrSealedChecksum", err)
		}
	})

	t.Run("FlippedSectionPaddingByte", func(t *testing.T) {
		p := writeMutated("flip_pad", func(b []byte) []byte { b[SectionAlign+len(payload)+5] = 0x01; return b })
		if _, err := OpenSealedV2(p, magic, SealedOpenOptions{}); !errors.Is(err, ErrSealedCorrupt) {
			t.Fatalf("got %v, want ErrSealedCorrupt", err)
		}
	})

	t.Run("NonZeroSectionFlags", func(t *testing.T) {
		p := writeMutated("sec_flags", func(b []byte) []byte {
			binary.LittleEndian.PutUint32(b[128+4:128+8], 1)
			rehashHeaderCRC(b)
			return b
		})
		if _, err := OpenSealedV2(p, magic, SealedOpenOptions{}); !errors.Is(err, ErrSealedCorrupt) {
			t.Fatalf("got %v, want ErrSealedCorrupt", err)
		}
	})

	t.Run("PresentEmptySectionRejected", func(t *testing.T) {
		p := writeMutated("present_empty", func(b []byte) []byte {
			// Truncate file to page 0 only, keep section 1 descriptor with Length=0, Offset=0, CRC=0.
			b = b[:SectionAlign]
			binary.LittleEndian.PutUint64(b[40:48], SectionAlign)
			binary.LittleEndian.PutUint64(b[128+8:128+16], 0)
			binary.LittleEndian.PutUint64(b[128+16:128+24], 0)
			binary.LittleEndian.PutUint32(b[128+24:128+28], 0)
			rehashHeaderCRC(b)
			return b
		})
		if _, err := OpenSealedV2(p, magic, SealedOpenOptions{}); !errors.Is(err, ErrSealedCorrupt) {
			t.Fatalf("got %v, want ErrSealedCorrupt", err)
		}
	})

	t.Run("BadFullSHA256WithValidCRCs", func(t *testing.T) {
		p := writeMutated("bad_sha", func(b []byte) []byte {
			b[64] ^= 0x01
			rehashHeaderCRC(b)
			return b
		})
		c, err := OpenSealedV2(p, magic, SealedOpenOptions{VerifyFullSHA256: false})
		if err != nil {
			t.Fatalf("expected CRC-only open to pass, got %v", err)
		}
		_ = c.Close()
		if _, err := OpenSealedV2(p, magic, SealedOpenOptions{VerifyFullSHA256: true}); !errors.Is(err, ErrSealedChecksum) {
			t.Fatalf("got %v, want ErrSealedChecksum", err)
		}
	})

	t.Run("MisalignedSectionOffset", func(t *testing.T) {
		p := writeMutated("misaligned_sec", func(b []byte) []byte {
			binary.LittleEndian.PutUint64(b[136:144], SectionAlign+4096)
			rehashHeaderCRC(b)
			return b
		})
		if _, err := OpenSealedV2(p, magic, SealedOpenOptions{}); !errors.Is(err, ErrSealedMisaligned) {
			t.Fatalf("got %v, want ErrSealedMisaligned", err)
		}
	})

	t.Run("IntegerOverflowSectionOffsetLength", func(t *testing.T) {
		p := writeMutated("overflow_sec", func(b []byte) []byte {
			binary.LittleEndian.PutUint64(b[144:152], ^uint64(3))
			rehashHeaderCRC(b)
			return b
		})
		if _, err := OpenSealedV2(p, magic, SealedOpenOptions{}); !errors.Is(err, ErrSealedCorrupt) {
			t.Fatalf("got %v, want ErrSealedCorrupt", err)
		}
	})
}
