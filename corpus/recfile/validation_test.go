package recfile

import (
	"encoding/binary"
	"errors"
	"math"
	"os"
	"path/filepath"
	"testing"

	"github.com/thesyncim/vibedb/internal/storeio"
)

func TestWriterValidationAndAtomicity(t *testing.T) {
	dir := t.TempDir()

	badConfigs := []struct {
		name string
		cfg  Config
	}{
		{"zero-rec-size", Config{RecordSize: 0}},
		{"too-large-rec-size", Config{RecordSize: MaxRecordSize + 1}},
		{"keylen0-nonzero-keyoff", Config{RecordSize: 16, KeyOffset: 4, KeyLen: 0}},
		{"keylen0-nonzero-flags", Config{RecordSize: 16, KeyLen: 0, Flags: FlagAllowDuplicateKeys}},
		{"keylen0-u32-order", Config{RecordSize: 16, KeyLen: 0, Flags: KeyOrderUint32LE}},
		{"key-exceeds-rec", Config{RecordSize: 8, KeyOffset: 5, KeyLen: 4}},
		{"u32-wrong-keylen", Config{RecordSize: 16, KeyOffset: 0, KeyLen: 8, Flags: KeyOrderUint32LE}},
		{"u64-wrong-keylen", Config{RecordSize: 16, KeyOffset: 0, KeyLen: 4, Flags: KeyOrderUint64LE}},
		{"unknown-key-order", Config{RecordSize: 16, KeyOffset: 0, KeyLen: 4, Flags: 3}},
		{"unknown-flag-bit", Config{RecordSize: 16, KeyOffset: 0, KeyLen: 4, Flags: 1 << 9}},
	}
	for _, tc := range badConfigs {
		if err := tc.cfg.Validate(); !errors.Is(err, ErrInvalidConfig) {
			t.Fatalf("%s: Validate() = %v, want ErrInvalidConfig", tc.name, err)
		}
		if _, err := NewWriter(filepath.Join(dir, tc.name+".vrec"), tc.cfg); !errors.Is(err, ErrInvalidConfig) {
			t.Fatalf("%s: NewWriter() = %v, want ErrInvalidConfig", tc.name, err)
		}
	}
	if _, err := NewWriter("", Config{RecordSize: 16}); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("empty path NewWriter() = %v, want ErrInvalidConfig", err)
	}

	// Unsorted keys & wrong record lengths are rejected cleanly without corrupting stream.
	t.Run("reject-unsorted-and-wrong-size", func(t *testing.T) {
		subDir := t.TempDir()
		path := filepath.Join(subDir, "strict.vrec")
		w, err := NewWriter(path, Config{
			RecordSize: 12,
			KeyOffset:  0,
			KeyLen:     4,
			Flags:      KeyOrderUint32LE,
		})
		if err != nil {
			t.Fatalf("NewWriter: %v", err)
		}
		defer func() { _ = w.Close() }()

		if err := w.Append(make([]byte, 11)); !errors.Is(err, ErrInvalidRecordSize) {
			t.Fatalf("short record err = %v, want ErrInvalidRecordSize", err)
		}
		if err := w.Append(makeUint32Record(12, 0, 10, 1)); err != nil {
			t.Fatalf("Append(10): %v", err)
		}
		// Duplicate rejected when FlagAllowDuplicateKeys is unset.
		if err := w.Append(makeUint32Record(12, 0, 10, 2)); !errors.Is(err, ErrUnsortedKey) {
			t.Fatalf("duplicate key err = %v, want ErrUnsortedKey", err)
		}
		// Smaller key rejected.
		if err := w.Append(makeUint32Record(12, 0, 9, 3)); !errors.Is(err, ErrUnsortedKey) {
			t.Fatalf("decreasing key err = %v, want ErrUnsortedKey", err)
		}
		// Stream state remains intact so a valid next key can still succeed.
		if err := w.Append(makeUint32Record(12, 0, 20, 4)); err != nil {
			t.Fatalf("Append(20): %v", err)
		}
		if err := w.Finalize(); err != nil {
			t.Fatalf("Finalize: %v", err)
		}
		// Post-finalize Append & Finalize fail closed.
		if err := w.Append(makeUint32Record(12, 0, 30, 5)); !errors.Is(err, ErrWriterClosed) {
			t.Fatalf("post-finalize Append err = %v, want ErrWriterClosed", err)
		}
		if err := w.Finalize(); !errors.Is(err, ErrWriterClosed) {
			t.Fatalf("double Finalize err = %v, want ErrWriterClosed", err)
		}
		// Close/Abort after Finalize is a safe no-op.
		if err := w.Close(); err != nil {
			t.Fatalf("post-finalize Close err = %v", err)
		}

		r, err := Open(path)
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		defer func() { _ = r.Close() }()
		if r.Count() != 2 {
			t.Fatalf("Count = %d, want 2", r.Count())
		}
		if err := r.VerifyChecksum(); err != nil {
			t.Fatalf("VerifyChecksum: %v", err)
		}
	})

	// Decreasing keys rejected across all three key orders with FlagAllowDuplicateKeys.
	t.Run("reject-decreasing-with-duplicates-allowed", func(t *testing.T) {
		subDir := t.TempDir()
		// uint32
		if err := WriteFile(filepath.Join(subDir, "u32.vrec"), Config{
			RecordSize: 8, KeyOffset: 0, KeyLen: 4, Flags: KeyOrderUint32LE | FlagAllowDuplicateKeys,
		}, func(w *Writer) error {
			if err := w.Append(makeUint32Record(8, 0, 10, 1)); err != nil {
				return err
			}
			if err := w.Append(makeUint32Record(8, 0, 10, 2)); err != nil {
				return err
			}
			return w.Append(makeUint32Record(8, 0, 9, 3))
		}); !errors.Is(err, ErrUnsortedKey) {
			t.Fatalf("u32 decreasing err = %v, want ErrUnsortedKey", err)
		}
		// uint64
		if err := WriteFile(filepath.Join(subDir, "u64.vrec"), Config{
			RecordSize: 16, KeyOffset: 0, KeyLen: 8, Flags: KeyOrderUint64LE | FlagAllowDuplicateKeys,
		}, func(w *Writer) error {
			if err := w.Append(makeUint64Record(16, 0, 10, 1)); err != nil {
				return err
			}
			if err := w.Append(makeUint64Record(16, 0, 10, 2)); err != nil {
				return err
			}
			return w.Append(makeUint64Record(16, 0, 9, 3))
		}); !errors.Is(err, ErrUnsortedKey) {
			t.Fatalf("u64 decreasing err = %v, want ErrUnsortedKey", err)
		}
		// bytes
		if err := WriteFile(filepath.Join(subDir, "bytes.vrec"), Config{
			RecordSize: 8, KeyOffset: 0, KeyLen: 4, Flags: KeyOrderBytes | FlagAllowDuplicateKeys,
		}, func(w *Writer) error {
			if err := w.Append(makeBytesRecord(8, 0, []byte("bbbb"), 1)); err != nil {
				return err
			}
			if err := w.Append(makeBytesRecord(8, 0, []byte("bbbb"), 2)); err != nil {
				return err
			}
			return w.Append(makeBytesRecord(8, 0, []byte("aaaa"), 3))
		}); !errors.Is(err, ErrUnsortedKey) {
			t.Fatalf("bytes decreasing err = %v, want ErrUnsortedKey", err)
		}
		// Failed writes must leave zero files or temp files behind.
		entries, err := os.ReadDir(subDir)
		if err != nil {
			t.Fatalf("ReadDir: %v", err)
		}
		if len(entries) != 0 {
			t.Fatalf("aborted writes left %d entries in dir, want 0", len(entries))
		}
	})
}

func TestCorruptionTruncationOverflowAnd386Guards(t *testing.T) {
	dir := t.TempDir()
	goodPath := filepath.Join(dir, "good.vrec")
	cfg := Config{
		RecordSize: 16,
		KeyOffset:  0,
		KeyLen:     4,
		SchemaTag:  0xCAFEBABE,
		Flags:      KeyOrderUint32LE,
	}
	if err := WriteFile(goodPath, cfg, func(w *Writer) error {
		for i := uint32(1); i <= 8; i++ {
			if err := w.Append(makeUint32Record(16, 0, i*10, i)); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	goodBytes, err := os.ReadFile(goodPath)
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}

	clone := func() []byte {
		b := make([]byte, len(goodBytes))
		copy(b, goodBytes)
		return b
	}

	// 1. Non-existent file preserves os.ErrNotExist.
	if _, err := Open(filepath.Join(dir, "missing.vrec")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("Open missing err = %v, want os.ErrNotExist", err)
	}

	// 2. Directory path returns ErrCorrupt.
	if _, err := Open(dir); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("Open dir err = %v, want ErrCorrupt", err)
	}

	// 3. Empty 0-byte file and short header return ErrCorrupt (never ErrClosed).
	emptyPath := filepath.Join(dir, "empty.vrec")
	if err := os.WriteFile(emptyPath, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := Open(emptyPath); !errors.Is(err, ErrCorrupt) || errors.Is(err, ErrClosed) {
		t.Fatalf("Open 0-byte err = %v, want ErrCorrupt (not ErrClosed)", err)
	}
	if _, err := OpenBytes(nil); !errors.Is(err, ErrCorrupt) || errors.Is(err, ErrClosed) {
		t.Fatalf("OpenBytes(nil) err = %v, want ErrCorrupt (not ErrClosed)", err)
	}
	if _, err := OpenBytes([]byte{}); !errors.Is(err, ErrCorrupt) || errors.Is(err, ErrClosed) {
		t.Fatalf("OpenBytes(empty) err = %v, want ErrCorrupt (not ErrClosed)", err)
	}
	if _, err := OpenBytes(goodBytes[:HeaderSize-1]); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("OpenBytes short header err = %v, want ErrCorrupt", err)
	}

	// 4. Bad magic -> ErrBadMagic.
	badMagic := clone()
	badMagic[7] = '2'
	if _, err := OpenBytes(badMagic); !errors.Is(err, ErrBadMagic) {
		t.Fatalf("bad magic err = %v, want ErrBadMagic", err)
	}

	// 5. Bad record size (0, MaxRecordSize+1) -> ErrCorrupt.
	for _, badRecSize := range []uint32{0, MaxRecordSize + 1, math.MaxUint32} {
		b := clone()
		binary.LittleEndian.PutUint32(b[8:12], badRecSize)
		if _, err := OpenBytes(b); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("rec_size=%d err = %v, want ErrCorrupt", badRecSize, err)
		}
	}

	// 6. Unknown flags & unknown key order -> ErrCorrupt.
	for _, badFlags := range []uint32{3, 0xFF, 1 << 9, 1 << 31} {
		b := clone()
		binary.LittleEndian.PutUint32(b[40:44], badFlags)
		if _, err := OpenBytes(b); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("flags=0x%x err = %v, want ErrCorrupt", badFlags, err)
		}
	}

	// 7. Non-zero reserved byte at EVERY byte offset in [44..64) -> ErrCorrupt.
	for off := 44; off < HeaderSize; off++ {
		b := clone()
		b[off] = 1
		if _, err := OpenBytes(b); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("reserved byte offset %d err = %v, want ErrCorrupt", off, err)
		}
	}

	// 8. Schema tag mismatch -> ErrSchemaMismatch; 0 wildcard succeeds.
	if _, err := OpenBytes(goodBytes, WithExpectedSchemaTag(0xDEADBEEF)); !errors.Is(err, ErrSchemaMismatch) {
		t.Fatalf("schema mismatch err = %v, want ErrSchemaMismatch", err)
	}
	rWildcard, err := OpenBytes(goodBytes, WithExpectedSchemaTag(0))
	if err != nil {
		t.Fatalf("schema wildcard 0 err = %v", err)
	}
	_ = rWildcard.Close()

	// 9. Bad checksum (body bit flip & header checksum bit flip) -> ErrChecksumMismatch.
	flippedBody := clone()
	flippedBody[HeaderSize+5] ^= 0x01
	if _, err := OpenBytes(flippedBody); !errors.Is(err, ErrChecksumMismatch) {
		t.Fatalf("flipped body err = %v, want ErrChecksumMismatch", err)
	}
	// WithVerifyChecksum(false) opens it, then explicit VerifyChecksum catches it!
	rUnchecked, err := OpenBytes(flippedBody, WithVerifyChecksum(false))
	if err != nil {
		t.Fatalf("OpenBytes(WithVerifyChecksum(false)) err = %v", err)
	}
	if err := rUnchecked.VerifyChecksum(); !errors.Is(err, ErrChecksumMismatch) {
		t.Fatalf("VerifyChecksum after opt-out err = %v, want ErrChecksumMismatch", err)
	}
	_ = rUnchecked.Close()

	flippedCsum := clone()
	flippedCsum[32] ^= 0x80
	if _, err := OpenBytes(flippedCsum); !errors.Is(err, ErrChecksumMismatch) {
		t.Fatalf("flipped header checksum err = %v, want ErrChecksumMismatch", err)
	}

	// 9b. Geometrically valid bit-flips in header metadata MUST be caught as ErrChecksumMismatch.
	flippedKeyOff := clone()
	binary.LittleEndian.PutUint16(flippedKeyOff[12:14], 4) // 4+4 <= 16, still geometrically valid
	if _, err := OpenBytes(flippedKeyOff); !errors.Is(err, ErrChecksumMismatch) {
		t.Fatalf("flipped KeyOffset err = %v, want ErrChecksumMismatch", err)
	}

	flippedSchema := clone()
	flippedSchema[24] ^= 0x01 // SchemaTag bit-flip without WithExpectedSchemaTag
	if _, err := OpenBytes(flippedSchema); !errors.Is(err, ErrChecksumMismatch) {
		t.Fatalf("flipped SchemaTag err = %v, want ErrChecksumMismatch", err)
	}

	flippedFlags := clone()
	binary.LittleEndian.PutUint32(flippedFlags[40:44], KeyOrderUint32LE|FlagAllowDuplicateKeys)
	if _, err := OpenBytes(flippedFlags); !errors.Is(err, ErrChecksumMismatch) {
		t.Fatalf("flipped Flags err = %v, want ErrChecksumMismatch", err)
	}

	// RecordSize*Count preserved (4 * 32 == 8 * 16 == 128 body bytes), still caught by checksum.
	flippedGeom := clone()
	binary.LittleEndian.PutUint32(flippedGeom[8:12], 32)
	binary.LittleEndian.PutUint64(flippedGeom[16:24], 4)
	if _, err := OpenBytes(flippedGeom); !errors.Is(err, ErrChecksumMismatch) {
		t.Fatalf("flipped RecordSize+Count err = %v, want ErrChecksumMismatch", err)
	}

	// KeyLen flip on a KeyOrderBytes file (4 -> 5, still <= RecordSize).
	bytesRec := buildFuzzSeed(
		Config{RecordSize: 16, KeyOffset: 0, KeyLen: 4, Flags: KeyOrderBytes},
		[][]byte{makeBytesRecord(16, 0, []byte("aaaa"), 1)},
	)
	binary.LittleEndian.PutUint16(bytesRec[14:16], 5)
	if _, err := OpenBytes(bytesRec); !errors.Is(err, ErrChecksumMismatch) {
		t.Fatalf("flipped KeyLen err = %v, want ErrChecksumMismatch", err)
	}

	// 10. Truncated body & trailing bytes -> ErrCorrupt.
	if _, err := OpenBytes(goodBytes[:len(goodBytes)-1]); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("truncated 1 byte err = %v, want ErrCorrupt", err)
	}
	if _, err := OpenBytes(goodBytes[:len(goodBytes)-16]); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("truncated 1 record err = %v, want ErrCorrupt", err)
	}
	trailing := append(clone(), 0)
	if _, err := OpenBytes(trailing); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("trailing 1 byte err = %v, want ErrCorrupt", err)
	}

	// 11. count * rec_size uint64 overflow -> ErrCorrupt.
	mulOverflow := clone()
	binary.LittleEndian.PutUint64(mulOverflow[16:24], (math.MaxUint64/16)+1)
	if _, err := OpenBytes(mulOverflow); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("mul overflow OpenBytes err = %v, want ErrCorrupt", err)
	}
	if _, err := DecodeHeader(mulOverflow[:HeaderSize]); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("mul overflow DecodeHeader err = %v, want ErrCorrupt", err)
	}

	// 12. 64 + count * rec_size uint64 overflow -> ErrCorrupt.
	addOverflow := clone()
	binary.LittleEndian.PutUint32(addOverflow[8:12], 1)
	binary.LittleEndian.PutUint16(addOverflow[12:14], 0)
	binary.LittleEndian.PutUint16(addOverflow[14:16], 0)
	binary.LittleEndian.PutUint32(addOverflow[40:44], 0)
	binary.LittleEndian.PutUint64(addOverflow[16:24], math.MaxUint64-10)
	if _, err := OpenBytes(addOverflow); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("add overflow OpenBytes err = %v, want ErrCorrupt", err)
	}
	if _, err := DecodeHeader(addOverflow[:HeaderSize]); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("add overflow DecodeHeader err = %v, want ErrCorrupt", err)
	}

	// 13. 32-bit (386) addressable limit overflow -> ErrTooLarge.
	const limit386 = uint64(math.MaxInt32)
	hdr386Over := Header{
		Magic:      magicBytes,
		RecordSize: 16,
		Count:      (limit386 / 16) + 1, // 16 * count + 64 > MaxInt32
	}
	var hdr386Buf [HeaderSize]byte
	if err := EncodeHeader(hdr386Buf[:], hdr386Over); err != nil {
		t.Fatalf("EncodeHeader 386 fixture: %v", err)
	}
	if _, err := decodeHeaderWithLimit(hdr386Buf[:], limit386); !errors.Is(err, ErrTooLarge) {
		t.Fatalf("decodeHeaderWithLimit(386 overflow) err = %v, want ErrTooLarge", err)
	}
	overTotal, _ := hdr386Over.FileSize()
	if _, err := validateLayoutLimit(hdr386Over, overTotal, limit386); !errors.Is(err, ErrTooLarge) {
		t.Fatalf("validateLayoutLimit(386 overflow) err = %v, want ErrTooLarge", err)
	}
	// Exact boundary <= math.MaxInt32 passes the 386 limit check.
	hdr386Exact := Header{
		Magic:      magicBytes,
		RecordSize: 1,
		Count:      limit386 - HeaderSize,
	}
	if err := EncodeHeader(hdr386Buf[:], hdr386Exact); err != nil {
		t.Fatalf("EncodeHeader 386 exact: %v", err)
	}
	if _, err := decodeHeaderWithLimit(hdr386Buf[:], limit386); err != nil {
		t.Fatalf("decodeHeaderWithLimit(386 exact) err = %v, want nil", err)
	}
	if _, err := validateLayoutLimit(hdr386Exact, limit386, limit386); err != nil {
		t.Fatalf("validateLayoutLimit(386 exact) err = %v, want nil", err)
	}
	// Also verify storeio.ErrTooLarge translates to recfile.ErrTooLarge.
	if _, err := storeio.CheckMmapSizeLimit(limit386+1, limit386); !errors.Is(storeErrors.MapStoreIOErr(err), ErrTooLarge) {
		t.Fatalf("mapped storeio ErrTooLarge = %v, want recfile.ErrTooLarge", storeErrors.MapStoreIOErr(err))
	}

	// 14. Hand-crafted file with valid checksum but unsorted keys is detected by VerifyOrder.
	unsorted := clone()
	// Swap record 0 and record 1, recompute checksum.
	tmpRec := make([]byte, 16)
	copy(tmpRec, unsorted[HeaderSize:HeaderSize+16])
	copy(unsorted[HeaderSize:HeaderSize+16], unsorted[HeaderSize+16:HeaderSize+32])
	copy(unsorted[HeaderSize+16:HeaderSize+32], tmpRec)
	binary.LittleEndian.PutUint64(unsorted[headerChecksumOff:headerChecksumEnd], computeFileChecksum(unsorted[:HeaderSize], unsorted[HeaderSize:]))
	rUnsorted, err := OpenBytes(unsorted)
	if err != nil {
		t.Fatalf("OpenBytes unsorted valid checksum: %v", err)
	}
	if err := rUnsorted.VerifyOrder(); !errors.Is(err, ErrUnsortedKey) {
		t.Fatalf("VerifyOrder on swapped records = %v, want ErrUnsortedKey", err)
	}
	_ = rUnsorted.Close()
}

func TestEncodeDecodeHeaderRoundTrip(t *testing.T) {
	want := Header{
		Magic:        magicBytes,
		RecordSize:   48,
		KeyOffset:    12,
		KeyLen:       8,
		Count:        1024,
		SchemaTag:    0x0123456789ABCDEF,
		BodyChecksum: 0xFEDCBA9876543210,
		Flags:        KeyOrderUint64LE | FlagAllowDuplicateKeys,
	}
	var buf [HeaderSize]byte
	if err := EncodeHeader(buf[:], want); err != nil {
		t.Fatalf("EncodeHeader: %v", err)
	}
	got, err := DecodeHeader(buf[:])
	if err != nil {
		t.Fatalf("DecodeHeader: %v", err)
	}
	if got != want {
		t.Fatalf("DecodeHeader = %+v, want %+v", got, want)
	}
	if got.KeyOrder() != KeyOrderUint64LE || !got.AllowDuplicateKeys() || !got.HasKey() {
		t.Fatalf("header accessors mismatch: %+v", got)
	}
	// EncodeHeader rejects short dst.
	if err := EncodeHeader(buf[:HeaderSize-1], want); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("short dst EncodeHeader err = %v, want ErrCorrupt", err)
	}
}
