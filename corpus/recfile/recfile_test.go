package recfile

import (
	"bytes"
	"encoding/binary"
	"errors"
	"math"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/thesyncim/vibedb/internal/storeio"
)

func makeUint32Record(recSize int, keyOff int, key uint32, seq uint32) []byte {
	buf := make([]byte, recSize)
	for i := range buf {
		buf[i] = byte((int(seq)*31 + i*7) & 0xFF)
	}
	binary.LittleEndian.PutUint32(buf[keyOff:keyOff+4], key)
	if keyOff >= 4 {
		binary.LittleEndian.PutUint32(buf[0:4], seq)
	} else if keyOff+8 <= recSize {
		binary.LittleEndian.PutUint32(buf[keyOff+4:keyOff+8], seq)
	}
	return buf
}

func makeUint64Record(recSize int, keyOff int, key uint64, seq uint32) []byte {
	buf := make([]byte, recSize)
	for i := range buf {
		buf[i] = byte((int(seq)*17 + i*13) & 0xFF)
	}
	binary.LittleEndian.PutUint64(buf[keyOff:keyOff+8], key)
	if keyOff >= 4 {
		binary.LittleEndian.PutUint32(buf[0:4], seq)
	} else if keyOff+12 <= recSize {
		binary.LittleEndian.PutUint32(buf[keyOff+8:keyOff+12], seq)
	}
	return buf
}

func makeBytesRecord(recSize int, keyOff int, key []byte, payload byte) []byte {
	buf := make([]byte, recSize)
	for i := range buf {
		buf[i] = payload
	}
	copy(buf[keyOff:keyOff+len(key)], key)
	return buf
}

func TestEmptyRecfileAllModes(t *testing.T) {
	cases := []struct {
		name string
		cfg  Config
	}{
		{
			name: "ordinal-only",
			cfg:  Config{RecordSize: 16, SchemaTag: 0x1111},
		},
		{
			name: "bytes-unique",
			cfg:  Config{RecordSize: 24, KeyOffset: 4, KeyLen: 8, SchemaTag: 0x2222, Flags: KeyOrderBytes},
		},
		{
			name: "bytes-dup",
			cfg:  Config{RecordSize: 24, KeyOffset: 0, KeyLen: 6, SchemaTag: 0x3333, Flags: KeyOrderBytes | FlagAllowDuplicateKeys},
		},
		{
			name: "uint32-unique",
			cfg:  Config{RecordSize: 12, KeyOffset: 4, KeyLen: 4, SchemaTag: 0x4444, Flags: KeyOrderUint32LE},
		},
		{
			name: "uint32-dup",
			cfg:  Config{RecordSize: 12, KeyOffset: 0, KeyLen: 4, SchemaTag: 0x5555, Flags: KeyOrderUint32LE | FlagAllowDuplicateKeys},
		},
		{
			name: "uint64-unique",
			cfg:  Config{RecordSize: 32, KeyOffset: 8, KeyLen: 8, SchemaTag: 0x6666, Flags: KeyOrderUint64LE},
		},
		{
			name: "uint64-dup",
			cfg:  Config{RecordSize: 32, KeyOffset: 8, KeyLen: 8, SchemaTag: 0x7777, Flags: KeyOrderUint64LE | FlagAllowDuplicateKeys},
		},
		{
			name: "max-record-size",
			cfg:  Config{RecordSize: MaxRecordSize, KeyOffset: 0, KeyLen: 4, SchemaTag: 0x8888, Flags: KeyOrderUint32LE},
		},
	}

	dir := t.TempDir()
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(dir, tc.name+".vrec")
			if err := WriteFile(path, tc.cfg, nil); err != nil {
				t.Fatalf("WriteFile: %v", err)
			}
			info, err := os.Stat(path)
			if err != nil {
				t.Fatalf("Stat: %v", err)
			}
			if info.Size() != HeaderSize {
				t.Fatalf("empty file size = %d, want %d", info.Size(), HeaderSize)
			}

			r, err := Open(path, WithExpectedSchemaTag(tc.cfg.SchemaTag))
			if err != nil {
				t.Fatalf("Open: %v", err)
			}
			defer func() { _ = r.Close() }()

			h := r.Header()
			if string(h.Magic[:]) != Magic {
				t.Fatalf("magic = %q, want %q", h.Magic, Magic)
			}
			if r.Count() != 0 || h.Count != 0 {
				t.Fatalf("Count = %d, want 0", r.Count())
			}
			if r.RecordSize() != tc.cfg.RecordSize {
				t.Fatalf("RecordSize = %d, want %d", r.RecordSize(), tc.cfg.RecordSize)
			}
			var hdrBuf [HeaderSize]byte
			encodeHeaderUnchecked(hdrBuf[:], h)
			wantEmptyChecksum := computeFileChecksum(hdrBuf[:], nil)
			if h.BodyChecksum != wantEmptyChecksum {
				t.Fatalf("BodyChecksum = 0x%x, want 0x%x", h.BodyChecksum, wantEmptyChecksum)
			}
			if err := r.VerifyChecksum(); err != nil {
				t.Fatalf("VerifyChecksum: %v", err)
			}
			if err := r.VerifyOrder(); err != nil {
				t.Fatalf("VerifyOrder: %v", err)
			}
			dst := make([]byte, tc.cfg.RecordSize)
			if r.At(0, dst) {
				t.Fatal("At(0) succeeded on empty file")
			}
			if sl, ok := r.AtSlice(0); ok || sl != nil {
				t.Fatalf("AtSlice(0) = (%v, %v), want (nil, false)", sl, ok)
			}
			if r.FindUint32(0, dst) || r.FindUint64(0, dst) || r.FindBytes(make([]byte, tc.cfg.KeyLen), dst) {
				t.Fatal("Find* succeeded on empty file")
			}
			if s, e := r.RangeUint32(0); s != 0 || e != 0 {
				t.Fatalf("RangeUint32 = (%d, %d), want (0, 0)", s, e)
			}
			if s, e := r.RangeUint64(0); s != 0 || e != 0 {
				t.Fatalf("RangeUint64 = (%d, %d), want (0, 0)", s, e)
			}
			if s, e := r.RangeBytes(make([]byte, tc.cfg.KeyLen)); s != 0 || e != 0 {
				t.Fatalf("RangeBytes = (%d, %d), want (0, 0)", s, e)
			}
			visited := 0
			r.ForEachRangeUint32(0, func([]byte) bool { visited++; return true })
			r.ForEachRangeUint64(0, func([]byte) bool { visited++; return true })
			r.ForEachRangeBytes(make([]byte, tc.cfg.KeyLen), func([]byte) bool { visited++; return true })
			if visited != 0 {
				t.Fatalf("ForEachRange visited %d records on empty file", visited)
			}
		})
	}
}

func TestOrdinalOnlyRoundTrip(t *testing.T) {
	path := filepath.Join(t.TempDir(), "ordinal.vrec")
	const recSize = 19
	const n = 250
	cfg := Config{RecordSize: recSize, SchemaTag: 0xABCDEF01}

	recs := make([][]byte, n)
	err := WriteFile(path, cfg, func(w *Writer) error {
		for i := range n {
			rec := make([]byte, recSize)
			for j := range rec {
				rec[j] = byte((i*13 + j*5 + 3) & 0xFF)
			}
			recs[i] = rec
			if err := w.Append(rec); err != nil {
				return err
			}
		}
		if w.Count() != n {
			t.Fatalf("Writer.Count = %d, want %d", w.Count(), n)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("WriteFile: %v", err)
	}

	r, err := Open(path, WithExpectedSchemaTag(cfg.SchemaTag))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = r.Close() }()

	if r.Count() != n || r.RecordSize() != recSize {
		t.Fatalf("Count=%d RecordSize=%d, want %d %d", r.Count(), r.RecordSize(), n, recSize)
	}
	if r.Header().HasKey() {
		t.Fatal("Header().HasKey() = true for ordinal-only file")
	}

	dst := make([]byte, recSize+8)
	for i := range n {
		if !r.At(uint64(i), dst) {
			t.Fatalf("At(%d) = false", i)
		}
		if !bytes.Equal(dst[:recSize], recs[i]) {
			t.Fatalf("At(%d) mismatch", i)
		}
		sl, ok := r.AtSlice(uint64(i))
		if !ok {
			t.Fatalf("AtSlice(%d) = false", i)
		}
		if len(sl) != recSize || cap(sl) != recSize {
			t.Fatalf("AtSlice(%d) len=%d cap=%d, want %d", i, len(sl), cap(sl), recSize)
		}
		if !bytes.Equal(sl, recs[i]) {
			t.Fatalf("AtSlice(%d) content mismatch", i)
		}
		// Appending to a clamped read-only mmap slice must allocate rather than fault.
		appended := append(sl, 0xFF)
		if len(appended) != recSize+1 {
			t.Fatalf("append length = %d, want %d", len(appended), recSize+1)
		}
	}

	// Out-of-bounds and undersized dst checks.
	if r.At(n, dst) || r.At(math.MaxUint64, dst) {
		t.Fatal("out-of-bounds At returned true")
	}
	if r.At(0, make([]byte, recSize-1)) {
		t.Fatal("undersized dst At returned true")
	}
	if sl, ok := r.AtSlice(n); ok || sl != nil {
		t.Fatalf("out-of-bounds AtSlice = (%v, %v)", sl, ok)
	}

	// Keyed lookups fail closed on ordinal-only files.
	if r.FindUint32(0, dst) || r.FindUint64(0, dst) || r.FindBytes([]byte{1, 2, 3, 4}, dst) {
		t.Fatal("Find* returned true on ordinal-only file")
	}
	if s, e := r.RangeUint32(0); s != 0 || e != 0 {
		t.Fatalf("RangeUint32 = (%d, %d), want (0, 0)", s, e)
	}
	if s, e := r.RangeUint64(0); s != 0 || e != 0 {
		t.Fatalf("RangeUint64 = (%d, %d), want (0, 0)", s, e)
	}
	if s, e := r.RangeBytes([]byte{1}); s != 0 || e != 0 {
		t.Fatalf("RangeBytes = (%d, %d), want (0, 0)", s, e)
	}
}

func TestUint32LEUniqueAndDuplicateLookups(t *testing.T) {
	t.Run("unique", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "u32_unique.vrec")
		const recSize, keyOff = 20, 4
		keys := []uint32{0, 1, 2, 10, 100, 256, 65535, 1 << 20, math.MaxUint32 - 1, math.MaxUint32}
		cfg := Config{
			RecordSize: recSize,
			KeyOffset:  keyOff,
			KeyLen:     4,
			SchemaTag:  0x3201,
			Flags:      KeyOrderUint32LE,
		}
		recs := make([][]byte, len(keys))
		if err := WriteFile(path, cfg, func(w *Writer) error {
			for i, k := range keys {
				recs[i] = makeUint32Record(recSize, keyOff, k, uint32(i+1))
				if err := w.Append(recs[i]); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			t.Fatalf("WriteFile: %v", err)
		}

		r, err := Open(path, WithExpectedSchemaTag(cfg.SchemaTag))
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		defer func() { _ = r.Close() }()

		if err := r.VerifyOrder(); err != nil {
			t.Fatalf("VerifyOrder: %v", err)
		}

		dst := make([]byte, recSize)
		var kb [4]byte
		for i, k := range keys {
			if !r.FindUint32(k, dst) || !bytes.Equal(dst, recs[i]) {
				t.Fatalf("FindUint32(%d) mismatch", k)
			}
			s, e := r.RangeUint32(k)
			if s != uint64(i) || e != uint64(i+1) {
				t.Fatalf("RangeUint32(%d) = [%d, %d), want [%d, %d)", k, s, e, i, i+1)
			}
			// Raw 4-byte LE lookup via FindBytes/RangeBytes must agree.
			binary.LittleEndian.PutUint32(kb[:], k)
			if !r.FindBytes(kb[:], dst) || !bytes.Equal(dst, recs[i]) {
				t.Fatalf("FindBytes(u32 %d) mismatch", k)
			}
			bs, be := r.RangeBytes(kb[:])
			if bs != s || be != e {
				t.Fatalf("RangeBytes(u32 %d) = [%d,%d), want [%d,%d)", k, bs, be, s, e)
			}
		}

		// Absent keys.
		for _, missing := range []uint32{3, 9, 11, 255, 257, 65536, math.MaxUint32 - 2} {
			if r.FindUint32(missing, dst) {
				t.Fatalf("FindUint32(%d) unexpectedly hit", missing)
			}
			if s, e := r.RangeUint32(missing); s != 0 || e != 0 {
				t.Fatalf("RangeUint32(%d) = (%d, %d), want (0, 0)", missing, s, e)
			}
		}

		// Mismatched typed lookup mode & wrong key len fail closed.
		if r.FindUint64(0, dst) || r.FindBytes([]byte{0, 0, 0}, dst) || r.FindUint32(0, dst[:recSize-1]) {
			t.Fatal("mismatched lookup returned true")
		}
		if s, e := r.RangeUint64(0); s != 0 || e != 0 {
			t.Fatalf("RangeUint64 on u32 file = (%d, %d)", s, e)
		}
	})

	t.Run("duplicates", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "u32_dup.vrec")
		const recSize, keyOff = 16, 0
		keys := []uint32{5, 5, 5, 10, 20, 20, 42, 42, 42, 42, 42, 100, math.MaxUint32, math.MaxUint32}
		cfg := Config{
			RecordSize: recSize,
			KeyOffset:  keyOff,
			KeyLen:     4,
			SchemaTag:  0x3202,
			Flags:      KeyOrderUint32LE | FlagAllowDuplicateKeys,
		}
		recs := make([][]byte, len(keys))
		if err := WriteFile(path, cfg, func(w *Writer) error {
			for i, k := range keys {
				recs[i] = makeUint32Record(recSize, keyOff, k, uint32(i+1))
				if err := w.Append(recs[i]); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			t.Fatalf("WriteFile: %v", err)
		}

		r, err := Open(path)
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		defer func() { _ = r.Close() }()

		if err := r.VerifyOrder(); err != nil {
			t.Fatalf("VerifyOrder: %v", err)
		}

		wantRanges := map[uint32][2]uint64{
			0:              {0, 0},
			4:              {0, 0},
			5:              {0, 3},
			6:              {0, 0},
			10:             {3, 4},
			20:             {4, 6},
			42:             {6, 11},
			100:            {11, 12},
			101:            {0, 0},
			math.MaxUint32: {12, 14},
		}
		dst := make([]byte, recSize)
		for k, want := range wantRanges {
			s, e := r.RangeUint32(k)
			if s != want[0] || e != want[1] {
				t.Fatalf("RangeUint32(%d) = [%d, %d), want [%d, %d)", k, s, e, want[0], want[1])
			}
			found := r.FindUint32(k, dst)
			if want[0] == want[1] {
				if found {
					t.Fatalf("FindUint32(%d) = true, want false", k)
				}
				continue
			}
			if !found || !bytes.Equal(dst, recs[want[0]]) {
				t.Fatalf("FindUint32(%d) did not return first matching record at %d", k, want[0])
			}

			// Verify ForEachRangeUint32 visits all matches in exact order with cap == len.
			var seen int
			r.ForEachRangeUint32(k, func(rec []byte) bool {
				if len(rec) != recSize || cap(rec) != recSize {
					t.Fatalf("ForEachRangeUint32 rec len=%d cap=%d, want %d", len(rec), cap(rec), recSize)
				}
				idx := int(want[0]) + seen
				if !bytes.Equal(rec, recs[idx]) {
					t.Fatalf("ForEachRangeUint32(%d) item %d mismatch", k, seen)
				}
				seen++
				return true
			})
			if uint64(seen) != want[1]-want[0] {
				t.Fatalf("ForEachRangeUint32(%d) visited %d, want %d", k, seen, want[1]-want[0])
			}
		}

		// Early stop in ForEachRangeUint32.
		stopped := 0
		r.ForEachRangeUint32(42, func(rec []byte) bool {
			stopped++
			return stopped < 2
		})
		if stopped != 2 {
			t.Fatalf("ForEachRangeUint32 early stop visited %d, want 2", stopped)
		}
		// Nil callback is a safe no-op.
		r.ForEachRangeUint32(42, nil)
	})
}

func TestUint64LEUniqueAndDuplicateLookups(t *testing.T) {
	path := filepath.Join(t.TempDir(), "u64_dup.vrec")
	const recSize, keyOff = 24, 8
	keys := []uint64{
		0,
		1,
		1 << 32,
		1 << 32,
		1 << 32,
		(1 << 48) + 7,
		math.MaxUint64 - 1,
		math.MaxUint64,
		math.MaxUint64,
	}
	cfg := Config{
		RecordSize: recSize,
		KeyOffset:  keyOff,
		KeyLen:     8,
		SchemaTag:  0x6401,
		Flags:      KeyOrderUint64LE | FlagAllowDuplicateKeys,
	}
	recs := make([][]byte, len(keys))
	if err := WriteFile(path, cfg, func(w *Writer) error {
		for i, k := range keys {
			recs[i] = makeUint64Record(recSize, keyOff, k, uint32(i+1))
			if err := w.Append(recs[i]); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}

	r, err := Open(path, WithExpectedSchemaTag(cfg.SchemaTag))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = r.Close() }()

	if err := r.VerifyOrder(); err != nil {
		t.Fatalf("VerifyOrder: %v", err)
	}

	dst := make([]byte, recSize)
	if s, e := r.RangeUint64(1 << 32); s != 2 || e != 5 {
		t.Fatalf("RangeUint64(1<<32) = [%d,%d), want [2,5)", s, e)
	}
	if !r.FindUint64(1<<32, dst) || !bytes.Equal(dst, recs[2]) {
		t.Fatal("FindUint64(1<<32) did not return first match")
	}
	if s, e := r.RangeUint64(math.MaxUint64); s != 7 || e != 9 {
		t.Fatalf("RangeUint64(MaxUint64) = [%d,%d), want [7,9)", s, e)
	}
	if s, e := r.RangeUint64(2); s != 0 || e != 0 {
		t.Fatalf("RangeUint64(2) = [%d,%d), want (0,0)", s, e)
	}
	var kb [8]byte
	binary.LittleEndian.PutUint64(kb[:], 1<<32)
	if s, e := r.RangeBytes(kb[:]); s != 2 || e != 5 {
		t.Fatalf("RangeBytes(u64 1<<32) = [%d,%d), want [2,5)", s, e)
	}
	var visited int
	r.ForEachRangeUint64(1<<32, func(rec []byte) bool {
		if !bytes.Equal(rec, recs[2+visited]) {
			t.Fatalf("ForEachRangeUint64 mismatch at %d", visited)
		}
		visited++
		return true
	})
	if visited != 3 {
		t.Fatalf("ForEachRangeUint64 visited %d, want 3", visited)
	}
	// Wrong typed mode fails closed.
	if s, e := r.RangeUint32(0); s != 0 || e != 0 {
		t.Fatalf("RangeUint32 on u64 file = (%d,%d)", s, e)
	}
}

func TestBytesLexicographicLookups(t *testing.T) {
	path := filepath.Join(t.TempDir(), "bytes_dup.vrec")
	const recSize, keyOff, keyLen = 28, 4, 8
	keys := [][]byte{
		[]byte("alpha001"),
		[]byte("alpha001"),
		[]byte("alpha002"),
		[]byte("beta0001"),
		[]byte("beta0001"),
		[]byte("beta0001"),
		[]byte("gamma999"),
	}
	cfg := Config{
		RecordSize: recSize,
		KeyOffset:  keyOff,
		KeyLen:     keyLen,
		SchemaTag:  0xB7E5,
		Flags:      KeyOrderBytes | FlagAllowDuplicateKeys,
	}
	recs := make([][]byte, len(keys))
	if err := WriteFile(path, cfg, func(w *Writer) error {
		for i, k := range keys {
			recs[i] = makeBytesRecord(recSize, keyOff, k, byte(i+1))
			if err := w.Append(recs[i]); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}

	r, err := Open(path)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = r.Close() }()

	if err := r.VerifyOrder(); err != nil {
		t.Fatalf("VerifyOrder: %v", err)
	}

	dst := make([]byte, recSize)
	if s, e := r.RangeBytes([]byte("alpha001")); s != 0 || e != 2 {
		t.Fatalf("RangeBytes(alpha001) = [%d,%d), want [0,2)", s, e)
	}
	if s, e := r.RangeBytes([]byte("beta0001")); s != 3 || e != 6 {
		t.Fatalf("RangeBytes(beta0001) = [%d,%d), want [3,6)", s, e)
	}
	if !r.FindBytes([]byte("beta0001"), dst) || !bytes.Equal(dst, recs[3]) {
		t.Fatal("FindBytes(beta0001) mismatch")
	}
	if s, e := r.RangeBytes([]byte("alpha000")); s != 0 || e != 0 {
		t.Fatalf("RangeBytes(alpha000) = (%d,%d), want (0,0)", s, e)
	}
	if s, e := r.RangeBytes([]byte("zzz99999")); s != 0 || e != 0 {
		t.Fatalf("RangeBytes(zzz99999) = (%d,%d), want (0,0)", s, e)
	}
	// Wrong key length fails closed.
	if r.FindBytes([]byte("short"), dst) {
		t.Fatal("FindBytes accepted short key")
	}

	var visited int
	r.ForEachRangeBytes([]byte("beta0001"), func(rec []byte) bool {
		if !bytes.Equal(rec, recs[3+visited]) {
			t.Fatalf("ForEachRangeBytes mismatch at %d", visited)
		}
		visited++
		return true
	})
	if visited != 3 {
		t.Fatalf("ForEachRangeBytes visited %d, want 3", visited)
	}
}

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
	if _, err := storeio.CheckMmapSizeLimit(limit386+1, limit386); !errors.Is(mapStoreIOErr(err), ErrTooLarge) {
		t.Fatalf("mapped storeio ErrTooLarge = %v, want recfile.ErrTooLarge", mapStoreIOErr(err))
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

func TestConcurrentReadsAndCloseSafety(t *testing.T) {
	path := filepath.Join(t.TempDir(), "concurrent.vrec")
	const recSize, keyOff = 16, 0
	const n = 256
	cfg := Config{
		RecordSize: recSize,
		KeyOffset:  keyOff,
		KeyLen:     4,
		SchemaTag:  0xCC01,
		Flags:      KeyOrderUint32LE | FlagAllowDuplicateKeys,
	}
	if err := WriteFile(path, cfg, func(w *Writer) error {
		for i := range n {
			if err := w.Append(makeUint32Record(recSize, keyOff, uint32(i/4), uint32(i))); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}

	r, err := Open(path)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}

	const workers = 8
	var wg sync.WaitGroup
	startCh := make(chan struct{})
	for w := range workers {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			<-startCh
			dst := make([]byte, recSize)
			var kb [4]byte
			for iter := range 400 {
				idx := uint64((id*37 + iter) % n)
				key := uint32(idx / 4)
				binary.LittleEndian.PutUint32(kb[:], key)
				_ = r.At(idx, dst)
				_ = r.FindUint32(key, dst)
				_, _ = r.RangeUint32(key)
				_ = r.FindBytes(kb[:], dst)
				_, _ = r.RangeBytes(kb[:])
				r.ForEachRangeUint32(key, func(rec []byte) bool {
					return len(rec) == recSize
				})
				if iter%50 == 0 {
					_ = r.VerifyChecksum()
				}
			}
		}(w)
	}
	// Concurrent idempotent Close calls racing with active readers.
	for range 3 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-startCh
			if err := r.Close(); err != nil {
				t.Errorf("Close: %v", err)
			}
		}()
	}
	close(startCh)
	wg.Wait()

	if !r.Closed() {
		t.Fatal("Reader.Closed() = false after Close")
	}
	// Post-close calls must all fail closed cleanly.
	dst := make([]byte, recSize)
	if r.At(0, dst) {
		t.Fatal("post-close At returned true")
	}
	if sl, ok := r.AtSlice(0); ok || sl != nil {
		t.Fatalf("post-close AtSlice = (%v, %v)", sl, ok)
	}
	if r.FindUint32(0, dst) || r.FindUint64(0, dst) || r.FindBytes([]byte{0, 0, 0, 0}, dst) {
		t.Fatal("post-close Find* returned true")
	}
	if s, e := r.RangeUint32(0); s != 0 || e != 0 {
		t.Fatalf("post-close RangeUint32 = (%d, %d)", s, e)
	}
	if s, e := r.RangeBytes([]byte{0, 0, 0, 0}); s != 0 || e != 0 {
		t.Fatalf("post-close RangeBytes = (%d, %d)", s, e)
	}
	visited := 0
	r.ForEachRangeUint32(0, func([]byte) bool { visited++; return true })
	if visited != 0 {
		t.Fatalf("post-close ForEachRangeUint32 visited %d", visited)
	}
	if err := r.VerifyChecksum(); !errors.Is(err, ErrClosed) {
		t.Fatalf("post-close VerifyChecksum err = %v, want ErrClosed", err)
	}
	if err := r.VerifyOrder(); !errors.Is(err, ErrClosed) {
		t.Fatalf("post-close VerifyOrder err = %v, want ErrClosed", err)
	}
	if err := r.WithFaultGuard(func() error { return nil }); !errors.Is(err, ErrClosed) {
		t.Fatalf("post-close WithFaultGuard err = %v, want ErrClosed", err)
	}

	// Nil Reader safety.
	var nilR *Reader
	if !nilR.Closed() || nilR.Count() != 0 || nilR.RecordSize() != 0 || nilR.Close() != nil {
		t.Fatal("nil Reader basic methods behaved unexpectedly")
	}
	if nilR.Header() != (Header{}) {
		t.Fatal("nil Reader Header() not zero")
	}
	if nilR.At(0, dst) || nilR.FindUint32(0, dst) || nilR.FindUint64(0, dst) || nilR.FindBytes([]byte{0}, dst) {
		t.Fatal("nil Reader read returned true")
	}
	if err := nilR.VerifyChecksum(); !errors.Is(err, ErrClosed) {
		t.Fatalf("nil Reader VerifyChecksum err = %v, want ErrClosed", err)
	}
	if err := nilR.WithFaultGuard(nil); !errors.Is(err, ErrClosed) {
		t.Fatalf("nil Reader WithFaultGuard err = %v, want ErrClosed", err)
	}
}

func TestMultiFlushStreamingAndAdditionalEdgeCases(t *testing.T) {
	dir := t.TempDir()

	// 1. Multi-flush streaming write (> 256 KiB writerIOBufSize): 12,000 * 32 B = 384 KiB.
	const n = 12000
	const recSize = 32
	largePath := filepath.Join(dir, "large.vrec")
	cfg := Config{
		RecordSize: recSize,
		KeyOffset:  8,
		KeyLen:     8,
		SchemaTag:  0x57EA11,
		Flags:      KeyOrderUint64LE,
	}
	if err := WriteFile(largePath, cfg, func(w *Writer) error {
		rec := make([]byte, recSize)
		for i := range n {
			k := uint64(i)*3 + 10
			binary.LittleEndian.PutUint64(rec[0:8], uint64(i))
			binary.LittleEndian.PutUint64(rec[8:16], k)
			binary.LittleEndian.PutUint64(rec[16:24], k^0xA5A5A5A5A5A5A5A5)
			binary.LittleEndian.PutUint64(rec[24:32], uint64(i)*7)
			if err := w.Append(rec); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatalf("WriteFile large: %v", err)
	}

	// Open with WithPanicOnFault(false) to exercise unguarded open & verification paths.
	r, err := Open(largePath, WithExpectedSchemaTag(cfg.SchemaTag), WithPanicOnFault(false))
	if err != nil {
		t.Fatalf("Open large: %v", err)
	}
	defer func() { _ = r.Close() }()

	if r.Count() != n {
		t.Fatalf("Count = %d, want %d", r.Count(), n)
	}
	if err := r.VerifyChecksum(); err != nil {
		t.Fatalf("VerifyChecksum (panicOnFault=false): %v", err)
	}
	if err := r.VerifyOrder(); err != nil {
		t.Fatalf("VerifyOrder (panicOnFault=false): %v", err)
	}
	if err := r.WithFaultGuard(nil); err != nil {
		t.Fatalf("WithFaultGuard(nil) = %v, want nil", err)
	}

	dst := make([]byte, recSize)
	for _, i := range []uint64{0, 1, n / 2, n - 2, n - 1} {
		k := i*3 + 10
		if !r.FindUint64(k, dst) {
			t.Fatalf("FindUint64(%d) failed", k)
		}
		if gotOrd := binary.LittleEndian.Uint64(dst[0:8]); gotOrd != i {
			t.Fatalf("FindUint64(%d) ord=%d, want %d", k, gotOrd, i)
		}
		s, e := r.RangeUint64(k)
		if s != i || e != i+1 {
			t.Fatalf("RangeUint64(%d) = [%d,%d), want [%d,%d)", k, s, e, i, i+1)
		}
	}
	// Misses above max key, below min key, and in gaps.
	for _, miss := range []uint64{0, 9, 11, uint64(n)*3 + 100, math.MaxUint64} {
		if r.FindUint64(miss, dst) {
			t.Fatalf("FindUint64(%d) unexpectedly hit", miss)
		}
		if s, e := r.RangeUint64(miss); s != 0 || e != 0 {
			t.Fatalf("RangeUint64(%d) = (%d,%d), want (0,0)", miss, s, e)
		}
		visited := 0
		r.ForEachRangeUint64(miss, func([]byte) bool { visited++; return true })
		if visited != 0 {
			t.Fatalf("ForEachRangeUint64(%d) visited %d", miss, visited)
		}
	}

	// 2. Strict duplicate rejection for uint64 and bytes Writers, plus nil Writer safety.
	if err := WriteFile(filepath.Join(dir, "u64_strict.vrec"), Config{
		RecordSize: 16, KeyOffset: 0, KeyLen: 8, Flags: KeyOrderUint64LE,
	}, func(w *Writer) error {
		if err := w.Append(makeUint64Record(16, 0, 5, 1)); err != nil {
			return err
		}
		return w.Append(makeUint64Record(16, 0, 5, 2))
	}); !errors.Is(err, ErrUnsortedKey) {
		t.Fatalf("strict u64 dup err = %v, want ErrUnsortedKey", err)
	}
	if err := WriteFile(filepath.Join(dir, "bytes_strict.vrec"), Config{
		RecordSize: 8, KeyOffset: 0, KeyLen: 4, Flags: KeyOrderBytes,
	}, func(w *Writer) error {
		if err := w.Append(makeBytesRecord(8, 0, []byte("abcd"), 1)); err != nil {
			return err
		}
		return w.Append(makeBytesRecord(8, 0, []byte("abcd"), 2))
	}); !errors.Is(err, ErrUnsortedKey) {
		t.Fatalf("strict bytes dup err = %v, want ErrUnsortedKey", err)
	}
	var nilW *Writer
	if nilW.Count() != 0 || nilW.Abort() != nil || !errors.Is(nilW.Append(nil), ErrWriterClosed) || !errors.Is(nilW.Finalize(), ErrWriterClosed) {
		t.Fatal("nil Writer behaved unexpectedly")
	}

	// 3. VerifyOrder catches out-of-order and disallowed duplicate records for uint64 and bytes.
	badU64 := buildFuzzSeed(
		Config{RecordSize: 16, KeyOffset: 0, KeyLen: 8, Flags: KeyOrderUint64LE},
		[][]byte{makeUint64Record(16, 0, 10, 1), makeUint64Record(16, 0, 10, 2)},
	)
	rBadU64, err := OpenBytes(badU64)
	if err != nil {
		t.Fatalf("OpenBytes badU64: %v", err)
	}
	if err := rBadU64.VerifyOrder(); !errors.Is(err, ErrUnsortedKey) {
		t.Fatalf("VerifyOrder strict u64 dup = %v, want ErrUnsortedKey", err)
	}
	_ = rBadU64.Close()

	badU64Dec := buildFuzzSeed(
		Config{RecordSize: 16, KeyOffset: 0, KeyLen: 8, Flags: KeyOrderUint64LE | FlagAllowDuplicateKeys},
		[][]byte{makeUint64Record(16, 0, 10, 1), makeUint64Record(16, 0, 9, 2)},
	)
	rBadU64Dec, err := OpenBytes(badU64Dec)
	if err != nil {
		t.Fatalf("OpenBytes badU64Dec: %v", err)
	}
	if err := rBadU64Dec.VerifyOrder(); !errors.Is(err, ErrUnsortedKey) {
		t.Fatalf("VerifyOrder dup u64 dec = %v, want ErrUnsortedKey", err)
	}
	_ = rBadU64Dec.Close()

	badBytes := buildFuzzSeed(
		Config{RecordSize: 8, KeyOffset: 0, KeyLen: 4, Flags: KeyOrderBytes},
		[][]byte{makeBytesRecord(8, 0, []byte("bbbb"), 1), makeBytesRecord(8, 0, []byte("bbbb"), 2)},
	)
	rBadBytes, err := OpenBytes(badBytes)
	if err != nil {
		t.Fatalf("OpenBytes badBytes: %v", err)
	}
	if err := rBadBytes.VerifyOrder(); !errors.Is(err, ErrUnsortedKey) {
		t.Fatalf("VerifyOrder strict bytes dup = %v, want ErrUnsortedKey", err)
	}
	_ = rBadBytes.Close()

	badBytesDec := buildFuzzSeed(
		Config{RecordSize: 8, KeyOffset: 0, KeyLen: 4, Flags: KeyOrderBytes | FlagAllowDuplicateKeys},
		[][]byte{makeBytesRecord(8, 0, []byte("bbbb"), 1), makeBytesRecord(8, 0, []byte("aaaa"), 2)},
	)
	rBadBytesDec, err := OpenBytes(badBytesDec)
	if err != nil {
		t.Fatalf("OpenBytes badBytesDec: %v", err)
	}
	if err := rBadBytesDec.VerifyOrder(); !errors.Is(err, ErrUnsortedKey) {
		t.Fatalf("VerifyOrder dup bytes dec = %v, want ErrUnsortedKey", err)
	}
	_ = rBadBytesDec.Close()

	// 4. EncodeHeader zero-magic default and overflow check.
	var hdrBuf [HeaderSize]byte
	if err := EncodeHeader(hdrBuf[:], Header{RecordSize: 8, Count: 1}); err != nil {
		t.Fatalf("EncodeHeader zero magic default: %v", err)
	}
	if string(hdrBuf[:8]) != Magic {
		t.Fatalf("EncodeHeader default magic = %q, want %q", hdrBuf[:8], Magic)
	}
	if err := EncodeHeader(hdrBuf[:], Header{RecordSize: 16, Count: math.MaxUint64}); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("EncodeHeader overflow err = %v, want ErrCorrupt", err)
	}
}
