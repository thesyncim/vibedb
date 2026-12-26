package storeio

import (
	"bytes"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"testing"

	"github.com/pierrec/lz4/v4"
	"github.com/thesyncim/vibedb/internal/alloctest"
)

func makeStructuredJSONEntries(n int, delta bool) []RecoveryBatchEntry {
	entries := make([]RecoveryBatchEntry, n)
	for i := 0; i < n; i++ {
		idx := i
		if delta && i%3 == 0 {
			idx = i / 2
		}
		key := fmt.Appendf(nil, "tenant/alpha/accounts/%08d", idx)
		if i%17 == 16 {
			entries[i] = RecoveryBatchEntry{Kind: recoveryRecordKindDelete, Key: key}
		} else {
			val := fmt.Appendf(nil,
				`{"id":%d,"tenant":"alpha","plan":"enterprise","status":"active","score":%d,"region":"us-east-1","email":"user%06d@example.com"}`,
				idx, (idx*97)%10000, idx,
			)
			entries[i] = RecoveryBatchEntry{Kind: recoveryRecordKindPut, Key: key, Value: val}
		}
	}
	return entries
}

func assertEntriesEqual(t *testing.T, got, want []RecoveryBatchEntry) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("entry count got %d want %d", len(got), len(want))
	}
	for i := range want {
		if got[i].Kind != want[i].Kind ||
			!bytes.Equal(got[i].Key, want[i].Key) ||
			!bytes.Equal(got[i].Value, want[i].Value) {
			t.Fatalf("entry %d mismatch:\n got=(%d,%q,%q)\nwant=(%d,%q,%q)",
				i, got[i].Kind, got[i].Key, got[i].Value,
				want[i].Kind, want[i].Key, want[i].Value)
		}
	}
}

func TestVJW1JournalRoundTripCompressionAndFallback(t *testing.T) {
	// 1. Atomic batch (128 structured JSON rows) compresses >= 3x.
	rj, path := createTestJournal(t, 256*RecoveryJournalMinSectorSize)
	entries := makeStructuredJSONEntries(128, false)
	rawPadded := RecoveryBatchRecordPaddedSize(RecoveryJournalMinSectorSize, entries)
	seq, err := rj.AppendBatch(2, entries)
	if err != nil || seq != 1 {
		t.Fatalf("AppendBatch seq=%d err=%v", seq, err)
	}
	compPadded := int(rj.Cursor())
	if compPadded*3 > rawPadded {
		t.Fatalf("expected >= 3x WAL compression: compressed=%d uncompressed=%d", compPadded, rawPadded)
	}
	t.Logf("atomic 128-row JSON batch: raw=%d B -> VJW1=%d B (%.2fx smaller)",
		rawPadded, compPadded, float64(rawPadded)/float64(compPadded))

	// Check raw wire kind on disk is RecoveryRecordKindCompressedBatch.
	hdr := make([]byte, 32)
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.ReadAt(hdr, recoveryJournalRegionStart); err != nil {
		_ = f.Close()
		t.Fatal(err)
	}
	_ = f.Close()
	if gotKind := binary.LittleEndian.Uint16(hdr[4:6]); gotKind != RecoveryRecordKindCompressedBatch {
		t.Fatalf("on-disk wire kind=%d want %d", gotKind, RecoveryRecordKindCompressedBatch)
	}

	// Reopen and replay must surface logical RecoveryRecordKindBatch and exact bytes.
	if err := rj.Close(); err != nil {
		t.Fatal(err)
	}
	f2, err := os.OpenFile(path, os.O_RDWR, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f2.Close() }()
	reopened, err := OpenRecoveryJournal(f2)
	if err != nil {
		t.Fatalf("OpenRecoveryJournal: %v", err)
	}
	defer func() { _ = reopened.Close() }()
	if reopened.Cursor() != uint64(compPadded) {
		t.Fatalf("reopened cursor=%d want %d", reopened.Cursor(), compPadded)
	}
	var replayed []RecoveryRecord
	if err := reopened.Replay(0, func(rec RecoveryRecord) error {
		cp := make([]RecoveryBatchEntry, len(rec.Entries))
		for i, e := range rec.Entries {
			cp[i] = RecoveryBatchEntry{Kind: e.Kind, Key: bytes.Clone(e.Key), Value: bytes.Clone(e.Value)}
		}
		rec.Entries = cp
		replayed = append(replayed, rec)
		return nil
	}); err != nil {
		t.Fatalf("Replay: %v", err)
	}
	if len(replayed) != 1 || replayed[0].Kind != RecoveryRecordKindBatch || replayed[0].Generation != 2 {
		t.Fatalf("unexpected replayed records: %+v", replayed)
	}
	assertEntriesEqual(t, replayed[0].Entries, entries)

	// 2. Delta batch (128 consecutive-gen rows, repeated/unsorted keys) compresses cleanly.
	rjD, pathD := createTestJournal(t, 256*RecoveryJournalMinSectorSize)
	deltaEntries := makeStructuredJSONEntries(128, true)
	rawDeltaPadded := RecoveryBatchRecordPaddedSize(RecoveryJournalMinSectorSize, deltaEntries)
	if _, err := rjD.AppendDeltaBatch(129, deltaEntries); err != nil {
		t.Fatalf("AppendDeltaBatch: %v", err)
	}
	compDeltaPadded := int(rjD.Cursor())
	if compDeltaPadded >= rawDeltaPadded {
		t.Fatalf("expected delta compression: comp=%d raw=%d", compDeltaPadded, rawDeltaPadded)
	}
	fD, err := os.Open(pathD)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := fD.ReadAt(hdr, recoveryJournalRegionStart); err != nil {
		_ = fD.Close()
		t.Fatal(err)
	}
	_ = fD.Close()
	if gotKind := binary.LittleEndian.Uint16(hdr[4:6]); gotKind != RecoveryRecordKindCompressedDeltaBatch {
		t.Fatalf("delta on-disk wire kind=%d want %d", gotKind, RecoveryRecordKindCompressedDeltaBatch)
	}
	var gotDelta []RecoveryBatchEntry
	if err := rjD.Replay(0, func(rec RecoveryRecord) error {
		if rec.Kind != RecoveryRecordKindDeltaBatch || rec.Generation != 129 {
			t.Fatalf("unexpected delta rec kind=%d gen=%d", rec.Kind, rec.Generation)
		}
		gotDelta = make([]RecoveryBatchEntry, len(rec.Entries))
		for i, e := range rec.Entries {
			gotDelta[i] = RecoveryBatchEntry{Kind: e.Kind, Key: bytes.Clone(e.Key), Value: bytes.Clone(e.Value)}
		}
		return nil
	}); err != nil {
		t.Fatalf("delta Replay: %v", err)
	}
	assertEntriesEqual(t, gotDelta, deltaEntries)
	_ = rjD.Close()

	// 3. Stamped puts round-trip cleanly.
	rjS, _ := createTestJournal(t, 64*RecoveryJournalMinSectorSize)
	defer func() { _ = rjS.Close() }()
	stamped := make([]RecoveryBatchEntry, 32)
	for i := range stamped {
		val, err := AppendRecoveryStampedValue(nil, RowStamp{Wall: int64(1000 + i), Logical: int32(i)},
			fmt.Appendf(nil, `{"tenant":"acme","kind":"event","seq":%d,"payload":"repeated-json-payload-text"}`, i))
		if err != nil {
			t.Fatal(err)
		}
		stamped[i] = RecoveryBatchEntry{
			Kind:  RecoveryRecordKindStampedPut,
			Key:   fmt.Appendf(nil, "stamped/key/%06d", i),
			Value: val,
		}
	}
	if _, err := rjS.AppendBatch(2, stamped); err != nil {
		t.Fatalf("stamped AppendBatch: %v", err)
	}
	var gotStamped []RecoveryBatchEntry
	if err := rjS.Replay(0, func(rec RecoveryRecord) error {
		gotStamped = make([]RecoveryBatchEntry, len(rec.Entries))
		for i, e := range rec.Entries {
			gotStamped[i] = RecoveryBatchEntry{Kind: e.Kind, Key: bytes.Clone(e.Key), Value: bytes.Clone(e.Value)}
		}
		return nil
	}); err != nil {
		t.Fatalf("stamped Replay: %v", err)
	}
	assertEntriesEqual(t, gotStamped, stamped)

	// 4. Tiny 1-row batch and incompressible random batch fall back to uncompressed kind 3.
	rjF, pathF := createTestJournal(t, 64*RecoveryJournalMinSectorSize)
	defer func() { _ = rjF.Close() }()
	tiny := []RecoveryBatchEntry{{Kind: recoveryRecordKindPut, Key: []byte("k"), Value: []byte(`{"a":1}`)}}
	if _, err := rjF.AppendBatch(2, tiny); err != nil {
		t.Fatal(err)
	}
	fF, err := os.Open(pathF)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := fF.ReadAt(hdr, recoveryJournalRegionStart); err != nil {
		_ = fF.Close()
		t.Fatal(err)
	}
	if gotKind := binary.LittleEndian.Uint16(hdr[4:6]); gotKind != RecoveryRecordKindBatch {
		t.Fatalf("tiny fallback wire kind=%d want %d", gotKind, RecoveryRecordKindBatch)
	}
	randOff := int64(recoveryJournalRegionStart) + int64(rjF.Cursor())
	randEntries := make([]RecoveryBatchEntry, 4)
	for i := range randEntries {
		buf := make([]byte, 256)
		if _, err := rand.Read(buf); err != nil {
			t.Fatal(err)
		}
		randEntries[i] = RecoveryBatchEntry{
			Kind:  recoveryRecordKindPut,
			Key:   fmt.Appendf(nil, "rnd-%d", i),
			Value: buf,
		}
	}
	if _, err := rjF.AppendBatch(3, randEntries); err != nil {
		_ = fF.Close()
		t.Fatal(err)
	}
	if _, err := fF.ReadAt(hdr, randOff); err != nil {
		_ = fF.Close()
		t.Fatal(err)
	}
	_ = fF.Close()
	if gotKind := binary.LittleEndian.Uint16(hdr[4:6]); gotKind != RecoveryRecordKindBatch {
		t.Fatalf("incompressible fallback wire kind=%d want %d", gotKind, RecoveryRecordKindBatch)
	}
}

func resignVJW(rec []byte) {
	bodyEnd := RecoveryJournalRecordPrefixSize + int(binary.LittleEndian.Uint32(rec[28:32]))
	cs := PageChecksum(rec[:bodyEnd])
	binary.LittleEndian.PutUint32(rec[bodyEnd:bodyEnd+4], cs)
	binary.LittleEndian.PutUint32(rec[bodyEnd+4:bodyEnd+8], ^cs)
}

func TestVJW1JournalFailClosedCorruptionAndTornTail(t *testing.T) {
	rj, path := createTestJournal(t, 64*RecoveryJournalMinSectorSize)
	entries := makeStructuredJSONEntries(64, false)
	if _, err := rj.AppendBatch(2, entries); err != nil {
		t.Fatal(err)
	}
	recLen := int(rj.Cursor())
	if err := rj.Close(); err != nil {
		t.Fatal(err)
	}
	orig := make([]byte, recLen)
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.ReadAt(orig, recoveryJournalRegionStart); err != nil {
		_ = f.Close()
		t.Fatal(err)
	}
	_ = f.Close()

	// Torn tail (truncated record): truncatable tail error, not hard semantic error.
	if _, _, err := DecodeRecoveryRecord(orig[:recLen/2], RecoveryJournalMinSectorSize, 1); !errors.Is(err, errRecoveryJournalTruncatableTail) {
		t.Fatalf("torn tail err=%v, want truncatable tail", err)
	}
	// Bit-flip without CRC resign: truncatable tail.
	badCRC := bytes.Clone(orig)
	badCRC[RecoveryJournalRecordPrefixSize+vjwBatchHeaderSize+2] ^= 0xff
	if _, _, err := DecodeRecoveryRecord(badCRC, RecoveryJournalMinSectorSize, 1); !errors.Is(err, errRecoveryJournalTruncatableTail) {
		t.Fatalf("bad crc err=%v, want truncatable tail", err)
	}

	// Checksum-valid semantic corruptions MUST fail closed (NOT truncatable tail).
	cases := []struct {
		name   string
		mutate func(b []byte)
	}{
		{"bad_vjw1_magic", func(b []byte) {
			binary.LittleEndian.PutUint32(b[32:36], 0xdeadbeef)
		}},
		{"nonzero_flags", func(b []byte) {
			binary.LittleEndian.PutUint32(b[44:48], 1)
		}},
		{"raw_len_zero", func(b []byte) {
			binary.LittleEndian.PutUint32(b[36:40], 0)
		}},
		{"raw_len_over_cap", func(b []byte) {
			binary.LittleEndian.PutUint32(b[36:40], uint32(RecoveryJournalMaxCapacityBytes+1))
		}},
		{"arena_len_mismatch", func(b []byte) {
			cur := binary.LittleEndian.Uint32(b[40:44])
			binary.LittleEndian.PutUint32(b[40:44], cur+1)
		}},
		{"entry_count_zero", func(b []byte) {
			binary.LittleEndian.PutUint32(b[24:28], 0)
		}},
		{"entry_count_overruns_raw", func(b []byte) {
			binary.LittleEndian.PutUint32(b[24:28], 999999)
		}},
		{"delta_gen_lt_count", func(b []byte) {
			binary.LittleEndian.PutUint16(b[4:6], RecoveryRecordKindCompressedDeltaBatch)
			binary.LittleEndian.PutUint64(b[16:24], 1)
		}},
		{"corrupt_lz4_stream", func(b []byte) {
			b[32+vjwBatchHeaderSize+1] ^= 0x55
		}},
		{"nonzero_reserved", func(b []byte) {
			b[6] = 1
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			mut := bytes.Clone(orig)
			tc.mutate(mut)
			resignVJW(mut)
			_, _, err := DecodeRecoveryRecord(mut, RecoveryJournalMinSectorSize, 1)
			if !errors.Is(err, ErrRecoveryJournalRecord) || errors.Is(err, errRecoveryJournalTruncatableTail) {
				t.Fatalf("%s: err=%v, want hard ErrRecoveryJournalRecord", tc.name, err)
			}
		})
	}
}

func TestVJW1JournalZeroAllocs(t *testing.T) {
	rj, _ := createTestJournal(t, 256*RecoveryJournalMinSectorSize)
	defer func() { _ = rj.Close() }()
	entries := makeStructuredJSONEntries(64, false)
	plan, err := rj.PrepareBatch(entries)
	if err != nil {
		t.Fatal(err)
	}
	// Warm append + replay once so pooled lz4.Compressor and scratch slabs settle.
	if _, err := rj.AppendPreparedBatch(2, entries, plan); err != nil {
		t.Fatal(err)
	}
	if err := rj.Replay(0, func(rec RecoveryRecord) error {
		if len(rec.Entries) != len(entries) {
			t.Fatalf("entries=%d", len(rec.Entries))
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	gen := uint64(2)
	if allocs := testing.AllocsPerRun(50, func() {
		if err := rj.Recycle(gen, false); err != nil {
			t.Fatal(err)
		}
		gen++
		if _, err := rj.AppendPreparedBatch(gen, entries, plan); err != nil {
			t.Fatal(err)
		}
	}); allocs != 0 {
		t.Fatalf("warm VJW1 AppendPreparedBatch allocated %.2f allocs/run", allocs)
	}

	if allocs := testing.AllocsPerRun(50, func() {
		if err := rj.Replay(0, func(rec RecoveryRecord) error {
			if len(rec.Entries) != len(entries) {
				t.Fatalf("entries=%d", len(rec.Entries))
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}); allocs != 0 {
		t.Fatalf("warm VJW1 Replay allocated %.2f allocs/run", allocs)
	}
}

func TestVJWCompressorCacheSurvivesGCAndBoundsCap(t *testing.T) {
	DrainVJWCompressorCache()
	t.Cleanup(DrainVJWCompressorCache)

	// Push more than vjwCompressorCacheCap instances; only the cap may be retained.
	ptrs := make([]*lz4.Compressor, vjwCompressorCacheCap+3)
	for i := range ptrs {
		ptrs[i] = new(lz4.Compressor)
		putVJWCompressor(ptrs[i])
	}
	retained := 0
	for i := range vjwCompressorSlots {
		if vjwCompressorSlots[i].Load() != nil {
			retained++
		}
	}
	if retained != vjwCompressorCacheCap {
		t.Fatalf("retained %d compressors, want cap %d", retained, vjwCompressorCacheCap)
	}

	// Must survive multiple GC cycles even under low GOGC.
	runtime.GC()
	runtime.GC()
	got := getVJWCompressor()
	found := false
	for i := range vjwCompressorCacheCap {
		if got == ptrs[i] {
			found = true
			break
		}
	}
	if !found {
		t.Fatal("cached compressor was dropped across GC")
	}
	putVJWCompressor(got)

	if a := alloctest.PerRun(500, func() {
		c := getVJWCompressor()
		putVJWCompressor(c)
	}); a != 0 {
		t.Fatalf("warm get/put compressor allocs = %.2f, want 0", a)
	}

	DrainVJWCompressorCache()
	for i := range vjwCompressorSlots {
		if vjwCompressorSlots[i].Load() != nil {
			t.Fatalf("slot %d still populated after DrainVJWCompressorCache", i)
		}
	}
}

func FuzzVJW1JournalDecode(f *testing.F) {
	entries := makeStructuredJSONEntries(8, false)
	plan, ok := prepareRecoveryBatch(RecoveryJournalMinSectorSize, entries)
	if !ok {
		f.Fatal("prepareRecoveryBatch failed")
	}
	body, _, _, compPadded, ok := encodeVJWBatchBody(entries, RecoveryJournalMinSectorSize, plan.padded, nil, nil)
	if ok {
		buf := make([]byte, compPadded)
		if _, err := encodeRecoveryCompressedBatchRecord(
			buf, RecoveryJournalMinSectorSize, RecoveryRecordKindCompressedBatch,
			1, 1, uint32(len(entries)), body, compPadded,
		); err == nil {
			f.Add(body)
		}
	}
	f.Fuzz(func(t *testing.T, vjwBody []byte) {
		if len(vjwBody) > 64<<10 {
			return
		}
		padded, ok := checkedRecoveryPadRaw(
			RecoveryJournalMinSectorSize,
			uint64(RecoveryJournalRecordPrefixSize)+uint64(len(vjwBody))+uint64(RecoveryJournalRecordTrailerSize),
		)
		if !ok {
			return
		}
		rec := make([]byte, padded)
		binary.LittleEndian.PutUint32(rec[0:4], recoveryRecordMagic)
		binary.LittleEndian.PutUint16(rec[4:6], RecoveryRecordKindCompressedBatch)
		binary.LittleEndian.PutUint64(rec[8:16], 1)
		binary.LittleEndian.PutUint64(rec[16:24], 1)
		binary.LittleEndian.PutUint32(rec[24:28], 8)
		binary.LittleEndian.PutUint32(rec[28:32], uint32(len(vjwBody)))
		copy(rec[32:], vjwBody)
		resignVJW(rec)
		_, _, _ = DecodeRecoveryRecord(rec, RecoveryJournalMinSectorSize, 1)
	})
}

func BenchmarkVJW1Journal(b *testing.B) {
	entries := makeStructuredJSONEntries(128, false)
	plan, ok := prepareRecoveryBatch(RecoveryJournalMinSectorSize, entries)
	if !ok {
		b.Fatal("prepareRecoveryBatch failed")
	}
	rawPadded := plan.padded

	b.Run("uncompressed_encode", func(b *testing.B) {
		dst := make([]byte, rawPadded)
		rec := RecoveryRecord{Sequence: 1, Generation: 1, Kind: recoveryRecordKindBatch, Entries: entries}
		b.ReportMetric(float64(rawPadded), "wal-B/batch")
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if _, err := encodeRecoveryBatchRecordPrepared(dst, RecoveryJournalMinSectorSize, rec, plan); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("vjw1_encode", func(b *testing.B) {
		dst := make([]byte, rawPadded)
		var rawSc, compSc []byte
		var compPadded int
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			var body []byte
			var ok bool
			body, rawSc, compSc, compPadded, ok = encodeVJWBatchBody(entries, RecoveryJournalMinSectorSize, rawPadded, rawSc, compSc)
			if !ok {
				b.Fatal("expected compression")
			}
			if _, err := encodeRecoveryCompressedBatchRecord(dst, RecoveryJournalMinSectorSize, RecoveryRecordKindCompressedBatch, 1, 1, uint32(len(entries)), body, compPadded); err != nil {
				b.Fatal(err)
			}
		}
		b.ReportMetric(float64(compPadded), "wal-B/batch")
		b.ReportMetric(float64(rawPadded)/float64(compPadded), "ratio-x")
	})

	dir := b.TempDir()
	path := filepath.Join(dir, "replay.vjw")
	file, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		b.Fatal(err)
	}
	defer func() { _ = file.Close() }()
	hdr := RecoveryJournalHeader{
		Format:         RecoveryJournalFormat,
		PageSize:       4096,
		SectorSize:     RecoveryJournalMinSectorSize,
		BaseGeneration: 1,
		BaseSequence:   0,
		Capacity:       256 * RecoveryJournalMinSectorSize,
		StoreID:        [16]byte{1},
		JournalID:      [16]byte{2},
	}
	rj, err := CreateRecoveryJournal(file, hdr)
	if err != nil {
		b.Fatal(err)
	}
	defer func() { _ = rj.Close() }()
	if _, err := rj.AppendBatch(2, entries); err != nil {
		b.Fatal(err)
	}
	compPadded := int(rj.Cursor())
	b.Run("vjw1_replay_file", func(b *testing.B) {
		b.ReportMetric(float64(compPadded), "wal-B/batch")
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if err := rj.Replay(0, func(rec RecoveryRecord) error {
				if len(rec.Entries) != len(entries) {
					b.Fatal("bad entries")
				}
				return nil
			}); err != nil {
				b.Fatal(err)
			}
		}
	})
}
