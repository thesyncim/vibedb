package storeio

import (
	"bytes"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/pierrec/lz4/v4"
	"github.com/thesyncim/vibecodec/vjw1"
	"github.com/thesyncim/vibedb-ext/alloctest"
)

func encodeVJWBatchBody(
	entries []RecoveryBatchEntry,
	sectorSize uint32,
	uncompressedPadded int,
	rawScratch []byte,
	compScratch []byte,
) (payload []byte, outRaw []byte, outComp []byte, compressedPadded int, ok bool) {
	if len(entries) < vjwBatchMinCompressEntries ||
		uncompressedPadded <= int(sectorSize) ||
		uncompressedPadded < vjwBatchMinCompressBytes {
		return nil, rawScratch, compScratch, 0, false
	}
	if cap(rawScratch) < uncompressedPadded {
		rawScratch = make([]byte, 0, uncompressedPadded)
	}
	raw := rawScratch[:0]
	var prevKey []byte
	var arenaLen uint64
	for i := range entries {
		e := entries[i]
		if len(e.Key) == 0 || e.Kind > 255 {
			return nil, raw, compScratch, 0, false
		}
		shared := 0
		if i > 0 {
			shared = vjw1.CommonPrefix(prevKey, e.Key)
		}
		suffix := e.Key[shared:]
		if shared > 0 {
			nextArena, addOK := checkedSizeAdd(arenaLen, uint64(len(e.Key)), RecoveryJournalMaxCapacityBytes)
			if !addOK {
				return nil, raw, compScratch, 0, false
			}
			arenaLen = nextArena
		}
		raw = append(raw, byte(e.Kind))
		raw = vjw1.AppendVarint(raw, uint64(shared))
		raw = vjw1.AppendVarint(raw, uint64(len(suffix)))
		raw = vjw1.AppendVarint(raw, uint64(len(e.Value)))
		raw = append(raw, suffix...)
		raw = append(raw, e.Value...)
		if uint64(len(raw)) > RecoveryJournalMaxCapacityBytes {
			return nil, raw, compScratch, 0, false
		}
		prevKey = e.Key
	}
	rawLen := len(raw)
	if rawLen == 0 || rawLen <= vjwBatchHeaderSize {
		return nil, raw, compScratch, 0, false
	}
	bound := lz4.CompressBlockBound(rawLen)
	if bound <= 0 {
		return nil, raw, compScratch, 0, false
	}
	needComp := vjwBatchHeaderSize + bound
	if cap(compScratch) < needComp {
		compScratch = make([]byte, needComp)
	}
	comp := compScratch[:needComp]
	var compressor lz4.Compressor
	n, err := compressor.CompressBlock(raw, comp[vjwBatchHeaderSize:])
	if err != nil || n <= 0 || n >= rawLen {
		return nil, raw, compScratch, 0, false
	}
	bodyLen := vjwBatchHeaderSize + n
	padded, padOK := checkedRecoveryPadRaw(
		sectorSize,
		uint64(RecoveryJournalRecordPrefixSize)+uint64(bodyLen)+uint64(RecoveryJournalRecordTrailerSize),
	)
	if !padOK || padded >= uncompressedPadded {
		return nil, raw, compScratch, 0, false
	}
	binary.LittleEndian.PutUint32(comp[0:4], vjw1.BatchMagic)
	binary.LittleEndian.PutUint32(comp[4:8], uint32(rawLen))
	binary.LittleEndian.PutUint32(comp[8:12], uint32(arenaLen))
	binary.LittleEndian.PutUint32(comp[12:16], 0)
	return comp[:bodyLen], raw, compScratch, padded, true
}

func encodeRecoveryCompressedBatchRecord(
	dst []byte,
	sectorSize uint32,
	wireKind uint16,
	sequence uint64,
	generation uint64,
	entryCount uint32,
	vjwBody []byte,
	padded int,
) (int, error) {
	if len(dst) < padded {
		return 0, ErrInvalidWrite
	}
	buf := dst[:padded]
	writeRecoveryRecordPrefix(buf, wireKind, sequence, generation, entryCount, uint32(len(vjwBody)))
	bodyEnd := RecoveryJournalRecordPrefixSize + len(vjwBody)
	copy(buf[RecoveryJournalRecordPrefixSize:bodyEnd], vjwBody)
	checksum := vjw1.Checksum(buf[:bodyEnd])
	writeRecoveryRecordTrailer(buf, bodyEnd, generation, checksum)
	return padded, nil
}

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

	// Check raw wire kind on disk is recoveryRecordKindCompressedBatch.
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
	if gotKind := binary.LittleEndian.Uint16(hdr[4:6]); gotKind != recoveryRecordKindCompressedBatch {
		t.Fatalf("on-disk wire kind=%d want %d", gotKind, recoveryRecordKindCompressedBatch)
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
	if gotKind := binary.LittleEndian.Uint16(hdr[4:6]); gotKind != recoveryRecordKindCompressedDeltaBatch {
		t.Fatalf("delta on-disk wire kind=%d want %d", gotKind, recoveryRecordKindCompressedDeltaBatch)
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
	if rjF.vjwCompressor != nil {
		t.Fatal("tiny batch must skip LZ4 compressor allocation")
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
			binary.LittleEndian.PutUint16(b[4:6], recoveryRecordKindCompressedDeltaBatch)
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

func TestRecoveryJournalTailSentinelAndPackedNoLZ4Probe(t *testing.T) {
	// 1. Verify trailing 8-byte epoch-inverted sentinel guard on sector-padded record.
	buf := make([]byte, RecoveryJournalMinSectorSize)
	for i := range buf {
		buf[i] = 0xAA // pre-poison scratch to prove tail beyond sentinel is untouched
	}
	rec := RecoveryRecord{
		Sequence:   1,
		Generation: 2,
		Kind:       RecoveryRecordKindPut,
		Key:        []byte("k1"),
		Value:      []byte(`{"v":"small"}`),
	}
	n, err := EncodeRecoveryRecord(buf, RecoveryJournalMinSectorSize, rec)
	if err != nil {
		t.Fatal(err)
	}
	if n != RecoveryJournalMinSectorSize {
		t.Fatalf("padded = %d, want %d", n, RecoveryJournalMinSectorSize)
	}
	bodyEnd := RecoveryJournalRecordPrefixSize + len(rec.Key) + len(rec.Value)
	crc := PageChecksum(buf[:bodyEnd])
	if gotCRC := binary.LittleEndian.Uint32(buf[bodyEnd : bodyEnd+4]); gotCRC != crc {
		t.Fatalf("crc got %x want %x", gotCRC, crc)
	}
	if gotInv := binary.LittleEndian.Uint32(buf[bodyEnd+4 : bodyEnd+8]); gotInv != ^crc {
		t.Fatalf("inv crc got %x want %x", gotInv, ^crc)
	}
	wantSentinel := ^(rec.Generation ^ (uint64(crc)<<32 | uint64(^crc)))
	gotSentinel := binary.LittleEndian.Uint64(buf[bodyEnd+8 : bodyEnd+16])
	if gotSentinel != wantSentinel {
		t.Fatalf("tail sentinel got %x want %x", gotSentinel, wantSentinel)
	}
	// Bytes past the 8-byte sentinel guard were not redundantly zero-filled.
	if buf[n-1] != 0xAA {
		t.Fatalf("expected byte past tail sentinel to remain 0xAA, got %x", buf[n-1])
	}
	// Full torn-write prefix sweep: any truncation before CRC seal fails with
	// truncatable tail; at or past CRC seal decodes whole cleanly.
	for cut := 0; cut < bodyEnd+RecoveryJournalRecordTrailerSize; cut++ {
		if _, _, err := DecodeRecoveryRecord(buf[:cut], RecoveryJournalMinSectorSize, 1); !errors.Is(err, errRecoveryJournalTruncatableTail) {
			t.Fatalf("cut=%d: err=%v, want truncatable tail", cut, err)
		}
	}
	for cut := bodyEnd + RecoveryJournalRecordTrailerSize; cut <= n; cut++ {
		got, padded, err := DecodeRecoveryRecord(buf[:cut], RecoveryJournalMinSectorSize, 1)
		if err != nil || padded != n || !bytes.Equal(got.Key, rec.Key) || !bytes.Equal(got.Value, rec.Value) {
			t.Fatalf("cut=%d: got=%+v padded=%d err=%v", cut, got, padded, err)
		}
	}

	// 2. Verify packed 8-byte journal skips LZ4 probing on small batches (< 2 KiB)
	// and replays every record cleanly including after reopen.
	path := filepath.Join(t.TempDir(), "packed.rjournal")
	file, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	rj, err := CreateRecoveryJournal(file, RecoveryJournalHeader{
		StoreID:        [16]byte{9},
		JournalID:      [16]byte{10},
		PageSize:       4096,
		SectorSize:     RecoveryJournalPackedAlignment,
		BaseGeneration: 1,
		Capacity:       64 << 10,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := rj.SetBufferedWrites(true); err != nil {
		t.Fatal(err)
	}
	small := []RecoveryBatchEntry{
		{Kind: RecoveryRecordKindPut, Key: []byte("a"), Value: []byte(`{"x":1}`)},
		{Kind: RecoveryRecordKindPut, Key: []byte("b"), Value: []byte(`{"x":2}`)},
	}
	for g := uint64(2); g <= 20; g++ {
		if _, err := rj.AppendBatch(g, small); err != nil {
			t.Fatal(err)
		}
	}
	if rj.vjwCompressor != nil {
		t.Fatal("packed small batches (< 2 KiB) must not allocate lz4.Compressor")
	}
	if err := rj.Sync(false); err != nil {
		t.Fatal(err)
	}
	// Also append an out-of-order batch and confirm it fails closed without mutating state.
	cursorBefore := rj.Cursor()
	seqBefore := rj.NextSequence()
	badOrder := []RecoveryBatchEntry{
		{Kind: RecoveryRecordKindPut, Key: []byte("z"), Value: []byte("1")},
		{Kind: RecoveryRecordKindPut, Key: []byte("a"), Value: []byte("2")},
	}
	if _, err := rj.AppendBatch(21, badOrder); !errors.Is(err, ErrInvalidWrite) {
		t.Fatalf("badOrder err = %v, want ErrInvalidWrite", err)
	}
	if rj.Cursor() != cursorBefore || rj.NextSequence() != seqBefore {
		t.Fatalf("journal state mutated after rejected batch")
	}
	if err := rj.Close(); err != nil {
		t.Fatal(err)
	}
	f2, err := os.OpenFile(path, os.O_RDWR, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	defer f2.Close()
	reopened, err := OpenRecoveryJournal(f2)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	count := 0
	if err := reopened.Replay(0, func(r RecoveryRecord) error {
		count++
		if len(r.Entries) != 2 {
			t.Fatalf("rec %d entries = %d, want 2", count, len(r.Entries))
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if count != 19 {
		t.Fatalf("replayed %d batches, want 19", count)
	}
}

func TestVJW1DirectEncodeZeroAllocsAndBufferedOversizeOrdering(t *testing.T) {
	entries := makeStructuredJSONEntries(64, false)
	plan, ok := prepareRecoveryBatch(RecoveryJournalMinSectorSize, entries)
	if !ok {
		t.Fatal("prepareRecoveryBatch failed")
	}
	dst := make([]byte, plan.padded)
	var raw []byte
	var comp *lz4.Compressor
	var compPadded int
	raw, comp, compPadded, ok = encodeVJWBatchRecordInto(
		dst, RecoveryJournalMinSectorSize, recoveryRecordKindCompressedBatch,
		1, 2, entries, plan.padded, raw, comp,
	)
	if !ok || compPadded >= plan.padded {
		t.Fatalf("direct encode failed: ok=%t comp=%d raw=%d", ok, compPadded, plan.padded)
	}
	rec, padded, err := DecodeRecoveryRecord(dst[:compPadded], RecoveryJournalMinSectorSize, 1)
	if err != nil || padded != compPadded || rec.Kind != RecoveryRecordKindBatch {
		t.Fatalf("decode direct: err=%v padded=%d want=%d kind=%d", err, padded, compPadded, rec.Kind)
	}
	assertEntriesEqual(t, rec.Entries, entries)

	if allocs := alloctest.PerRun(50, func() {
		var did bool
		raw, comp, compPadded, did = encodeVJWBatchRecordInto(
			dst, RecoveryJournalMinSectorSize, recoveryRecordKindCompressedBatch,
			1, 2, entries, plan.padded, raw, comp,
		)
		if !did {
			t.Fatal("expected compression")
		}
	}); allocs != 0 {
		t.Fatalf("warm encodeVJWBatchRecordInto allocs = %.2f, want 0", allocs)
	}

	// Verify buffered small record flushes before an oversized (>= 64 KiB) direct write.
	rj, path := createTestJournal(t, 256<<10)
	if err := rj.SetBufferedWrites(true); err != nil {
		t.Fatal(err)
	}
	if _, err := rj.Append(RecoveryRecordKindPut, 2, []byte("small"), []byte("first")); err != nil {
		t.Fatal(err)
	}
	bigVal := bytes.Repeat([]byte("X"), recoveryJournalWriteBufSize+1024)
	if _, err := rj.Append(RecoveryRecordKindPut, 3, []byte("big"), bigVal); err != nil {
		t.Fatal(err)
	}
	if err := rj.Close(); err != nil {
		t.Fatal(err)
	}
	f2, err := os.OpenFile(path, os.O_RDWR, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	defer f2.Close()
	reopened, err := OpenRecoveryJournal(f2)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	var gens []uint64
	if err := reopened.Replay(0, func(r RecoveryRecord) error {
		gens = append(gens, r.Generation)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if len(gens) != 2 || gens[0] != 2 || gens[1] != 3 {
		t.Fatalf("replayed gens = %v, want [2 3]", gens)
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
			buf, RecoveryJournalMinSectorSize, recoveryRecordKindCompressedBatch,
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
		binary.LittleEndian.PutUint16(rec[4:6], recoveryRecordKindCompressedBatch)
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
			if _, err := encodeRecoveryCompressedBatchRecord(dst, RecoveryJournalMinSectorSize, recoveryRecordKindCompressedBatch, 1, 1, uint32(len(entries)), body, compPadded); err != nil {
				b.Fatal(err)
			}
		}
		b.ReportMetric(float64(compPadded), "wal-B/batch")
		b.ReportMetric(float64(rawPadded)/float64(compPadded), "ratio-x")
	})
	b.Run("vjw1_encode_direct", func(b *testing.B) {
		dst := make([]byte, rawPadded)
		var rawSc []byte
		var comp *lz4.Compressor
		var compPadded int
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			var ok bool
			rawSc, comp, compPadded, ok = encodeVJWBatchRecordInto(
				dst, RecoveryJournalMinSectorSize, recoveryRecordKindCompressedBatch,
				1, 1, entries, rawPadded, rawSc, comp,
			)
			if !ok {
				b.Fatal("expected direct compression")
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
