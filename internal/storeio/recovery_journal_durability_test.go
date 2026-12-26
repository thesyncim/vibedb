package storeio

import (
	"encoding/binary"
	"errors"
	"io"
	"os"
	"path/filepath"
	"syscall"
	"testing"
)

func TestRecoveryConditionalRejectsFieldDeltaEntry(t *testing.T) {
	fieldVal, err := AppendRecoveryFieldDeltaValue(nil, RecoveryFieldDeltaOpAddInt64, 5, []byte(`"count":`))
	if err != nil {
		t.Fatalf("AppendRecoveryFieldDeltaValue: %v", err)
	}
	entries := []RecoveryBatchEntry{{
		Kind:  RecoveryRecordKindFieldDelta,
		Key:   []byte("k1"),
		Value: fieldVal,
	}}

	// Adaptive journal starts at 64 KiB; rejecting FieldDelta must happen in
	// PrepareConditionalBatch / FitsConditionalBatch / AppendConditionalBatch
	// before any growth sync or cursor advancement.
	path := filepath.Join(t.TempDir(), "cond.rjournal")
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	rj, err := CreateAdaptiveRecoveryJournal(f, RecoveryJournalHeader{
		StoreID:         [16]byte{1},
		JournalID:       [16]byte{2},
		PageSize:        4096,
		SectorSize:      RecoveryJournalMinSectorSize,
		BaseGeneration:  1,
		InitialCapacity: 4096,
		MaxCapacity:     64 << 10,
	})
	if err != nil {
		t.Fatalf("CreateAdaptiveRecoveryJournal: %v", err)
	}
	defer rj.Close()

	if _, err := rj.PrepareConditionalBatch(entries); !errors.Is(err, ErrInvalidWrite) {
		t.Fatalf("PrepareConditionalBatch(field_delta) = %v, want ErrInvalidWrite", err)
	}
	if rj.FitsConditionalBatch(entries) {
		t.Fatal("FitsConditionalBatch accepted field_delta entry")
	}
	markerID := [16]byte{7}
	if _, err := rj.AppendConditionalBatch(2, markerID, 1, 1, entries); !errors.Is(err, ErrInvalidWrite) {
		t.Fatalf("AppendConditionalBatch(field_delta) = %v, want ErrInvalidWrite", err)
	}
	if rj.Cursor() != 0 || rj.NextSequence() != 1 || rj.Capacity() != 4096 {
		t.Fatalf("rejected conditional batch mutated journal: cursor=%d seq=%d cap=%d",
			rj.Cursor(), rj.NextSequence(), rj.Capacity())
	}

	// A checksum-authenticated conditional batch carrying a FieldDelta entry on
	// disk must fail closed as a hard semantic error, never truncate silently.
	entryHdrLen := RecoveryBatchEntryHeaderSize
	bodyLen := RecoveryConditionalHeaderSize + entryHdrLen + len(entries[0].Key) + len(entries[0].Value)
	rawLen := RecoveryJournalRecordPrefixSize + bodyLen + RecoveryJournalRecordTrailerSize
	padded, ok := checkedRecoveryPadRaw(RecoveryJournalMinSectorSize, uint64(rawLen))
	if !ok {
		t.Fatal("checkedRecoveryPadRaw failed")
	}
	buf := make([]byte, padded)
	writeRecoveryRecordPrefix(buf, recoveryRecordKindConditionalBatch, 1, 2, 1, uint32(bodyLen))
	cur := RecoveryJournalRecordPrefixSize
	encodeRecoveryConditionalHeader(buf[cur:cur+RecoveryConditionalHeaderSize], RecoveryConditionalHeader{
		MarkerID: markerID, MarkerEpoch: 1, TxnID: 1,
	})
	cur += RecoveryConditionalHeaderSize
	binary.LittleEndian.PutUint16(buf[cur:cur+2], RecoveryRecordKindFieldDelta)
	binary.LittleEndian.PutUint32(buf[cur+4:cur+8], uint32(len(entries[0].Key)))
	binary.LittleEndian.PutUint32(buf[cur+8:cur+12], uint32(len(entries[0].Value)))
	cur += entryHdrLen
	cur += copy(buf[cur:], entries[0].Key)
	cur += copy(buf[cur:], entries[0].Value)
	checksum := PageChecksum(buf[:cur])
	writeRecoveryRecordTrailer(buf, cur, 2, checksum)

	if _, _, err := DecodeRecoveryRecord(buf, RecoveryJournalMinSectorSize, 1); !errors.Is(err, ErrRecoveryJournalRecord) ||
		errors.Is(err, errRecoveryJournalTruncatableTail) {
		t.Fatalf("DecodeRecoveryRecord(conditional field_delta) = %v, want hard ErrRecoveryJournalRecord", err)
	}
}

func TestRecoveryJournalStickyWriteBufErrAllPaths(t *testing.T) {
	rj, _ := createTestJournal(t, 1<<20)
	defer rj.Close()
	if err := rj.SetBufferedWrites(true); err != nil {
		t.Fatalf("SetBufferedWrites(true): %v", err)
	}
	if _, err := rj.Append(RecoveryRecordKindPut, 2, []byte("k1"), []byte("v1")); err != nil {
		t.Fatalf("Append(1): %v", err)
	}
	origWrite := rj.writeAt
	rj.writeAt = func(p []byte, _ int64) (int, error) { return len(p) - 1, nil }
	if err := rj.Flush(); !errors.Is(err, io.ErrShortWrite) {
		t.Fatalf("Flush = %v, want io.ErrShortWrite", err)
	}
	rj.writeAt = origWrite

	for _, tc := range []struct {
		name string
		fn   func() error
	}{
		{"Flush", func() error { return rj.Flush() }},
		{"Sync(true)", func() error { return rj.Sync(true) }},
		{"Sync(false)", func() error { return rj.Sync(false) }},
		{"SetBufferedWrites(false)", func() error { return rj.SetBufferedWrites(false) }},
		{"GrowCapacity", func() error { return rj.GrowCapacity(2<<20, false) }},
		{"Replay", func() error { return rj.Replay(1, func(RecoveryRecord) error { return nil }) }},
		{"Append", func() error { _, err := rj.Append(RecoveryRecordKindPut, 3, []byte("k2"), []byte("v2")); return err }},
	} {
		if err := tc.fn(); !errors.Is(err, io.ErrShortWrite) {
			t.Fatalf("%s after short-write flush = %v, want io.ErrShortWrite", tc.name, err)
		}
	}

	// Verify ENOSPC during ShrinkCapacity also fails closed without mutating capacity.
	if err := rj.Recycle(2, false); err != nil {
		t.Fatalf("Recycle(2): %v", err)
	}
	if _, err := rj.Append(RecoveryRecordKindPut, 3, []byte("k3"), []byte("v3")); err != nil {
		t.Fatalf("Append(3): %v", err)
	}
	rj.writeAt = func([]byte, int64) (int, error) { return 0, syscall.ENOSPC }
	if err := rj.Flush(); !errors.Is(err, syscall.ENOSPC) {
		t.Fatalf("Flush(ENOSPC) = %v, want ENOSPC", err)
	}
	rj.writeAt = origWrite
	if err := rj.Sync(true); !errors.Is(err, syscall.ENOSPC) {
		t.Fatalf("Sync after ENOSPC = %v, want ENOSPC", err)
	}
}
