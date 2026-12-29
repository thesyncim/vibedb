package storeio

import (
	"bytes"
	"errors"
	"testing"
)

// TestRecoveryStampedPutEntryRoundTrip writes stamped puts beside plain puts
// and deletes in atomic and delta batches, decodes them, and checks each
// stamp and value. Malformed stamped values are refused on write and, when
// forced past the writer, on read.
func TestRecoveryStampedPutEntryRoundTrip(t *testing.T) {
	stamp := RowStamp{Wall: 1_766_300_000_000_000_000, Logical: 7}
	stamped, err := AppendRecoveryStampedValue(nil, stamp, []byte(`{"v":1}`))
	if err != nil {
		t.Fatal(err)
	}
	entries := []RecoveryBatchEntry{
		{Kind: RecoveryRecordKindPut, Key: []byte("a"), Value: []byte(`{"v":0}`)},
		{Kind: RecoveryRecordKindStampedPut, Key: []byte("b"), Value: stamped},
		{Kind: RecoveryRecordKindDelete, Key: []byte("c")},
	}
	for _, kind := range []uint16{RecoveryRecordKindBatch, RecoveryRecordKindDeltaBatch} {
		plan, ok := prepareRecoveryBatchForKind(kind, RecoveryJournalMinSectorSize, entries)
		if !ok {
			t.Fatalf("kind %d: plan refused stamped entries", kind)
		}
		buf := make([]byte, plan.PaddedSize())
		rec := RecoveryRecord{Kind: kind, Sequence: 1, Generation: 3, Entries: entries}
		if _, err := encodeRecoveryBatchRecordPrepared(buf, RecoveryJournalMinSectorSize, rec, plan); err != nil {
			t.Fatalf("kind %d: encode: %v", kind, err)
		}
		got, _, err := DecodeRecoveryRecord(buf, RecoveryJournalMinSectorSize, 1)
		if err != nil {
			t.Fatalf("kind %d: decode: %v", kind, err)
		}
		gotStamp, value, ok := got.Entries[1].StampedValue()
		if !ok || gotStamp.Wall != stamp.Wall || gotStamp.Logical != stamp.Logical || !bytes.Equal(value, []byte(`{"v":1}`)) {
			t.Fatalf("kind %d: stamped entry = %+v %q %v", kind, gotStamp, value, ok)
		}
		if _, _, ok := got.Entries[0].StampedValue(); ok {
			t.Fatalf("kind %d: a plain put reads as stamped", kind)
		}
	}

	if _, err := AppendRecoveryStampedValue(nil, RowStamp{}, []byte("x")); !errors.Is(err, ErrInvalidWrite) {
		t.Fatalf("zero stamp: err=%v", err)
	}
	if _, err := AppendRecoveryStampedValue(nil, stamp, nil); !errors.Is(err, ErrInvalidWrite) {
		t.Fatalf("empty value: err=%v", err)
	}
	bad := []RecoveryBatchEntry{{Kind: RecoveryRecordKindStampedPut, Key: []byte("b"), Value: stamped[:RecoveryStampBytes]}}
	if _, ok := prepareRecoveryBatchForKind(RecoveryRecordKindBatch, RecoveryJournalMinSectorSize, bad); ok {
		t.Fatal("plan accepted a stamped entry without a value")
	}

	// Force a zero stamp past the writer: the reader refuses the record.
	forged := bytes.Clone(stamped)
	clear(forged[:RecoveryStampBytes])
	forgedEntries := []RecoveryBatchEntry{{Kind: RecoveryRecordKindPut, Key: []byte("b"), Value: forged}}
	plan, ok := prepareRecoveryBatchForKind(RecoveryRecordKindBatch, RecoveryJournalMinSectorSize, forgedEntries)
	if !ok {
		t.Fatal("plan refused a plain put")
	}
	buf := make([]byte, plan.PaddedSize())
	if _, err := encodeRecoveryBatchRecordPrepared(buf, RecoveryJournalMinSectorSize,
		RecoveryRecord{Kind: RecoveryRecordKindBatch, Sequence: 1, Generation: 3, Entries: forgedEntries}, plan); err != nil {
		t.Fatal(err)
	}
	// Rewrite the entry kind to stamped and reseal the checksum.
	entryAt := RecoveryJournalRecordPrefixSize
	buf[entryAt] = byte(RecoveryRecordKindStampedPut)
	end := RecoveryJournalRecordPrefixSize + RecoveryBatchEntryHeaderSize + 1 + len(forged)
	checksum := PageChecksum(buf[:end])
	buf[end], buf[end+1], buf[end+2], buf[end+3] = byte(checksum), byte(checksum>>8), byte(checksum>>16), byte(checksum>>24)
	inv := ^checksum
	buf[end+4], buf[end+5], buf[end+6], buf[end+7] = byte(inv), byte(inv>>8), byte(inv>>16), byte(inv>>24)
	if _, _, err := DecodeRecoveryRecord(buf, RecoveryJournalMinSectorSize, 1); err == nil {
		t.Fatal("decode accepted a stamped entry with a zero stamp")
	} else if !bytes.Contains([]byte(err.Error()), []byte("stamped batch entry value")) {
		t.Fatalf("forged stamp refused for another reason: %v", err)
	}
}
