package storeio

import (
	"bytes"
	"fmt"
	"testing"
)

func fillFF(b []byte) {
	for i := range b {
		b[i] = 0xff
	}
}

func TestStoreioAllZeroParity(t *testing.T) {
	var buf [65]byte
	for n := range len(buf) {
		slice := buf[:n]
		if !allZero(slice) {
			t.Fatalf("allZero len=%d want true", n)
		}
		for pos := range n {
			slice[pos] = 0x5a
			if allZero(slice) {
				t.Fatalf("allZero len=%d pos=%d want false", n, pos)
			}
			slice[pos] = 0
		}
	}
}

func TestWALSOTADirtyBufferParity(t *testing.T) {
	const sector = RecoveryJournalMinSectorSize

	// EncodeRecoveryRecord into dirty buffer.
	val := bytes.Repeat([]byte("v"), 300)
	key := []byte("dirty-key")
	rec := RecoveryRecord{Sequence: 1, Generation: 2, Kind: RecoveryRecordKindPut, Key: key, Value: val}
	buf := make([]byte, 8192)
	fillFF(buf)
	n, err := EncodeRecoveryRecord(buf, sector, rec)
	if err != nil {
		t.Fatal(err)
	}
	if _, gotN, derr := DecodeRecoveryRecord(buf[:n], sector, 1); derr != nil || gotN != n {
		t.Fatalf("DecodeRecoveryRecord: gotN=%d want=%d err=%v", gotN, n, derr)
	}

	// encodeRecoveryBatchRecordPrepared into dirty buffer.
	entries := []RecoveryBatchEntry{
		{Kind: RecoveryRecordKindPut, Key: []byte("k1"), Value: val},
		{Kind: RecoveryRecordKindDelete, Key: []byte("k2")},
	}
	plan, ok := prepareRecoveryBatch(sector, entries)
	if !ok {
		t.Fatal("prepareRecoveryBatch failed")
	}
	fillFF(buf)
	batchRec := RecoveryRecord{Sequence: 2, Generation: 3, Kind: recoveryRecordKindBatch, Entries: entries}
	bn, err := encodeRecoveryBatchRecordPrepared(buf, sector, batchRec, plan)
	if err != nil {
		t.Fatal(err)
	}
	if _, gotN, derr := DecodeRecoveryRecord(buf[:bn], sector, 2); derr != nil || gotN != bn {
		t.Fatalf("DecodeRecoveryRecord(batch): gotN=%d want=%d err=%v", gotN, bn, derr)
	}

	// encodeRecoveryConditionalBatchRecordPrepared into dirty buffer.
	cplan, ok := prepareRecoveryConditionalBatch(sector, entries)
	if !ok {
		t.Fatal("prepareRecoveryConditionalBatch failed")
	}
	fillFF(buf)
	crec := RecoveryRecord{
		Sequence: 3, Generation: 4, Kind: recoveryRecordKindConditionalBatch,
		Conditional: RecoveryConditionalHeader{MarkerID: [16]byte{1}, MarkerEpoch: 1, TxnID: 7},
		Entries:     entries,
	}
	cn, err := encodeRecoveryConditionalBatchRecordPrepared(buf, sector, crec, cplan)
	if err != nil {
		t.Fatal(err)
	}
	if _, gotN, derr := DecodeRecoveryRecord(buf[:cn], sector, 3); derr != nil || gotN != cn {
		t.Fatalf("DecodeRecoveryRecord(cond): gotN=%d want=%d err=%v", gotN, cn, derr)
	}

	// encodeTxnDecisionRecord into dirty buffer.
	targets := []TxnTableRef{{StoreID: [16]byte{1}, JournalID: [16]byte{2}, PreparedGeneration: 5}}
	fillFF(buf)
	dn, err := encodeTxnDecisionRecord(buf, 1, 9, targets)
	if err != nil {
		t.Fatal(err)
	}
	if _, gotN, derr := decodeTxnMarkerRecord(buf[:dn], 1); derr != nil || gotN != dn {
		t.Fatalf("decodeTxnMarkerRecord(decision): gotN=%d want=%d err=%v", gotN, dn, derr)
	}

	// encodeTxnRetirementRecord into dirty buffer.
	fillFF(buf)
	rn, err := encodeTxnRetirementRecord(buf, 2, [16]byte{3})
	if err != nil {
		t.Fatal(err)
	}
	if _, gotN, derr := decodeTxnMarkerRecord(buf[:rn], 2); derr != nil || gotN != rn {
		t.Fatalf("decodeTxnMarkerRecord(retire): gotN=%d want=%d err=%v", gotN, rn, derr)
	}

	// EncodeMaterializationJournal into dirty buffer.
	fixture := newMaterializationJournalFixture(t, 42)
	slot := make([]byte, MaterializationJournalSize)
	fillFF(slot)
	if _, err := EncodeMaterializationJournal(slot, fixture.header, fixture.targets, fixture.patches); err != nil {
		t.Fatal(err)
	}
	if _, err := OpenMaterializationJournal(slot); err != nil {
		t.Fatalf("OpenMaterializationJournal(dirty): %v", err)
	}
}

func TestWALSOTAZeroAllocs(t *testing.T) {
	const sector = RecoveryJournalMinSectorSize
	val := make([]byte, 4096)
	key := []byte("wal-key")
	rec := RecoveryRecord{Sequence: 1, Generation: 2, Kind: RecoveryRecordKindPut, Key: key, Value: val}
	entries := make([]RecoveryBatchEntry, 16)
	smallVal := make([]byte, 256)
	for i := range entries {
		entries[i] = RecoveryBatchEntry{Kind: RecoveryRecordKindPut, Key: []byte(fmt.Sprintf("wal-key-%02d", i)), Value: smallVal}
	}
	plan, ok := prepareRecoveryBatch(sector, entries)
	if !ok {
		t.Fatal("prepareRecoveryBatch failed")
	}
	batchRec := RecoveryRecord{Sequence: 1, Generation: 2, Kind: recoveryRecordKindBatch, Entries: entries}
	dst := make([]byte, 16<<10)
	targets := []TxnTableRef{{StoreID: [16]byte{1}, JournalID: [16]byte{2}, PreparedGeneration: 5}}
	fixture := newMaterializationJournalFixture(t, 77)
	slot := make([]byte, MaterializationJournalSize)

	if a := testing.AllocsPerRun(100, func() {
		if _, err := EncodeRecoveryRecord(dst, sector, rec); err != nil {
			panic(err)
		}
		if _, err := encodeRecoveryBatchRecordPrepared(dst, sector, batchRec, plan); err != nil {
			panic(err)
		}
		if _, err := encodeTxnDecisionRecord(dst, 1, 9, targets); err != nil {
			panic(err)
		}
		if _, err := encodeTxnRetirementRecord(dst, 2, [16]byte{3}); err != nil {
			panic(err)
		}
		if _, err := EncodeMaterializationJournal(slot, fixture.header, fixture.targets, fixture.patches); err != nil {
			panic(err)
		}
		if _, err := OpenMaterializationJournal(slot); err != nil {
			panic(err)
		}
	}); a != 0 {
		t.Fatalf("WAL hot paths allocated %v times warm, want 0", a)
	}
}

func BenchmarkStoreioAllZero4K(b *testing.B) {
	buf := make([]byte, 4096)
	b.ResetTimer()
	for range b.N {
		if !allZero(buf) {
			b.Fatal("expected zero")
		}
	}
}

func BenchmarkEncodeRecoveryRecord4K(b *testing.B) {
	val := make([]byte, 4096)
	key := []byte("wal-key")
	rec := RecoveryRecord{Sequence: 1, Generation: 2, Kind: RecoveryRecordKindPut, Key: key, Value: val}
	dst := make([]byte, 8192)
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		if _, err := EncodeRecoveryRecord(dst, RecoveryJournalMinSectorSize, rec); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkEncodeRecoveryBatch16x256(b *testing.B) {
	entries := make([]RecoveryBatchEntry, 16)
	val := make([]byte, 256)
	for i := range entries {
		entries[i] = RecoveryBatchEntry{Kind: RecoveryRecordKindPut, Key: []byte(fmt.Sprintf("wal-key-%02d", i)), Value: val}
	}
	plan, ok := prepareRecoveryBatch(RecoveryJournalMinSectorSize, entries)
	if !ok {
		b.Fatal("prepareRecoveryBatch failed")
	}
	rec := RecoveryRecord{Sequence: 1, Generation: 2, Kind: recoveryRecordKindBatch, Entries: entries}
	dst := make([]byte, 16<<10)
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		if _, err := encodeRecoveryBatchRecordPrepared(dst, RecoveryJournalMinSectorSize, rec, plan); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkEncodeTxnDecision16(b *testing.B) {
	targets := make([]TxnTableRef, 16)
	for i := range targets {
		targets[i] = TxnTableRef{StoreID: [16]byte{byte(i + 1)}, JournalID: [16]byte{byte(i + 10)}, PreparedGeneration: uint64(i + 1)}
	}
	dst := make([]byte, 4096)
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		if _, err := encodeTxnDecisionRecord(dst, 1, 9, targets); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkMaterializationUpdateZeroes4K(b *testing.B) {
	var sink uint32
	b.ResetTimer()
	for range b.N {
		sink = materializationUpdateZeroes(sink, 4096)
	}
	materializationJournalBenchmarkChecksum = uint64(sink)
}
