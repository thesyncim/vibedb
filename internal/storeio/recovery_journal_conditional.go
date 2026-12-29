package storeio

import (
	"encoding/binary"
	"fmt"
)

// Conditional batch records (kind 4) are the prepare half of a multi-table
// commit. On the wire they reuse the kind-3 batch envelope and entry grammar —
// one sequence, one generation, one CRC32C plus complement, sector-padded —
// with a 32-byte conditional header prefixed to the entry body:
//
//	MarkerID    [16]byte
//	MarkerEpoch uint64
//	TxnID       uint64
//
// The single CRC covers the 32-byte envelope, the conditional header, and every
// framed entry. This package decodes and surfaces (MarkerID, MarkerEpoch,
// TxnID, batch); skipping, applying, or failing closed is the durable layer's
// decision. Torn-tail truncation, strict sequence validation, and recycle
// behavior are inherited from the ordinary journal manager unchanged.
//
// Kind 4 is the authenticated grammar discriminator. The current journal
// container admits it alongside ordinary atomic and delta records, while its
// body remains restricted to put, delete, and stamped-put entries.

func recoveryConditionalHeaderValid(h RecoveryConditionalHeader) bool {
	return h.MarkerID != ([16]byte{}) && h.MarkerEpoch != 0 && h.TxnID != 0
}

func encodeRecoveryConditionalHeader(dst []byte, h RecoveryConditionalHeader) {
	copy(dst[0:16], h.MarkerID[:])
	binary.LittleEndian.PutUint64(dst[16:24], h.MarkerEpoch)
	binary.LittleEndian.PutUint64(dst[24:32], h.TxnID)
}

func decodeRecoveryConditionalHeader(src []byte) (RecoveryConditionalHeader, bool) {
	if len(src) < RecoveryConditionalHeaderSize {
		return RecoveryConditionalHeader{}, false
	}
	var h RecoveryConditionalHeader
	copy(h.MarkerID[:], src[0:16])
	h.MarkerEpoch = binary.LittleEndian.Uint64(src[16:24])
	h.TxnID = binary.LittleEndian.Uint64(src[24:32])
	if !recoveryConditionalHeaderValid(h) {
		return RecoveryConditionalHeader{}, false
	}
	return h, true
}

func checkedRecoveryConditionalBatchBodyLen(
	entries []RecoveryBatchEntry,
) (uint64, bool) {
	entriesBody, ok := checkedRecoveryBatchEntriesAndBodyLen(
		recoveryRecordKindConditionalBatch, entries,
	)
	if !ok {
		return 0, false
	}
	return checkedSizeAdd(
		RecoveryConditionalHeaderSize, entriesBody, uint64(^uint32(0)),
	)
}

func prepareRecoveryConditionalBatch(
	sectorSize uint32, entries []RecoveryBatchEntry,
) (RecoveryBatchPlan, bool) {
	body, ok := checkedRecoveryConditionalBatchBodyLen(entries)
	if !ok {
		return RecoveryBatchPlan{}, false
	}
	return buildRecoveryBatchPlan(recoveryRecordKindConditionalBatch, sectorSize, len(entries), body)
}

func encodeRecoveryConditionalBatchRecordPrepared(
	dst []byte, sectorSize uint32, rec RecoveryRecord,
	plan RecoveryBatchPlan,
) (int, error) {
	return encodeRecoveryBatchFrame(dst, sectorSize, rec, plan, true)
}

// decodeRecoveryConditionalBatchRecord validates one kind-4 record at the start
// of src. Framing, checksum, and sequence failures are truncatable; a
// checksum-authenticated semantic failure (zero conditional identity, illegal
// entry kind, body mismatch) is hard.
func decodeRecoveryConditionalBatchRecord(
	src []byte, sectorSize uint32, expectedSequence uint64, scratch []RecoveryBatchEntry, discard bool,
) (RecoveryRecord, int, error) {
	return decodeRecoveryBatchFrame(
		src, sectorSize, expectedSequence, recoveryRecordKindConditionalBatch, scratch, discard, true,
	)
}

// RecoveryConditionalBatchRecordPaddedSize returns the on-disk byte cost of one
// conditional batch record carrying entries, padded to the sector granule.
// Unrepresentable inputs saturate at the largest int, matching
// RecoveryBatchRecordPaddedSize.
func RecoveryConditionalBatchRecordPaddedSize(
	sectorSize uint32, entries []RecoveryBatchEntry,
) int {
	plan, ok := prepareRecoveryConditionalBatch(sectorSize, entries)
	if !ok {
		return maxIntValue
	}
	return plan.padded
}

// PrepareConditionalBatch validates and sizes one conditional batch without
// allocating. The opaque plan is bound to the conditional record kind; it can
// be reused for the capacity decision, append, and accounting.
func (rj *RecoveryJournal) PrepareConditionalBatch(
	entries []RecoveryBatchEntry,
) (RecoveryBatchPlan, error) {
	plan, ok := prepareRecoveryConditionalBatch(rj.header.SectorSize, entries)
	if !ok {
		return RecoveryBatchPlan{}, fmt.Errorf(
			"%w: conditional batch record length", ErrInvalidWrite,
		)
	}
	return plan, nil
}

// FitsConditionalBatch reports whether one conditional batch record carrying
// entries would fit in the remaining preallocated capacity without a recycle.
func (rj *RecoveryJournal) FitsConditionalBatch(entries []RecoveryBatchEntry) bool {
	plan, err := rj.PrepareConditionalBatch(entries)
	if err != nil {
		return false
	}
	return rj.PreparedBatchFits(plan)
}

// AppendConditionalBatch writes one kind-4 conditional batch record at the
// cursor and advances it, consuming a single sequence number. Like AppendBatch
// it never extends the file — a record that would overrun capacity returns
// ErrRecoveryJournalFull — and it does not sync: the caller issues the lane's
// sync once after the append. The group is durable, atomically, after that one
// sync. Decide-time resolution of the conditional header is not performed here.
func (rj *RecoveryJournal) AppendConditionalBatch(
	generation uint64,
	markerID [16]byte,
	markerEpoch, txnID uint64,
	entries []RecoveryBatchEntry,
) (uint64, error) {
	plan, err := rj.PrepareConditionalBatch(entries)
	if err != nil {
		return 0, err
	}
	return rj.AppendPreparedConditionalBatch(
		generation, markerID, markerEpoch, txnID, entries, plan,
	)
}

// AppendPreparedConditionalBatch appends a conditional batch using a layout
// returned by PrepareConditionalBatch. It preserves AppendConditionalBatch's
// all-or-nothing framing and cursor semantics while eliminating repeated
// entry-length scans in callers that must preflight fit.
func (rj *RecoveryJournal) AppendPreparedConditionalBatch(
	generation uint64,
	markerID [16]byte,
	markerEpoch, txnID uint64,
	entries []RecoveryBatchEntry,
	plan RecoveryBatchPlan,
) (uint64, error) {
	return rj.appendPreparedBatchWith(
		recoveryRecordKindConditionalBatch,
		generation,
		RecoveryConditionalHeader{
			MarkerID:    markerID,
			MarkerEpoch: markerEpoch,
			TxnID:       txnID,
		},
		entries,
		plan,
		true,
	)
}
