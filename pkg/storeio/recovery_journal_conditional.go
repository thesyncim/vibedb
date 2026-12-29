package storeio

import "github.com/thesyncim/vibecodec/vjw1"

func recoveryConditionalHeaderValid(h RecoveryConditionalHeader) bool {
	return h.Valid()
}

func encodeRecoveryConditionalHeader(dst []byte, h RecoveryConditionalHeader) {
	vjw1.EncodeConditionalHeader(dst, h)
}

func decodeRecoveryConditionalHeader(src []byte) (RecoveryConditionalHeader, bool) {
	return vjw1.DecodeConditionalHeader(src)
}

func prepareRecoveryConditionalBatch(sectorSize uint32, entries []RecoveryBatchEntry) (RecoveryBatchPlan, bool) {
	return prepareRecoveryBatchForKind(recoveryRecordKindConditionalBatch, sectorSize, entries)
}

func encodeRecoveryConditionalBatchRecordPrepared(dst []byte, sectorSize uint32, rec RecoveryRecord, plan RecoveryBatchPlan) (int, error) {
	return encodeRecoveryBatchFrame(dst, sectorSize, rec, plan, true)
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
	return rj.prepareBatchKind(recoveryRecordKindConditionalBatch, "conditional batch", entries)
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
