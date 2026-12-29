package storeio

import (
	"fmt"

	"github.com/thesyncim/vibecodec/vjw1"
)

func recoveryBatchEntryKindAllowed(recordKind, entryKind uint16) bool {
	return vjw1.BatchEntryKindAllowed(recordKind, entryKind)
}

func recoveryBatchEntryWellFormed(kind uint16, value []byte) bool {
	return vjw1.BatchEntryWellFormed(kind, value)
}

func checkedRecoveryBatchBodyAdd(body, keyLen, valueLen uint64) (uint64, bool) {
	const wireLimit = uint64(^uint32(0))
	if keyLen == 0 || keyLen > wireLimit || valueLen > wireLimit {
		return 0, false
	}
	next, ok := checkedSizeAdd(body, RecoveryBatchEntryHeaderSize, wireLimit)
	if ok {
		next, ok = checkedSizeAdd(next, keyLen, wireLimit)
	}
	if ok {
		next, ok = checkedSizeAdd(next, valueLen, wireLimit)
	}
	return next, ok
}

// RecoveryBatchPlan is an opaque, allocation-free sizing result for one batch
// record, backed by github.com/thesyncim/vibecodec/vjw1.BatchPlan.
type RecoveryBatchPlan struct {
	inner      vjw1.BatchPlan
	entryCount int
	padded     int
}

// PaddedSize returns the exact sector-padded bytes the prepared batch consumes.
func (p RecoveryBatchPlan) PaddedSize() int { return p.padded }

func prepareRecoveryBatch(sectorSize uint32, entries []RecoveryBatchEntry) (RecoveryBatchPlan, bool) {
	return prepareRecoveryBatchForKind(recoveryRecordKindBatch, sectorSize, entries)
}

func prepareRecoveryDeltaBatch(sectorSize uint32, entries []RecoveryBatchEntry) (RecoveryBatchPlan, bool) {
	return prepareRecoveryBatchForKind(recoveryRecordKindDeltaBatch, sectorSize, entries)
}

func prepareRecoveryBatchForKind(recordKind uint16, sectorSize uint32, entries []RecoveryBatchEntry) (RecoveryBatchPlan, bool) {
	inner, ok := vjw1.PrepareBatchForKind(recordKind, sectorSize, entries)
	if !ok {
		return RecoveryBatchPlan{}, false
	}
	return RecoveryBatchPlan{inner: inner, entryCount: len(entries), padded: inner.PaddedSize()}, true
}

func (p RecoveryBatchPlan) validFor(sectorSize uint32, entryCount int) bool {
	return p.inner.ValidFor(sectorSize, entryCount) && p.padded == p.inner.PaddedSize()
}

func (p RecoveryBatchPlan) validForKind(recordKind uint16, sectorSize uint32, entryCount int) bool {
	return p.inner.ValidForKind(recordKind, sectorSize, entryCount) && p.padded == p.inner.PaddedSize()
}

func RecoveryBatchRecordPaddedSize(sectorSize uint32, entries []RecoveryBatchEntry) int {
	return vjw1.BatchRecordPaddedSize(sectorSize, entries)
}

func RecoveryBatchRecordPaddedSizeForPayload(sectorSize uint32, entryCount, totalPayloadBytes int) int {
	return vjw1.BatchRecordPaddedSizeForPayload(sectorSize, entryCount, totalPayloadBytes)
}

func (rj *RecoveryJournal) commitAppendWindow(
	written uint64, nextFamily recoveryRecordFamily, nextDeltaEnd, nextAtomicGeneration uint64,
	nextAtomicKind uint16, nextConditional recoveryConditionalChain,
) uint64 {
	sequence := rj.nextSequence
	rj.cursor += written
	rj.nextSequence++
	rj.family, rj.deltaEndGeneration = nextFamily, nextDeltaEnd
	rj.atomicLastGeneration, rj.atomicLastKind = nextAtomicGeneration, nextAtomicKind
	rj.conditionalChain = nextConditional
	return sequence
}

func encodeRecoveryBatchFrame(dst []byte, sectorSize uint32, rec RecoveryRecord, plan RecoveryBatchPlan, withConditional bool) (int, error) {
	n, err := vjw1.EncodeBatchFrame(dst, sectorSize, rec, plan.inner, withConditional)
	return n, mapVJW1Err(err)
}

func encodeRecoveryBatchRecordPrepared(dst []byte, sectorSize uint32, rec RecoveryRecord, plan RecoveryBatchPlan) (int, error) {
	return encodeRecoveryBatchFrame(dst, sectorSize, rec, plan, false)
}

type recoveryRecordFamily = vjw1.RecordFamily

const (
	recoveryRecordFamilyEmpty  = vjw1.RecordFamilyEmpty
	recoveryRecordFamilyAtomic = vjw1.RecordFamilyAtomic
	recoveryRecordFamilyDelta  = vjw1.RecordFamilyDelta
)

type recoveryConditionalChain struct {
	inner vjw1.ConditionalChain
}

func (c recoveryConditionalChain) advance(rec RecoveryRecord) (recoveryConditionalChain, error) {
	next, err := c.inner.Advance(rec)
	if err != nil {
		return recoveryConditionalChain{}, mapVJW1Err(err)
	}
	return recoveryConditionalChain{inner: next}, nil
}

func recoveryRecordFamilyForKind(kind uint16) (recoveryRecordFamily, bool) {
	return vjw1.RecordFamilyForKind(kind)
}

func recoveryRecordBuildsAfterBase(rec RecoveryRecord, count, baseGeneration uint64) bool {
	return vjw1.RecordBuildsAfterBase(rec, count, baseGeneration)
}

func validateRecoveryRecordInWindow(
	rec RecoveryRecord, count, baseGeneration uint64, current recoveryRecordFamily,
	deltaEndGeneration, atomicLastGeneration uint64, atomicLastKind uint16,
) (recoveryRecordFamily, uint64, uint64, uint16, error) {
	f, d, a, k, err := vjw1.ValidateRecordInWindow(
		rec, count, baseGeneration, current,
		deltaEndGeneration, atomicLastGeneration, atomicLastKind,
	)
	return f, d, a, k, mapVJW1Err(err)
}

func (rj *RecoveryJournal) validateAppendRecord(rec RecoveryRecord) (recoveryRecordFamily, uint64, uint64, uint16, recoveryConditionalChain, error) {
	if err := validateRecoveryRecord(rec); err != nil {
		return recoveryRecordFamilyEmpty, 0, 0, 0, recoveryConditionalChain{}, fmt.Errorf("%w: record does not build beyond journal base", ErrInvalidWrite)
	}
	return rj.validateAppendWindow(rec)
}

func (rj *RecoveryJournal) validateAppendWindow(rec RecoveryRecord) (recoveryRecordFamily, uint64, uint64, uint16, recoveryConditionalChain, error) {
	if !recoveryRecordBuildsAfterBase(rec, uint64(len(rec.Entries)), rj.header.BaseGeneration) {
		return recoveryRecordFamilyEmpty, 0, 0, 0, recoveryConditionalChain{}, fmt.Errorf("%w: record does not build beyond journal base", ErrInvalidWrite)
	}
	next, deltaEnd, atomicLastGeneration, atomicLastKind, err := validateRecoveryRecordInWindow(
		rec, uint64(len(rec.Entries)), rj.header.BaseGeneration, rj.family, rj.deltaEndGeneration,
		rj.atomicLastGeneration, rj.atomicLastKind,
	)
	if err != nil {
		return recoveryRecordFamilyEmpty, 0, 0, 0, recoveryConditionalChain{}, fmt.Errorf("%w: invalid recovery-record window: %v", ErrInvalidWrite, err)
	}
	conditional, err := rj.conditionalChain.advance(rec)
	if err != nil {
		return recoveryRecordFamilyEmpty, 0, 0, 0, recoveryConditionalChain{}, fmt.Errorf("%w: invalid conditional chain: %v", ErrInvalidWrite, err)
	}
	return next, deltaEnd, atomicLastGeneration, atomicLastKind, conditional, nil
}

// Append writes one redo record at the cursor without syncing.
func (rj *RecoveryJournal) Append(kind uint16, generation uint64, key, value []byte) (uint64, error) {
	if rj.nextSequence == 0 {
		return 0, ErrRecoveryJournalFull
	}
	rec := RecoveryRecord{Sequence: rj.nextSequence, Generation: generation, Kind: kind, Key: key, Value: value}
	nextFamily, nextDeltaEnd, nextAtomicGeneration, nextAtomicKind, nextConditional, err := rj.validateAppendRecord(rec)
	if err != nil {
		return 0, err
	}
	padded, ok := checkedRecoveryRecordPadded(rj.header.SectorSize, len(key), len(value))
	if !ok {
		return 0, fmt.Errorf("%w: record key or value length", ErrInvalidWrite)
	}
	end, ok := checkedSizeAdd(rj.cursor, uint64(padded), ^uint64(0))
	if !ok || end > rj.capacityLimit() {
		return 0, ErrRecoveryJournalFull
	}
	if err := rj.ensureAppendCapacity(end); err != nil {
		return 0, err
	}
	offset := int64(recoveryJournalRegionStart) + int64(rj.cursor)
	if _, err := rj.writeEncoded(padded, offset, func(dst []byte) (int, error) {
		return EncodeRecoveryRecord(dst, rj.header.SectorSize, rec)
	}); err != nil {
		return 0, err
	}
	return rj.commitAppendWindow(uint64(padded), nextFamily, nextDeltaEnd, nextAtomicGeneration, nextAtomicKind, nextConditional), nil
}

// Fits reports whether a record of the given key and value lengths would fit in
// the remaining preallocated capacity without a recycle.
func (rj *RecoveryJournal) Fits(keyLen, valueLen int) bool {
	if rj.nextSequence == 0 {
		return false
	}
	padded, ok := checkedRecoveryRecordPadded(
		rj.header.SectorSize, keyLen, valueLen,
	)
	if !ok {
		return false
	}
	end, ok := checkedSizeAdd(rj.cursor, uint64(padded), ^uint64(0))
	return ok && end <= rj.capacityLimit()
}

// FitsBatch reports whether one batch record carrying entries would fit in the
// remaining preallocated capacity without a recycle.
func (rj *RecoveryJournal) FitsBatch(entries []RecoveryBatchEntry) bool {
	plan, err := rj.PrepareBatch(entries)
	if err != nil {
		return false
	}
	return rj.PreparedBatchFits(plan)
}

func (rj *RecoveryJournal) prepareBatchKind(recordKind uint16, label string, entries []RecoveryBatchEntry) (RecoveryBatchPlan, error) {
	plan, ok := prepareRecoveryBatchForKind(recordKind, rj.header.SectorSize, entries)
	if !ok {
		return RecoveryBatchPlan{}, fmt.Errorf("%w: %s record length", ErrInvalidWrite, label)
	}
	return plan, nil
}

// PrepareBatch validates and sizes one batch without allocating.
func (rj *RecoveryJournal) PrepareBatch(entries []RecoveryBatchEntry) (RecoveryBatchPlan, error) {
	return rj.prepareBatchKind(recoveryRecordKindBatch, "batch", entries)
}

// FitsDeltaBatch reports whether one consecutive-generation delta batch would
// fit in the remaining preallocated capacity without a recycle.
func (rj *RecoveryJournal) FitsDeltaBatch(entries []RecoveryBatchEntry) bool {
	plan, err := rj.PrepareDeltaBatch(entries)
	if err != nil {
		return false
	}
	return rj.PreparedBatchFits(plan)
}

// PrepareDeltaBatch validates and sizes one authenticated delta batch without
// allocating.
func (rj *RecoveryJournal) PrepareDeltaBatch(entries []RecoveryBatchEntry) (RecoveryBatchPlan, error) {
	return rj.prepareBatchKind(recoveryRecordKindDeltaBatch, "delta batch", entries)
}

func (rj *RecoveryJournal) preparedBatchEnd(plan RecoveryBatchPlan) (uint64, error) {
	if rj.nextSequence == 0 {
		return 0, ErrRecoveryJournalFull
	}
	if !plan.validFor(rj.header.SectorSize, plan.entryCount) {
		return 0, fmt.Errorf("%w: batch plan", ErrInvalidWrite)
	}
	end, ok := checkedSizeAdd(
		rj.cursor, uint64(plan.padded), ^uint64(0),
	)
	if !ok {
		return 0, ErrRecoveryJournalFull
	}
	return end, nil
}

func (rj *RecoveryJournal) PreparedBatchFitsAllocated(plan RecoveryBatchPlan) bool {
	end, err := rj.preparedBatchEnd(plan)
	return err == nil && end <= min(rj.header.Capacity, RecoveryJournalMaxCapacityBytes)
}

func (rj *RecoveryJournal) EnsureAdaptiveCapacityForBatch(plan RecoveryBatchPlan, powerSafe bool) error {
	end, err := rj.preparedBatchEnd(plan)
	if err != nil {
		return err
	}
	return rj.ensureAppendCapacityWith(end, powerSafe)
}

func (rj *RecoveryJournal) PreparedBatchFits(plan RecoveryBatchPlan) bool {
	end, err := rj.preparedBatchEnd(plan)
	return err == nil && end <= rj.capacityLimit()
}

func (rj *RecoveryJournal) AppendBatch(generation uint64, entries []RecoveryBatchEntry) (uint64, error) {
	return rj.appendBatchKind(recoveryRecordKindBatch, generation, entries)
}

func (rj *RecoveryJournal) AppendPreparedBatch(generation uint64, entries []RecoveryBatchEntry, plan RecoveryBatchPlan) (uint64, error) {
	return rj.appendPreparedBatchWith(recoveryRecordKindBatch, generation, RecoveryConditionalHeader{}, entries, plan, false)
}

func (rj *RecoveryJournal) AppendDeltaBatch(generation uint64, entries []RecoveryBatchEntry) (uint64, error) {
	return rj.appendBatchKind(recoveryRecordKindDeltaBatch, generation, entries)
}

func (rj *RecoveryJournal) AppendPreparedDeltaBatch(generation uint64, entries []RecoveryBatchEntry, plan RecoveryBatchPlan) (uint64, error) {
	return rj.appendPreparedBatchWith(recoveryRecordKindDeltaBatch, generation, RecoveryConditionalHeader{}, entries, plan, false)
}

func (rj *RecoveryJournal) appendBatchKind(recordKind uint16, generation uint64, entries []RecoveryBatchEntry) (uint64, error) {
	plan, err := rj.prepareBatchKind(recordKind, "batch", entries)
	if err != nil {
		return 0, err
	}
	return rj.appendPreparedBatchWith(recordKind, generation, RecoveryConditionalHeader{}, entries, plan, false)
}

func (rj *RecoveryJournal) appendPreparedBatchWith(
	recordKind uint16, generation uint64, conditional RecoveryConditionalHeader,
	entries []RecoveryBatchEntry, plan RecoveryBatchPlan, withConditional bool,
) (uint64, error) {
	if rj.nextSequence == 0 {
		return 0, ErrRecoveryJournalFull
	}
	if !plan.validForKind(recordKind, rj.header.SectorSize, len(entries)) {
		return 0, fmt.Errorf("%w: batch plan", ErrInvalidWrite)
	}
	end, ok := checkedSizeAdd(rj.cursor, uint64(plan.padded), ^uint64(0))
	if !ok || end > rj.capacityLimit() {
		return 0, ErrRecoveryJournalFull
	}
	rec := RecoveryRecord{Sequence: rj.nextSequence, Generation: generation, Kind: recordKind, Entries: entries, Conditional: conditional}
	nextFamily, nextDeltaEnd, nextAtomicGeneration, nextAtomicKind, nextConditional, err := rj.validateAppendWindow(rec)
	if err != nil {
		return 0, err
	}
	if err := rj.ensureAppendCapacity(end); err != nil {
		return 0, err
	}
	offset := int64(recoveryJournalRegionStart) + int64(rj.cursor)
	written, err := rj.writeEncoded(plan.padded, offset, func(dst []byte) (int, error) {
		if withConditional {
			return encodeRecoveryBatchFrame(dst, rj.header.SectorSize, rec, plan, true)
		}
		if wireKind, ok := vjwWireKindFor(recordKind); ok {
			var compPadded int
			var compressed bool
			rj.vjwRaw, rj.vjwCompressor, compPadded, compressed = encodeVJWBatchRecordInto(
				dst, rj.header.SectorSize, wireKind,
				rec.Sequence, rec.Generation, entries, plan.padded,
				rj.vjwRaw, rj.vjwCompressor,
			)
			if compressed {
				return compPadded, nil
			}
		}
		return encodeRecoveryBatchRecordPrepared(dst, rj.header.SectorSize, rec, plan)
	})
	if err != nil {
		return 0, err
	}
	return rj.commitAppendWindow(uint64(written), nextFamily, nextDeltaEnd, nextAtomicGeneration, nextAtomicKind, nextConditional), nil
}
