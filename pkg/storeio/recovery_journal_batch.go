package storeio

import (
	"bytes"
	"encoding/binary"
	"fmt"
)

func recoveryBatchEntriesAllowed(
	recordKind uint16, entries []RecoveryBatchEntry,
) bool {
	if recordKind != recoveryRecordKindBatch &&
		recordKind != recoveryRecordKindDeltaBatch &&
		recordKind != recoveryRecordKindConditionalBatch {
		return false
	}
	for i := range entries {
		if !recoveryBatchEntryKindAllowed(recordKind, entries[i].Kind) {
			return false
		}
		if recordKind != recoveryRecordKindDeltaBatch && i != 0 &&
			bytes.Compare(entries[i-1].Key, entries[i].Key) >= 0 {
			return false
		}
	}
	return true
}

func recoveryBatchEntryKindAllowed(recordKind, entryKind uint16) bool {
	switch recordKind {
	case recoveryRecordKindBatch, recoveryRecordKindDeltaBatch:
		return entryKind == recoveryRecordKindPut ||
			entryKind == recoveryRecordKindDelete ||
			entryKind == recoveryRecordKindStampedPut ||
			entryKind == recoveryRecordKindFieldDelta
	case recoveryRecordKindConditionalBatch:
		return entryKind == recoveryRecordKindPut ||
			entryKind == recoveryRecordKindDelete ||
			entryKind == recoveryRecordKindStampedPut
	default:
		return false
	}
}

// recoveryBatchEntryWellFormed checks the value grammar an entry kind fixes.
func recoveryBatchEntryWellFormed(kind uint16, value []byte) bool {
	switch kind {
	case recoveryRecordKindStampedPut:
		_, _, ok := decodeRecoveryStampedValue(value)
		return ok
	case recoveryRecordKindFieldDelta:
		_, _, _, ok := DecodeRecoveryFieldDeltaValue(value)
		return ok
	default:
		return true
	}
}

func checkedRecoveryBatchBodyAdd(
	body, keyLen, valueLen uint64,
) (uint64, bool) {
	wireLimit := uint64(^uint32(0))
	if keyLen == 0 || keyLen > wireLimit || valueLen > wireLimit {
		return 0, false
	}
	next, ok := checkedSizeAdd(
		body, RecoveryBatchEntryHeaderSize, wireLimit,
	)
	if !ok {
		return 0, false
	}
	next, ok = checkedSizeAdd(next, keyLen, wireLimit)
	if !ok {
		return 0, false
	}
	return checkedSizeAdd(next, valueLen, wireLimit)
}

// checkedRecoveryBatchEntriesAndBodyLen validates every entry's kind,
// canonical unique-key order (for non-delta batches), well-formedness, and
// framed body length in a single pass without allowing uint32 wrap.
func checkedRecoveryBatchEntriesAndBodyLen(
	recordKind uint16, entries []RecoveryBatchEntry,
) (uint64, bool) {
	if recordKind != recoveryRecordKindBatch &&
		recordKind != recoveryRecordKindDeltaBatch &&
		recordKind != recoveryRecordKindConditionalBatch {
		return 0, false
	}
	if len(entries) == 0 || uint64(len(entries)) > uint64(^uint32(0)) {
		return 0, false
	}
	var body uint64
	var prevKey []byte
	for i := range entries {
		e := entries[i]
		if !recoveryBatchEntryKindAllowed(recordKind, e.Kind) ||
			!recoveryBatchEntryWellFormed(e.Kind, e.Value) {
			return 0, false
		}
		if recordKind != recoveryRecordKindDeltaBatch && i != 0 &&
			bytes.Compare(prevKey, e.Key) >= 0 {
			return 0, false
		}
		prevKey = e.Key
		var ok bool
		body, ok = checkedRecoveryBatchBodyAdd(
			body,
			uint64(len(e.Key)),
			uint64(len(e.Value)),
		)
		if !ok {
			return 0, false
		}
	}
	return body, true
}

func checkedRecoveryBatchRecordPaddedSize(
	sectorSize uint32, entries []RecoveryBatchEntry,
) (int, bool) {
	body, ok := checkedRecoveryBatchEntriesAndBodyLen(recoveryRecordKindBatch, entries)
	if !ok {
		return 0, false
	}
	return checkedRecoveryBatchRecordPaddedSizeForBody(sectorSize, body)
}

func checkedRecoveryBatchRecordPaddedSizeForBody(
	sectorSize uint32, body uint64,
) (int, bool) {
	raw := uint64(
		RecoveryJournalRecordPrefixSize +
			RecoveryJournalRecordTrailerSize,
	)
	raw, ok := checkedSizeAdd(raw, body, uint64(maxIntValue))
	if !ok {
		return 0, false
	}
	return checkedRecoveryPadRaw(sectorSize, raw)
}

// RecoveryBatchPlan is an opaque, allocation-free sizing result for one batch
// record. Preparing once lets a caller use the same validated layout for its
// capacity decision, append, and byte accounting instead of rescanning every
// entry at each step. A plan is bound to the authenticated top-level record
// kind that prepared it, preventing a consecutive-generation delta plan from
// crossing into a one-generation atomic append. Its fields are deliberately
// private: only this package can mint an accepted layout.
type RecoveryBatchPlan struct {
	recordKind uint16
	sectorSize uint32
	entryCount int
	bodyLen    uint64
	padded     int
}

// PaddedSize returns the exact sector-padded bytes the prepared batch consumes.
func (p RecoveryBatchPlan) PaddedSize() int { return p.padded }

func prepareRecoveryBatch(
	sectorSize uint32, entries []RecoveryBatchEntry,
) (RecoveryBatchPlan, bool) {
	return prepareRecoveryBatchForKind(
		recoveryRecordKindBatch, sectorSize, entries,
	)
}

func prepareRecoveryDeltaBatch(
	sectorSize uint32, entries []RecoveryBatchEntry,
) (RecoveryBatchPlan, bool) {
	return prepareRecoveryBatchForKind(
		recoveryRecordKindDeltaBatch, sectorSize, entries,
	)
}

func buildRecoveryBatchPlan(
	recordKind uint16, sectorSize uint32, entryCount int, body uint64,
) (RecoveryBatchPlan, bool) {
	padded, ok := checkedRecoveryBatchRecordPaddedSizeForBody(
		sectorSize, body,
	)
	if !ok {
		return RecoveryBatchPlan{}, false
	}
	return RecoveryBatchPlan{
		recordKind: recordKind,
		sectorSize: sectorSize,
		entryCount: entryCount,
		bodyLen:    body,
		padded:     padded,
	}, true
}

func prepareRecoveryBatchForKind(
	recordKind uint16, sectorSize uint32, entries []RecoveryBatchEntry,
) (RecoveryBatchPlan, bool) {
	body, ok := checkedRecoveryBatchEntriesAndBodyLen(recordKind, entries)
	if !ok {
		return RecoveryBatchPlan{}, false
	}
	return buildRecoveryBatchPlan(recordKind, sectorSize, len(entries), body)
}

func (p RecoveryBatchPlan) validFor(
	sectorSize uint32, entryCount int,
) bool {
	if (p.recordKind != recoveryRecordKindBatch &&
		p.recordKind != recoveryRecordKindDeltaBatch &&
		p.recordKind != recoveryRecordKindConditionalBatch) ||
		p.sectorSize != sectorSize || p.entryCount != entryCount ||
		p.entryCount <= 0 || p.bodyLen > uint64(^uint32(0)) ||
		p.padded <= 0 {
		return false
	}
	padded, ok := checkedRecoveryBatchRecordPaddedSizeForBody(
		p.sectorSize, p.bodyLen,
	)
	return ok && padded == p.padded
}

func (p RecoveryBatchPlan) validForKind(
	recordKind uint16, sectorSize uint32, entryCount int,
) bool {
	return p.recordKind == recordKind &&
		p.validFor(sectorSize, entryCount)
}

// RecoveryBatchRecordPaddedSize returns the on-disk byte cost of one batch
// record carrying entries, padded to the sector granule. A store sizes a batch's
// journal reservation from this so one Update maps to one bounded append.
// Unrepresentable inputs saturate at the largest int, matching
// RecoveryRecordPaddedSize's fail-closed sizing contract.
func RecoveryBatchRecordPaddedSize(sectorSize uint32, entries []RecoveryBatchEntry) int {
	padded, ok := checkedRecoveryBatchRecordPaddedSize(sectorSize, entries)
	if !ok {
		return maxIntValue
	}
	return padded
}

// RecoveryDeltaBatchRecordPaddedSize returns the on-disk byte cost of one
// consecutive-generation put/delete delta batch.

// RecoveryBatchRecordPaddedSizeForPayload returns the exact padded record size
// for a batch with entryCount fixed entry headers and totalPayloadBytes bytes
// after those headers. That payload is the sum of key and value bytes. Invalid
// or unrepresentable inputs saturate at the largest int.
func RecoveryBatchRecordPaddedSizeForPayload(
	sectorSize uint32, entryCount, totalPayloadBytes int,
) int {
	if entryCount <= 0 || totalPayloadBytes < 0 {
		return maxIntValue
	}
	count := uint64(entryCount)
	payload := uint64(totalPayloadBytes)
	wireLimit := uint64(^uint32(0))
	if count > wireLimit {
		return maxIntValue
	}
	body, ok := checkedSizeMul(
		count, RecoveryBatchEntryHeaderSize, wireLimit,
	)
	if !ok {
		return maxIntValue
	}
	body, ok = checkedSizeAdd(body, payload, wireLimit)
	if !ok {
		return maxIntValue
	}
	padded, ok := checkedRecoveryBatchRecordPaddedSizeForBody(sectorSize, body)
	if !ok {
		return maxIntValue
	}
	return padded
}

func (rj *RecoveryJournal) commitAppendWindow(
	written uint64,
	nextFamily recoveryRecordFamily,
	nextDeltaEnd, nextAtomicGeneration uint64,
	nextAtomicKind uint16,
	nextConditional recoveryConditionalChain,
) uint64 {
	rj.cursor += written
	rj.family = nextFamily
	rj.deltaEndGeneration = nextDeltaEnd
	rj.atomicLastGeneration = nextAtomicGeneration
	rj.atomicLastKind = nextAtomicKind
	rj.conditionalChain = nextConditional
	seq := rj.nextSequence
	rj.nextSequence++
	return seq
}

func encodeRecoveryBatchEntries(
	buf []byte, cursor, bodyEnd uint64,
	recordKind uint16, entries []RecoveryBatchEntry,
) (uint64, error) {
	var prevKey []byte
	for i := range entries {
		entry := entries[i]
		if !recoveryBatchEntryKindAllowed(recordKind, entry.Kind) ||
			!recoveryBatchEntryWellFormed(entry.Kind, entry.Value) {
			return 0, fmt.Errorf("%w: batch plan", ErrInvalidWrite)
		}
		if len(entry.Key) == 0 ||
			uint64(len(entry.Key)) > uint64(^uint32(0)) ||
			uint64(len(entry.Value)) > uint64(^uint32(0)) {
			return 0, fmt.Errorf("%w: batch entry key or value length", ErrInvalidWrite)
		}
		if recordKind != recoveryRecordKindDeltaBatch && i != 0 &&
			bytes.Compare(prevKey, entry.Key) >= 0 {
			return 0, fmt.Errorf("%w: batch plan", ErrInvalidWrite)
		}
		prevKey = entry.Key
		entryEnd := cursor + RecoveryBatchEntryHeaderSize +
			uint64(len(entry.Key)) + uint64(len(entry.Value))
		if entryEnd > bodyEnd {
			return 0, fmt.Errorf("%w: batch plan no longer matches entries", ErrInvalidWrite)
		}
		eh := buf[cursor : cursor+RecoveryBatchEntryHeaderSize]
		_ = eh[11]
		binary.LittleEndian.PutUint16(eh[0:2], entry.Kind)
		eh[2], eh[3] = 0, 0
		binary.LittleEndian.PutUint32(eh[4:8], uint32(len(entry.Key)))
		binary.LittleEndian.PutUint32(eh[8:12], uint32(len(entry.Value)))
		cursor += RecoveryBatchEntryHeaderSize
		cursor += uint64(copy(buf[cursor:], entry.Key))
		cursor += uint64(copy(buf[cursor:], entry.Value))
	}
	if cursor != bodyEnd {
		return 0, fmt.Errorf("%w: batch plan no longer matches entries", ErrInvalidWrite)
	}
	return cursor, nil
}

func encodeRecoveryBatchRecordPrepared(
	dst []byte, sectorSize uint32, rec RecoveryRecord,
	plan RecoveryBatchPlan,
) (int, error) {
	if rec.Kind != recoveryRecordKindBatch &&
		rec.Kind != recoveryRecordKindDeltaBatch {
		return 0, fmt.Errorf("%w: batch plan", ErrInvalidWrite)
	}
	if rec.Kind == recoveryRecordKindDeltaBatch &&
		rec.Generation < uint64(len(rec.Entries)) {
		return 0, fmt.Errorf("%w: delta batch generation range", ErrInvalidWrite)
	}
	return encodeRecoveryBatchFrame(dst, sectorSize, rec, plan, false)
}

func encodeRecoveryBatchFrame(
	dst []byte, sectorSize uint32, rec RecoveryRecord,
	plan RecoveryBatchPlan, withConditional bool,
) (int, error) {
	if rec.Sequence == 0 || rec.Generation == 0 {
		return 0, fmt.Errorf("%w: zero sequence or generation", ErrInvalidWrite)
	}
	if withConditional && !recoveryConditionalHeaderValid(rec.Conditional) {
		return 0, fmt.Errorf("%w: conditional header", ErrInvalidWrite)
	}
	if !plan.validForKind(rec.Kind, sectorSize, len(rec.Entries)) {
		return 0, fmt.Errorf("%w: batch plan", ErrInvalidWrite)
	}
	if len(dst) < plan.padded {
		return 0, fmt.Errorf("%w: batch record buffer has %d bytes, need %d",
			ErrInvalidWrite, len(dst), plan.padded)
	}
	buf := dst[:plan.padded]
	writeRecoveryRecordPrefix(buf, rec.Kind, rec.Sequence, rec.Generation, uint32(len(rec.Entries)), uint32(plan.bodyLen))
	cursor := uint64(RecoveryJournalRecordPrefixSize)
	bodyEnd := cursor + plan.bodyLen
	if withConditional {
		headerEnd := cursor + RecoveryConditionalHeaderSize
		if headerEnd > bodyEnd {
			return 0, fmt.Errorf("%w: conditional batch plan", ErrInvalidWrite)
		}
		encodeRecoveryConditionalHeader(buf[cursor:headerEnd], rec.Conditional)
		cursor = headerEnd
	}
	cursor, err := encodeRecoveryBatchEntries(buf, cursor, bodyEnd, rec.Kind, rec.Entries)
	if err != nil {
		return 0, err
	}
	checksum := PageChecksum(buf[:cursor])
	writeRecoveryRecordTrailer(buf, int(cursor), rec.Generation, checksum)
	return plan.padded, nil
}

// decodeRecoveryBatchRecord validates one batch record at the start of src. The
// single CRC over the prefix and every framed entry makes append admission
// all-or-nothing: a torn append damages the record's own tail, the CRC fails,
// and replay truncates before any entry from that record is admitted.
func decodeRecoveryBatchRecord(
	src []byte, sectorSize uint32, expectedSequence uint64,
	recordKind uint16, scratch []RecoveryBatchEntry, discard bool,
) (RecoveryRecord, int, error) {
	if recordKind != recoveryRecordKindBatch &&
		recordKind != recoveryRecordKindDeltaBatch {
		return RecoveryRecord{}, 0, recoveryJournalSemanticError(
			"unsupported batch record kind",
		)
	}
	return decodeRecoveryBatchFrame(src, sectorSize, expectedSequence, recordKind, scratch, discard, false)
}

func decodeRecoveryBatchFrame(
	src []byte, sectorSize uint32, expectedSequence uint64,
	recordKind uint16, scratch []RecoveryBatchEntry, discard, withConditional bool,
) (RecoveryRecord, int, error) {
	label := "batch"
	if withConditional {
		label = "conditional batch"
	}
	sequence := binary.LittleEndian.Uint64(src[8:16])
	generation := binary.LittleEndian.Uint64(src[16:24])
	entryCount := binary.LittleEndian.Uint32(src[24:28])
	bodyLen := binary.LittleEndian.Uint32(src[28:32])
	if sequence != expectedSequence && sequence != 0 {
		return RecoveryRecord{}, 0, recoveryJournalTailError(label + " sequence")
	}
	bodyEnd := uint64(RecoveryJournalRecordPrefixSize) + uint64(bodyLen)
	if bodyEnd+RecoveryJournalRecordTrailerSize > uint64(len(src)) {
		return RecoveryRecord{}, 0, recoveryJournalTailError(label + " length overruns region")
	}
	checksum := PageChecksum(src[:bodyEnd])
	stored := binary.LittleEndian.Uint32(src[bodyEnd : bodyEnd+4])
	if stored != checksum ||
		binary.LittleEndian.Uint32(src[bodyEnd+4:bodyEnd+8]) != ^checksum {
		if recoveryStandaloneLayoutAuthenticated(src) {
			return RecoveryRecord{}, 0, recoveryJournalSemanticError(
				label + " kind authenticates standalone layout",
			)
		}
		return RecoveryRecord{}, 0, recoveryJournalTailError(label + " checksum")
	}
	if sequence == 0 || generation == 0 || entryCount == 0 ||
		binary.LittleEndian.Uint16(src[6:8]) != 0 ||
		(withConditional && uint64(bodyLen) < RecoveryConditionalHeaderSize) {
		return RecoveryRecord{}, 0, recoveryJournalSemanticError(
			"checksum-valid " + label + " framing",
		)
	}
	var conditional RecoveryConditionalHeader
	entryStart := uint64(RecoveryJournalRecordPrefixSize)
	entriesBody := uint64(bodyLen)
	if withConditional {
		var ok bool
		conditional, ok = decodeRecoveryConditionalHeader(
			src[RecoveryJournalRecordPrefixSize : RecoveryJournalRecordPrefixSize+RecoveryConditionalHeaderSize],
		)
		if !ok {
			return RecoveryRecord{}, 0, recoveryJournalSemanticError(
				"checksum-valid conditional header",
			)
		}
		entryStart += RecoveryConditionalHeaderSize
		entriesBody -= RecoveryConditionalHeaderSize
	}
	// Every entry has a fixed header and a non-empty key. Prove the peer-chosen
	// count fits both the framed body and native slice capacity before make;
	// otherwise a tiny checksummed body could request a multi-gigabyte arena.
	if uint64(entryCount) >
		entriesBody/(RecoveryBatchEntryHeaderSize+1) ||
		uint64(entryCount) > uint64(maxIntValue) {
		return RecoveryRecord{}, 0, recoveryJournalSemanticError(
			"checksum-valid " + label + " entry count overruns body",
		)
	}
	if !recoveryBatchEntryArenaFits(uint64(entryCount)) {
		return RecoveryRecord{}, 0, recoveryJournalSemanticError(
			"checksum-valid " + label + " entry arena overflows address space",
		)
	}
	entries, err := scanRecoveryEntries(src, entryStart, bodyEnd, entryCount, recordKind, scratch, discard)
	if err != nil {
		return RecoveryRecord{}, 0, err
	}
	if recordKind == recoveryRecordKindDeltaBatch &&
		generation < uint64(entryCount) {
		return RecoveryRecord{}, 0, recoveryJournalSemanticError(
			"checksum-valid delta batch generation range",
		)
	}
	padded, ok := checkedRecoveryPadRaw(
		sectorSize, bodyEnd+RecoveryJournalRecordTrailerSize,
	)
	if !ok {
		return RecoveryRecord{}, 0, recoveryJournalSemanticError(
			"checksum-valid padded " + label + " length",
		)
	}
	rec := RecoveryRecord{
		Sequence:    sequence,
		Generation:  generation,
		Kind:        recordKind,
		Entries:     entries,
		Conditional: conditional,
	}
	return rec, padded, nil
}

// Callers have verified the checksum, entry count and arena size. Check
// ordering while walking the bytes so validation needs only the previous key.
func scanRecoveryEntries(src []byte, cursor, bodyEnd uint64, entryCount uint32, recordKind uint16, scratch []RecoveryBatchEntry, discard bool) ([]RecoveryBatchEntry, error) {
	entries := scratch[:0]
	if !discard && uint64(cap(entries)) < uint64(entryCount) {
		entries = make([]RecoveryBatchEntry, 0, entryCount)
	}
	var previous []byte
	for i := uint32(0); i < entryCount; i++ {
		if cursor+RecoveryBatchEntryHeaderSize > bodyEnd {
			return nil, recoveryJournalSemanticError(
				"checksum-valid batch entry header overruns",
			)
		}
		eh := src[cursor : cursor+RecoveryBatchEntryHeaderSize]
		_ = eh[11]
		entryKind := binary.LittleEndian.Uint16(eh[0:2])
		if binary.LittleEndian.Uint16(eh[2:4]) != 0 ||
			!recoveryBatchEntryKindAllowed(recordKind, entryKind) {
			return nil, recoveryJournalSemanticError(
				"checksum-valid batch entry kind or reserved",
			)
		}
		keyLen := uint64(binary.LittleEndian.Uint32(eh[4:8]))
		valueLen := uint64(binary.LittleEndian.Uint32(eh[8:12]))
		if keyLen == 0 {
			return nil, recoveryJournalSemanticError(
				"checksum-valid batch entry key length",
			)
		}
		payloadStart := cursor + RecoveryBatchEntryHeaderSize
		keyStart := payloadStart
		valueStart := keyStart + keyLen
		entryEnd := valueStart + valueLen
		if entryEnd > bodyEnd {
			return nil, recoveryJournalSemanticError(
				"checksum-valid batch entry overruns body",
			)
		}
		if !recoveryBatchEntryWellFormed(entryKind, src[valueStart:entryEnd]) {
			return nil, recoveryJournalSemanticError(
				"checksum-valid stamped batch entry value",
			)
		}
		key := src[keyStart:valueStart]
		if recordKind != recoveryRecordKindDeltaBatch && i > 0 && bytes.Compare(previous, key) >= 0 {
			return nil, recoveryJournalSemanticError("batch entries are not in canonical unique-key order")
		}
		previous = key
		if !discard {
			entries = append(entries, RecoveryBatchEntry{Kind: entryKind, Key: key, Value: src[valueStart:entryEnd]})
		}
		cursor = entryEnd
	}
	if cursor != bodyEnd {
		return nil, recoveryJournalSemanticError(
			"checksum-valid batch body length mismatch",
		)
	}
	return entries, nil
}

type recoveryRecordFamily uint8

const (
	recoveryRecordFamilyEmpty recoveryRecordFamily = iota
	recoveryRecordFamilyAtomic
	recoveryRecordFamilyDelta
)

type recoveryConditionalChain struct {
	markerID [16]byte
	epoch    uint64
	lastTxn  uint64
	set      bool
}

func (chain recoveryConditionalChain) advance(
	rec RecoveryRecord,
) (recoveryConditionalChain, error) {
	if rec.Kind != recoveryRecordKindConditionalBatch {
		return chain, nil
	}
	if !chain.set {
		return recoveryConditionalChain{
			markerID: rec.Conditional.MarkerID,
			epoch:    rec.Conditional.MarkerEpoch,
			lastTxn:  rec.Conditional.TxnID,
			set:      true,
		}, nil
	}
	if rec.Conditional.MarkerID != chain.markerID ||
		rec.Conditional.MarkerEpoch != chain.epoch ||
		rec.Conditional.TxnID <= chain.lastTxn {
		return recoveryConditionalChain{}, recoveryJournalSemanticError(
			"conditional records do not share one marker epoch and increasing transaction ids",
		)
	}
	chain.lastTxn = rec.Conditional.TxnID
	return chain, nil
}

func recoveryRecordFamilyForKind(kind uint16) (recoveryRecordFamily, bool) {
	switch kind {
	case recoveryRecordKindPut, recoveryRecordKindDelete,
		recoveryRecordKindFieldDelta,
		recoveryRecordKindBatch, recoveryRecordKindConditionalBatch:
		return recoveryRecordFamilyAtomic, true
	case recoveryRecordKindDeltaBatch:
		return recoveryRecordFamilyDelta, true
	default:
		return recoveryRecordFamilyEmpty, false
	}
}

func recoveryRecordBuildsAfterBase(rec RecoveryRecord, count, baseGeneration uint64) bool {
	if rec.Kind != recoveryRecordKindDeltaBatch {
		return rec.Generation > baseGeneration
	}

	return count != 0 && rec.Generation >= count &&
		rec.Generation-count >= baseGeneration
}

func nextRecoveryRecordFamily(
	current recoveryRecordFamily, kind uint16,
) (recoveryRecordFamily, bool) {
	next, ok := recoveryRecordFamilyForKind(kind)
	if !ok || current != recoveryRecordFamilyEmpty && current != next {
		return recoveryRecordFamilyEmpty, false
	}
	return next, true
}

func validateRecoveryRecordInWindow(
	rec RecoveryRecord,
	count, baseGeneration uint64,
	current recoveryRecordFamily,
	deltaEndGeneration uint64,
	atomicLastGeneration uint64,
	atomicLastKind uint16,
) (recoveryRecordFamily, uint64, uint64, uint16, error) {
	if !recoveryRecordBuildsAfterBase(rec, count, baseGeneration) {
		return recoveryRecordFamilyEmpty, 0, 0, 0, recoveryJournalSemanticError(
			"record generation does not build beyond journal base",
		)
	}
	next, ok := nextRecoveryRecordFamily(current, rec.Kind)
	if !ok {
		return recoveryRecordFamilyEmpty, 0, 0, 0, recoveryJournalSemanticError(
			"mixed recovery-record families in one live window",
		)
	}
	if next == recoveryRecordFamilyAtomic {
		valid := false
		if current == recoveryRecordFamilyEmpty {
			valid = baseGeneration != ^uint64(0) &&
				rec.Generation == baseGeneration+1
		} else if rec.Generation == atomicLastGeneration {
			// A conditional prepare may abort without publishing its generation;
			// the immediately following record may therefore reuse it.
			valid = atomicLastKind == recoveryRecordKindConditionalBatch
		} else {
			valid = atomicLastGeneration != ^uint64(0) &&
				rec.Generation == atomicLastGeneration+1
		}
		if !valid {
			return recoveryRecordFamilyEmpty, 0, 0, 0,
				recoveryJournalSemanticError(
					"atomic records do not form a valid generation chain",
				)
		}
		return next, deltaEndGeneration, rec.Generation, rec.Kind, nil
	}
	chainEnd := baseGeneration
	if current == recoveryRecordFamilyDelta {
		chainEnd = deltaEndGeneration
	}

	firstGeneration := rec.Generation - count + 1
	if chainEnd == ^uint64(0) || firstGeneration != chainEnd+1 {
		return recoveryRecordFamilyEmpty, 0, 0, 0, recoveryJournalSemanticError(
			"delta batches do not form one contiguous generation chain",
		)
	}
	return next, rec.Generation, atomicLastGeneration, atomicLastKind, nil
}

func (rj *RecoveryJournal) validateAppendRecord(
	rec RecoveryRecord,
) (recoveryRecordFamily, uint64, uint64, uint16, recoveryConditionalChain, error) {
	if err := validateRecoveryRecord(rec); err != nil {
		return recoveryRecordFamilyEmpty, 0, 0, 0, recoveryConditionalChain{}, fmt.Errorf(
			"%w: record does not build beyond journal base", ErrInvalidWrite,
		)
	}
	return rj.validateAppendWindow(rec)
}

func (rj *RecoveryJournal) validateAppendWindow(
	rec RecoveryRecord,
) (recoveryRecordFamily, uint64, uint64, uint16, recoveryConditionalChain, error) {
	if !recoveryRecordBuildsAfterBase(rec, uint64(len(rec.Entries)), rj.header.BaseGeneration) {
		return recoveryRecordFamilyEmpty, 0, 0, 0, recoveryConditionalChain{}, fmt.Errorf(
			"%w: record does not build beyond journal base", ErrInvalidWrite,
		)
	}
	next, deltaEnd, atomicLastGeneration, atomicLastKind, err :=
		validateRecoveryRecordInWindow(
			rec, uint64(len(rec.Entries)), rj.header.BaseGeneration, rj.family, rj.deltaEndGeneration,
			rj.atomicLastGeneration, rj.atomicLastKind,
		)
	if err != nil {
		return recoveryRecordFamilyEmpty, 0, 0, 0, recoveryConditionalChain{}, fmt.Errorf(
			"%w: invalid recovery-record window: %v", ErrInvalidWrite, err,
		)
	}
	conditional, err := rj.conditionalChain.advance(rec)
	if err != nil {
		return recoveryRecordFamilyEmpty, 0, 0, 0, recoveryConditionalChain{}, fmt.Errorf(
			"%w: invalid conditional chain: %v", ErrInvalidWrite, err,
		)
	}
	return next, deltaEnd, atomicLastGeneration, atomicLastKind, conditional, nil
}

// Append writes one redo record at the cursor and advances it. It never extends
// the file: a record that would overrun the preallocated capacity returns
// ErrRecoveryJournalFull so the caller forces a checkpoint. Append does not
// sync; the caller issues the lane's sync exactly once after the append so a
// group of appends can share one fence.
func (rj *RecoveryJournal) Append(kind uint16, generation uint64, key, value []byte) (uint64, error) {
	if rj.nextSequence == 0 {
		return 0, ErrRecoveryJournalFull
	}
	rec := RecoveryRecord{
		Sequence:   rj.nextSequence,
		Generation: generation,
		Kind:       kind,
		Key:        key,
		Value:      value,
	}
	nextFamily, nextDeltaEnd, nextAtomicGeneration, nextAtomicKind, nextConditional, err :=
		rj.validateAppendRecord(rec)
	if err != nil {
		return 0, err
	}
	padded, ok := checkedRecoveryRecordPadded(
		rj.header.SectorSize, len(key), len(value),
	)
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

// PrepareBatch validates and sizes one batch without allocating. The returned
// opaque plan can be reused for the capacity decision, append, and accounting.
// AppendPreparedBatch still validates every entry while encoding: a body-size
// change fails closed before any write, while same-size content changes remain
// safe because framing and CRC are recomputed from the final bytes.
func (rj *RecoveryJournal) PrepareBatch(
	entries []RecoveryBatchEntry,
) (RecoveryBatchPlan, error) {
	plan, ok := prepareRecoveryBatch(rj.header.SectorSize, entries)
	if !ok {
		return RecoveryBatchPlan{}, fmt.Errorf(
			"%w: batch record length", ErrInvalidWrite,
		)
	}
	return plan, nil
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
// allocating. The returned plan is bound to RecoveryRecordKindDeltaBatch and
// cannot be used by an atomic or conditional append.
func (rj *RecoveryJournal) PrepareDeltaBatch(
	entries []RecoveryBatchEntry,
) (RecoveryBatchPlan, error) {
	plan, ok := prepareRecoveryDeltaBatch(rj.header.SectorSize, entries)
	if !ok {
		return RecoveryBatchPlan{}, fmt.Errorf(
			"%w: delta batch record length", ErrInvalidWrite,
		)
	}
	return plan, nil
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

// PreparedBatchFitsAllocated reports whether a prepared batch fits within the
// journal's currently preallocated Capacity without requiring an adaptive
// GrowCapacity header sync.
func (rj *RecoveryJournal) PreparedBatchFitsAllocated(plan RecoveryBatchPlan) bool {
	end, err := rj.preparedBatchEnd(plan)
	return err == nil && end <= min(rj.header.Capacity, RecoveryJournalMaxCapacityBytes)
}

// EnsureAdaptiveCapacityForBatch pre-grows an AdaptiveCapacity journal to the
// next geometric tier needed to fit plan at the current cursor. Callers that
// must complete any journal growth before admitting dirty state (such as
// conditional batch staging) call this ahead of time so the later append never
// triggers GrowCapacity.
func (rj *RecoveryJournal) EnsureAdaptiveCapacityForBatch(
	plan RecoveryBatchPlan,
	powerSafe bool,
) error {
	end, err := rj.preparedBatchEnd(plan)
	if err != nil {
		return err
	}
	return rj.ensureAppendCapacityWith(end, powerSafe)
}

// PreparedBatchFits reports whether a prepared batch fits at the current
// cursor. A plan minted for another journal geometry fails closed.
func (rj *RecoveryJournal) PreparedBatchFits(plan RecoveryBatchPlan) bool {
	end, err := rj.preparedBatchEnd(plan)
	return err == nil && end <= rj.capacityLimit()
}

// AppendBatch writes one batch record carrying entries at the cursor and
// advances it, consuming a single sequence number. Like Append it never extends
// the file — a record that would overrun capacity returns ErrRecoveryJournalFull
// so the caller forces a checkpoint — and it does not sync: the caller issues the
// lane's single sync once after the append, which is the whole point of a batch
// record. The group is durable, atomically, after that one sync.
func (rj *RecoveryJournal) AppendBatch(
	generation uint64, entries []RecoveryBatchEntry,
) (uint64, error) {
	plan, err := rj.PrepareBatch(entries)
	if err != nil {
		return 0, err
	}
	return rj.AppendPreparedBatch(generation, entries, plan)
}

// AppendPreparedBatch appends a batch using a layout returned by PrepareBatch.
// It preserves AppendBatch's all-or-nothing framing and cursor semantics while
// eliminating repeated entry-length scans in callers that must preflight fit.
func (rj *RecoveryJournal) AppendPreparedBatch(
	generation uint64, entries []RecoveryBatchEntry,
	plan RecoveryBatchPlan,
) (uint64, error) {
	return rj.appendPreparedBatch(
		recoveryRecordKindBatch, generation, entries, plan,
	)
}

// AppendDeltaBatch appends one consecutive-generation delta batch. The record's
// generation is the final generation represented by its ordered entries.
func (rj *RecoveryJournal) AppendDeltaBatch(
	generation uint64, entries []RecoveryBatchEntry,
) (uint64, error) {
	plan, err := rj.PrepareDeltaBatch(entries)
	if err != nil {
		return 0, err
	}
	return rj.AppendPreparedDeltaBatch(generation, entries, plan)
}

// AppendPreparedDeltaBatch appends a delta batch using a plan returned by
// PrepareDeltaBatch.
func (rj *RecoveryJournal) AppendPreparedDeltaBatch(
	generation uint64, entries []RecoveryBatchEntry,
	plan RecoveryBatchPlan,
) (uint64, error) {
	return rj.appendPreparedBatch(
		recoveryRecordKindDeltaBatch, generation, entries, plan,
	)
}

func (rj *RecoveryJournal) appendPreparedBatch(
	recordKind uint16,
	generation uint64,
	entries []RecoveryBatchEntry,
	plan RecoveryBatchPlan,
) (uint64, error) {
	return rj.appendPreparedBatchWith(recordKind, generation, RecoveryConditionalHeader{}, entries, plan, false)
}

func (rj *RecoveryJournal) appendPreparedBatchWith(
	recordKind uint16,
	generation uint64,
	conditional RecoveryConditionalHeader,
	entries []RecoveryBatchEntry,
	plan RecoveryBatchPlan,
	withConditional bool,
) (uint64, error) {
	if rj.nextSequence == 0 {
		return 0, ErrRecoveryJournalFull
	}
	if !plan.validForKind(
		recordKind, rj.header.SectorSize, len(entries),
	) {
		return 0, fmt.Errorf("%w: batch plan", ErrInvalidWrite)
	}
	end, ok := checkedSizeAdd(
		rj.cursor, uint64(plan.padded), ^uint64(0),
	)
	if !ok || end > rj.capacityLimit() {
		return 0, ErrRecoveryJournalFull
	}
	rec := RecoveryRecord{
		Sequence:    rj.nextSequence,
		Generation:  generation,
		Kind:        recordKind,
		Entries:     entries,
		Conditional: conditional,
	}
	nextFamily, nextDeltaEnd, nextAtomicGeneration, nextAtomicKind, nextConditional, err :=
		rj.validateAppendWindow(rec)
	if err != nil {
		return 0, err
	}
	if err := rj.ensureAppendCapacity(end); err != nil {
		return 0, err
	}
	// Encode directly into the write buffer (zero intermediate copy). Prefer
	// VJW1 front-coded + LZ4 encoding whenever the batch is >= 2 KiB and
	// compression strictly reduces the padded size; otherwise fall back
	// cleanly to the uncompressed batch record with zero probing overhead.
	offset := int64(recoveryJournalRegionStart) + int64(rj.cursor)
	written, err := rj.writeEncoded(plan.padded, offset, func(dst []byte) (int, error) {
		if withConditional {
			return encodeRecoveryConditionalBatchRecordPrepared(dst, rj.header.SectorSize, rec, plan)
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
