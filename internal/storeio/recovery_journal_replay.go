package storeio

import (
	"encoding/binary"
	"errors"
	"os"

	"github.com/thesyncim/vibedb/internal/imageblock"
)

// scanTail walks the record region from its start, validating strict-monotonic
// sequence and framing, to re-derive the append cursor after Open. It stops only
// at a framing/checksum-invalid tail consistent with a torn or reordered append,
// leaving the cursor and next sequence positioned to overwrite it. A
// checksum-authenticated semantic error is returned and fails Open closed.
func (rj *RecoveryJournal) scanTail() error {
	rj.openedEnd = 0
	rj.foldOnReplay = false
	rj.cursor = 0
	rj.nextSequence = rj.header.BaseSequence + 1
	rj.family = recoveryRecordFamilyEmpty
	rj.deltaEndGeneration = rj.header.BaseGeneration
	rj.atomicLastGeneration = 0
	rj.atomicLastKind = 0
	rj.conditionalChain = recoveryConditionalChain{}
	// BaseSequence at the terminal value describes a clean, readable journal
	// whose sequence space is exhausted. Recycle deliberately leaves stale
	// record bytes in place, so an exhausted header must not inspect those bytes
	// as though sequence zero could begin another live window.
	if rj.nextSequence == 0 {
		return nil
	}
	// Only skip decoding when both layouts have zero lengths and an
	// all-zero (therefore invalid) checksum/complement pair. A zero
	// magic alone can belong to a checksum-valid foreign record.
	const probeSize = RecoveryJournalRecordPrefixSize + RecoveryJournalRecordTrailerSize
	prefix := rj.scratch[:probeSize]
	if _, err := readFullAt(rj.file, prefix, recoveryJournalRegionStart); err != nil {
		return err
	}
	if [probeSize]byte(prefix) == [probeSize]byte{} {
		return nil
	}
	// Hash before borrowing read-ahead so both phases share one block.
	rj.openedProof = rj.header.windowStart().imageProof([32]byte{})
	block := imageblock.Borrow()
	defer block.Release()
	stream := recoveryRecordStream{
		buffer:  block[:0],
		prefix:  prefix,
		discard: true,
		vjw:     rj.replayScratch.takeVJW(),
	}
	defer func() { rj.replayScratch.putVJW(stream.vjw) }()
	return rj.walkRecords(&stream, true, 0, nil)
}

// Opening and replay must agree on every accepted record and on the
// truncatable tail. Only opening installs the validated append position.
func (rj *RecoveryJournal) walkRecords(stream *recoveryRecordStream, restoreCursor bool, baseGeneration uint64, fn func(RecoveryRecord) error) error {
	if err := stream.open(rj.file, rj.header.Capacity); err != nil {
		return err
	}
	cursor := uint64(0)
	sequence := rj.header.BaseSequence + 1
	family := recoveryRecordFamilyEmpty
	deltaEndGeneration := rj.header.BaseGeneration
	var atomicLastGeneration uint64
	var atomicLastKind uint16
	conditionalChain := recoveryConditionalChain{}
	for cursor < rj.header.Capacity {
		rec, padded, err := stream.record(
			cursor, rj.header.SectorSize, sequence,
		)
		if err != nil {
			if err == errRecoveryTailMagic || errors.Is(err, errRecoveryJournalTruncatableTail) {
				break
			}
			return err
		}
		// The decoder validates every entry, including canonical order. Only
		// delta records need the authenticated count for generation checks.
		var count uint64
		if rec.Kind == recoveryRecordKindDeltaBatch {
			count = uint64(binary.LittleEndian.Uint32(stream.raw[24:28]))
		}
		family, deltaEndGeneration, atomicLastGeneration, atomicLastKind, err =
			validateRecoveryRecordInWindow(
				rec, count, rj.header.BaseGeneration, family, deltaEndGeneration,
				atomicLastGeneration, atomicLastKind,
			)
		if err != nil {
			return err
		}
		conditionalChain, err = conditionalChain.advance(rec)
		if err != nil {
			return err
		}
		if cursor+uint64(padded) > rj.header.Capacity {
			break
		}
		if restoreCursor && family == recoveryRecordFamilyAtomic {
			// Bind the exact sequence and payload while the accepted record is
			// still in read-ahead. There is no second read or on-disk change.
			rj.openedProof = chainRecord(rj.openedProof, stream.raw, rec.Kind)
			rj.openedEnd = cursor + uint64(padded)
		}
		if cap(rec.Entries) > cap(stream.entries) {
			stream.entries = rec.Entries[:0]
		}
		if !restoreCursor && rec.Generation > baseGeneration {
			if err := fn(rec); err != nil {
				return err
			}
		}
		cursor += uint64(padded)
		sequence++
		if sequence == 0 {
			break
		}
	}
	if !restoreCursor {
		return nil
	}
	rj.cursor = cursor
	rj.nextSequence = sequence
	rj.family = family
	rj.deltaEndGeneration = deltaEndGeneration
	rj.atomicLastGeneration = atomicLastGeneration
	rj.atomicLastKind = atomicLastKind
	rj.conditionalChain = conditionalChain
	return nil
}

// Replay walks the live record region and invokes fn for every record whose
// generation is strictly newer than baseGeneration, in append order. It stops
// at the first framing/checksum-invalid record (the torn or reordered tail) and
// returns nil. A checksum-valid semantic error is not a truncation: it returns
// ErrRecoveryJournalRecord and fails recovery closed. fn's error aborts replay.
func (rj *RecoveryJournal) Replay(baseGeneration uint64, fn func(RecoveryRecord) error) error {
	if err := rj.Flush(); err != nil {
		return err
	}
	if rj.header.BaseSequence == ^uint64(0) {
		return nil
	}
	stream := recoveryRecordStream{
		buffer:  rj.replayScratch.take(),
		entries: rj.replayScratch.takeEntries(),
		vjw:     rj.replayScratch.takeVJW(),
	}
	var pooledEntries *[16]RecoveryBatchEntry
	if cap(stream.entries) == 0 {
		pooledEntries = replayEntries.Acquire()
		stream.entries = pooledEntries[:0]
	}
	// Short scans share a bounded block across journals. A nested replay
	// borrows its own block for the full lifetime of its callbacks.
	var block *imageblock.Block
	if cap(stream.buffer) == 0 {
		block = imageblock.Borrow()
		stream.buffer = block[:0]
	}
	err := rj.walkRecords(&stream, false, baseGeneration, fn)
	if block != nil {
		block.Release()
	}
	if cap(stream.buffer) > imageblock.Size {
		rj.replayScratch.put(stream.buffer)
	}
	if cap(stream.entries) > len([16]RecoveryBatchEntry{}) {
		rj.replayScratch.putEntries(stream.entries)
	}
	if pooledEntries != nil {
		replayEntries.Release(pooledEntries)
	}
	rj.replayScratch.putVJW(stream.vjw)
	return err
}

// readFullAt reads exactly len(buf) bytes at off, treating a short read as a
// corrupt-journal error rather than a silent truncation.
func readFullAt(file *os.File, buf []byte, off int64) (int, error) {
	total := 0
	for total < len(buf) {
		n, err := file.ReadAt(buf[total:], off+int64(total))
		total += n
		if err != nil {
			if total == len(buf) {
				return total, nil
			}
			return total, err
		}
	}
	return total, nil
}
