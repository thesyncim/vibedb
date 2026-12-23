package storeio

import (
	"encoding/binary"
	"io"
	"os"

	"github.com/thesyncim/vibedb/internal/scratchlease"
	"github.com/thesyncim/vibedb/internal/spill"
)

const recoveryReadWindowBytes = 64 << 10

// One descriptor lease per replay. Larger batches grow only the active
// stream and never leave pointers to record storage in the shared pool.
var replayEntries scratchlease.WithFirst[[16]RecoveryBatchEntry]

// recoveryRecordStream bounds recovery scratch by the current record, not the
// preallocated journal capacity. Small records share a read-ahead window. Its
// bytes remain borrowed until the next record, as required by RecoveryRecord.
// This buffer is separate from append scratch: replay callbacks cannot overwrite
// the record they are consuming by using the journal's append workspace.
type recoveryRecordStream struct {
	entries  []RecoveryBatchEntry
	raw      []byte // authenticated record and any remaining read-ahead
	discard  bool   // opening validates entries without materializing them
	file     *os.File
	scratch  *spill.Scratch
	vjw1     vjw1DecodeScratch
	capacity uint64
	start    uint64
	buffer   []byte
	prefix   []byte
}

func (s *recoveryRecordStream) open(file *os.File, capacity uint64) error {
	// Preserve the full-region reader's refusal of a physically truncated file,
	// including an unused truncated suffix, before exposing any replay records.
	size, err := FileSize(file)
	if err != nil {
		return err
	}
	if capacity > ReplicaJournalMaxBytes ||
		size < int64(recoveryJournalRegionStart)+int64(capacity) {
		return io.ErrUnexpectedEOF
	}
	s.file, s.capacity = file, capacity
	return nil
}

func (s *recoveryRecordStream) record(cursor uint64, sector uint32, sequence uint64) (RecoveryRecord, int, error) {
	remaining := s.capacity - cursor
	var prefix []byte
	if cursor >= s.start && cursor-s.start <= uint64(len(s.buffer)) {
		prefix = s.buffer[int(cursor-s.start):]
	}
	const probeSize = RecoveryJournalRecordPrefixSize + RecoveryJournalRecordTrailerSize
	minimum := min(uint64(probeSize), remaining)
	// Replay has a private read window. Fill it directly on a miss,
	// avoiding a separate prefix allocation and read. Opening may already
	// have a dedicated probe buffer, including the empty-window fast path.
	if uint64(len(prefix)) < minimum && s.prefix == nil && cap(s.buffer) >= probeSize {
		if err := s.fill(cursor, int(minimum)); err != nil {
			return RecoveryRecord{}, 0, err
		}
		prefix = s.buffer
	}
	if uint64(len(prefix)) < minimum {
		if cap(s.prefix) < probeSize {
			s.prefix = make([]byte, probeSize)
		}
		prefix = s.prefix[:int(minimum)]
		if _, err := readFullAt(s.file, prefix, int64(recoveryJournalRegionStart)+int64(cursor)); err != nil {
			return RecoveryRecord{}, 0, err
		}
	}
	needed := minimum
	if len(prefix) >= RecoveryJournalRecordPrefixSize {
		// The decoder authenticates BOTH current layouts before classifying an
		// unknown/corrupt kind or magic as a truncatable tail. Read enough for
		// either possible CRC; selecting from the untrusted kind would lose that
		// fail-closed distinction. Batch count occupies standalone keyLen's word.
		// An endpoint beyond the physical region cannot authenticate: clamping
		// it to remaining would read and allocate the whole unused journal on
		// arbitrary stale/torn length words, without gaining checksum evidence.
		batchEnd := uint64(probeSize) + uint64(binary.LittleEndian.Uint32(prefix[28:32]))
		standaloneEnd := batchEnd + uint64(binary.LittleEndian.Uint32(prefix[24:28]))
		for _, end := range [...]uint64{batchEnd, standaloneEnd} {
			if end <= min(remaining, RecoveryJournalMaxCapacityBytes) && end > needed {
				needed = end
			}
		}
	}
	if uint64(len(prefix)) >= needed {
		s.raw = prefix
		return scanRecoveryRecordWithVJW1(prefix, sector, sequence, s.entries, &s.vjw1, s.discard)
	}
	if err := s.fill(cursor, int(needed)); err != nil {
		return RecoveryRecord{}, 0, err
	}
	s.raw = s.buffer
	return scanRecoveryRecordWithVJW1(s.buffer, sector, sequence, s.entries, &s.vjw1, s.discard)
}

func (s *recoveryRecordStream) fill(cursor uint64, needed int) error {
	return s.fillFrom(cursor, needed, int64(recoveryJournalRegionStart))
}

func (s *recoveryRecordStream) fillFrom(cursor uint64, needed int, base int64) error {
	var retained []byte
	if cursor >= s.start && cursor-s.start <= uint64(len(s.buffer)) {
		retained = s.buffer[int(cursor-s.start):]
	}
	if cap(s.buffer) < needed {
		next := make([]byte, int(min(s.capacity, uint64(max(recoveryReadWindowBytes, needed)))))
		copy(next, retained)
		s.buffer = next[:len(retained)]
	} else {
		n := copy(s.buffer[:cap(s.buffer)], retained)
		s.buffer = s.buffer[:n]
	}
	s.start = cursor
	// Reused storage may be much larger than this record. Keep read-ahead tied
	// to current work, not the largest record encountered by an earlier replay.
	end := int(min(s.capacity-cursor, uint64(min(cap(s.buffer), max(recoveryReadWindowBytes, needed)))))
	previous := len(s.buffer)
	s.buffer = s.buffer[:end]
	off := base + int64(cursor) + int64(previous)
	if s.scratch != nil {
		return readImageSpill(s.scratch, s.buffer[previous:], off)
	}
	_, err := readFullAt(s.file, s.buffer[previous:], off)
	return err
}
