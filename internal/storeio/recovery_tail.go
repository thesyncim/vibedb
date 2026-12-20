package storeio

import (
	"errors"
	"slices"
)

// ErrJournalGap requires a fresh consistent image. The cursor never pins
// the log or changes journal growth, checkpoint or recycling policy.
var ErrJournalGap = errors.New("recovery journal cursor requires a new base")

// RecoveryPosition is meaningful only with the writer and publication gates held.
type RecoveryPosition struct {
	Header                       RecoveryJournalHeader
	Offset, Sequence, Generation uint64
}

func (r *RecoveryJournal) Position() RecoveryPosition {
	if r == nil {
		return RecoveryPosition{}
	}
	return RecoveryPosition{r.header, r.cursor, r.nextSequence, r.LiveEndGeneration()}
}

// RecoveryReader owns the read-ahead buffer of a single consumer.
type RecoveryReader struct{ stream recoveryRecordStream }

// ReadCommit copies exactly one authenticated, sector-aligned append.
// Conditional prepares have no standalone commit point. They require a
// new database cut including the decision marker. When the returned header
// changes, the bytes are an ImageDelta containing both the new header slots
// and this record. Otherwise the bytes are the record alone.
func (r *RecoveryJournal) ReadCommit(name string, p RecoveryPosition, reader *RecoveryReader) (RecoveryPosition, []byte, error) {
	if r == nil || p.Header != r.header && !r.grewFrom(p.Header) || p.Offset >= r.cursor || p.Sequence >= r.nextSequence || r.hasBufferedBytes.Load() {
		return p, nil, ErrJournalGap
	}
	stream := &reader.stream
	buf := stream.buffer[:0]
	*stream = recoveryRecordStream{file: r.file, capacity: r.cursor, buffer: buf}
	raw, err := stream.imageRecord(p.Offset, r.header.SectorSize, recoveryJournalRegionStart)
	if err != nil {
		return p, nil, err
	}
	// Check the full record, including canonical batch order, without
	// materializing per-row views that the publisher never consumes.
	rec, padded, err := scanRecoveryRecord(raw, r.header.SectorSize, p.Sequence, nil, true)
	if err != nil {
		return p, nil, err
	}
	if rec.Kind == RecoveryRecordKindConditionalBatch || rec.Kind == RecoveryRecordKindDeltaBatch || rec.Generation != p.Generation+1 || padded != len(raw) {
		return p, nil, ErrJournalGap
	}
	buf = raw
	if p.Header != r.header {
		// Move the record once within the read buffer. reserve writes
		// only the entry prefix and leaves the record bytes intact.
		prefix := recoveryJournalRegionStart + 2*(21+len(name))
		if len(name) > 255 || prefix+padded > MaxImageDelta {
			return p, nil, ErrJournalGap
		}
		frame := slices.Grow(raw, prefix)[:prefix+padded]
		copy(frame[prefix:], raw)
		stream.buffer = frame
		d := ImageDelta(frame[:0])
		if err = d.add(r.file, name, 0, recoveryJournalRegionStart+r.header.Capacity, recoveryJournalRegionStart); err != nil {
			return p, nil, err
		}
		if _, err = d.reserve(name, p.FileOffset(), 0, uint64(padded)); err != nil {
			return p, nil, err
		}
		p.Header = r.header
		buf = d
	}
	p.Offset += uint64(padded)
	p.Sequence++
	p.Generation = rec.Generation
	return p, buf, nil
}

// FileOffset converts the cursor's region offset to a physical file offset.
func (p RecoveryPosition) FileOffset() uint64 { return recoveryJournalRegionStart + p.Offset }
