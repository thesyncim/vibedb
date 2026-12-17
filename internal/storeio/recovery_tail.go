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
// new database cut including the decision marker.
func (r *RecoveryJournal) ReadCommit(p RecoveryPosition, reader *RecoveryReader) (RecoveryPosition, []byte, error) {
	if r == nil || p.Header != r.header || p.Offset >= r.cursor || p.Sequence >= r.nextSequence || r.hasBufferedBytes.Load() {
		return p, nil, ErrJournalGap
	}
	stream := &reader.stream
	buf := stream.buffer[:0]
	*stream = recoveryRecordStream{file: r.file, capacity: r.cursor, buffer: buf}
	rec, padded, err := stream.record(p.Offset, r.header.SectorSize, p.Sequence)
	if err != nil {
		return p, nil, err
	}
	if err = validateRecoveryRecord(rec); err != nil {
		return p, nil, err
	}
	if rec.Kind == RecoveryRecordKindConditionalBatch || rec.Kind == RecoveryRecordKindDeltaBatch || rec.Generation != p.Generation+1 || padded <= 0 || uint64(padded) > r.cursor-p.Offset {
		return p, nil, ErrJournalGap
	}
	// A record's authenticated length excludes sector padding. Copy the
	// padding as well so normal journal recovery can consume the image.
	if len(stream.buffer) < padded {
		stream.buffer = slices.Grow(stream.buffer, padded-len(stream.buffer))
		if err = stream.fill(p.Offset, padded); err != nil {
			return p, nil, err
		}
	}
	buf = stream.buffer[:padded]
	p.Offset += uint64(padded)
	p.Sequence++
	p.Generation = rec.Generation
	return p, buf, nil
}

// FileOffset converts the cursor's region offset to a physical file offset.
func (p RecoveryPosition) FileOffset() uint64 { return recoveryJournalRegionStart + p.Offset }
