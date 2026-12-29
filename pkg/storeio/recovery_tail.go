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

// Make room for a header entry and record entry before writing either
// prefix. The record may already occupy the beginning of this workspace.
func (d *ImageDelta) stageGrowth(name string, record []byte) error {
	prefix := recoveryJournalRegionStart + 2*(21+len(name))
	if len(name) > 255 || prefix+len(record) > MaxImageDelta {
		return ErrJournalGap
	}
	frame := slices.Grow((*d)[:0], prefix+len(record))[:prefix+len(record)]
	copy(frame[prefix:], record)
	*d = frame[:0]
	return nil
}

// ReadCommit copies exactly one authenticated, sector-aligned append.
// Conditional prepares have no standalone commit point. They require a
// new database cut including the decision marker. When the returned header
// changes, the bytes are an ImageDelta containing both the new header slots
// and this record. Otherwise the bytes are the record alone.
func (r *RecoveryJournal) ReadCommit(name string, p RecoveryPosition, reader *ImageDelta) (RecoveryPosition, []byte, error) {
	if r == nil || p.Header != r.header && !r.header.GrewFrom(p.Header) || p.Offset >= r.cursor || p.Sequence >= r.nextSequence || r.hasBufferedBytes.Load() {
		return p, nil, ErrJournalGap
	}
	stream := recoveryRecordStream{file: r.file, capacity: r.cursor, buffer: (*reader)[:0]}
	raw, err := stream.imageRecord(p.Offset, r.header.SectorSize, recoveryJournalRegionStart)
	if err != nil {
		return p, nil, err
	}
	vjwSc := r.replayScratch.takeVJW()
	defer func() { r.replayScratch.putVJW(vjwSc) }()
	next, err := p.nextCommitWithVJW(raw, r.header, &vjwSc)
	if err != nil {
		return p, nil, err
	}
	*reader = stream.buffer[:0]
	buf := raw
	if p.Header != r.header {
		if err = reader.stageGrowth(name, raw); err != nil {
			return p, nil, err
		}
		d := *reader
		if err = d.add(r.file, name, 0, recoveryJournalRegionStart+r.header.Capacity, recoveryJournalRegionStart); err != nil {
			return p, nil, err
		}
		if _, err = d.reserve(name, p.FileOffset(), 0, uint64(len(raw))); err != nil {
			return p, nil, err
		}
		buf = d
	}
	return next, buf, nil
}

// NextCommit validates a single independent record, including canonical
// batch order, without materializing per-row views. The caller must first
// establish header continuity (same journal or a verified growth).
func (p RecoveryPosition) NextCommit(raw []byte, header RecoveryJournalHeader) (RecoveryPosition, error) {
	return p.nextCommitWithVJW(raw, header, nil)
}

func (p RecoveryPosition) nextCommitWithVJW(raw []byte, header RecoveryJournalHeader, vjwSc *vjwDecodeScratch) (RecoveryPosition, error) {
	if p.Offset > header.Capacity || uint64(len(raw)) > header.Capacity-p.Offset || p.Sequence == ^uint64(0) || p.Generation == ^uint64(0) {
		return p, ErrJournalGap
	}
	rec, padded, err := scanRecoveryRecordWithVJW(raw, header.SectorSize, p.Sequence, nil, vjwSc, true)
	if err != nil {
		return p, err
	}
	if rec.Kind == RecoveryRecordKindConditionalBatch || rec.Kind == RecoveryRecordKindDeltaBatch || rec.Generation != p.Generation+1 || padded != len(raw) {
		return p, ErrJournalGap
	}
	p.Header = header
	p.Offset += uint64(padded)
	p.Sequence++
	p.Generation = rec.Generation
	return p, nil
}

// FileOffset converts the cursor's region offset to a physical file offset.
func (p RecoveryPosition) FileOffset() uint64 { return recoveryJournalRegionStart + p.Offset }

// GrowthHeader accepts only a capacity increase in the same journal
// window. A recycled base or conflicting slot cannot advance a cursor.
func (p RecoveryPosition) GrowthHeader(raw []byte, size uint64) (RecoveryJournalHeader, error) {
	if len(raw) != recoveryJournalRegionStart {
		return p.Header, ErrJournalGap
	}
	a, err := DecodeRecoveryJournalHeader(raw)
	if err != nil {
		return p.Header, ErrJournalGap
	}
	b, err := DecodeRecoveryJournalHeader(raw[RecoveryJournalHeaderSize:])
	if err != nil || a.RecycleCount == b.RecycleCount && a != b {
		return p.Header, ErrJournalGap
	}
	if b.RecycleCount > a.RecycleCount {
		a = b
	}
	if !a.GrewFrom(p.Header) || size != recoveryJournalRegionStart+a.Capacity {
		return p.Header, ErrJournalGap
	}
	return a, nil
}
