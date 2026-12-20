package storeio

import (
	"encoding/binary"
	"sync/atomic"
)

// ImageSplit retains one retired journal window while a columnar cursor
// follows an open table. It is never a recovery authority for that table.
// The table writer serializes all access except acknowledgements.
type ImageSplit struct {
	ack       atomic.Uint64
	prior     RecoveryPosition
	confirmed uint64
	raw       []byte
}

// Acknowledge records the next expected sequence only after the external
// WAL is durable. A concurrent split may see an older acknowledgement and
// retain extra bytes, but must never omit unacknowledged records.
func (s *ImageSplit) Acknowledge(sequence uint64) { s.ack.Store(sequence) }

// Capture is best effort. Failure can only force a new snapshot.
func (s *ImageSplit) Capture(r *RecoveryJournal, generation uint64) {
	s.confirmed = 0
	s.prior = RecoveryPosition{}
	p := r.Position()
	if r == nil || p.Generation != generation || r.hasBufferedBytes.Load() {
		return
	}
	s.raw = s.raw[:0]
	if s.ack.Load() == p.Sequence {
		s.prior = p
		return
	}
	if p.Offset > 1<<20 {
		return
	}
	if p.Offset > uint64(cap(s.raw)) {
		s.raw = make([]byte, p.Offset)
	} else {
		s.raw = s.raw[:p.Offset]
	}
	if len(s.raw) > 0 {
		if _, err := r.file.ReadAt(s.raw, recoveryJournalRegionStart); err != nil {
			return
		}
	}
	s.prior = p
}

// Confirm binds the saved prefix to exactly one row-preserving split.
func (s *ImageSplit) Confirm(r *RecoveryJournal, generation uint64) {
	p := r.Position()
	if s.prior.Generation != 0 && generation == s.prior.Generation+1 && p.Header.BaseGeneration == generation && p.Offset == 0 && p.Sequence == s.prior.Sequence {
		s.confirmed = generation
	}
}

func sameImageWindow(a, b RecoveryJournalHeader) bool {
	a.Capacity, a.InitialCapacity, a.RecycleCount = b.Capacity, b.InitialCapacity, b.RecycleCount
	return a == b
}

// Append produces ordinary batch records for the replica's unchanged
// physical base. Structural generations carry no row mutation. Keep the
// source sequence numbers but count only actual batches on the replica.
// Reject conditional prepares because their generation binds a decision.
func (s *ImageSplit) Append(d *ImageDelta, r *RecoveryJournal, name string, p, dst RecoveryPosition) (RecoveryPosition, error) {
	end := r.Position()
	if r == nil || r.hasBufferedBytes.Load() || dst.Sequence != p.Sequence || end.Sequence <= p.Sequence || end.Offset == 0 {
		return dst, ErrJournalGap
	}
	if dst.Header.StoreID != end.Header.StoreID || dst.Header.JournalID != end.Header.JournalID || dst.Header.SectorSize != end.Header.SectorSize {
		return dst, ErrJournalGap
	}
	var prefix []byte
	crossing := !sameImageWindow(p.Header, end.Header)
	if crossing {
		if s.confirmed == 0 || s.confirmed != end.Header.BaseGeneration || !sameImageWindow(p.Header, s.prior.Header) || p.Offset > s.prior.Offset || s.prior.Sequence != end.Header.BaseSequence+1 {
			return dst, ErrJournalGap
		}
		if p.Offset < s.prior.Offset {
			if uint64(len(s.raw)) != s.prior.Offset {
				return dst, ErrJournalGap
			}
			prefix = s.raw[p.Offset:]
		}
		p.Offset = 0
	}
	if p.Offset >= end.Offset {
		return dst, ErrJournalGap
	}
	n := uint64(len(prefix)) + end.Offset - p.Offset
	if n > uint64(MaxImageDelta) || dst.Offset+n > RecoveryJournalMaxCapacityBytes {
		return dst, ErrJournalGap
	}
	h := &dst.Header
	if dst.Offset+n > h.Capacity {
		if !h.AdaptiveCapacity || dst.Offset+n > h.MaxCapacity || h.RecycleCount == ^uint64(0) {
			return dst, ErrJournalGap
		}
		h.Capacity = min(h.MaxCapacity, max(h.Capacity*2, dst.Offset+n))
		h.RecycleCount++
		hdr, err := d.reserve(name, 0, recoveryJournalRegionStart+h.Capacity, recoveryJournalRegionStart)
		if err != nil {
			return dst, err
		}
		if _, err = EncodeRecoveryJournalHeader(hdr, *h); err != nil {
			return dst, err
		}
		copy(hdr[RecoveryJournalHeaderSize:], hdr[:RecoveryJournalHeaderSize])
	}
	data, err := d.reserve(name, dst.FileOffset(), 0, n)
	if err != nil {
		return dst, err
	}
	copy(data, prefix)
	if _, err = r.file.ReadAt(data[len(prefix):], int64(p.FileOffset())); err != nil {
		return dst, err
	}
	if crossing {
		if err := appendImageBatches(data[:len(prefix)], p.Generation, s.prior, &dst); err != nil {
			return dst, err
		}
		p.Generation = s.confirmed
	}
	if err := appendImageBatches(data[len(prefix):], p.Generation, end, &dst); err != nil {
		return dst, err
	}
	return dst, nil
}

// Verify every original checksum and boundary before translating the
// generation in private output scratch. Never modify the source bytes.
func appendImageBatches(data []byte, source uint64, end RecoveryPosition, dst *RecoveryPosition) error {
	for len(data) > 0 {
		rec, k, e := scanRecoveryRecord(data, dst.Header.SectorSize, dst.Sequence, nil, true)
		if e != nil {
			return e
		}
		if rec.Kind != RecoveryRecordKindBatch || rec.Generation != source+1 || k <= 0 || k > len(data) {
			return ErrJournalGap
		}
		source++
		dst.Generation++
		dst.Sequence++
		dst.Offset += uint64(k)
		if source == dst.Generation {
			data = data[k:]
			continue
		}
		binary.LittleEndian.PutUint64(data[16:], dst.Generation)
		body := RecoveryJournalRecordPrefixSize + int(binary.LittleEndian.Uint32(data[28:]))
		sum := PageChecksum(data[:body])
		binary.LittleEndian.PutUint32(data[body:], sum)
		binary.LittleEndian.PutUint32(data[body+4:], ^sum)
		data = data[k:]
	}
	if dst.Sequence != end.Sequence || source != end.Generation {
		return ErrJournalGap
	}
	return nil
}
