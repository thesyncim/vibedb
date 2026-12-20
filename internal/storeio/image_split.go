package storeio

import (
	"encoding/binary"
	"sync/atomic"
)

const splitRetentionBytes = 1 << 20

// ImageSplit retains unacknowledged journal ranges across row-preserving
// splits. Only the table writer touches the chain. Advance can acknowledge
// a copied frame after a newer split has already captured its journal.
type ImageSplit struct {
	ack       atomic.Uint64
	pending   bool
	windows   []splitWindow
	raw       []byte
	confirmed uint64
}

type splitWindow struct {
	base, baseSequence   uint64
	start, end           uint64 // physical record offsets within this window
	generation, sequence uint64 // position immediately before the split
}

// Acknowledge publishes a coherent (base generation, offset) pair even
// when the writer is midway through a split. The journal fits in 45,043
// sectors and table generations use 48 bits. Fail closed on wider inputs.
func (s *ImageSplit) Acknowledge(p RecoveryPosition) {
	if p.Header.BaseGeneration >= 1<<48 || p.Offset > RecoveryJournalMaxCapacityBytes || p.Offset%RecoveryJournalMinSectorSize != 0 {
		s.ack.Store(0)
		return
	}
	s.ack.Store(p.Header.BaseGeneration<<16 | p.Offset/RecoveryJournalMinSectorSize)
}

// Capture runs just before the physical split. Never let a retention miss
// block a local write. An unconfirmed chain cannot be used for replay.
func (s *ImageSplit) Capture(r *RecoveryJournal, generation uint64) {
	last := s.confirmed
	s.confirmed = 0
	s.pending = false
	p := r.Position()
	if r == nil || p.Generation != generation || r.hasBufferedBytes.Load() {
		return
	}
	ack := s.ack.Load()
	base, offset := ack>>16, (ack&0xffff)*RecoveryJournalMinSectorSize
	if base == 0 {
		return
	}
	var start uint64
	if base == p.Header.BaseGeneration {
		s.raw = s.raw[:0]
		s.windows = s.windows[:0]
		start = offset
	} else {
		if last == 0 || last != p.Header.BaseGeneration || len(s.windows) == 0 || s.windows[len(s.windows)-1].sequence != p.Header.BaseSequence+1 {
			return
		}
		// An acknowledgement may have overtaken the oldest saved ranges.
		s.trim(base, offset)
	}
	if start > p.Offset {
		return
	}
	// Count the pointer-free descriptors as well as payload against the
	// same per-table bound. Grow geometrically, never past the budget.
	const windowBytes = 6 * 8
	if len(s.windows) == cap(s.windows) {
		if p.Offset-start > uint64(splitRetentionBytes-len(s.raw)) {
			return
		}
		available := splitRetentionBytes - len(s.raw) - int(p.Offset-start)
		n := min(max(2, 2*len(s.windows)), available/windowBytes)
		if n <= len(s.windows) {
			return
		}
		w := make([]splitWindow, len(s.windows), n)
		copy(w, s.windows)
		s.windows = w
	}
	limit := splitRetentionBytes - cap(s.windows)*windowBytes
	if p.Offset-start > uint64(limit-len(s.raw)) {
		return
	}
	old := len(s.raw)
	n := old + int(p.Offset-start)
	if cap(s.raw) < n || cap(s.raw) > limit {
		raw := make([]byte, n, min(limit, max(n, cap(s.raw)*2)))
		copy(raw, s.raw)
		s.raw = raw
	} else {
		s.raw = s.raw[:n]
	}
	if n > old {
		if _, err := r.file.ReadAt(s.raw[old:], int64(recoveryJournalRegionStart+start)); err != nil {
			return
		}
	}
	s.windows = append(s.windows, splitWindow{
		base: p.Header.BaseGeneration, baseSequence: p.Header.BaseSequence,
		start: start, end: p.Offset, generation: p.Generation, sequence: p.Sequence,
	})
	s.pending = true
}

// trim drops only prefixes that the external WAL has already synced.
func (s *ImageSplit) trim(base, offset uint64) {
	skip := 0
	for i, w := range s.windows {
		if w.base == base {
			if offset < w.start || offset > w.end {
				return
			}
			skip += int(offset - w.start)
			if i != 0 {
				s.windows = s.windows[:copy(s.windows, s.windows[i:])]
			}
			s.windows[0].start = offset
			if skip != 0 {
				s.raw = s.raw[:copy(s.raw, s.raw[skip:])]
			}
			return
		}
		skip += int(w.end - w.start)
	}
}

// Confirm binds the chain to exactly one further structural generation.
func (s *ImageSplit) Confirm(r *RecoveryJournal, generation uint64) {
	if !s.pending {
		return
	}
	s.pending = false
	w := s.windows[len(s.windows)-1]
	p := r.Position()
	if generation == w.generation+1 && p.Header.BaseGeneration == generation && p.Offset == 0 && p.Sequence == w.sequence {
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
	var windows []splitWindow
	if !sameImageWindow(p.Header, end.Header) {
		if s.confirmed == 0 || s.confirmed != end.Header.BaseGeneration {
			return dst, ErrJournalGap
		}
		s.trim(p.Header.BaseGeneration, p.Offset)
		windows = s.windows
		if len(windows) == 0 || windows[0].start != p.Offset || windows[0].base != p.Header.BaseGeneration || windows[0].baseSequence != p.Header.BaseSequence || windows[len(windows)-1].sequence != end.Header.BaseSequence+1 {
			return dst, ErrJournalGap
		}
		prefix = s.raw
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
	at := 0
	for i, w := range windows {
		if i > 0 && (w.base != p.Generation || w.baseSequence+1 != dst.Sequence || w.start != 0) {
			return dst, ErrJournalGap
		}
		stop := at + int(w.end-w.start)
		if stop > len(prefix) {
			return dst, ErrJournalGap
		}
		limit := RecoveryPosition{Generation: w.generation, Sequence: w.sequence}
		if err := appendImageBatches(data[at:stop], p.Generation, limit, &dst); err != nil {
			return dst, err
		}
		p.Generation = w.generation + 1
		at = stop
	}
	if at != len(prefix) {
		return dst, ErrJournalGap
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
