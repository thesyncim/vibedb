package storeio

import (
	"crypto/sha256"
	"encoding/binary"

	"github.com/thesyncim/vibedb/internal/imageblock"
)

// imageAnchor is armed only by a checkpoint under the table writer gate.
// Recycle extends it through the records that will leave the live window.
type imageAnchor struct {
	position   RecoveryPosition
	proof      [32]byte
	generation uint64
}

func (p RecoveryPosition) imageProof(digest [32]byte) [32]byte {
	// The header encoder returns its destination slice. Borrow that storage
	// so it need not escape once per table during a cold restart.
	block := imageblock.Borrow()
	defer block.Release()
	b := block[:RecoveryJournalHeaderSize+24+32]
	if _, err := EncodeRecoveryJournalHeader(b, p.Header); err != nil {
		return [32]byte{}
	}
	tail := b[RecoveryJournalHeaderSize:]
	binary.LittleEndian.PutUint64(tail, p.Offset)
	binary.LittleEndian.PutUint64(tail[8:], p.Sequence)
	binary.LittleEndian.PutUint64(tail[16:], p.Generation)
	copy(tail[24:], digest[:])
	return sha256.Sum256(b)
}

func (s *ImageSplit) Anchor(p RecoveryPosition, digest [32]byte) {
	s.anchor = imageAnchor{position: p, proof: p.imageProof(digest)}
}

// ImageOrigin keeps the proof start across publisher restarts. The live
// header may have grown since the checkpoint. Keep the original binding
// and reconstruct the read position only after verifying the live window.
type ImageOrigin struct {
	proof                        [32]byte
	offset, sequence, generation uint64
}

func (p RecoveryPosition) Origin(digest [32]byte) ImageOrigin {
	return ImageOrigin{p.imageProof(digest), p.Offset, p.Sequence, p.Generation}
}

func (p RecoveryPosition) RecycledOrigin() ImageOrigin {
	return ImageOrigin{p.Header.ImageProof, 0, p.Header.BaseSequence + 1, p.Header.BaseGeneration}
}

func (s *ImageSplit) ResumeAnchor(h RecoveryJournalHeader, origin ImageOrigin) {
	s.anchor = imageAnchor{position: RecoveryPosition{Header: h, Generation: origin.generation, Sequence: origin.sequence, Offset: origin.offset}, proof: origin.proof}
}

// ObserveCommit consumes an already verified ReadCommit result under the
// source writer gate. An aborted publication is harmless. Resume will
// require the complete suffix before it accepts a recycled base.
func (s *ImageSplit) ObserveCommit(from, to RecoveryPosition, raw []byte) {
	if s.anchor.position != from || s.anchor.proof == ([32]byte{}) || to.Offset <= from.Offset || to.Offset-from.Offset > uint64(len(raw)) {
		return
	}
	data := raw[len(raw)-int(to.Offset-from.Offset):]
	if len(data) < RecoveryJournalRecordPrefixSize {
		return
	}
	s.anchor.proof = chainRecord(s.anchor.proof, data, binary.LittleEndian.Uint16(data[4:]))
	s.anchor.position = to
}

// AfterRecycle verifies that the new base covers exactly the saved cut.
// The caller must still check any newer appends under the writer gate.
func (p RecoveryPosition) AfterRecycle(h RecoveryJournalHeader, digest [32]byte) (RecoveryPosition, bool) {
	if h.ImageProof == ([32]byte{}) || h.StoreID != p.Header.StoreID || h.JournalID != p.Header.JournalID ||
		h.SectorSize != p.Header.SectorSize || h.RecycleCount <= p.Header.RecycleCount ||
		p.Sequence == 0 || h.BaseSequence != p.Sequence-1 || h.BaseGeneration < p.Generation || h.BaseGeneration-p.Generation > 1 ||
		h.ImageProof != p.imageProof(digest) {
		return p, false
	}
	return RecoveryPosition{Header: h, Generation: h.BaseGeneration, Sequence: p.Sequence}, true
}

// chainRecord binds the decision identity, sequence and payload. The
// generation and checksum differ on the two sides of a structural split.
// Both sides verify those fields independently before calling this.
func chainRecord(proof [32]byte, raw []byte, kind uint16) [32]byte {
	end := RecoveryJournalRecordPrefixSize + int(binary.LittleEndian.Uint32(raw[28:]))
	if kind == RecoveryRecordKindPut || kind == RecoveryRecordKindDelete {
		end += int(binary.LittleEndian.Uint32(raw[24:]))
	}
	h := sha256.New()
	h.Write(proof[:])
	h.Write(raw[:16])
	h.Write(raw[24:end])
	return [32]byte(h.Sum(proof[:0]))
}

// extend reads only the suffix of this window. A miss disables the proof
// for this recycle without changing the table's commit or sync policy.
func (a *imageAnchor) extend(r *RecoveryJournal, end RecoveryPosition) bool {
	return a.scan(r, end, nil)
}

// ImagePrefix authenticates the physical checkpoint bytes and the logical
// commit chain in one pass. The latter can survive reuse of the prefix.
func (r *RecoveryJournal) ImagePrefix(end RecoveryPosition) (digest, proof [32]byte, ok bool) {
	if r == nil || end.Offset > r.cursor || end.Header != r.header {
		return
	}
	start := end.Header.windowStart()
	a := imageAnchor{position: start, proof: start.imageProof([32]byte{})}
	if !a.scan(r, end, &digest) {
		return
	}
	return digest, a.proof, true
}

// ExtendImagePrefix consumes a validated WAL frame in source coordinates.
func (p RecoveryPosition) ExtendImagePrefix(proof [32]byte, data []byte) [32]byte {
	for len(data) > 0 {
		rec, n, err := scanRecoveryRecord(data, p.Header.SectorSize, p.Sequence, nil, true)
		if err != nil || n <= 0 || n > len(data) || rec.Generation != p.Generation+1 || rec.Kind == RecoveryRecordKindDeltaBatch {
			return [32]byte{}
		}
		proof = chainRecord(proof, data[:n], rec.Kind)
		data = data[n:]
		p.Generation++
		p.Sequence++
	}
	return proof
}

func (a *imageAnchor) scan(r *RecoveryJournal, end RecoveryPosition, digest *[32]byte) bool {
	p := a.position
	if a.proof == ([32]byte{}) || !sameImageWindow(p.Header, end.Header) || p.Offset > end.Offset {
		return false
	}
	if p == end {
		return true
	}
	block := imageblock.Borrow()
	defer block.Release()
	stream := recoveryRecordStream{file: r.file, capacity: end.Offset, buffer: block[:0]}
	h := sha256.New()
	proof := a.proof
	for p.Offset < end.Offset {
		raw, err := stream.imageRecord(p.Offset, p.Header.SectorSize, recoveryJournalRegionStart)
		if err != nil {
			return false
		}
		rec, n, err := scanRecoveryRecord(raw, p.Header.SectorSize, p.Sequence, nil, true)
		if err != nil || n != len(raw) || rec.Generation != p.Generation+1 || rec.Kind == RecoveryRecordKindDeltaBatch ||
			p.Sequence == ^uint64(0) || p.Generation == ^uint64(0) {
			return false
		}
		if digest != nil {
			h.Write(raw)
		}
		proof = chainRecord(proof, raw, rec.Kind)
		p.Offset += uint64(n)
		p.Sequence++
		p.Generation++
	}
	if p.Sequence != end.Sequence || p.Generation != end.Generation {
		return false
	}
	if digest != nil {
		h.Sum(digest[:0])
	}
	a.position, a.proof = end, proof
	return true
}

// ImageRotation holds one running proof per affected table. A group can
// straddle the last recycle. Keep its candidate private until all decision
// participants have been checked.
type ImageRotation struct {
	header           RecoveryJournalHeader
	proof, candidate [32]byte
	boundary         int
}

func (p RecoveryPosition) PendingRotation(h RecoveryJournalHeader, digest [32]byte) *ImageRotation {
	if h.ImageProof == ([32]byte{}) || h.StoreID != p.Header.StoreID || h.JournalID != p.Header.JournalID ||
		h.SectorSize != p.Header.SectorSize || h.RecycleCount <= p.Header.RecycleCount ||
		p.Sequence == 0 || h.BaseSequence < p.Sequence || h.BaseSequence == ^uint64(0) ||
		h.BaseGeneration < p.Generation || h.BaseSequence-p.Sequence >= h.BaseGeneration-p.Generation {
		return nil
	}
	proof := p.imageProof(digest)
	if proof == ([32]byte{}) {
		return nil
	}
	return &ImageRotation{header: h, proof: proof}
}

// Advance commits one verified frame. A nil suffix before the boundary
// means that more historical records are required to prove the new base.
func (r *ImageRotation) Advance(data []byte) (RecoveryPosition, []byte, bool) {
	r.proof = r.candidate
	if r.boundary == 0 {
		return RecoveryPosition{}, nil, false
	}
	return RecoveryPosition{Header: r.header, Generation: r.header.BaseGeneration, Sequence: r.header.BaseSequence + 1}, data[r.boundary:], true
}

// VerifyRetention authenticates a detached cursor's unpublished suffix
// against the current source header. Leave the cursor at the saved cut:
// normal publication must still check transaction decisions and sync WAL.
func (s *ImageSplit) VerifyRetention(from, end RecoveryPosition, r *ImageRotation, buf []byte) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if r == nil || (r.header != end.Header && !end.Header.GrewFrom(r.header)) {
		return false
	}
	n, ok := s.retainedLocked(from, end)
	if !ok || n <= 0 {
		return false
	}
	stream := recoveryRecordStream{capacity: uint64(n), buffer: s.raw}
	if s.file != nil {
		stream.scratch = s.file
		stream.buffer = buf[:0]
	}
	proof := r.proof
	seq := from.Sequence
	for at := uint64(0); at < stream.capacity; {
		raw, err := stream.imageRecord(at, from.Header.SectorSize, int64(s.head))
		if err != nil {
			return false
		}
		rec, k, err := scanRecoveryRecord(raw, from.Header.SectorSize, seq, nil, true)
		if err != nil || k != len(raw) || seq > r.header.BaseSequence || rec.Kind == RecoveryRecordKindDeltaBatch {
			return false
		}
		proof = chainRecord(proof, raw, rec.Kind)
		at += uint64(k)
		seq++
	}
	return seq == r.header.BaseSequence+1 && proof == r.header.ImageProof
}

func (h RecoveryJournalHeader) windowStart() RecoveryPosition {
	return RecoveryPosition{Header: h, Sequence: h.BaseSequence + 1, Generation: h.BaseGeneration}
}

// HasRecoveredImage reports a replayed atomic window whose bytes may
// still be needed by a reconnecting publisher. Check only at table open.
func (r *RecoveryJournal) HasRecoveredImage() bool {
	return r != nil && r.openedEnd != 0 && r.cursor == 0 && r.openedEnd <= r.header.Capacity
}

// RecoverFold permits newer writes to cover acknowledged bytes only.
// A nonempty live window requires a checkpoint proof, even if the old
// generation and sequence happen to match.
func (s *ImageSplit) RecoverFold(r *RecoveryJournal, from RecoveryPosition, proof [32]byte, buf []byte) bool {
	if r == nil || r.openedEnd == 0 || r.openedEnd < from.Offset || r.openedEnd > r.header.Capacity ||
		r.header.BaseSequence == ^uint64(0) || r.header.BaseSequence+1 < from.Sequence || r.header.BaseGeneration < from.Generation ||
		r.header.BaseSequence+1-from.Sequence != r.header.BaseGeneration-from.Generation ||
		(r.cursor != 0 && (proof == [32]byte{} || (r.cursor > from.Offset && r.openedEnd != from.Offset))) ||
		len(buf) < RecoveryJournalHeaderSize {
		return false
	}
	if _, err := readFullAt(r.file, buf[:RecoveryJournalHeaderSize], int64(r.headerSlot^1)*RecoveryJournalHeaderSize); err != nil {
		return false
	}
	h, err := DecodeRecoveryJournalHeader(buf)
	if err != nil || h.RecycleCount+1 != r.header.RecycleCount ||
		(h != from.Header && !h.GrewFrom(from.Header)) || h.StoreID != r.header.StoreID ||
		h.JournalID != r.header.JournalID || h.SectorSize != r.header.SectorSize || r.openedEnd > h.Capacity {
		return false
	}
	end := RecoveryPosition{Header: h, Offset: r.openedEnd, Generation: r.header.BaseGeneration, Sequence: r.header.BaseSequence + 1}
	start := h.windowStart()
	if r.cursor != 0 {
		start = from
		start.Header = h
	} else {
		proof = start.imageProof([32]byte{})
	}
	a := imageAnchor{position: start, proof: proof}
	if !a.extend(r, end) || a.proof != r.openedProof {
		return false
	}
	if from.Offset == end.Offset {
		return r.cursor != 0 && from.Sequence == end.Sequence && from.Generation == end.Generation
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed || len(s.windows) != 0 || !s.saveWindow(r.file, from.Offset, end, end.Generation) {
		return false
	}
	s.confirmed = end.Generation
	return true
}
