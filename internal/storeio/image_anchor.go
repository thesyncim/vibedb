package storeio

import (
	"crypto/sha256"
	"encoding/binary"

	"github.com/thesyncim/vibedb/internal/imageblock"
)

// imageAnchor is armed only by a checkpoint under the table writer gate.
// Recycle extends it through the records that will leave the live window.
type imageAnchor struct {
	unread     bool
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
	s.startup = false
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
	s.startup = false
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
	return a.scanTo(r, end, digest, true)
}

// A recovered header records the final sequence but not the old byte
// offset. In that case end.Offset is a hard upper bound on the scan.
func (a *imageAnchor) scanTo(r *RecoveryJournal, end RecoveryPosition, digest *[32]byte, exact bool) bool {
	stream := recoveryRecordStream{file: r.file, capacity: end.Offset}
	return a.scanStream(&stream, end, digest, exact)
}

func (a *imageAnchor) scanStream(stream *recoveryRecordStream, end RecoveryPosition, digest *[32]byte, exact bool) bool {
	p := a.position
	if a.proof == ([32]byte{}) || !sameImageWindow(p.Header, end.Header) || p.Offset > end.Offset {
		return false
	}
	if p == end {
		return true
	}
	if cap(stream.buffer) == 0 {
		block := imageblock.Borrow()
		defer block.Release()
		stream.buffer = block[:0]
	}
	h := sha256.New()
	proof := a.proof
	for p.Offset < end.Offset && p.Sequence < end.Sequence {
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
	if p.Sequence != end.Sequence || p.Generation != end.Generation || (exact && p.Offset != end.Offset) {
		return false
	}
	if digest != nil {
		h.Sum(digest[:0])
	}
	end.Offset = p.Offset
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

// PreviousImageWindow returns a candidate for a publisher hint only.
// Reattaching still requires the checkpoint and a verified record chain.
func (r *RecoveryJournal) PreviousImageWindow() (RecoveryJournalHeader, bool) {
	if r == nil || r.header.ImageProof == [32]byte{} {
		return RecoveryJournalHeader{}, false
	}
	h, ok := r.foldedHeader(r.scratch)
	return h, ok && h.BaseGeneration < r.header.BaseGeneration && h.BaseSequence <= r.header.BaseSequence
}

// RecoverRotation runs under the table writer gate. Prefer an existing
// tracker. After process loss the new window may have overwritten the
// acknowledged prefix while leaving every unread record in place.
func (s *ImageSplit) RecoverRotation(j *RecoveryJournal, from RecoveryPosition, rotation *ImageRotation, buf []byte) bool {
	if j == nil || rotation == nil {
		return false
	}
	end := j.Position()
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed || (rotation.header != end.Header && !end.Header.GrewFrom(rotation.header)) {
		return false
	}
	if len(s.windows) != 0 {
		if !s.verifyRetained(from, end, rotation.proof, rotation.header.BaseSequence, rotation.header.ImageProof, buf) {
			return false
		}
		s.startup = false
		return true
	}
	h, ok := j.foldedHeader(buf)
	if !ok || (h != from.Header && !h.GrewFrom(from.Header)) {
		return false
	}
	from.Header = h
	return s.retainRotation(j, from, rotation.proof, buf)
}

// retainRotation appends one authenticated physical window to a private
// or locked tracker. The caller has matched the inactive journal header.
func (s *ImageSplit) retainRotation(j *RecoveryJournal, from RecoveryPosition, proof [32]byte, buf []byte) bool {
	h, end := from.Header, j.header
	if j.cursor > from.Offset || j.hasBufferedBytes.Load() || from.Sequence == 0 || end.BaseSequence < from.Sequence || end.BaseSequence == ^uint64(0) {
		return false
	}
	// A checkpoint consumes no generation. A structural split consumes one.
	count := end.BaseSequence + 1 - from.Sequence
	if end.BaseGeneration < from.Generation || end.BaseGeneration-from.Generation < count || end.BaseGeneration-from.Generation-count > 1 {
		return false
	}
	a := imageAnchor{position: from, proof: proof}
	limit := RecoveryPosition{Header: h, Offset: min(h.Capacity, end.Capacity), Generation: from.Generation + count, Sequence: end.BaseSequence + 1}
	stream := recoveryRecordStream{file: j.file, capacity: limit.Offset, buffer: buf[:0]}
	if !a.scanStream(&stream, limit, nil, false) || a.proof != end.ImageProof {
		return false
	}
	// Reuse the verified read-ahead when the suffix fits in one window.
	var scanned []byte
	if stream.start == from.Offset {
		scanned = stream.buffer
	}
	if !s.saveScannedWindow(j.file, from.Offset, a.position, end.BaseGeneration, scanned) {
		return false
	}
	s.confirmed = end.BaseGeneration
	s.reclaimable.Store(true)
	s.anchor = imageAnchor{position: end.windowStart(), proof: end.ImageProof}
	return true
}

// The writer gate and s.mu protect the saved window. Each split may
// consume one extra physical generation between consecutive windows.
func (s *ImageSplit) verifyRetained(from, end RecoveryPosition, proof [32]byte, last uint64, want [32]byte, buf []byte) bool {
	n, ok := s.retainedLocked(from, end)
	if !ok || n <= 0 {
		return false
	}
	stream := recoveryRecordStream{capacity: uint64(n), buffer: s.raw}
	if s.file != nil {
		stream.scratch = s.file
		stream.buffer = buf[:0]
	}
	seq, gen := from.Sequence, from.Generation
	var at uint64
	for i, w := range s.windows {
		if i > 0 {
			if w.baseSequence() != seq-1 || w.start != 0 || w.base < gen || w.base-gen > 1 {
				return false
			}
			gen = w.base
		}
		if w.end < w.start || uint64(w.end-w.start) > stream.capacity-at {
			return false
		}
		stop := at + uint64(w.end-w.start)
		for at < stop {
			raw, err := stream.imageRecord(at, from.Header.SectorSize, int64(s.head))
			if err != nil || uint64(len(raw)) > stop-at {
				return false
			}
			rec, k, err := scanRecoveryRecord(raw, from.Header.SectorSize, seq, nil, true)
			if err != nil || k != len(raw) || seq > last || rec.Kind == RecoveryRecordKindDeltaBatch || gen == ^uint64(0) || rec.Generation != gen+1 {
				return false
			}
			proof = chainRecord(proof, raw, rec.Kind)
			at += uint64(k)
			seq++
			gen++
		}
		if seq != w.sequence || gen != w.generation {
			return false
		}
	}
	if at != stream.capacity || end.Header.BaseGeneration < gen || end.Header.BaseGeneration-gen > 1 {
		return false
	}
	return seq == last+1 && proof == want
}

func (h RecoveryJournalHeader) windowStart() RecoveryPosition {
	return RecoveryPosition{Header: h, Sequence: h.BaseSequence + 1, Generation: h.BaseGeneration}
}

// HasRecoveredImage reports a replayed atomic window whose bytes may
// still be needed by a reconnecting publisher. Check only at table open.
func (r *RecoveryJournal) HasRecoveredImage() bool {
	return r != nil && r.openedEnd != 0 && r.cursor == 0 && r.openedEnd <= r.header.Capacity
}

// A hint can outlive its journal window. Check both header slots before
// reserving memory or spill space and again before a publisher can resume.
func (r *RecoveryJournal) foldedHeader(buf []byte) (RecoveryJournalHeader, bool) {
	if len(buf) < RecoveryJournalHeaderSize {
		return RecoveryJournalHeader{}, false
	}
	if _, err := readFullAt(r.file, buf[:RecoveryJournalHeaderSize], int64(r.headerSlot^1)*RecoveryJournalHeaderSize); err != nil {
		return RecoveryJournalHeader{}, false
	}
	h, err := DecodeRecoveryJournalHeader(buf)
	return h, err == nil && h.RecycleCount < r.header.RecycleCount && h.RecycleCount+1 == r.header.RecycleCount &&
		h.StoreID == r.header.StoreID && h.JournalID == r.header.JournalID && h.SectorSize == r.header.SectorSize && r.openedEnd <= h.Capacity
}

// splitEnd locates the last record of a structural rotation. The retention
// floor can fall inside a record and the new journal can cover its prefix.
// Treat this as a candidate only. RecoverRotation must verify every byte
// from the exact publisher checkpoint before exposing the window.
func (r *RecoveryJournal) splitEnd(h RecoveryJournalHeader, start uint64) (RecoveryPosition, bool) {
	last := r.header.BaseSequence
	generation := r.header.BaseGeneration - 1
	limit := min(h.Capacity, r.header.Capacity)
	if last <= h.BaseSequence || last == ^uint64(0) || generation < h.BaseGeneration || generation-h.BaseGeneration != last-h.BaseSequence || start >= limit {
		return RecoveryPosition{}, false
	}
	block := imageblock.Borrow()
	defer block.Release()
	sector := uint64(h.SectorSize)
	for at := start; at < limit; {
		n := min(uint64(len(block)), limit-at)
		if _, err := readFullAt(r.file, block[:n], int64(recoveryJournalRegionStart+at)); err != nil {
			break
		}
		for off := uint64(0); off+RecoveryJournalRecordPrefixSize <= n; off += sector {
			b := block[off:n]
			if binary.LittleEndian.Uint32(b) != recoveryRecordMagic || binary.LittleEndian.Uint64(b[8:]) != last || binary.LittleEndian.Uint64(b[16:]) != generation {
				continue
			}
			size, ok := imageRecordSize(b, h.SectorSize)
			if ok && size > 0 && uint64(size) <= limit-at-off {
				return RecoveryPosition{Header: h, Generation: generation, Sequence: last + 1, Offset: at + off + uint64(size)}, true
			}
		}
		at += n
	}
	return RecoveryPosition{}, false
}

// PreserveFold saves the previous journal suffix before the first writer
// can overwrite it. A checkpoint hint is never evidence of a commit.
// RecoverFold or RecoverRotation must authenticate the retained records.
func (s *ImageSplit) PreserveFold(r *RecoveryJournal, base, seq, offset uint64) bool {
	if r == nil || base == 0 || base >= r.header.BaseGeneration || seq >= r.header.BaseSequence || offset%uint64(r.header.SectorSize) != 0 || r.header.BaseSequence == ^uint64(0) {
		return false
	}
	h, ok := r.foldedHeader(r.scratch)
	if !ok || h.BaseGeneration != base || h.BaseSequence != seq {
		return false
	}
	var end RecoveryPosition
	if r.HasRecoveredImage() || (r.header.BaseGeneration-base == r.header.BaseSequence-seq && r.reopenFold(base, seq)) {
		if offset >= r.openedEnd {
			return false
		}
		end = RecoveryPosition{Header: h, Offset: r.openedEnd, Generation: r.header.BaseGeneration, Sequence: r.header.BaseSequence + 1}
	} else {
		if r.header.ImageProof == [32]byte{} {
			return false
		}
		offset = max(offset, r.cursor)
		end, ok = r.splitEnd(h, offset)
		if !ok {
			return false
		}
	}
	s.Acknowledge(RecoveryPosition{Header: h, Offset: offset})
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed || len(s.windows) != 0 || !s.saveWindow(r.file, offset, end, r.header.BaseGeneration) {
		return false
	}
	s.confirmed = r.header.BaseGeneration
	// Growth may reuse the old header slot before the publisher returns.
	// Keep its verified identity in the inactive anchor until the next cut.
	s.anchor = imageAnchor{position: end}
	if end.Generation != r.header.BaseGeneration {
		// Continue the header proof through new splits while the publisher
		// is offline. The old suffix is still untrusted until reattachment.
		s.anchor = imageAnchor{position: r.header.windowStart(), proof: r.header.ImageProof}
	}
	s.startup = true
	// A rounded retention floor can keep already published bytes alive.
	// Release even a small startup buffer once its window is acknowledged.
	s.reclaimable.Store(true)
	return true
}

// RecoverFold permits writes over unpublished bytes only with verified retention.
// A nonempty live window requires a checkpoint proof, even if the old
// generation and sequence happen to match.
func (s *ImageSplit) RecoverFold(r *RecoveryJournal, from RecoveryPosition, proof [32]byte, buf []byte) bool {
	if r == nil || r.openedEnd == 0 || r.openedEnd < from.Offset || r.openedEnd > r.header.Capacity ||
		r.header.BaseSequence == ^uint64(0) || r.header.BaseSequence+1 < from.Sequence || r.header.BaseGeneration < from.Generation ||
		r.header.BaseSequence+1-from.Sequence != r.header.BaseGeneration-from.Generation ||
		(r.cursor != 0 && proof == [32]byte{}) {
		return false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return false
	}
	h := s.anchor.position.Header
	if s.startup {
		if h != from.Header && !h.GrewFrom(from.Header) {
			return false
		}
		if from.Offset < r.openedEnd {
			return proof != [32]byte{} && s.verifyRetained(from, r.Position(), proof, r.header.BaseSequence, r.openedProof, buf)
		}
	} else {
		var ok bool
		h, ok = r.foldedHeader(buf)
		if !ok || (h != from.Header && !h.GrewFrom(from.Header)) {
			return false
		}
	}
	end := RecoveryPosition{Header: h, Offset: r.openedEnd, Generation: r.header.BaseGeneration, Sequence: r.header.BaseSequence + 1}
	if r.cursor > from.Offset && r.openedEnd != from.Offset {
		return false
	}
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
	if !s.saveWindow(r.file, from.Offset, end, end.Generation) {
		return false
	}
	s.confirmed = end.Generation
	return true
}

// CanRecoverFold includes a split whose new window already has writes.
// Do not scan inactive records without a retention hint.
func (r *RecoveryJournal) CanRecoverFold() bool {
	return r != nil && (r.HasRecoveredImage() || r.header.ImageProof != [32]byte{})
}

func (r *RecoveryJournal) reopenFold(base, seq uint64) bool {
	if !r.CanRecoverFold() || r.cursor != 0 || r.openedEnd != 0 || r.header.BaseSequence == ^uint64(0) {
		return false
	}
	h, ok := r.foldedHeader(r.scratch)
	if !ok || h.BaseGeneration != base || h.BaseSequence != seq || seq >= r.header.BaseSequence {
		return false
	}
	start := h.windowStart()
	a := imageAnchor{position: start, proof: start.imageProof([32]byte{})}
	end := RecoveryPosition{Header: h, Offset: min(h.Capacity, r.header.Capacity), Generation: r.header.BaseGeneration, Sequence: r.header.BaseSequence + 1}
	if !a.scanTo(r, end, nil, false) || a.proof != r.header.ImageProof {
		return false
	}
	r.openedEnd, r.openedProof = a.position.Offset, a.proof

	return true
}

// BindReplayFold arms the first recycle during private recovery only.
func (r *RecoveryJournal) BindReplayFold() { r.foldOnReplay = true }

// IsReplayFold distinguishes a full recovery chain from a split chain
// rooted at a publisher checkpoint. Caller holds the table writer gate.
func (r *RecoveryJournal) IsReplayFold() bool {
	return r.openedEnd != 0 && r.header.ImageProof != [32]byte{} && r.header.ImageProof == r.openedProof
}

// KeepReplayWindow leaves the accepted journal live for ordinary appends.
func (r *RecoveryJournal) KeepReplayWindow() { r.foldOnReplay = false }

// LiveReplayWindow is meaningful only during catalog open, before writers.
func (r *RecoveryJournal) LiveReplayWindow() bool {
	return r != nil && r.openedEnd != 0 && r.cursor == r.openedEnd
}
