package storeio

import (
	"os"
	"sync"
	"sync/atomic"

	"github.com/thesyncim/vibedb/internal/scratchlease"
	"github.com/thesyncim/vibedb/pkg/imageblock"
	"github.com/thesyncim/vibemem/spill"
)

const splitRetentionBytes = 1 << 20
const splitWindowBytes = 3*8 + 2*4

// Only shrink after a large backlog. Small bursts should not cause repeated
// growth and reclamation on every rotation.
func (s *ImageSplit) largeHistory() bool {
	return cap(s.windows) > imageblock.Size/splitWindowBytes
}

// The caller holds mu and has excluded pinned readers. Copy the remaining
// boundaries into the ordinary two-slot lease so the next capture can use
// the full retention budget again.
func (s *ImageSplit) keepWindows(from int) {
	live := s.windows[from:]
	if len(live) <= len(firstWindows{}) && s.largeHistory() {
		s.windows = append(smallWindows.Acquire()[:0], live...)
	} else if from != 0 {
		s.windows = s.windows[:copy(s.windows, live)]
	}
}

// Reserve no disk up front. Keep a wrapped tail plus one journal window
// representable by int on 32-bit systems. Individual entries stay bounded.
const splitSpillBytes = 512 << 20

// Only recycle detached, pointer-free storage. A writer may still hold
// the closed tracker, so the tracker itself must retain its identity.
type firstWindows [2]splitWindow
type firstRecords [2 * RecoveryJournalMinSectorSize]byte

var smallWindows scratchlease.WithFirst[firstWindows]
var smallRecords scratchlease.WithFirst[firstRecords]

func (s *ImageSplit) dropWindows() {
	w := s.windows
	s.windows = nil
	if cap(w) == len(firstWindows{}) {
		smallWindows.Release((*firstWindows)(w[:cap(w)]))
	}
}

// Keep one idle buffer per size class across all publishers. Never wait for
// another table while holding the split lock.
type splitBuffer struct {
	sync.Mutex
	raw []byte
}

var mediumSplit, largeSplit splitBuffer

func idleSplit(capacity int) *splitBuffer {
	if capacity <= imageblock.Size {
		return &mediumSplit
	}
	return &largeSplit
}

func borrowSplit(size, capacity, limit int) []byte {
	if capacity <= len(firstRecords{}) && limit >= len(firstRecords{}) {
		return smallRecords.Acquire()[:size]
	}
	if idle := idleSplit(capacity); idle.TryLock() {
		raw := idle.raw
		if cap(raw) >= size && cap(raw) <= min(limit, 2*capacity) {
			idle.raw = nil
			idle.Unlock()
			return raw[:size]
		}
		idle.Unlock()
	}
	return make([]byte, size, capacity)
}

func (s *ImageSplit) dropRaw() {
	raw := s.raw
	s.raw = nil
	releaseSplit(raw)
}

func releaseSplit(raw []byte) {
	if cap(raw) == len(firstRecords{}) {
		smallRecords.Release((*firstRecords)(raw[:cap(raw)]))
		return
	}
	if idle := idleSplit(cap(raw)); cap(raw) > len(firstRecords{}) && idle.TryLock() {
		idle.raw = raw[:0]
		idle.Unlock()
	}
}

// ImageSplit retains unacknowledged journal ranges across row-preserving
// splits. Only the table writer touches the chain. Advance can acknowledge
// a copied frame after a newer split has already captured its journal.
type ImageSplit struct {
	ack       atomic.Uint64
	anchor    imageAnchor
	archive   atomic.Uint32 // 0 absent, 1 cleanup only, otherwise synced size
	pending   bool
	startup   bool // retention captured at catalog open
	windows   []splitWindow
	raw       []byte
	confirmed uint64

	// Close and acknowledgement can race a structural writer. Only
	// acknowledgements that may release large buffers or disk need to join that writer.
	mu          sync.Mutex
	closed      bool
	parked      [32]byte
	reclaimable atomic.Bool
	pin         *splitLease
	scratch     spill.Scratch
	file        *spill.Scratch
	// Logical interval [head,tail). Only head is normalized after trim.
	// A wrapped tail keeps the length unambiguous even for a full file.
	head, tail int
	through    uint64
}

type splitWindow struct {
	base, generation, sequence uint64
	start, end                 uint32 // physical journal offsets only, never translated mirror offsets
}

// Each record advances generation and sequence together. Check this identity
// at both admission points before discarding the redundant base sequence.
func (w splitWindow) baseSequence() uint64 {
	return w.sequence - 1 - (w.generation - w.base)
}

func splitBoundary(base, baseSeq, start, end, gen, seq uint64) (splitWindow, bool) {
	if start > end || end > RecoveryJournalMaxCapacityBytes || gen < base || seq <= baseSeq || seq-1-baseSeq != gen-base {
		return splitWindow{}, false
	}
	return splitWindow{base: base, generation: gen, sequence: seq, start: uint32(start), end: uint32(end)}, true
}

// splitAck is a coherent (base generation, offset) pair in one word. Zero
// means none. The offset counts packed granules and takes 22 bits; the base
// keeps its low 42 bits, which name one generation near any other generation
// of the same table.
type splitAck uint64

const splitAckOffsetBits = 22

const _ = uint64(1<<splitAckOffsetBits-1) - RecoveryJournalMaxCapacityBytes/RecoveryJournalPackedAlignment - 1

func makeSplitAck(p RecoveryPosition) splitAck {
	if p.Header.BaseGeneration == 0 || p.Offset > RecoveryJournalMaxCapacityBytes || p.Offset%RecoveryJournalPackedAlignment != 0 {
		return 0
	}
	return splitAck(p.Header.BaseGeneration<<splitAckOffsetBits | (p.Offset/RecoveryJournalPackedAlignment + 1))
}

// position returns the base generation closest to near, or a zero base when
// there is no acknowledgement.
func (a splitAck) position(near uint64) (base, offset uint64) {
	if a == 0 {
		return 0, 0
	}
	ahead := int64(uint64(a)-near<<splitAckOffsetBits) >> splitAckOffsetBits
	return near + uint64(ahead), (uint64(a)&(1<<splitAckOffsetBits-1) - 1) * RecoveryJournalPackedAlignment
}

// Acknowledge publishes a coherent (base generation, offset) pair even
// when the writer is midway through a split. Fail closed on wider inputs.
func (s *ImageSplit) Acknowledge(p RecoveryPosition) {
	s.ack.Store(uint64(makeSplitAck(p)))
	if s.reclaimable.Load() {
		s.mu.Lock()
		f := s.reclaim(splitAck(s.ack.Load()))
		s.mu.Unlock()
		// Final close can wait for filesystem work. Let the next split
		// proceed once the file is detached.
		f.Close()
	}
}

// reclaim runs under mu. A frame can finish syncing just after Capture
// copied its last record. Keep the split boundary for replay, but close
// the file if the remaining suffix fits in one transfer block.
func (s *ImageSplit) reclaim(ack splitAck) spill.Scratch {
	if s.pin != nil {
		s.pin.reclaim = true
		return spill.Scratch{}
	}
	base, offset := ack.position(s.through)
	if base >= s.through && s.largeHistory() && len(s.windows) > 0 {
		// Confirm can still need the last sequence after the WAL sync.
		s.keepWindows(len(s.windows) - 1)
	}
	if s.file == nil {
		if base >= s.through {
			s.dropRaw()
			s.reclaimable.Store(false)
		}
		return spill.Scratch{}
	}
	if base >= s.through {
		s.raw = s.raw[:0]
		return s.detach()
	}
	s.trim(base, offset)
	n := s.tail - s.head
	if n > imageblock.Size {
		return spill.Scratch{}
	}
	if n > 0 {
		// Spilling released the in-memory prefix. Borrow a bounded suffix
		// and publish it only after both halves of a wrapped read succeed.
		raw := borrowSplit(n, n, imageblock.Size)
		if err := readImageSpill(s.file, raw, int64(s.head)); err != nil {
			releaseSplit(raw)
			return spill.Scratch{}
		}
		s.dropRaw()
		s.raw = raw
	}
	s.raw = s.raw[:n]
	return s.detach()
}

// Capture runs just before the physical split. Never let a retention miss
// block a local write. An unconfirmed chain cannot be used for replay.
func (s *ImageSplit) Capture(r *RecoveryJournal, generation uint64) {
	s.capture(r, generation, 1)
}

// CaptureCheckpoint retains a journal before recycling at the exact
// durable generation. Unlike a split this consumes no logical generation.
func (s *ImageSplit) CaptureCheckpoint(r *RecoveryJournal, generation uint64) {
	s.capture(r, generation, 0)
}

func (s *ImageSplit) capture(r *RecoveryJournal, generation, advance uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return
	}
	s.startup = s.startup && s.anchor.proof != [32]byte{}
	last := s.confirmed
	s.confirmed = 0
	s.pending = false
	p := r.Position()
	if r == nil || p.Generation != generation || r.hasBufferedBytes.Load() {
		return
	}
	if generation+advance >= generation && s.anchor.extend(r, p) {
		s.anchor.generation = generation + advance
		r.imageAnchor = &s.anchor
	}
	ack := splitAck(s.ack.Load())
	base, offset := ack.position(p.Header.BaseGeneration)
	// A parked archive can lag the synced journal by one rotation.
	// Keep that entire window readable until the replacement is durable.
	s.anchor.unread = (s.startup && base != 0 && base < p.Header.BaseGeneration) || (base == p.Header.BaseGeneration && offset < p.Offset)
	if base == 0 {
		return
	}
	var start uint64
	if base == p.Header.BaseGeneration {
		s.release()
		s.raw = s.raw[:0]
		if s.largeHistory() {
			s.dropWindows()
		} else {
			s.windows = s.windows[:0]
		}
		start = offset
	} else {
		if last == 0 || last != p.Header.BaseGeneration || len(s.windows) == 0 || s.windows[len(s.windows)-1].sequence != p.Header.BaseSequence+1 {
			return
		}
		// An acknowledgement may have overtaken the oldest saved ranges.
		s.trim(base, offset)
	}
	if !s.saveWindow(r.file, start, p, generation+advance) {
		return
	}
	s.pending = true
	// An acknowledgement before reclaimable.Store(true) skipped the mutex.
	if latest := splitAck(s.ack.Load()); latest != ack && s.reclaimable.Load() {
		f := s.reclaim(latest)
		f.Close()
	}
}

// saveWindow is shared by live rotation and post-recovery reattachment.
// The caller holds s.mu and confirms the new base before exposing it.
func (s *ImageSplit) saveWindow(file *os.File, start uint64, p RecoveryPosition, through uint64) bool {
	return s.saveScannedWindow(file, start, p, through, nil)
}

func (s *ImageSplit) saveScannedWindow(file *os.File, start uint64, p RecoveryPosition, through uint64, scanned []byte) bool {
	w, ok := splitBoundary(p.Header.BaseGeneration, p.Header.BaseSequence, start, p.Offset, p.Generation, p.Sequence)
	if !ok {
		return false
	}
	if cap(s.windows) == 0 {
		s.windows = smallWindows.Acquire()[:0]
	} else if len(s.windows) == cap(s.windows) {
		n := min(max(2, 2*len(s.windows)), (splitRetentionBytes-imageblock.Size)/splitWindowBytes)
		if n <= len(s.windows) {
			s.release()
			return false
		}
		w := make([]splitWindow, len(s.windows), n)
		copy(w, s.windows)
		s.dropWindows()
		s.windows = w
	}
	limit := splitRetentionBytes - cap(s.windows)*splitWindowBytes
	if !s.retain(file, start, p.Offset, limit, scanned) {
		s.release()
		return false
	}
	if s.largeHistory() {
		s.reclaimable.Store(true)
	}
	s.through = through
	s.windows = append(s.windows, w)
	return true
}

// Park transfers retention to the open source table. No cursor, session,
// or WAL file is kept alive. Only an exact checkpoint may reclaim it.
func (s *ImageSplit) Park(key [32]byte) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed || key == ([32]byte{}) || s.parked != ([32]byte{}) {
		return false
	}
	s.parked = key
	return true
}

// Claim accepts the shared seed key only for history captured at
// database open. Existing exact-key startup indexes remain readable.
func (s *ImageSplit) Claim(key, seed [32]byte) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed || key == ([32]byte{}) || s.parked == ([32]byte{}) || (s.parked != key && (!s.startup || s.parked != seed)) {
		return false
	}
	s.parked = [32]byte{}
	return true
}

// Close releases the private spill even if the cursor is cancelled before
// the next acknowledgement. A writer that already loaded s sees closed.
func (s *ImageSplit) Close() {
	s.mu.Lock()
	s.closed = true
	s.release()
	s.dropRaw()
	s.dropWindows()
	s.confirmed = 0
	s.reclaimable.Store(false)
	s.mu.Unlock()
}

func (s *ImageSplit) detach() spill.Scratch {
	f := s.scratch
	if s.pin != nil {
		// The reader owns the old descriptor and range prefix. A new
		// chain must not reuse the array from its first element.
		s.dropWindows()
		s.pin = nil
		f = spill.Scratch{}
	}
	s.scratch = spill.Scratch{}
	s.file = nil
	s.head, s.tail = 0, 0
	s.reclaimable.Store(s.largeHistory())
	return f
}

func (s *ImageSplit) release() {
	if s.file != nil {
		f := s.detach()
		f.Close()
	}
}

// retain copies only unacknowledged bytes. Scratch is disposable and
// unlinked before writing any table data. The source journal remains the
// authority until the split commits. An I/O error invalidates this chain.
func (s *ImageSplit) retain(src *os.File, start, end uint64, limit int, scanned []byte) bool {
	if end-start > uint64(MaxImageDelta) {
		return false
	}
	n := int(end - start)
	if s.file == nil {
		old := len(s.raw)
		if old+n <= limit {
			if cap(s.raw) < old+n || cap(s.raw) > limit {
				raw := borrowSplit(old+n, min(limit, max(old+n, cap(s.raw)*2)), limit)
				copy(raw, s.raw)
				s.dropRaw()
				s.raw = raw
				s.reclaimable.Store(cap(raw) > imageblock.Size)
			} else {
				s.raw = s.raw[:old+n]
			}
			if len(scanned) >= n {
				copy(s.raw[old:], scanned[:n])
				return true
			}
			_, err := src.ReadAt(s.raw[old:], int64(recoveryJournalRegionStart+start))
			return err == nil
		}
		if old+n > splitSpillBytes {
			return false
		}
		f, err := spill.OpenScratch("")
		if err != nil {
			return false
		}
		s.scratch = f
		s.file = &s.scratch
		s.reclaimable.Store(true)
		if _, err := s.file.WriteAt(s.raw, 0); err != nil {
			return false
		}
		s.tail = old
		// The prefix now lives on disk. Keep no per-table transfer buffer.
		s.dropRaw()
	}
	if n == 0 {
		return true
	}
	limitAt := s.head + splitSpillBytes
	if s.pin != nil {
		limitAt = s.pin.suffix
	}
	if s.tail+n > limitAt || !s.writeSpill(src, start, n, s.tail) {
		return false
	}
	s.tail += n
	return true
}

func (s *ImageSplit) writeSpill(src *os.File, start uint64, n, offset int) bool {
	if n == 0 {
		return true
	}
	block := imageblock.Borrow()
	defer block.Release()
	for n > 0 {
		// Wrap into acknowledged space without copying the live suffix.
		at := offset % splitSpillBytes
		buf := block[:min(n, len(block), splitSpillBytes-at)]
		if _, err := src.ReadAt(buf, int64(recoveryJournalRegionStart+start)); err != nil {
			return false
		}
		if _, err := s.file.WriteAt(buf, int64(at)); err != nil {
			return false
		}
		offset += len(buf)
		start += uint64(len(buf))
		n -= len(buf)
	}
	return true
}

// readImageSpill serves both direct copies and packed record read-ahead.
// A record may span the end of the file. The caller bounds the request
// by the live interval, which is at most one revolution.
func readImageSpill(f *spill.Scratch, dst []byte, off int64) error {
	at := int(off % int64(splitSpillBytes))
	if first := splitSpillBytes - at; len(dst) > first {
		if _, err := f.ReadAt(dst[:first], int64(at)); err != nil {
			return err
		}
		dst = dst[first:]
		at = 0
	}
	_, err := f.ReadAt(dst, int64(at))
	return err
}

// trim drops only prefixes that the external WAL has already synced.
func (s *ImageSplit) trim(base, offset uint64) {
	// The pinned head fixes the ring wrap boundary and range prefix.
	if s.pin != nil {
		return
	}
	skip := 0
	for i, w := range s.windows {
		if w.base == base {
			if offset < uint64(w.start) || offset > uint64(w.end) {
				return
			}
			skip += int(offset - uint64(w.start))
			s.keepWindows(i)
			s.windows[0].start = uint32(offset)
			if s.file != nil {
				s.head += skip
				if s.head >= splitSpillBytes {
					s.head -= splitSpillBytes
					s.tail -= splitSpillBytes
				}
			} else if skip != 0 {
				s.raw = s.raw[:copy(s.raw, s.raw[skip:])]
			}
			return
		}
		skip += int(w.end - w.start)
	}
}

// Confirm binds the chain to the expected checkpoint or split generation.
func (s *ImageSplit) Confirm(r *RecoveryJournal, generation uint64) bool {
	if !s.pending {
		return false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.pending = false
	if s.closed {
		return false
	}
	w := s.windows[len(s.windows)-1]
	p := r.Position()
	if generation == s.through && p.Header.BaseGeneration == generation && p.Offset == 0 && p.Sequence == w.sequence {
		s.confirmed = generation
		if p.Header.ImageProof != ([32]byte{}) {
			s.anchor = imageAnchor{position: p, proof: p.Header.ImageProof}
			return s.startup
		}
	}
	return false
}

// retainedLocked checks the same boundaries at reattachment and replay.
// Hold s.mu and the table writer gate. Only acknowledged bytes may be trimmed.
func (s *ImageSplit) retainedLocked(p, end RecoveryPosition) (int, bool) {
	if s.closed || s.confirmed == 0 || s.confirmed != end.Header.BaseGeneration ||
		p.Header.StoreID != end.Header.StoreID || p.Header.JournalID != end.Header.JournalID || p.Header.SectorSize != end.Header.SectorSize {
		return 0, false
	}
	s.trim(p.Header.BaseGeneration, p.Offset)
	w := s.windows
	if len(w) == 0 || uint64(w[0].start) != p.Offset || w[0].base != p.Header.BaseGeneration || w[0].baseSequence() != p.Header.BaseSequence || w[len(w)-1].sequence != end.Header.BaseSequence+1 {
		return 0, false
	}
	if s.file != nil {
		return s.tail - s.head, true
	}
	return len(s.raw), true
}
