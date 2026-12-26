package storeio

import (
	"encoding/binary"
	"os"
	"sync"
	"sync/atomic"

	"github.com/thesyncim/vibedb/internal/imageblock"
	"github.com/thesyncim/vibedb/internal/scratchlease"
	"github.com/thesyncim/vibedb/internal/spill"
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

func sameImageWindow(a, b RecoveryJournalHeader) bool {
	a.Capacity, a.InitialCapacity, a.RecycleCount = b.Capacity, b.InitialCapacity, b.RecycleCount
	return a == b
}

// growImage emits the two destination header slots before any record that
// exceeds its current capacity. The source may grow at a different cut.
func (dst *RecoveryPosition) growImage(d *ImageDelta, name string, n uint64) error {
	if dst.Offset > ReplicaJournalMaxBytes || n > ReplicaJournalMaxBytes-dst.Offset || n > RecoveryJournalMaxCapacityBytes {
		return ErrJournalGap
	}
	h := &dst.Header
	if dst.Offset+n > h.Capacity {
		if !h.AdaptiveCapacity || h.RecycleCount == ^uint64(0) {
			return ErrJournalGap
		}
		need := dst.Offset + n
		if need <= h.MaxCapacity {
			h.Capacity = min(h.MaxCapacity, max(h.Capacity*2, need))
		} else {
			// The source can recycle repeatedly while the replica retains
			// its original base. Grow the restore file in bounded increments
			// without changing the table's ordinary working capacity.
			const step = 1 << 20
			h.Capacity = min(ReplicaJournalMaxBytes, (need+step-1)&^(step-1))
		}
		h.RecycleCount++
		hdr, err := d.reserve(name, 0, recoveryJournalRegionStart+h.Capacity, recoveryJournalRegionStart)
		if err != nil {
			return err
		}
		if _, err = EncodeRecoveryJournalHeader(hdr, *h); err != nil {
			return err
		}
		copy(hdr[RecoveryJournalHeaderSize:], hdr[:RecoveryJournalHeaderSize])
	}
	return nil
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

// TranslateCommit consumes the private bytes returned by ReadCommit. It
// advances a copy of the replica position, published only after WAL sync.
// Source header growth is local to the source. Only the final record is
// portable across a checkpoint or structural split.
func (dst RecoveryPosition) TranslateCommit(d *ImageDelta, name string, from, to RecoveryPosition, raw []byte) (RecoveryPosition, []byte, error) {
	if from.Sequence != dst.Sequence || to.Sequence != from.Sequence+1 || to.Generation != from.Generation+1 || to.Offset <= from.Offset ||
		dst.Header.StoreID != from.Header.StoreID || dst.Header.JournalID != from.Header.JournalID || dst.Header.SectorSize != from.Header.SectorSize {
		return dst, nil, ErrJournalGap
	}
	n := to.Offset - from.Offset
	if n > uint64(len(raw)) {
		return dst, nil, ErrJournalGap
	}
	record := raw[len(raw)-int(n):]
	if dst.Offset > dst.Header.Capacity {
		return dst, nil, ErrJournalGap
	}
	*d = (*d)[:0]
	if n > dst.Header.Capacity-dst.Offset {
		if err := d.stageGrowth(name, record); err != nil {
			return dst, nil, err
		}
		if err := dst.growImage(d, name, n); err != nil {
			return dst, nil, err
		}
		data, err := d.reserve(name, dst.FileOffset(), 0, n)
		if err != nil {
			return dst, nil, err
		}
		record = data
	}
	if err := appendImageBatches(record, from.Generation, to, &dst, nil); err != nil {
		return dst, nil, err
	}
	if len(*d) > 0 {
		return dst, *d, nil
	}
	return dst, record, nil
}

// Append produces ordinary batch records for the replica's unchanged
// physical base. Structural generations carry no row mutation. Keep the
// source sequence numbers but count only actual batches on the replica.
// Conditional prepares require a matching decision in this same cut.
func (s *ImageSplit) Append(d *ImageDelta, r *RecoveryJournal, name string, p, dst RecoveryPosition, marker TxnMarkerHeader) (RecoveryPosition, error) {
	return s.AppendTo(d, r, name, p, dst, marker, nil)
}

// AppendTo can emit a translated cut in record-aligned entries. The caller
// keeps all entries private until the complete frame has been verified.
func (s *ImageSplit) AppendTo(d *ImageDelta, r *RecoveryJournal, name string, p, dst RecoveryPosition, marker TxnMarkerHeader, output *SplitOutput) (RecoveryPosition, error) {
	end := r.Position()
	if r == nil || r.hasBufferedBytes.Load() || dst.Sequence != p.Sequence || end.Sequence < p.Sequence {
		return dst, ErrJournalGap
	}
	return s.appendWindow(d, r, name, p, dst, marker, output, end, nil)
}

func (s *ImageSplit) appendWindow(d *ImageDelta, r *RecoveryJournal, name string, p, dst RecoveryPosition, marker TxnMarkerHeader, output *SplitOutput, end RecoveryPosition, pin *splitLease) (RecoveryPosition, error) {
	if dst.Header.StoreID != end.Header.StoreID || dst.Header.JournalID != end.Header.JournalID || dst.Header.SectorSize != end.Header.SectorSize {
		return dst, ErrJournalGap
	}
	var retained, head int
	var windows []splitWindow
	var file *spill.Scratch
	if pin != nil {
		retained, head, windows, file = pin.tail-pin.head, pin.head, pin.windows, &pin.file
		p.Offset = 0
	} else if !sameImageWindow(p.Header, end.Header) {
		s.mu.Lock()
		defer s.mu.Unlock()
		var ok bool
		retained, ok = s.retainedLocked(p, end)
		if !ok {
			return dst, ErrJournalGap
		}
		head, windows, file = s.head, s.windows, s.file
		p.Offset = 0
	}
	if p.Offset > end.Offset {
		return dst, ErrJournalGap
	}
	n := uint64(retained) + end.Offset - p.Offset
	// A confirmed chain can contain only structural changes. Validate
	// every boundary below, without reserving a replica entry.
	if (n == 0) != (end.Sequence == p.Sequence) || (n == 0 && len(windows) == 0) {
		return dst, ErrJournalGap
	}
	var data []byte
	var err error
	var packed packedAppend
	frame := *d
	if output != nil && n != 0 {
		if len(name) > 255 {
			return dst, ErrJournalGap
		}
		packed.borrowBlocks()
		defer packed.release()
		packed.out = frame
		packed.name = name
		// Match buffered replay's final capacity and recycle count. A
		// larger backlog still grows one journal window at a time.
		if n <= RecoveryJournalMaxCapacityBytes {
			if err := packed.streamGrowth(output, &dst, n); err != nil {
				return dst, err
			}
		}
	} else if n > RecoveryJournalMaxCapacityBytes {
		return dst, ErrImageOverflow
	} else if n != 0 {
		if err := dst.growImage(d, name, n); err != nil {
			return dst, err
		}
		data, err = d.reserve(name, dst.FileOffset(), 0, n)
		frame = *d
		if err == ErrJournalGap {
			if err = packed.begin(*d, name, dst.FileOffset(), n); err != nil {
				return dst, err
			}
			defer packed.release()
			frame = packed.out[:packed.start]
		} else if err != nil {
			return dst, err
		} else {
			if retained != 0 {
				if file != nil {
					if err := readImageSpill(file, data[:retained], int64(head)); err != nil {
						return dst, ErrJournalGap
					}
				} else {
					copy(data, s.raw)
				}
			}
			if _, err = r.file.ReadAt(data[retained:], int64(p.FileOffset())); err != nil {
				return dst, err
			}
		}
	}
	// Resolve the marker after reserve, which can move the backing array.
	var bindings splitBindings
	if n != 0 && marker.MarkerID != ([16]byte{}) && len(frame) > 0 {
		frameSize := len(frame)
		entry, off, _, raw, err := frame.Take()
		if err != nil {
			return dst, err
		}
		if string(entry) == "txn.vtm" {
			if off == 0 {
				if len(raw) < txnMarkerRegionStart {
					return dst, ErrJournalGap
				}
				raw = raw[txnMarkerRegionStart:]
			}
			bindings.marker = marker
			bindings.offset = frameSize - len(frame) - len(raw)
			bindings.decisions.Reset(raw)
		}
	}
	at := 0
	for i, w := range windows {
		if i > 0 && (w.base != p.Generation || w.baseSequence()+1 != dst.Sequence || w.start != 0) {
			return dst, ErrJournalGap
		}
		stop := at + int(w.end-w.start)
		if stop > retained {
			return dst, ErrJournalGap
		}
		limit := RecoveryPosition{Generation: w.generation, Sequence: w.sequence}
		if packed.read != nil {
			var memory []byte
			if file == nil {
				memory = s.raw[at:stop]
			}
			err = packed.splitWindow(output, nil, file, int64(head+at), memory, stop-at, p.Generation, limit, &dst, &bindings)
		} else {
			err = appendImageBatches(data[at:stop], p.Generation, limit, &dst, &bindings)
		}
		if err != nil {
			if output != nil || err == ErrImageOverflow {
				return dst, err
			}
			// A retained range may have moved back from disk.
			return dst, ErrJournalGap
		}
		p.Generation = end.Header.BaseGeneration
		if i+1 < len(windows) {
			p.Generation = windows[i+1].base
		}
		if p.Generation != w.generation && p.Generation != w.generation+1 {
			return dst, ErrJournalGap
		}
		at = stop
	}
	if at != retained {
		return dst, ErrJournalGap
	}
	if packed.read != nil {
		if pin != nil {
			err = packed.splitWindow(output, nil, file, int64(pin.suffix), nil, int(n)-retained, p.Generation, end, &dst, &bindings)
		} else {
			err = packed.splitWindow(output, r.file, nil, int64(p.FileOffset()), nil, int(n)-retained, p.Generation, end, &dst, &bindings)
		}
		if err != nil {
			return dst, err
		}
		if output != nil {
			return dst, nil
		}
		return dst, packed.finish(d)
	}
	if err := appendImageBatches(data[retained:], p.Generation, end, &dst, &bindings); err != nil {
		return dst, err
	}
	return dst, nil
}

// splitWindow translates one record at a time in private read scratch.
// In-memory retention must remain byte-identical for a retry.
func (a *packedAppend) splitWindow(output *SplitOutput, file *os.File, scratch *spill.Scratch, base int64, memory []byte, length int, source uint64, end RecoveryPosition, dst *RecoveryPosition, b *splitBindings) error {
	stream := recoveryRecordStream{file: file, scratch: scratch, capacity: uint64(length), buffer: a.read[:0]}
	if file == nil && scratch == nil {
		stream.buffer = memory
	}
	individual := false
	if output != nil && length > 0 {
		if err := a.streamGrowth(output, dst, uint64(length)); err != nil {
			return err
		}
		a.buf = a.raw[:0]
		count := end.Sequence - dst.Sequence
		if end.Sequence <= dst.Sequence || end.Generation < source || end.Generation-source != count ||
			count > uint64(length)/max(uint64(dst.Header.SectorSize), RecoveryJournalRecordPrefixSize+RecoveryJournalRecordTrailerSize) || dst.Generation > ^uint64(0)-count {
			return ErrJournalGap
		}
		// Small windows fit one entry. A minimum-sized window with whole
		// sectors has exactly one per record. For wide rows, use individual
		// entries so sizing never needs to inspect record boundaries.
		header := uint64(21 + len(a.name))
		room := uint64(cap(a.buf)) - header
		var entries uint64
		if b.decisions.raw == nil {
			switch n := uint64(length); {
			case n <= room:
				entries = 1
			case dst.Header.SectorSize == RecoveryJournalMinSectorSize && n == count*RecoveryJournalMinSectorSize:
				per := room / RecoveryJournalMinSectorSize
				entries = (count + per - 1) / per
			case n > count*(room/2):
				entries, individual = count, true
			}
		}
		if output.Write == nil {
			if entries == 0 {
				var err error
				entries, err = stream.countImageEntries(base, dst, room, count, source, b)
				if err != nil {
					return err
				}
			}
			output.Size += uint64(length) + entries*header
			dst.Offset += uint64(length)
			dst.Generation += count
			dst.Sequence = end.Sequence
			return nil
		}
	}
	// One private buffer serves all wide records in the window. File
	// reads and retained-memory translation never share a source.
	var wide splitRecordBuffer
	defer wide.release()
	for at := uint64(0); at < stream.capacity; {
		n, err := stream.imageRecordLength(at, dst.Header.SectorSize, base)
		if err != nil {
			return err
		}
		if output != nil && n > imageBlock && (file != nil || scratch != nil) {
			prefix := stream.buffer[at-stream.start:]
			kind := binary.LittleEndian.Uint16(prefix[4:])
			if kind == RecoveryRecordKindBatch || kind == RecoveryRecordKindConditionalBatch {
				if err := a.streamLargeBatch(output, &stream, at, base, n, source, dst, b); err != nil {
					return err
				}
				source++
				at += uint64(n)
				continue
			}
		}
		raw, err := stream.imageRecordBody(at, base, n, &wide)
		if err != nil {
			return err
		}
		if file == nil && scratch == nil && (source != dst.Generation || (output != nil && len(raw) > imageBlock-21-len(a.name))) {
			// Translation writes the generation and checksum. Also isolate
			// oversized bodies passed directly to the sink.
			buf := a.read[:]
			if len(raw) > len(buf) {
				buf = wide.reserve(len(raw))
			}
			raw = append(buf[:0], raw...)
		}
		// Appending the previous block may have moved the marker.
		if b.decisions.raw != nil {
			b.decisions.raw = a.out[b.offset : b.offset+len(b.decisions.raw)]
		}
		limit := RecoveryPosition{Generation: source + 1, Sequence: dst.Sequence + 1}
		if err = appendImageBatches(raw, source, limit, dst, b); err != nil {
			return err
		}
		if output != nil {
			err = a.streamRecord(output, raw, dst.FileOffset()-uint64(len(raw)))
			if err == nil && individual && len(a.buf) != 0 {
				err = a.flushRecords(output)
			}
		} else {
			err = a.write(raw)
		}
		if err != nil {
			return err
		}
		at += uint64(len(raw))
		source++
	}
	if dst.Sequence != end.Sequence || source != end.Generation {
		return ErrJournalGap
	}
	if output != nil && len(a.buf) > 0 {
		return a.flushRecords(output)
	}
	return nil
}

// Verify every original checksum and boundary before translating the
// generation in private output scratch. Never modify the source bytes.
func appendImageBatches(data []byte, source uint64, end RecoveryPosition, dst *RecoveryPosition, bindings *splitBindings) error {
	for len(data) > 0 {
		rec, k, e := scanRecoveryRecord(data, dst.Header.SectorSize, dst.Sequence, nil, true)
		if e != nil {
			return e
		}
		if rec.Generation != source+1 || k <= 0 || k > len(data) {
			return ErrJournalGap
		}
		switch rec.Kind {
		case RecoveryRecordKindPut, RecoveryRecordKindDelete:
			// A row checkpoint preserves logical generations. A structural
			// translation would require rewriting the keyed record checksum.
			if source != dst.Generation {
				return ErrJournalGap
			}
		case RecoveryRecordKindBatch:
		case RecoveryRecordKindConditionalBatch:
			if bindings == nil || !bindings.translate(dst.Header, rec, dst.Generation+1) {
				return ErrJournalGap
			}
		default:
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
		rewriteBatchGeneration(data, dst.Generation)
		data = data[k:]
	}
	if dst.Sequence != end.Sequence || source != end.Generation {
		return ErrJournalGap
	}
	return nil
}

// rewriteBatchGeneration updates a verified batch in private scratch. Both
// publication and restart use the same checksum boundary in either direction.
func rewriteBatchGeneration(data []byte, generation uint64) {
	binary.LittleEndian.PutUint64(data[16:], generation)
	body := RecoveryJournalRecordPrefixSize + int(binary.LittleEndian.Uint32(data[28:]))
	sum := PageChecksum(data[:body])
	binary.LittleEndian.PutUint32(data[body:], sum)
	binary.LittleEndian.PutUint32(data[body+4:], ^sum)
}

// splitBindings borrows one verified decision suffix for a single table.
// A missing decision must never turn a skipped prepare into a commit.
type splitBindings struct {
	marker       TxnMarkerHeader
	decisions    ImageDecisions
	next, offset int
}

func (b *splitBindings) translate(h RecoveryJournalHeader, rec RecoveryRecord, generation uint64) bool {
	d := &b.decisions
	if ok, err := d.committed(h, rec, b.marker, &b.next); err != nil || !ok || generation == 0 {
		return false
	}
	if generation == rec.Generation {
		return true
	}
	for i := range d.refs[:d.count] {
		ref := &d.refs[i]
		if ref.StoreID == h.StoreID && ref.JournalID == h.JournalID && ref.PreparedGeneration == rec.Generation {
			ref.PreparedGeneration = generation
			raw := d.raw[d.offset : d.offset+d.length]
			// committed already checked every identity and the original
			// checksum. Only the last word of this reference changes.
			at := TxnMarkerRecordPrefixSize + (i+1)*TxnTableRefSize - 8
			binary.LittleEndian.PutUint64(raw[at:], generation)
			body := TxnMarkerRecordPrefixSize + d.count*TxnTableRefSize
			sum := PageChecksum(raw[:body])
			binary.LittleEndian.PutUint32(raw[body:], sum)
			binary.LittleEndian.PutUint32(raw[body+4:], ^sum)
			return true
		}
	}
	return false
}

// splitRecordBuffer borrows the existing large split slot. Exceptional
// records above the retention budget live only for this replay window.
type splitRecordBuffer []byte

func (b *splitRecordBuffer) reserve(n int) []byte {
	if cap(*b) < n {
		if n > splitRetentionBytes {
			*b = make([]byte, n)
		} else {
			*b = borrowSplit(n, n, splitRetentionBytes)
		}
	}
	return (*b)[:n]
}

func (b *splitRecordBuffer) release() {
	if cap(*b) > 0 && cap(*b) <= splitRetentionBytes {
		releaseSplit(*b)
	}
}
