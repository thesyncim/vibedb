package durable

import (
	"sync/atomic"

	"github.com/thesyncim/vibedb/internal/storeio"
)

// checkpointDescs exposes every raw overlay publication in
// (afterGeneration, targetGeneration] in generation order as pointer-free
// arena descriptors.
func (o *primaryUnifiedOverlay) checkpointDescs(
	dst []journalDeltaDesc,
	afterGeneration, targetGeneration uint64,
) (descs []journalDeltaDesc, complete bool, err error) {
	dst = dst[:0]
	if o == nil || targetGeneration <= afterGeneration {
		return dst, targetGeneration == afterGeneration, nil
	}
	count := min(int(o.count.Load()), len(o.records))
	expected := afterGeneration + 1
	for i := 0; i < count; i++ {
		record := &o.records[i]
		if record.generation <= afterGeneration {
			continue
		}
		if record.generation > targetGeneration {
			break
		}
		if record.generation != expected || len(dst) == cap(dst) {
			return dst[:0], false, nil
		}
		keyEnd := uint64(record.keyOffset) + uint64(record.keyLen)
		valueEnd := uint64(record.valueOff) + uint64(record.valueLen)
		if record.keyLen == 0 ||
			keyEnd > uint64(len(o.arena)) ||
			valueEnd > uint64(len(o.arena)) {
			return dst[:0], false, storeio.ErrCommonPrimaryLeafCorrupt
		}
		desc := journalDeltaDesc{
			keyOff: record.keyOffset,
			keyLen: uint32(record.keyLen),
		}
		switch record.kind {
		case primaryUnifiedOverlayPut:
			if record.valueLen == 0 {
				return dst[:0], false, storeio.ErrCommonPrimaryLeafCorrupt
			}
			desc.kind = storeio.RecoveryRecordKindPut
			desc.valOff = record.valueOff
			desc.valLen = record.valueLen
		case primaryUnifiedOverlayDelete:
			if record.valueLen != 0 {
				return dst[:0], false, storeio.ErrCommonPrimaryLeafCorrupt
			}
			desc.kind = storeio.RecoveryRecordKindDelete
		default:
			return dst[:0], false, storeio.ErrCommonPrimaryLeafCorrupt
		}
		dst = append(dst, desc)
		expected++
	}
	return dst, expected == targetGeneration+1, nil
}

func searchFoldBoundary[T any](n int, generation uint64, load func(int) uint64, _ []T) uint64 {
	lo, hi := 0, n
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		if load(mid) < generation {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	if lo == 0 {
		return 0
	}
	return load(lo - 1)
}

func searchFoldBoundaryInline(inline []atomic.Uint64, n int, generation uint64) uint64 {
	return searchFoldBoundary(n, generation, func(i int) uint64 { return inline[i].Load() }, inline)
}

func searchFoldBoundarySlice(ov []uint64, n int, generation uint64) uint64 {
	if len(ov) < n {
		n = len(ov)
	}
	return searchFoldBoundary(n, generation, func(i int) uint64 { return ov[i] }, ov)
}

func (b *primaryUnifiedOverlayBucket) resetUsedSlots(epoch uint64) {
	for i := range b.usedSlots {
		b.usedSlots[i].Store(0)
	}
	b.usedSlotsEpoch.Store(epoch)
}

func (b *primaryUnifiedOverlayBucket) resetPending() {
	b.head.Store(0)
	b.reservedBytes.Store(0)
	b.fixedBytes.Store(0)
	b.wideKeys.Store(0)
	b.rawBytes.Store(0)
	b.waitingBytes.Store(0)
	b.rows.Store(0)
	for i := range b.insertSlots {
		b.insertSlots[i].Store(0)
	}
	b.resetUsedSlots(0)
	b.scalarBase = storeio.PageRef{}
	b.scalarShape = 0
	b.scalarHole = 0
	b.scalarFixedBytes = 0
	b.scalarSet = false
}

func (o *primaryUnifiedOverlay) staleBoundaryBefore(generation uint64) uint64 {
	n := int(o.foldCount.Load())
	if n == 0 {
		return 0
	}
	if n <= len(o.foldInline) {
		return searchFoldBoundaryInline(o.foldInline[:], n, generation)
	}
	ovPtr := o.foldOverflow.Load()
	if ovPtr == nil {
		return 0
	}
	return searchFoldBoundarySlice(*ovPtr, n, generation)
}

func appendFoldBoundary(
	inline []atomic.Uint64,
	count *atomic.Uint32,
	overflow *atomic.Pointer[[]uint64],
	generation uint64,
) {
	n := int(count.Load())
	if n < len(inline) {
		inline[n].Store(generation)
	} else {
		var next []uint64
		if n == len(inline) {
			next = make([]uint64, n+1, n*2)
			for i := range len(inline) {
				next[i] = inline[i].Load()
			}
		} else if ov := overflow.Load(); ov != nil {
			old := *ov
			if n < cap(old) {
				next = old[:n+1]
			} else {
				next = make([]uint64, n+1, max(cap(old)*2, n+1))
				copy(next, old[:n])
			}
		} else {
			next = make([]uint64, n+1)
		}
		next[n] = generation
		overflow.Store(&next)
	}
	count.Store(uint32(n + 1))
}

func lastFoldBoundary(inline []atomic.Uint64, n int, ovPtr *[]uint64) uint64 {
	if n == 0 {
		return 0
	}
	if n <= len(inline) {
		return inline[n-1].Load()
	}
	if ovPtr != nil && len(*ovPtr) >= n {
		return (*ovPtr)[n-1]
	}
	return 0
}

func (o *primaryUnifiedOverlay) recordFoldBoundary(generation uint64) {
	count := o.count.Load()
	if count == 0 {
		return
	}
	lastRecordGen := o.records[count-1].generation
	n := int(o.foldCount.Load())
	lastBoundary := lastFoldBoundary(o.foldInline[:], n, o.foldOverflow.Load())
	if lastRecordGen <= lastBoundary || generation <= lastBoundary {
		return
	}
	appendFoldBoundary(o.foldInline[:], &o.foldCount, &o.foldOverflow, generation)
}

func (o *primaryUnifiedOverlay) bucketStaleBefore(bucket storeio.BucketID, generation uint64) uint64 {
	if o == nil || !o.hasBucketFold.Load() {
		return 0
	}
	slot, found := o.bucketSlot(bucket)
	if !found {
		return 0
	}
	entry := &o.buckets[slot]
	bf := entry.foldedGen.Load()
	if bf == 0 {
		return 0
	}
	if generation > bf {
		return bf
	}
	n := int(entry.foldCount.Load())
	if n == 0 {
		return 0
	}
	if n <= len(entry.foldInline) {
		return searchFoldBoundaryInline(entry.foldInline[:], n, generation)
	}
	spill := o.bucketFoldOverflow.Load()
	if spill == nil {
		return 0
	}
	ovPtr := spill[slot].Load()
	if ovPtr == nil {
		return 0
	}
	return searchFoldBoundarySlice(*ovPtr, n, generation)
}

func (o *primaryUnifiedOverlay) recordBucketFoldBoundary(slot uint32, generation uint64) {
	b := &o.buckets[slot]
	n := int(b.foldCount.Load())
	spill := o.bucketFoldOverflow.Load()
	var ov *[]uint64
	if spill != nil {
		ov = spill[slot].Load()
	}
	if generation <= lastFoldBoundary(b.foldInline[:], n, ov) {
		return
	}
	var overflow *atomic.Pointer[[]uint64]
	if n >= len(b.foldInline) {
		if spill == nil {
			spill = new([primaryUnifiedOverlayBucketTable]atomic.Pointer[[]uint64])
			o.bucketFoldOverflow.Store(spill)
		}
		overflow = &spill[slot]
	}
	appendFoldBoundary(b.foldInline[:], &b.foldCount, overflow, generation)
}

func (o *primaryUnifiedOverlay) markBucketFolded(bucket storeio.BucketID, generation uint64) {
	if o == nil || !o.directoryReady.Load() {
		return
	}
	slot, found := o.bucketSlot(bucket)
	if !found {
		return
	}
	entry := &o.buckets[slot]
	if entry.head.Load() == 0 {
		return
	}
	o.folds.Add(1)
	o.recordBucketFoldBoundary(slot, generation)
	entry.foldedGen.Store(generation)
	o.hasBucketFold.Store(true)
	oldReserved := uint64(entry.reservedBytes.Load())
	oldWaiting := entry.waitingBytes.Load()
	entry.resetPending()
	if count := o.bucketCount.Load(); count > 0 {
		o.bucketCount.Store(count - 1)
	}
	if dirty := o.dirtyBytes.Load(); dirty >= oldReserved {
		o.dirtyBytes.Store(dirty - oldReserved)
	} else {
		o.dirtyBytes.Store(0)
	}
	if waiting := o.waitingBytes.Load(); waiting >= oldWaiting {
		o.waitingBytes.Store(waiting - oldWaiting)
	} else {
		o.waitingBytes.Store(0)
	}
}

func (o *primaryUnifiedOverlay) markFolded(generation uint64, recycle bool) {
	if o == nil {
		return
	}
	o.folds.Add(1)
	if !recycle {
		o.recordFoldBoundary(generation)
	}
	o.folded.Store(generation)
	for i := range o.usedBuckets {
		bucket := &o.buckets[i]
		if bucket.head.Load() == 0 && (!recycle || bucket.foldedGen.Load() == 0) {
			continue
		}
		bucket.resetPending()
		if recycle {
			bucket.foldedGen.Store(0)
			bucket.foldCount.Store(0)
			if spill := o.bucketFoldOverflow.Load(); spill != nil {
				spill[i].Store(nil)
			}
			bucket.multiSlot.Store(false)
		}
	}
	o.bucketCount.Store(0)
	o.dirtyBytes.Store(0)
	o.waitingBytes.Store(0)
	if !recycle {
		return
	}
	for i := range o.bucketsUsed {
		o.bucketsUsed[i].Store(0)
	}
	count := o.count.Load()
	// Only hash slots reached by a sparse record window can be nonzero. Avoid
	// making a small CP64 recycle pay 65,536 unrelated atomic stores; above the
	// measured locality crossover, retain the bounded sequential sweep rather
	// than scattering one store per history record. Duplicate sparse slots are
	// harmless. Records are pointer-free values overwritten completely before
	// publication, so their stale bytes never need a bulk clear.
	if count <= primaryUnifiedOverlayRecords/4 {
		for i := range count {
			record := &o.records[i]
			o.heads[record.hash&(primaryUnifiedOverlayTable-1)].Store(0)
		}
	} else {
		for i := range o.heads {
			o.heads[i].Store(0)
		}
	}
	o.count.Store(0)
	o.used.Store(0)
	o.folded.Store(0)
	o.foldCount.Store(0)
	o.foldOverflow.Store(nil)
	o.hasBucketFold.Store(false)
}

// overlay is the window that takes new records.
func (c *Table) overlay() *primaryUnifiedOverlay { return c.overlayWindow.Load() }

// overlayAt is the window with the records of a registered reader whose
// physical root is of generation root.
func (c *Table) overlayAt(root uint64) *primaryUnifiedOverlay {
	current := c.overlayWindow.Load()
	for o := current; o != nil; o = o.older.Load() {
		if o.start <= root {
			return o
		}
	}
	return current
}

// foldOverlayLocked marks every record up to generation as folded into the
// leaves of the new root. The caller holds the snapshot gate and a reader
// fence, and readers tells that some reader is still active.
//
// Without readers the window is emptied in place. A reader keeps the window it
// began with, so once it is half full the next records go to another window.
// Busy clients always leave some reader active, and without a second window
// their writes would have to rewrite a leaf each until all of them paused.
func (c *Table) foldOverlayLocked(generation uint64, readers bool) {
	o := c.overlay()
	if o == nil {
		return
	}
	o.partial.Store(false)
	o.markFolded(generation, !readers)
	if !readers {
		// Nothing reads the older windows either.
		for old := o.older.Swap(nil); old != nil; old = old.older.Swap(nil) {
			c.retireOverlayWindow(old)
		}
		return
	}
	if !o.halfUsed() {
		return
	}
	c.releaseOverlayWindows()
	next := c.overlaySpare
	c.overlaySpare = nil
	if next == nil {
		next = newLazyPrimaryUnifiedOverlay(
			o.backingBytes, int(o.bucketLimit), o.dirtyByteLimit, o.maxLeafBytes, o.parentBytes,
		)
		next.tableOwned = o.tableOwned
		next.ensureBacking()
	}
	o.end, next.start = generation, generation
	next.older.Store(o)
	c.overlayWindow.Store(next)
}

// halfUsed reports whether the window has used half of its records or bytes.
func (o *primaryUnifiedOverlay) halfUsed() bool {
	return o.count.Load() >= primaryUnifiedOverlayRecords/2 || int(o.used.Load()) >= o.backingBytes/2
}

// releaseOverlayWindows drops the older windows that no reader needs. A reader
// registers its physical root generation, and one at or past a window's end
// never looks into it.
func (c *Table) releaseOverlayWindows() {
	visible, err := c.readerFileState()
	if err != nil || visible == nil {
		return
	}
	floor := min(visible.root.Generation, c.readerSummary(visible.root.Generation).minimum)
	for link := &c.overlay().older; ; {
		old := link.Load()
		if old == nil {
			return
		}
		if old.end > floor {
			link = &old.older
			continue
		}
		link.Store(old.older.Swap(nil))
		c.retireOverlayWindow(old)
	}
}

// retireOverlayWindow empties a window that nothing reads and keeps one for
// the next replacement.
func (c *Table) retireOverlayWindow(o *primaryUnifiedOverlay) {
	if c.overlaySpare != nil {
		_ = o.releaseBacking()
		return
	}
	o.markFolded(o.folded.Load(), true)
	o.end = 0
	c.overlaySpare = o
}

func (c *Table) recyclePrimaryUnifiedOverlayIfSafe() {
	overlay := c.overlay()
	if overlay == nil || overlay.count.Load() == 0 || overlay.hasPending() {
		return
	}
	c.snapshotGate.Lock()
	c.beginReaderFence()
	if !c.anyActiveReaders() {
		overlay.markFolded(overlay.folded.Load(), true)
	}
	c.endReaderFence()
	c.snapshotGate.Unlock()
}
