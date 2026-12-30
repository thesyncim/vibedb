package durable

import (
	"bytes"
	"errors"
	"fmt"
	"math/bits"
	"sync/atomic"

	"github.com/thesyncim/vibedb/pkg/storeio"
	"github.com/thesyncim/vibemem/memlife"
)

// RangeRawCurrent visits one current reader-visible generation in bytewise
// lexical key order. Unlike Snapshot.RangeRaw, it is deliberately ephemeral:
// the generation and its row-overlay history are pinned only for this call.
// That lets a mixed read/write loop scan pending inline mutations directly
// instead of first folding them into a new physical graph.
//
// The structural fence is held only long enough to pin a generation and copy
// the overlay's fixed bucket-head directory. Ordinary and structural writers,
// checkpoints, and Close may then proceed while the rooted graph and captured
// immutable record chains remain protected by the reader pin. key and value
// are borrowed only for the callback.
func (c *Table) RangeRawCurrent(fn func(key, value []byte) error) error {
	_, err := c.RangeRawCurrentBuffer(nil, fn)
	return err
}

// RangeRawCurrentBuffer is RangeRawCurrent with caller-owned reconstruction
// storage. Reusing the returned slice makes warmed inline and overflow scans
// allocation-free.
func (c *Table) RangeRawCurrentBuffer(
	scratch []byte,
	fn func(key, value []byte) error,
) ([]byte, error) {
	return c.rangeRawCurrentFrom(nil, scratch, fn)
}

// RangeFromRawCurrentBuffer is RangeRawCurrentBuffer starting at the first
// key at or above lower. A callback that returns an error at its upper bound
// stops the scan there. An empty lower scans from the first key.
func (c *Table) RangeFromRawCurrentBuffer(
	lower, scratch []byte,
	fn func(key, value []byte) error,
) ([]byte, error) {
	if len(lower) == 0 || fn == nil {
		return c.rangeRawCurrentFrom(nil, scratch, fn)
	}
	return c.rangeRawCurrentFrom(lower, scratch, fn)
}

func (c *Table) rangeRawCurrentFrom(
	lower, scratch []byte,
	fn func(key, value []byte) error,
) ([]byte, error) {
	if c == nil {
		return scratch, ErrClosed
	}
	if fn == nil {
		return scratch, nil
	}
	if len(lower) == 0 {
		c.snapshotFullScanCalls.Add(1)
	}

	var captured *primaryCurrentScanOverlayCapture
	view, pin, rooted, captured, err := c.capturePrimaryCurrentScan(captured)
	if err != nil {
		captured.release()
		return scratch, err
	}
	if !rooted && (!c.deferredCanonicalLane() || c.primaryRouter.Load() == nil) {
		captured.release()
		// Without a deferred canonical lane and router, Snapshot does not
		// materialize and needs no group cut; keep its leased scan.
		snapshot, snapshotErr := c.Snapshot()
		if snapshotErr != nil {
			return scratch, snapshotErr
		}
		defer snapshot.Close()
		if len(lower) != 0 {
			return snapshot.RangeBoundsRawBuffer(lower, nil, scratch, false, fn)
		}
		// The current-scan entry above owns the one observable scan count.
		return snapshot.rangeRawBuffer(scratch, fn)
	}
	if !rooted {
		// A structural deferred lane has a router newer than its sealed root.
		// Fold it device-silently under the exclusive writer and pin the rooted
		// cut in the same critical section. The fold performs no device
		// operation and needs no checkpoint group certification; only bounded
		// committer, dirty, or retirement pressure can escalate it into a
		// physical checkpoint. That escalation surfaces the inner fence's
		// ErrCheckpointGroupPressure, and only the common group owner may
		// checkpoint the member set before the one retry.
		view, pin, captured, err = c.capturePrimaryCurrentScanMaterialized(captured)
		if errors.Is(err, ErrCheckpointGroupPressure) {
			if group := c.checkpointGroup.Load(); group != nil {
				if checkpointErr := group.Checkpoint(); checkpointErr != nil {
					captured.release()
					return scratch, errors.Join(err, checkpointErr)
				}
				view, pin, captured, err = c.capturePrimaryCurrentScanMaterialized(captured)
			}
		}
		if err != nil {
			captured.release()
			return scratch, err
		}
	}
	defer captured.release()
	defer pin.release()
	return c.rangeRawCurrentAt(view, captured, nil, lower, scratch, fn)
}

// primaryCurrentScanOverlayCapture is an open-addressed copy of the overlay's
// bucket directory. Each packed word is bucket<<32|head; head zero is empty.
// Clean scans leave captured nil (zero pool access, zero 16 KiB zero, zero
// 2,048-slot atomic sweep); dirty scans pool the directory and track written
// slots via a 256 B bitmask.
type primaryCurrentScanOverlayCapture struct {
	overlay   *primaryUnifiedOverlay // the window the heads index
	bucket    [primaryUnifiedOverlayBucketTable]uint64
	dirtyMask [primaryUnifiedOverlayBucketTable / 64]uint64
	dirty     bool
}

// primaryCurrentScanCaptureCacheCap bounds retained overlay capture directories
// (~130 KiB each) across GC cycles so low GOGC does not wipe a sync.Pool and
// churn multi-MiB allocations while keeping retained memory strictly bounded.
const primaryCurrentScanCaptureCacheCap = 4

var primaryCurrentScanCaptureSlots [primaryCurrentScanCaptureCacheCap]atomic.Pointer[primaryCurrentScanOverlayCapture]

func acquirePrimaryCurrentScanOverlayCapture() *primaryCurrentScanOverlayCapture {
	for i := range primaryCurrentScanCaptureSlots {
		if d := primaryCurrentScanCaptureSlots[i].Swap(nil); d != nil {
			return d
		}
	}
	return new(primaryCurrentScanOverlayCapture)
}

func (d *primaryCurrentScanOverlayCapture) release() {
	if d == nil {
		return
	}
	d.clearDirty()
	d.overlay = nil
	for i := range primaryCurrentScanCaptureSlots {
		if primaryCurrentScanCaptureSlots[i].CompareAndSwap(nil, d) {
			return
		}
	}
}

// DrainPrimaryCurrentScanCaptureCache releases all cached overlay capture
// directories so callers or tests can reclaim retained memory explicitly.
func DrainPrimaryCurrentScanCaptureCache() {
	for i := range primaryCurrentScanCaptureSlots {
		primaryCurrentScanCaptureSlots[i].Store(nil)
	}
}

// captureForScan copies the head of every leaf's chain of unfolded records. A fold
// clears the heads of the leaves it folds and no others, so what a chain holds
// is newer than its leaf even where the root is newer still: a split publishes
// a root and leaves the other leaves' records waiting.
func (o *primaryUnifiedOverlay) captureForScan(d *primaryCurrentScanOverlayCapture) (*primaryCurrentScanOverlayCapture, error) {
	if o == nil || !o.directoryReady.Load() || o.bucketCount.Load() == 0 {
		if d != nil {
			d.clearDirty()
			d.overlay = nil
		}
		return d, nil
	}
	if d == nil {
		d = acquirePrimaryCurrentScanOverlayCapture()
	}
	d.clearDirty()
	d.overlay = o
	for index := range o.usedBuckets {
		head := o.buckets[index].head.Load()
		if head == 0 {
			continue
		}
		if head > uint32(len(o.records)) {
			return d, storeio.ErrCommonPrimaryLeafCorrupt
		}
		// Head publication follows complete immutable record initialization.
		// Derive the identity from that record rather than a separately loaded
		// directory word, so a future publisher cannot produce a torn
		// {stale bucket,new head} observation in this captured cut.
		record := &o.records[head-1]
		if record.generation == 0 {
			return d, storeio.ErrCommonPrimaryLeafCorrupt
		}
		d.insert(storeio.BucketID(record.bucket), head)
	}
	return d, nil
}

func (d *primaryCurrentScanOverlayCapture) clearDirty() {
	if !d.dirty {
		return
	}
	for w := range d.dirtyMask {
		mask := d.dirtyMask[w]
		if mask == 0 {
			continue
		}
		base := w << 6
		for mask != 0 {
			bit := bits.TrailingZeros64(mask)
			d.bucket[base+bit] = 0
			mask &= mask - 1
		}
		d.dirtyMask[w] = 0
	}
	d.dirty = false
}

// insert places a chain by the capture's own probe sequence. A leaf's place in
// the overlay's directory may follow that of a leaf folded since, which the
// capture leaves out, so copying places would end the probe before it.
func (d *primaryCurrentScanOverlayCapture) insert(bucket storeio.BucketID, head uint32) {
	const mask = uint32(primaryUnifiedOverlayBucketTable - 1)
	slot := primaryUnifiedOverlayBucketHash(bucket) & mask
	for d.bucket[slot] != 0 {
		slot = (slot + 1) & mask
	}
	d.bucket[slot] = uint64(bucket)<<32 | uint64(head)
	d.dirtyMask[slot>>6] |= uint64(1) << (slot & 63)
	d.dirty = true
}

func (d *primaryCurrentScanOverlayCapture) head(
	bucket storeio.BucketID,
) uint32 {
	if d == nil || !d.dirty {
		return 0
	}
	mask := uint32(primaryUnifiedOverlayBucketTable - 1)
	slot := primaryUnifiedOverlayBucketHash(bucket) & mask
	for range primaryUnifiedOverlayBucketTable {
		packed := d.bucket[slot]
		head := uint32(packed)
		if head == 0 {
			return 0
		}
		if uint32(packed>>32) == uint32(bucket) {
			return head
		}
		slot = (slot + 1) & mask
	}
	return 0
}

type primaryCurrentScanPin struct {
	epoch  primaryRCUEpoch
	lease  storeio.GenerationLease
	direct bool
}

func (p *primaryCurrentScanPin) release() {
	if p.direct {
		p.epoch.Exit()
	} else {
		p.lease.Release()
	}
}

// leavesOutsideRoot reports whether some leaf's newest rows are reachable only
// through the resident router, so that neither the published root nor the
// overlay's records show them.
func (c *Table) leavesOutsideRoot() bool {
	return c.primaryPendingParentsNonEmpty.Load() ||
		c.overlay() != nil && c.overlay().ramSplitActive.Load()
}

func (c *Table) capturePrimaryCurrentScan(
	captured *primaryCurrentScanOverlayCapture,
) (fileLogicalView, primaryCurrentScanPin, bool, *primaryCurrentScanOverlayCapture, error) {
	if !c.rcuEpochs.Diverted() && !c.leavesOutsideRoot() {
		if view, epoch, ok := c.enterReadEpoch(); ok {
			if !c.leavesOutsideRoot() &&
				view.state.root.PrimaryRoot != (storeio.PageRef{}) {
				var err error
				captured, err = c.overlay().captureForScan(captured)
				// A fold clears the heads it folds inside a reader fence that
				// also publishes a new state. If neither shows up after the
				// copy, no fold came between the view and the heads.
				if err == nil && !c.rcuEpochs.Diverted() &&
					c.state.Load() == view.state {
					return view, primaryCurrentScanPin{
						epoch: epoch, direct: true,
					}, true, captured, nil
				}
			}
			epoch.Exit()
		}
	}
	c.writer.RLock()
	defer c.writer.RUnlock()
	if c.closed {
		return fileLogicalView{}, primaryCurrentScanPin{}, false, captured, ErrClosed
	}
	if c.leavesOutsideRoot() {
		return fileLogicalView{}, primaryCurrentScanPin{}, false, captured, nil
	}
	return c.capturePrimaryCurrentScanWriterHeld(captured)
}

// capturePrimaryCurrentScanMaterialized is the unrooted current-scan entry.
// It takes the writer exclusively, folds any pending parents into a rooted
// in-memory generation, and pins that generation before releasing the writer,
// so no publication can interleave between the fold and the captured cut.
func (c *Table) capturePrimaryCurrentScanMaterialized(
	captured *primaryCurrentScanOverlayCapture,
) (fileLogicalView, primaryCurrentScanPin, *primaryCurrentScanOverlayCapture, error) {
	if concurrentPrimaryExclusiveWaitHook != nil {
		concurrentPrimaryExclusiveWaitHook("current-scan")
	}
	c.writer.Lock()
	defer c.writer.Unlock()
	if c.closed {
		return fileLogicalView{}, primaryCurrentScanPin{}, captured, ErrClosed
	}
	if len(c.primaryPendingParents) != 0 ||
		c.overlay().hasPending() {
		if err := c.materializePrimaryParentsLocked(
			primaryMaterializationSnapshot,
		); err != nil {
			return fileLogicalView{}, primaryCurrentScanPin{}, captured, err
		}
	}
	if len(c.primaryPendingParents) != 0 {
		return fileLogicalView{}, primaryCurrentScanPin{}, captured, storeio.ErrGenerationOrder
	}
	view, pin, _, nextCaptured, err := c.capturePrimaryCurrentScanWriterHeld(captured)
	return view, pin, nextCaptured, err
}

// capturePrimaryCurrentScanWriterHeld pins the current rooted generation and
// copies the overlay directory. The caller holds writer (shared or exclusive)
// and has proved the lane has no pending parents.
func (c *Table) capturePrimaryCurrentScanWriterHeld(
	captured *primaryCurrentScanOverlayCapture,
) (fileLogicalView, primaryCurrentScanPin, bool, *primaryCurrentScanOverlayCapture, error) {
	var view fileLogicalView
	var pin primaryCurrentScanPin
	if v, epoch, ok := c.enterReadEpoch(); ok {
		view, pin = v, primaryCurrentScanPin{epoch: epoch, direct: true}
	} else {
		c.snapshotGate.RLock()
		v, stateErr := c.visibleLogicalView()
		if stateErr != nil {
			c.snapshotGate.RUnlock()
			return fileLogicalView{}, primaryCurrentScanPin{}, false, captured, stateErr
		}
		lease, leaseErr := c.leases.Acquire(v.retentionGeneration())
		c.snapshotGate.RUnlock()
		if leaseErr != nil {
			return fileLogicalView{}, primaryCurrentScanPin{}, false, captured, publicReaderLeaseError(leaseErr)
		}
		view, pin = v, primaryCurrentScanPin{lease: lease}
	}
	if view.state.root.PrimaryRoot == (storeio.PageRef{}) {
		pin.release()
		return fileLogicalView{}, primaryCurrentScanPin{}, false, captured, storeio.ErrSegmentedTabletRouterCorrupt
	}
	var err error
	captured, err = c.overlay().captureForScan(captured)
	if err != nil {
		pin.release()
		return fileLogicalView{}, primaryCurrentScanPin{}, false, captured, err
	}
	return view, pin, true, captured, nil
}

type compactPrimaryScanBundle struct {
	decoder storeio.CompactPrimaryScanDecoder
	fast    storeio.CompactPrimaryScanFast
}

var compactPrimaryScanDecoderPool = memlife.NewPool[compactPrimaryScanBundle](nil, func(b *compactPrimaryScanBundle) bool {
	b.fast.ClearBorrowed()
	b.decoder.ClearBorrowed()
	return true
})

// rangeRawCurrentAt visits the captured cut in key order. A non-empty seek
// starts at the first key at or above it; every overlay record from there on is
// still merged, and the row-count certificate, which needs the whole table, is
// skipped. A visitor that returns errCurrentScanStop gets it back unwrapped. A
// live snapshot reads its own leaves in place of the root's.
func (c *Table) rangeRawCurrentAt(
	view fileLogicalView,
	captured *primaryCurrentScanOverlayCapture,
	live *liveSnapshotCut,
	seek []byte,
	scratch []byte,
	fn func(key, value []byte) error,
) ([]byte, error) {
	if c.isColumnar() {
		return c.rangeColumnarPrimaryGraphBuffer(view.state, view.generation, seek, nil, nil, scratch, fn)
	}
	state := view.state
	catalogBounds := storeio.GlobalTabletCatalogBounds{
		StoreID:                state.root.StoreID,
		SelectedRootGeneration: state.root.PrimaryRoot.Generation,
		FileEnd:                state.fileEnd,
		NextLogicalID:          state.root.NextLogicalID,
	}
	bounds := c.primaryLeafBounds(state)
	var cursor storeio.PrimaryGraphCursor
	bundle := compactPrimaryScanDecoderPool.Get()
	defer compactPrimaryScanDecoderPool.Put(bundle)
	decoder := &bundle.decoder
	fast := &bundle.fast
	var err error
	if live != nil {
		err = live.openCursor(&cursor, seek)
	} else {
		err = storeio.InitPrimaryGraphCursorFrom(&cursor, c.cache, state.root.PrimaryRoot, catalogBounds, bounds, seek)
	}
	if err != nil {
		return scratch, fmt.Errorf("current scan cursor: %w", err)
	}
	bounded := len(seek) != 0
	defer cursor.Close()
	if captured == nil || !captured.dirty {
		return c.rangeRawCurrentClean(&cursor, decoder, fast, view.documentCount, bounded, bounds, scratch, fn)
	}
	return c.rangeRawCurrentOverlay(&cursor, decoder, fast, view, captured, seek, bounded, bounds, scratch, fn)
}

func (c *Table) rangeRawCurrentClean(
	cursor *storeio.PrimaryGraphCursor,
	decoder *storeio.CompactPrimaryScanDecoder,
	fast *storeio.CompactPrimaryScanFast,
	docCount uint64,
	bounded bool,
	bounds storeio.CommonPrimaryLeafBounds,
	scratch []byte,
	fn func(key, value []byte) error,
) ([]byte, error) {
	cursor.AdoptSpliceScratch(scratch)
	for {
		key, ref, err := cursor.VisitInlineFast(decoder, fast, fn)
		scratch = cursor.ReleaseSpliceScratch()
		if err == errCurrentScanStop {
			return scratch, err
		}
		if err != nil {
			return scratch, fmt.Errorf("current rooted scan: %w", err)
		}
		if ref == (storeio.PageRef{}) {
			// The same count check as the overlay walk below: a row the
			// graph holds but the root does not count, or the reverse,
			// is corruption, not a short or long scan.
			if drained := cursor.DrainedRows(); !bounded && drained != docCount {
				return scratch, fmt.Errorf("%w: current scan visited %d rows, want %d", storeio.ErrCommonPrimaryLeafCorrupt, drained, docCount)
			}
			return scratch, nil
		}
		// The cursor's reconstructed key can alias the returned splice
		// buffer. Keep it as a prefix while appending the overflow value.
		keyBytes := len(key)
		scratch = append(scratch[:0], key...)
		if scratch, err = c.appendPrimaryOverflowValue(scratch, ref, bounds); err != nil {
			return scratch, fmt.Errorf("current rooted overflow: %w", err)
		}
		if err = fn(scratch[:keyBytes:keyBytes], scratch[keyBytes:]); err != nil {
			return scratch, err
		}
		cursor.AdoptSpliceScratch(scratch)
	}
}

func (c *Table) rangeRawCurrentOverlay(
	cursor *storeio.PrimaryGraphCursor,
	decoder *storeio.CompactPrimaryScanDecoder,
	fast *storeio.CompactPrimaryScanFast,
	view fileLogicalView,
	captured *primaryCurrentScanOverlayCapture,
	seek []byte,
	bounded bool,
	bounds storeio.CommonPrimaryLeafBounds,
	scratch []byte,
	fn func(key, value []byte) error,
) ([]byte, error) {
	var overlay *primaryUnifiedOverlay
	if captured != nil {
		overlay = captured.overlay
	}
	var indexStack [storeio.CommonPrimaryLeafWideSlots]uint32
	var baseKeyScratch [storeio.CommonPrimaryLeafMaxKeyBytes]byte
	var visited uint64
	for {
		bucket, leaf, ok := cursor.CurrentUnifiedLeaf()
		if !ok {
			break
		}
		head := captured.head(bucket)
		var leafVisible int64
		var err error
		if head == 0 {
			// Clean leaf: zero overlay entries, drain the entire leaf directly.
			scratch, err = c.visitRangeRawCurrentBaseUntilFast(cursor, decoder, fast, leaf.Len(), scratch, bounds, fn)
			if err == errCurrentScanStop {
				return scratch, err
			}
			if err != nil {
				return scratch, fmt.Errorf("current scan clean bucket=%d limit=%d: %w", bucket, leaf.Len(), err)
			}
			leafVisible = int64(leaf.Len())
		} else {
			scratch, leafVisible, err = c.rangeRawCurrentOverlayLeaf(
				cursor, decoder, fast, overlay, bucket, leaf, head,
				view.generation, seek, bounded, bounds, indexStack[:0], &baseKeyScratch, scratch, fn,
			)
			if err != nil {
				return scratch, err
			}
		}
		visited += uint64(leafVisible)
		if err := cursor.NextLeaf(); err != nil {
			return scratch, fmt.Errorf("current scan successor bucket=%d: %w", bucket, err)
		}
	}
	if !bounded && visited != view.documentCount {
		return scratch, fmt.Errorf("%w: current scan visited %d rows, want %d", storeio.ErrCommonPrimaryLeafCorrupt, visited, view.documentCount)
	}
	return scratch, nil
}

func (c *Table) rangeRawCurrentOverlayLeaf(
	cursor *storeio.PrimaryGraphCursor,
	decoder *storeio.CompactPrimaryScanDecoder,
	fast *storeio.CompactPrimaryScanFast,
	overlay *primaryUnifiedOverlay,
	bucket storeio.BucketID,
	leaf storeio.CompactPrimaryStripeView,
	head uint32,
	generation uint64,
	seek []byte,
	bounded bool,
	bounds storeio.CommonPrimaryLeafBounds,
	indexes []uint32,
	baseKeyScratch *[storeio.CommonPrimaryLeafMaxKeyBytes]byte,
	scratch []byte,
	fn func(key, value []byte) error,
) ([]byte, int64, error) {
	var err error
	if overlay != nil {
		indexes, err = overlay.appendLatestBucketRecordsFromHead(
			indexes, bucket, head, 0, generation,
		)
		if err != nil {
			return scratch, 0, fmt.Errorf(
				"current scan overlay bucket=%d: %w", bucket, err,
			)
		}
	}
	leafVisible := int64(leaf.Len())
	allowSlotFast := leaf.Len() <= storeio.CommonPrimaryLeafWideSlots && !overlay.bucketMultiSlot(bucket)
	var previousKey []byte
	for at, index := range indexes {
		record, key, value, err := validateOverlayLeafRecord(overlay, bucket, at, index, previousKey)
		if err != nil {
			return scratch, 0, err
		}
		previousKey = key
		if bounded && bytes.Compare(key, seek) < 0 {
			continue
		}

		rank, matchesBase, err := resolveOverlayLeafRank(leaf, bucket, record, key, allowSlotFast, baseKeyScratch)
		if err != nil {
			return scratch, 0, err
		}

		switch record.kind {
		case primaryUnifiedOverlayPut:
			if record.valueLen == 0 {
				return scratch, 0, fmt.Errorf("%w: empty current overlay put bucket=%d", storeio.ErrCommonPrimaryLeafCorrupt, bucket)
			}
		case primaryUnifiedOverlayDelete:
			if record.valueLen != 0 {
				return scratch, 0, fmt.Errorf("%w: valued current overlay delete bucket=%d", storeio.ErrCommonPrimaryLeafCorrupt, bucket)
			}
			// A final tombstone for an overlay-native key has no base row and
			// no visible output. It still participates in lexical validation.
			if !matchesBase {
				continue
			}
		default:
			return scratch, 0, fmt.Errorf("%w: current overlay kind bucket=%d kind=%d", storeio.ErrCommonPrimaryLeafCorrupt, bucket, record.kind)
		}

		scratch, err = c.visitRangeRawCurrentBaseUntilFast(cursor, decoder, fast, rank, scratch, bounds, fn)
		if err == errCurrentScanStop {
			return scratch, 0, err
		}
		if err != nil {
			return scratch, 0, fmt.Errorf("current scan base bucket=%d limit=%d: %w", bucket, rank, err)
		}
		if matchesBase {
			cursor.AdoptSpliceScratch(scratch)
			consumeErr := cursor.ConsumeCurrentLeafBaseFast(decoder, fast, key)
			scratch = cursor.ReleaseSpliceScratch()
			if consumeErr != nil {
				return scratch, 0, fmt.Errorf("%w: consume overlay base bucket=%d rank=%d", consumeErr, bucket, rank)
			}
			if record.kind == primaryUnifiedOverlayDelete {
				leafVisible--
				continue
			}
		} else {
			leafVisible++
		}
		if err = fn(key, value); err != nil {
			return scratch, 0, err
		}
	}
	scratch, err = c.visitRangeRawCurrentBaseUntilFast(cursor, decoder, fast, leaf.Len(), scratch, bounds, fn)
	if err == errCurrentScanStop {
		return scratch, 0, err
	}
	if err != nil {
		return scratch, 0, fmt.Errorf("current scan tail bucket=%d limit=%d: %w", bucket, leaf.Len(), err)
	}
	if leafVisible < 0 {
		return scratch, 0, fmt.Errorf("%w: negative current leaf count bucket=%d", storeio.ErrCommonPrimaryLeafCorrupt, bucket)
	}
	return scratch, leafVisible, nil
}

func validateOverlayLeafRecord(
	overlay *primaryUnifiedOverlay,
	bucket storeio.BucketID,
	at int,
	index uint32,
	previousKey []byte,
) (*primaryUnifiedOverlayRecord, []byte, []byte, error) {
	if int(index) >= len(overlay.records) {
		return nil, nil, nil, fmt.Errorf("%w: current overlay record bucket=%d index=%d", storeio.ErrCommonPrimaryLeafCorrupt, bucket, index)
	}
	record := &overlay.records[index]
	keyEnd64 := uint64(record.keyOffset) + uint64(record.keyLen)
	valueEnd64 := uint64(record.valueOff) + uint64(record.valueLen)
	if record.keyLen == 0 || keyEnd64 > uint64(len(overlay.arena)) ||
		record.valueOff != uint32(keyEnd64) ||
		valueEnd64 > uint64(len(overlay.arena)) {
		return nil, nil, nil, fmt.Errorf("%w: current overlay arena bucket=%d index=%d", storeio.ErrCommonPrimaryLeafCorrupt, bucket, index)
	}
	keyEnd := uint32(keyEnd64)
	valEnd := uint32(valueEnd64)
	key := overlay.arena[record.keyOffset:keyEnd:keyEnd]
	if at != 0 && bytes.Compare(previousKey, key) >= 0 {
		return nil, nil, nil, fmt.Errorf("%w: current overlay key order bucket=%d at=%d", storeio.ErrCommonPrimaryLeafCorrupt, bucket, at)
	}
	return record, key, overlay.arena[record.valueOff:valEnd:valEnd], nil
}

func resolveOverlayLeafRank(
	leaf storeio.CompactPrimaryStripeView,
	bucket storeio.BucketID,
	record *primaryUnifiedOverlayRecord,
	key []byte,
	allowSlotFast bool,
	baseKeyScratch *[storeio.CommonPrimaryLeafMaxKeyBytes]byte,
) (rank int, matchesBase bool, err error) {
	var slotRank int
	var slotOK bool
	if allowSlotFast {
		slotRank, slotOK = leaf.RankAtSlot(record.slot)
		if slotOK {
			baseKey, rowOK := leaf.AppendKey(baseKeyScratch[:0], slotRank)
			if rowOK && bytes.Equal(baseKey, key) {
				return slotRank, true, nil
			}
		}
	}
	rank, matchesBase = leaf.SeekKey(key)
	// The rows of a run may share slots.
	if matchesBase && allowSlotFast {
		if !slotOK || slotRank != rank {
			return 0, false, fmt.Errorf(
				"%w: current overlay slot key bucket=%d slot=%d rank=%d slot_rank=%d",
				storeio.ErrCommonPrimaryLeafCorrupt, bucket, record.slot, rank,
				slotRank,
			)
		}
	} else if !matchesBase && rank < leaf.Len() {
		baseKey, rowOK := leaf.AppendKey(baseKeyScratch[:0], rank)
		if !rowOK || bytes.Equal(baseKey, key) {
			return 0, false, fmt.Errorf(
				"%w: current overlay insertion key bucket=%d rank=%d",
				storeio.ErrCommonPrimaryLeafCorrupt, bucket, rank,
			)
		}
	}
	return rank, matchesBase, nil
}

// visitRangeRawCurrentBaseUntil drains one untouched base span, resolving any
// overflow rows encountered before limit and then re-entering at the advanced
// base rank. The cursor never retains scratch between calls.
func (c *Table) visitRangeRawCurrentBaseUntilFast(
	cursor *storeio.PrimaryGraphCursor,
	decoder *storeio.CompactPrimaryScanDecoder,
	fast *storeio.CompactPrimaryScanFast,
	limit int,
	scratch []byte,
	bounds storeio.CommonPrimaryLeafBounds,
	fn func(key, value []byte) error,
) ([]byte, error) {
	if cursor == nil || fn == nil {
		return scratch, storeio.ErrCommonPrimaryLeafCorrupt
	}
	for {
		cursor.AdoptSpliceScratch(scratch)
		key, ref, err := cursor.VisitCurrentLeafInlineUntilFast(
			decoder, fast, limit, fn,
		)
		scratch = cursor.ReleaseSpliceScratch()
		if err != nil {
			return scratch, err
		}
		if ref == (storeio.PageRef{}) {
			return scratch, nil
		}
		keyBytes := len(key)
		scratch = append(scratch[:0], key...)
		scratch, err = c.appendPrimaryOverflowValue(
			scratch, ref, bounds,
		)
		if err != nil {
			return scratch, err
		}
		if err = fn(scratch[:keyBytes:keyBytes], scratch[keyBytes:]); err != nil {
			return scratch, err
		}
	}
}
