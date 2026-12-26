package durable

import (
	"bytes"
	"errors"
	"fmt"
	"math/bits"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/store"
)

type primarySnapshotMaskGroup struct {
	bucket   storeio.BucketID
	selected [4]uint64
	floor    []byte
	route    storeio.ResidentPrimaryRoute
}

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
		releasePrimaryCurrentScanOverlayCapture(captured)
		return scratch, err
	}
	if !rooted && (!c.deferredCanonicalLane() || c.primaryRouter.Load() == nil) {
		releasePrimaryCurrentScanOverlayCapture(captured)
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
					releasePrimaryCurrentScanOverlayCapture(captured)
					return scratch, errors.Join(err, checkpointErr)
				}
				view, pin, captured, err = c.capturePrimaryCurrentScanMaterialized(captured)
			}
		}
		if err != nil {
			releasePrimaryCurrentScanOverlayCapture(captured)
			return scratch, err
		}
	}
	defer releasePrimaryCurrentScanOverlayCapture(captured)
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

func releasePrimaryCurrentScanOverlayCapture(d *primaryCurrentScanOverlayCapture) {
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

func capturePrimaryCurrentScanOverlay(
	d *primaryCurrentScanOverlayCapture,
	overlay *primaryUnifiedOverlay,
) (*primaryCurrentScanOverlayCapture, error) {
	if overlay == nil || !overlay.directoryReady.Load() || overlay.bucketCount.Load() == 0 {
		if d != nil {
			d.clearDirty()
		}
		return d, nil
	}
	if d == nil {
		d = acquirePrimaryCurrentScanOverlayCapture()
	}
	if err := d.capture(overlay); err != nil {
		return d, err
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

// capture copies the head of every leaf's chain of unfolded records. A fold
// clears the heads of the leaves it folds and no others, so what a chain holds
// is newer than its leaf even where the root is newer still: a split publishes
// a root and leaves the other leaves' records waiting.
func (d *primaryCurrentScanOverlayCapture) capture(overlay *primaryUnifiedOverlay) error {
	d.clearDirty()
	d.overlay = overlay
	if overlay == nil || !overlay.directoryReady.Load() || overlay.bucketCount.Load() == 0 {
		return nil
	}
	for index := range overlay.usedBuckets {
		head := overlay.buckets[index].head.Load()
		if head == 0 {
			continue
		}
		if head > uint32(len(overlay.records)) {
			return storeio.ErrCommonPrimaryLeafCorrupt
		}
		// Head publication follows complete immutable record initialization.
		// Derive the identity from that record rather than a separately loaded
		// directory word, so a future publisher cannot produce a torn
		// {stale bucket,new head} observation in this captured cut.
		record := &overlay.records[head-1]
		if record.generation == 0 {
			return storeio.ErrCommonPrimaryLeafCorrupt
		}
		d.insert(storeio.BucketID(record.bucket), head)
	}
	return nil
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
				captured, err = capturePrimaryCurrentScanOverlay(
					captured,
					c.overlay(),
				)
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
	if view, epoch, ok := c.enterReadEpoch(); ok {
		state := view.state
		if state.root.PrimaryRoot == (storeio.PageRef{}) {
			epoch.Exit()
			return fileLogicalView{}, primaryCurrentScanPin{}, false, captured,
				storeio.ErrSegmentedTabletRouterCorrupt
		}
		var err error
		captured, err = capturePrimaryCurrentScanOverlay(
			captured,
			c.overlay(),
		)
		if err != nil {
			epoch.Exit()
			return fileLogicalView{}, primaryCurrentScanPin{}, false, captured, err
		}
		return view, primaryCurrentScanPin{
			epoch: epoch, direct: true,
		}, true, captured, nil
	}

	c.snapshotGate.RLock()
	view, stateErr := c.visibleLogicalView()
	if stateErr != nil {
		c.snapshotGate.RUnlock()
		return fileLogicalView{}, primaryCurrentScanPin{}, false, captured, stateErr
	}
	lease, leaseErr := c.leases.Acquire(view.retentionGeneration())
	c.snapshotGate.RUnlock()
	if leaseErr != nil {
		return fileLogicalView{}, primaryCurrentScanPin{}, false, captured,
			publicReaderLeaseError(leaseErr)
	}
	state := view.state
	if state.root.PrimaryRoot == (storeio.PageRef{}) {
		lease.Release()
		return fileLogicalView{}, primaryCurrentScanPin{}, false, captured,
			storeio.ErrSegmentedTabletRouterCorrupt
	}
	var err error
	captured, err = capturePrimaryCurrentScanOverlay(
		captured,
		c.overlay(),
	)
	if err != nil {
		lease.Release()
		return fileLogicalView{}, primaryCurrentScanPin{}, false, captured, err
	}
	return view, primaryCurrentScanPin{lease: lease}, true, captured, nil
}

type compactPrimaryScanBundle struct {
	decoder storeio.CompactPrimaryScanDecoder
	fast    storeio.CompactPrimaryScanFast
}

var compactPrimaryScanDecoderPool = sync.Pool{
	New: func() any { return new(compactPrimaryScanBundle) },
}

func acquireCompactPrimaryScanBundle() *compactPrimaryScanBundle {
	return compactPrimaryScanDecoderPool.Get().(*compactPrimaryScanBundle)
}

func releaseCompactPrimaryScanBundle(b *compactPrimaryScanBundle) {
	b.fast.ClearBorrowed()
	b.decoder.ClearBorrowed()
	compactPrimaryScanDecoderPool.Put(b)
}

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
	bundle := acquireCompactPrimaryScanBundle()
	defer releaseCompactPrimaryScanBundle(bundle)
	decoder := &bundle.decoder
	fast := &bundle.fast
	var err error
	if live != nil {
		err = live.openCursor(&cursor, seek)
	} else {
		err = storeio.InitPrimaryGraphCursorFrom(
			&cursor, c.cache, state.root.PrimaryRoot,
			catalogBounds, bounds, seek,
		)
	}
	if err != nil {
		return scratch, fmt.Errorf("current scan cursor: %w", err)
	}
	bounded := len(seek) != 0
	defer cursor.Close()
	if captured == nil || !captured.dirty {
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
				if drained := cursor.DrainedRows(); !bounded && drained != view.documentCount {
					return scratch, fmt.Errorf(
						"%w: current scan visited %d rows, want %d",
						storeio.ErrCommonPrimaryLeafCorrupt,
						drained, view.documentCount,
					)
				}
				return scratch, nil
			}
			// The cursor's reconstructed key can alias the returned splice
			// buffer. Keep it as a prefix while appending the overflow value.
			keyBytes := len(key)
			scratch = append(scratch[:0], key...)
			scratch, err = c.appendPrimaryOverflowValue(
				scratch, ref, bounds,
			)
			if err != nil {
				return scratch, fmt.Errorf("current rooted overflow: %w", err)
			}
			if err = fn(scratch[:keyBytes:keyBytes], scratch[keyBytes:]); err != nil {
				return scratch, err
			}
			cursor.AdoptSpliceScratch(scratch)
		}
	}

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
		var err error
		if head == 0 {
			// Clean leaf: zero overlay entries, drain the entire leaf directly.
			scratch, err = c.visitRangeRawCurrentBaseUntilFast(
				&cursor, decoder, fast, leaf.Len(), scratch, bounds, fn,
			)
			if err == errCurrentScanStop {
				return scratch, err
			}
			if err != nil {
				return scratch, fmt.Errorf(
					"current scan clean bucket=%d limit=%d: %w",
					bucket, leaf.Len(), err,
				)
			}
			visited += uint64(leaf.Len())
			if err := cursor.NextLeaf(); err != nil {
				return scratch, fmt.Errorf(
					"current scan successor bucket=%d: %w", bucket, err,
				)
			}
			continue
		}
		indexes := indexStack[:0]
		if overlay != nil {
			indexes, err = overlay.appendLatestBucketRecordsFromHead(
				indexes, bucket, head, 0, view.generation,
			)
			if err != nil {
				return scratch, fmt.Errorf(
					"current scan overlay bucket=%d: %w", bucket, err,
				)
			}
		}
		leafVisible := int64(leaf.Len())
		var previousKey []byte
		for at, index := range indexes {
			if int(index) >= len(overlay.records) {
				return scratch, fmt.Errorf(
					"%w: current overlay record bucket=%d index=%d",
					storeio.ErrCommonPrimaryLeafCorrupt, bucket, index,
				)
			}
			record := &overlay.records[index]
			keyEnd64 := uint64(record.keyOffset) + uint64(record.keyLen)
			valueEnd64 := uint64(record.valueOff) + uint64(record.valueLen)
			if record.keyLen == 0 || keyEnd64 > uint64(len(overlay.arena)) ||
				record.valueOff != uint32(keyEnd64) ||
				valueEnd64 > uint64(len(overlay.arena)) {
				return scratch, fmt.Errorf(
					"%w: current overlay arena bucket=%d index=%d",
					storeio.ErrCommonPrimaryLeafCorrupt, bucket, index,
				)
			}
			keyEnd := uint32(keyEnd64)
			key := overlay.arena[record.keyOffset:keyEnd:keyEnd]
			if at != 0 && bytes.Compare(previousKey, key) >= 0 {
				return scratch, fmt.Errorf(
					"%w: current overlay key order bucket=%d at=%d",
					storeio.ErrCommonPrimaryLeafCorrupt, bucket, at,
				)
			}
			previousKey = key
			if bounded && bytes.Compare(key, seek) < 0 {
				continue
			}

			rank, matchesBase := leaf.FindKey(key)
			// The rows of a run may share slots.
			if matchesBase && leaf.Len() <= storeio.CommonPrimaryLeafWideSlots && !overlay.bucketMultiSlot(bucket) {
				slotRank, slotOK := leaf.RankAtSlot(record.slot)
				if !slotOK || slotRank != rank {
					return scratch, fmt.Errorf(
						"%w: current overlay slot key bucket=%d slot=%d rank=%d slot_rank=%d",
						storeio.ErrCommonPrimaryLeafCorrupt, bucket, record.slot, rank,
						slotRank,
					)
				}
			} else if !matchesBase {
				rank = leaf.FirstRankFrom(key)
				if rank < leaf.Len() {
					baseKey, rowOK := leaf.AppendKey(baseKeyScratch[:0], rank)
					if !rowOK || bytes.Equal(baseKey, key) {
						return scratch, fmt.Errorf(
							"%w: current overlay insertion key bucket=%d rank=%d",
							storeio.ErrCommonPrimaryLeafCorrupt, bucket, rank,
						)
					}
				}
			}

			switch record.kind {
			case primaryUnifiedOverlayPut:
				if record.valueLen == 0 {
					return scratch, fmt.Errorf(
						"%w: empty current overlay put bucket=%d",
						storeio.ErrCommonPrimaryLeafCorrupt, bucket,
					)
				}
			case primaryUnifiedOverlayDelete:
				if record.valueLen != 0 {
					return scratch, fmt.Errorf(
						"%w: valued current overlay delete bucket=%d",
						storeio.ErrCommonPrimaryLeafCorrupt, bucket,
					)
				}
				// A final tombstone for an overlay-native key has no base row and
				// no visible output. It still participates in lexical validation.
				if !matchesBase {
					continue
				}
			default:
				return scratch, fmt.Errorf(
					"%w: current overlay kind bucket=%d kind=%d",
					storeio.ErrCommonPrimaryLeafCorrupt, bucket, record.kind,
				)
			}

			scratch, err = c.visitRangeRawCurrentBaseUntilFast(
				&cursor, decoder, fast, rank, scratch, bounds, fn,
			)
			if err == errCurrentScanStop {
				return scratch, err
			}
			if err != nil {
				return scratch, fmt.Errorf(
					"current scan base bucket=%d limit=%d: %w",
					bucket, rank, err,
				)
			}
			if matchesBase {
				cursor.AdoptSpliceScratch(scratch)
				consumeErr := cursor.ConsumeCurrentLeafBaseDecoded(
					decoder, key,
				)
				scratch = cursor.ReleaseSpliceScratch()
				if consumeErr != nil {
					return scratch, fmt.Errorf(
						"%w: consume overlay base bucket=%d rank=%d",
						consumeErr, bucket, rank,
					)
				}
				if record.kind == primaryUnifiedOverlayDelete {
					leafVisible--
					continue
				}
			} else {
				leafVisible++
			}
			value := overlay.arena[record.valueOff:uint32(valueEnd64):uint32(valueEnd64)]
			if err = fn(key, value); err != nil {
				return scratch, err
			}
		}
		scratch, err = c.visitRangeRawCurrentBaseUntilFast(
			&cursor, decoder, fast, leaf.Len(), scratch, bounds, fn,
		)
		if err == errCurrentScanStop {
			return scratch, err
		}
		if err != nil {
			return scratch, fmt.Errorf(
				"current scan tail bucket=%d limit=%d: %w",
				bucket, leaf.Len(), err,
			)
		}
		if leafVisible < 0 {
			return scratch, fmt.Errorf(
				"%w: negative current leaf count bucket=%d",
				storeio.ErrCommonPrimaryLeafCorrupt, bucket,
			)
		}
		visited += uint64(leafVisible)
		if err := cursor.NextLeaf(); err != nil {
			return scratch, fmt.Errorf(
				"current scan successor bucket=%d: %w", bucket, err,
			)
		}
	}
	if !bounded && visited != view.documentCount {
		return scratch, fmt.Errorf(
			"%w: current scan visited %d rows, want %d",
			storeio.ErrCommonPrimaryLeafCorrupt,
			visited,
			view.documentCount,
		)
	}
	return scratch, nil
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

// RangeRaw visits live rows in bytewise lexical key order. key and value are
// borrowed only for the callback; overflow values reuse one bounded buffer.
// Returning an error stops the scan immediately.
func (s *Snapshot) RangeRaw(fn func(key, value []byte) error) error {
	if s == nil || s.collection == nil || s.state == nil {
		return ErrClosed
	}
	s.collection.snapshotFullScanCalls.Add(1)
	_, err := s.rangeRawBuffer(nil, fn)
	return err
}

// RangeDocuments is RangeRaw with each row in its JSON form. The value is
// borrowed only for the callback.
func (s *Snapshot) RangeDocuments(fn func(key, value []byte) error) error {
	return s.RangeRaw(s.documentVisitor(fn))
}

// RangeAfterDocuments is RangeAfterRawBuffer with each row in its JSON form.
func (s *Snapshot) RangeAfterDocuments(after, scratch []byte, fn func(key, value []byte) error) ([]byte, error) {
	return s.RangeAfterRawBuffer(after, scratch, s.documentVisitor(fn))
}

// documentVisitor wraps fn to receive binary rows as JSON. It returns fn
// itself for a table that cannot hold binary rows.
func (s *Snapshot) documentVisitor(fn func(key, value []byte) error) func(key, value []byte) error {
	schema := s.TypedTupleSchema()
	if fn == nil || schema == nil || s.collection.options.OpaqueValues {
		return fn
	}
	var document []byte
	return func(key, value []byte) error {
		if IsTypedTuple(value) {
			var err error
			if document, err = AppendRowDocument(document[:0], schema, value); err != nil {
				return err
			}
			value = document
		}
		return fn(key, value)
	}
}

// RangeRawBuffer is RangeRaw with optional caller-owned overflow storage. When
// scratch is nil, the snapshot retains the grown buffer for subsequent scans;
// when scratch is non-nil, the returned slice preserves its grown capacity for
// the caller. Inline-only scans and warmed overflow scans allocate nothing when
// the selected scratch has sufficient capacity.
func (s *Snapshot) RangeRawBuffer(scratch []byte, fn func(key, value []byte) error) ([]byte, error) {
	if s == nil || s.collection == nil || s.state == nil {
		return scratch, ErrClosed
	}
	s.collection.snapshotFullScanCalls.Add(1)
	return s.rangeRawBuffer(scratch, fn)
}

// rangeRawBuffer executes one already-accounted complete snapshot scan. It is
// private so Table.RangeRawCurrentBuffer can preserve one-call/one-count
// semantics when its rare deferred-structural fallback materializes a Snapshot.
func (s *Snapshot) rangeRawBuffer(scratch []byte, fn func(key, value []byte) error) ([]byte, error) {
	if fn == nil {
		return scratch, nil
	}
	if scratch == nil {
		retained, err := s.rangePrimaryGraphBuffer(
			nil, nil, nil, s.overflowScanValue, fn,
		)
		s.overflowScanValue = retained
		return nil, err
	}
	return s.rangePrimaryGraphBuffer(nil, nil, nil, scratch, fn)
}

// RangeAfterRaw visits live rows whose key is strictly greater than after, in
// the same lexical order as RangeRaw. The primary graph seeks directly to the
// supplied floor; only an exact key equal to after is skipped. This is the
// resumable scan primitive used by online backfill and export workers.
func (s *Snapshot) RangeAfterRaw(
	after []byte,
	fn func(key, value []byte) error,
) error {
	if s == nil || s.collection == nil || s.state == nil {
		return ErrClosed
	}
	if fn == nil {
		return nil
	}
	if len(after) == 0 {
		return s.RangeRaw(fn)
	}
	return s.rangePrimaryGraph(after, nil, nil, func(key, value []byte) error {
		if bytes.Equal(key, after) {
			return nil
		}
		return fn(key, value)
	})
}

// RangeAfterRawBuffer is RangeAfterRaw with caller-owned overflow storage.
func (s *Snapshot) RangeAfterRawBuffer(
	after, scratch []byte,
	fn func(key, value []byte) error,
) ([]byte, error) {
	if s == nil || s.collection == nil || s.state == nil {
		return scratch, ErrClosed
	}
	if fn == nil {
		return scratch, nil
	}
	if len(after) == 0 {
		return s.RangeRawBuffer(scratch, fn)
	}
	return s.rangePrimaryGraphBuffer(after, nil, nil, scratch, func(key, value []byte) error {
		if bytes.Equal(key, after) {
			return nil
		}
		return fn(key, value)
	})
}

// RangeBoundsRaw visits live rows between native ordered-primary bounds.
// lower is inclusive unless lowerExclusive is true; upper is always exclusive.
// A nil bound is unbounded. The primary graph seeks directly to lower and stops
// at upper, so excluded leaves and rows are never decoded. The callback still
// receives borrowed bytes with the same lifetime and order as [Snapshot.RangeRaw].
func (s *Snapshot) RangeBoundsRaw(
	lower, upper []byte,
	lowerExclusive bool,
	fn func(key, value []byte) error,
) error {
	if s == nil || s.collection == nil || s.state == nil {
		return ErrClosed
	}
	if fn == nil || len(lower) != 0 && len(upper) != 0 && bytes.Compare(lower, upper) >= 0 {
		return nil
	}
	if len(lower) == 0 && len(upper) == 0 {
		return s.RangeRaw(fn)
	}
	lower = s.exclusiveRangeLower(lower, lowerExclusive)
	return s.rangePrimaryGraph(lower, upper, nil, fn)
}

// RangeBoundsRawBuffer is [Snapshot.RangeBoundsRaw] with caller-owned overflow
// reconstruction storage. Reusing the returned slice keeps warmed bounded scans
// allocation-free.
func (s *Snapshot) RangeBoundsRawBuffer(
	lower, upper, scratch []byte,
	lowerExclusive bool,
	fn func(key, value []byte) error,
) ([]byte, error) {
	if s == nil || s.collection == nil || s.state == nil {
		return scratch, ErrClosed
	}
	if fn == nil || len(lower) != 0 && len(upper) != 0 && bytes.Compare(lower, upper) >= 0 {
		return scratch, nil
	}
	if len(lower) == 0 && len(upper) == 0 {
		return s.RangeRawBuffer(scratch, fn)
	}
	lower = s.exclusiveRangeLower(lower, lowerExclusive)
	return s.rangePrimaryGraphBuffer(lower, upper, nil, scratch, fn)
}

// RangeBoundsRawInto is [Snapshot.RangeBoundsRawBuffer] (inclusive lower,
// exclusive upper, either may be empty) that decodes each inline row onto
// the tail of *dst, so a caller that keeps rows stores them without a
// second copy: when fn runs, key and value are the last bytes of *dst. The
// caller may truncate *dst between rows. Overflow and columnar rows are
// delivered from scratch instead and leave *dst unchanged.
func (s *Snapshot) RangeBoundsRawInto(
	lower, upper []byte,
	dst *[]byte,
	scratch []byte,
	fn func(key, value []byte) error,
) ([]byte, error) {
	if s == nil || s.collection == nil || s.state == nil {
		return scratch, ErrClosed
	}
	s.scanAccumulate = dst
	defer func() { s.scanAccumulate = nil }()
	if len(lower) == 0 && len(upper) == 0 {
		s.collection.snapshotFullScanCalls.Add(1)
	}
	return s.rangeBoundsRawBuffer(lower, upper, scratch, fn)
}

func (s *Snapshot) rangeBoundsRawBuffer(
	lower, upper, scratch []byte,
	fn func(key, value []byte) error,
) ([]byte, error) {
	if fn == nil || len(lower) != 0 && len(upper) != 0 && bytes.Compare(lower, upper) >= 0 {
		return scratch, nil
	}
	if len(lower) == 0 && len(upper) == 0 {
		return s.rangeRawBuffer(scratch, fn)
	}
	return s.rangePrimaryGraphBuffer(lower, upper, nil, scratch, fn)
}

func (s *Snapshot) exclusiveRangeLower(lower []byte, exclusive bool) []byte {
	if !exclusive || len(lower) == 0 {
		return lower
	}
	s.rangeLowerScratch = append(s.rangeLowerScratch[:0], lower...)
	s.rangeLowerScratch = append(s.rangeLowerScratch, 0)
	return s.rangeLowerScratch
}

// RangeBoundsKeysBuffer is [Snapshot.RangeBoundsRawBuffer] for callers that
// need only keys: fn receives each key with a nil value, and no value is
// decoded or read from an overflow chain. lower is inclusive and upper is
// exclusive; both must be non-empty.
func (s *Snapshot) RangeBoundsKeysBuffer(
	lower, upper []byte,
	fn func(key, value []byte) error,
) error {
	if s == nil || s.collection == nil || s.state == nil {
		return ErrClosed
	}
	if fn == nil || len(lower) == 0 || len(upper) == 0 || bytes.Compare(lower, upper) >= 0 {
		return nil
	}
	if s.collection.isColumnar() {
		_, err := s.collection.rangeColumnarPrimaryGraphBuffer(
			s.state, s.state.root.Generation, lower, upper, nil, nil,
			func(key, _ []byte) error { return fn(key, nil) },
		)
		return err
	}
	if s.live != nil {
		scratch, err := s.rangeLive(lower, upper, nil, s.overflowScanValue, true, fn)
		s.overflowScanValue = scratch
		return err
	}
	state := s.state
	var cursor storeio.PrimaryGraphCursor
	err := storeio.InitPrimaryGraphCursor(
		&cursor, s.collection.cache, state.root.PrimaryRoot,
		storeio.GlobalTabletCatalogBounds{
			StoreID:                state.root.StoreID,
			SelectedRootGeneration: state.root.Generation,
			FileEnd:                state.fileEnd,
			NextLogicalID:          state.root.NextLogicalID,
		},
		storeio.CommonPrimaryLeafBounds{
			FileEnd:           state.fileEnd,
			NextLogicalID:     state.root.NextLogicalID,
			AllocationQuantum: state.root.PageSize,
		},
		lower, upper,
	)
	if err != nil {
		return err
	}
	cursor.AdoptSpliceScratch(s.scanSpliceScratch)
	bundle := acquireCompactPrimaryScanBundle()
	err = cursor.VisitInlineKeys(&bundle.decoder, fn)
	releaseCompactPrimaryScanBundle(bundle)
	s.scanSpliceScratch = cursor.ReleaseSpliceScratch()
	cursor.Close()
	return err
}

// RangePrefixRaw visits only live rows whose bytewise key starts with prefix,
// in the same lexical order as RangeRaw. The primary graph seeks directly to
// the prefix floor and stops at its lexical successor; it never filters a full
// table scan. Key and value lifetimes match RangeRaw.
func (s *Snapshot) RangePrefixRaw(
	prefix []byte,
	fn func(key, value []byte) error,
) error {
	if s == nil || s.collection == nil || s.state == nil {
		return ErrClosed
	}
	if fn == nil {
		return nil
	}
	if len(prefix) == 0 {
		return s.RangeRaw(fn)
	}
	return s.rangePrimaryGraph(nil, nil, prefix, fn)
}

// RangePrefixRawBuffer is RangePrefixRaw with caller-owned overflow storage.
// Reusing the returned slice keeps warmed prefix scans allocation-free.
func (s *Snapshot) RangePrefixRawBuffer(
	prefix, scratch []byte,
	fn func(key, value []byte) error,
) ([]byte, error) {
	if s == nil || s.collection == nil || s.state == nil {
		return scratch, ErrClosed
	}
	if fn == nil {
		return scratch, nil
	}
	if len(prefix) == 0 {
		return s.RangeRawBuffer(scratch, fn)
	}
	return s.rangePrimaryGraphBuffer(nil, nil, prefix, scratch, fn)
}

// rangePrimaryGraph is the ordered-primary scan core. lower is inclusive,
// upper is exclusive, and a non-empty prefix additionally bounds the result.
func (s *Snapshot) rangePrimaryGraph(
	lower, upper, prefix []byte,
	fn func(key, value []byte) error,
) error {
	scratch, err := s.rangePrimaryGraphBuffer(
		lower, upper, prefix, s.overflowScanValue, fn,
	)
	s.overflowScanValue = scratch
	return err
}

func (s *Snapshot) rangePrimaryGraphBuffer(
	lower, upper, prefix, scratch []byte,
	fn func(key, value []byte) error,
) ([]byte, error) {
	if s.collection.isColumnar() {
		return s.collection.rangeColumnarPrimaryGraphBuffer(
			s.state, s.state.root.Generation, lower, upper, prefix, scratch, fn,
		)
	}
	if s.live != nil {
		return s.rangeLive(lower, upper, prefix, scratch, false, fn)
	}
	state := s.state
	catalogBounds := storeio.GlobalTabletCatalogBounds{
		StoreID:                state.root.StoreID,
		SelectedRootGeneration: state.root.Generation,
		FileEnd:                state.fileEnd,
		NextLogicalID:          state.root.NextLogicalID,
	}
	leafBounds := storeio.CommonPrimaryLeafBounds{
		FileEnd:           state.fileEnd,
		NextLogicalID:     state.root.NextLogicalID,
		AllocationQuantum: state.root.PageSize,
	}
	var (
		cursor storeio.PrimaryGraphCursor
		err    error
	)
	if len(prefix) != 0 {
		err = storeio.InitPrimaryGraphPrefixCursor(
			&cursor, s.collection.cache, state.root.PrimaryRoot,
			catalogBounds, leafBounds, prefix,
		)
	} else {
		err = storeio.InitPrimaryGraphCursor(
			&cursor, s.collection.cache, state.root.PrimaryRoot,
			catalogBounds, leafBounds, lower, upper,
		)
	}
	if err != nil {
		if errors.Is(err, storeio.ErrCommonPrimaryLeafCorrupt) {
			if isCol, colErr := s.collection.snapshotIsColumnar(s.state); colErr == nil && isCol {
				return s.collection.rangeColumnarPrimaryGraphBuffer(
					s.state, s.state.root.Generation, lower, upper, prefix, scratch, fn,
				)
			}
		}
		return scratch, err
	}
	// Seed the cursor's splice buffer from the Snapshot's retained scratch and
	// hand the grown buffer back when the scan ends, so compact VCS1 row
	// reconstruction reuses one allocation across every scan of this snapshot
	// rather than growing a fresh buffer per scan. Keep this separate from the
	// overflow-value scratch: the cursor's borrowed key may still reference the
	// splice buffer when the callback receives the resolved value.
	cursor.AdoptSpliceScratch(s.scanSpliceScratch)
	cursor.AccumulateInto(s.scanAccumulate)
	// The fused drain stops at each out-of-line row and returns its key and chain
	// head; the resolved value is reassembled into one reused buffer and delivered
	// to fn exactly like an inline value, then the drain is re-entered. Passing fn
	// straight through (no wrapper closure) keeps an inline scan allocation-free.
	var scanErr error
	bundle := acquireCompactPrimaryScanBundle()
	decoder := &bundle.decoder
	for scanErr == nil {
		key, ref, err := cursor.VisitInlineDecoded(decoder, fn)
		if err != nil {
			scanErr = err
			break
		}
		if ref == (storeio.PageRef{}) {
			break
		}
		scratch, err = s.collection.appendPrimaryOverflowValue(
			scratch[:0], ref, leafBounds,
		)
		if err != nil {
			scanErr = err
			break
		}
		if err := fn(key, scratch); err != nil {
			scanErr = err
			break
		}
	}
	releaseCompactPrimaryScanBundle(bundle)
	s.scanSpliceScratch = cursor.ReleaseSpliceScratch()
	cursor.Close()
	return scratch, scanErr
}

// RangeMasksRaw visits only the live stable slots named by ordered masks.
// Masks must be strictly increasing by Chunk; zero and dead bits are ignored.
// The callback order is identical to filtering RangeRaw, so query execution
// can push an exact index bound into page reads without changing LIMIT,
// grouping, or stable tie semantics. Inline key/value slices borrow one cache
// lease for the callback. One overflow buffer is reused for the complete call.
func (s *Snapshot) RangeMasksRaw(masks []store.Mask, fn func(key, value []byte) error) error {
	if s == nil || s.collection == nil || s.state == nil {
		return ErrClosed
	}
	if fn == nil {
		return nil
	}
	scratch, err := s.rangePrimaryMasks(
		masks, nil, nil, false, s.scanSpliceScratch,
		func(_ store.Location, key, value []byte) error {
			return fn(key, value)
		},
	)
	s.scanSpliceScratch = scratch
	return err
}

// RangeMasksRawBuffer is RangeMasksRaw with caller-owned overflow storage.
// The returned slice preserves capacity even when iteration stops with an
// error, allowing a retry loop to remain allocation-free.
func (s *Snapshot) RangeMasksRawBuffer(masks []store.Mask, scratch []byte, fn func(key, value []byte) error) ([]byte, error) {
	if s == nil || s.collection == nil || s.state == nil {
		return scratch, ErrClosed
	}
	if fn == nil {
		return scratch, nil
	}
	return s.rangePrimaryMasks(
		masks, nil, nil, false, scratch,
		func(_ store.Location, key, value []byte) error {
			return fn(key, value)
		},
	)
}

// RangeMasksBoundsRawBuffer intersects stable-slot masks with native ordered-
// primary bounds before handing a row to the caller. lower is inclusive unless
// lowerExclusive is true; upper is exclusive. Whole candidate leaves beyond
// upper or provably below lower are skipped, and an out-of-line value whose key
// is outside the span is never reconstructed.
func (s *Snapshot) RangeMasksBoundsRawBuffer(
	masks []store.Mask,
	lower, upper, scratch []byte,
	lowerExclusive bool,
	fn func(key, value []byte) error,
) ([]byte, error) {
	if s == nil || s.collection == nil || s.state == nil {
		return scratch, ErrClosed
	}
	if fn == nil || len(lower) != 0 && len(upper) != 0 && bytes.Compare(lower, upper) >= 0 {
		return scratch, nil
	}
	return s.rangePrimaryMasks(
		masks, lower, upper, lowerExclusive, scratch,
		func(_ store.Location, key, value []byte) error { return fn(key, value) },
	)
}

// RangeMasksRawRowsBuffer is the location-aware form of
// [Snapshot.RangeMasksRawBuffer]. The callback receives the stable row
// address selected from this snapshot. It is useful when a covering index
// decides most rows and a query must preserve first-row ordering while
// rechecking only the residual candidates.
//
// Masks must be strictly increasing by Chunk. Zero and dead bits are ignored.
// key and value borrow one cache lease for the callback; overflow storage is
// returned for reuse.
func (s *Snapshot) RangeMasksRawRowsBuffer(
	masks []store.Mask,
	scratch []byte,
	fn func(row store.Location, key, value []byte) error,
) ([]byte, error) {
	if s == nil || s.collection == nil || s.state == nil {
		return scratch, ErrClosed
	}
	if fn == nil {
		return scratch, nil
	}
	return s.rangePrimaryMasks(masks, nil, nil, false, scratch, fn)
}

// rangePrimaryMasks materializes selected rows from the snapshot-rooted primary
// graph. Masks are grouped by bucket (four quadrant tiles per bucket), paired
// with the immutable floor retained by this snapshot's router, and sorted by
// that floor. A coherently sampled handle no newer than the snapshot visibility
// cut pins its immutable page directly; a handle advanced after capture is
// resolved by floor through state.root.PrimaryRoot. Any row-overlay suffix in
// the snapshot cut is merged at that exact generation. Thus old exact masks,
// old leaf slots, and old row images all come from one generation, and callbacks
// retain the lexical order of RangeRaw after non-contiguous bucket allocation.
// Every selected bit is rechecked against the pinned exact epoch's live-slot
// map, so a mask that names a dead or absent slot fails closed.
func (s *Snapshot) rangePrimaryMasks(
	masks []store.Mask,
	lower, upper []byte,
	lowerExclusive bool,
	scratch []byte,
	fn func(row store.Location, key, value []byte) error,
) ([]byte, error) {
	state := s.state
	router := s.primaryRouter
	if router == nil {
		return scratch, store.ErrMaskChunk
	}
	bounds := s.collection.primaryLeafBounds(state)
	catalogBounds := storeio.GlobalTabletCatalogBounds{
		StoreID:                state.root.StoreID,
		SelectedRootGeneration: state.root.PrimaryRoot.Generation,
		FileEnd:                state.fileEnd,
		NextLogicalID:          state.root.NextLogicalID,
	}
	// Liveness enforcement resolves through the pinned epoch's read rule at
	// this snapshot's generation: newest tile record ≤ G, else the flat
	// table — the same fence the probe's posting recheck uses.
	epoch := s.epoch
	if epoch != nil && !epoch.hydrated.Load() {
		if err := epoch.ensureHydrated(s.collection); err != nil {
			return scratch, err
		}
	}
	enforceLive := epoch != nil
	atGen := state.root.Generation
	overlayTiles := enforceLive && epoch.tileRecordCount.Load() != 0
	// The Snapshot-owned buffer reassembles each selected out-of-line value, kept
	// separate from the posting scratch that borrows the row's key and descriptor.
	// Using the field rather than a captured local keeps the per-bucket callback
	// free of a boxed-capture allocation (zero-GC scan hot path).
	s.overflowScanValue = s.overflowScanValue[:0]
	s.maskGroups = s.maskGroups[:0]
	floorsOrdered := true
	var previous uint32
	for at := 0; at < len(masks); {
		if at != 0 && masks[at].Chunk <= previous {
			return scratch, store.ErrMaskOrder
		}
		bucket := masks[at].Chunk >> 2
		if bucket >= storeio.PrimaryBucketIDLimit {
			return scratch, store.ErrMaskChunk
		}
		group := primarySnapshotMaskGroup{
			bucket: storeio.BucketID(bucket),
		}
		for at < len(masks) && masks[at].Chunk>>2 == bucket {
			mask := masks[at]
			if at != 0 && mask.Chunk <= previous {
				return scratch, store.ErrMaskOrder
			}
			previous = mask.Chunk
			quadrant := mask.Chunk & 3
			if mask.Bits != 0 && enforceLive &&
				mask.Bits&^epoch.resolveLiveWord(
					mask.Chunk, atGen, overlayTiles,
				) != 0 {
				return scratch, store.ErrMaskChunk
			}
			group.selected[quadrant] = mask.Bits
			at++
		}
		var ok bool
		group.route, group.floor, ok = router.ResolveBucketFloor(group.bucket)
		if !ok {
			return scratch, store.ErrMaskChunk
		}
		if len(s.maskGroups) != 0 {
			order := bytes.Compare(
				s.maskGroups[len(s.maskGroups)-1].floor, group.floor,
			)
			if order == 0 {
				return scratch, store.ErrMaskChunk
			}
			floorsOrdered = floorsOrdered && order < 0
		}
		s.maskGroups = append(s.maskGroups, group)
	}
	if !floorsOrdered {
		slices.SortFunc(
			s.maskGroups,
			func(a, b primarySnapshotMaskGroup) int {
				return bytes.Compare(a.floor, b.floor)
			},
		)
		for i := 1; i < len(s.maskGroups); i++ {
			if bytes.Equal(s.maskGroups[i-1].floor, s.maskGroups[i].floor) {
				return scratch, store.ErrMaskChunk
			}
		}
	}
	if len(s.maskGroups) == 0 {
		return scratch, nil
	}
	// A retained router handle whose leaf generation is not newer than the
	// snapshot visibility cut still names an immutable page that belongs to this
	// snapshot and takes the original one-pin fast path. A bucket rewritten after
	// capture falls back to
	// one lazy rooted cursor; multiple stale buckets share that descent and its
	// lexical successors. Sampling the handle and generation through the router
	// seqlock is race-safe even while a newer publisher flips it.
	var cursor storeio.PrimaryGraphCursor
	defer cursor.Close()
	rooted := false
	newest := state.root.Generation
	if s.live != nil {
		newest = s.live.leaves
	}
	for groupAt := range s.maskGroups {
		group := &s.maskGroups[groupAt]
		if len(upper) != 0 && bytes.Compare(group.floor, upper) >= 0 {
			break
		}
		if len(lower) != 0 && groupAt+1 < len(s.maskGroups) &&
			bytes.Compare(s.maskGroups[groupAt+1].floor, lower) <= 0 {
			continue
		}
		if group.selected[0]|group.selected[1]|group.selected[2]|group.selected[3] == 0 {
			continue
		}
		leafLower, leafUpper, leafExclusive := lower, upper, lowerExclusive
		if len(lower) != 0 && groupAt > 0 {
			cmpFloor := bytes.Compare(group.floor, lower)
			if cmpFloor > 0 || (cmpFloor == 0 && !lowerExclusive) {
				leafLower, leafExclusive = nil, false
			}
		}
		if len(upper) != 0 && groupAt+1 < len(s.maskGroups) &&
			bytes.Compare(s.maskGroups[groupAt+1].floor, upper) <= 0 {
			leafUpper = nil
		}
		var (
			stripe  storeio.CompactPrimaryStripeView
			header  storeio.PageHeader
			payload []byte
			lease   storeio.PageLease
			err     error
		)
		if group.route.Ref.Generation <= newest {
			lease, err = router.AcquireLeaf(s.collection.cache, group.route)
			if err != nil {
				return scratch, err
			}
			header = lease.Header()
			payload = lease.Payload()
		} else if ref, split := s.live.splitLeaf(group.bucket); split {
			lease, err = s.collection.cache.Acquire(ref)
			if err != nil {
				return scratch, err
			}
			header = lease.Header()
			payload = lease.Payload()
		} else {
			if !rooted {
				if err = storeio.InitPrimaryGraphCursor(
					&cursor, s.collection.cache, state.root.PrimaryRoot,
					catalogBounds, bounds, group.floor, nil,
				); err != nil {
					return scratch, err
				}
				rooted = true
			} else if err = cursor.NextLeaf(); err != nil {
				return scratch, err
			}
			for {
				bucket, rooted, pageOK := cursor.CurrentUnifiedLeaf()
				if !pageOK {
					return scratch, store.ErrMaskChunk
				}
				if bucket == group.bucket {
					stripe = rooted
					_, header, payload, _ = cursor.CurrentUnifiedLeafHeaderPayload()
					break
				}
				if err = cursor.NextLeaf(); err != nil {
					return scratch, err
				}
			}
		}
		if s.waitingLeaf(group.bucket) {
			scratch, err = s.rangePrimaryOverlayMaskedLeaf(
				header, payload, group.bucket, bounds, group.selected,
				leafLower, leafUpper, leafExclusive, scratch, fn,
			)
		} else {
			if lease.Page() != nil {
				var ok bool
				stripe, ok = lease.CompactPrimaryStripe(state.root.StoreID, group.bucket)
				if !ok {
					lease.Release()
					return scratch, storeio.ErrPrimaryExactIndexCorrupt
				}
			}
			scratch, err = stripe.VisitSelectedPostingRows(
				group.selected, scratch,
				func(slot uint8, key, raw []byte, overflow bool) error {
					if !rawKeyWithinBounds(key, leafLower, leafUpper, leafExclusive) {
						return nil
					}
					quadrant := slot >> 6
					value := raw
					if overflow {
						// The posting scratch already holds the borrowed
						// key/descriptor; keep the resolved value separate.
						resolved, rErr :=
							s.collection.appendPrimaryOverflowValue(
								s.overflowScanValue[:0],
								storeio.DecodePrimaryOverflowRef(raw), bounds,
							)
						if rErr != nil {
							return rErr
						}
						s.overflowScanValue = resolved
						value = resolved
					}
					return fn(store.Location{
						Chunk: uint32(group.bucket)<<2 | uint32(quadrant),
						Slot:  slot & 63,
					}, key, value)
				},
			)
		}
		lease.Release()
		if err != nil {
			return scratch, err
		}
	}
	return scratch, nil
}

// rangePrimaryOverlayMaskedLeaf visits the selected rows of one leaf that has
// rows waiting in the overlay, in key order. Only selected rows are decoded. An
// overlay record owns its slot: the leaf's row there is an older version of the
// same row, or a row deleted before the slot was reused.
func (s *Snapshot) rangePrimaryOverlayMaskedLeaf(
	header storeio.PageHeader,
	payload []byte,
	bucket storeio.BucketID,
	bounds storeio.CommonPrimaryLeafBounds,
	selected [4]uint64,
	lower, upper []byte,
	lowerExclusive bool,
	scratch []byte,
	fn func(row store.Location, key, value []byte) error,
) ([]byte, error) {
	stripe, ok := storeio.AdmittedCachedCompactPrimaryStripe(
		header, payload, s.state.root.StoreID, bucket,
	)
	if !ok || stripe.Len() > storeio.CommonPrimaryLeafWideSlots {
		return scratch, storeio.ErrCommonPrimaryLeafCorrupt
	}
	var buffer [storeio.CommonPrimaryLeafWideSlots]uint32
	overlay, records, err := s.waitingRecords(buffer[:0], bucket)
	if err != nil {
		return scratch, err
	}
	fromLeaf, puts := selected, 0
	for _, index := range records {
		record := &overlay.records[index]
		bit := uint64(1) << (record.slot & 63)
		fromLeaf[record.slot>>6] &^= bit
		if record.kind == primaryUnifiedOverlayPut && selected[record.slot>>6]&bit != 0 {
			records[puts] = index
			puts++
		}
	}
	if puts, err = overlay.sortLatestBucketRecordsSlice(records[:puts]); err != nil {
		return scratch, err
	}
	records = records[:puts]
	emit := func(slot uint8, key, value []byte) error {
		return fn(store.Location{
			Chunk: uint32(bucket)<<2 | uint32(slot>>6),
			Slot:  slot & 63,
		}, key, value)
	}
	// waiting visits the overlay's rows below key, or all of them when key is
	// nil.
	waiting := func(key []byte) error {
		for len(records) != 0 {
			index := records[0]
			if int(index) >= len(overlay.records) {
				return storeio.ErrCommonPrimaryLeafCorrupt
			}
			record := &overlay.records[index]
			keyEnd64 := uint64(record.keyOffset) + uint64(record.keyLen)
			valueEnd64 := uint64(record.valueOff) + uint64(record.valueLen)
			if record.keyLen == 0 || record.valueLen == 0 ||
				keyEnd64 > uint64(len(overlay.arena)) ||
				record.valueOff != uint32(keyEnd64) ||
				valueEnd64 > uint64(len(overlay.arena)) {
				return storeio.ErrCommonPrimaryLeafCorrupt
			}
			keyEnd := uint32(keyEnd64)
			valueEnd := uint32(valueEnd64)
			rowKey := overlay.arena[record.keyOffset:keyEnd:keyEnd]
			if key != nil && bytes.Compare(rowKey, key) >= 0 {
				return nil
			}
			records = records[1:]
			if !rawKeyWithinBounds(rowKey, lower, upper, lowerExclusive) {
				continue
			}
			if err := emit(record.slot, rowKey, overlay.arena[record.valueOff:valueEnd:valueEnd]); err != nil {
				return err
			}
		}
		return nil
	}
	if fromLeaf[0]|fromLeaf[1]|fromLeaf[2]|fromLeaf[3] == 0 {
		return scratch, waiting(nil)
	}
	scratch, err = stripe.VisitSelectedPostingRows(
		fromLeaf, scratch,
		func(slot uint8, key, value []byte, overflow bool) error {
			if len(records) != 0 {
				if err := waiting(key); err != nil {
					return err
				}
			}
			if !rawKeyWithinBounds(key, lower, upper, lowerExclusive) {
				return nil
			}
			if overflow {
				resolved, err := s.collection.appendPrimaryOverflowValue(
					s.overflowScanValue[:0],
					storeio.DecodePrimaryOverflowRef(value), bounds,
				)
				if err != nil {
					return err
				}
				s.overflowScanValue = resolved
				value = resolved
			}
			return emit(slot, key, value)
		},
	)
	if err != nil {
		return scratch, err
	}
	return scratch, waiting(nil)
}

func rawKeyWithinBounds(key, lower, upper []byte, lowerExclusive bool) bool {
	if len(lower) != 0 {
		order := bytes.Compare(key, lower)
		if order < 0 || order == 0 && lowerExclusive {
			return false
		}
	}
	return len(upper) == 0 || bytes.Compare(key, upper) < 0
}
