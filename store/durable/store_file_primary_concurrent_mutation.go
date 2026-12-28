package durable

import (
	"bytes"
	"fmt"
	"time"

	"github.com/thesyncim/vibedb/internal/storeio"
)

// tryConcurrentPrimaryPut applies every Put whose fallible work is leaf-local:
// an inline replacement, a resurrection, or an insert that can claim one free
// stable envelope slot and still satisfy the leaf's exact trivial-content
// bound. Splits, overflow, and slot exhaustion remain structural fallbacks.
// handled=false means the caller must release this function's defers and enter
// that unchanged lane; this function never attempts an RWMutex upgrade.
func (c *Table) tryConcurrentPrimaryPut(
	key, src []byte,
) (handled, created bool, err error) {
	if c.options.OpaqueValues || !c.packedLogicalCutEnabled() ||
		c.onlineIndexBuild.Load() {
		return false, false, nil
	}
	pool := c.primaryConcurrentContexts
	if pool == nil {
		return false, false, nil
	}

	// These bounds and the context belong exclusively to this caller and are
	// immutable for the table's lifetime. Keep validation and JSON tape /
	// canonical construction outside writer so an exclusive checkpoint or
	// structural writer cannot be convoyed behind CPU-private work. Any result
	// remains provisional until the locked closed, persistence, and lane checks
	// below have re-established their public error precedence.
	eligible := true
	var preflightErr error
	var canonical []byte
	var canonicalIndex storeio.CanonicalSpanIndex
	var context *primaryConcurrentContext
	switch {
	case len(key) == 0 || len(key) > c.options.MaxKeyBytes ||
		len(key) > storeio.CommonPrimaryLeafMaxKeyBytes:
		preflightErr = ErrKeyTooLarge
	case len(src) == 0 || len(src) > c.options.MaxDocumentBytes:
		preflightErr = ErrDocumentTooLarge
	case len(src) > c.options.InlineValueBytes || len(src) > pool.rawLimit:
		// Values that cannot possibly enter the inline overlay are left to the
		// established path without paying for a parallel tape build.
		eligible = false
	default:
		context = pool.acquire()
		if context == nil {
			return false, false, ErrClosed
		}
		defer pool.release(context)
		if hook := concurrentPrimaryPutCanonicalizeHook; hook == nil {
			canonical, canonicalIndex, eligible, preflightErr =
				context.canonicalize(src, c.options.Table.IndexOptions)
		} else {
			hook(false)
			canonical, canonicalIndex, eligible, preflightErr =
				context.canonicalize(src, c.options.Table.IndexOptions)
			hook(true)
		}
		if preflightErr == nil && eligible &&
			len(canonical) > c.options.InlineValueBytes {
			eligible = false
		}
	}
	if preflightErr == nil && eligible {
		if err := c.ensureOrdinaryBufferedRecoveryJournal(); err != nil {
			return false, false, err
		}
	}

	c.writer.RLock()
	defer c.writer.RUnlock()
	if c.closed {
		return false, false, ErrClosed
	}
	if failure := c.PersistenceError(); failure != nil {
		return false, false, failure
	}
	if c.options.OpaqueValues || !c.buffered() || c.options.RecoveryJournal ||
		c.options.Table.Schema != nil ||
		len(c.options.indexes) != 0 || c.primaryEpoch != nil ||
		c.onlineIndexBuild.Load() || c.journalReplaying ||
		c.overlay() == nil {
		return false, false, nil
	}
	if preflightErr != nil {
		return false, false, preflightErr
	}
	if !eligible {
		return false, false, nil
	}
	// Readers do not veto append-only overlay publication: they filter immutable
	// records by generation, and the publisher fences router/state advancement.
	// The only destructive optimization, arena reuse, independently raises a
	// reader fence and declines while either a Snapshot lease or direct epoch is
	// active. A long-lived Snapshot may therefore consume the bounded append
	// window, but pressure still falls back through the established fenced fold.
	if len(key)+len(canonical) > c.overlay().capacityBytes() {
		return false, false, nil
	}

	state := c.state.Load()
	if state == nil || state.root.PrimaryRoot == (storeio.PageRef{}) {
		return false, false, ErrClosed
	}
	router := c.primaryRouter.Load()
	if router == nil {
		return false, false, storeio.ErrSegmentedTabletRouterCorrupt
	}
	route, ok := router.Route(key)
	if !ok || route.Ref == (storeio.PageRef{}) {
		return false, false, storeio.ErrSegmentedTabletRouterCorrupt
	}

	// Acquire the immutable compact leaf and locate the base key BEFORE taking
	// the per-bucket stripe lock. Because c.writer.RLock() is held throughout,
	// router and leaf contents cannot change; keeping this read-only work
	// outside stripe.mu sharply reduces same-leaf lock hold time under 32–64
	// concurrent writers.
	logicalView, logicalOK := c.writerLogicalView()
	state = logicalView.state
	if !logicalOK || state == nil {
		return false, false, ErrClosed
	}
	leafLease, err := router.AcquireLeaf(c.cache, route)
	if err != nil {
		return false, false, err
	}
	page := leafLease.Page()
	if storeio.PrimaryLeafClass(page) != storeio.CommonPrimaryLeafCompact {
		leafLease.Release()
		return false, false, nil
	}
	// AcquireLeaf returned a checksum- and identity-admitted cache lease. Recheck
	// the compact grammar against that immutable lease without hashing the whole
	// stripe again on every replacement.
	leaf, ok := storeio.AdmittedCachedCompactPrimaryStripe(
		leafLease.Header(), leafLease.Payload(), c.storeID, route.Bucket,
	)
	if !ok {
		leafLease.Release()
		return false, false, fmt.Errorf(
			"concurrent put admit compact bucket=%d: %w",
			route.Bucket, storeio.ErrCommonPrimaryLeafCorrupt,
		)
	}
	baseRank, baseFound := leaf.FindKey(key)
	largeUnindexed := leaf.Len() > storeio.CommonPrimaryLeafWideSlots ||
		!baseFound && leaf.Len() == storeio.CommonPrimaryLeafWideSlots
	baseSlot, slotOK := uint8(0), largeUnindexed
	if !largeUnindexed {
		baseSlot, slotOK = leaf.PostingSlot(baseRank)
	}
	if baseFound && !slotOK {
		leafLease.Release()
		return false, false, fmt.Errorf(
			"concurrent put posting slot bucket=%d rank=%d: %w",
			route.Bucket, baseRank, storeio.ErrCommonPrimaryLeafCorrupt,
		)
	}

	stripe := &c.primaryConcurrentStripes[primaryConcurrentStripeIndex(route.Bucket)]
	if !stripe.mu.TryLock() {
		// Wait only for this bounded leaf stripe. Falling back to the exclusive
		// writer here makes Go's RWMutex writer preference convoy every unrelated
		// shared writer behind a single same-leaf collision.
		if concurrentPrimaryStripeContendedHook != nil {
			concurrentPrimaryStripeContendedHook(route.Bucket)
		}
		started := time.Now()
		stripe.mu.Lock()
		c.concurrentPrimaryStripeWaitNS.observe(uint64(time.Since(started)))
	}
	defer stripe.mu.Unlock()

	// Reload logical generation after acquiring stripe.mu; state/router
	// remain pinned by c.writer.RLock().
	logicalView, logicalOK = c.writerLogicalView()
	if !logicalOK || logicalView.state == nil {
		leafLease.Release()
		return false, false, ErrClosed
	}
	current, disposition, overlaySlot, previousWide := c.overlay().lookupPending(
		route.Bucket, route.Hash, key,
	)
	pendingInfo := c.overlay().pendingBucketInfo(route.Bucket)
	pendingRaw, pendingRows := pendingInfo.rawBytes, pendingInfo.rows
	leafWasEmpty := leaf.Len()+pendingRows == 0
	oldLen := 0
	var baseValue []byte
	stableSlot := baseSlot
	countDelta := 0
	switch disposition {
	case primaryUnifiedOverlayValue:
		oldLen = len(current)
		stableSlot = overlaySlot
	case primaryUnifiedOverlayDeleted:
		created = true
		countDelta = 1
		stableSlot = overlaySlot
	case primaryUnifiedOverlayMissing:
		if baseFound {
			if !largeUnindexed &&
				leaf.Len() == storeio.CommonPrimaryLeafWideSlots &&
				pendingInfo.active &&
				pendingInfo.insertSlots[baseSlot>>6]&(uint64(1)<<uint(baseSlot&63)) != 0 {
				leafLease.Release()
				return false, false, errConcurrentPrimaryPressure
			}
			if _, overflow := leaf.OverflowRef(baseRank); overflow {
				leafLease.Release()
				return false, false, nil
			}
			var decoded bool
			context.value, decoded = leaf.AppendValue(context.value[:0], baseRank)
			if !decoded {
				leafLease.Release()
				return false, false, fmt.Errorf(
					"concurrent put decode base bucket=%d rank=%d: %w",
					route.Bucket, baseRank, storeio.ErrCommonPrimaryLeafCorrupt,
				)
			}
			oldLen = len(context.value)
			baseValue = context.value
			if largeUnindexed {
				stableSlot, slotOK = c.overlay().chooseLargeUnindexedSlot(
					route.Bucket, route.Hash,
				)
				if !slotOK {
					leafLease.Release()
					return false, false, errConcurrentPrimaryPressure
				}
			}
			break
		}
		if largeUnindexed {
			stableSlot, slotOK = c.overlay().chooseLargeUnindexedSlot(
				route.Bucket, route.Hash,
			)
		} else {
			stableSlot, slotOK = leaf.ChooseInsertSlotHashed(
				route.Hash,
				pendingInfo.insertSlots,
			)
		}
		if !slotOK {
			leafLease.Release()
			return false, false, nil
		}
		created = true
		countDelta = 1
	default:
		leafLease.Release()
		return false, false, fmt.Errorf(
			"concurrent put overlay disposition bucket=%d kind=%d: %w",
			route.Bucket, disposition, storeio.ErrCommonPrimaryLeafCorrupt,
		)
	}
	if baseFound && baseValue == nil {
		if _, overflow := leaf.OverflowRef(baseRank); overflow {
			leafLease.Release()
			return false, false, nil
		}
		if disposition != primaryUnifiedOverlayValue ||
			route.Ref.Length == storeio.CommonPrimaryLeafMaxExtentBytes ||
			c.overlay().nearFull() {
			var decoded bool
			context.value, decoded = leaf.AppendValue(context.value[:0], baseRank)
			if !decoded {
				leafLease.Release()
				return false, false, fmt.Errorf(
					"concurrent put decode fallback bucket=%d rank=%d: %w",
					route.Bucket, baseRank, storeio.ErrCommonPrimaryLeafCorrupt,
				)
			}
			baseValue = context.value
		}
	}
	rawDelta := len(canonical) - oldLen
	if created {
		rawDelta = storeio.CommonPrimaryUnifiedInsertedTrivialBytes(
			key, len(canonical),
		)
		if rawDelta == 0 {
			leafLease.Release()
			return false, false, storeio.ErrInvalidWrite
		}
	}
	rowLimit := storeio.CommonPrimaryLeafWideSlots
	if largeUnindexed {
		rowLimit = storeio.CompactPrimaryStripeMaxRows
	}
	fits := leaf.Len()+pendingRows+countDelta <= rowLimit &&
		leaf.EncodedPayloadBytes()+pendingRaw+rawDelta <=
			storeio.CommonPrimaryLeafMaxExtentBytes-storeio.PageHeaderSize-storeio.PageTrailerSize
	// A final value byte-identical to the immutable compact base cannot change
	// any stream, shape, dictionary, or extent. This includes delete+restore.
	// Content that differs from the base remains conservatively wide: even a
	// same-length integer can widen a leaf-wide FOR/delta stream.
	fixedExtent := baseFound && baseValue != nil && bytes.Equal(canonical, baseValue)
	var scalarPatch storeio.CommonPrimaryUnifiedScalarPatch
	scalarPatchAccepted := false
	if baseFound && countDelta == 0 && !fixedExtent {
		c.concurrentPrimaryScalarPatchAttempts.Add(1)
		var resolved bool
		scalarPatch, context.value, resolved, err =
			leaf.PatchStableCanonicalReplacementScalarPatchAtRank(
				baseRank, stableSlot, canonicalIndex, context.value[:0],
			)
		if err != nil {
			leafLease.Release()
			return false, false, err
		}
		scalarPatchAccepted = resolved &&
			scalarPatch != (storeio.CommonPrimaryUnifiedScalarPatch{})
	}
	leafLease.Release()
	// A maximum-extent stripe has no physical room for an adverse codec change.
	// Let the exclusive path prove the replacement immediately; if its exact
	// encoding grows, that path returns the structural split signal while the
	// overlay is still clean. Admitting the value here would defer the proof
	// until pressure/Flush, when unrelated dirty buckets make a targeted split
	// impossible and the fold could surface ErrCommonPrimaryLeafFull.
	if !fixedExtent &&
		route.Ref.Length == storeio.CommonPrimaryLeafMaxExtentBytes {
		return false, false, nil
	}
	if !fits {
		return false, false, nil
	}
	if concurrentPrimaryReplaceStagedHook != nil {
		concurrentPrimaryReplaceStagedHook(route.Bucket)
	}

	request := &context.publish
	request.key = key
	request.canonical = canonical
	request.route = route
	request.scalarPatch = scalarPatch
	request.rawDelta = rawDelta
	request.countDelta = countDelta
	request.kind = primaryUnifiedOverlayPut
	request.stableSlot = stableSlot
	request.fixedExtent = fixedExtent
	request.fillsEmpty = created && leafWasEmpty
	request.previousWide = previousWide
	request.previousWideKnown = true
	handled, publishErr := c.primaryOverlayPublish.submit(c, request)
	request.key = nil
	request.canonical = nil
	request.route = storeio.ResidentPrimaryRoute{}
	request.scalarPatch = storeio.CommonPrimaryUnifiedScalarPatch{}
	request.rawDelta = 0
	request.countDelta = 0
	request.kind = 0
	request.stableSlot = 0
	request.fixedExtent = false
	request.fillsEmpty = false
	request.previousWide = false
	request.previousWideKnown = false
	if handled && scalarPatchAccepted {
		c.concurrentPrimaryScalarPatches.Add(1)
	}
	return handled, handled && created, publishErr
}

// tryConcurrentPrimaryDelete publishes a tombstone for an existing inline row
// while retaining its stable slot for a later resurrection. Deleting the final
// row in a leaf deliberately falls back: empty-route marking and eager leaf
// reclaim remain structural operations fenced by the exclusive writer.
func (c *Table) tryConcurrentPrimaryDelete(
	key []byte,
) (handled, deleted bool, err error) {
	if c.options.OpaqueValues || !c.packedLogicalCutEnabled() ||
		c.onlineIndexBuild.Load() {
		return false, false, nil
	}
	pool := c.primaryConcurrentContexts
	if pool == nil {
		return false, false, nil
	}
	context := pool.acquire()
	if context == nil {
		return false, false, ErrClosed
	}
	defer pool.release(context)
	if len(key) != 0 && len(key) <= c.options.MaxKeyBytes &&
		len(key) <= storeio.CommonPrimaryLeafMaxKeyBytes {
		if err := c.ensureOrdinaryBufferedRecoveryJournal(); err != nil {
			return false, false, err
		}
	}

	c.writer.RLock()
	defer c.writer.RUnlock()
	if c.closed {
		return false, false, ErrClosed
	}
	if failure := c.PersistenceError(); failure != nil {
		return false, false, failure
	}
	if c.options.OpaqueValues || !c.buffered() || c.options.RecoveryJournal ||
		c.options.Table.Schema != nil ||
		len(c.options.indexes) != 0 || c.primaryEpoch != nil ||
		c.onlineIndexBuild.Load() || c.journalReplaying ||
		c.overlay() == nil {
		return false, false, nil
	}
	// See tryConcurrentPrimaryPut: immutable tombstones may overlap both direct
	// point-read epochs and long-lived Snapshot leases.
	if len(key) == 0 || len(key) > c.options.MaxKeyBytes ||
		len(key) > storeio.CommonPrimaryLeafMaxKeyBytes {
		return false, false, ErrKeyTooLarge
	}
	if len(key) > c.overlay().capacityBytes() {
		return false, false, nil
	}

	state := c.state.Load()
	if state == nil || state.root.PrimaryRoot == (storeio.PageRef{}) {
		return false, false, ErrClosed
	}
	router := c.primaryRouter.Load()
	if router == nil {
		return false, false, storeio.ErrSegmentedTabletRouterCorrupt
	}
	route, ok := router.Route(key)
	if !ok || route.Ref == (storeio.PageRef{}) {
		return false, false, storeio.ErrSegmentedTabletRouterCorrupt
	}

	// Acquire the immutable compact leaf and locate the base key BEFORE taking
	// the per-bucket stripe lock (safe because c.writer.RLock() is held).
	logicalView, logicalOK := c.writerLogicalView()
	state = logicalView.state
	if !logicalOK || state == nil {
		return false, false, ErrClosed
	}
	leafLease, err := router.AcquireLeaf(c.cache, route)
	if err != nil {
		return false, false, err
	}
	page := leafLease.Page()
	if storeio.PrimaryLeafClass(page) != storeio.CommonPrimaryLeafCompact {
		leafLease.Release()
		return false, false, nil
	}
	// The cache lease already authenticated the complete page; repeat only the
	// compact grammar and logical-identity checks needed by this mutation.
	leaf, ok := storeio.AdmittedCachedCompactPrimaryStripe(
		leafLease.Header(), leafLease.Payload(), c.storeID, route.Bucket,
	)
	if !ok {
		leafLease.Release()
		return false, false, storeio.ErrCommonPrimaryLeafCorrupt
	}
	largeUnindexed := leaf.Len() > storeio.CommonPrimaryLeafWideSlots
	baseRank, baseFound := leaf.FindKey(key)
	baseSlot, slotOK := uint8(0), largeUnindexed
	if !largeUnindexed {
		baseSlot, slotOK = leaf.PostingSlot(baseRank)
	}
	if baseFound && !slotOK {
		leafLease.Release()
		return false, false, storeio.ErrCommonPrimaryLeafCorrupt
	}

	stripe := &c.primaryConcurrentStripes[primaryConcurrentStripeIndex(route.Bucket)]
	if !stripe.mu.TryLock() {
		if concurrentPrimaryStripeContendedHook != nil {
			concurrentPrimaryStripeContendedHook(route.Bucket)
		}
		started := time.Now()
		stripe.mu.Lock()
		c.concurrentPrimaryStripeWaitNS.observe(uint64(time.Since(started)))
	}
	defer stripe.mu.Unlock()

	logicalView, logicalOK = c.writerLogicalView()
	if !logicalOK || logicalView.state == nil {
		leafLease.Release()
		return false, false, ErrClosed
	}
	current, disposition, overlaySlot, previousWide := c.overlay().lookupPending(
		route.Bucket, route.Hash, key,
	)
	pendingInfo := c.overlay().pendingBucketInfo(route.Bucket)
	stableSlot := baseSlot
	oldLen := 0
	switch disposition {
	case primaryUnifiedOverlayValue:
		stableSlot = overlaySlot
		oldLen = len(current)
	case primaryUnifiedOverlayDeleted:
		leafLease.Release()
		return true, false, nil
	case primaryUnifiedOverlayMissing:
		if !baseFound {
			leafLease.Release()
			return true, false, nil
		}
		if !largeUnindexed &&
			leaf.Len() == storeio.CommonPrimaryLeafWideSlots &&
			pendingInfo.active &&
			pendingInfo.insertSlots[baseSlot>>6]&(uint64(1)<<uint(baseSlot&63)) != 0 {
			leafLease.Release()
			return false, false, errConcurrentPrimaryPressure
		}
		if _, overflow := leaf.OverflowRef(baseRank); overflow {
			leafLease.Release()
			return false, false, nil
		}
		var decoded bool
		context.value, decoded = leaf.AppendValue(context.value[:0], baseRank)
		if !decoded {
			leafLease.Release()
			return false, false, storeio.ErrCommonPrimaryLeafCorrupt
		}
		oldLen = len(context.value)
		if largeUnindexed {
			stableSlot, slotOK = c.overlay().chooseLargeUnindexedSlot(
				route.Bucket, route.Hash,
			)
			if !slotOK {
				leafLease.Release()
				return false, false, errConcurrentPrimaryPressure
			}
		}
	default:
		leafLease.Release()
		return false, false, storeio.ErrCommonPrimaryLeafCorrupt
	}

	pendingRaw, pendingRows := pendingInfo.rawBytes, pendingInfo.rows
	currentRows := leaf.Len() + pendingRows
	// Keep the empty-leaf router transition and reclaim on the mature path.
	if currentRows <= 1 {
		leafLease.Release()
		return false, false, nil
	}
	rawDelta := -storeio.CommonPrimaryUnifiedInsertedTrivialBytes(key, oldLen)
	if rawDelta == 0 || currentRows-1 < 0 ||
		leaf.EncodedPayloadBytes()+pendingRaw+rawDelta < 0 {
		leafLease.Release()
		return false, false, nil
	}
	leafLease.Release()
	if concurrentPrimaryReplaceStagedHook != nil {
		concurrentPrimaryReplaceStagedHook(route.Bucket)
	}

	request := &context.publish
	request.key = key
	request.canonical = nil
	request.route = route
	request.scalarPatch = storeio.CommonPrimaryUnifiedScalarPatch{}
	request.rawDelta = rawDelta
	request.countDelta = -1
	request.kind = primaryUnifiedOverlayDelete
	request.stableSlot = stableSlot
	request.fixedExtent = false
	request.fillsEmpty = false
	request.previousWide = previousWide
	request.previousWideKnown = true
	handled, publishErr := c.primaryOverlayPublish.submit(c, request)
	request.key = nil
	request.canonical = nil
	request.route = storeio.ResidentPrimaryRoute{}
	request.scalarPatch = storeio.CommonPrimaryUnifiedScalarPatch{}
	request.rawDelta = 0
	request.countDelta = 0
	request.kind = 0
	request.stableSlot = 0
	request.fixedExtent = false
	request.fillsEmpty = false
	request.previousWide = false
	request.previousWideKnown = false
	return handled, handled, publishErr
}
