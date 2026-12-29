package durable

import (
	"bytes"
	"fmt"
	"time"

	"github.com/thesyncim/vibedb/internal/storeio"
)

func (c *Table) concurrentPrimaryOverlayAllowed() (bool, error) {
	if c.closed {
		return false, ErrClosed
	}
	if failure := c.PersistenceError(); failure != nil {
		return false, failure
	}
	if c.options.OpaqueValues || !c.buffered() || c.options.RecoveryJournal ||
		c.options.Table.Schema != nil ||
		len(c.options.indexes) != 0 || c.primaryEpoch != nil ||
		c.onlineIndexBuild.Load() || c.journalReplaying ||
		c.overlay() == nil {
		return false, nil
	}
	return true, nil
}

func (c *Table) acquireConcurrentCompactLeaf(
	key []byte,
) (
	route storeio.ResidentPrimaryRoute,
	lease storeio.PageLease,
	leaf storeio.CompactPrimaryStripeView,
	ok bool,
	err error,
) {
	state := c.state.Load()
	if state == nil || state.root.PrimaryRoot == (storeio.PageRef{}) {
		return route, lease, leaf, false, ErrClosed
	}
	router := c.primaryRouter.Load()
	if router == nil {
		return route, lease, leaf, false, storeio.ErrSegmentedTabletRouterCorrupt
	}
	route, ok = router.Route(key)
	if !ok || route.Ref == (storeio.PageRef{}) {
		return route, lease, leaf, false, storeio.ErrSegmentedTabletRouterCorrupt
	}
	logicalView, logicalOK := c.writerLogicalView()
	if !logicalOK || logicalView.state == nil {
		return route, lease, leaf, false, ErrClosed
	}
	lease, err = router.AcquireLeaf(c.cache, route)
	if err != nil {
		return route, lease, leaf, false, err
	}
	if storeio.PrimaryLeafClass(lease.Page()) != storeio.CommonPrimaryLeafCompact {
		lease.Release()
		return route, storeio.PageLease{}, leaf, false, nil
	}
	leaf, ok = storeio.AdmittedCachedCompactPrimaryStripe(
		lease.Header(), lease.Payload(), c.storeID, route.Bucket,
	)
	if !ok {
		lease.Release()
		return route, storeio.PageLease{}, leaf, false, storeio.ErrCommonPrimaryLeafCorrupt
	}
	return route, lease, leaf, true, nil
}

func (c *Table) lockConcurrentPrimaryStripe(bucket storeio.BucketID) *primaryConcurrentStripe {
	stripe := &c.primaryConcurrentStripes[primaryConcurrentStripeIndex(bucket)]
	if !stripe.mu.TryLock() {
		if concurrentPrimaryStripeContendedHook != nil {
			concurrentPrimaryStripeContendedHook(bucket)
		}
		started := time.Now()
		stripe.mu.Lock()
		c.concurrentPrimaryStripeWaitNS.observe(uint64(time.Since(started)))
	}
	return stripe
}

func (c *Table) submitConcurrentPrimaryOverlayRequest(
	request *primaryConcurrentPublishRequest,
	key, canonical []byte,
	route storeio.ResidentPrimaryRoute,
	scalarPatch storeio.CommonPrimaryUnifiedScalarPatch,
	rawDelta, countDelta int,
	kind uint8,
	stableSlot uint8,
	fixedExtent, fillsEmpty, previousWide bool,
) (bool, error) {
	request.key = key
	request.canonical = canonical
	request.route = route
	request.scalarPatch = scalarPatch
	request.rawDelta = rawDelta
	request.countDelta = countDelta
	request.kind = kind
	request.stableSlot = stableSlot
	request.fixedExtent = fixedExtent
	request.fillsEmpty = fillsEmpty
	request.previousWide = previousWide
	request.previousWideKnown = true
	handled, publishErr := c.primaryOverlayPublish.submit(c, request)
	*request = primaryConcurrentPublishRequest{signal: request.signal}
	return handled, publishErr
}

func (c *Table) resolveConcurrentBaseRow(
	context *primaryConcurrentContext,
	leaf storeio.CompactPrimaryStripeView,
	route storeio.ResidentPrimaryRoute,
	pendingInfo primaryUnifiedOverlayBucketInfo,
	baseRank int,
	baseSlot uint8,
	largeUnindexed bool,
	op string,
) (baseValue []byte, stableSlot uint8, ok bool, err error) {
	if !largeUnindexed &&
		leaf.Len() == storeio.CommonPrimaryLeafWideSlots &&
		pendingInfo.active &&
		pendingInfo.insertSlots[baseSlot>>6]&(uint64(1)<<uint(baseSlot&63)) != 0 {
		return nil, 0, false, errConcurrentPrimaryPressure
	}
	if _, overflow := leaf.OverflowRef(baseRank); overflow {
		return nil, 0, false, nil
	}
	var decoded bool
	context.value, decoded = leaf.AppendValue(context.value[:0], baseRank)
	if !decoded {
		if op == "" {
			return nil, 0, false, storeio.ErrCommonPrimaryLeafCorrupt
		}
		return nil, 0, false, fmt.Errorf(
			"%s bucket=%d rank=%d: %w",
			op, route.Bucket, baseRank, storeio.ErrCommonPrimaryLeafCorrupt,
		)
	}
	stableSlot = baseSlot
	if largeUnindexed {
		var slotOK bool
		stableSlot, slotOK = c.overlay().chooseLargeUnindexedSlot(route.Bucket, route.Hash)
		if !slotOK {
			return nil, 0, false, errConcurrentPrimaryPressure
		}
	}
	return context.value, stableSlot, true, nil
}

func (c *Table) lockConcurrentLeafForMutation(
	key []byte,
	includeInsertFull bool,
) (
	route storeio.ResidentPrimaryRoute,
	leafLease storeio.PageLease,
	leaf storeio.CompactPrimaryStripeView,
	baseRank int,
	baseFound bool,
	baseSlot uint8,
	largeUnindexed bool,
	ok bool,
	err error,
) {
	route, leafLease, leaf, ok, err = c.acquireConcurrentCompactLeaf(key)
	if !ok || err != nil {
		return route, leafLease, leaf, 0, false, 0, false, ok, err
	}
	baseRank, baseFound = leaf.FindKey(key)
	largeUnindexed = leaf.Len() > storeio.CommonPrimaryLeafWideSlots ||
		(includeInsertFull && !baseFound && leaf.Len() == storeio.CommonPrimaryLeafWideSlots)
	slotOK := largeUnindexed
	if !largeUnindexed {
		baseSlot, slotOK = leaf.PostingSlot(baseRank)
	}
	if baseFound && !slotOK {
		leafLease.Release()
		return route, storeio.PageLease{}, leaf, 0, false, 0, false, false, fmt.Errorf(
			"concurrent posting slot bucket=%d rank=%d: %w",
			route.Bucket, baseRank, storeio.ErrCommonPrimaryLeafCorrupt,
		)
	}
	return route, leafLease, leaf, baseRank, baseFound, baseSlot, largeUnindexed, true, nil
}

func (c *Table) concurrentPrimaryFastPool() *primaryConcurrentContextPool {
	if c.options.OpaqueValues || !c.packedLogicalCutEnabled() ||
		c.onlineIndexBuild.Load() {
		return nil
	}
	return c.primaryConcurrentContexts
}

// tryConcurrentPrimaryPut applies every Put whose fallible work is leaf-local:
// an inline replacement, a resurrection, or an insert that can claim one free
// stable envelope slot and still satisfy the leaf's exact trivial-content
// bound. Splits, overflow, and slot exhaustion remain structural fallbacks.
// handled=false means the caller must release this function's defers and enter
// that unchanged lane; this function never attempts an RWMutex upgrade.
func (c *Table) tryConcurrentPrimaryPut(
	key, src []byte,
) (handled, created bool, err error) {
	pool := c.concurrentPrimaryFastPool()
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
	allowed, err := c.concurrentPrimaryOverlayAllowed()
	if !allowed || err != nil {
		return false, false, err
	}
	if preflightErr != nil {
		return false, false, preflightErr
	}
	if !eligible {
		return false, false, nil
	}
	if len(key)+len(canonical) > c.overlay().capacityBytes() {
		return false, false, nil
	}
	route, leafLease, leaf, baseRank, baseFound, baseSlot, largeUnindexed, leafOK, err :=
		c.lockConcurrentLeafForMutation(key, true)
	if !leafOK || err != nil {
		return false, false, err
	}
	stripe := c.lockConcurrentPrimaryStripe(route.Bucket)
	defer stripe.mu.Unlock()

	// Reload logical generation after acquiring stripe.mu; state/router
	// remain pinned by c.writer.RLock().
	logicalView, logicalOK := c.writerLogicalView()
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
			var resolved bool
			baseValue, stableSlot, resolved, err = c.resolveConcurrentBaseRow(
				context, leaf, route, pendingInfo, baseRank, baseSlot, largeUnindexed, "concurrent put decode base",
			)
			if !resolved || err != nil {
				leafLease.Release()
				return false, false, err
			}
			oldLen = len(baseValue)
			break
		}
		var slotOK bool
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

	handled, publishErr := c.submitConcurrentPrimaryOverlayRequest(
		&context.publish, key, canonical, route, scalarPatch,
		rawDelta, countDelta, primaryUnifiedOverlayPut, stableSlot,
		fixedExtent, created && leafWasEmpty, previousWide,
	)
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
	pool := c.concurrentPrimaryFastPool()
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
	allowed, err := c.concurrentPrimaryOverlayAllowed()
	if !allowed || err != nil {
		return false, false, err
	}
	if len(key) == 0 || len(key) > c.options.MaxKeyBytes ||
		len(key) > storeio.CommonPrimaryLeafMaxKeyBytes {
		return false, false, ErrKeyTooLarge
	}
	if len(key) > c.overlay().capacityBytes() {
		return false, false, nil
	}
	route, leafLease, leaf, baseRank, baseFound, baseSlot, largeUnindexed, leafOK, err :=
		c.lockConcurrentLeafForMutation(key, false)
	if !leafOK || err != nil {
		return false, false, err
	}
	stripe := c.lockConcurrentPrimaryStripe(route.Bucket)
	defer stripe.mu.Unlock()

	logicalView, logicalOK := c.writerLogicalView()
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
		var baseValue []byte
		var resolved bool
		baseValue, stableSlot, resolved, err = c.resolveConcurrentBaseRow(
			context, leaf, route, pendingInfo, baseRank, baseSlot, largeUnindexed, "",
		)
		if !resolved || err != nil {
			leafLease.Release()
			return false, false, err
		}
		oldLen = len(baseValue)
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

	handled, publishErr := c.submitConcurrentPrimaryOverlayRequest(
		&context.publish, key, nil, route, storeio.CommonPrimaryUnifiedScalarPatch{},
		rawDelta, -1, primaryUnifiedOverlayDelete, stableSlot,
		false, false, previousWide,
	)
	return handled, handled, publishErr
}
