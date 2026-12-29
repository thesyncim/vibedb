package durable

import (
	"errors"
	"slices"

	"github.com/thesyncim/vibedb/internal/storeio"
)

// stagePrimaryBatchUnifiedOverlayLocked stages the narrow checkpoint-group
// row-overlay batch. It deliberately declines unless every mutation is an
// existing inline replacement in an unindexed, nonopaque table. The
// caller can then use the established COW batch path without changing its
// topology, overflow, exact-index, or journal behavior.
func (c *Table) stageUnifiedOverlayLeaf(
	state *fileStoreState,
	overlay *primaryUnifiedOverlay,
	leaf *primaryBatchLeaf,
	maxPayload int,
	mutations []primaryUnifiedOverlayBatchMutation,
) ([]primaryUnifiedOverlayBatchMutation, bool, error) {
	lease, acquireErr := c.primaryRouter.Load().AcquireLeaf(c.cache, leaf.resident)
	if acquireErr != nil {
		return mutations, true, acquireErr
	}
	defer lease.Release()
	stripe, stripeOK := lease.CompactPrimaryStripe(c.storeID, leaf.resident.Bucket)
	if !stripeOK || stripe.HasOverflowRows() {
		return mutations, false, nil
	}
	if _, pendingRows := overlay.pendingBucketDeltas(leaf.resident.Bucket); pendingRows != 0 {
		return mutations, false, nil
	}
	boundShape, boundHole, boundFixedBytes, boundColumn, compatible :=
		overlay.scalarColumnForBatch(leaf.resident.Bucket, leaf.resident.Ref)
	if !compatible || !boundColumn && overlay.pendingBucket(leaf.resident.Bucket) {
		return mutations, false, nil
	}
	var privateSlots [4]uint64
	leafReplacements := c.batchPrimaryReplacements[:0]
	batchColumnSet := false
	batchShape, batchHole := 0, 0
	for mutationAt := leaf.mutationAt; mutationAt < leaf.mutationEnd; mutationAt++ {
		mutation := &c.batchPrimaryMutations[mutationAt]
		if mutation.resident.Bucket != leaf.resident.Bucket {
			return mutations, true, storeio.ErrSegmentedTabletRouterCorrupt
		}
		hash := mutation.resident.Hash
		rank, baseFound := stripe.FindKey(mutation.key)
		if !baseFound {
			return mutations, false, nil
		}
		if _, overflow := stripe.OverflowRef(rank); overflow {
			return mutations, false, nil
		}
		largeUnindexed := stripe.Len() > storeio.CommonPrimaryLeafWideSlots
		stableSlot := uint8(0)
		if !largeUnindexed {
			var slotOK bool
			stableSlot, slotOK = stripe.PostingSlot(rank)
			if !slotOK {
				return mutations, false, nil
			}
		}
		current, disposition, overlaySlot, _ := overlay.lookupPending(leaf.resident.Bucket, hash, mutation.key)
		oldLen := 0
		switch disposition {
		case primaryUnifiedOverlayValue:
			oldLen, stableSlot = len(current), overlaySlot
		case primaryUnifiedOverlayDeleted:
			return mutations, false, nil
		case primaryUnifiedOverlayMissing:
			var decoded bool
			c.overflowValueScratch, decoded = stripe.AppendValue(c.overflowValueScratch[:0], rank)
			if !decoded {
				return mutations, true, storeio.ErrCommonPrimaryLeafCorrupt
			}
			oldLen = len(c.overflowValueScratch)
			if largeUnindexed {
				var slotOK bool
				stableSlot, slotOK = overlay.chooseLargeUnindexedSlotWithAdditional(leaf.resident.Bucket, hash, privateSlots)
				if !slotOK {
					return mutations, false, nil
				}
			} else if stripe.Len() == storeio.CommonPrimaryLeafWideSlots &&
				overlay.pendingInsertSlotOccupied(leaf.resident.Bucket, stableSlot) {
				return mutations, false, nil
			}
		default:
			return mutations, true, storeio.ErrCommonPrimaryLeafCorrupt
		}
		if oldLen <= 0 {
			return mutations, false, nil
		}
		if largeUnindexed {
			privateSlots[stableSlot>>6] |= uint64(1) << uint(stableSlot&63)
		}
		canonical, canonicalOK, canonicalErr := c.primaryUnifiedBuilder.CanonicalSpanIndex(mutation.stored.Inline)
		if canonicalErr != nil {
			return mutations, true, canonicalErr
		}
		if !canonicalOK {
			return mutations, false, nil
		}
		scalarPatch, scratch, resolved, patchErr := stripe.PatchStableCanonicalReplacementScalarPatch(
			mutation.key, stableSlot, canonical, c.overflowValueScratch[:0],
		)
		c.overflowValueScratch = scratch
		if patchErr != nil {
			return mutations, true, patchErr
		}
		if !resolved || scalarPatch == (storeio.CommonPrimaryUnifiedScalarPatch{}) {
			return mutations, false, nil
		}
		scalarShape, scalarHole, columnOK, columnErr := stripe.ScalarReplacementColumn(
			mutation.key, stableSlot, scalarPatch,
		)
		if columnErr != nil {
			return mutations, true, columnErr
		}
		if !columnOK {
			return mutations, false, nil
		}
		if scalarShape >= 0 {
			if boundColumn && (boundShape != scalarShape || boundHole != scalarHole) ||
				batchColumnSet && (batchShape != scalarShape || batchHole != scalarHole) {
				return mutations, false, nil
			}
			batchColumnSet, batchShape, batchHole = true, scalarShape, scalarHole
		}
		leafReplacements = append(leafReplacements, storeio.CommonPrimaryUnifiedReplacement{
			Key: mutation.key, Value: mutation.stored.Inline,
			ScalarPatch: scalarPatch, Slot: stableSlot,
		})
		mutation.found, mutation.oldSlot = true, stableSlot
		mutations = append(mutations, primaryUnifiedOverlayBatchMutation{
			bucket: leaf.resident.Bucket, hash: hash, key: mutation.key,
			value: mutation.stored.Inline, rawDelta: len(mutation.stored.Inline) - oldLen,
			kind: primaryUnifiedOverlayPut, stableSlot: stableSlot,
			fixedLeafBytes: boundFixedBytes, scalarPatch: scalarPatch,
			scalarBase: leaf.resident.Ref, scalarShape: scalarShape, scalarHole: scalarHole,
		})
	}
	leafExtent := boundFixedBytes
	if !boundColumn {
		reservedPayload, geometryOK, geometryErr := stripe.ConservativeScalarReplacementBatchPayload(leafReplacements)
		if geometryErr != nil {
			return mutations, true, geometryErr
		}
		if !geometryOK || reservedPayload < 0 || reservedPayload > maxPayload {
			return mutations, false, nil
		}
		var extentOK bool
		leafExtent, extentOK = primaryUnifiedOverlayFoldExtent(reservedPayload, state.root.PageSize, overlay.maxLeafBytes)
		if !extentOK {
			return mutations, false, nil
		}
	}
	if leafExtent == 0 {
		return mutations, false, nil
	}
	for i := len(mutations) - len(leafReplacements); i < len(mutations); i++ {
		mutations[i].fixedLeafBytes = leafExtent
		mutations[i].reservationWide = false
	}
	return mutations, true, nil
}

func (c *Table) stagePrimaryBatchUnifiedOverlayLocked(
	batch *WriteBatch,
) (staged stagedPrimaryBatch, handled bool, err error) {
	if !c.canStagePrimaryBatchOverlay(batch) ||
		c.checkpointGroup.Load() == nil || c.options.OpaqueValues {
		return stagedPrimaryBatch{}, false, nil
	}
	state := c.state.Load()
	if state == nil || state.root.PrimaryRoot == (storeio.PageRef{}) || state.root.IndexCount != 0 {
		return stagedPrimaryBatch{}, false, nil
	}
	if state.root.Generation == 0 || state.root.Generation >= uint64(1)<<48 {
		return stagedPrimaryBatch{}, true, storeio.ErrGenerationOrder
	}
	if err := c.planPrimaryBatch(state, batch); err != nil {
		return stagedPrimaryBatch{}, true, err
	}
	if len(c.batchPrimaryLeaves) == 0 {
		return stagedPrimaryBatch{}, false, nil
	}
	for i := range c.batchPrimaryMutations {
		m := &c.batchPrimaryMutations[i]
		if m.remove || m.stored.IsOverflow() || len(m.stored.Inline) == 0 {
			return stagedPrimaryBatch{}, false, nil
		}
	}
	generation := state.root.Generation + 1
	n := len(c.batchPrimaryMutations)
	c.batchOverlayMutations = slices.Grow(c.batchOverlayMutations[:0], n)
	mutations := c.batchOverlayMutations[:0]
	defer clear(c.batchOverlayMutations[:n])
	var maxReplacements int
	for i := range c.batchPrimaryLeaves {
		maxReplacements = max(maxReplacements, c.batchPrimaryLeaves[i].mutationEnd-c.batchPrimaryLeaves[i].mutationAt)
	}
	c.batchPrimaryReplacements = slices.Grow(c.batchPrimaryReplacements[:0], maxReplacements)
	defer clear(c.batchPrimaryReplacements[:maxReplacements])
	overlay := c.overlay()
	if overlay.waitingBytesExceeded() {
		return stagedPrimaryBatch{}, false, nil
	}
	maxPayload := min(
		storeio.CommonPrimaryLeafMaxExtentBytes-storeio.PageHeaderSize-storeio.PageTrailerSize,
		int(overlay.maxLeafBytes)-storeio.PageHeaderSize-storeio.PageTrailerSize,
	)
	if maxPayload <= 0 {
		return stagedPrimaryBatch{}, false, nil
	}
	for i := range c.batchPrimaryLeaves {
		var ok bool
		mutations, ok, err = c.stageUnifiedOverlayLeaf(state, overlay, &c.batchPrimaryLeaves[i], maxPayload, mutations)
		if err != nil || !ok {
			return stagedPrimaryBatch{}, err != nil, err
		}
	}
	if len(mutations) == 0 {
		return stagedPrimaryBatch{}, false, nil
	}
	if err := c.reservePrimaryUnifiedOverlayRetentionLocked(c.batchPrimaryLeaves); err != nil {
		return stagedPrimaryBatch{}, true, err
	}
	if err := c.ensurePrimaryBatchConditionalJournalRoom(c.batchJournalEntries); err != nil {
		return stagedPrimaryBatch{}, true, err
	}
	if c.state.Load() != state {
		return stagedPrimaryBatch{}, false, nil
	}
	c.clearPrimaryVolatileRetiredLocked()
	if c.cache == nil || c.cache.DirtyCapacityAvailable() < c.primaryTailCurrentChargeBytes.Load() ||
		!c.primaryOverlayFoldFitsLocked(len(c.batchPrimaryLeaves)) {
		return stagedPrimaryBatch{}, true, ErrCheckpointGroupPressure
	}
	prepared, prepareErr := overlay.prepareBatch(generation, mutations)
	if prepareErr != nil {
		if errors.Is(prepareErr, storeio.ErrPageCachePinned) {
			return stagedPrimaryBatch{}, true, ErrCheckpointGroupPressure
		}
		return stagedPrimaryBatch{}, true, prepareErr
	}
	return stagedPrimaryBatch{
		state: state, generation: generation,
		preparedOverlay: prepared, overlayCount: state.root.DocumentCount, live: true,
	}, true, nil
}

// reservePrimaryUnifiedOverlayRetentionLocked computes the complete pending
// parent set a later fold will have to materialize. A row-overlay batch does not
// publish parent descriptors while it is staged, so counting only its current
// leaves would miss older overlay-only buckets and could publish a cut that an
// active reader cannot retain. The union is also checked against the bounded
// pending-parent table even when no reader is active; the materializer appends
// overlay buckets into that table before it can run its own retirement check.
func (c *Table) reservePrimaryUnifiedOverlayRetentionLocked(
	leaves []primaryBatchLeaf,
) error {
	if c == nil || c.overlay() == nil {
		return nil
	}
	overlay := c.overlay()
	count := int(overlay.bucketCount.Load())
	for index := range c.primaryPendingParents {
		if !overlay.pendingBucket(c.primaryPendingParents[index].leafRoute.Bucket) {
			count++
		}
	}
	for index := range leaves {
		bucket := leaves[index].resident.Bucket
		if !overlay.pendingBucket(bucket) && c.primaryPendingParentIndex(bucket) < 0 {
			count++
		}
	}
	if !c.reservePrimaryParents(count) {
		return ErrCheckpointGroupPressure
	}
	if err := c.reservePrimaryVolatileRetiredCapacityLocked(
		len(c.primaryVolatileRetired) + count,
	); err != nil {
		return ErrCheckpointGroupPressure
	}
	return nil
}

// canAbsorbTouchedOverlayIntoBatchCOW reports whether the current batch can fold
// only its touched pending overlay bucket(s) into volatile COW leaves without
// forcing a synchronous barrier across unrelated dirty overlay buckets.
func (c *Table) canAbsorbTouchedOverlayIntoBatchCOW() bool {
	if c == nil || c.overlay() == nil ||
		!c.overlay().hasPending() ||
		c.overlay().ramSplitActive.Load() ||
		c.overlay().nearFull() ||
		len(c.primaryPendingOverflowRetire) != 0 ||
		c.primaryTailSplit != nil {
		return false
	}
	if c.primaryExactActive() {
		return c.canSplitIndexedOverlay()
	}
	state := c.state.Load()
	return state != nil && state.root.IndexCount == 0
}

func (c *Table) canAbsorbAllOverlayIntoBatchCOW() bool {
	if c == nil || c.overlay() == nil ||
		!c.overlay().hasPending() ||
		c.overlay().ramSplitActive.Load() ||
		len(c.primaryPendingOverflowRetire) != 0 ||
		c.primaryTailSplit != nil {
		return false
	}
	state := c.state.Load()
	return state != nil && state.root.IndexCount == 0
}

// appendPendingOverlayLeavesLocked appends any pending overlay bucket not
// already touched by the current batch as an overlay-only leaf so one volatile
// COW pass absorbs the entire overlay window in RAM with zero disk fsync.
func (c *Table) appendPendingOverlayLeavesLocked(state *fileStoreState) error {
	waiting, err := c.overlay().appendWaitingLeaves(c.waitingLeaves[:0])
	c.waitingLeaves = waiting
	if err != nil {
		return err
	}
	for _, leaf := range waiting {
		bucket := leaf.bucket
		present := false
		for j := range c.batchPrimaryLeaves {
			if c.batchPrimaryLeaves[j].resident.Bucket == bucket {
				present = true
				break
			}
		}
		if present {
			continue
		}
		if !c.reservePrimaryParents(len(c.batchPrimaryLeaves) + 1) {
			return ErrCheckpointGroupPressure
		}
		resident, routeErr := c.currentPrimaryResidentRoute(state, leaf.key)
		if routeErr != nil {
			return routeErr
		}
		c.batchPrimaryLeaves = append(c.batchPrimaryLeaves, primaryBatchLeaf{
			resident:         resident,
			firstKey:         leaf.key,
			pendingIndex:     c.primaryPendingParentIndex(bucket),
			tailLineageIndex: -1,
		})
	}
	return nil
}
