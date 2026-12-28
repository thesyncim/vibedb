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
func (c *Table) stagePrimaryBatchUnifiedOverlayLocked(
	batch *WriteBatch,
) (staged stagedPrimaryBatch, handled bool, err error) {
	if c == nil || batch == nil || len(batch.entries) == 0 ||
		c.checkpointGroup.Load() == nil || c.overlay() == nil ||
		c.options.OpaqueValues {
		return stagedPrimaryBatch{}, false, nil
	}
	if len(c.primaryPendingOverflowRetire) != 0 ||
		len(c.primaryMutationAdmitted) != 0 ||
		len(c.batchPrimaryAdmitted) != 0 {
		return stagedPrimaryBatch{}, false, nil
	}
	state := c.state.Load()
	if state == nil || state.root.PrimaryRoot == (storeio.PageRef{}) ||
		state.root.IndexCount != 0 {
		return stagedPrimaryBatch{}, false, nil
	}
	if state.root.Generation == 0 ||
		state.root.Generation >= uint64(1)<<48 {
		return stagedPrimaryBatch{}, true, storeio.ErrGenerationOrder
	}
	if err := c.planPrimaryBatch(state, batch); err != nil {
		return stagedPrimaryBatch{}, true, err
	}
	if len(c.batchPrimaryLeaves) == 0 {
		return stagedPrimaryBatch{}, false, nil
	}
	for index := range c.batchPrimaryMutations {
		mutation := &c.batchPrimaryMutations[index]
		if mutation.remove || mutation.stored.IsOverflow() ||
			len(mutation.stored.Inline) == 0 {
			return stagedPrimaryBatch{}, false, nil
		}
	}

	generation := state.root.Generation + 1
	// Both plans borrow batch data only until prepareBatch copies it into
	// the overlay. Use the same writer-owned scratch as the other batch lanes.
	n := len(c.batchPrimaryMutations)
	c.batchOverlayMutations = slices.Grow(c.batchOverlayMutations[:0], n)
	mutations := c.batchOverlayMutations[:0]
	defer clear(c.batchOverlayMutations[:n])
	var maxReplacements int
	for i := range c.batchPrimaryLeaves {
		leaf := &c.batchPrimaryLeaves[i]
		maxReplacements = max(maxReplacements, leaf.mutationEnd-leaf.mutationAt)
	}
	c.batchPrimaryReplacements = slices.Grow(c.batchPrimaryReplacements[:0], maxReplacements)
	defer clear(c.batchPrimaryReplacements[:maxReplacements])
	overlay := c.overlay()
	if overlay.waitingBytesExceeded() {
		return stagedPrimaryBatch{}, false, nil
	}
	maxPayload := storeio.CommonPrimaryLeafMaxExtentBytes -
		storeio.PageHeaderSize - storeio.PageTrailerSize
	if configured := int(overlay.maxLeafBytes) -
		storeio.PageHeaderSize - storeio.PageTrailerSize; configured < maxPayload {
		maxPayload = configured
	}
	if maxPayload <= 0 {
		return stagedPrimaryBatch{}, false, nil
	}
	for leafIndex := range c.batchPrimaryLeaves {
		leaf := &c.batchPrimaryLeaves[leafIndex]
		lease, acquireErr := c.primaryRouter.Load().AcquireLeaf(
			c.cache, leaf.resident,
		)
		if acquireErr != nil {
			return stagedPrimaryBatch{}, true, acquireErr
		}
		stripe, stripeOK := lease.CompactPrimaryStripe(c.storeID, leaf.resident.Bucket)
		if !stripeOK {
			lease.Release()
			return stagedPrimaryBatch{}, false, nil
		}
		if stripe.HasOverflowRows() {
			lease.Release()
			return stagedPrimaryBatch{}, false, nil
		}
		_, pendingRows := overlay.pendingBucketDeltas(
			leaf.resident.Bucket,
		)
		// A nonzero pending row delta means an earlier overlay changed the
		// bucket cardinality. This batch's proof is replacement-only; the
		// existing fold/COW path remains responsible for mixed row geometry.
		if pendingRows != 0 {
			lease.Release()
			return stagedPrimaryBatch{}, false, nil
		}
		boundShape, boundHole, boundFixedBytes, boundColumn, compatible :=
			overlay.scalarColumnForBatch(
				leaf.resident.Bucket, leaf.resident.Ref,
			)
		if !compatible || !boundColumn && overlay.pendingBucket(
			leaf.resident.Bucket,
		) {
			lease.Release()
			return stagedPrimaryBatch{}, false, nil
		}
		var privateSlots [4]uint64
		leafReplacements := c.batchPrimaryReplacements[:0]
		batchColumnSet := false
		batchShape, batchHole := 0, 0
		for mutationAt := leaf.mutationAt; mutationAt < leaf.mutationEnd; mutationAt++ {
			mutation := &c.batchPrimaryMutations[mutationAt]
			if mutation.resident.Bucket != leaf.resident.Bucket {
				lease.Release()
				return stagedPrimaryBatch{}, true,
					storeio.ErrSegmentedTabletRouterCorrupt
			}
			hash := mutation.resident.Hash
			rank, baseFound := stripe.FindKey(mutation.key)
			if !baseFound {
				lease.Release()
				return stagedPrimaryBatch{}, false, nil
			}
			if _, overflow := stripe.OverflowRef(rank); overflow {
				lease.Release()
				return stagedPrimaryBatch{}, false, nil
			}
			largeUnindexed := stripe.Len() > storeio.CommonPrimaryLeafWideSlots
			stableSlot := uint8(0)
			if !largeUnindexed {
				var slotOK bool
				stableSlot, slotOK = stripe.PostingSlot(rank)
				if !slotOK {
					lease.Release()
					return stagedPrimaryBatch{}, false, nil
				}
			}
			current, disposition, overlaySlot, _ := overlay.lookupPending(
				leaf.resident.Bucket, hash, mutation.key,
			)
			oldLen := 0
			switch disposition {
			case primaryUnifiedOverlayValue:
				oldLen = len(current)
				stableSlot = overlaySlot
			case primaryUnifiedOverlayDeleted:
				lease.Release()
				return stagedPrimaryBatch{}, false, nil
			case primaryUnifiedOverlayMissing:
				var decoded bool
				c.overflowValueScratch, decoded = stripe.AppendValue(
					c.overflowValueScratch[:0], rank,
				)
				if !decoded {
					lease.Release()
					return stagedPrimaryBatch{}, true,
						storeio.ErrCommonPrimaryLeafCorrupt
				}
				oldLen = len(c.overflowValueScratch)
				if largeUnindexed {
					var slotOK bool
					stableSlot, slotOK =
						overlay.chooseLargeUnindexedSlotWithAdditional(
							leaf.resident.Bucket, hash,
							privateSlots,
						)
					if !slotOK {
						lease.Release()
						return stagedPrimaryBatch{}, false, nil
					}
				} else if stripe.Len() == storeio.CommonPrimaryLeafWideSlots &&
					overlay.pendingInsertSlotOccupied(leaf.resident.Bucket, stableSlot) {
					lease.Release()
					return stagedPrimaryBatch{}, false, nil
				}
			default:
				lease.Release()
				return stagedPrimaryBatch{}, true,
					storeio.ErrCommonPrimaryLeafCorrupt
			}
			if oldLen <= 0 {
				lease.Release()
				return stagedPrimaryBatch{}, false, nil
			}
			if largeUnindexed {
				privateSlots[stableSlot>>6] |=
					uint64(1) << uint(stableSlot&63)
			}
			rawDelta := len(mutation.stored.Inline) - oldLen
			canonical, canonicalOK, canonicalErr :=
				c.primaryUnifiedBuilder.CanonicalSpanIndex(mutation.stored.Inline)
			if canonicalErr != nil {
				lease.Release()
				return stagedPrimaryBatch{}, true, canonicalErr
			}
			if !canonicalOK {
				lease.Release()
				return stagedPrimaryBatch{}, false, nil
			}
			scalarPatch, scratch, resolved, patchErr :=
				stripe.PatchStableCanonicalReplacementScalarPatch(
					mutation.key, stableSlot, canonical,
					c.overflowValueScratch[:0],
				)
			c.overflowValueScratch = scratch
			if patchErr != nil {
				lease.Release()
				return stagedPrimaryBatch{}, true, patchErr
			}
			if !resolved || scalarPatch ==
				(storeio.CommonPrimaryUnifiedScalarPatch{}) {
				lease.Release()
				return stagedPrimaryBatch{}, false, nil
			}
			scalarShape, scalarHole, columnOK, columnErr :=
				stripe.ScalarReplacementColumn(
					mutation.key, stableSlot, scalarPatch,
				)
			if columnErr != nil {
				lease.Release()
				return stagedPrimaryBatch{}, true, columnErr
			}
			if !columnOK {
				lease.Release()
				return stagedPrimaryBatch{}, false, nil
			}
			if scalarShape >= 0 {
				if boundColumn && (boundShape != scalarShape ||
					boundHole != scalarHole) {
					lease.Release()
					return stagedPrimaryBatch{}, false, nil
				}
				if batchColumnSet && (batchShape != scalarShape ||
					batchHole != scalarHole) {
					lease.Release()
					return stagedPrimaryBatch{}, false, nil
				}
				batchColumnSet = true
				batchShape, batchHole = scalarShape, scalarHole
			}
			leafReplacements = append(leafReplacements,
				storeio.CommonPrimaryUnifiedReplacement{
					Key: mutation.key, Value: mutation.stored.Inline,
					ScalarPatch: scalarPatch, Slot: stableSlot,
				})
			mutation.found = true
			mutation.oldSlot = stableSlot
			mutations = append(mutations, primaryUnifiedOverlayBatchMutation{
				bucket:          leaf.resident.Bucket,
				hash:            hash,
				key:             mutation.key,
				value:           mutation.stored.Inline,
				rawDelta:        rawDelta,
				countDelta:      0,
				kind:            primaryUnifiedOverlayPut,
				stableSlot:      stableSlot,
				fixedLeafBytes:  boundFixedBytes,
				reservationWide: false,
				scalarPatch:     scalarPatch,
				scalarBase:      leaf.resident.Ref,
				scalarShape:     scalarShape,
				scalarHole:      scalarHole,
			})
		}
		leafExtent := boundFixedBytes
		if !boundColumn {
			// The first batch on an immutable leaf proves the complete target
			// stream and reserves its worst-case fold envelope. Later batches are
			// admitted only after ScalarReplacementColumn has bound every changed
			// patch to that same PageRef/shape/hole, so repeating the dictionary
			// census here would turn the row-sized lane back into a fold-sized
			// walk. Exact replacements are already checked by the scalar patch
			// verifier; the retained certificate is the cumulative geometry proof.
			reservedPayload, geometryOK, geometryErr :=
				stripe.ConservativeScalarReplacementBatchPayload(leafReplacements)
			if geometryErr != nil {
				lease.Release()
				return stagedPrimaryBatch{}, true, geometryErr
			}
			if !geometryOK || reservedPayload < 0 || reservedPayload > maxPayload {
				lease.Release()
				return stagedPrimaryBatch{}, false, nil
			}
			var extentOK bool
			leafExtent, extentOK = primaryUnifiedOverlayFoldExtent(
				reservedPayload, state.root.PageSize, overlay.maxLeafBytes,
			)
			if !extentOK {
				lease.Release()
				return stagedPrimaryBatch{}, false, nil
			}
		}
		if leafExtent == 0 {
			lease.Release()
			return stagedPrimaryBatch{}, false, nil
		}
		for mutationIndex := len(mutations) - len(leafReplacements); mutationIndex < len(mutations); mutationIndex++ {
			mutations[mutationIndex].fixedLeafBytes = leafExtent
			mutations[mutationIndex].reservationWide = false
		}
		lease.Release()
	}
	if len(mutations) == 0 {
		return stagedPrimaryBatch{}, false, nil
	}
	// A future fold must be able to retain every superseded volatile frame
	// while an old reader is pinned. Reserve that retention before any overlay
	// record is written, matching materializePrimaryParentsOnceLocked's veto.
	if err := c.reservePrimaryUnifiedOverlayRetentionLocked(
		c.batchPrimaryLeaves,
	); err != nil {
		return stagedPrimaryBatch{}, true, err
	}
	// Conditional journal room is part of staging. If it checkpoints an older
	// visible cut, the route/value proof above is stale and the caller retries
	// through the established planner against the new state.
	if err := c.ensurePrimaryBatchConditionalJournalRoom(
		c.batchJournalEntries,
	); err != nil {
		return stagedPrimaryBatch{}, true, err
	}
	if c.state.Load() != state {
		return stagedPrimaryBatch{}, false, nil
	}
	c.clearPrimaryVolatileRetiredLocked()
	if c.cache == nil || c.cache.DirtyCapacityAvailable() <
		c.primaryTailCurrentChargeBytes.Load() ||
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
		state:           state,
		generation:      generation,
		preparedOverlay: prepared,
		overlayCount:    state.root.DocumentCount,
		live:            true,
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
