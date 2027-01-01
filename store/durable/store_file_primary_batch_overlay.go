package durable

import (
	"bytes"
	"errors"

	"github.com/thesyncim/vibedb/pkg/storeio"
)

func (c *Table) primaryBatchShouldSkipInsertOverlay(
	state *fileStoreState, batch *WriteBatch,
) (bool, error) {
	if c == nil || batch == nil || state == nil || len(batch.entries) == 0 {
		return false, nil
	}
	router := c.primaryRouter.Load()
	overlay := c.overlay()
	if router == nil || overlay == nil {
		return false, nil
	}
	// Sample evenly across the batch (or inspect every entry for batches up to
	// 64 entries) and skip the overlay only when a strict majority of sampled
	// entries are new-key inserts. Checking only entry 0 mistakenly bypassed
	// the overlay for update-heavy batches that happened to begin with one new
	// key.
	n := len(batch.entries)
	sampleCount := n
	if sampleCount > 64 {
		sampleCount = 32
	}
	majority := sampleCount / 2
	nonInsertCutoff := (sampleCount + 1) / 2
	newInserts := 0
	nonInserts := 0
	for si := 0; si < sampleCount; si++ {
		ei := si
		if sampleCount < n {
			ei = (si * n) / sampleCount
		}
		entry := batch.entries[ei]
		if entry.remove {
			nonInserts++
			if nonInserts >= nonInsertCutoff {
				return false, nil
			}
			continue
		}
		key := batch.key(entry)
		resident, err := c.currentPrimaryResidentRoute(state, key)
		if err != nil {
			return false, err
		}
		lease, err := router.AcquireLeaf(c.cache, resident)
		if err != nil {
			return false, err
		}
		stripe, ok := lease.CompactPrimaryStripe(c.storeID, resident.Bucket)
		if !ok {
			lease.Release()
			return false, nil
		}
		_, baseFound := stripe.FindKey(key)
		lease.Release()
		_, disposition, _, _ := overlay.lookupPending(
			resident.Bucket, resident.Hash, key,
		)
		isNewInsert := disposition == primaryUnifiedOverlayMissing && !baseFound
		if isNewInsert {
			newInserts++
			if newInserts > majority {
				return true, nil
			}
		} else {
			nonInserts++
			if nonInserts >= nonInsertCutoff {
				return false, nil
			}
		}
	}
	return newInserts > majority, nil
}

// Indexed batches can keep a single bucket in the overlay across a split
// when the structural commit owns both the root and the journal cut.
func (c *Table) canSplitIndexedOverlay() bool {
	return !c.journalReplaying && c.splitsLeavesInMemory()
}

// splitsLeavesInMemory reports whether full leaves of the table split in memory
// and reach the file with the next checkpoint. They do so also while Open
// applies the journal.
func (c *Table) splitsLeavesInMemory() bool {
	return c.primaryExactActive() && c.syncJournalLane() &&
		c.checkpointGroup.Load() == nil &&
		!c.journalBypass && c.journalEnabled() && !c.isColumnar()
}

func (c *Table) captureBatchOldRaw(mutation *primaryBatchMutation, oldRaw []byte) {
	off := len(c.batchOldRawArena)
	c.batchOldRawArena = append(c.batchOldRawArena, oldRaw...)
	mutation.oldRawOff = off
	mutation.oldRawLen = len(oldRaw)
	mutation.capturedOldRaw = true
}

func (c *Table) stageOrdinaryOverlayLeaf(
	state *fileStoreState,
	overlay *primaryUnifiedOverlay,
	runs *waitingRuns,
	router *storeio.ResidentPrimaryRouter,
	leaf *primaryBatchLeaf,
	conditional, grouped, run, settles bool,
	maxPayload int,
) (overlayDocDelta, skippedDeletes int, handled, pressure bool, err error) {
	lease, acquireErr := router.AcquireLeaf(c.cache, leaf.resident)
	if acquireErr != nil {
		return 0, 0, true, false, acquireErr
	}
	defer lease.Release()
	if storeio.PrimaryLeafClassPayload(lease.Payload()) != storeio.CommonPrimaryLeafCompact {
		return 0, 0, false, false, nil
	}
	stripe, stripeOK := lease.CompactPrimaryStripe(c.storeID, leaf.resident.Bucket)
	if !stripeOK {
		return 0, 0, true, false, storeio.ErrCommonPrimaryLeafCorrupt
	}
	pendingRaw, pendingRows := overlay.pendingBucketDeltas(leaf.resident.Bucket)
	if (stripe.Len() > storeio.CommonPrimaryLeafWideSlots ||
		stripe.Len()+pendingRows > storeio.CommonPrimaryLeafWideSlots) &&
		primarySlotGeometryMaintained(state.root) {
		return 0, 0, false, false, nil
	}
	occupied := overlay.pendingInsertSlots(leaf.resident.Bucket)
	wide := stripe.Len() > storeio.CommonPrimaryLeafWideSlots
	var chosen [4]uint64
	shared := run && (overlay.bucketMultiSlot(leaf.resident.Bucket) ||
		stripe.Len()+pendingRows+leaf.mutationEnd-leaf.mutationAt > storeio.CommonPrimaryLeafWideSlots)
	full, longest, widest := false, 0, 0
	waitingSlot := func(hash uint64) (uint8, bool) {
		if shared {
			return uint8(hash), true
		}
		slot, ok := overlay.chooseLargeUnindexedSlotWithAdditional(leaf.resident.Bucket, hash, chosen)
		if ok {
			chosen[slot>>6] |= uint64(1) << uint(slot&63)
		}
		return slot, ok
	}
	storedSlot := func(rank int, hash uint64) (uint8, bool) {
		if wide || shared {
			return waitingSlot(hash)
		}
		slot, ok := stripe.PostingSlot(rank)
		return slot, ok && occupied[slot>>6]&(uint64(1)<<uint(slot&63)) == 0
	}
	leafWasEmpty := stripe.Len()+pendingRows == 0
	denseSlots := !conditional && c.splitsLeavesInMemory()
	filledEmpty := false
	leafInserts, leafRowDelta, rawDelta := 0, 0, 0
	for mutationAt := leaf.mutationAt; mutationAt < leaf.mutationEnd; mutationAt++ {
		mutation := &c.batchPrimaryMutations[mutationAt]
		if mutation.resident.Bucket != leaf.resident.Bucket {
			return 0, 0, true, false, storeio.ErrSegmentedTabletRouterCorrupt
		}
		longest = max(longest, len(mutation.key))
		widest = max(widest, len(mutation.key)+len(mutation.stored.Inline))
		rank, baseFound := stripe.FindKey(mutation.key)
		current, disposition, overlaySlot, _ := overlay.lookupPending(
			leaf.resident.Bucket, mutation.resident.Hash, mutation.key,
		)
		if mutation.remove && (disposition == primaryUnifiedOverlayDeleted ||
			(disposition == primaryUnifiedOverlayMissing && !baseFound)) {
			skippedDeletes++
			continue
		}
		found := baseFound
		var stableSlot uint8
		var oldLen, countDelta int
		var oldRaw []byte
		switch disposition {
		case primaryUnifiedOverlayValue:
			found, stableSlot, oldLen, oldRaw = true, overlaySlot, len(current), current
		case primaryUnifiedOverlayDeleted:
			return 0, 0, false, false, nil
		case primaryUnifiedOverlayMissing:
			if !baseFound {
				if grouped && !c.options.OpaqueValues ||
					leaf.resident.Ref.Length == storeio.CommonPrimaryLeafMaxExtentBytes && !run {
					return 0, 0, false, false, nil
				}
				full = full || leaf.resident.Ref.Length == storeio.CommonPrimaryLeafMaxExtentBytes
				leafInserts++
				if state.root.IndexCount != 0 && stripe.Len()+pendingRows+leafInserts > storeio.CommonPrimaryLeafWideSlots {
					return 0, 0, false, false, nil
				}
				var slotOK bool
				start := mutation.resident.Hash
				if denseSlots {
					start = uint64(stripe.Len() + pendingRows + leafInserts - 1)
				}
				if wide || shared {
					stableSlot, slotOK = waitingSlot(start)
				} else if stableSlot, slotOK = stripe.ChooseInsertSlotHashed(start, occupied); slotOK {
					occupied[stableSlot>>6] |= uint64(1) << uint(stableSlot&63)
				}
				if !slotOK {
					return 0, 0, false, settles, nil
				}
				countDelta = 1
				filledEmpty = filledEmpty || leafWasEmpty
				break
			}
			if _, overflow := stripe.OverflowRef(rank); overflow {
				return 0, 0, false, false, nil
			}
			var slotOK bool
			stableSlot, slotOK = storedSlot(rank, mutation.resident.Hash)
			if !slotOK {
				return 0, 0, false, mutation.remove && settles, nil
			}
			var decoded bool
			c.overflowValueScratch, decoded = stripe.AppendValue(c.overflowValueScratch[:0], rank)
			if !decoded {
				return 0, 0, true, false, storeio.ErrCommonPrimaryLeafCorrupt
			}
			oldLen, oldRaw = len(c.overflowValueScratch), c.overflowValueScratch
		default:
			return 0, 0, true, false, storeio.ErrCommonPrimaryLeafCorrupt
		}
		if (mutation.remove || found) && oldLen <= 0 {
			return 0, 0, false, false, nil
		}
		if mutation.remove {
			mutation.found = true
			mutation.oldSlot = stableSlot
			if state.root.IndexCount != 0 && c.primaryEpoch != nil {
				c.captureBatchOldRaw(mutation, oldRaw)
			}
			rawDelta -= oldLen
			leafRowDelta--
			overlayDocDelta--
			c.batchOverlayMutations = append(c.batchOverlayMutations, primaryUnifiedOverlayBatchMutation{
				bucket: leaf.resident.Bucket, hash: mutation.resident.Hash, key: mutation.key,
				rawDelta: -oldLen, countDelta: -1, kind: primaryUnifiedOverlayDelete,
				stableSlot: stableSlot, leafPayload: stripe.EncodedPayloadBytes(), sharedSlot: shared,
			})
			continue
		}
		value := mutation.stored.Inline
		if found && leaf.resident.Ref.Length == storeio.CommonPrimaryLeafMaxExtentBytes &&
			(disposition != primaryUnifiedOverlayMissing || !bytes.Equal(value, oldRaw)) {
			if !run {
				return 0, 0, false, false, nil
			}
			full = true
		}
		mutation.found = found
		mutation.oldSlot = stableSlot
		mutationDelta := len(value) - oldLen
		if !found {
			mutationDelta = storeio.CommonPrimaryUnifiedInsertedTrivialBytes(mutation.key, len(value))
			if mutationDelta == 0 {
				return 0, 0, true, false, storeio.ErrInvalidWrite
			}
		} else if c.primaryEpoch != nil {
			c.captureBatchOldRaw(mutation, oldRaw)
		}
		rawDelta += mutationDelta
		leafRowDelta += countDelta
		overlayDocDelta += countDelta
		c.batchOverlayMutations = append(c.batchOverlayMutations, primaryUnifiedOverlayBatchMutation{
			bucket: leaf.resident.Bucket, hash: mutation.resident.Hash, key: mutation.key,
			value: value, rawDelta: mutationDelta, countDelta: countDelta,
			kind: primaryUnifiedOverlayPut, stableSlot: stableSlot,
			leafPayload: stripe.EncodedPayloadBytes(), sharedSlot: shared,
		})
	}
	if leafRowDelta < 0 && stripe.Len()+pendingRows+leafRowDelta <= 0 {
		return 0, 0, false, false, nil
	}
	full = full || stripe.EncodedPayloadBytes()+pendingRaw+rawDelta > maxPayload ||
		stripe.Len()+pendingRows+leafRowDelta > storeio.CompactPrimaryStripeMaxRows
	if full && run {
		bucket := leaf.resident.Bucket
		if widest > maxPayload/2 || !c.admitRunLocked(runs, router, bucket, &stripe,
			stripe.EncodedPayloadBytes()+pendingRaw+rawDelta, pendingRows+leafRowDelta, longest) {
			return 0, 0, false, overlay.hasPending(), nil
		}
	} else if full {
		return 0, 0, false, settles, nil
	}
	if filledEmpty {
		c.batchOverlayFilledEmpty = append(c.batchOverlayFilledEmpty, leaf.resident)
	}
	return overlayDocDelta, skippedDeletes, true, false, nil
}

func (c *Table) tryStagePrimaryBatchOrdinaryOverlayLocked(
	batch *WriteBatch,
	conditional bool,
) (staged stagedPrimaryBatch, handled bool, pressure bool, err error) {
	base := c.state.Load()
	if base == nil {
		return stagedPrimaryBatch{}, false, false, nil
	}
	baseGeneration := base.root.Generation
	state := base
	grouped := conditional && c.checkpointGroup.Load() != nil
	syncOverlay := !grouped && c.useSyncPointCut()
	var current fileStoreState
	if syncOverlay {
		view, ok := c.writerLogicalView()
		if !ok || view.state == nil {
			return stagedPrimaryBatch{}, true, false, storeio.ErrGenerationOrder
		}
		current = view.planningState()
		state = &current
	}
	if state.root.PrimaryRoot == (storeio.PageRef{}) {
		return stagedPrimaryBatch{}, false, false, nil
	}
	if state.root.Generation == 0 || state.root.Generation >= uint64(1)<<48 {
		return stagedPrimaryBatch{}, true, false, storeio.ErrGenerationOrder
	}
	c.primaryUnifiedSeen = true
	c.recyclePrimaryUnifiedOverlayIfSafe()
	c.batchOverlayFilledEmpty = c.batchOverlayFilledEmpty[:0]
	c.batchOverlayPlanned = false
	if len(batch.entries) > 32 && (conditional || primarySlotGeometryMaintained(state.root) && !c.canSplitIndexedOverlay()) {
		skip, skipErr := c.primaryBatchShouldSkipInsertOverlay(state, batch)
		if skipErr != nil {
			return stagedPrimaryBatch{}, true, false, skipErr
		}
		if skip {
			return stagedPrimaryBatch{}, false, false, nil
		}
	}
	if err := c.planPrimaryBatch(state, batch); err != nil {
		return stagedPrimaryBatch{}, true, false, err
	}
	c.batchOverlayPlanned = true
	if len(c.batchPrimaryLeaves) == 0 || len(c.batchPrimaryMutations) == 0 {
		return stagedPrimaryBatch{}, false, false, nil
	}
	run := !conditional && c.canHoldRunLocked(state)
	settles := !conditional && !run && c.takesRunsLocked(state)
	perLeaf := primaryWaitingRowsPerLeaf
	if run {
		perLeaf = runBatchRowsPerLeaf
	}
	if !conditional && len(c.batchPrimaryMutations) > perLeaf*len(c.batchPrimaryLeaves) &&
		len(c.overlay().ramSplits) == 0 {
		return stagedPrimaryBatch{}, false, false, nil
	}
	allowDeletes := state.root.Options&storeio.StateOptionTinIndexes == 0
	for index := range c.batchPrimaryMutations {
		mutation := &c.batchPrimaryMutations[index]
		if mutation.remove {
			if !allowDeletes {
				return stagedPrimaryBatch{}, false, false, nil
			}
			continue
		}
		if mutation.stored.IsOverflow() || len(mutation.stored.Inline) == 0 ||
			len(mutation.stored.Inline) > c.options.InlineValueBytes {
			return stagedPrimaryBatch{}, false, false, nil
		}
	}

	generation := state.root.Generation + 1
	overlay := c.overlay()
	overlay.inParts = c.waitsInPartsLocked(state)
	if overlay.waitingBytesExceeded() {
		return stagedPrimaryBatch{}, false, overlay.runs.count != 0, nil
	}
	runs := overlay.runs
	maxPayload := storeio.CommonPrimaryLeafMaxExtentBytes - storeio.PageHeaderSize - storeio.PageTrailerSize
	c.batchOverlayMutations = c.batchOverlayMutations[:0]
	c.batchOldRawArena = c.batchOldRawArena[:0]
	overlayDocDelta, skippedDeletes := 0, 0
	router := c.primaryRouter.Load()
	if router == nil {
		return stagedPrimaryBatch{}, false, false, nil
	}
	for leafIndex := range c.batchPrimaryLeaves {
		dd, sd, ok, p, lErr := c.stageOrdinaryOverlayLeaf(
			state, overlay, &runs, router, &c.batchPrimaryLeaves[leafIndex],
			conditional, grouped, run, settles, maxPayload,
		)
		if lErr != nil || !ok {
			return stagedPrimaryBatch{}, lErr != nil, p, lErr
		}
		overlayDocDelta += dd
		skippedDeletes += sd
	}
	if len(c.batchOverlayMutations) == 0 && skippedDeletes == len(c.batchPrimaryMutations) {
		return stagedPrimaryBatch{}, true, false, nil
	}
	if len(c.batchOverlayMutations) == 0 ||
		len(c.batchOverlayMutations)+skippedDeletes != len(c.batchPrimaryMutations) {
		return stagedPrimaryBatch{}, false, false, nil
	}
	if !conditional && c.canSplitIndexedOverlay() && len(c.batchPrimaryLeaves) == 2 &&
		len(c.batchPrimaryMutations) >= 64 && overlay.bucketCount.Load() == 0 &&
		len(overlay.ramSplits) == 0 && overlayDocDelta*2 > len(c.batchPrimaryMutations) {
		return stagedPrimaryBatch{}, false, false, nil
	}
	if err := c.validatePrimaryUniqueBatch(); err != nil {
		return stagedPrimaryBatch{}, true, false, err
	}
	count, valid := fileLogicalDocumentCount(state.root.DocumentCount, overlayDocDelta)
	if !valid {
		return stagedPrimaryBatch{}, true, false, storeio.ErrInvalidWrite
	}
	if grouped {
		if err := c.reservePrimaryUnifiedOverlayRetentionLocked(c.batchPrimaryLeaves); err != nil {
			return stagedPrimaryBatch{}, true, false, err
		}
	}
	if conditional {
		if err := c.ensurePrimaryBatchConditionalJournalRoom(c.batchJournalEntries); err != nil {
			return stagedPrimaryBatch{}, true, false, err
		}
	} else if c.syncJournalLane() {
		if err := c.ensurePrimaryBatchJournalRoom(); err != nil {
			return stagedPrimaryBatch{}, true, false, err
		}
	}
	if c.state.Load() != base || base.root.Generation != baseGeneration {
		return stagedPrimaryBatch{}, false, false, nil
	}
	if grouped {
		c.clearPrimaryVolatileRetiredLocked()
		if c.cache == nil || c.cache.DirtyCapacityAvailable() < c.primaryTailCurrentChargeBytes.Load() {
			return stagedPrimaryBatch{}, true, false, ErrCheckpointGroupPressure
		}
	}
	if !c.primaryOverlayFoldFitsLocked(len(c.batchPrimaryLeaves)) {
		return stagedPrimaryBatch{}, false, true, nil
	}
	for attempt := range 2 {
		prepared, prepareErr := overlay.prepareBatch(generation, c.batchOverlayMutations)
		if prepareErr != nil {
			if attempt == 0 && errors.Is(prepareErr, storeio.ErrPageCachePinned) {
				return stagedPrimaryBatch{}, false, overlay.hasPending(), nil
			}
			return stagedPrimaryBatch{}, true, false, prepareErr
		}
		preparedExact, exactPressure, exactErr := c.preparePrimaryBatchExactOverlayDeltas(generation)
		if exactErr != nil {
			overlay.abortBatch(&prepared)
			return stagedPrimaryBatch{}, true, false, exactErr
		}
		if !exactPressure {
			overlay.runs = runs
			return stagedPrimaryBatch{
				state: base, generation: generation,
				preparedExact: preparedExact, preparedOverlay: prepared,
				overlayCount: count, syncOverlay: syncOverlay, live: true,
			}, true, false, nil
		}
		overlay.abortBatch(&prepared)
		c.unwindPrimaryExactPrepared(&preparedExact)
		if grouped {
			return stagedPrimaryBatch{}, true, false, ErrCheckpointGroupPressure
		}
		if attempt == 0 {
			folded, foldErr := c.foldPrimaryExactEpochInRAMLocked(state.root.Generation)
			if foldErr != nil {
				return stagedPrimaryBatch{}, true, false, foldErr
			}
			if folded {
				continue
			}
		}
		return stagedPrimaryBatch{}, false, overlay.hasPending(), nil
	}
	return stagedPrimaryBatch{}, false, overlay.hasPending(), nil
}
