package durable

import (
	"bytes"
	"errors"
	"slices"

	"github.com/thesyncim/vibedb/internal/storeio"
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
		_, disposition, _ := overlay.lookupPending(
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
	return c.primaryExactActive() && c.syncJournalLane() &&
		c.checkpointGroup.Load() == nil && !c.journalReplaying &&
		!c.journalBypass && c.journalEnabled() && !c.isColumnar()
}

func (c *Table) tryStagePrimaryBatchOrdinaryOverlayLocked(
	batch *WriteBatch,
	conditional bool,
) (staged stagedPrimaryBatch, handled bool, pressure bool, err error) {
	// Only the physical base escapes to the staged batch. Plan against
	// the visible generation so point writes and batches see each other.
	base := c.state.Load()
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
	if state == nil || state.root.PrimaryRoot == (storeio.PageRef{}) {
		return stagedPrimaryBatch{}, false, false, nil
	}
	if state.root.Generation == 0 ||
		state.root.Generation >= uint64(1)<<48 {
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
	perLeaf := primaryWaitingRowsPerLeaf
	if run {
		perLeaf = runBatchRowsPerLeaf
	}
	if !conditional && len(c.batchPrimaryMutations) > perLeaf*len(c.batchPrimaryLeaves) {
		// Each leaf gets enough rows to pay for its own rewrite.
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
		if mutation.stored.IsOverflow() ||
			len(mutation.stored.Inline) == 0 ||
			len(mutation.stored.Inline) > c.options.InlineValueBytes {
			return stagedPrimaryBatch{}, false, false, nil
		}
	}

	generation := state.root.Generation + 1
	overlay := c.overlay()
	overlay.inParts = c.canHoldRunLocked(state)
	if overlay.waitingBytesExceeded() {
		return stagedPrimaryBatch{}, false, overlay.runCount != 0, nil
	}
	runs, runCount := overlay.runs, overlay.runCount
	maxPayload := storeio.CommonPrimaryLeafMaxExtentBytes -
		storeio.PageHeaderSize - storeio.PageTrailerSize
	c.batchOverlayMutations = c.batchOverlayMutations[:0]
	c.batchOldRawArena = c.batchOldRawArena[:0]
	overlayDocDelta := 0
	skippedDeletes := 0
	router := c.primaryRouter.Load()
	if router == nil {
		return stagedPrimaryBatch{}, false, false, nil
	}

	for leafIndex := range c.batchPrimaryLeaves {
		leaf := &c.batchPrimaryLeaves[leafIndex]
		lease, acquireErr := router.AcquireLeaf(c.cache, leaf.resident)
		if acquireErr != nil {
			return stagedPrimaryBatch{}, true, false, acquireErr
		}
		if storeio.PrimaryLeafClassPayload(lease.Payload()) != storeio.CommonPrimaryLeafCompact {
			lease.Release()
			return stagedPrimaryBatch{}, false, false, nil
		}
		stripe, stripeOK := lease.CompactPrimaryStripe(c.storeID, leaf.resident.Bucket)
		if !stripeOK {
			lease.Release()
			return stagedPrimaryBatch{}, true, false, storeio.ErrCommonPrimaryLeafCorrupt
		}
		if stripe.Len() > storeio.CommonPrimaryLeafWideSlots &&
			primarySlotGeometryMaintained(state.root) {
			lease.Release()
			return stagedPrimaryBatch{}, false, false, nil
		}
		pendingRaw, pendingRows := overlay.pendingBucketDeltas(leaf.resident.Bucket)
		if stripe.Len()+pendingRows > storeio.CommonPrimaryLeafWideSlots &&
			primarySlotGeometryMaintained(state.root) {
			lease.Release()
			return stagedPrimaryBatch{}, false, false, nil
		}
		occupied := overlay.pendingInsertSlots(leaf.resident.Bucket)
		// Rows of a wide leaf have no slot of their own. A waiting row gets one
		// that no other waiting row of the leaf has.
		wide := stripe.Len() > storeio.CommonPrimaryLeafWideSlots
		var chosen [4]uint64
		// The rows of a run share slots once they outnumber them.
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
		// storedSlot is the slot of a stored row, unless an insert waiting on a
		// full leaf already took it.
		storedSlot := func(rank int, hash uint64) (uint8, bool) {
			if wide || shared {
				return waitingSlot(hash)
			}
			slot, ok := stripe.PostingSlot(rank)
			return slot, ok && occupied[slot>>6]&(uint64(1)<<uint(slot&63)) == 0
		}
		leafWasEmpty := stripe.Len()+pendingRows == 0
		denseSlots := !conditional && c.canSplitIndexedOverlay()
		filledEmpty := false
		leafInserts := 0
		leafRowDelta := 0
		rawDelta := 0
		for mutationAt := leaf.mutationAt; mutationAt < leaf.mutationEnd; mutationAt++ {
			mutation := &c.batchPrimaryMutations[mutationAt]
			if mutation.resident.Bucket != leaf.resident.Bucket {
				lease.Release()
				return stagedPrimaryBatch{}, true, false,
					storeio.ErrSegmentedTabletRouterCorrupt
			}
			longest = max(longest, len(mutation.key))
			widest = max(widest, len(mutation.key)+len(mutation.stored.Inline))
			rank, baseFound := stripe.FindKey(mutation.key)
			current, disposition, overlaySlot := overlay.lookupPending(
				leaf.resident.Bucket, mutation.resident.Hash, mutation.key,
			)
			if mutation.remove {
				if disposition == primaryUnifiedOverlayDeleted ||
					(disposition == primaryUnifiedOverlayMissing && !baseFound) {
					skippedDeletes++
					continue
				}
				var stableSlot uint8
				var oldLen int
				var oldRaw []byte
				switch disposition {
				case primaryUnifiedOverlayValue:
					stableSlot = overlaySlot
					oldLen = len(current)
					oldRaw = current
				case primaryUnifiedOverlayMissing:
					if _, overflow := stripe.OverflowRef(rank); overflow {
						lease.Release()
						return stagedPrimaryBatch{}, false, false, nil
					}
					var slotOK bool
					stableSlot, slotOK = storedSlot(rank, mutation.resident.Hash)
					if !slotOK {
						lease.Release()
						return stagedPrimaryBatch{}, false, false, nil
					}
					var decoded bool
					c.overflowValueScratch, decoded = stripe.AppendValue(
						c.overflowValueScratch[:0], rank,
					)
					if !decoded {
						lease.Release()
						return stagedPrimaryBatch{}, true, false,
							storeio.ErrCommonPrimaryLeafCorrupt
					}
					oldLen = len(c.overflowValueScratch)
					oldRaw = c.overflowValueScratch
				default:
					lease.Release()
					return stagedPrimaryBatch{}, true, false,
						storeio.ErrCommonPrimaryLeafCorrupt
				}
				if oldLen <= 0 {
					lease.Release()
					return stagedPrimaryBatch{}, false, false, nil
				}
				mutation.found = true
				mutation.oldSlot = stableSlot
				if state.root.IndexCount != 0 && c.primaryEpoch != nil {
					off := len(c.batchOldRawArena)
					c.batchOldRawArena = append(c.batchOldRawArena, oldRaw...)
					mutation.oldRawOff = off
					mutation.oldRawLen = len(oldRaw)
					mutation.capturedOldRaw = true
				}
				rawDelta -= oldLen
				leafRowDelta--
				overlayDocDelta--
				c.batchOverlayMutations = append(c.batchOverlayMutations, primaryUnifiedOverlayBatchMutation{
					bucket:          leaf.resident.Bucket,
					hash:            mutation.resident.Hash,
					key:             mutation.key,
					rawDelta:        -oldLen,
					countDelta:      -1,
					kind:            primaryUnifiedOverlayDelete,
					stableSlot:      stableSlot,
					fixedLeafBytes:  overlay.maxLeafBytes,
					reservationWide: true,
					sharedSlot:      shared,
				})
				continue
			}
			found := baseFound
			stableSlot := uint8(0)
			oldLen := 0
			countDelta := 0
			var oldRaw []byte
			switch disposition {
			case primaryUnifiedOverlayValue:
				found = true
				stableSlot = overlaySlot
				oldLen = len(current)
				oldRaw = current
			case primaryUnifiedOverlayDeleted:
				lease.Release()
				return stagedPrimaryBatch{}, false, false, nil
			case primaryUnifiedOverlayMissing:
				if !baseFound {
					if grouped && !c.options.OpaqueValues {
						// Keep bulk user-table INSERTs on the append-only tail-split
						// COW path instead of churning overlay buckets.
						lease.Release()
						return stagedPrimaryBatch{}, false, false, nil
					}
					if leaf.resident.Ref.Length ==
						storeio.CommonPrimaryLeafMaxExtentBytes && !run {
						// A packed max-extent leaf still needs the COW builder
						// to prove the prospective image before splitting.
						lease.Release()
						return stagedPrimaryBatch{}, false, false, nil
					}
					full = full || leaf.resident.Ref.Length == storeio.CommonPrimaryLeafMaxExtentBytes
					leafInserts++
					if state.root.IndexCount != 0 &&
						stripe.Len()+pendingRows+leafInserts >
							storeio.CommonPrimaryLeafWideSlots {
						lease.Release()
						return stagedPrimaryBatch{}, false, false, nil
					}
					var slotOK bool
					// Prefer the next compact slot on indexed batches. The
					// stripe still checks sealed and pending occupancy, so
					// out-of-order insertion and gaps remain safe.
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
						lease.Release()
						return stagedPrimaryBatch{}, false, false, nil
					}
					countDelta = 1
					if leafWasEmpty {
						filledEmpty = true
					}
					break
				}
				if _, overflow := stripe.OverflowRef(rank); overflow {
					lease.Release()
					return stagedPrimaryBatch{}, false, false, nil
				}
				var slotOK bool
				stableSlot, slotOK = storedSlot(rank, mutation.resident.Hash)
				if !slotOK {
					lease.Release()
					return stagedPrimaryBatch{}, false, false, nil
				}
				var decoded bool
				c.overflowValueScratch, decoded = stripe.AppendValue(
					c.overflowValueScratch[:0], rank,
				)
				if !decoded {
					lease.Release()
					return stagedPrimaryBatch{}, true, false,
						storeio.ErrCommonPrimaryLeafCorrupt
				}
				oldLen = len(c.overflowValueScratch)
				oldRaw = c.overflowValueScratch
			default:
				lease.Release()
				return stagedPrimaryBatch{}, true, false,
					storeio.ErrCommonPrimaryLeafCorrupt
			}
			if found && oldLen <= 0 {
				lease.Release()
				return stagedPrimaryBatch{}, false, false, nil
			}
			value := mutation.stored.Inline
			// Even a shorter value can make the other rows of a full leaf
			// compress worse, and a fold cannot split the leaf.
			if found &&
				leaf.resident.Ref.Length == storeio.CommonPrimaryLeafMaxExtentBytes &&
				(disposition != primaryUnifiedOverlayMissing || !bytes.Equal(value, oldRaw)) {
				if !run {
					lease.Release()
					return stagedPrimaryBatch{}, false, false, nil
				}
				full = true
			}
			mutation.found = found
			mutation.oldSlot = stableSlot
			mutationDelta := len(value) - oldLen
			if !found {
				mutationDelta = storeio.CommonPrimaryUnifiedInsertedTrivialBytes(
					mutation.key, len(value),
				)
				if mutationDelta == 0 {
					lease.Release()
					return stagedPrimaryBatch{}, true, false, storeio.ErrInvalidWrite
				}
			} else if c.primaryEpoch != nil {
				off := len(c.batchOldRawArena)
				c.batchOldRawArena = append(c.batchOldRawArena, oldRaw...)
				mutation.oldRawOff = off
				mutation.oldRawLen = len(oldRaw)
				mutation.capturedOldRaw = true
			}
			rawDelta += mutationDelta
			leafRowDelta += countDelta
			overlayDocDelta += countDelta
			c.batchOverlayMutations = append(c.batchOverlayMutations, primaryUnifiedOverlayBatchMutation{
				bucket:          leaf.resident.Bucket,
				hash:            mutation.resident.Hash,
				key:             mutation.key,
				value:           value,
				rawDelta:        mutationDelta,
				countDelta:      countDelta,
				kind:            primaryUnifiedOverlayPut,
				stableSlot:      stableSlot,
				fixedLeafBytes:  overlay.maxLeafBytes,
				reservationWide: true,
				sharedSlot:      shared,
			})
		}
		if leafRowDelta < 0 && stripe.Len()+pendingRows+leafRowDelta <= 0 {
			// Emptying a leaf updates router empty-leaf accounting; let the
			// COW path maintain that structural transition cleanly.
			lease.Release()
			return stagedPrimaryBatch{}, false, false, nil
		}
		full = full || stripe.EncodedPayloadBytes()+pendingRaw+rawDelta > maxPayload ||
			stripe.Len()+pendingRows+leafRowDelta > storeio.CompactPrimaryStripeMaxRows
		if full && run {
			// The rows of one leaf at a time may wait until they fill several.
			bucket := leaf.resident.Bucket
			fits := longest <= runKeyBytes && widest <= maxPayload/2 &&
				pendingRows+leafRowDelta <= storeio.CompactPrimaryStripeMaxRows &&
				stripe.EncodedPayloadBytes()+pendingRaw+rawDelta <= runBytes
			if fits && !slices.Contains(runs[:runCount], bucket) {
				if fits = runCount < maxRuns && c.canCutRunLocked(router, bucket, runCount+1); fits {
					runs[runCount] = bucket
					runCount++
				}
			}
			if !fits {
				lease.Release()
				return stagedPrimaryBatch{}, false, overlay.hasPending(), nil
			}
		} else if full {
			// Uncompressed overlay reservation is not a topology signal.
			// Decline to copy-on-write so compression can absorb the pending
			// rows into the same leaf; split only if that image cannot encode.
			lease.Release()
			return stagedPrimaryBatch{}, false, false, nil
		}
		if filledEmpty {
			c.batchOverlayFilledEmpty = append(
				c.batchOverlayFilledEmpty, leaf.resident,
			)
		}
		lease.Release()
	}
	if len(c.batchOverlayMutations) == 0 &&
		skippedDeletes == len(c.batchPrimaryMutations) {
		return stagedPrimaryBatch{}, true, false, nil
	}
	if len(c.batchOverlayMutations) == 0 ||
		len(c.batchOverlayMutations)+skippedDeletes != len(c.batchPrimaryMutations) {
		return stagedPrimaryBatch{}, false, false, nil
	}
	if !conditional && c.canSplitIndexedOverlay() &&
		len(c.batchPrimaryLeaves) == 2 &&
		len(c.batchPrimaryMutations) >= 64 &&
		overlay.bucketCount.Load() == 0 &&
		overlayDocDelta*2 > len(c.batchPrimaryMutations) {
		// Keep large insert-majority 2-leaf batches (e.g., right after a
		// rightmost topology split) off the row overlay so bucketCount does
		// not become 2 and disable the indexed append-only tail lane.
		// Dispersed multi-leaf insert bursts (>2 leaves or small batches) stay
		// on the overlay to avoid rewriting many compact leaves per batch.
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
		if err := c.reservePrimaryUnifiedOverlayRetentionLocked(
			c.batchPrimaryLeaves,
		); err != nil {
			return stagedPrimaryBatch{}, true, false, err
		}
	}
	if conditional {
		if err := c.ensurePrimaryBatchConditionalJournalRoom(
			c.batchJournalEntries,
		); err != nil {
			return stagedPrimaryBatch{}, true, false, err
		}
	} else if c.syncJournalLane() {
		// An append window can now outlive the allocated journal. Reserve
		// the record before overlay admission, while a checkpoint and replan
		// are still safe. A later append failure poisons the writer.
		if err := c.ensurePrimaryBatchJournalRoom(); err != nil {
			return stagedPrimaryBatch{}, true, false, err
		}
	}
	if c.state.Load() != base {
		return stagedPrimaryBatch{}, false, false, nil
	}
	if grouped {
		c.clearPrimaryVolatileRetiredLocked()
		if c.cache == nil || c.cache.DirtyCapacityAvailable() <
			c.primaryTailCurrentChargeBytes.Load() {
			return stagedPrimaryBatch{}, true, false, ErrCheckpointGroupPressure
		}
	}
	if !c.primaryOverlayFoldFitsLocked(len(c.batchPrimaryLeaves)) {
		return stagedPrimaryBatch{}, false, true, nil
	}
	prepared, prepareErr := overlay.prepareBatch(generation, c.batchOverlayMutations)
	if prepareErr != nil {
		if errors.Is(prepareErr, storeio.ErrPageCachePinned) {
			return stagedPrimaryBatch{}, false, overlay.hasPending(), nil
		}
		return stagedPrimaryBatch{}, true, false, prepareErr
	}
	overlay.runs, overlay.runCount = runs, runCount
	preparedExact, exactPressure, exactErr :=
		c.preparePrimaryBatchExactOverlayDeltas(generation)
	if exactErr != nil {
		overlay.abortBatch(&prepared)
		return stagedPrimaryBatch{}, true, false, exactErr
	}
	if exactPressure {
		overlay.abortBatch(&prepared)
		c.unwindPrimaryExactPrepared(&preparedExact)
		if grouped {
			return stagedPrimaryBatch{}, true, false, ErrCheckpointGroupPressure
		}
		folded, foldErr := c.foldPrimaryExactEpochInRAMLocked(state.root.Generation)
		if foldErr != nil {
			return stagedPrimaryBatch{}, true, false, foldErr
		}
		if folded {
			prepared, prepareErr = overlay.prepareBatch(generation, c.batchOverlayMutations)
			if prepareErr != nil {
				return stagedPrimaryBatch{}, true, false, prepareErr
			}
			preparedExact, exactPressure, exactErr =
				c.preparePrimaryBatchExactOverlayDeltas(generation)
			if exactErr != nil {
				overlay.abortBatch(&prepared)
				return stagedPrimaryBatch{}, true, false, exactErr
			}
			if !exactPressure {
				return stagedPrimaryBatch{
					state:           base,
					generation:      generation,
					preparedExact:   preparedExact,
					preparedOverlay: prepared,
					overlayCount:    count,
					syncOverlay:     syncOverlay,
					live:            true,
				}, true, false, nil
			}
			overlay.abortBatch(&prepared)
			c.unwindPrimaryExactPrepared(&preparedExact)
		}
		return stagedPrimaryBatch{}, false, overlay.hasPending(), nil
	}
	return stagedPrimaryBatch{
		state:           base,
		generation:      generation,
		preparedExact:   preparedExact,
		preparedOverlay: prepared,
		overlayCount:    count,
		syncOverlay:     syncOverlay,
		live:            true,
	}, true, false, nil
}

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
			current, disposition, overlaySlot := overlay.lookupPending(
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
	var seen [primaryUnifiedOverlayBuckets]storeio.BucketID
	count := 0
	add := func(bucket storeio.BucketID) bool {
		for index := 0; index < count; index++ {
			if seen[index] == bucket {
				return true
			}
		}
		if count == len(seen) {
			return false
		}
		seen[count] = bucket
		count++
		return true
	}
	for index := range c.primaryPendingParents {
		if !add(c.primaryPendingParents[index].leafRoute.Bucket) {
			return ErrCheckpointGroupPressure
		}
	}
	var overlayBuckets [primaryUnifiedOverlayBuckets]storeio.BucketID
	var overlayKeys [primaryUnifiedOverlayBuckets][]byte
	overlayCount, err := c.overlay().pendingBuckets(
		&overlayBuckets, &overlayKeys,
	)
	if err != nil {
		if errors.Is(err, storeio.ErrPageCachePinned) {
			return ErrCheckpointGroupPressure
		}
		return err
	}
	for index := 0; index < overlayCount; index++ {
		if !add(overlayBuckets[index]) {
			return ErrCheckpointGroupPressure
		}
	}
	for index := range leaves {
		if !add(leaves[index].resident.Bucket) {
			return ErrCheckpointGroupPressure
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
	var overlayBuckets [primaryUnifiedOverlayBuckets]storeio.BucketID
	var overlayKeys [primaryUnifiedOverlayBuckets][]byte
	count, err := c.overlay().pendingBuckets(
		&overlayBuckets, &overlayKeys,
	)
	if err != nil {
		if errors.Is(err, storeio.ErrPageCachePinned) {
			return ErrCheckpointGroupPressure
		}
		return err
	}
	for i := 0; i < count; i++ {
		bucket := overlayBuckets[i]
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
		resident, routeErr := c.currentPrimaryResidentRoute(state, overlayKeys[i])
		if routeErr != nil {
			return routeErr
		}
		c.batchPrimaryLeaves = append(c.batchPrimaryLeaves, primaryBatchLeaf{
			resident:         resident,
			firstKey:         overlayKeys[i],
			pendingIndex:     c.primaryPendingParentIndex(bucket),
			tailLineageIndex: -1,
		})
	}
	return nil
}
