package durable

import (
	"bytes"
	"errors"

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
	// A leaf without room asks for the parents that keep it from holding a run.
	settles := !conditional && !run && c.takesRunsLocked(state)
	perLeaf := primaryWaitingRowsPerLeaf
	if run {
		perLeaf = runBatchRowsPerLeaf
	}
	if !conditional && len(c.batchPrimaryMutations) > perLeaf*len(c.batchPrimaryLeaves) &&
		len(c.overlay().ramSplits) == 0 {
		// Each leaf gets enough rows to pay for its own rewrite. After a split
		// in memory that rewrite would need a checkpoint first.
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
	overlay.inParts = c.waitsInPartsLocked(state)
	if overlay.waitingBytesExceeded() {
		return stagedPrimaryBatch{}, false, overlay.runs.count != 0, nil
	}
	runs := overlay.runs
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
		denseSlots := !conditional && c.splitsLeavesInMemory()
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
			current, disposition, overlaySlot, _ := overlay.lookupPending(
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
						return stagedPrimaryBatch{}, false, settles, nil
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
					bucket:      leaf.resident.Bucket,
					hash:        mutation.resident.Hash,
					key:         mutation.key,
					rawDelta:    -oldLen,
					countDelta:  -1,
					kind:        primaryUnifiedOverlayDelete,
					stableSlot:  stableSlot,
					leafPayload: stripe.EncodedPayloadBytes(),
					sharedSlot:  shared,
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
						return stagedPrimaryBatch{}, false, settles, nil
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
				bucket:      leaf.resident.Bucket,
				hash:        mutation.resident.Hash,
				key:         mutation.key,
				value:       value,
				rawDelta:    mutationDelta,
				countDelta:  countDelta,
				kind:        primaryUnifiedOverlayPut,
				stableSlot:  stableSlot,
				leafPayload: stripe.EncodedPayloadBytes(),
				sharedSlot:  shared,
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
			fits := widest <= maxPayload/2 && c.admitRunLocked(&runs, router, bucket, &stripe,
				stripe.EncodedPayloadBytes()+pendingRaw+rawDelta, pendingRows+leafRowDelta, longest)
			if !fits {
				lease.Release()
				return stagedPrimaryBatch{}, false, overlay.hasPending(), nil
			}
		} else if full {
			// Uncompressed overlay reservation is not a topology signal.
			// Decline to copy-on-write so compression can absorb the pending
			// rows into the same leaf; split only if that image cannot encode.
			lease.Release()
			return stagedPrimaryBatch{}, false, settles, nil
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
		overlay.bucketCount.Load() == 0 && len(overlay.ramSplits) == 0 &&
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
				overlay.runs = runs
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
	overlay.runs = runs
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
