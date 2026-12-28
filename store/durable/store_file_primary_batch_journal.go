package durable

import (
	"errors"
	"fmt"
	"math"

	"github.com/thesyncim/vibedb/internal/storeio"
)

func (c *Table) stagePrimaryBatchForJournalLocked(
	batch *WriteBatch, conditional bool,
) (stagedPrimaryBatch, error) {
	if err := c.ensurePrimaryExactHydratedLocked(); err != nil {
		return stagedPrimaryBatch{}, err
	}
	if c.primaryTailSplit != nil && !conditional && !c.canSplitIndexedOverlay() {
		// A lineaged source has one representative physical parent and several
		// current resident descendants. Ordinary writes cannot extend that
		// conditional-only state, so fold it before entering the established lane.
		if err := c.materializePrimaryParentsLocked(
			primaryMaterializationBarrier,
		); err != nil {
			return stagedPrimaryBatch{}, err
		}
	}
	suppressTailOnce := c.primaryTailFallbackOnce && c.primaryTailSplit == nil
	if suppressTailOnce {
		c.primaryTailFallbackOnce = false
	}
	if !c.isColumnar() {
		if c.primaryTailSplit == nil && conditional && c.checkpointGroup.Load() != nil {
			if staged, handled, err := c.stagePrimaryBatchUnifiedOverlayLocked(batch); handled {
				return staged, err
			}
			if staged, handled, err := c.stagePrimaryBatchConditionalOverlayLocked(batch); handled {
				return staged, err
			}
		} else if c.primaryTailSplit == nil && !conditional {
			if staged, handled, err := c.stagePrimaryBatchOrdinaryOverlayLocked(batch); handled {
				return staged, err
			}
			if retry, err := c.splitFullLeavesLocked(batch); err != nil {
				return stagedPrimaryBatch{}, err
			} else if retry {
				if staged, handled, err := c.stagePrimaryBatchOrdinaryOverlayLocked(batch); handled {
					return staged, err
				}
			}
		}
	}
	// A single indexed leaf can carry its pending rows into the upcoming
	// structural commit. Give the physical planner the already synced
	// generation without writing an intermediate checkpoint.
	c.absorbOverlayOnCOW = false
	c.absorbTouchedOnly = false
	single := c.batchOverlayPlanned && len(c.batchPrimaryLeaves) == 1 &&
		c.canAbsorbOverlayIntoBatchCOW(c.batchPrimaryLeaves[0].resident.Bucket)
	touchedCOW := !single && c.canAbsorbTouchedOverlayIntoBatchCOW()
	if c.packedLogicalCutPending() {
		if !conditional && (single || touchedCOW) && c.useSyncPointCut() {
			if err := c.expandSyncCutLocked(); err != nil {
				return stagedPrimaryBatch{}, err
			}
		} else if err := c.materializePrimaryParentsLocked(primaryMaterializationBarrier); err != nil {
			return stagedPrimaryBatch{}, err
		}
	}
	if overlay := c.overlay(); overlay != nil && overlay.runs.count != 0 {
		if err := c.materializePrimaryParentsLocked(primaryMaterializationPressure); err != nil {
			return stagedPrimaryBatch{}, err
		}
	}
	if c.overlay().hasPending() {
		if single {
			c.absorbOverlayOnCOW = true
		} else if touchedCOW {
			c.absorbOverlayOnCOW = true
			c.absorbTouchedOnly = true
		} else if c.canAbsorbAllOverlayIntoBatchCOW() {
			c.absorbOverlayOnCOW = true
		} else {
			reason := primaryMaterializationBarrier
			if c.overlay().ramSplitActive.Load() {
				// The RAM split lane declined this batch, so the window it
				// had been extending is out of room.
				reason = primaryMaterializationPressure
			}
			if err := c.materializePrimaryParentsLocked(reason); err != nil {
				return stagedPrimaryBatch{}, err
			}
		}
	}
	// Each split strictly grows its tablet and each capacity checkpoint drains the
	// pending set, so both make monotonic progress; the budget bounds a pathological
	// placement loop the way primaryStructuralRetryLimit does for a single Put.
	budget, ok := primaryBatchStageAttemptBudget(len(batch.entries))
	if !ok {
		return stagedPrimaryBatch{}, ErrBatchTooLarge
	}
	var lastErr error
	splitRelieved := false
	for attempt := 0; attempt < budget; attempt++ {
		// A topology or checkpoint retry starts from no staged frames and no
		// retirements borrowed from the superseded state. The ordinary retry paths
		// occur before admission, but unadmitting defensively here keeps a future
		// retry insertion from turning stale staged pages into dirty-capacity leaks.
		c.unadmitPrimaryBatchLeaves()
		c.batchPrimaryOverflowVolatile = c.batchPrimaryOverflowVolatile[:0]
		c.batchPrimaryOverflowDurable = c.batchPrimaryOverflowDurable[:0]
		state := c.state.Load()
		if state == nil || state.root.PrimaryRoot == (storeio.PageRef{}) {
			return stagedPrimaryBatch{}, ErrClosed
		}
		if state.root.Generation == 0 || state.root.Generation >= uint64(1)<<48 {
			return stagedPrimaryBatch{}, storeio.ErrGenerationOrder
		}
		if err := c.planPrimaryBatch(state, batch); err != nil {
			return stagedPrimaryBatch{}, err
		}
		if c.absorbOverlayOnCOW && !c.absorbTouchedOnly && c.overlay().hasPending() {
			if err := c.appendPendingOverlayLeavesLocked(state); err != nil {
				return stagedPrimaryBatch{}, err
			}
		}
		tailCandidate := conditional && !c.isColumnar() && !c.absorbOverlayOnCOW && !suppressTailOnce &&
			c.primaryTailBatchCandidate(state, conditional)
		indexedTail := !conditional && !suppressTailOnce && c.primaryTailBatchCandidate(state, false)
		multiLeafTail := !conditional && !suppressTailOnce && !indexedTail &&
			c.multiLeafLineageCandidate(state, conditional)
		if !conditional && !suppressTailOnce && !indexedTail && !multiLeafTail &&
			c.primaryTailSplit == nil && len(c.primaryPendingParents) > 1 &&
			c.canSplitIndexedOverlay() && !c.overlay().hasPending() &&
			len(c.batchPrimaryLeaves) == 1 && len(c.batchPrimaryMutations) > 0 {
			// Clear multi-parent leftovers from a prior physical split once so
			// subsequent sequential waves re-enter the indexedTail append lane
			// instead of ping-ponging through preparePrimaryBatchTopology.
			if err := c.materializePrimaryParentsLocked(primaryMaterializationBarrier); err != nil {
				return stagedPrimaryBatch{}, err
			}
			continue
		}
		if c.primaryTailSplit != nil && !conditional && !indexedTail && !multiLeafTail {
			return stagedPrimaryBatch{}, errIndexedTailRetry
		}
		if c.primaryTailSplit != nil && !tailCandidate && !indexedTail && !multiLeafTail {
			if c.deviceSilentStructuralLane() {
				if err := c.materializePrimaryParentsLocked(
					primaryMaterializationStructural,
				); err != nil {
					return stagedPrimaryBatch{}, err
				}
				continue
			}
			return stagedPrimaryBatch{}, ErrCheckpointGroupPressure
		}
		// Validate the complete final image before leaf rendering or structural
		// preparation. A conflicting insert routed to a highly compressed leaf
		// must report the typed constraint error without first trying an
		// unnecessary split. Certified sequential recovery already validated its
		// whole original record, so its one-entry intermediate images are exempt.
		if !c.uniqueReplayed() {
			if err := c.validatePrimaryUniqueRecoveryBatch(
				c.batchJournalEntries,
			); err != nil {
				return stagedPrimaryBatch{}, err
			}
		}
		leafCount := len(c.batchPrimaryLeaves)
		if leafCount == 0 {
			// Every mutation resolved to a delete of an absent key: nothing changes,
			// nothing is journaled, nothing is published.
			return stagedPrimaryBatch{}, nil
		}
		if !c.reservePrimaryParents(leafCount) {
			// More distinct leaves than one atomic generation can hold pending. This
			// is the reservation ceiling; a batch that would exceed it is refused
			// whole rather than split across generations.
			return stagedPrimaryBatch{}, ErrBatchTooLarge
		}
		splitKey, generation, buildErr := c.buildPrimaryBatchLeaves(state)
		if indexedTail && (errors.Is(buildErr, ErrPrimaryLeafSplitRequired) || buildErr == nil && c.primaryTailSplit != nil) {
			staged, tailErr := c.stageIndexedTail(state, buildErr != nil)
			if tailErr == errIndexedTailRetry && !suppressTailOnce && c.primaryTailSplit != nil &&
				c.multiLeafLineageCandidate(state, conditional) {
				if errors.Is(buildErr, ErrPrimaryLeafSplitRequired) {
					return c.stageMultiLeafLineageSplitLocked(state, splitKey, state.root.Generation+1)
				}
				if buildErr == nil {
					return c.stageMultiLeafLineageUpdateLocked(state, generation)
				}
			}
			if tailErr == errIndexedTailRetry && !suppressTailOnce && errors.Is(buildErr, ErrPrimaryLeafSplitRequired) &&
				c.canStartLineageFromSingleLeafSplit(state, conditional) {
				return c.stageMultiLeafLineageSplitLocked(state, splitKey, state.root.Generation+1)
			}
			return staged, tailErr
		}
		if multiLeafTail {
			if errors.Is(buildErr, ErrPrimaryLeafSplitRequired) {
				return c.stageMultiLeafLineageSplitLocked(state, splitKey, state.root.Generation+1)
			}
			if buildErr == nil {
				return c.stageMultiLeafLineageUpdateLocked(state, generation)
			}
		}
		if !suppressTailOnce && errors.Is(buildErr, ErrPrimaryLeafSplitRequired) &&
			c.canStartLineageFromSingleLeafSplit(state, conditional) {
			return c.stageMultiLeafLineageSplitLocked(state, splitKey, state.root.Generation+1)
		}
		if errors.Is(buildErr, ErrPrimaryLeafSplitRequired) {
			lastErr = buildErr
			wasAbsorb := c.absorbOverlayOnCOW
			wasTouchedOnly := c.absorbTouchedOnly
			c.absorbOverlayOnCOW = false
			c.absorbTouchedOnly = false
			if wasAbsorb && !wasTouchedOnly && c.overlay().hasPending() &&
				c.overlay().bucketCount.Load() > 1 {
				if err := c.materializePrimaryParentsLocked(
					primaryMaterializationBarrier,
				); err != nil {
					return stagedPrimaryBatch{}, err
				}
				continue
			}
			if tailCandidate {
				staged, tailErr := c.preparePrimaryTailBatchSplitLocked(
					state, state.root.Generation+1,
				)
				if tailErr == nil {
					return staged, nil
				}
				if errors.Is(tailErr, ErrCheckpointGroupPressure) &&
					c.deviceSilentStructuralLane() {
					// The deferred tail cannot extend (its anchor is full or a
					// reservation refuses it). Fold it into real pages without a
					// durable root and retry; with nothing left to fold, take the
					// structural splitter, which is also device-silent here.
					if c.primaryTailSplit != nil || len(c.primaryPendingParents) != 0 {
						if err := c.materializePrimaryParentsLocked(
							primaryMaterializationStructural,
						); err != nil {
							return stagedPrimaryBatch{}, err
						}
					} else {
						suppressTailOnce = true
					}
					continue
				}
				if errors.Is(tailErr, ErrCheckpointGroupPressure) {
					group := c.checkpointGroup.Load()
					if c.primaryTailSplit == nil &&
						len(c.primaryPendingParents) == 0 &&
						group.foldedAtVisibleCut() {
						// Every member in the group is already certified and folded
						// at the visible cut, so a pressure checkpoint would be a
						// no-op. Fall back directly to the structural splitter.
						suppressTailOnce = true
						continue
					}
					// The owning group gets one pressure checkpoint, then retries via
					// the established structural splitter once the prior lineage has
					// also folded. This prevents repeating an impossible reservation.
					c.primaryTailFallbackOnce = true
				}
				return stagedPrimaryBatch{}, tailErr
			}
			if group := c.checkpointGroup.Load(); group != nil && !c.deviceSilentStructuralLane() &&
				group.visibleTxn.Load() > group.certTxn.Load() {
				// The failed leaf build has not admitted frames or prepared a
				// conditional record. Let the owning group certify (or, for
				// WAL-backed groups, fold and publish checkpoint.roots for) the
				// preceding visible cut before this table mutates its topology.
				// Return the exact private sentinel so arbitrary structural or
				// storage errors remain terminal and cannot be mistaken for this
				// bounded retry.
				return stagedPrimaryBatch{}, errCheckpointGroupCertificationRequired
			}
			if splitErr := c.preparePrimaryBatchTopology(
				state, batch, splitKey,
			); splitErr != nil {
				// Admission keeps the buffered window's fold placeable, and the
				// fold drains published cuts itself. A topology transaction that
				// absorbs the overlay skips that fold, so published or buffered
				// frames can still hold the zones it needs: checkpoint them once.
				// A full manual committer can also refuse the structural
				// reservation before it owns any pages. Drain the preceding
				// cut through the same group fence. A joined abort failure
				// must never become a retryable queue refusal.
				if (splitErr == storeio.ErrCheckpointRequired || errors.Is(splitErr, storeio.ErrPageCachePinned)) &&
					!splitRelieved && c.primaryFoldReliefAvailableLocked() {
					splitRelieved = true
					// The checkpoint's own error (ErrCheckpointGroupPressure for a
					// group member) is returned bare, as at the exact-index
					// checkpoint below, so callers match it first.
					if err := c.checkpointBufferedLocked(); err != nil {
						return stagedPrimaryBatch{}, err
					}
					c.automaticCheckpoints.Add(1)
					continue
				}
				return stagedPrimaryBatch{}, errors.Join(buildErr, splitErr)
			}
			// Re-plan directly into the new range. Starting it with a
			// deferred parent would force a checkpoint at the next split.
			if !conditional && c.canSplitIndexedOverlay() && !c.overlay().hasPending() {
				c.absorbOverlayOnCOW = false
				c.absorbTouchedOnly = false
				if staged, handled, err := c.stagePrimaryBatchOrdinaryOverlayLocked(batch); handled {
					return staged, err
				}
			}
			if c.overlay().hasPending() {
				if c.canAbsorbTouchedOverlayIntoBatchCOW() {
					c.absorbOverlayOnCOW = true
					c.absorbTouchedOnly = true
				} else if c.canAbsorbAllOverlayIntoBatchCOW() {
					c.absorbOverlayOnCOW = true
				}
			}
			continue
		}
		if buildErr != nil {
			return stagedPrimaryBatch{}, buildErr
		}
		if !c.primaryBatchHasLiveLeaf() {
			return stagedPrimaryBatch{}, nil
		}
		if tailCandidate && c.primaryTailSplit != nil {
			staged, tailErr := c.preparePrimaryTailBatchUpdateLocked(
				state, generation,
			)
			if tailErr == nil {
				return staged, nil
			}
			if errors.Is(tailErr, ErrCheckpointGroupPressure) && c.deviceSilentStructuralLane() {
				if err := c.materializePrimaryParentsLocked(
					primaryMaterializationStructural,
				); err != nil {
					return stagedPrimaryBatch{}, err
				}
				continue
			}
			if errors.Is(tailErr, ErrCheckpointGroupPressure) {
				c.primaryTailFallbackOnce = true
			}
			return stagedPrimaryBatch{}, tailErr
		}
		if err := c.validatePrimaryUniqueBatch(); err != nil {
			return stagedPrimaryBatch{}, err
		}
		checkpointed, err := c.ensurePrimaryBatchCapacity(conditional)
		if err != nil {
			return stagedPrimaryBatch{}, err
		}
		if checkpointed {
			// A checkpoint advanced FileEnd, NextLogicalID, and every resident route;
			// discard this read-only plan and assign all overflow identities again.
			continue
		}
		c.batchPrimaryAdmitted = c.batchPrimaryAdmitted[:0]
		if err := c.admitPrimaryBatchOverflow(); err != nil {
			c.unadmitPrimaryBatchLeaves()
			return stagedPrimaryBatch{}, err
		}
		preparedExact, err := c.preparePrimaryBatchExact(state, generation)
		if errors.Is(err, errPrimaryBatchExactCheckpointRequired) {
			c.unadmitPrimaryBatchLeaves()
			if checkpointErr := c.checkpointBufferedLocked(); checkpointErr != nil {
				return stagedPrimaryBatch{}, checkpointErr
			}
			c.automaticCheckpoints.Add(1)
			lastErr = err
			continue
		}
		if err != nil {
			c.unadmitPrimaryBatchLeaves()
			return stagedPrimaryBatch{}, err
		}
		if err := c.admitPrimaryBatchLeaves(); err != nil {
			c.unwindPrimaryExactPrepared(&preparedExact)
			c.unadmitPrimaryBatchLeaves()
			return stagedPrimaryBatch{}, err
		}
		return stagedPrimaryBatch{
			state:         state,
			generation:    generation,
			preparedExact: preparedExact,
			live:          true,
		}, nil
	}
	if lastErr == nil {
		lastErr = ErrPrimaryLeafSplitRequired
	}
	return stagedPrimaryBatch{}, lastErr
}

func primaryBatchStageAttemptBudget(documents int) (int, bool) {
	constant := primaryStructuralRetryLimit + 8
	if documents < 0 || documents > (math.MaxInt-constant)/2 {
		return 0, false
	}
	return 2*documents + constant, true
}

// unwindStagedPrimaryBatch discards every dirty frame and exact-index record
// staged for a batch that will not publish. It is idempotent.
func (c *Table) unwindStagedPrimaryBatch(staged *stagedPrimaryBatch) {
	if staged == nil || !staged.live {
		return
	}
	if staged.preparedOverlay.live {
		c.overlay().abortBatch(&staged.preparedOverlay)
	}
	c.unwindPrimaryExactPrepared(&staged.preparedExact)
	c.unadmitPrimaryBatchLeaves()
	staged.live = false
}

// preparePrimaryBatchConditionalLocked appends one kind-4 conditional batch
// record for a previously staged batch. forceSync makes the append durable in
// place; multi-table commit always passes true so every supported lane
// fences before the decision record. An append may report failure after its
// complete checksummed body reached the page cache, and a sync failure may have
// made that body durable. Both poison with ErrCommitOutcomeUnknown: recovery can
// observe the prepare even though the transaction itself remains unresolved.
// Conditional staging has already reserved the exact kind-4 bytes before any
// frame admission. This phase therefore only rechecks that immutable plan and
// appends it; it must never checkpoint or grow after dirty frames have
// been admitted. The writer must already be held.
func (c *Table) preparePrimaryBatchConditionalLocked(
	staged *stagedPrimaryBatch,
	markerID [16]byte,
	markerEpoch, txnID uint64,
	forceSync bool,
) error {
	if staged == nil || !staged.live {
		return fmt.Errorf("%w: conditional prepare without staged batch", ErrClosed)
	}
	if failure := c.PersistenceError(); failure != nil {
		return failure
	}
	if !c.journalEnabled() || c.journalReplaying {
		return fmt.Errorf(
			"%w: conditional prepare requires an open recovery journal",
			ErrConditionalPrepareUnsupportedJournal,
		)
	}
	if c.redoOwned {
		// A redo-owned window recovers to its last checkpoint, which a
		// decision log resolving this prepare would not see.
		return fmt.Errorf("%w: redo-owned window open", ErrConditionalPrepareUnsupportedJournal)
	}
	if c.journalBypassed() {
		// The prepare record exists only for recovery to resolve against the
		// decision log, and nothing written while bypassed is recovered.
		return nil
	}
	plan, err := c.journal.PrepareConditionalBatch(c.batchJournalEntries)
	if err != nil {
		return err
	}
	if !c.journal.PreparedBatchFitsAllocated(plan) {
		return storeio.ErrRecoveryJournalFull
	}
	if _, err := c.journal.AppendPreparedConditionalBatch(
		staged.generation, markerID, markerEpoch, txnID,
		c.batchJournalEntries, plan,
	); err != nil {
		return c.poisonJournalCommitOutcomeUnknown(err)
	}
	if forceSync {
		if err := c.journal.Sync(c.journalPowerSafe); err != nil {
			return c.poisonJournalCommitOutcomeUnknown(err)
		}
	}
	c.journalAcks.Add(1)
	return nil
}

// preparePrimaryBatchExact stages the exact-index half of one batch.
// Slot-stable replacements (every existing PUT keeps its posting slot) emit
// the same O(touched terms) overlay records as a point mutation. Leaves that
// reassign slots still emit one absolute rebase group.
//
// The resident overlay is deliberately fixed-size. If the complete batch does
// not fit, discard its unreachable records and either checkpoint (when a
// live window already occupies the overlay) or build one fresh foreground
// epoch from the final images of all touched buckets. Publication stays
// atomic and no background or offline maintenance is required.
func (c *Table) preparePrimaryBatchExactLeaves(
	state *fileStoreState, generation uint64, freshMask uint64, allowCheckpointOnDiff bool,
) (prepared primaryExactPrepared, pressure, stablePressure, checkpointDiff bool, err error) {
	epoch := c.primaryEpoch
	if epoch == nil {
		return primaryExactPrepared{}, false, false, false, nil
	}
	prepared = primaryExactPrepared{
		active:         true,
		gen:            generation,
		termLinks:      c.exactTermLinkScratch[:0],
		tileLinks:      c.exactTileLinkScratch[:0],
		termRecordMark: epoch.termRecordN,
		tileRecordMark: epoch.tileRecordN,
	}
	bounds := storeio.CommonPrimaryLeafBounds{
		FileEnd:           c.batchPrimaryFileEnd,
		NextLogicalID:     c.batchPrimaryNextLogicalID,
		AllocationQuantum: state.root.PageSize,
	}
	for i := range c.batchPrimaryLeaves {
		leaf := &c.batchPrimaryLeaves[i]
		if leaf.skip {
			continue
		}
		if leaf.stableSlots {
			for mutationAt := leaf.mutationAt; mutationAt < leaf.mutationEnd; mutationAt++ {
				mutation := &c.batchPrimaryMutations[mutationAt]
				if !mutation.found {
					continue
				}
				var oldRaw []byte
				if mutation.capturedOldRaw {
					oldRaw = c.batchOldRawArena[mutation.oldRawOff : mutation.oldRawOff+mutation.oldRawLen]
				} else {
					resolved, found, resolveErr := c.resolvePrimaryGraph(
						c.overflowValueScratch[:0], state, mutation.key,
					)
					if resolveErr != nil {
						c.unwindPrimaryExactPrepared(&prepared)
						return primaryExactPrepared{}, false, false, false, resolveErr
					}
					if !found {
						c.unwindPrimaryExactPrepared(&prepared)
						return primaryExactPrepared{}, false, false, false, storeio.ErrPrimaryExactIndexCorrupt
					}
					c.overflowValueScratch = resolved
					oldRaw = resolved
				}
				ok, deltaErr := c.preparePrimaryExactDeltaRaw(
					epoch, &prepared, mutation.resident,
					oldRaw, mutation.value, mutation.remove, true,
					mutation.oldSlot, mutation.oldSlot, generation,
				)
				if deltaErr != nil {
					c.unwindPrimaryExactPrepared(&prepared)
					return primaryExactPrepared{}, false, false, false, deltaErr
				}
				if !ok {
					c.unwindPrimaryExactPrepared(&prepared)
					return primaryExactPrepared{}, true, true, false, nil
				}
			}
			continue
		}
		image := c.batchPrimaryLeafArena[leaf.imageOffset : leaf.imageOffset+leaf.imageLength]
		var ok, checkpoint bool
		if freshMask&(uint64(1)<<uint(i)) != 0 {
			ok, checkpoint, err = c.preparePrimaryExactNewBucket(
				epoch, &prepared, image, leaf.resident.Bucket, generation, bounds,
			)
		} else if len(leaf.basePage) != 0 {
			ok, checkpoint, err = c.preparePrimaryExactBucketDiff(
				epoch, &prepared, leaf.basePage, image,
				leaf.resident.Bucket, generation, bounds,
			)
		} else {
			ok, err = c.preparePrimaryExactRebase(
				epoch, &prepared, image, leaf.resident.Bucket,
				generation, bounds,
			)
		}
		if err != nil {
			c.unwindPrimaryExactPrepared(&prepared)
			return primaryExactPrepared{}, false, false, false, err
		}
		if !ok {
			c.unwindPrimaryExactPrepared(&prepared)
			return primaryExactPrepared{}, true, false, checkpoint && allowCheckpointOnDiff, nil
		}
	}
	return prepared, false, false, false, nil
}

func (c *Table) preparePrimaryBatchExact(
	state *fileStoreState, generation uint64,
) (primaryExactPrepared, error) {
	if c.primaryEpoch == nil {
		return primaryExactPrepared{}, nil
	}
	certifiedReplay := c.journalReplaying && c.primaryUniqueReplayValidated
	prepared, pressure, stablePressure, checkpointDiff, err :=
		c.preparePrimaryBatchExactLeaves(state, generation, 0, true)
	if err != nil {
		return primaryExactPrepared{}, err
	}
	if checkpointDiff {
		return primaryExactPrepared{}, errPrimaryBatchExactCheckpointRequired
	}
	if !pressure {
		return prepared, nil
	}
	if stablePressure && (certifiedReplay || !c.primaryEpoch.overlayEmpty()) {
		return primaryExactPrepared{}, errPrimaryBatchExactCheckpointRequired
	}
	bounds := storeio.CommonPrimaryLeafBounds{
		FileEnd:           c.batchPrimaryFileEnd,
		NextLogicalID:     c.batchPrimaryNextLogicalID,
		AllocationQuantum: state.root.PageSize,
	}
	c.primaryExactStructuralRebuilds.Add(1)
	c.resetStructuralExactLocked()
	defer c.resetStructuralExactLocked()
	for i := range c.batchPrimaryLeaves {
		leaf := &c.batchPrimaryLeaves[i]
		if leaf.skip {
			continue
		}
		image := c.batchPrimaryLeafArena[leaf.imageOffset : leaf.imageOffset+leaf.imageLength]
		if err := c.accumulateStructuralLeafLocked(
			leaf.resident.Bucket, image, bounds,
		); err != nil {
			return primaryExactPrepared{}, err
		}
	}
	return c.prepareStructuralExactLocked(generation)
}

// preparePrimaryBatchExactOverlayDeltas stages exact overlay records for a
// row-overlay batch. pressure asks the caller to fold the live overlay window
// and retry rather than rebuild from leaf images the overlay path never
// materialized.
func (c *Table) preparePrimaryBatchExactOverlayDeltas(
	generation uint64,
) (primaryExactPrepared, bool, error) {
	epoch := c.primaryEpoch
	if epoch == nil {
		return primaryExactPrepared{}, false, nil
	}
	prepared := primaryExactPrepared{
		active:         true,
		gen:            generation,
		termLinks:      c.exactTermLinkScratch[:0],
		tileLinks:      c.exactTileLinkScratch[:0],
		termRecordMark: epoch.termRecordN,
		tileRecordMark: epoch.tileRecordN,
	}
	for i := range c.batchPrimaryMutations {
		mutation := &c.batchPrimaryMutations[i]
		if mutation.remove && !mutation.found {
			continue
		}
		var oldRaw []byte
		if mutation.capturedOldRaw {
			oldRaw = c.batchOldRawArena[mutation.oldRawOff : mutation.oldRawOff+mutation.oldRawLen]
		}
		var newRaw []byte
		if !mutation.remove {
			newRaw = mutation.value
		}
		ok, deltaErr := c.preparePrimaryExactDeltaRaw(
			epoch, &prepared, mutation.resident,
			oldRaw, newRaw, mutation.remove, mutation.found,
			mutation.oldSlot, mutation.oldSlot, generation,
		)
		if deltaErr != nil {
			c.unwindPrimaryExactPrepared(&prepared)
			return primaryExactPrepared{}, false, deltaErr
		}
		if !ok {
			c.unwindPrimaryExactPrepared(&prepared)
			return primaryExactPrepared{}, true, nil
		}
	}
	return prepared, false, nil
}
