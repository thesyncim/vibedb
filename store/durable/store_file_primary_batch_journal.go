package durable

import (
	"errors"
	"fmt"
	"math"

	"github.com/thesyncim/vibedb/pkg/storeio"
)

func (c *Table) stageMultiLeafLineageLocked(state *fileStoreState, splitKey []byte, buildErr error, generation uint64) (stagedPrimaryBatch, bool, error) {
	if errors.Is(buildErr, ErrPrimaryLeafSplitRequired) {
		staged, err := c.stageMultiLeafLineageSplitLocked(state, splitKey, state.root.Generation+1)
		return staged, true, err
	}
	if buildErr == nil {
		staged, err := c.stageMultiLeafLineageUpdateLocked(state, generation)
		return staged, true, err
	}
	return stagedPrimaryBatch{}, false, nil
}

func (c *Table) absorbPendingOverlayModeLocked() {
	if c.canAbsorbTouchedOverlayIntoBatchCOW() {
		c.absorbOverlayOnCOW = true
		c.absorbTouchedOnly = true
	} else if c.canAbsorbAllOverlayIntoBatchCOW() {
		c.absorbOverlayOnCOW = true
	}
}

func (c *Table) handleTailPressureLocked() error {
	if c.deviceSilentStructuralLane() {
		return c.materializePrimaryParentsLocked(primaryMaterializationStructural)
	}
	c.primaryTailFallbackOnce = true
	return ErrCheckpointGroupPressure
}

func (c *Table) tryStagePrimaryBatchOverlayPreludeLocked(batch *WriteBatch, conditional bool) (stagedPrimaryBatch, bool, error) {
	if c.isColumnar() || c.primaryTailSplit != nil {
		return stagedPrimaryBatch{}, false, nil
	}
	if conditional && c.checkpointGroup.Load() != nil {
		if staged, handled, err := c.stagePrimaryBatchUnifiedOverlayLocked(batch); handled {
			return staged, true, err
		}
		if staged, handled, err := c.stagePrimaryBatchConditionalOverlayLocked(batch); handled {
			return staged, true, err
		}
		return stagedPrimaryBatch{}, false, nil
	}
	if !conditional {
		if staged, handled, err := c.stagePrimaryBatchOrdinaryOverlayLocked(batch); handled {
			return staged, true, err
		}
		if retry, err := c.splitFullLeavesLocked(batch); err != nil {
			return stagedPrimaryBatch{}, true, err
		} else if retry {
			if staged, handled, err := c.stagePrimaryBatchOrdinaryOverlayLocked(batch); handled {
				return staged, true, err
			}
		}
	}
	return stagedPrimaryBatch{}, false, nil
}

func (c *Table) preparePrimaryBatchOverlayBeforeStageLocked(
	batch *WriteBatch, conditional bool,
) (suppressTailOnce bool, staged stagedPrimaryBatch, handled bool, err error) {
	if err := c.ensurePrimaryExactHydratedLocked(); err != nil {
		return false, stagedPrimaryBatch{}, true, err
	}
	if c.primaryTailSplit != nil && !conditional && !c.canSplitIndexedOverlay() {
		if err := c.materializePrimaryParentsLocked(primaryMaterializationBarrier); err != nil {
			return false, stagedPrimaryBatch{}, true, err
		}
	}
	suppressTailOnce = c.primaryTailFallbackOnce && c.primaryTailSplit == nil
	if suppressTailOnce {
		c.primaryTailFallbackOnce = false
	}
	if staged, handled, err := c.tryStagePrimaryBatchOverlayPreludeLocked(batch, conditional); handled {
		return suppressTailOnce, staged, true, err
	}
	c.absorbOverlayOnCOW, c.absorbTouchedOnly = false, false
	single := c.batchOverlayPlanned && len(c.batchPrimaryLeaves) == 1 &&
		c.canAbsorbOverlayIntoBatchCOW(c.batchPrimaryLeaves[0].resident.Bucket)
	touchedCOW := !single && c.canAbsorbTouchedOverlayIntoBatchCOW()
	if c.packedLogicalCutPending() {
		if !conditional && (single || touchedCOW) && c.useSyncPointCut() {
			if err := c.expandSyncCutLocked(); err != nil {
				return suppressTailOnce, stagedPrimaryBatch{}, true, err
			}
		} else if err := c.materializePrimaryParentsLocked(primaryMaterializationBarrier); err != nil {
			return suppressTailOnce, stagedPrimaryBatch{}, true, err
		}
	}
	if overlay := c.overlay(); overlay != nil && overlay.runs.count != 0 {
		if err := c.materializePrimaryParentsLocked(primaryMaterializationPressure); err != nil {
			return suppressTailOnce, stagedPrimaryBatch{}, true, err
		}
	}
	if c.overlay().hasPending() {
		if single {
			c.absorbOverlayOnCOW = true
		} else if touchedCOW {
			c.absorbOverlayOnCOW, c.absorbTouchedOnly = true, true
		} else if c.canAbsorbAllOverlayIntoBatchCOW() {
			c.absorbOverlayOnCOW = true
		} else {
			reason := primaryMaterializationBarrier
			if c.overlay().ramSplitActive.Load() {
				reason = primaryMaterializationPressure
			}
			if err := c.materializePrimaryParentsLocked(reason); err != nil {
				return suppressTailOnce, stagedPrimaryBatch{}, true, err
			}
		}
	}
	return suppressTailOnce, stagedPrimaryBatch{}, false, nil
}

func (c *Table) handlePrimaryBatchLeafSplitLocked(
	state *fileStoreState,
	batch *WriteBatch,
	splitKey []byte,
	buildErr error,
	conditional, tailCandidate bool,
	suppressTailOnce, splitRelieved *bool,
) (stagedPrimaryBatch, bool, error) {
	wasAbsorb, wasTouchedOnly := c.absorbOverlayOnCOW, c.absorbTouchedOnly
	c.absorbOverlayOnCOW, c.absorbTouchedOnly = false, false
	if wasAbsorb && !wasTouchedOnly && c.overlay().hasPending() && c.overlay().bucketCount.Load() > 1 {
		if err := c.materializePrimaryParentsLocked(primaryMaterializationBarrier); err != nil {
			return stagedPrimaryBatch{}, false, err
		}
		return stagedPrimaryBatch{}, true, nil
	}
	if tailCandidate {
		staged, tailErr := c.preparePrimaryTailBatchSplitLocked(state, state.root.Generation+1)
		if tailErr == nil {
			return staged, false, nil
		}
		if errors.Is(tailErr, ErrCheckpointGroupPressure) {
			if c.deviceSilentStructuralLane() {
				if c.primaryTailSplit != nil || len(c.primaryPendingParents) != 0 {
					if err := c.materializePrimaryParentsLocked(primaryMaterializationStructural); err != nil {
						return stagedPrimaryBatch{}, false, err
					}
				} else {
					*suppressTailOnce = true
				}
				return stagedPrimaryBatch{}, true, nil
			}
			if group := c.checkpointGroup.Load(); c.primaryTailSplit == nil &&
				len(c.primaryPendingParents) == 0 && group.foldedAtVisibleCut() {
				*suppressTailOnce = true
				return stagedPrimaryBatch{}, true, nil
			}
			c.primaryTailFallbackOnce = true
		}
		return stagedPrimaryBatch{}, false, tailErr
	}
	if group := c.checkpointGroup.Load(); group != nil && !c.deviceSilentStructuralLane() &&
		group.visibleTxn.Load() > group.certTxn.Load() {
		return stagedPrimaryBatch{}, false, errCheckpointGroupCertificationRequired
	}
	if splitErr := c.preparePrimaryBatchTopology(state, batch, splitKey); splitErr != nil {
		if (splitErr == storeio.ErrCheckpointRequired || errors.Is(splitErr, storeio.ErrPageCachePinned)) &&
			!*splitRelieved && c.primaryFoldReliefAvailableLocked() {
			*splitRelieved = true
			if err := c.checkpointPrimaryBatchLocked(); err != nil {
				return stagedPrimaryBatch{}, false, err
			}
			return stagedPrimaryBatch{}, true, nil
		}
		return stagedPrimaryBatch{}, false, errors.Join(buildErr, splitErr)
	}
	if !conditional && c.canSplitIndexedOverlay() && !c.overlay().hasPending() {
		c.absorbOverlayOnCOW, c.absorbTouchedOnly = false, false
		if staged, handled, err := c.stagePrimaryBatchOrdinaryOverlayLocked(batch); handled {
			return staged, false, err
		}
	}
	if c.overlay().hasPending() {
		c.absorbPendingOverlayModeLocked()
	}
	return stagedPrimaryBatch{}, true, nil
}

func (c *Table) finalizePrimaryBatchStageLocked(
	state *fileStoreState, generation uint64, conditional bool,
) (stagedPrimaryBatch, bool, error) {
	if err := c.validatePrimaryUniqueBatch(); err != nil {
		return stagedPrimaryBatch{}, false, err
	}
	checkpointed, err := c.ensurePrimaryBatchCapacity(conditional)
	if err != nil {
		return stagedPrimaryBatch{}, false, err
	}
	if checkpointed {
		return stagedPrimaryBatch{}, true, nil
	}
	c.batchPrimaryAdmitted = c.batchPrimaryAdmitted[:0]
	if err := c.admitPrimaryBatchOverflow(); err != nil {
		c.unadmitPrimaryBatchLeaves()
		return stagedPrimaryBatch{}, false, err
	}
	preparedExact, err := c.preparePrimaryBatchExact(state, generation)
	if errors.Is(err, errPrimaryBatchExactCheckpointRequired) {
		c.unadmitPrimaryBatchLeaves()
		if checkpointErr := c.checkpointPrimaryBatchLocked(); checkpointErr != nil {
			return stagedPrimaryBatch{}, false, checkpointErr
		}
		return stagedPrimaryBatch{}, true, err
	}
	if err != nil {
		c.unadmitPrimaryBatchLeaves()
		return stagedPrimaryBatch{}, false, err
	}
	if err := c.admitPrimaryBatchLeaves(); err != nil {
		c.unwindPrimaryExactPrepared(&preparedExact)
		c.unadmitPrimaryBatchLeaves()
		return stagedPrimaryBatch{}, false, err
	}
	return stagedPrimaryBatch{state: state, generation: generation, preparedExact: preparedExact, live: true}, false, nil
}

func (c *Table) stagePrimaryBatchForJournalLocked(
	batch *WriteBatch, conditional bool,
) (stagedPrimaryBatch, error) {
	suppressTailOnce, staged, handled, err := c.preparePrimaryBatchOverlayBeforeStageLocked(batch, conditional)
	if handled {
		return staged, err
	}
	budget, ok := primaryBatchStageAttemptBudget(len(batch.entries))
	if !ok {
		return stagedPrimaryBatch{}, ErrBatchTooLarge
	}
	var lastErr error
	splitRelieved := false
	for attempt := 0; attempt < budget; attempt++ {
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
		multiLeafTail := !conditional && !suppressTailOnce && !indexedTail && c.multiLeafLineageCandidate(state, conditional)
		if !conditional && !suppressTailOnce && !indexedTail && !multiLeafTail &&
			c.primaryTailSplit == nil && len(c.primaryPendingParents) > 1 &&
			c.canSplitIndexedOverlay() && !c.overlay().hasPending() &&
			len(c.batchPrimaryLeaves) == 1 && len(c.batchPrimaryMutations) > 0 {
			if err := c.materializePrimaryParentsLocked(primaryMaterializationBarrier); err != nil {
				return stagedPrimaryBatch{}, err
			}
			continue
		}
		if c.primaryTailSplit != nil && !conditional && !indexedTail && !multiLeafTail {
			return stagedPrimaryBatch{}, errIndexedTailRetry
		}
		if c.primaryTailSplit != nil && !tailCandidate && !indexedTail && !multiLeafTail {
			if err := c.handleTailPressureLocked(); err != nil {
				return stagedPrimaryBatch{}, err
			}
			continue
		}
		if !c.uniqueReplayed() {
			if err := c.validatePrimaryUniqueRecoveryBatch(c.batchJournalEntries); err != nil {
				return stagedPrimaryBatch{}, err
			}
		}
		leafCount := len(c.batchPrimaryLeaves)
		if leafCount == 0 {
			return stagedPrimaryBatch{}, nil
		}
		if !c.reservePrimaryParents(leafCount) {
			return stagedPrimaryBatch{}, ErrBatchTooLarge
		}
		splitKey, generation, buildErr := c.buildPrimaryBatchLeaves(state)
		if indexedTail && (errors.Is(buildErr, ErrPrimaryLeafSplitRequired) || buildErr == nil && c.primaryTailSplit != nil) {
			staged, tailErr := c.stageIndexedTail(state, buildErr != nil)
			if tailErr == errIndexedTailRetry && !suppressTailOnce {
				if c.primaryTailSplit != nil && c.multiLeafLineageCandidate(state, conditional) {
					if lin, ok, err := c.stageMultiLeafLineageLocked(state, splitKey, buildErr, generation); ok {
						return lin, err
					}
				}
				if errors.Is(buildErr, ErrPrimaryLeafSplitRequired) && c.canStartLineageFromSingleLeafSplit(state, conditional) {
					return c.stageMultiLeafLineageSplitLocked(state, splitKey, state.root.Generation+1)
				}
			}
			return staged, tailErr
		}
		if multiLeafTail {
			if lin, ok, err := c.stageMultiLeafLineageLocked(state, splitKey, buildErr, generation); ok {
				return lin, err
			}
		}
		if !suppressTailOnce && errors.Is(buildErr, ErrPrimaryLeafSplitRequired) &&
			c.canStartLineageFromSingleLeafSplit(state, conditional) {
			return c.stageMultiLeafLineageSplitLocked(state, splitKey, state.root.Generation+1)
		}
		if errors.Is(buildErr, ErrPrimaryLeafSplitRequired) {
			lastErr = buildErr
			staged, retry, err := c.handlePrimaryBatchLeafSplitLocked(
				state, batch, splitKey, buildErr, conditional, tailCandidate, &suppressTailOnce, &splitRelieved,
			)
			if retry {
				continue
			}
			return staged, err
		}
		if buildErr != nil {
			return stagedPrimaryBatch{}, buildErr
		}
		if !c.primaryBatchHasLiveLeaf() {
			return stagedPrimaryBatch{}, nil
		}
		if tailCandidate && c.primaryTailSplit != nil {
			staged, tailErr := c.preparePrimaryTailBatchUpdateLocked(state, generation)
			if tailErr == nil {
				return staged, nil
			}
			if errors.Is(tailErr, ErrCheckpointGroupPressure) {
				if err := c.handleTailPressureLocked(); err != nil {
					return stagedPrimaryBatch{}, tailErr
				}
				continue
			}
			return stagedPrimaryBatch{}, tailErr
		}
		staged, retry, err := c.finalizePrimaryBatchStageLocked(state, generation, conditional)
		if retry {
			if err != nil {
				lastErr = err
			}
			continue
		}
		return staged, err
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
func (c *Table) initPrimaryExactPrepared(
	epoch *primaryExactEpoch, generation uint64,
) primaryExactPrepared {
	return primaryExactPrepared{
		active:         true,
		gen:            generation,
		termLinks:      c.exactTermLinkScratch[:0],
		tileLinks:      c.exactTileLinkScratch[:0],
		termRecordMark: epoch.termRecordN,
		tileRecordMark: epoch.tileRecordN,
	}
}

func (c *Table) preparePrimaryBatchExactLeaves(
	state *fileStoreState, generation uint64, freshMask uint64, allowCheckpointOnDiff bool,
) (prepared primaryExactPrepared, pressure, stablePressure, checkpointDiff bool, err error) {
	epoch := c.primaryEpoch
	if epoch == nil {
		return primaryExactPrepared{}, false, false, false, nil
	}
	prepared = c.initPrimaryExactPrepared(epoch, generation)
	bounds := c.primaryBatchLeafBounds(state)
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
		image := c.primaryBatchLeafImage(leaf)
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
	bounds := c.primaryBatchLeafBounds(state)
	c.primaryExactStructuralRebuilds.Add(1)
	c.resetStructuralExactLocked()
	defer c.resetStructuralExactLocked()
	for i := range c.batchPrimaryLeaves {
		leaf := &c.batchPrimaryLeaves[i]
		if leaf.skip {
			continue
		}
		image := c.primaryBatchLeafImage(leaf)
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
	prepared := c.initPrimaryExactPrepared(epoch, generation)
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
