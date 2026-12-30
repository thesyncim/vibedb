package durable

import (
	"errors"
	"fmt"

	"github.com/thesyncim/vibedb/pkg/storeio"
)

// errPrimaryPutPressure reports that one Put needs overlay space. The
// batch lane can fold or split in RAM, so the caller retries there instead of
// writing every pending leaf to the file.
var errPrimaryPutPressure = errors.New("vibedb: primary overlay has no room for one put")

func (c *Table) putPrimary(
	key []byte,
	src []byte,
) (created bool, err error) {
	return c.putPrimaryTyped(key, src, nil, true)
}

func (c *Table) finishPrimaryMutationWait(generation, journalTarget uint64, err error) error {
	syncWait := generation != 0 && c.synchronous()
	groupWait := journalTarget != 0
	if syncWait || groupWait {
		c.durabilityWait.Add(1)
	}
	c.writer.Unlock()
	if syncWait {
		err = errors.Join(err, c.waitPublished(generation))
	} else if groupWait {
		err = errors.Join(err, c.journalGroupAwait(journalTarget))
	}
	if syncWait || groupWait {
		c.durabilityWait.Done()
	}
	return err
}

func (c *Table) materializeOrPressureLocked(mayFold bool, deleteWrap string) error {
	if !mayFold && c.splitsLeavesInMemory() {
		return errPrimaryPutPressure
	}
	if err := c.materializePrimaryOverlayPressureLocked(); err != nil {
		if deleteWrap != "" {
			return fmt.Errorf("%s: %w", deleteWrap, err)
		}
		return err
	}
	return nil
}

func (c *Table) depositPrimaryJournalIfBufferedLocked(
	recKind uint16, nextGen uint64, key, src []byte,
) (uint64, error) {
	if !c.buffered() {
		return 0, nil
	}
	return c.journalDepositLocked(recKind, nextGen, key, src)
}

func (c *Table) primaryMutationRouteAt(keyBytes []byte) (*fileStoreState, storeio.ResidentPrimaryRoute, error) {
	state := c.state.Load()
	if state == nil {
		return nil, storeio.ResidentPrimaryRoute{}, ErrClosed
	}
	resident, err := c.currentPrimaryResidentRoute(state, keyBytes)
	if err != nil {
		return nil, storeio.ResidentPrimaryRoute{}, err
	}
	return state, resident, nil
}

func (c *Table) putPrimaryTyped(
	key []byte,
	src []byte,
	typedCols []ExactTypedColumn,
	mayFold bool,
) (bool, error) {
	return c.mutatePrimary(key, src, typedCols, mayFold, false)
}

func (c *Table) deletePrimary(key []byte) (bool, error) {
	return c.mutatePrimary(key, nil, nil, true, true)
}

func (c *Table) preparePrimaryMutationLocked(
	key, src []byte, deleting bool,
) ([]byte, bool, uint16, error) {
	if ownerErr := c.rejectCheckpointGroupOwner(); ownerErr != nil {
		return nil, false, 0, ownerErr
	}
	if c.closed {
		return nil, false, 0, ErrClosed
	}
	if failure := c.PersistenceError(); failure != nil {
		return nil, false, 0, failure
	}
	if deleting {
		if err := c.settleUnheldLocked(); err != nil {
			return nil, false, 0, err
		}
	}
	if len(key) == 0 || len(key) > c.options.MaxKeyBytes || len(key) > storeio.CommonPrimaryLeafMaxKeyBytes {
		return nil, false, 0, ErrKeyTooLarge
	}
	if !deleting && (len(src) == 0 || len(src) > c.options.MaxDocumentBytes) {
		return nil, false, 0, ErrDocumentTooLarge
	}
	// Single-row planning expects one physical parent per bucket.
	if c.primaryTailSplit != nil {
		if err := c.materializePrimaryParentsLocked(primaryMaterializationBarrier); err != nil {
			return nil, false, 0, err
		}
	}
	canonicalReady := deleting || c.options.Table.Schema == nil
	if !deleting {
		var err error
		if canonicalReady {
			if src, err = c.canonicalPrimaryMutationValue(src); err != nil {
				return nil, false, 0, err
			}
		} else if err := c.validatePrimarySchema(src); err != nil {
			return nil, false, 0, err
		}
	}
	if err := c.ensurePrimaryExactHydratedLocked(); err != nil {
		return nil, false, 0, err
	}
	if err := c.ensureOrdinaryBufferedRecoveryJournalLocked(); err != nil {
		return nil, false, 0, err
	}
	recKind := storeio.RecoveryRecordKindPut
	if deleting {
		recKind = storeio.RecoveryRecordKindDelete
	}
	return src, canonicalReady, recKind, nil
}

type primaryOverlayOutcome uint8

const (
	primaryOverlayDone primaryOverlayOutcome = iota
	primaryOverlayRetry
	primaryOverlayFallThrough
)

func (c *Table) mutatePrimaryOverlayLocked(
	state *fileStoreState,
	resident storeio.ResidentPrimaryRoute,
	keyBytes, src []byte,
	canonicalReady, canonicalPath, mayFold, deleting bool,
	recKind uint16,
	canonicalCapacityEnsured *bool,
	journalTarget *uint64,
) (changed bool, outcome primaryOverlayOutcome, err error) {
	router := c.primaryRouter.Load()
	leafLease, acquireErr := router.AcquireLeaf(c.cache, resident)
	if acquireErr != nil {
		return false, primaryOverlayDone, acquireErr
	}
	var handled, opChanged, pressure bool
	var overlayErr error
	if deleting {
		handled, opChanged, pressure, overlayErr = c.tryPrimaryUnifiedOverlayDelete(state, resident, &leafLease, keyBytes)
	} else {
		handled, opChanged, pressure, overlayErr = c.tryPrimaryUnifiedOverlayPut(state, resident, &leafLease, keyBytes, src, canonicalReady)
	}
	if overlayErr != nil {
		leafLease.Release()
		if deleting {
			return false, primaryOverlayDone, fmt.Errorf("delete unified overlay: %w", overlayErr)
		}
		return false, primaryOverlayDone, overlayErr
	}
	if handled {
		leafLease.Release()
		if !deleting || opChanged {
			target, ackErr := c.depositPrimaryJournalIfBufferedLocked(recKind, state.root.Generation+1, keyBytes, src)
			if ackErr != nil {
				return opChanged, primaryOverlayDone, ackErr
			}
			*journalTarget = target
		}
		return opChanged, primaryOverlayDone, nil
	}
	if pressure || c.overlay().hasPending() {
		leafLease.Release()
		wrap := ""
		if deleting {
			wrap = "materialize before unified delete"
		}
		if err := c.materializeOrPressureLocked(mayFold, wrap); err != nil {
			return false, primaryOverlayDone, err
		}
		return false, primaryOverlayRetry, nil
	}
	if !canonicalPath {
		leafLease.Release()
		return false, primaryOverlayFallThrough, nil
	}
	if !*canonicalCapacityEnsured {
		leafLease.Release()
		need := len(src)
		if deleting {
			need = 0
		}
		if err := c.ensureBufferedPrimaryMutationCapacity(resident, need); err != nil {
			return false, primaryOverlayDone, err
		}
		*canonicalCapacityEnsured = true
		if !deleting {
			return false, primaryOverlayRetry, nil
		}
		if state, resident, err = c.primaryMutationRouteAt(keyBytes); err != nil {
			return false, primaryOverlayDone, err
		}
		router = c.primaryRouter.Load()
		if leafLease, acquireErr = router.AcquireLeaf(c.cache, resident); acquireErr != nil {
			return false, primaryOverlayDone, acquireErr
		}
	}
	if !canonicalReady {
		if src, err = c.canonicalPrimaryMutationValue(src); err != nil {
			leafLease.Release()
			return false, primaryOverlayDone, err
		}
	}
	leaf, ok := storeio.AdmittedCachedCompactPrimaryStripePage(leafLease.Header(), leafLease.Page(), c.storeID, resident.Bucket)
	if !ok || leaf.HasStamps() {
		leafLease.Release()
		workspaceErr := fmt.Errorf("%w: non-compact primary leaf", storeio.ErrCommonPrimaryLeafCorrupt)
		if ok {
			workspaceErr = fmt.Errorf("%w: %w: stamped stripe in a mutation workspace", storeio.ErrInvalidWrite, storeio.ErrPrimaryLeafStampUnsupported)
		}
		if deleting {
			return false, primaryOverlayDone, fmt.Errorf("admit unified delete fallback: %w", workspaceErr)
		}
		return false, primaryOverlayDone, workspaceErr
	}
	rank, found := leaf.FindKey(keyBytes)
	var slot uint8
	if found {
		slot, _ = leaf.PostingSlot(rank)
	}
	if deleting && !found {
		leafLease.Release()
		return false, primaryOverlayDone, nil
	}
	changed = deleting || !found
	_, becameEmpty, filledEmpty, mutationErr := c.cowBufferedPrimaryMutation(
		state, keyBytes, src, deleting, found, slot, resident, &leaf, leafLease.Page(),
	)
	leafLease.Release()
	if mutationErr != nil {
		if errors.Is(mutationErr, ErrPrimaryLeafSplitRequired) && c.primaryPendingTablet(resident.Bucket) {
			mutationErr = errors.Join(mutationErr, c.checkpointBufferedLocked())
		}
		return false, primaryOverlayDone, mutationErr
	}
	c.updatePrimaryEmptyLeafCount(router, resident, becameEmpty, !deleting && filledEmpty)
	target, ackErr := c.depositPrimaryJournalIfBufferedLocked(recKind, state.root.Generation+1, keyBytes, src)
	if ackErr != nil {
		return changed, primaryOverlayDone, ackErr
	}
	*journalTarget = target
	return changed, primaryOverlayDone, nil
}

func (c *Table) mutatePrimary(
	key []byte,
	src []byte,
	typedCols []ExactTypedColumn,
	mayFold bool,
	deleting bool,
) (changed bool, err error) {
	c.writer.Lock()
	var generation, journalTarget uint64
	var canonicalCapacityEnsured bool
	defer func() {
		err = c.finishPrimaryMutationWait(generation, journalTarget, err)
	}()
	if !deleting && len(typedCols) > 0 {
		sc := c.exactTermScratch()
		sc.SetPendingTyped(typedCols)
		defer sc.ClearPendingTyped()
	}
	src, canonicalReady, recKind, err := c.preparePrimaryMutationLocked(key, src, deleting)
	if err != nil {
		return false, err
	}
	for {
		if c.packedLogicalCutPending() {
			if handled, ok, err := c.mutateOnSyncCut(key, src, canonicalReady, deleting); handled || err != nil {
				return ok, err
			}
			if err := c.materializeOrPressureLocked(mayFold, ""); err != nil {
				return false, err
			}
			continue
		}
		state := c.state.Load()
		if state == nil || state.root.PrimaryRoot == (storeio.PageRef{}) {
			if deleting {
				return false, nil
			}
			return false, ErrClosed
		}
		resident, err := c.currentPrimaryResidentRoute(state, key)
		if err != nil {
			return false, err
		}
		if !deleting {
			if err := c.validatePrimaryUniquePutCurrent(key, src, resident); err != nil {
				return false, err
			}
		}
		canonicalPath := c.canonicalFramePathEligible()
		overlayPath := canonicalPath || state.root.IndexCount == 0 && (c.bufferedJournalAckLane() || c.bufferedJournalDeltaLane())
		journalCheckpointed := false
		if canonicalPath {
			if journalCheckpointed, err = c.ensureSyncJournalMutationRoomLocked(len(src)); err != nil {
				return false, err
			}
		}
		if !deleting && canonicalPath && !c.primaryUnifiedSeen && !canonicalCapacityEnsured {
			if err := c.ensureBufferedPrimaryMutationCapacity(resident, len(src)); err != nil {
				return false, err
			}
			canonicalCapacityEnsured, journalCheckpointed = true, true
		}
		if journalCheckpointed {
			if state, resident, err = c.primaryMutationRouteAt(key); err != nil {
				return false, err
			}
		}
		if !overlayPath && c.overlay().hasPending() {
			if err := c.materializeOrPressureLocked(mayFold, ""); err != nil {
				return false, err
			}
			continue
		}
		if overlayPath {
			changed, outcome, err := c.mutatePrimaryOverlayLocked(
				state, resident, key, src, canonicalReady, canonicalPath, mayFold, deleting,
				recKind, &canonicalCapacityEnsured, &journalTarget,
			)
			if outcome == primaryOverlayRetry {
				continue
			}
			if outcome == primaryOverlayDone {
				return changed, err
			}
		}
		return c.mutatePrimaryTransactionalLocked(
			state, resident, key, src, canonicalReady, deleting, recKind, &generation, &journalTarget,
		)
	}
}

func (c *Table) mutatePrimaryTransactionalLocked(
	state *fileStoreState,
	resident storeio.ResidentPrimaryRoute,
	keyBytes, src []byte,
	canonicalReady, deleting bool,
	recKind uint16,
	generation, journalTarget *uint64,
) (bool, error) {
	var err error
	if !canonicalReady {
		src, err = c.canonicalPrimaryMutationValue(src)
		if err != nil {
			return false, err
		}
	}
	if !deleting && c.syncJournalLane() && !c.journalReplaying && !c.journal.Fits(len(keyBytes), len(src)) {
		if err := c.checkpointBufferedLocked(); err != nil {
			return false, err
		}
		c.automaticCheckpoints.Add(1)
		state, resident, err = c.primaryMutationRouteAt(keyBytes)
		if err != nil {
			return false, err
		}
	}
	if c.deferredCanonicalLane() && len(c.primaryPendingParents) != 0 {
		if err := c.materializePrimaryParentsLocked(primaryMaterializationBarrier); err != nil {
			if deleting {
				return false, fmt.Errorf("materialize before transactional delete: %w", err)
			}
			return false, err
		}
		state, resident, err = c.primaryMutationRouteAt(keyBytes)
		if err != nil {
			return false, err
		}
	}
	if !deleting {
		if err := c.ensureDirtyCapacityFor(
			c.options.singleDocumentTransactionPages,
			c.options.singleDocumentTransactionBytes,
		); err != nil {
			return false, err
		}
	}
	var path filePrimaryMutationPath
	if err := c.acquirePrimaryMutationPath(&path, state, keyBytes, resident); err != nil {
		if errors.Is(err, storeio.ErrCommonPrimaryLeafFull) {
			return false, errors.Join(ErrPrimaryLeafSplitRequired, err)
		}
		if deleting {
			return false, fmt.Errorf("acquire transactional delete path: %w", err)
		}
		return false, err
	}
	rank, found := path.leaf.FindKey(keyBytes)
	var slot uint8
	if found {
		slot, _ = path.leaf.PostingSlot(rank)
	}
	if deleting && !found {
		path.Release()
		return false, nil
	}
	if deleting {
		if err := c.ensureDirtyCapacityFor(
			c.options.singleDocumentTransactionPages,
			c.options.singleDocumentTransactionBytes,
		); err != nil {
			path.Release()
			return false, err
		}
	}
	changed := deleting || !found
	_, becameEmpty, filledEmpty, err := c.cowPrimaryMutation(
		state, keyBytes, src, deleting, found, slot, resident, &path,
	)
	path.Release()
	if err != nil {
		if deleting {
			return false, fmt.Errorf("rewrite transactional delete leaf: %w", err)
		}
		return false, err
	}
	c.updatePrimaryEmptyLeafCount(c.primaryRouter.Load(), resident, becameEmpty, !deleting && filledEmpty)
	target, ackErr := c.depositPrimaryJournalIfBufferedLocked(
		recKind, state.root.Generation+1, keyBytes, src,
	)
	if ackErr != nil {
		return changed, ackErr
	}
	*journalTarget = target
	if !c.syncJournalLane() {
		*generation = state.root.Generation + 1
	}
	return changed, nil
}

func (c *Table) updatePrimaryEmptyLeafCount(
	router *storeio.ResidentPrimaryRouter,
	resident storeio.ResidentPrimaryRoute,
	becameEmpty, filledEmpty bool,
) {
	if becameEmpty && router.MarkEmpty(resident) {
		c.primaryEmptyLeaves.Add(1)
	}
	if filledEmpty && router.ClearEmpty(resident) {
		c.removePrimaryEmptyLeaf()
	}
}
