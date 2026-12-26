package durable

import (
	"errors"
	"fmt"

	"github.com/thesyncim/vibedb/internal/storeio"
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

// putPrimaryTyped stores one row. Without mayFold it returns
// errPrimaryPutPressure where a table that splits its leaves in RAM would fold.
func (c *Table) putPrimaryTyped(
	key []byte,
	src []byte,
	typedCols []ExactTypedColumn,
	mayFold bool,
) (created bool, err error) {
	c.writer.Lock()
	var generation uint64
	var journalTarget uint64
	var canonicalCapacityEnsured bool
	defer func() {
		syncWait := generation != 0 && c.synchronous()
		// The buffered-journal lane deposited its redo record under the writer and
		// now shares one journal sync across concurrent callers: release the writer
		// first, then block on the group fence (phase 1 group commit).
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
	}()
	if len(typedCols) > 0 {
		sc := c.exactTermScratch()
		sc.pendingTyped = typedCols
		sc.pendingTypedActive = true
		defer func() {
			sc.pendingTyped = nil
			sc.pendingTypedActive = false
		}()
	}
	if ownerErr := c.rejectCheckpointGroupOwner(); ownerErr != nil {
		return false, ownerErr
	}
	if c.closed {
		return false, ErrClosed
	}
	if failure := c.PersistenceError(); failure != nil {
		return false, failure
	}
	if len(key) == 0 ||
		len(key) > c.options.MaxKeyBytes ||
		len(key) > storeio.CommonPrimaryLeafMaxKeyBytes {
		return false, ErrKeyTooLarge
	}
	if len(src) == 0 ||
		len(src) > c.options.MaxDocumentBytes {
		return false, ErrDocumentTooLarge
	}
	// Single-row planning expects one physical parent per bucket.
	if c.primaryTailSplit != nil {
		if err := c.materializePrimaryParentsLocked(primaryMaterializationBarrier); err != nil {
			return false, err
		}
	}
	// A schemaless primary Put needs the structural index for canonical VCS1
	// bytes anyway. Build it once here: BuildIndex validates the document, and
	// the canonical result then flows unchanged through overlay/COW, exact-index
	// maintenance, and recovery-journal admission. Schema tables retain
	// their existing Validate + option-aware BuildIndexOptions path; sharing that
	// index requires proving the schema's depth/hash options compatible with the
	// canonical builder and is deliberately outside this fast-path change.
	canonicalReady := c.options.Table.Schema == nil
	if canonicalReady {
		src, err = c.canonicalPrimaryMutationValue(src)
		if err != nil {
			return false, err
		}
	} else {
		if err := c.validatePrimarySchema(src); err != nil {
			return false, err
		}
	}
	if err := c.ensurePrimaryExactHydratedLocked(); err != nil {
		return false, err
	}
	if err := c.ensureOrdinaryBufferedRecoveryJournalLocked(); err != nil {
		return false, err
	}
retryAfterUnifiedFold:
	// The concurrent packed lane leaves state at the physical fold base. Any
	// exclusive/exceptional mutation must first turn that logical suffix into a
	// physical state so every mature path below can continue to use root fields
	// as its transaction base without learning a second metadata model.
	if c.packedLogicalCutPending() {
		if handled, inserted, err := c.mutateOnSyncCut(key, src, canonicalReady, false); handled || err != nil {
			return inserted, err
		}
		if !mayFold && c.canSplitIndexedOverlay() {
			return false, errPrimaryPutPressure
		}
		if err := c.materializePrimaryOverlayPressureLocked(); err != nil {
			return false, err
		}
		goto retryAfterUnifiedFold
	}
	state := c.state.Load()
	if state == nil || state.root.PrimaryRoot == (storeio.PageRef{}) {
		return false, ErrClosed
	}
	// key is borrowed for this call; everything that persists it (leaf frame,
	// recovery-journal record) copies it, so route/stage directly with no scratch.
	keyBytes := key
	resident, err := c.currentPrimaryResidentRoute(state, keyBytes)
	if err != nil {
		return false, err
	}
	if err := c.validatePrimaryUniquePutCurrent(
		keyBytes, src, resident,
	); err != nil {
		return false, err
	}
	// One sample steers both the capacity ensure and the lane selection below.
	// Sampling reader presence twice let a reader arrive or leave in between,
	// choosing the canonical lane without its capacity ensure and surfacing
	// ErrCheckpointRequired to the caller. canonicalFramePathEligible folds the
	// epoch table into its veto (anyActiveReaders), so an active point read
	// defers the canonical lane exactly as an active lease does; the sync
	// journal lane stays eligible regardless of readers.
	// A value past the inline budget stays on the canonical frame lane: it mints
	// its out-of-line overflow chain as volatile buffered-dirty frames, so unlike
	// the transactional path it writes no device bytes at Put and the checkpoint
	// folds the chain into the durable graph.
	canonicalPath := c.canonicalFramePathEligible()
	// The buffered-journal delta lane may publish an inline overlay record while
	// point readers are active: the record is immutable, reader-visible by
	// generation, and owns no volatile page frame. Only its exceptional COW
	// fallback needs canonicalFramePathEligible's reader/retirement veto.
	overlayPath := canonicalPath || state.root.IndexCount == 0 &&
		(c.bufferedJournalAckLane() || c.bufferedJournalDeltaLane())
	journalCheckpointed := false
	if canonicalPath {
		journalCheckpointed, err =
			c.ensureSyncJournalMutationRoomLocked(len(src))
		if err != nil {
			return false, err
		}
	}
	if canonicalPath && !c.primaryUnifiedSeen &&
		!canonicalCapacityEnsured {
		if err := c.ensureBufferedPrimaryMutationCapacity(
			resident, len(src),
		); err != nil {
			return false, err
		}
		canonicalCapacityEnsured = true
		journalCheckpointed = true
	}
	if journalCheckpointed {
		state = c.state.Load()
		if state == nil {
			return false, ErrClosed
		}
		resident, err = c.currentPrimaryResidentRoute(
			state, keyBytes,
		)
		if err != nil {
			return false, err
		}
	}
	if !overlayPath && c.overlay().hasPending() {
		if !mayFold && c.canSplitIndexedOverlay() {
			return false, errPrimaryPutPressure
		}
		if err := c.materializePrimaryOverlayPressureLocked(); err != nil {
			return false, err
		}
		goto retryAfterUnifiedFold
	}
	if overlayPath {
		router := c.primaryRouter.Load()
		leafLease, acquireErr :=
			router.AcquireLeaf(c.cache, resident)
		if acquireErr != nil {
			return false, acquireErr
		}
		handled, overlayCreated, pressure, overlayErr :=
			c.tryPrimaryUnifiedOverlayPut(
				state, resident, &leafLease, keyBytes, src,
				canonicalReady,
			)
		if overlayErr != nil {
			leafLease.Release()
			return false, overlayErr
		}
		if handled {
			leafLease.Release()
			created = overlayCreated
			ackGeneration := state.root.Generation + 1
			if c.buffered() {
				target, ackErr := c.journalDepositLocked(
					storeio.RecoveryRecordKindPut,
					ackGeneration, keyBytes, src,
				)
				if ackErr != nil {
					return false, ackErr
				}
				journalTarget = target
			}
			return created, nil
		}
		if pressure || c.overlay().hasPending() {
			leafLease.Release()
			if !mayFold && c.canSplitIndexedOverlay() {
				return false, errPrimaryPutPressure
			}
			if err := c.materializePrimaryOverlayPressureLocked(); err != nil {
				return false, err
			}
			goto retryAfterUnifiedFold
		}
		if !canonicalPath {
			leafLease.Release()
			goto transactionalPrimaryPut
		}
		// Overlay publication owns no page-cache dirty frame, pending-parent slot,
		// or volatile retirement, so it does not need the structural lane's
		// capacity reservation. Pay that reservation only after the VCS1 fast
		// path declines; the retry rebinds the route if the ensure checkpointed.
		if !canonicalCapacityEnsured {
			leafLease.Release()
			if err := c.ensureBufferedPrimaryMutationCapacity(
				resident, len(src),
			); err != nil {
				return false, err
			}
			canonicalCapacityEnsured = true
			goto retryAfterUnifiedFold
		}
		// Every VCS1 mutation has one byte contract. The inline overlay already
		// canonicalized its accepted value; values that reach this exceptional COW
		// path must do the same before exact-index deltas, journal records, and
		// leaf/overflow images observe them.
		if !canonicalReady {
			src, err = c.canonicalPrimaryMutationValue(src)
			if err != nil {
				leafLease.Release()
				return false, err
			}
			canonicalReady = true
		}
		leaf, workspaceErr := storeio.AdmittedPrimaryLeafForMutationWithScratch(
			leafLease.Page(), c.storeID, resident.Bucket,
			storeio.CommonPrimaryLeafBounds{
				FileEnd:           state.fileEnd,
				NextLogicalID:     state.root.NextLogicalID,
				AllocationQuantum: state.root.PageSize,
			},
			c.primaryLeafMutationScratch,
		)
		if workspaceErr != nil {
			leafLease.Release()
			if errors.Is(workspaceErr, storeio.ErrCommonPrimaryLeafFull) {
				return false, errPrimaryLeafCapacity
			}
			return false, workspaceErr
		}
		slot, _, _, found := leaf.LookupRawHashed(
			resident.Hash, keyBytes,
		)
		created = !found
		_, becameEmpty, filledEmpty, mutationErr :=
			c.cowBufferedPrimaryMutation(
				state, keyBytes, src, false, found, slot,
				resident, &leaf, leafLease.Page(),
			)
		leafLease.Release()
		if mutationErr != nil {
			// A split-required signal must leave the tablet's parents durable
			// before the caller acts on it: the split transaction (when routed)
			// or the caller's own retry both need real pages, not pending edits.
			if errors.Is(
				mutationErr, ErrPrimaryLeafSplitRequired,
			) && c.primaryPendingTablet(resident.Bucket) {
				mutationErr = errors.Join(
					mutationErr,
					c.checkpointBufferedLocked(),
				)
			}
			return false, mutationErr
		}
		if becameEmpty && router.MarkEmpty(resident) {
			c.primaryEmptyLeaves.Add(1)
		}
		if filledEmpty && router.ClearEmpty(resident) {
			c.removePrimaryEmptyLeaf()
		}
		ackGeneration := state.root.Generation + 1
		// The journal-backed sync lane already appended and synced this record
		// inside cowBufferedPrimaryMutation, before the frame was published, so
		// the outer generation stays zero and this ack never takes the retired
		// committer chain fence. Buffered-visible deposits its redo record here for
		// the shared group sync after the writer is released.
		if c.buffered() {
			target, ackErr := c.journalDepositLocked(
				storeio.RecoveryRecordKindPut, ackGeneration, keyBytes, src,
			)
			if ackErr != nil {
				return created, ackErr
			}
			journalTarget = target
		}
		return created, nil
	}

transactionalPrimaryPut:
	// The transactional lane acquires the rooted mutation path once below. Do
	// not expand the leaf here merely to repeat the same admission and lookup
	// after journal/capacity preparation.
	if !canonicalReady {
		src, err = c.canonicalPrimaryMutationValue(src)
		if err != nil {
			return false, err
		}
		canonicalReady = true
	}
	// The journal-backed sync lane appends this Put's full-value redo record inside
	// cowPrimaryMutation, at a point of no return where it can no longer force a
	// checkpoint. Fold and recycle a journal that cannot hold the record now, using
	// the real value length rather than the inline bound, so an out-of-line value's
	// large record is guaranteed to fit.
	if c.syncJournalLane() && !c.journalReplaying && !c.journal.Fits(len(keyBytes), len(src)) {
		if err := c.checkpointBufferedLocked(); err != nil {
			return false, err
		}
		c.automaticCheckpoints.Add(1)
		state = c.state.Load()
		if state == nil {
			return false, ErrClosed
		}
		resident, err = c.currentPrimaryResidentRoute(state, keyBytes)
		if err != nil {
			return false, err
		}
	}
	if c.deferredCanonicalLane() && len(c.primaryPendingParents) != 0 {
		if err := c.materializePrimaryParentsLocked(primaryMaterializationBarrier); err != nil {
			return false, err
		}
		state = c.state.Load()
		if state == nil {
			return false, ErrClosed
		}
		resident, err = c.currentPrimaryResidentRoute(
			state, keyBytes,
		)
		if err != nil {
			return false, err
		}
	}
	if err := c.ensureDirtyCapacityFor(
		c.options.singleDocumentTransactionPages,
		c.options.singleDocumentTransactionBytes,
	); err != nil {
		return false, err
	}
	var path filePrimaryMutationPath
	if err := c.acquirePrimaryMutationPath(
		&path, state, keyBytes, resident,
	); err != nil {
		if errors.Is(err, storeio.ErrCommonPrimaryLeafFull) {
			return false, errors.Join(ErrPrimaryLeafSplitRequired, err)
		}
		return false, err
	}
	slot, _, _, found := path.leaf.LookupRawHashed(
		path.leafRoute.Hash, keyBytes,
	)
	created = !found
	_, becameEmpty, filledEmpty, err :=
		c.cowPrimaryMutation(
			state, keyBytes, src, false, found, slot,
			resident, &path,
		)
	path.Release()
	if err != nil {
		return false, err
	}
	if becameEmpty && c.primaryRouter.Load().MarkEmpty(resident) {
		c.primaryEmptyLeaves.Add(1)
	}
	if filledEmpty && c.primaryRouter.Load().ClearEmpty(resident) {
		c.removePrimaryEmptyLeaf()
	}
	// A buffered-visible recovery-journal mutation can reach the transactional
	// path while a reader keeps the canonical-frame path fenced off. The
	// transaction has published the new generation, but buffered-visible does
	// not wait on the committer's root fence, so deposit the same post-publish
	// redo record used by the canonical path before acknowledging the caller.
	if c.buffered() {
		target, ackErr := c.journalDepositLocked(
			storeio.RecoveryRecordKindPut,
			state.root.Generation+1, keyBytes, src,
		)
		if ackErr != nil {
			return created, ackErr
		}
		journalTarget = target
	}
	// The journal-backed sync lane made this mutation durable with an append+sync
	// inside cowPrimaryMutation, so it never takes the committer root fence; the
	// outer generation stays zero. Async and buffered-with-reader publish through
	// the committer and record their applied generation here.
	if !c.syncJournalLane() {
		generation = state.root.Generation + 1
	}
	return created, nil
}

func (c *Table) deletePrimary(
	key []byte,
) (deleted bool, err error) {
	c.writer.Lock()
	var generation uint64
	var journalTarget uint64
	defer func() {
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
	}()
	if ownerErr := c.rejectCheckpointGroupOwner(); ownerErr != nil {
		return false, ownerErr
	}
	if c.closed {
		return false, ErrClosed
	}
	if failure := c.PersistenceError(); failure != nil {
		return false, failure
	}
	if err := c.settleUnheldLocked(); err != nil {
		return false, err
	}
	if len(key) == 0 ||
		len(key) > c.options.MaxKeyBytes ||
		len(key) > storeio.CommonPrimaryLeafMaxKeyBytes {
		return false, ErrKeyTooLarge
	}
	if err := c.ensurePrimaryExactHydratedLocked(); err != nil {
		return false, err
	}
	if err := c.ensureOrdinaryBufferedRecoveryJournalLocked(); err != nil {
		return false, err
	}
	// Single-row planning expects one physical parent per bucket.
	if c.primaryTailSplit != nil {
		if err := c.materializePrimaryParentsLocked(primaryMaterializationBarrier); err != nil {
			return false, err
		}
	}
retryAfterUnifiedDeleteFold:
	if c.packedLogicalCutPending() {
		if handled, deleted, err := c.mutateOnSyncCut(key, nil, false, true); handled || err != nil {
			return deleted, err
		}
		if err := c.materializePrimaryOverlayPressureLocked(); err != nil {
			return false, err
		}
		goto retryAfterUnifiedDeleteFold
	}
	state := c.state.Load()
	if state == nil || state.root.PrimaryRoot == (storeio.PageRef{}) {
		return false, nil
	}
	// key is borrowed for this call; stages that persist it copy it.
	keyBytes := key
	resident, err := c.currentPrimaryResidentRoute(state, keyBytes)
	if err != nil {
		return false, err
	}
	canonicalPath := c.canonicalFramePathEligible()
	overlayPath := canonicalPath || state.root.IndexCount == 0 &&
		(c.bufferedJournalAckLane() || c.bufferedJournalDeltaLane())
	if canonicalPath {
		checkpointed, roomErr := c.ensureSyncJournalMutationRoomLocked(0)
		if roomErr != nil {
			return false, roomErr
		}
		if checkpointed {
			state = c.state.Load()
			if state == nil {
				return false, ErrClosed
			}
			resident, err = c.currentPrimaryResidentRoute(state, keyBytes)
			if err != nil {
				return false, err
			}
		}
	}
	if overlayPath {
		router := c.primaryRouter.Load()
		leafLease, acquireErr :=
			router.AcquireLeaf(c.cache, resident)
		if acquireErr != nil {
			return false, acquireErr
		}
		handled, overlayDeleted, pressure, overlayErr :=
			c.tryPrimaryUnifiedOverlayDelete(
				state, resident, &leafLease, keyBytes,
			)
		leafLease.Release()
		if overlayErr != nil {
			return false, fmt.Errorf("delete unified overlay: %w", overlayErr)
		}
		if handled {
			if overlayDeleted && c.buffered() {
				target, ackErr := c.journalDepositLocked(
					storeio.RecoveryRecordKindDelete,
					state.root.Generation+1, keyBytes, nil,
				)
				if ackErr != nil {
					return true, ackErr
				}
				journalTarget = target
			}
			return overlayDeleted, nil
		}
		if pressure || c.overlay().hasPending() {
			if err := c.materializePrimaryOverlayPressureLocked(); err != nil {
				return false, fmt.Errorf(
					"materialize before unified delete: %w", err,
				)
			}
			goto retryAfterUnifiedDeleteFold
		}
	} else if c.overlay().hasPending() {
		if err := c.materializePrimaryOverlayPressureLocked(); err != nil {
			return false, err
		}
		goto retryAfterUnifiedDeleteFold
	}
	if canonicalPath {
		if err := c.ensureBufferedPrimaryMutationCapacity(
			resident, 0,
		); err != nil {
			return false, err
		}
		state = c.state.Load()
		if state == nil {
			return false, ErrClosed
		}
		resident, err = c.currentPrimaryResidentRoute(
			state, keyBytes,
		)
		if err != nil {
			return false, err
		}
		router := c.primaryRouter.Load()
		leafLease, acquireErr :=
			router.AcquireLeaf(c.cache, resident)
		if acquireErr != nil {
			return false, acquireErr
		}
		leaf, workspaceErr := storeio.AdmittedPrimaryLeafForMutationWithScratch(
			leafLease.Page(), c.storeID, resident.Bucket,
			storeio.CommonPrimaryLeafBounds{
				FileEnd:           state.fileEnd,
				NextLogicalID:     state.root.NextLogicalID,
				AllocationQuantum: state.root.PageSize,
			},
			c.primaryLeafMutationScratch,
		)
		if workspaceErr != nil {
			leafLease.Release()
			if errors.Is(workspaceErr, storeio.ErrCommonPrimaryLeafFull) {
				return false, errPrimaryLeafCapacity
			}
			return false, fmt.Errorf(
				"admit unified delete fallback: %w", workspaceErr,
			)
		}
		// A deleted out-of-line value's chain retires on the canonical lane too:
		// cowBufferedPrimaryMutation drops it if still volatile or defers it to the
		// checkpoint if the base already made it durable, so the delete never has to
		// leave the deferred lane for the transactional path.
		slot, _, _, found := leaf.LookupRawHashed(
			resident.Hash, keyBytes,
		)
		if !found {
			leafLease.Release()
			return false, nil
		}
		_, becameEmpty, _, mutationErr :=
			c.cowBufferedPrimaryMutation(
				state, keyBytes, nil, true, true, slot,
				resident, &leaf, leafLease.Page(),
			)
		leafLease.Release()
		if mutationErr != nil {
			if errors.Is(
				mutationErr, ErrPrimaryLeafSplitRequired,
			) && c.primaryPendingTablet(resident.Bucket) {
				mutationErr = errors.Join(
					mutationErr,
					c.checkpointBufferedLocked(),
				)
			}
			return false, mutationErr
		}
		if becameEmpty && router.MarkEmpty(resident) {
			c.primaryEmptyLeaves.Add(1)
		}
		ackGeneration := state.root.Generation + 1
		// The journal-backed sync lane journaled this delete before publish inside
		// cowBufferedPrimaryMutation, so the outer generation stays zero and it never
		// takes the retired chain fence. Buffered-visible deposits its redo record
		// here for the shared group sync after the writer is released.
		if c.buffered() {
			target, ackErr := c.journalDepositLocked(
				storeio.RecoveryRecordKindDelete, ackGeneration, keyBytes, nil,
			)
			if ackErr != nil {
				return true, ackErr
			}
			journalTarget = target
		}
		return true, nil
	}
	if c.deferredCanonicalLane() && len(c.primaryPendingParents) != 0 {
		if err := c.materializePrimaryParentsLocked(primaryMaterializationBarrier); err != nil {
			return false, fmt.Errorf(
				"materialize before transactional delete: %w", err,
			)
		}
		state = c.state.Load()
		if state == nil {
			return false, ErrClosed
		}
		resident, err = c.currentPrimaryResidentRoute(
			state, keyBytes,
		)
		if err != nil {
			return false, err
		}
	}
	var path filePrimaryMutationPath
	if err := c.acquirePrimaryMutationPath(
		&path, state, keyBytes, resident,
	); err != nil {
		if errors.Is(err, storeio.ErrCommonPrimaryLeafFull) {
			return false, errors.Join(ErrPrimaryLeafSplitRequired, err)
		}
		return false, fmt.Errorf("acquire transactional delete path: %w", err)
	}
	slot, _, _, found := path.leaf.LookupRawHashed(
		path.leafRoute.Hash, keyBytes,
	)
	if !found {
		path.Release()
		return false, nil
	}
	if err := c.ensureDirtyCapacityFor(
		c.options.singleDocumentTransactionPages,
		c.options.singleDocumentTransactionBytes,
	); err != nil {
		path.Release()
		return false, err
	}
	_, becameEmpty, _, err := c.cowPrimaryMutation(
		state, keyBytes, nil, true, true, slot,
		resident, &path,
	)
	path.Release()
	if err != nil {
		return false, fmt.Errorf("rewrite transactional delete leaf: %w", err)
	}
	if becameEmpty && c.primaryRouter.Load().MarkEmpty(resident) {
		c.primaryEmptyLeaves.Add(1)
	}
	// Match the buffered Put fallback above: a reader-forced transactional delete
	// still needs a post-publish redo record because buffered-visible never waits
	// for the committer's durable-root fence.
	if c.buffered() {
		target, ackErr := c.journalDepositLocked(
			storeio.RecoveryRecordKindDelete,
			state.root.Generation+1, keyBytes, nil,
		)
		if ackErr != nil {
			return true, ackErr
		}
		journalTarget = target
	}
	// The journal-backed sync lane made this delete durable inside
	// cowPrimaryMutation; the outer generation stays zero and never takes the
	// committer fence.
	if !c.syncJournalLane() {
		generation = state.root.Generation + 1
	}
	return true, nil
}
