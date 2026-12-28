package durable

import (
	"errors"
	"fmt"
	"time"

	"github.com/thesyncim/vibedb/internal/storeio"
)

// commitPrimaryStructural runs one bounded structural transaction: it stages the
// caller's new leaves, rebuilds the tablet's anchor pages/locator/root from
// finalLeaves, rewrites the catalog path and state root, retires predecessors,
// publishes one generation, and installs a bounded resident-router path copy.
func (c *Table) commitPrimaryStructural(
	state *fileStoreState,
	path *filePrimaryMutationPath,
	kind primaryStructuralKind,
	stage structuralLeafStager,
) error {
	return c.commitPrimaryStructuralWithCountDelta(state, path, kind, 0, nil, nil, nil, stage)
}

// commitPrimaryStructuralPart runs the same transaction as one part of a
// checkpoint. base is the last checkpoint state.
func (c *Table) commitPrimaryStructuralPart(
	base *fileStoreState, path *filePrimaryMutationPath, part *structuralPart, stage structuralLeafStager,
) error {
	return c.commitPrimaryStructuralWithCountDelta(base, path, structuralSplit, 0, nil, nil, part, stage)
}

// A synced journal publishes the new root and router under one snapshot
// gate. A lease older than a complete tablet replacement cannot reference
// its fresh cells. Other tablets can still share cells with that snapshot.
// This proof never permits page retirement. Recheck under the reader fence.
func (c *Table) columnarRoutesPrivate(tablet uint32) bool {
	if !c.syncJournalLane() || c.anyActiveReadEpochs() {
		return false
	}
	since := c.primaryRouter.Load().TabletPrivateSince(tablet)
	return since != 0 && !c.leases.AnyAtOrAfter(since)
}

// A previous router stopped being visible when the current router was
// installed. Only leases older than that installation can retain it. Direct
// reads can have an unconfirmed pin, so any active epoch vetoes rotation.
func (c *Table) previousColumnarRouter(tablet uint32) *storeio.ResidentPrimaryRouter {
	current := c.primaryRouter.Load()
	previous := current.PreviousTabletRouter(tablet)
	if previous == nil || c.anyActiveReadEpochs() || c.leases.Minimum(current.Generation()) < current.TabletPrivateSince(tablet) {
		return nil
	}
	return previous
}

func (c *Table) commitPrimaryStructuralWithCountDelta(
	state *fileStoreState,
	path *filePrimaryMutationPath,
	kind primaryStructuralKind,
	docCountDelta int64,
	routerScratch []byte,
	edits *columnarStage,
	part *structuralPart,
	stage structuralLeafStager,
) (err error) {
	silent := c.deviceSilentStructuralLane()
	if !silent {
		if err := c.checkpointGroupPhysicalFence(); err != nil {
			return err
		}
	}
	if err := c.settleHeldLocked(); err != nil {
		return err
	}
	start := time.Now()
	generation := state.root.Generation + 1
	if generation == 0 || generation >= uint64(1)<<48 {
		return storeio.ErrGenerationOrder
	}
	tabletID := path.tabletID()
	tx, err := c.beginStructuralWrite(state, generation)
	if err != nil {
		return err
	}
	abort := true
	retirementReserved := false
	defer func() {
		if abort {
			if retirementReserved {
				err = errors.Join(err, c.reclaimer.CancelRetiredGeneration(state.root.Generation))
			}
			err = errors.Join(err, tx.Abort())
		}
	}()
	c.retireScratch = c.retireScratch[:0]
	c.retireRefScratch = c.retireRefScratch[:0]
	c.structuralCountDelta = 0
	c.resetStructuralExactLocked()
	defer c.resetStructuralExactLocked()

	finalLeaves, retiredLeaves, localized, err := stage(tx)
	if err != nil {
		return err
	}
	r := structuralRouting{table: c, tx: tx, state: state, tabletID: tabletID,
		generation: generation, leaves: finalLeaves}
	if localized != nil {
		r.macro = localized.macro
		if r.macro == nil {
			r.local = localized
		}
	}
	if err := r.stage(path, edits, routerScratch, retiredLeaves, part); err != nil {
		return err
	}

	// Rebuild the affected exact-index postings from the leaves this transaction
	// re-encoded (captured in encodeStructuralLeaf) and the buckets it removed,
	// and stage them as durable pages in this same transaction so the postings
	// and the rearranged tablet publish in one atomic generation.
	var preparedExact primaryExactPrepared
	if part == nil {
		if preparedExact, err = c.prepareStructuralExactLocked(generation); err != nil {
			return err
		}
	}
	var exactRoot storeio.PageRef
	if preparedExact.active {
		exactRoot, err = c.stagePrimaryExactPagesLocked(
			tx, state, generation, preparedExact.epoch.exact,
		)
		if err != nil {
			return err
		}
	}

	freeLog, err := c.syncFreeLogFor(tx, state, c.options.freeFoldLimit)
	if err != nil {
		return fmt.Errorf(
			"vibedb: persist structural reusable extents: %w", err,
		)
	}
	docCountDelta += c.structuralCountDelta
	c.structuralCountDelta = 0
	value, partCut, err := r.prepareState(freeLog, docCountDelta, part, preparedExact.active, exactRoot)
	if err != nil {
		return err
	}
	nextInline := *freeLog.inline
	if err := c.reserveFileRetirements(); err != nil {
		return fmt.Errorf(
			"vibedb: reserve structural retirements: %w", err,
		)
	}
	retirementReserved = true

	c.snapshotGate.Lock()
	c.beginReaderFence()
	retiring := !c.anyActiveReaders()
	if err := r.recheck(retiring); err != nil {
		c.endReaderFence()
		c.snapshotGate.Unlock()
		return err
	}
	absorbedStart := len(c.retirementAbsorbed)
	if err := c.publishPrimaryMutationInline(tx, value.root, nextInline, retiring); err != nil {
		c.endReaderFence()
		c.snapshotGate.Unlock()
		return err
	}
	abort = false
	c.installPrimaryExactResidentLocked(preparedExact)
	nextState := r.install(edits, value, part, partCut, kind, docCountDelta, retiring)
	if retiring {
		c.cache.MarkUnreachable(c.retireRefScratch)
		c.extractNeverDurableRetirements(absorbedStart)
	}
	c.endReaderFence()
	c.snapshotGate.Unlock()
	// A reader may still need the old version on disk. Drop only clean,
	// unpinned cache entries after opening the gate. The retirement queue
	// continues protecting the physical extents until the last reader exits.
	if !retiring && edits != nil && c.syncJournalLane() && c.checkpointGroup.Load() == nil {
		// The writer's path still pins the superseded leaf and its parents.
		// All borrowed routes have been consumed. Other leases remain intact.
		path.Release()
		// Reusing the router already proved no lease holds this root.
		c.trimColumnarFrames(!r.reuse && c.leases.Pins(state.retentionGeneration()))
	}
	c.finalizeReusable()
	c.commitFreeLog(freeLog)
	c.inlineFree = nextInline
	r.account(path, kind)
	c.recordStructuralLatency(kind, start)
	if part != nil {
		return nil // The caller flushes.
	}
	return c.finishStructuralCommit(nextState, kind, silent)
}

func (c *Table) beginStructuralWrite(state *fileStoreState, generation uint64) (*storeio.WriteTransaction, error) {
	txBase := state
	txFileEnd := state.fileEnd
	txNextLogicalID := state.root.NextLogicalID
	// Memory-only leaves extend the visible file end past the last byte written.
	// Allocating from the visible end would publish a root whose file end names
	// space no write ever reaches, and that root is rejected at the next open.
	if c.absorbOverlayStructuralPendingParent {
		if base := c.primaryCheckpointBaseState(); base != nil {
			txBase = base
			txFileEnd = base.fileEnd
		}
	}
	if err := c.refreshReusableFor(
		txBase, c.options.maxTransactionPages, c.options.freeFoldLimit,
	); err != nil {
		return nil, err
	}
	return c.beginWriteTransaction(
		c.options.maxTransactionPages,
		storeio.WriteTransactionOptions{
			StoreID: c.storeID, Generation: generation,
			PageSize:         uint32(c.options.PageSize),
			FileEnd:          txFileEnd,
			NextLogicalID:    txNextLogicalID,
			Reusable:         c.reusable,
			ReuseJournal:     c.reuseJournal,
			ReusableIndex:    &c.freeExtentIndex,
			ReusablePromoter: c.reusableExtentPromoter(),
		},
	)
}

// A structural part stores the row count in its leaves while readers
// keep the count and generation of the logical cut.
func (r *structuralRouting) prepareState(freeLog freeLogCommit, docCountDelta int64, part *structuralPart, exactActive bool, exactRoot storeio.PageRef) (value fileStoreState, partCut uint64, err error) {
	c, tx, state, generation := r.table, r.tx, r.state, r.generation
	nextDocCount := state.root.DocumentCount
	if docCountDelta > 0 {
		nextDocCount += uint64(docCountDelta)
	} else if docCountDelta < 0 {
		dec := uint64(-docCountDelta)
		if dec > nextDocCount {
			nextDocCount = 0
		} else {
			nextDocCount -= dec
		}
	}
	value, err = c.primaryStateValue(
		tx, state, generation, r.catalog.root,
		freeLog.head, freeLog.inline,
		nextDocCount,
	)
	if err != nil {
		return fileStoreState{}, 0, err
	}
	if exactActive {
		value.root.ExactIndexRoot = exactRoot
	}

	if part != nil {
		value.root.DocumentCount = part.storedRows
		value.root.Options |= storeio.StateOptionPartialFold
		var ok bool
		if partCut, ok = packFileLogicalCut(part.visible.Generation, 0); !ok || generation > part.visible.Generation {
			return fileStoreState{}, 0, storeio.ErrGenerationOrder
		}
	}
	return value, partCut, nil
}

func (r *structuralRouting) recheck(retiring bool) error {
	c, tabletID := r.table, r.tabletID
	// A reader may have acquired the previous root during staging.
	if (r.reuse && !retiring && !c.columnarRoutesPrivate(tabletID)) || (r.rotate && c.previousColumnarRouter(tabletID) != r.nextRouter) {
		r.rotate = false
		r.reuse = false
		return r.replaceTablets()
	}
	return nil
}

func (r *structuralRouting) install(edits *columnarStage, value fileStoreState, part *structuralPart, partCut uint64, kind primaryStructuralKind, docCountDelta int64, retiring bool) *fileStoreState {
	c, generation := r.table, r.generation
	if c.absorbOverlayStructuralPendingParent {
		c.primaryPendingParents = c.primaryPendingParents[:0]
		c.primaryPendingParentsNonEmpty.Store(false)
		c.retirePrimaryVolatileRefLocked(c.absorbOverlayStructuralVolatile)
		c.absorbOverlayStructuralPendingParent = false
		c.absorbOverlayStructuralVolatile = storeio.PageRef{}
	}
	if c.absorbOverlayOnStructural {
		if c.absorbOverlayStructuralSingle {
			c.overlay().markBucketFolded(c.absorbOverlayStructuralBucket, generation)
			c.absorbOverlayStructuralSingle = false
			c.absorbOverlayStructuralBucket = 0
		} else {
			c.foldOverlayLocked(generation, !retiring)
		}
		c.absorbOverlayOnStructural = false
	}
	var nextState *fileStoreState
	if part != nil {
		root := value.root
		root.DocumentCount = part.visible.DocumentCount
		nextState = c.nextFileState(root, value.fileEnd, value.freeHead)
	} else if edits != nil && c.synchronous() && c.checkpointGroup.Load() == nil {
		c.visibilityMu.Lock()
		nextState = c.columnarStateLocked(value, retiring)
		c.visibilityMu.Unlock()
	} else {
		nextState = c.nextFileState(value.root, value.fileEnd, value.freeHead)
	}
	if part != nil {
		c.publishStructuralPart(nextState, part, partCut)
	} else {
		c.pageValidator.update(nextState)
		if r.reuse || r.rotate {
			r.updates.Publish()
		}
		if r.nextRouter != nil {
			if r.stable && c.syncJournalLane() {
				r.nextRouter.RotateTabletRouter(c.primaryRouter.Load(), r.tabletID)
			}
			c.primaryRouter.Store(r.nextRouter)
		}
		if kind != structuralIngest && edits == nil && docCountDelta == 0 {
			c.declareSameRows(generation)
		}
		c.publishFileState(nextState)
	}
	return nextState
}

func (r *structuralRouting) account(path *filePrimaryMutationPath, kind primaryStructuralKind) {
	c := r.table
	c.primaryStructuralRoutingStaged.Add(r.staged)
	c.primaryStructuralRoutingRetired.Add(r.retired)

	if r.macro != nil {
		c.primaryNextTabletID = r.macro.tabletID + 1
	}
	if r.catalog.allocatedLeaves != 0 {
		c.primaryNextCatalogLeafID += r.catalog.allocatedLeaves
		c.primaryCatalogLeafSplits.Add(uint64(r.catalog.allocatedLeaves))
	}
	if r.catalog.allocatedBranches != 0 {
		c.primaryNextCatalogBranchID += r.catalog.allocatedBranches
		c.primaryCatalogBranchSplits.Add(uint64(r.catalog.allocatedBranches))
	}
	if kind == structuralSplit && r.local == nil && !path.directLeaf {
		c.primaryTabletRoutingRebuilds.Add(1)
	}
}

func (c *Table) finishStructuralCommit(nextState *fileStoreState, kind primaryStructuralKind, silent bool) error {

	// A deferred-canonical structural transaction is a checkpoint, not a volatile
	// edit. Ordinary deferred-canonical mutations copy-on-write into memory-only
	// virtual extents and defer every real retirement to the next materialize; a
	// structural transaction instead allocates and retires REAL durable-graph pages
	// (anchors, locator, tablet root, catalog path, and the primary root). If it
	// only PublishInline'd like an ordinary put, durableState — the crash-recovery
	// baseline — would stay behind still referencing the pages this transaction
	// just retired, and the next materialize would load that stale base and retire
	// its root a second time (the "overlapping retired extent" defect); the
	// following structural transaction, re-planning against that stale durable
	// root, would also stage a tablet root the fresh bounds reject ("cacheable
	// tablet-root identity"). Flushing here advances durableState past the
	// structural generation so its retirements are durably superseded and never
	// re-collected. This holds for both deferred-canonical lanes: buffered-visible
	// and the journal-backed synchronous lane both run the committer in
	// manual-checkpoint mode and both publish structural pages inline, so both must
	// force the durable root forward here — the sync lane's journal makes each
	// mutation durable but does not by itself advance the recovered root. Structural
	// transactions are amortized rare (one per full/empty leaf), so this device
	// flush is not on the steady-state mutation path.
	if silent || c.runsFlushing {
		// The structural generation is published but not durable. Record it as
		// the checkpoint base, exactly as a device-silent materialize does, so
		// the next materialize derives from this cut (its FileEnd, its root and
		// its retirement generation) rather than from the stale durableState.
		// Every extent retired here stays fenced by effectiveRecoveryFloor
		// until a later durable root no longer names it.
		c.primaryCheckpointBase = nextState
		return nil
	}
	// Sorted ingest inside a redo-owned window is the exception: it publishes
	// only structural generations, no ordinary mutation runs between them,
	// and IngestSorted flushes the last one before it returns. The caller's
	// redo log covers a crash before that flush.
	if c.deferredCanonicalLane() && !(kind == structuralIngest && c.ingestDeferFlush) {
		return c.flushPublishedPhysicalLocked()
	}
	return nil
}

// Keep a small window of replaced pages warm for the newest snapshot.
// Intermediate writes still shed clean frames immediately. Older snapshots
// can reload from disk under the normal extent retirement rules.
func (c *Table) trimColumnarFrames(keepPrevious bool) {
	durable := c.committer.DurableGeneration()
	var keep []storeio.PageRef
	if pub := c.columnarCuts.Load(); pub != nil && keepPrevious {
		for i, ref := range pub.retained {
			if ref.Generation == 0 {
				break
			}
			c.cache.Invalidate(ref)
			pub.retained[i] = storeio.PageRef{}
		}
		keep = pub.retained[:0]
	}
	for _, ref := range c.retireRefScratch {
		if ref.Generation > durable {
			continue
		}
		if len(keep) < cap(keep) {
			keep = append(keep, ref)
			continue
		}
		c.cache.Invalidate(ref)
	}
}
