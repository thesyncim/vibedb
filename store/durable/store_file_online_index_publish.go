package durable

import (
	"errors"
	"slices"

	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/store"
)

func (c *Table) publishOnlineIndexLocked(
	owner indexDDLOwner,
	candidate normalizedFileStoreOptions,
	prepared *primaryExactPrepared,
	targetID uint32,
	drop *onlineIndexDrop,
	staging *onlineIndexStaging,
) (err error) {
	if err := owner.admitLocked(c); err != nil {
		return err
	}
	if c.closed {
		return ErrClosed
	}
	if drop != nil {
		if !drop.removes(c.options, candidate) {
			return store.ErrIndexNotFound
		}
		goto catalogChanges
	}
	if candidate.indexNameIDs != nil {
		added := false
		candidate.indexNameIDs.Iterate(func(name []byte, _ uint32) bool {
			if c.options.indexNameIDs == nil || !c.options.indexNameIDs.Has(name) {
				added = true
				return false
			}
			return true
		})
		if added {
			goto catalogAddsName
		}
	}
	// A tin declaration adds no exact alias; a new tin name is still a
	// catalog addition.
	for _, tin := range candidate.tinIndexes {
		known := false
		for _, existing := range c.options.tinIndexes {
			if existing.Name == tin.Name {
				known = true
				break
			}
		}
		if !known {
			goto catalogAddsName
		}
	}
	return store.ErrIndexExists

catalogAddsName:
catalogChanges:
	if err := owner.flushPendingForStructural(c); err != nil {
		return err
	}
	state := c.state.Load()
	generation := state.root.Generation + 1
	if generation == 0 || generation >= uint64(1)<<48 {
		return storeio.ErrGenerationOrder
	}
	if err := c.refreshReusableFor(
		state, c.options.maxTransactionPages, c.options.freeFoldLimit,
	); err != nil {
		return err
	}
	tx, err := c.beginWriteTransaction(
		c.options.maxTransactionPages,
		storeio.WriteTransactionOptions{
			StoreID: c.storeID, Generation: generation,
			PageSize: uint32(c.options.PageSize),
			FileEnd:  state.fileEnd, NextLogicalID: state.root.NextLogicalID,
			Reusable: c.reusable, ReuseJournal: c.reuseJournal,
			ReusableIndex:    &c.freeExtentIndex,
			ReusablePromoter: c.reusableExtentPromoter(),
		},
	)
	if err != nil {
		return err
	}
	abort := true
	retirementReserved := false
	defer func() {
		if abort {
			if retirementReserved {
				_ = c.reclaimer.CancelRetiredGeneration(
					state.root.Generation,
				)
			}
			err = errors.Join(err, tx.Abort())
		}
	}()
	c.retireScratch = c.retireScratch[:0]
	c.retireRefScratch = c.retireRefScratch[:0]

	if prepared != nil {
		if prepared.epoch == nil {
			return storeio.ErrInvalidWrite
		}
	} else {
		// Alias-only publication can reuse the current physical residents and
		// liveness; canonical physical IDs are unchanged when no new path vector
		// is introduced. A tin declaration names no exact target and the exact
		// set may be empty, so the target bound only applies when exact
		// indexes exist.
		if len(candidate.indexes) != 0 &&
			int(targetID) >= len(candidate.indexes) {
			return storeio.ErrInvalidWrite
		}
	}
	var exactRoot storeio.PageRef
	if drop != nil {
		exactRoot, err = c.stageDroppedExactRootLocked(
			tx, state, generation, candidate, drop,
		)
	} else {
		exactRoot, err = c.stageOnlineExactRootLocked(
			tx, state, generation, candidate, prepared, targetID,
		)
	}
	if err != nil {
		return err
	}
	catalogHead, err := c.stageOnlineCatalogLocked(
		tx, state, generation, candidate.pageCatalog,
	)
	if err != nil {
		return err
	}
	// The published index references the staged packs the closing fold kept;
	// the rest of the region, or a region no build owns, retires now.
	var targetLeaves []primaryExactLeaf
	if prepared != nil && drop == nil && int(targetID) < len(prepared.epoch.exact) {
		targetLeaves = prepared.epoch.exact[targetID].leaves
	}
	if err := c.retireStagingLeftoversLocked(state, staging, targetLeaves); err != nil {
		return err
	}
	// stageOnlineCatalogLocked has already retired the outgoing catalog run
	// into c.retireScratch and staged the replacement run at catalogHead.
	// Evaluate free-log fold protection and tail-trim floors against the
	// incoming catalog run while keeping the outgoing Generation/FileEnd/
	// NextLogicalID so retirement fences and on-disk segment bounds remain
	// anchored to the pre-commit state.
	freeLogState := *state
	freeLogState.root.PageCatalogHead = catalogHead
	freeLogState.root.PageCatalogBytes =
		uint32(candidate.pageCatalog.CanonicalSize())
	freeLogState.root.PageCatalogDigest = candidate.pageCatalog.Digest()
	freeLog, err := c.syncFreeLogFor(
		tx, &freeLogState, c.options.freeFoldLimit,
	)
	if err != nil {
		return err
	}
	nextState, nextInline, err := c.stagePrimaryState(
		tx, state, generation, state.root.PrimaryRoot,
		freeLog.head, freeLog.inline,
		state.root.DocumentCount,
	)
	if err != nil {
		return err
	}
	nextState.root.ExactIndexRoot = exactRoot
	nextState.root.PageCatalogHead = catalogHead
	nextState.root.PageCatalogBytes =
		uint32(candidate.pageCatalog.CanonicalSize())
	nextState.root.PageCatalogDigest = candidate.pageCatalog.Digest()
	nextState.root.IndexCount = uint32(len(candidate.indexes))
	nextState.root.IndexCatalogHash = candidate.indexCatalogHash
	nextState.root.StagingRegion = storeio.FreeExtent{}
	// The published catalog binds declared tin indexes. The root flag
	// must agree with the catalog or reopen rejects the generation as
	// corrupt, so dropping the last tin declaration clears it.
	if len(candidate.tinIndexes) != 0 {
		nextState.root.Options |= storeio.StateOptionTinIndexes
	} else {
		nextState.root.Options &^= storeio.StateOptionTinIndexes
	}
	clearsEpoch := drop != nil && drop.physical >= 0 && len(candidate.indexes) == 0
	if clearsEpoch && c.primaryEpoch != nil {
		c.primaryEpochRetired = slices.Grow(c.primaryEpochRetired, 1)
	}

	if prepared != nil {
		if c.primaryEpoch == nil && c.primaryEpochRetired == nil {
			// Match Open's warm epoch lifecycle shape for a table whose
			// first physical index is appearing now.
			c.primaryEpochRetired = make(
				[]retiredPrimaryExactEpoch, 0, 8,
			)
			c.primaryEpochPool = make([]*primaryExactEpoch, 0, primaryEpochPoolMaxSlabRetained)
		}
		if c.primaryEpoch != nil {
			// Keep the publish-gate epoch swap allocation-free even when a
			// long-lived snapshot delays recycling several DDL epochs.
			c.primaryEpochRetired = slices.Grow(c.primaryEpochRetired, 1)
		}
	}
	if err := c.reserveFileRetirements(); err != nil {
		return err
	}
	retirementReserved = true
	c.snapshotGate.Lock()
	c.beginReaderFence()
	retiring := !c.anyActiveReaders()
	absorbedStart := len(c.retirementAbsorbed)
	if retiring {
		absorbed := c.retirementAbsorbed
		var extracted []storeio.FreeExtent
		extracted, err = tx.PublishInlineRetiring(
			nextState.root, nextInline,
			c.retireRefScratch, c.retireScratch,
			c.neverDurableRetirementOutput(),
		)
		c.retirementAbsorbed = absorbed[:len(extracted)]
	} else {
		err = tx.PublishInline(nextState.root, nextInline)
	}
	if err != nil {
		clear(c.retirementAbsorbed[absorbedStart:])
		c.retirementAbsorbed =
			c.retirementAbsorbed[:absorbedStart]
		c.endReaderFence()
		c.snapshotGate.Unlock()
		return err
	}
	abort = false
	if prepared != nil {
		prepared.gen = generation
		prepared.epoch.baseGen = generation
	}
	// Only catalog-dependent fields change. Assigning the whole normalized
	// struct would needlessly race lock-free readers of frozen admission limits
	// such as MaxDocumentBytes; those fields are intentionally untouched.
	c.options.Options.Indexes = candidate.Options.Indexes
	c.options.tinIndexes = candidate.tinIndexes
	c.options.snapshotDefinitions = candidate.snapshotDefinitions
	c.options.maxTransactionBytes = candidate.maxTransactionBytes
	c.options.maxTransactionPhysicalBytes =
		candidate.maxTransactionPhysicalBytes
	c.options.singleDocumentTransactionPages =
		candidate.singleDocumentTransactionPages
	c.options.singleDocumentTransactionBytes =
		candidate.singleDocumentTransactionBytes
	c.options.pageCatalog = candidate.pageCatalog
	c.options.indexes = candidate.indexes
	c.options.indexNameIDs = candidate.indexNameIDs
	c.options.uniqueIndexIDs = candidate.uniqueIndexIDs
	c.options.indexCatalogHash = candidate.indexCatalogHash
	c.invalidateExactIndexPlanLocked()
	if clearsEpoch {
		// The last physical index is gone. A snapshot pinned below this
		// generation still resolves through the old epoch until the reclaim
		// floor passes it.
		if old := c.primaryEpoch; old != nil {
			c.primaryEpoch = nil
			c.primaryEpochRetired = append(c.primaryEpochRetired,
				retiredPrimaryExactEpoch{epoch: old, gen: generation})
		}
		c.primaryExactReady.Store(false)
	}
	if prepared != nil {
		c.installPrimaryExactResidentLocked(*prepared)
		c.primaryExactReady.Store(true)
		// Ownership moved to the installed/retired epoch graph. Leaving nil is
		// also how the caller distinguishes an early publication failure from a
		// post-commit durability error.
		prepared.epoch = nil
	}
	c.primaryRouter.Load().AdvanceGeneration(generation)
	c.pageValidator.update(nextState)
	c.declareSameRows(nextState.root.Generation)
	c.publishFileState(nextState)
	// publishFileState installs the indexed physical root and resets any former
	// packed suffix. The writers of the concurrent buffered lane do not maintain
	// indexes, so close it before a post-commit Flush can report an error. A
	// synchronous table keeps its cuts, and with them shared syncs.
	c.packedLogicalCutDisabled.Store(!c.syncPointCuts)
	if retiring {
		c.cache.MarkUnreachable(c.retireRefScratch)
		c.extractNeverDurableRetirements(absorbedStart)
	}
	c.endReaderFence()
	c.snapshotGate.Unlock()
	c.finalizeReusable()
	c.commitFreeLog(freeLog)
	c.inlineFree = nextInline
	if len(c.options.tinIndexes) != 0 && c.file != nil && c.file.Name() != "" {
		c.tinMu.Lock()
		needsPath := c.tinSidecarPath == ""
		c.tinMu.Unlock()
		if needsPath {
			c.setTinSidecarPath(tinSidecarPath(c.file.Name()))
		}
	}

	if owner.group != nil {
		// A WAL-backed member's catalog publication is an ordinary
		// device-silent generation: the next group checkpoint flushes it and
		// names it in checkpoint.roots. Until then the retired extents stay
		// fenced by effectiveRecoveryFloor, and a crash reopens the previous
		// catalog, where the replicated DDL builds the index again.
		c.primaryCheckpointBase = nextState
		return nil
	}
	if c.deferredCanonicalLane() {
		return c.flushPublishedPhysicalLocked()
	}
	return nil
}

// stageOnlineExactRootLocked performs a persistent-root update: every existing
// immutable exact leaf set and catalog remains referenced, only the newly built
// physical index receives cutter-produced leaves and a catalog, and aliases
// reuse the complete old root. This makes index creation write amplification
// proportional to the new index, independent of how many indexes the
// table already has.
func (c *Table) stageOnlineExactRootLocked(
	tx *storeio.WriteTransaction,
	state *fileStoreState,
	generation uint64,
	candidate normalizedFileStoreOptions,
	prepared *primaryExactPrepared,
	targetID uint32,
) (storeio.PageRef, error) {
	if prepared == nil {
		return state.root.ExactIndexRoot, nil
	}
	if int(targetID) >= len(candidate.indexes) ||
		prepared.epoch == nil ||
		len(prepared.epoch.exact) != len(candidate.indexes) {
		return storeio.PageRef{}, storeio.ErrInvalidWrite
	}

	var oldRoot storeio.PrimaryExactRootView
	if state.root.ExactIndexRoot != (storeio.PageRef{}) {
		lease, err := c.cache.Acquire(state.root.ExactIndexRoot)
		if err != nil {
			return storeio.PageRef{}, err
		}
		var openErr error
		oldRoot, openErr = storeio.OpenPrimaryExactRootPage(
			lease.Page(), state.root.ExactIndexRoot, c.primaryExactBounds(state),
		)
		lease.Release()
		if openErr != nil {
			return storeio.PageRef{}, openErr
		}
	}

	rootEntries := make(
		[]storeio.PrimaryExactRootEntry, len(candidate.indexes),
	)
	for candidateID, index := range candidate.indexes {
		if uint32(candidateID) == targetID {
			resident := &prepared.epoch.exact[candidateID]
			if !resident.present() {
				resident.catalog = resident.catalog[:0]
				continue
			}
			staged, err := stagePackedExactLeaves(
				tx, uint32(c.options.PageSize),
				uint32(c.options.MaxPageSize), uint32(candidateID),
				resident.leaves, nil, &c.exactPackEncoder,
				&c.exactPackWire,
			)
			if err != nil {
				return storeio.PageRef{}, err
			}
			catalogRef, pages, err := stagePrimaryExactCatalog(
				tx, uint32(c.options.PageSize),
				uint32(c.options.MaxPageSize), staged,
				resident.catalog[:0],
			)
			if err != nil {
				return storeio.PageRef{}, err
			}
			resident.catalog = pages
			rootEntries[candidateID] = storeio.PrimaryExactRootEntry{
				Catalog: catalogRef, LeafCount: uint32(len(staged)),
			}
			continue
		}

		oldID := exactIndexID(c.options.indexes, index)
		if oldID < 0 || oldID >= oldRoot.Len() {
			return storeio.PageRef{}, storeio.ErrPrimaryExactIndexCorrupt
		}
		entry, ok := oldRoot.Entry(uint32(oldID))
		if !ok {
			return storeio.PageRef{}, storeio.ErrPrimaryExactIndexCorrupt
		}
		rootEntries[candidateID] = entry
	}

	rootPage, err := tx.Allocate(
		storeio.PagePrimaryExactRoot, uint32(c.options.PageSize), 0,
	)
	if err != nil {
		return storeio.PageRef{}, err
	}
	if _, err := storeio.EncodePrimaryExactRootPage(
		rootPage.Bytes(), c.storeID, generation,
		rootPage.Ref().LogicalID, rootEntries,
	); err != nil {
		return storeio.PageRef{}, err
	}
	if err := rootPage.Stage(); err != nil {
		return storeio.PageRef{}, err
	}
	if state.root.ExactIndexRoot != (storeio.PageRef{}) {
		if err := c.appendPrimaryRetirement(
			state, state.root.ExactIndexRoot,
		); err != nil {
			return storeio.PageRef{}, err
		}
	}
	return rootPage.Ref(), nil
}

func (c *Table) stageOnlineCatalogLocked(
	tx *storeio.WriteTransaction,
	state *fileStoreState,
	generation uint64,
	catalog *storeio.CanonicalPageCatalog,
) (storeio.PageRef, error) {
	count, ok := catalog.SegmentCountFor(uint32(c.options.PageSize))
	if !ok {
		return storeio.PageRef{}, storeio.ErrInvalidWrite
	}
	if count == 0 {
		// Dropping the last definition leaves no catalog to stage.
		return storeio.PageRef{}, c.retireOnlineCatalogLocked(state)
	}
	// A one-page catalog can consume any best-fit free extent. Multi-page
	// catalogs are streamed as one contiguous run, so only that uncommon case
	// disables reuse before allocation.
	if count > 1 {
		tx.DisableReuse()
	}
	pages := make([]storeio.TransactionPage, count)
	for i := range pages {
		page, err := tx.Allocate(
			storeio.PageCatalogSegment,
			uint32(c.options.PageSize), 0,
		)
		if err != nil {
			return storeio.PageRef{}, err
		}
		pages[i] = page
	}
	layout, err := storeio.MutableStoreLayout(uint32(c.options.PageSize))
	if err != nil {
		return storeio.PageRef{}, err
	}
	bounds := storeio.PageCatalogBounds{
		StoreID: c.storeID, Generation: generation,
		PageSize: uint32(c.options.PageSize), DataStart: layout.DataStart,
		FileEnd: tx.FileEnd(), NextLogicalID: tx.NextLogicalID(),
		TotalBytes:     uint32(catalog.CanonicalSize()),
		ExpectedDigest: catalog.Digest(),
	}
	for i := range pages {
		var next storeio.PageRef
		if i+1 < len(pages) {
			next = pages[i+1].Ref()
		}
		if _, err := storeio.EncodePageCatalogSegment(
			pages[i].Bytes(),
			storeio.PageCatalogSegmentHeader{
				StoreID: c.storeID, Generation: generation,
				LogicalID: pages[i].Ref().LogicalID,
				Ordinal:   uint16(i), Next: next,
			},
			catalog, bounds,
		); err != nil {
			return storeio.PageRef{}, err
		}
		if err := pages[i].Stage(); err != nil {
			return storeio.PageRef{}, err
		}
	}
	if err := c.retireOnlineCatalogLocked(state); err != nil {
		return storeio.PageRef{}, err
	}
	return pages[0].Ref(), nil
}

// retireOnlineCatalogLocked retires the outgoing catalog run.
func (c *Table) retireOnlineCatalogLocked(state *fileStoreState) error {
	if state.root.PageCatalogHead == (storeio.PageRef{}) {
		return nil
	}
	oldCount, ok := c.options.pageCatalog.SegmentCountFor(
		uint32(c.options.PageSize),
	)
	if !ok {
		return storeio.ErrInvalidWrite
	}
	for i := 0; i < oldCount; i++ {
		ref := state.root.PageCatalogHead
		ref.Offset += uint64(i * c.options.PageSize)
		ref.LogicalID += uint64(i)
		if err := c.appendPrimaryRetirement(state, ref); err != nil {
			return err
		}
	}
	return nil
}
