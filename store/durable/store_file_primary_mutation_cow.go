package durable

import (
	"errors"
	"fmt"
	"math"

	"github.com/thesyncim/vibedb/internal/storeio"
)

func (c *Table) cowBufferedPrimaryMutation(
	state *fileStoreState,
	key, src []byte,
	deleting, found bool,
	slot uint8,
	resident storeio.ResidentPrimaryRoute,
	leaf *storeio.CommonPrimaryLeafView,
	compactSource []byte,
) (
	nextLeaf storeio.PageRef,
	becameEmpty bool,
	filledEmpty bool,
	err error,
) {
	if state == nil || leaf == nil || !c.deferredCanonicalLane() {
		return storeio.PageRef{}, false, false,
			storeio.ErrInvalidWrite
	}
	if !deleting {
		if err := c.validatePrimaryUniquePut(
			src, found, resident, slot,
		); err != nil {
			return storeio.PageRef{}, false, false, err
		}
	}
	generation := state.root.Generation + 1
	if generation == 0 || generation >= uint64(1)<<48 {
		return storeio.PageRef{}, false, false,
			storeio.ErrGenerationOrder
	}

	pendingIndex := c.primaryPendingParentIndex(resident.Bucket)
	var pending filePrimaryPendingParent
	if pendingIndex < 0 {
		if !c.reservePrimaryParents(len(c.primaryPendingParents) + 1) {
			return storeio.PageRef{}, false, false,
				storeio.ErrCheckpointRequired
		}
		var path filePrimaryMutationPath
		if err := c.acquirePrimaryRoutingPath(
			&path, state, key, resident,
		); err != nil {
			return storeio.PageRef{}, false, false, err
		}
		pending = filePrimaryPendingParentFromPath(
			resident, &path,
		)
		path.Release()
	} else {
		pending = c.primaryPendingParents[pendingIndex]
	}

	// The new pages this mutation admits occupy the table's volatile file
	// region above the current FileEnd. The first pending parent reserves the
	// byte-exact worst-case checkpoint append span below it, so a later
	// materialize allocates its durable pages from the checkpoint base's FileEnd
	// without colliding with any volatile page.
	baseOffset := state.fileEnd
	if len(c.primaryPendingParents) == 0 {
		var reserveErr error
		baseOffset, reserveErr = c.primaryVolatileReservationEnd(baseOffset)
		if reserveErr != nil {
			return storeio.PageRef{}, false, false, reserveErr
		}
	}

	// Every frame admitted from here to the publish is tracked so any error
	// return before the point of no return hands it back to the cache; the
	// tracking slice must therefore start empty for this mutation.
	c.primaryMutationAdmitted = c.primaryMutationAdmitted[:0]

	// An oversized value is stored out of line as a VOLATILE overflow chain minted
	// just below the new leaf. The leaf then carries only the chain head, exactly
	// as the transactional path does; the visible FileEnd/NextLogicalID advance to
	// cover the chain so the head and every link validate, and the checkpoint
	// re-mints the chain durable and patches the head in place. No device bytes are
	// written at Put.
	value := storeio.CommonPrimaryLeafValue{Inline: src}
	var overflowBytes uint64
	var overflowPages int
	preparePath := filePrimaryMutationPath{
		leaf: *leaf, compactSource: compactSource,
	}
	leafBounds := c.primaryLeafBounds(state)
	if !deleting && !c.primaryOverflowValueIsInline(len(src)) {
		head, ovBytes, ovPages, mintErr := c.mintBufferedPrimaryOverflowChain(
			src, generation, baseOffset, state.root.NextLogicalID,
		)
		if mintErr != nil {
			// A mid-chain mint failure has already admitted the earlier extents;
			// hand them back so the failed attempt leaves no dirty-capacity residue.
			c.unadmitPrimaryMutationFrames()
			return storeio.PageRef{}, false, false, mintErr
		}
		value = storeio.CommonPrimaryLeafValue{Overflow: head}
		overflowBytes, overflowPages = ovBytes, ovPages
		// The leaf embeds the freshly minted head, so it must be encoded against
		// ceilings that already cover the chain rather than the published state's.
		// The chain ends at the leaf offset, so a FileEnd there and a NextLogicalID
		// past the last extent validate the head and every forward link.
		leafBounds = storeio.CommonPrimaryLeafBounds{
			FileEnd:           baseOffset + overflowBytes,
			NextLogicalID:     state.root.NextLogicalID + uint64(overflowPages),
			AllocationQuantum: state.root.PageSize,
		}
		// leaf is already the writer-owned raw mutation workspace. Rebind its
		// overflow-validation bounds directly; the durable input and output on
		// either side of this bridge remain compact VCS1.
		releaf := storeio.AdmittedCommonPrimaryLeaf(
			leaf.PersistentBytes(), c.storeID, resident.Bucket, leafBounds,
		)
		preparePath.leaf = releaf
	}

	leafImage, leafBytes, _, prepareErr := c.preparePrimaryLeafMutation(
		&preparePath, generation, key, value, deleting, found, slot, leafBounds,
		!primarySlotGeometryMaintained(state.root),
	)
	if prepareErr != nil {
		c.unadmitPrimaryMutationFrames()
		if prepareErr == errPrimaryLeafCapacity {
			return storeio.PageRef{}, false, false, errBufferedLeafCapacity
		}
		return storeio.PageRef{}, false, false, fmt.Errorf(
			"prepare buffered compact primary leaf: %w", prepareErr,
		)
	}
	becameEmpty = deleting && leaf.Len() == 1
	filledEmpty = !deleting && !found && leaf.Len() == 0

	// A replaced or deleted out-of-line value's old chain retires. A chain still
	// volatile (minted since the checkpoint base) drops with the superseded leaf as
	// a memory-only frame set; a chain the checkpoint base already made durable is
	// retired against that base at the next materialize.
	oldOverflowVolatile := false
	c.overflowRetireScratch = c.overflowRetireScratch[:0]
	if found {
		if _, oldValue, ok := leaf.LookupHashed(
			resident.Hash, key,
		); ok && oldValue.IsOverflow() {
			extents, cErr := c.collectPrimaryOverflowExtents(
				c.overflowRetireScratch[:0], oldValue.Overflow,
				c.primaryLeafBounds(state),
			)
			if cErr != nil {
				c.unadmitPrimaryMutationFrames()
				return storeio.PageRef{}, false, false, cErr
			}
			c.overflowRetireScratch = extents
			base := c.primaryCheckpointBaseState()
			oldOverflowVolatile = base != nil &&
				oldValue.Overflow.Offset >= base.fileEnd
			if !oldOverflowVolatile {
				if capErr := c.ensurePrimaryPendingOverflowRetireCapacityLocked(
					len(c.primaryPendingOverflowRetire) + len(extents),
				); capErr != nil {
					// This is a retryable pressure error — the caller checkpoints and
					// retries — so the minted chain must be handed back or every retry
					// would strand another chain's worth of dirty frames.
					c.unadmitPrimaryMutationFrames()
					return storeio.PageRef{}, false, false, capErr
				}
			}
		}
	}

	leafOffset := baseOffset + overflowBytes
	if leafOffset > math.MaxUint64-uint64(leafBytes) {
		c.unadmitPrimaryMutationFrames()
		return storeio.PageRef{}, false, false,
			storeio.ErrInvalidWrite
	}
	nextLeaf = storeio.PageRef{
		Offset: leafOffset, LogicalID: resident.Ref.LogicalID,
		Generation: generation, Length: uint32(leafBytes),
		Kind: storeio.PagePrimaryLeaf,
	}
	if !c.primaryRouter.Load().CanUpdateLeaf(
		resident, nextLeaf, generation,
	) {
		c.unadmitPrimaryMutationFrames()
		return storeio.PageRef{}, false, false,
			storeio.ErrSegmentedTabletRouterCorrupt
	}
	if err := c.cache.AdmitBufferedDirty(
		nextLeaf, leafImage, math.MaxUint64,
	); err != nil {
		c.unadmitPrimaryMutationFrames()
		return storeio.PageRef{}, false, false, fmt.Errorf(
			"admit buffered compact primary leaf: %w", err,
		)
	}
	c.primaryMutationAdmitted = append(c.primaryMutationAdmitted, nextLeaf)

	nextRoot := state.root
	nextRoot.Generation = generation
	nextRoot.NextLogicalID = state.root.NextLogicalID + uint64(overflowPages)
	if deleting {
		nextRoot.DocumentCount--
	} else if !found {
		nextRoot.DocumentCount++
	}
	nextState := &fileStoreState{
		root: nextRoot, fileEnd: leafOffset + uint64(leafBytes),
		freeHead: state.freeHead,
	}

	// Prepare this mutation's exact-index overlay records
	// as a fallible step: the point-of-no-return install below only links
	// prepared chain heads, so it cannot fail and leave a journaled mutation
	// with a stale index. The durable posting pages are not written now — a
	// buffered leaf frame is volatile until checkpoint, and the checkpoint
	// fold resolves the overlay into durable pages then. On recovery the
	// journaled Put/Delete replays through this same path, so the records
	// regenerate and the fold rebuilds the index identically.
	preparedExact, err := c.preparePrimaryExactBufferedMutation(
		leafImage, resident,
		generation, c.primaryLeafBounds(nextState),
	)
	if err != nil {
		c.unadmitPrimaryMutationFrames()
		return storeio.PageRef{}, false, false, fmt.Errorf(
			"prepare buffered compact exact index: %w", err,
		)
	}
	volatileRetirements := 0
	if pending.volatileRef != (storeio.PageRef{}) {
		volatileRetirements++
	}
	if oldOverflowVolatile {
		for _, ref := range c.overflowRetireScratch {
			if ref != (storeio.PageRef{}) {
				volatileRetirements++
			}
		}
	}
	if err := c.reservePrimaryVolatileRetiredCapacityLocked(
		len(c.primaryVolatileRetired) + volatileRetirements,
	); err != nil {
		// The leaf and any new overflow chain are still unreferenced, so return
		// them before surfacing bounded retirement pressure. This reservation is
		// the last fallible step before the journal fence and router publish.
		c.unwindPrimaryExactPrepared(&preparedExact)
		c.unadmitPrimaryMutationFrames()
		return storeio.PageRef{}, false, false, c.absorbRetirementPressure(
			primaryVolatileRetiredCapacityError(
				c.options.MaxRetiredExtents,
			),
		)
	}

	// Point of no return: every fallible prepare step above has succeeded, the
	// dirty frame is admitted, and nothing is reader-visible or committed to the
	// pending-parent set yet. The journal-backed sync lane appends and syncs its
	// redo record here, so a reader never observes this mutation before it is
	// durable; a sync failure poisons and publishes nothing. Buffered-visible is
	// a no-op here and journals after publishing.
	if err := c.journalBeforePublishLocked(
		deleting, generation, key, src,
	); err != nil {
		// The fence failed with nothing published, so the admitted frames are
		// still unreferenced and must not survive as unowned dirty capacity,
		// and the prepared overlay records return to their bump allocator.
		c.unwindPrimaryExactPrepared(&preparedExact)
		c.unadmitPrimaryMutationFrames()
		return storeio.PageRef{}, false, false, err
	}
	// Point of no return passed: the frames are about to be published, so the
	// tracking slice is retired without unadmitting.
	c.primaryMutationAdmitted = c.primaryMutationAdmitted[:0]

	previousVolatile := pending.volatileRef
	pending.volatileRef = nextLeaf
	if pendingIndex < 0 {
		c.primaryPendingParents = append(
			c.primaryPendingParents, pending,
		)
		c.primaryPendingParentsNonEmpty.Store(true)
	} else {
		c.primaryPendingParents[pendingIndex] = pending
	}

	c.snapshotGate.Lock()
	c.beginReaderFence()
	c.primaryRouter.Load().UpdateLeaf(
		resident, nextLeaf, generation,
	)
	c.installPrimaryExactResidentLocked(preparedExact)
	c.pageValidator.update(nextState)
	c.publishFileState(nextState)
	c.retirePrimaryVolatileRefLocked(previousVolatile)
	if oldOverflowVolatile {
		for _, ref := range c.overflowRetireScratch {
			c.retirePrimaryVolatileRefLocked(ref)
		}
	}
	c.endReaderFence()
	c.snapshotGate.Unlock()
	if !oldOverflowVolatile && len(c.overflowRetireScratch) != 0 {
		c.primaryPendingOverflowRetire = append(
			c.primaryPendingOverflowRetire, c.overflowRetireScratch...,
		)
	}
	return nextLeaf, becameEmpty, filledEmpty, nil
}

func (c *Table) cowPrimaryMutation(
	state *fileStoreState,
	key, src []byte,
	deleting, found bool,
	slot uint8,
	resident storeio.ResidentPrimaryRoute,
	path *filePrimaryMutationPath,
) (
	nextLeaf storeio.PageRef,
	becameEmpty bool,
	filledEmpty bool,
	err error,
) {
	if !deleting {
		if err := c.validatePrimaryUniquePut(
			src, found, resident, slot,
		); err != nil {
			return storeio.PageRef{}, false, false, err
		}
	}
	generation := state.root.Generation + 1
	if generation == 0 || generation >= uint64(1)<<48 {
		return storeio.PageRef{}, false, false,
			storeio.ErrGenerationOrder
	}
	// The transaction opens before the leaf is encoded so an out-of-line overflow
	// chain can be minted inside it and its head threaded into the leaf image:
	// leaf and overflow extents then publish atomically in one generation, with no
	// window in which the value is allocated but unreachable.
	if err := c.refreshReusableFor(
		state,
		c.options.singleDocumentTransactionPages,
		c.options.singleDocumentFreeFoldLimit,
	); err != nil {
		return storeio.PageRef{}, false, false, err
	}
	tx, err := c.beginWriteTransaction(
		c.options.singleDocumentTransactionPages,
		storeio.WriteTransactionOptions{
			StoreID: c.storeID, Generation: generation,
			PageSize:         uint32(c.options.PageSize),
			FileEnd:          state.fileEnd,
			NextLogicalID:    state.root.NextLogicalID,
			Reusable:         c.reusable,
			ReuseJournal:     c.reuseJournal,
			ReusableIndex:    &c.freeExtentIndex,
			ReusablePromoter: c.reusableExtentPromoter(),
		},
	)
	if err != nil {
		return storeio.PageRef{}, false, false, err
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

	// A value past the inline budget is stored out of line. The chain is minted in
	// this transaction, so the leaf must be encoded against the transaction's
	// advanced FileEnd/NextLogicalID for the freshly minted head reference to
	// validate; the mutation leaf view is re-admitted against those bounds.
	value := storeio.CommonPrimaryLeafValue{Inline: src}
	leafBounds := c.primaryLeafBounds(state)
	if !deleting && !c.primaryOverflowValueIsInline(len(src)) {
		firstRef, ovErr := c.stagePrimaryOverflowChain(tx, src, generation)
		if ovErr != nil {
			return storeio.PageRef{}, false, false, ovErr
		}
		value = storeio.CommonPrimaryLeafValue{Overflow: firstRef}
		leafBounds = c.primaryMutationLeafBounds(tx)
		releaf, admitErr := storeio.AdmittedPrimaryLeafForMutation(
			path.leafLease.Page(), c.storeID, path.leafRoute.Bucket, leafBounds,
		)
		if admitErr != nil {
			return storeio.PageRef{}, false, false, admitErr
		}
		path.leaf = releaf
	}
	// Retire the superseded value's overflow chain, if the replaced or deleted key
	// held one, through the ordinary retirement accounting.
	if found {
		if _, oldValue, ok := path.leaf.LookupHashed(
			path.leafRoute.Hash, key,
		); ok && oldValue.IsOverflow() {
			extents, cErr := c.collectPrimaryOverflowExtents(
				c.overflowRetireScratch[:0], oldValue.Overflow,
				c.primaryLeafBounds(state),
			)
			if cErr != nil {
				return storeio.PageRef{}, false, false, cErr
			}
			c.overflowRetireScratch = extents
			for _, ref := range extents {
				if err := c.appendPrimaryRetirement(state, ref); err != nil {
					return storeio.PageRef{}, false, false, err
				}
			}
		}
	}
	leafImage, leafBytes, _, prepareErr := c.preparePrimaryLeafMutation(
		path, generation, key, value, deleting, found, slot, leafBounds,
		!primarySlotGeometryMaintained(state.root),
	)
	if prepareErr != nil {
		return storeio.PageRef{}, false, false, prepareErr
	}
	becameEmpty = deleting && path.leaf.Len() == 1
	filledEmpty = !deleting && !found && path.leaf.Len() == 0
	// Fold-first lane: apply delta writes for the common
	// slot-stable shapes and fold only the dirty leaves; a slot-reassigning
	// rewrite re-derives the whole bucket from the staged leaf image against
	// the same bounds it was encoded under. Either way the fresh epoch is
	// prepared here and staged durably by this same transaction, so the
	// index and the graph publish in one atomic generation.
	preparedExact, prepareExactErr := c.preparePrimaryExactLeaf(
		leafImage, resident,
		generation, leafBounds,
	)
	if prepareExactErr != nil {
		return storeio.PageRef{}, false, false, prepareExactErr
	}

	// Draw the rewritten leaf toward its sorted-rank target so churn pulls leaves
	// back into lexical order instead of scattering them to the file tail and
	// destroying scan locality (see primaryLeafPlacementHint). The parent COW
	// pages below stay near their own retired offsets, which is enough for the
	// handful of them a point mutation touches.
	layout, layoutErr := storeio.MutableStoreLayout(uint32(c.options.PageSize))
	if layoutErr != nil {
		return storeio.PageRef{}, false, false, layoutErr
	}
	leafPage, err := tx.AllocateNear(
		storeio.PagePrimaryLeaf, uint32(leafBytes),
		path.leafRoute.Ref.LogicalID,
		primaryLeafPlacementHint(path.leafRoute.Bucket, layout.DataStart),
	)
	if err != nil {
		return storeio.PageRef{}, false, false, err
	}
	copy(leafPage.Bytes(), leafImage)
	if err := leafPage.Stage(); err != nil {
		return storeio.PageRef{}, false, false, err
	}
	nextLeaf = leafPage.Ref()

	var nextPrimaryRoot storeio.PageRef
	promotedDirectLeaf := false
	if path.directLeaf {
		if nextLeaf.Length <= storeio.DirectPrimaryLeafMaxBytes {
			nextPrimaryRoot = nextLeaf
		} else {
			promotedRoot, promoteErr := storeio.PromotePrimaryLeavesToCatalog(
				tx, []storeio.SegmentedTabletRouterLeaf{{
					LocalID: 0, Ref: nextLeaf,
				}},
			)
			if promoteErr != nil {
				return storeio.PageRef{}, false, false, promoteErr
			}
			nextPrimaryRoot = promotedRoot
			promotedDirectLeaf = true
		}
		if !c.primaryRouter.Load().CanUpdateLeaf(
			resident, nextLeaf, generation,
		) {
			return storeio.PageRef{}, false, false,
				storeio.ErrSegmentedTabletRouterCorrupt
		}
		if err := c.appendPrimaryRetirement(
			state, path.leafRoute.Ref,
		); err != nil {
			return storeio.PageRef{}, false, false, err
		}
	} else {
		anchorPage, err := tx.AllocateNear(
			storeio.PagePrimaryAnchor,
			storeio.SegmentedTabletRouterAnchorPageBytes,
			path.anchorRoute.Ref.LogicalID, path.anchorRoute.Ref.Offset,
		)
		if err != nil {
			return storeio.PageRef{}, false, false, err
		}
		cow, err := path.tablet.RewriteHandle(
			c.primaryRootScratch,
			anchorPage.Bytes(),
			generation, path.leafRoute, nextLeaf,
			path.leafRoute.Zone, anchorPage.Ref(), &path.anchor,
		)
		if err != nil {
			return storeio.PageRef{}, false, false, err
		}
		if err := anchorPage.Stage(); err != nil {
			return storeio.PageRef{}, false, false, err
		}

		tabletPage, err := tx.AllocateNear(
			storeio.PageTabletRoute,
			storeio.GlobalTabletCatalogTabletBytes,
			path.tabletRoute.Ref.LogicalID, path.tabletRoute.Ref.Offset,
		)
		if err != nil {
			return storeio.PageRef{}, false, false, err
		}
		locator, ok := path.tablet.LocatorRef()
		if !ok {
			return storeio.PageRef{}, false, false,
				storeio.ErrGlobalTabletCatalogCorrupt
		}
		bounds := c.primaryMutationBounds(tx)
		if _, err := storeio.EncodeGlobalTabletCatalogTabletRoot(
			tabletPage.Bytes(),
			storeio.PageHeader{
				StoreID: c.storeID, Generation: generation,
				LogicalID: tabletPage.Ref().LogicalID,
				PageSize:  storeio.GlobalTabletCatalogTabletBytes,
				PayloadLength: storeio.GlobalTabletCatalogRootHeader +
					storeio.SegmentedTabletRouterRootBytes,
				Kind: storeio.PageTabletRoute,
			},
			bounds, locator, cow.Root,
		); err != nil {
			return storeio.PageRef{}, false, false, err
		}
		if err := tabletPage.Stage(); err != nil {
			return storeio.PageRef{}, false, false, err
		}

		catalogPage, err := tx.AllocateNear(
			storeio.PagePrimaryCatalog,
			storeio.GlobalTabletCatalogNodeBytes,
			path.catalogLease.Header().LogicalID, path.catalogRef.Offset,
		)
		if err != nil {
			return storeio.PageRef{}, false, false, err
		}
		bounds = c.primaryMutationBounds(tx)
		if _, err := path.catalog.RewriteHandle(
			catalogPage.Bytes(), generation, bounds,
			path.tabletRoute.ID, tabletPage.Ref(),
		); err != nil {
			return storeio.PageRef{}, false, false, err
		}
		if err := catalogPage.Stage(); err != nil {
			return storeio.PageRef{}, false, false, err
		}

		childID := path.catalogRoute.ID
		childRef := catalogPage.Ref()
		if path.hasBranch {
			branchPage, allocateErr := tx.AllocateNear(
				storeio.PagePrimaryCatalog,
				storeio.GlobalTabletCatalogNodeBytes,
				path.branchLease.Header().LogicalID, path.branchRef.Offset,
			)
			if allocateErr != nil {
				return storeio.PageRef{}, false, false, allocateErr
			}
			bounds = c.primaryMutationBounds(tx)
			if _, rewriteErr := path.branch.RewriteHandle(
				branchPage.Bytes(), generation, bounds,
				path.catalogRoute.ID, catalogPage.Ref(),
			); rewriteErr != nil {
				return storeio.PageRef{}, false, false, rewriteErr
			}
			if stageErr := branchPage.Stage(); stageErr != nil {
				return storeio.PageRef{}, false, false, stageErr
			}
			childID = path.rootRoute.ID
			childRef = branchPage.Ref()
		}

		rootPage, err := tx.AllocateNear(
			storeio.PagePrimaryCatalog,
			state.root.PrimaryRoot.Length,
			state.root.PrimaryRoot.LogicalID, state.root.PrimaryRoot.Offset,
		)
		if err != nil {
			return storeio.PageRef{}, false, false, err
		}
		bounds = c.primaryMutationBounds(tx)
		if _, err := path.root.RewriteHandle(
			rootPage.Bytes(), generation, bounds, childID, childRef,
		); err != nil {
			return storeio.PageRef{}, false, false, err
		}
		if err := rootPage.Stage(); err != nil {
			return storeio.PageRef{}, false, false, err
		}
		if !c.primaryRouter.Load().CanUpdateLeaf(
			resident, nextLeaf, generation,
		) {
			return storeio.PageRef{}, false, false,
				storeio.ErrSegmentedTabletRouterCorrupt
		}
		for _, ref := range [...]storeio.PageRef{
			path.leafRoute.Ref,
			path.anchorRoute.Ref,
			path.tabletRoute.Ref,
			path.catalogRef,
		} {
			if err := c.appendPrimaryRetirement(state, ref); err != nil {
				return storeio.PageRef{}, false, false, err
			}
		}
		if path.hasBranch {
			if err := c.appendPrimaryRetirement(
				state, path.branchRef,
			); err != nil {
				return storeio.PageRef{}, false, false, err
			}
		}
		if err := c.appendPrimaryRetirement(
			state, state.root.PrimaryRoot,
		); err != nil {
			return storeio.PageRef{}, false, false, err
		}
		nextPrimaryRoot = rootPage.Ref()
	}
	// Stage the maintained exact-index pages inside this transaction and retire
	// the superseded ones, so the posting index and the graph publish in one
	// atomic generation with no new commit-window shape.
	var exactRoot storeio.PageRef
	if preparedExact.active {
		exactRoot, err = c.stagePrimaryExactPagesLocked(
			tx, state, generation, preparedExact.epoch.exact,
		)
		if err != nil {
			return storeio.PageRef{}, false, false, err
		}
	}
	freeLog, err := c.syncFreeLogFor(
		tx, state, c.options.singleDocumentFreeFoldLimit,
	)
	if err != nil {
		return storeio.PageRef{}, false, false,
			fmt.Errorf("vibedb: persist reusable extents: %w", err)
	}
	nextState, nextInline, err := c.stagePrimaryState(
		tx, state, generation, nextPrimaryRoot,
		freeLog.head, freeLog.inline,
		func() uint64 {
			if deleting {
				return state.root.DocumentCount - 1
			}
			if !found {
				return state.root.DocumentCount + 1
			}
			return state.root.DocumentCount
		}(),
	)
	if err != nil {
		return storeio.PageRef{}, false, false, err
	}
	if preparedExact.active {
		nextState.root.ExactIndexRoot = exactRoot
	}
	if err := c.reserveFileRetirements(); err != nil {
		return storeio.PageRef{}, false, false,
			fmt.Errorf("vibedb: reserve retired extents: %w", err)
	}
	retirementReserved = true
	// The journal-backed sync lane reaches this transactional path only for an
	// out-of-line value (or the retirement of one), which mints page identities
	// the canonical frame lane cannot. Append and sync its redo record at the
	// point of no return — after every fallible prepare and before publish — so no
	// reader observes the mutation before it is durable, exactly as the canonical
	// lane does. It is a no-op for async and buffered-with-reader.
	if err := c.journalBeforePublishLocked(
		deleting, generation, key, src,
	); err != nil {
		return storeio.PageRef{}, false, false, err
	}
	if err := c.publishStagedPrimaryMutation(
		tx, nextState, nextInline, freeLog,
		resident, nextLeaf, preparedExact,
	); err != nil {
		return storeio.PageRef{}, false, false, err
	}
	abort = false
	if promotedDirectLeaf && c.primaryNextCatalogLeafID == 0 {
		c.primaryNextCatalogLeafID = 1
	}
	return nextLeaf, becameEmpty, filledEmpty, nil
}

// primaryCheckpointBaseState returns the state the next materialize will derive
// its checkpoint from — the durable state, or a newer flush-less cut recorded in
// primaryCheckpointBase — without the clearing side effect materialize applies.
