package durable

import (
	"errors"
	"fmt"
	"math"

	"github.com/thesyncim/vibedb/pkg/storeio"
)

// cowBufferedPrimaryMutation rewrites one leaf in memory. A Put has already
// passed validatePrimaryUniquePutCurrent: slot is a place in the unpacked leaf,
// not the row's posting, so unique terms cannot be checked against it here.
func (c *Table) collectOldPrimaryOverflowExtents(
	state *fileStoreState,
	leaf *storeio.CompactPrimaryStripeView,
	key []byte,
) (storeio.PageRef, bool, error) {
	rank, ok := leaf.FindKey(key)
	if !ok {
		return storeio.PageRef{}, false, nil
	}
	head, isOverflow := leaf.OverflowRef(rank)
	if !isOverflow {
		return storeio.PageRef{}, false, nil
	}
	extents, err := c.collectPrimaryOverflowExtents(
		c.overflowRetireScratch[:0], head,
		c.primaryLeafBounds(state),
	)
	if err != nil {
		return storeio.PageRef{}, false, err
	}
	c.overflowRetireScratch = extents
	return head, true, nil
}

func (c *Table) resolveBufferedPrimaryPendingParent(
	state *fileStoreState, key []byte, resident storeio.ResidentPrimaryRoute,
) (filePrimaryPendingParent, int, error) {
	if pendingIndex := c.primaryPendingParentIndex(resident.Bucket); pendingIndex >= 0 {
		return c.primaryPendingParents[pendingIndex], pendingIndex, nil
	}
	if !c.reservePrimaryParents(len(c.primaryPendingParents) + 1) {
		return filePrimaryPendingParent{}, -1, storeio.ErrCheckpointRequired
	}
	var path filePrimaryMutationPath
	if err := c.acquirePrimaryRoutingPath(&path, state, key, resident); err != nil {
		return filePrimaryPendingParent{}, -1, err
	}
	pending := filePrimaryPendingParentFromPath(resident, &path)
	path.Release()
	return pending, -1, nil
}

type bufferedPrimaryLeafResult struct {
	leafImage           []byte
	leafOffset          uint64
	leafBytes           int
	overflowPages       int
	oldOverflowVolatile bool
	becameEmpty         bool
	filledEmpty         bool
}

func (c *Table) prepareBufferedPrimaryLeaf(
	state *fileStoreState,
	generation, baseOffset uint64,
	key, src []byte,
	deleting, found bool,
	slot uint8,
	leaf *storeio.CompactPrimaryStripeView,
	compactSource []byte,
) (bufferedPrimaryLeafResult, error) {
	value := storeio.CommonPrimaryLeafValue{Inline: src}
	var overflowBytes uint64
	var overflowPages int
	preparePath := filePrimaryMutationPath{leaf: *leaf, compactSource: compactSource}
	leafBounds := c.primaryLeafBounds(state)
	if !deleting && !c.primaryOverflowValueIsInline(len(src)) {
		head, ovBytes, ovPages, mintErr := c.mintBufferedPrimaryOverflowChain(
			src, generation, baseOffset, state.root.NextLogicalID,
		)
		if mintErr != nil {
			c.unadmitPrimaryMutationFrames()
			return bufferedPrimaryLeafResult{}, mintErr
		}
		value = storeio.CommonPrimaryLeafValue{Overflow: head}
		overflowBytes, overflowPages = ovBytes, ovPages
		leafBounds = storeio.CommonPrimaryLeafBounds{
			FileEnd:           baseOffset + overflowBytes,
			NextLogicalID:     state.root.NextLogicalID + uint64(overflowPages),
			AllocationQuantum: state.root.PageSize,
		}
	}
	leafImage, leafBytes, _, prepareErr := c.preparePrimaryLeafMutation(
		&preparePath, generation, key, value, deleting, found, slot, leafBounds,
		!primarySlotGeometryMaintained(state.root),
	)
	if prepareErr != nil {
		c.unadmitPrimaryMutationFrames()
		if prepareErr == errPrimaryLeafCapacity {
			return bufferedPrimaryLeafResult{}, errBufferedLeafCapacity
		}
		return bufferedPrimaryLeafResult{}, fmt.Errorf("prepare buffered compact primary leaf: %w", prepareErr)
	}
	oldOverflowVolatile := false
	c.overflowRetireScratch = c.overflowRetireScratch[:0]
	if found {
		oldHead, hasOldOverflow, cErr := c.collectOldPrimaryOverflowExtents(state, leaf, key)
		if cErr != nil {
			c.unadmitPrimaryMutationFrames()
			return bufferedPrimaryLeafResult{}, cErr
		}
		if hasOldOverflow {
			base := c.primaryCheckpointBaseState()
			oldOverflowVolatile = base != nil && oldHead.Offset >= base.fileEnd
			if !oldOverflowVolatile {
				if capErr := c.ensurePrimaryPendingOverflowRetireCapacityLocked(
					len(c.primaryPendingOverflowRetire) + len(c.overflowRetireScratch),
				); capErr != nil {
					c.unadmitPrimaryMutationFrames()
					return bufferedPrimaryLeafResult{}, capErr
				}
			}
		}
	}
	leafOffset := baseOffset + overflowBytes
	if leafOffset > math.MaxUint64-uint64(leafBytes) {
		c.unadmitPrimaryMutationFrames()
		return bufferedPrimaryLeafResult{}, storeio.ErrInvalidWrite
	}
	return bufferedPrimaryLeafResult{
		leafImage: leafImage, leafOffset: leafOffset, leafBytes: leafBytes,
		overflowPages: overflowPages, oldOverflowVolatile: oldOverflowVolatile,
		becameEmpty: deleting && leaf.Len() == 1,
		filledEmpty: !deleting && !found && leaf.Len() == 0,
	}, nil
}

func (c *Table) publishBufferedPrimaryMutationLocked(
	pending filePrimaryPendingParent, pendingIndex int,
	resident storeio.ResidentPrimaryRoute, nextLeaf storeio.PageRef,
	generation uint64, nextState *fileStoreState,
	preparedExact primaryExactPrepared, oldOverflowVolatile bool,
) {
	c.primaryMutationAdmitted = c.primaryMutationAdmitted[:0]
	previousVolatile := pending.volatileRef
	pending.volatileRef = nextLeaf
	if pendingIndex < 0 {
		c.primaryPendingParents = append(c.primaryPendingParents, pending)
		c.primaryPendingParentsNonEmpty.Store(true)
	} else {
		c.primaryPendingParents[pendingIndex] = pending
	}
	c.snapshotGate.Lock()
	c.beginReaderFence()
	c.primaryRouter.Load().UpdateLeaf(resident, nextLeaf, generation)
	c.installPrimaryExactInRAMLocked(preparedExact)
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
		c.primaryPendingOverflowRetire = append(c.primaryPendingOverflowRetire, c.overflowRetireScratch...)
	}
}

func (c *Table) cowBufferedPrimaryMutation(
	state *fileStoreState,
	key, src []byte,
	deleting, found bool,
	slot uint8,
	resident storeio.ResidentPrimaryRoute,
	leaf *storeio.CompactPrimaryStripeView,
	compactSource []byte,
) (nextLeaf storeio.PageRef, becameEmpty, filledEmpty bool, err error) {
	if state == nil || leaf == nil || !c.deferredCanonicalLane() {
		return storeio.PageRef{}, false, false, storeio.ErrInvalidWrite
	}
	generation := state.root.Generation + 1
	if generation == 0 || generation >= uint64(1)<<48 {
		return storeio.PageRef{}, false, false, storeio.ErrGenerationOrder
	}
	pending, pendingIndex, err := c.resolveBufferedPrimaryPendingParent(state, key, resident)
	if err != nil {
		return storeio.PageRef{}, false, false, err
	}
	baseOffset, reserveErr := c.primaryVolatileBaseOffset(state)
	if reserveErr != nil {
		return storeio.PageRef{}, false, false, reserveErr
	}
	c.primaryMutationAdmitted = c.primaryMutationAdmitted[:0]
	prep, err := c.prepareBufferedPrimaryLeaf(
		state, generation, baseOffset, key, src, deleting, found, slot, leaf, compactSource,
	)
	if err != nil {
		return storeio.PageRef{}, false, false, err
	}
	nextLeaf = storeio.PageRef{
		Offset: prep.leafOffset, LogicalID: resident.Ref.LogicalID,
		Generation: generation, Length: uint32(prep.leafBytes),
		Kind: storeio.PagePrimaryLeaf,
	}
	if !c.primaryRouter.Load().CanUpdateLeaf(resident, nextLeaf, generation) {
		c.unadmitPrimaryMutationFrames()
		return storeio.PageRef{}, false, false, storeio.ErrSegmentedTabletRouterCorrupt
	}
	if err := c.cache.AdmitBufferedDirty(nextLeaf, prep.leafImage, math.MaxUint64); err != nil {
		c.unadmitPrimaryMutationFrames()
		return storeio.PageRef{}, false, false, fmt.Errorf("admit buffered compact primary leaf: %w", err)
	}
	c.primaryMutationAdmitted = append(c.primaryMutationAdmitted, nextLeaf)

	nextRoot := state.root
	nextRoot.Generation = generation
	nextRoot.NextLogicalID = state.root.NextLogicalID + uint64(prep.overflowPages)
	nextRoot.DocumentCount = documentCountAfterMutation(state.root.DocumentCount, deleting, found)
	nextState := &fileStoreState{
		root: nextRoot, fileEnd: prep.leafOffset + uint64(prep.leafBytes), freeHead: state.freeHead,
	}
	preparedExact, err := c.preparePrimaryExactBufferedMutation(
		prep.leafImage, resident, generation, c.primaryLeafBounds(nextState),
	)
	if err != nil {
		c.unadmitPrimaryMutationFrames()
		return storeio.PageRef{}, false, false, fmt.Errorf("prepare buffered compact exact index: %w", err)
	}
	volatileRetirements := 0
	if pending.volatileRef != (storeio.PageRef{}) {
		volatileRetirements++
	}
	if prep.oldOverflowVolatile {
		for _, ref := range c.overflowRetireScratch {
			if ref != (storeio.PageRef{}) {
				volatileRetirements++
			}
		}
	}
	if err := c.reservePrimaryVolatileRetiredCapacityLocked(
		len(c.primaryVolatileRetired) + volatileRetirements,
	); err != nil {
		c.unwindPrimaryExactPrepared(&preparedExact)
		c.unadmitPrimaryMutationFrames()
		return storeio.PageRef{}, false, false, c.absorbRetirementPressure(
			primaryVolatileRetiredCapacityError(c.options.MaxRetiredExtents),
		)
	}
	if err := c.journalBeforePublishLocked(deleting, generation, key, src); err != nil {
		c.unwindPrimaryExactPrepared(&preparedExact)
		c.unadmitPrimaryMutationFrames()
		return storeio.PageRef{}, false, false, err
	}
	c.publishBufferedPrimaryMutationLocked(
		pending, pendingIndex, resident, nextLeaf, generation, nextState,
		preparedExact, prep.oldOverflowVolatile,
	)
	return nextLeaf, prep.becameEmpty, prep.filledEmpty, nil
}

func (c *Table) rewritePrimaryCatalogNodeAt(
	tx *storeio.WriteTransaction,
	generation uint64,
	node storeio.GlobalTabletCatalogNodeView,
	logicalID, nearOffset uint64,
	low bool,
	pageBytes uint32,
	childID uint32,
	childRef storeio.PageRef,
) (storeio.PageRef, error) {
	var page storeio.TransactionPage
	var err error
	if low {
		page, err = tx.AllocateLow(storeio.PagePrimaryCatalog, pageBytes, logicalID)
	} else {
		page, err = tx.AllocateNear(storeio.PagePrimaryCatalog, pageBytes, logicalID, nearOffset)
	}
	if err != nil {
		return storeio.PageRef{}, err
	}
	if _, err := node.RewriteHandle(
		page.Bytes(), generation, c.primaryMutationBounds(tx), childID, childRef,
	); err != nil {
		return storeio.PageRef{}, err
	}
	if err := page.Stage(); err != nil {
		return storeio.PageRef{}, err
	}
	return page.Ref(), nil
}

func (c *Table) rewritePrimaryCatalogNode(
	tx *storeio.WriteTransaction,
	generation uint64,
	node storeio.GlobalTabletCatalogNodeView,
	logicalID, nearOffset uint64,
	pageBytes uint32,
	childID uint32,
	childRef storeio.PageRef,
) (storeio.PageRef, error) {
	return c.rewritePrimaryCatalogNodeAt(tx, generation, node, logicalID, nearOffset, false, pageBytes, childID, childRef)
}

func (c *Table) stagePrimaryMutationLeafAndParents(
	tx *storeio.WriteTransaction,
	state *fileStoreState,
	generation uint64,
	resident storeio.ResidentPrimaryRoute,
	path *filePrimaryMutationPath,
	leafImage []byte,
	leafBytes int,
) (nextLeaf, nextPrimaryRoot storeio.PageRef, promotedDirectLeaf bool, err error) {
	layout, layoutErr := storeio.MutableStoreLayout(uint32(c.options.PageSize))
	if layoutErr != nil {
		return storeio.PageRef{}, storeio.PageRef{}, false, layoutErr
	}
	leafPage, err := tx.AllocateNear(
		storeio.PagePrimaryLeaf, uint32(leafBytes),
		path.leafRoute.Ref.LogicalID,
		primaryLeafPlacementHint(path.leafRoute.Bucket, layout.DataStart),
	)
	if err != nil {
		return storeio.PageRef{}, storeio.PageRef{}, false, err
	}
	copy(leafPage.Bytes(), leafImage)
	if err := leafPage.Stage(); err != nil {
		return storeio.PageRef{}, storeio.PageRef{}, false, err
	}
	nextLeaf = leafPage.Ref()
	if path.directLeaf {
		if nextLeaf.Length <= storeio.DirectPrimaryLeafMaxBytes {
			nextPrimaryRoot = nextLeaf
		} else {
			promotedRoot, promoteErr := storeio.PromotePrimaryLeavesToCatalog(
				tx, []storeio.SegmentedTabletRouterLeaf{{LocalID: 0, Ref: nextLeaf}},
			)
			if promoteErr != nil {
				return storeio.PageRef{}, storeio.PageRef{}, false, promoteErr
			}
			nextPrimaryRoot = promotedRoot
			promotedDirectLeaf = true
		}
		if !c.primaryRouter.Load().CanUpdateLeaf(resident, nextLeaf, generation) {
			return storeio.PageRef{}, storeio.PageRef{}, false, storeio.ErrSegmentedTabletRouterCorrupt
		}
		if err := c.appendPrimaryRetirement(state, path.leafRoute.Ref); err != nil {
			return storeio.PageRef{}, storeio.PageRef{}, false, err
		}
		return nextLeaf, nextPrimaryRoot, promotedDirectLeaf, nil
	}
	anchorPage, err := tx.AllocateNear(
		storeio.PagePrimaryAnchor,
		storeio.SegmentedTabletRouterAnchorPageBytes,
		path.anchorRoute.Ref.LogicalID, path.anchorRoute.Ref.Offset,
	)
	if err != nil {
		return storeio.PageRef{}, storeio.PageRef{}, false, err
	}
	cow, err := path.tablet.RewriteHandle(
		c.primaryRootScratch, anchorPage.Bytes(), generation,
		path.leafRoute, nextLeaf, path.leafRoute.Zone, anchorPage.Ref(), &path.anchor,
	)
	if err != nil {
		return storeio.PageRef{}, storeio.PageRef{}, false, err
	}
	if err := anchorPage.Stage(); err != nil {
		return storeio.PageRef{}, storeio.PageRef{}, false, err
	}
	tabletPage, err := tx.AllocateNear(
		storeio.PageTabletRoute,
		storeio.GlobalTabletCatalogTabletBytes,
		path.tabletRoute.Ref.LogicalID, path.tabletRoute.Ref.Offset,
	)
	if err != nil {
		return storeio.PageRef{}, storeio.PageRef{}, false, err
	}
	locator, ok := path.tablet.LocatorRef()
	if !ok {
		return storeio.PageRef{}, storeio.PageRef{}, false, storeio.ErrGlobalTabletCatalogCorrupt
	}
	if err := c.stageTabletRootPage(tabletPage, generation, c.primaryMutationBounds(tx), locator, cow.Root); err != nil {
		return storeio.PageRef{}, storeio.PageRef{}, false, err
	}
	catalogRef, err := c.rewritePrimaryCatalogNode(
		tx, generation, path.catalog,
		path.catalogLease.Header().LogicalID, path.catalogRef.Offset,
		storeio.GlobalTabletCatalogNodeBytes, path.tabletRoute.ID, tabletPage.Ref(),
	)
	if err != nil {
		return storeio.PageRef{}, storeio.PageRef{}, false, err
	}
	childID, childRef := path.catalogRoute.ID, catalogRef
	if path.hasBranch {
		branchRef, allocateErr := c.rewritePrimaryCatalogNode(
			tx, generation, path.branch,
			path.branchLease.Header().LogicalID, path.branchRef.Offset,
			storeio.GlobalTabletCatalogNodeBytes, path.catalogRoute.ID, catalogRef,
		)
		if allocateErr != nil {
			return storeio.PageRef{}, storeio.PageRef{}, false, allocateErr
		}
		childID, childRef = path.rootRoute.ID, branchRef
	}
	rootRef, err := c.rewritePrimaryCatalogNode(
		tx, generation, path.root,
		state.root.PrimaryRoot.LogicalID, state.root.PrimaryRoot.Offset,
		state.root.PrimaryRoot.Length, childID, childRef,
	)
	if err != nil {
		return storeio.PageRef{}, storeio.PageRef{}, false, err
	}
	if !c.primaryRouter.Load().CanUpdateLeaf(resident, nextLeaf, generation) {
		return storeio.PageRef{}, storeio.PageRef{}, false, storeio.ErrSegmentedTabletRouterCorrupt
	}
	oldRefs := [...]storeio.PageRef{
		path.leafRoute.Ref, path.anchorRoute.Ref, path.tabletRoute.Ref, path.catalogRef,
	}
	if err := c.appendPrimaryRetirements(state, oldRefs[:]); err != nil {
		return storeio.PageRef{}, storeio.PageRef{}, false, err
	}
	if path.hasBranch {
		if err := c.appendPrimaryRetirement(state, path.branchRef); err != nil {
			return storeio.PageRef{}, storeio.PageRef{}, false, err
		}
	}
	if err := c.appendPrimaryRetirement(state, state.root.PrimaryRoot); err != nil {
		return storeio.PageRef{}, storeio.PageRef{}, false, err
	}
	return nextLeaf, rootRef, false, nil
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
		c.primaryWriteTxOptions(state, generation),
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
	}
	// Retire the superseded value's overflow chain, if the replaced or deleted key
	// held one, through the ordinary retirement accounting.
	if found {
		_, hasOldOverflow, cErr := c.collectOldPrimaryOverflowExtents(state, &path.leaf, key)
		if cErr != nil {
			return storeio.PageRef{}, false, false, cErr
		}
		if hasOldOverflow {
			for _, ref := range c.overflowRetireScratch {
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
	var nextPrimaryRoot storeio.PageRef
	var promotedDirectLeaf bool
	nextLeaf, nextPrimaryRoot, promotedDirectLeaf, err = c.stagePrimaryMutationLeafAndParents(
		tx, state, generation, resident, path, leafImage, leafBytes,
	)
	if err != nil {
		return storeio.PageRef{}, false, false, err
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
		documentCountAfterMutation(state.root.DocumentCount, deleting, found),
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
