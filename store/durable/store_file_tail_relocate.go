package durable

import (
	"errors"

	"github.com/thesyncim/vibedb/internal/storeio"
)

func (c *Table) relocateTailLeavesLocked() bool {
	if c.freeNonResident != 0 {
		return false
	}
	pendingFlush := 0
	movedAny := false
	defer func() {
		if pendingFlush > 0 && !c.closed {
			_ = c.flushPublishedPhysicalLocked()
		}
	}()
	startState := c.state.Load()
	if startState == nil {
		return false
	}
	budget := tailRelocateLeafBudget(c.totalReusableBytesLocked(), startState.fileEnd)
	if budget == 0 {
		return false
	}
	for range budget {
		if c.closed || c.leases.AnyActive() {
			return movedAny
		}
		if pendingFlush > 0 {
			retired := c.reclaimer.Stats()
			if c.committer.NeedsFrameCheckpointFor(c.options.maxTransactionPages) ||
				c.cache.DirtyCapacityAvailable() < c.options.maxTransactionBytes ||
				retired.Pending+64 >= retired.Capacity {
				if err := c.flushPublishedPhysicalLocked(); err != nil {
					pendingFlush = 0
					return movedAny
				}
				pendingFlush = 0
			}
		}
		state := c.state.Load()
		if state == nil || state.root.MigrationManifestOffset != 0 ||
			state.root.PrimaryRoot == (storeio.PageRef{}) {
			return movedAny
		}
		if tailRelocateLeafBudget(c.totalReusableBytesLocked(), state.fileEnd) == 0 {
			return movedAny
		}
		moved, err := c.relocateHighestTailLeafLocked(state)
		if err != nil || !moved {
			return movedAny
		}
		movedAny = true
		pendingFlush++
	}
	return movedAny
}

func (c *Table) hasLowerHoleForOverflowLocked(
	head storeio.PageRef, fileEnd uint64,
) bool {
	reusable := c.totalReusableBytesLocked()
	minOffset := fileEnd / 2
	if reusable*2 >= fileEnd {
		minOffset = fileEnd / 4
	}
	if head.Offset < minOffset {
		return false
	}
	want := uint64(head.Length)
	for _, ext := range c.reusable {
		if ext.Offset+want+tailRelocateMinFreeBytes >= head.Offset {
			return false
		}
		if ext.Length >= want {
			return true
		}
	}
	return false
}

var tailRelocateZeroFloor = [1]byte{0}

type tailRelocateTarget struct {
	route          storeio.ResidentPrimaryRoute
	floor          []byte
	lowOffset      uint64
	highestLive    uint64
	overflowDriven bool
}

func (c *Table) findTailRelocateTargetLocked(
	state *fileStoreState, router *storeio.ResidentPrimaryRouter,
) (tailRelocateTarget, bool) {
	var target storeio.ResidentPrimaryRoute
	var maxEnd uint64
	for rank := range router.Len() {
		route, ok := router.RouteAtRank(rank)
		if !ok {
			continue
		}
		end := route.Ref.Offset + uint64(route.Ref.Length)
		if end > maxEnd {
			maxEnd = end
			target = route
		}
	}
	if maxEnd == 0 {
		return tailRelocateTarget{}, false
	}
	_, targetFloor, _ := router.ResolveBucketFloor(target.Bucket)
	if len(targetFloor) == 0 {
		targetFloor = tailRelocateZeroFloor[:]
	}
	rootEnd := state.root.PrimaryRoot.Offset + uint64(state.root.PrimaryRoot.Length)
	plan := tailRelocateTarget{
		route:       target,
		floor:       targetFloor,
		lowOffset:   c.reusable[0].Offset,
		highestLive: max(maxEnd, rootEnd),
	}
	// Require a free hole near the front that can meaningfully pull the
	// highest live page (leaf, primary root, or overflow chain) down toward
	// DataStart.
	if plan.highestLive <= plan.lowOffset+tailRelocateMinFreeBytes {
		var ok bool
		if plan, ok = c.findTailOverflowTargetLocked(state, router, plan.lowOffset); !ok {
			return tailRelocateTarget{}, false
		}
	}
	if !c.hasLowHoleForTailTargetLocked(state, plan) {
		return tailRelocateTarget{}, false
	}
	return plan, true
}

func (c *Table) findTailOverflowTargetLocked(
	state *fileStoreState, router *storeio.ResidentPrimaryRouter, lowOffset uint64,
) (tailRelocateTarget, bool) {
	// All leaves and PrimaryRoot are already at low offsets. When >=25% of
	// the file is free yet the trailing free extent is small, high-offset
	// PageOverflow chains owned by a surviving leaf may be pinning the tail.
	if c.trailingReusableBytesLocked(state.fileEnd) >= state.fileEnd/4 {
		return tailRelocateTarget{}, false
	}
	bounds := c.primaryLeafBounds(state)
	var maxOverflowEnd uint64
	var overflowTarget storeio.ResidentPrimaryRoute
	nLeaves := router.Len()
	overflowScanCap := tailOverflowScanMaxLeaves
	if c.totalReusableBytesLocked()*2 >= state.fileEnd {
		overflowScanCap = tailOverflowScanMaxLeavesHigh
	}
	scanLimit := min(nLeaves, overflowScanCap)
	startRank := 0
	if nLeaves > 0 {
		startRank = c.tailOverflowScanCursor % nLeaves
		c.tailOverflowScanCursor = (startRank + scanLimit) % nLeaves
	}
	for step := range scanLimit {
		rank := (startRank + step) % nLeaves
		route, ok := router.RouteAtRank(rank)
		if !ok {
			continue
		}
		if end := c.highestRelocatableOverflowEndLocked(state.fileEnd, bounds, route); end > maxOverflowEnd {
			maxOverflowEnd = end
			overflowTarget = route
		}
	}
	if maxOverflowEnd <= lowOffset+tailRelocateMinFreeBytes {
		return tailRelocateTarget{}, false
	}
	_, targetFloor, _ := router.ResolveBucketFloor(overflowTarget.Bucket)
	if len(targetFloor) == 0 {
		targetFloor = tailRelocateZeroFloor[:]
	}
	return tailRelocateTarget{
		route:          overflowTarget,
		floor:          targetFloor,
		lowOffset:      lowOffset,
		highestLive:    maxOverflowEnd,
		overflowDriven: true,
	}, true
}

func (c *Table) highestRelocatableOverflowEndLocked(
	fileEnd uint64,
	bounds storeio.CommonPrimaryLeafBounds,
	route storeio.ResidentPrimaryRoute,
) uint64 {
	lease, acqErr := c.cache.Acquire(route.Ref)
	if acqErr != nil {
		return 0
	}
	defer lease.Release()
	payload := lease.Payload()
	class := storeio.PrimaryLeafClassPayload(payload)
	if class == storeio.CommonPrimaryLeafColumnar {
		// Columnar "VCSB" leaves are self-contained and hold no overflow chains.
		return 0
	}
	var maxEnd uint64
	if class == storeio.CommonPrimaryLeafCompact {
		stripe, ok := storeio.AdmittedCachedCompactPrimaryStripe(
			lease.Header(), payload, c.storeID, route.Bucket,
		)
		if !ok || !stripe.HasOverflowRows() {
			return 0
		}
		for row := range stripe.Len() {
			ref, isOv := stripe.OverflowRef(row)
			if !isOv || !c.hasLowerHoleForOverflowLocked(ref, fileEnd) {
				continue
			}
			maxEnd = max(maxEnd, ref.Offset+uint64(ref.Length))
		}
		return maxEnd
	}
	view := storeio.AdmittedCommonPrimaryLeaf(
		lease.Page(), c.storeID, route.Bucket, bounds,
	)
	if !view.HasOverflowRows() {
		return 0
	}
	it := view.AllRows()
	for {
		_, raw, isOverflow, ok := it.NextRawBorrowed()
		if !ok {
			break
		}
		if !isOverflow {
			continue
		}
		ref := storeio.DecodePrimaryOverflowRef(raw)
		if !c.hasLowerHoleForOverflowLocked(ref, fileEnd) {
			continue
		}
		maxEnd = max(maxEnd, ref.Offset+uint64(ref.Length))
	}
	return maxEnd
}

func (c *Table) hasLowHoleForTailTargetLocked(
	state *fileStoreState, plan tailRelocateTarget,
) bool {
	// Ensure a low hole can actually hold the primary root (the actual catalog
	// root, or the direct leaf itself) or target leaf.
	needBytes := uint64(plan.route.Ref.Length)
	if state.root.PrimaryRoot.Kind == storeio.PagePrimaryCatalog {
		needBytes = max(needBytes, uint64(state.root.PrimaryRoot.Length))
	}
	if plan.overflowDriven {
		needBytes = uint64(c.options.PageSize)
	}
	for _, ext := range c.reusable {
		if ext.Offset+needBytes+tailReclaimMinBytes >= plan.highestLive {
			break
		}
		if ext.Length >= needBytes {
			return true
		}
	}
	return false
}

func (c *Table) stageTailRelocatedLeafLocked(
	tx *storeio.WriteTransaction,
	state *fileStoreState,
	path *filePrimaryMutationPath,
	generation uint64,
	ovReloc *tailOverflowReloc,
) (nextLeaf storeio.PageRef, aborted bool, err error) {
	leafBounds := c.primaryLeafBounds(state)
	freeFoldReserve := c.freeFoldPageLimitFor(c.freeFoldLimit) +
		storeio.FreeLogMaxIndexPages + storeio.FreeLogMaxDeltaPages + 12
	maxOverflowPages := tailRelocateMaxOverflowPages
	if c.totalReusableBytesLocked()*2 >= state.fileEnd {
		maxOverflowPages = tailRelocateMaxOverflowPagesHigh
	}
	ovReloc.budget = min(maxOverflowPages, max(0, tx.RemainingPages()-freeFoldReserve))

	var leafPage storeio.TransactionPage
	srcLeafPage := path.leafLease.Page()
	if storeio.PrimaryLeafClass(srcLeafPage) == storeio.CommonPrimaryLeafColumnar {
		leafPage, err = allocateAndCopyTailLeaf(tx, path, srcLeafPage, generation)
	} else if storeio.PrimaryLeafClassPayload(path.leafLease.Payload()) == storeio.CommonPrimaryLeafCompact {
		leafPage, aborted, err = c.stageCompactTailLeafLocked(tx, state, path, generation, leafBounds, ovReloc)
	} else {
		leafPage, err = c.stageCommonTailLeafLocked(tx, state, path, generation, leafBounds, ovReloc)
	}
	if err != nil || aborted {
		return storeio.PageRef{}, aborted, err
	}
	if err = leafPage.Stage(); err != nil {
		return storeio.PageRef{}, false, err
	}
	return leafPage.Ref(), false, nil
}

func allocateAndCopyTailLeaf(
	tx *storeio.WriteTransaction,
	path *filePrimaryMutationPath,
	srcLeafPage []byte,
	generation uint64,
) (storeio.TransactionPage, error) {
	leafPage, err := tx.AllocateLow(
		storeio.PagePrimaryLeaf, path.leafRoute.Ref.Length, path.leafRoute.Ref.LogicalID,
	)
	if err != nil {
		return storeio.TransactionPage{}, err
	}
	if err = storeio.CopyPageWithGeneration(leafPage.Bytes(), srcLeafPage, generation); err != nil {
		return storeio.TransactionPage{}, err
	}
	return leafPage, nil
}

func (c *Table) stageCompactTailLeafLocked(
	tx *storeio.WriteTransaction,
	state *fileStoreState,
	path *filePrimaryMutationPath,
	generation uint64,
	leafBounds storeio.CommonPrimaryLeafBounds,
	ovReloc *tailOverflowReloc,
) (storeio.TransactionPage, bool, error) {
	stripe, ok := storeio.AdmittedCachedCompactPrimaryStripe(
		path.leafLease.Header(), path.leafLease.Payload(), c.storeID, path.leafRoute.Bucket,
	)
	if !ok {
		return storeio.TransactionPage{}, false, storeio.ErrCommonPrimaryLeafCorrupt
	}
	needsOverflowReloc := false
	if ovReloc.budget > 0 && stripe.HasOverflowRows() {
		for row := range stripe.Len() {
			if ref, isOv := stripe.OverflowRef(row); isOv &&
				c.hasLowerHoleForOverflowLocked(ref, state.fileEnd) {
				needsOverflowReloc = true
				break
			}
		}
	}
	if !needsOverflowReloc {
		leafPage, err := allocateAndCopyTailLeaf(tx, path, path.leafLease.Page(), generation)
		return leafPage, false, err
	}
	records, err := stripe.RenderRecordsWithScratch(c.primaryLeafMutationScratch)
	if err != nil {
		return storeio.TransactionPage{}, false, err
	}
	for row := range records {
		if !records[row].Value.IsOverflow() {
			continue
		}
		newHead, relocErr := c.relocateOverflowChainLowLocked(
			tx, state.fileEnd, records[row].Value.Overflow,
			leafBounds, generation, ovReloc,
		)
		if relocErr != nil {
			return storeio.TransactionPage{}, false, relocErr
		}
		records[row].Value.Overflow = newHead
	}
	leafHeader := stripe.Header()
	leafHeader.Generation = generation
	image, encErr := storeio.EncodeBestCompactPrimaryStripe(
		c.primaryLeafScratch, leafHeader, c.storeID,
		records, c.primaryUnifiedBuilder,
	)
	if encErr != nil {
		if errors.Is(encErr, storeio.ErrCommonPrimaryLeafFull) {
			return storeio.TransactionPage{}, true, nil
		}
		return storeio.TransactionPage{}, false, encErr
	}
	if path.directLeaf && uint32(len(image)) > storeio.DirectPrimaryLeafMaxBytes {
		return storeio.TransactionPage{}, true, nil
	}
	leafPage, err := tx.AllocateLow(
		storeio.PagePrimaryLeaf, uint32(len(image)), path.leafRoute.Ref.LogicalID,
	)
	if err != nil {
		return storeio.TransactionPage{}, false, err
	}
	copy(leafPage.Bytes(), image)
	return leafPage, false, nil
}

func (c *Table) stageCommonTailLeafLocked(
	tx *storeio.WriteTransaction,
	state *fileStoreState,
	path *filePrimaryMutationPath,
	generation uint64,
	leafBounds storeio.CommonPrimaryLeafBounds,
	ovReloc *tailOverflowReloc,
) (storeio.TransactionPage, error) {
	srcLeafPage := path.leafLease.Page()
	leafPage, err := tx.AllocateLow(
		storeio.PagePrimaryLeaf, path.leafRoute.Ref.Length, path.leafRoute.Ref.LogicalID,
	)
	if err != nil {
		return storeio.TransactionPage{}, err
	}
	leafView := storeio.AdmittedCommonPrimaryLeaf(
		srcLeafPage, c.storeID, path.leafRoute.Bucket, leafBounds,
	)
	if ovReloc.budget <= 0 || !leafView.HasOverflowRows() {
		if err = storeio.CopyPageWithGeneration(leafPage.Bytes(), srcLeafPage, generation); err != nil {
			return storeio.TransactionPage{}, err
		}
		return leafPage, nil
	}
	header := path.leafLease.Header()
	header.Generation = generation
	payload, err := storeio.InitPage(leafPage.Bytes(), header)
	if err != nil {
		return storeio.TransactionPage{}, err
	}
	copy(payload, path.leafLease.Payload())
	if err = leafView.RewriteOverflowRefs(
		payload, func(head storeio.PageRef) (storeio.PageRef, error) {
			return c.relocateOverflowChainLowLocked(
				tx, state.fileEnd, head, leafBounds, generation, ovReloc,
			)
		},
	); err != nil {
		return storeio.TransactionPage{}, err
	}
	if _, err = storeio.SealPage(leafPage.Bytes()); err != nil {
		return storeio.TransactionPage{}, err
	}
	return leafPage, nil
}

func tailRelocationImproved(
	newMaxEnd uint64,
	state *fileStoreState,
	plan tailRelocateTarget,
	ovReloc *tailOverflowReloc,
) bool {
	if len(ovReloc.retired) > 0 {
		return ovReloc.newMaxEnd < ovReloc.oldMaxEnd && newMaxEnd <= state.fileEnd
	}
	return !plan.overflowDriven && newMaxEnd < plan.highestLive
}

func (c *Table) stageTailRelocatedDirectRootLocked(
	state *fileStoreState,
	router *storeio.ResidentPrimaryRouter,
	plan tailRelocateTarget,
	nextLeaf storeio.PageRef,
	generation uint64,
	ovReloc *tailOverflowReloc,
) (storeio.PageRef, bool, error) {
	if !router.CanUpdateLeaf(plan.route, nextLeaf, generation) {
		return storeio.PageRef{}, false, storeio.ErrSegmentedTabletRouterCorrupt
	}
	newMaxEnd := nextLeaf.Offset + uint64(nextLeaf.Length)
	if !tailRelocationImproved(newMaxEnd, state, plan, ovReloc) {
		return storeio.PageRef{}, true, nil
	}
	for _, ref := range ovReloc.retired {
		if err := c.appendPrimaryRetirement(state, ref); err != nil {
			return storeio.PageRef{}, false, err
		}
	}
	if err := c.appendPrimaryRetirement(state, state.root.PrimaryRoot); err != nil {
		return storeio.PageRef{}, false, err
	}
	return nextLeaf, false, nil
}

func (c *Table) stageTailRelocatedTabletLocked(
	tx *storeio.WriteTransaction,
	path *filePrimaryMutationPath,
	generation uint64,
	lowOffset uint64,
	cow storeio.SegmentedTabletRouterCOWResult,
) (tabletRef, locator, retiredLocator storeio.PageRef, err error) {
	tabletPage, err := tx.AllocateLow(
		storeio.PageTabletRoute,
		storeio.GlobalTabletCatalogTabletBytes,
		path.tabletRoute.Ref.LogicalID,
	)
	if err != nil {
		return storeio.PageRef{}, storeio.PageRef{}, storeio.PageRef{}, err
	}
	locator, ok := path.tablet.LocatorRef()
	if !ok {
		return storeio.PageRef{}, storeio.PageRef{}, storeio.PageRef{}, storeio.ErrGlobalTabletCatalogCorrupt
	}
	if locator != (storeio.PageRef{}) && locator.Offset > lowOffset+tailRelocateMinFreeBytes {
		locatorLease, locErr := c.cache.Acquire(locator)
		if locErr != nil {
			return storeio.PageRef{}, storeio.PageRef{}, storeio.PageRef{}, locErr
		}
		locatorPage, locAllocErr := tx.AllocateLow(
			locator.Kind, locator.Length, locator.LogicalID,
		)
		if locAllocErr != nil {
			locatorLease.Release()
			return storeio.PageRef{}, storeio.PageRef{}, storeio.PageRef{}, locAllocErr
		}
		locCopyErr := storeio.CopyPageWithGeneration(
			locatorPage.Bytes(), locatorLease.Page(), generation,
		)
		locatorLease.Release()
		if locCopyErr != nil {
			return storeio.PageRef{}, storeio.PageRef{}, storeio.PageRef{}, locCopyErr
		}
		if err = locatorPage.Stage(); err != nil {
			return storeio.PageRef{}, storeio.PageRef{}, storeio.PageRef{}, err
		}
		retiredLocator = locator
		locator = locatorPage.Ref()
	}
	bounds := c.primaryMutationBounds(tx)
	if _, err = storeio.EncodeGlobalTabletCatalogTabletRoot(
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
		return storeio.PageRef{}, storeio.PageRef{}, storeio.PageRef{}, err
	}
	if err = tabletPage.Stage(); err != nil {
		return storeio.PageRef{}, storeio.PageRef{}, storeio.PageRef{}, err
	}
	return tabletPage.Ref(), locator, retiredLocator, nil
}

func (c *Table) stageTailRelocatedCatalogPathLocked(
	tx *storeio.WriteTransaction,
	state *fileStoreState,
	path *filePrimaryMutationPath,
	router *storeio.ResidentPrimaryRouter,
	plan tailRelocateTarget,
	nextLeaf storeio.PageRef,
	generation uint64,
	ovReloc *tailOverflowReloc,
) (storeio.PageRef, bool, error) {
	anchorPage, err := tx.AllocateLow(
		storeio.PagePrimaryAnchor,
		storeio.SegmentedTabletRouterAnchorPageBytes,
		path.anchorRoute.Ref.LogicalID,
	)
	if err != nil {
		return storeio.PageRef{}, false, err
	}
	cow, err := path.tablet.RewriteHandle(
		c.primaryRootScratch,
		anchorPage.Bytes(),
		generation, path.leafRoute, nextLeaf,
		path.leafRoute.Zone, anchorPage.Ref(), &path.anchor,
	)
	if err != nil {
		return storeio.PageRef{}, false, err
	}
	if err = anchorPage.Stage(); err != nil {
		return storeio.PageRef{}, false, err
	}
	tabletRef, locator, retiredLocator, err := c.stageTailRelocatedTabletLocked(
		tx, path, generation, plan.lowOffset, cow,
	)
	if err != nil {
		return storeio.PageRef{}, false, err
	}
	catalogPage, err := tx.AllocateLow(
		storeio.PagePrimaryCatalog,
		storeio.GlobalTabletCatalogNodeBytes,
		path.catalogLease.Header().LogicalID,
	)
	if err != nil {
		return storeio.PageRef{}, false, err
	}
	if _, err = path.catalog.RewriteHandle(
		catalogPage.Bytes(), generation, c.primaryMutationBounds(tx),
		path.tabletRoute.ID, tabletRef,
	); err != nil {
		return storeio.PageRef{}, false, err
	}
	if err = catalogPage.Stage(); err != nil {
		return storeio.PageRef{}, false, err
	}
	childID := path.catalogRoute.ID
	childRef := catalogPage.Ref()
	if path.hasBranch {
		branchPage, allocateErr := tx.AllocateLow(
			storeio.PagePrimaryCatalog,
			storeio.GlobalTabletCatalogNodeBytes,
			path.branchLease.Header().LogicalID,
		)
		if allocateErr != nil {
			return storeio.PageRef{}, false, allocateErr
		}
		if _, err = path.branch.RewriteHandle(
			branchPage.Bytes(), generation, c.primaryMutationBounds(tx),
			path.catalogRoute.ID, catalogPage.Ref(),
		); err != nil {
			return storeio.PageRef{}, false, err
		}
		if err = branchPage.Stage(); err != nil {
			return storeio.PageRef{}, false, err
		}
		childID = path.rootRoute.ID
		childRef = branchPage.Ref()
	}
	rootPage, err := tx.AllocateLow(
		storeio.PagePrimaryCatalog,
		state.root.PrimaryRoot.Length,
		state.root.PrimaryRoot.LogicalID,
	)
	if err != nil {
		return storeio.PageRef{}, false, err
	}
	if _, err = path.root.RewriteHandle(
		rootPage.Bytes(), generation, c.primaryMutationBounds(tx), childID, childRef,
	); err != nil {
		return storeio.PageRef{}, false, err
	}
	if err = rootPage.Stage(); err != nil {
		return storeio.PageRef{}, false, err
	}
	if !router.CanUpdateLeaf(plan.route, nextLeaf, generation) {
		return storeio.PageRef{}, false, storeio.ErrSegmentedTabletRouterCorrupt
	}
	// Check every newly allocated page in the relocation so we never commit a
	// relocation that spilled above highestLive (or grew fileEnd).
	newMaxEnd := max(
		nextLeaf.Offset+uint64(nextLeaf.Length),
		anchorPage.Ref().Offset+uint64(anchorPage.Ref().Length),
		tabletRef.Offset+uint64(tabletRef.Length),
		catalogPage.Ref().Offset+uint64(catalogPage.Ref().Length),
		childRef.Offset+uint64(childRef.Length),
		rootPage.Ref().Offset+uint64(rootPage.Ref().Length),
	)
	if retiredLocator != (storeio.PageRef{}) {
		newMaxEnd = max(newMaxEnd, locator.Offset+uint64(locator.Length))
	}
	if !tailRelocationImproved(newMaxEnd, state, plan, ovReloc) {
		return storeio.PageRef{}, true, nil
	}
	if err = c.retireTailRelocatedCatalogPagesLocked(state, path, ovReloc, retiredLocator); err != nil {
		return storeio.PageRef{}, false, err
	}
	return rootPage.Ref(), false, nil
}

func (c *Table) retireTailRelocatedCatalogPagesLocked(
	state *fileStoreState,
	path *filePrimaryMutationPath,
	ovReloc *tailOverflowReloc,
	retiredLocator storeio.PageRef,
) error {
	for _, ref := range [...]storeio.PageRef{
		path.leafRoute.Ref,
		path.anchorRoute.Ref,
		path.tabletRoute.Ref,
		path.catalogRef,
	} {
		if err := c.appendPrimaryRetirement(state, ref); err != nil {
			return err
		}
	}
	for _, ref := range ovReloc.retired {
		if err := c.appendPrimaryRetirement(state, ref); err != nil {
			return err
		}
	}
	if retiredLocator != (storeio.PageRef{}) {
		if err := c.appendPrimaryRetirement(state, retiredLocator); err != nil {
			return err
		}
	}
	if path.hasBranch {
		if err := c.appendPrimaryRetirement(state, path.branchRef); err != nil {
			return err
		}
	}
	return c.appendPrimaryRetirement(state, state.root.PrimaryRoot)
}

func (c *Table) publishTailRelocationLocked(
	tx *storeio.WriteTransaction,
	state *fileStoreState,
	router *storeio.ResidentPrimaryRouter,
	target storeio.ResidentPrimaryRoute,
	nextLeaf storeio.PageRef,
	nextPrimaryRoot storeio.PageRef,
	generation uint64,
) error {
	freeLog, err := c.syncFreeLogFor(tx, state, c.freeFoldLimit)
	if err != nil {
		return err
	}
	nextState, nextInline, err := c.stagePrimaryState(
		tx, state, generation, nextPrimaryRoot,
		freeLog.head, freeLog.inline, state.root.DocumentCount,
	)
	if err != nil {
		return err
	}
	if err = c.reserveFileRetirements(); err != nil {
		return err
	}
	c.snapshotGate.Lock()
	c.beginReaderFence()
	if err = tx.PublishInline(nextState.root, nextInline); err == nil {
		router.UpdateLeaf(target, nextLeaf, generation)
		c.pageValidator.update(nextState)
		c.declareSameRows(nextState.root.Generation)
		c.publishFileState(nextState)
	}
	c.endReaderFence()
	c.snapshotGate.Unlock()
	if err != nil {
		_ = c.reclaimer.CancelRetiredGeneration(state.root.Generation)
		return err
	}
	c.finalizeReusable()
	c.commitFreeLog(freeLog)
	c.inlineFree = nextInline
	return nil
}

func (c *Table) relocateHighestTailLeafLocked(state *fileStoreState) (moved bool, err error) {
	router := c.primaryRouter.Load()
	if router == nil || router.Len() == 0 || len(c.reusable) == 0 {
		return false, nil
	}
	if err := c.ensurePrimaryExactHydratedLocked(); err != nil {
		return false, err
	}
	plan, ok := c.findTailRelocateTargetLocked(state, router)
	if !ok {
		return false, nil
	}

	var path filePrimaryMutationPath
	if err := c.acquirePrimaryRoutingPath(&path, state, plan.floor, plan.route); err != nil {
		return false, err
	}
	defer path.Release()

	generation := state.root.Generation + 1
	if generation == 0 || generation >= uint64(1)<<48 {
		return false, storeio.ErrGenerationOrder
	}
	c.retireScratch = c.retireScratch[:0]
	tx, err := c.beginWriteTransaction(
		c.options.maxTransactionPages,
		storeio.WriteTransactionOptions{
			StoreID: c.storeID, Generation: generation,
			PageSize: uint32(c.options.PageSize), FileEnd: state.fileEnd,
			NextLogicalID: state.root.NextLogicalID, Reusable: c.reusable,
			ReuseJournal: c.reuseJournal, ReusableIndex: &c.freeExtentIndex,
		},
	)
	if err != nil {
		return false, err
	}
	defer func() {
		if err != nil {
			err = errors.Join(err, tx.Abort())
		}
	}()

	var ovReloc tailOverflowReloc
	nextLeaf, aborted, err := c.stageTailRelocatedLeafLocked(tx, state, &path, generation, &ovReloc)
	if err != nil {
		return false, err
	}
	if aborted {
		_ = tx.Abort()
		return false, nil
	}

	var nextPrimaryRoot storeio.PageRef
	if path.directLeaf {
		nextPrimaryRoot, aborted, err = c.stageTailRelocatedDirectRootLocked(
			state, router, plan, nextLeaf, generation, &ovReloc,
		)
	} else {
		nextPrimaryRoot, aborted, err = c.stageTailRelocatedCatalogPathLocked(
			tx, state, &path, router, plan, nextLeaf, generation, &ovReloc,
		)
	}
	if err != nil {
		return false, err
	}
	if aborted {
		_ = tx.Abort()
		return false, nil
	}
	if err = c.publishTailRelocationLocked(
		tx, state, router, plan.route, nextLeaf, nextPrimaryRoot, generation,
	); err != nil {
		return false, err
	}
	return true, nil
}

type tailOverflowReloc struct {
	budget    int
	oldMaxEnd uint64
	newMaxEnd uint64
	retired   []storeio.PageRef
}

func (c *Table) relocateOverflowChainLowLocked(
	tx *storeio.WriteTransaction,
	fileEnd uint64,
	head storeio.PageRef,
	leafBounds storeio.CommonPrimaryLeafBounds,
	generation uint64,
	reloc *tailOverflowReloc,
) (storeio.PageRef, error) {
	if reloc.budget <= 0 || !c.hasLowerHoleForOverflowLocked(head, fileEnd) {
		return head, nil
	}
	extents, err := c.collectPrimaryOverflowExtents(nil, head, leafBounds)
	if err != nil {
		return storeio.PageRef{}, err
	}
	if len(extents) == 0 || len(extents) > reloc.budget {
		return head, nil
	}
	resolved, err := c.appendPrimaryOverflowValue(
		c.overflowValueScratch[:0], head, leafBounds,
	)
	if err != nil {
		return storeio.PageRef{}, err
	}
	c.overflowValueScratch = resolved
	newHead, err := c.stagePrimaryOverflowChainLow(tx, resolved, generation)
	if err != nil {
		return storeio.PageRef{}, err
	}
	for _, ext := range extents {
		reloc.oldMaxEnd = max(reloc.oldMaxEnd, ext.Offset+uint64(ext.Length))
	}
	for _, staged := range c.overflowChainScratch {
		ref := staged.Ref()
		reloc.newMaxEnd = max(reloc.newMaxEnd, ref.Offset+uint64(ref.Length))
	}
	reloc.retired = append(reloc.retired, extents...)
	reloc.budget -= len(extents)
	return newHead, nil
}

func (c *Table) advanceFreeReclaimRootLocked() (err error) {
	state := c.state.Load()
	if state == nil || c.closed {
		return ErrClosed
	}
	if !c.shouldAdvanceTailReclaimLocked(state) {
		return nil
	}
	if err := c.refreshReusableFor(
		state, c.options.singleDocumentTransactionPages, c.options.freeFoldLimit,
	); err != nil {
		return err
	}
	generation := state.root.Generation + 1
	if generation == 0 || generation >= uint64(1)<<48 {
		return storeio.ErrGenerationOrder
	}
	c.retireScratch = c.retireScratch[:0]
	tx, err := c.beginWriteTransaction(
		c.options.singleDocumentTransactionPages,
		storeio.WriteTransactionOptions{
			StoreID: c.storeID, Generation: generation,
			PageSize: uint32(c.options.PageSize), FileEnd: state.fileEnd,
			NextLogicalID: state.root.NextLogicalID, Reusable: c.reusable,
			ReuseJournal: c.reuseJournal, ReusableIndex: &c.freeExtentIndex,
			ReusablePromoter: c.reusableExtentPromoter(),
		},
	)
	if err != nil {
		return err
	}
	reserved := false
	defer func() {
		if err != nil {
			if reserved {
				_ = c.reclaimer.CancelRetiredGeneration(state.root.Generation)
			}
			err = errors.Join(err, tx.Abort())
		}
	}()
	if c.hasHighFreeLogPagesLocked(state.fileEnd) {
		c.markHighFreeSegmentsDirtyLocked(state.fileEnd)
		c.freeFoldRequired = true
	}
	freeLog, err := c.syncFreeLogFor(tx, state, c.options.freeFoldLimit)
	if err != nil {
		return err
	}
	next := c.nextFileState(state.root, tx.FileEnd(), freeLog.head)
	next.root.Generation = generation
	next.root.NextLogicalID = tx.NextLogicalID()
	nextInline := *freeLog.inline
	if err = c.reserveFileRetirements(); err != nil {
		return err
	}
	reserved = true
	c.snapshotGate.Lock()
	c.beginReaderFence()
	if err = tx.PublishInline(next.root, nextInline); err == nil {
		if router := c.primaryRouter.Load(); router != nil {
			router.AdvanceGeneration(generation)
		}
		c.pageValidator.update(next)
		c.declareSameRows(next.root.Generation)
		c.publishFileState(next)
	}
	c.endReaderFence()
	c.snapshotGate.Unlock()
	if err != nil {
		return err
	}
	reserved = false
	c.finalizeReusable()
	c.commitFreeLog(freeLog)
	c.inlineFree = nextInline
	return c.flushPublishedPhysicalLocked()
}
