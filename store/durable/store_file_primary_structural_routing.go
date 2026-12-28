package durable

import (
	"github.com/thesyncim/vibedb/internal/storeio"
)

// structuralRouting stages the new on-disk graph and prepares its resident
// router. Only install, under the reader fence, may publish the router.
type structuralRouting struct {
	table      *Table
	tx         *storeio.WriteTransaction
	state      *fileStoreState
	local      *primaryLocalizedLeafSplit
	macro      *primaryMacroTabletSplit
	leaves     []storeio.SegmentedTabletRouterLeaf
	generation uint64
	tabletID   uint32

	nextRouter            *storeio.ResidentPrimaryRouter
	updates               storeio.TabletUpdates
	catalog               primaryCatalogStructuralResult
	staged, retired       uint64
	stable, reuse, rotate bool
}

func (r *structuralRouting) stage(path *filePrimaryMutationPath, edits *columnarStage, routerScratch []byte, retiredLeaves []storeio.PageRef, part *structuralPart) error {
	c, finalLeaves := r.table, r.leaves
	isLocalized := r.local != nil
	if !isLocalized && (len(finalLeaves) == 0 || len(finalLeaves[0].Fence) != 0) {
		return storeio.ErrSegmentedTabletRouterCorrupt
	}
	var layout *storeio.TabletLayout
	pageCount := 0
	if !isLocalized {
		if edits != nil {
			layout = &edits.layout
		} else {
			planned, planErr := storeio.PlanTabletLayout(finalLeaves)
			if planErr != nil {
				return planErr
			}
			layout = &planned
		}
		pageCount = layout.PageCount()
	}
	if !isLocalized && (pageCount == 0 || pageCount > storeio.SegmentedTabletRouterMaxPages) {
		c.primaryMacroSplitRequired.Add(1)
		return ErrPrimaryMacroSplitRequired
	}
	if !isLocalized {
		if r.macro == nil && edits != nil {
			r.prepareUpdates(edits)
		}
		if !r.reuse && !r.rotate && part == nil {
			if err := r.replaceTablets(); err != nil {
				return err
			}
		}
	}
	if path.directLeaf {
		return r.stageDirect(retiredLeaves)
	}
	return r.stageTablet(path, edits, layout, routerScratch, retiredLeaves)
}

func (r *structuralRouting) prepareUpdates(edits *columnarStage) {
	c, tabletID, generation := r.table, r.tabletID, r.generation
	r.updates, r.stable = edits.prepare(c.primaryRouter.Load(), tabletID, generation)
	r.reuse = r.stable && (!c.anyActiveReaders() || c.columnarRoutesPrivate(tabletID))
	if r.stable && !r.reuse && c.syncJournalLane() {
		if previous := c.previousColumnarRouter(tabletID); previous != nil {
			// The spare may be several rewrites behind. Validate and refresh
			// every handle, even when this particular edit was sparse.
			r.updates, r.rotate = previous.PrepareTabletUpdates(tabletID, r.leaves, generation)
			if r.rotate {
				r.nextRouter = previous
			}
		}
	}
}

func (r *structuralRouting) replaceTablets() error {
	tabletID, macro := r.tabletID, r.macro
	tablets := []storeio.ResidentPrimaryTabletReplacement{{
		TabletID: tabletID,
		Leaves:   r.leaves,
	}}
	if macro != nil {
		tablets = append(tablets, storeio.ResidentPrimaryTabletReplacement{
			TabletID: macro.tabletID,
			Floor:    macro.floor,
			Leaves:   macro.leaves,
		})
	}
	var err error
	r.nextRouter, err = r.table.primaryRouter.Load().ReplaceTablets(tabletID, tablets, r.generation)
	return err
}

func (r *structuralRouting) stageDirect(retiredLeaves []storeio.PageRef) error {
	c, state, finalLeaves := r.table, r.state, r.leaves
	if r.macro != nil || len(finalLeaves) == 0 {
		return storeio.ErrSegmentedTabletRouterCorrupt
	}
	if len(finalLeaves) == 1 &&
		finalLeaves[0].Ref.Length <= storeio.DirectPrimaryLeafMaxBytes {
		if finalLeaves[0].LocalID != 0 ||
			finalLeaves[0].Ref.Kind != storeio.PagePrimaryLeaf ||
			finalLeaves[0].Ref.LogicalID != storeio.PrimaryLeafLogicalIDBase {
			return storeio.ErrSegmentedTabletRouterCorrupt
		}
		r.catalog = primaryCatalogStructuralResult{
			root: finalLeaves[0].Ref,
		}
	} else {
		promotedRoot, promoteErr := storeio.PromotePrimaryLeavesToCatalog(
			r.tx, finalLeaves,
		)
		if promoteErr != nil {
			return promoteErr
		}
		r.catalog = primaryCatalogStructuralResult{
			root:            promotedRoot,
			allocatedLeaves: 1,
		}
	}
	for _, ref := range retiredLeaves {
		if err := c.appendPrimaryRetirement(state, ref); err != nil {
			return err
		}
	}
	return nil
}

func (r *structuralRouting) stageTablet(path *filePrimaryMutationPath, edits *columnarStage, layout *storeio.TabletLayout, routerScratch []byte, retiredLeaves []storeio.PageRef) error {
	c, tx, tabletID := r.table, r.tx, r.tabletID
	state, generation, macro := r.state, r.generation, r.macro
	oldLocator, ok := path.tablet.LocatorRef()
	if !ok {
		return storeio.ErrGlobalTabletCatalogCorrupt
	}
	locatorLogical, ok := storeio.GlobalTabletCatalogLocatorLogicalID(tabletID)
	if !ok {
		return storeio.ErrGlobalTabletCatalogCorrupt
	}
	locatorPage, err := tx.AllocateNear(
		storeio.PagePrimaryLocator, storeio.GlobalTabletCatalogLocatorBytes,
		locatorLogical, oldLocator.Offset,
	)
	if err != nil {
		return err
	}
	tabletPage, err := tx.AllocateNear(
		storeio.PageTabletRoute, storeio.GlobalTabletCatalogTabletBytes,
		path.tabletRoute.Ref.LogicalID, path.tabletRoute.Ref.Offset,
	)
	if err != nil {
		return err
	}
	// Whole-tablet rebuilds remain the fallback for batch topology and removing
	// the only row in an anchor. Localized edits rewrite exactly the selected
	// anchor (plus one new anchor only for the scalar split path when its exact
	// encoded-byte capacity requires it), locator, and segmented root.
	var oldAnchorRefs []storeio.PageRef
	var smallOldAnchors [4]storeio.PageRef
	var rawRoot []byte
	if r.local != nil {
		smallOldAnchors[0] = path.anchorRoute.Ref
		oldAnchorRefs = smallOldAnchors[:1]
		rawRoot, err = r.stageLocalAnchors(path, oldLocator, locatorPage)
	} else {
		// Allocate every anchor page (COW copies of the live stable IDs, fresh
		// for any trailing IDs), then encode the complete bounded tablet.
		anchorCount := path.tablet.AnchorCount()
		if anchorCount <= len(smallOldAnchors) {
			oldAnchorRefs = smallOldAnchors[:anchorCount]
		} else {
			oldAnchorRefs = make([]storeio.PageRef, anchorCount)
		}
		for rank := 0; rank < anchorCount; rank++ {
			route, routeOK := path.tablet.AnchorAt(rank)
			if !routeOK || int(route.PageID) >= len(oldAnchorRefs) {
				return storeio.ErrGlobalTabletCatalogCorrupt
			}
			oldAnchorRefs[route.PageID] = route.Ref
		}
		rawRoot, err = r.rebuildAnchors(path, edits, layout, oldLocator, locatorPage, oldAnchorRefs, routerScratch)
	}
	if err != nil {
		return err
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
		bounds, locatorPage.Ref(), rawRoot,
	); err != nil {
		return err
	}
	if err := tabletPage.Stage(); err != nil {
		return err
	}
	var macroTabletRef storeio.PageRef
	if macro != nil {
		var macroBytes uint64
		macroTabletRef, macroBytes, err = c.stageNewPrimaryTablet(
			tx, generation, macro.tabletID, macro.leaves,
		)
		if err != nil {
			return err
		}
		r.staged += macroBytes
	}

	r.catalog, err = c.stagePrimaryStructuralCatalog(
		tx, state, path, generation, tabletPage.Ref(), macro, macroTabletRef,
	)
	if err != nil {
		return err
	}

	for _, ref := range retiredLeaves {
		if err := c.appendPrimaryRetirement(state, ref); err != nil {
			return err
		}
	}
	for _, ref := range oldAnchorRefs {
		if err := c.appendPrimaryRetirement(state, ref); err != nil {
			return err
		}
	}
	for _, ref := range [...]storeio.PageRef{
		oldLocator, path.tabletRoute.Ref, path.catalogRef,
	} {
		if err := c.appendPrimaryRetirement(state, ref); err != nil {
			return err
		}
	}
	if path.hasBranch {
		if err := c.appendPrimaryRetirement(state, path.branchRef); err != nil {
			return err
		}
	}
	if err := c.appendPrimaryRetirement(
		state, state.root.PrimaryRoot,
	); err != nil {
		return err
	}
	return nil
}

func (r *structuralRouting) stageLocalAnchors(path *filePrimaryMutationPath, oldLocator storeio.PageRef, locatorPage storeio.TransactionPage) ([]byte, error) {
	c, tx, tabletID := r.table, r.tx, r.tabletID
	localized, generation := r.local, r.generation
	var rawRoot []byte
	var err error
	leftLogical, logicalOK := storeio.GlobalTabletCatalogAnchorLogicalID(
		tabletID, path.anchorRoute.PageID,
	)
	if !logicalOK {
		return nil, storeio.ErrGlobalTabletCatalogCorrupt
	}
	leftAnchor, allocErr := tx.AllocateNear(
		storeio.PagePrimaryAnchor,
		storeio.SegmentedTabletRouterAnchorPageBytes,
		leftLogical, path.anchorRoute.Ref.Offset,
	)
	if allocErr != nil {
		return nil, allocErr
	}
	var rightAnchor storeio.TransactionPage
	var rightPage []byte
	needsNewAnchor := false
	if localized.partition == nil && !localized.remove {
		if localized.plan.RequiresTabletRebuild() {
			return nil, storeio.ErrSegmentedTabletRouterNoSpace
		}
		needsNewAnchor = localized.plan.NeedsNewAnchor()
	}
	if needsNewAnchor {
		newPageID := uint8(path.tablet.AnchorCount())
		rightLogical, rightOK := storeio.GlobalTabletCatalogAnchorLogicalID(
			tabletID, newPageID,
		)
		if !rightOK {
			c.primaryMacroSplitRequired.Add(1)
			return nil, ErrPrimaryMacroSplitRequired
		}
		rightAnchor, allocErr = tx.Allocate(
			storeio.PagePrimaryAnchor,
			storeio.SegmentedTabletRouterAnchorPageBytes,
			rightLogical,
		)
		if allocErr != nil {
			return nil, allocErr
		}
	}
	locatorLease, acquireErr := c.cache.Acquire(oldLocator)
	if acquireErr != nil {
		return nil, acquireErr
	}
	bounds := c.primaryCatalogBounds(r.state)
	locatorView, openErr := storeio.OpenGlobalTabletCatalogLocator(
		locatorLease.Page(), oldLocator, bounds,
	)
	if openErr != nil {
		locatorLease.Release()
		return nil, openErr
	}
	if len(c.primaryRootScratch) >= storeio.SegmentedTabletRouterRootBytes {
		rawRoot = c.primaryRootScratch[:storeio.SegmentedTabletRouterRootBytes]
	} else {
		rawRoot = make([]byte, storeio.SegmentedTabletRouterRootBytes)
	}
	if localized.partition != nil {
		_, err = path.tablet.InsertLeafPartition(
			rawRoot, locatorPage.Bytes(), leftAnchor.Bytes(), generation,
			localized.route, localized.partition.leaves, leftAnchor.Ref(),
			&locatorView, &path.anchor,
		)
	} else if localized.remove {
		_, err = path.tablet.RemoveLeaf(
			rawRoot, locatorPage.Bytes(), leftAnchor.Bytes(), generation,
			localized.route, leftAnchor.Ref(), &locatorView, &path.anchor,
		)
	} else {
		var localizedResult storeio.SegmentedTabletRouterLeafSplitResult
		localizedResult, err = path.tablet.InsertSplitLeaf(
			rawRoot, locatorPage.Bytes(), leftAnchor.Bytes(), rightAnchor.Bytes(),
			generation, localized.route, localized.leftRef,
			localized.rightLocalID, localized.rightFence, localized.rightRef,
			leftAnchor.Ref(), rightAnchor.Ref(), &locatorView, &path.anchor,
		)
		rightPage = localizedResult.RightPage
	}
	locatorLease.Release()
	if err != nil {
		return nil, err
	}
	if err := leftAnchor.Stage(); err != nil {
		return nil, err
	}
	if len(rightPage) != 0 {
		if err := rightAnchor.Stage(); err != nil {
			return nil, err
		}
	}
	r.staged = uint64(
		storeio.GlobalTabletCatalogLocatorBytes +
			storeio.GlobalTabletCatalogTabletBytes +
			storeio.SegmentedTabletRouterAnchorPageBytes,
	)
	if len(rightPage) != 0 {
		r.staged += storeio.SegmentedTabletRouterAnchorPageBytes
	}
	r.retired = uint64(
		oldLocator.Length + path.tabletRoute.Ref.Length + path.anchorRoute.Ref.Length,
	)
	if err := locatorPage.Stage(); err != nil {
		return nil, err
	}
	if localized.remove {
		r.nextRouter, err = c.primaryRouter.Load().RemoveLeaf(
			localized.resident, generation,
		)
	} else if localized.partition != nil {
		r.nextRouter, err = c.primaryRouter.Load().SplitLeafPartition(
			localized.resident, localized.partition.leaves, generation,
		)
	} else {
		r.nextRouter, err = c.primaryRouter.Load().SplitLeaf(
			localized.resident, localized.leftRef,
			localized.rightBucket, localized.rightFence,
			localized.rightRef, generation,
		)
	}
	if err != nil {
		return nil, err
	}
	return rawRoot, nil
}

func (r *structuralRouting) rebuildAnchors(path *filePrimaryMutationPath, edits *columnarStage, layout *storeio.TabletLayout, oldLocator storeio.PageRef, locatorPage storeio.TransactionPage, oldAnchorRefs []storeio.PageRef, routerScratch []byte) ([]byte, error) {
	c, tx, tabletID, generation := r.table, r.tx, r.tabletID, r.generation
	pageCount := layout.PageCount()
	var smallPages [4]storeio.TransactionPage
	anchorPages := smallPages[:]
	if pageCount > len(anchorPages) {
		anchorPages = make([]storeio.TransactionPage, pageCount)
	}
	var smallRefs [4]storeio.PageRef
	anchorRefs := smallRefs[:]
	if pageCount > len(anchorRefs) {
		anchorRefs = make([]storeio.PageRef, pageCount)
	} else {
		anchorRefs = anchorRefs[:pageCount]
	}
	for pageID := 0; pageID < pageCount; pageID++ {
		logicalID, logicalOK := storeio.GlobalTabletCatalogAnchorLogicalID(
			tabletID, uint8(pageID),
		)
		if !logicalOK {
			return nil, storeio.ErrGlobalTabletCatalogCorrupt
		}
		var page storeio.TransactionPage
		var allocErr error
		if pageID < len(oldAnchorRefs) && oldAnchorRefs[pageID] != (storeio.PageRef{}) {
			page, allocErr = tx.AllocateNear(
				storeio.PagePrimaryAnchor,
				storeio.SegmentedTabletRouterAnchorPageBytes,
				logicalID, oldAnchorRefs[pageID].Offset,
			)
		} else {
			page, allocErr = tx.Allocate(
				storeio.PagePrimaryAnchor,
				storeio.SegmentedTabletRouterAnchorPageBytes,
				logicalID,
			)
		}
		if allocErr != nil {
			return nil, allocErr
		}
		anchorPages[pageID] = page
		anchorRefs[pageID] = page.Ref()
	}
	header := storeio.SegmentedTabletRouterHeader{
		StoreID: c.storeID, TabletID: tabletID, Generation: generation,
		AnchorKind: storeio.PagePrimaryAnchor, LeafKind: storeio.PagePrimaryLeaf,
	}
	// The leaf stager has copied every image into transaction pages.
	// Reuse its encode buffer until the tablet root is sealed below.
	const locatorEnd = storeio.SegmentedTabletRouterRootBytes + storeio.SegmentedTabletRouterLocatorBytes
	n := locatorEnd + pageCount*storeio.SegmentedTabletRouterAnchorPageBytes
	if len(routerScratch) < n {
		if edits == nil && len(c.primaryLeafScratch) >= n {
			routerScratch = c.primaryLeafScratch[:n]
		} else {
			routerScratch = make([]byte, n)
		}
	}
	rawRoot := routerScratch[:storeio.SegmentedTabletRouterRootBytes:storeio.SegmentedTabletRouterRootBytes]
	rawLocator := routerScratch[storeio.SegmentedTabletRouterRootBytes:locatorEnd:locatorEnd]
	rawAnchors := routerScratch[locatorEnd:n:n]
	if _, _, _, _, err := layout.Encode(
		rawRoot, rawLocator, rawAnchors, header, anchorRefs,
	); err != nil {
		return nil, err
	}
	for pageID := 0; pageID < pageCount; pageID++ {
		offset := pageID * storeio.SegmentedTabletRouterAnchorPageBytes
		copy(anchorPages[pageID].Bytes(), rawAnchors[offset:offset+storeio.SegmentedTabletRouterAnchorPageBytes])
		if err := anchorPages[pageID].Stage(); err != nil {
			return nil, err
		}
	}
	var entries [8]storeio.GlobalTabletCatalogLocatorEntry
	locatorEntries, err := storeio.BuildGlobalTabletCatalogLocatorEntriesInto(
		entries[:0], rawLocator, r.leaves,
	)
	if err != nil {
		return nil, err
	}
	bounds := c.primaryMutationBounds(tx)
	if _, err := storeio.EncodeGlobalTabletCatalogLocatorPage(
		locatorPage.Bytes(), c.storeID, generation, tabletID,
		generation, bounds, locatorEntries,
	); err != nil {
		return nil, err
	}
	if err := locatorPage.Stage(); err != nil {
		return nil, err
	}
	r.staged = uint64(
		storeio.GlobalTabletCatalogLocatorBytes + storeio.GlobalTabletCatalogTabletBytes +
			pageCount*storeio.SegmentedTabletRouterAnchorPageBytes,
	)
	r.retired = uint64(oldLocator.Length + path.tabletRoute.Ref.Length)
	for _, ref := range oldAnchorRefs {
		r.retired += uint64(ref.Length)
	}
	return rawRoot, nil
}
