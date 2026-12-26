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
		return err
	}
	tx, err := c.beginWriteTransaction(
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
	c.structuralCountDelta = 0
	c.resetStructuralExactLocked()
	defer c.resetStructuralExactLocked()

	finalLeaves, retiredLeaves, localized, err := stage(tx)
	if err != nil {
		return err
	}
	macro := (*primaryMacroTabletSplit)(nil)
	if localized != nil {
		macro = localized.macro
	}
	isLocalized := localized != nil && macro == nil
	var nextRouter *storeio.ResidentPrimaryRouter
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
	var updates storeio.TabletUpdates
	var stable, reuse, rotate bool
	if !isLocalized && macro == nil && edits != nil {
		updates, stable = edits.prepare(c.primaryRouter.Load(), tabletID, generation)
		reuse = stable && (!c.anyActiveReaders() || c.columnarRoutesPrivate(tabletID))
		if stable && !reuse && c.syncJournalLane() {
			if previous := c.previousColumnarRouter(tabletID); previous != nil {
				// The spare may be several rewrites behind. Validate and refresh
				// every handle, even when this particular edit was sparse.
				updates, rotate = previous.PrepareTabletUpdates(tabletID, finalLeaves, generation)
				if rotate {
					nextRouter = previous
				}
			}
		}
	}
	if !isLocalized && !reuse && !rotate && part == nil {
		tablets := []storeio.ResidentPrimaryTabletReplacement{{
			TabletID: tabletID,
			Leaves:   finalLeaves,
		}}
		if macro != nil {
			tablets = append(tablets, storeio.ResidentPrimaryTabletReplacement{
				TabletID: macro.tabletID,
				Floor:    macro.floor,
				Leaves:   macro.leaves,
			})
		}
		nextRouter, err = c.primaryRouter.Load().ReplaceTablets(
			tabletID, tablets, generation,
		)
		if err != nil {
			return err
		}
	}

	var catalogResult primaryCatalogStructuralResult
	var structuralRoutingStaged, structuralRoutingRetired uint64
	if path.directLeaf {
		if macro != nil || len(finalLeaves) == 0 {
			return storeio.ErrSegmentedTabletRouterCorrupt
		}
		if len(finalLeaves) == 1 &&
			finalLeaves[0].Ref.Length <= storeio.DirectPrimaryLeafMaxBytes {
			if finalLeaves[0].LocalID != 0 ||
				finalLeaves[0].Ref.Kind != storeio.PagePrimaryLeaf ||
				finalLeaves[0].Ref.LogicalID != storeio.PrimaryLeafLogicalIDBase {
				return storeio.ErrSegmentedTabletRouterCorrupt
			}
			catalogResult = primaryCatalogStructuralResult{
				root: finalLeaves[0].Ref,
			}
		} else {
			promotedRoot, promoteErr := storeio.PromotePrimaryLeavesToCatalog(
				tx, finalLeaves,
			)
			if promoteErr != nil {
				return promoteErr
			}
			catalogResult = primaryCatalogStructuralResult{
				root:            promotedRoot,
				allocatedLeaves: 1,
			}
		}
		for _, ref := range retiredLeaves {
			if err := c.appendPrimaryRetirement(state, ref); err != nil {
				return err
			}
		}
		goto stageStructuralExactAndState
	}

	{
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
		var singleOldAnchor [1]storeio.PageRef
		var smallOldAnchors [4]storeio.PageRef
		var rawRoot []byte
		if isLocalized {
			singleOldAnchor[0] = path.anchorRoute.Ref
			oldAnchorRefs = singleOldAnchor[:]
			leftLogical, logicalOK := storeio.GlobalTabletCatalogAnchorLogicalID(
				tabletID, path.anchorRoute.PageID,
			)
			if !logicalOK {
				return storeio.ErrGlobalTabletCatalogCorrupt
			}
			leftAnchor, allocErr := tx.AllocateNear(
				storeio.PagePrimaryAnchor,
				storeio.SegmentedTabletRouterAnchorPageBytes,
				leftLogical, path.anchorRoute.Ref.Offset,
			)
			if allocErr != nil {
				return allocErr
			}
			var rightAnchor storeio.TransactionPage
			var rightPage []byte
			needsNewAnchor := false
			if localized.partition == nil && !localized.remove {
				if localized.plan.RequiresTabletRebuild() {
					return storeio.ErrSegmentedTabletRouterNoSpace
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
					return ErrPrimaryMacroSplitRequired
				}
				rightAnchor, allocErr = tx.Allocate(
					storeio.PagePrimaryAnchor,
					storeio.SegmentedTabletRouterAnchorPageBytes,
					rightLogical,
				)
				if allocErr != nil {
					return allocErr
				}
			}
			locatorLease, acquireErr := c.cache.Acquire(oldLocator)
			if acquireErr != nil {
				return acquireErr
			}
			bounds := storeio.GlobalTabletCatalogBounds{
				StoreID: c.storeID, SelectedRootGeneration: state.root.Generation,
				FileEnd: state.fileEnd, NextLogicalID: state.root.NextLogicalID,
			}
			locatorView, openErr := storeio.OpenGlobalTabletCatalogLocator(
				locatorLease.Page(), oldLocator, bounds,
			)
			if openErr != nil {
				locatorLease.Release()
				return openErr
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
				return err
			}
			if err := leftAnchor.Stage(); err != nil {
				return err
			}
			if len(rightPage) != 0 {
				if err := rightAnchor.Stage(); err != nil {
					return err
				}
			}
			structuralRoutingStaged = uint64(
				storeio.GlobalTabletCatalogLocatorBytes +
					storeio.GlobalTabletCatalogTabletBytes +
					storeio.SegmentedTabletRouterAnchorPageBytes,
			)
			if len(rightPage) != 0 {
				structuralRoutingStaged += storeio.SegmentedTabletRouterAnchorPageBytes
			}
			structuralRoutingRetired = uint64(
				oldLocator.Length + path.tabletRoute.Ref.Length + path.anchorRoute.Ref.Length,
			)
			if err := locatorPage.Stage(); err != nil {
				return err
			}
			if localized.remove {
				nextRouter, err = c.primaryRouter.Load().RemoveLeaf(
					localized.resident, generation,
				)
			} else if localized.partition != nil {
				nextRouter, err = c.primaryRouter.Load().SplitLeafPartition(
					localized.resident, localized.partition.leaves, generation,
				)
			} else {
				nextRouter, err = c.primaryRouter.Load().SplitLeaf(
					localized.resident, localized.leftRef,
					localized.rightBucket, localized.rightFence,
					localized.rightRef, generation,
				)
			}
			if err != nil {
				return err
			}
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
					return storeio.ErrGlobalTabletCatalogCorrupt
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
					return allocErr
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
			rawRoot = routerScratch[:storeio.SegmentedTabletRouterRootBytes:storeio.SegmentedTabletRouterRootBytes]
			rawLocator := routerScratch[storeio.SegmentedTabletRouterRootBytes:locatorEnd:locatorEnd]
			rawAnchors := routerScratch[locatorEnd:n:n]
			if _, _, _, _, err := layout.Encode(
				rawRoot, rawLocator, rawAnchors, header, anchorRefs,
			); err != nil {
				return err
			}
			for pageID := 0; pageID < pageCount; pageID++ {
				offset := pageID * storeio.SegmentedTabletRouterAnchorPageBytes
				copy(anchorPages[pageID].Bytes(), rawAnchors[offset:offset+storeio.SegmentedTabletRouterAnchorPageBytes])
				if err := anchorPages[pageID].Stage(); err != nil {
					return err
				}
			}
			var entries [8]storeio.GlobalTabletCatalogLocatorEntry
			locatorEntries, err := storeio.BuildGlobalTabletCatalogLocatorEntriesInto(
				entries[:0], rawLocator, finalLeaves,
			)
			if err != nil {
				return err
			}
			bounds := c.primaryMutationBounds(tx)
			if _, err := storeio.EncodeGlobalTabletCatalogLocatorPage(
				locatorPage.Bytes(), c.storeID, generation, tabletID,
				generation, bounds, locatorEntries,
			); err != nil {
				return err
			}
			if err := locatorPage.Stage(); err != nil {
				return err
			}
			structuralRoutingStaged = uint64(
				storeio.GlobalTabletCatalogLocatorBytes + storeio.GlobalTabletCatalogTabletBytes +
					pageCount*storeio.SegmentedTabletRouterAnchorPageBytes,
			)
			structuralRoutingRetired = uint64(oldLocator.Length + path.tabletRoute.Ref.Length)
			for _, ref := range oldAnchorRefs {
				structuralRoutingRetired += uint64(ref.Length)
			}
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
			structuralRoutingStaged += macroBytes
		}

		catalogResult, err = c.stagePrimaryStructuralCatalog(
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
	}

stageStructuralExactAndState:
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
	nextDocCount := state.root.DocumentCount
	docCountDelta += c.structuralCountDelta
	c.structuralCountDelta = 0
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
	value, err := c.primaryStateValue(
		tx, state, generation, catalogResult.root,
		freeLog.head, freeLog.inline,
		nextDocCount,
	)
	if err != nil {
		return err
	}
	nextInline := *freeLog.inline
	if preparedExact.active {
		value.root.ExactIndexRoot = exactRoot
	}
	partCut := uint64(0)
	if part != nil {
		value.root.DocumentCount = part.storedRows
		value.root.Options |= storeio.StateOptionPartialFold
		var ok bool
		if partCut, ok = packFileLogicalCut(part.visible.Generation, 0); !ok || generation > part.visible.Generation {
			return storeio.ErrGenerationOrder
		}
	}
	if err := c.reserveFileRetirements(); err != nil {
		return fmt.Errorf(
			"vibedb: reserve structural retirements: %w", err,
		)
	}
	retirementReserved = true

	c.snapshotGate.Lock()
	c.beginReaderFence()
	retiring := !c.anyActiveReaders()
	// A reader may have acquired the previous root during staging.
	if (reuse && !retiring && !c.columnarRoutesPrivate(tabletID)) || (rotate && c.previousColumnarRouter(tabletID) != nextRouter) {
		rotate = false
		reuse = false
		nextRouter, err = c.primaryRouter.Load().ReplaceTablets(tabletID, []storeio.ResidentPrimaryTabletReplacement{{TabletID: tabletID, Leaves: finalLeaves}}, generation)
		if err != nil {
			c.endReaderFence()
			c.snapshotGate.Unlock()
			return err
		}
	}

	absorbedStart := len(c.retirementAbsorbed)
	if retiring {
		absorbed := c.retirementAbsorbed
		var extracted []storeio.FreeExtent
		extracted, err = tx.PublishInlineRetiring(
			value.root, nextInline,
			c.retireRefScratch, c.retireScratch,
			c.neverDurableRetirementOutput(),
		)
		c.retirementAbsorbed = absorbed[:len(extracted)]
	} else {
		err = tx.PublishInline(value.root, nextInline)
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
	c.installPrimaryExactResidentLocked(preparedExact)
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
		if reuse || rotate {
			updates.Publish()
		}
		if nextRouter != nil {
			if stable && c.syncJournalLane() {
				nextRouter.RotateTabletRouter(c.primaryRouter.Load(), tabletID)
			}
			c.primaryRouter.Store(nextRouter)
		}
		if kind != structuralIngest && edits == nil && docCountDelta == 0 {
			c.declareSameRows(generation)
		}
		c.publishFileState(nextState)
	}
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
		c.trimColumnarFrames(!reuse && c.leases.Pins(state.retentionGeneration()))
	}
	c.finalizeReusable()
	c.commitFreeLog(freeLog)
	c.inlineFree = nextInline
	c.primaryStructuralRoutingStaged.Add(structuralRoutingStaged)
	c.primaryStructuralRoutingRetired.Add(structuralRoutingRetired)

	if macro != nil {
		c.primaryNextTabletID = macro.tabletID + 1
	}
	if catalogResult.allocatedLeaves != 0 {
		c.primaryNextCatalogLeafID += catalogResult.allocatedLeaves
		c.primaryCatalogLeafSplits.Add(uint64(catalogResult.allocatedLeaves))
	}
	if catalogResult.allocatedBranches != 0 {
		c.primaryNextCatalogBranchID += catalogResult.allocatedBranches
		c.primaryCatalogBranchSplits.Add(uint64(catalogResult.allocatedBranches))
	}
	if kind == structuralSplit && !isLocalized && !path.directLeaf {
		c.primaryTabletRoutingRebuilds.Add(1)
	}
	c.recordStructuralLatency(kind, start)
	if part != nil {
		return nil // The caller flushes.
	}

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
