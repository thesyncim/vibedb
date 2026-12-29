package durable

import (
	"errors"

	"github.com/thesyncim/vibedb/internal/storeio"
)

type stageablePage interface {
	Bytes() []byte
	Ref() storeio.PageRef
	Stage() error
}

// stageTabletRootPage encodes a tablet root page header/payload and stages it.
func (c *Table) stageTabletRootPage(
	tabletPage stageablePage,
	generation uint64,
	bounds storeio.GlobalTabletCatalogBounds,
	locator storeio.PageRef,
	rawRoot []byte,
) error {
	if _, err := storeio.EncodeGlobalTabletCatalogTabletRoot(
		tabletPage.Bytes(),
		storeio.PageHeader{
			StoreID:    c.storeID,
			Generation: generation,
			LogicalID:  tabletPage.Ref().LogicalID,
			PageSize:   storeio.GlobalTabletCatalogTabletBytes,
			PayloadLength: storeio.GlobalTabletCatalogRootHeader +
				storeio.SegmentedTabletRouterRootBytes,
			Kind: storeio.PageTabletRoute,
		},
		bounds, locator, rawRoot,
	); err != nil {
		return err
	}
	return tabletPage.Stage()
}

// stageLocatorPage encodes and stages a tablet's dense locator page.
func (c *Table) stageLocatorPage(
	generation uint64,
	tabletID uint32,
	bounds storeio.GlobalTabletCatalogBounds,
	locatorPage storeio.TransactionPage,
	rawLocator []byte,
	leaves []storeio.SegmentedTabletRouterLeaf,
) error {
	var entries [8]storeio.GlobalTabletCatalogLocatorEntry
	locatorEntries, err := storeio.BuildGlobalTabletCatalogLocatorEntriesInto(
		entries[:0], rawLocator, leaves,
	)
	if err != nil {
		return err
	}
	if _, err := storeio.EncodeGlobalTabletCatalogLocatorPage(
		locatorPage.Bytes(), c.storeID, generation, tabletID,
		generation, bounds, locatorEntries,
	); err != nil {
		return err
	}
	return locatorPage.Stage()
}

// appendPrimaryRetirements records every ref in refs for retirement.
func (c *Table) appendPrimaryRetirements(state *fileStoreState, refs []storeio.PageRef) error {
	for _, ref := range refs {
		if err := c.appendPrimaryRetirement(state, ref); err != nil {
			return err
		}
	}
	return nil
}

// stageTabletAnchorPages allocates, encodes, and stages a tablet's anchor
// pages together with its raw root and locator scratch slices. When
// oldAnchorRefs is non-empty, matching page IDs allocate near their prior
// offsets (COW copy).
func (c *Table) stageTabletAnchorPages(
	tx *storeio.WriteTransaction,
	tabletID uint32,
	generation uint64,
	layout *storeio.TabletLayout,
	oldAnchorRefs []storeio.PageRef,
	rawBuf []byte,
) (rawRoot, rawLocator []byte, pageCount int, err error) {
	pageCount = layout.PageCount()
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
	for pageID := range pageCount {
		logicalID, ok := storeio.GlobalTabletCatalogAnchorLogicalID(
			tabletID, uint8(pageID),
		)
		if !ok {
			if oldAnchorRefs == nil {
				return nil, nil, 0, ErrPrimaryMacroSplitRequired
			}
			return nil, nil, 0, storeio.ErrGlobalTabletCatalogCorrupt
		}
		var page storeio.TransactionPage
		if pageID < len(oldAnchorRefs) && oldAnchorRefs[pageID] != (storeio.PageRef{}) {
			page, err = tx.AllocateNear(
				storeio.PagePrimaryAnchor,
				storeio.SegmentedTabletRouterAnchorPageBytes,
				logicalID, oldAnchorRefs[pageID].Offset,
			)
		} else {
			page, err = tx.Allocate(
				storeio.PagePrimaryAnchor,
				storeio.SegmentedTabletRouterAnchorPageBytes,
				logicalID,
			)
		}
		if err != nil {
			return nil, nil, 0, err
		}
		anchorPages[pageID], anchorRefs[pageID] = page, page.Ref()
	}
	const locatorEnd = storeio.SegmentedTabletRouterRootBytes + storeio.SegmentedTabletRouterLocatorBytes
	rawLen := locatorEnd + pageCount*storeio.SegmentedTabletRouterAnchorPageBytes
	if len(rawBuf) < rawLen {
		if len(c.primaryLeafScratch) >= rawLen {
			rawBuf = c.primaryLeafScratch[:rawLen]
		} else {
			rawBuf = make([]byte, rawLen)
		}
	}
	rawRoot = rawBuf[:storeio.SegmentedTabletRouterRootBytes:storeio.SegmentedTabletRouterRootBytes]
	rawLocator = rawBuf[storeio.SegmentedTabletRouterRootBytes:locatorEnd:locatorEnd]
	rawAnchors := rawBuf[locatorEnd:rawLen:rawLen]
	if _, _, _, _, err = layout.Encode(
		rawRoot, rawLocator, rawAnchors,
		storeio.SegmentedTabletRouterHeader{
			StoreID: c.storeID, TabletID: tabletID, Generation: generation,
			AnchorKind: storeio.PagePrimaryAnchor, LeafKind: storeio.PagePrimaryLeaf,
		},
		anchorRefs,
	); err != nil {
		return nil, nil, 0, err
	}
	for pageID := range pageCount {
		start := pageID * storeio.SegmentedTabletRouterAnchorPageBytes
		copy(anchorPages[pageID].Bytes(),
			rawAnchors[start:start+storeio.SegmentedTabletRouterAnchorPageBytes])
		if err = anchorPages[pageID].Stage(); err != nil {
			return nil, nil, 0, err
		}
	}
	return rawRoot, rawLocator, pageCount, nil
}

// stageNewPrimaryTablet encodes one freshly allocated sibling tablet. Its leaf
// handles are already staged in tx; this routine creates only the compact
// bounded routing set (anchors, dense locator, and tablet root).
func (c *Table) stageNewPrimaryTablet(
	tx *storeio.WriteTransaction,
	generation uint64,
	tabletID uint32,
	leaves []storeio.SegmentedTabletRouterLeaf,
) (storeio.PageRef, uint64, error) {
	if tx == nil || len(leaves) == 0 || len(leaves[0].Fence) != 0 {
		return storeio.PageRef{}, 0, storeio.ErrInvalidWrite
	}
	layout, layoutErr := storeio.PlanTabletLayout(leaves)
	pageCount := layout.PageCount()
	if layoutErr != nil {
		return storeio.PageRef{}, 0, layoutErr
	}
	if pageCount == 0 || pageCount > storeio.SegmentedTabletRouterMaxPages {
		return storeio.PageRef{}, 0, ErrPrimaryMacroSplitRequired
	}
	locatorLogical, ok := storeio.GlobalTabletCatalogLocatorLogicalID(tabletID)
	if !ok {
		return storeio.PageRef{}, 0, ErrPrimaryMacroSplitRequired
	}
	locatorPage, err := tx.Allocate(
		storeio.PagePrimaryLocator, storeio.GlobalTabletCatalogLocatorBytes,
		locatorLogical,
	)
	if err != nil {
		return storeio.PageRef{}, 0, err
	}
	tabletLogical, ok := storeio.GlobalTabletCatalogTabletRootLogicalID(tabletID)
	if !ok {
		return storeio.PageRef{}, 0, ErrPrimaryMacroSplitRequired
	}
	tabletPage, err := tx.Allocate(
		storeio.PageTabletRoute, storeio.GlobalTabletCatalogTabletBytes,
		tabletLogical,
	)
	if err != nil {
		return storeio.PageRef{}, 0, err
	}
	rawRoot, rawLocator, pageCount, err := c.stageTabletAnchorPages(
		tx, tabletID, generation, &layout, nil, nil,
	)
	if err != nil {
		return storeio.PageRef{}, 0, err
	}
	bounds := c.primaryMutationBounds(tx)
	if err := c.stageLocatorPage(generation, tabletID, bounds, locatorPage, rawLocator, leaves); err != nil {
		return storeio.PageRef{}, 0, err
	}
	if err := c.stageTabletRootPage(tabletPage, generation, bounds, locatorPage.Ref(), rawRoot); err != nil {
		return storeio.PageRef{}, 0, err
	}
	bytes := uint64(storeio.GlobalTabletCatalogLocatorBytes +
		storeio.GlobalTabletCatalogTabletBytes +
		pageCount*storeio.SegmentedTabletRouterAnchorPageBytes)
	return tabletPage.Ref(), bytes, nil
}

func (c *Table) stageCatalogNodeWithSplit(
	tx *storeio.WriteTransaction,
	node storeio.GlobalTabletCatalogNodeView,
	leftLogicalID, leftNearOffset uint64,
	generation uint64,
	replaceID uint32,
	replaceRef storeio.PageRef,
	insertFloor []byte,
	insertID uint32,
	insertRef storeio.PageRef,
	nextID uint32,
	maxID uint32,
	logicalIDFn func(uint32) (uint64, bool),
) (leftRef storeio.PageRef, split *storeio.GlobalTabletCatalogNodeSplitResult, rightRef storeio.PageRef, err error) {
	page, err := tx.AllocateNear(
		storeio.PagePrimaryCatalog, storeio.GlobalTabletCatalogNodeBytes,
		leftLogicalID, leftNearOffset,
	)
	if err != nil {
		return storeio.PageRef{}, nil, storeio.PageRef{}, err
	}
	bounds := c.primaryMutationBounds(tx)
	if insertFloor == nil {
		if _, err = node.RewriteHandle(page.Bytes(), generation, bounds, replaceID, replaceRef); err != nil {
			return storeio.PageRef{}, nil, storeio.PageRef{}, err
		}
		if err = page.Stage(); err != nil {
			return storeio.PageRef{}, nil, storeio.PageRef{}, err
		}
		return page.Ref(), nil, storeio.PageRef{}, nil
	}
	if node.Count() >= storeio.GlobalTabletCatalogMinimumNodeFanout {
		err = storeio.ErrGlobalTabletCatalogNoSpace
	} else {
		_, err = node.InsertChildReplacing(
			page.Bytes(), generation, bounds,
			insertFloor, insertID, insertRef,
			[]storeio.GlobalTabletCatalogNodeHandleRewrite{{ID: replaceID, Ref: replaceRef}},
		)
	}
	var rightPage storeio.TransactionPage
	if errors.Is(err, storeio.ErrGlobalTabletCatalogNoSpace) {
		if nextID >= maxID {
			c.primaryMacroSplitRequired.Add(1)
			return storeio.PageRef{}, nil, storeio.PageRef{}, errors.Join(ErrPrimaryMacroSplitRequired, err)
		}
		rightLogical, ok := logicalIDFn(nextID)
		if !ok {
			return storeio.PageRef{}, nil, storeio.PageRef{}, ErrPrimaryMacroSplitRequired
		}
		rightPage, err = tx.Allocate(
			storeio.PagePrimaryCatalog, storeio.GlobalTabletCatalogNodeBytes, rightLogical,
		)
		if err != nil {
			return storeio.PageRef{}, nil, storeio.PageRef{}, err
		}
		sp, splitErr := node.SplitInsertChildReplacing(
			page.Bytes(), rightPage.Bytes(), generation, bounds,
			insertFloor, insertID, insertRef,
			[]storeio.GlobalTabletCatalogNodeHandleRewrite{{ID: replaceID, Ref: replaceRef}},
			nextID,
		)
		if splitErr != nil {
			return storeio.PageRef{}, nil, storeio.PageRef{}, splitErr
		}
		split = &sp
		err = nil
	}
	if err != nil {
		return storeio.PageRef{}, nil, storeio.PageRef{}, err
	}
	if err = page.Stage(); err != nil {
		return storeio.PageRef{}, nil, storeio.PageRef{}, err
	}
	if split != nil {
		if err = rightPage.Stage(); err != nil {
			return storeio.PageRef{}, nil, storeio.PageRef{}, err
		}
		rightRef = rightPage.Ref()
	}
	return page.Ref(), split, rightRef, nil
}

func (c *Table) stagePrimaryStructuralCatalog(
	tx *storeio.WriteTransaction,
	state *fileStoreState,
	path *filePrimaryMutationPath,
	generation uint64,
	tabletRef storeio.PageRef,
	macro *primaryMacroTabletSplit,
	macroTabletRef storeio.PageRef,
) (primaryCatalogStructuralResult, error) {
	var result primaryCatalogStructuralResult
	var insertFloor []byte
	var insertID uint32
	if macro != nil {
		insertFloor, insertID = macro.floor, macro.tabletID
	}
	catalogRef, catalogSplit, catalogRightRef, err := c.stageCatalogNodeWithSplit(
		tx, path.catalog, path.catalogLease.Header().LogicalID, path.catalogRef.Offset,
		generation, path.tabletRoute.ID, tabletRef, insertFloor, insertID, macroTabletRef,
		c.primaryNextCatalogLeafID, storeio.GlobalTabletCatalogMaxLeafPages,
		storeio.GlobalTabletCatalogCatalogLeafLogicalID,
	)
	if err != nil {
		return result, err
	}
	if catalogSplit != nil {
		result.allocatedLeaves = 1
	}

	childID, childRef := path.catalogRoute.ID, catalogRef
	var parentFloor []byte
	var parentID uint32
	var parentRef storeio.PageRef
	if catalogSplit != nil {
		parentFloor, parentID, parentRef = catalogSplit.PromotedFloor, c.primaryNextCatalogLeafID, catalogRightRef
	}
	if path.hasBranch {
		branchRef, branchSplit, branchRightRef, err := c.stageCatalogNodeWithSplit(
			tx, path.branch, path.branchLease.Header().LogicalID, path.branchRef.Offset,
			generation, path.catalogRoute.ID, catalogRef, parentFloor, parentID, parentRef,
			c.primaryNextCatalogBranchID, storeio.GlobalTabletCatalogMaxBranchPages,
			storeio.GlobalTabletCatalogCatalogBranchLogicalID,
		)
		if err != nil {
			return result, err
		}
		if branchSplit != nil {
			result.allocatedBranches = 1
		}
		childID, childRef = path.rootRoute.ID, branchRef
		parentFloor = nil
		if branchSplit != nil {
			parentFloor, parentID, parentRef = branchSplit.PromotedFloor, c.primaryNextCatalogBranchID, branchRightRef
		}
	}

	rootLength := state.root.PrimaryRoot.Length
	if len(parentFloor) > 0 {
		rootLength = storeio.GlobalTabletCatalogRootBytes
	}
	rootPage, err := tx.AllocateNear(
		storeio.PagePrimaryCatalog, rootLength,
		state.root.PrimaryRoot.LogicalID, state.root.PrimaryRoot.Offset,
	)
	if err != nil {
		return result, err
	}
	bounds := c.primaryMutationBounds(tx)
	if len(parentFloor) == 0 {
		_, err = path.root.RewriteHandle(
			rootPage.Bytes(), generation, bounds, childID, childRef,
		)
	} else if !path.hasBranch &&
		path.root.Count() >= storeio.GlobalTabletCatalogMinimumNodeFanout {
		// Promote at the certified minimum node fanout. Twenty-eight adversarial
		// 255-byte floors plus the triggering sibling divide into two 8 KiB
		// branches, avoiding an unbounded full-root repartition later.
		err = storeio.ErrGlobalTabletCatalogNoSpace
	} else {
		_, err = path.root.InsertChildReplacing(
			rootPage.Bytes(), generation, bounds,
			parentFloor, parentID, parentRef,
			[]storeio.GlobalTabletCatalogNodeHandleRewrite{{
				ID: childID, Ref: childRef,
			}},
		)
	}
	if errors.Is(err, storeio.ErrGlobalTabletCatalogNoSpace) && !path.hasBranch {
		if c.primaryNextCatalogBranchID > storeio.GlobalTabletCatalogMaxBranchPages-2 {
			c.primaryMacroSplitRequired.Add(1)
			return result, errors.Join(ErrPrimaryMacroSplitRequired, err)
		}
		leftID := c.primaryNextCatalogBranchID
		rightID := leftID + 1
		leftLogical, leftOK := storeio.GlobalTabletCatalogCatalogBranchLogicalID(leftID)
		rightLogical, rightOK := storeio.GlobalTabletCatalogCatalogBranchLogicalID(rightID)
		if !leftOK || !rightOK {
			return result, ErrPrimaryMacroSplitRequired
		}
		leftBranch, allocateErr := tx.Allocate(
			storeio.PagePrimaryCatalog, storeio.GlobalTabletCatalogNodeBytes,
			leftLogical,
		)
		if allocateErr != nil {
			return result, allocateErr
		}
		rightBranch, allocateErr := tx.Allocate(
			storeio.PagePrimaryCatalog, storeio.GlobalTabletCatalogNodeBytes,
			rightLogical,
		)
		if allocateErr != nil {
			return result, allocateErr
		}
		_, err = path.root.PromoteRootInsertChildReplacing(
			rootPage.Bytes(), leftBranch.Bytes(), rightBranch.Bytes(),
			generation, bounds,
			parentFloor, parentID, parentRef,
			[]storeio.GlobalTabletCatalogNodeHandleRewrite{{
				ID: childID, Ref: childRef,
			}},
			leftID, leftBranch.Ref(), rightID, rightBranch.Ref(),
		)
		if err == nil {
			if err = leftBranch.Stage(); err == nil {
				err = rightBranch.Stage()
			}
			result.allocatedBranches = 2
		}
	}
	if err != nil {
		if errors.Is(err, storeio.ErrGlobalTabletCatalogNoSpace) {
			c.primaryMacroSplitRequired.Add(1)
			return result, errors.Join(ErrPrimaryMacroSplitRequired, err)
		}
		return result, err
	}
	if err := rootPage.Stage(); err != nil {
		return result, err
	}
	result.root = rootPage.Ref()
	return result, nil
}
