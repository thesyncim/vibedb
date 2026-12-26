package durable

import (
	"errors"

	"github.com/thesyncim/vibedb/internal/storeio"
)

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
			return storeio.PageRef{}, 0, ErrPrimaryMacroSplitRequired
		}
		page, err := tx.Allocate(
			storeio.PagePrimaryAnchor,
			storeio.SegmentedTabletRouterAnchorPageBytes,
			logicalID,
		)
		if err != nil {
			return storeio.PageRef{}, 0, err
		}
		anchorPages[pageID], anchorRefs[pageID] = page, page.Ref()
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

	const locatorEnd = storeio.SegmentedTabletRouterRootBytes + storeio.SegmentedTabletRouterLocatorBytes
	anchorBytes := pageCount * storeio.SegmentedTabletRouterAnchorPageBytes
	rawLen := locatorEnd + anchorBytes
	var rawBuf []byte
	if len(c.primaryLeafScratch) >= rawLen {
		rawBuf = c.primaryLeafScratch[:rawLen]
	} else {
		rawBuf = make([]byte, rawLen)
	}
	rawRoot := rawBuf[:storeio.SegmentedTabletRouterRootBytes:storeio.SegmentedTabletRouterRootBytes]
	rawLocator := rawBuf[storeio.SegmentedTabletRouterRootBytes:locatorEnd:locatorEnd]
	rawAnchors := rawBuf[locatorEnd:rawLen:rawLen]
	if _, _, _, _, err := layout.Encode(
		rawRoot, rawLocator, rawAnchors,
		storeio.SegmentedTabletRouterHeader{
			StoreID: c.storeID, TabletID: tabletID, Generation: generation,
			AnchorKind: storeio.PagePrimaryAnchor, LeafKind: storeio.PagePrimaryLeaf,
		},
		anchorRefs,
	); err != nil {
		return storeio.PageRef{}, 0, err
	}
	for pageID := range pageCount {
		start := pageID * storeio.SegmentedTabletRouterAnchorPageBytes
		copy(anchorPages[pageID].Bytes(),
			rawAnchors[start:start+storeio.SegmentedTabletRouterAnchorPageBytes])
		if err := anchorPages[pageID].Stage(); err != nil {
			return storeio.PageRef{}, 0, err
		}
	}
	locatorEntries, err := storeio.BuildGlobalTabletCatalogLocatorEntries(
		rawLocator, leaves,
	)
	if err != nil {
		return storeio.PageRef{}, 0, err
	}
	bounds := c.primaryMutationBounds(tx)
	if _, err := storeio.EncodeGlobalTabletCatalogLocatorPage(
		locatorPage.Bytes(), c.storeID, generation, tabletID,
		generation, bounds, locatorEntries,
	); err != nil {
		return storeio.PageRef{}, 0, err
	}
	if err := locatorPage.Stage(); err != nil {
		return storeio.PageRef{}, 0, err
	}
	if _, err := storeio.EncodeGlobalTabletCatalogTabletRoot(
		tabletPage.Bytes(),
		storeio.PageHeader{
			StoreID: c.storeID, Generation: generation,
			LogicalID: tabletLogical, PageSize: storeio.GlobalTabletCatalogTabletBytes,
			PayloadLength: storeio.GlobalTabletCatalogRootHeader +
				storeio.SegmentedTabletRouterRootBytes,
			Kind: storeio.PageTabletRoute,
		},
		bounds, locatorPage.Ref(), rawRoot,
	); err != nil {
		return storeio.PageRef{}, 0, err
	}
	if err := tabletPage.Stage(); err != nil {
		return storeio.PageRef{}, 0, err
	}
	bytes := uint64(storeio.GlobalTabletCatalogLocatorBytes +
		storeio.GlobalTabletCatalogTabletBytes +
		pageCount*storeio.SegmentedTabletRouterAnchorPageBytes)
	return tabletPage.Ref(), bytes, nil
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
	catalogPage, err := tx.AllocateNear(
		storeio.PagePrimaryCatalog, storeio.GlobalTabletCatalogNodeBytes,
		path.catalogLease.Header().LogicalID, path.catalogRef.Offset,
	)
	if err != nil {
		return result, err
	}
	bounds := c.primaryMutationBounds(tx)
	var catalogSplit *storeio.GlobalTabletCatalogNodeSplitResult
	var catalogRight storeio.TransactionPage
	if macro == nil {
		_, err = path.catalog.RewriteHandle(
			catalogPage.Bytes(), generation, bounds,
			path.tabletRoute.ID, tabletRef,
		)
	} else {
		if path.catalog.Count() >= storeio.GlobalTabletCatalogMinimumNodeFanout {
			err = storeio.ErrGlobalTabletCatalogNoSpace
		} else {
			_, err = path.catalog.InsertChildReplacing(
				catalogPage.Bytes(), generation, bounds,
				macro.floor, macro.tabletID, macroTabletRef,
				[]storeio.GlobalTabletCatalogNodeHandleRewrite{{
					ID: path.tabletRoute.ID, Ref: tabletRef,
				}},
			)
		}
		if errors.Is(err, storeio.ErrGlobalTabletCatalogNoSpace) {
			if c.primaryNextCatalogLeafID >= storeio.GlobalTabletCatalogMaxLeafPages {
				c.primaryMacroSplitRequired.Add(1)
				return result, errors.Join(ErrPrimaryMacroSplitRequired, err)
			}
			rightLogical, ok := storeio.GlobalTabletCatalogCatalogLeafLogicalID(
				c.primaryNextCatalogLeafID,
			)
			if !ok {
				return result, ErrPrimaryMacroSplitRequired
			}
			catalogRight, err = tx.Allocate(
				storeio.PagePrimaryCatalog, storeio.GlobalTabletCatalogNodeBytes,
				rightLogical,
			)
			if err != nil {
				return result, err
			}
			bounds = c.primaryMutationBounds(tx)
			split, splitErr := path.catalog.SplitInsertChildReplacing(
				catalogPage.Bytes(), catalogRight.Bytes(), generation, bounds,
				macro.floor, macro.tabletID, macroTabletRef,
				[]storeio.GlobalTabletCatalogNodeHandleRewrite{{
					ID: path.tabletRoute.ID, Ref: tabletRef,
				}},
				c.primaryNextCatalogLeafID,
			)
			if splitErr != nil {
				return result, splitErr
			}
			catalogSplit = &split
			result.allocatedLeaves = 1
			err = nil
		}
	}
	if err != nil {
		return result, err
	}
	if err := catalogPage.Stage(); err != nil {
		return result, err
	}
	if catalogSplit != nil {
		if err := catalogRight.Stage(); err != nil {
			return result, err
		}
	}

	childID := path.catalogRoute.ID
	childRef := catalogPage.Ref()
	var parentFloor []byte
	var parentID uint32
	var parentRef storeio.PageRef
	if catalogSplit != nil {
		parentFloor = catalogSplit.PromotedFloor
		parentID = c.primaryNextCatalogLeafID
		parentRef = catalogRight.Ref()
	}
	if path.hasBranch {
		branchPage, allocateErr := tx.AllocateNear(
			storeio.PagePrimaryCatalog, storeio.GlobalTabletCatalogNodeBytes,
			path.branchLease.Header().LogicalID, path.branchRef.Offset,
		)
		if allocateErr != nil {
			return result, allocateErr
		}
		bounds = c.primaryMutationBounds(tx)
		var branchSplit *storeio.GlobalTabletCatalogNodeSplitResult
		var branchRight storeio.TransactionPage
		if catalogSplit == nil {
			_, err = path.branch.RewriteHandle(
				branchPage.Bytes(), generation, bounds,
				path.catalogRoute.ID, catalogPage.Ref(),
			)
		} else {
			if path.branch.Count() >= storeio.GlobalTabletCatalogMinimumNodeFanout {
				err = storeio.ErrGlobalTabletCatalogNoSpace
			} else {
				_, err = path.branch.InsertChildReplacing(
					branchPage.Bytes(), generation, bounds,
					parentFloor, parentID, parentRef,
					[]storeio.GlobalTabletCatalogNodeHandleRewrite{{
						ID: path.catalogRoute.ID, Ref: catalogPage.Ref(),
					}},
				)
			}
			if errors.Is(err, storeio.ErrGlobalTabletCatalogNoSpace) {
				if c.primaryNextCatalogBranchID >= storeio.GlobalTabletCatalogMaxBranchPages {
					c.primaryMacroSplitRequired.Add(1)
					return result, errors.Join(ErrPrimaryMacroSplitRequired, err)
				}
				rightLogical, ok := storeio.GlobalTabletCatalogCatalogBranchLogicalID(
					c.primaryNextCatalogBranchID,
				)
				if !ok {
					return result, ErrPrimaryMacroSplitRequired
				}
				branchRight, err = tx.Allocate(
					storeio.PagePrimaryCatalog, storeio.GlobalTabletCatalogNodeBytes,
					rightLogical,
				)
				if err != nil {
					return result, err
				}
				bounds = c.primaryMutationBounds(tx)
				split, splitErr := path.branch.SplitInsertChildReplacing(
					branchPage.Bytes(), branchRight.Bytes(), generation, bounds,
					parentFloor, parentID, parentRef,
					[]storeio.GlobalTabletCatalogNodeHandleRewrite{{
						ID: path.catalogRoute.ID, Ref: catalogPage.Ref(),
					}},
					c.primaryNextCatalogBranchID,
				)
				if splitErr != nil {
					return result, splitErr
				}
				branchSplit = &split
				result.allocatedBranches = 1
				err = nil
			}
		}
		if err != nil {
			return result, err
		}
		if err := branchPage.Stage(); err != nil {
			return result, err
		}
		childID, childRef = path.rootRoute.ID, branchPage.Ref()
		parentFloor = nil
		if branchSplit != nil {
			if err := branchRight.Stage(); err != nil {
				return result, err
			}
			parentFloor = branchSplit.PromotedFloor
			parentID = c.primaryNextCatalogBranchID
			parentRef = branchRight.Ref()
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
	bounds = c.primaryMutationBounds(tx)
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
		bounds = c.primaryMutationBounds(tx)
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
