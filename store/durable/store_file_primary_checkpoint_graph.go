package durable

import (
	"github.com/thesyncim/vibedb/internal/storeio"
)

// stageGraph works up from leaf references. A level can only use the
// checkpoint references produced by the previous level.
func (cut *primaryCheckpointCut) stageGraph() error {
	c, tx, base := cut.table, cut.tx, cut.base

	// Retire the durable overflow chains that buffered Puts and Deletes superseded
	// since the base. Their pages predate this checkpoint, so they retire against
	// the base generation through the same reclaim accounting as the graph pages
	// above; the just-minted durable re-materializations above are unaffected.
	for _, ref := range c.primaryPendingOverflowRetire {
		if appendErr := c.appendPrimaryRetirement(base, ref); appendErr != nil {
			return appendErr
		}
	}

	if base.root.PrimaryRoot.Kind == storeio.PagePrimaryLeaf {
		if len(c.primaryPendingParents) != 1 ||
			c.primaryPendingParents[0].checkpointLeaf == (storeio.PageRef{}) {
			return storeio.ErrSegmentedTabletRouterCorrupt
		}
		leafRef := c.primaryPendingParents[0].checkpointLeaf
		if leafRef.Length <= storeio.DirectPrimaryLeafMaxBytes {
			cut.root = leafRef
		} else {
			promotedRoot, promoteErr := storeio.PromotePrimaryLeavesToCatalog(
				tx, []storeio.SegmentedTabletRouterLeaf{{
					LocalID: 0, Ref: leafRef,
				}},
			)
			if promoteErr != nil {
				return promoteErr
			}
			cut.root = promotedRoot
			cut.promoted = true
		}
		return nil
	}
	if len(c.primaryPendingParents) == 0 && c.primaryTailSplit == nil {
		return nil
	}
	if err := cut.stageAnchors(); err != nil {
		return err
	}
	if err := cut.stageTablets(); err != nil {
		return err
	}
	if err := cut.stageCatalogLevel(false); err != nil {
		return err
	}
	if err := cut.stageCatalogLevel(true); err != nil {
		return err
	}
	return cut.stageCatalogRoot()
}

func (cut *primaryCheckpointCut) stageAnchors() error {
	c, tx, base, generation := cut.table, cut.tx, cut.base, cut.generation
	var anchorRewrites [filePrimaryPendingParentLimit]storeio.GlobalTabletCatalogAnchorHandleRewrite
	for index := range c.primaryPendingParents {
		pending := &c.primaryPendingParents[index]
		if pending.checkpointAnchor != (storeio.PageRef{}) {
			continue
		}
		tabletLease, acquireErr := c.cache.Acquire(
			pending.tabletRoute.Ref,
		)
		if acquireErr != nil {
			return acquireErr
		}
		tablet := storeio.AdmittedGlobalTabletCatalogTabletRoot(
			tabletLease.Page(),
			c.primaryCatalogBounds(base),
		)
		anchorLease, anchorErr := c.cache.Acquire(
			pending.anchorRoute.Ref,
		)
		if anchorErr != nil {
			tabletLease.Release()
			return anchorErr
		}
		anchor := storeio.AdmittedGlobalTabletCatalogAnchor(
			anchorLease.Page(), &tablet,
			pending.anchorRoute.PageID,
		)
		rewriteCount := 0
		for candidate := range c.primaryPendingParents {
			other := &c.primaryPendingParents[candidate]
			if other.anchorRoute.Ref !=
				pending.anchorRoute.Ref {
				continue
			}
			anchorRewrites[rewriteCount] =
				storeio.GlobalTabletCatalogAnchorHandleRewrite{
					Route: other.leafRoute,
					Ref:   other.checkpointLeaf,
				}
			rewriteCount++
		}
		anchorPage, allocateErr := tx.AllocateNear(
			storeio.PagePrimaryAnchor,
			storeio.SegmentedTabletRouterAnchorPageBytes,
			pending.anchorRoute.Ref.LogicalID, pending.anchorRoute.Ref.Offset,
		)
		if allocateErr == nil {
			_, allocateErr = tablet.RewriteAnchorHandles(
				anchorPage.Bytes(), generation,
				anchorRewrites[:rewriteCount],
				anchorPage.Ref(), &anchor,
			)
		}
		anchorLease.Release()
		tabletLease.Release()
		if allocateErr != nil {
			return allocateErr
		}
		if stageErr := anchorPage.Stage(); stageErr != nil {
			return stageErr
		}
		for candidate := range c.primaryPendingParents {
			other := &c.primaryPendingParents[candidate]
			if other.anchorRoute.Ref ==
				pending.anchorRoute.Ref {
				other.checkpointAnchor = anchorPage.Ref()
			}
		}
		if appendErr := c.appendPrimaryRetirement(
			base, pending.anchorRoute.Ref,
		); appendErr != nil {
			return appendErr
		}
	}
	return nil
}

func (cut *primaryCheckpointCut) stageTablets() error {
	c, tx, base, generation := cut.table, cut.tx, cut.base, cut.generation
	var rootRewrites [storeio.SegmentedTabletRouterMaxPages]storeio.GlobalTabletCatalogAnchorRefRewrite
	for index := range c.primaryPendingParents {
		pending := &c.primaryPendingParents[index]
		if pending.checkpointTablet != (storeio.PageRef{}) {
			continue
		}
		tabletLease, acquireErr := c.cache.Acquire(
			pending.tabletRoute.Ref,
		)
		if acquireErr != nil {
			return acquireErr
		}
		tablet := storeio.AdmittedGlobalTabletCatalogTabletRoot(
			tabletLease.Page(),
			c.primaryCatalogBounds(base),
		)
		rewriteCount := 0
		for candidate := range c.primaryPendingParents {
			other := &c.primaryPendingParents[candidate]
			if other.tabletRoute.Ref !=
				pending.tabletRoute.Ref {
				continue
			}
			duplicate := false
			for prior := 0; prior < rewriteCount; prior++ {
				if rootRewrites[prior].PageID ==
					other.anchorRoute.PageID {
					duplicate = true
					break
				}
			}
			if duplicate {
				continue
			}
			rootRewrites[rewriteCount] =
				storeio.GlobalTabletCatalogAnchorRefRewrite{
					PageID: other.anchorRoute.PageID,
					Ref:    other.checkpointAnchor,
				}
			rewriteCount++
		}
		tabletPage, allocateErr := tx.AllocateNear(
			storeio.PageTabletRoute,
			storeio.GlobalTabletCatalogTabletBytes,
			pending.tabletRoute.Ref.LogicalID, pending.tabletRoute.Ref.Offset,
		)
		var rawRoot []byte
		if allocateErr == nil {
			rawRoot, allocateErr = tablet.RewriteAnchorRefs(
				c.primaryRootScratch, generation,
				rootRewrites[:rewriteCount],
			)
		}
		locator, locatorOK := tablet.LocatorRef()
		if allocateErr == nil && !locatorOK {
			allocateErr = storeio.ErrGlobalTabletCatalogCorrupt
		}
		if allocateErr == nil {
			_, allocateErr =
				storeio.EncodeGlobalTabletCatalogTabletRoot(
					tabletPage.Bytes(),
					storeio.PageHeader{
						StoreID:    c.storeID,
						Generation: generation,
						LogicalID:  tabletPage.Ref().LogicalID,
						PageSize: storeio.
							GlobalTabletCatalogTabletBytes,
						PayloadLength: storeio.
							GlobalTabletCatalogRootHeader +
							storeio.
								SegmentedTabletRouterRootBytes,
						Kind: storeio.PageTabletRoute,
					},
					c.primaryMutationBounds(cut.tx), locator, rawRoot,
				)
		}
		tabletLease.Release()
		if allocateErr != nil {
			return allocateErr
		}
		if stageErr := tabletPage.Stage(); stageErr != nil {
			return stageErr
		}
		for candidate := range c.primaryPendingParents {
			other := &c.primaryPendingParents[candidate]
			if other.tabletRoute.Ref ==
				pending.tabletRoute.Ref {
				other.checkpointTablet = tabletPage.Ref()
			}
		}
		if appendErr := c.appendPrimaryRetirement(
			base, pending.tabletRoute.Ref,
		); appendErr != nil {
			return appendErr
		}
	}
	return nil
}

type checkpointNodeRewrites []storeio.GlobalTabletCatalogNodeHandleRewrite

func (r checkpointNodeRewrites) add(id uint32, ref storeio.PageRef) checkpointNodeRewrites {
	for _, h := range r {
		if h.ID == id {
			return r
		}
	}
	return append(r, storeio.GlobalTabletCatalogNodeHandleRewrite{ID: id, Ref: ref})
}

func (cut *primaryCheckpointCut) rewriteNode(ref storeio.PageRef, size uint32, rewrites checkpointNodeRewrites) (storeio.PageRef, error) {
	c := cut.table
	lease, err := c.cache.Acquire(ref)
	if err != nil {
		return storeio.PageRef{}, err
	}
	node := storeio.AdmittedGlobalTabletCatalogNode(lease.Page(), c.primaryCatalogBounds(cut.base))
	page, err := cut.tx.AllocateNear(storeio.PagePrimaryCatalog, size, ref.LogicalID, ref.Offset)
	if err == nil {
		_, err = node.RewriteHandles(page.Bytes(), cut.generation, c.primaryMutationBounds(cut.tx), rewrites)
	}
	lease.Release()
	if err != nil {
		return storeio.PageRef{}, err
	}
	if err := page.Stage(); err != nil {
		return storeio.PageRef{}, err
	}
	return page.Ref(), c.appendPrimaryRetirement(cut.base, ref)
}

func (p *filePrimaryPendingParent) catalogRewrite(branch bool) (parent storeio.PageRef, id uint32, child storeio.PageRef) {
	if branch {
		return p.branchRef, p.catalogRoute.ID, p.checkpointCatalog
	}
	return p.catalogRef, p.tabletRoute.ID, p.checkpointTablet
}

func (cut *primaryCheckpointCut) stageCatalogLevel(branch bool) error {
	parents := cut.table.primaryPendingParents
	var buf [filePrimaryPendingParentLimit]storeio.GlobalTabletCatalogNodeHandleRewrite
	for i := range parents {
		p := &parents[i]
		if branch {
			if !p.hasBranch || p.checkpointBranch != (storeio.PageRef{}) {
				continue
			}
		} else if p.checkpointCatalog != (storeio.PageRef{}) {
			continue
		}
		ref, _, _ := p.catalogRewrite(branch)
		rewrites := checkpointNodeRewrites(buf[:0])
		for j := range parents {
			if other, id, child := parents[j].catalogRewrite(branch); other == ref {
				rewrites = rewrites.add(id, child)
			}
		}
		next, err := cut.rewriteNode(ref, storeio.GlobalTabletCatalogNodeBytes, rewrites)
		if err != nil {
			return err
		}
		for j := range parents {
			if other, _, _ := parents[j].catalogRewrite(branch); other == ref {
				if branch {
					parents[j].checkpointBranch = next
				} else {
					parents[j].checkpointCatalog = next
				}
			}
		}
	}
	return nil
}

func (cut *primaryCheckpointCut) stageCatalogRoot() error {
	c := cut.table
	var buf [filePrimaryPendingParentLimit]storeio.GlobalTabletCatalogNodeHandleRewrite
	rewrites := checkpointNodeRewrites(buf[:0])
	for index := range c.primaryPendingParents {
		pending := &c.primaryPendingParents[index]
		id := pending.catalogRoute.ID
		ref := pending.checkpointCatalog
		if pending.hasBranch {
			id = pending.rootRoute.ID
			ref = pending.checkpointBranch
		}
		rewrites = rewrites.add(id, ref)
	}
	root := cut.base.root.PrimaryRoot
	var err error
	cut.root, err = cut.rewriteNode(root, root.Length, rewrites)
	return err
}
