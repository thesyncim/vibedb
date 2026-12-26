package durable

import (
	"errors"

	"github.com/thesyncim/vibedb/internal/storeio"
)

// maxPrimaryCatalogDepth bounds the global tablet catalog hierarchy (Root ->
// Branch -> Leaf). Any walk exceeding this bound or violating strict monotonic
// level descent fails closed with ErrGlobalTabletCatalogCorrupt rather than
// infinite-looping or overflowing the stack on a cyclic corrupt page.
const maxPrimaryCatalogDepth = 3

func (c *Table) walkPrimaryCatalogLeaves(
	rootRef storeio.PageRef,
	catBounds storeio.GlobalTabletCatalogBounds,
	visit func(storeio.SegmentedTabletRouterRoute) error,
) error {
	return c.walkPrimaryCatalogLeavesBounded(rootRef, catBounds, 0, false, 0, 0, visit)
}

func (c *Table) walkPrimaryCatalogLeavesBounded(
	nodeRef storeio.PageRef,
	catBounds storeio.GlobalTabletCatalogBounds,
	depth int,
	hasParent bool,
	parentLevel storeio.GlobalTabletCatalogNodeLevel,
	expectedLevel storeio.GlobalTabletCatalogNodeLevel,
	visit func(storeio.SegmentedTabletRouterRoute) error,
) error {
	if depth >= maxPrimaryCatalogDepth {
		return storeio.ErrGlobalTabletCatalogCorrupt
	}
	if nodeRef.Kind == storeio.PagePrimaryLeaf {
		if depth != 0 {
			return storeio.ErrGlobalTabletCatalogCorrupt
		}
		bucketU, ok := storeio.MakeTabletLocalIdentityBucket(0, 0)
		if !ok {
			return storeio.ErrGlobalTabletCatalogCorrupt
		}
		return visit(storeio.SegmentedTabletRouterRoute{
			Bucket: storeio.BucketID(bucketU),
			Ref:    nodeRef,
		})
	}
	if nodeRef.Kind != storeio.PagePrimaryCatalog {
		return storeio.ErrGlobalTabletCatalogCorrupt
	}
	lease, err := c.cache.Acquire(nodeRef)
	if err != nil {
		return err
	}
	node, ok := storeio.AdmittedCachedGlobalTabletCatalogNode(lease.Header(), lease.Payload(), catBounds)
	if !ok {
		lease.Release()
		return storeio.ErrGlobalTabletCatalogCorrupt
	}
	level := node.Level()
	if hasParent && (level >= parentLevel || level != expectedLevel) {
		lease.Release()
		return storeio.ErrGlobalTabletCatalogCorrupt
	}
	if level == storeio.GlobalTabletCatalogLeaf {
		err = c.walkPrimaryCatalogLeafNode(&node, catBounds, visit)
		lease.Release()
		return err
	}
	childLevel := node.ChildLevel()
	if childLevel >= level {
		lease.Release()
		return storeio.ErrGlobalTabletCatalogCorrupt
	}
	// Branch or root node: iterate child catalog nodes.
	cursor := node.LowerBound(nil)
	for {
		childRoute, ok := cursor.Route()
		if !ok || childRoute.Ref == (storeio.PageRef{}) ||
			childRoute.Ref == nodeRef || childRoute.Ref.Offset == nodeRef.Offset ||
			childRoute.Ref.Kind != storeio.PagePrimaryCatalog {
			lease.Release()
			return storeio.ErrGlobalTabletCatalogCorrupt
		}
		if err := c.walkPrimaryCatalogLeavesBounded(
			childRoute.Ref, catBounds, depth+1, true, level, childLevel, visit,
		); err != nil {
			lease.Release()
			return err
		}
		if !cursor.Next() {
			break
		}
	}
	lease.Release()
	return nil
}

func (c *Table) walkPrimaryCatalogLeafNode(
	leaf *storeio.GlobalTabletCatalogNodeView,
	catBounds storeio.GlobalTabletCatalogBounds,
	visit func(storeio.SegmentedTabletRouterRoute) error,
) error {
	cursor := leaf.LowerBound(nil)
	for {
		tabletRoute, ok := cursor.Route()
		if !ok || tabletRoute.Ref == (storeio.PageRef{}) ||
			tabletRoute.Ref.Kind != storeio.PageTabletRoute {
			return storeio.ErrGlobalTabletCatalogCorrupt
		}
		tLease, err := c.cache.Acquire(tabletRoute.Ref)
		if err != nil {
			return err
		}
		tablet, ok := storeio.AdmittedCachedGlobalTabletCatalogTabletRoot(tLease.Header(), tLease.Payload(), catBounds)
		if !ok {
			tLease.Release()
			return storeio.ErrGlobalTabletCatalogCorrupt
		}
		anchorCount := tablet.AnchorCount()
		for aRank := 0; aRank < anchorCount; aRank++ {
			aRoute, ok := tablet.AnchorAt(aRank)
			if !ok || aRoute.Ref == (storeio.PageRef{}) ||
				aRoute.Ref.Kind != storeio.PagePrimaryAnchor {
				tLease.Release()
				return storeio.ErrGlobalTabletCatalogCorrupt
			}
			aLease, err := c.cache.Acquire(aRoute.Ref)
			if err != nil {
				tLease.Release()
				return err
			}
			anchor := storeio.AdmittedGlobalTabletCatalogAnchor(aLease.Page(), &tablet, aRoute.PageID)
			leafCount := anchor.Count()
			for lRank := 0; lRank < leafCount; lRank++ {
				lRoute, ok := anchor.RouteAt(lRank, 0)
				if !ok {
					aLease.Release()
					tLease.Release()
					return storeio.ErrGlobalTabletCatalogCorrupt
				}
				if err := visit(lRoute); err != nil {
					aLease.Release()
					tLease.Release()
					return err
				}
			}
			aLease.Release()
		}
		tLease.Release()
		if !cursor.Next() {
			break
		}
	}
	return nil
}

func (c *Table) routeKeyInPrimaryRoot(
	rootRef storeio.PageRef,
	catBounds storeio.GlobalTabletCatalogBounds,
	key []byte,
) (storeio.SegmentedTabletRouterRoute, error) {
	if rootRef.Kind == storeio.PagePrimaryLeaf {
		bucketU, ok := storeio.MakeTabletLocalIdentityBucket(0, 0)
		if !ok {
			return storeio.SegmentedTabletRouterRoute{}, storeio.ErrGlobalTabletCatalogCorrupt
		}
		return storeio.SegmentedTabletRouterRoute{
			Bucket: storeio.BucketID(bucketU),
			Ref:    rootRef,
		}, nil
	}
	if rootRef.Kind != storeio.PagePrimaryCatalog {
		return storeio.SegmentedTabletRouterRoute{}, storeio.ErrGlobalTabletCatalogCorrupt
	}
	curRef := rootRef
	var prevLevel, expectedLevel storeio.GlobalTabletCatalogNodeLevel
	for depth := 0; depth < maxPrimaryCatalogDepth; depth++ {
		lease, err := c.cache.Acquire(curRef)
		if err != nil {
			return storeio.SegmentedTabletRouterRoute{}, err
		}
		node, ok := storeio.AdmittedCachedGlobalTabletCatalogNode(lease.Header(), lease.Payload(), catBounds)
		if !ok {
			lease.Release()
			return storeio.SegmentedTabletRouterRoute{}, storeio.ErrGlobalTabletCatalogCorrupt
		}
		level := node.Level()
		if depth > 0 && (level >= prevLevel || level != expectedLevel) {
			lease.Release()
			return storeio.SegmentedTabletRouterRoute{}, storeio.ErrGlobalTabletCatalogCorrupt
		}
		child := node.Route(key)
		childLevel := node.ChildLevel()
		lease.Release()
		if child.Ref == (storeio.PageRef{}) {
			return storeio.SegmentedTabletRouterRoute{}, storeio.ErrGlobalTabletCatalogCorrupt
		}
		if level != storeio.GlobalTabletCatalogLeaf {
			if childLevel >= level || child.Ref == curRef ||
				child.Ref.Offset == curRef.Offset || child.Ref.Kind != storeio.PagePrimaryCatalog {
				return storeio.SegmentedTabletRouterRoute{}, storeio.ErrGlobalTabletCatalogCorrupt
			}
			prevLevel = level
			expectedLevel = childLevel
			curRef = child.Ref
			continue
		}
		if child.Ref.Kind != storeio.PageTabletRoute {
			return storeio.SegmentedTabletRouterRoute{}, storeio.ErrGlobalTabletCatalogCorrupt
		}
		tLease, err := c.cache.Acquire(child.Ref)
		if err != nil {
			return storeio.SegmentedTabletRouterRoute{}, err
		}
		tablet, ok := storeio.AdmittedCachedGlobalTabletCatalogTabletRoot(tLease.Header(), tLease.Payload(), catBounds)
		if !ok {
			tLease.Release()
			return storeio.SegmentedTabletRouterRoute{}, storeio.ErrGlobalTabletCatalogCorrupt
		}
		aRoute, ok := tablet.RouteAnchor(key)
		if !ok || aRoute.Ref == (storeio.PageRef{}) || aRoute.Ref.Kind != storeio.PagePrimaryAnchor {
			tLease.Release()
			return storeio.SegmentedTabletRouterRoute{}, storeio.ErrGlobalTabletCatalogCorrupt
		}
		aLease, err := c.cache.Acquire(aRoute.Ref)
		if err != nil {
			tLease.Release()
			return storeio.SegmentedTabletRouterRoute{}, err
		}
		anchor := storeio.AdmittedGlobalTabletCatalogAnchor(aLease.Page(), &tablet, aRoute.PageID)
		leafRoute, ok := anchor.RouteHashed(0, key)
		aLease.Release()
		tLease.Release()
		if !ok {
			return storeio.SegmentedTabletRouterRoute{}, storeio.ErrGlobalTabletCatalogCorrupt
		}
		return leafRoute, nil
	}
	return storeio.SegmentedTabletRouterRoute{}, storeio.ErrGlobalTabletCatalogCorrupt
}

func (c *Table) snapshotIsColumnar(state *fileStoreState) (bool, error) {
	if state == nil || state.root.PrimaryRoot == (storeio.PageRef{}) {
		return false, nil
	}
	catBounds := storeio.GlobalTabletCatalogBounds{
		StoreID:                c.storeID,
		SelectedRootGeneration: state.root.Generation,
		FileEnd:                state.fileEnd,
		NextLogicalID:          state.root.NextLogicalID,
	}
	err := c.walkPrimaryCatalogLeaves(state.root.PrimaryRoot, catBounds, func(route storeio.SegmentedTabletRouterRoute) error {
		lease, err := c.cache.Acquire(route.Ref)
		if err != nil {
			return err
		}
		cls := storeio.PrimaryLeafClass(lease.Page())
		lease.Release()
		if cls == storeio.CommonPrimaryLeafColumnar {
			return errColumnarDetected
		}
		return nil
	})
	if errors.Is(err, errColumnarDetected) {
		return true, nil
	}
	return false, err
}

func (c *Table) buildColumnarOnlineCompactionPrimary(
	state *fileStoreState,
	sink storeio.PrimaryGraphBuildSink,
) (storeio.PageRef, uint64, error) {
	colBuilder, err := storeio.NewColumnarPrimaryGraphStreamBuilder(sink)
	if err != nil {
		return storeio.PageRef{}, 0, err
	}
	catBounds := storeio.GlobalTabletCatalogBounds{
		StoreID:                c.storeID,
		SelectedRootGeneration: state.root.Generation,
		FileEnd:                state.fileEnd,
		NextLogicalID:          state.root.NextLogicalID,
	}
	var (
		docs       uint64
		lastKeyBuf [storeio.CommonPrimaryLeafMaxKeyBytes]byte
	)
	err = c.walkPrimaryCatalogLeaves(state.root.PrimaryRoot, catBounds, func(route storeio.SegmentedTabletRouterRoute) error {
		lease, err := c.cache.Acquire(route.Ref)
		if err != nil {
			return err
		}
		defer lease.Release()
		view, empty, err := admitColumnarPrimaryLeaf(lease.Header(), lease.Payload(), c.storeID, route.Bucket)
		if err != nil {
			return err
		}
		if empty {
			return nil
		}
		firstKey, ok := view.FirstKey()
		if !ok {
			return storeio.ErrCommonPrimaryLeafCorrupt
		}
		var lastKey []byte
		if view.HasKeysOverflow() {
			lastKey, ok = view.ExtLastKey()
		} else {
			lastKey, ok = view.AppendKey(lastKeyBuf[:0], view.Len()-1)
		}
		if !ok {
			return storeio.ErrCommonPrimaryLeafCorrupt
		}
		if err := c.stageWideCompactionLeaf(&view, lease.Page(), firstKey, lastKey, colBuilder, sink, state); err != nil {
			return err
		}
		docs += uint64(view.Len())
		return nil
	})
	if err != nil {
		return storeio.PageRef{}, 0, err
	}
	if docs == 0 {
		return storeio.PageRef{}, 0, storeio.ErrInvalidWrite
	}
	root, err := colBuilder.Finish()
	if err != nil {
		return storeio.PageRef{}, 0, err
	}
	return root, docs, nil
}
