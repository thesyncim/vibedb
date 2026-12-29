package durable

import (
	"bytes"
	"errors"
	"slices"

	"github.com/thesyncim/vibedb/internal/storeio"
)

// diffOnlineCompactionChangedLeavesLocked compares the compaction's pinned
// source leaf routes against the current settled resident router. When leaf
// topology (count and bucket IDs) is unchanged and at most
// onlineCompactionCatchupMaxLeaves leaves changed, it diffs those leaves and
// returns the exact set of inserted, updated, or deleted keys (up to
// onlineCompactionCatchupMaxKeys). Any topology change or excess churn
// declines cleanly with ok=false.
func (c *Table) diffOnlineCompactionChangedLeavesLocked(
	sourceLeafRefs []storeio.ResidentPrimaryRoute,
) (dirtyKeys [][]byte, ok bool, err error) {
	curRouter := c.primaryRouter.Load()
	if curRouter == nil || curRouter.Len() != len(sourceLeafRefs) {
		return nil, false, nil
	}
	type leafPair struct {
		src storeio.ResidentPrimaryRoute
		cur storeio.ResidentPrimaryRoute
	}
	var changedStack [onlineCompactionCatchupMaxLeaves]leafPair
	changed := changedStack[:0]
	for rank, srcRoute := range sourceLeafRefs {
		curRoute, exists := curRouter.RouteAtRank(rank)
		if !exists || curRoute.Bucket != srcRoute.Bucket {
			return nil, false, nil
		}
		if curRoute.Ref != srcRoute.Ref {
			if len(changed) >= onlineCompactionCatchupMaxLeaves {
				return nil, false, nil
			}
			changed = append(changed, leafPair{src: srcRoute, cur: curRoute})
		}
	}
	if len(changed) == 0 {
		return nil, true, nil
	}
	var keyArena []byte
	var keySpans [onlineCompactionCatchupMaxKeys]struct{ off, end int }
	dirtyCount := 0
	srcScratch := storeio.NewPrimaryLeafMutationScratch(c.options.MaxPageSize)
	for _, pair := range changed {
		srcLease, acqErr := c.cache.Acquire(pair.src.Ref)
		if acqErr != nil {
			return nil, false, acqErr
		}
		curLease, acqErr := c.cache.Acquire(pair.cur.Ref)
		if acqErr != nil {
			srcLease.Release()
			return nil, false, acqErr
		}
		if storeio.PrimaryLeafClassPayload(srcLease.Payload()) != storeio.CommonPrimaryLeafCompact ||
			storeio.PrimaryLeafClassPayload(curLease.Payload()) != storeio.CommonPrimaryLeafCompact {
			curLease.Release()
			srcLease.Release()
			return nil, false, nil
		}
		srcStripe, srcOK := storeio.AdmittedCachedCompactPrimaryStripe(srcLease.Header(), srcLease.Payload(), c.storeID, pair.src.Bucket)
		curStripe, curOK := storeio.AdmittedCachedCompactPrimaryStripe(curLease.Header(), curLease.Payload(), c.storeID, pair.cur.Bucket)
		if !srcOK || !curOK {
			curLease.Release()
			srcLease.Release()
			return nil, false, nil
		}
		srcRecs, renderErr := srcStripe.RenderRecordsWithScratch(srcScratch)
		if renderErr != nil {
			curLease.Release()
			srcLease.Release()
			return nil, false, renderErr
		}
		curRecs, renderErr := curStripe.RenderRecordsWithScratch(c.primaryLeafMutationScratch)
		if renderErr != nil {
			curLease.Release()
			srcLease.Release()
			return nil, false, renderErr
		}
		si, ci := 0, 0
		for si < len(srcRecs) || ci < len(curRecs) {
			cmp := 0
			switch {
			case si >= len(srcRecs):
				cmp = 1
			case ci >= len(curRecs):
				cmp = -1
			default:
				cmp = bytes.Compare(srcRecs[si].Key, curRecs[ci].Key)
			}
			var changedKey []byte
			switch {
			case cmp < 0:
				changedKey = srcRecs[si].Key
				si++
			case cmp > 0:
				changedKey = curRecs[ci].Key
				ci++
			default:
				sr, cr := srcRecs[si], curRecs[ci]
				si++
				ci++
				same := sr.Value.IsOverflow() == cr.Value.IsOverflow() &&
					((sr.Value.IsOverflow() && sr.Value.Overflow == cr.Value.Overflow) ||
						(!sr.Value.IsOverflow() && bytes.Equal(sr.Value.Inline, cr.Value.Inline)))
				if same {
					continue
				}
				changedKey = cr.Key
			}
			if dirtyCount >= onlineCompactionCatchupMaxKeys {
				curLease.Release()
				srcLease.Release()
				return nil, false, nil
			}
			off := len(keyArena)
			keyArena = append(keyArena, changedKey...)
			keySpans[dirtyCount] = struct{ off, end int }{off: off, end: len(keyArena)}
			dirtyCount++
		}
		curLease.Release()
		srcLease.Release()
	}
	if dirtyCount > 0 {
		dirtyKeys = make([][]byte, dirtyCount)
		for i := range dirtyCount {
			span := keySpans[i]
			dirtyKeys[i] = keyArena[span.off:span.end:span.end]
		}
	}
	return dirtyKeys, true, nil
}

// catchupOnlineCompactionDirtyLeavesLocked patches a bounded set of
// non-topology foreground key mutations directly into the staged compaction
// graph while writer is held. It returns (superseded, true, nil) when every
// dirty key fits without splitting/merging leaves; otherwise it declines
// cleanly with ok=false so the caller falls back to retry/starvation.
type onlineCompactionDirtyMutation struct {
	bucket storeio.BucketID
	key    []byte
	value  []byte
	found  bool
}

func (c *Table) catchupOnlineCompactionDirtyLeavesLocked(
	current *fileStoreState,
	manifest storeio.GenerationMigrationManifest,
	sink *storeio.GenerationMigrationChainedSink,
	build *onlineCompactionBuild,
	dirtyKeys [][]byte,
) (superseded []storeio.FreeExtent, ok bool, err error) {
	if current == nil || sink == nil || build == nil || build.router == nil || len(dirtyKeys) == 0 {
		return nil, false, nil
	}
	var mutStack [onlineCompactionCatchupMaxKeys]onlineCompactionDirtyMutation
	mutsAll := mutStack[:0]
	if len(dirtyKeys) > len(mutStack) {
		mutsAll = make([]onlineCompactionDirtyMutation, 0, len(dirtyKeys))
	}
	for _, key := range dirtyKeys {
		val, found, lookupErr := c.resolvePrimaryGraphPageWalkAdmitted(nil, current, key, nil)
		if lookupErr != nil {
			return nil, false, lookupErr
		}
		route, routed := build.router.Route(key)
		if !routed {
			return nil, false, nil
		}
		mutsAll = append(mutsAll, onlineCompactionDirtyMutation{
			bucket: route.Bucket, key: key, value: val, found: found,
		})
	}
	slices.SortFunc(mutsAll, func(a, b onlineCompactionDirtyMutation) int {
		if a.bucket < b.bucket {
			return -1
		}
		if a.bucket > b.bucket {
			return 1
		}
		return bytes.Compare(a.key, b.key)
	})
	var updated []storeio.CommonPrimaryLeafRecord
	gen := manifest.TargetGeneration
	for start := 0; start < len(mutsAll); {
		bucket := mutsAll[start].bucket
		end := start + 1
		for end < len(mutsAll) && mutsAll[end].bucket == bucket {
			end++
		}
		var caughtUp bool
		superseded, updated, caughtUp, err = c.catchupOnlineCompactionBucketLocked(
			current, sink, build, gen, bucket, mutsAll[start:end], updated, superseded,
		)
		start = end
		if err != nil || !caughtUp {
			return nil, false, err
		}
		curState := c.state.Load()
		rebuiltRouter, routerErr := storeio.BuildResidentPrimaryRouter(
			c.cache, build.primary, storeio.GlobalTabletCatalogBounds{
				StoreID:                c.storeID,
				SelectedRootGeneration: curState.root.Generation,
				FileEnd:                curState.fileEnd,
				NextLogicalID:          curState.root.NextLogicalID,
			},
		)
		if routerErr != nil {
			return nil, false, routerErr
		}
		build.router = rebuiltRouter
	}
	return superseded, true, nil
}

func (c *Table) catchupOnlineCompactionBucketLocked(
	current *fileStoreState,
	sink *storeio.GenerationMigrationChainedSink,
	build *onlineCompactionBuild,
	gen uint64,
	bucket storeio.BucketID,
	muts []onlineCompactionDirtyMutation,
	updated []storeio.CommonPrimaryLeafRecord,
	superseded []storeio.FreeExtent,
) ([]storeio.FreeExtent, []storeio.CommonPrimaryLeafRecord, bool, error) {
	_, targetFloor, foundFloor := build.router.ResolveBucketFloor(bucket)
	if !foundFloor {
		return superseded, updated, false, nil
	}
	routeKey := targetFloor
	if len(routeKey) == 0 {
		routeKey = muts[0].key
	}
	targetRoute, routed := build.router.Route(routeKey)
	if !routed || targetRoute.Bucket != bucket {
		return superseded, updated, false, nil
	}
	curState := c.state.Load()
	stagedState := &fileStoreState{
		root:     curState.root,
		fileEnd:  curState.fileEnd,
		freeHead: curState.freeHead,
	}
	stagedState.root.PrimaryRoot = build.primary
	var path filePrimaryMutationPath
	if pathErr := c.acquirePrimaryRoutingPath(&path, stagedState, routeKey, targetRoute); pathErr != nil {
		return superseded, updated, false, pathErr
	}
	defer path.Release()
	if storeio.PrimaryLeafClassPayload(path.leafLease.Payload()) != storeio.CommonPrimaryLeafCompact {
		return superseded, updated, false, nil
	}
	stripe, stripeOK := storeio.AdmittedCachedCompactPrimaryStripe(
		path.leafLease.Header(), path.leafLease.Payload(), c.storeID, bucket,
	)
	if !stripeOK {
		return superseded, updated, false, nil
	}
	records, renderErr := stripe.RenderRecordsWithScratch(c.primaryLeafMutationScratch)
	if renderErr != nil {
		return superseded, updated, false, renderErr
	}
	leafBounds := c.primaryLeafBounds(stagedState)
	updated = slices.Grow(updated[:0], len(records)+len(muts))[:0]
	ri, mi := 0, 0
	for ri < len(records) || mi < len(muts) {
		cmp := 0
		switch {
		case ri >= len(records):
			cmp = 1
		case mi >= len(muts):
			cmp = -1
		default:
			cmp = bytes.Compare(records[ri].Key, muts[mi].key)
		}
		if cmp < 0 {
			updated = append(updated, records[ri])
			ri++
			continue
		}
		m := muts[mi]
		mi++
		if cmp == 0 {
			oldRec := records[ri]
			ri++
			if oldRec.Value.IsOverflow() {
				exts, ovErr := c.collectPrimaryOverflowExtents(nil, oldRec.Value.Overflow, leafBounds)
				if ovErr != nil {
					return superseded, updated, false, ovErr
				}
				for _, ref := range exts {
					superseded = append(superseded, storeio.FreeExtent{Offset: ref.Offset, Length: uint64(ref.Length)})
				}
			}
			if !m.found {
				if build.documents == 0 {
					return superseded, updated, false, nil
				}
				build.documents--
				continue
			}
		} else {
			if !m.found {
				continue
			}
			build.documents++
		}
		rec := storeio.CommonPrimaryLeafRecord{Key: m.key}
		if len(m.value) <= c.options.InlineValueBytes {
			rec.Value.Inline = m.value
		} else {
			head, ovErr := c.stagePrimaryOverflowChainToSink(sink, m.value, gen)
			if ovErr != nil {
				return superseded, updated, false, ovErr
			}
			rec.Value.Overflow = head
		}
		updated = append(updated, rec)
	}
	if len(updated) == 0 || (primarySlotGeometryMaintained(current.root) && len(updated) > storeio.CommonPrimaryLeafWideSlots) {
		return superseded, updated, false, nil
	}
	if len(updated) <= storeio.CommonPrimaryLeafWideSlots {
		for i := range updated {
			updated[i].Slot = uint8(i)
		}
	} else {
		for i := range updated {
			updated[i].Slot = 0
		}
	}
	leafHeader := stripe.Header()
	leafHeader.Generation = gen
	image, encErr := storeio.EncodeBestCompactPrimaryStripe(
		c.primaryLeafScratch, leafHeader, c.storeID,
		updated, c.primaryUnifiedBuilder,
	)
	if encErr != nil {
		if errors.Is(encErr, storeio.ErrCommonPrimaryLeafFull) {
			return superseded, updated, false, nil
		}
		return superseded, updated, false, encErr
	}
	if path.directLeaf && uint32(len(image)) > storeio.DirectPrimaryLeafMaxBytes {
		return superseded, updated, false, nil
	}
	leafPage, allocErr := sink.AllocatePage(
		storeio.PagePrimaryLeaf, uint32(len(image)), path.leafRoute.Ref.LogicalID,
	)
	if allocErr != nil {
		return superseded, updated, false, allocErr
	}
	copy(leafPage.Bytes(), image)
	if stageErr := leafPage.Stage(); stageErr != nil {
		return superseded, updated, false, stageErr
	}
	nextLeaf := leafPage.Ref()
	superseded = append(superseded, storeio.FreeExtent{
		Offset: path.leafRoute.Ref.Offset, Length: uint64(path.leafRoute.Ref.Length),
	})
	if path.directLeaf {
		build.primary = nextLeaf
		return superseded, updated, true, nil
	}
	nextRoot, superseded, err := c.rewriteCatchupPathToSink(sink, curState, build.primary, gen, &path, nextLeaf, superseded)
	if err != nil {
		return superseded, updated, false, err
	}
	build.primary = nextRoot
	return superseded, updated, true, nil
}

func (c *Table) rewriteCatchupPathToSink(
	sink *storeio.GenerationMigrationChainedSink,
	curState *fileStoreState,
	oldPrimary storeio.PageRef,
	gen uint64,
	path *filePrimaryMutationPath,
	nextLeaf storeio.PageRef,
	superseded []storeio.FreeExtent,
) (storeio.PageRef, []storeio.FreeExtent, error) {
	anchorPage, allocErr := sink.AllocatePage(
		storeio.PagePrimaryAnchor,
		storeio.SegmentedTabletRouterAnchorPageBytes,
		path.anchorRoute.Ref.LogicalID,
	)
	if allocErr != nil {
		return storeio.PageRef{}, superseded, allocErr
	}
	cow, cowErr := path.tablet.RewriteHandleSameGeneration(
		c.primaryRootScratch, anchorPage.Bytes(), gen,
		path.leafRoute, nextLeaf, path.leafRoute.Zone, anchorPage.Ref(), &path.anchor,
	)
	if cowErr != nil {
		return storeio.PageRef{}, superseded, cowErr
	}
	if stageErr := anchorPage.Stage(); stageErr != nil {
		return storeio.PageRef{}, superseded, stageErr
	}
	tabletPage, allocErr := sink.AllocatePage(
		storeio.PageTabletRoute,
		storeio.GlobalTabletCatalogTabletBytes,
		path.tabletRoute.Ref.LogicalID,
	)
	if allocErr != nil {
		return storeio.PageRef{}, superseded, allocErr
	}
	locator, locOK := path.tablet.LocatorRef()
	if !locOK {
		return storeio.PageRef{}, superseded, storeio.ErrGlobalTabletCatalogCorrupt
	}
	bounds := storeio.GlobalTabletCatalogBounds{
		StoreID:                c.storeID,
		SelectedRootGeneration: curState.root.Generation,
		FileEnd:                max(curState.fileEnd, sink.BuildFileEnd()),
		NextLogicalID:          max(curState.root.NextLogicalID, sink.BuildNextLogicalID()),
	}
	if _, encErr := storeio.EncodeGlobalTabletCatalogTabletRoot(
		tabletPage.Bytes(),
		storeio.PageHeader{
			StoreID: c.storeID, Generation: gen,
			LogicalID: tabletPage.Ref().LogicalID,
			PageSize:  storeio.GlobalTabletCatalogTabletBytes,
			PayloadLength: storeio.GlobalTabletCatalogRootHeader +
				storeio.SegmentedTabletRouterRootBytes,
			Kind: storeio.PageTabletRoute,
		},
		bounds, locator, cow.Root,
	); encErr != nil {
		return storeio.PageRef{}, superseded, encErr
	}
	if stageErr := tabletPage.Stage(); stageErr != nil {
		return storeio.PageRef{}, superseded, stageErr
	}
	catalogRef, rwErr := rewriteCatalogNodeToSink(
		sink, curState, &bounds, gen, path.catalog,
		path.catalogLease.Header().LogicalID, storeio.GlobalTabletCatalogNodeBytes,
		path.tabletRoute.ID, tabletPage.Ref(),
	)
	if rwErr != nil {
		return storeio.PageRef{}, superseded, rwErr
	}
	childID, childRef := path.catalogRoute.ID, catalogRef
	if path.hasBranch {
		branchRef, bErr := rewriteCatalogNodeToSink(
			sink, curState, &bounds, gen, path.branch,
			path.branchLease.Header().LogicalID, storeio.GlobalTabletCatalogNodeBytes,
			path.catalogRoute.ID, catalogRef,
		)
		if bErr != nil {
			return storeio.PageRef{}, superseded, bErr
		}
		childID, childRef = path.rootRoute.ID, branchRef
		superseded = append(superseded, storeio.FreeExtent{
			Offset: path.branchRef.Offset, Length: uint64(path.branchRef.Length),
		})
	}
	rootRef, rErr := rewriteCatalogNodeToSink(
		sink, curState, &bounds, gen, path.root,
		oldPrimary.LogicalID, oldPrimary.Length, childID, childRef,
	)
	if rErr != nil {
		return storeio.PageRef{}, superseded, rErr
	}
	for _, ref := range [...]storeio.PageRef{
		path.anchorRoute.Ref,
		path.tabletRoute.Ref,
		path.catalogRef,
		oldPrimary,
	} {
		superseded = append(superseded, storeio.FreeExtent{
			Offset: ref.Offset, Length: uint64(ref.Length),
		})
	}
	return rootRef, superseded, nil
}

func rewriteCatalogNodeToSink(
	sink *storeio.GenerationMigrationChainedSink,
	curState *fileStoreState,
	bounds *storeio.GlobalTabletCatalogBounds,
	gen uint64,
	node storeio.GlobalTabletCatalogNodeView,
	logicalID uint64,
	pageBytes uint32,
	childID uint32,
	childRef storeio.PageRef,
) (storeio.PageRef, error) {
	page, err := sink.AllocatePage(storeio.PagePrimaryCatalog, pageBytes, logicalID)
	if err != nil {
		return storeio.PageRef{}, err
	}
	bounds.FileEnd = max(bounds.FileEnd, max(curState.fileEnd, sink.BuildFileEnd()))
	bounds.NextLogicalID = max(bounds.NextLogicalID, max(curState.root.NextLogicalID, sink.BuildNextLogicalID()))
	if _, err := node.RewriteHandleSameGeneration(page.Bytes(), gen, *bounds, childID, childRef); err != nil {
		return storeio.PageRef{}, err
	}
	if err := page.Stage(); err != nil {
		return storeio.PageRef{}, err
	}
	return page.Ref(), nil
}
