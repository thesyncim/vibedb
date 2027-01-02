package durable

import (
	"fmt"
	"slices"
	"unsafe"

	"github.com/thesyncim/vibedb/pkg/storeio"
)

const primaryTailSplitFoldFixedScratchBytes = uint64(
	storeio.SegmentedTabletRouterRootBytes + 2048,
)

// primaryTailSplitFoldScratchCharge conservatively accounts for the fold's
// right-fence slice, replacement descriptors, resolved route/result entries,
// InsertLeafPartition's second fence slice, its fixed identity bitmap, and the
// encoded root scratch. Full physical leaf transaction pages are charged by
// the foreground admission's bounded transaction-page reservation.
func primaryTailSplitFoldScratchCharge(leaves int) (uint64, bool) {
	if leaves < 2 {
		return 0, false
	}
	count := uint64(leaves)
	perLeaf := uint64(3*unsafe.Sizeof([]byte(nil)) +
		unsafe.Sizeof(storeio.SegmentedTabletRouterLeaf{}) +
		unsafe.Sizeof(primaryTailSplitFoldLeaf{}) + 64)
	maximum := ^uint64(0)
	if count > (maximum-primaryTailSplitFoldFixedScratchBytes)/
		perLeaf {
		return 0, false
	}
	return primaryTailSplitFoldFixedScratchBytes +
		count*perLeaf, true
}

// primaryTailSplitFoldLeaf pairs a reader-visible descendant with the route
// cell that must receive its physical handle when the checkpoint publishes.
// The route is resolved before the transaction's point of no return because
// no lookup may fail after PublishInline.
type primaryTailSplitFoldLeaf struct {
	route      storeio.ResidentPrimaryRoute
	volatile   storeio.PageRef
	checkpoint storeio.PageRef
}

type primaryTailSplitCatalog struct {
	tablet       storeio.GlobalTabletCatalogTabletRootView
	locator      storeio.GlobalTabletCatalogLocatorView
	anchor       storeio.GlobalTabletCatalogAnchorView
	locatorRef   storeio.PageRef
	tabletLease  storeio.PageLease
	locatorLease storeio.PageLease
	anchorLease  storeio.PageLease
}

func (cat *primaryTailSplitCatalog) release() {
	cat.anchorLease.Release()
	cat.locatorLease.Release()
	cat.tabletLease.Release()
}

// stagePrimaryTailSplitCheckpointLocked folds the complete current partition
// of one original physical leaf into the transaction already used by the
// ordinary checkpoint path. The caller holds c.writer exclusively.
func (c *Table) stagePrimaryTailSplitCheckpointLocked(
	tx *storeio.WriteTransaction,
	base, visible *fileStoreState,
	generation uint64,
	fold []primaryTailSplitFoldLeaf,
) ([]primaryTailSplitFoldLeaf, error) {
	if c == nil || tx == nil || base == nil || visible == nil {
		return nil, fmt.Errorf("%w: primary tail split checkpoint state", storeio.ErrInvalidWrite)
	}
	lineage, parent, err := c.validatePrimaryTailSplitCheckpointLocked(base, visible, generation)
	if err != nil {
		return nil, err
	}
	cat, err := c.acquirePrimaryTailSplitCatalogLocked(base, lineage)
	if err != nil {
		return nil, err
	}
	defer cat.release()

	source := lineage.source
	if err := planPrimaryTailSplitPartition(&cat, source, lineage.leaves); err != nil {
		return nil, err
	}

	// A two-way split uses local descriptors. Larger partitions grow
	// to their actual size under the existing admission charge.
	var pair [2]storeio.SegmentedTabletRouterLeaf
	n := len(lineage.leaves)
	replacements := slices.Grow(pair[:0], n)[:n]
	fold = slices.Grow(fold[:0], n)[:n]
	if err := c.stagePrimaryTailSplitLeavesLocked(tx, base, generation, lineage, replacements, fold); err != nil {
		return nil, err
	}
	anchorRef, tabletRef, err := c.stagePrimaryTailSplitMetadataLocked(
		tx, base, generation, &cat, lineage, replacements,
	)
	if err != nil {
		return nil, err
	}
	if err := c.resolvePrimaryTailSplitRoutes(lineage, fold); err != nil {
		return nil, err
	}
	parent.checkpointLeaf = replacements[0].Ref
	parent.checkpointAnchor = anchorRef
	parent.checkpointTablet = tabletRef
	return fold, nil
}

func (c *Table) validatePrimaryTailSplitCheckpointLocked(
	base, visible *fileStoreState,
	generation uint64,
) (*primaryTailSplitLineage, *filePrimaryPendingParent, error) {
	lineage := c.primaryTailSplit
	if lineage == nil || c.journalReplaying ||
		len(c.primaryPendingParents) != 1 || len(lineage.leaves) < 2 {
		return nil, nil, fmt.Errorf("%w: primary tail split checkpoint state", storeio.ErrInvalidWrite)
	}
	parent := &c.primaryPendingParents[0]
	source := lineage.source
	if parent.leafRoute.Ref != source.leafRoute.Ref ||
		parent.leafRoute.Bucket != source.leafRoute.Bucket ||
		parent.anchorRoute.Ref != source.anchorRoute.Ref ||
		parent.tabletRoute.Ref != source.tabletRoute.Ref ||
		parent.catalogRef != source.catalogRef ||
		parent.branchRef != source.branchRef ||
		parent.hasBranch != source.hasBranch {
		return nil, nil, fmt.Errorf("%w: primary tail split source parent", storeio.ErrInvalidWrite)
	}
	tabletID, sourceLocalID, ok := storeio.SplitTabletLocalIdentityBucket(
		uint32(source.leafRoute.Bucket),
	)
	if !ok || tabletID != lineage.tabletID ||
		lineage.leaves[0].localID != sourceLocalID ||
		generation != visible.root.Generation ||
		generation <= base.root.Generation {
		return nil, nil, fmt.Errorf("%w: primary tail split identity", storeio.ErrInvalidWrite)
	}
	return lineage, parent, nil
}

func (c *Table) acquirePrimaryTailSplitCatalogLocked(
	base *fileStoreState,
	lineage *primaryTailSplitLineage,
) (primaryTailSplitCatalog, error) {
	var cat primaryTailSplitCatalog
	source := lineage.source
	baseBounds := c.primaryCatalogBounds(base)
	tabletLease, err := c.cache.Acquire(source.tabletRoute.Ref)
	if err != nil {
		return cat, err
	}
	tablet := storeio.AdmittedGlobalTabletCatalogTabletRoot(
		tabletLease.Page(), baseBounds,
	)
	if tablet.TabletID() != lineage.tabletID {
		tabletLease.Release()
		return cat, storeio.ErrGlobalTabletCatalogCorrupt
	}
	locatorRef, ok := tablet.LocatorRef()
	if !ok {
		tabletLease.Release()
		return cat, storeio.ErrGlobalTabletCatalogCorrupt
	}
	locatorLease, err := c.cache.Acquire(locatorRef)
	if err != nil {
		tabletLease.Release()
		return cat, err
	}
	locator, err := storeio.OpenGlobalTabletCatalogLocator(
		locatorLease.Page(), locatorRef, baseBounds,
	)
	if err != nil {
		locatorLease.Release()
		tabletLease.Release()
		return cat, err
	}
	anchorLease, err := c.cache.Acquire(source.anchorRoute.Ref)
	if err != nil {
		locatorLease.Release()
		tabletLease.Release()
		return cat, err
	}
	anchor := storeio.AdmittedGlobalTabletCatalogAnchor(
		anchorLease.Page(), &tablet, source.anchorRoute.PageID,
	)
	return primaryTailSplitCatalog{
		tablet:       tablet,
		locator:      locator,
		anchor:       anchor,
		locatorRef:   locatorRef,
		tabletLease:  tabletLease,
		locatorLease: locatorLease,
		anchorLease:  anchorLease,
	}, nil
}

// planPrimaryTailSplitPartition requalifies the complete partition against the
// original sealed anchor before allocating any checkpoint pages. This
// preserves the physical anchor's local fence coordinate even though the
// resident router carries a global tablet floor for its first route.
func planPrimaryTailSplitPartition(
	cat *primaryTailSplitCatalog,
	source filePrimaryPendingParent,
	leaves []primaryTailSplitLeaf,
) error {
	var fenceStack [16][]byte
	fenceCount := len(leaves) - 1
	rightFences := slices.Grow(fenceStack[:0], fenceCount)[:fenceCount]
	for index := 1; index < len(leaves); index++ {
		rightFences[index-1] = leaves[index].localFloor
	}
	plan, err := cat.tablet.PlanLeafPartition(
		&cat.anchor, source.leafRoute, rightFences,
	)
	if err != nil {
		return err
	}
	if plan.RequiresTabletRebuild() ||
		int(plan.ReplacementCount()) != len(leaves) {
		return ErrCheckpointGroupPressure
	}
	return nil
}

func (c *Table) stagePrimaryTailSplitLeavesLocked(
	tx *storeio.WriteTransaction,
	base *fileStoreState,
	generation uint64,
	lineage *primaryTailSplitLineage,
	replacements []storeio.SegmentedTabletRouterLeaf,
	fold []primaryTailSplitFoldLeaf,
) error {
	layout, err := storeio.MutableStoreLayout(uint32(c.options.PageSize))
	if err != nil {
		return err
	}
	for index := range lineage.leaves {
		leaf := &lineage.leaves[index]
		bucketValue, bucketOK := storeio.MakeTabletLocalIdentityBucket(
			lineage.tabletID, uint32(leaf.localID),
		)
		logicalID, logicalOK := storeio.CommonPrimaryLeafLogicalID(
			storeio.BucketID(bucketValue),
		)
		if !bucketOK || !logicalOK || leaf.volatile.Kind != storeio.PagePrimaryLeaf ||
			leaf.volatile.LogicalID != logicalID || leaf.volatile.Offset < base.fileEnd {
			return fmt.Errorf("%w: primary tail split volatile leaf identity", storeio.ErrCommonPrimaryLeafCorrupt)
		}
		bucket := storeio.BucketID(bucketValue)
		lease, acquireErr := c.cache.Acquire(leaf.volatile)
		if acquireErr != nil {
			return acquireErr
		}
		header := lease.Header()
		class := storeio.PrimaryLeafClassPayload(lease.Payload())
		if class != storeio.CommonPrimaryLeafCompact {
			lease.Release()
			return fmt.Errorf("%w: unsupported primary leaf class %d", storeio.ErrCommonPrimaryLeafCorrupt, class)
		}
		stripe, stripeOK := storeio.AdmittedCachedCompactPrimaryStripe(
			header, lease.Payload(), c.storeID, bucket,
		)
		if !stripeOK {
			lease.Release()
			return storeio.ErrCommonPrimaryLeafCorrupt
		}
		if stripe.HasOverflowRows() {
			lease.Release()
			return ErrCheckpointGroupPressure
		}
		image, cloneErr := restampPrimaryLeaf(
			c.primaryLeafScratch, lease.Page(), header.Generation, generation,
		)
		lease.Release()
		if cloneErr != nil {
			return cloneErr
		}
		page, allocErr := tx.AllocateNear(
			storeio.PagePrimaryLeaf, uint32(len(image)), leaf.volatile.LogicalID,
			primaryLeafPlacementHint(bucket, layout.DataStart),
		)
		if allocErr != nil {
			return allocErr
		}
		copy(page.Bytes(), image)
		if stageErr := page.Stage(); stageErr != nil {
			return stageErr
		}
		ref := page.Ref()
		replacements[index] = storeio.SegmentedTabletRouterLeaf{
			LocalID: leaf.localID, Fence: leaf.localFloor,
			Ref: ref, Zone: leaf.zone,
		}
		fold[index] = primaryTailSplitFoldLeaf{
			volatile: leaf.volatile, checkpoint: ref,
		}
	}
	return nil
}

func (c *Table) stagePrimaryTailSplitMetadataLocked(
	tx *storeio.WriteTransaction,
	base *fileStoreState,
	generation uint64,
	cat *primaryTailSplitCatalog,
	lineage *primaryTailSplitLineage,
	replacements []storeio.SegmentedTabletRouterLeaf,
) (anchorRef, tabletRef storeio.PageRef, err error) {
	source := lineage.source
	locatorLogical, ok := storeio.GlobalTabletCatalogLocatorLogicalID(
		lineage.tabletID,
	)
	if !ok {
		return storeio.PageRef{}, storeio.PageRef{}, storeio.ErrGlobalTabletCatalogCorrupt
	}
	locatorPage, err := tx.AllocateNear(
		storeio.PagePrimaryLocator, storeio.GlobalTabletCatalogLocatorBytes,
		locatorLogical, cat.locatorRef.Offset,
	)
	if err != nil {
		return storeio.PageRef{}, storeio.PageRef{}, err
	}
	anchorPage, err := tx.AllocateNear(
		storeio.PagePrimaryAnchor,
		storeio.SegmentedTabletRouterAnchorPageBytes,
		source.anchorRoute.Ref.LogicalID, source.anchorRoute.Ref.Offset,
	)
	if err != nil {
		return storeio.PageRef{}, storeio.PageRef{}, err
	}
	tabletPage, err := tx.AllocateNear(
		storeio.PageTabletRoute, storeio.GlobalTabletCatalogTabletBytes,
		source.tabletRoute.Ref.LogicalID, source.tabletRoute.Ref.Offset,
	)
	if err != nil {
		return storeio.PageRef{}, storeio.PageRef{}, err
	}
	// EncodeGlobalTabletCatalogTabletRoot copies the root into the
	// transaction page before the writer can reuse this buffer.
	partition, err := cat.tablet.InsertLeafPartition(
		c.primaryRootScratch, locatorPage.Bytes(), anchorPage.Bytes(), generation,
		source.leafRoute, replacements, anchorPage.Ref(), &cat.locator, &cat.anchor,
	)
	if err != nil {
		return storeio.PageRef{}, storeio.PageRef{}, err
	}
	if err := anchorPage.Stage(); err != nil {
		return storeio.PageRef{}, storeio.PageRef{}, err
	}
	if err := locatorPage.Stage(); err != nil {
		return storeio.PageRef{}, storeio.PageRef{}, err
	}
	if err := c.stageTabletRootPage(tabletPage, generation, c.primaryMutationBounds(tx), locatorPage.Ref(), partition.Root); err != nil {
		return storeio.PageRef{}, storeio.PageRef{}, err
	}
	oldRefs := [...]storeio.PageRef{
		source.leafRoute.Ref, cat.locatorRef,
		source.anchorRoute.Ref, source.tabletRoute.Ref,
	}
	if err := c.appendPrimaryRetirements(base, oldRefs[:]); err != nil {
		return storeio.PageRef{}, storeio.PageRef{}, err
	}
	return anchorPage.Ref(), tabletPage.Ref(), nil
}

func (c *Table) resolvePrimaryTailSplitRoutes(
	lineage *primaryTailSplitLineage,
	fold []primaryTailSplitFoldLeaf,
) error {
	router := c.primaryRouter.Load()
	for index := range lineage.leaves {
		leaf := &lineage.leaves[index]
		bucketValue, _ := storeio.MakeTabletLocalIdentityBucket(
			lineage.tabletID, uint32(leaf.localID),
		)
		bucket := storeio.BucketID(bucketValue)
		route, routeOK := router.ResolveBucketID(bucket)
		if !routeOK || route.Ref != leaf.volatile || route.Bucket != bucket {
			return fmt.Errorf("%w: primary tail split resident route", storeio.ErrSegmentedTabletRouterCorrupt)
		}
		fold[index].route = route
	}
	return nil
}
