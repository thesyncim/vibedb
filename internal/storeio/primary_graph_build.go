package storeio

import (
	"fmt"

	"github.com/thesyncim/vibedb/internal/memlife"
	"github.com/thesyncim/vibejson"
)

type tabletStageScratch struct {
	rawRoot    [SegmentedTabletRouterRootBytes]byte
	rawLocator [SegmentedTabletRouterLocatorBytes]byte
	rawAnchors []byte
}

var tabletStageScratchPool = memlife.NewPool[tabletStageScratch](nil, func(s *tabletStageScratch) bool {
	const maxAnchors = SegmentedTabletRouterMaxPages * SegmentedTabletRouterAnchorPageBytes
	if cap(s.rawAnchors) > maxAnchors {
		s.rawAnchors = nil
	} else {
		s.rawAnchors = memlife.ReuseBytes(s.rawAnchors, maxAnchors)
	}
	return true
})

func buildPrimaryLeaves(
	sink PrimaryGraphBuildSink,
	input []PrimaryGraphRecord,
	plans []primaryLeafPlan,
	placements []PrimaryGraphPlacement,
	summaries []vibejson.CompiledPointer,
) ([]primaryBuiltLeaf, error) {
	built := make([]primaryBuiltLeaf, len(plans))
	var unifiedBuilder *UnifiedPrimaryLeafBuilder
	defer func() {
		if unifiedBuilder != nil {
			releaseUnifiedPrimaryLeafBuilder(unifiedBuilder)
		}
	}()
	for rank := range plans {
		tabletID := uint32(rank / TabletLocalIdentityLocalCount)
		localID := uint32(rank % TabletLocalIdentityLocalCount)
		bucket, ok := MakeTabletLocalIdentityBucket(tabletID, localID)
		logicalID, logicalOK := CommonPrimaryLeafLogicalID(BucketID(bucket))
		if !ok || !logicalOK {
			return nil, fmt.Errorf("%w: primary leaf identity", ErrInvalidWrite)
		}
		retainedPayload := len(plans[rank].payload) != 0
		if plans[rank].class != CommonPrimaryLeafCompact || plans[rank].extent == 0 ||
			plans[rank].first < 0 || plans[rank].last > len(input) ||
			plans[rank].first >= plans[rank].last {
			return nil, fmt.Errorf("%w: non-unified primary plan", ErrInvalidWrite)
		}
		pageSize := uint32(plans[rank].extent)
		page, err := sink.AllocatePage(PagePrimaryLeaf, pageSize, logicalID)
		if err != nil {
			return nil, err
		}
		leafHeader := CommonPrimaryLeafHeader{
			StoreID: sink.StoreIdentity(), Generation: sink.BuildGeneration(),
			Bucket: BucketID(bucket), PageSize: pageSize,
		}
		var encodeErr error
		if retainedPayload {
			_, encodeErr = encodeCompactPrimaryStripePayload(
				page.Bytes(), leafHeader, plans[rank].payload,
			)
		} else {
			if unifiedBuilder == nil {
				unifiedBuilder = acquireUnifiedPrimaryLeafBuilder()
				if err := unifiedBuilder.SetCompactPrimarySummaries(summaries); err != nil {
					return nil, err
				}
			}
			_, encodeErr = encodeCompactPrimaryGraphStripe(
				page.Bytes(), leafHeader,
				input[plans[rank].first:plans[rank].last],
				placements != nil, unifiedBuilder,
			)
		}
		if encodeErr != nil {
			return nil, encodeErr
		}
		if placements != nil {
			if err := recordPrimaryPlacements(
				placements, input, plans[rank], BucketID(bucket),
			); err != nil {
				return nil, err
			}
		}
		if err := page.Stage(); err != nil {
			return nil, err
		}
		built[rank] = primaryBuiltLeaf{
			firstKey: input[plans[rank].first].keyBytes(),
			lastKey:  input[plans[rank].last-1].keyBytes(),
			ref:      page.Ref(),
		}
	}
	return built, nil
}

// recordPrimaryPlacements fills the compact stripe's posting-stable ordinal
// for every input row of one just-encoded leaf.
func recordPrimaryPlacements(
	placements []PrimaryGraphPlacement,
	input []PrimaryGraphRecord,
	plan primaryLeafPlan,
	bucket BucketID,
) error {
	if plan.class != CommonPrimaryLeafCompact || plan.first < 0 ||
		plan.last > len(input) || plan.last-plan.first > CommonPrimaryLeafWideSlots {
		return fmt.Errorf("%w: non-unified placement plan", ErrInvalidWrite)
	}
	for at := plan.first; at < plan.last; at++ {
		placements[at] = PrimaryGraphPlacement{
			Bucket: bucket, Slot: uint8(at - plan.first),
		}
	}
	return nil
}

func buildPrimaryTablets(
	sink PrimaryGraphBuildSink,
	leaves []primaryBuiltLeaf,
) ([]primaryCatalogChild, error) {
	tabletCount := (len(leaves) + TabletLocalIdentityLocalCount - 1) /
		TabletLocalIdentityLocalCount
	if tabletCount > TabletLocalIdentityTabletCount {
		return nil, fmt.Errorf("%w: tablet namespace exhausted", ErrInvalidWrite)
	}
	tablets := make([]primaryCatalogChild, tabletCount)
	var previousTabletMax []byte
	for tabletAt := range tabletCount {
		first := tabletAt * TabletLocalIdentityLocalCount
		last := min(first+TabletLocalIdentityLocalCount, len(leaves))
		tabletLeaves := leaves[first:last]
		tabletID := uint32(tabletAt)
		fences := make([][]byte, len(tabletLeaves))
		routerLeaves := make([]SegmentedTabletRouterLeaf, len(tabletLeaves))
		locatorEntries := make([]GlobalTabletCatalogLocatorEntry, len(tabletLeaves))
		for rank := range tabletLeaves {
			if rank != 0 {
				fence := make([]byte, len(tabletLeaves[rank].firstKey))
				var err error
				fences[rank], err = ShortestPrimaryFence(
					fence, tabletLeaves[rank-1].lastKey,
					tabletLeaves[rank].firstKey,
				)
				if err != nil {
					return nil, err
				}
			}
			localID := uint16(rank)
			routerLeaves[rank] = SegmentedTabletRouterLeaf{
				LocalID: localID, Fence: fences[rank],
				Ref: tabletLeaves[rank].ref,
			}
		}

		layout, err := PlanTabletLayout(routerLeaves)
		if err != nil {
			return nil, err
		}
		layout.fillOrderedLocators(locatorEntries)
		route, err := layout.stagePrimaryTablet(sink, tabletID, locatorEntries)
		if err != nil {
			return nil, err
		}

		var floor []byte
		if tabletAt != 0 {
			floor = make([]byte, len(tabletLeaves[0].firstKey))
			floor, err = ShortestPrimaryFence(
				floor, previousTabletMax, tabletLeaves[0].firstKey,
			)
			if err != nil {
				return nil, err
			}
		}
		tablets[tabletAt] = primaryCatalogChild{
			floor: floor, id: tabletID, ref: route,
		}
		previousTabletMax = tabletLeaves[len(tabletLeaves)-1].lastKey
	}
	return tablets, nil
}

// stagePrimaryTablet emits the anchors, locator and route in dependency
// order for both bulk builds and direct leaf promotion.
func (layout *TabletLayout) stagePrimaryTablet(
	sink PrimaryGraphBuildSink, tabletID uint32, locatorEntries []GlobalTabletCatalogLocatorEntry,
) (PageRef, error) {
	anchorPagesCount := layout.PageCount()
	if anchorPagesCount == 0 || anchorPagesCount > SegmentedTabletRouterMaxPages {
		return PageRef{}, fmt.Errorf("%w: primary anchor count", ErrInvalidWrite)
	}
	var (
		anchorPagesBuf [SegmentedTabletRouterMaxPages]PrimaryGraphBuildPage
		anchorRefsBuf  [SegmentedTabletRouterMaxPages]PageRef
	)
	anchorPages := anchorPagesBuf[:anchorPagesCount]
	anchorRefs := anchorRefsBuf[:anchorPagesCount]
	for pageID := 0; pageID < anchorPagesCount; pageID++ {
		anchorLogical, ok := GlobalTabletCatalogAnchorLogicalID(tabletID, uint8(pageID))
		if !ok {
			return PageRef{}, fmt.Errorf("%w: primary anchor identity", ErrInvalidWrite)
		}
		page, err := sink.AllocatePage(
			PagePrimaryAnchor, SegmentedTabletRouterAnchorPageBytes, anchorLogical,
		)
		if err != nil {
			return PageRef{}, err
		}
		anchorPages[pageID] = page
		anchorRefs[pageID] = page.Ref()
	}
	locatorLogical, locatorOK := GlobalTabletCatalogLocatorLogicalID(tabletID)
	routeLogical, routeOK := GlobalTabletCatalogTabletRootLogicalID(tabletID)
	if !locatorOK || !routeOK {
		return PageRef{}, fmt.Errorf("%w: primary tablet identity", ErrInvalidWrite)
	}
	locatorPage, err := sink.AllocatePage(
		PagePrimaryLocator, GlobalTabletCatalogLocatorBytes, locatorLogical,
	)
	if err != nil {
		return PageRef{}, err
	}
	routePage, err := sink.AllocatePage(
		PageTabletRoute, GlobalTabletCatalogTabletBytes, routeLogical,
	)
	if err != nil {
		return PageRef{}, err
	}
	stageBuf := tabletStageScratchPool.Get()
	defer tabletStageScratchPool.Put(stageBuf)
	rawRoot := stageBuf.rawRoot[:]
	rawLocator := stageBuf.rawLocator[:]
	needAnchors := anchorPagesCount * SegmentedTabletRouterAnchorPageBytes
	if cap(stageBuf.rawAnchors) < needAnchors {
		stageBuf.rawAnchors = make([]byte, needAnchors)
	}
	rawAnchors := stageBuf.rawAnchors[:needAnchors]
	header := SegmentedTabletRouterHeader{
		StoreID: sink.StoreIdentity(), TabletID: tabletID,
		Generation: sink.BuildGeneration(),
		AnchorKind: PagePrimaryAnchor, LeafKind: PagePrimaryLeaf,
	}
	if _, _, _, _, err := layout.Encode(
		rawRoot, rawLocator, rawAnchors, header, anchorRefs,
	); err != nil {
		return PageRef{}, err
	}
	for pageID := range anchorPages {
		start := pageID * SegmentedTabletRouterAnchorPageBytes
		copy(
			anchorPages[pageID].Bytes(),
			rawAnchors[start:start+SegmentedTabletRouterAnchorPageBytes],
		)
		if err := anchorPages[pageID].Stage(); err != nil {
			return PageRef{}, err
		}
	}
	if locatorEntries == nil {
		// Promoted leaves can have nonconsecutive or out-of-order local IDs.
		locatorEntries, err = BuildGlobalTabletCatalogLocatorEntries(rawLocator, layout.leaves)
		if err != nil {
			return PageRef{}, err
		}
	}
	bounds := primaryCatalogBounds(sink)
	if _, err := EncodeGlobalTabletCatalogLocator(
		locatorPage.Bytes(),
		PageHeader{
			StoreID: sink.StoreIdentity(), Generation: sink.BuildGeneration(),
			LogicalID: locatorLogical,
			PageSize:  GlobalTabletCatalogLocatorBytes,
			PayloadLength: GlobalTabletCatalogLocatorHeader +
				globalTabletCatalogPackedBytes,
			Kind: PagePrimaryLocator,
		},
		bounds, tabletID, sink.BuildGeneration(), locatorEntries,
	); err != nil {
		return PageRef{}, err
	}
	if err := locatorPage.Stage(); err != nil {
		return PageRef{}, err
	}
	if _, err := EncodeGlobalTabletCatalogTabletRoot(
		routePage.Bytes(),
		PageHeader{
			StoreID: sink.StoreIdentity(), Generation: sink.BuildGeneration(),
			LogicalID: routeLogical, PageSize: GlobalTabletCatalogTabletBytes,
			PayloadLength: GlobalTabletCatalogRootHeader +
				SegmentedTabletRouterRootBytes,
			Kind: PageTabletRoute,
		},
		bounds, locatorPage.Ref(), rawRoot,
	); err != nil {
		return PageRef{}, err
	}
	if err := routePage.Stage(); err != nil {
		return PageRef{}, err
	}
	return routePage.Ref(), nil
}

func buildPrimaryCatalog(
	sink PrimaryGraphBuildSink,
	tablets []primaryCatalogChild,
) (PageRef, error) {
	leafFanout := GlobalTabletCatalogWorstCaseFanout(
		GlobalTabletCatalogNodeBytes, CommonPrimaryLeafMaxKeyBytes,
	)
	rootFanout := GlobalTabletCatalogWorstCaseFanout(
		GlobalTabletCatalogRootBytes, CommonPrimaryLeafMaxKeyBytes,
	)
	if leafFanout == 0 || rootFanout == 0 {
		return PageRef{}, fmt.Errorf("%w: primary catalog geometry", ErrInvalidWrite)
	}
	leaves, err := buildPrimaryCatalogLevel(
		sink, GlobalTabletCatalogLeaf, tablets, leafFanout,
	)
	if err != nil {
		return PageRef{}, err
	}
	rootChildren := leaves
	rootChildLevel := GlobalTabletCatalogLeaf
	if len(leaves) > rootFanout {
		rootChildren, err = buildPrimaryCatalogLevel(
			sink, GlobalTabletCatalogBranch, leaves, leafFanout,
		)
		if err != nil {
			return PageRef{}, err
		}
		rootChildLevel = GlobalTabletCatalogBranch
	}
	if len(rootChildren) > rootFanout {
		return PageRef{}, fmt.Errorf("%w: primary catalog root capacity", ErrInvalidWrite)
	}
	rootPage, err := sink.AllocatePage(
		PagePrimaryCatalog, primaryCatalogRootExtent(len(rootChildren)),
		GlobalTabletCatalogRootLogicalID,
	)
	if err != nil {
		return PageRef{}, err
	}
	entries := primaryCatalogEntries(rootChildren)
	if _, err := EncodeGlobalTabletCatalogNode(
		rootPage.Bytes(),
		GlobalTabletCatalogNodeHeader{
			StoreID: sink.StoreIdentity(), Generation: sink.BuildGeneration(),
			LogicalID: GlobalTabletCatalogRootLogicalID,
			Level:     GlobalTabletCatalogRoot, RootChildLevel: rootChildLevel,
			Kind: PagePrimaryCatalog, ChildKind: PagePrimaryCatalog,
			ChildLength: GlobalTabletCatalogNodeBytes,
			Bounds:      primaryCatalogBounds(sink),
		},
		entries,
	); err != nil {
		return PageRef{}, err
	}
	if err := rootPage.Stage(); err != nil {
		return PageRef{}, err
	}
	return rootPage.Ref(), nil
}

func buildPrimaryCatalogLevel(
	sink PrimaryGraphBuildSink,
	level GlobalTabletCatalogNodeLevel,
	children []primaryCatalogChild,
	fanout int,
) ([]primaryCatalogChild, error) {
	count := (len(children) + fanout - 1) / fanout
	limit := GlobalTabletCatalogMaxLeafPages
	if level == GlobalTabletCatalogBranch {
		limit = GlobalTabletCatalogMaxBranchPages
	}
	if count > limit {
		return nil, fmt.Errorf("%w: primary catalog level capacity", ErrInvalidWrite)
	}
	result := make([]primaryCatalogChild, count)
	for pageID := range count {
		first := pageID * fanout
		last := min(first+fanout, len(children))
		logicalID, ok := GlobalTabletCatalogCatalogLeafLogicalID(uint32(pageID))
		if level == GlobalTabletCatalogBranch {
			logicalID, ok = GlobalTabletCatalogCatalogBranchLogicalID(uint32(pageID))
		}
		if !ok {
			return nil, fmt.Errorf("%w: primary catalog logical ID", ErrInvalidWrite)
		}
		page, err := sink.AllocatePage(
			PagePrimaryCatalog, GlobalTabletCatalogNodeBytes, logicalID,
		)
		if err != nil {
			return nil, err
		}
		childKind := PageTabletRoute
		childLength := uint32(GlobalTabletCatalogTabletBytes)
		if level == GlobalTabletCatalogBranch {
			childKind = PagePrimaryCatalog
			childLength = GlobalTabletCatalogNodeBytes
		}
		if _, err := EncodeGlobalTabletCatalogNode(
			page.Bytes(),
			GlobalTabletCatalogNodeHeader{
				StoreID: sink.StoreIdentity(), Generation: sink.BuildGeneration(),
				LogicalID: logicalID, PageID: uint32(pageID), Level: level,
				Kind: PagePrimaryCatalog, ChildKind: childKind,
				ChildLength: childLength, Bounds: primaryCatalogBounds(sink),
			},
			primaryCatalogEntries(children[first:last]),
		); err != nil {
			return nil, err
		}
		if err := page.Stage(); err != nil {
			return nil, err
		}
		result[pageID] = primaryCatalogChild{
			floor: children[first].floor, id: uint32(pageID), ref: page.Ref(),
		}
	}
	return result, nil
}

func primaryCatalogEntries(
	children []primaryCatalogChild,
) []GlobalTabletCatalogNodeEntry {
	entries := make([]GlobalTabletCatalogNodeEntry, len(children))
	for at := range children {
		entries[at] = GlobalTabletCatalogNodeEntry{
			ID: children[at].id, Ref: children[at].ref,
		}
		if at != 0 {
			entries[at].Floor = children[at].floor
		}
	}
	return entries
}

func primaryCatalogBounds(sink PrimaryGraphBuildSink) GlobalTabletCatalogBounds {
	// The catalog codec's admission context reserves room for the eventual
	// 64 KiB root. Tiny graphs can stage their tablet pages before physical
	// FileEnd reaches that size; the bottom-up build always allocates the root
	// before publication, so this is the exact prospective lower bound.
	fileEnd := max(sink.BuildFileEnd(), uint64(GlobalTabletCatalogRootBytes))
	return GlobalTabletCatalogBounds{
		StoreID:                sink.StoreIdentity(),
		SelectedRootGeneration: sink.BuildGeneration(),
		FileEnd:                fileEnd,
		NextLogicalID:          sink.BuildNextLogicalID(),
	}
}
