package storeio

import (
	"encoding/binary"
	"errors"
	"fmt"
	"slices"
)

// ValidateGlobalTabletCatalogAnchor performs the context-free admission proof
// for one independently cached anchor. The selected tablet root later proves
// that its exact PageRef chose this page; this validator proves the common
// identity, complete anchor structure, leaf handles, and snapshot bounds once
// before an admitted reconstruction can trust resident offsets.
func ValidateGlobalTabletCatalogAnchor(
	src []byte, expected PageRef, bounds GlobalTabletCatalogBounds,
) error {
	header, payload, err := OpenPage(src)
	if err != nil {
		return globalTabletCatalogCorrupt("anchor admission envelope")
	}
	return ValidateGlobalTabletCatalogAnchorLoaded(header, payload, expected, bounds)
}

// ValidateGlobalTabletCatalogAnchorLoaded validates an already CRC-verified
// anchor payload during PageCache admission without re-hashing the page.
func ValidateGlobalTabletCatalogAnchorLoaded(
	header PageHeader, payload []byte, expected PageRef, bounds GlobalTabletCatalogBounds,
) error {
	if expected.LogicalID < GlobalTabletCatalogAnchorLogicalIDBase ||
		expected.LogicalID >= GlobalTabletCatalogAnchorLogicalIDLimit {
		return globalTabletCatalogCorrupt("anchor logical identity")
	}
	delta := expected.LogicalID - GlobalTabletCatalogAnchorLogicalIDBase
	tabletID := uint32(delta / SegmentedTabletRouterMaxPages)
	pageID := uint8(delta % SegmentedTabletRouterMaxPages)
	logicalID, ok := GlobalTabletCatalogAnchorLogicalID(tabletID, pageID)
	if !ok || logicalID != expected.LogicalID ||
		!globalTabletCatalogHeaderMatchesRef(header, expected, bounds) ||
		header.Kind != PagePrimaryAnchor ||
		header.PayloadLength != segmentedTabletRouterAnchorPayloadBytes ||
		len(payload) != segmentedTabletRouterAnchorPayloadBytes {
		return globalTabletCatalogCorrupt("anchor admission envelope")
	}
	var ranks [SegmentedTabletRouterMaxPages]byte
	router := SegmentedTabletRouterView{
		rootRanks: ranks[:], storeID: bounds.StoreID,
		tabletID: tabletID, generation: bounds.SelectedRootGeneration,
		pageCount:  SegmentedTabletRouterMaxPages,
		anchorKind: PagePrimaryAnchor, leafKind: PagePrimaryLeaf,
	}
	page, err := segmentedTabletRouterOpenAnchorPayload(
		header, payload, nil, router, pageID, expected,
	)
	if err != nil {
		return err
	}
	return validateGlobalTabletAnchorLeafBounds(page, tabletID, bounds)
}

func validateGlobalTabletAnchorLeafBounds(
	page segmentedTabletRouterAnchorView, tabletID uint32, bounds GlobalTabletCatalogBounds,
) error {
	for rank := 0; rank < int(page.count); rank++ {
		slot := page.ranks[rank]
		localID := binary.LittleEndian.Uint16(page.localIDs[int(slot)*2:])
		bucket, bucketOK := MakeTabletLocalIdentityBucket(
			tabletID, uint32(localID),
		)
		leaf, _, leafOK := page.handleAt(slot, BucketID(bucket))
		if !bucketOK || !leafOK || !bounds.contains(leaf) {
			return globalTabletCatalogCorrupt("anchor leaf bounds")
		}
	}
	return nil
}

func OpenGlobalTabletCatalogAnchor(
	src []byte, root *GlobalTabletCatalogTabletRootView, pageID uint8,
) (GlobalTabletCatalogAnchorView, error) {
	// PageRef does not carry StoreID. The independently admitted tablet root
	// supplies the Store fence and the common anchor envelope must match it.
	if root == nil || len(root.payload) == 0 || !root.bounds.valid() ||
		root.header.StoreID != root.bounds.StoreID ||
		root.header.Generation > root.bounds.SelectedRootGeneration {
		return GlobalTabletCatalogAnchorView{},
			globalTabletCatalogCorrupt("anchor without root")
	}
	ref, ok := root.inner.anchorRef(pageID)
	if !ok || globalTabletCatalogValidateFullRef(
		ref, ref.LogicalID, ref.Kind, SegmentedTabletRouterAnchorPageBytes,
		root.header.Generation, root.bounds,
	) != nil {
		return GlobalTabletCatalogAnchorView{},
			globalTabletCatalogCorrupt("anchor reference")
	}
	router := root.inner.segmentedView()
	page, err := segmentedTabletRouterOpenAnchor(src, router, pageID, ref)
	if err != nil {
		return GlobalTabletCatalogAnchorView{}, err
	}
	if err := validateGlobalTabletAnchorLeafBounds(page, root.inner.tabletID, root.bounds); err != nil {
		return GlobalTabletCatalogAnchorView{}, err
	}
	return GlobalTabletCatalogAnchorView{
		page: page, ref: ref, locator: root.locator,
		tabletID: root.inner.tabletID,
	}, nil
}

// AdmittedGlobalTabletCatalogAnchor reconstructs an anchor whose complete
// context-free structure was validated by PageCache admission and whose exact
// reference was selected by root. Calling it on arbitrary bytes is invalid.
func AdmittedGlobalTabletCatalogAnchor(
	src []byte, root *GlobalTabletCatalogTabletRootView, pageID uint8,
) GlobalTabletCatalogAnchorView {
	router := root.inner.segmentedView()
	ref, _ := root.inner.anchorRef(pageID)
	return GlobalTabletCatalogAnchorView{
		page: segmentedTabletRouterAdmittedAnchor(
			src, router, pageID,
		),
		ref: ref, locator: root.locator, tabletID: root.inner.tabletID,
	}
}

func (v *GlobalTabletCatalogAnchorView) RouteHashed(
	hash uint64, key []byte,
) (SegmentedTabletRouterRoute, bool) {
	if v == nil || len(v.page.image) == 0 {
		return SegmentedTabletRouterRoute{}, false
	}
	return v.page.routeAt(v.page.upperBound(key)-1, hash), true
}

// LowerBound returns the current leaf interval and its lexical row rank.
// The selected leaf can end before key when a shortest separator leaves a
// keyless gap; callers continue with the next rooted anchor row in that case.
func (v *GlobalTabletCatalogAnchorView) LowerBound(
	key []byte,
) (int, SegmentedTabletRouterRoute, bool) {
	if v == nil || len(v.page.image) == 0 {
		return 0, SegmentedTabletRouterRoute{}, false
	}
	rank := v.page.upperBound(key) - 1
	return rank, v.page.routeAt(rank, 0), true
}

// Count returns the number of lexical leaf rows in this anchor page.
func (v *GlobalTabletCatalogAnchorView) Count() int {
	if v == nil {
		return 0
	}
	return int(v.page.count)
}

// leafSplitNeedsNewAnchor reports whether inserting rightFence immediately
// after route would exceed this anchor's encoded fence-byte capacity. It is
// the anchor-local part of PlanLeafSplit; the complete public decision also
// qualifies the prospective halves and tablet-root floor.
func (v *GlobalTabletCatalogTabletRootView) validateAnchorEditOwner(
	anchor *GlobalTabletCatalogAnchorView, pageID uint8, errMsg string,
) error {
	if v == nil || anchor == nil || len(v.image) == 0 ||
		anchor.tabletID != v.inner.tabletID || anchor.locator != v.locator ||
		anchor.page.pageID != pageID {
		return fmt.Errorf("%w: %s", ErrInvalidWrite, errMsg)
	}
	anchorRef, ok := v.inner.anchorRef(pageID)
	if !ok || anchorRef != anchor.ref {
		return fmt.Errorf("%w: %s", ErrInvalidWrite, errMsg)
	}
	return nil
}

func (a *GlobalTabletCatalogAnchorView) validateRouteRank(
	route SegmentedTabletRouterRoute, errMsg string,
) (int, BucketZone, error) {
	currentRef, currentZone, ok := a.page.handleAt(route.RowSlot, route.Bucket)
	if !ok || currentRef != route.Ref {
		return -1, BucketZone{}, fmt.Errorf("%w: %s", ErrInvalidWrite, errMsg)
	}
	sourceRank := a.rankOfSlot(route.RowSlot)
	if sourceRank < 0 {
		return -1, BucketZone{}, fmt.Errorf("%w: %s", ErrInvalidWrite, errMsg)
	}
	return sourceRank, currentZone, nil
}

func (a *GlobalTabletCatalogAnchorView) validateInsertFences(
	sourceRank int, fences [][]byte, errMsg string,
) error {
	previous := a.page.fenceAt(sourceRank)
	for _, rightFence := range fences {
		if len(rightFence) == 0 || len(rightFence) > CommonPrimaryLeafMaxKeyBytes ||
			segmentedTabletRouterCompareFences(previous, segmentedTabletRouterFence{a: rightFence}) >= 0 {
			return fmt.Errorf("%w: %s", ErrInvalidWrite, errMsg)
		}
		previous = segmentedTabletRouterFence{a: rightFence}
	}
	if sourceRank+1 < int(a.page.count) &&
		segmentedTabletRouterCompareFences(previous, a.page.fenceAt(sourceRank+1)) >= 0 {
		return fmt.Errorf("%w: %s", ErrInvalidWrite, errMsg)
	}
	return nil
}

func (v *GlobalTabletCatalogAnchorView) leafSplitNeedsNewAnchor(
	route SegmentedTabletRouterRoute, rightFence []byte,
) (bool, error) {
	if v == nil || len(v.page.image) == 0 || route.PageID != v.page.pageID {
		return false, fmt.Errorf("%w: localized leaf split geometry", ErrInvalidWrite)
	}
	sourceRank, _, err := v.validateRouteRank(route, "localized leaf split route")
	if err != nil {
		return false, err
	}
	if err := v.validateInsertFences(sourceRank, [][]byte{rightFence}, "localized leaf split fence"); err != nil {
		return false, err
	}
	count := int(v.page.count) + 1
	if count > SegmentedTabletRouterRowsPerPage {
		return true, nil
	}
	insertRank := sourceRank + 1
	err = validateSegmentedTabletAnchorFenceGeometryAt(
		count,
		func(rank int) segmentedTabletRouterFence {
			if rank == insertRank {
				return segmentedTabletRouterFence{a: rightFence}
			}
			if rank > insertRank {
				rank--
			}
			return v.page.fenceAt(rank)
		},
	)
	if errors.Is(err, ErrSegmentedTabletRouterNoSpace) {
		return true, nil
	}
	return false, err
}

// RouteAt returns one leaf route in lexical rank order.
func (v *GlobalTabletCatalogAnchorView) RouteAt(
	rank int, hash uint64,
) (SegmentedTabletRouterRoute, bool) {
	if v == nil || rank < 0 || rank >= int(v.page.count) {
		return SegmentedTabletRouterRoute{}, false
	}
	return v.page.routeAt(rank, hash), true
}

// AppendFenceAt appends the lexical fence at rank to dst in flat form. Rank 0
// of the first anchor page is the empty tablet floor. It is the enumeration
// counterpart to RouteAt: a structural split/merge transaction rebuilds a
// tablet from its current leaf set, pairing each RouteAt handle with its fence
// to feed EncodeSegmentedTabletRouter. The appended bytes are owned by the
// caller because the source anchor page can retire in the same transaction.
// Supplying sufficient spare capacity makes the operation allocation-free.
func (v *GlobalTabletCatalogAnchorView) AppendFenceAt(
	dst []byte, rank int,
) ([]byte, bool) {
	if v == nil {
		return dst, false
	}
	fence, ok := v.page.fenceAtChecked(rank)
	if !ok {
		return dst, false
	}
	start := len(dst)
	n := fence.length()
	dst = slices.Grow(dst, n)[:start+n]
	fence.copyTo(dst[start:], 0)
	return dst, true
}

// FenceAt returns a freshly allocated owned copy. Structural callers that
// enumerate more than one row should use AppendFenceAt with a shared arena.
func (v *GlobalTabletCatalogAnchorView) FenceAt(rank int) ([]byte, bool) {
	return v.AppendFenceAt(nil, rank)
}

// ResolveBucket is the posting path. It verifies tablet identity, live locator
// state, selected anchor PageRef, and the inverse LocalID row binding.
func (v *GlobalTabletCatalogAnchorView) ResolveBucket(
	locator *GlobalTabletCatalogLocatorView, bucket BucketID,
) (PageRef, BucketZone, bool) {
	if v == nil || locator == nil {
		return PageRef{}, BucketZone{}, false
	}
	tabletID, localID, ok := SplitTabletLocalIdentityBucket(uint32(bucket))
	if !ok || tabletID != v.tabletID || locator.tabletID != tabletID {
		return PageRef{}, BucketZone{}, false
	}
	if locator.ref != v.locator {
		return PageRef{}, BucketZone{}, false
	}
	pageID, rowSlot, state := locator.Resolve(localID)
	if state != GlobalTabletCatalogLocatorLive || pageID != v.page.pageID ||
		binary.LittleEndian.Uint16(v.page.localIDs[int(rowSlot)*2:]) != localID {
		return PageRef{}, BucketZone{}, false
	}
	return v.page.handleAt(rowSlot, bucket)
}

func (v *globalTabletCatalogSegmentedRootView) rootUpperBound(key []byte) int {
	return segmentedTabletRouterRootUpperBound(v.rootOffsets, v.rootKeys, v.pageCount, key)
}

func (v *globalTabletCatalogSegmentedRootView) rootFence(
	rank int,
) segmentedTabletRouterFence {
	return segmentedTabletRouterRootFence(v.rootOffsets, v.rootKeys, rank)
}

func (v *globalTabletCatalogSegmentedRootView) anchorRef(
	pageID uint8,
) (PageRef, bool) {
	return segmentedTabletRouterDecodeAnchorRef(
		v.rootRefs, v.storeID, v.tabletID, v.generation,
		v.anchorKind, v.leafKind, pageID,
	)
}

func (v globalTabletCatalogSegmentedRootView) segmentedView() SegmentedTabletRouterView {
	return SegmentedTabletRouterView{
		root: v.root, rootRefs: v.rootRefs, rootRanks: v.rootRanks,
		rootOffsets: v.rootOffsets, rootKeys: v.rootKeys,
		storeID: v.storeID, tabletID: v.tabletID, generation: v.generation,
		pageCount: v.pageCount, anchorKind: v.anchorKind, leafKind: v.leafKind,
	}
}

func globalTabletCatalogRootRefsWithinBounds(
	root globalTabletCatalogSegmentedRootView,
	bounds GlobalTabletCatalogBounds,
) error {
	for rank := 0; rank < int(root.pageCount); rank++ {
		pageID := root.rootRanks[rank]
		ref, ok := root.anchorRef(pageID)
		if !ok || !bounds.contains(ref) {
			return fmt.Errorf("%w: tablet anchor bounds", ErrInvalidWrite)
		}
	}
	return nil
}

func globalTabletCatalogSegmentedRootFromSegmented(
	raw SegmentedTabletRouterView,
) globalTabletCatalogSegmentedRootView {
	return globalTabletCatalogSegmentedRootView{
		root: raw.root, rootRefs: raw.rootRefs, rootRanks: raw.rootRanks,
		rootOffsets: raw.rootOffsets, rootKeys: raw.rootKeys,
		storeID: raw.storeID, tabletID: raw.tabletID, generation: raw.generation,
		pageCount: raw.pageCount, anchorKind: raw.anchorKind, leafKind: raw.leafKind,
	}
}

func globalTabletCatalogOpenSegmentedRootOnly(root []byte) (globalTabletCatalogSegmentedRootView, error) {
	raw, err := parseSegmentedTabletRouterRootHeader(root)
	if err != nil {
		return globalTabletCatalogSegmentedRootView{}, globalTabletCatalogCorrupt("segmented root envelope")
	}
	if _, err := validateSegmentedTabletRootRanks(&raw, SegmentedTabletRouterMaxPages, globalTabletCatalogCorrupt); err != nil {
		return globalTabletCatalogSegmentedRootView{}, err
	}
	return globalTabletCatalogSegmentedRootFromSegmented(raw), nil
}

func admittedGlobalTabletCatalogSegmentedRootOnly(
	root []byte,
) globalTabletCatalogSegmentedRootView {
	return globalTabletCatalogSegmentedRootFromSegmented(
		sliceSegmentedTabletRoot(root, int(root[14]), int(binary.LittleEndian.Uint16(root[32:34]))),
	)
}
