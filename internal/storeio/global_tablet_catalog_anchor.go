package storeio

import (
	"bytes"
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
	for rank := 0; rank < int(page.count); rank++ {
		slot := page.ranks[rank]
		localID := binary.LittleEndian.Uint16(page.localIDs[int(slot)*2:])
		bucket, bucketOK := MakeTabletLocalIdentityBucket(
			root.inner.tabletID, uint32(localID),
		)
		leaf, _, leafOK := page.handleAt(slot, BucketID(bucket))
		if !bucketOK || !leafOK || !root.bounds.contains(leaf) {
			return GlobalTabletCatalogAnchorView{},
				globalTabletCatalogCorrupt("anchor leaf bounds")
		}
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
func (v *GlobalTabletCatalogAnchorView) leafSplitNeedsNewAnchor(
	route SegmentedTabletRouterRoute,
	rightFence []byte,
) (bool, error) {
	if v == nil || len(v.page.image) == 0 ||
		route.PageID != v.page.pageID ||
		len(rightFence) == 0 || len(rightFence) > CommonPrimaryLeafMaxKeyBytes {
		return false, fmt.Errorf(
			"%w: localized leaf split geometry", ErrInvalidWrite,
		)
	}
	currentRef, _, ok := v.page.handleAt(route.RowSlot, route.Bucket)
	if !ok || currentRef != route.Ref {
		return false, fmt.Errorf(
			"%w: localized leaf split route", ErrInvalidWrite,
		)
	}
	sourceRank := -1
	for rank := 0; rank < int(v.page.count); rank++ {
		if v.page.ranks[rank] == route.RowSlot {
			sourceRank = rank
			break
		}
	}
	if sourceRank < 0 {
		return false, fmt.Errorf(
			"%w: localized leaf split rank", ErrInvalidWrite,
		)
	}
	leftFloor := v.page.fenceAt(sourceRank)
	if segmentedTabletRouterCompareFences(
		leftFloor, segmentedTabletRouterFence{a: rightFence},
	) >= 0 || sourceRank+1 < int(v.page.count) &&
		segmentedTabletRouterCompareFences(
			segmentedTabletRouterFence{a: rightFence},
			v.page.fenceAt(sourceRank+1),
		) >= 0 {
		return false, fmt.Errorf(
			"%w: localized leaf split fence", ErrInvalidWrite,
		)
	}

	count := int(v.page.count) + 1
	if count > SegmentedTabletRouterRowsPerPage {
		return true, nil
	}
	insertRank := sourceRank + 1
	err := validateSegmentedTabletAnchorFenceGeometryAt(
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
	low, high := 1, int(v.pageCount)
	for low < high {
		mid := int(uint(low+high) >> 1)
		fence := v.rootFence(mid).a
		if bytes.Compare(fence, key) <= 0 {
			low = mid + 1
		} else {
			high = mid
		}
	}
	return low
}

func (v *globalTabletCatalogSegmentedRootView) rootFence(
	rank int,
) segmentedTabletRouterFence {
	start := int(binary.LittleEndian.Uint16(v.rootOffsets[rank*2:]))
	end := int(binary.LittleEndian.Uint16(v.rootOffsets[(rank+1)*2:]))
	return segmentedTabletRouterFence{a: v.rootKeys[start:end]}
}

func (v *globalTabletCatalogSegmentedRootView) anchorRef(
	pageID uint8,
) (PageRef, bool) {
	if pageID >= SegmentedTabletRouterMaxPages {
		return PageRef{}, false
	}
	start := int(pageID) * segmentedTabletRouterRootRefBytes
	src := v.rootRefs[start : start+segmentedTabletRouterRootRefBytes]
	if allZero(src) {
		return PageRef{}, false
	}
	logicalID, ok := GlobalTabletCatalogAnchorLogicalID(v.tabletID, pageID)
	if !ok {
		return PageRef{}, false
	}
	ref := PageRef{
		Offset:     segmentedTabletRouterGetUint48(src) << 12,
		LogicalID:  logicalID,
		Generation: segmentedTabletRouterGetUint48(src[6:]),
		Length:     uint32(4096) << src[12],
		Kind:       v.anchorKind,
	}
	return ref, segmentedTabletRouterValidateAnchorRef(
		ref,
		SegmentedTabletRouterHeader{
			StoreID: v.storeID, TabletID: v.tabletID,
			Generation: v.generation,
			AnchorKind: v.anchorKind, LeafKind: v.leafKind,
		},
		pageID,
	) == nil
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

func globalTabletCatalogOpenSegmentedRootOnly(
	root []byte,
) (globalTabletCatalogSegmentedRootView, error) {
	var view globalTabletCatalogSegmentedRootView
	if len(root) != SegmentedTabletRouterRootBytes ||
		string(root[:8]) != segmentedTabletRouterRootMagic ||
		binary.LittleEndian.Uint32(root[8:12]) != segmentedTabletRouterVersion ||
		binary.LittleEndian.Uint16(root[12:14]) != segmentedTabletRouterRootHeaderBytes ||
		root[14] == 0 || root[14] > SegmentedTabletRouterMaxPages ||
		PageKind(root[15]) != PagePrimaryAnchor ||
		PageKind(root[16]) != PagePrimaryLeaf ||
		!allZero(root[17:20]) || allZero(root[44:60]) ||
		!allZero(root[60:segmentedTabletRouterRootHeaderBytes]) ||
		!segmentedTabletRouterChecksumOK(root, segmentedTabletRouterRootTrailerAt) {
		return view, globalTabletCatalogCorrupt("segmented root envelope")
	}
	pageCount := int(root[14])
	tabletID := binary.LittleEndian.Uint32(root[20:24])
	generation := binary.LittleEndian.Uint64(root[24:32])
	keyBytes := int(binary.LittleEndian.Uint16(root[32:34]))
	if tabletID >= TabletLocalIdentityTabletCount ||
		generation == 0 || generation >= uint64(1)<<48 ||
		int(binary.LittleEndian.Uint16(root[34:36])) != pageCount ||
		binary.LittleEndian.Uint32(root[40:44]) != SegmentedTabletRouterRootBytes ||
		keyBytes > segmentedTabletRouterRootTrailerAt-segmentedTabletRouterRootKeysAt {
		return globalTabletCatalogSegmentedRootView{},
			globalTabletCatalogCorrupt("segmented root identity")
	}
	view = globalTabletCatalogSegmentedRootView{
		root:        root,
		rootRefs:    root[segmentedTabletRouterRootRefsAt:segmentedTabletRouterRootRanksAt],
		rootRanks:   root[segmentedTabletRouterRootRanksAt:segmentedTabletRouterRootOffsetsAt],
		rootOffsets: root[segmentedTabletRouterRootOffsetsAt:segmentedTabletRouterRootKeysAt],
		rootKeys:    root[segmentedTabletRouterRootKeysAt : segmentedTabletRouterRootKeysAt+keyBytes],
		storeID:     [16]byte(root[44:60]),
		tabletID:    tabletID, generation: generation, pageCount: uint8(pageCount),
		anchorKind: PageKind(root[15]), leafKind: PageKind(root[16]),
	}
	if binary.LittleEndian.Uint16(view.rootOffsets[pageCount*2:]) != uint16(keyBytes) ||
		!allZero(root[segmentedTabletRouterRootRanksAt+pageCount:segmentedTabletRouterRootOffsetsAt]) ||
		!allZero(root[segmentedTabletRouterRootOffsetsAt+(pageCount+1)*2:segmentedTabletRouterRootKeysAt]) ||
		!allZero(root[segmentedTabletRouterRootKeysAt+keyBytes:segmentedTabletRouterRootTrailerAt]) {
		return globalTabletCatalogSegmentedRootView{},
			globalTabletCatalogCorrupt("segmented root sections")
	}
	var seen uint16
	var previous segmentedTabletRouterFence
	for rank := range pageCount {
		start := int(binary.LittleEndian.Uint16(view.rootOffsets[rank*2:]))
		end := int(binary.LittleEndian.Uint16(view.rootOffsets[(rank+1)*2:]))
		pageID := view.rootRanks[rank]
		if start > end || end > keyBytes ||
			pageID >= SegmentedTabletRouterMaxPages ||
			seen&(uint16(1)<<pageID) != 0 {
			return globalTabletCatalogSegmentedRootView{},
				globalTabletCatalogCorrupt("segmented root order")
		}
		seen |= uint16(1) << pageID
		fence := view.rootFence(rank)
		if rank == 0 && fence.length() != 0 ||
			rank != 0 && segmentedTabletRouterCompareFences(previous, fence) >= 0 {
			return globalTabletCatalogSegmentedRootView{},
				globalTabletCatalogCorrupt("segmented root floors")
		}
		if _, ok := view.anchorRef(pageID); !ok {
			return globalTabletCatalogSegmentedRootView{},
				globalTabletCatalogCorrupt("segmented anchor reference")
		}
		previous = fence
	}
	for pageID := range SegmentedTabletRouterMaxPages {
		start := pageID * segmentedTabletRouterRootRefBytes
		if seen&(uint16(1)<<pageID) == 0 &&
			!allZero(view.rootRefs[start:start+segmentedTabletRouterRootRefBytes]) {
			return globalTabletCatalogSegmentedRootView{},
				globalTabletCatalogCorrupt("segmented unused reference")
		}
	}
	return view, nil
}

func admittedGlobalTabletCatalogSegmentedRootOnly(
	root []byte,
) globalTabletCatalogSegmentedRootView {
	pageCount := int(root[14])
	keyBytes := int(binary.LittleEndian.Uint16(root[32:34]))
	return globalTabletCatalogSegmentedRootView{
		root:        root,
		rootRefs:    root[segmentedTabletRouterRootRefsAt:segmentedTabletRouterRootRanksAt],
		rootRanks:   root[segmentedTabletRouterRootRanksAt:segmentedTabletRouterRootOffsetsAt],
		rootOffsets: root[segmentedTabletRouterRootOffsetsAt:segmentedTabletRouterRootKeysAt],
		rootKeys:    root[segmentedTabletRouterRootKeysAt : segmentedTabletRouterRootKeysAt+keyBytes],
		storeID:     [16]byte(root[44:60]),
		tabletID:    binary.LittleEndian.Uint32(root[20:24]),
		generation:  binary.LittleEndian.Uint64(root[24:32]),
		pageCount:   uint8(pageCount),
		anchorKind:  PageKind(root[15]),
		leafKind:    PageKind(root[16]),
	}
}
