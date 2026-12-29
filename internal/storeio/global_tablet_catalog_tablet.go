package storeio

import (
	"encoding/binary"
	"fmt"
)

func validateTabletRootBinding(
	inner globalTabletCatalogSegmentedRootView, header PageHeader, locator PageRef, bounds GlobalTabletCatalogBounds,
) bool {
	logicalID, ok := GlobalTabletCatalogTabletRootLogicalID(inner.tabletID)
	locatorLogical, locatorOK := GlobalTabletCatalogLocatorLogicalID(inner.tabletID)
	return ok && locatorOK && inner.storeID == header.StoreID &&
		header.LogicalID == logicalID && header.Generation == inner.generation &&
		locator.Kind == PagePrimaryLocator &&
		globalTabletCatalogValidateFullRef(locator, locatorLogical, locator.Kind, GlobalTabletCatalogLocatorBytes, header.Generation, bounds) == nil &&
		globalTabletCatalogRootRefsWithinBounds(inner, bounds) == nil
}

func makeAdmittedTabletRootView(header PageHeader, payload, image []byte, bounds GlobalTabletCatalogBounds) GlobalTabletCatalogTabletRootView {
	return GlobalTabletCatalogTabletRootView{
		image: image, payload: payload, header: header,
		inner:   admittedGlobalTabletCatalogSegmentedRootOnly(payload[GlobalTabletCatalogRootHeader:]),
		locator: decodePageRef(payload[16 : 16+PageRefSize]),
		bounds:  bounds,
	}
}

// EncodeGlobalTabletCatalogTabletRoot wraps one validated segmented root.
// The complete locator reference is encoded, checksum-bound, and recoverable.
func EncodeGlobalTabletCatalogTabletRoot(
	dst []byte, header PageHeader, bounds GlobalTabletCatalogBounds,
	locator PageRef, segmentedRoot []byte,
) ([]byte, error) {
	inner, err := globalTabletCatalogOpenSegmentedRootOnly(segmentedRoot)
	const payloadLength = GlobalTabletCatalogRootHeader + SegmentedTabletRouterRootBytes
	if err != nil || len(dst) < GlobalTabletCatalogTabletBytes ||
		header.Kind != PageTabletRoute ||
		header.PageSize != GlobalTabletCatalogTabletBytes ||
		header.PayloadLength != payloadLength ||
		header.StoreID != bounds.StoreID ||
		header.Generation > bounds.SelectedRootGeneration ||
		!bounds.valid() || header.LogicalID >= bounds.NextLogicalID ||
		!validateTabletRootBinding(inner, header, locator, bounds) {
		return nil, fmt.Errorf("%w: cacheable tablet-root identity", ErrInvalidWrite)
	}
	payload, err := InitPage(dst[:GlobalTabletCatalogTabletBytes], header)
	if err != nil {
		return nil, err
	}
	binary.LittleEndian.PutUint32(payload[0:4], globalTabletCatalogRootVersion)
	binary.LittleEndian.PutUint32(payload[4:8], inner.tabletID)
	binary.LittleEndian.PutUint32(payload[8:12], SegmentedTabletRouterRootBytes)
	encodePageRef(payload[16:16+PageRefSize], locator)
	copy(payload[GlobalTabletCatalogRootHeader:], segmentedRoot)
	if _, err := sealInitializedPage(dst[:GlobalTabletCatalogTabletBytes]); err != nil {
		return nil, err
	}
	return dst[:GlobalTabletCatalogTabletBytes], nil
}

func OpenGlobalTabletCatalogTabletRoot(src []byte, expected PageRef, bounds GlobalTabletCatalogBounds) (GlobalTabletCatalogTabletRootView, error) {
	header, payload, err := OpenPage(src)
	if err != nil {
		return GlobalTabletCatalogTabletRootView{}, globalTabletCatalogCorrupt("tablet root wrapper")
	}
	return openGlobalTabletCatalogTabletRootPayload(header, payload, src[:header.PageSize], expected, bounds)
}

// ValidateGlobalTabletCatalogTabletRootLoaded validates an already CRC-verified
// tablet-root payload during PageCache admission.
func ValidateGlobalTabletCatalogTabletRootLoaded(header PageHeader, payload []byte, expected PageRef, bounds GlobalTabletCatalogBounds) error {
	if header.PayloadLength != uint32(len(payload)) {
		return globalTabletCatalogCorrupt("tablet root wrapper")
	}
	_, err := openGlobalTabletCatalogTabletRootPayload(header, payload, nil, expected, bounds)
	return err
}

func openGlobalTabletCatalogTabletRootPayload(
	header PageHeader, payload, image []byte, expected PageRef, bounds GlobalTabletCatalogBounds,
) (GlobalTabletCatalogTabletRootView, error) {
	if !globalTabletCatalogHeaderMatchesRef(header, expected, bounds) ||
		header.Kind != PageTabletRoute ||
		len(payload) != GlobalTabletCatalogRootHeader+SegmentedTabletRouterRootBytes ||
		binary.LittleEndian.Uint32(payload[0:4]) != globalTabletCatalogRootVersion ||
		binary.LittleEndian.Uint32(payload[8:12]) != SegmentedTabletRouterRootBytes ||
		!allZero(payload[12:16]) || !pageRefReservedZero(payload[16:16+PageRefSize]) ||
		!allZero(payload[16+PageRefSize:GlobalTabletCatalogRootHeader]) {
		return GlobalTabletCatalogTabletRootView{}, globalTabletCatalogCorrupt("tablet root wrapper")
	}
	inner, err := globalTabletCatalogOpenSegmentedRootOnly(payload[GlobalTabletCatalogRootHeader:])
	locator := decodePageRef(payload[16 : 16+PageRefSize])
	if err != nil || binary.LittleEndian.Uint32(payload[4:8]) != inner.tabletID ||
		!validateTabletRootBinding(inner, header, locator, bounds) {
		return GlobalTabletCatalogTabletRootView{}, globalTabletCatalogCorrupt("tablet root binding")
	}
	return GlobalTabletCatalogTabletRootView{image: image, payload: payload, header: header, inner: inner, locator: locator, bounds: bounds}, nil
}

// AdmittedGlobalTabletCatalogTabletRoot reconstructs a cacheable tablet root
// whose wrapper, segmented root, locator reference, and anchor references were
// already fully validated by PageCache admission. Calling it on arbitrary
// bytes is invalid.
func AdmittedGlobalTabletCatalogTabletRoot(src []byte, bounds GlobalTabletCatalogBounds) GlobalTabletCatalogTabletRootView {
	header, _ := decodePageHeader(src)
	payloadEnd := PageHeaderSize + int(header.PayloadLength)
	return makeAdmittedTabletRootView(header, src[PageHeaderSize:payloadEnd:payloadEnd], src[:header.PageSize], bounds)
}

// AdmittedCachedGlobalTabletCatalogTabletRoot reconstructs a read-only tablet
// root view from an already-admitted PageLease's Header and Payload without
// re-hashing the enclosing page CRC32C.
func AdmittedCachedGlobalTabletCatalogTabletRoot(header PageHeader, payload []byte, bounds GlobalTabletCatalogBounds) (GlobalTabletCatalogTabletRootView, bool) {
	if !bounds.valid() || header.StoreID != bounds.StoreID ||
		header.Kind != PageTabletRoute || header.Generation == 0 ||
		header.Generation > bounds.SelectedRootGeneration ||
		header.PayloadLength != uint32(len(payload)) ||
		len(payload) != GlobalTabletCatalogRootHeader+SegmentedTabletRouterRootBytes {
		return GlobalTabletCatalogTabletRootView{}, false
	}
	return makeAdmittedTabletRootView(header, payload, nil, bounds), true
}

func (v *GlobalTabletCatalogTabletRootView) LocatorRef() (PageRef, bool) {
	if v == nil {
		return PageRef{}, false
	}
	return v.locator, len(v.payload) != 0
}

// TabletID returns the stable 18-bit identity of this tablet.
func (v *GlobalTabletCatalogTabletRootView) TabletID() uint32 {
	if v == nil {
		return 0
	}
	return v.inner.tabletID
}

// AnchorCount returns the number of independently cached anchor pages.
func (v *GlobalTabletCatalogTabletRootView) AnchorCount() int {
	if v == nil {
		return 0
	}
	return int(v.inner.pageCount)
}

// AnchorAt returns one anchor page in lexical rank order.
func (v *GlobalTabletCatalogTabletRootView) AnchorAt(
	rank int,
) (GlobalTabletCatalogAnchorRoute, bool) {
	if v == nil || rank < 0 || rank >= int(v.inner.pageCount) {
		return GlobalTabletCatalogAnchorRoute{}, false
	}
	pageID := v.inner.rootRanks[rank]
	ref, ok := v.inner.anchorRef(pageID)
	return GlobalTabletCatalogAnchorRoute{PageID: pageID, Ref: ref}, ok
}

// RouteAnchor completes the tablet-root half of a point lookup. The caller
// acquires exactly the returned anchor page; no locator is touched.
func (v *GlobalTabletCatalogTabletRootView) RouteAnchor(
	key []byte,
) (GlobalTabletCatalogAnchorRoute, bool) {
	if v == nil || len(v.payload) == 0 {
		return GlobalTabletCatalogAnchorRoute{}, false
	}
	rank := v.inner.rootUpperBound(key) - 1
	pageID := v.inner.rootRanks[rank]
	ref, ok := v.inner.anchorRef(pageID)
	return GlobalTabletCatalogAnchorRoute{PageID: pageID, Ref: ref}, ok
}

// RewriteHandle performs the non-structural tablet COW selected by route. The
// compact global locator is unchanged: route already carries the stable
// page/row identity proven by the selected admitted anchor. The result is the
// raw segmented root plus its one rewritten anchor page; callers wrap Root in
// a new cacheable tablet-root page in the same transaction.
func (v *GlobalTabletCatalogTabletRootView) RewriteHandle(
	rootDst, pageDst []byte,
	generation uint64,
	route SegmentedTabletRouterRoute,
	leafRef PageRef,
	zone BucketZone,
	anchorRef PageRef,
	anchor *GlobalTabletCatalogAnchorView,
) (SegmentedTabletRouterCOWResult, error) {
	return v.rewriteHandle(rootDst, pageDst, generation, route, leafRef, zone, anchorRef, anchor, false)
}

// RewriteHandleSameGeneration rewrites one leaf handle inside an unrooted
// staged generation where replacement pages share the build generation.
func (v *GlobalTabletCatalogTabletRootView) RewriteHandleSameGeneration(
	rootDst, pageDst []byte,
	generation uint64,
	route SegmentedTabletRouterRoute,
	leafRef PageRef,
	zone BucketZone,
	anchorRef PageRef,
	anchor *GlobalTabletCatalogAnchorView,
) (SegmentedTabletRouterCOWResult, error) {
	return v.rewriteHandle(rootDst, pageDst, generation, route, leafRef, zone, anchorRef, anchor, true)
}

func (v *GlobalTabletCatalogTabletRootView) rewriteHandle(
	rootDst, pageDst []byte,
	generation uint64,
	route SegmentedTabletRouterRoute,
	leafRef PageRef,
	zone BucketZone,
	anchorRef PageRef,
	anchor *GlobalTabletCatalogAnchorView,
	allowSameGeneration bool,
) (SegmentedTabletRouterCOWResult, error) {
	if v == nil || anchor == nil || len(v.image) == 0 ||
		len(anchor.page.image) == 0 ||
		anchor.tabletID != v.inner.tabletID ||
		anchor.locator != v.locator ||
		anchor.page.pageID != route.PageID {
		return SegmentedTabletRouterCOWResult{},
			fmt.Errorf("%w: global tablet COW selection", ErrInvalidWrite)
	}
	currentRef, _, ok := anchor.page.handleAt(route.RowSlot, route.Bucket)
	if !ok || currentRef != route.Ref {
		return SegmentedTabletRouterCOWResult{},
			fmt.Errorf("%w: global tablet COW route", ErrInvalidWrite)
	}
	router := v.inner.segmentedView()
	router.pages[route.PageID] = anchor.page
	return router.rewriteHandleAt(
		rootDst, pageDst, generation, route.Bucket,
		route.PageID, route.RowSlot, leafRef, zone, anchorRef,
		allowSameGeneration,
	)
}

type catalogAnchorRow struct {
	fence segmentedTabletRouterFence
	local uint16
	ref   PageRef
	zone  BucketZone
}

func (a *GlobalTabletCatalogAnchorView) rowAtRank(tabletID uint32, rank int) catalogAnchorRow {
	slot := a.page.ranks[rank]
	localID := binary.LittleEndian.Uint16(a.page.localIDs[int(slot)*2:])
	bucketU, _ := MakeTabletLocalIdentityBucket(tabletID, uint32(localID))
	ref, zone, _ := a.page.handleAt(slot, BucketID(bucketU))
	return catalogAnchorRow{fence: a.page.fenceAt(rank), local: localID, ref: ref, zone: zone}
}

func (a *GlobalTabletCatalogAnchorView) rankOfSlot(rowSlot uint8) int {
	for rank := range int(a.page.count) {
		if a.page.ranks[rank] == rowSlot {
			return rank
		}
	}
	return -1
}

func (v *GlobalTabletCatalogTabletRootView) segmentedHeader(generation uint64) SegmentedTabletRouterHeader {
	return SegmentedTabletRouterHeader{
		StoreID: v.inner.storeID, TabletID: v.inner.tabletID, Generation: generation,
		AnchorKind: v.inner.anchorKind, LeafKind: v.inner.leafKind,
	}
}

func (v *GlobalTabletCatalogTabletRootView) encodeAnchorRows(
	dst []byte, generation uint64, pageID uint8, count int, rowAt func(int) catalogAnchorRow,
) error {
	_, err := segmentedTabletRouterEncodeAnchor(
		dst, v.segmentedHeader(generation), pageID, count,
		func(rank int) segmentedTabletRouterFence { return rowAt(rank).fence },
		func(rank int) (uint8, uint16, PageRef, BucketZone) {
			row := rowAt(rank)
			return uint8(rank), row.local, row.ref, row.zone
		},
	)
	return err
}

func writeCatalogLocatorRows(
	dst, src []byte, generation uint64, live uint16, clearLocal, count int,
	entryAt func(int) (localID uint16, pageID uint8, slot uint8),
) ([]byte, error) {
	image := dst[:GlobalTabletCatalogLocatorBytes]
	copy(image, src)
	binary.LittleEndian.PutUint64(image[24:32], generation)
	payload := image[PageHeaderSize:]
	binary.LittleEndian.PutUint16(payload[8:10], live)
	packed := payload[GlobalTabletCatalogLocatorHeader:]
	if clearLocal >= 0 {
		globalTabletCatalogPut14(packed, uint16(clearLocal), 0)
	}
	for rank := range count {
		localID, pageID, slot := entryAt(rank)
		globalTabletCatalogPut14(
			packed, localID,
			uint16(GlobalTabletCatalogLocatorLive)<<12|uint16(pageID)<<8|uint16(slot),
		)
	}
	if _, err := sealInitializedPage(image); err != nil {
		return nil, err
	}
	return image, nil
}

func (v *GlobalTabletCatalogTabletRootView) rewriteCatalogRootHeader(
	root []byte, generation uint64, locatorImage []byte, pageID uint8, anchorRef PageRef,
) {
	copy(root, v.inner.root)
	binary.LittleEndian.PutUint64(root[24:32], generation)
	binary.LittleEndian.PutUint32(root[36:40], PageChecksum(locatorImage))
	segmentedTabletRouterEncodeAnchorRef(
		root[segmentedTabletRouterRootRefsAt+int(pageID)*segmentedTabletRouterRootRefBytes:],
		anchorRef,
	)
	segmentedTabletRouterSeal(root, segmentedTabletRouterRootTrailerAt)
}

func (v *GlobalTabletCatalogTabletRootView) baseEditValid(
	locator *GlobalTabletCatalogLocatorView,
	anchor *GlobalTabletCatalogAnchorView,
	rootDst, locatorDst, pageDst []byte,
	generation uint64,
	pageID uint8,
) bool {
	return v != nil && locator != nil && anchor != nil && len(v.image) != 0 &&
		len(locator.image) == GlobalTabletCatalogLocatorBytes &&
		len(anchor.page.image) == SegmentedTabletRouterAnchorPageBytes &&
		len(rootDst) >= SegmentedTabletRouterRootBytes &&
		len(locatorDst) >= GlobalTabletCatalogLocatorBytes &&
		len(pageDst) >= SegmentedTabletRouterAnchorPageBytes &&
		generation > v.inner.generation && generation < uint64(1)<<48 &&
		locator.ref == v.locator && locator.tabletID == v.inner.tabletID &&
		anchor.tabletID == v.inner.tabletID && anchor.locator == v.locator &&
		anchor.page.pageID == pageID
}

// InsertSplitLeaf performs the localized structural edit for one primary-leaf
// split. It preserves every unaffected anchor byte-for-byte, rewrites the
// locator and segmented root, and rewrites only the selected anchor plus one
// new anchor when the prospective row exceeds the selected page's exact
// encoded-byte capacity. The caller publishes all
// returned images atomically through the surrounding tablet/catalog COW path.
func (v *GlobalTabletCatalogTabletRootView) InsertSplitLeaf(
	rootDst, locatorDst, leftDst, rightDst []byte,
	generation uint64,
	route SegmentedTabletRouterRoute,
	leftRef PageRef,
	rightLocalID uint16,
	rightFence []byte,
	rightRef PageRef,
	leftAnchorRef, rightAnchorRef PageRef,
	locator *GlobalTabletCatalogLocatorView,
	anchor *GlobalTabletCatalogAnchorView,
) (SegmentedTabletRouterLeafSplitResult, error) {
	var result SegmentedTabletRouterLeafSplitResult
	if !v.baseEditValid(locator, anchor, rootDst, locatorDst, leftDst, generation, route.PageID) ||
		rightLocalID >= TabletLocalIdentityLocalCount {
		return result, fmt.Errorf("%w: localized leaf split selection", ErrInvalidWrite)
	}
	sourceRank, currentZone, err := anchor.validateRouteRank(route, "localized leaf split identity")
	if err != nil {
		return result, err
	}
	tabletID, leftLocalID, bucketOK := SplitTabletLocalIdentityBucket(uint32(route.Bucket))
	rightBucketU, rightBucketOK := MakeTabletLocalIdentityBucket(tabletID, uint32(rightLocalID))
	_, _, rightState := locator.Resolve(rightLocalID)
	if !bucketOK || tabletID != v.inner.tabletID ||
		!rightBucketOK || rightLocalID == uint16(leftLocalID) ||
		rightState != GlobalTabletCatalogLocatorEmpty ||
		leftRef.Generation != generation || rightRef.Generation != generation ||
		segmentedTabletRouterValidateLeafRef(leftRef, route.Bucket, v.inner.leafKind, generation) != nil ||
		segmentedTabletRouterValidateLeafRef(rightRef, BucketID(rightBucketU), v.inner.leafKind, generation) != nil {
		return result, fmt.Errorf("%w: localized leaf split identity", ErrInvalidWrite)
	}
	if err := anchor.validateInsertFences(sourceRank, [][]byte{rightFence}, "localized leaf split fence"); err != nil {
		return result, err
	}
	splitPlan, err := v.PlanLeafSplit(anchor, route, rightFence)
	if err != nil {
		return result, err
	}
	if splitPlan.RequiresTabletRebuild() {
		return result, fmt.Errorf("%w: localized leaf split requires tablet rebuild", ErrSegmentedTabletRouterNoSpace)
	}

	count := int(anchor.page.count) + 1
	insertRank := sourceRank + 1
	rowAt := func(rank int) catalogAnchorRow {
		if rank == insertRank {
			return catalogAnchorRow{fence: segmentedTabletRouterFence{a: rightFence}, local: rightLocalID, ref: rightRef}
		}
		oldRank := rank
		if rank > insertRank {
			oldRank--
		}
		row := anchor.rowAtRank(tabletID, oldRank)
		if oldRank == sourceRank {
			row.ref, row.zone = leftRef, currentZone
		}
		return row
	}

	leftPageID := route.PageID
	pageCount := v.inner.pageCount
	rightPageID := leftPageID
	splitRank := int(splitPlan.splitRank)
	if splitPlan.NeedsNewAnchor() {
		if pageCount >= SegmentedTabletRouterMaxPages || len(rightDst) < SegmentedTabletRouterAnchorPageBytes {
			return result, fmt.Errorf("%w: localized leaf split anchor capacity", ErrInvalidWrite)
		}
		rightPageID = pageCount
		pageCount++
	}
	if err := validateExactAnchorRef(leftAnchorRef, tabletID, generation, leftPageID, "localized leaf split anchor refs"); err != nil {
		return result, err
	}
	if rightPageID != leftPageID {
		if err := validateExactAnchorRef(rightAnchorRef, tabletID, generation, rightPageID, "localized leaf split anchor refs"); err != nil {
			return result, err
		}
	}
	if err := v.encodeAnchorRows(leftDst, generation, leftPageID, splitRank, rowAt); err != nil {
		return result, err
	}
	if rightPageID != leftPageID {
		if err := v.encodeAnchorRows(rightDst, generation, rightPageID, count-splitRank, func(rank int) catalogAnchorRow {
			return rowAt(splitRank + rank)
		}); err != nil {
			return result, err
		}
	}

	locatorImage, err := writeCatalogLocatorRows(
		locatorDst, locator.image, generation, locator.live+1, -1, count,
		func(rank int) (uint16, uint8, uint8) {
			pageID, slot := leftPageID, rank
			if rightPageID != leftPageID && rank >= splitRank {
				pageID, slot = rightPageID, rank-splitRank
			}
			return rowAt(rank).local, pageID, uint8(slot)
		},
	)
	if err != nil {
		return result, err
	}

	root := rootDst[:SegmentedTabletRouterRootBytes]
	if rightPageID == leftPageID {
		v.rewriteCatalogRootHeader(root, generation, locatorImage, leftPageID, leftAnchorRef)
	} else {
		router := v.inner.segmentedView()
		if err := router.encodeSplitRoot(
			root, locatorImage, v.segmentedHeader(generation),
			leftPageID, rightPageID, rowAt(splitRank).fence,
			leftAnchorRef, rightAnchorRef,
		); err != nil {
			return result, err
		}
	}
	bytes := SegmentedTabletRouterRootBytes + GlobalTabletCatalogLocatorBytes + SegmentedTabletRouterAnchorPageBytes
	result = SegmentedTabletRouterLeafSplitResult{
		Root: root, Locator: locatorImage,
		LeftPage:   leftDst[:SegmentedTabletRouterAnchorPageBytes],
		LeftPageID: leftPageID, RightPageID: rightPageID,
		PageCount: pageCount, Bytes: bytes,
	}
	if rightPageID != leftPageID {
		result.RightPage = rightDst[:SegmentedTabletRouterAnchorPageBytes]
		result.Bytes += SegmentedTabletRouterAnchorPageBytes
	}
	return result, nil
}

// RemoveLeaf performs the localized structural edit for one primary-leaf
// removal. The selected anchor must retain at least one row, so stable anchor
// identity and page cardinality do not change. Every unaffected anchor
// reference is preserved, the removed LocalID becomes immediately empty in
// the new generation's locator, and deleting the global first row promotes
// its successor to the canonical empty negative-infinity floor.
func (v *GlobalTabletCatalogTabletRootView) RemoveLeaf(
	rootDst, locatorDst, pageDst []byte,
	generation uint64,
	route SegmentedTabletRouterRoute,
	anchorRef PageRef,
	locator *GlobalTabletCatalogLocatorView,
	anchor *GlobalTabletCatalogAnchorView,
) (SegmentedTabletRouterLeafRemoveResult, error) {
	var result SegmentedTabletRouterLeafRemoveResult
	if !v.baseEditValid(locator, anchor, rootDst, locatorDst, pageDst, generation, route.PageID) ||
		anchor.page.count <= 1 {
		return result, fmt.Errorf("%w: localized leaf remove selection", ErrInvalidWrite)
	}
	sourceRank, _, err := anchor.validateRouteRank(route, "localized leaf remove identity")
	if err != nil {
		return result, err
	}
	tabletID, localID, bucketOK := SplitTabletLocalIdentityBucket(uint32(route.Bucket))
	pageID, rowSlot, state := locator.Resolve(uint16(localID))
	if !bucketOK || tabletID != v.inner.tabletID ||
		pageID != route.PageID || rowSlot != route.RowSlot ||
		state != GlobalTabletCatalogLocatorLive {
		return result, fmt.Errorf("%w: localized leaf remove identity", ErrInvalidWrite)
	}
	if err := validateExactAnchorRef(anchorRef, tabletID, generation, route.PageID, "localized leaf remove identity"); err != nil {
		return result, err
	}
	rootRank := -1
	for rank := range int(v.inner.pageCount) {
		if v.inner.rootRanks[rank] == route.PageID {
			rootRank = rank
			break
		}
	}
	if rootRank < 0 {
		return result, fmt.Errorf("%w: localized leaf remove rank", ErrInvalidWrite)
	}

	count := int(anchor.page.count) - 1
	rowAt := func(rank int) catalogAnchorRow {
		oldRank := rank
		if rank >= sourceRank {
			oldRank++
		}
		row := anchor.rowAtRank(tabletID, oldRank)
		if rootRank == 0 && sourceRank == 0 && rank == 0 {
			row.fence = segmentedTabletRouterFence{}
		}
		return row
	}
	if err := v.encodeAnchorRows(pageDst, generation, route.PageID, count, rowAt); err != nil {
		return result, err
	}
	if locator.live == 0 {
		return result, fmt.Errorf("%w: localized leaf remove locator", ErrInvalidWrite)
	}
	locatorImage, err := writeCatalogLocatorRows(
		locatorDst, locator.image, generation, locator.live-1, int(localID), count,
		func(rank int) (uint16, uint8, uint8) {
			return rowAt(rank).local, route.PageID, uint8(rank)
		},
	)
	if err != nil {
		return result, err
	}

	root := rootDst[:SegmentedTabletRouterRootBytes]
	if err := encodeSegmentedTabletRoot(
		root, locatorImage, v.segmentedHeader(generation), int(v.inner.pageCount),
		func(stableID uint8) (PageRef, bool) {
			if stableID == route.PageID {
				return anchorRef, true
			}
			return v.inner.anchorRef(stableID)
		},
		func(rank int) uint8 { return v.inner.rootRanks[rank] },
		func(rank int) segmentedTabletRouterFence {
			if rank == rootRank {
				return rowAt(0).fence
			}
			return v.inner.rootFence(rank)
		},
	); err != nil {
		return result, err
	}

	return SegmentedTabletRouterLeafRemoveResult{
		Root: root, Locator: locatorImage,
		Page:   pageDst[:SegmentedTabletRouterAnchorPageBytes],
		PageID: route.PageID, LocalID: uint16(localID),
		PageCount: v.inner.pageCount,
		Bytes: SegmentedTabletRouterRootBytes + GlobalTabletCatalogLocatorBytes +
			SegmentedTabletRouterAnchorPageBytes,
	}, nil
}
