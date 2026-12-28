package storeio

import (
	"encoding/binary"
	"fmt"
)

// EncodeGlobalTabletCatalogTabletRoot wraps one validated segmented root.
// The complete locator reference is encoded, checksum-bound, and recoverable.
func EncodeGlobalTabletCatalogTabletRoot(
	dst []byte, header PageHeader, bounds GlobalTabletCatalogBounds,
	locator PageRef, segmentedRoot []byte,
) ([]byte, error) {
	inner, err := globalTabletCatalogOpenSegmentedRootOnly(segmentedRoot)
	logicalID, ok := GlobalTabletCatalogTabletRootLogicalID(inner.tabletID)
	locatorLogical, locatorOK := GlobalTabletCatalogLocatorLogicalID(inner.tabletID)
	payloadLength := GlobalTabletCatalogRootHeader + SegmentedTabletRouterRootBytes
	if err != nil || !ok || !locatorOK ||
		len(dst) < GlobalTabletCatalogTabletBytes ||
		header.LogicalID != logicalID ||
		header.Kind != PageTabletRoute ||
		header.Generation != inner.generation ||
		header.PageSize != GlobalTabletCatalogTabletBytes ||
		header.PayloadLength != uint32(payloadLength) ||
		header.StoreID != bounds.StoreID ||
		inner.storeID != header.StoreID ||
		header.Generation > bounds.SelectedRootGeneration ||
		globalTabletCatalogValidateFullRef(
			locator, locatorLogical, locator.Kind,
			GlobalTabletCatalogLocatorBytes, header.Generation, bounds,
		) != nil ||
		locator.Kind != PagePrimaryLocator || !bounds.valid() ||
		header.LogicalID >= bounds.NextLogicalID ||
		globalTabletCatalogRootRefsWithinBounds(inner, bounds) != nil {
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

func OpenGlobalTabletCatalogTabletRoot(
	src []byte, expected PageRef, bounds GlobalTabletCatalogBounds,
) (GlobalTabletCatalogTabletRootView, error) {
	header, payload, err := OpenPage(src)
	if err != nil {
		return GlobalTabletCatalogTabletRootView{}, globalTabletCatalogCorrupt("tablet root wrapper")
	}
	return openGlobalTabletCatalogTabletRootPayload(header, payload, src[:header.PageSize], expected, bounds)
}

// ValidateGlobalTabletCatalogTabletRootLoaded validates an already CRC-verified
// tablet-root payload during PageCache admission.
func ValidateGlobalTabletCatalogTabletRootLoaded(
	header PageHeader, payload []byte, expected PageRef, bounds GlobalTabletCatalogBounds,
) error {
	if header.PayloadLength != uint32(len(payload)) {
		return globalTabletCatalogCorrupt("tablet root wrapper")
	}
	_, err := openGlobalTabletCatalogTabletRootPayload(header, payload, nil, expected, bounds)
	return err
}

func openGlobalTabletCatalogTabletRootPayload(
	header PageHeader, payload, image []byte, expected PageRef, bounds GlobalTabletCatalogBounds,
) (GlobalTabletCatalogTabletRootView, error) {
	var view GlobalTabletCatalogTabletRootView
	if !globalTabletCatalogHeaderMatchesRef(header, expected, bounds) ||
		header.Kind != PageTabletRoute ||
		len(payload) != GlobalTabletCatalogRootHeader+
			SegmentedTabletRouterRootBytes ||
		binary.LittleEndian.Uint32(payload[0:4]) != globalTabletCatalogRootVersion ||
		binary.LittleEndian.Uint32(payload[8:12]) != SegmentedTabletRouterRootBytes ||
		!allZero(payload[12:16]) ||
		!pageRefReservedZero(payload[16:16+PageRefSize]) ||
		!allZero(payload[16+PageRefSize:GlobalTabletCatalogRootHeader]) {
		return view, globalTabletCatalogCorrupt("tablet root wrapper")
	}
	inner, err := globalTabletCatalogOpenSegmentedRootOnly(
		payload[GlobalTabletCatalogRootHeader:],
	)
	tabletID := binary.LittleEndian.Uint32(payload[4:8])
	logicalID, ok := GlobalTabletCatalogTabletRootLogicalID(tabletID)
	locatorLogical, locatorOK := GlobalTabletCatalogLocatorLogicalID(tabletID)
	locator := decodePageRef(payload[16 : 16+PageRefSize])
	if err != nil || tabletID != inner.tabletID || !ok || !locatorOK ||
		inner.storeID != header.StoreID ||
		header.LogicalID != logicalID || header.Generation != inner.generation ||
		globalTabletCatalogValidateFullRef(
			locator, locatorLogical, locator.Kind,
			GlobalTabletCatalogLocatorBytes, header.Generation, bounds,
		) != nil ||
		locator.Kind != PagePrimaryLocator ||
		globalTabletCatalogRootRefsWithinBounds(inner, bounds) != nil {
		return GlobalTabletCatalogTabletRootView{},
			globalTabletCatalogCorrupt("tablet root binding")
	}
	return GlobalTabletCatalogTabletRootView{
		image: image, payload: payload, header: header,
		inner: inner, locator: locator, bounds: bounds,
	}, nil
}

// AdmittedGlobalTabletCatalogTabletRoot reconstructs a cacheable tablet root
// whose wrapper, segmented root, locator reference, and anchor references were
// already fully validated by PageCache admission. Calling it on arbitrary
// bytes is invalid.
func AdmittedGlobalTabletCatalogTabletRoot(
	src []byte, bounds GlobalTabletCatalogBounds,
) GlobalTabletCatalogTabletRootView {
	header, _ := decodePageHeader(src)
	payloadEnd := PageHeaderSize + int(header.PayloadLength)
	payload := src[PageHeaderSize:payloadEnd:payloadEnd]
	return GlobalTabletCatalogTabletRootView{
		image: src[:header.PageSize], payload: payload, header: header,
		inner: admittedGlobalTabletCatalogSegmentedRootOnly(
			payload[GlobalTabletCatalogRootHeader:],
		),
		locator: decodePageRef(payload[16 : 16+PageRefSize]),
		bounds:  bounds,
	}
}

// AdmittedCachedGlobalTabletCatalogTabletRoot reconstructs a read-only tablet
// root view from an already-admitted PageLease's Header and Payload without
// re-hashing the enclosing page CRC32C.
func AdmittedCachedGlobalTabletCatalogTabletRoot(
	header PageHeader, payload []byte, bounds GlobalTabletCatalogBounds,
) (GlobalTabletCatalogTabletRootView, bool) {
	if !bounds.valid() || header.StoreID != bounds.StoreID ||
		header.Kind != PageTabletRoute || header.Generation == 0 ||
		header.Generation > bounds.SelectedRootGeneration ||
		header.PayloadLength != uint32(len(payload)) ||
		len(payload) != GlobalTabletCatalogRootHeader+SegmentedTabletRouterRootBytes {
		return GlobalTabletCatalogTabletRootView{}, false
	}
	return GlobalTabletCatalogTabletRootView{
		payload: payload, header: header,
		inner: admittedGlobalTabletCatalogSegmentedRootOnly(
			payload[GlobalTabletCatalogRootHeader:],
		),
		locator: decodePageRef(payload[16 : 16+PageRefSize]),
		bounds:  bounds,
	}, true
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
	if v == nil || locator == nil || anchor == nil || len(v.image) == 0 ||
		len(locator.image) != GlobalTabletCatalogLocatorBytes ||
		len(anchor.page.image) != SegmentedTabletRouterAnchorPageBytes ||
		len(rootDst) < SegmentedTabletRouterRootBytes ||
		len(locatorDst) < GlobalTabletCatalogLocatorBytes ||
		len(leftDst) < SegmentedTabletRouterAnchorPageBytes ||
		generation <= v.inner.generation || generation >= uint64(1)<<48 ||
		locator.ref != v.locator || locator.tabletID != v.inner.tabletID ||
		anchor.tabletID != v.inner.tabletID || anchor.locator != v.locator ||
		anchor.page.pageID != route.PageID || rightLocalID >= TabletLocalIdentityLocalCount ||
		len(rightFence) == 0 || len(rightFence) > CommonPrimaryLeafMaxKeyBytes {
		return result, fmt.Errorf("%w: localized leaf split selection", ErrInvalidWrite)
	}
	currentRef, currentZone, ok := anchor.page.handleAt(route.RowSlot, route.Bucket)
	tabletID, leftLocalID, bucketOK := SplitTabletLocalIdentityBucket(uint32(route.Bucket))
	rightBucketU, rightBucketOK := MakeTabletLocalIdentityBucket(tabletID, uint32(rightLocalID))
	_, _, rightState := locator.Resolve(rightLocalID)
	if !ok || currentRef != route.Ref || !bucketOK || tabletID != v.inner.tabletID ||
		!rightBucketOK || rightLocalID == uint16(leftLocalID) ||
		rightState != GlobalTabletCatalogLocatorEmpty ||
		leftRef.Generation != generation || rightRef.Generation != generation ||
		segmentedTabletRouterValidateLeafRef(leftRef, route.Bucket, v.inner.leafKind, generation) != nil ||
		segmentedTabletRouterValidateLeafRef(rightRef, BucketID(rightBucketU), v.inner.leafKind, generation) != nil {
		return result, fmt.Errorf("%w: localized leaf split identity", ErrInvalidWrite)
	}
	sourceRank := -1
	for rank := 0; rank < int(anchor.page.count); rank++ {
		if anchor.page.ranks[rank] == route.RowSlot {
			sourceRank = rank
			break
		}
	}
	if sourceRank < 0 {
		return result, fmt.Errorf("%w: localized leaf split rank", ErrInvalidWrite)
	}
	leftFloor := anchor.page.fenceAt(sourceRank)
	if segmentedTabletRouterCompareFences(leftFloor, segmentedTabletRouterFence{a: rightFence}) >= 0 ||
		sourceRank+1 < int(anchor.page.count) &&
			segmentedTabletRouterCompareFences(segmentedTabletRouterFence{a: rightFence}, anchor.page.fenceAt(sourceRank+1)) >= 0 {
		return result, fmt.Errorf("%w: localized leaf split fence", ErrInvalidWrite)
	}
	splitPlan, err := v.PlanLeafSplit(anchor, route, rightFence)
	if err != nil {
		return result, err
	}
	if splitPlan.RequiresTabletRebuild() {
		return result, fmt.Errorf(
			"%w: localized leaf split requires tablet rebuild",
			ErrSegmentedTabletRouterNoSpace,
		)
	}

	count := int(anchor.page.count) + 1
	insertRank := sourceRank + 1
	type splitRow struct {
		fence segmentedTabletRouterFence
		local uint16
		ref   PageRef
		zone  BucketZone
	}
	rowAt := func(rank int) splitRow {
		if rank == insertRank {
			return splitRow{fence: segmentedTabletRouterFence{a: rightFence}, local: rightLocalID, ref: rightRef}
		}
		oldRank := rank
		if rank > insertRank {
			oldRank--
		}
		slot := anchor.page.ranks[oldRank]
		localID := binary.LittleEndian.Uint16(anchor.page.localIDs[int(slot)*2:])
		bucketU, _ := MakeTabletLocalIdentityBucket(tabletID, uint32(localID))
		ref, zone, _ := anchor.page.handleAt(slot, BucketID(bucketU))
		if oldRank == sourceRank {
			ref, zone = leftRef, currentZone
		}
		return splitRow{fence: anchor.page.fenceAt(oldRank), local: localID, ref: ref, zone: zone}
	}
	encodeRange := func(dst []byte, pageID uint8, first, last int) error {
		header := SegmentedTabletRouterHeader{
			StoreID: v.inner.storeID, TabletID: tabletID, Generation: generation,
			AnchorKind: v.inner.anchorKind, LeafKind: v.inner.leafKind,
		}
		_, err := segmentedTabletRouterEncodeAnchor(
			dst, header, pageID, last-first,
			func(rank int) segmentedTabletRouterFence { return rowAt(first + rank).fence },
			func(rank int) (uint8, uint16, PageRef, BucketZone) {
				row := rowAt(first + rank)
				return uint8(rank), row.local, row.ref, row.zone
			},
		)
		return err
	}

	leftPageID := route.PageID
	pageCount := v.inner.pageCount
	rightPageID := leftPageID
	splitRank := int(splitPlan.splitRank)
	if splitPlan.NeedsNewAnchor() {
		if pageCount >= SegmentedTabletRouterMaxPages ||
			len(rightDst) < SegmentedTabletRouterAnchorPageBytes {
			return result, fmt.Errorf("%w: localized leaf split anchor capacity", ErrInvalidWrite)
		}
		rightPageID = pageCount
		pageCount++
	}
	if leftAnchorRef.Generation != generation ||
		segmentedTabletRouterValidateAnchorRefIdentity(leftAnchorRef, tabletID, generation, leftPageID) != nil ||
		rightPageID != leftPageID && (rightAnchorRef.Generation != generation ||
			segmentedTabletRouterValidateAnchorRefIdentity(rightAnchorRef, tabletID, generation, rightPageID) != nil) {
		return result, fmt.Errorf("%w: localized leaf split anchor refs", ErrInvalidWrite)
	}
	if err := encodeRange(leftDst, leftPageID, 0, splitRank); err != nil {
		return result, err
	}
	if rightPageID != leftPageID {
		if err := encodeRange(rightDst, rightPageID, splitRank, count); err != nil {
			return result, err
		}
	}

	locatorImage := locatorDst[:GlobalTabletCatalogLocatorBytes]
	copy(locatorImage, locator.image)
	binary.LittleEndian.PutUint64(locatorImage[24:32], generation)
	payload := locatorImage[PageHeaderSize:]
	binary.LittleEndian.PutUint16(payload[8:10], locator.live+1)
	packed := payload[GlobalTabletCatalogLocatorHeader:]
	for rank := 0; rank < count; rank++ {
		row := rowAt(rank)
		pageID, slot := leftPageID, rank
		if rightPageID != leftPageID && rank >= splitRank {
			pageID, slot = rightPageID, rank-splitRank
		}
		globalTabletCatalogPut14(
			packed, row.local,
			uint16(GlobalTabletCatalogLocatorLive)<<12|uint16(pageID)<<8|uint16(slot),
		)
	}
	if _, err := sealInitializedPage(locatorImage); err != nil {
		return result, err
	}

	root := rootDst[:SegmentedTabletRouterRootBytes]
	if rightPageID == leftPageID {
		copy(root, v.inner.root)
		binary.LittleEndian.PutUint64(root[24:32], generation)
		binary.LittleEndian.PutUint32(root[36:40], PageChecksum(locatorImage))
		segmentedTabletRouterEncodeAnchorRef(
			root[segmentedTabletRouterRootRefsAt+int(leftPageID)*segmentedTabletRouterRootRefBytes:],
			leftAnchorRef,
		)
		segmentedTabletRouterSeal(root, segmentedTabletRouterRootTrailerAt)
	} else {
		router := v.inner.segmentedView()
		if err := router.encodeSplitRoot(
			root, locatorImage,
			SegmentedTabletRouterHeader{
				StoreID: v.inner.storeID, TabletID: tabletID, Generation: generation,
				AnchorKind: v.inner.anchorKind, LeafKind: v.inner.leafKind,
			},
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
	if v == nil || locator == nil || anchor == nil || len(v.image) == 0 ||
		len(locator.image) != GlobalTabletCatalogLocatorBytes ||
		len(anchor.page.image) != SegmentedTabletRouterAnchorPageBytes ||
		len(rootDst) < SegmentedTabletRouterRootBytes ||
		len(locatorDst) < GlobalTabletCatalogLocatorBytes ||
		len(pageDst) < SegmentedTabletRouterAnchorPageBytes ||
		generation <= v.inner.generation || generation >= uint64(1)<<48 ||
		locator.ref != v.locator || locator.tabletID != v.inner.tabletID ||
		anchor.tabletID != v.inner.tabletID || anchor.locator != v.locator ||
		anchor.page.pageID != route.PageID || anchor.page.count <= 1 {
		return result, fmt.Errorf("%w: localized leaf remove selection", ErrInvalidWrite)
	}
	currentRef, _, ok := anchor.page.handleAt(route.RowSlot, route.Bucket)
	tabletID, localID, bucketOK := SplitTabletLocalIdentityBucket(uint32(route.Bucket))
	pageID, rowSlot, state := locator.Resolve(uint16(localID))
	if !ok || currentRef != route.Ref || !bucketOK || tabletID != v.inner.tabletID ||
		pageID != route.PageID || rowSlot != route.RowSlot ||
		state != GlobalTabletCatalogLocatorLive ||
		anchorRef.Generation != generation ||
		segmentedTabletRouterValidateAnchorRefIdentity(
			anchorRef, tabletID, generation, route.PageID,
		) != nil {
		return result, fmt.Errorf("%w: localized leaf remove identity", ErrInvalidWrite)
	}
	sourceRank := -1
	for rank := 0; rank < int(anchor.page.count); rank++ {
		if anchor.page.ranks[rank] == route.RowSlot {
			sourceRank = rank
			break
		}
	}
	rootRank := -1
	for rank := 0; rank < int(v.inner.pageCount); rank++ {
		if v.inner.rootRanks[rank] == route.PageID {
			rootRank = rank
			break
		}
	}
	if sourceRank < 0 || rootRank < 0 {
		return result, fmt.Errorf("%w: localized leaf remove rank", ErrInvalidWrite)
	}

	type removeRow struct {
		fence segmentedTabletRouterFence
		local uint16
		ref   PageRef
		zone  BucketZone
	}
	count := int(anchor.page.count) - 1
	rowAt := func(rank int) removeRow {
		oldRank := rank
		if rank >= sourceRank {
			oldRank++
		}
		slot := anchor.page.ranks[oldRank]
		rowLocalID := binary.LittleEndian.Uint16(anchor.page.localIDs[int(slot)*2:])
		bucketU, _ := MakeTabletLocalIdentityBucket(tabletID, uint32(rowLocalID))
		ref, zone, _ := anchor.page.handleAt(slot, BucketID(bucketU))
		fence := anchor.page.fenceAt(oldRank)
		if rootRank == 0 && sourceRank == 0 && rank == 0 {
			fence = segmentedTabletRouterFence{}
		}
		return removeRow{fence: fence, local: rowLocalID, ref: ref, zone: zone}
	}
	header := SegmentedTabletRouterHeader{
		StoreID: v.inner.storeID, TabletID: tabletID, Generation: generation,
		AnchorKind: v.inner.anchorKind, LeafKind: v.inner.leafKind,
	}
	if _, err := segmentedTabletRouterEncodeAnchor(
		pageDst, header, route.PageID, count,
		func(rank int) segmentedTabletRouterFence { return rowAt(rank).fence },
		func(rank int) (uint8, uint16, PageRef, BucketZone) {
			row := rowAt(rank)
			return uint8(rank), row.local, row.ref, row.zone
		},
	); err != nil {
		return result, err
	}

	locatorImage := locatorDst[:GlobalTabletCatalogLocatorBytes]
	copy(locatorImage, locator.image)
	binary.LittleEndian.PutUint64(locatorImage[24:32], generation)
	payload := locatorImage[PageHeaderSize:]
	if locator.live == 0 {
		return result, fmt.Errorf("%w: localized leaf remove locator", ErrInvalidWrite)
	}
	binary.LittleEndian.PutUint16(payload[8:10], locator.live-1)
	packed := payload[GlobalTabletCatalogLocatorHeader:]
	globalTabletCatalogPut14(packed, uint16(localID), 0)
	for rank := 0; rank < count; rank++ {
		row := rowAt(rank)
		globalTabletCatalogPut14(
			packed, row.local,
			uint16(GlobalTabletCatalogLocatorLive)<<12|
				uint16(route.PageID)<<8|uint16(rank),
		)
	}
	if _, err := sealInitializedPage(locatorImage); err != nil {
		return result, err
	}

	root := rootDst[:SegmentedTabletRouterRootBytes]
	clear(root)
	copy(root[:segmentedTabletRouterRootHeaderBytes],
		v.inner.root[:segmentedTabletRouterRootHeaderBytes])
	binary.LittleEndian.PutUint64(root[24:32], generation)
	binary.LittleEndian.PutUint32(root[36:40], PageChecksum(locatorImage))
	for stableID := range uint8(SegmentedTabletRouterMaxPages) {
		ref, refOK := v.inner.anchorRef(stableID)
		if stableID == route.PageID {
			ref, refOK = anchorRef, true
		}
		if !refOK {
			continue
		}
		segmentedTabletRouterEncodeAnchorRef(
			root[segmentedTabletRouterRootRefsAt+
				int(stableID)*segmentedTabletRouterRootRefBytes:], ref,
		)
	}
	keyAt := 0
	for rank := 0; rank < int(v.inner.pageCount); rank++ {
		stableID := v.inner.rootRanks[rank]
		root[segmentedTabletRouterRootRanksAt+rank] = stableID
		binary.LittleEndian.PutUint16(
			root[segmentedTabletRouterRootOffsetsAt+rank*2:], uint16(keyAt),
		)
		fence := v.inner.rootFence(rank)
		if rank == rootRank {
			fence = rowAt(0).fence
		}
		if keyAt+fence.length() > segmentedTabletRouterRootTrailerAt-
			segmentedTabletRouterRootKeysAt {
			return result, ErrSegmentedTabletRouterNoSpace
		}
		keyAt += fence.copyTo(root[segmentedTabletRouterRootKeysAt+keyAt:], 0)
	}
	binary.LittleEndian.PutUint16(
		root[segmentedTabletRouterRootOffsetsAt+int(v.inner.pageCount)*2:],
		uint16(keyAt),
	)
	binary.LittleEndian.PutUint16(root[32:34], uint16(keyAt))
	segmentedTabletRouterSeal(root, segmentedTabletRouterRootTrailerAt)

	return SegmentedTabletRouterLeafRemoveResult{
		Root: root, Locator: locatorImage,
		Page:   pageDst[:SegmentedTabletRouterAnchorPageBytes],
		PageID: route.PageID, LocalID: uint16(localID),
		PageCount: v.inner.pageCount,
		Bytes: SegmentedTabletRouterRootBytes + GlobalTabletCatalogLocatorBytes +
			SegmentedTabletRouterAnchorPageBytes,
	}, nil
}

// RewriteAnchorHandles writes one anchor after-image containing every listed
// stable-row leaf replacement. All rewrites must select the supplied anchor;
// the tablet root itself is rewritten separately by RewriteAnchorRefs.
