package storeio

import (
	"encoding/binary"
	"errors"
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
func (v *GlobalTabletCatalogTabletRootView) RewriteAnchorHandles(
	pageDst []byte,
	generation uint64,
	rewrites []GlobalTabletCatalogAnchorHandleRewrite,
	anchorRef PageRef,
	anchor *GlobalTabletCatalogAnchorView,
) ([]byte, error) {
	if v == nil || anchor == nil || len(v.image) == 0 ||
		len(anchor.page.image) == 0 || len(rewrites) == 0 ||
		anchor.tabletID != v.inner.tabletID ||
		anchor.locator != v.locator ||
		len(pageDst) < SegmentedTabletRouterAnchorPageBytes ||
		generation <= v.inner.generation ||
		generation >= uint64(1)<<48 {
		return nil, fmt.Errorf(
			"%w: global tablet batched anchor selection",
			ErrInvalidWrite,
		)
	}
	pageID := anchor.page.pageID
	if anchorRef.Generation != generation ||
		segmentedTabletRouterValidateAnchorRefIdentity(
			anchorRef, v.inner.tabletID, generation, pageID,
		) != nil {
		return nil, fmt.Errorf(
			"%w: global tablet batched anchor ref",
			ErrInvalidWrite,
		)
	}
	nextPage := pageDst[:SegmentedTabletRouterAnchorPageBytes]
	copy(nextPage, anchor.page.image)
	binary.LittleEndian.PutUint64(nextPage[24:32], generation)
	for rank, rewrite := range rewrites {
		route := rewrite.Route
		if route.PageID != pageID {
			return nil, fmt.Errorf(
				"%w: global tablet batched anchor page",
				ErrInvalidWrite,
			)
		}
		for prior := range rank {
			if rewrites[prior].Route.RowSlot == route.RowSlot {
				return nil, fmt.Errorf(
					"%w: duplicate global tablet anchor row",
					ErrInvalidWrite,
				)
			}
		}
		tabletID, localID, ok := SplitTabletLocalIdentityBucket(
			uint32(route.Bucket),
		)
		current, _, currentOK := anchor.page.handleAt(
			route.RowSlot, route.Bucket,
		)
		if !ok || tabletID != v.inner.tabletID ||
			binary.LittleEndian.Uint16(
				anchor.page.localIDs[int(route.RowSlot)*2:],
			) != localID ||
			!currentOK || current != route.Ref ||
			rewrite.Ref.Generation != generation ||
			segmentedTabletRouterValidateLeafRef(
				rewrite.Ref, route.Bucket, v.inner.leafKind,
				generation,
			) != nil {
			return nil, fmt.Errorf(
				"%w: global tablet batched anchor leaf",
				ErrInvalidWrite,
			)
		}
		segmentedTabletRouterEncodeLeafHandle(
			nextPage[segmentedTabletRouterAnchorHandlesAt+
				int(route.RowSlot)*SegmentedTabletRouterHandleBytes:],
			rewrite.Ref, route.Zone,
		)
	}
	segmentedTabletRouterSeal(
		nextPage, segmentedTabletRouterAnchorTrailerAt,
	)
	return nextPage, nil
}

// RewriteAnchorRefs writes one segmented tablet-root after-image containing
// every listed anchor-page replacement.
func (v *GlobalTabletCatalogTabletRootView) RewriteAnchorRefs(
	rootDst []byte,
	generation uint64,
	rewrites []GlobalTabletCatalogAnchorRefRewrite,
) ([]byte, error) {
	if v == nil || len(v.image) == 0 || len(rewrites) == 0 ||
		len(rootDst) < SegmentedTabletRouterRootBytes ||
		generation <= v.inner.generation ||
		generation >= uint64(1)<<48 {
		return nil, fmt.Errorf(
			"%w: global tablet batched root geometry",
			ErrInvalidWrite,
		)
	}
	nextRoot := rootDst[:SegmentedTabletRouterRootBytes]
	copy(nextRoot, v.inner.root)
	binary.LittleEndian.PutUint64(nextRoot[24:32], generation)
	for rank, rewrite := range rewrites {
		if rewrite.PageID >= SegmentedTabletRouterMaxPages ||
			rewrite.Ref.Generation != generation ||
			segmentedTabletRouterValidateAnchorRefIdentity(
				rewrite.Ref, v.inner.tabletID, generation,
				rewrite.PageID,
			) != nil {
			return nil, fmt.Errorf(
				"%w: global tablet batched root anchor",
				ErrInvalidWrite,
			)
		}
		if _, ok := v.inner.anchorRef(rewrite.PageID); !ok {
			return nil, fmt.Errorf(
				"%w: global tablet batched root page",
				ErrInvalidWrite,
			)
		}
		for prior := range rank {
			if rewrites[prior].PageID == rewrite.PageID {
				return nil, fmt.Errorf(
					"%w: duplicate global tablet root page",
					ErrInvalidWrite,
				)
			}
		}
		segmentedTabletRouterEncodeAnchorRef(
			nextRoot[segmentedTabletRouterRootRefsAt+
				int(rewrite.PageID)*segmentedTabletRouterRootRefBytes:],
			rewrite.Ref,
		)
	}
	segmentedTabletRouterSeal(
		nextRoot, segmentedTabletRouterRootTrailerAt,
	)
	return nextRoot, nil
}

// PlanLeafSplit qualifies the complete localized representation: the selected
// anchor after insertion, both halves when another anchor is needed, and the
// additional root floor. A full root or any byte-geometry miss selects the
// bounded whole-tablet rebuild path instead of failing after allocations begin.
func (v *GlobalTabletCatalogTabletRootView) PlanLeafSplit(
	anchor *GlobalTabletCatalogAnchorView,
	route SegmentedTabletRouterRoute,
	rightFence []byte,
) (GlobalTabletCatalogLeafSplitPlan, error) {
	var plan GlobalTabletCatalogLeafSplitPlan
	if v == nil || anchor == nil || len(v.image) == 0 ||
		anchor.tabletID != v.inner.tabletID || anchor.locator != v.locator {
		return plan, fmt.Errorf(
			"%w: localized leaf split owner", ErrInvalidWrite,
		)
	}
	anchorRef, ok := v.inner.anchorRef(anchor.page.pageID)
	if !ok || anchorRef != anchor.ref {
		return plan, fmt.Errorf(
			"%w: localized leaf split anchor", ErrInvalidWrite,
		)
	}
	needsNewAnchor, err := anchor.leafSplitNeedsNewAnchor(route, rightFence)
	if err != nil {
		return plan, err
	}
	count := int(anchor.page.count) + 1
	if !needsNewAnchor {
		plan.splitRank = uint16(count)
		return plan, nil
	}
	if v.inner.pageCount >= SegmentedTabletRouterMaxPages {
		plan.tabletRebuild = true
		return plan, nil
	}

	sourceRank := -1
	for rank := 0; rank < int(anchor.page.count); rank++ {
		if anchor.page.ranks[rank] == route.RowSlot {
			sourceRank = rank
			break
		}
	}
	if sourceRank < 0 {
		return plan, fmt.Errorf(
			"%w: localized leaf split rank", ErrInvalidWrite,
		)
	}
	insertRank := sourceRank + 1
	fenceAt := func(rank int) segmentedTabletRouterFence {
		if rank == insertRank {
			return segmentedTabletRouterFence{a: rightFence}
		}
		if rank > insertRank {
			rank--
		}
		return anchor.page.fenceAt(rank)
	}
	rootKeyBytes := int(binary.LittleEndian.Uint16(v.inner.root[32:34]))
	rootKeyCapacity := segmentedTabletRouterRootTrailerAt -
		segmentedTabletRouterRootKeysAt
	qualifies := func(splitRank int) bool {
		if splitRank <= 0 || splitRank >= count ||
			rootKeyBytes+fenceAt(splitRank).length() > rootKeyCapacity {
			return false
		}
		leftErr := validateSegmentedTabletAnchorFenceGeometryAt(
			splitRank,
			func(rank int) segmentedTabletRouterFence { return fenceAt(rank) },
		)
		if leftErr != nil {
			return false
		}
		rightErr := validateSegmentedTabletAnchorFenceGeometryAt(
			count-splitRank,
			func(rank int) segmentedTabletRouterFence {
				return fenceAt(splitRank + rank)
			},
		)
		return rightErr == nil
	}
	middle := count / 2
	for distance := 0; distance < count; distance++ {
		left := middle - distance
		if qualifies(left) {
			plan.splitRank = uint16(left)
			plan.newAnchor = true
			return plan, nil
		}
		right := middle + distance
		if distance != 0 && qualifies(right) {
			plan.splitRank = uint16(right)
			plan.newAnchor = true
			return plan, nil
		}
	}
	plan.tabletRebuild = true
	return plan, nil
}

// PlanLeafPartition qualifies replacing one selected leaf with the supplied
// ordered right-hand fences while retaining the selected anchor page. It is
// deliberately narrower than a complete tablet repack: if the page's exact
// compressed fence arena or row bound cannot hold the replacement, callers use
// the existing whole-tablet rebuild path instead.
func (v *GlobalTabletCatalogTabletRootView) PlanLeafPartition(
	anchor *GlobalTabletCatalogAnchorView,
	route SegmentedTabletRouterRoute,
	rightFences [][]byte,
) (GlobalTabletCatalogLeafPartitionPlan, error) {
	var plan GlobalTabletCatalogLeafPartitionPlan
	if v == nil || anchor == nil || len(v.image) == 0 ||
		anchor.tabletID != v.inner.tabletID || anchor.locator != v.locator ||
		anchor.page.pageID != route.PageID || len(rightFences) == 0 {
		return plan, fmt.Errorf(
			"%w: localized leaf partition selection", ErrInvalidWrite,
		)
	}
	anchorRef, ok := v.inner.anchorRef(route.PageID)
	if !ok || anchorRef != anchor.ref {
		return plan, fmt.Errorf(
			"%w: localized leaf partition anchor", ErrInvalidWrite,
		)
	}
	currentRef, _, ok := anchor.page.handleAt(route.RowSlot, route.Bucket)
	if !ok || currentRef != route.Ref {
		return plan, fmt.Errorf(
			"%w: localized leaf partition route", ErrInvalidWrite,
		)
	}
	tabletID, _, bucketOK := SplitTabletLocalIdentityBucket(uint32(route.Bucket))
	if !bucketOK || tabletID != v.inner.tabletID {
		return plan, fmt.Errorf(
			"%w: localized leaf partition tablet", ErrInvalidWrite,
		)
	}
	sourceRank := -1
	for rank := 0; rank < int(anchor.page.count); rank++ {
		if anchor.page.ranks[rank] == route.RowSlot {
			sourceRank = rank
			break
		}
	}
	if sourceRank < 0 {
		return plan, fmt.Errorf(
			"%w: localized leaf partition rank", ErrInvalidWrite,
		)
	}
	previous := anchor.page.fenceAt(sourceRank)
	for _, rightFence := range rightFences {
		if len(rightFence) == 0 || len(rightFence) > CommonPrimaryLeafMaxKeyBytes ||
			segmentedTabletRouterCompareFences(
				previous, segmentedTabletRouterFence{a: rightFence},
			) >= 0 {
			return plan, fmt.Errorf(
				"%w: localized leaf partition fence", ErrInvalidWrite,
			)
		}
		previous = segmentedTabletRouterFence{a: rightFence}
	}
	if sourceRank+1 < int(anchor.page.count) &&
		segmentedTabletRouterCompareFences(
			previous, anchor.page.fenceAt(sourceRank+1),
		) >= 0 {
		return plan, fmt.Errorf(
			"%w: localized leaf partition fence", ErrInvalidWrite,
		)
	}
	count := int(anchor.page.count) + len(rightFences)
	if count > SegmentedTabletRouterRowsPerPage {
		plan.tabletRebuild = true
		return plan, nil
	}
	err := validateSegmentedTabletAnchorFenceGeometryAt(
		count,
		func(rank int) segmentedTabletRouterFence {
			if rank <= sourceRank {
				return anchor.page.fenceAt(rank)
			}
			inserted := rank - sourceRank - 1
			if inserted < len(rightFences) {
				return segmentedTabletRouterFence{a: rightFences[inserted]}
			}
			return anchor.page.fenceAt(rank - len(rightFences))
		},
	)
	if errors.Is(err, ErrSegmentedTabletRouterNoSpace) {
		plan.tabletRebuild = true
		return plan, nil
	}
	if err != nil {
		return plan, err
	}
	plan.replacementCount = uint16(len(rightFences) + 1)
	return plan, nil
}

// InsertLeafPartition performs one localized persistent replacement of a
// source leaf by several output leaves in the same anchor page. The first
// replacement retains the source LocalID and the remaining outputs use empty
// locator LocalIDs supplied by the caller. Locator, anchor, and tablet-root
// images are returned for one atomic publication.
func (v *GlobalTabletCatalogTabletRootView) InsertLeafPartition(
	rootDst, locatorDst, pageDst []byte,
	generation uint64,
	route SegmentedTabletRouterRoute,
	replacements []SegmentedTabletRouterLeaf,
	anchorRef PageRef,
	locator *GlobalTabletCatalogLocatorView,
	anchor *GlobalTabletCatalogAnchorView,
) (SegmentedTabletRouterLeafPartitionResult, error) {
	var result SegmentedTabletRouterLeafPartitionResult
	if v == nil || locator == nil || anchor == nil || len(v.image) == 0 ||
		len(locator.image) != GlobalTabletCatalogLocatorBytes ||
		len(anchor.page.image) != SegmentedTabletRouterAnchorPageBytes ||
		len(rootDst) < SegmentedTabletRouterRootBytes ||
		len(locatorDst) < GlobalTabletCatalogLocatorBytes ||
		len(pageDst) < SegmentedTabletRouterAnchorPageBytes ||
		generation <= v.inner.generation || generation >= uint64(1)<<48 ||
		locator.ref != v.locator || locator.tabletID != v.inner.tabletID ||
		anchor.tabletID != v.inner.tabletID || anchor.locator != v.locator ||
		anchor.page.pageID != route.PageID || len(replacements) < 2 {
		return result, fmt.Errorf(
			"%w: localized leaf partition selection", ErrInvalidWrite,
		)
	}
	currentRef, _, ok := anchor.page.handleAt(route.RowSlot, route.Bucket)
	sourceRank := -1
	for rank := 0; rank < int(anchor.page.count); rank++ {
		if anchor.page.ranks[rank] == route.RowSlot {
			sourceRank = rank
			break
		}
	}
	if !ok || currentRef != route.Ref || sourceRank < 0 {
		return result, fmt.Errorf(
			"%w: localized leaf partition route", ErrInvalidWrite,
		)
	}
	tabletID, sourceLocalID, ok := SplitTabletLocalIdentityBucket(
		uint32(route.Bucket),
	)
	if ok {
		slot := anchor.page.ranks[sourceRank]
		storedLocalID := binary.LittleEndian.Uint16(
			anchor.page.localIDs[int(slot)*2:],
		)
		pageID, rowSlot, state := locator.Resolve(uint16(sourceLocalID))
		ok = storedLocalID == uint16(sourceLocalID) &&
			pageID == route.PageID && rowSlot == route.RowSlot &&
			state == GlobalTabletCatalogLocatorLive
	}
	if !ok || tabletID != v.inner.tabletID ||
		replacements[0].LocalID != uint16(sourceLocalID) ||
		segmentedTabletRouterCompareFences(
			segmentedTabletRouterFence{a: replacements[0].Fence},
			anchor.page.fenceAt(sourceRank),
		) != 0 {
		return result, fmt.Errorf(
			"%w: localized leaf partition source", ErrInvalidWrite,
		)
	}
	rightFences := make([][]byte, len(replacements)-1)
	for rank := 1; rank < len(replacements); rank++ {
		rightFences[rank-1] = replacements[rank].Fence
	}
	plan, err := v.PlanLeafPartition(anchor, route, rightFences)
	if err != nil {
		return result, err
	}
	if plan.RequiresTabletRebuild() ||
		plan.ReplacementCount() != len(replacements) {
		return result, fmt.Errorf(
			"%w: localized leaf partition requires tablet rebuild",
			ErrSegmentedTabletRouterNoSpace,
		)
	}
	if anchorRef.Generation != generation ||
		segmentedTabletRouterValidateAnchorRefIdentity(
			anchorRef, tabletID, generation, route.PageID,
		) != nil {
		return result, fmt.Errorf(
			"%w: localized leaf partition anchor ref", ErrInvalidWrite,
		)
	}
	var used [TabletLocalIdentityLocalCount / 64]uint64
	for rank := 0; rank < int(anchor.page.count); rank++ {
		if rank == sourceRank {
			continue
		}
		slot := anchor.page.ranks[rank]
		localID := binary.LittleEndian.Uint16(
			anchor.page.localIDs[int(slot)*2:],
		)
		word, bit := localID>>6, uint64(1)<<(localID&63)
		if used[word]&bit != 0 {
			return result, fmt.Errorf(
				"%w: localized leaf partition LocalID", ErrInvalidWrite,
			)
		}
		used[word] |= bit
	}
	for rank, replacement := range replacements {
		if replacement.LocalID >= TabletLocalIdentityLocalCount ||
			rank > 0 && len(replacement.Fence) == 0 {
			return result, fmt.Errorf(
				"%w: localized leaf partition identity", ErrInvalidWrite,
			)
		}
		bucket, bucketOK := MakeTabletLocalIdentityBucket(
			tabletID, uint32(replacement.LocalID),
		)
		if !bucketOK || replacement.Ref.Generation != generation ||
			segmentedTabletRouterValidateLeafRef(
				replacement.Ref, BucketID(bucket), v.inner.leafKind, generation,
			) != nil {
			return result, fmt.Errorf(
				"%w: localized leaf partition leaf", ErrInvalidWrite,
			)
		}
		word, bit := replacement.LocalID>>6,
			uint64(1)<<(replacement.LocalID&63)
		if used[word]&bit != 0 {
			return result, fmt.Errorf(
				"%w: localized leaf partition LocalID", ErrInvalidWrite,
			)
		}
		if rank > 0 {
			_, _, state := locator.Resolve(replacement.LocalID)
			if state != GlobalTabletCatalogLocatorEmpty {
				return result, fmt.Errorf(
					"%w: localized leaf partition LocalID in use", ErrInvalidWrite,
				)
			}
		}
		used[word] |= bit
	}
	count := int(anchor.page.count) + len(rightFences)
	if uint64(locator.live)+uint64(len(replacements)-1) > uint64(^uint16(0)) {
		return result, fmt.Errorf(
			"%w: localized leaf partition locator", ErrInvalidWrite,
		)
	}
	type partitionRow struct {
		fence segmentedTabletRouterFence
		local uint16
		ref   PageRef
		zone  BucketZone
	}
	rowAt := func(rank int) partitionRow {
		if rank >= sourceRank && rank < sourceRank+len(replacements) {
			replacement := replacements[rank-sourceRank]
			return partitionRow{
				fence: segmentedTabletRouterFence{a: replacement.Fence},
				local: replacement.LocalID, ref: replacement.Ref, zone: replacement.Zone,
			}
		}
		oldRank := rank
		if rank >= sourceRank+len(replacements) {
			oldRank -= len(replacements) - 1
		}
		slot := anchor.page.ranks[oldRank]
		localID := binary.LittleEndian.Uint16(
			anchor.page.localIDs[int(slot)*2:],
		)
		bucket, _ := MakeTabletLocalIdentityBucket(
			tabletID, uint32(localID),
		)
		ref, zone, _ := anchor.page.handleAt(slot, BucketID(bucket))
		return partitionRow{
			fence: anchor.page.fenceAt(oldRank),
			local: localID, ref: ref, zone: zone,
		}
	}
	header := SegmentedTabletRouterHeader{
		StoreID: v.inner.storeID, TabletID: tabletID, Generation: generation,
		AnchorKind: v.inner.anchorKind, LeafKind: v.inner.leafKind,
	}
	if _, err := segmentedTabletRouterEncodeAnchor(
		pageDst, header, route.PageID, count,
		func(rank int) segmentedTabletRouterFence {
			return rowAt(rank).fence
		},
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
	binary.LittleEndian.PutUint16(
		payload[8:10], locator.live+uint16(len(replacements)-1),
	)
	packed := payload[GlobalTabletCatalogLocatorHeader:]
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
	copy(root, v.inner.root)
	binary.LittleEndian.PutUint64(root[24:32], generation)
	binary.LittleEndian.PutUint32(root[36:40], PageChecksum(locatorImage))
	segmentedTabletRouterEncodeAnchorRef(
		root[segmentedTabletRouterRootRefsAt+
			int(route.PageID)*segmentedTabletRouterRootRefBytes:], anchorRef,
	)
	segmentedTabletRouterSeal(root, segmentedTabletRouterRootTrailerAt)
	return SegmentedTabletRouterLeafPartitionResult{
		Root: root, Locator: locatorImage,
		Page:   pageDst[:SegmentedTabletRouterAnchorPageBytes],
		PageID: route.PageID,
		Bytes: SegmentedTabletRouterRootBytes +
			GlobalTabletCatalogLocatorBytes + SegmentedTabletRouterAnchorPageBytes,
	}, nil
}
