package storeio

import (
	"encoding/binary"
	"errors"
	"fmt"
)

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
