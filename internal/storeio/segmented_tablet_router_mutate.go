package storeio

import (
	"encoding/binary"
	"fmt"
)

func validateExactAnchorRef(ref PageRef, tabletID uint32, generation uint64, pageID uint8, msg string) error {
	if ref.Generation != generation || segmentedTabletRouterValidateAnchorRefIdentity(ref, tabletID, generation, pageID) != nil {
		return fmt.Errorf("%w: %s", ErrInvalidWrite, msg)
	}
	return nil
}

func (v *SegmentedTabletRouterView) validCOWGeometry(rootDst, pageDst []byte, generation uint64, allowSameGen bool) bool {
	genOK := generation > v.generation
	if allowSameGen {
		genOK = generation >= v.generation
	}
	return v != nil && len(rootDst) >= SegmentedTabletRouterRootBytes &&
		len(pageDst) >= SegmentedTabletRouterAnchorPageBytes &&
		genOK && generation < uint64(1)<<48
}

func (v *SegmentedTabletRouterView) RewriteHandle(
	rootDst, pageDst []byte, generation uint64, bucket BucketID,
	leafRef PageRef, zone BucketZone, anchorRef PageRef,
) (SegmentedTabletRouterCOWResult, error) {
	if !v.validCOWGeometry(rootDst, pageDst, generation, false) {
		return SegmentedTabletRouterCOWResult{}, fmt.Errorf("%w: ordinary COW geometry", ErrInvalidWrite)
	}
	tabletID, localID, ok := SplitTabletLocalIdentityBucket(uint32(bucket))
	if !ok || tabletID != v.tabletID {
		return SegmentedTabletRouterCOWResult{}, ErrSegmentedTabletRouterNotFound
	}
	code := binary.LittleEndian.Uint16(v.locator[int(localID)*2:])
	if code == segmentedTabletRouterEmpty {
		return SegmentedTabletRouterCOWResult{}, ErrSegmentedTabletRouterNotFound
	}
	return v.rewriteHandleAt(rootDst, pageDst, generation, bucket, uint8(code>>8), uint8(code), leafRef, zone, anchorRef, false)
}

func (v *SegmentedTabletRouterView) rewriteHandleAt(
	rootDst, pageDst []byte, generation uint64, bucket BucketID,
	pageID, slot uint8, leafRef PageRef, zone BucketZone, anchorRef PageRef, allowSameGeneration bool,
) (SegmentedTabletRouterCOWResult, error) {
	if !v.validCOWGeometry(rootDst, pageDst, generation, allowSameGeneration) {
		return SegmentedTabletRouterCOWResult{}, fmt.Errorf("%w: ordinary COW geometry", ErrInvalidWrite)
	}
	tabletID, localID, ok := SplitTabletLocalIdentityBucket(uint32(bucket))
	if !ok || tabletID != v.tabletID || pageID >= SegmentedTabletRouterMaxPages {
		return SegmentedTabletRouterCOWResult{}, ErrSegmentedTabletRouterNotFound
	}
	page := &v.pages[pageID]
	if len(page.image) == 0 || binary.LittleEndian.Uint16(page.localIDs[int(slot)*2:]) != localID ||
		leafRef.Generation != generation ||
		segmentedTabletRouterValidateLeafRef(leafRef, bucket, v.leafKind, generation) != nil {
		return SegmentedTabletRouterCOWResult{}, fmt.Errorf("%w: ordinary COW leaf", ErrInvalidWrite)
	}
	if err := validateExactAnchorRef(anchorRef, v.tabletID, generation, pageID, "ordinary COW anchor ref"); err != nil {
		return SegmentedTabletRouterCOWResult{}, err
	}
	nextPage := pageDst[:SegmentedTabletRouterAnchorPageBytes]
	copy(nextPage, page.image)
	binary.LittleEndian.PutUint64(nextPage[24:32], generation)
	segmentedTabletRouterEncodeLeafHandle(
		nextPage[segmentedTabletRouterAnchorHandlesAt+
			int(slot)*SegmentedTabletRouterHandleBytes:],
		leafRef, zone,
	)
	// page.image was admitted through OpenPage and this path changes only the
	// common generation field plus one fixed-width exact handle. Recomputing
	// the common CRC directly avoids re-decoding an already-proven envelope on
	// the ordinary update path.
	segmentedTabletRouterSeal(
		nextPage, segmentedTabletRouterAnchorTrailerAt,
	)
	nextRoot := rootDst[:SegmentedTabletRouterRootBytes]
	copy(nextRoot, v.root)
	binary.LittleEndian.PutUint64(nextRoot[24:32], generation)
	segmentedTabletRouterEncodeAnchorRef(
		nextRoot[segmentedTabletRouterRootRefsAt+
			int(pageID)*segmentedTabletRouterRootRefBytes:],
		anchorRef,
	)
	segmentedTabletRouterSeal(
		nextRoot, segmentedTabletRouterRootTrailerAt,
	)
	return SegmentedTabletRouterCOWResult{
		Root: nextRoot, AnchorPage: nextPage, PageID: pageID,
		Bytes: SegmentedTabletRouterRootBytes +
			SegmentedTabletRouterAnchorPageBytes,
	}, nil
}

// SplitAnchorPage splits one lexical page at splitRank. Stable row slots are
// preserved; only moved LocalIDs change their high locator byte.
func (v *SegmentedTabletRouterView) SplitAnchorPage(
	rootDst, locatorDst, leftDst, rightDst []byte,
	generation uint64,
	pageID, newPageID uint8,
	splitRank int,
	leftRef, rightRef PageRef,
) (SegmentedTabletRouterSplitResult, error) {
	var result SegmentedTabletRouterSplitResult
	if v == nil || len(rootDst) < SegmentedTabletRouterRootBytes ||
		len(locatorDst) < SegmentedTabletRouterLocatorBytes ||
		len(leftDst) < SegmentedTabletRouterAnchorPageBytes ||
		len(rightDst) < SegmentedTabletRouterAnchorPageBytes ||
		generation <= v.generation || generation >= uint64(1)<<48 ||
		pageID >= SegmentedTabletRouterMaxPages ||
		newPageID >= SegmentedTabletRouterMaxPages ||
		pageID == newPageID || len(v.pages[pageID].image) == 0 ||
		len(v.pages[newPageID].image) != 0 ||
		newPageID != v.pageCount ||
		int(v.pageCount) >= SegmentedTabletRouterMaxPages {
		return result, fmt.Errorf("%w: structural split geometry", ErrInvalidWrite)
	}
	source := &v.pages[pageID]
	if splitRank <= 0 || splitRank >= int(source.count) {
		return result, fmt.Errorf("%w: structural split rank", ErrInvalidWrite)
	}
	nextHeader := SegmentedTabletRouterHeader{
		StoreID: v.storeID, TabletID: v.tabletID, Generation: generation,
		AnchorKind: v.anchorKind, LeafKind: v.leafKind,
	}
	if err := validateExactAnchorRef(leftRef, v.tabletID, generation, pageID, "structural split refs"); err != nil {
		return result, err
	}
	if err := validateExactAnchorRef(rightRef, v.tabletID, generation, newPageID, "structural split refs"); err != nil {
		return result, err
	}
	left := leftDst[:SegmentedTabletRouterAnchorPageBytes]
	right := rightDst[:SegmentedTabletRouterAnchorPageBytes]
	if _, err := segmentedTabletRouterEncodeAnchorSubset(
		left, nextHeader, pageID, source, 0, splitRank,
	); err != nil {
		return result, err
	}
	if _, err := segmentedTabletRouterEncodeAnchorSubset(
		right, nextHeader, newPageID, source, splitRank, int(source.count),
	); err != nil {
		return result, err
	}
	locator := locatorDst[:SegmentedTabletRouterLocatorBytes]
	copy(locator, v.locator)
	for rank := splitRank; rank < int(source.count); rank++ {
		slot := source.ranks[rank]
		localID := binary.LittleEndian.Uint16(source.localIDs[int(slot)*2:])
		binary.LittleEndian.PutUint16(
			locator[int(localID)*2:],
			uint16(newPageID)<<8|uint16(slot),
		)
	}
	root := rootDst[:SegmentedTabletRouterRootBytes]
	if err := v.encodeSplitRoot(
		root, locator, nextHeader, pageID, newPageID,
		source.fenceAt(splitRank), leftRef, rightRef,
	); err != nil {
		return result, err
	}
	return SegmentedTabletRouterSplitResult{
		Root: root, Locator: locator, LeftPage: left, RightPage: right,
		LeftPageID: pageID, RightPageID: newPageID,
		Bytes: SegmentedTabletRouterRootBytes +
			SegmentedTabletRouterLocatorBytes +
			2*SegmentedTabletRouterAnchorPageBytes,
	}, nil
}

func (v *SegmentedTabletRouterView) encodeSplitRoot(
	dst, locator []byte,
	header SegmentedTabletRouterHeader,
	pageID, newPageID uint8,
	rightFloor segmentedTabletRouterFence,
	leftRef, rightRef PageRef,
) error {
	insertRank := -1
	for rank := range int(v.pageCount) {
		if v.rootRanks[rank] == pageID {
			insertRank = rank + 1
			break
		}
	}
	if insertRank < 1 {
		return fmt.Errorf("%w: split source rank", ErrInvalidWrite)
	}
	return encodeSegmentedTabletRoot(
		dst[:SegmentedTabletRouterRootBytes], locator, header, int(v.pageCount)+1,
		func(stableID uint8) (PageRef, bool) {
			switch stableID {
			case pageID:
				return leftRef, true
			case newPageID:
				return rightRef, true
			default:
				return v.anchorRef(stableID)
			}
		},
		func(rank int) uint8 {
			if rank == insertRank {
				return newPageID
			}
			if rank > insertRank {
				rank--
			}
			return v.rootRanks[rank]
		},
		func(rank int) segmentedTabletRouterFence {
			if rank == insertRank {
				return rightFloor
			}
			if rank > insertRank {
				rank--
			}
			return v.rootFence(rank)
		},
	)
}
