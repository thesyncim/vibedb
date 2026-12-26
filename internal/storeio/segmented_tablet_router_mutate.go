package storeio

import (
	"encoding/binary"
	"fmt"
)

func (v *SegmentedTabletRouterView) RewriteHandle(
	rootDst, pageDst []byte,
	generation uint64,
	bucket BucketID,
	leafRef PageRef,
	zone BucketZone,
	anchorRef PageRef,
) (SegmentedTabletRouterCOWResult, error) {
	var result SegmentedTabletRouterCOWResult
	if v == nil || len(rootDst) < SegmentedTabletRouterRootBytes ||
		len(pageDst) < SegmentedTabletRouterAnchorPageBytes ||
		generation <= v.generation || generation >= uint64(1)<<48 {
		return result, fmt.Errorf("%w: ordinary COW geometry", ErrInvalidWrite)
	}
	tabletID, localID, ok := SplitTabletLocalIdentityBucket(uint32(bucket))
	if !ok || tabletID != v.tabletID {
		return result, ErrSegmentedTabletRouterNotFound
	}
	code := binary.LittleEndian.Uint16(v.locator[int(localID)*2:])
	if code == segmentedTabletRouterEmpty {
		return result, ErrSegmentedTabletRouterNotFound
	}
	pageID, slot := uint8(code>>8), uint8(code)
	return v.rewriteHandleAt(
		rootDst, pageDst, generation, bucket, pageID, slot,
		leafRef, zone, anchorRef, false,
	)
}

func (v *SegmentedTabletRouterView) rewriteHandleAt(
	rootDst, pageDst []byte,
	generation uint64,
	bucket BucketID,
	pageID, slot uint8,
	leafRef PageRef,
	zone BucketZone,
	anchorRef PageRef,
	allowSameGeneration bool,
) (SegmentedTabletRouterCOWResult, error) {
	var result SegmentedTabletRouterCOWResult
	genInvalid := generation <= v.generation
	if allowSameGeneration {
		genInvalid = generation < v.generation
	}
	if v == nil || len(rootDst) < SegmentedTabletRouterRootBytes ||
		len(pageDst) < SegmentedTabletRouterAnchorPageBytes ||
		genInvalid || generation >= uint64(1)<<48 {
		return result, fmt.Errorf("%w: ordinary COW geometry", ErrInvalidWrite)
	}
	tabletID, localID, ok := SplitTabletLocalIdentityBucket(uint32(bucket))
	if !ok || tabletID != v.tabletID ||
		pageID >= SegmentedTabletRouterMaxPages {
		return result, ErrSegmentedTabletRouterNotFound
	}
	page := &v.pages[pageID]
	if len(page.image) == 0 ||
		binary.LittleEndian.Uint16(page.localIDs[int(slot)*2:]) != localID ||
		leafRef.Generation != generation ||
		segmentedTabletRouterValidateLeafRef(
			leafRef, bucket, v.leafKind, generation,
		) != nil {
		return result, fmt.Errorf("%w: ordinary COW leaf", ErrInvalidWrite)
	}
	if anchorRef.Generation != generation ||
		segmentedTabletRouterValidateAnchorRefIdentity(
			anchorRef, v.tabletID, generation, pageID,
		) != nil {
		return result, fmt.Errorf("%w: ordinary COW anchor ref", ErrInvalidWrite)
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
	if leftRef.Generation != generation || rightRef.Generation != generation ||
		segmentedTabletRouterValidateAnchorRefIdentity(
			leftRef, v.tabletID, generation, pageID,
		) != nil ||
		segmentedTabletRouterValidateAnchorRefIdentity(
			rightRef, v.tabletID, generation, newPageID,
		) != nil {
		return result, fmt.Errorf("%w: structural split refs", ErrInvalidWrite)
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

// SegmentedTabletRouterLeafLogicalID derives the collision-free durable
// logical ID for one posting-stable 30-bit BucketID.

func (v *SegmentedTabletRouterView) encodeSplitRoot(
	dst, locator []byte,
	header SegmentedTabletRouterHeader,
	pageID, newPageID uint8,
	rightFloor segmentedTabletRouterFence,
	leftRef, rightRef PageRef,
) error {
	clear(dst[:SegmentedTabletRouterRootBytes])
	root := dst[:SegmentedTabletRouterRootBytes]
	copy(root[:segmentedTabletRouterRootHeaderBytes],
		v.root[:segmentedTabletRouterRootHeaderBytes])
	root[14] = v.pageCount + 1
	binary.LittleEndian.PutUint64(root[24:32], header.Generation)
	binary.LittleEndian.PutUint16(root[34:36], uint16(v.pageCount)+1)
	binary.LittleEndian.PutUint32(root[36:40], PageChecksum(locator))
	for stableID := range uint8(SegmentedTabletRouterMaxPages) {
		if stableID == pageID {
			segmentedTabletRouterEncodeAnchorRef(
				root[segmentedTabletRouterRootRefsAt+
					int(stableID)*segmentedTabletRouterRootRefBytes:],
				leftRef,
			)
		} else if stableID == newPageID {
			segmentedTabletRouterEncodeAnchorRef(
				root[segmentedTabletRouterRootRefsAt+
					int(stableID)*segmentedTabletRouterRootRefBytes:],
				rightRef,
			)
		} else {
			start := segmentedTabletRouterRootRefsAt +
				int(stableID)*segmentedTabletRouterRootRefBytes
			copy(root[start:start+segmentedTabletRouterRootRefBytes],
				v.root[start:start+segmentedTabletRouterRootRefBytes])
		}
	}
	insertRank := -1
	for rank := 0; rank < int(v.pageCount); rank++ {
		if v.rootRanks[rank] == pageID {
			insertRank = rank + 1
			break
		}
	}
	if insertRank < 1 {
		return fmt.Errorf("%w: split source rank", ErrInvalidWrite)
	}
	keyAt := 0
	outRank := 0
	for oldRank := 0; oldRank <= int(v.pageCount); oldRank++ {
		if outRank == insertRank {
			root[segmentedTabletRouterRootRanksAt+outRank] = newPageID
			binary.LittleEndian.PutUint16(
				root[segmentedTabletRouterRootOffsetsAt+outRank*2:],
				uint16(keyAt),
			)
			if keyAt+rightFloor.length() >
				segmentedTabletRouterRootTrailerAt-
					segmentedTabletRouterRootKeysAt {
				return ErrSegmentedTabletRouterNoSpace
			}
			keyAt += rightFloor.copyTo(
				root[segmentedTabletRouterRootKeysAt+keyAt:], 0,
			)
			outRank++
		}
		if oldRank == int(v.pageCount) {
			break
		}
		root[segmentedTabletRouterRootRanksAt+outRank] =
			v.rootRanks[oldRank]
		binary.LittleEndian.PutUint16(
			root[segmentedTabletRouterRootOffsetsAt+outRank*2:],
			uint16(keyAt),
		)
		oldFence := v.rootFence(oldRank)
		if keyAt+oldFence.length() >
			segmentedTabletRouterRootTrailerAt-
				segmentedTabletRouterRootKeysAt {
			return ErrSegmentedTabletRouterNoSpace
		}
		keyAt += oldFence.copyTo(
			root[segmentedTabletRouterRootKeysAt+keyAt:], 0,
		)
		outRank++
	}
	binary.LittleEndian.PutUint16(
		root[segmentedTabletRouterRootOffsetsAt+outRank*2:],
		uint16(keyAt),
	)
	binary.LittleEndian.PutUint16(root[32:34], uint16(keyAt))
	segmentedTabletRouterSeal(root, segmentedTabletRouterRootTrailerAt)
	return nil
}
