package storeio

import (
	"bytes"
	"encoding/binary"
	"fmt"
)

func EncodeSegmentedTabletRouter(
	rootDst, locatorDst, pageDst []byte,
	header SegmentedTabletRouterHeader,
	anchorRefs []PageRef,
	leaves []SegmentedTabletRouterLeaf,
) (root, locator, pages []byte, pageCount int, err error) {
	layout, err := PlanTabletLayout(leaves)
	if err != nil {
		return nil, nil, nil, 0, err
	}
	return layout.Encode(rootDst, locatorDst, pageDst, header, anchorRefs)
}

// Encode checks the final references and writes the planned tablet.
func (l *TabletLayout) Encode(
	rootDst, locatorDst, pageDst []byte,
	header SegmentedTabletRouterHeader,
	anchorRefs []PageRef,
) (root, locator, pages []byte, pageCount int, err error) {
	leaves := l.leaves
	if len(rootDst) < SegmentedTabletRouterRootBytes ||
		len(locatorDst) < SegmentedTabletRouterLocatorBytes ||
		header.StoreID == ([16]byte{}) ||
		header.TabletID >= TabletLocalIdentityTabletCount ||
		header.Generation == 0 || header.Generation >= uint64(1)<<48 ||
		header.AnchorKind != PagePrimaryAnchor ||
		header.LeafKind != PagePrimaryLeaf ||
		len(leaves) == 0 ||
		len(leaves) > TabletLocalIdentityLocalCount ||
		len(leaves) > SegmentedTabletRouterMaxPages*SegmentedTabletRouterRowsPerPage {
		return nil, nil, nil, 0, fmt.Errorf(
			"%w: segmented router identity or geometry", ErrInvalidWrite,
		)
	}
	ends, pageCount := &l.ends, l.count
	if len(anchorRefs) != pageCount ||
		len(pageDst) < pageCount*SegmentedTabletRouterAnchorPageBytes {
		return nil, nil, nil, 0, fmt.Errorf(
			"%w: segmented router page destinations", ErrInvalidWrite,
		)
	}
	if len(leaves[0].Fence) != 0 {
		return nil, nil, nil, 0, fmt.Errorf(
			"%w: first segmented router fence is not empty", ErrInvalidWrite,
		)
	}
	locator = locatorDst[:SegmentedTabletRouterLocatorBytes]
	fillEmptyTabletIDs(locator)
	var previous []byte
	pageID, pageFirst := 0, 0
	for rank, leaf := range leaves {
		if leaf.LocalID >= TabletLocalIdentityLocalCount ||
			rank != 0 && bytes.Compare(previous, leaf.Fence) >= 0 ||
			rank != 0 && len(leaf.Fence) == 0 {
			return nil, nil, nil, 0, fmt.Errorf(
				"%w: non-canonical leaf at rank %d", ErrInvalidWrite, rank,
			)
		}
		bucket, ok := MakeTabletLocalIdentityBucket(
			header.TabletID, uint32(leaf.LocalID),
		)
		refErr := segmentedTabletRouterValidateLeafRef(
			leaf.Ref, BucketID(bucket), header.LeafKind,
			header.Generation,
		)
		if !ok || refErr != nil {
			return nil, nil, nil, 0, fmt.Errorf(
				"%w: invalid leaf identity at rank %d: %v",
				ErrInvalidWrite, rank, refErr,
			)
		}
		if binary.LittleEndian.Uint16(locator[int(leaf.LocalID)*2:]) !=
			segmentedTabletRouterEmpty {
			return nil, nil, nil, 0, fmt.Errorf(
				"%w: duplicate LocalID", ErrInvalidWrite,
			)
		}
		if rank == ends[pageID] {
			pageFirst = rank
			pageID++
		}
		rowSlot := rank - pageFirst
		binary.LittleEndian.PutUint16(
			locator[int(leaf.LocalID)*2:],
			uint16(pageID<<8|rowSlot),
		)
		previous = leaf.Fence
	}
	pages = pageDst[:pageCount*SegmentedTabletRouterAnchorPageBytes]
	for pageID := 0; pageID < pageCount; pageID++ {
		if anchorRefs[pageID].Generation != header.Generation {
			return nil, nil, nil, 0, fmt.Errorf(
				"%w: initial anchor generation", ErrInvalidWrite,
			)
		}
		if err := segmentedTabletRouterValidateAnchorRef(
			anchorRefs[pageID], header, uint8(pageID),
		); err != nil {
			return nil, nil, nil, 0, err
		}
		first := 0
		if pageID > 0 {
			first = ends[pageID-1]
		}
		last := ends[pageID]
		if _, err := segmentedTabletRouterEncodeAnchorFromLeaves(
			pages[pageID*SegmentedTabletRouterAnchorPageBytes:],
			header, uint8(pageID), leaves[first:last],
		); err != nil {
			return nil, nil, nil, 0, err
		}
	}
	root = rootDst[:SegmentedTabletRouterRootBytes]
	if err := segmentedTabletRouterEncodeRootInitial(
		root, locator, header, anchorRefs, leaves, ends[:pageCount],
	); err != nil {
		return nil, nil, nil, 0, err
	}
	return root, locator, pages, pageCount, nil
}

// OpenSegmentedTabletRouter admits one complete resident tablet. anchorPages
// is the concatenation of every live stable page ID from zero to pageCount-1.
// Unused stable IDs are represented by absent root refs, not dummy images.

func segmentedTabletRouterEncodeAnchorFromLeaves(
	dst []byte,
	header SegmentedTabletRouterHeader,
	pageID uint8,
	leaves []SegmentedTabletRouterLeaf,
) ([]byte, error) {
	return segmentedTabletRouterEncodeAnchor(
		dst, header, pageID, len(leaves),
		func(rank int) segmentedTabletRouterFence {
			return segmentedTabletRouterFence{a: leaves[rank].Fence}
		},
		func(rank int) (uint8, uint16, PageRef, BucketZone) {
			return uint8(rank), leaves[rank].LocalID,
				leaves[rank].Ref, leaves[rank].Zone
		},
	)
}

func segmentedTabletRouterEncodeAnchorSubset(
	dst []byte,
	header SegmentedTabletRouterHeader,
	pageID uint8,
	source *segmentedTabletRouterAnchorView,
	first, last int,
) ([]byte, error) {
	return segmentedTabletRouterEncodeAnchor(
		dst, header, pageID, last-first,
		func(rank int) segmentedTabletRouterFence {
			return source.fenceAt(first + rank)
		},
		func(rank int) (uint8, uint16, PageRef, BucketZone) {
			slot := source.ranks[first+rank]
			localID := binary.LittleEndian.Uint16(
				source.localIDs[int(slot)*2:],
			)
			bucket, _ := MakeTabletLocalIdentityBucket(
				header.TabletID, uint32(localID),
			)
			ref, zone, _ := source.handleAt(slot, BucketID(bucket))
			return slot, localID, ref, zone
		},
	)
}

func segmentedTabletRouterEncodeAnchor(
	dst []byte,
	header SegmentedTabletRouterHeader,
	pageID uint8,
	count int,
	fenceAt func(int) segmentedTabletRouterFence,
	rowAt func(int) (uint8, uint16, PageRef, BucketZone),
) ([]byte, error) {
	if len(dst) < SegmentedTabletRouterAnchorPageBytes ||
		header.StoreID == ([16]byte{}) ||
		header.TabletID >= TabletLocalIdentityTabletCount ||
		header.Generation == 0 || header.Generation >= uint64(1)<<48 ||
		header.AnchorKind != PagePrimaryAnchor ||
		header.LeafKind != PagePrimaryLeaf ||
		pageID >= SegmentedTabletRouterMaxPages ||
		count <= 0 || count > SegmentedTabletRouterRowsPerPage {
		return nil, fmt.Errorf("%w: anchor encode geometry", ErrInvalidWrite)
	}
	image := dst[:SegmentedTabletRouterAnchorPageBytes]
	logicalID := segmentedTabletRouterAnchorLogicalID(
		header.TabletID, pageID,
	)
	payload, err := InitPage(image, PageHeader{
		StoreID:       header.StoreID,
		Generation:    header.Generation,
		LogicalID:     logicalID,
		PageSize:      SegmentedTabletRouterAnchorPageBytes,
		PayloadLength: segmentedTabletRouterAnchorPayloadBytes,
		Kind:          PagePrimaryAnchor,
	})
	if err != nil {
		return nil, fmt.Errorf("%w: anchor common envelope", err)
	}
	binary.LittleEndian.PutUint16(payload[0:2], uint16(count))
	fillEmptyTabletIDs(image[segmentedTabletRouterAnchorLocalIDsAt:segmentedTabletRouterAnchorHandlesAt])
	firstFence := fenceAt(0)
	common := firstFence.length()
	for rank := 1; rank < count; rank++ {
		common = min(
			common,
			segmentedTabletRouterFencePrefix(firstFence, fenceAt(rank)),
		)
	}
	common = min(common, 255)
	payload[4] = byte(common)
	keys := image[segmentedTabletRouterAnchorKeysAt:segmentedTabletRouterAnchorTrailerAt]
	firstFence.copyTo(keys, 0)
	keyAt := common
	var seen [4]uint64
	var restart segmentedTabletRouterFence
	for rank := range count {
		fence := fenceAt(rank)
		slot, localID, ref, zone := rowAt(rank)
		word, bit := slot>>6, uint64(1)<<(slot&63)
		bucket, ok := MakeTabletLocalIdentityBucket(
			header.TabletID, uint32(localID),
		)
		if !ok || seen[word]&bit != 0 ||
			segmentedTabletRouterValidateLeafRef(
				ref, BucketID(bucket), header.LeafKind,
				header.Generation,
			) != nil {
			return nil, fmt.Errorf("%w: anchor row", ErrInvalidWrite)
		}
		seen[word] |= bit
		image[segmentedTabletRouterAnchorRanksAt+rank] = slot
		binary.LittleEndian.PutUint16(
			image[segmentedTabletRouterAnchorLocalIDsAt+int(slot)*2:],
			localID,
		)
		segmentedTabletRouterEncodeLeafHandle(
			image[segmentedTabletRouterAnchorHandlesAt+
				int(slot)*SegmentedTabletRouterHandleBytes:],
			ref, zone,
		)
		binary.LittleEndian.PutUint16(
			image[segmentedTabletRouterAnchorOffsetsAt+rank*2:],
			uint16(keyAt),
		)
		shared := 0
		if rank%segmentedTabletRouterRestart == 0 {
			restart = fence
		} else {
			shared = segmentedTabletRouterFencePrefix(restart, fence)
			shared = max(0, shared-common)
		}
		suffixAt := common + shared
		suffix := fence.length() - suffixAt
		if shared > 255 || suffix < 0 || suffix > 255 ||
			keyAt+1+suffix > len(keys) {
			return nil, fmt.Errorf(
				"%w: compressed anchor fence arena",
				ErrSegmentedTabletRouterNoSpace,
			)
		}
		keys[keyAt] = byte(shared)
		keyAt++
		keyAt += fence.copyTo(keys[keyAt:keyAt+suffix], suffixAt)
	}
	binary.LittleEndian.PutUint16(
		image[segmentedTabletRouterAnchorOffsetsAt+count*2:],
		uint16(keyAt),
	)
	headBytes := 0
	validBytes := SegmentedTabletRouterRowsPerPage / 8
	for _, candidate := range [...]int{4, 2, 1} {
		if keyAt+count*candidate+validBytes <= len(keys) {
			headBytes = candidate
			break
		}
	}
	if headBytes != 0 {
		heads := keys[keyAt : keyAt+count*headBytes]
		valid := keys[keyAt+count*headBytes : keyAt+count*headBytes+validBytes]
		for rank := range count {
			fence := fenceAt(rank)
			if fence.length()-common < headBytes {
				continue
			}
			valid[rank>>3] |= byte(1) << uint(rank&7)
			for at := 0; at < headBytes; at++ {
				heads[rank*headBytes+at] = fence.at(common + at)
			}
		}
		keyAt += count*headBytes + validBytes
	}
	payload[5] = byte(headBytes)
	binary.LittleEndian.PutUint16(payload[2:4], uint16(keyAt))
	if _, err := sealInitializedPage(image); err != nil {
		return nil, fmt.Errorf("%w: anchor common seal", err)
	}
	return image, nil
}

func segmentedTabletRouterEncodeRootInitial(
	root, locator []byte,
	header SegmentedTabletRouterHeader,
	anchorRefs []PageRef,
	leaves []SegmentedTabletRouterLeaf,
	ends []int,
) error {
	clear(root)
	pageCount := len(anchorRefs)
	copy(root[:8], segmentedTabletRouterRootMagic)
	binary.LittleEndian.PutUint32(root[8:12], segmentedTabletRouterVersion)
	binary.LittleEndian.PutUint16(
		root[12:14], segmentedTabletRouterRootHeaderBytes,
	)
	root[14] = byte(pageCount)
	root[15] = byte(header.AnchorKind)
	root[16] = byte(header.LeafKind)
	binary.LittleEndian.PutUint32(root[20:24], header.TabletID)
	binary.LittleEndian.PutUint64(root[24:32], header.Generation)
	binary.LittleEndian.PutUint16(root[34:36], uint16(pageCount))
	binary.LittleEndian.PutUint32(root[36:40], PageChecksum(locator))
	binary.LittleEndian.PutUint32(
		root[40:44], SegmentedTabletRouterRootBytes,
	)
	copy(root[44:60], header.StoreID[:])
	keyAt := 0
	for rank := range pageCount {
		root[segmentedTabletRouterRootRanksAt+rank] = byte(rank)
		segmentedTabletRouterEncodeAnchorRef(
			root[segmentedTabletRouterRootRefsAt+
				rank*segmentedTabletRouterRootRefBytes:],
			anchorRefs[rank],
		)
		binary.LittleEndian.PutUint16(
			root[segmentedTabletRouterRootOffsetsAt+rank*2:],
			uint16(keyAt),
		)
		first := 0
		if rank > 0 {
			first = ends[rank-1]
		}
		fence := leaves[first].Fence
		if keyAt+len(fence) >
			segmentedTabletRouterRootTrailerAt-
				segmentedTabletRouterRootKeysAt {
			return fmt.Errorf("%w: root fence arena", ErrSegmentedTabletRouterNoSpace)
		}
		copy(root[segmentedTabletRouterRootKeysAt+keyAt:], fence)
		keyAt += len(fence)
	}
	binary.LittleEndian.PutUint16(
		root[segmentedTabletRouterRootOffsetsAt+pageCount*2:],
		uint16(keyAt),
	)
	binary.LittleEndian.PutUint16(root[32:34], uint16(keyAt))
	segmentedTabletRouterSeal(root, segmentedTabletRouterRootTrailerAt)
	return nil
}

func segmentedTabletRouterValidateLeafRef(
	ref PageRef, bucket BucketID, kind PageKind,
	selectingGeneration uint64,
) error {
	if kind != PagePrimaryLeaf {
		return fmt.Errorf("%w: exact leaf kind", ErrInvalidWrite)
	}
	logicalID, ok := SegmentedTabletRouterLeafLogicalID(bucket)
	if !ok {
		return fmt.Errorf("%w: exact leaf BucketID", ErrInvalidWrite)
	}
	switch {
	case ref.Offset == 0 || ref.Offset&7 != 0 ||
		ref.Offset>>3 >= uint64(1)<<48:
		return fmt.Errorf("%w: exact leaf offset", ErrInvalidWrite)
	case ref.Generation == 0 || ref.Generation >= uint64(1)<<48 ||
		ref.Generation > selectingGeneration:
		return fmt.Errorf("%w: exact leaf generation", ErrInvalidWrite)
	case ref.Length == 0 || ref.Length > 1<<16:
		return fmt.Errorf("%w: exact leaf length", ErrInvalidWrite)
	case ref.LogicalID != logicalID:
		return fmt.Errorf("%w: exact leaf logical ID", ErrInvalidWrite)
	case ref.Kind != PagePrimaryLeaf:
		return fmt.Errorf("%w: exact leaf kind", ErrInvalidWrite)
	}
	return nil
}

func segmentedTabletRouterValidateAnchorRef(
	ref PageRef,
	header SegmentedTabletRouterHeader,
	pageID uint8,
) error {
	if header.StoreID == ([16]byte{}) ||
		header.Generation == 0 || header.Generation >= uint64(1)<<48 ||
		header.AnchorKind != PagePrimaryAnchor ||
		header.LeafKind != PagePrimaryLeaf {
		return fmt.Errorf("%w: tablet-root generation", ErrInvalidWrite)
	}
	return segmentedTabletRouterValidateAnchorRefIdentity(
		ref, header.TabletID, header.Generation, pageID,
	)
}

func segmentedTabletRouterValidateAnchorRefIdentity(
	ref PageRef,
	tabletID uint32,
	selectingGeneration uint64,
	pageID uint8,
) error {
	logicalID, ok := SegmentedTabletRouterAnchorLogicalID(
		tabletID, pageID,
	)
	if !ok {
		return fmt.Errorf("%w: anchor identity", ErrInvalidWrite)
	}
	if ref.Offset == 0 || ref.Offset&4095 != 0 ||
		ref.Offset>>12 >= uint64(1)<<48 ||
		ref.Generation == 0 || ref.Generation >= uint64(1)<<48 ||
		ref.Generation > selectingGeneration ||
		ref.LogicalID != logicalID || ref.Kind != PagePrimaryAnchor ||
		ref.Length != SegmentedTabletRouterAnchorPageBytes {
		return fmt.Errorf("%w: non-canonical anchor ref", ErrInvalidWrite)
	}
	return nil
}

func segmentedTabletRouterEncodeLeafHandle(
	dst []byte, ref PageRef, zone BucketZone,
) {
	segmentedTabletRouterPutUint48(dst, ref.Offset>>3)
	segmentedTabletRouterPutUint48(dst[6:], ref.Generation)
	binary.LittleEndian.PutUint16(dst[12:14], uint16(ref.Length-1))
	copy(dst[14:18], zone[:])
}

func tabletAnchorHandleExtentClass(length uint32) int {
	switch length {
	case 4 << 10:
		return 0
	case 8 << 10:
		return 1
	case 16 << 10:
		return 2
	case 32 << 10:
		return 3
	case 64 << 10:
		return 4
	default:
		return -1
	}
}

func segmentedTabletRouterEncodeAnchorRef(dst []byte, ref PageRef) {
	segmentedTabletRouterPutUint48(dst, ref.Offset>>12)
	segmentedTabletRouterPutUint48(dst[6:], ref.Generation)
	dst[12] = byte(tabletAnchorHandleExtentClass(ref.Length))
}

func segmentedTabletRouterGetUint48(src []byte) uint64 {
	return uint64(binary.LittleEndian.Uint32(src)) |
		uint64(binary.LittleEndian.Uint16(src[4:]))<<32
}

func segmentedTabletRouterPutUint48(dst []byte, value uint64) {
	binary.LittleEndian.PutUint32(dst, uint32(value))
	binary.LittleEndian.PutUint16(dst[4:], uint16(value>>32))
}

func segmentedTabletRouterSeal(image []byte, trailer int) {
	checksum := PageChecksum(image[:trailer])
	binary.LittleEndian.PutUint32(image[trailer:trailer+4], checksum)
	binary.LittleEndian.PutUint32(image[trailer+4:trailer+8], ^checksum)
}

func segmentedTabletRouterChecksumOK(image []byte, trailer int) bool {
	checksum := binary.LittleEndian.Uint32(image[trailer : trailer+4])
	return binary.LittleEndian.Uint32(image[trailer+4:trailer+8]) ==
		^checksum && PageChecksum(image[:trailer]) == checksum
}

func segmentedTabletRouterCorrupt(reason string) error {
	return fmt.Errorf("%w: %s", ErrSegmentedTabletRouterCorrupt, reason)
}
