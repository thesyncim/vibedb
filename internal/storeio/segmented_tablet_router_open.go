package storeio

import (
	"encoding/binary"
)

func parseSegmentedTabletRouterRootHeader(root []byte) (SegmentedTabletRouterView, error) {
	var view SegmentedTabletRouterView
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
		return view, segmentedTabletRouterCorrupt("root header")
	}
	pageCount := int(root[14])
	tabletID := binary.LittleEndian.Uint32(root[20:24])
	generation := binary.LittleEndian.Uint64(root[24:32])
	rootKeyBytes := int(binary.LittleEndian.Uint16(root[32:34]))
	if tabletID >= TabletLocalIdentityTabletCount || generation == 0 ||
		generation >= uint64(1)<<48 ||
		int(binary.LittleEndian.Uint16(root[34:36])) != pageCount ||
		binary.LittleEndian.Uint32(root[40:44]) != SegmentedTabletRouterRootBytes ||
		rootKeyBytes > segmentedTabletRouterRootTrailerAt-segmentedTabletRouterRootKeysAt {
		return SegmentedTabletRouterView{},
			segmentedTabletRouterCorrupt("root identity, geometry, or checksum")
	}
	view = SegmentedTabletRouterView{
		root:        root,
		rootRefs:    root[segmentedTabletRouterRootRefsAt:segmentedTabletRouterRootRanksAt],
		rootRanks:   root[segmentedTabletRouterRootRanksAt:segmentedTabletRouterRootOffsetsAt],
		rootOffsets: root[segmentedTabletRouterRootOffsetsAt:segmentedTabletRouterRootKeysAt],
		rootKeys:    root[segmentedTabletRouterRootKeysAt : segmentedTabletRouterRootKeysAt+rootKeyBytes],
		storeID:     [16]byte(root[44:60]),
		tabletID:    tabletID,
		generation:  generation,
		pageCount:   uint8(pageCount),
		anchorKind:  PageKind(root[15]),
		leafKind:    PageKind(root[16]),
	}
	if binary.LittleEndian.Uint16(view.rootOffsets[pageCount*2:]) != uint16(rootKeyBytes) ||
		!allZero(root[segmentedTabletRouterRootRanksAt+pageCount:segmentedTabletRouterRootOffsetsAt]) ||
		!allZero(root[segmentedTabletRouterRootOffsetsAt+(pageCount+1)*2:segmentedTabletRouterRootKeysAt]) ||
		!allZero(root[segmentedTabletRouterRootKeysAt+rootKeyBytes:segmentedTabletRouterRootTrailerAt]) {
		return SegmentedTabletRouterView{},
			segmentedTabletRouterCorrupt("root non-canonical padding")
	}
	for rank := range pageCount {
		start := int(binary.LittleEndian.Uint16(view.rootOffsets[rank*2:]))
		end := int(binary.LittleEndian.Uint16(view.rootOffsets[(rank+1)*2:]))
		if start > end || end > rootKeyBytes {
			return SegmentedTabletRouterView{},
				segmentedTabletRouterCorrupt("root fence offsets")
		}
	}
	return view, nil
}

func OpenSegmentedTabletRouter(
	root, locator, anchorPages []byte,
) (SegmentedTabletRouterView, error) {
	view, err := parseSegmentedTabletRouterRootHeader(root)
	if err != nil {
		return SegmentedTabletRouterView{}, err
	}
	pageCount := int(view.pageCount)
	if len(locator) != SegmentedTabletRouterLocatorBytes ||
		binary.LittleEndian.Uint32(root[36:40]) != PageChecksum(locator) ||
		len(anchorPages) != pageCount*SegmentedTabletRouterAnchorPageBytes {
		return SegmentedTabletRouterView{},
			segmentedTabletRouterCorrupt("root identity, binding, geometry, or checksum")
	}
	view.locator = locator
	var seenPages uint16
	for rank := range pageCount {
		pageID := view.rootRanks[rank]
		if int(pageID) >= pageCount ||
			seenPages&(uint16(1)<<pageID) != 0 {
			return SegmentedTabletRouterView{},
				segmentedTabletRouterCorrupt("root page permutation")
		}
		seenPages |= uint16(1) << pageID
		ref, ok := view.anchorRef(pageID)
		if !ok {
			return SegmentedTabletRouterView{},
				segmentedTabletRouterCorrupt("root anchor ref")
		}
		image := anchorPages[int(pageID)*SegmentedTabletRouterAnchorPageBytes : (int(pageID)+1)*SegmentedTabletRouterAnchorPageBytes]
		page, err := segmentedTabletRouterOpenAnchor(
			image, view, pageID, ref,
		)
		if err != nil {
			return SegmentedTabletRouterView{}, err
		}
		view.pages[pageID] = page
		if rank == 0 {
			fence := page.fenceAt(0)
			if fence.length() != 0 || view.rootFence(rank).length() != 0 {
				return SegmentedTabletRouterView{},
					segmentedTabletRouterCorrupt("non-empty first floor")
			}
		} else if segmentedTabletRouterCompareFences(
			view.rootFence(rank), page.fenceAt(0),
		) != 0 || segmentedTabletRouterCompareFences(
			view.rootFence(rank-1), view.rootFence(rank),
		) >= 0 {
			return SegmentedTabletRouterView{},
				segmentedTabletRouterCorrupt("root lexical floors")
		}
	}
	for pageID := range SegmentedTabletRouterMaxPages {
		start := pageID * segmentedTabletRouterRootRefBytes
		if seenPages&(uint16(1)<<pageID) == 0 &&
			!allZero(view.rootRefs[start:start+
				segmentedTabletRouterRootRefBytes]) {
			return SegmentedTabletRouterView{},
				segmentedTabletRouterCorrupt("unranked anchor ref")
		}
	}
	if err := view.validateLocator(); err != nil {
		return SegmentedTabletRouterView{}, err
	}
	return view, nil
}

func (v *SegmentedTabletRouterView) validateLocator() error {
	live := 0
	for localID := range TabletLocalIdentityLocalCount {
		code := binary.LittleEndian.Uint16(v.locator[localID*2:])
		if code == segmentedTabletRouterEmpty {
			continue
		}
		pageID, slot := uint8(code>>8), uint8(code)
		if pageID >= SegmentedTabletRouterMaxPages ||
			len(v.pages[pageID].image) == 0 ||
			binary.LittleEndian.Uint16(
				v.pages[pageID].localIDs[int(slot)*2:],
			) != uint16(localID) {
			return segmentedTabletRouterCorrupt("locator binding")
		}
		live++
	}
	rows := 0
	for pageID := range SegmentedTabletRouterMaxPages {
		page := &v.pages[pageID]
		if len(page.image) == 0 {
			continue
		}
		rows += int(page.count)
		for rank := 0; rank < int(page.count); rank++ {
			slot := page.ranks[rank]
			localID := binary.LittleEndian.Uint16(page.localIDs[int(slot)*2:])
			if localID >= TabletLocalIdentityLocalCount ||
				binary.LittleEndian.Uint16(v.locator[int(localID)*2:]) !=
					uint16(pageID<<8|int(slot)) {
				return segmentedTabletRouterCorrupt("row locator inverse")
			}
		}
	}
	if rows != live {
		return segmentedTabletRouterCorrupt("locator cardinality")
	}
	return nil
}

func segmentedTabletRouterOpenAnchor(
	image []byte,
	root SegmentedTabletRouterView,
	pageID uint8,
	ref PageRef,
) (segmentedTabletRouterAnchorView, error) {
	var view segmentedTabletRouterAnchorView
	if len(image) != SegmentedTabletRouterAnchorPageBytes {
		return view, segmentedTabletRouterCorrupt("anchor extent")
	}
	header, payload, err := OpenPage(image)
	if err != nil {
		return view, segmentedTabletRouterCorrupt("anchor common envelope")
	}
	return segmentedTabletRouterOpenAnchorPayload(header, payload, image, root, pageID, ref)
}

func segmentedTabletRouterOpenAnchorPayload(
	header PageHeader,
	payload, image []byte,
	root SegmentedTabletRouterView,
	pageID uint8,
	ref PageRef,
) (segmentedTabletRouterAnchorView, error) {
	var view segmentedTabletRouterAnchorView
	logicalID, ok := SegmentedTabletRouterAnchorLogicalID(
		root.tabletID, pageID,
	)
	if !ok ||
		header.StoreID != root.storeID ||
		header.Generation != ref.Generation ||
		header.LogicalID != logicalID ||
		header.PageSize != SegmentedTabletRouterAnchorPageBytes ||
		header.PayloadLength != segmentedTabletRouterAnchorPayloadBytes ||
		header.Kind != PagePrimaryAnchor ||
		len(payload) != segmentedTabletRouterAnchorPayloadBytes {
		return view, segmentedTabletRouterCorrupt(
			"anchor header, identity, or checksum",
		)
	}
	count := int(binary.LittleEndian.Uint16(payload[0:2]))
	keyBytes := int(binary.LittleEndian.Uint16(payload[2:4]))
	common := int(payload[4])
	headBytes := int(payload[5])
	if count == 0 || count > SegmentedTabletRouterRowsPerPage ||
		keyBytes < common || keyBytes > segmentedTabletRouterAnchorKeyCapacity ||
		headBytes != 0 && headBytes != 1 &&
			headBytes != 2 && headBytes != 4 ||
		!allZero(payload[6:segmentedTabletRouterAnchorPayloadHeaderBytes]) {
		return view, segmentedTabletRouterCorrupt("anchor geometry")
	}
	const (
		ranksAt    = segmentedTabletRouterAnchorRanksAt - PageHeaderSize
		localIDsAt = segmentedTabletRouterAnchorLocalIDsAt - PageHeaderSize
		handlesAt  = segmentedTabletRouterAnchorHandlesAt - PageHeaderSize
		offsetsAt  = segmentedTabletRouterAnchorOffsetsAt - PageHeaderSize
		keysAt     = segmentedTabletRouterAnchorKeysAt - PageHeaderSize
	)
	view = segmentedTabletRouterAnchorView{
		image:    image,
		ranks:    payload[ranksAt:localIDsAt],
		localIDs: payload[localIDsAt:handlesAt],
		handles:  payload[handlesAt:offsetsAt],
		offsets:  payload[offsetsAt:keysAt],
		keys:     payload[keysAt : keysAt+keyBytes],
		tabletID: root.tabletID,
		// The common header is bound to ref.Generation (the page's physical
		// birth). Child visibility is selected by the snapshot root.
		generation: root.generation,
		pageID:     pageID,
		count:      uint16(count),
		common:     uint8(common),
		headBytes:  uint8(headBytes),
		leafKind:   root.leafKind,
	}
	dataBytes := int(binary.LittleEndian.Uint16(view.offsets[count*2:]))
	headExtra := 0
	if headBytes != 0 {
		headExtra = count*headBytes + SegmentedTabletRouterRowsPerPage/8
	}
	if dataBytes < common || dataBytes+headExtra != keyBytes {
		return segmentedTabletRouterAnchorView{},
			segmentedTabletRouterCorrupt("anchor terminal offset")
	}
	keyRegion := view.keys
	if headBytes != 0 {
		view.heads = keyRegion[dataBytes : dataBytes+count*headBytes]
		view.headValid = keyRegion[dataBytes+count*headBytes:]
	}
	view.keys = keyRegion[:dataBytes]
	if !allZero(view.ranks[count:]) ||
		!allZero(view.offsets[(count+1)*2:]) ||
		!allZero(payload[keysAt+keyBytes:]) {
		return segmentedTabletRouterAnchorView{},
			segmentedTabletRouterCorrupt("anchor non-canonical padding")
	}
	var seen [4]uint64
	var previous segmentedTabletRouterFence
	var restart segmentedTabletRouterFence
	expectedCommon := -1
	for rank := range count {
		slot := view.ranks[rank]
		word, bit := slot>>6, uint64(1)<<(slot&63)
		if seen[word]&bit != 0 {
			return segmentedTabletRouterAnchorView{},
				segmentedTabletRouterCorrupt("duplicate row slot")
		}
		seen[word] |= bit
		localID := binary.LittleEndian.Uint16(view.localIDs[int(slot)*2:])
		if localID >= TabletLocalIdentityLocalCount {
			return segmentedTabletRouterAnchorView{},
				segmentedTabletRouterCorrupt("row LocalID")
		}
		bucket, _ := MakeTabletLocalIdentityBucket(
			root.tabletID, uint32(localID),
		)
		if _, _, ok := view.handleAt(slot, BucketID(bucket)); !ok {
			return segmentedTabletRouterAnchorView{},
				segmentedTabletRouterCorrupt("leaf handle")
		}
		fence, ok := view.fenceAtChecked(rank)
		if !ok || rank == 0 && pageID == root.rootRanks[0] &&
			fence.length() != 0 ||
			rank != 0 && segmentedTabletRouterCompareFences(
				previous, fence,
			) >= 0 {
			return segmentedTabletRouterAnchorView{},
				segmentedTabletRouterCorrupt("anchor fences")
		}
		if rank == 0 {
			expectedCommon = fence.length()
		} else {
			expectedCommon = min(
				expectedCommon,
				segmentedTabletRouterFencePrefix(
					view.fenceAt(0), fence,
				),
			)
		}
		start := int(binary.LittleEndian.Uint16(view.offsets[rank*2:]))
		if rank%segmentedTabletRouterRestart == 0 {
			restart = fence
			if view.keys[start] != 0 {
				return segmentedTabletRouterAnchorView{},
					segmentedTabletRouterCorrupt("restart sharing")
			}
		} else {
			wantShared := segmentedTabletRouterFencePrefix(
				restart, fence,
			) - common
			if wantShared < 0 || int(view.keys[start]) != wantShared {
				return segmentedTabletRouterAnchorView{},
					segmentedTabletRouterCorrupt("non-canonical sharing")
			}
		}
		previous = fence
	}
	if expectedCommon != common {
		return segmentedTabletRouterAnchorView{},
			segmentedTabletRouterCorrupt("non-canonical common prefix")
	}
	expectedHeadBytes := 0
	for _, candidate := range [...]int{4, 2, 1} {
		if dataBytes+count*candidate+
			SegmentedTabletRouterRowsPerPage/8 <=
			segmentedTabletRouterAnchorKeyCapacity {
			expectedHeadBytes = candidate
			break
		}
	}
	if expectedHeadBytes != headBytes {
		return segmentedTabletRouterAnchorView{},
			segmentedTabletRouterCorrupt("non-canonical head accelerator")
	}
	for rank := 0; rank < count && headBytes != 0; rank++ {
		fence := view.fenceAt(rank)
		valid := fence.length()-common >= headBytes
		bit := view.headValid[rank>>3]&(byte(1)<<uint(rank&7)) != 0
		if valid != bit {
			return segmentedTabletRouterAnchorView{},
				segmentedTabletRouterCorrupt("anchor head validity")
		}
		if valid {
			for at := range headBytes {
				if view.heads[rank*headBytes+at] != fence.at(common+at) {
					return segmentedTabletRouterAnchorView{},
						segmentedTabletRouterCorrupt("anchor head value")
				}
			}
		} else if !allZero(
			view.heads[rank*headBytes : (rank+1)*headBytes],
		) {
			return segmentedTabletRouterAnchorView{},
				segmentedTabletRouterCorrupt("anchor short head")
		}
	}
	for slot := range SegmentedTabletRouterRowsPerPage {
		word, bit := uint8(slot)>>6, uint64(1)<<(uint8(slot)&63)
		localID := binary.LittleEndian.Uint16(view.localIDs[slot*2:])
		handle := view.handles[slot*SegmentedTabletRouterHandleBytes : (slot+1)*SegmentedTabletRouterHandleBytes]
		if seen[word]&bit == 0 &&
			(localID != segmentedTabletRouterEmpty || !allZero(handle)) {
			return segmentedTabletRouterAnchorView{},
				segmentedTabletRouterCorrupt("unused row state")
		}
	}
	return view, nil
}

// segmentedTabletRouterAdmittedAnchor reconstructs the fixed slices and
// scalars of an anchor whose complete structure was already checked by cache
// admission. It deliberately performs no bounds or checksum work.
func segmentedTabletRouterAdmittedAnchor(
	image []byte,
	root SegmentedTabletRouterView,
	pageID uint8,
) segmentedTabletRouterAnchorView {
	payload := image[PageHeaderSize:segmentedTabletRouterAnchorTrailerAt]
	count := int(binary.LittleEndian.Uint16(payload[0:2]))
	keyBytes := int(binary.LittleEndian.Uint16(payload[2:4]))
	headBytes := int(payload[5])
	view := segmentedTabletRouterAnchorView{
		image:      image,
		ranks:      image[segmentedTabletRouterAnchorRanksAt:segmentedTabletRouterAnchorLocalIDsAt],
		localIDs:   image[segmentedTabletRouterAnchorLocalIDsAt:segmentedTabletRouterAnchorHandlesAt],
		handles:    image[segmentedTabletRouterAnchorHandlesAt:segmentedTabletRouterAnchorOffsetsAt],
		offsets:    image[segmentedTabletRouterAnchorOffsetsAt:segmentedTabletRouterAnchorKeysAt],
		keys:       image[segmentedTabletRouterAnchorKeysAt : segmentedTabletRouterAnchorKeysAt+keyBytes],
		tabletID:   root.tabletID,
		generation: root.generation,
		pageID:     pageID,
		count:      uint16(count),
		common:     payload[4],
		headBytes:  uint8(headBytes),
		leafKind:   root.leafKind,
	}
	dataBytes := int(binary.LittleEndian.Uint16(view.offsets[count*2:]))
	if headBytes != 0 {
		view.heads = view.keys[dataBytes : dataBytes+count*headBytes]
		view.headValid = view.keys[dataBytes+count*headBytes:]
	}
	view.keys = view.keys[:dataBytes]
	return view
}

// Route hashes once and completes the resident root + anchor-page route.
