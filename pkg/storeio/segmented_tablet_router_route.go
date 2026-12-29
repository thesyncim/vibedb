package storeio

import (
	"bytes"
	"encoding/binary"
)

func (v *SegmentedTabletRouterView) Route(
	seed [16]byte, key []byte,
) SegmentedTabletRouterRoute {
	return v.RouteHashed(KeyHashBytes(seed, key), key)
}

func (v *SegmentedTabletRouterView) locateKey(key []byte) (pageRank, pageID uint8, rowRank int) {
	pageRank = uint8(v.rootUpperBound(key) - 1)
	pageID = v.rootRanks[pageRank]
	return pageRank, pageID, v.pages[pageID].upperBound(key) - 1
}

func (v *SegmentedTabletRouterView) anchorSlotMatches(pageID, slot uint8, localID uint16) bool {
	return pageID < SegmentedTabletRouterMaxPages &&
		len(v.pages[pageID].image) != 0 &&
		binary.LittleEndian.Uint16(v.pages[pageID].localIDs[int(slot)*2:]) == localID
}

// RouteHashed reuses a caller-owned hash. The route is allocation-free.
func (v *SegmentedTabletRouterView) RouteHashed(hash uint64, key []byte) SegmentedTabletRouterRoute {
	if v == nil || len(v.root) == 0 {
		return SegmentedTabletRouterRoute{Hash: hash}
	}
	_, pageID, rowRank := v.locateKey(key)
	return v.pages[pageID].routeAt(rowRank, hash)
}

// ResolveBucketID is the posting-driven route through the exact 8 KiB dense
// locator. It performs no lexical comparisons.
func (v *SegmentedTabletRouterView) ResolveBucketID(bucket BucketID) (PageRef, BucketZone, bool) {
	if v == nil || uint32(bucket) >= PrimaryBucketIDLimit ||
		uint32(bucket)>>TabletLocalIdentityLocalBits != v.tabletID {
		return PageRef{}, BucketZone{}, false
	}
	localID := uint16(uint32(bucket) & (TabletLocalIdentityLocalCount - 1))
	code := binary.LittleEndian.Uint16(v.locator[int(localID)*2:])
	if code == segmentedTabletRouterEmpty {
		return PageRef{}, BucketZone{}, false
	}
	pageID, slot := uint8(code>>8), uint8(code)
	if !v.anchorSlotMatches(pageID, slot, localID) {
		return PageRef{}, BucketZone{}, false
	}
	return v.pages[pageID].handleAt(slot, bucket)
}

// LowerBound returns the leaf interval that can contain target. Next walks
// anchor lexical ranks and then the root's page-rank permutation.
func (v *SegmentedTabletRouterView) LowerBound(target []byte) SegmentedTabletRouterCursor {
	if v == nil || len(v.root) == 0 {
		return SegmentedTabletRouterCursor{}
	}
	pageRank, _, rowRank := v.locateKey(target)
	return SegmentedTabletRouterCursor{
		view: v, pageRank: pageRank, rowRank: uint16(rowRank), valid: true,
	}
}

func (c *SegmentedTabletRouterCursor) Route(
	hash uint64,
) (SegmentedTabletRouterRoute, bool) {
	if c == nil || !c.valid {
		return SegmentedTabletRouterRoute{}, false
	}
	pageID := c.view.rootRanks[c.pageRank]
	return c.view.pages[pageID].routeAt(int(c.rowRank), hash), true
}

func (c *SegmentedTabletRouterCursor) Next() bool {
	if c == nil || !c.valid {
		return false
	}
	pageID := c.view.rootRanks[c.pageRank]
	if int(c.rowRank)+1 < int(c.view.pages[pageID].count) {
		c.rowRank++
		return true
	}
	if int(c.pageRank)+1 >= int(c.view.pageCount) {
		c.valid = false
		return false
	}
	c.pageRank++
	c.rowRank = 0
	return true
}

func segmentedTabletRouterRootUpperBound(rootOffsets, rootKeys []byte, pageCount uint8, key []byte) int {
	low, high := 1, int(pageCount)
	for low < high {
		mid := int(uint(low+high) >> 1)
		fence := segmentedTabletRouterRootFence(rootOffsets, rootKeys, mid).a
		if bytes.Compare(fence, key) <= 0 {
			low = mid + 1
		} else {
			high = mid
		}
	}
	return low
}

func segmentedTabletRouterRootFence(rootOffsets, rootKeys []byte, rank int) segmentedTabletRouterFence {
	start := int(binary.LittleEndian.Uint16(rootOffsets[rank*2:]))
	end := int(binary.LittleEndian.Uint16(rootOffsets[(rank+1)*2:]))
	return segmentedTabletRouterFence{a: rootKeys[start:end]}
}

func (v *SegmentedTabletRouterView) rootUpperBound(key []byte) int {
	return segmentedTabletRouterRootUpperBound(v.rootOffsets, v.rootKeys, v.pageCount, key)
}

func (v *SegmentedTabletRouterView) rootFence(rank int) segmentedTabletRouterFence {
	return segmentedTabletRouterRootFence(v.rootOffsets, v.rootKeys, rank)
}

func (p *segmentedTabletRouterAnchorView) upperBound(key []byte) int {
	if p.common != 0 {
		common := p.keys[:p.common]
		compared := min(len(common), len(key))
		if order := bytes.Compare(common[:compared], key[:compared]); order != 0 {
			if order > 0 {
				return 1
			}
			return int(p.count)
		}
		if compared != len(common) {
			return 1
		}
		key = key[compared:]
	}
	var want uint32
	headBytes := int(p.headBytes)
	useHead := headBytes > 0 && len(key) >= headBytes
	if useHead {
		switch headBytes {
		case 4:
			want = binary.BigEndian.Uint32(key)
		case 2:
			want = uint32(binary.BigEndian.Uint16(key))
		case 1:
			want = uint32(key[0])
		default:
			useHead = false
		}
	}
	heads, headValid := p.heads, p.headValid
	low, high := 1, int(p.count)
	for low < high {
		mid := int(uint(low+high) >> 1)
		if useHead && headValid[mid>>3]&(byte(1)<<uint(mid&7)) != 0 {
			var got uint32
			switch headBytes {
			case 4:
				got = binary.BigEndian.Uint32(heads[mid*4:])
			case 2:
				got = uint32(binary.BigEndian.Uint16(heads[mid*2:]))
			default:
				got = uint32(heads[mid])
			}
			if got < want {
				low = mid + 1
				continue
			}
			if got > want {
				high = mid
				continue
			}
		}
		restartPrefix, suffix := p.fenceSuffixAdmitted(mid)
		if segmentedTabletRouterCompareFenceSuffixKey(restartPrefix, suffix, key) <= 0 {
			low = mid + 1
		} else {
			high = mid
		}
	}
	return low
}

func (p *segmentedTabletRouterAnchorView) fenceSuffixAdmitted(
	rank int,
) (restartPrefix, suffix []byte) {
	offsets := p.offsets
	keys := p.keys
	start := int(binary.LittleEndian.Uint16(offsets[rank*2:]))
	end := int(binary.LittleEndian.Uint16(offsets[(rank+1)*2:]))
	suffix = keys[start+1 : end]
	if rem := rank & (segmentedTabletRouterRestart - 1); rem != 0 {
		shared := int(keys[start])
		restartRank := rank - rem
		restartStart := int(binary.LittleEndian.Uint16(offsets[restartRank*2:]))
		restartPrefix = keys[restartStart+1 : restartStart+1+shared]
	}
	return restartPrefix, suffix
}

func (p *segmentedTabletRouterAnchorView) fenceAt(
	rank int,
) segmentedTabletRouterFence {
	fence, _ := p.fenceAtChecked(rank)
	return fence
}

func (p *segmentedTabletRouterAnchorView) fenceAtChecked(
	rank int,
) (segmentedTabletRouterFence, bool) {
	if rank < 0 || rank >= int(p.count) || len(p.keys) < int(p.common) {
		return segmentedTabletRouterFence{}, false
	}
	start := int(binary.LittleEndian.Uint16(p.offsets[rank*2:]))
	end := int(binary.LittleEndian.Uint16(p.offsets[(rank+1)*2:]))
	if start < int(p.common) || start > end || end > len(p.keys) ||
		end-start < 1 {
		return segmentedTabletRouterFence{}, false
	}
	shared := int(p.keys[start])
	var restart []byte
	if rank%segmentedTabletRouterRestart != 0 {
		restartRank := rank - rank%segmentedTabletRouterRestart
		restartStart := int(binary.LittleEndian.Uint16(
			p.offsets[restartRank*2:],
		))
		restartEnd := int(binary.LittleEndian.Uint16(
			p.offsets[(restartRank+1)*2:],
		))
		if restartStart < int(p.common) || restartEnd-restartStart < 1 ||
			restartEnd > len(p.keys) || p.keys[restartStart] != 0 ||
			restartStart > restartEnd {
			return segmentedTabletRouterFence{}, false
		}
		restart = p.keys[restartStart+1 : restartEnd]
		if shared > len(restart) {
			return segmentedTabletRouterFence{}, false
		}
	} else if shared != 0 {
		return segmentedTabletRouterFence{}, false
	}
	return segmentedTabletRouterFence{
		a: p.keys[:p.common],
		b: restart[:shared],
		c: p.keys[start+1 : end],
	}, true
}

func (p *segmentedTabletRouterAnchorView) routeAt(
	rank int, hash uint64,
) SegmentedTabletRouterRoute {
	slot := p.ranks[rank]
	localID := binary.LittleEndian.Uint16(p.localIDs[int(slot)*2:])
	bucket, _ := MakeTabletLocalIdentityBucket(
		p.tabletID, uint32(localID),
	)
	ref, zone, _ := p.handleAt(slot, BucketID(bucket))
	return SegmentedTabletRouterRoute{
		Bucket: BucketID(bucket), Hash: hash, PageID: p.pageID,
		RowSlot: slot, Ref: ref, Zone: zone,
	}
}

func (p *segmentedTabletRouterAnchorView) handleAt(
	slot uint8, bucket BucketID,
) (PageRef, BucketZone, bool) {
	start := int(slot) * SegmentedTabletRouterHandleBytes
	src := p.handles[start : start+SegmentedTabletRouterHandleBytes]
	offsetUnits := segmentedTabletRouterGetUint48(src)
	generation := segmentedTabletRouterGetUint48(src[6:])
	length := uint32(binary.LittleEndian.Uint16(src[12:14])) + 1
	var zone BucketZone
	copy(zone[:], src[14:18])
	logicalID, ok := SegmentedTabletRouterLeafLogicalID(bucket)
	if !ok || p.leafKind != PagePrimaryLeaf ||
		offsetUnits == 0 || generation == 0 || generation > p.generation {
		return PageRef{}, BucketZone{}, false
	}
	return PageRef{
		Offset: offsetUnits << 3, LogicalID: logicalID,
		Generation: generation, Length: length, Kind: PagePrimaryLeaf,
	}, zone, true
}

func segmentedTabletRouterDecodeAnchorRef(
	rootRefs []byte, storeID [16]byte, tabletID uint32, generation uint64,
	anchorKind, leafKind PageKind, pageID uint8,
) (PageRef, bool) {
	if pageID >= SegmentedTabletRouterMaxPages {
		return PageRef{}, false
	}
	start := int(pageID) * segmentedTabletRouterRootRefBytes
	src := rootRefs[start : start+segmentedTabletRouterRootRefBytes]
	if allZero(src) {
		return PageRef{}, false
	}
	logicalID, ok := SegmentedTabletRouterAnchorLogicalID(tabletID, pageID)
	if !ok {
		return PageRef{}, false
	}
	ref := PageRef{
		Offset:     segmentedTabletRouterGetUint48(src) << 12,
		LogicalID:  logicalID,
		Generation: segmentedTabletRouterGetUint48(src[6:]),
		Length:     uint32(4096) << src[12],
		Kind:       anchorKind,
	}
	return ref, segmentedTabletRouterValidateAnchorRef(
		ref,
		SegmentedTabletRouterHeader{
			StoreID: storeID, TabletID: tabletID, Generation: generation,
			AnchorKind: anchorKind, LeafKind: leafKind,
		},
		pageID,
	) == nil
}

func (v *SegmentedTabletRouterView) anchorRef(pageID uint8) (PageRef, bool) {
	return segmentedTabletRouterDecodeAnchorRef(
		v.rootRefs, v.storeID, v.tabletID, v.generation,
		v.anchorKind, v.leafKind, pageID,
	)
}
