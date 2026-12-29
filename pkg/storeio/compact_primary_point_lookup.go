package storeio

import (
	"bytes"

	"github.com/thesyncim/vibecodec/compactprimary"
)

func (v *CompactPrimaryStripeView) cpKeyIndex() compactprimary.KeyIndex {
	return compactprimary.KeyIndex{
		Key:  v.key.toCodec(),
		Rows: v.rows,
	}
}

func (v *CompactPrimaryStripeView) FindKeyPoint(key []byte) (int, bool) {
	return v.FindKeyPointScratch(key, nil)
}

func (v *CompactPrimaryStripeView) FindKeyPointScratch(key []byte, sc *CompactPointScratch) (int, bool) {
	if v == nil || v.rows == 0 {
		return 0, false
	}
	if v.bloom != nil && !v.bloom.MayContainKey(key) {
		return 0, false
	}
	k := v.cpKeyIndex()
	var cpScratch *compactprimary.PointLookupScratch
	if sc != nil {
		cpScratch = &sc.lookup
	}
	return k.FindKeyPointScratch(key, cpScratch)
}

func readFrontBlockHeadChecked(data []byte, block, minCursor, maxLen int) (head []byte, cursor int, ok bool) {
	return compactprimary.ReadFrontBlockHeadChecked(data, block, minCursor, maxLen)
}

func seekFrontBlock(data []byte, loBlock, hiBlock, minCursor, maxLen int, key []byte) (outBlock int, exact bool, ok bool) {
	for loBlock < hiBlock {
		midBlock := int(uint(loBlock+hiBlock) >> 1)
		head, _, ok := readFrontBlockHeadChecked(data, midBlock, minCursor, maxLen)
		if !ok {
			return 0, false, false
		}
		cmp := bytes.Compare(head, key)
		if cmp == 0 {
			return midBlock, true, true
		}
		if cmp < 0 {
			loBlock = midBlock + 1
		} else {
			hiBlock = midBlock
		}
	}
	return loBlock, false, true
}

func (v *CompactPrimaryStripeView) frontLowerBoundFast(key []byte, sc *CompactPointScratch) (int, bool) {
	k := v.cpKeyIndex()
	var cpScratch *compactprimary.PointLookupScratch
	if sc != nil {
		cpScratch = &sc.lookup
	}
	return k.FrontLowerBoundFast(key, cpScratch)
}

func (v *CompactPrimaryStripeView) findAlphabetKeyFast(key []byte, sc *CompactPointScratch) (rank int, found bool, handled bool) {
	k := v.cpKeyIndex()
	var cpScratch *compactprimary.PointLookupScratch
	if sc != nil {
		cpScratch = &sc.lookup
	}
	return k.FindAlphabetKeyFast(key, cpScratch)
}
