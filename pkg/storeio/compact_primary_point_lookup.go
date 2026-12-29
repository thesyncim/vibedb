package storeio

import (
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
	k := v.cpKeyIndex()
	var cpScratch *compactprimary.PointLookupScratch
	if sc != nil {
		cpScratch = &sc.lookup
	}
	return k.FindKeyPointScratch(key, cpScratch)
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
