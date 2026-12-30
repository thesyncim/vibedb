package storeio

func (v *CompactPrimaryStripeView) binarySearchKey(key []byte, requireExact bool) (int, bool) {
	return v.binarySearchKeyFrom(key, 0, requireExact)
}

func (v *CompactPrimaryStripeView) binarySearchKeyFrom(key []byte, minRank int, requireExact bool) (int, bool) {
	k := v.cpKeyIndex()
	return k.BinarySearchKey(key, minRank, requireExact)
}

func (v *CompactPrimaryStripeView) FirstRankFrom(key []byte) int {
	if v == nil {
		return 0
	}
	k := v.cpKeyIndex()
	return k.FirstRankFrom(key)
}

// SeekKey returns the rank that key has among the rows, or would have, and
// whether it is there.
func (v *CompactPrimaryStripeView) SeekKey(key []byte) (rank int, found bool) {
	if v == nil {
		return 0, false
	}
	k := v.cpKeyIndex()
	return k.SeekKey(key)
}

func (v *CompactPrimaryStripeView) FindKey(key []byte) (int, bool) {
	if v == nil {
		return 0, false
	}
	k := v.cpKeyIndex()
	return k.FindKey(key)
}

func (v *CompactPrimaryStripeView) frontLowerBound(key []byte) (int, bool) {
	return v.frontLowerBoundFast(key, nil)
}

func (v *CompactPrimaryStripeView) findAlphabetKey(key []byte) (int, bool) {
	if rank, found, handled := v.findAlphabetKeyFast(key, nil); handled {
		return rank, found
	}
	return v.findRestartKey(key)
}

func (v *CompactPrimaryStripeView) findRestartKey(key []byte) (int, bool) {
	k := v.cpKeyIndex()
	return k.FindRestartKey(key)
}
