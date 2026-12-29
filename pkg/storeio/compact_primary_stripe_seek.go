package storeio

import "bytes"

func (v *CompactPrimaryStripeView) binarySearchKey(key []byte, requireExact bool) (int, bool) {
	return v.binarySearchKeyFrom(key, 0, requireExact)
}

func (v *CompactPrimaryStripeView) binarySearchKeyFrom(key []byte, minRank int, requireExact bool) (int, bool) {
	var scratch [CommonPrimaryLeafMaxKeyBytes]byte
	lo, hi := minRank, v.rows
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		candidate, ok := v.key.appendValue(scratch[:0], mid)
		if !ok {
			if requireExact {
				return 0, false
			}
			hi = mid
			continue
		}
		if bytes.Compare(candidate, key) < 0 {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	if !requireExact {
		return lo, false
	}
	if lo == v.rows {
		return 0, false
	}
	candidate, ok := v.key.appendValue(scratch[:0], lo)
	return lo, ok && bytes.Equal(candidate, key)
}

func (v *CompactPrimaryStripeView) FirstRankFrom(key []byte) int {
	if v == nil {
		return 0
	}
	if v.key.kind == compactStreamFront {
		rank, _ := v.frontLowerBoundFast(key, nil)
		return max(0, rank)
	}
	lo, _ := v.binarySearchKey(key, false)
	return lo
}

// SeekKey returns the rank that key has among the rows, or would have, and
// whether it is there.
func (v *CompactPrimaryStripeView) SeekKey(key []byte) (rank int, found bool) {
	if v != nil && v.key.kind == compactStreamFront {
		rank, found = v.frontLowerBoundFast(key, nil)
		return max(0, rank), found
	}
	if rank, found = v.FindKey(key); !found {
		rank = v.FirstRankFrom(key)
	}
	return rank, found
}

func (v *CompactPrimaryStripeView) FindKey(key []byte) (int, bool) {
	if v == nil || len(key) == 0 || v.rows == 0 {
		return 0, false
	}
	if v.bloom != nil && !v.bloom.MayContainKey(key) {
		return 0, false
	}
	switch v.key.kind {
	case compactStreamPrefixInt:
		return v.key.findPrefixInteger(key)
	case compactStreamFront:
		rank, exact := v.frontLowerBoundFast(key, nil)
		return max(0, rank), exact
	case compactStreamAlphabet:
		return v.findAlphabetKey(key)
	case compactStreamDelta, compactStreamDeltaPack:
		return v.findRestartKey(key)
	}
	return v.binarySearchKey(key, true)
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
	numBlocks := (v.rows + compactStreamRestart - 1) / compactStreamRestart
	var scratch [CommonPrimaryLeafMaxKeyBytes]byte
	loBlock, hiBlock := 0, numBlocks
	for loBlock < hiBlock {
		midBlock := int(uint(loBlock+hiBlock) >> 1)
		row := midBlock * compactStreamRestart
		candidate, ok := v.key.appendValue(scratch[:0], row)
		if !ok {
			return 0, false
		}
		cmp := bytes.Compare(candidate, key)
		if cmp == 0 {
			return row, true
		}
		if cmp < 0 {
			loBlock = midBlock + 1
		} else {
			hiBlock = midBlock
		}
	}
	if loBlock == 0 {
		return 0, false
	}
	rowStart := (loBlock - 1) * compactStreamRestart
	rowEnd := min(rowStart+compactStreamRestart, v.rows)
	if rowStart+1 >= rowEnd {
		return 0, false
	}
	state := compactStreamSequentialState{next: -1}
	state.seek(&v.key, rowStart+1)
	for row := rowStart + 1; row < rowEnd; row++ {
		candidate, ok := state.appendValue(scratch[:0], &v.key, row)
		if !ok {
			return 0, false
		}
		cmp := bytes.Compare(candidate, key)
		if cmp == 0 {
			return row, true
		}
		if cmp > 0 {
			return 0, false
		}
	}
	return 0, false
}
