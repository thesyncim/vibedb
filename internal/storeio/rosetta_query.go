package storeio

import (
	"math"
	"math/bits"
)

func (lv *rosettaLevelView) mayContain(prefix uint64) bool {
	h1, h2 := rosettaHashPair(prefix, lv.shift)
	bm := lv.bits
	bc := lv.bitCount
	for h := uint8(0); h < lv.hashes; h++ {
		pos := rosettaBitIndex(h1+uint64(h)*h2, bc)
		if (bm[pos>>3] & (1 << (uint(pos) & 7))) == 0 {
			return false
		}
	}
	return true
}

// MayExist reports whether uint64 key may exist in the filter (0% false
// negatives, 0.00 allocs/run warm).
func (v *RosettaFilterView) MayExist(key uint64) bool {
	if v == nil || !v.verified || v.keyCount == 0 {
		return false
	}
	if key < v.minKey || key > v.maxKey {
		return false
	}
	if v.keyCount == 1 {
		return true
	}
	if key == v.minKey || key == v.maxKey {
		return true
	}
	for i := 0; i < v.activeCount; i++ {
		s := v.active[i]
		if !v.levels[s].mayContain(key >> s) {
			return false
		}
	}
	return true
}

// MayExistInt64 reports whether signed int64 key may exist in the filter.
func (v *RosettaFilterView) MayExistInt64(key int64) bool {
	return v.MayExist(RosettaOrderKeyInt64(key))
}

// doubt reports whether the dyadic interval [start, start + 2^shift - 1] may
// contain a real key, checking the exact level (if present) and splitting down
// through lower active levels when a Bloom filter hits.
func (v *RosettaFilterView) doubt(start uint64, shift int, depth int) bool {
	if v.levelMask&(uint64(1)<<uint(shift)) != 0 {
		if !v.levels[shift].mayContain(start >> uint(shift)) {
			return false
		}
	}
	if shift == 0 || depth >= rosettaMaxDoubtDepth {
		return true
	}
	lowerMask := v.levelMask & ((uint64(1) << uint(shift)) - 1)
	if lowerMask == 0 {
		return true
	}
	nextShift := 63 - bits.LeadingZeros64(lowerMask)
	if nextShift == shift-1 {
		half := uint64(1) << uint(nextShift)
		if v.doubt(start, nextShift, depth+1) {
			return true
		}
		return v.doubt(start+half, nextShift, depth+1)
	}
	gap := shift - nextShift
	if gap > 2 {
		return true
	}
	step := uint64(1) << uint(nextShift)
	children := 1 << uint(gap)
	for c := 0; c < children; c++ {
		if v.doubt(start+uint64(c)*step, nextShift, depth+1) {
			return true
		}
	}
	return false
}

// RangeMayExist reports whether any uint64 key in [lo, hi] may exist in the
// filter (0% false negatives, 0.00 allocs/run warm).
func (v *RosettaFilterView) RangeMayExist(lo, hi uint64) bool {
	if v == nil || !v.verified || v.keyCount == 0 || lo > hi {
		return false
	}
	if hi < v.minKey || lo > v.maxKey {
		return false
	}
	if lo <= v.minKey || hi >= v.maxKey {
		return true
	}
	if v.activeCount == 0 {
		return true
	}
	// First check every active level where [lo, hi] spans at most 4 buckets.
	// Any level where all covered prefixes miss proves the entire range empty
	// without touching lower levels.
	for i := v.activeCount - 1; i >= 0; i-- {
		s := v.active[i]
		pLo := lo >> s
		pHi := hi >> s
		span := pHi - pLo
		if span == 0 {
			if !v.levels[s].mayContain(pLo) {
				return false
			}
			continue
		}
		if span <= 7 {
			any := false
			for p := pLo; ; p++ {
				if v.levels[s].mayContain(p) {
					any = true
					break
				}
				if p == pHi {
					break
				}
			}
			if !any {
				return false
			}
		}
	}

	// Decompose [lo, hi] into maximal aligned dyadic intervals and refine
	// hits through lower active levels.
	cur := lo
	for cur <= hi {
		tz := bits.TrailingZeros64(cur)
		if tz > 63 {
			tz = 63
		}
		rem := hi - cur
		var fit int
		if rem == math.MaxUint64 {
			fit = 63
		} else if (rem & (rem + 1)) == 0 {
			fit = bits.Len64(rem)
		} else {
			fit = bits.Len64(rem) - 1
		}
		if fit > 63 {
			fit = 63
		}
		s := tz
		if fit < s {
			s = fit
		}
		if v.doubt(cur, s, 0) {
			return true
		}
		step := uint64(1) << uint(s)
		if cur > math.MaxUint64-step {
			break
		}
		cur += step
	}
	return false
}

// RangeMayExistInt64 reports whether any signed int64 key in [lo, hi] may exist.
func (v *RosettaFilterView) RangeMayExistInt64(lo, hi int64) bool {
	if lo > hi {
		return false
	}
	return v.RangeMayExist(RosettaOrderKeyInt64(lo), RosettaOrderKeyInt64(hi))
}
