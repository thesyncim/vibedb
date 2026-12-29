package storeio

import (
	"bytes"
	"encoding/binary"
)

const (
	learnedStripeMaxSegments = 8
	learnedStripeMinRows     = 16
	learnedStripePrefixBytes = 32

	learnedFlagValid      uint8 = 1 << 0
	learnedFlagLongPrefix uint8 = 1 << 1
)

// learnedStripeSegment models a monotonic key sub-range using a linear
// projection from big-endian 8-byte key space (after stripping the stripe's
// common prefix) to row index. maxErr is computed exhaustively across every
// row in [rowStart, rowEnd), so the clamped prediction window is exact.
// Size: 16 bytes, zero Go pointers.
type learnedStripeSegment struct {
	keyStart uint64
	slope    float32
	rowStart uint16
	maxErr   uint16
}

// learnedStripeIndex is a compact, immutable, pointer-free piecewise-linear
// learned index (Mini-PGM) built over a CompactPrimaryStripeView's sorted keys.
// Size: 184 bytes (<= 192 bytes), zero Go pointers.
type learnedStripeIndex struct {
	segs      [learnedStripeMaxSegments]learnedStripeSegment
	prefix    [learnedStripePrefixBytes]byte
	minKey    uint64
	maxKey    uint64
	rows      uint16
	prefixOff uint16
	segCount  uint8
	flags     uint8
}

func (idx *learnedStripeIndex) valid() bool {
	return idx != nil && idx.flags&learnedFlagValid != 0 && idx.segCount > 0 && idx.rows > 0
}

// learnedProjectUint64 maps a uint64 key into the order-preserving projection domain.
func learnedProjectUint64(v uint64) uint64 {
	return v
}

// learnedProjectInt64 maps a signed int64 key into the order-preserving uint64 domain.
func learnedProjectInt64(v int64) uint64 {
	return uint64(v) ^ (uint64(1) << 63)
}

// learnedProjectKey returns an order-preserving big-endian uint64 projection
// of k starting at byte offset off, zero-padded on the right for short tails.
func learnedProjectKey(k []byte, off int) uint64 {
	if off >= len(k) {
		return 0
	}
	rem := k[off:]
	if len(rem) >= 8 {
		return binary.BigEndian.Uint64(rem)
	}
	var buf [8]byte
	copy(buf[:], rem)
	return binary.BigEndian.Uint64(buf[:])
}

func learnedCommonPrefixLen(a, b []byte) int {
	n := len(a)
	if len(b) < n {
		n = len(b)
	}
	i := 0
	for i+8 <= n && binary.BigEndian.Uint64(a[i:]) == binary.BigEndian.Uint64(b[i:]) {
		i += 8
	}
	for i < n && a[i] == b[i] {
		i++
	}
	return i
}

// learnedPredict returns a monotonically non-decreasing row prediction in
// [seg.rowStart, rowEnd-1] for projected key pk >= seg.keyStart.
func learnedPredict(seg learnedStripeSegment, rowEnd int, pk uint64) int {
	rowStart := int(seg.rowStart)
	last := rowEnd - 1
	if last <= rowStart || pk <= seg.keyStart || seg.slope <= 0 {
		return rowStart
	}
	delta := float64(pk-seg.keyStart) * float64(seg.slope)
	span := float64(last - rowStart)
	if delta >= span {
		return last
	}
	return rowStart + int(delta)
}

// learnedFitSegment fits a linear segment across keys[rowStart:rowEnd] and
// computes its exact worst-case error and row by checking every row.
func learnedFitSegment(keys []uint64, rowStart, rowEnd int) (seg learnedStripeSegment, worstRow int) {
	seg.rowStart = uint16(rowStart)
	keyStart := keys[rowStart]
	seg.keyStart = keyStart
	keyEnd := keys[rowEnd-1]
	last := rowEnd - 1
	span := float64(last - rowStart)
	var slope float64
	if last > rowStart && keyEnd > keyStart {
		seg.slope = float32(span / float64(keyEnd-keyStart))
		slope = float64(seg.slope)
	}
	maxErr := 0
	worstRow = rowStart
	for r := rowStart; r < rowEnd; r++ {
		pred := rowStart
		if pk := keys[r]; last > rowStart && pk > keyStart && slope > 0 {
			delta := float64(pk-keyStart) * slope
			if delta >= span {
				pred = last
			} else {
				pred = rowStart + int(delta)
			}
		}
		err := r - pred
		if err < 0 {
			err = -err
		}
		if err > maxErr {
			maxErr = err
			worstRow = r
		}
	}
	seg.maxErr = uint16(maxErr)
	return seg, worstRow
}

// learnedNearestStrictBoundary returns the closest index s in (rowStart, rowEnd)
// with keys[s-1] < keys[s], searching in direction dir (-1 left, +1 right).
// Returns -1 when none exists in that direction.
func learnedNearestStrictBoundary(keys []uint64, rowStart, rowEnd, target, dir int) int {
	if target <= rowStart {
		target = rowStart + 1
	}
	if target >= rowEnd {
		target = rowEnd - 1
	}
	if dir < 0 {
		for s := target; s > rowStart; s-- {
			if keys[s-1] < keys[s] {
				return s
			}
		}
		return -1
	}
	for s := target; s < rowEnd; s++ {
		if keys[s-1] < keys[s] {
			return s
		}
	}
	return -1
}

func learnedEvalSplit(
	keys []uint64,
	rowStart, rowEnd, split int,
	bestMax, bestSum *int,
	bestSplit *int,
	bestLeft, bestRight *learnedStripeSegment,
	bestLeftWorst, bestRightWorst *int,
) {
	if split <= rowStart || split >= rowEnd || keys[split-1] >= keys[split] {
		return
	}
	left, lw := learnedFitSegment(keys, rowStart, split)
	right, rw := learnedFitSegment(keys, split, rowEnd)
	lErr := int(left.maxErr)
	rErr := int(right.maxErr)
	curMax := lErr
	if rErr > curMax {
		curMax = rErr
	}
	curSum := lErr + rErr
	if *bestSplit < 0 || curMax < *bestMax || (curMax == *bestMax && curSum < *bestSum) {
		*bestSplit = split
		*bestMax = curMax
		*bestSum = curSum
		*bestLeft = left
		*bestRight = right
		*bestLeftWorst = lw
		*bestRightWorst = rw
	}
}

func learnedFindBestSplit(keys []uint64, rowStart, rowEnd, worstRow int) (int, learnedStripeSegment, learnedStripeSegment, int, int) {
	gapRow := rowStart + 1
	var maxGap uint64
	for r := rowStart + 1; r < rowEnd; r++ {
		if g := keys[r] - keys[r-1]; g > maxGap {
			maxGap = g
			gapRow = r
		}
	}
	n := rowEnd - rowStart
	anchors := [3]int{worstRow, gapRow, rowStart + n/2}
	var cands [6]int
	nCand := 0
	for _, a := range anchors {
		for _, dir := range [2]int{-1, 1} {
			s := learnedNearestStrictBoundary(keys, rowStart, rowEnd, a, dir)
			if s <= 0 {
				continue
			}
			dup := false
			for i := range nCand {
				if cands[i] == s {
					dup = true
					break
				}
			}
			if !dup {
				cands[nCand] = s
				nCand++
			}
		}
	}
	bestSplit := -1
	bestMax := n
	bestSum := n * 2
	var bestLeft, bestRight learnedStripeSegment
	var bestLW, bestRW int
	for i := range nCand {
		learnedEvalSplit(keys, rowStart, rowEnd, cands[i], &bestMax, &bestSum, &bestSplit, &bestLeft, &bestRight, &bestLW, &bestRW)
	}
	return bestSplit, bestLeft, bestRight, bestLW, bestRW
}

func learnedBuildFromKeys(idx *learnedStripeIndex, keys []uint64) {
	rows := len(keys)
	if rows == 0 {
		return
	}
	idx.rows = uint16(rows)
	idx.minKey = keys[0]
	idx.maxKey = keys[rows-1]
	seg0, worst0 := learnedFitSegment(keys, 0, rows)
	idx.segs[0] = seg0
	idx.segCount = 1
	var worstRows [learnedStripeMaxSegments]int
	worstRows[0] = worst0
	for int(idx.segCount) < learnedStripeMaxSegments {
		bestIdx := -1
		bestErr := 1 // stop once every splittable segment has maxErr <= 1
		for i := range int(idx.segCount) {
			rs := int(idx.segs[i].rowStart)
			re := rows
			if i+1 < int(idx.segCount) {
				re = int(idx.segs[i+1].rowStart)
			}
			if keys[rs] >= keys[re-1] {
				continue
			}
			if int(idx.segs[i].maxErr) > bestErr {
				bestErr = int(idx.segs[i].maxErr)
				bestIdx = i
			}
		}
		if bestIdx < 0 {
			break
		}
		rs := int(idx.segs[bestIdx].rowStart)
		re := rows
		if bestIdx+1 < int(idx.segCount) {
			re = int(idx.segs[bestIdx+1].rowStart)
		}
		split, left, right, lw, rw := learnedFindBestSplit(keys, rs, re, worstRows[bestIdx])
		if split < 0 {
			break
		}
		if int(left.maxErr) >= int(idx.segs[bestIdx].maxErr) && int(right.maxErr) >= int(idx.segs[bestIdx].maxErr) {
			break
		}
		for j := int(idx.segCount); j > bestIdx+1; j-- {
			idx.segs[j] = idx.segs[j-1]
			worstRows[j] = worstRows[j-1]
		}
		idx.segs[bestIdx] = left
		idx.segs[bestIdx+1] = right
		worstRows[bestIdx] = lw
		worstRows[bestIdx+1] = rw
		idx.segCount++
	}
	idx.flags |= learnedFlagValid
}

// buildLearnedStripeIndex builds a compact pointer-free learned index over v's
// sorted keys using stack-only buffers (zero heap allocations).
func buildLearnedStripeIndex(v *CompactPrimaryStripeView) learnedStripeIndex {
	if v == nil || v.rows <= 0 || v.rows > CompactPrimaryStripeMaxRows {
		return learnedStripeIndex{}
	}
	if v.rows <= 256 {
		var keys [256]uint64
		return buildLearnedStripeIndexInto(v, keys[:v.rows])
	}
	var keys [CompactPrimaryStripeMaxRows]uint64
	return buildLearnedStripeIndexInto(v, keys[:v.rows])
}

func buildLearnedStripeIndexInto(v *CompactPrimaryStripeView, keys []uint64) learnedStripeIndex {
	rows := len(keys)
	var minBuf [CommonPrimaryLeafMaxKeyBytes]byte
	var maxBuf [CommonPrimaryLeafMaxKeyBytes]byte
	minKey, ok := v.key.appendValue(minBuf[:0], 0)
	if !ok {
		return learnedStripeIndex{}
	}
	maxKey, ok := v.key.appendValue(maxBuf[:0], rows-1)
	if !ok {
		return learnedStripeIndex{}
	}
	prefixOff := learnedCommonPrefixLen(minKey, maxKey)
	if prefixOff > int(^uint16(0)) {
		return learnedStripeIndex{}
	}
	var idx learnedStripeIndex
	idx.prefixOff = uint16(prefixOff)
	plen := prefixOff
	if plen > learnedStripePrefixBytes {
		plen = learnedStripePrefixBytes
		idx.flags |= learnedFlagLongPrefix
	}
	copy(idx.prefix[:plen], minKey[:plen])
	keys[0] = learnedProjectKey(minKey, prefixOff)
	if rows == 1 {
		learnedBuildFromKeys(&idx, keys)
		return idx
	}
	var scratch [CommonPrimaryLeafMaxKeyBytes]byte
	state := compactStreamSequentialState{next: -1}
	state.seek(&v.key, 1)
	for row := 1; row < rows-1; row++ {
		k, ok := state.appendValue(scratch[:0], &v.key, row)
		if !ok {
			return learnedStripeIndex{}
		}
		pk := learnedProjectKey(k, prefixOff)
		if pk < keys[row-1] {
			return learnedStripeIndex{}
		}
		keys[row] = pk
	}
	lastPK := learnedProjectKey(maxKey, prefixOff)
	if lastPK < keys[rows-2] {
		return learnedStripeIndex{}
	}
	keys[rows-1] = lastPK
	learnedBuildFromKeys(&idx, keys)
	return idx
}

// BuildLearnedIndex builds a compact immutable Mini-PGM index over the sorted
// keys of this stripe without modifying the on-disk format.
func (v *CompactPrimaryStripeView) BuildLearnedIndex() learnedStripeIndex {
	return buildLearnedStripeIndex(v)
}

func (idx *learnedStripeIndex) comparePrefix(v *CompactPrimaryStripeView, key []byte, scratch *[CommonPrimaryLeafMaxKeyBytes]byte) int {
	prefixOff := int(idx.prefixOff)
	plen := prefixOff
	if plen > learnedStripePrefixBytes {
		plen = learnedStripePrefixBytes
	}
	for i := range plen {
		if i >= len(key) {
			return -1
		}
		if key[i] < idx.prefix[i] {
			return -1
		}
		if key[i] > idx.prefix[i] {
			return 1
		}
	}
	if idx.flags&learnedFlagLongPrefix == 0 {
		return 0
	}
	minKey, ok := v.key.appendValue(scratch[:0], 0)
	if !ok || len(minKey) < prefixOff {
		return 0
	}
	cmpEnd := len(key)
	if cmpEnd > prefixOff {
		cmpEnd = prefixOff
	}
	if cmp := bytes.Compare(key[plen:cmpEnd], minKey[plen:prefixOff]); cmp != 0 {
		return cmp
	}
	if len(key) < prefixOff {
		return -1
	}
	return 0
}

// predictWindow returns the guaranteed half-open search range [lo, hi) for key
// within v, or handled=true with (outRank, false) when key falls outside the
// stripe's prefix or projected [minKey, maxKey] bounds.
func (idx *learnedStripeIndex) predictWindow(
	v *CompactPrimaryStripeView,
	key []byte,
	scratch *[CommonPrimaryLeafMaxKeyBytes]byte,
) (lo, hi, outRank int, outside bool) {
	if cmp := idx.comparePrefix(v, key, scratch); cmp != 0 {
		if cmp < 0 {
			return 0, 0, 0, true
		}
		return 0, 0, int(idx.rows), true
	}
	pk := learnedProjectKey(key, int(idx.prefixOff))
	if pk < idx.minKey {
		return 0, 0, 0, true
	}
	if pk > idx.maxKey {
		return 0, 0, int(idx.rows), true
	}
	segIdx := 0
	segCount := int(idx.segCount)
	for segIdx+1 < segCount && pk >= idx.segs[segIdx+1].keyStart {
		segIdx++
	}
	seg := idx.segs[segIdx]
	rowStart := int(seg.rowStart)
	rowEnd := int(idx.rows)
	if segIdx+1 < segCount {
		rowEnd = int(idx.segs[segIdx+1].rowStart)
	}
	pred := learnedPredict(seg, rowEnd, pk)
	maxErr := int(seg.maxErr)
	lo = pred - maxErr
	if lo < rowStart {
		lo = rowStart
	}
	hi = pred + maxErr + 1
	if hi > rowEnd {
		hi = rowEnd
	}
	return lo, hi, 0, false
}

// FindKeyLearned performs an exact point lookup using the stripe's cached
// learned index when available, falling back to FindKey otherwise.
func (v *CompactPrimaryStripeView) FindKeyLearned(key []byte) (int, bool) {
	if v == nil || len(key) == 0 || v.rows == 0 {
		return 0, false
	}
	if v.bloom != nil && !v.bloom.MayContainKey(key) {
		return 0, false
	}
	if v.learned != nil && v.learned.valid() {
		return v.FindKeyWithLearned(key, v.learned)
	}
	return v.FindKey(key)
}

// FindKeyWithLearned performs an exact point lookup using an explicit
// Mini-PGM model. It guarantees 100% parity with FindKey.
func (v *CompactPrimaryStripeView) FindKeyWithLearned(key []byte, idx *learnedStripeIndex) (int, bool) {
	if v == nil || len(key) == 0 || v.rows == 0 {
		return 0, false
	}
	if idx == nil || !idx.valid() || int(idx.rows) != v.rows {
		return v.FindKey(key)
	}
	var scratch [CommonPrimaryLeafMaxKeyBytes]byte
	lo, hi, _, outside := idx.predictWindow(v, key, &scratch)
	if outside {
		return 0, false
	}
	if hi-lo <= compactStreamRestart &&
		(v.key.kind == compactStreamFront || v.key.kind == compactStreamDelta || v.key.kind == compactStreamDeltaPack) &&
		lo/compactStreamRestart == (hi-1)/compactStreamRestart {
		state := compactStreamSequentialState{next: -1}
		state.seek(&v.key, lo)
		if state.next == lo {
			for row := lo; row < hi; row++ {
				cand, ok := state.appendValue(scratch[:0], &v.key, row)
				if !ok {
					return 0, false
				}
				cmp := bytes.Compare(cand, key)
				if cmp == 0 {
					return row, true
				}
				if cmp > 0 {
					return 0, false
				}
			}
			return 0, false
		}
	}
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		cand, ok := v.key.appendValue(scratch[:0], mid)
		if !ok {
			return 0, false
		}
		cmp := bytes.Compare(cand, key)
		if cmp == 0 {
			return mid, true
		}
		if cmp < 0 {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	return 0, false
}

// LowerBoundLearned returns the first rank whose key is >= key, using the
// stripe's cached learned index when available.
func (v *CompactPrimaryStripeView) LowerBoundLearned(key []byte) int {
	if v == nil || v.rows == 0 {
		return 0
	}
	if v.learned != nil && v.learned.valid() {
		return v.LowerBoundWithLearned(key, v.learned)
	}
	return v.FirstRankFrom(key)
}

// LowerBoundWithLearned returns the first rank whose key is >= key using an
// explicit Mini-PGM model. It guarantees 100% parity with FirstRankFrom.
func (v *CompactPrimaryStripeView) LowerBoundWithLearned(key []byte, idx *learnedStripeIndex) int {
	if v == nil || v.rows == 0 {
		return 0
	}
	if idx == nil || !idx.valid() || int(idx.rows) != v.rows {
		return v.FirstRankFrom(key)
	}
	var scratch [CommonPrimaryLeafMaxKeyBytes]byte
	lo, hi, outRank, outside := idx.predictWindow(v, key, &scratch)
	if outside {
		return outRank
	}
	if hi-lo <= compactStreamRestart &&
		(v.key.kind == compactStreamFront || v.key.kind == compactStreamDelta || v.key.kind == compactStreamDeltaPack) &&
		lo/compactStreamRestart == (hi-1)/compactStreamRestart {
		state := compactStreamSequentialState{next: -1}
		state.seek(&v.key, lo)
		if state.next == lo {
			for row := lo; row < hi; row++ {
				cand, ok := state.appendValue(scratch[:0], &v.key, row)
				if !ok {
					return row
				}
				if bytes.Compare(cand, key) >= 0 {
					return row
				}
			}
			return hi
		}
	}
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		cand, ok := v.key.appendValue(scratch[:0], mid)
		if !ok {
			hi = mid
			continue
		}
		if bytes.Compare(cand, key) < 0 {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	return lo
}
