package hnsw

import (
	"math"
	"math/bits"
)

func rabitqExDistFromScore(metric Metric, meta []float32, id int, rawScore uint32, lutDelta, lutBias, qNormSq, qRawNorm float32) float32 {
	mOff := id * rabitqExMetaFloats
	estDot := meta[mOff] * (lutDelta*float32(rawScore) + lutBias)
	switch metric {
	case MetricL2:
		d2 := meta[mOff+1] + qNormSq - 2.0*estDot
		if d2 < 0 {
			return 0
		}
		return d2
	case MetricCosine:
		denom := meta[mOff+2] * qRawNorm
		if denom <= 0 {
			return 1
		}
		return 1.0 - estDot/denom
	default:
		return -estDot
	}
}

func rabitqExTopKInsert(k int, id int, d float32, worst *float32, dstIDs []int, dstDists []float32) ([]int, []float32) {
	if d != d {
		return dstIDs, dstDists
	}
	if len(dstDists) == k && d >= *worst {
		return dstIDs, dstDists
	}
	pos := len(dstDists)
	for pos > 0 && d < dstDists[pos-1] {
		pos--
	}
	if len(dstDists) < k {
		dstDists = append(dstDists, 0)
		dstIDs = append(dstIDs, 0)
	}
	copy(dstDists[pos+1:], dstDists[pos:])
	copy(dstIDs[pos+1:], dstIDs[pos:])
	dstDists[pos] = d
	dstIDs[pos] = id
	if len(dstDists) == k {
		*worst = dstDists[k-1]
	}
	return dstIDs, dstDists
}

// BatchDistancesSubsetInto scores sorted ascending candidate ids into
// dst[:len(ids)], skipping every 16-vector FastScan block that contains no
// candidates. Each active block is scored once using the existing SIMD/scalar
// LUT kernel for bit-exact parity with BatchDistancesInto. Zero heap
// allocations warm. Out-of-range ids (>= s.Len()) receive +Inf.
func (s *RaBitQExStore) BatchDistancesSubsetInto(dst []float32, q *RaBitQExQuery, ids []uint32) []float32 {
	n := len(ids)
	if cap(dst) < n {
		dst = make([]float32, n)
	} else {
		dst = dst[:n]
	}
	if n == 0 || s.count == 0 {
		inf := float32(math.Inf(1))
		for i := range dst {
			dst[i] = inf
		}
		return dst
	}
	byteGroups := s.byteGroups
	blkSize := byteGroups * rabitqExBlockVecs
	lut := q.lut
	lutDelta := q.lutDelta
	lutBias := q.lutBias
	qNormSq := q.normSq
	qRawNorm := q.rawNorm
	meta := s.meta
	blocks := s.blocks
	out := &q.scanOut
	metric := s.metric
	count := uint32(s.count)

	for i := 0; i < n; {
		id := ids[i]
		if id >= count {
			inf := float32(math.Inf(1))
			for j := i; j < n; j++ {
				dst[j] = inf
			}
			break
		}
		bi := int(id >> 4)
		blk := blocks[bi*blkSize : (bi+1)*blkSize]
		rabitqLUTScan16Impl(blk, lut, byteGroups, out)
		for i < n {
			cur := ids[i]
			if cur >= count || int(cur>>4) != bi {
				break
			}
			lane := cur & 15
			dst[i] = rabitqExDistFromScore(metric, meta, int(cur), out[lane], lutDelta, lutBias, qNormSq, qRawNorm)
			i++
		}
	}
	return dst
}

// TopKSubsetInto returns the k smallest-distance vector IDs (ascending
// distance, exact tie-breaking parity with TopKInto) over sorted ascending
// candidate ids. Every 16-vector FastScan block with zero matching candidates
// is skipped, and duplicate ids within the same block are deduplicated via a
// 16-bit lane mask. Zero heap allocations warm.
func (s *RaBitQExStore) TopKSubsetInto(q *RaBitQExQuery, ids []uint32, k int, dstIDs []int, dstDists []float32) ([]int, []float32) {
	if k <= 0 || len(ids) == 0 || s.count == 0 {
		return dstIDs[:0], dstDists[:0]
	}
	if k > len(ids) {
		k = len(ids)
	}
	if k > s.count {
		k = s.count
	}
	if cap(dstIDs) < k {
		dstIDs = make([]int, 0, k)
	} else {
		dstIDs = dstIDs[:0]
	}
	if cap(dstDists) < k {
		dstDists = make([]float32, 0, k)
	} else {
		dstDists = dstDists[:0]
	}
	byteGroups := s.byteGroups
	blkSize := byteGroups * rabitqExBlockVecs
	lut := q.lut
	lutDelta := q.lutDelta
	lutBias := q.lutBias
	qNormSq := q.normSq
	qRawNorm := q.rawNorm
	meta := s.meta
	blocks := s.blocks
	out := &q.scanOut
	metric := s.metric
	count := uint32(s.count)
	worst := float32(math.Inf(1))

	for i := 0; i < len(ids); {
		id := ids[i]
		if id >= count {
			break
		}
		bi := int(id >> 4)
		var mask uint16
		for i < len(ids) {
			cur := ids[i]
			if cur >= count || int(cur>>4) != bi {
				break
			}
			mask |= uint16(1) << (cur & 15)
			i++
		}
		blk := blocks[bi*blkSize : (bi+1)*blkSize]
		rabitqLUTScan16Impl(blk, lut, byteGroups, out)
		baseID := bi * rabitqExBlockVecs
		for mask != 0 {
			lane := bits.TrailingZeros16(mask)
			mask &= mask - 1
			vecID := baseID + lane
			d := rabitqExDistFromScore(metric, meta, vecID, out[lane], lutDelta, lutBias, qNormSq, qRawNorm)
			dstIDs, dstDists = rabitqExTopKInsert(k, vecID, d, &worst, dstIDs, dstDists)
		}
	}
	return dstIDs, dstDists
}

// BatchDistancesBitsetInto scores only vectors whose bit is set in bitset (1 bit
// per vector ID, 4 FastScan blocks per uint64 word) into dst[id]. Empty
// 64-vector words and empty 16-vector blocks are skipped with zero LUT calls,
// and unset slots in dst are left untouched. Zero heap allocations warm.
func (s *RaBitQExStore) BatchDistancesBitsetInto(dst []float32, q *RaBitQExQuery, bitset []uint64) []float32 {
	if cap(dst) < s.count {
		dst = make([]float32, s.count)
	} else {
		dst = dst[:s.count]
	}
	if s.count == 0 || len(bitset) == 0 {
		return dst
	}
	byteGroups := s.byteGroups
	blkSize := byteGroups * rabitqExBlockVecs
	numBlocks := (s.count + rabitqExBlockVecs - 1) / rabitqExBlockVecs
	lut := q.lut
	lutDelta := q.lutDelta
	lutBias := q.lutBias
	qNormSq := q.normSq
	qRawNorm := q.rawNorm
	meta := s.meta
	blocks := s.blocks
	out := &q.scanOut
	metric := s.metric

	for wi, word := range bitset {
		if word == 0 {
			continue
		}
		wordBaseBlock := wi * 4
		if wordBaseBlock >= numBlocks {
			break
		}
		for word != 0 {
			sub := bits.TrailingZeros64(word) >> 4
			bi := wordBaseBlock + sub
			if bi >= numBlocks {
				return dst
			}
			mask := uint16(word >> (sub * 16))
			word &^= uint64(0xffff) << (sub * 16)
			baseID := bi * rabitqExBlockVecs
			limit := s.count - baseID
			if limit < rabitqExBlockVecs {
				mask &= (uint16(1) << limit) - 1
				if mask == 0 {
					return dst
				}
			}
			blk := blocks[bi*blkSize : (bi+1)*blkSize]
			rabitqLUTScan16Impl(blk, lut, byteGroups, out)
			for mask != 0 {
				lane := bits.TrailingZeros16(mask)
				mask &= mask - 1
				vecID := baseID + lane
				dst[vecID] = rabitqExDistFromScore(metric, meta, vecID, out[lane], lutDelta, lutBias, qNormSq, qRawNorm)
			}
		}
	}
	return dst
}

// TopKBitsetInto returns the k smallest-distance vector IDs (ascending
// distance, exact tie-breaking parity with TopKInto) among vectors whose bit is
// set in bitset. Empty 64-vector words and empty 16-vector blocks are skipped
// with zero LUT calls. Zero heap allocations warm.
func (s *RaBitQExStore) TopKBitsetInto(q *RaBitQExQuery, bitset []uint64, k int, dstIDs []int, dstDists []float32) ([]int, []float32) {
	if k <= 0 || s.count == 0 || len(bitset) == 0 {
		return dstIDs[:0], dstDists[:0]
	}
	if k > s.count {
		k = s.count
	}
	if cap(dstIDs) < k {
		dstIDs = make([]int, 0, k)
	} else {
		dstIDs = dstIDs[:0]
	}
	if cap(dstDists) < k {
		dstDists = make([]float32, 0, k)
	} else {
		dstDists = dstDists[:0]
	}
	byteGroups := s.byteGroups
	blkSize := byteGroups * rabitqExBlockVecs
	numBlocks := (s.count + rabitqExBlockVecs - 1) / rabitqExBlockVecs
	lut := q.lut
	lutDelta := q.lutDelta
	lutBias := q.lutBias
	qNormSq := q.normSq
	qRawNorm := q.rawNorm
	meta := s.meta
	blocks := s.blocks
	out := &q.scanOut
	metric := s.metric
	worst := float32(math.Inf(1))

	for wi, word := range bitset {
		if word == 0 {
			continue
		}
		wordBaseBlock := wi * 4
		if wordBaseBlock >= numBlocks {
			break
		}
		for word != 0 {
			sub := bits.TrailingZeros64(word) >> 4
			bi := wordBaseBlock + sub
			if bi >= numBlocks {
				return dstIDs, dstDists
			}
			mask := uint16(word >> (sub * 16))
			word &^= uint64(0xffff) << (sub * 16)
			baseID := bi * rabitqExBlockVecs
			limit := s.count - baseID
			if limit < rabitqExBlockVecs {
				mask &= (uint16(1) << limit) - 1
				if mask == 0 {
					return dstIDs, dstDists
				}
			}
			blk := blocks[bi*blkSize : (bi+1)*blkSize]
			rabitqLUTScan16Impl(blk, lut, byteGroups, out)
			for mask != 0 {
				lane := bits.TrailingZeros16(mask)
				mask &= mask - 1
				vecID := baseID + lane
				d := rabitqExDistFromScore(metric, meta, vecID, out[lane], lutDelta, lutBias, qNormSq, qRawNorm)
				dstIDs, dstDists = rabitqExTopKInsert(k, vecID, d, &worst, dstIDs, dstDists)
			}
		}
	}
	return dstIDs, dstDists
}
