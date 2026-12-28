//go:build go1.27 && !go1.28 && goexperiment.simd && amd64

package storeio

import "simd/archsimd"

var (
	countCompactPacked7EqualImpl    = countCompactPacked7EqualScalar
	countCompactPacked8EqualImpl    = countCompactPacked8EqualScalar
	countCompactPacked10EqualImpl   = countCompactPacked10EqualScalar
	countCompactPacked16EqualImpl   = countCompactPacked16EqualScalar
	countCompactPacked7LessImpl     = countCompactPacked7LessScalar
	countCompactPacked8LessImpl     = countCompactPacked8LessScalar
	countCompactPacked10LessImpl    = countCompactPacked10LessScalar
	countCompactPacked16LessImpl    = countCompactPacked16LessScalar
	countCompactPacked7BetweenImpl  = countCompactPacked7BetweenScalar
	countCompactPacked8BetweenImpl  = countCompactPacked8BetweenScalar
	countCompactPacked10BetweenImpl = countCompactPacked10BetweenScalar
	countCompactPacked16BetweenImpl = countCompactPacked16BetweenScalar
	countCompactPacked7ExtremaImpl  = countCompactPacked7ExtremaScalar
	countCompactPacked8ExtremaImpl  = countCompactPacked8ExtremaScalar
	countCompactPacked10ExtremaImpl = countCompactPacked10ExtremaScalar
	countCompactPacked16ExtremaImpl = countCompactPacked16ExtremaScalar
)

func init() {
	if !archsimd.X86.AVX2() {
		return
	}
	countCompactPacked7EqualImpl = countCompactPacked7EqualAVX2
	countCompactPacked8EqualImpl = countCompactPacked8EqualAVX2
	countCompactPacked10EqualImpl = countCompactPacked10EqualAVX2
	countCompactPacked16EqualImpl = countCompactPacked16EqualAVX2
	countCompactPacked7LessImpl = countCompactPacked7LessAVX2
	countCompactPacked8LessImpl = countCompactPacked8LessAVX2
	countCompactPacked10LessImpl = countCompactPacked10LessAVX2
	countCompactPacked16LessImpl = countCompactPacked16LessAVX2
	countCompactPacked7BetweenImpl = countCompactPacked7BetweenAVX2
	countCompactPacked8BetweenImpl = countCompactPacked8BetweenAVX2
	countCompactPacked10BetweenImpl = countCompactPacked10BetweenAVX2
	countCompactPacked16BetweenImpl = countCompactPacked16BetweenAVX2
	countCompactPacked7ExtremaImpl = countCompactPacked7ExtremaAVX2
	countCompactPacked8ExtremaImpl = countCompactPacked8ExtremaAVX2
	countCompactPacked10ExtremaImpl = countCompactPacked10ExtremaAVX2
	countCompactPacked16ExtremaImpl = countCompactPacked16ExtremaAVX2
}

var (
	compactPacked7AVX2Indices0 = [16]int8{
		0, 1, 0, 1, 1, 2, 2, 3,
		3, 4, 4, 5, 5, 6, 6, 7,
	}
	compactPacked7AVX2Indices1 = [16]int8{
		7, 8, 7, 8, 8, 9, 9, 10,
		10, 11, 11, 12, 12, 13, 13, 14,
	}
	compactPacked7AVX2Factors = [8]uint16{512, 4, 8, 16, 32, 64, 128, 256}

	compactPacked10AVX2Indices = [16]int8{
		0, 1, 1, 2, 2, 3, 3, 4,
		5, 6, 6, 7, 7, 8, 8, 9,
	}
	compactPacked10AVX2IndicesOffset6 = [16]int8{
		6, 7, 7, 8, 8, 9, 9, 10,
		11, 12, 12, 13, 13, 14, 14, 15,
	}
	compactPacked10AVX2Factors = [8]uint16{64, 16, 4, 1, 64, 16, 4, 1}
)

func reduceUint16x8AVX2(x archsimd.Uint16x8) uint16 {
	x = x.ConcatAddPairs(x)
	x = x.ConcatAddPairs(x)
	x = x.ConcatAddPairs(x)
	return x.GetElem(0)
}

func reduceUint8x32AVX2(sums0, sums1, sums2, sums3 archsimd.Uint8x32) int {
	combined := sums0.Add(sums1).Add(sums2).Add(sums3)
	groups := combined.SumOf8AbsDiff(archsimd.Uint8x32{})
	halves := groups.GetLo().Add(groups.GetHi())
	return int(halves.GetElem(0) + halves.GetElem(1))
}

func reduceUint16x16AVX2(sums0, sums1 archsimd.Uint16x16) uint16 {
	lo := sums0.GetLo().Add(sums1.GetLo())
	hi := sums0.GetHi().Add(sums1.GetHi())
	x := lo.ConcatAddPairs(hi)
	x = x.ConcatAddPairs(x)
	x = x.ConcatAddPairs(x)
	x = x.ConcatAddPairs(x)
	return x.GetElem(0)
}

func matchUint16x8AVX2(lanes, lo, hi archsimd.Uint16x8, op compactPackedCmpOp) archsimd.Uint16x8 {
	switch op {
	case packedCmpEqual:
		return lanes.Equal(lo).ToInt16x8().ToBits()
	case packedCmpLess:
		return lanes.Less(lo).ToInt16x8().ToBits()
	default:
		return lo.LessEqual(lanes).And(lanes.Less(hi)).ToInt16x8().ToBits()
	}
}

func matchUint8x32AVX2(lanes, lo, hi archsimd.Uint8x32, op compactPackedCmpOp) archsimd.Uint8x32 {
	switch op {
	case packedCmpEqual:
		return lanes.Equal(lo).ToInt8x32().ToBits()
	case packedCmpLess:
		return lanes.Less(lo).ToInt8x32().ToBits()
	default:
		return lo.LessEqual(lanes).And(lanes.Less(hi)).ToInt8x32().ToBits()
	}
}

func matchUint16x16AVX2(lanes, lo, hi archsimd.Uint16x16, op compactPackedCmpOp) archsimd.Uint16x16 {
	switch op {
	case packedCmpEqual:
		return lanes.Equal(lo).ToInt16x16().ToBits()
	case packedCmpLess:
		return lanes.Less(lo).ToInt16x16().ToBits()
	default:
		return lo.LessEqual(lanes).And(lanes.Less(hi)).ToInt16x16().ToBits()
	}
}

func countPacked7AVX2(data []byte, count int, lo, hi uint64, op compactPackedCmpOp) (matched int) {
	var early int
	var done bool
	if early, lo, done = guardPackedSIMD(data, count, 7, lo, hi, op); done {
		return early
	}
	indices0 := archsimd.LoadInt8x16Array(&compactPacked7AVX2Indices0)
	indices1 := archsimd.LoadInt8x16Array(&compactPacked7AVX2Indices1)
	factors := archsimd.LoadUint16x8Array(&compactPacked7AVX2Factors)
	loV := archsimd.BroadcastUint16x8(uint16(lo))
	hiV := archsimd.BroadcastUint16x8(uint16(hi))
	row, rem := 0, data
	for row < count {
		chunkEnd := min(count, row+4096)
		vectorEnd := row + (chunkEnd-row)/16*16
		var sums0, sums1 archsimd.Uint16x8
		for ; row < vectorEnd && len(rem) >= 16; row += 16 {
			loaded := archsimd.LoadUint8x16Array((*[16]uint8)(rem))
			l0 := loaded.PermuteOrZero(indices0).ReshapeToUint16s().Mul(factors).ShiftAllRight(9)
			l1 := loaded.PermuteOrZero(indices1).ReshapeToUint16s().Mul(factors).ShiftAllRight(9)
			sums0 = sums0.Sub(matchUint16x8AVX2(l0, loV, hiV, op))
			sums1 = sums1.Sub(matchUint16x8AVX2(l1, loV, hiV, op))
			rem = rem[14:]
		}
		matched += int(reduceUint16x8AVX2(sums0)) + int(reduceUint16x8AVX2(sums1))
		if row < chunkEnd {
			tail := chunkEnd - row
			matched += countPackedTail(rem, tail, 7, lo, hi, op)
			rem = rem[(tail*7+7)/8:]
			row = chunkEnd
		}
	}
	return matched
}

func countPacked10AVX2(data []byte, count int, lo, hi uint64, op compactPackedCmpOp) (matched int) {
	var early int
	var done bool
	if early, lo, done = guardPackedSIMD(data, count, 10, lo, hi, op); done {
		return early
	}
	indices := archsimd.LoadInt8x16Array(&compactPacked10AVX2Indices)
	indicesOffset6 := archsimd.LoadInt8x16Array(&compactPacked10AVX2IndicesOffset6)
	factors := archsimd.LoadUint16x8Array(&compactPacked10AVX2Factors)
	loV := archsimd.BroadcastUint16x8(uint16(lo))
	hiV := archsimd.BroadcastUint16x8(uint16(hi))
	row, rem := 0, data
	for row < count {
		chunkEnd := min(count, row+4096)
		vectorEnd := row + (chunkEnd-row)/32*32
		var sums0, sums1, sums2, sums3 archsimd.Uint16x8
		for ; row < vectorEnd && len(rem) >= 40; row += 32 {
			l0 := archsimd.LoadUint8x16Array((*[16]uint8)(rem)).PermuteOrZero(indices).ReshapeToUint16s().Mul(factors).ShiftAllRight(6)
			l1 := archsimd.LoadUint8x16Array((*[16]uint8)(rem[10:])).PermuteOrZero(indices).ReshapeToUint16s().Mul(factors).ShiftAllRight(6)
			l2 := archsimd.LoadUint8x16Array((*[16]uint8)(rem[20:])).PermuteOrZero(indices).ReshapeToUint16s().Mul(factors).ShiftAllRight(6)
			l3 := archsimd.LoadUint8x16Array((*[16]uint8)(rem[24:])).PermuteOrZero(indicesOffset6).ReshapeToUint16s().Mul(factors).ShiftAllRight(6)
			sums0 = sums0.Sub(matchUint16x8AVX2(l0, loV, hiV, op))
			sums1 = sums1.Sub(matchUint16x8AVX2(l1, loV, hiV, op))
			sums2 = sums2.Sub(matchUint16x8AVX2(l2, loV, hiV, op))
			sums3 = sums3.Sub(matchUint16x8AVX2(l3, loV, hiV, op))
			rem = rem[40:]
		}
		matched += int(reduceUint16x8AVX2(sums0)) + int(reduceUint16x8AVX2(sums1)) +
			int(reduceUint16x8AVX2(sums2)) + int(reduceUint16x8AVX2(sums3))
		if row < chunkEnd {
			tail := chunkEnd - row
			matched += countPackedTail(rem, tail, 10, lo, hi, op)
			rem = rem[(tail*10+7)/8:]
			row = chunkEnd
		}
	}
	return matched
}

func countPacked8AVX2(data []byte, count int, lo, hi uint64, op compactPackedCmpOp) (matched int) {
	var early int
	var done bool
	if early, lo, done = guardPackedSIMD(data, count, 8, lo, hi, op); done {
		return early
	}
	loV := archsimd.BroadcastUint8x32(uint8(lo))
	hiV := archsimd.BroadcastUint8x32(uint8(hi))
	row, rem := 0, data
	for row < count {
		chunkEnd := min(count, row+4096)
		vectorEnd := row + (chunkEnd-row)/128*128
		var sums0, sums1, sums2, sums3 archsimd.Uint8x32
		for ; row < vectorEnd && len(rem) >= 128; row += 128 {
			sums0 = sums0.Sub(matchUint8x32AVX2(archsimd.LoadUint8x32Array((*[32]uint8)(rem)), loV, hiV, op))
			sums1 = sums1.Sub(matchUint8x32AVX2(archsimd.LoadUint8x32Array((*[32]uint8)(rem[32:])), loV, hiV, op))
			sums2 = sums2.Sub(matchUint8x32AVX2(archsimd.LoadUint8x32Array((*[32]uint8)(rem[64:])), loV, hiV, op))
			sums3 = sums3.Sub(matchUint8x32AVX2(archsimd.LoadUint8x32Array((*[32]uint8)(rem[96:])), loV, hiV, op))
			rem = rem[128:]
		}
		for ; chunkEnd-row >= 32 && len(rem) >= 32; row += 32 {
			sums0 = sums0.Sub(matchUint8x32AVX2(archsimd.LoadUint8x32Array((*[32]uint8)(rem)), loV, hiV, op))
			rem = rem[32:]
		}
		matched += reduceUint8x32AVX2(sums0, sums1, sums2, sums3)
		if row < chunkEnd {
			tail := chunkEnd - row
			matched += countPackedTail(rem, tail, 8, lo, hi, op)
			rem = rem[tail:]
			row = chunkEnd
		}
	}
	archsimd.ClearAVXUpperBits()
	return matched
}

func countPacked16AVX2(data []byte, count int, lo, hi uint64, op compactPackedCmpOp) (matched int) {
	var early int
	var done bool
	if early, lo, done = guardPackedSIMD(data, count, 16, lo, hi, op); done {
		return early
	}
	loV := archsimd.BroadcastUint16x16(uint16(lo))
	hiV := archsimd.BroadcastUint16x16(uint16(hi))
	row, rem := 0, data
	for row < count {
		chunkEnd := min(count, row+4096)
		vectorEnd := row + (chunkEnd-row)/32*32
		var sums0, sums1 archsimd.Uint16x16
		for ; row < vectorEnd && len(rem) >= 64; row += 32 {
			l0 := archsimd.LoadUint8x32Array((*[32]uint8)(rem)).ReshapeToUint16s()
			l1 := archsimd.LoadUint8x32Array((*[32]uint8)(rem[32:])).ReshapeToUint16s()
			sums0 = sums0.Sub(matchUint16x16AVX2(l0, loV, hiV, op))
			sums1 = sums1.Sub(matchUint16x16AVX2(l1, loV, hiV, op))
			rem = rem[64:]
		}
		for ; chunkEnd-row >= 16 && len(rem) >= 32; row += 16 {
			l0 := archsimd.LoadUint8x32Array((*[32]uint8)(rem)).ReshapeToUint16s()
			sums0 = sums0.Sub(matchUint16x16AVX2(l0, loV, hiV, op))
			rem = rem[32:]
		}
		matched += int(reduceUint16x16AVX2(sums0, sums1))
		if row < chunkEnd {
			tail := chunkEnd - row
			matched += countPackedTail(rem, tail, 16, lo, hi, op)
			rem = rem[tail*2:]
			row = chunkEnd
		}
	}
	archsimd.ClearAVXUpperBits()
	return matched
}

func countCompactPacked7EqualAVX2(data []byte, count int, want uint64) int {
	return countPacked7AVX2(data, count, want, 0, packedCmpEqual)
}
func countCompactPacked10EqualAVX2(data []byte, count int, want uint64) int {
	return countPacked10AVX2(data, count, want, 0, packedCmpEqual)
}
func countCompactPacked8EqualAVX2(data []byte, count int, want uint64) int {
	return countPacked8AVX2(data, count, want, 0, packedCmpEqual)
}
func countCompactPacked16EqualAVX2(data []byte, count int, want uint64) int {
	return countPacked16AVX2(data, count, want, 0, packedCmpEqual)
}
func countCompactPacked7LessAVX2(data []byte, count int, threshold uint64) int {
	return countPacked7AVX2(data, count, threshold, 0, packedCmpLess)
}
func countCompactPacked10LessAVX2(data []byte, count int, threshold uint64) int {
	return countPacked10AVX2(data, count, threshold, 0, packedCmpLess)
}
func countCompactPacked8LessAVX2(data []byte, count int, threshold uint64) int {
	return countPacked8AVX2(data, count, threshold, 0, packedCmpLess)
}
func countCompactPacked16LessAVX2(data []byte, count int, threshold uint64) int {
	return countPacked16AVX2(data, count, threshold, 0, packedCmpLess)
}
func countCompactPacked7BetweenAVX2(data []byte, count int, lower, upper uint64) int {
	return countPacked7AVX2(data, count, lower, upper, packedCmpBetween)
}
func countCompactPacked10BetweenAVX2(data []byte, count int, lower, upper uint64) int {
	return countPacked10AVX2(data, count, lower, upper, packedCmpBetween)
}
func countCompactPacked8BetweenAVX2(data []byte, count int, lower, upper uint64) int {
	return countPacked8AVX2(data, count, lower, upper, packedCmpBetween)
}
func countCompactPacked16BetweenAVX2(data []byte, count int, lower, upper uint64) int {
	return countPacked16AVX2(data, count, lower, upper, packedCmpBetween)
}
