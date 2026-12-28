//go:build go1.27 && !go1.28 && goexperiment.simd && arm64

package storeio

import "simd/archsimd"

var (
	countCompactPacked7EqualImpl    = countCompactPacked7EqualNEON
	countCompactPacked8EqualImpl    = countCompactPacked8EqualNEON
	countCompactPacked10EqualImpl   = countCompactPacked10EqualNEON
	countCompactPacked16EqualImpl   = countCompactPacked16EqualNEON
	countCompactPacked7LessImpl     = countCompactPacked7LessNEON
	countCompactPacked8LessImpl     = countCompactPacked8LessNEON
	countCompactPacked10LessImpl    = countCompactPacked10LessNEON
	countCompactPacked16LessImpl    = countCompactPacked16LessNEON
	countCompactPacked7BetweenImpl  = countCompactPacked7BetweenNEON
	countCompactPacked8BetweenImpl  = countCompactPacked8BetweenNEON
	countCompactPacked10BetweenImpl = countCompactPacked10BetweenNEON
	countCompactPacked16BetweenImpl = countCompactPacked16BetweenNEON
	countCompactPacked7ExtremaImpl  = countCompactPacked7ExtremaNEON
	countCompactPacked8ExtremaImpl  = countCompactPacked8ExtremaNEON
	countCompactPacked10ExtremaImpl = countCompactPacked10ExtremaNEON
	countCompactPacked16ExtremaImpl = countCompactPacked16ExtremaNEON
)

var (
	compactPacked7NEONIndices0 = [16]uint8{
		0, 1, 0, 1, 1, 2, 2, 3,
		3, 4, 4, 5, 5, 6, 6, 7,
	}
	compactPacked7NEONIndices1 = [16]uint8{
		7, 8, 7, 8, 8, 9, 9, 10,
		10, 11, 11, 12, 12, 13, 13, 14,
	}
	compactPacked7NEONShifts = [8]int16{0, -7, -6, -5, -4, -3, -2, -1}

	compactPacked10NEONIndices = [16]uint8{
		0, 1, 1, 2, 2, 3, 3, 4,
		5, 6, 6, 7, 7, 8, 8, 9,
	}
	compactPacked10NEONIndicesOffset6 = [16]uint8{
		6, 7, 7, 8, 8, 9, 9, 10,
		11, 12, 12, 13, 13, 14, 14, 15,
	}
	compactPacked10NEONShifts = [8]int16{0, -2, -4, -6, 0, -2, -4, -6}
)

func matchUint16x8NEON(lanes, lo, hi archsimd.Uint16x8, op compactPackedCmpOp) archsimd.Uint16x8 {
	switch op {
	case packedCmpEqual:
		return lanes.Equal(lo).ToInt16x8().ToBits()
	case packedCmpLess:
		return lanes.Less(lo).ToInt16x8().ToBits()
	default:
		return lo.LessEqual(lanes).And(lanes.Less(hi)).ToInt16x8().ToBits()
	}
}

func matchUint8x16NEON(lanes, lo, hi archsimd.Uint8x16, op compactPackedCmpOp) archsimd.Uint8x16 {
	switch op {
	case packedCmpEqual:
		return lanes.Equal(lo).ToInt8x16().ToBits()
	case packedCmpLess:
		return lanes.Less(lo).ToInt8x16().ToBits()
	default:
		return lo.LessEqual(lanes).And(lanes.Less(hi)).ToInt8x16().ToBits()
	}
}

func countPacked7NEON(data []byte, count int, lo, hi uint64, op compactPackedCmpOp) (matched int) {
	var early int
	var done bool
	if early, lo, done = guardPackedSIMD(data, count, 7, lo, hi, op); done {
		return early
	}
	indices0 := archsimd.LoadUint8x16Array(&compactPacked7NEONIndices0)
	indices1 := archsimd.LoadUint8x16Array(&compactPacked7NEONIndices1)
	shifts := archsimd.LoadInt16x8Array(&compactPacked7NEONShifts)
	mask := archsimd.BroadcastUint16x8(127)
	loV := archsimd.BroadcastUint16x8(uint16(lo))
	hiV := archsimd.BroadcastUint16x8(uint16(hi))
	var sums0, sums1 archsimd.Uint16x8
	row, rem := 0, data
	for ; row+16 <= count && len(rem) >= 16; row += 16 {
		loaded := archsimd.LoadUint8x16Array((*[16]uint8)(rem))
		l0 := loaded.LookupOrZero(indices0).ReshapeToUint16s().Shift(shifts).And(mask)
		l1 := loaded.LookupOrZero(indices1).ReshapeToUint16s().Shift(shifts).And(mask)
		sums0 = sums0.Sub(matchUint16x8NEON(l0, loV, hiV, op))
		sums1 = sums1.Sub(matchUint16x8NEON(l1, loV, hiV, op))
		rem = rem[14:]
		if row&4095 == 4080 {
			matched += int(sums0.ReduceSum()) + int(sums1.ReduceSum())
			sums0, sums1 = archsimd.Uint16x8{}, archsimd.Uint16x8{}
		}
	}
	matched += int(sums0.ReduceSum()) + int(sums1.ReduceSum())
	if row < count {
		matched += countPackedTail(rem, count-row, 7, lo, hi, op)
	}
	return matched
}

func countPacked10NEON(data []byte, count int, lo, hi uint64, op compactPackedCmpOp) (matched int) {
	var early int
	var done bool
	if early, lo, done = guardPackedSIMD(data, count, 10, lo, hi, op); done {
		return early
	}
	indices := archsimd.LoadUint8x16Array(&compactPacked10NEONIndices)
	indicesOffset6 := archsimd.LoadUint8x16Array(&compactPacked10NEONIndicesOffset6)
	shifts := archsimd.LoadInt16x8Array(&compactPacked10NEONShifts)
	mask := archsimd.BroadcastUint16x8(1023)
	loV := archsimd.BroadcastUint16x8(uint16(lo))
	hiV := archsimd.BroadcastUint16x8(uint16(hi))
	row, rem := 0, data
	for row < count {
		chunkEnd := min(count, row+4096)
		vectorEnd := row + (chunkEnd-row)/32*32
		var sums0, sums1, sums2, sums3 archsimd.Uint16x8
		for ; row < vectorEnd && len(rem) >= 40; row += 32 {
			l0 := archsimd.LoadUint8x16Array((*[16]uint8)(rem)).LookupOrZero(indices).ReshapeToUint16s().Shift(shifts).And(mask)
			l1 := archsimd.LoadUint8x16Array((*[16]uint8)(rem[10:])).LookupOrZero(indices).ReshapeToUint16s().Shift(shifts).And(mask)
			l2 := archsimd.LoadUint8x16Array((*[16]uint8)(rem[20:])).LookupOrZero(indices).ReshapeToUint16s().Shift(shifts).And(mask)
			l3 := archsimd.LoadUint8x16Array((*[16]uint8)(rem[24:])).LookupOrZero(indicesOffset6).ReshapeToUint16s().Shift(shifts).And(mask)
			sums0 = sums0.Sub(matchUint16x8NEON(l0, loV, hiV, op))
			sums1 = sums1.Sub(matchUint16x8NEON(l1, loV, hiV, op))
			sums2 = sums2.Sub(matchUint16x8NEON(l2, loV, hiV, op))
			sums3 = sums3.Sub(matchUint16x8NEON(l3, loV, hiV, op))
			rem = rem[40:]
		}
		matched += int(sums0.ReduceSum()) + int(sums1.ReduceSum()) +
			int(sums2.ReduceSum()) + int(sums3.ReduceSum())
		if row < chunkEnd {
			tail := chunkEnd - row
			matched += countPackedTail(rem, tail, 10, lo, hi, op)
			rem = rem[(tail*10+7)/8:]
			row = chunkEnd
		}
	}
	return matched
}

func countPacked8NEON(data []byte, count int, lo, hi uint64, op compactPackedCmpOp) (matched int) {
	var early int
	var done bool
	if early, lo, done = guardPackedSIMD(data, count, 8, lo, hi, op); done {
		return early
	}
	loV := archsimd.BroadcastUint8x16(uint8(lo))
	hiV := archsimd.BroadcastUint8x16(uint8(hi))
	row, rem := 0, data
	for row < count {
		chunkEnd := min(count, row+512)
		vectorEnd := row + (chunkEnd-row)/64*64
		var sums0, sums1, sums2, sums3 archsimd.Uint8x16
		for ; row < vectorEnd && len(rem) >= 64; row += 64 {
			sums0 = sums0.Sub(matchUint8x16NEON(archsimd.LoadUint8x16Array((*[16]uint8)(rem)), loV, hiV, op))
			sums1 = sums1.Sub(matchUint8x16NEON(archsimd.LoadUint8x16Array((*[16]uint8)(rem[16:])), loV, hiV, op))
			sums2 = sums2.Sub(matchUint8x16NEON(archsimd.LoadUint8x16Array((*[16]uint8)(rem[32:])), loV, hiV, op))
			sums3 = sums3.Sub(matchUint8x16NEON(archsimd.LoadUint8x16Array((*[16]uint8)(rem[48:])), loV, hiV, op))
			rem = rem[64:]
		}
		for ; row+16 <= chunkEnd && len(rem) >= 16; row += 16 {
			sums0 = sums0.Sub(matchUint8x16NEON(archsimd.LoadUint8x16Array((*[16]uint8)(rem)), loV, hiV, op))
			rem = rem[16:]
		}
		matched += int(sums0.ReduceSum()) + int(sums1.ReduceSum()) +
			int(sums2.ReduceSum()) + int(sums3.ReduceSum())
		if row < chunkEnd {
			tail := chunkEnd - row
			matched += countPackedTail(rem, tail, 8, lo, hi, op)
			rem = rem[tail:]
			row = chunkEnd
		}
	}
	return matched
}

func countPacked16NEON(data []byte, count int, lo, hi uint64, op compactPackedCmpOp) (matched int) {
	var early int
	var done bool
	if early, lo, done = guardPackedSIMD(data, count, 16, lo, hi, op); done {
		return early
	}
	loV := archsimd.BroadcastUint16x8(uint16(lo))
	hiV := archsimd.BroadcastUint16x8(uint16(hi))
	row, rem := 0, data
	for row < count {
		chunkEnd := min(count, row+4096)
		vectorEnd := row + (chunkEnd-row)/8*8
		var sums archsimd.Uint16x8
		for ; row < vectorEnd && len(rem) >= 16; row += 8 {
			loaded := archsimd.LoadUint8x16Array((*[16]uint8)(rem)).ReshapeToUint16s()
			sums = sums.Sub(matchUint16x8NEON(loaded, loV, hiV, op))
			rem = rem[16:]
		}
		matched += int(sums.ReduceSum())
		if row < chunkEnd {
			tail := chunkEnd - row
			matched += countPackedTail(rem, tail, 16, lo, hi, op)
			rem = rem[tail*2:]
			row = chunkEnd
		}
	}
	return matched
}

func countCompactPacked7EqualNEON(data []byte, count int, want uint64) int {
	return countPacked7NEON(data, count, want, 0, packedCmpEqual)
}
func countCompactPacked10EqualNEON(data []byte, count int, want uint64) int {
	return countPacked10NEON(data, count, want, 0, packedCmpEqual)
}
func countCompactPacked8EqualNEON(data []byte, count int, want uint64) int {
	return countPacked8NEON(data, count, want, 0, packedCmpEqual)
}
func countCompactPacked16EqualNEON(data []byte, count int, want uint64) int {
	return countPacked16NEON(data, count, want, 0, packedCmpEqual)
}
func countCompactPacked7LessNEON(data []byte, count int, threshold uint64) int {
	return countPacked7NEON(data, count, threshold, 0, packedCmpLess)
}
func countCompactPacked10LessNEON(data []byte, count int, threshold uint64) int {
	return countPacked10NEON(data, count, threshold, 0, packedCmpLess)
}
func countCompactPacked8LessNEON(data []byte, count int, threshold uint64) int {
	return countPacked8NEON(data, count, threshold, 0, packedCmpLess)
}
func countCompactPacked16LessNEON(data []byte, count int, threshold uint64) int {
	return countPacked16NEON(data, count, threshold, 0, packedCmpLess)
}
func countCompactPacked7BetweenNEON(data []byte, count int, lower, upper uint64) int {
	return countPacked7NEON(data, count, lower, upper, packedCmpBetween)
}
func countCompactPacked10BetweenNEON(data []byte, count int, lower, upper uint64) int {
	return countPacked10NEON(data, count, lower, upper, packedCmpBetween)
}
func countCompactPacked8BetweenNEON(data []byte, count int, lower, upper uint64) int {
	return countPacked8NEON(data, count, lower, upper, packedCmpBetween)
}
func countCompactPacked16BetweenNEON(data []byte, count int, lower, upper uint64) int {
	return countPacked16NEON(data, count, lower, upper, packedCmpBetween)
}
