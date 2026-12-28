//go:build go1.27 && !go1.28 && goexperiment.simd && arm64

package storeio

import "simd/archsimd"

// countCompactPacked7ExtremaNEON extracts two eight-lane groups from each
// admitted 16-byte load and keeps unsigned lane minima/maxima in registers.
func countCompactPacked7ExtremaNEON(data []byte, count int) (uint64, uint64, bool, bool) {
	if count <= 0 {
		return 0, 0, false, true
	}
	if count < 32 {
		return countCompactPacked7ExtremaScalar(data, count)
	}
	indices0 := archsimd.LoadUint8x16Array(&compactPacked7NEONIndices0)
	indices1 := archsimd.LoadUint8x16Array(&compactPacked7NEONIndices1)
	shifts := archsimd.LoadInt16x8Array(&compactPacked7NEONShifts)
	mask := archsimd.BroadcastUint16x8(127)
	minV, maxV := mask, archsimd.Uint16x8{}
	row, rem := 0, data
	for ; row+16 <= count && len(rem) >= 16; row += 16 {
		loaded := archsimd.LoadUint8x16Array((*[16]uint8)(rem))
		l0 := loaded.LookupOrZero(indices0).ReshapeToUint16s().Shift(shifts).And(mask)
		l1 := loaded.LookupOrZero(indices1).ReshapeToUint16s().Shift(shifts).And(mask)
		minV = minV.Min(l0).Min(l1)
		maxV = maxV.Max(l0).Max(l1)
		rem = rem[14:]
	}
	return mergeCompactPackedExtremaTail(
		uint64(minV.ReduceMin()), uint64(maxV.ReduceMax()),
		countCompactPacked7ExtremaScalar, rem, count-row,
	)
}

func countCompactPacked8ExtremaNEON(data []byte, count int) (uint64, uint64, bool, bool) {
	if count <= 0 {
		return 0, 0, false, true
	}
	if count < 32 {
		return countCompactPacked8ExtremaScalar(data, count)
	}
	minV, maxV := archsimd.BroadcastUint8x16(255), archsimd.Uint8x16{}
	row, rem := 0, data
	for ; row+16 <= count && len(rem) >= 16; row += 16 {
		loaded := archsimd.LoadUint8x16Array((*[16]uint8)(rem))
		minV = minV.Min(loaded)
		maxV = maxV.Max(loaded)
		rem = rem[16:]
	}
	return mergeCompactPackedExtremaTail(
		uint64(minV.ReduceMin()), uint64(maxV.ReduceMax()),
		countCompactPacked8ExtremaScalar, rem, count-row,
	)
}

func countCompactPacked10ExtremaNEON(data []byte, count int) (uint64, uint64, bool, bool) {
	if count <= 0 {
		return 0, 0, false, true
	}
	if count < 32 {
		return countCompactPacked10ExtremaScalar(data, count)
	}
	indices := archsimd.LoadUint8x16Array(&compactPacked10NEONIndices)
	indicesOffset6 := archsimd.LoadUint8x16Array(&compactPacked10NEONIndicesOffset6)
	shifts := archsimd.LoadInt16x8Array(&compactPacked10NEONShifts)
	mask := archsimd.BroadcastUint16x8(1023)
	minV, maxV := mask, archsimd.Uint16x8{}
	row, rem := 0, data
	for ; row+32 <= count && len(rem) >= 40; row += 32 {
		l0 := archsimd.LoadUint8x16Array((*[16]uint8)(rem)).LookupOrZero(indices).ReshapeToUint16s().Shift(shifts).And(mask)
		l1 := archsimd.LoadUint8x16Array((*[16]uint8)(rem[10:])).LookupOrZero(indices).ReshapeToUint16s().Shift(shifts).And(mask)
		l2 := archsimd.LoadUint8x16Array((*[16]uint8)(rem[20:])).LookupOrZero(indices).ReshapeToUint16s().Shift(shifts).And(mask)
		l3 := archsimd.LoadUint8x16Array((*[16]uint8)(rem[24:])).LookupOrZero(indicesOffset6).ReshapeToUint16s().Shift(shifts).And(mask)
		minV = minV.Min(l0).Min(l1).Min(l2).Min(l3)
		maxV = maxV.Max(l0).Max(l1).Max(l2).Max(l3)
		rem = rem[40:]
	}
	return mergeCompactPackedExtremaTail(
		uint64(minV.ReduceMin()), uint64(maxV.ReduceMax()),
		countCompactPacked10ExtremaScalar, rem, count-row,
	)
}

func countCompactPacked16ExtremaNEON(data []byte, count int) (uint64, uint64, bool, bool) {
	if count <= 0 {
		return 0, 0, false, true
	}
	if count < 32 {
		return countCompactPacked16ExtremaScalar(data, count)
	}
	minV, maxV := archsimd.BroadcastUint16x8(65535), archsimd.Uint16x8{}
	row, rem := 0, data
	for ; row+8 <= count && len(rem) >= 16; row += 8 {
		loaded := archsimd.LoadUint8x16Array((*[16]uint8)(rem)).ReshapeToUint16s()
		minV = minV.Min(loaded)
		maxV = maxV.Max(loaded)
		rem = rem[16:]
	}
	return mergeCompactPackedExtremaTail(
		uint64(minV.ReduceMin()), uint64(maxV.ReduceMax()),
		countCompactPacked16ExtremaScalar, rem, count-row,
	)
}
