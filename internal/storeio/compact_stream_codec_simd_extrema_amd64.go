//go:build go1.27 && !go1.28 && goexperiment.simd && amd64

package storeio

import "simd/archsimd"

func reduceUint8x16MinMaxAVX2(mnV, mxV archsimd.Uint8x16) (uint8, uint8) {
	mn, mx := mnV.GetElem(0), mxV.GetElem(0)
	for i := uint8(1); i < 16; i++ {
		if v := mnV.GetElem(i); v < mn {
			mn = v
		}
		if v := mxV.GetElem(i); v > mx {
			mx = v
		}
	}
	return mn, mx
}

func reduceUint16x8MinMaxAVX2(mnV, mxV archsimd.Uint16x8) (uint16, uint16) {
	mn, mx := mnV.GetElem(0), mxV.GetElem(0)
	for i := uint8(1); i < 8; i++ {
		if v := mnV.GetElem(i); v < mn {
			mn = v
		}
		if v := mxV.GetElem(i); v > mx {
			mx = v
		}
	}
	return mn, mx
}

func reduceUint8x32MaxAVX2(x archsimd.Uint8x32) uint8 {
	_, mx := reduceUint8x32MinMaxAVX2(x, x)
	return mx
}

func reduceUint8x32MinMaxAVX2(mnV, mxV archsimd.Uint8x32) (uint8, uint8) {
	mn, mx := reduceUint8x16MinMaxAVX2(mnV.GetLo(), mxV.GetLo())
	mn2, mx2 := reduceUint8x16MinMaxAVX2(mnV.GetHi(), mxV.GetHi())
	return min(mn, mn2), max(mx, mx2)
}

func reduceUint16x16MinMaxAVX2(mnV, mxV archsimd.Uint16x16) (uint16, uint16) {
	mn, mx := reduceUint16x8MinMaxAVX2(mnV.GetLo(), mxV.GetLo())
	mn2, mx2 := reduceUint16x8MinMaxAVX2(mnV.GetHi(), mxV.GetHi())
	return min(mn, mn2), max(mx, mx2)
}

func countCompactPacked7ExtremaAVX2(data []byte, count int) (uint64, uint64, bool, bool) {
	if count <= 0 {
		return 0, 0, false, true
	}
	if count < 32 {
		return countCompactPacked7ExtremaScalar(data, count)
	}
	indices0 := archsimd.LoadInt8x16Array(&compactPacked7AVX2Indices0)
	indices1 := archsimd.LoadInt8x16Array(&compactPacked7AVX2Indices1)
	factors := archsimd.LoadUint16x8Array(&compactPacked7AVX2Factors)
	minV, maxV := archsimd.BroadcastUint16x8(127), archsimd.Uint16x8{}
	row, rem := 0, data
	for ; row+16 <= count && len(rem) >= 16; row += 16 {
		loaded := archsimd.LoadUint8x16Array((*[16]uint8)(rem))
		l0 := loaded.PermuteOrZero(indices0).ReshapeToUint16s().Mul(factors).ShiftAllRight(9)
		l1 := loaded.PermuteOrZero(indices1).ReshapeToUint16s().Mul(factors).ShiftAllRight(9)
		minV = minV.Min(l0).Min(l1)
		maxV = maxV.Max(l0).Max(l1)
		rem = rem[14:]
	}
	mn, mx := reduceUint16x8MinMaxAVX2(minV, maxV)
	return mergeCompactPackedExtremaTail(uint64(mn), uint64(mx), countCompactPacked7ExtremaScalar, rem, count-row)
}

func countCompactPacked8ExtremaAVX2(data []byte, count int) (uint64, uint64, bool, bool) {
	if count <= 0 {
		return 0, 0, false, true
	}
	if count < 32 {
		return countCompactPacked8ExtremaScalar(data, count)
	}
	minV, maxV := archsimd.BroadcastUint8x32(255), archsimd.Uint8x32{}
	row, rem := 0, data
	for ; row+32 <= count && len(rem) >= 32; row += 32 {
		loaded := archsimd.LoadUint8x32Array((*[32]uint8)(rem))
		minV = minV.Min(loaded)
		maxV = maxV.Max(loaded)
		rem = rem[32:]
	}
	mn, mx := reduceUint8x32MinMaxAVX2(minV, maxV)
	archsimd.ClearAVXUpperBits()
	return mergeCompactPackedExtremaTail(uint64(mn), uint64(mx), countCompactPacked8ExtremaScalar, rem, count-row)
}

func countCompactPacked10ExtremaAVX2(data []byte, count int) (uint64, uint64, bool, bool) {
	if count <= 0 {
		return 0, 0, false, true
	}
	if count < 32 {
		return countCompactPacked10ExtremaScalar(data, count)
	}
	indices := archsimd.LoadInt8x16Array(&compactPacked10AVX2Indices)
	indicesOffset6 := archsimd.LoadInt8x16Array(&compactPacked10AVX2IndicesOffset6)
	factors := archsimd.LoadUint16x8Array(&compactPacked10AVX2Factors)
	minV, maxV := archsimd.BroadcastUint16x8(1023), archsimd.Uint16x8{}
	row, rem := 0, data
	for ; row+32 <= count && len(rem) >= 40; row += 32 {
		l0 := archsimd.LoadUint8x16Array((*[16]uint8)(rem)).PermuteOrZero(indices).ReshapeToUint16s().Mul(factors).ShiftAllRight(6)
		l1 := archsimd.LoadUint8x16Array((*[16]uint8)(rem[10:])).PermuteOrZero(indices).ReshapeToUint16s().Mul(factors).ShiftAllRight(6)
		l2 := archsimd.LoadUint8x16Array((*[16]uint8)(rem[20:])).PermuteOrZero(indices).ReshapeToUint16s().Mul(factors).ShiftAllRight(6)
		l3 := archsimd.LoadUint8x16Array((*[16]uint8)(rem[24:])).PermuteOrZero(indicesOffset6).ReshapeToUint16s().Mul(factors).ShiftAllRight(6)
		minV = minV.Min(l0).Min(l1).Min(l2).Min(l3)
		maxV = maxV.Max(l0).Max(l1).Max(l2).Max(l3)
		rem = rem[40:]
	}
	mn, mx := reduceUint16x8MinMaxAVX2(minV, maxV)
	return mergeCompactPackedExtremaTail(uint64(mn), uint64(mx), countCompactPacked10ExtremaScalar, rem, count-row)
}

func countCompactPacked16ExtremaAVX2(data []byte, count int) (uint64, uint64, bool, bool) {
	if count <= 0 {
		return 0, 0, false, true
	}
	if count < 32 {
		return countCompactPacked16ExtremaScalar(data, count)
	}
	minV, maxV := archsimd.BroadcastUint16x16(65535), archsimd.Uint16x16{}
	row, rem := 0, data
	for ; row+16 <= count && len(rem) >= 32; row += 16 {
		loaded := archsimd.LoadUint8x32Array((*[32]uint8)(rem)).ReshapeToUint16s()
		minV = minV.Min(loaded)
		maxV = maxV.Max(loaded)
		rem = rem[32:]
	}
	mn, mx := reduceUint16x16MinMaxAVX2(minV, maxV)
	archsimd.ClearAVXUpperBits()
	return mergeCompactPackedExtremaTail(uint64(mn), uint64(mx), countCompactPacked16ExtremaScalar, rem, count-row)
}
