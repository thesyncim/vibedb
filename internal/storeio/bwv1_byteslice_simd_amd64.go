//go:build go1.27 && !go1.28 && goexperiment.simd && amd64

package storeio

import (
	"math/bits"
	"simd/archsimd"
)

// bwv1CountDispatch evaluates ByteSlice predicates 32 rows at a time in AVX2
// using safe [32]uint8 array loads (zero unsafe). Every chunk inspects byte
// banks MSB-first and short-circuits via ToBits() as soon as all 32 lanes resolve.
func bwv1CountDispatch(banks *[8][]byte, firstDiff, count int, op BWV1Op, loB, hiB [8]byte) (int, int) {
	if !archsimd.X86.AVX2() || count < 32 || firstDiff >= 8 {
		return bwv1CountScalar(banks, firstDiff, count, op, loB, hiB)
	}
	var loV, hiV [8]archsimd.Uint8x32
	for b := firstDiff; b < 8; b++ {
		loV[b] = archsimd.BroadcastUint8x32(loB[b])
		if op == BWV1OpBetween {
			hiV[b] = archsimd.BroadcastUint8x32(hiB[b])
		}
	}
	allOnes := archsimd.BroadcastUint8x32(0xff).NotEqual(archsimd.Uint8x32{})
	matches := 0
	bytesRead := 0
	i := 0
	for ; i+32 <= count; i += 32 {
		mask := bwv1EvalAVX2(banks, firstDiff, i, op, &loV, &hiV, allOnes, &bytesRead)
		matches += bits.OnesCount32(mask)
	}
	for ; i < count; i++ {
		ok, br := bwv1EvalRowScalar(banks, firstDiff, i, op, loB, hiB)
		bytesRead += br
		if ok {
			matches++
		}
	}
	archsimd.ClearAVXUpperBits()
	return matches, bytesRead
}

func bwv1FilterDispatch(dst []uint32, banks *[8][]byte, firstDiff, count int, op BWV1Op, loB, hiB [8]byte) ([]uint32, int) {
	if !archsimd.X86.AVX2() || count < 32 || firstDiff >= 8 {
		return bwv1FilterScalar(dst, banks, firstDiff, count, op, loB, hiB)
	}
	var loV, hiV [8]archsimd.Uint8x32
	for b := firstDiff; b < 8; b++ {
		loV[b] = archsimd.BroadcastUint8x32(loB[b])
		if op == BWV1OpBetween {
			hiV[b] = archsimd.BroadcastUint8x32(hiB[b])
		}
	}
	allOnes := archsimd.BroadcastUint8x32(0xff).NotEqual(archsimd.Uint8x32{})
	bytesRead := 0
	i := 0
	for ; i+32 <= count; i += 32 {
		m := bwv1EvalAVX2(banks, firstDiff, i, op, &loV, &hiV, allOnes, &bytesRead)
		for m != 0 {
			lane := bits.TrailingZeros32(m)
			dst = append(dst, uint32(i+lane))
			m &= m - 1
		}
	}
	for ; i < count; i++ {
		ok, br := bwv1EvalRowScalar(banks, firstDiff, i, op, loB, hiB)
		bytesRead += br
		if ok {
			dst = append(dst, uint32(i))
		}
	}
	archsimd.ClearAVXUpperBits()
	return dst, bytesRead
}

func bwv1EvalAVX2(
	banks *[8][]byte,
	firstDiff, i int,
	op BWV1Op,
	loV, hiV *[8]archsimd.Uint8x32,
	allOnes archsimd.Mask8x32,
	bytesRead *int,
) uint32 {
	switch op {
	case BWV1OpEq:
		eq := allOnes
		for b := firstDiff; b < 8; b++ {
			col := archsimd.LoadUint8x32Array((*[32]uint8)(banks[b][i : i+32]))
			*bytesRead += 32
			eq = eq.And(col.Equal(loV[b]))
			if eq.ToBits() == 0 {
				return 0
			}
		}
		return eq.ToBits()
	case BWV1OpGT, BWV1OpGE:
		eq := allOnes
		var res archsimd.Mask8x32
		for b := firstDiff; b < 8; b++ {
			col := archsimd.LoadUint8x32Array((*[32]uint8)(banks[b][i : i+32]))
			*bytesRead += 32
			res = res.Or(eq.And(col.Greater(loV[b])))
			eq = eq.And(col.Equal(loV[b]))
			if eq.ToBits() == 0 {
				break
			}
		}
		if op == BWV1OpGE {
			res = res.Or(eq)
		}
		return res.ToBits()
	case BWV1OpLT, BWV1OpLE:
		eq := allOnes
		var res archsimd.Mask8x32
		for b := firstDiff; b < 8; b++ {
			col := archsimd.LoadUint8x32Array((*[32]uint8)(banks[b][i : i+32]))
			*bytesRead += 32
			res = res.Or(eq.And(col.Less(loV[b])))
			eq = eq.And(col.Equal(loV[b]))
			if eq.ToBits() == 0 {
				break
			}
		}
		if op == BWV1OpLE {
			res = res.Or(eq)
		}
		return res.ToBits()
	case BWV1OpBetween:
		activeBits := ^uint32(0)
		eqLo := allOnes
		eqHi := allOnes
		for b := firstDiff; b < 8; b++ {
			col := archsimd.LoadUint8x32Array((*[32]uint8)(banks[b][i : i+32]))
			*bytesRead += 32
			activeBits &^= eqLo.And(col.Less(loV[b])).ToBits()
			activeBits &^= eqHi.And(col.Greater(hiV[b])).ToBits()
			if activeBits == 0 {
				return 0
			}
			eqLo = eqLo.And(col.Equal(loV[b]))
			eqHi = eqHi.And(col.Equal(hiV[b]))
			if eqLo.Or(eqHi).ToBits() == 0 {
				break
			}
		}
		return activeBits
	default:
		return 0
	}
}
