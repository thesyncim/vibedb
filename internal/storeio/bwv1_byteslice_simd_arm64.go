//go:build go1.27 && !go1.28 && goexperiment.simd && arm64

package storeio

import (
	"encoding/binary"
	"math/bits"
	"simd/archsimd"
)

// bwv1CountDispatch evaluates ByteSlice predicates 16 rows at a time in ARM64
// NEON using safe [16]uint8 array loads (zero unsafe). Every chunk inspects
// byte banks MSB-first and short-circuits as soon as all 16 lanes resolve.
func bwv1CountDispatch(banks *[8][]byte, firstDiff, count int, op BWV1Op, loB, hiB [8]byte) (int, int) {
	if count < 16 || firstDiff >= 8 {
		return bwv1CountScalar(banks, firstDiff, count, op, loB, hiB)
	}
	var loV, hiV [8]archsimd.Uint8x16
	for b := firstDiff; b < 8; b++ {
		loV[b] = archsimd.BroadcastUint8x16(loB[b])
		if op == BWV1OpBetween {
			hiV[b] = archsimd.BroadcastUint8x16(hiB[b])
		}
	}
	allOnes := archsimd.BroadcastUint8x16(0xff)
	one := archsimd.BroadcastUint8x16(1)
	var zero archsimd.Uint8x16
	matches := 0
	bytesRead := 0
	i := 0
	for ; i+16 <= count; i += 16 {
		var res archsimd.Uint8x16
		switch op {
		case BWV1OpEq:
			eq := allOnes
			for b := firstDiff; b < 8; b++ {
				col := archsimd.LoadUint8x16Array((*[16]uint8)(banks[b][i : i+16]))
				bytesRead += 16
				eq = eq.And(col.Equal(loV[b]).ToInt8x16().ConvertToUint8())
				if eq.ReduceMax() == 0 {
					break
				}
			}
			res = eq
		case BWV1OpGT, BWV1OpGE:
			eq := allOnes
			for b := firstDiff; b < 8; b++ {
				col := archsimd.LoadUint8x16Array((*[16]uint8)(banks[b][i : i+16]))
				bytesRead += 16
				res = res.Or(eq.And(col.Greater(loV[b]).ToInt8x16().ConvertToUint8()))
				eq = eq.And(col.Equal(loV[b]).ToInt8x16().ConvertToUint8())
				if eq.ReduceMax() == 0 {
					break
				}
			}
			if op == BWV1OpGE {
				res = res.Or(eq)
			}
		case BWV1OpLT, BWV1OpLE:
			eq := allOnes
			for b := firstDiff; b < 8; b++ {
				col := archsimd.LoadUint8x16Array((*[16]uint8)(banks[b][i : i+16]))
				bytesRead += 16
				res = res.Or(eq.And(col.Less(loV[b]).ToInt8x16().ConvertToUint8()))
				eq = eq.And(col.Equal(loV[b]).ToInt8x16().ConvertToUint8())
				if eq.ReduceMax() == 0 {
					break
				}
			}
			if op == BWV1OpLE {
				res = res.Or(eq)
			}
		case BWV1OpBetween:
			active := allOnes
			eqLo := allOnes
			eqHi := allOnes
			for b := firstDiff; b < 8; b++ {
				col := archsimd.LoadUint8x16Array((*[16]uint8)(banks[b][i : i+16]))
				bytesRead += 16
				active = active.AndNot(eqLo.And(col.Less(loV[b]).ToInt8x16().ConvertToUint8()))
				active = active.AndNot(eqHi.And(col.Greater(hiV[b]).ToInt8x16().ConvertToUint8()))
				if active.ReduceMax() == 0 {
					break
				}
				eqLo = eqLo.And(col.Equal(loV[b]).ToInt8x16().ConvertToUint8())
				eqHi = eqHi.And(col.Equal(hiV[b]).ToInt8x16().ConvertToUint8())
				if eqLo.Or(eqHi).ReduceMax() == 0 {
					break
				}
			}
			res = active
		default:
			return 0, 0
		}
		if res.ReduceMax() != 0 {
			matches += int(res.And(one).ReduceSum())
		}
	}
	if i < count {
		for ; i < count; i++ {
			ok, br := bwv1EvalRowScalar(banks, firstDiff, i, op, loB, hiB)
			bytesRead += br
			if ok {
				matches++
			}
		}
	}
	_ = zero
	return matches, bytesRead
}

// bwv1FilterDispatch appends matching row indices in strict ascending order
// using 16-lane ARM64 NEON ByteSlice early stopping. Zero allocations warm.
func bwv1FilterDispatch(dst []uint32, banks *[8][]byte, firstDiff, count int, op BWV1Op, loB, hiB [8]byte) ([]uint32, int) {
	if count < 16 || firstDiff >= 8 {
		return bwv1FilterScalar(dst, banks, firstDiff, count, op, loB, hiB)
	}
	var loV, hiV [8]archsimd.Uint8x16
	for b := firstDiff; b < 8; b++ {
		loV[b] = archsimd.BroadcastUint8x16(loB[b])
		if op == BWV1OpBetween {
			hiV[b] = archsimd.BroadcastUint8x16(hiB[b])
		}
	}
	allOnes := archsimd.BroadcastUint8x16(0xff)
	var buf [16]uint8
	bytesRead := 0
	i := 0
	for ; i+16 <= count; i += 16 {
		var res archsimd.Uint8x16
		switch op {
		case BWV1OpEq:
			eq := allOnes
			for b := firstDiff; b < 8; b++ {
				col := archsimd.LoadUint8x16Array((*[16]uint8)(banks[b][i : i+16]))
				bytesRead += 16
				eq = eq.And(col.Equal(loV[b]).ToInt8x16().ConvertToUint8())
				if eq.ReduceMax() == 0 {
					break
				}
			}
			res = eq
		case BWV1OpGT, BWV1OpGE:
			eq := allOnes
			for b := firstDiff; b < 8; b++ {
				col := archsimd.LoadUint8x16Array((*[16]uint8)(banks[b][i : i+16]))
				bytesRead += 16
				res = res.Or(eq.And(col.Greater(loV[b]).ToInt8x16().ConvertToUint8()))
				eq = eq.And(col.Equal(loV[b]).ToInt8x16().ConvertToUint8())
				if eq.ReduceMax() == 0 {
					break
				}
			}
			if op == BWV1OpGE {
				res = res.Or(eq)
			}
		case BWV1OpLT, BWV1OpLE:
			eq := allOnes
			for b := firstDiff; b < 8; b++ {
				col := archsimd.LoadUint8x16Array((*[16]uint8)(banks[b][i : i+16]))
				bytesRead += 16
				res = res.Or(eq.And(col.Less(loV[b]).ToInt8x16().ConvertToUint8()))
				eq = eq.And(col.Equal(loV[b]).ToInt8x16().ConvertToUint8())
				if eq.ReduceMax() == 0 {
					break
				}
			}
			if op == BWV1OpLE {
				res = res.Or(eq)
			}
		case BWV1OpBetween:
			active := allOnes
			eqLo := allOnes
			eqHi := allOnes
			for b := firstDiff; b < 8; b++ {
				col := archsimd.LoadUint8x16Array((*[16]uint8)(banks[b][i : i+16]))
				bytesRead += 16
				active = active.AndNot(eqLo.And(col.Less(loV[b]).ToInt8x16().ConvertToUint8()))
				active = active.AndNot(eqHi.And(col.Greater(hiV[b]).ToInt8x16().ConvertToUint8()))
				if active.ReduceMax() == 0 {
					break
				}
				eqLo = eqLo.And(col.Equal(loV[b]).ToInt8x16().ConvertToUint8())
				eqHi = eqHi.And(col.Equal(hiV[b]).ToInt8x16().ConvertToUint8())
				if eqLo.Or(eqHi).ReduceMax() == 0 {
					break
				}
			}
			res = active
		default:
			return dst, 0
		}
		res.StoreArray(&buf)
		lo64 := binary.LittleEndian.Uint64(buf[0:8])
		for lo64 != 0 {
			sh := bits.TrailingZeros64(lo64) &^ 7
			dst = append(dst, uint32(i+(sh>>3)))
			lo64 &^= uint64(0xff) << uint(sh)
		}
		hi64 := binary.LittleEndian.Uint64(buf[8:16])
		for hi64 != 0 {
			sh := bits.TrailingZeros64(hi64) &^ 7
			dst = append(dst, uint32(i+8+(sh>>3)))
			hi64 &^= uint64(0xff) << uint(sh)
		}
	}
	if i < count {
		for ; i < count; i++ {
			ok, br := bwv1EvalRowScalar(banks, firstDiff, i, op, loB, hiB)
			bytesRead += br
			if ok {
				dst = append(dst, uint32(i))
			}
		}
	}
	return dst, bytesRead
}
