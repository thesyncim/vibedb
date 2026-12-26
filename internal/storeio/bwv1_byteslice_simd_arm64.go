//go:build go1.27 && !go1.28 && goexperiment.simd && arm64

package storeio

import (
	"math/bits"
	"simd/archsimd"
)

// bwv1CountDispatch evaluates ByteSlice predicates in ARM64 NEON using safe
// [16]uint8 array loads (zero unsafe). The leading bank uses 4x16B (64-row)
// ILP screening to eliminate 3 of 4 cross-domain NEON->GPR stalls when all
// lanes resolve on bank 0, and accumulates counts in a byte vector without
// per-chunk ReduceMax/ReduceSum stalls.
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
	var acc0, acc1 archsimd.Uint8x16
	var acc16 archsimd.Uint16x8
	// Each matching lane holds 0xff (-1), so Sub adds 1 to that lane.
	// Flush every 127 lane-adds into uint16 so no uint8 lane wraps (127 <= 255).
	steps0, steps1 := 0, 0
	flushAcc := func(a archsimd.Uint8x16) {
		acc16 = acc16.Add(a.ExtendLo8ToUint16()).Add(a.HiToLo().ExtendLo8ToUint16())
	}
	// Each uint16 flush adds at most 2*127 = 254 per lane -> flush to int every 128 flushes.
	flushes := 0
	matches := 0
	drain16 := func() {
		matches += int(acc16.ExtendLo4ToUint32().Add(acc16.HiToLo().ExtendLo4ToUint32()).ReduceSum())
		acc16 = archsimd.Uint16x8{}
		flushes = 0
	}
	addRes := func(res archsimd.Uint8x16) {
		acc0 = acc0.Sub(res)
		steps0++
		if steps0 == 127 {
			flushAcc(acc0)
			acc0 = archsimd.Uint8x16{}
			steps0 = 0
			flushes++
			if flushes == 128 {
				drain16()
			}
		}
	}
	addPair := func(r0, r1 archsimd.Uint8x16) {
		acc0 = acc0.Sub(r0)
		acc1 = acc1.Sub(r1)
		steps0++
		steps1++
		if steps0 == 127 {
			flushAcc(acc0)
			flushAcc(acc1)
			acc0 = archsimd.Uint8x16{}
			acc1 = archsimd.Uint8x16{}
			steps0 = 0
			steps1 = 0
			flushes += 2
			if flushes >= 128 {
				drain16()
			}
		}
	}

	b0 := banks[firstDiff]
	lo0 := loV[firstDiff]
	hi0 := hiV[firstDiff]
	bytesRead := 0
	i := 0

	resolveTailEq := func(idx int, eq archsimd.Uint8x16) {
		for b := firstDiff + 1; b < 8; b++ {
			col := archsimd.LoadUint8x16Array((*[16]uint8)(banks[b][idx : idx+16]))
			bytesRead += 16
			eq = eq.And(col.Equal(loV[b]).ToInt8x16().ConvertToUint8())
			if eq.ReduceMax() == 0 {
				return
			}
		}
		addRes(eq)
	}
	resolveTailGT := func(idx int, res, eq archsimd.Uint8x16) {
		for b := firstDiff + 1; b < 8; b++ {
			col := archsimd.LoadUint8x16Array((*[16]uint8)(banks[b][idx : idx+16]))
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
		addRes(res)
	}
	resolveTailLT := func(idx int, res, eq archsimd.Uint8x16) {
		for b := firstDiff + 1; b < 8; b++ {
			col := archsimd.LoadUint8x16Array((*[16]uint8)(banks[b][idx : idx+16]))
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
		addRes(res)
	}
	resolveTailBetween := func(idx int, active, eqLo, eqHi archsimd.Uint8x16) {
		for b := firstDiff + 1; b < 8; b++ {
			col := archsimd.LoadUint8x16Array((*[16]uint8)(banks[b][idx : idx+16]))
			bytesRead += 16
			active = active.AndNot(eqLo.And(col.Less(loV[b]).ToInt8x16().ConvertToUint8()))
			active = active.AndNot(eqHi.And(col.Greater(hiV[b]).ToInt8x16().ConvertToUint8()))
			if active.ReduceMax() == 0 {
				return
			}
			eqLo = eqLo.And(col.Equal(loV[b]).ToInt8x16().ConvertToUint8())
			eqHi = eqHi.And(col.Equal(hiV[b]).ToInt8x16().ConvertToUint8())
			if eqLo.Or(eqHi).ReduceMax() == 0 {
				break
			}
		}
		addRes(active)
	}

	switch op {
	case BWV1OpEq:
		for ; i+64 <= count; i += 64 {
			c0 := archsimd.LoadUint8x16Array((*[16]uint8)(b0[i : i+16]))
			c1 := archsimd.LoadUint8x16Array((*[16]uint8)(b0[i+16 : i+32]))
			c2 := archsimd.LoadUint8x16Array((*[16]uint8)(b0[i+32 : i+48]))
			c3 := archsimd.LoadUint8x16Array((*[16]uint8)(b0[i+48 : i+64]))
			bytesRead += 64
			e0 := c0.Equal(lo0).ToInt8x16().ConvertToUint8()
			e1 := c1.Equal(lo0).ToInt8x16().ConvertToUint8()
			e2 := c2.Equal(lo0).ToInt8x16().ConvertToUint8()
			e3 := c3.Equal(lo0).ToInt8x16().ConvertToUint8()
			if e0.Or(e1).Or(e2.Or(e3)).ReduceMax() == 0 {
				continue
			}
			if firstDiff+1 == 8 {
				addPair(e0, e1)
				addPair(e2, e3)
				continue
			}
			if e0.ReduceMax() != 0 {
				resolveTailEq(i, e0)
			}
			if e1.ReduceMax() != 0 {
				resolveTailEq(i+16, e1)
			}
			if e2.ReduceMax() != 0 {
				resolveTailEq(i+32, e2)
			}
			if e3.ReduceMax() != 0 {
				resolveTailEq(i+48, e3)
			}
		}
		for ; i+16 <= count; i += 16 {
			col := archsimd.LoadUint8x16Array((*[16]uint8)(b0[i : i+16]))
			bytesRead += 16
			eq := col.Equal(lo0).ToInt8x16().ConvertToUint8()
			if eq.ReduceMax() == 0 {
				continue
			}
			resolveTailEq(i, eq)
		}

	case BWV1OpGT, BWV1OpGE:
		for ; i+64 <= count; i += 64 {
			c0 := archsimd.LoadUint8x16Array((*[16]uint8)(b0[i : i+16]))
			c1 := archsimd.LoadUint8x16Array((*[16]uint8)(b0[i+16 : i+32]))
			c2 := archsimd.LoadUint8x16Array((*[16]uint8)(b0[i+32 : i+48]))
			c3 := archsimd.LoadUint8x16Array((*[16]uint8)(b0[i+48 : i+64]))
			bytesRead += 64
			g0 := c0.Greater(lo0).ToInt8x16().ConvertToUint8()
			g1 := c1.Greater(lo0).ToInt8x16().ConvertToUint8()
			g2 := c2.Greater(lo0).ToInt8x16().ConvertToUint8()
			g3 := c3.Greater(lo0).ToInt8x16().ConvertToUint8()
			e0 := c0.Equal(lo0).ToInt8x16().ConvertToUint8()
			e1 := c1.Equal(lo0).ToInt8x16().ConvertToUint8()
			e2 := c2.Equal(lo0).ToInt8x16().ConvertToUint8()
			e3 := c3.Equal(lo0).ToInt8x16().ConvertToUint8()
			if e0.Or(e1).Or(e2.Or(e3)).ReduceMax() == 0 {
				addPair(g0, g1)
				addPair(g2, g3)
				continue
			}
			if e0.ReduceMax() != 0 {
				resolveTailGT(i, g0, e0)
			} else {
				addRes(g0)
			}
			if e1.ReduceMax() != 0 {
				resolveTailGT(i+16, g1, e1)
			} else {
				addRes(g1)
			}
			if e2.ReduceMax() != 0 {
				resolveTailGT(i+32, g2, e2)
			} else {
				addRes(g2)
			}
			if e3.ReduceMax() != 0 {
				resolveTailGT(i+48, g3, e3)
			} else {
				addRes(g3)
			}
		}
		for ; i+16 <= count; i += 16 {
			col := archsimd.LoadUint8x16Array((*[16]uint8)(b0[i : i+16]))
			bytesRead += 16
			res := col.Greater(lo0).ToInt8x16().ConvertToUint8()
			eq := col.Equal(lo0).ToInt8x16().ConvertToUint8()
			if eq.ReduceMax() == 0 {
				addRes(res)
				continue
			}
			resolveTailGT(i, res, eq)
		}

	case BWV1OpLT, BWV1OpLE:
		for ; i+64 <= count; i += 64 {
			c0 := archsimd.LoadUint8x16Array((*[16]uint8)(b0[i : i+16]))
			c1 := archsimd.LoadUint8x16Array((*[16]uint8)(b0[i+16 : i+32]))
			c2 := archsimd.LoadUint8x16Array((*[16]uint8)(b0[i+32 : i+48]))
			c3 := archsimd.LoadUint8x16Array((*[16]uint8)(b0[i+48 : i+64]))
			bytesRead += 64
			l0 := c0.Less(lo0).ToInt8x16().ConvertToUint8()
			l1 := c1.Less(lo0).ToInt8x16().ConvertToUint8()
			l2 := c2.Less(lo0).ToInt8x16().ConvertToUint8()
			l3 := c3.Less(lo0).ToInt8x16().ConvertToUint8()
			e0 := c0.Equal(lo0).ToInt8x16().ConvertToUint8()
			e1 := c1.Equal(lo0).ToInt8x16().ConvertToUint8()
			e2 := c2.Equal(lo0).ToInt8x16().ConvertToUint8()
			e3 := c3.Equal(lo0).ToInt8x16().ConvertToUint8()
			if e0.Or(e1).Or(e2.Or(e3)).ReduceMax() == 0 {
				addPair(l0, l1)
				addPair(l2, l3)
				continue
			}
			if e0.ReduceMax() != 0 {
				resolveTailLT(i, l0, e0)
			} else {
				addRes(l0)
			}
			if e1.ReduceMax() != 0 {
				resolveTailLT(i+16, l1, e1)
			} else {
				addRes(l1)
			}
			if e2.ReduceMax() != 0 {
				resolveTailLT(i+32, l2, e2)
			} else {
				addRes(l2)
			}
			if e3.ReduceMax() != 0 {
				resolveTailLT(i+48, l3, e3)
			} else {
				addRes(l3)
			}
		}
		for ; i+16 <= count; i += 16 {
			col := archsimd.LoadUint8x16Array((*[16]uint8)(b0[i : i+16]))
			bytesRead += 16
			res := col.Less(lo0).ToInt8x16().ConvertToUint8()
			eq := col.Equal(lo0).ToInt8x16().ConvertToUint8()
			if eq.ReduceMax() == 0 {
				addRes(res)
				continue
			}
			resolveTailLT(i, res, eq)
		}

	case BWV1OpBetween:
		if loB[firstDiff] <= hiB[firstDiff] {
			span0 := archsimd.BroadcastUint8x16(hiB[firstDiff] - loB[firstDiff])
			for ; i+64 <= count; i += 64 {
				c0 := archsimd.LoadUint8x16Array((*[16]uint8)(b0[i : i+16]))
				c1 := archsimd.LoadUint8x16Array((*[16]uint8)(b0[i+16 : i+32]))
				c2 := archsimd.LoadUint8x16Array((*[16]uint8)(b0[i+32 : i+48]))
				c3 := archsimd.LoadUint8x16Array((*[16]uint8)(b0[i+48 : i+64]))
				bytesRead += 64
				a0 := c0.Sub(lo0).LessEqual(span0).ToInt8x16().ConvertToUint8()
				a1 := c1.Sub(lo0).LessEqual(span0).ToInt8x16().ConvertToUint8()
				a2 := c2.Sub(lo0).LessEqual(span0).ToInt8x16().ConvertToUint8()
				a3 := c3.Sub(lo0).LessEqual(span0).ToInt8x16().ConvertToUint8()
				el0, eh0 := c0.Equal(lo0).ToInt8x16().ConvertToUint8(), c0.Equal(hi0).ToInt8x16().ConvertToUint8()
				el1, eh1 := c1.Equal(lo0).ToInt8x16().ConvertToUint8(), c1.Equal(hi0).ToInt8x16().ConvertToUint8()
				el2, eh2 := c2.Equal(lo0).ToInt8x16().ConvertToUint8(), c2.Equal(hi0).ToInt8x16().ConvertToUint8()
				el3, eh3 := c3.Equal(lo0).ToInt8x16().ConvertToUint8(), c3.Equal(hi0).ToInt8x16().ConvertToUint8()
				if el0.Or(eh0).Or(el1.Or(eh1)).Or(el2.Or(eh2).Or(el3.Or(eh3))).ReduceMax() == 0 {
					addPair(a0, a1)
					addPair(a2, a3)
					continue
				}
				if el0.Or(eh0).ReduceMax() != 0 {
					resolveTailBetween(i, a0, el0, eh0)
				} else {
					addRes(a0)
				}
				if el1.Or(eh1).ReduceMax() != 0 {
					resolveTailBetween(i+16, a1, el1, eh1)
				} else {
					addRes(a1)
				}
				if el2.Or(eh2).ReduceMax() != 0 {
					resolveTailBetween(i+32, a2, el2, eh2)
				} else {
					addRes(a2)
				}
				if el3.Or(eh3).ReduceMax() != 0 {
					resolveTailBetween(i+48, a3, el3, eh3)
				} else {
					addRes(a3)
				}
			}
		}
		for ; i+16 <= count; i += 16 {
			col := archsimd.LoadUint8x16Array((*[16]uint8)(b0[i : i+16]))
			bytesRead += 16
			active := allOnes.AndNot(col.Less(lo0).ToInt8x16().ConvertToUint8()).AndNot(col.Greater(hi0).ToInt8x16().ConvertToUint8())
			if active.ReduceMax() == 0 {
				continue
			}
			eqLo := col.Equal(lo0).ToInt8x16().ConvertToUint8()
			eqHi := col.Equal(hi0).ToInt8x16().ConvertToUint8()
			if eqLo.Or(eqHi).ReduceMax() == 0 {
				addRes(active)
				continue
			}
			resolveTailBetween(i, active, eqLo, eqHi)
		}

	default:
		return 0, 0
	}

	if steps0 > 0 {
		flushAcc(acc0)
	}
	if steps1 > 0 {
		flushAcc(acc1)
	}
	drain16()

	for ; i < count; i++ {
		ok, br := bwv1EvalRowScalar(banks, firstDiff, i, op, loB, hiB)
		bytesRead += br
		if ok {
			matches++
		}
	}
	return matches, bytesRead
}

// bwv1FilterDispatch appends matching row indices in strict ascending order
// using ARM64 NEON ByteSlice early stopping with 4x16B bank-0 ILP screening
// and direct UMOV lane extraction (zero stack store-to-load stalls, zero allocs warm).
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
	bytesRead := 0
	i := 0
	emit := func(idx int, res archsimd.Uint8x16) {
		u64 := res.ReshapeToUint64s()
		if lo64 := u64.GetElem(0); lo64 != 0 {
			for lo64 != 0 {
				sh := bits.TrailingZeros64(lo64) &^ 7
				dst = append(dst, uint32(idx+(sh>>3)))
				lo64 &^= uint64(0xff) << uint(sh)
			}
		}
		if hi64 := u64.GetElem(1); hi64 != 0 {
			for hi64 != 0 {
				sh := bits.TrailingZeros64(hi64) &^ 7
				dst = append(dst, uint32(idx+8+(sh>>3)))
				hi64 &^= uint64(0xff) << uint(sh)
			}
		}
	}
	b0 := banks[firstDiff]
	lo0 := loV[firstDiff]
	hi0 := hiV[firstDiff]

	resolveGT := func(idx int, res, eq archsimd.Uint8x16) {
		for b := firstDiff + 1; b < 8; b++ {
			col := archsimd.LoadUint8x16Array((*[16]uint8)(banks[b][idx : idx+16]))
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
		emit(idx, res)
	}
	resolveLT := func(idx int, res, eq archsimd.Uint8x16) {
		for b := firstDiff + 1; b < 8; b++ {
			col := archsimd.LoadUint8x16Array((*[16]uint8)(banks[b][idx : idx+16]))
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
		emit(idx, res)
	}
	resolveEq := func(idx int, eq archsimd.Uint8x16) {
		for b := firstDiff + 1; b < 8; b++ {
			col := archsimd.LoadUint8x16Array((*[16]uint8)(banks[b][idx : idx+16]))
			bytesRead += 16
			eq = eq.And(col.Equal(loV[b]).ToInt8x16().ConvertToUint8())
			if eq.ReduceMax() == 0 {
				return
			}
		}
		emit(idx, eq)
	}
	resolveBetween := func(idx int, active, eqLo, eqHi archsimd.Uint8x16) {
		for b := firstDiff + 1; b < 8; b++ {
			col := archsimd.LoadUint8x16Array((*[16]uint8)(banks[b][idx : idx+16]))
			bytesRead += 16
			active = active.AndNot(eqLo.And(col.Less(loV[b]).ToInt8x16().ConvertToUint8()))
			active = active.AndNot(eqHi.And(col.Greater(hiV[b]).ToInt8x16().ConvertToUint8()))
			if active.ReduceMax() == 0 {
				return
			}
			eqLo = eqLo.And(col.Equal(loV[b]).ToInt8x16().ConvertToUint8())
			eqHi = eqHi.And(col.Equal(hiV[b]).ToInt8x16().ConvertToUint8())
			if eqLo.Or(eqHi).ReduceMax() == 0 {
				break
			}
		}
		emit(idx, active)
	}

	switch op {
	case BWV1OpEq:
		for ; i+64 <= count; i += 64 {
			c0 := archsimd.LoadUint8x16Array((*[16]uint8)(b0[i : i+16]))
			c1 := archsimd.LoadUint8x16Array((*[16]uint8)(b0[i+16 : i+32]))
			c2 := archsimd.LoadUint8x16Array((*[16]uint8)(b0[i+32 : i+48]))
			c3 := archsimd.LoadUint8x16Array((*[16]uint8)(b0[i+48 : i+64]))
			bytesRead += 64
			e0 := c0.Equal(lo0).ToInt8x16().ConvertToUint8()
			e1 := c1.Equal(lo0).ToInt8x16().ConvertToUint8()
			e2 := c2.Equal(lo0).ToInt8x16().ConvertToUint8()
			e3 := c3.Equal(lo0).ToInt8x16().ConvertToUint8()
			if e0.Or(e1).Or(e2.Or(e3)).ReduceMax() == 0 {
				continue
			}
			if e0.ReduceMax() != 0 {
				resolveEq(i, e0)
			}
			if e1.ReduceMax() != 0 {
				resolveEq(i+16, e1)
			}
			if e2.ReduceMax() != 0 {
				resolveEq(i+32, e2)
			}
			if e3.ReduceMax() != 0 {
				resolveEq(i+48, e3)
			}
		}
		for ; i+16 <= count; i += 16 {
			col := archsimd.LoadUint8x16Array((*[16]uint8)(b0[i : i+16]))
			bytesRead += 16
			eq := col.Equal(lo0).ToInt8x16().ConvertToUint8()
			if eq.ReduceMax() != 0 {
				resolveEq(i, eq)
			}
		}
	case BWV1OpGT, BWV1OpGE:
		for ; i+64 <= count; i += 64 {
			c0 := archsimd.LoadUint8x16Array((*[16]uint8)(b0[i : i+16]))
			c1 := archsimd.LoadUint8x16Array((*[16]uint8)(b0[i+16 : i+32]))
			c2 := archsimd.LoadUint8x16Array((*[16]uint8)(b0[i+32 : i+48]))
			c3 := archsimd.LoadUint8x16Array((*[16]uint8)(b0[i+48 : i+64]))
			bytesRead += 64
			g0 := c0.Greater(lo0).ToInt8x16().ConvertToUint8()
			g1 := c1.Greater(lo0).ToInt8x16().ConvertToUint8()
			g2 := c2.Greater(lo0).ToInt8x16().ConvertToUint8()
			g3 := c3.Greater(lo0).ToInt8x16().ConvertToUint8()
			e0 := c0.Equal(lo0).ToInt8x16().ConvertToUint8()
			e1 := c1.Equal(lo0).ToInt8x16().ConvertToUint8()
			e2 := c2.Equal(lo0).ToInt8x16().ConvertToUint8()
			e3 := c3.Equal(lo0).ToInt8x16().ConvertToUint8()
			if g0.Or(g1).Or(g2.Or(g3)).Or(e0.Or(e1).Or(e2.Or(e3))).ReduceMax() == 0 {
				continue
			}
			if e0.ReduceMax() != 0 {
				resolveGT(i, g0, e0)
			} else if g0.ReduceMax() != 0 {
				emit(i, g0)
			}
			if e1.ReduceMax() != 0 {
				resolveGT(i+16, g1, e1)
			} else if g1.ReduceMax() != 0 {
				emit(i+16, g1)
			}
			if e2.ReduceMax() != 0 {
				resolveGT(i+32, g2, e2)
			} else if g2.ReduceMax() != 0 {
				emit(i+32, g2)
			}
			if e3.ReduceMax() != 0 {
				resolveGT(i+48, g3, e3)
			} else if g3.ReduceMax() != 0 {
				emit(i+48, g3)
			}
		}
		for ; i+16 <= count; i += 16 {
			col := archsimd.LoadUint8x16Array((*[16]uint8)(b0[i : i+16]))
			bytesRead += 16
			g := col.Greater(lo0).ToInt8x16().ConvertToUint8()
			e := col.Equal(lo0).ToInt8x16().ConvertToUint8()
			if e.ReduceMax() != 0 {
				resolveGT(i, g, e)
			} else if g.ReduceMax() != 0 {
				emit(i, g)
			}
		}
	case BWV1OpLT, BWV1OpLE:
		for ; i+64 <= count; i += 64 {
			c0 := archsimd.LoadUint8x16Array((*[16]uint8)(b0[i : i+16]))
			c1 := archsimd.LoadUint8x16Array((*[16]uint8)(b0[i+16 : i+32]))
			c2 := archsimd.LoadUint8x16Array((*[16]uint8)(b0[i+32 : i+48]))
			c3 := archsimd.LoadUint8x16Array((*[16]uint8)(b0[i+48 : i+64]))
			bytesRead += 64
			l0 := c0.Less(lo0).ToInt8x16().ConvertToUint8()
			l1 := c1.Less(lo0).ToInt8x16().ConvertToUint8()
			l2 := c2.Less(lo0).ToInt8x16().ConvertToUint8()
			l3 := c3.Less(lo0).ToInt8x16().ConvertToUint8()
			e0 := c0.Equal(lo0).ToInt8x16().ConvertToUint8()
			e1 := c1.Equal(lo0).ToInt8x16().ConvertToUint8()
			e2 := c2.Equal(lo0).ToInt8x16().ConvertToUint8()
			e3 := c3.Equal(lo0).ToInt8x16().ConvertToUint8()
			if l0.Or(l1).Or(l2.Or(l3)).Or(e0.Or(e1).Or(e2.Or(e3))).ReduceMax() == 0 {
				continue
			}
			if e0.ReduceMax() != 0 {
				resolveLT(i, l0, e0)
			} else if l0.ReduceMax() != 0 {
				emit(i, l0)
			}
			if e1.ReduceMax() != 0 {
				resolveLT(i+16, l1, e1)
			} else if l1.ReduceMax() != 0 {
				emit(i+16, l1)
			}
			if e2.ReduceMax() != 0 {
				resolveLT(i+32, l2, e2)
			} else if l2.ReduceMax() != 0 {
				emit(i+32, l2)
			}
			if e3.ReduceMax() != 0 {
				resolveLT(i+48, l3, e3)
			} else if l3.ReduceMax() != 0 {
				emit(i+48, l3)
			}
		}
		for ; i+16 <= count; i += 16 {
			col := archsimd.LoadUint8x16Array((*[16]uint8)(b0[i : i+16]))
			bytesRead += 16
			l := col.Less(lo0).ToInt8x16().ConvertToUint8()
			e := col.Equal(lo0).ToInt8x16().ConvertToUint8()
			if e.ReduceMax() != 0 {
				resolveLT(i, l, e)
			} else if l.ReduceMax() != 0 {
				emit(i, l)
			}
		}
	case BWV1OpBetween:
		if loB[firstDiff] <= hiB[firstDiff] {
			span0 := archsimd.BroadcastUint8x16(hiB[firstDiff] - loB[firstDiff])
			for ; i+64 <= count; i += 64 {
				c0 := archsimd.LoadUint8x16Array((*[16]uint8)(b0[i : i+16]))
				c1 := archsimd.LoadUint8x16Array((*[16]uint8)(b0[i+16 : i+32]))
				c2 := archsimd.LoadUint8x16Array((*[16]uint8)(b0[i+32 : i+48]))
				c3 := archsimd.LoadUint8x16Array((*[16]uint8)(b0[i+48 : i+64]))
				bytesRead += 64
				a0 := c0.Sub(lo0).LessEqual(span0).ToInt8x16().ConvertToUint8()
				a1 := c1.Sub(lo0).LessEqual(span0).ToInt8x16().ConvertToUint8()
				a2 := c2.Sub(lo0).LessEqual(span0).ToInt8x16().ConvertToUint8()
				a3 := c3.Sub(lo0).LessEqual(span0).ToInt8x16().ConvertToUint8()
				if a0.Or(a1).Or(a2.Or(a3)).ReduceMax() == 0 {
					continue
				}
				el0, eh0 := c0.Equal(lo0).ToInt8x16().ConvertToUint8(), c0.Equal(hi0).ToInt8x16().ConvertToUint8()
				el1, eh1 := c1.Equal(lo0).ToInt8x16().ConvertToUint8(), c1.Equal(hi0).ToInt8x16().ConvertToUint8()
				el2, eh2 := c2.Equal(lo0).ToInt8x16().ConvertToUint8(), c2.Equal(hi0).ToInt8x16().ConvertToUint8()
				el3, eh3 := c3.Equal(lo0).ToInt8x16().ConvertToUint8(), c3.Equal(hi0).ToInt8x16().ConvertToUint8()
				if el0.Or(eh0).ReduceMax() != 0 {
					resolveBetween(i, a0, el0, eh0)
				} else if a0.ReduceMax() != 0 {
					emit(i, a0)
				}
				if el1.Or(eh1).ReduceMax() != 0 {
					resolveBetween(i+16, a1, el1, eh1)
				} else if a1.ReduceMax() != 0 {
					emit(i+16, a1)
				}
				if el2.Or(eh2).ReduceMax() != 0 {
					resolveBetween(i+32, a2, el2, eh2)
				} else if a2.ReduceMax() != 0 {
					emit(i+32, a2)
				}
				if el3.Or(eh3).ReduceMax() != 0 {
					resolveBetween(i+48, a3, el3, eh3)
				} else if a3.ReduceMax() != 0 {
					emit(i+48, a3)
				}
			}
		}
		for ; i+16 <= count; i += 16 {
			col := archsimd.LoadUint8x16Array((*[16]uint8)(b0[i : i+16]))
			bytesRead += 16
			active := allOnes.AndNot(col.Less(lo0).ToInt8x16().ConvertToUint8()).AndNot(col.Greater(hi0).ToInt8x16().ConvertToUint8())
			if active.ReduceMax() == 0 {
				continue
			}
			eqLo := col.Equal(lo0).ToInt8x16().ConvertToUint8()
			eqHi := col.Equal(hi0).ToInt8x16().ConvertToUint8()
			if eqLo.Or(eqHi).ReduceMax() == 0 {
				emit(i, active)
				continue
			}
			resolveBetween(i, active, eqLo, eqHi)
		}
	default:
		return dst, 0
	}

	for ; i < count; i++ {
		ok, br := bwv1EvalRowScalar(banks, firstDiff, i, op, loB, hiB)
		bytesRead += br
		if ok {
			dst = append(dst, uint32(i))
		}
	}
	return dst, bytesRead
}
