//go:build go1.27 && !go1.28 && goexperiment.simd && arm64

package storeio

import (
	"math/bits"
	"simd/archsimd"
)

func bwv1EvalDispatch(
	dst []uint32, banks *[8][]byte, firstDiff, count int, op BWV1Op, loB, hiB [8]byte, collect bool,
) ([]uint32, int, int) {
	if count < 16 || firstDiff >= 8 {
		if collect {
			out, br := bwv1FilterScalar(dst, banks, firstDiff, count, op, loB, hiB)
			return out, 0, br
		}
		m, br := bwv1CountScalar(banks, firstDiff, count, op, loB, hiB)
		return dst, m, br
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
	steps0, steps1, flushes, matches := 0, 0, 0, 0
	flushAcc := func(a archsimd.Uint8x16) {
		acc16 = acc16.Add(a.ExtendLo8ToUint16()).Add(a.HiToLo().ExtendLo8ToUint16())
	}
	drain16 := func() {
		matches += int(acc16.ExtendLo4ToUint32().Add(acc16.HiToLo().ExtendLo4ToUint32()).ReduceSum())
		acc16 = archsimd.Uint16x8{}
		flushes = 0
	}
	emitMask := func(idx int, res archsimd.Uint8x16) {
		if !collect {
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
			return
		}
		u64 := res.ReshapeToUint64s()
		for half := range 2 {
			w := u64.GetElem(uint8(half))
			base := idx + half*8
			for w != 0 {
				sh := bits.TrailingZeros64(w) &^ 7
				dst = append(dst, uint32(base+(sh>>3)))
				w &^= uint64(0xff) << uint(sh)
			}
		}
	}
	emitPair := func(idx int, r0, r1 archsimd.Uint8x16) {
		if collect {
			if r0.ReduceMax() != 0 {
				emitMask(idx, r0)
			}
			if r1.ReduceMax() != 0 {
				emitMask(idx+16, r1)
			}
			return
		}
		acc0 = acc0.Sub(r0)
		acc1 = acc1.Sub(r1)
		steps0++
		steps1++
		if steps0 == 127 {
			flushAcc(acc0)
			flushAcc(acc1)
			acc0, acc1 = archsimd.Uint8x16{}, archsimd.Uint8x16{}
			steps0, steps1 = 0, 0
			flushes += 2
			if flushes >= 128 {
				drain16()
			}
		}
	}

	b0 := banks[firstDiff]
	lo0, hi0 := loV[firstDiff], hiV[firstDiff]
	bytesRead, i := 0, 0
	load := func(b, idx int) archsimd.Uint8x16 {
		bytesRead += 16
		return archsimd.LoadUint8x16Array((*[16]uint8)(banks[b][idx : idx+16]))
	}
	resolveEq := func(idx int, eq archsimd.Uint8x16) {
		for b := firstDiff + 1; b < 8; b++ {
			eq = eq.And(load(b, idx).Equal(loV[b]).ToInt8x16().ConvertToUint8())
			if eq.ReduceMax() == 0 {
				return
			}
		}
		emitMask(idx, eq)
	}
	resolveOrd := func(idx int, res, eq archsimd.Uint8x16, gt, incl bool) {
		for b := firstDiff + 1; b < 8; b++ {
			col := load(b, idx)
			var cmp archsimd.Uint8x16
			if gt {
				cmp = col.Greater(loV[b]).ToInt8x16().ConvertToUint8()
			} else {
				cmp = col.Less(loV[b]).ToInt8x16().ConvertToUint8()
			}
			res = res.Or(eq.And(cmp))
			eq = eq.And(col.Equal(loV[b]).ToInt8x16().ConvertToUint8())
			if eq.ReduceMax() == 0 {
				break
			}
		}
		if incl {
			res = res.Or(eq)
		}
		emitMask(idx, res)
	}
	resolveBetween := func(idx int, active, eqLo, eqHi archsimd.Uint8x16) {
		for b := firstDiff + 1; b < 8; b++ {
			col := load(b, idx)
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
		emitMask(idx, active)
	}

	switch op {
	case BWV1OpEq:
		for ; i+64 <= count; i += 64 {
			bytesRead += 64
			e0 := archsimd.LoadUint8x16Array((*[16]uint8)(b0[i : i+16])).Equal(lo0).ToInt8x16().ConvertToUint8()
			e1 := archsimd.LoadUint8x16Array((*[16]uint8)(b0[i+16 : i+32])).Equal(lo0).ToInt8x16().ConvertToUint8()
			e2 := archsimd.LoadUint8x16Array((*[16]uint8)(b0[i+32 : i+48])).Equal(lo0).ToInt8x16().ConvertToUint8()
			e3 := archsimd.LoadUint8x16Array((*[16]uint8)(b0[i+48 : i+64])).Equal(lo0).ToInt8x16().ConvertToUint8()
			if e0.Or(e1).Or(e2.Or(e3)).ReduceMax() == 0 {
				continue
			}
			if firstDiff+1 == 8 {
				emitPair(i, e0, e1)
				emitPair(i+32, e2, e3)
				continue
			}
			for k, e := range [4]archsimd.Uint8x16{e0, e1, e2, e3} {
				if e.ReduceMax() != 0 {
					resolveEq(i+k*16, e)
				}
			}
		}
		for ; i+16 <= count; i += 16 {
			bytesRead += 16
			eq := archsimd.LoadUint8x16Array((*[16]uint8)(b0[i : i+16])).Equal(lo0).ToInt8x16().ConvertToUint8()
			if eq.ReduceMax() != 0 {
				resolveEq(i, eq)
			}
		}
	case BWV1OpGT, BWV1OpGE, BWV1OpLT, BWV1OpLE:
		gt := op == BWV1OpGT || op == BWV1OpGE
		incl := op == BWV1OpGE || op == BWV1OpLE
		cmp0 := func(c archsimd.Uint8x16) archsimd.Uint8x16 {
			if gt {
				return c.Greater(lo0).ToInt8x16().ConvertToUint8()
			}
			return c.Less(lo0).ToInt8x16().ConvertToUint8()
		}
		for ; i+64 <= count; i += 64 {
			bytesRead += 64
			c0 := archsimd.LoadUint8x16Array((*[16]uint8)(b0[i : i+16]))
			c1 := archsimd.LoadUint8x16Array((*[16]uint8)(b0[i+16 : i+32]))
			c2 := archsimd.LoadUint8x16Array((*[16]uint8)(b0[i+32 : i+48]))
			c3 := archsimd.LoadUint8x16Array((*[16]uint8)(b0[i+48 : i+64]))
			r := [4]archsimd.Uint8x16{cmp0(c0), cmp0(c1), cmp0(c2), cmp0(c3)}
			e := [4]archsimd.Uint8x16{
				c0.Equal(lo0).ToInt8x16().ConvertToUint8(),
				c1.Equal(lo0).ToInt8x16().ConvertToUint8(),
				c2.Equal(lo0).ToInt8x16().ConvertToUint8(),
				c3.Equal(lo0).ToInt8x16().ConvertToUint8(),
			}
			if e[0].Or(e[1]).Or(e[2].Or(e[3])).ReduceMax() == 0 {
				emitPair(i, r[0], r[1])
				emitPair(i+32, r[2], r[3])
				continue
			}
			for k := range 4 {
				if e[k].ReduceMax() != 0 {
					resolveOrd(i+k*16, r[k], e[k], gt, incl)
				} else if !collect || r[k].ReduceMax() != 0 {
					emitMask(i+k*16, r[k])
				}
			}
		}
		for ; i+16 <= count; i += 16 {
			bytesRead += 16
			col := archsimd.LoadUint8x16Array((*[16]uint8)(b0[i : i+16]))
			res := cmp0(col)
			eq := col.Equal(lo0).ToInt8x16().ConvertToUint8()
			if eq.ReduceMax() != 0 {
				resolveOrd(i, res, eq, gt, incl)
			} else if !collect || res.ReduceMax() != 0 {
				emitMask(i, res)
			}
		}
	case BWV1OpBetween:
		if loB[firstDiff] <= hiB[firstDiff] {
			span0 := archsimd.BroadcastUint8x16(hiB[firstDiff] - loB[firstDiff])
			for ; i+64 <= count; i += 64 {
				bytesRead += 64
				c := [4]archsimd.Uint8x16{
					archsimd.LoadUint8x16Array((*[16]uint8)(b0[i : i+16])),
					archsimd.LoadUint8x16Array((*[16]uint8)(b0[i+16 : i+32])),
					archsimd.LoadUint8x16Array((*[16]uint8)(b0[i+32 : i+48])),
					archsimd.LoadUint8x16Array((*[16]uint8)(b0[i+48 : i+64])),
				}
				a := [4]archsimd.Uint8x16{
					c[0].Sub(lo0).LessEqual(span0).ToInt8x16().ConvertToUint8(),
					c[1].Sub(lo0).LessEqual(span0).ToInt8x16().ConvertToUint8(),
					c[2].Sub(lo0).LessEqual(span0).ToInt8x16().ConvertToUint8(),
					c[3].Sub(lo0).LessEqual(span0).ToInt8x16().ConvertToUint8(),
				}
				if collect && a[0].Or(a[1]).Or(a[2].Or(a[3])).ReduceMax() == 0 {
					continue
				}
				el := [4]archsimd.Uint8x16{
					c[0].Equal(lo0).ToInt8x16().ConvertToUint8(),
					c[1].Equal(lo0).ToInt8x16().ConvertToUint8(),
					c[2].Equal(lo0).ToInt8x16().ConvertToUint8(),
					c[3].Equal(lo0).ToInt8x16().ConvertToUint8(),
				}
				eh := [4]archsimd.Uint8x16{
					c[0].Equal(hi0).ToInt8x16().ConvertToUint8(),
					c[1].Equal(hi0).ToInt8x16().ConvertToUint8(),
					c[2].Equal(hi0).ToInt8x16().ConvertToUint8(),
					c[3].Equal(hi0).ToInt8x16().ConvertToUint8(),
				}
				if el[0].Or(eh[0]).Or(el[1].Or(eh[1])).Or(el[2].Or(eh[2]).Or(el[3].Or(eh[3]))).ReduceMax() == 0 {
					emitPair(i, a[0], a[1])
					emitPair(i+32, a[2], a[3])
					continue
				}
				for k := range 4 {
					if el[k].Or(eh[k]).ReduceMax() != 0 {
						resolveBetween(i+k*16, a[k], el[k], eh[k])
					} else if !collect || a[k].ReduceMax() != 0 {
						emitMask(i+k*16, a[k])
					}
				}
			}
		}
		for ; i+16 <= count; i += 16 {
			bytesRead += 16
			col := archsimd.LoadUint8x16Array((*[16]uint8)(b0[i : i+16]))
			active := allOnes.AndNot(col.Less(lo0).ToInt8x16().ConvertToUint8()).AndNot(col.Greater(hi0).ToInt8x16().ConvertToUint8())
			if active.ReduceMax() == 0 {
				continue
			}
			eqLo := col.Equal(lo0).ToInt8x16().ConvertToUint8()
			eqHi := col.Equal(hi0).ToInt8x16().ConvertToUint8()
			if eqLo.Or(eqHi).ReduceMax() != 0 {
				resolveBetween(i, active, eqLo, eqHi)
			} else {
				emitMask(i, active)
			}
		}
	default:
		return dst, 0, 0
	}

	if !collect {
		if steps0 > 0 {
			flushAcc(acc0)
		}
		if steps1 > 0 {
			flushAcc(acc1)
		}
		drain16()
	}
	for ; i < count; i++ {
		ok, br := bwv1EvalRowScalar(banks, firstDiff, i, op, loB, hiB)
		bytesRead += br
		if ok {
			if collect {
				dst = append(dst, uint32(i))
			} else {
				matches++
			}
		}
	}
	return dst, matches, bytesRead
}

func bwv1CountDispatch(banks *[8][]byte, firstDiff, count int, op BWV1Op, loB, hiB [8]byte) (int, int) {
	_, matches, br := bwv1EvalDispatch(nil, banks, firstDiff, count, op, loB, hiB, false)
	return matches, br
}

func bwv1FilterDispatch(dst []uint32, banks *[8][]byte, firstDiff, count int, op BWV1Op, loB, hiB [8]byte) ([]uint32, int) {
	out, _, br := bwv1EvalDispatch(dst, banks, firstDiff, count, op, loB, hiB, true)
	return out, br
}
