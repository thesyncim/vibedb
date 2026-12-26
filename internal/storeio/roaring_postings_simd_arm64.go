//go:build go1.27 && !go1.28 && goexperiment.simd && arm64

package storeio

import "simd/archsimd"

// Direct NEON kernels over fixed 8,192-byte bitmap containers (512 × 16 B vectors,
// zero bounds checks inside loops, zero stack spills, branchless inner loops).
//
// Overflow analysis:
//   - Each byte's OnesCount() is in [0, 8].
//   - Accumulating 16 vectors into a Uint8x16 lane yields at most 16*8 = 128 <= 255.
//   - Widening into Uint16x8 and flushing at 4,096 B (max 32,768 bits <= 65,535)
//     and 8,192 B guarantees zero overflow even on an all-ones 65,536-bit bitmap.

func widenSumU8x16(acc archsimd.Uint16x8, x archsimd.Uint8x16) archsimd.Uint16x8 {
	return acc.Add(x.ExtendLo8ToUint16()).Add(x.HiToLo().ExtendLo8ToUint16())
}

func rpBitmapPopCount(b []byte) int {
	b = b[:vrpBmpBytes]
	total := 0
	for half := range 2 {
		h := (*[4096]byte)(b[half*4096 : half*4096+4096])
		var wsum archsimd.Uint16x8
		for c := range 4 {
			cb := (*[1024]byte)(h[c*1024 : c*1024+1024])
			var acc0, acc1, acc2, acc3 archsimd.Uint8x16
			for i := 0; i < 1024; i += 64 {
				acc0 = acc0.Add(archsimd.LoadUint8x16Array((*[16]uint8)(cb[i:])).OnesCount())
				acc1 = acc1.Add(archsimd.LoadUint8x16Array((*[16]uint8)(cb[i+16:])).OnesCount())
				acc2 = acc2.Add(archsimd.LoadUint8x16Array((*[16]uint8)(cb[i+32:])).OnesCount())
				acc3 = acc3.Add(archsimd.LoadUint8x16Array((*[16]uint8)(cb[i+48:])).OnesCount())
			}
			wsum = widenSumU8x16(wsum, acc0)
			wsum = widenSumU8x16(wsum, acc1)
			wsum = widenSumU8x16(wsum, acc2)
			wsum = widenSumU8x16(wsum, acc3)
		}
		total += int(wsum.ReduceSum())
	}
	return total
}

func rpBitmapAndCount(a, b []byte) int {
	a = a[:vrpBmpBytes]
	b = b[:vrpBmpBytes]
	total := 0
	for half := range 2 {
		ha := (*[4096]byte)(a[half*4096 : half*4096+4096])
		hb := (*[4096]byte)(b[half*4096 : half*4096+4096])
		var wsum archsimd.Uint16x8
		for c := range 4 {
			ca := (*[1024]byte)(ha[c*1024 : c*1024+1024])
			cb := (*[1024]byte)(hb[c*1024 : c*1024+1024])
			var acc0, acc1, acc2, acc3 archsimd.Uint8x16
			for i := 0; i < 1024; i += 64 {
				acc0 = acc0.Add(archsimd.LoadUint8x16Array((*[16]uint8)(ca[i:])).And(archsimd.LoadUint8x16Array((*[16]uint8)(cb[i:]))).OnesCount())
				acc1 = acc1.Add(archsimd.LoadUint8x16Array((*[16]uint8)(ca[i+16:])).And(archsimd.LoadUint8x16Array((*[16]uint8)(cb[i+16:]))).OnesCount())
				acc2 = acc2.Add(archsimd.LoadUint8x16Array((*[16]uint8)(ca[i+32:])).And(archsimd.LoadUint8x16Array((*[16]uint8)(cb[i+32:]))).OnesCount())
				acc3 = acc3.Add(archsimd.LoadUint8x16Array((*[16]uint8)(ca[i+48:])).And(archsimd.LoadUint8x16Array((*[16]uint8)(cb[i+48:]))).OnesCount())
			}
			wsum = widenSumU8x16(wsum, acc0)
			wsum = widenSumU8x16(wsum, acc1)
			wsum = widenSumU8x16(wsum, acc2)
			wsum = widenSumU8x16(wsum, acc3)
		}
		total += int(wsum.ReduceSum())
	}
	return total
}

func rpBitmapAndInto(dst, a, b []byte) int {
	dst = dst[:vrpBmpBytes]
	a = a[:vrpBmpBytes]
	b = b[:vrpBmpBytes]
	total := 0
	for half := range 2 {
		hd := (*[4096]byte)(dst[half*4096 : half*4096+4096])
		ha := (*[4096]byte)(a[half*4096 : half*4096+4096])
		hb := (*[4096]byte)(b[half*4096 : half*4096+4096])
		var wsum archsimd.Uint16x8
		for c := range 4 {
			cd := (*[1024]byte)(hd[c*1024 : c*1024+1024])
			ca := (*[1024]byte)(ha[c*1024 : c*1024+1024])
			cb := (*[1024]byte)(hb[c*1024 : c*1024+1024])
			var acc0, acc1, acc2, acc3 archsimd.Uint8x16
			for i := 0; i < 1024; i += 64 {
				r0 := archsimd.LoadUint8x16Array((*[16]uint8)(ca[i:])).And(archsimd.LoadUint8x16Array((*[16]uint8)(cb[i:])))
				r1 := archsimd.LoadUint8x16Array((*[16]uint8)(ca[i+16:])).And(archsimd.LoadUint8x16Array((*[16]uint8)(cb[i+16:])))
				r2 := archsimd.LoadUint8x16Array((*[16]uint8)(ca[i+32:])).And(archsimd.LoadUint8x16Array((*[16]uint8)(cb[i+32:])))
				r3 := archsimd.LoadUint8x16Array((*[16]uint8)(ca[i+48:])).And(archsimd.LoadUint8x16Array((*[16]uint8)(cb[i+48:])))
				r0.StoreArray((*[16]uint8)(cd[i:]))
				r1.StoreArray((*[16]uint8)(cd[i+16:]))
				r2.StoreArray((*[16]uint8)(cd[i+32:]))
				r3.StoreArray((*[16]uint8)(cd[i+48:]))
				acc0 = acc0.Add(r0.OnesCount())
				acc1 = acc1.Add(r1.OnesCount())
				acc2 = acc2.Add(r2.OnesCount())
				acc3 = acc3.Add(r3.OnesCount())
			}
			wsum = widenSumU8x16(wsum, acc0)
			wsum = widenSumU8x16(wsum, acc1)
			wsum = widenSumU8x16(wsum, acc2)
			wsum = widenSumU8x16(wsum, acc3)
		}
		total += int(wsum.ReduceSum())
	}
	return total
}

func rpBitmapOrInto(dst, a, b []byte) int {
	dst = dst[:vrpBmpBytes]
	a = a[:vrpBmpBytes]
	b = b[:vrpBmpBytes]
	total := 0
	for half := range 2 {
		hd := (*[4096]byte)(dst[half*4096 : half*4096+4096])
		ha := (*[4096]byte)(a[half*4096 : half*4096+4096])
		hb := (*[4096]byte)(b[half*4096 : half*4096+4096])
		var wsum archsimd.Uint16x8
		for c := range 4 {
			cd := (*[1024]byte)(hd[c*1024 : c*1024+1024])
			ca := (*[1024]byte)(ha[c*1024 : c*1024+1024])
			cb := (*[1024]byte)(hb[c*1024 : c*1024+1024])
			var acc0, acc1, acc2, acc3 archsimd.Uint8x16
			for i := 0; i < 1024; i += 64 {
				r0 := archsimd.LoadUint8x16Array((*[16]uint8)(ca[i:])).Or(archsimd.LoadUint8x16Array((*[16]uint8)(cb[i:])))
				r1 := archsimd.LoadUint8x16Array((*[16]uint8)(ca[i+16:])).Or(archsimd.LoadUint8x16Array((*[16]uint8)(cb[i+16:])))
				r2 := archsimd.LoadUint8x16Array((*[16]uint8)(ca[i+32:])).Or(archsimd.LoadUint8x16Array((*[16]uint8)(cb[i+32:])))
				r3 := archsimd.LoadUint8x16Array((*[16]uint8)(ca[i+48:])).Or(archsimd.LoadUint8x16Array((*[16]uint8)(cb[i+48:])))
				r0.StoreArray((*[16]uint8)(cd[i:]))
				r1.StoreArray((*[16]uint8)(cd[i+16:]))
				r2.StoreArray((*[16]uint8)(cd[i+32:]))
				r3.StoreArray((*[16]uint8)(cd[i+48:]))
				acc0 = acc0.Add(r0.OnesCount())
				acc1 = acc1.Add(r1.OnesCount())
				acc2 = acc2.Add(r2.OnesCount())
				acc3 = acc3.Add(r3.OnesCount())
			}
			wsum = widenSumU8x16(wsum, acc0)
			wsum = widenSumU8x16(wsum, acc1)
			wsum = widenSumU8x16(wsum, acc2)
			wsum = widenSumU8x16(wsum, acc3)
		}
		total += int(wsum.ReduceSum())
	}
	return total
}

func rpBitmapAndNotInto(dst, a, b []byte) int {
	dst = dst[:vrpBmpBytes]
	a = a[:vrpBmpBytes]
	b = b[:vrpBmpBytes]
	total := 0
	for half := range 2 {
		hd := (*[4096]byte)(dst[half*4096 : half*4096+4096])
		ha := (*[4096]byte)(a[half*4096 : half*4096+4096])
		hb := (*[4096]byte)(b[half*4096 : half*4096+4096])
		var wsum archsimd.Uint16x8
		for c := range 4 {
			cd := (*[1024]byte)(hd[c*1024 : c*1024+1024])
			ca := (*[1024]byte)(ha[c*1024 : c*1024+1024])
			cb := (*[1024]byte)(hb[c*1024 : c*1024+1024])
			var acc0, acc1, acc2, acc3 archsimd.Uint8x16
			for i := 0; i < 1024; i += 64 {
				r0 := archsimd.LoadUint8x16Array((*[16]uint8)(ca[i:])).AndNot(archsimd.LoadUint8x16Array((*[16]uint8)(cb[i:])))
				r1 := archsimd.LoadUint8x16Array((*[16]uint8)(ca[i+16:])).AndNot(archsimd.LoadUint8x16Array((*[16]uint8)(cb[i+16:])))
				r2 := archsimd.LoadUint8x16Array((*[16]uint8)(ca[i+32:])).AndNot(archsimd.LoadUint8x16Array((*[16]uint8)(cb[i+32:])))
				r3 := archsimd.LoadUint8x16Array((*[16]uint8)(ca[i+48:])).AndNot(archsimd.LoadUint8x16Array((*[16]uint8)(cb[i+48:])))
				r0.StoreArray((*[16]uint8)(cd[i:]))
				r1.StoreArray((*[16]uint8)(cd[i+16:]))
				r2.StoreArray((*[16]uint8)(cd[i+32:]))
				r3.StoreArray((*[16]uint8)(cd[i+48:]))
				acc0 = acc0.Add(r0.OnesCount())
				acc1 = acc1.Add(r1.OnesCount())
				acc2 = acc2.Add(r2.OnesCount())
				acc3 = acc3.Add(r3.OnesCount())
			}
			wsum = widenSumU8x16(wsum, acc0)
			wsum = widenSumU8x16(wsum, acc1)
			wsum = widenSumU8x16(wsum, acc2)
			wsum = widenSumU8x16(wsum, acc3)
		}
		total += int(wsum.ReduceSum())
	}
	return total
}

// rpBitmapAndAndNotInto computes dstAnd = a & b and dstAndNot = a &^ b along
// with both exact popcounts in a single pass over a and b.
func rpBitmapAndAndNotInto(dstAnd, dstAndNot, a, b []byte) (int, int) {
	dstAnd = dstAnd[:vrpBmpBytes]
	dstAndNot = dstAndNot[:vrpBmpBytes]
	a = a[:vrpBmpBytes]
	b = b[:vrpBmpBytes]
	totalAnd, totalNot := 0, 0
	for half := range 2 {
		hda := (*[4096]byte)(dstAnd[half*4096 : half*4096+4096])
		hdn := (*[4096]byte)(dstAndNot[half*4096 : half*4096+4096])
		ha := (*[4096]byte)(a[half*4096 : half*4096+4096])
		hb := (*[4096]byte)(b[half*4096 : half*4096+4096])
		var wsumAnd, wsumNot archsimd.Uint16x8
		for c := range 8 {
			cda := (*[512]byte)(hda[c*512 : c*512+512])
			cdn := (*[512]byte)(hdn[c*512 : c*512+512])
			ca := (*[512]byte)(ha[c*512 : c*512+512])
			cb := (*[512]byte)(hb[c*512 : c*512+512])
			var accA0, accA1, accN0, accN1 archsimd.Uint8x16
			for i := 0; i < 512; i += 32 {
				x0 := archsimd.LoadUint8x16Array((*[16]uint8)(ca[i:]))
				y0 := archsimd.LoadUint8x16Array((*[16]uint8)(cb[i:]))
				x1 := archsimd.LoadUint8x16Array((*[16]uint8)(ca[i+16:]))
				y1 := archsimd.LoadUint8x16Array((*[16]uint8)(cb[i+16:]))
				ra0 := x0.And(y0)
				rn0 := x0.AndNot(y0)
				ra1 := x1.And(y1)
				rn1 := x1.AndNot(y1)
				ra0.StoreArray((*[16]uint8)(cda[i:]))
				rn0.StoreArray((*[16]uint8)(cdn[i:]))
				ra1.StoreArray((*[16]uint8)(cda[i+16:]))
				rn1.StoreArray((*[16]uint8)(cdn[i+16:]))
				accA0 = accA0.Add(ra0.OnesCount())
				accN0 = accN0.Add(rn0.OnesCount())
				accA1 = accA1.Add(ra1.OnesCount())
				accN1 = accN1.Add(rn1.OnesCount())
			}
			wsumAnd = widenSumU8x16(wsumAnd, accA0)
			wsumAnd = widenSumU8x16(wsumAnd, accA1)
			wsumNot = widenSumU8x16(wsumNot, accN0)
			wsumNot = widenSumU8x16(wsumNot, accN1)
		}
		totalAnd += int(wsumAnd.ReduceSum())
		totalNot += int(wsumNot.ReduceSum())
	}
	return totalAnd, totalNot
}

func rpArrayContainsU16(data []byte, n int, x uint16) bool {
	if n > 32 {
		return rpArrayContainsBinaryU16(data, n, x)
	}
	needle := archsimd.BroadcastUint16x8(x)
	i := 0
	for i+8 <= n {
		eq := archsimd.LoadUint8x16Array((*[16]uint8)(data[i*2:])).ReshapeToUint16s().Equal(needle)
		w := eq.ToInt16x8().ToBits().ReshapeToUint64s()
		if w.GetElem(0)|w.GetElem(1) != 0 {
			return true
		}
		i += 8
	}
	for ; i < n; i++ {
		if uint16(data[i*2])|uint16(data[i*2+1])<<8 == x {
			return true
		}
	}
	return false
}

func rpArrayAndCountU16(a []byte, nA int, b []byte, nB int) int {
	return rpArrayAndCountScalar(a, nA, b, nB)
}

func rpArrayAndU16Into(dst []uint16, a []byte, nA int, b []byte, nB int) []uint16 {
	return rpArrayAndU16IntoScalar(dst, a, nA, b, nB)
}
