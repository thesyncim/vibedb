//go:build go1.27 && !go1.28 && goexperiment.simd && arm64

package storeio

import "simd/archsimd"

// Direct NEON kernels over fixed 8,192-byte bitmap containers (512 × 16 B vectors,
// zero bounds checks inside loops, zero stack spills).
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
	_ = b[vrpBmpBytes-1]
	var acc0, acc1, acc2, acc3 archsimd.Uint8x16
	var wsum archsimd.Uint16x8
	total := 0
	for i := 0; i < vrpBmpBytes; i += 64 {
		acc0 = acc0.Add(archsimd.LoadUint8x16Array((*[16]uint8)(b[i:])).OnesCount())
		acc1 = acc1.Add(archsimd.LoadUint8x16Array((*[16]uint8)(b[i+16:])).OnesCount())
		acc2 = acc2.Add(archsimd.LoadUint8x16Array((*[16]uint8)(b[i+32:])).OnesCount())
		acc3 = acc3.Add(archsimd.LoadUint8x16Array((*[16]uint8)(b[i+48:])).OnesCount())
		if (i+64)&1023 == 0 {
			wsum = widenSumU8x16(wsum, acc0)
			wsum = widenSumU8x16(wsum, acc1)
			wsum = widenSumU8x16(wsum, acc2)
			wsum = widenSumU8x16(wsum, acc3)
			acc0 = archsimd.Uint8x16{}
			acc1 = archsimd.Uint8x16{}
			acc2 = archsimd.Uint8x16{}
			acc3 = archsimd.Uint8x16{}
			if (i+64)&4095 == 0 {
				total += int(wsum.ReduceSum())
				wsum = archsimd.Uint16x8{}
			}
		}
	}
	return total
}

func rpBitmapAndCount(a, b []byte) int {
	_ = a[vrpBmpBytes-1]
	_ = b[vrpBmpBytes-1]
	var acc0, acc1, acc2, acc3 archsimd.Uint8x16
	var wsum archsimd.Uint16x8
	total := 0
	for i := 0; i < vrpBmpBytes; i += 64 {
		acc0 = acc0.Add(archsimd.LoadUint8x16Array((*[16]uint8)(a[i:])).And(archsimd.LoadUint8x16Array((*[16]uint8)(b[i:]))).OnesCount())
		acc1 = acc1.Add(archsimd.LoadUint8x16Array((*[16]uint8)(a[i+16:])).And(archsimd.LoadUint8x16Array((*[16]uint8)(b[i+16:]))).OnesCount())
		acc2 = acc2.Add(archsimd.LoadUint8x16Array((*[16]uint8)(a[i+32:])).And(archsimd.LoadUint8x16Array((*[16]uint8)(b[i+32:]))).OnesCount())
		acc3 = acc3.Add(archsimd.LoadUint8x16Array((*[16]uint8)(a[i+48:])).And(archsimd.LoadUint8x16Array((*[16]uint8)(b[i+48:]))).OnesCount())
		if (i+64)&1023 == 0 {
			wsum = widenSumU8x16(wsum, acc0)
			wsum = widenSumU8x16(wsum, acc1)
			wsum = widenSumU8x16(wsum, acc2)
			wsum = widenSumU8x16(wsum, acc3)
			acc0 = archsimd.Uint8x16{}
			acc1 = archsimd.Uint8x16{}
			acc2 = archsimd.Uint8x16{}
			acc3 = archsimd.Uint8x16{}
			if (i+64)&4095 == 0 {
				total += int(wsum.ReduceSum())
				wsum = archsimd.Uint16x8{}
			}
		}
	}
	return total
}

func rpBitmapAndInto(dst, a, b []byte) int {
	_ = dst[vrpBmpBytes-1]
	_ = a[vrpBmpBytes-1]
	_ = b[vrpBmpBytes-1]
	var acc0, acc1 archsimd.Uint8x16
	var wsum archsimd.Uint16x8
	total := 0
	for i := 0; i < vrpBmpBytes; i += 32 {
		r0 := archsimd.LoadUint8x16Array((*[16]uint8)(a[i:])).And(archsimd.LoadUint8x16Array((*[16]uint8)(b[i:])))
		r1 := archsimd.LoadUint8x16Array((*[16]uint8)(a[i+16:])).And(archsimd.LoadUint8x16Array((*[16]uint8)(b[i+16:])))
		r0.StoreArray((*[16]uint8)(dst[i:]))
		r1.StoreArray((*[16]uint8)(dst[i+16:]))
		acc0 = acc0.Add(r0.OnesCount())
		acc1 = acc1.Add(r1.OnesCount())
		if (i+32)&511 == 0 {
			wsum = widenSumU8x16(wsum, acc0)
			wsum = widenSumU8x16(wsum, acc1)
			acc0 = archsimd.Uint8x16{}
			acc1 = archsimd.Uint8x16{}
			if (i+32)&4095 == 0 {
				total += int(wsum.ReduceSum())
				wsum = archsimd.Uint16x8{}
			}
		}
	}
	return total
}

func rpBitmapOrInto(dst, a, b []byte) int {
	_ = dst[vrpBmpBytes-1]
	_ = a[vrpBmpBytes-1]
	_ = b[vrpBmpBytes-1]
	var acc0, acc1 archsimd.Uint8x16
	var wsum archsimd.Uint16x8
	total := 0
	for i := 0; i < vrpBmpBytes; i += 32 {
		r0 := archsimd.LoadUint8x16Array((*[16]uint8)(a[i:])).Or(archsimd.LoadUint8x16Array((*[16]uint8)(b[i:])))
		r1 := archsimd.LoadUint8x16Array((*[16]uint8)(a[i+16:])).Or(archsimd.LoadUint8x16Array((*[16]uint8)(b[i+16:])))
		r0.StoreArray((*[16]uint8)(dst[i:]))
		r1.StoreArray((*[16]uint8)(dst[i+16:]))
		acc0 = acc0.Add(r0.OnesCount())
		acc1 = acc1.Add(r1.OnesCount())
		if (i+32)&511 == 0 {
			wsum = widenSumU8x16(wsum, acc0)
			wsum = widenSumU8x16(wsum, acc1)
			acc0 = archsimd.Uint8x16{}
			acc1 = archsimd.Uint8x16{}
			if (i+32)&4095 == 0 {
				total += int(wsum.ReduceSum())
				wsum = archsimd.Uint16x8{}
			}
		}
	}
	return total
}

func rpBitmapAndNotInto(dst, a, b []byte) int {
	_ = dst[vrpBmpBytes-1]
	_ = a[vrpBmpBytes-1]
	_ = b[vrpBmpBytes-1]
	var acc0, acc1 archsimd.Uint8x16
	var wsum archsimd.Uint16x8
	total := 0
	for i := 0; i < vrpBmpBytes; i += 32 {
		r0 := archsimd.LoadUint8x16Array((*[16]uint8)(a[i:])).AndNot(archsimd.LoadUint8x16Array((*[16]uint8)(b[i:])))
		r1 := archsimd.LoadUint8x16Array((*[16]uint8)(a[i+16:])).AndNot(archsimd.LoadUint8x16Array((*[16]uint8)(b[i+16:])))
		r0.StoreArray((*[16]uint8)(dst[i:]))
		r1.StoreArray((*[16]uint8)(dst[i+16:]))
		acc0 = acc0.Add(r0.OnesCount())
		acc1 = acc1.Add(r1.OnesCount())
		if (i+32)&511 == 0 {
			wsum = widenSumU8x16(wsum, acc0)
			wsum = widenSumU8x16(wsum, acc1)
			acc0 = archsimd.Uint8x16{}
			acc1 = archsimd.Uint8x16{}
			if (i+32)&4095 == 0 {
				total += int(wsum.ReduceSum())
				wsum = archsimd.Uint16x8{}
			}
		}
	}
	return total
}

func rpArrayContainsU16(data []byte, n int, x uint16) bool {
	if n > 32 {
		return rpArrayContainsBinaryU16(data, n, x)
	}
	needle := archsimd.BroadcastUint16x8(x)
	i := 0
	for i+8 <= n {
		eq := archsimd.LoadUint8x16Array((*[16]uint8)(data[i*2:])).ReshapeToUint16s().Equal(needle)
		if eq.ToInt16x8().ToBits().ReduceMax() != 0 {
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
