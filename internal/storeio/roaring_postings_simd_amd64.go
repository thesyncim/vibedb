//go:build go1.27 && !go1.28 && goexperiment.simd && amd64

package storeio

import "simd/archsimd"

// Direct AVX2 kernels over fixed 8,192-byte bitmap containers (256 × 32 B vectors),
// guarded by archsimd.X86.AVX2() with exact scalar fallback.

var (
	rpHasOnesCount = archsimd.X86.AVX512BITALG()
	rpNibbleCounts = [32]uint8{0, 1, 1, 2, 1, 2, 2, 3, 1, 2, 2, 3, 2, 3, 3, 4, 0, 1, 1, 2, 1, 2, 2, 3, 1, 2, 2, 3, 2, 3, 3, 4}
)

// rpOnesCount counts the set bits of each byte. Uint8x32.OnesCount is an
// AVX-512 instruction, so processors without it look up both nibbles.
func rpOnesCount(v archsimd.Uint8x32) archsimd.Uint8x32 {
	if rpHasOnesCount {
		return v.OnesCount()
	}
	counts, nibble := archsimd.LoadUint8x32Array(&rpNibbleCounts), archsimd.BroadcastUint8x32(15)
	high := v.ReshapeToUint16s().ShiftAllRight(4).ReshapeToUint8s().And(nibble)
	return counts.PermuteOrZeroGrouped(v.And(nibble).AsInt8x32()).Add(counts.PermuteOrZeroGrouped(high.AsInt8x32()))
}

func rpBitmapPopCount(b []byte) int {
	if !archsimd.X86.AVX2() {
		return rpBitmapPopCountScalar(b)
	}
	_ = b[vrpBmpBytes-1]
	var acc0, acc1 archsimd.Uint8x32
	total := 0
	for i := 0; i < vrpBmpBytes; i += 64 {
		v0 := rpOnesCount(archsimd.LoadUint8x32Array((*[32]uint8)(b[i:])))
		v1 := rpOnesCount(archsimd.LoadUint8x32Array((*[32]uint8)(b[i+32:])))
		acc0 = acc0.Add(v0)
		acc1 = acc1.Add(v1)
		if (i+64)&1023 == 0 {
			var out [32]uint8
			acc0.StoreArray(&out)
			for _, x := range out {
				total += int(x)
			}
			acc1.StoreArray(&out)
			for _, x := range out {
				total += int(x)
			}
			acc0 = archsimd.Uint8x32{}
			acc1 = archsimd.Uint8x32{}
		}
	}
	archsimd.ClearAVXUpperBits()
	return total
}

func rpBitmapAndCount(a, b []byte) int {
	if !archsimd.X86.AVX2() {
		return rpBitmapAndCountScalar(a, b)
	}
	_ = a[vrpBmpBytes-1]
	_ = b[vrpBmpBytes-1]
	var acc0, acc1 archsimd.Uint8x32
	total := 0
	for i := 0; i < vrpBmpBytes; i += 64 {
		v0 := rpOnesCount(archsimd.LoadUint8x32Array((*[32]uint8)(a[i:])).And(archsimd.LoadUint8x32Array((*[32]uint8)(b[i:]))))
		v1 := rpOnesCount(archsimd.LoadUint8x32Array((*[32]uint8)(a[i+32:])).And(archsimd.LoadUint8x32Array((*[32]uint8)(b[i+32:]))))
		acc0 = acc0.Add(v0)
		acc1 = acc1.Add(v1)
		if (i+64)&1023 == 0 {
			var out [32]uint8
			acc0.StoreArray(&out)
			for _, x := range out {
				total += int(x)
			}
			acc1.StoreArray(&out)
			for _, x := range out {
				total += int(x)
			}
			acc0 = archsimd.Uint8x32{}
			acc1 = archsimd.Uint8x32{}
		}
	}
	archsimd.ClearAVXUpperBits()
	return total
}

func rpBitmapAndInto(dst, a, b []byte) int {
	if !archsimd.X86.AVX2() {
		return rpBitmapAndIntoScalar(dst, a, b)
	}
	_ = dst[vrpBmpBytes-1]
	_ = a[vrpBmpBytes-1]
	_ = b[vrpBmpBytes-1]
	var acc0, acc1 archsimd.Uint8x32
	total := 0
	for i := 0; i < vrpBmpBytes; i += 64 {
		r0 := archsimd.LoadUint8x32Array((*[32]uint8)(a[i:])).And(archsimd.LoadUint8x32Array((*[32]uint8)(b[i:])))
		r1 := archsimd.LoadUint8x32Array((*[32]uint8)(a[i+32:])).And(archsimd.LoadUint8x32Array((*[32]uint8)(b[i+32:])))
		r0.StoreArray((*[32]uint8)(dst[i:]))
		r1.StoreArray((*[32]uint8)(dst[i+32:]))
		acc0 = acc0.Add(rpOnesCount(r0))
		acc1 = acc1.Add(rpOnesCount(r1))
		if (i+64)&1023 == 0 {
			var out [32]uint8
			acc0.StoreArray(&out)
			for _, x := range out {
				total += int(x)
			}
			acc1.StoreArray(&out)
			for _, x := range out {
				total += int(x)
			}
			acc0 = archsimd.Uint8x32{}
			acc1 = archsimd.Uint8x32{}
		}
	}
	archsimd.ClearAVXUpperBits()
	return total
}

func rpBitmapOrInto(dst, a, b []byte) int {
	if !archsimd.X86.AVX2() {
		return rpBitmapOrIntoScalar(dst, a, b)
	}
	_ = dst[vrpBmpBytes-1]
	_ = a[vrpBmpBytes-1]
	_ = b[vrpBmpBytes-1]
	var acc0, acc1 archsimd.Uint8x32
	total := 0
	for i := 0; i < vrpBmpBytes; i += 64 {
		r0 := archsimd.LoadUint8x32Array((*[32]uint8)(a[i:])).Or(archsimd.LoadUint8x32Array((*[32]uint8)(b[i:])))
		r1 := archsimd.LoadUint8x32Array((*[32]uint8)(a[i+32:])).Or(archsimd.LoadUint8x32Array((*[32]uint8)(b[i+32:])))
		r0.StoreArray((*[32]uint8)(dst[i:]))
		r1.StoreArray((*[32]uint8)(dst[i+32:]))
		acc0 = acc0.Add(rpOnesCount(r0))
		acc1 = acc1.Add(rpOnesCount(r1))
		if (i+64)&1023 == 0 {
			var out [32]uint8
			acc0.StoreArray(&out)
			for _, x := range out {
				total += int(x)
			}
			acc1.StoreArray(&out)
			for _, x := range out {
				total += int(x)
			}
			acc0 = archsimd.Uint8x32{}
			acc1 = archsimd.Uint8x32{}
		}
	}
	archsimd.ClearAVXUpperBits()
	return total
}

func rpBitmapAndNotInto(dst, a, b []byte) int {
	if !archsimd.X86.AVX2() {
		return rpBitmapAndNotIntoScalar(dst, a, b)
	}
	_ = dst[vrpBmpBytes-1]
	_ = a[vrpBmpBytes-1]
	_ = b[vrpBmpBytes-1]
	var acc0, acc1 archsimd.Uint8x32
	total := 0
	for i := 0; i < vrpBmpBytes; i += 64 {
		r0 := archsimd.LoadUint8x32Array((*[32]uint8)(a[i:])).AndNot(archsimd.LoadUint8x32Array((*[32]uint8)(b[i:])))
		r1 := archsimd.LoadUint8x32Array((*[32]uint8)(a[i+32:])).AndNot(archsimd.LoadUint8x32Array((*[32]uint8)(b[i+32:])))
		r0.StoreArray((*[32]uint8)(dst[i:]))
		r1.StoreArray((*[32]uint8)(dst[i+32:]))
		acc0 = acc0.Add(rpOnesCount(r0))
		acc1 = acc1.Add(rpOnesCount(r1))
		if (i+64)&1023 == 0 {
			var out [32]uint8
			acc0.StoreArray(&out)
			for _, x := range out {
				total += int(x)
			}
			acc1.StoreArray(&out)
			for _, x := range out {
				total += int(x)
			}
			acc0 = archsimd.Uint8x32{}
			acc1 = archsimd.Uint8x32{}
		}
	}
	archsimd.ClearAVXUpperBits()
	return total
}

func rpArrayContainsU16(data []byte, n int, x uint16) bool {
	if !archsimd.X86.AVX2() || n > 64 {
		return rpArrayContainsBinaryU16(data, n, x)
	}
	needle, zero := archsimd.BroadcastUint16x16(x), archsimd.Int8x32{}
	i := 0
	for i+16 <= n {
		if archsimd.LoadUint8x32Array((*[32]uint8)(data[i*2:])).ReshapeToUint16s().Equal(needle).ToInt16x16().ToBits().ReshapeToUint8s().AsInt8x32().Less(zero).ToBits() != 0 {
			archsimd.ClearAVXUpperBits()
			return true
		}
		i += 16
	}
	for ; i < n; i++ {
		if uint16(data[i*2])|uint16(data[i*2+1])<<8 == x {
			archsimd.ClearAVXUpperBits()
			return true
		}
	}
	archsimd.ClearAVXUpperBits()
	return false
}

func rpArrayAndCountU16(a []byte, nA int, b []byte, nB int) int {
	return rpArrayAndCountScalar(a, nA, b, nB)
}

func rpArrayAndU16Into(dst []uint16, a []byte, nA int, b []byte, nB int) []uint16 {
	return rpArrayAndU16IntoScalar(dst, a, nA, b, nB)
}

func rpBitmapAndAndNotInto(dstAnd, dstAndNot, a, b []byte) (int, int) {
	return rpBitmapAndAndNotIntoScalar(dstAnd, dstAndNot, a, b)
}
