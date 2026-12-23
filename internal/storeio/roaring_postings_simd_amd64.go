//go:build go1.27 && !go1.28 && goexperiment.simd && amd64

package storeio

import "simd/archsimd"

// Direct AVX2 kernels over fixed 8,192-byte bitmap containers (256 × 32 B vectors),
// guarded by archsimd.X86.AVX2() with exact scalar fallback.

func rpBitmapPopCount(b []byte) int {
	if !archsimd.X86.AVX2() {
		return rpBitmapPopCountScalar(b)
	}
	_ = b[vrpBmpBytes-1]
	var acc0, acc1 archsimd.Uint8x32
	total := 0
	for i := 0; i < vrpBmpBytes; i += 64 {
		v0 := archsimd.LoadUint8x32Array((*[32]uint8)(b[i:])).OnesCount()
		v1 := archsimd.LoadUint8x32Array((*[32]uint8)(b[i+32:])).OnesCount()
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
		v0 := archsimd.LoadUint8x32Array((*[32]uint8)(a[i:])).And(archsimd.LoadUint8x32Array((*[32]uint8)(b[i:]))).OnesCount()
		v1 := archsimd.LoadUint8x32Array((*[32]uint8)(a[i+32:])).And(archsimd.LoadUint8x32Array((*[32]uint8)(b[i+32:]))).OnesCount()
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
		acc0 = acc0.Add(r0.OnesCount())
		acc1 = acc1.Add(r1.OnesCount())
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
		acc0 = acc0.Add(r0.OnesCount())
		acc1 = acc1.Add(r1.OnesCount())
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
		acc0 = acc0.Add(r0.OnesCount())
		acc1 = acc1.Add(r1.OnesCount())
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
	return total
}

func rpArrayContainsU16(data []byte, n int, x uint16) bool {
	if !archsimd.X86.AVX2() || n > 64 {
		return rpArrayContainsBinaryU16(data, n, x)
	}
	needle := archsimd.BroadcastUint16x16(x)
	i := 0
	for i+16 <= n {
		if archsimd.LoadUint8x32Array((*[32]uint8)(data[i*2:])).ReshapeToUint16s().Equal(needle).ToBits() != 0 {
			return true
		}
		i += 16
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
