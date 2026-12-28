//go:build go1.27 && !go1.28 && goexperiment.simd && amd64

package storeio

import "simd/archsimd"

// Direct AVX2 kernels over fixed 8,192-byte bitmap containers (256 × 32 B vectors),
// guarded by archsimd.X86.AVX2() with exact scalar fallback.

type rpBinOp uint8

const (
	rpBinAnd rpBinOp = iota
	rpBinOr
	rpBinAndNot
	rpBinPopCount
	rpBinAndCount
)

var (
	rpHasOnesCount = archsimd.X86.AVX512BITALG()
	rpNibbleCounts = [32]uint8{0, 1, 1, 2, 1, 2, 2, 3, 1, 2, 2, 3, 2, 3, 3, 4, 0, 1, 1, 2, 1, 2, 2, 3, 1, 2, 2, 3, 2, 3, 3, 4}
)

func rpOnesCount(v archsimd.Uint8x32) archsimd.Uint8x32 {
	if rpHasOnesCount {
		return v.OnesCount()
	}
	counts, nibble := archsimd.LoadUint8x32Array(&rpNibbleCounts), archsimd.BroadcastUint8x32(15)
	high := v.ReshapeToUint16s().ShiftAllRight(4).ReshapeToUint8s().And(nibble)
	return counts.PermuteOrZeroGrouped(v.And(nibble).AsInt8x32()).Add(counts.PermuteOrZeroGrouped(high.AsInt8x32()))
}

func rpBitmapOpAVX2(dst, a, b []byte, op rpBinOp) int {
	writeDst := dst != nil
	if writeDst {
		_ = dst[vrpBmpBytes-1]
	}
	_ = a[vrpBmpBytes-1]
	if op != rpBinPopCount {
		_ = b[vrpBmpBytes-1]
	}
	var acc0, acc1 archsimd.Uint8x32
	total := 0
	for i := 0; i < vrpBmpBytes; i += 64 {
		a0 := archsimd.LoadUint8x32Array((*[32]uint8)(a[i:]))
		a1 := archsimd.LoadUint8x32Array((*[32]uint8)(a[i+32:]))
		var r0, r1 archsimd.Uint8x32
		switch op {
		case rpBinPopCount:
			r0, r1 = a0, a1
		case rpBinAnd, rpBinAndCount:
			r0 = a0.And(archsimd.LoadUint8x32Array((*[32]uint8)(b[i:])))
			r1 = a1.And(archsimd.LoadUint8x32Array((*[32]uint8)(b[i+32:])))
		case rpBinOr:
			r0 = a0.Or(archsimd.LoadUint8x32Array((*[32]uint8)(b[i:])))
			r1 = a1.Or(archsimd.LoadUint8x32Array((*[32]uint8)(b[i+32:])))
		default:
			r0 = a0.AndNot(archsimd.LoadUint8x32Array((*[32]uint8)(b[i:])))
			r1 = a1.AndNot(archsimd.LoadUint8x32Array((*[32]uint8)(b[i+32:])))
		}
		if writeDst {
			r0.StoreArray((*[32]uint8)(dst[i:]))
			r1.StoreArray((*[32]uint8)(dst[i+32:]))
		}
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

func rpBitmapPopCount(b []byte) int {
	if !archsimd.X86.AVX2() {
		return rpBitmapPopCountScalar(b)
	}
	return rpBitmapOpAVX2(nil, b, nil, rpBinPopCount)
}

func rpBitmapAndCount(a, b []byte) int {
	if !archsimd.X86.AVX2() {
		return rpBitmapAndCountScalar(a, b)
	}
	return rpBitmapOpAVX2(nil, a, b, rpBinAndCount)
}

func rpBitmapAndInto(dst, a, b []byte) int {
	if !archsimd.X86.AVX2() {
		return rpBitmapAndIntoScalar(dst, a, b)
	}
	return rpBitmapOpAVX2(dst, a, b, rpBinAnd)
}

func rpBitmapOrInto(dst, a, b []byte) int {
	if !archsimd.X86.AVX2() {
		return rpBitmapOrIntoScalar(dst, a, b)
	}
	return rpBitmapOpAVX2(dst, a, b, rpBinOr)
}

func rpBitmapAndNotInto(dst, a, b []byte) int {
	if !archsimd.X86.AVX2() {
		return rpBitmapAndNotIntoScalar(dst, a, b)
	}
	return rpBitmapOpAVX2(dst, a, b, rpBinAndNot)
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
