//go:build go1.27 && !go1.28 && goexperiment.simd && amd64

package pgfts

import (
	"simd/archsimd"
	"unsafe"
)

var hasAVX2BP128 = archsimd.X86.AVX2()

// bp128Unpack128Impl widens common packed widths (0, 8, 16, 32) using AVX2
// fixed-array loads with zero inner-loop bounds checks, matching
// bp128Unpack128Scalar bit-for-bit.
func bp128Unpack128Impl(src []byte, bw uint8, dst *[bp128BlockDocs]uint32) {
	if !hasAVX2BP128 {
		bp128Unpack128Scalar(src, bw, dst)
		return
	}
	switch bw {
	case 0:
		*dst = [bp128BlockDocs]uint32{}
	case 8:
		if len(src) < 128 {
			bp128Unpack128Scalar(src, bw, dst)
			return
		}
		sBase := unsafe.Pointer(&src[0])
		dBase := unsafe.Pointer(&dst[0])
		for i := range 15 {
			v := archsimd.LoadUint8x16Array((*[16]uint8)(unsafe.Add(sBase, uintptr(i)*8)))
			v.ExtendLo8ToUint32().StoreArray((*[8]uint32)(unsafe.Add(dBase, uintptr(i)*32)))
		}
		var tail [16]uint8
		copy(tail[:8], src[120:128])
		archsimd.LoadUint8x16Array(&tail).ExtendLo8ToUint32().StoreArray((*[8]uint32)(unsafe.Add(dBase, 15*32)))
	case 16:
		if len(src) < 256 {
			bp128Unpack128Scalar(src, bw, dst)
			return
		}
		sBase := unsafe.Pointer(&src[0])
		dBase := unsafe.Pointer(&dst[0])
		for i := range 16 {
			v := archsimd.LoadUint16x8Array((*[8]uint16)(unsafe.Add(sBase, uintptr(i)*16)))
			v.ExtendToUint32().StoreArray((*[8]uint32)(unsafe.Add(dBase, uintptr(i)*32)))
		}
	case 32:
		if len(src) < 512 {
			bp128Unpack128Scalar(src, bw, dst)
			return
		}
		sBase := unsafe.Pointer(&src[0])
		dBase := unsafe.Pointer(&dst[0])
		for i := range 16 {
			v := archsimd.LoadUint32x8Array((*[8]uint32)(unsafe.Add(sBase, uintptr(i)*32)))
			v.StoreArray((*[8]uint32)(unsafe.Add(dBase, uintptr(i)*32)))
		}
	default:
		bp128Unpack128Scalar(src, bw, dst)
	}
}
