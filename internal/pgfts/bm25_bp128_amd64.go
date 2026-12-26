//go:build go1.27 && !go1.28 && goexperiment.simd && amd64

package pgfts

import "simd/archsimd"

var hasAVX2BP128 = archsimd.X86.AVX2()

// bp128Unpack128Impl widens common packed widths (0, 8, 16, 32) using safe
// AVX2 fixed-array slice casts with zero inner-loop bounds checks, matching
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
		s := src[:128:128]
		for i := range 15 {
			v := archsimd.LoadUint8x16Array((*[16]uint8)(s[i*8 : i*8+16]))
			v.ExtendLo8ToUint32().StoreArray((*[8]uint32)(dst[i*8 : i*8+8]))
		}
		var tail [16]uint8
		copy(tail[:8], s[120:128])
		archsimd.LoadUint8x16Array(&tail).ExtendLo8ToUint32().StoreArray((*[8]uint32)(dst[120:128]))
	case 16:
		if len(src) < 256 {
			bp128Unpack128Scalar(src, bw, dst)
			return
		}
		s := src[:256:256]
		for i := range 16 {
			v := archsimd.LoadUint8x16Array((*[16]uint8)(s[i*16 : i*16+16])).ReshapeToUint16s()
			v.ExtendToUint32().StoreArray((*[8]uint32)(dst[i*8 : i*8+8]))
		}
	case 32:
		if len(src) < 512 {
			bp128Unpack128Scalar(src, bw, dst)
			return
		}
		s := src[:512:512]
		for i := range 16 {
			v := archsimd.LoadUint8x32Array((*[32]uint8)(s[i*32 : i*32+32])).ReshapeToUint32s()
			v.StoreArray((*[8]uint32)(dst[i*8 : i*8+8]))
		}
	default:
		bp128Unpack128Scalar(src, bw, dst)
	}
	archsimd.ClearAVXUpperBits()
}
