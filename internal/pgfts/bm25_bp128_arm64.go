//go:build go1.27 && !go1.28 && goexperiment.simd && arm64

package pgfts

import "simd/archsimd"

// bp128Unpack128Impl widens common packed widths (0, 8, 16, 32) using safe
// NEON fixed-array slice casts with zero inner-loop bounds checks, matching
// bp128Unpack128Scalar bit-for-bit.
func bp128Unpack128Impl(src []byte, bw uint8, dst *[bp128BlockDocs]uint32) {
	switch bw {
	case 0:
		*dst = [bp128BlockDocs]uint32{}
	case 8:
		if len(src) < 128 {
			bp128Unpack128Scalar(src, bw, dst)
			return
		}
		s := src[:128:128]
		for i := 0; i < 8; i++ {
			off := i * 16
			s16 := s[off : off+16]
			d16 := dst[off : off+16]
			_ = d16[15]
			v := archsimd.LoadUint8x16Array((*[16]uint8)(s16))
			v.ExtendLo8ToUint16().ExtendLo4ToUint32().StoreArray((*[4]uint32)(d16[0:4]))
			v.ConcatShiftBytesRight(v, 4).ExtendLo8ToUint16().ExtendLo4ToUint32().StoreArray((*[4]uint32)(d16[4:8]))
			v.ConcatShiftBytesRight(v, 8).ExtendLo8ToUint16().ExtendLo4ToUint32().StoreArray((*[4]uint32)(d16[8:12]))
			v.ConcatShiftBytesRight(v, 12).ExtendLo8ToUint16().ExtendLo4ToUint32().StoreArray((*[4]uint32)(d16[12:16]))
		}
	case 16:
		if len(src) < 256 {
			bp128Unpack128Scalar(src, bw, dst)
			return
		}
		s := src[:256:256]
		for i := 0; i < 16; i++ {
			s16 := s[i*16 : i*16+16]
			d8 := dst[i*8 : i*8+8]
			_ = d8[7]
			v := archsimd.LoadUint8x16Array((*[16]uint8)(s16)).ReshapeToUint16s()
			v.ExtendLo4ToUint32().StoreArray((*[4]uint32)(d8[0:4]))
			v.HiToLo().ExtendLo4ToUint32().StoreArray((*[4]uint32)(d8[4:8]))
		}
	case 32:
		if len(src) < 512 {
			bp128Unpack128Scalar(src, bw, dst)
			return
		}
		s := src[:512:512]
		for i := range 32 {
			v := archsimd.LoadUint8x16Array((*[16]uint8)(s[i*16 : i*16+16])).ReshapeToUint32s()
			v.StoreArray((*[4]uint32)(dst[i*4 : i*4+4]))
		}
	default:
		bp128Unpack128Scalar(src, bw, dst)
	}
}
