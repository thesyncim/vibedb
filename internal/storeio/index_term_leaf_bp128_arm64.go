//go:build goexperiment.simd && arm64

package storeio

import "simd/archsimd"

func bp128Unpack8Impl(src []byte, dst []uint32) {
	n := len(dst)
	if n == 0 {
		return
	}
	s := src[:n:n]
	i := 0
	for ; i+16 <= n; i += 16 {
		s16 := s[i : i+16]
		d16 := dst[i : i+16]
		_ = d16[15]
		v := archsimd.LoadUint8x16Array((*[16]uint8)(s16))
		v.ExtendLo8ToUint16().ExtendLo4ToUint32().StoreArray((*[4]uint32)(d16[0:4]))
		v.ConcatShiftBytesRight(v, 4).ExtendLo8ToUint16().ExtendLo4ToUint32().StoreArray((*[4]uint32)(d16[4:8]))
		v.ConcatShiftBytesRight(v, 8).ExtendLo8ToUint16().ExtendLo4ToUint32().StoreArray((*[4]uint32)(d16[8:12]))
		v.ConcatShiftBytesRight(v, 12).ExtendLo8ToUint16().ExtendLo4ToUint32().StoreArray((*[4]uint32)(d16[12:16]))
	}
	if i < n {
		bp128Unpack8Scalar(s[i:n], dst[i:n])
	}
}

func bp128Unpack16Impl(src []byte, dst []uint32) {
	n := len(dst)
	if n == 0 {
		return
	}
	s := src[: n*2 : n*2]
	i := 0
	for ; i+8 <= n; i += 8 {
		s16 := s[i*2 : i*2+16]
		d8 := dst[i : i+8]
		_ = d8[7]
		v := archsimd.LoadUint8x16Array((*[16]uint8)(s16)).ReshapeToUint16s()
		v.ExtendLo4ToUint32().StoreArray((*[4]uint32)(d8[0:4]))
		v.HiToLo().ExtendLo4ToUint32().StoreArray((*[4]uint32)(d8[4:8]))
	}
	if i < n {
		bp128Unpack16Scalar(s[i*2:n*2], dst[i:n])
	}
}

func bp128Unpack32Impl(src []byte, dst []uint32) {
	n := len(dst)
	if n == 0 {
		return
	}
	s := src[: n*4 : n*4]
	i := 0
	for ; i+4 <= n; i += 4 {
		v := archsimd.LoadUint8x16Array((*[16]uint8)(s[i*4 : i*4+16])).ReshapeToUint32s()
		v.StoreArray((*[4]uint32)(dst[i : i+4]))
	}
	if i < n {
		bp128Unpack32Scalar(s[i*4:n*4], dst[i:n])
	}
}
