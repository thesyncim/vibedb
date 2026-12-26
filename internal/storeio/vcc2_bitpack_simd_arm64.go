//go:build go1.27 && !go1.28 && goexperiment.simd && arm64

package storeio

import "simd/archsimd"

func vcc2WidenU8ToU16Impl(dst []uint16, src []byte) {
	n := len(dst)
	i := 0
	for ; i+16 <= n; i += 16 {
		v := archsimd.LoadUint8x16Array((*[16]uint8)(src[i : i+16]))
		d := dst[i : i+16]
		_ = d[15]
		v.ExtendLo8ToUint16().StoreArray((*[8]uint16)(d[0:8]))
		v.HiToLo().ExtendLo8ToUint16().StoreArray((*[8]uint16)(d[8:16]))
	}
	if i < n {
		vcc2WidenU8ToU16Scalar(dst[i:], src[i:])
	}
}

func vcc2CopyU16LEImpl(dst []uint16, src []byte) {
	n := len(dst)
	i := 0
	for ; i+8 <= n; i += 8 {
		v := archsimd.LoadUint8x16Array((*[16]uint8)(src[i*2 : i*2+16])).ReshapeToUint16s()
		v.StoreArray((*[8]uint16)(dst[i : i+8]))
	}
	if i < n {
		vcc2CopyU16LEScalar(dst[i:], src[i*2:])
	}
}
