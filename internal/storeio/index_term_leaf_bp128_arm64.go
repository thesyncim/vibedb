//go:build goexperiment.simd && arm64

package storeio

import (
	"simd/archsimd"
	"unsafe"
)

func bp128Unpack8Impl(src []byte, dst []uint32) {
	n := len(dst)
	i := 0
	if n >= 16 {
		sBase := unsafe.Pointer(&src[0])
		dBase := unsafe.Pointer(&dst[0])
		for ; i+16 <= n; i += 16 {
			v := archsimd.LoadUint8x16Array((*[16]uint8)(unsafe.Add(sBase, i)))
			v.ExtendLo8ToUint16().ExtendLo4ToUint32().StoreArray((*[4]uint32)(unsafe.Add(dBase, i*4)))
			v.ConcatShiftBytesRight(v, 4).ExtendLo8ToUint16().ExtendLo4ToUint32().StoreArray((*[4]uint32)(unsafe.Add(dBase, i*4+16)))
			v.ConcatShiftBytesRight(v, 8).ExtendLo8ToUint16().ExtendLo4ToUint32().StoreArray((*[4]uint32)(unsafe.Add(dBase, i*4+32)))
			v.ConcatShiftBytesRight(v, 12).ExtendLo8ToUint16().ExtendLo4ToUint32().StoreArray((*[4]uint32)(unsafe.Add(dBase, i*4+48)))
		}
	}
	if i < n {
		bp128Unpack8Scalar(src[i:n], dst[i:n])
	}
}

func bp128Unpack16Impl(src []byte, dst []uint32) {
	n := len(dst)
	i := 0
	if n >= 8 {
		sBase := unsafe.Pointer(&src[0])
		dBase := unsafe.Pointer(&dst[0])
		for ; i+8 <= n; i += 8 {
			v := archsimd.LoadUint16x8Array((*[8]uint16)(unsafe.Add(sBase, i*2)))
			v.ExtendLo4ToUint32().StoreArray((*[4]uint32)(unsafe.Add(dBase, i*4)))
			v.HiToLo().ExtendLo4ToUint32().StoreArray((*[4]uint32)(unsafe.Add(dBase, i*4+16)))
		}
	}
	if i < n {
		bp128Unpack16Scalar(src[i*2:n*2], dst[i:n])
	}
}

func bp128Unpack32Impl(src []byte, dst []uint32) {
	n := len(dst)
	i := 0
	if n >= 4 {
		sBase := unsafe.Pointer(&src[0])
		dBase := unsafe.Pointer(&dst[0])
		for ; i+4 <= n; i += 4 {
			v := archsimd.LoadUint32x4Array((*[4]uint32)(unsafe.Add(sBase, i*4)))
			v.StoreArray((*[4]uint32)(unsafe.Add(dBase, i*4)))
		}
	}
	if i < n {
		bp128Unpack32Scalar(src[i*4:n*4], dst[i:n])
	}
}
