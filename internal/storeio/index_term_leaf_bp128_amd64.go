//go:build goexperiment.simd && amd64

package storeio

import (
	"simd/archsimd"
	"unsafe"
)

var hasAVX2IndexTermBP128 = archsimd.X86.AVX2()

func bp128Unpack8Impl(src []byte, dst []uint32) {
	n := len(dst)
	if !hasAVX2IndexTermBP128 || n < 8 {
		bp128Unpack8Scalar(src, dst)
		return
	}
	sBase := unsafe.Pointer(&src[0])
	dBase := unsafe.Pointer(&dst[0])
	i := 0
	for ; i+16 <= n; i += 8 {
		v := archsimd.LoadUint8x16Array((*[16]uint8)(unsafe.Add(sBase, i)))
		v.ExtendLo8ToUint32().StoreArray((*[8]uint32)(unsafe.Add(dBase, i*4)))
	}
	if i+8 <= n {
		var tail [16]uint8
		copy(tail[:8], src[i:i+8])
		archsimd.LoadUint8x16Array(&tail).ExtendLo8ToUint32().StoreArray((*[8]uint32)(unsafe.Add(dBase, i*4)))
		i += 8
	}
	if i < n {
		bp128Unpack8Scalar(src[i:n], dst[i:n])
	}
}

func bp128Unpack16Impl(src []byte, dst []uint32) {
	n := len(dst)
	if !hasAVX2IndexTermBP128 || n < 8 {
		bp128Unpack16Scalar(src, dst)
		return
	}
	sBase := unsafe.Pointer(&src[0])
	dBase := unsafe.Pointer(&dst[0])
	i := 0
	for ; i+8 <= n; i += 8 {
		v := archsimd.LoadUint16x8Array((*[8]uint16)(unsafe.Add(sBase, i*2)))
		v.ExtendToUint32().StoreArray((*[8]uint32)(unsafe.Add(dBase, i*4)))
	}
	if i < n {
		bp128Unpack16Scalar(src[i*2:n*2], dst[i:n])
	}
}

func bp128Unpack32Impl(src []byte, dst []uint32) {
	n := len(dst)
	if !hasAVX2IndexTermBP128 || n < 8 {
		bp128Unpack32Scalar(src, dst)
		return
	}
	sBase := unsafe.Pointer(&src[0])
	dBase := unsafe.Pointer(&dst[0])
	i := 0
	for ; i+8 <= n; i += 8 {
		v := archsimd.LoadUint32x8Array((*[8]uint32)(unsafe.Add(sBase, i*4)))
		v.StoreArray((*[8]uint32)(unsafe.Add(dBase, i*4)))
	}
	if i < n {
		bp128Unpack32Scalar(src[i*4:n*4], dst[i:n])
	}
}
