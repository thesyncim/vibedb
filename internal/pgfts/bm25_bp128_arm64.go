//go:build go1.27 && !go1.28 && goexperiment.simd && arm64

package pgfts

import (
	"encoding/binary"
	"simd/archsimd"
	"unsafe"
)

// bp128Unpack128Impl widens common packed widths (0, 8, 16, 32) using NEON
// fixed-array loads with zero inner-loop bounds checks, matching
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
		sBase := unsafe.Pointer(&src[0])
		dBase := unsafe.Pointer(&dst[0])
		for i := range 8 {
			v := archsimd.LoadUint8x16Array((*[16]uint8)(unsafe.Add(sBase, uintptr(i)*16)))
			v.ExtendLo8ToUint16().ExtendLo4ToUint32().StoreArray((*[4]uint32)(unsafe.Add(dBase, uintptr(i)*64)))
			v.ConcatShiftBytesRight(v, 4).ExtendLo8ToUint16().ExtendLo4ToUint32().StoreArray((*[4]uint32)(unsafe.Add(dBase, uintptr(i)*64+16)))
			v.ConcatShiftBytesRight(v, 8).ExtendLo8ToUint16().ExtendLo4ToUint32().StoreArray((*[4]uint32)(unsafe.Add(dBase, uintptr(i)*64+32)))
			v.ConcatShiftBytesRight(v, 12).ExtendLo8ToUint16().ExtendLo4ToUint32().StoreArray((*[4]uint32)(unsafe.Add(dBase, uintptr(i)*64+48)))
		}
	case 16:
		if len(src) < 256 {
			bp128Unpack128Scalar(src, bw, dst)
			return
		}
		sBase := unsafe.Pointer(&src[0])
		dBase := unsafe.Pointer(&dst[0])
		for i := range 31 {
			v := archsimd.LoadUint16x8Array((*[8]uint16)(unsafe.Add(sBase, uintptr(i)*8)))
			v.ExtendLo4ToUint32().StoreArray((*[4]uint32)(unsafe.Add(dBase, uintptr(i)*16)))
		}
		for j := range 4 {
			dst[124+j] = uint32(binary.LittleEndian.Uint16(src[248+j*2:]))
		}
	case 32:
		if len(src) < 512 {
			bp128Unpack128Scalar(src, bw, dst)
			return
		}
		sBase := unsafe.Pointer(&src[0])
		dBase := unsafe.Pointer(&dst[0])
		for i := range 32 {
			v := archsimd.LoadUint32x4Array((*[4]uint32)(unsafe.Add(sBase, uintptr(i)*16)))
			v.StoreArray((*[4]uint32)(unsafe.Add(dBase, uintptr(i)*16)))
		}
	default:
		bp128Unpack128Scalar(src, bw, dst)
	}
}
