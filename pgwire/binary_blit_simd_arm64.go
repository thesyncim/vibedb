//go:build goexperiment.simd && arm64

package pgwire

import (
	"encoding/binary"
	"simd/archsimd"
)

var (
	neonSwapInt32Idx = [16]uint8{
		3, 2, 1, 0,
		7, 6, 5, 4,
		11, 10, 9, 8,
		15, 14, 13, 12,
	}
	neonSwapInt64Idx = [16]uint8{
		7, 6, 5, 4, 3, 2, 1, 0,
		15, 14, 13, 12, 11, 10, 9, 8,
	}
	neonFrameInt32LoIdx = [16]uint8{
		0x80, 0x80, 0x80, 0x80, 3, 2, 1, 0,
		0x80, 0x80, 0x80, 0x80, 7, 6, 5, 4,
	}
	neonFrameInt32HiIdx = [16]uint8{
		0x80, 0x80, 0x80, 0x80, 11, 10, 9, 8,
		0x80, 0x80, 0x80, 0x80, 15, 14, 13, 12,
	}
	neonFrameInt32LenTag = [16]uint8{
		0, 0, 0, 4, 0, 0, 0, 0,
		0, 0, 0, 4, 0, 0, 0, 0,
	}
)

func blitSwapInt32LEToBE(dst, src []byte, count int) {
	if count <= 0 {
		return
	}
	_ = dst[count*4-1]
	_ = src[count*4-1]
	idx := archsimd.LoadUint8x16Array(&neonSwapInt32Idx)
	i := 0
	for ; i+8 <= count; i += 8 {
		v0 := archsimd.LoadUint8x16(src[i*4 : i*4+16])
		v1 := archsimd.LoadUint8x16(src[i*4+16 : i*4+32])
		v0.LookupOrZero(idx).Store(dst[i*4 : i*4+16])
		v1.LookupOrZero(idx).Store(dst[i*4+16 : i*4+32])
	}
	for ; i+4 <= count; i += 4 {
		v := archsimd.LoadUint8x16(src[i*4 : i*4+16])
		v.LookupOrZero(idx).Store(dst[i*4 : i*4+16])
	}
	for ; i < count; i++ {
		binary.BigEndian.PutUint32(dst[i*4:i*4+4], binary.LittleEndian.Uint32(src[i*4:i*4+4]))
	}
}

func blitSwapInt64LEToBE(dst, src []byte, count int) {
	if count <= 0 {
		return
	}
	_ = dst[count*8-1]
	_ = src[count*8-1]
	idx := archsimd.LoadUint8x16Array(&neonSwapInt64Idx)
	i := 0
	for ; i+4 <= count; i += 4 {
		v0 := archsimd.LoadUint8x16(src[i*8 : i*8+16])
		v1 := archsimd.LoadUint8x16(src[i*8+16 : i*8+32])
		v0.LookupOrZero(idx).Store(dst[i*8 : i*8+16])
		v1.LookupOrZero(idx).Store(dst[i*8+16 : i*8+32])
	}
	for ; i+2 <= count; i += 2 {
		v := archsimd.LoadUint8x16(src[i*8 : i*8+16])
		v.LookupOrZero(idx).Store(dst[i*8 : i*8+16])
	}
	for ; i < count; i++ {
		binary.BigEndian.PutUint64(dst[i*8:i*8+8], binary.LittleEndian.Uint64(src[i*8:i*8+8]))
	}
}

func blitFrameInt32LEToFields(dst, src []byte, count int) {
	if count <= 0 {
		return
	}
	_ = dst[count*8-1]
	_ = src[count*4-1]
	loIdx := archsimd.LoadUint8x16Array(&neonFrameInt32LoIdx)
	hiIdx := archsimd.LoadUint8x16Array(&neonFrameInt32HiIdx)
	lenTag := archsimd.LoadUint8x16Array(&neonFrameInt32LenTag)
	i := 0
	for ; i+8 <= count; i += 8 {
		v0 := archsimd.LoadUint8x16(src[i*4 : i*4+16])
		v1 := archsimd.LoadUint8x16(src[i*4+16 : i*4+32])
		v0.LookupOrZero(loIdx).Or(lenTag).Store(dst[i*8 : i*8+16])
		v0.LookupOrZero(hiIdx).Or(lenTag).Store(dst[i*8+16 : i*8+32])
		v1.LookupOrZero(loIdx).Or(lenTag).Store(dst[i*8+32 : i*8+48])
		v1.LookupOrZero(hiIdx).Or(lenTag).Store(dst[i*8+48 : i*8+64])
	}
	for ; i+4 <= count; i += 4 {
		v := archsimd.LoadUint8x16(src[i*4 : i*4+16])
		v.LookupOrZero(loIdx).Or(lenTag).Store(dst[i*8 : i*8+16])
		v.LookupOrZero(hiIdx).Or(lenTag).Store(dst[i*8+16 : i*8+32])
	}
	const scalarLenTag = uint64(4) << 32
	for ; i < count; i++ {
		binary.BigEndian.PutUint64(dst[i*8:i*8+8], scalarLenTag|uint64(binary.LittleEndian.Uint32(src[i*4:i*4+4])))
	}
}

func blitFrameInt64LEToFields(dst, src []byte, count int) {
	if count <= 0 {
		return
	}
	_ = dst[count*12-1]
	_ = src[count*8-1]
	i := 0
	for ; i+4 <= count; i += 4 {
		s := src[i*8 : i*8+32]
		d := dst[i*12 : i*12+48]
		binary.BigEndian.PutUint32(d[0:4], 8)
		binary.BigEndian.PutUint64(d[4:12], binary.LittleEndian.Uint64(s[0:8]))
		binary.BigEndian.PutUint32(d[12:16], 8)
		binary.BigEndian.PutUint64(d[16:24], binary.LittleEndian.Uint64(s[8:16]))
		binary.BigEndian.PutUint32(d[24:28], 8)
		binary.BigEndian.PutUint64(d[28:36], binary.LittleEndian.Uint64(s[16:24]))
		binary.BigEndian.PutUint32(d[36:40], 8)
		binary.BigEndian.PutUint64(d[40:48], binary.LittleEndian.Uint64(s[24:32]))
	}
	for ; i < count; i++ {
		s := src[i*8 : i*8+8]
		d := dst[i*12 : i*12+12]
		binary.BigEndian.PutUint32(d[0:4], 8)
		binary.BigEndian.PutUint64(d[4:12], binary.LittleEndian.Uint64(s))
	}
}
