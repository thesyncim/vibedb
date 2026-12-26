//go:build goexperiment.simd && amd64

package pgwire

import (
	"encoding/binary"
	"simd/archsimd"
)

var (
	avx2SwapInt32Idx = [32]int8{
		3, 2, 1, 0, 7, 6, 5, 4, 11, 10, 9, 8, 15, 14, 13, 12,
		3, 2, 1, 0, 7, 6, 5, 4, 11, 10, 9, 8, 15, 14, 13, 12,
	}
	avx2SwapInt64Idx = [32]int8{
		7, 6, 5, 4, 3, 2, 1, 0, 15, 14, 13, 12, 11, 10, 9, 8,
		7, 6, 5, 4, 3, 2, 1, 0, 15, 14, 13, 12, 11, 10, 9, 8,
	}
	avx2FrameInt32LoIdx = [32]int8{
		-1, -1, -1, -1, 3, 2, 1, 0, -1, -1, -1, -1, 7, 6, 5, 4,
		-1, -1, -1, -1, 3, 2, 1, 0, -1, -1, -1, -1, 7, 6, 5, 4,
	}
	avx2FrameInt32HiIdx = [32]int8{
		-1, -1, -1, -1, 11, 10, 9, 8, -1, -1, -1, -1, 15, 14, 13, 12,
		-1, -1, -1, -1, 11, 10, 9, 8, -1, -1, -1, -1, 15, 14, 13, 12,
	}
	avx2FrameInt32LenTag = [32]uint8{
		0, 0, 0, 4, 0, 0, 0, 0, 0, 0, 0, 4, 0, 0, 0, 0,
		0, 0, 0, 4, 0, 0, 0, 0, 0, 0, 0, 4, 0, 0, 0, 0,
	}
)

func blitSwapInt32LEToBE(dst, src []byte, count int) {
	i := 0
	if archsimd.X86.AVX2() && count >= 8 {
		idx := archsimd.LoadInt8x32Array(&avx2SwapInt32Idx)
		for ; i+8 <= count; i += 8 {
			v := archsimd.LoadUint8x32(src[i*4:])
			v.PermuteOrZeroGrouped(idx).Store(dst[i*4:])
		}
		archsimd.ClearAVXUpperBits()
	}
	for ; i < count; i++ {
		s := src[i*4 : i*4+4]
		d := dst[i*4 : i*4+4]
		binary.BigEndian.PutUint32(d, binary.LittleEndian.Uint32(s))
	}
}

func blitSwapInt64LEToBE(dst, src []byte, count int) {
	i := 0
	if archsimd.X86.AVX2() && count >= 4 {
		idx := archsimd.LoadInt8x32Array(&avx2SwapInt64Idx)
		for ; i+4 <= count; i += 4 {
			v := archsimd.LoadUint8x32(src[i*8:])
			v.PermuteOrZeroGrouped(idx).Store(dst[i*8:])
		}
		archsimd.ClearAVXUpperBits()
	}
	for ; i < count; i++ {
		s := src[i*8 : i*8+8]
		d := dst[i*8 : i*8+8]
		binary.BigEndian.PutUint64(d, binary.LittleEndian.Uint64(s))
	}
}

func blitFrameInt32LEToFields(dst, src []byte, count int) {
	i := 0
	if archsimd.X86.AVX2() && count >= 8 {
		loIdx := archsimd.LoadInt8x32Array(&avx2FrameInt32LoIdx)
		hiIdx := archsimd.LoadInt8x32Array(&avx2FrameInt32HiIdx)
		lenTag := archsimd.LoadUint8x32Array(&avx2FrameInt32LenTag)
		var loBuf, hiBuf [32]uint8
		for ; i+8 <= count; i += 8 {
			v := archsimd.LoadUint8x32(src[i*4:])
			v.PermuteOrZeroGrouped(loIdx).Or(lenTag).StoreArray(&loBuf)
			v.PermuteOrZeroGrouped(hiIdx).Or(lenTag).StoreArray(&hiBuf)
			d := dst[i*8 : i*8+64]
			binary.LittleEndian.PutUint64(d[0:8], binary.LittleEndian.Uint64(loBuf[0:8]))
			binary.LittleEndian.PutUint64(d[8:16], binary.LittleEndian.Uint64(loBuf[8:16]))
			binary.LittleEndian.PutUint64(d[16:24], binary.LittleEndian.Uint64(hiBuf[0:8]))
			binary.LittleEndian.PutUint64(d[24:32], binary.LittleEndian.Uint64(hiBuf[8:16]))
			binary.LittleEndian.PutUint64(d[32:40], binary.LittleEndian.Uint64(loBuf[16:24]))
			binary.LittleEndian.PutUint64(d[40:48], binary.LittleEndian.Uint64(loBuf[24:32]))
			binary.LittleEndian.PutUint64(d[48:56], binary.LittleEndian.Uint64(hiBuf[16:24]))
			binary.LittleEndian.PutUint64(d[56:64], binary.LittleEndian.Uint64(hiBuf[24:32]))
		}
		archsimd.ClearAVXUpperBits()
	}
	const scalarLenTag = uint64(4) << 32
	for ; i < count; i++ {
		s := src[i*4 : i*4+4]
		d := dst[i*8 : i*8+8]
		binary.BigEndian.PutUint64(d, scalarLenTag|uint64(binary.LittleEndian.Uint32(s)))
	}
}

func blitFrameInt64LEToFields(dst, src []byte, count int) {
	i := 0
	if archsimd.X86.AVX2() && count >= 4 {
		swapIdx := archsimd.LoadInt8x32Array(&avx2SwapInt64Idx)
		var tmp [32]byte
		for ; i+4 <= count; i += 4 {
			v := archsimd.LoadUint8x32(src[i*8:])
			v.PermuteOrZeroGrouped(swapIdx).StoreArray(&tmp)
			d := dst[i*12 : i*12+48]
			binary.BigEndian.PutUint32(d[0:4], 8)
			binary.LittleEndian.PutUint64(d[4:12], binary.LittleEndian.Uint64(tmp[0:8]))
			binary.BigEndian.PutUint32(d[12:16], 8)
			binary.LittleEndian.PutUint64(d[16:24], binary.LittleEndian.Uint64(tmp[8:16]))
			binary.BigEndian.PutUint32(d[24:28], 8)
			binary.LittleEndian.PutUint64(d[28:36], binary.LittleEndian.Uint64(tmp[16:24]))
			binary.BigEndian.PutUint32(d[36:40], 8)
			binary.LittleEndian.PutUint64(d[40:48], binary.LittleEndian.Uint64(tmp[24:32]))
		}
		archsimd.ClearAVXUpperBits()
	}
	for ; i < count; i++ {
		s := src[i*8 : i*8+8]
		d := dst[i*12 : i*12+12]
		binary.BigEndian.PutUint32(d[0:4], 8)
		binary.BigEndian.PutUint64(d[4:12], binary.LittleEndian.Uint64(s))
	}
}
