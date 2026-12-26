//go:build goexperiment.simd && amd64

package pgwire

import "simd/archsimd"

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
		s := src[i*4:]
		d := dst[i*4:]
		d[0], d[1], d[2], d[3] = s[3], s[2], s[1], s[0]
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
		s := src[i*8:]
		d := dst[i*8:]
		d[0], d[1], d[2], d[3] = s[7], s[6], s[5], s[4]
		d[4], d[5], d[6], d[7] = s[3], s[2], s[1], s[0]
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
			copy(d[0:16], loBuf[0:16])
			copy(d[16:32], hiBuf[0:16])
			copy(d[32:48], loBuf[16:32])
			copy(d[48:64], hiBuf[16:32])
		}
		archsimd.ClearAVXUpperBits()
	}
	for ; i < count; i++ {
		s := src[i*4:]
		d := dst[i*8:]
		d[0], d[1], d[2], d[3] = 0, 0, 0, 4
		d[4], d[5], d[6], d[7] = s[3], s[2], s[1], s[0]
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
			d[0], d[1], d[2], d[3] = 0, 0, 0, 8
			copy(d[4:12], tmp[0:8])
			d[12], d[13], d[14], d[15] = 0, 0, 0, 8
			copy(d[16:24], tmp[8:16])
			d[24], d[25], d[26], d[27] = 0, 0, 0, 8
			copy(d[28:36], tmp[16:24])
			d[36], d[37], d[38], d[39] = 0, 0, 0, 8
			copy(d[40:48], tmp[24:32])
		}
		archsimd.ClearAVXUpperBits()
	}
	for ; i < count; i++ {
		s := src[i*8:]
		d := dst[i*12:]
		d[0], d[1], d[2], d[3] = 0, 0, 0, 8
		d[4], d[5], d[6], d[7] = s[7], s[6], s[5], s[4]
		d[8], d[9], d[10], d[11] = s[3], s[2], s[1], s[0]
	}
}
