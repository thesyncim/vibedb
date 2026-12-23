//go:build goexperiment.simd && arm64

package pgwire

import "simd/archsimd"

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
	idx := archsimd.LoadUint8x16Array(&neonSwapInt32Idx)
	i := 0
	for ; i+4 <= count; i += 4 {
		v := archsimd.LoadUint8x16(src[i*4:])
		v.LookupOrZero(idx).Store(dst[i*4:])
	}
	for ; i < count; i++ {
		s := src[i*4:]
		d := dst[i*4:]
		d[0], d[1], d[2], d[3] = s[3], s[2], s[1], s[0]
	}
}

func blitSwapInt64LEToBE(dst, src []byte, count int) {
	idx := archsimd.LoadUint8x16Array(&neonSwapInt64Idx)
	i := 0
	for ; i+2 <= count; i += 2 {
		v := archsimd.LoadUint8x16(src[i*8:])
		v.LookupOrZero(idx).Store(dst[i*8:])
	}
	for ; i < count; i++ {
		s := src[i*8:]
		d := dst[i*8:]
		d[0], d[1], d[2], d[3] = s[7], s[6], s[5], s[4]
		d[4], d[5], d[6], d[7] = s[3], s[2], s[1], s[0]
	}
}

func blitFrameInt32LEToFields(dst, src []byte, count int) {
	loIdx := archsimd.LoadUint8x16Array(&neonFrameInt32LoIdx)
	hiIdx := archsimd.LoadUint8x16Array(&neonFrameInt32HiIdx)
	lenTag := archsimd.LoadUint8x16Array(&neonFrameInt32LenTag)
	i := 0
	for ; i+4 <= count; i += 4 {
		v := archsimd.LoadUint8x16(src[i*4:])
		lo := v.LookupOrZero(loIdx).Or(lenTag)
		hi := v.LookupOrZero(hiIdx).Or(lenTag)
		lo.Store(dst[i*8:])
		hi.Store(dst[i*8+16:])
	}
	for ; i < count; i++ {
		s := src[i*4:]
		d := dst[i*8:]
		d[0], d[1], d[2], d[3] = 0, 0, 0, 4
		d[4], d[5], d[6], d[7] = s[3], s[2], s[1], s[0]
	}
}

func blitFrameInt64LEToFields(dst, src []byte, count int) {
	swapIdx := archsimd.LoadUint8x16Array(&neonSwapInt64Idx)
	var tmp [16]byte
	i := 0
	for ; i+2 <= count; i += 2 {
		v := archsimd.LoadUint8x16(src[i*8:])
		v.LookupOrZero(swapIdx).StoreArray(&tmp)
		d := dst[i*12 : i*12+24]
		d[0], d[1], d[2], d[3] = 0, 0, 0, 8
		d[4], d[5], d[6], d[7], d[8], d[9], d[10], d[11] = tmp[0], tmp[1], tmp[2], tmp[3], tmp[4], tmp[5], tmp[6], tmp[7]
		d[12], d[13], d[14], d[15] = 0, 0, 0, 8
		d[16], d[17], d[18], d[19], d[20], d[21], d[22], d[23] = tmp[8], tmp[9], tmp[10], tmp[11], tmp[12], tmp[13], tmp[14], tmp[15]
	}
	for ; i < count; i++ {
		s := src[i*8:]
		d := dst[i*12:]
		d[0], d[1], d[2], d[3] = 0, 0, 0, 8
		d[4], d[5], d[6], d[7] = s[7], s[6], s[5], s[4]
		d[8], d[9], d[10], d[11] = s[3], s[2], s[1], s[0]
	}
}
