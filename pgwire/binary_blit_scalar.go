//go:build !goexperiment.simd || (!arm64 && !amd64)

package pgwire

import "encoding/binary"

func blitSwapInt32LEToBE(dst, src []byte, count int) {
	if count <= 0 {
		return
	}
	_ = dst[count*4-1]
	_ = src[count*4-1]
	for i := range count {
		binary.BigEndian.PutUint32(dst[i*4:i*4+4], binary.LittleEndian.Uint32(src[i*4:i*4+4]))
	}
}

func blitSwapInt64LEToBE(dst, src []byte, count int) {
	if count <= 0 {
		return
	}
	_ = dst[count*8-1]
	_ = src[count*8-1]
	for i := range count {
		binary.BigEndian.PutUint64(dst[i*8:i*8+8], binary.LittleEndian.Uint64(src[i*8:i*8+8]))
	}
}

func blitFrameInt32LEToFields(dst, src []byte, count int) {
	if count <= 0 {
		return
	}
	_ = dst[count*8-1]
	_ = src[count*4-1]
	const lenTag = uint64(4) << 32
	for i := range count {
		binary.BigEndian.PutUint64(dst[i*8:i*8+8], lenTag|uint64(binary.LittleEndian.Uint32(src[i*4:i*4+4])))
	}
}

func blitFrameInt64LEToFields(dst, src []byte, count int) {
	if count <= 0 {
		return
	}
	_ = dst[count*12-1]
	_ = src[count*8-1]
	for i := range count {
		d := dst[i*12 : i*12+12]
		binary.BigEndian.PutUint32(d[0:4], 8)
		binary.BigEndian.PutUint64(d[4:12], binary.LittleEndian.Uint64(src[i*8:i*8+8]))
	}
}
