//go:build !goexperiment.simd || (!arm64 && !amd64)

package pgwire

import "encoding/binary"

func blitSwapInt32LEToBE(dst, src []byte, count int) {
	if count <= 0 {
		return
	}
	_ = dst[count*4-1]
	_ = src[count*4-1]
	i := 0
	for ; i+4 <= count; i += 4 {
		s := src[i*4 : i*4+16]
		d := dst[i*4 : i*4+16]
		binary.BigEndian.PutUint32(d[0:4], binary.LittleEndian.Uint32(s[0:4]))
		binary.BigEndian.PutUint32(d[4:8], binary.LittleEndian.Uint32(s[4:8]))
		binary.BigEndian.PutUint32(d[8:12], binary.LittleEndian.Uint32(s[8:12]))
		binary.BigEndian.PutUint32(d[12:16], binary.LittleEndian.Uint32(s[12:16]))
	}
	for ; i < count; i++ {
		s := src[i*4 : i*4+4]
		d := dst[i*4 : i*4+4]
		binary.BigEndian.PutUint32(d, binary.LittleEndian.Uint32(s))
	}
}

func blitSwapInt64LEToBE(dst, src []byte, count int) {
	if count <= 0 {
		return
	}
	_ = dst[count*8-1]
	_ = src[count*8-1]
	i := 0
	for ; i+4 <= count; i += 4 {
		s := src[i*8 : i*8+32]
		d := dst[i*8 : i*8+32]
		binary.BigEndian.PutUint64(d[0:8], binary.LittleEndian.Uint64(s[0:8]))
		binary.BigEndian.PutUint64(d[8:16], binary.LittleEndian.Uint64(s[8:16]))
		binary.BigEndian.PutUint64(d[16:24], binary.LittleEndian.Uint64(s[16:24]))
		binary.BigEndian.PutUint64(d[24:32], binary.LittleEndian.Uint64(s[24:32]))
	}
	for ; i < count; i++ {
		s := src[i*8 : i*8+8]
		d := dst[i*8 : i*8+8]
		binary.BigEndian.PutUint64(d, binary.LittleEndian.Uint64(s))
	}
}

func blitFrameInt32LEToFields(dst, src []byte, count int) {
	if count <= 0 {
		return
	}
	_ = dst[count*8-1]
	_ = src[count*4-1]
	const lenTag = uint64(4) << 32
	i := 0
	for ; i+4 <= count; i += 4 {
		s := src[i*4 : i*4+16]
		d := dst[i*8 : i*8+32]
		binary.BigEndian.PutUint64(d[0:8], lenTag|uint64(binary.LittleEndian.Uint32(s[0:4])))
		binary.BigEndian.PutUint64(d[8:16], lenTag|uint64(binary.LittleEndian.Uint32(s[4:8])))
		binary.BigEndian.PutUint64(d[16:24], lenTag|uint64(binary.LittleEndian.Uint32(s[8:12])))
		binary.BigEndian.PutUint64(d[24:32], lenTag|uint64(binary.LittleEndian.Uint32(s[12:16])))
	}
	for ; i < count; i++ {
		s := src[i*4 : i*4+4]
		d := dst[i*8 : i*8+8]
		binary.BigEndian.PutUint64(d, lenTag|uint64(binary.LittleEndian.Uint32(s)))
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
