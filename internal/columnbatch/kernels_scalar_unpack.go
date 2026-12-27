package columnbatch

import (
	"encoding/binary"
)

func unpackFORInt64BW4Scalar(dst []int64, packed []byte, baseU uint64) {
	n := len(dst)
	i := 0
	if n >= 16 {
		groups := n >> 4
		_ = packed[groups*8-1]
		_ = dst[groups*16-1]
		for g := 0; g < groups; g++ {
			w := binary.LittleEndian.Uint64(packed[g*8 : g*8+8])
			d := dst[g*16 : g*16+16 : g*16+16]
			d[0] = int64(baseU + (w & 0x0f))
			d[1] = int64(baseU + ((w >> 4) & 0x0f))
			d[2] = int64(baseU + ((w >> 8) & 0x0f))
			d[3] = int64(baseU + ((w >> 12) & 0x0f))
			d[4] = int64(baseU + ((w >> 16) & 0x0f))
			d[5] = int64(baseU + ((w >> 20) & 0x0f))
			d[6] = int64(baseU + ((w >> 24) & 0x0f))
			d[7] = int64(baseU + ((w >> 28) & 0x0f))
			d[8] = int64(baseU + ((w >> 32) & 0x0f))
			d[9] = int64(baseU + ((w >> 36) & 0x0f))
			d[10] = int64(baseU + ((w >> 40) & 0x0f))
			d[11] = int64(baseU + ((w >> 44) & 0x0f))
			d[12] = int64(baseU + ((w >> 48) & 0x0f))
			d[13] = int64(baseU + ((w >> 52) & 0x0f))
			d[14] = int64(baseU + ((w >> 56) & 0x0f))
			d[15] = int64(baseU + (w >> 60))
		}
		i = groups << 4
	}
	for ; i+1 < n; i += 2 {
		b := uint64(packed[i>>1])
		dst[i] = int64(baseU + (b & 0x0f))
		dst[i+1] = int64(baseU + (b >> 4))
	}
	if i < n {
		dst[i] = int64(baseU + uint64(packed[i>>1]&0x0f))
	}
}

func unpackFORInt64BW10Scalar(dst []int64, packed []byte, baseU uint64) {
	n := len(dst)
	if n == 0 {
		return
	}
	groups := n >> 3
	if groups > 0 {
		_ = packed[groups*10-1]
		_ = dst[groups*8-1]
		for g := 0; g < groups; g++ {
			p := packed[g*10 : g*10+10 : g*10+10]
			lo := binary.LittleEndian.Uint64(p[0:8])
			hi := uint64(binary.LittleEndian.Uint16(p[8:10]))
			d := dst[g*8 : g*8+8 : g*8+8]
			d[0] = int64(baseU + (lo & 0x3ff))
			d[1] = int64(baseU + ((lo >> 10) & 0x3ff))
			d[2] = int64(baseU + ((lo >> 20) & 0x3ff))
			d[3] = int64(baseU + ((lo >> 30) & 0x3ff))
			d[4] = int64(baseU + ((lo >> 40) & 0x3ff))
			d[5] = int64(baseU + ((lo >> 50) & 0x3ff))
			d[6] = int64(baseU + (((lo >> 60) | (hi << 4)) & 0x3ff))
			d[7] = int64(baseU + ((hi >> 6) & 0x3ff))
		}
	}
	if rem := n & 7; rem != 0 {
		i := groups * 8
		bitPos := 0
		p := packed[groups*10:]
		for k := 0; k < rem; k++ {
			byteIdx := bitPos >> 3
			bitOff := uint(bitPos & 7)
			var u uint64
			for b := 0; b < 3 && byteIdx+b < len(p); b++ {
				u |= uint64(p[byteIdx+b]) << (b * 8)
			}
			dst[i+k] = int64(baseU + ((u >> bitOff) & 0x3ff))
			bitPos += 10
		}
	}
}

func unpackFORInt64BW12Scalar(dst []int64, packed []byte, baseU uint64) {
	n := len(dst)
	if n == 0 {
		return
	}
	groups := n >> 3
	if groups > 0 {
		_ = packed[groups*12-1]
		_ = dst[groups*8-1]
		for g := 0; g < groups; g++ {
			p := packed[g*12 : g*12+12 : g*12+12]
			lo := binary.LittleEndian.Uint64(p[0:8])
			hi := uint64(binary.LittleEndian.Uint32(p[8:12]))
			d := dst[g*8 : g*8+8 : g*8+8]
			d[0] = int64(baseU + (lo & 0xfff))
			d[1] = int64(baseU + ((lo >> 12) & 0xfff))
			d[2] = int64(baseU + ((lo >> 24) & 0xfff))
			d[3] = int64(baseU + ((lo >> 36) & 0xfff))
			d[4] = int64(baseU + ((lo >> 48) & 0xfff))
			d[5] = int64(baseU + (((lo >> 60) | (hi << 4)) & 0xfff))
			d[6] = int64(baseU + ((hi >> 8) & 0xfff))
			d[7] = int64(baseU + ((hi >> 20) & 0xfff))
		}
	}
	if rem := n & 7; rem != 0 {
		i := groups * 8
		bitPos := 0
		p := packed[groups*12:]
		for k := 0; k < rem; k++ {
			byteIdx := bitPos >> 3
			bitOff := uint(bitPos & 7)
			var u uint64
			for b := 0; b < 3 && byteIdx+b < len(p); b++ {
				u |= uint64(p[byteIdx+b]) << (b * 8)
			}
			dst[i+k] = int64(baseU + ((u >> bitOff) & 0xfff))
			bitPos += 12
		}
	}
}

func unpackFORInt64BW8Scalar(dst []int64, packed []byte, baseU uint64) {
	n := len(dst)
	if n == 0 {
		return
	}
	_ = dst[n-1]
	_ = packed[n-1]
	i := 0
	for ; i+8 <= n; i += 8 {
		w := binary.LittleEndian.Uint64(packed[i : i+8])
		d := dst[i : i+8 : i+8]
		d[0] = int64(baseU + (w & 0xff))
		d[1] = int64(baseU + ((w >> 8) & 0xff))
		d[2] = int64(baseU + ((w >> 16) & 0xff))
		d[3] = int64(baseU + ((w >> 24) & 0xff))
		d[4] = int64(baseU + ((w >> 32) & 0xff))
		d[5] = int64(baseU + ((w >> 40) & 0xff))
		d[6] = int64(baseU + ((w >> 48) & 0xff))
		d[7] = int64(baseU + (w >> 56))
	}
	for ; i < n; i++ {
		dst[i] = int64(baseU + uint64(packed[i]))
	}
}

func unpackFORInt64BW16Scalar(dst []int64, packed []byte, baseU uint64) {
	n := len(dst)
	if n == 0 {
		return
	}
	_ = packed[n*2-1]
	_ = dst[n-1]
	i := 0
	for ; i+4 <= n; i += 4 {
		w := binary.LittleEndian.Uint64(packed[i*2 : i*2+8])
		d := dst[i : i+4 : i+4]
		d[0] = int64(baseU + (w & 0xffff))
		d[1] = int64(baseU + ((w >> 16) & 0xffff))
		d[2] = int64(baseU + ((w >> 32) & 0xffff))
		d[3] = int64(baseU + (w >> 48))
	}
	for ; i < n; i++ {
		dst[i] = int64(baseU + uint64(binary.LittleEndian.Uint16(packed[i*2:i*2+2])))
	}
}

func unpackFORInt64BW32Scalar(dst []int64, packed []byte, baseU uint64) {
	n := len(dst)
	if n == 0 {
		return
	}
	_ = packed[n*4-1]
	_ = dst[n-1]
	i := 0
	for ; i+2 <= n; i += 2 {
		w := binary.LittleEndian.Uint64(packed[i*4 : i*4+8])
		d := dst[i : i+2 : i+2]
		d[0] = int64(baseU + (w & 0xffffffff))
		d[1] = int64(baseU + (w >> 32))
	}
	if i < n {
		dst[i] = int64(baseU + uint64(binary.LittleEndian.Uint32(packed[i*4:i*4+4])))
	}
}

func unpackUint32BW4Scalar(dst []uint32, packed []byte) {
	n := len(dst)
	i := 0
	if n >= 16 {
		groups := n >> 4
		_ = packed[groups*8-1]
		_ = dst[groups*16-1]
		for g := 0; g < groups; g++ {
			w := binary.LittleEndian.Uint64(packed[g*8 : g*8+8])
			d := dst[g*16 : g*16+16 : g*16+16]
			d[0] = uint32(w & 0x0f)
			d[1] = uint32((w >> 4) & 0x0f)
			d[2] = uint32((w >> 8) & 0x0f)
			d[3] = uint32((w >> 12) & 0x0f)
			d[4] = uint32((w >> 16) & 0x0f)
			d[5] = uint32((w >> 20) & 0x0f)
			d[6] = uint32((w >> 24) & 0x0f)
			d[7] = uint32((w >> 28) & 0x0f)
			d[8] = uint32((w >> 32) & 0x0f)
			d[9] = uint32((w >> 36) & 0x0f)
			d[10] = uint32((w >> 40) & 0x0f)
			d[11] = uint32((w >> 44) & 0x0f)
			d[12] = uint32((w >> 48) & 0x0f)
			d[13] = uint32((w >> 52) & 0x0f)
			d[14] = uint32((w >> 56) & 0x0f)
			d[15] = uint32(w >> 60)
		}
		i = groups << 4
	}
	for ; i+1 < n; i += 2 {
		b := uint32(packed[i>>1])
		dst[i] = b & 0x0f
		dst[i+1] = b >> 4
	}
	if i < n {
		dst[i] = uint32(packed[i>>1] & 0x0f)
	}
}

func unpackUint32BW8Scalar(dst []uint32, packed []byte) {
	n := len(dst)
	if n == 0 {
		return
	}
	_ = dst[n-1]
	_ = packed[n-1]
	i := 0
	for ; i+8 <= n; i += 8 {
		w := binary.LittleEndian.Uint64(packed[i : i+8])
		d := dst[i : i+8 : i+8]
		d[0] = uint32(w & 0xff)
		d[1] = uint32((w >> 8) & 0xff)
		d[2] = uint32((w >> 16) & 0xff)
		d[3] = uint32((w >> 24) & 0xff)
		d[4] = uint32((w >> 32) & 0xff)
		d[5] = uint32((w >> 40) & 0xff)
		d[6] = uint32((w >> 48) & 0xff)
		d[7] = uint32(w >> 56)
	}
	for ; i < n; i++ {
		dst[i] = uint32(packed[i])
	}
}

func unpackUint32BW16Scalar(dst []uint32, packed []byte) {
	n := len(dst)
	if n == 0 {
		return
	}
	_ = packed[n*2-1]
	_ = dst[n-1]
	i := 0
	for ; i+4 <= n; i += 4 {
		w := binary.LittleEndian.Uint64(packed[i*2 : i*2+8])
		d := dst[i : i+4 : i+4]
		d[0] = uint32(w & 0xffff)
		d[1] = uint32((w >> 16) & 0xffff)
		d[2] = uint32((w >> 32) & 0xffff)
		d[3] = uint32(w >> 48)
	}
	for ; i < n; i++ {
		dst[i] = uint32(binary.LittleEndian.Uint16(packed[i*2 : i*2+2]))
	}
}
