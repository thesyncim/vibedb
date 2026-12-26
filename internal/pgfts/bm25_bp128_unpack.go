package pgfts

import (
	"encoding/binary"
	"math"
)

// bp128ApplyDelta1Group writes 8 prefix-summed docIDs into d[0:8] using a
// balanced dependency tree so the loop-carried critical path on prev is just
// 2 additions instead of 8 serial additions.
// Calling with prev = math.MaxUint32 handles the first block (hasPrev == false)
// with zero branching via uint32 wraparound: MaxUint32 + v0 + 1 == v0.
func bp128ApplyDelta1Group8(d []uint32, prev, v0, v1, v2, v3, v4, v5, v6, v7 uint32) uint32 {
	_ = d[7]
	t0 := v0 + 1
	t1 := v1 + 1
	t2 := v2 + 1
	t3 := v3 + 1
	t4 := v4 + 1
	t5 := v5 + 1
	t6 := v6 + 1
	t7 := v7 + 1
	s01 := t0 + t1
	s23 := t2 + t3
	s45 := t4 + t5
	s67 := t6 + t7
	s03 := s01 + s23
	s47 := s45 + s67
	d0 := prev + t0
	d1 := prev + s01
	d2 := d1 + t2
	d3 := prev + s03
	d4 := d3 + t4
	d5 := d3 + s45
	d6 := d5 + t6
	d7 := d3 + s47
	d[0] = d0
	d[1] = d1
	d[2] = d2
	d[3] = d3
	d[4] = d4
	d[5] = d5
	d[6] = d6
	d[7] = d7
	return d7
}

// bp128Unpack128Fast unpacks a full 128-element BP128 block using bounds-check-
// eliminated fixed-width SWAR/unrolled kernels for common bit widths and a
// branch-free uint64 barrel loader for remaining widths.
func bp128Unpack128Fast(src []byte, bw uint8, dst *[bp128BlockDocs]uint32) {
	if bw == 0 {
		*dst = [bp128BlockDocs]uint32{}
		return
	}
	need := int(bw) * 16
	if len(src) < need {
		bp128UnpackBlockScalar(src, bp128BlockDocs, bw, dst[:])
		return
	}
	s := src[:need:need]
	_ = dst[127]
	switch bw {
	case 1:
		for i := range 16 {
			v := uint32(s[i])
			d := dst[i*8 : i*8+8]
			_ = d[7]
			d[0] = v & 1
			d[1] = (v >> 1) & 1
			d[2] = (v >> 2) & 1
			d[3] = (v >> 3) & 1
			d[4] = (v >> 4) & 1
			d[5] = (v >> 5) & 1
			d[6] = (v >> 6) & 1
			d[7] = (v >> 7) & 1
		}
	case 2:
		for i := range 16 {
			v := uint32(binary.LittleEndian.Uint16(s[i*2:]))
			d := dst[i*8 : i*8+8]
			_ = d[7]
			d[0] = v & 3
			d[1] = (v >> 2) & 3
			d[2] = (v >> 4) & 3
			d[3] = (v >> 6) & 3
			d[4] = (v >> 8) & 3
			d[5] = (v >> 10) & 3
			d[6] = (v >> 12) & 3
			d[7] = (v >> 14) & 3
		}
	case 3:
		for i := range 16 {
			g := s[i*3 : i*3+3]
			v := uint32(g[0]) | (uint32(g[1]) << 8) | (uint32(g[2]) << 16)
			d := dst[i*8 : i*8+8]
			_ = d[7]
			d[0] = v & 7
			d[1] = (v >> 3) & 7
			d[2] = (v >> 6) & 7
			d[3] = (v >> 9) & 7
			d[4] = (v >> 12) & 7
			d[5] = (v >> 15) & 7
			d[6] = (v >> 18) & 7
			d[7] = (v >> 21) & 7
		}
	case 4:
		for i := range 16 {
			v := binary.LittleEndian.Uint32(s[i*4:])
			d := dst[i*8 : i*8+8]
			_ = d[7]
			d[0] = v & 15
			d[1] = (v >> 4) & 15
			d[2] = (v >> 8) & 15
			d[3] = (v >> 12) & 15
			d[4] = (v >> 16) & 15
			d[5] = (v >> 20) & 15
			d[6] = (v >> 24) & 15
			d[7] = (v >> 28) & 15
		}
	case 5:
		for i := range 16 {
			g := s[i*5 : i*5+5]
			v := uint64(binary.LittleEndian.Uint32(g)) | (uint64(g[4]) << 32)
			d := dst[i*8 : i*8+8]
			_ = d[7]
			d[0] = uint32(v) & 31
			d[1] = uint32(v>>5) & 31
			d[2] = uint32(v>>10) & 31
			d[3] = uint32(v>>15) & 31
			d[4] = uint32(v>>20) & 31
			d[5] = uint32(v>>25) & 31
			d[6] = uint32(v>>30) & 31
			d[7] = uint32(v>>35) & 31
		}
	case 6:
		for i := range 16 {
			g := s[i*6 : i*6+6]
			v := uint64(binary.LittleEndian.Uint32(g)) | (uint64(binary.LittleEndian.Uint16(g[4:])) << 32)
			d := dst[i*8 : i*8+8]
			_ = d[7]
			d[0] = uint32(v) & 63
			d[1] = uint32(v>>6) & 63
			d[2] = uint32(v>>12) & 63
			d[3] = uint32(v>>18) & 63
			d[4] = uint32(v>>24) & 63
			d[5] = uint32(v>>30) & 63
			d[6] = uint32(v>>36) & 63
			d[7] = uint32(v>>42) & 63
		}
	case 7:
		for i := range 16 {
			g := s[i*7 : i*7+7]
			v := uint64(binary.LittleEndian.Uint32(g)) | (uint64(binary.LittleEndian.Uint16(g[4:])) << 32) | (uint64(g[6]) << 48)
			d := dst[i*8 : i*8+8]
			_ = d[7]
			d[0] = uint32(v) & 127
			d[1] = uint32(v>>7) & 127
			d[2] = uint32(v>>14) & 127
			d[3] = uint32(v>>21) & 127
			d[4] = uint32(v>>28) & 127
			d[5] = uint32(v>>35) & 127
			d[6] = uint32(v>>42) & 127
			d[7] = uint32(v>>49) & 127
		}
	case 8:
		for i := range 16 {
			v := binary.LittleEndian.Uint64(s[i*8:])
			d := dst[i*8 : i*8+8]
			_ = d[7]
			d[0] = uint32(v) & 0xFF
			d[1] = uint32(v>>8) & 0xFF
			d[2] = uint32(v>>16) & 0xFF
			d[3] = uint32(v>>24) & 0xFF
			d[4] = uint32(v>>32) & 0xFF
			d[5] = uint32(v>>40) & 0xFF
			d[6] = uint32(v>>48) & 0xFF
			d[7] = uint32(v>>56) & 0xFF
		}
	case 9:
		for i := range 16 {
			g := s[i*9 : i*9+9]
			lo := binary.LittleEndian.Uint64(g)
			hi := uint64(g[8])
			d := dst[i*8 : i*8+8]
			_ = d[7]
			d[0] = uint32(lo) & 0x1FF
			d[1] = uint32(lo>>9) & 0x1FF
			d[2] = uint32(lo>>18) & 0x1FF
			d[3] = uint32(lo>>27) & 0x1FF
			d[4] = uint32(lo>>36) & 0x1FF
			d[5] = uint32(lo>>45) & 0x1FF
			d[6] = uint32(lo>>54) & 0x1FF
			d[7] = uint32((lo>>63)|(hi<<1)) & 0x1FF
		}
	case 10:
		for i := range 16 {
			g := s[i*10 : i*10+10]
			lo := binary.LittleEndian.Uint64(g)
			hi := uint64(binary.LittleEndian.Uint16(g[8:]))
			d := dst[i*8 : i*8+8]
			_ = d[7]
			d[0] = uint32(lo) & 0x3FF
			d[1] = uint32(lo>>10) & 0x3FF
			d[2] = uint32(lo>>20) & 0x3FF
			d[3] = uint32(lo>>30) & 0x3FF
			d[4] = uint32(lo>>40) & 0x3FF
			d[5] = uint32(lo>>50) & 0x3FF
			d[6] = uint32((lo>>60)|(hi<<4)) & 0x3FF
			d[7] = uint32(hi>>6) & 0x3FF
		}
	case 11:
		for i := range 16 {
			g := s[i*11 : i*11+11]
			lo := binary.LittleEndian.Uint64(g)
			hi := uint64(binary.LittleEndian.Uint16(g[8:])) | (uint64(g[10]) << 16)
			d := dst[i*8 : i*8+8]
			_ = d[7]
			d[0] = uint32(lo) & 0x7FF
			d[1] = uint32(lo>>11) & 0x7FF
			d[2] = uint32(lo>>22) & 0x7FF
			d[3] = uint32(lo>>33) & 0x7FF
			d[4] = uint32(lo>>44) & 0x7FF
			d[5] = uint32((lo>>55)|(hi<<9)) & 0x7FF
			d[6] = uint32(hi>>2) & 0x7FF
			d[7] = uint32(hi>>13) & 0x7FF
		}
	case 12:
		for i := range 16 {
			g := s[i*12 : i*12+12]
			lo := binary.LittleEndian.Uint64(g)
			hi := uint64(binary.LittleEndian.Uint32(g[8:]))
			d := dst[i*8 : i*8+8]
			_ = d[7]
			d[0] = uint32(lo) & 0xFFF
			d[1] = uint32(lo>>12) & 0xFFF
			d[2] = uint32(lo>>24) & 0xFFF
			d[3] = uint32(lo>>36) & 0xFFF
			d[4] = uint32(lo>>48) & 0xFFF
			d[5] = uint32((lo>>60)|(hi<<4)) & 0xFFF
			d[6] = uint32(hi>>8) & 0xFFF
			d[7] = uint32(hi>>20) & 0xFFF
		}
	case 13:
		for i := range 16 {
			g := s[i*13 : i*13+13]
			lo := binary.LittleEndian.Uint64(g)
			hi := uint64(binary.LittleEndian.Uint32(g[8:])) | (uint64(g[12]) << 32)
			d := dst[i*8 : i*8+8]
			_ = d[7]
			d[0] = uint32(lo) & 0x1FFF
			d[1] = uint32(lo>>13) & 0x1FFF
			d[2] = uint32(lo>>26) & 0x1FFF
			d[3] = uint32(lo>>39) & 0x1FFF
			d[4] = uint32((lo>>52)|(hi<<12)) & 0x1FFF
			d[5] = uint32(hi>>1) & 0x1FFF
			d[6] = uint32(hi>>14) & 0x1FFF
			d[7] = uint32(hi>>27) & 0x1FFF
		}
	case 14:
		for i := range 16 {
			g := s[i*14 : i*14+14]
			lo := binary.LittleEndian.Uint64(g)
			hi := uint64(binary.LittleEndian.Uint32(g[8:])) | (uint64(binary.LittleEndian.Uint16(g[12:])) << 32)
			d := dst[i*8 : i*8+8]
			_ = d[7]
			d[0] = uint32(lo) & 0x3FFF
			d[1] = uint32(lo>>14) & 0x3FFF
			d[2] = uint32(lo>>28) & 0x3FFF
			d[3] = uint32(lo>>42) & 0x3FFF
			d[4] = uint32((lo>>56)|(hi<<8)) & 0x3FFF
			d[5] = uint32(hi>>6) & 0x3FFF
			d[6] = uint32(hi>>20) & 0x3FFF
			d[7] = uint32(hi>>34) & 0x3FFF
		}
	case 15:
		for i := range 16 {
			g := s[i*15 : i*15+15]
			lo := binary.LittleEndian.Uint64(g)
			hi := uint64(binary.LittleEndian.Uint32(g[8:])) | (uint64(binary.LittleEndian.Uint16(g[12:])) << 32) | (uint64(g[14]) << 48)
			d := dst[i*8 : i*8+8]
			_ = d[7]
			d[0] = uint32(lo) & 0x7FFF
			d[1] = uint32(lo>>15) & 0x7FFF
			d[2] = uint32(lo>>30) & 0x7FFF
			d[3] = uint32(lo>>45) & 0x7FFF
			d[4] = uint32((lo>>60)|(hi<<4)) & 0x7FFF
			d[5] = uint32(hi>>11) & 0x7FFF
			d[6] = uint32(hi>>26) & 0x7FFF
			d[7] = uint32(hi>>41) & 0x7FFF
		}
	case 16:
		for i := range 16 {
			g := s[i*16 : i*16+16]
			lo := binary.LittleEndian.Uint64(g[0:])
			hi := binary.LittleEndian.Uint64(g[8:])
			d := dst[i*8 : i*8+8]
			_ = d[7]
			d[0] = uint32(lo) & 0xFFFF
			d[1] = uint32(lo>>16) & 0xFFFF
			d[2] = uint32(lo>>32) & 0xFFFF
			d[3] = uint32(lo >> 48)
			d[4] = uint32(hi) & 0xFFFF
			d[5] = uint32(hi>>16) & 0xFFFF
			d[6] = uint32(hi>>32) & 0xFFFF
			d[7] = uint32(hi >> 48)
		}
	case 20:
		for i := range 16 {
			g := s[i*20 : i*20+20]
			w0 := binary.LittleEndian.Uint64(g[0:])
			w1 := binary.LittleEndian.Uint64(g[8:])
			w2 := uint64(binary.LittleEndian.Uint32(g[16:]))
			d := dst[i*8 : i*8+8]
			_ = d[7]
			d[0] = uint32(w0) & 0xFFFFF
			d[1] = uint32(w0>>20) & 0xFFFFF
			d[2] = uint32(w0>>40) & 0xFFFFF
			d[3] = uint32((w0>>60)|(w1<<4)) & 0xFFFFF
			d[4] = uint32(w1>>16) & 0xFFFFF
			d[5] = uint32(w1>>36) & 0xFFFFF
			d[6] = uint32((w1>>56)|(w2<<8)) & 0xFFFFF
			d[7] = uint32(w2>>12) & 0xFFFFF
		}
	case 24:
		for i := range 32 {
			g := s[i*12 : i*12+12]
			lo := binary.LittleEndian.Uint64(g[0:])
			hi := uint64(binary.LittleEndian.Uint32(g[8:]))
			d := dst[i*4 : i*4+4]
			_ = d[3]
			d[0] = uint32(lo) & 0xFFFFFF
			d[1] = uint32(lo>>24) & 0xFFFFFF
			d[2] = uint32((lo>>48)|(hi<<16)) & 0xFFFFFF
			d[3] = uint32(hi>>8) & 0xFFFFFF
		}
	case 32:
		for i := range 16 {
			g := s[i*32 : i*32+32]
			d := dst[i*8 : i*8+8]
			_ = d[7]
			d[0] = binary.LittleEndian.Uint32(g[0:])
			d[1] = binary.LittleEndian.Uint32(g[4:])
			d[2] = binary.LittleEndian.Uint32(g[8:])
			d[3] = binary.LittleEndian.Uint32(g[12:])
			d[4] = binary.LittleEndian.Uint32(g[16:])
			d[5] = binary.LittleEndian.Uint32(g[20:])
			d[6] = binary.LittleEndian.Uint32(g[24:])
			d[7] = binary.LittleEndian.Uint32(g[28:])
		}
	default:
		mask := uint64((uint32(1) << bw) - 1)
		step := uint64(bw)
		var bitPos uint64
		i := 0
		for ; i+4 <= 120; i += 4 {
			b0 := bitPos
			b1 := bitPos + step
			b2 := bitPos + 2*step
			b3 := bitPos + 3*step
			bitPos += 4 * step
			d := dst[i : i+4]
			_ = d[3]
			d[0] = uint32((binary.LittleEndian.Uint64(s[b0>>3:]) >> uint(b0&7)) & mask)
			d[1] = uint32((binary.LittleEndian.Uint64(s[b1>>3:]) >> uint(b1&7)) & mask)
			d[2] = uint32((binary.LittleEndian.Uint64(s[b2>>3:]) >> uint(b2&7)) & mask)
			d[3] = uint32((binary.LittleEndian.Uint64(s[b3>>3:]) >> uint(b3&7)) & mask)
		}
		for ; i < bp128BlockDocs; i++ {
			bOff := int(bitPos >> 3)
			shift := uint(bitPos & 7)
			var val uint64
			if bOff+8 <= len(s) {
				val = binary.LittleEndian.Uint64(s[bOff:]) >> shift
			} else {
				var sh uint
				for k := bOff; k < len(s); k++ {
					val |= uint64(s[k]) << sh
					sh += 8
				}
				val >>= shift
			}
			dst[i] = uint32(val & mask)
			bitPos += step
		}
	}
}

// bp128Unpack128Delta1 fuses bit-unpacking and delta-1 prefix-sum decoding
// into a single register pass over a 128-doc block.
func bp128Unpack128Delta1(src []byte, bw uint8, hasPrev bool, prev uint32, dst *[bp128BlockDocs]uint32) {
	if !hasPrev {
		prev = math.MaxUint32
	}
	if bw == 0 {
		base := prev + 1
		_ = dst[127]
		for i := 0; i < bp128BlockDocs; i += 8 {
			d := dst[i : i+8]
			_ = d[7]
			b := base + uint32(i)
			d[0] = b
			d[1] = b + 1
			d[2] = b + 2
			d[3] = b + 3
			d[4] = b + 4
			d[5] = b + 5
			d[6] = b + 6
			d[7] = b + 7
		}
		return
	}
	need := int(bw) * 16
	if len(src) < need {
		bp128UnpackBlockScalar(src, bp128BlockDocs, bw, dst[:])
		for i := range bp128BlockDocs {
			prev = prev + dst[i] + 1
			dst[i] = prev
		}
		return
	}
	s := src[:need:need]
	_ = dst[127]
	switch bw {
	case 1:
		for i := range 16 {
			v := uint32(s[i])
			prev = bp128ApplyDelta1Group8(dst[i*8:i*8+8], prev,
				v&1, (v>>1)&1, (v>>2)&1, (v>>3)&1,
				(v>>4)&1, (v>>5)&1, (v>>6)&1, (v>>7)&1)
		}
	case 2:
		for i := range 16 {
			v := uint32(binary.LittleEndian.Uint16(s[i*2:]))
			prev = bp128ApplyDelta1Group8(dst[i*8:i*8+8], prev,
				v&3, (v>>2)&3, (v>>4)&3, (v>>6)&3,
				(v>>8)&3, (v>>10)&3, (v>>12)&3, (v>>14)&3)
		}
	case 3:
		for i := range 16 {
			g := s[i*3 : i*3+3]
			v := uint32(g[0]) | (uint32(g[1]) << 8) | (uint32(g[2]) << 16)
			prev = bp128ApplyDelta1Group8(dst[i*8:i*8+8], prev,
				v&7, (v>>3)&7, (v>>6)&7, (v>>9)&7,
				(v>>12)&7, (v>>15)&7, (v>>18)&7, (v>>21)&7)
		}
	case 4:
		for i := range 16 {
			v := binary.LittleEndian.Uint32(s[i*4:])
			prev = bp128ApplyDelta1Group8(dst[i*8:i*8+8], prev,
				v&15, (v>>4)&15, (v>>8)&15, (v>>12)&15,
				(v>>16)&15, (v>>20)&15, (v>>24)&15, (v>>28)&15)
		}
	case 5:
		for i := range 16 {
			g := s[i*5 : i*5+5]
			v := uint64(binary.LittleEndian.Uint32(g)) | (uint64(g[4]) << 32)
			prev = bp128ApplyDelta1Group8(dst[i*8:i*8+8], prev,
				uint32(v)&31, uint32(v>>5)&31, uint32(v>>10)&31, uint32(v>>15)&31,
				uint32(v>>20)&31, uint32(v>>25)&31, uint32(v>>30)&31, uint32(v>>35)&31)
		}
	case 6:
		for i := range 16 {
			g := s[i*6 : i*6+6]
			v := uint64(binary.LittleEndian.Uint32(g)) | (uint64(binary.LittleEndian.Uint16(g[4:])) << 32)
			prev = bp128ApplyDelta1Group8(dst[i*8:i*8+8], prev,
				uint32(v)&63, uint32(v>>6)&63, uint32(v>>12)&63, uint32(v>>18)&63,
				uint32(v>>24)&63, uint32(v>>30)&63, uint32(v>>36)&63, uint32(v>>42)&63)
		}
	case 7:
		for i := range 16 {
			g := s[i*7 : i*7+7]
			v := uint64(binary.LittleEndian.Uint32(g)) | (uint64(binary.LittleEndian.Uint16(g[4:])) << 32) | (uint64(g[6]) << 48)
			prev = bp128ApplyDelta1Group8(dst[i*8:i*8+8], prev,
				uint32(v)&127, uint32(v>>7)&127, uint32(v>>14)&127, uint32(v>>21)&127,
				uint32(v>>28)&127, uint32(v>>35)&127, uint32(v>>42)&127, uint32(v>>49)&127)
		}
	case 8:
		for i := range 16 {
			v := binary.LittleEndian.Uint64(s[i*8:])
			prev = bp128ApplyDelta1Group8(dst[i*8:i*8+8], prev,
				uint32(v)&0xFF, uint32(v>>8)&0xFF, uint32(v>>16)&0xFF, uint32(v>>24)&0xFF,
				uint32(v>>32)&0xFF, uint32(v>>40)&0xFF, uint32(v>>48)&0xFF, uint32(v>>56)&0xFF)
		}
	case 9:
		for i := range 16 {
			g := s[i*9 : i*9+9]
			lo := binary.LittleEndian.Uint64(g)
			hi := uint64(g[8])
			prev = bp128ApplyDelta1Group8(dst[i*8:i*8+8], prev,
				uint32(lo)&0x1FF, uint32(lo>>9)&0x1FF, uint32(lo>>18)&0x1FF, uint32(lo>>27)&0x1FF,
				uint32(lo>>36)&0x1FF, uint32(lo>>45)&0x1FF, uint32(lo>>54)&0x1FF, uint32((lo>>63)|(hi<<1))&0x1FF)
		}
	case 10:
		for i := range 16 {
			g := s[i*10 : i*10+10]
			lo := binary.LittleEndian.Uint64(g)
			hi := uint64(binary.LittleEndian.Uint16(g[8:]))
			prev = bp128ApplyDelta1Group8(dst[i*8:i*8+8], prev,
				uint32(lo)&0x3FF, uint32(lo>>10)&0x3FF, uint32(lo>>20)&0x3FF, uint32(lo>>30)&0x3FF,
				uint32(lo>>40)&0x3FF, uint32(lo>>50)&0x3FF, uint32((lo>>60)|(hi<<4))&0x3FF, uint32(hi>>6)&0x3FF)
		}
	case 11:
		for i := range 16 {
			g := s[i*11 : i*11+11]
			lo := binary.LittleEndian.Uint64(g)
			hi := uint64(binary.LittleEndian.Uint16(g[8:])) | (uint64(g[10]) << 16)
			prev = bp128ApplyDelta1Group8(dst[i*8:i*8+8], prev,
				uint32(lo)&0x7FF, uint32(lo>>11)&0x7FF, uint32(lo>>22)&0x7FF, uint32(lo>>33)&0x7FF,
				uint32(lo>>44)&0x7FF, uint32((lo>>55)|(hi<<9))&0x7FF, uint32(hi>>2)&0x7FF, uint32(hi>>13)&0x7FF)
		}
	case 12:
		for i := range 16 {
			g := s[i*12 : i*12+12]
			lo := binary.LittleEndian.Uint64(g)
			hi := uint64(binary.LittleEndian.Uint32(g[8:]))
			prev = bp128ApplyDelta1Group8(dst[i*8:i*8+8], prev,
				uint32(lo)&0xFFF, uint32(lo>>12)&0xFFF, uint32(lo>>24)&0xFFF, uint32(lo>>36)&0xFFF,
				uint32(lo>>48)&0xFFF, uint32((lo>>60)|(hi<<4))&0xFFF, uint32(hi>>8)&0xFFF, uint32(hi>>20)&0xFFF)
		}
	case 16:
		for i := range 16 {
			g := s[i*16 : i*16+16]
			lo := binary.LittleEndian.Uint64(g[0:])
			hi := binary.LittleEndian.Uint64(g[8:])
			prev = bp128ApplyDelta1Group8(dst[i*8:i*8+8], prev,
				uint32(lo)&0xFFFF, uint32(lo>>16)&0xFFFF, uint32(lo>>32)&0xFFFF, uint32(lo>>48),
				uint32(hi)&0xFFFF, uint32(hi>>16)&0xFFFF, uint32(hi>>32)&0xFFFF, uint32(hi>>48))
		}
	case 20:
		for i := range 16 {
			g := s[i*20 : i*20+20]
			w0 := binary.LittleEndian.Uint64(g[0:])
			w1 := binary.LittleEndian.Uint64(g[8:])
			w2 := uint64(binary.LittleEndian.Uint32(g[16:]))
			prev = bp128ApplyDelta1Group8(dst[i*8:i*8+8], prev,
				uint32(w0)&0xFFFFF, uint32(w0>>20)&0xFFFFF, uint32(w0>>40)&0xFFFFF, uint32((w0>>60)|(w1<<4))&0xFFFFF,
				uint32(w1>>16)&0xFFFFF, uint32(w1>>36)&0xFFFFF, uint32((w1>>56)|(w2<<8))&0xFFFFF, uint32(w2>>12)&0xFFFFF)
		}
	default:
		bp128Unpack128Impl(s, bw, dst)
		for i := 0; i < bp128BlockDocs; i += 8 {
			d := dst[i : i+8]
			_ = d[7]
			prev = bp128ApplyDelta1Group8(d, prev, d[0], d[1], d[2], d[3], d[4], d[5], d[6], d[7])
		}
	}
}

// bp128Unpack128Add1 fuses bit-unpacking and +1 (tf-1 -> tf) in a single pass
// over a 128-doc block.
func bp128Unpack128Add1(src []byte, bw uint8, dst *[bp128BlockDocs]uint32) {
	if bw == 0 {
		_ = dst[127]
		for i := 0; i < bp128BlockDocs; i += 8 {
			d := dst[i : i+8]
			_ = d[7]
			d[0] = 1
			d[1] = 1
			d[2] = 1
			d[3] = 1
			d[4] = 1
			d[5] = 1
			d[6] = 1
			d[7] = 1
		}
		return
	}
	need := int(bw) * 16
	if len(src) < need {
		bp128UnpackBlockScalar(src, bp128BlockDocs, bw, dst[:])
		for i := range bp128BlockDocs {
			dst[i]++
		}
		return
	}
	s := src[:need:need]
	_ = dst[127]
	switch bw {
	case 1:
		for i := range 16 {
			v := uint32(s[i])
			d := dst[i*8 : i*8+8]
			_ = d[7]
			d[0] = (v & 1) + 1
			d[1] = ((v >> 1) & 1) + 1
			d[2] = ((v >> 2) & 1) + 1
			d[3] = ((v >> 3) & 1) + 1
			d[4] = ((v >> 4) & 1) + 1
			d[5] = ((v >> 5) & 1) + 1
			d[6] = ((v >> 6) & 1) + 1
			d[7] = ((v >> 7) & 1) + 1
		}
	case 2:
		for i := range 16 {
			v := uint32(binary.LittleEndian.Uint16(s[i*2:]))
			d := dst[i*8 : i*8+8]
			_ = d[7]
			d[0] = (v & 3) + 1
			d[1] = ((v >> 2) & 3) + 1
			d[2] = ((v >> 4) & 3) + 1
			d[3] = ((v >> 6) & 3) + 1
			d[4] = ((v >> 8) & 3) + 1
			d[5] = ((v >> 10) & 3) + 1
			d[6] = ((v >> 12) & 3) + 1
			d[7] = ((v >> 14) & 3) + 1
		}
	case 3:
		for i := range 16 {
			g := s[i*3 : i*3+3]
			v := uint32(g[0]) | (uint32(g[1]) << 8) | (uint32(g[2]) << 16)
			d := dst[i*8 : i*8+8]
			_ = d[7]
			d[0] = (v & 7) + 1
			d[1] = ((v >> 3) & 7) + 1
			d[2] = ((v >> 6) & 7) + 1
			d[3] = ((v >> 9) & 7) + 1
			d[4] = ((v >> 12) & 7) + 1
			d[5] = ((v >> 15) & 7) + 1
			d[6] = ((v >> 18) & 7) + 1
			d[7] = ((v >> 21) & 7) + 1
		}
	case 4:
		for i := range 16 {
			v := binary.LittleEndian.Uint32(s[i*4:])
			d := dst[i*8 : i*8+8]
			_ = d[7]
			d[0] = (v & 15) + 1
			d[1] = ((v >> 4) & 15) + 1
			d[2] = ((v >> 8) & 15) + 1
			d[3] = ((v >> 12) & 15) + 1
			d[4] = ((v >> 16) & 15) + 1
			d[5] = ((v >> 20) & 15) + 1
			d[6] = ((v >> 24) & 15) + 1
			d[7] = ((v >> 28) & 15) + 1
		}
	case 5:
		for i := range 16 {
			g := s[i*5 : i*5+5]
			v := uint64(binary.LittleEndian.Uint32(g)) | (uint64(g[4]) << 32)
			d := dst[i*8 : i*8+8]
			_ = d[7]
			d[0] = (uint32(v) & 31) + 1
			d[1] = (uint32(v>>5) & 31) + 1
			d[2] = (uint32(v>>10) & 31) + 1
			d[3] = (uint32(v>>15) & 31) + 1
			d[4] = (uint32(v>>20) & 31) + 1
			d[5] = (uint32(v>>25) & 31) + 1
			d[6] = (uint32(v>>30) & 31) + 1
			d[7] = (uint32(v>>35) & 31) + 1
		}
	case 6:
		for i := range 16 {
			g := s[i*6 : i*6+6]
			v := uint64(binary.LittleEndian.Uint32(g)) | (uint64(binary.LittleEndian.Uint16(g[4:])) << 32)
			d := dst[i*8 : i*8+8]
			_ = d[7]
			d[0] = (uint32(v) & 63) + 1
			d[1] = (uint32(v>>6) & 63) + 1
			d[2] = (uint32(v>>12) & 63) + 1
			d[3] = (uint32(v>>18) & 63) + 1
			d[4] = (uint32(v>>24) & 63) + 1
			d[5] = (uint32(v>>30) & 63) + 1
			d[6] = (uint32(v>>36) & 63) + 1
			d[7] = (uint32(v>>42) & 63) + 1
		}
	case 7:
		for i := range 16 {
			g := s[i*7 : i*7+7]
			v := uint64(binary.LittleEndian.Uint32(g)) | (uint64(binary.LittleEndian.Uint16(g[4:])) << 32) | (uint64(g[6]) << 48)
			d := dst[i*8 : i*8+8]
			_ = d[7]
			d[0] = (uint32(v) & 127) + 1
			d[1] = (uint32(v>>7) & 127) + 1
			d[2] = (uint32(v>>14) & 127) + 1
			d[3] = (uint32(v>>21) & 127) + 1
			d[4] = (uint32(v>>28) & 127) + 1
			d[5] = (uint32(v>>35) & 127) + 1
			d[6] = (uint32(v>>42) & 127) + 1
			d[7] = (uint32(v>>49) & 127) + 1
		}
	case 8:
		for i := range 16 {
			v := binary.LittleEndian.Uint64(s[i*8:])
			d := dst[i*8 : i*8+8]
			_ = d[7]
			d[0] = (uint32(v) & 0xFF) + 1
			d[1] = (uint32(v>>8) & 0xFF) + 1
			d[2] = (uint32(v>>16) & 0xFF) + 1
			d[3] = (uint32(v>>24) & 0xFF) + 1
			d[4] = (uint32(v>>32) & 0xFF) + 1
			d[5] = (uint32(v>>40) & 0xFF) + 1
			d[6] = (uint32(v>>48) & 0xFF) + 1
			d[7] = (uint32(v>>56) & 0xFF) + 1
		}
	case 16:
		for i := range 16 {
			g := s[i*16 : i*16+16]
			lo := binary.LittleEndian.Uint64(g[0:])
			hi := binary.LittleEndian.Uint64(g[8:])
			d := dst[i*8 : i*8+8]
			_ = d[7]
			d[0] = (uint32(lo) & 0xFFFF) + 1
			d[1] = (uint32(lo>>16) & 0xFFFF) + 1
			d[2] = (uint32(lo>>32) & 0xFFFF) + 1
			d[3] = (uint32(lo >> 48)) + 1
			d[4] = (uint32(hi) & 0xFFFF) + 1
			d[5] = (uint32(hi>>16) & 0xFFFF) + 1
			d[6] = (uint32(hi>>32) & 0xFFFF) + 1
			d[7] = (uint32(hi >> 48)) + 1
		}
	default:
		bp128Unpack128Impl(s, bw, dst)
		for i := 0; i < bp128BlockDocs; i += 8 {
			d := dst[i : i+8]
			_ = d[7]
			d[0]++
			d[1]++
			d[2]++
			d[3]++
			d[4]++
			d[5]++
			d[6]++
			d[7]++
		}
	}
}
