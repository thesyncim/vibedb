package pgwire

import (
	"encoding/binary"
	"math/bits"
	"slices"
)

func vbpNullBitmapBytes(n int) int { return (n + 7) >> 3 }

func vbpValidateNullBitmap(bm []byte, total int) (int, error) {
	need := vbpNullBitmapBytes(total)
	if len(bm) < need {
		return 0, ErrVBPCorrupt
	}
	if tail := uint(total & 7); tail != 0 && need > 0 && bm[need-1]>>tail != 0 {
		return 0, ErrVBPCorrupt
	}
	nc := 0
	for i := range need {
		nc += bits.OnesCount8(bm[i])
	}
	return nc, nil
}

func vbpPackedBytes(count int, bw uint8) (int, bool) {
	if count < 0 || bw > 64 {
		return 0, false
	}
	if count == 0 || bw == 0 {
		return 0, true
	}
	hi, lo := bits.Mul64(uint64(count), uint64(bw))
	if hi != 0 || lo > uint64(int(^uint(0)>>1)-7) {
		return 0, false
	}
	return int((lo + 7) >> 3), true
}

func vbpPackU64(dst []byte, vals []uint64, bw uint8) []byte {
	n := len(vals)
	if n == 0 || bw == 0 {
		return dst
	}
	need, _ := vbpPackedBytes(n, bw)
	start := len(dst)
	dst = slices.Grow(dst, need)[:start+need]
	out := dst[start : start+need]
	switch bw {
	case 8:
		for i, v := range vals {
			out[i] = byte(v)
		}
		return dst
	case 16:
		for i, v := range vals {
			binary.LittleEndian.PutUint16(out[i*2:], uint16(v))
		}
		return dst
	case 32:
		for i, v := range vals {
			binary.LittleEndian.PutUint32(out[i*4:], uint32(v))
		}
		return dst
	case 64:
		for i, v := range vals {
			binary.LittleEndian.PutUint64(out[i*8:], v)
		}
		return dst
	}
	var acc uint64
	var accBits uint8
	pos := 0
	for _, v := range vals {
		acc |= v << accBits
		if accBits+bw >= 64 {
			binary.LittleEndian.PutUint64(out[pos:], acc)
			pos += 8
			rem := accBits + bw - 64
			if rem > 0 {
				acc = v >> (bw - rem)
			} else {
				acc = 0
			}
			accBits = rem
			continue
		}
		accBits += bw
	}
	for accBits > 0 {
		out[pos] = byte(acc)
		pos++
		acc >>= 8
		if accBits <= 8 {
			break
		}
		accBits -= 8
	}
	return dst
}

func vbpUnpackU64(dst []uint64, src []byte, bw uint8) {
	n := len(dst)
	if n == 0 {
		return
	}
	if bw == 0 {
		clear(dst)
		return
	}
	switch bw {
	case 1:
		i := 0
		for ; i+8 <= n; i += 8 {
			b := uint64(src[i>>3])
			d := dst[i : i+8]
			d[0] = b & 1
			d[1] = (b >> 1) & 1
			d[2] = (b >> 2) & 1
			d[3] = (b >> 3) & 1
			d[4] = (b >> 4) & 1
			d[5] = (b >> 5) & 1
			d[6] = (b >> 6) & 1
			d[7] = (b >> 7) & 1
		}
		for ; i < n; i++ {
			dst[i] = uint64((src[i>>3] >> (uint(i) & 7)) & 1)
		}
		return
	case 2:
		i := 0
		for ; i+4 <= n; i += 4 {
			b := uint64(src[i>>2])
			d := dst[i : i+4]
			d[0] = b & 3
			d[1] = (b >> 2) & 3
			d[2] = (b >> 4) & 3
			d[3] = (b >> 6) & 3
		}
		for ; i < n; i++ {
			dst[i] = uint64((src[i>>2] >> (uint(i&3) * 2)) & 3)
		}
		return
	case 3:
		i := 0
		s := 0
		for ; i+8 <= n; i += 8 {
			w := uint32(src[s]) | uint32(src[s+1])<<8 | uint32(src[s+2])<<16
			d := dst[i : i+8]
			d[0] = uint64(w & 7)
			d[1] = uint64((w >> 3) & 7)
			d[2] = uint64((w >> 6) & 7)
			d[3] = uint64((w >> 9) & 7)
			d[4] = uint64((w >> 12) & 7)
			d[5] = uint64((w >> 15) & 7)
			d[6] = uint64((w >> 18) & 7)
			d[7] = uint64((w >> 21) & 7)
			s += 3
		}
		if i < n {
			bitPos := uint64(i) * 3
			srcLen := len(src)
			for ; i < n; i++ {
				bytePos := int(bitPos >> 3)
				shift := uint(bitPos & 7)
				var v uint64
				for k := 0; k < 2 && bytePos+k < srcLen; k++ {
					v |= uint64(src[bytePos+k]) << (uint(k) * 8)
				}
				dst[i] = (v >> shift) & 7
				bitPos += 3
			}
		}
		return
	case 4:
		i := 0
		for ; i+2 <= n; i += 2 {
			b := uint64(src[i>>1])
			dst[i] = b & 15
			dst[i+1] = b >> 4
		}
		if i < n {
			dst[i] = uint64(src[i>>1] & 15)
		}
		return
	case 8:
		for i := range n {
			dst[i] = uint64(src[i])
		}
		return
	case 16:
		for i := range n {
			dst[i] = uint64(binary.LittleEndian.Uint16(src[i*2:]))
		}
		return
	case 32:
		for i := range n {
			dst[i] = uint64(binary.LittleEndian.Uint32(src[i*4:]))
		}
		return
	case 64:
		for i := range n {
			dst[i] = binary.LittleEndian.Uint64(src[i*8:])
		}
		return
	}
	mask := (uint64(1) << bw) - 1
	var bitPos uint64
	srcLen := len(src)
	start := 0
	if srcLen >= 8 && bw <= 57 {
		safe := int((uint64(srcLen-8)<<3)/uint64(bw)) + 1
		if safe > n {
			safe = n
		}
		for i := range safe {
			v := binary.LittleEndian.Uint64(src[bitPos>>3:]) >> (bitPos & 7)
			dst[i] = v & mask
			bitPos += uint64(bw)
		}
		start = safe
	}
	for i := start; i < n; i++ {
		bytePos := int(bitPos >> 3)
		shift := uint(bitPos & 7)
		var v uint64
		if bytePos+8 <= srcLen {
			v = binary.LittleEndian.Uint64(src[bytePos:]) >> shift
		} else {
			for k := 0; k < 8 && bytePos+k < srcLen; k++ {
				v |= uint64(src[bytePos+k]) << (uint(k) * 8)
			}
			v >>= shift
		}
		if shift+uint(bw) > 64 {
			v |= uint64(src[bytePos+8]) << (64 - shift)
		}
		dst[i] = v & mask
		bitPos += uint64(bw)
	}
}

func vbpUvarintSize(u uint64) int { return (bits.Len64(u|1) + 6) / 7 }
func vbpZigzagEncode(v int64) uint64 {
	return uint64((v << 1) ^ (v >> 63))
}
func vbpZigzagDecode(u uint64) int64 {
	return int64((u >> 1) ^ -(u & 1))
}
