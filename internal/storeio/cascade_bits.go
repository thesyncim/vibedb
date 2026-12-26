package storeio

import (
	"encoding/binary"
	"github.com/thesyncim/vibedb/internal/crc32c"
)

// Shared CRC32C table, hashes, and LSB-first bit packing helpers used by
// both recursive CSC1 frames and VPC2 column frames.
var cascadeCRCTable = crc32c.Table

func cascadeBitMask(w uint8) uint64 {
	if w == 64 {
		return ^uint64(0)
	}
	return (uint64(1) << w) - 1
}

func cascadeReadBits(src []byte, bitPos int, w uint8) uint64 {
	if w == 0 {
		return 0
	}
	byteAt := bitPos >> 3
	if w == 64 && bitPos&7 == 0 {
		return binary.LittleEndian.Uint64(src[byteAt:])
	}
	shift := uint(bitPos & 7)
	if byteAt+8 <= len(src) {
		val := binary.LittleEndian.Uint64(src[byteAt:]) >> shift
		if int(shift)+int(w) > 64 {
			extra := uint64(src[byteAt+8]) << uint(64-int(shift))
			val |= extra
		}
		return val & cascadeBitMask(w)
	}
	var val uint64
	bitsRead := 0
	curByte := byteAt
	curShift := shift
	for bitsRead < int(w) {
		val |= (uint64(src[curByte]) >> curShift) << uint(bitsRead)
		bitsRead += 8 - int(curShift)
		curByte++
		curShift = 0
	}
	return val & cascadeBitMask(w)
}

type cascadeBitWriter struct {
	buf     []byte
	acc     uint64
	accBits int
}

func (w *cascadeBitWriter) writeBits(val uint64, width int) {
	if width <= 0 {
		return
	}
	if width < 64 {
		val &= (uint64(1) << uint(width)) - 1
	}
	rem := 64 - w.accBits
	w.acc |= val << uint(w.accBits)
	if width > rem {
		w.buf = binary.LittleEndian.AppendUint64(w.buf, w.acc)
		w.acc = val >> uint(rem)
		w.accBits = width - rem
		return
	}
	w.accBits += width
	for w.accBits >= 8 {
		w.buf = append(w.buf, byte(w.acc))
		w.acc >>= 8
		w.accBits -= 8
	}
}

func (w *cascadeBitWriter) flush() []byte {
	for w.accBits > 0 {
		w.buf = append(w.buf, byte(w.acc))
		w.acc >>= 8
		w.accBits -= 8
	}
	return w.buf
}

type cascadeBitReader struct {
	src     []byte
	pos     int
	acc     uint64
	accBits int
}

func (r *cascadeBitReader) readBits(width int) (uint64, bool) {
	if width <= 0 {
		return 0, true
	}
	if r.accBits <= 32 && r.pos+4 <= len(r.src) {
		r.acc |= uint64(binary.LittleEndian.Uint32(r.src[r.pos:])) << uint(r.accBits)
		r.pos += 4
		r.accBits += 32
	}
	for r.accBits <= 56 && r.pos < len(r.src) {
		r.acc |= uint64(r.src[r.pos]) << uint(r.accBits)
		r.pos++
		r.accBits += 8
	}
	if r.accBits >= width {
		var val uint64
		if width == 64 {
			val = r.acc
			r.acc = 0
		} else {
			val = r.acc & ((uint64(1) << uint(width)) - 1)
			r.acc >>= uint(width)
		}
		r.accBits -= width
		return val, true
	}
	// Boundary spanning >56 bits across the 9th byte.
	val := r.acc
	have := r.accBits
	r.acc = 0
	r.accBits = 0
	for have < width {
		if r.pos >= len(r.src) {
			return 0, false
		}
		b := uint64(r.src[r.pos])
		r.pos++
		need := width - have
		if need >= 8 {
			val |= b << uint(have)
			have += 8
		} else {
			val |= (b & ((1 << uint(need)) - 1)) << uint(have)
			r.acc = b >> uint(need)
			r.accBits = 8 - need
			have = width
		}
	}
	return val, true
}

func (r *cascadeBitReader) doneZero() bool {
	return r.pos == len(r.src) && r.acc == 0
}

func cascadePackedBytes(n, width int) int {
	if n <= 0 || width <= 0 {
		return 0
	}
	return int((uint64(n)*uint64(width) + 7) >> 3)
}

func cascadeAppendBitpacked(dst []byte, vals []uint64, width int) []byte {
	n := len(vals)
	if n == 0 || width == 0 {
		return dst
	}
	totalBytes := cascadePackedBytes(n, width)
	start := len(dst)
	dst = appendZeroTail(dst, totalBytes)
	buf := dst[start:]
	switch width {
	case 8:
		for i := range n {
			buf[i] = byte(vals[i])
		}
	case 16:
		for i := range n {
			binary.LittleEndian.PutUint16(buf[i*2:], uint16(vals[i]))
		}
	case 32:
		for i := range n {
			binary.LittleEndian.PutUint32(buf[i*4:], uint32(vals[i]))
		}
	case 64:
		for i := range n {
			binary.LittleEndian.PutUint64(buf[i*8:], vals[i])
		}
	default:
		mask := (uint64(1) << uint(width)) - 1
		var acc uint64
		accBits := 0
		pos := 0
		for i := range n {
			v := vals[i] & mask
			rem := 64 - accBits
			acc |= v << uint(accBits)
			if width > rem {
				binary.LittleEndian.PutUint64(buf[pos:], acc)
				pos += 8
				acc = v >> uint(rem)
				accBits = width - rem
			} else {
				accBits += width
				for accBits >= 8 {
					buf[pos] = byte(acc)
					pos++
					acc >>= 8
					accBits -= 8
				}
			}
		}
		for accBits > 0 {
			buf[pos] = byte(acc)
			pos++
			acc >>= 8
			accBits -= 8
		}
	}
	return dst
}

func cascadeUnpackBitpacked(dst []uint64, src []byte, width int) error {
	n := len(dst)
	if width <= 0 || width > 64 {
		return ErrCascadeCorrupt
	}
	if uint64(len(src)) != uint64(cascadePackedBytes(n, width)) {
		return ErrCascadeCorrupt
	}
	if n == 0 {
		return nil
	}
	switch width {
	case 8:
		for i := range n {
			dst[i] = uint64(src[i])
		}
	case 16:
		for i := range n {
			dst[i] = uint64(binary.LittleEndian.Uint16(src[i*2:]))
		}
	case 32:
		for i := range n {
			dst[i] = uint64(binary.LittleEndian.Uint32(src[i*4:]))
		}
	case 64:
		for i := range n {
			dst[i] = binary.LittleEndian.Uint64(src[i*8:])
		}
	default:
		mask := (uint64(1) << uint(width)) - 1
		i := 0
		var bitPos uint64
		srcLen := len(src)
		if width <= 57 && srcLen >= 8 {
			safeBytes := uint64(srcLen - 8)
			wU := uint64(width)
			for ; i+4 <= n && ((bitPos+3*wU)>>3) <= safeBytes; i += 4 {
				b0 := bitPos >> 3
				s0 := uint(bitPos & 7)
				bitPos += wU
				b1 := bitPos >> 3
				s1 := uint(bitPos & 7)
				bitPos += wU
				b2 := bitPos >> 3
				s2 := uint(bitPos & 7)
				bitPos += wU
				b3 := bitPos >> 3
				s3 := uint(bitPos & 7)
				bitPos += wU
				out := dst[i : i+4]
				out[0] = (binary.LittleEndian.Uint64(src[b0:]) >> s0) & mask
				out[1] = (binary.LittleEndian.Uint64(src[b1:]) >> s1) & mask
				out[2] = (binary.LittleEndian.Uint64(src[b2:]) >> s2) & mask
				out[3] = (binary.LittleEndian.Uint64(src[b3:]) >> s3) & mask
			}
			for ; i < n && (bitPos>>3) <= safeBytes; i++ {
				dst[i] = (binary.LittleEndian.Uint64(src[bitPos>>3:]) >> uint(bitPos&7)) & mask
				bitPos += wU
			}
		}
		if i == n {
			// Verify trailing padding bits in the final byte are strictly zero.
			if bitPos&7 != 0 {
				last := src[srcLen-1]
				if last>>uint(bitPos&7) != 0 {
					return ErrCascadeCorrupt
				}
			}
			return nil
		}
		pos := int(bitPos >> 3)
		accBits := 0
		var acc uint64
		if shift := uint(bitPos & 7); shift != 0 {
			acc = uint64(src[pos]) >> shift
			pos++
			accBits = 8 - int(shift)
		}
		for ; i < n; i++ {
			for accBits <= 56 && pos < srcLen {
				acc |= uint64(src[pos]) << uint(accBits)
				pos++
				accBits += 8
			}
			if accBits < width {
				val := acc
				have := accBits
				acc = 0
				accBits = 0
				for have < width {
					if pos >= srcLen {
						return ErrCascadeCorrupt
					}
					b := uint64(src[pos])
					pos++
					need := width - have
					if need >= 8 {
						val |= b << uint(have)
						have += 8
					} else {
						val |= (b & ((1 << uint(need)) - 1)) << uint(have)
						acc = b >> uint(need)
						accBits = 8 - need
						have = width
					}
				}
				dst[i] = val
				continue
			}
			dst[i] = acc & mask
			acc >>= uint(width)
			accBits -= width
		}
		if pos != srcLen || acc != 0 {
			return ErrCascadeCorrupt
		}
	}
	return nil
}

func cascadeMix64(x uint64) uint64 {
	x += 0x9e3779b97f4a7c15
	x = (x ^ (x >> 30)) * 0xbf58476d1ce4e5b9
	x = (x ^ (x >> 27)) * 0x94d049bb133111eb
	return x ^ (x >> 31)
}

func cascadeFNV1a(b []byte) uint64 {
	const (
		offset64 = 14695981039346656037
		prime64  = 1099511628211
	)
	h := uint64(offset64)
	for _, c := range b {
		h ^= uint64(c)
		h *= prime64
	}
	return h
}
