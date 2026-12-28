package codec

import (
	"encoding/binary"
	"math"

	"github.com/thesyncim/vibedb/internal/storeio"
)

const (
	frameCRCLen    = 4
	hexDigitsLower = "0123456789abcdef"
	hexDigitsUpper = "0123456789ABCDEF"
)

// The header and body are separate CRC32C domains. Each ends in its own
// little-endian checksum, including when the body is empty.
func putFrameCRCs(frame []byte, headerLen int) {
	bodyEnd := len(frame) - frameCRCLen
	headerEnd := headerLen - frameCRCLen
	binary.LittleEndian.PutUint32(frame[headerEnd:], storeio.PageChecksum(frame[:headerEnd]))
	binary.LittleEndian.PutUint32(frame[bodyEnd:], storeio.PageChecksum(frame[headerLen:bodyEnd]))
}

func validCRC(block []byte) bool {
	end := len(block) - frameCRCLen
	return end >= 0 && storeio.PageChecksum(block[:end]) == binary.LittleEndian.Uint32(block[end:])
}

func validFrameHeader(frame []byte, magic string, version byte, headerLen int) bool {
	return len(frame) >= headerLen+frameCRCLen &&
		string(frame[:4]) == magic && frame[4] == version && validCRC(frame[:headerLen])
}

// checkedFrameBody accepts only the exact length declared by the verified
// header. Compare before converting the untrusted length to a machine int.
func checkedFrameBody(frame []byte, headerLen int, bodyLen uint32) ([]byte, bool) {
	end := len(frame) - frameCRCLen
	if uint64(bodyLen) != uint64(end-headerLen) || !validCRC(frame[headerLen:]) {
		return nil, false
	}
	return frame[headerLen:end], true
}

// Conditional models and columns use a single CRC over the appended frame.
func appendFrameCRC(dst []byte, start int) []byte {
	return binary.LittleEndian.AppendUint32(dst, storeio.PageChecksum(dst[start:]))
}

func appendU16LE(dst []byte, v uint16) []byte { return binary.LittleEndian.AppendUint16(dst, v) }
func appendU32LE(dst []byte, v uint32) []byte { return binary.LittleEndian.AppendUint32(dst, v) }

func appendLenPrefixed(dst, data []byte) []byte {
	return append(binary.LittleEndian.AppendUint32(dst, uint32(len(data))), data...)
}

// resizeScratch returns space for n values that the caller will overwrite.
func resizeScratch[T any](s []T, n int) []T {
	if cap(s) < n {
		return make([]T, n)
	}
	return s[:n]
}

func resizeZero[T any](s []T, n int) []T {
	if cap(s) < n {
		return make([]T, n)
	}
	out := s[:n]
	clear(out)
	return out
}

func copySliceInto[T any](dst, src []T) []T {
	if len(src) == 0 {
		return dst[:0]
	}
	out := resizeScratch(dst, len(src))
	copy(out, src)
	return out
}

func encodeRawBytesInto(dst []byte, rows [][]byte) []byte {
	n, dataLen := len(rows), 0
	for _, r := range rows {
		dataLen += len(r)
	}
	offBytes := (n + 1) * 4
	out := growBytes(dst[:0], offBytes+dataLen)
	var off uint32
	for i, r := range rows {
		binary.LittleEndian.PutUint32(out[i*4:], off)
		copy(out[offBytes+int(off):], r)
		off += uint32(len(r))
	}
	binary.LittleEndian.PutUint32(out[n*4:], off)
	return out
}

func growBytes(dst []byte, n int) []byte {
	if cap(dst) < n {
		out := make([]byte, n)
		copy(out, dst)
		return out
	}
	return dst[:n]
}

func growBytesLen(dst []byte, add int) []byte {
	need := len(dst) + add
	if cap(dst) < need {
		nd := make([]byte, need, max(cap(dst)*2, need))
		copy(nd, dst)
		return nd
	}
	return dst[:need]
}

// validateOffsetTable checks a (count+1)*4 little-endian offset table starting
// at 0, monotonically non-decreasing, and ending at dataLen.
func validateOffsetTable(offs []byte, count int, dataLen uint32) bool {
	if len(offs) != (count+1)*4 || binary.LittleEndian.Uint32(offs) != 0 {
		return false
	}
	var prev uint32
	for i := 1; i <= count; i++ {
		cur := binary.LittleEndian.Uint32(offs[i*4:])
		if cur < prev || cur > dataLen {
			return false
		}
		prev = cur
	}
	return prev == dataLen
}

func minMaxInt64(vals []int64) (mn, mx int64) {
	mn, mx = vals[0], vals[0]
	for _, v := range vals[1:] {
		mn, mx = min(mn, v), max(mx, v)
	}
	return mn, mx
}

func putInt64sLE(dst []byte, vals []int64) []byte {
	out := growBytes(dst[:0], len(vals)*8)
	for i, v := range vals {
		binary.LittleEndian.PutUint64(out[i*8:], uint64(v))
	}
	return out
}

func readInt64sLE(dst []int64, raw []byte) {
	for i := range dst {
		dst[i] = int64(binary.LittleEndian.Uint64(raw[i*8:]))
	}
}

func readFloat64sLE(dst []float64, raw []byte) {
	for i := range dst {
		dst[i] = math.Float64frombits(binary.LittleEndian.Uint64(raw[i*8:]))
	}
}

func uintWidthBytes(span uint64) int {
	switch {
	case span == 0:
		return 0
	case span <= 0xFF:
		return 1
	case span <= 0xFFFF:
		return 2
	case span <= 0xFFFFFFFF:
		return 4
	default:
		return 8
	}
}

func putUintDeltasWidth(dst []byte, vals []int64, minV int64, wb int) {
	switch wb {
	case 1:
		for i, v := range vals {
			dst[i] = byte(uint64(v) - uint64(minV))
		}
	case 2:
		for i, v := range vals {
			binary.LittleEndian.PutUint16(dst[i*2:], uint16(uint64(v)-uint64(minV)))
		}
	case 4:
		for i, v := range vals {
			binary.LittleEndian.PutUint32(dst[i*4:], uint32(uint64(v)-uint64(minV)))
		}
	case 8:
		for i, v := range vals {
			binary.LittleEndian.PutUint64(dst[i*8:], uint64(v)-uint64(minV))
		}
	default:
		for i, v := range vals {
			d := uint64(v) - uint64(minV)
			off := i * wb
			for b := range wb {
				dst[off+b] = byte(d >> uint(b*8))
			}
		}
	}
}

func readUintLEAt(src []byte, i, wb int) uint64 {
	off := i * wb
	switch wb {
	case 1:
		return uint64(src[off])
	case 2:
		return uint64(binary.LittleEndian.Uint16(src[off:]))
	case 4:
		return uint64(binary.LittleEndian.Uint32(src[off:]))
	case 8:
		return binary.LittleEndian.Uint64(src[off:])
	default:
		var d uint64
		for b := range wb {
			d |= uint64(src[off+b]) << uint(b*8)
		}
		return d
	}
}

func packedByteLen(n uint64, width uint8) uint64 {
	if width == 0 || n == 0 {
		return 0
	}
	return (n*uint64(width) + 7) >> 3
}

func bitMask64(bw uint8) uint64 {
	if bw >= 64 {
		return ^uint64(0)
	}
	return (uint64(1) << bw) - 1
}

// packBitsInto writes LSB-first bw-bit unsigned values (v - base) into dst[:nb].
func packBitsInto[T int64 | uint32 | uint64](dst []byte, vals []T, base uint64, bw uint8) []byte {
	nb := int(packedByteLen(uint64(len(vals)), bw))
	if nb == 0 {
		return dst[:0]
	}
	out := growBytes(dst[:0], nb)
	clear(out)
	mask, w := bitMask64(bw), int(bw)
	var acc uint64
	var accBits, pos int
	for _, v := range vals {
		val := (uint64(v) - base) & mask
		rem := 64 - accBits
		acc |= val << uint(accBits)
		if w > rem {
			binary.LittleEndian.PutUint64(out[pos:], acc)
			pos += 8
			acc, accBits = val>>uint(rem), w-rem
			continue
		}
		accBits += w
		for accBits >= 8 {
			out[pos] = byte(acc)
			pos++
			acc >>= 8
			accBits -= 8
		}
	}
	if accBits > 0 {
		out[pos] = byte(acc)
	}
	return out
}

func appendPackedU64(dst []byte, vals []uint64, width uint8) []byte {
	nb := int(packedByteLen(uint64(len(vals)), width))
	if nb == 0 {
		return dst
	}
	start := len(dst)
	dst = growBytes(dst, start+nb)
	packBitsInto(dst[start:start], vals, 0, width)
	return dst
}

func readPackedU64(src []byte, idx uint64, width uint8) uint64 {
	if width == 0 {
		return 0
	}
	bitPos := idx * uint64(width)
	byteAt := int(bitPos >> 3)
	shift := uint(bitPos & 7)
	var val uint64
	if byteAt+8 <= len(src) {
		val = binary.LittleEndian.Uint64(src[byteAt:]) >> shift
		if int(shift)+int(width) > 64 && byteAt+8 < len(src) {
			val |= uint64(src[byteAt+8]) << (64 - shift)
		}
	} else {
		bitsRead := 0
		cur := byteAt
		cs := shift
		for bitsRead < int(width) && cur < len(src) {
			val |= (uint64(src[cur]) >> cs) << uint(bitsRead)
			bitsRead += 8 - int(cs)
			cur++
			cs = 0
		}
	}
	return val & bitMask64(width)
}

// bitReader decodes a sequential LSB-first packed uint32 stream.
type bitReader struct {
	src     []byte
	acc     uint64
	accBits int
	pos     int
	bw      int
	mask    uint64
}

func newBitReader(src []byte, bw uint8) bitReader {
	return bitReader{src: src, bw: int(bw), mask: bitMask64(bw)}
}

func (r *bitReader) next(i int) uint32 {
	if r.accBits < r.bw && r.pos < len(r.src) {
		if r.pos+8 <= len(r.src) && r.accBits == 0 {
			r.acc = binary.LittleEndian.Uint64(r.src[r.pos:])
			r.pos += 8
			r.accBits = 64
		} else {
			for r.accBits <= 56 && r.pos < len(r.src) {
				r.acc |= uint64(r.src[r.pos]) << uint(r.accBits)
				r.pos++
				r.accBits += 8
			}
		}
	}
	if r.accBits >= r.bw {
		v := uint32(r.acc & r.mask)
		r.acc >>= uint(r.bw)
		r.accBits -= r.bw
		return v
	}
	return uint32(readPackedU64(r.src, uint64(i), uint8(r.bw)))
}

func hexCharVal(b byte, upper bool) (byte, bool) {
	if b >= '0' && b <= '9' {
		return b - '0', true
	}
	if !upper && b >= 'a' && b <= 'f' {
		return b - 'a' + 10, true
	}
	if upper && b >= 'A' && b <= 'F' {
		return b - 'A' + 10, true
	}
	return 0, false
}

func hexNibble(b byte) byte {
	if b >= '0' && b <= '9' {
		return b - '0'
	}
	return b - 'a' + 10
}

func appendDecodedHex(dst, src []byte, startNibble, charLen int, digits string) []byte {
	for i := range charLen {
		pos := startNibble + i
		b := src[pos>>1]
		if pos&1 == 0 {
			dst = append(dst, digits[b>>4])
		} else {
			dst = append(dst, digits[b&0x0f])
		}
	}
	return dst
}
