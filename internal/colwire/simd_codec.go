package colwire

import (
	"encoding/binary"
	"math/bits"
)

// BitpackByteLen returns the exact byte length required to store count values
// at bitWidth bits each. Returns (0, false) if bitWidth > 64 or size overflows.
func BitpackByteLen(count int, bitWidth uint8) (int, bool) {
	if count < 0 || bitWidth > 64 {
		return 0, false
	}
	if count == 0 || bitWidth == 0 {
		return 0, true
	}
	hi, lo := bits.Mul64(uint64(count), uint64(bitWidth))
	if hi != 0 || lo > uint64(int(^uint(0)>>1)-7) {
		return 0, false
	}
	return int((lo + 7) >> 3), true
}

// BitpackEncodeU64Into packs count uint64 values into dst using bitWidth bits
// per value (little-endian bit stream). Fails closed if bitWidth > 64 or any
// value does not fit in bitWidth bits. Caller owns dst (0 allocs warm).
func BitpackEncodeU64Into(dst []byte, vals []uint64, bitWidth uint8) ([]byte, bool) {
	n := len(vals)
	need, ok := BitpackByteLen(n, bitWidth)
	if !ok {
		return dst, false
	}
	if n == 0 || bitWidth == 0 {
		if bitWidth == 0 {
			for _, v := range vals {
				if v != 0 {
					return dst, false
				}
			}
		}
		return dst, true
	}
	start := len(dst)
	if cap(dst)-start < need {
		grown := make([]byte, start+need)
		copy(grown, dst)
		dst = grown
	} else {
		dst = dst[:start+need]
	}
	out := dst[start : start+need]
	if !bitpackEncodeU64Impl(out, vals, bitWidth) {
		return dst[:start], false
	}
	return dst, true
}

// BitpackDecodeU64Into unpacks count uint64 values from src at bitWidth bits
// per value into dst. Fails closed if bitWidth > 64 or src is truncated.
func BitpackDecodeU64Into(dst []uint64, src []byte, count int, bitWidth uint8) ([]uint64, bool) {
	need, ok := BitpackByteLen(count, bitWidth)
	if !ok || len(src) < need {
		return dst[:0], false
	}
	if cap(dst) < count {
		dst = make([]uint64, count)
	} else {
		dst = dst[:count]
	}
	if count == 0 {
		return dst, true
	}
	if bitWidth == 0 {
		clear(dst)
		return dst, true
	}
	bitpackDecodeU64Impl(dst, src[:need], bitWidth)
	return dst, true
}

// BitpackEncodeU32Into packs uint32 values using bitWidth <= 32 bits each.
func BitpackEncodeU32Into(dst []byte, vals []uint32, bitWidth uint8) ([]byte, bool) {
	if bitWidth > 32 {
		return dst, false
	}
	need, ok := BitpackByteLen(len(vals), bitWidth)
	if !ok {
		return dst, false
	}
	if len(vals) == 0 || bitWidth == 0 {
		if bitWidth == 0 {
			for _, v := range vals {
				if v != 0 {
					return dst, false
				}
			}
		}
		return dst, true
	}
	start := len(dst)
	if cap(dst)-start < need {
		grown := make([]byte, start+need)
		copy(grown, dst)
		dst = grown
	} else {
		dst = dst[:start+need]
	}
	out := dst[start : start+need]
	if !bitpackEncodeU32Scalar(out, vals, bitWidth) {
		return dst[:start], false
	}
	return dst, true
}

// BitpackDecodeU32Into unpacks count uint32 values from src at bitWidth <= 32.
func BitpackDecodeU32Into(dst []uint32, src []byte, count int, bitWidth uint8) ([]uint32, bool) {
	if bitWidth > 32 {
		return dst[:0], false
	}
	need, ok := BitpackByteLen(count, bitWidth)
	if !ok || len(src) < need {
		return dst[:0], false
	}
	if cap(dst) < count {
		dst = make([]uint32, count)
	} else {
		dst = dst[:count]
	}
	if count == 0 {
		return dst, true
	}
	if bitWidth == 0 {
		clear(dst)
		return dst, true
	}
	bitpackDecodeU32Impl(dst, src[:need], bitWidth)
	return dst, true
}

// FORDeltaEncodeU64Into encodes vals using a base value followed by
// zigzag-encoded delta-1 residuals bitpacked at the minimum exact width.
// Format: [base: 8B LE][bitWidth: 1B][packed (n-1) zigzag deltas].
// Zero allocations when dst and scratch are sized by caller.
func FORDeltaEncodeU64Into(dst []byte, vals []uint64, scratch []uint64) ([]byte, []uint64, uint8, bool) {
	return forDeltaEncodeInto(dst, vals, scratch)
}

// FORDeltaEncodeI64Into encodes signed int64 values using the same wire format
// as FORDeltaEncodeU64Into without requiring unsafe slice conversion.
func FORDeltaEncodeI64Into(dst []byte, vals []int64, scratch []uint64) ([]byte, []uint64, uint8, bool) {
	return forDeltaEncodeInto(dst, vals, scratch)
}

func forDeltaEncodeInto[T ~int64 | ~uint64](dst []byte, vals []T, scratch []uint64) ([]byte, []uint64, uint8, bool) {
	n := len(vals)
	if n == 0 {
		return dst, scratch[:0], 0, true
	}
	base := uint64(vals[0])
	if n == 1 {
		var hdr [9]byte
		binary.LittleEndian.PutUint64(hdr[0:8], base)
		hdr[8] = 0
		return append(dst, hdr[:]...), scratch[:0], 0, true
	}
	deltas := n - 1
	if cap(scratch) < deltas {
		scratch = make([]uint64, deltas)
	} else {
		scratch = scratch[:deltas]
	}
	var orAll uint64
	prev := base
	for i := range deltas {
		cur := uint64(vals[i+1])
		d := int64(cur - prev)
		z := uint64((d << 1) ^ (d >> 63))
		scratch[i] = z
		orAll |= z
		prev = cur
	}
	return finishFORDeltaEncode(dst, base, scratch, uint8(bits.Len64(orAll)))
}

// forDeltaEncodeWithBWInto skips the orAll/bits.Len64 reduction when the caller
// already computed the exact maximum zigzag delta bit width (e.g. statVec).
func forDeltaEncodeWithBWInto[T ~int64 | ~uint64](dst []byte, vals []T, scratch []uint64, bw uint8) ([]byte, []uint64, bool) {
	n := len(vals)
	if n == 0 {
		return dst, scratch[:0], true
	}
	base := uint64(vals[0])
	if n == 1 {
		var hdr [9]byte
		binary.LittleEndian.PutUint64(hdr[0:8], base)
		hdr[8] = 0
		return append(dst, hdr[:]...), scratch[:0], true
	}
	deltas := n - 1
	if cap(scratch) < deltas {
		scratch = make([]uint64, deltas)
	} else {
		scratch = scratch[:deltas]
	}
	prev := base
	for i := range deltas {
		cur := uint64(vals[i+1])
		d := int64(cur - prev)
		scratch[i] = uint64((d << 1) ^ (d >> 63))
		prev = cur
	}
	dst, scratch, _, ok := finishFORDeltaEncode(dst, base, scratch, bw)
	return dst, scratch, ok
}

func finishFORDeltaEncode(dst []byte, base uint64, scratch []uint64, bw uint8) ([]byte, []uint64, uint8, bool) {
	deltas := len(scratch)
	need, ok := BitpackByteLen(deltas, bw)
	if !ok {
		return dst, scratch, 0, false
	}
	start := len(dst)
	total := 9 + need
	if cap(dst)-start < total {
		grown := make([]byte, start+total)
		copy(grown, dst)
		dst = grown
	} else {
		dst = dst[:start+total]
	}
	binary.LittleEndian.PutUint64(dst[start:start+8], base)
	dst[start+8] = bw
	if bw > 0 {
		bitpackEncodeU64Unchecked(dst[start+9:start+total], scratch, bw)
	}
	return dst, scratch, bw, true
}

// FORDeltaDecodeI64Into decodes count signed int64 values encoded by
// FORDeltaEncodeU64Into or FORDeltaEncodeI64Into using caller-owned scratch
// without requiring unsafe slice conversion.
func FORDeltaDecodeI64Into(dst []int64, src []byte, count int, scratch []uint64) ([]int64, []uint64, bool) {
	return forDeltaDecodeInto(dst, src, count, scratch)
}

// FORDeltaDecodeU64Into decodes count values encoded by FORDeltaEncodeU64Into.
// Fails closed on truncated input or invalid bitwidth > 64.
func FORDeltaDecodeU64Into(dst []uint64, src []byte, count int) ([]uint64, bool) {
	out, _, ok := forDeltaDecodeInto(dst, src, count, nil)
	return out, ok
}

func forDeltaDecodeInto[T ~int64 | ~uint64](dst []T, src []byte, count int, scratch []uint64) ([]T, []uint64, bool) {
	if count == 0 {
		return dst[:0], scratch[:0], true
	}
	if len(src) < 9 {
		return dst[:0], scratch[:0], false
	}
	base := binary.LittleEndian.Uint64(src[0:8])
	bw := src[8]
	if bw > 64 {
		return dst[:0], scratch[:0], false
	}
	deltas := count - 1
	need, ok := BitpackByteLen(deltas, bw)
	if !ok || len(src) < 9+need {
		return dst[:0], scratch[:0], false
	}
	if cap(dst) < count {
		dst = make([]T, count)
	} else {
		dst = dst[:count]
	}
	dst[0] = T(base)
	if deltas == 0 {
		return dst, scratch[:0], true
	}
	if bw == 0 {
		v := T(base)
		for i := 1; i < count; i++ {
			dst[i] = v
		}
		return dst, scratch[:0], true
	}
	packed := src[9 : 9+need]
	cur := base
	switch bw {
	case 8:
		p := packed[:deltas]
		d := dst[1 : 1+deltas]
		i := 0
		for ; i+4 <= deltas; i += 4 {
			w := binary.LittleEndian.Uint32(p[i : i+4])
			z0 := uint64(w & 0xff)
			z1 := uint64((w >> 8) & 0xff)
			z2 := uint64((w >> 16) & 0xff)
			z3 := uint64(w >> 24)
			d0 := uint64(int64(z0>>1) ^ -int64(z0&1))
			d1 := uint64(int64(z1>>1) ^ -int64(z1&1))
			d2 := uint64(int64(z2>>1) ^ -int64(z2&1))
			d3 := uint64(int64(z3>>1) ^ -int64(z3&1))
			p01 := d0 + d1
			p23 := d2 + d3
			dw := d[i : i+4 : i+4]
			dw[0] = T(cur + d0)
			dw[1] = T(cur + p01)
			dw[2] = T(cur + p01 + d2)
			cur += p01 + p23
			dw[3] = T(cur)
		}
		for ; i < deltas; i++ {
			z := uint64(p[i])
			cur += uint64(int64(z>>1) ^ -int64(z&1))
			d[i] = T(cur)
		}
		return dst, scratch, true
	case 16:
		_ = packed[deltas*2-1]
		d := dst[1 : 1+deltas]
		i := 0
		for ; i+4 <= deltas; i += 4 {
			w := binary.LittleEndian.Uint64(packed[i*2 : i*2+8])
			z0 := w & 0xffff
			z1 := (w >> 16) & 0xffff
			z2 := (w >> 32) & 0xffff
			z3 := w >> 48
			d0 := uint64(int64(z0>>1) ^ -int64(z0&1))
			d1 := uint64(int64(z1>>1) ^ -int64(z1&1))
			d2 := uint64(int64(z2>>1) ^ -int64(z2&1))
			d3 := uint64(int64(z3>>1) ^ -int64(z3&1))
			p01 := d0 + d1
			p23 := d2 + d3
			dw := d[i : i+4 : i+4]
			dw[0] = T(cur + d0)
			dw[1] = T(cur + p01)
			dw[2] = T(cur + p01 + d2)
			cur += p01 + p23
			dw[3] = T(cur)
		}
		for ; i < deltas; i++ {
			z := uint64(binary.LittleEndian.Uint16(packed[i*2:]))
			cur += uint64(int64(z>>1) ^ -int64(z&1))
			d[i] = T(cur)
		}
		return dst, scratch, true
	case 32:
		_ = packed[deltas*4-1]
		d := dst[1 : 1+deltas]
		i := 0
		for ; i+4 <= deltas; i += 4 {
			w0 := binary.LittleEndian.Uint64(packed[i*4 : i*4+8])
			w1 := binary.LittleEndian.Uint64(packed[i*4+8 : i*4+16])
			z0 := w0 & 0xffffffff
			z1 := w0 >> 32
			z2 := w1 & 0xffffffff
			z3 := w1 >> 32
			d0 := uint64(int64(z0>>1) ^ -int64(z0&1))
			d1 := uint64(int64(z1>>1) ^ -int64(z1&1))
			d2 := uint64(int64(z2>>1) ^ -int64(z2&1))
			d3 := uint64(int64(z3>>1) ^ -int64(z3&1))
			p01 := d0 + d1
			p23 := d2 + d3
			dw := d[i : i+4 : i+4]
			dw[0] = T(cur + d0)
			dw[1] = T(cur + p01)
			dw[2] = T(cur + p01 + d2)
			cur += p01 + p23
			dw[3] = T(cur)
		}
		for ; i < deltas; i++ {
			z := uint64(binary.LittleEndian.Uint32(packed[i*4:]))
			cur += uint64(int64(z>>1) ^ -int64(z&1))
			d[i] = T(cur)
		}
		return dst, scratch, true
	case 64:
		_ = packed[deltas*8-1]
		d := dst[1 : 1+deltas]
		for i := range deltas {
			z := binary.LittleEndian.Uint64(packed[i*8:])
			cur += uint64(int64(z>>1) ^ -int64(z&1))
			d[i] = T(cur)
		}
		return dst, scratch, true
	}
	if bw <= 57 {
		mask := (uint64(1) << bw) - 1
		var bitPos uint64
		srcLen := len(packed)
		d := dst[1 : 1+deltas]
		i := 0
		if srcLen >= 8 {
			bitLimit := uint64(srcLen-7) << 3
			bwU := uint64(bw)
			bw2 := bwU * 2
			bw3 := bwU * 3
			bw4 := bwU * 4
			for ; i+4 <= deltas && bitPos+bw3 < bitLimit; i += 4 {
				bp0 := bitPos
				bp1 := bitPos + bwU
				bp2 := bitPos + bw2
				bp3 := bitPos + bw3
				bitPos += bw4
				z0 := (binary.LittleEndian.Uint64(packed[bp0>>3:]) >> uint(bp0&7)) & mask
				z1 := (binary.LittleEndian.Uint64(packed[bp1>>3:]) >> uint(bp1&7)) & mask
				z2 := (binary.LittleEndian.Uint64(packed[bp2>>3:]) >> uint(bp2&7)) & mask
				z3 := (binary.LittleEndian.Uint64(packed[bp3>>3:]) >> uint(bp3&7)) & mask
				d0 := uint64(int64(z0>>1) ^ -int64(z0&1))
				d1 := uint64(int64(z1>>1) ^ -int64(z1&1))
				d2 := uint64(int64(z2>>1) ^ -int64(z2&1))
				d3 := uint64(int64(z3>>1) ^ -int64(z3&1))
				p01 := d0 + d1
				p23 := d2 + d3
				dw := d[i : i+4 : i+4]
				dw[0] = T(cur + d0)
				dw[1] = T(cur + p01)
				dw[2] = T(cur + p01 + d2)
				cur += p01 + p23
				dw[3] = T(cur)
			}
			for ; i < deltas && bitPos < bitLimit; i++ {
				z := (binary.LittleEndian.Uint64(packed[bitPos>>3:]) >> uint(bitPos&7)) & mask
				cur += uint64(int64(z>>1) ^ -int64(z&1))
				d[i] = T(cur)
				bitPos += bwU
			}
		}
		for ; i < deltas; i++ {
			bytePos := int(bitPos >> 3)
			shift := uint(bitPos & 7)
			var v uint64
			for k := 0; k < 8 && bytePos+k < srcLen; k++ {
				v |= uint64(packed[bytePos+k]) << (uint(k) * 8)
			}
			z := (v >> shift) & mask
			cur += uint64(int64(z>>1) ^ -int64(z&1))
			dst[i+1] = T(cur)
			bitPos += uint64(bw)
		}
		return dst, scratch, true
	}
	if cap(scratch) < deltas {
		scratch = make([]uint64, deltas)
	} else {
		scratch = scratch[:deltas]
	}
	bitpackDecodeU64Impl(scratch, packed, bw)
	for i, z := range scratch {
		d := uint64(int64(z>>1) ^ -int64(z&1))
		cur += d
		dst[i+1] = T(cur)
	}
	return dst, scratch, true
}

// FindJSONEscape returns the index of the first byte in b that requires JSON
// escaping ('"', '\\', or control byte < 0x20), or -1 if none exists.
// Multi-byte UTF-8 bytes (>= 0x80) are treated as unsigned and never trigger.
func FindJSONEscape(b []byte) int {
	return findJSONEscapeImpl(b)
}

func findJSONEscapeScalar(b []byte) int {
	const (
		ones   = 0x0101010101010101
		highs  = 0x8080808080808080
		loMask = 0x7f7f7f7f7f7f7f7f
		add20  = 0x6060606060606060
		quotes = ones * '"'
		backs  = ones * '\\'
	)
	i := 0
	for len(b)-i >= 8 {
		w := binary.LittleEndian.Uint64(b[i:])
		// Unsigned byte < 0x20: (b&0x7f)+0x60 < 0x80 and b < 0x80 (no inter-byte carry).
		ctrl := ^((w & loMask) + add20) &^ w
		q := w ^ quotes
		bk := w ^ backs
		m := (ctrl | (q-ones)&^q | (bk-ones)&^bk) & highs
		if m != 0 {
			return i + bits.TrailingZeros64(m)>>3
		}
		i += 8
	}
	for ; i < len(b); i++ {
		c := b[i]
		if c < 0x20 || c == '"' || c == '\\' {
			return i
		}
	}
	return -1
}

// PopCountBits returns the total number of set bits in bm.
func PopCountBits(bm []uint64) int {
	return popCountBitsImpl(bm)
}

func popCountBitsScalar(bm []uint64) int {
	total := 0
	i := 0
	for len(bm)-i >= 4 {
		total += bits.OnesCount64(bm[i]) + bits.OnesCount64(bm[i+1]) +
			bits.OnesCount64(bm[i+2]) + bits.OnesCount64(bm[i+3])
		i += 4
	}
	for ; i < len(bm); i++ {
		total += bits.OnesCount64(bm[i])
	}
	return total
}

// BitmapAndNotInto computes dst[i] = a[i] &^ b[i] for i < min(len(a), len(b)).
func BitmapAndNotInto(dst, a, b []uint64) []uint64 {
	n := min(len(a), len(b))
	if cap(dst) < n {
		dst = make([]uint64, n)
	} else {
		dst = dst[:n]
	}
	if n == 0 {
		return dst
	}
	bitmapAndNotImpl(dst, a[:n], b[:n])
	return dst
}

// BitmapFilterIndicesInto appends the bit indices of all set bits in bm (up to
// bit index n-1) to dst and returns the grown slice. Skips zero words in SIMD.
func BitmapFilterIndicesInto(dst []uint32, bm []uint64, n int) []uint32 {
	out := dst[:0]
	if n <= 0 || len(bm) == 0 {
		return out
	}
	words := min(len(bm), (n+63)>>6)
	return bitmapFilterIndicesImpl(out, bm[:words], n)
}

func bitmapAndNotScalar(dst, a, b []uint64) {
	i := 0
	for len(dst)-i >= 4 {
		dst[i] = a[i] &^ b[i]
		dst[i+1] = a[i+1] &^ b[i+1]
		dst[i+2] = a[i+2] &^ b[i+2]
		dst[i+3] = a[i+3] &^ b[i+3]
		i += 4
	}
	for ; i < len(dst); i++ {
		dst[i] = a[i] &^ b[i]
	}
}

func bitmapFilterIndicesScalar(out []uint32, bm []uint64, n int) []uint32 {
	words := len(bm)
	i := 0
	for words-i >= 4 {
		if (bm[i] | bm[i+1] | bm[i+2] | bm[i+3]) == 0 {
			i += 4
			continue
		}
		for k := range 4 {
			w := bm[i+k]
			if w == 0 {
				continue
			}
			base := (i + k) << 6
			if base+64 > n {
				w &= (uint64(1) << uint(n-base)) - 1
			}
			for w != 0 {
				tz := bits.TrailingZeros64(w)
				out = append(out, uint32(base+tz))
				w &= w - 1
			}
		}
		i += 4
	}
	for ; i < words; i++ {
		w := bm[i]
		if w == 0 {
			continue
		}
		base := i << 6
		if base+64 > n {
			w &= (uint64(1) << uint(n-base)) - 1
		}
		for w != 0 {
			tz := bits.TrailingZeros64(w)
			out = append(out, uint32(base+tz))
			w &= w - 1
		}
	}
	return out
}

func bitpackEncodeU64Scalar(out []byte, vals []uint64, bw uint8) bool {
	if bw < 64 {
		var orAll uint64
		i := 0
		for len(vals)-i >= 4 {
			orAll |= vals[i] | vals[i+1] | vals[i+2] | vals[i+3]
			i += 4
		}
		for ; i < len(vals); i++ {
			orAll |= vals[i]
		}
		if orAll >= (uint64(1) << bw) {
			return false
		}
	}
	bitpackEncodeU64Unchecked(out, vals, bw)
	return true
}

func bitpackEncodeU64Unchecked(out []byte, vals []uint64, bw uint8) {
	switch bw {
	case 8:
		for i, v := range vals {
			out[i] = byte(v)
		}
		return
	case 16:
		for i, v := range vals {
			binary.LittleEndian.PutUint16(out[i*2:], uint16(v))
		}
		return
	case 32:
		for i, v := range vals {
			binary.LittleEndian.PutUint32(out[i*4:], uint32(v))
		}
		return
	case 64:
		for i, v := range vals {
			binary.LittleEndian.PutUint64(out[i*8:], v)
		}
		return
	}
	var acc uint64
	var accBits uint8
	pos := 0
	outLen := len(out)
	fastLimit := outLen - 8
	i := 0
	for ; i < len(vals) && pos <= fastLimit; i++ {
		v := vals[i]
		acc |= v << accBits
		total := accBits + bw
		if total >= 64 {
			binary.LittleEndian.PutUint64(out[pos:], acc)
			pos += 8
			rem := total - 64
			if rem > 0 {
				acc = v >> (bw - rem)
			} else {
				acc = 0
			}
			accBits = rem
			continue
		}
		accBits = total
	}
	for ; i < len(vals); i++ {
		v := vals[i]
		acc |= v << accBits
		total := accBits + bw
		if total >= 64 {
			if pos+8 <= outLen {
				binary.LittleEndian.PutUint64(out[pos:], acc)
				pos += 8
			} else {
				for k := pos; k < outLen; k++ {
					out[k] = byte(acc)
					acc >>= 8
				}
				pos = outLen
			}
			rem := total - 64
			if rem > 0 {
				acc = v >> (bw - rem)
			} else {
				acc = 0
			}
			accBits = rem
			continue
		}
		accBits = total
		if accBits >= 8 && pos+8 <= outLen {
			continue
		}
		for accBits >= 8 {
			out[pos] = byte(acc)
			pos++
			acc >>= 8
			accBits -= 8
		}
	}
	for accBits > 0 && pos < outLen {
		out[pos] = byte(acc)
		pos++
		acc >>= 8
		if accBits <= 8 {
			break
		}
		accBits -= 8
	}
}

func countSetBits(bitmap []byte) int {
	total := 0
	i := 0
	for len(bitmap)-i >= 32 {
		total += bits.OnesCount64(binary.LittleEndian.Uint64(bitmap[i:])) +
			bits.OnesCount64(binary.LittleEndian.Uint64(bitmap[i+8:])) +
			bits.OnesCount64(binary.LittleEndian.Uint64(bitmap[i+16:])) +
			bits.OnesCount64(binary.LittleEndian.Uint64(bitmap[i+24:]))
		i += 32
	}
	for len(bitmap)-i >= 8 {
		total += bits.OnesCount64(binary.LittleEndian.Uint64(bitmap[i:]))
		i += 8
	}
	for ; i < len(bitmap); i++ {
		total += bits.OnesCount8(bitmap[i])
	}
	return total
}

func bitpackDecodeU64Scalar(dst []uint64, src []byte, bw uint8) {
	switch bw {
	case 1:
		n := len(dst)
		full := n >> 3
		for bi := range full {
			b := src[bi]
			j := bi << 3
			d := dst[j : j+8 : j+8]
			d[0] = uint64(b & 1)
			d[1] = uint64((b >> 1) & 1)
			d[2] = uint64((b >> 2) & 1)
			d[3] = uint64((b >> 3) & 1)
			d[4] = uint64((b >> 4) & 1)
			d[5] = uint64((b >> 5) & 1)
			d[6] = uint64((b >> 6) & 1)
			d[7] = uint64((b >> 7) & 1)
		}
		if rem := n & 7; rem != 0 {
			b := src[full]
			j := full << 3
			for k := range rem {
				dst[j+k] = uint64((b >> uint(k)) & 1)
			}
		}
		return
	case 2:
		n := len(dst)
		full := n >> 2
		for bi := range full {
			b := src[bi]
			j := bi << 2
			d := dst[j : j+4 : j+4]
			d[0] = uint64(b & 3)
			d[1] = uint64((b >> 2) & 3)
			d[2] = uint64((b >> 4) & 3)
			d[3] = uint64((b >> 6) & 3)
		}
		if rem := n & 3; rem != 0 {
			b := src[full]
			j := full << 2
			for k := range rem {
				dst[j+k] = uint64((b >> uint(k*2)) & 3)
			}
		}
		return
	case 4:
		n := len(dst)
		full := n >> 1
		for bi := range full {
			b := src[bi]
			j := bi << 1
			dst[j] = uint64(b & 0x0f)
			dst[j+1] = uint64(b >> 4)
		}
		if n&1 != 0 {
			dst[n-1] = uint64(src[full] & 0x0f)
		}
		return
	case 8:
		for i := range dst {
			dst[i] = uint64(src[i])
		}
		return
	case 16:
		for i := range dst {
			dst[i] = uint64(binary.LittleEndian.Uint16(src[i*2:]))
		}
		return
	case 32:
		for i := range dst {
			dst[i] = uint64(binary.LittleEndian.Uint32(src[i*4:]))
		}
		return
	case 64:
		for i := range dst {
			dst[i] = binary.LittleEndian.Uint64(src[i*8:])
		}
		return
	}
	mask := (uint64(1) << bw) - 1
	var bitPos uint64
	srcLen := len(src)
	i := 0
	if bw <= 57 {
		for i < len(dst) {
			bytePos := int(bitPos >> 3)
			if bytePos+8 > srcLen {
				break
			}
			dst[i] = (binary.LittleEndian.Uint64(src[bytePos:]) >> uint(bitPos&7)) & mask
			bitPos += uint64(bw)
			i++
		}
	} else {
		for i < len(dst) {
			bytePos := int(bitPos >> 3)
			if bytePos+9 > srcLen {
				break
			}
			shift := uint(bitPos & 7)
			v := binary.LittleEndian.Uint64(src[bytePos:]) >> shift
			if shift+uint(bw) > 64 {
				v |= uint64(src[bytePos+8]) << (64 - shift)
			}
			dst[i] = v & mask
			bitPos += uint64(bw)
			i++
		}
	}
	for ; i < len(dst); i++ {
		bytePos := int(bitPos >> 3)
		shift := uint(bitPos & 7)
		var v uint64
		for k := 0; k < 8 && bytePos+k < srcLen; k++ {
			v |= uint64(src[bytePos+k]) << (uint(k) * 8)
		}
		v >>= shift
		if shift+uint(bw) > 64 && bytePos+8 < srcLen {
			v |= uint64(src[bytePos+8]) << (64 - shift)
		}
		dst[i] = v & mask
		bitPos += uint64(bw)
	}
}

func bitpackEncodeU32Scalar(out []byte, vals []uint32, bw uint8) bool {
	if bw < 32 {
		var orAll uint32
		i := 0
		for len(vals)-i >= 4 {
			orAll |= vals[i] | vals[i+1] | vals[i+2] | vals[i+3]
			i += 4
		}
		for ; i < len(vals); i++ {
			orAll |= vals[i]
		}
		if orAll >= (uint32(1) << bw) {
			return false
		}
	}
	switch bw {
	case 8:
		for i, v := range vals {
			out[i] = byte(v)
		}
		return true
	case 16:
		for i, v := range vals {
			binary.LittleEndian.PutUint16(out[i*2:], uint16(v))
		}
		return true
	case 32:
		for i, v := range vals {
			binary.LittleEndian.PutUint32(out[i*4:], v)
		}
		return true
	}
	var acc uint64
	var accBits uint8
	pos := 0
	outLen := len(out)
	for _, v := range vals {
		acc |= uint64(v) << accBits
		accBits += bw
		if accBits >= 32 && pos+4 <= outLen {
			binary.LittleEndian.PutUint32(out[pos:], uint32(acc))
			pos += 4
			acc >>= 32
			accBits -= 32
		}
	}
	for accBits > 0 && pos < outLen {
		out[pos] = byte(acc)
		pos++
		acc >>= 8
		if accBits <= 8 {
			break
		}
		accBits -= 8
	}
	return true
}

func bitpackDecodeU32Scalar(dst []uint32, src []byte, bw uint8) {
	switch bw {
	case 1:
		n := len(dst)
		full := n >> 3
		for bi := range full {
			b := src[bi]
			j := bi << 3
			d := dst[j : j+8 : j+8]
			d[0] = uint32(b & 1)
			d[1] = uint32((b >> 1) & 1)
			d[2] = uint32((b >> 2) & 1)
			d[3] = uint32((b >> 3) & 1)
			d[4] = uint32((b >> 4) & 1)
			d[5] = uint32((b >> 5) & 1)
			d[6] = uint32((b >> 6) & 1)
			d[7] = uint32((b >> 7) & 1)
		}
		if rem := n & 7; rem != 0 {
			b := src[full]
			j := full << 3
			for k := range rem {
				dst[j+k] = uint32((b >> uint(k)) & 1)
			}
		}
		return
	case 2:
		n := len(dst)
		full := n >> 2
		for bi := range full {
			b := src[bi]
			j := bi << 2
			d := dst[j : j+4 : j+4]
			d[0] = uint32(b & 3)
			d[1] = uint32((b >> 2) & 3)
			d[2] = uint32((b >> 4) & 3)
			d[3] = uint32((b >> 6) & 3)
		}
		if rem := n & 3; rem != 0 {
			b := src[full]
			j := full << 2
			for k := range rem {
				dst[j+k] = uint32((b >> uint(k*2)) & 3)
			}
		}
		return
	case 4:
		n := len(dst)
		full := n >> 1
		for bi := range full {
			b := src[bi]
			j := bi << 1
			dst[j] = uint32(b & 0x0f)
			dst[j+1] = uint32(b >> 4)
		}
		if n&1 != 0 {
			dst[n-1] = uint32(src[full] & 0x0f)
		}
		return
	case 8:
		for i := range dst {
			dst[i] = uint32(src[i])
		}
		return
	case 16:
		for i := range dst {
			dst[i] = uint32(binary.LittleEndian.Uint16(src[i*2:]))
		}
		return
	case 32:
		for i := range dst {
			dst[i] = binary.LittleEndian.Uint32(src[i*4:])
		}
		return
	}
	mask := uint32((uint64(1) << bw) - 1)
	var bitPos uint64
	srcLen := len(src)
	i := 0
	for i < len(dst) {
		bytePos := int(bitPos >> 3)
		if bytePos+8 > srcLen {
			break
		}
		dst[i] = uint32(binary.LittleEndian.Uint64(src[bytePos:])>>uint(bitPos&7)) & mask
		bitPos += uint64(bw)
		i++
	}
	for ; i < len(dst); i++ {
		bytePos := int(bitPos >> 3)
		shift := uint(bitPos & 7)
		var v uint64
		for k := 0; k < 8 && bytePos+k < srcLen; k++ {
			v |= uint64(src[bytePos+k]) << (uint(k) * 8)
		}
		dst[i] = uint32(v>>shift) & mask
		bitPos += uint64(bw)
	}
}
