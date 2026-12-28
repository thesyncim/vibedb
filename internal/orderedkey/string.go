package orderedkey

import (
	"bytes"
	"encoding/binary"
	"math"
	"math/bits"
	"slices"
	"strings"
	"unicode/utf16"
	"unicode/utf8"
)

// nonASCIIOrZero sets a high bit in the result if any byte is zero or
// outside ASCII. The caller can combine several words before masking.
func nonASCIIOrZero(w uint64) uint64 {
	return w | (w - 0x0101010101010101)
}

// AppendString appends decoded UTF-8 string bytes. Zero-zero terminates the
// component; embedded zero is escaped as zero-0xff. This is prefix-free and
// preserves byte order.
func AppendString(dst, decoded []byte, direction Direction) ([]byte, bool) {
	if direction > Descending {
		return dst, false
	}
	n := len(decoded)
	start := len(dst)
	if cap(dst)-start < n+3 {
		dst = slices.Grow(dst, n+3)
	}
	end := start + n + 3
	out := dst[start:end:end]

	mask64 := -uint64(direction)
	mask := byte(mask64)
	out[0] = tagString ^ mask
	payload := out[1 : 1+n]

	// Single-pass 32-byte/8-byte SWAR fast path: fuses UTF-8 check, zero-byte
	// check, copy, and descending complement. Every byte in w is in [0x01, 0x7f]
	// iff ((w | (w - 0x0101010101010101)) & 0x8080808080808080) == 0.
	i := 0
	for ; i+32 <= n; i += 32 {
		sw := decoded[i : i+32 : i+32]
		ow := payload[i : i+32 : i+32]
		w0 := binary.LittleEndian.Uint64(sw[0:8])
		w1 := binary.LittleEndian.Uint64(sw[8:16])
		w2 := binary.LittleEndian.Uint64(sw[16:24])
		w3 := binary.LittleEndian.Uint64(sw[24:32])
		if (nonASCIIOrZero(w0)|nonASCIIOrZero(w1)|nonASCIIOrZero(w2)|nonASCIIOrZero(w3))&0x8080808080808080 != 0 {
			break
		}
		binary.LittleEndian.PutUint64(ow[0:8], w0^mask64)
		binary.LittleEndian.PutUint64(ow[8:16], w1^mask64)
		binary.LittleEndian.PutUint64(ow[16:24], w2^mask64)
		binary.LittleEndian.PutUint64(ow[24:32], w3^mask64)
	}
	for ; i+8 <= n; i += 8 {
		w := binary.LittleEndian.Uint64(decoded[i : i+8])
		if nonASCIIOrZero(w)&0x8080808080808080 != 0 {
			return appendStringTailBytes(dst[:start+1+i], start, decoded[i:], mask)
		}
		binary.LittleEndian.PutUint64(payload[i:i+8], w^mask64)
	}
	for ; i < n; i++ {
		b := decoded[i]
		if b == 0 || b >= 0x80 {
			return appendStringTailBytes(dst[:start+1+i], start, decoded[i:], mask)
		}
		payload[i] = b ^ mask
	}
	out[1+n] = mask
	out[2+n] = mask
	return dst[:end], true
}

// AppendStringString encodes a string without copying it to a byte slice.
func AppendStringString(dst []byte, decoded string, direction Direction) ([]byte, bool) {
	if direction > Descending {
		return dst, false
	}
	n := len(decoded)
	start := len(dst)
	if cap(dst)-start < n+3 {
		dst = slices.Grow(dst, n+3)
	}
	end := start + n + 3
	out := dst[start:end:end]

	mask64 := -uint64(direction)
	mask := byte(mask64)
	out[0] = tagString ^ mask
	payload := out[1 : 1+n]

	i := 0
	for ; i+32 <= n; i += 32 {
		sw := decoded[i : i+32]
		ow := payload[i : i+32 : i+32]
		w0 := stringWord(sw, 0)
		w1 := stringWord(sw, 8)
		w2 := stringWord(sw, 16)
		w3 := stringWord(sw, 24)
		if (nonASCIIOrZero(w0)|nonASCIIOrZero(w1)|nonASCIIOrZero(w2)|nonASCIIOrZero(w3))&0x8080808080808080 != 0 {
			break
		}
		binary.LittleEndian.PutUint64(ow[0:8], w0^mask64)
		binary.LittleEndian.PutUint64(ow[8:16], w1^mask64)
		binary.LittleEndian.PutUint64(ow[16:24], w2^mask64)
		binary.LittleEndian.PutUint64(ow[24:32], w3^mask64)
	}
	for ; i+8 <= n; i += 8 {
		w := stringWord(decoded, i)
		if nonASCIIOrZero(w)&0x8080808080808080 != 0 {
			return appendStringTailString(dst[:start+1+i], start, decoded[i:], mask)
		}
		binary.LittleEndian.PutUint64(payload[i:i+8], w^mask64)
	}
	for ; i < n; i++ {
		b := decoded[i]
		if b == 0 || b >= 0x80 {
			return appendStringTailString(dst[:start+1+i], start, decoded[i:], mask)
		}
		payload[i] = b ^ mask
	}
	out[1+n] = mask
	out[2+n] = mask
	return dst[:end], true
}

// Constant offsets into a fixed-length window let the compiler load each
// word without checking the capacity of four separate subslices.
func stringWord[S ~[]byte | ~string](w S, off int) uint64 {
	_ = w[off+7]
	return uint64(w[off]) | uint64(w[off+1])<<8 | uint64(w[off+2])<<16 | uint64(w[off+3])<<24 |
		uint64(w[off+4])<<32 | uint64(w[off+5])<<40 | uint64(w[off+6])<<48 | uint64(w[off+7])<<56
}

func appendStringTailBytes(dst []byte, start int, rem []byte, mask byte) ([]byte, bool) {
	if !utf8.Valid(rem) {
		return dst[:start], false
	}
	tailStart := len(dst)
	for len(rem) > 0 {
		idx := bytes.IndexByte(rem, 0)
		if idx < 0 {
			dst = append(dst, rem...)
			break
		}
		dst = append(dst, rem[:idx]...)
		dst = append(dst, 0, 0xff)
		rem = rem[idx+1:]
	}
	dst = append(dst, 0, 0)
	if mask != 0 {
		invert(dst[tailStart:])
	}
	return dst, true
}

func appendStringTailString(dst []byte, start int, rem string, mask byte) ([]byte, bool) {
	if !utf8.ValidString(rem) {
		return dst[:start], false
	}
	tailStart := len(dst)
	for len(rem) > 0 {
		idx := strings.IndexByte(rem, 0)
		if idx < 0 {
			dst = append(dst, rem...)
			break
		}
		dst = append(dst, rem[:idx]...)
		dst = append(dst, 0, 0xff)
		rem = rem[idx+1:]
	}
	dst = append(dst, 0, 0)
	if mask != 0 {
		invert(dst[tailStart:])
	}
	return dst, true
}

// StringEncodedSize reports the exact byte length AppendString would append.
// It permits callers to reject an impossible durable key without first
// allocating an encoding proportional to attacker-controlled input.
func StringEncodedSize(decoded []byte) (int, bool) {
	n := len(decoded)
	if n > math.MaxInt-3 {
		return 0, false
	}
	// Fast single-pass SWAR check: pure ASCII with no NUL bytes.
	i := 0
	for ; i <= n-32; i += 32 {
		sw := decoded[i : i+32 : i+32]
		w0 := binary.LittleEndian.Uint64(sw[0:8])
		w1 := binary.LittleEndian.Uint64(sw[8:16])
		w2 := binary.LittleEndian.Uint64(sw[16:24])
		w3 := binary.LittleEndian.Uint64(sw[24:32])
		if (nonASCIIOrZero(w0)|nonASCIIOrZero(w1)|nonASCIIOrZero(w2)|nonASCIIOrZero(w3))&0x8080808080808080 != 0 {
			break
		}
	}
	for ; i <= n-8; i += 8 {
		w := binary.LittleEndian.Uint64(decoded[i : i+8])
		if nonASCIIOrZero(w)&0x8080808080808080 != 0 {
			goto slow
		}
	}
	for ; i < n; i++ {
		b := decoded[i]
		if b == 0 || b >= 0x80 {
			goto slow
		}
	}
	return n + 3, true

slow:
	if !utf8.Valid(decoded[i:]) {
		return 0, false
	}
	size := 3 + n // tag and two-byte terminator
	for rem := decoded[i:]; len(rem) > 0; {
		idx := bytes.IndexByte(rem, 0)
		if idx < 0 {
			break
		}
		if size == math.MaxInt {
			return 0, false
		}
		size++
		rem = rem[idx+1:]
	}
	return size, true
}

// AppendJSONString decodes and appends one complete validated JSON string
// without a transient text buffer. It also fails closed on malformed input,
// making the storage boundary safe if a future caller violates the validated
// input contract.
func AppendJSONString(dst, raw []byte, direction Direction) ([]byte, bool) {
	if direction > Descending {
		return dst, false
	}
	if len(raw) < 2 || raw[0] != '"' || raw[len(raw)-1] != '"' {
		return dst, false
	}
	start := len(dst)
	dst = slices.Grow(dst, len(raw)+1)
	mask := -byte(direction)
	dst = append(dst, tagString^mask)
	var ok bool
	dst, _, ok = appendJSONStringContent(dst, raw, true, mask)
	if !ok {
		return dst[:start], false
	}
	dst = append(dst, mask, mask)
	return dst, true
}

// JSONStringEncodedSize reports the exact byte length AppendJSONString would
// append. It validates and decodes only enough to count the ordered payload, so
// a caller can reject a large escaped key without first allocating its decoded
// text or its proportional ordered encoding.
func JSONStringEncodedSize(raw []byte) (int, bool) {
	_, contentBytes, ok := appendJSONStringContent(nil, raw, false, 0)
	if !ok || contentBytes > math.MaxInt-3 {
		return 0, false
	}
	return contentBytes + 3, true
}

var hexDigitTable = [256]uint8{
	'0': 0x10, '1': 0x11, '2': 0x12, '3': 0x13, '4': 0x14,
	'5': 0x15, '6': 0x16, '7': 0x17, '8': 0x18, '9': 0x19,
	'a': 0x1a, 'b': 0x1b, 'c': 0x1c, 'd': 0x1d, 'e': 0x1e, 'f': 0x1f,
	'A': 0x1a, 'B': 0x1b, 'C': 0x1c, 'D': 0x1d, 'E': 0x1e, 'F': 0x1f,
}

// jsonStringSpecials marks the first byte requiring scalar handling in a
// run of printable ASCII (quote, backslash, control byte or non-ASCII).
func jsonStringSpecials(w uint64) uint64 {
	xq := w ^ 0x2222222222222222
	xb := w ^ 0x5c5c5c5c5c5c5c5c
	return ((w - 0x2020202020202020) | w |
		((xq - 0x0101010101010101) &^ xq) |
		((xb - 0x0101010101010101) &^ xb)) & 0x8080808080808080
}

func appendJSONStringContent(
	dst, raw []byte,
	emit bool,
	mask byte,
) ([]byte, int, bool) {
	end := len(raw) - 1
	if len(raw) < 2 || raw[0] != '"' || raw[end] != '"' {
		return dst, 0, false
	}
	encodedBytes := 0
	utf8Checked := false
	mask64 := uint64(0)
	if mask != 0 {
		mask64 = ^uint64(0)
	}
	for i := 1; i < end; {
		// SWAR 8-byte bulk scan + fused emit for clean printable ASCII runs
		// (0x20 <= b <= 0x7f, b != '"', b != '\\').
		runStart := i
		if emit {
			// AppendJSONString reserves the raw length plus framing. Each
			// escape consumes at least as many bytes as it emits, including
			// the two bytes representing an escaped NUL.
			pos := len(dst)
			outBuf := dst[pos : pos+(end-i)]
			k := 0
			for ; i+8 <= end; i += 8 {
				w := binary.LittleEndian.Uint64(raw[i : i+8])
				bad := jsonStringSpecials(w)
				if bad != 0 {
					tz := bits.TrailingZeros64(bad) >> 3
					for t := 0; t < tz; t++ {
						outBuf[k+t] = raw[i+t] ^ mask
					}
					k += tz
					i += tz
					goto swarEmitDone
				}
				binary.LittleEndian.PutUint64(outBuf[k:k+8], w^mask64)
				k += 8
			}
			for i < end {
				b := raw[i]
				if b < 0x20 || b >= 0x80 || b == '"' || b == '\\' {
					break
				}
				outBuf[k] = b ^ mask
				k++
				i++
			}
		swarEmitDone:
			dst = dst[:pos+k]
			encodedBytes += k
			if i == end {
				break
			}
		} else {
			for ; i+8 <= end; i += 8 {
				w := binary.LittleEndian.Uint64(raw[i : i+8])
				bad := jsonStringSpecials(w)
				if bad != 0 {
					i += bits.TrailingZeros64(bad) >> 3
					goto scanOnlyDone
				}
			}
			for i < end {
				b := raw[i]
				if b < 0x20 || b >= 0x80 || b == '"' || b == '\\' {
					break
				}
				i++
			}
		scanOnlyDone:
			encodedBytes += i - runStart
			if i == end {
				break
			}
		}

		b := raw[i]
		if b >= 0x80 {
			if !utf8Checked {
				if !utf8.Valid(raw[i:end]) {
					return dst, 0, false
				}
				utf8Checked = true
			}
			nonASCIIStart := i
			i++
			for i < end && raw[i] >= 0x80 {
				i++
			}
			encodedBytes += i - nonASCIIStart
			if emit {
				if mask == 0 {
					dst = append(dst, raw[nonASCIIStart:i]...)
				} else {
					pos := len(dst)
					dst = append(dst, raw[nonASCIIStart:i]...)
					invert(dst[pos:])
				}
			}
			continue
		}
		if b != '\\' {
			// b < 0x20 or b == '"' (unescaped control byte or unescaped quote)
			return dst, 0, false
		}
		i++
		if i >= end {
			return dst, 0, false
		}
		switch raw[i] {
		case '"', '\\', '/':
			dst, encodedBytes = appendJSONStringByte(dst, raw[i], encodedBytes, emit, mask)
			i++
		case 'b':
			dst, encodedBytes = appendJSONStringByte(dst, '\b', encodedBytes, emit, mask)
			i++
		case 'f':
			dst, encodedBytes = appendJSONStringByte(dst, '\f', encodedBytes, emit, mask)
			i++
		case 'n':
			dst, encodedBytes = appendJSONStringByte(dst, '\n', encodedBytes, emit, mask)
			i++
		case 'r':
			dst, encodedBytes = appendJSONStringByte(dst, '\r', encodedBytes, emit, mask)
			i++
		case 't':
			dst, encodedBytes = appendJSONStringByte(dst, '\t', encodedBytes, emit, mask)
			i++
		case 'u':
			high, next, ok := decodeHex4(raw, i+1)
			if !ok {
				return dst, 0, false
			}
			i = next
			r := rune(high)
			if 0xd800 <= high && high <= 0xdbff {
				if i+2 > end || raw[i] != '\\' || raw[i+1] != 'u' {
					return dst, 0, false
				}
				low, lowNext, lowOK := decodeHex4(raw, i+2)
				if !lowOK || low < 0xdc00 || low > 0xdfff {
					return dst, 0, false
				}
				r = utf16.DecodeRune(r, rune(low))
				i = lowNext
			} else if 0xdc00 <= high && high <= 0xdfff {
				return dst, 0, false
			}
			if r < utf8.RuneSelf {
				dst, encodedBytes = appendJSONStringByte(dst, byte(r), encodedBytes, emit, mask)
			} else {
				var encoded [utf8.UTFMax]byte
				n := utf8.EncodeRune(encoded[:], r)
				encodedBytes += n
				if emit {
					for _, out := range encoded[:n] {
						dst = append(dst, out^mask)
					}
				}
			}
		default:
			return dst, 0, false
		}
	}
	return dst, encodedBytes, true
}

func appendJSONStringByte(
	dst []byte,
	value byte,
	encodedBytes int,
	emit bool,
	mask byte,
) ([]byte, int) {
	encodedBytes++
	if value == 0 {
		encodedBytes++
		if emit {
			dst = append(dst, 0^mask, 0xff^mask)
		}
		return dst, encodedBytes
	}
	if emit {
		dst = append(dst, value^mask)
	}
	return dst, encodedBytes
}

func decodeHex4(raw []byte, start int) (uint16, int, bool) {
	if start < 0 || start+4 > len(raw)-1 {
		return 0, start, false
	}
	h0 := hexDigitTable[raw[start]]
	h1 := hexDigitTable[raw[start+1]]
	h2 := hexDigitTable[raw[start+2]]
	h3 := hexDigitTable[raw[start+3]]
	if h0&h1&h2&h3&0x10 == 0 {
		return 0, start, false
	}
	value := uint16(h0&0x0f)<<12 | uint16(h1&0x0f)<<8 | uint16(h2&0x0f)<<4 | uint16(h3&0x0f)
	return value, start + 4, true
}
