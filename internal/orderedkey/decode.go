package orderedkey

import (
	"bytes"
	"encoding/binary"
	"errors"
	"slices"
	"unicode/utf8"

	"github.com/thesyncim/vibedb/internal/fastconv"
)

// Decoding and level-wise component access.
//
// A composite key is the concatenation of independently encoded components.
// Every component is self-delimiting in a single forward pass: null and bool
// are one tag byte, a string ends at the unescaped 0x00,0x00 terminator, and a
// number ends at its digit terminator after a self-delimiting exponent. Nothing
// is back-loaded into a trailer, so finding component k costs a scan of
// components 0..k-1 and never requires decoding them into values. This is the
// property Leapfrog Triejoin needs: seek(x) and next() operate at one level by
// comparing that level's byte span, and the span is discoverable without
// interpreting the levels below it.
//
// Direction is recoverable from the component itself rather than from a schema
// the reader must carry. A descending component is the bitwise complement of
// the ascending one, so its tag byte is the complement of an ascending tag; the
// ascending tags {0x10,0x20,0x21,0x30,0x40} and their complements
// {0xef,0xdf,0xde,0xcf,0xbf} are disjoint sets, so one tag byte identifies both
// the family and the direction unambiguously. Scanning then proceeds in the
// ascending domain by XOR-ing every byte with a mask of 0x00 (ascending) or
// 0xff (descending), which is why the complement does not interact badly with
// terminator detection: the terminator and the escape are complemented along
// with the payload and stay distinguishable from each other, because they
// differ in their second byte (0x00,0x00 versus 0x00,0xff ascending, and
// 0xff,0xff versus 0xff,0x00 descending).

// Kind is a decoded component's scalar family. The values mirror the cross-type
// order the keys themselves encode, so comparing kinds compares families.
type Kind uint8

const (
	KindNull Kind = iota
	KindBool
	KindNumber
	KindString
)

var (
	// ErrMalformedKey reports a key that is not the output of this encoder.
	// Decoding is a storage boundary that may see torn or corrupted pages, so
	// every scan rejects rather than panics or reads out of bounds.
	ErrMalformedKey = errors.New("orderedkey: malformed key")
	// ErrKeyTruncated reports a component that runs past the end of the key.
	ErrKeyTruncated = errors.New("orderedkey: truncated key")
)

// Component describes one decoded component. Payload names the span appended to
// the caller's buffer: decoded UTF-8 content for a string, canonical decimal
// text for a number, and an empty span otherwise. Reporting a span instead of a
// slice keeps the decoder append-style and lets the caller keep one buffer for
// a whole key without a second copy of the data.
type Component struct {
	Kind         Kind
	Bool         bool
	Descending   bool
	PayloadStart int
	PayloadEnd   int
}

// maskAt classifies the tag at off, returning the ascending-domain tag and the
// XOR mask that maps this component's bytes into the ascending domain.
func maskAt(key []byte, off int) (tag, mask byte, err error) {
	if off < 0 || off >= len(key) {
		return 0, 0, ErrKeyTruncated
	}
	switch t := key[off]; t {
	case tagNull, tagFalse, tagTrue, tagNumber, tagString:
		return t, 0x00, nil
	case ^tagNull, ^tagFalse, ^tagTrue, ^tagNumber, ^tagString:
		return ^t, 0xff, nil
	default:
		return 0, 0, ErrMalformedKey
	}
}

// base100DigitsU16 packs each base-100 pair 0..99 into one little-endian
// uint16 for single-store emission in the hot decode loop.
var base100DigitsU16 = func() (out [100]uint16) {
	for i := range 100 {
		out[i] = uint16('0'+i/10) | uint16('0'+i%10)<<8
	}
	return
}()

// numberSpan locates a number's parts starting at the sign byte. digitsStart and
// digitsEnd bound the encoded base-100 digit-pair run, excluding the terminator.
// The exponent is variable-length, so its extent is discovered by decoding its
// header rather than by skipping a fixed width.
func numberSpan(
	key []byte,
	i int,
	mask byte,
) (adjusted decodedExponent, digitsStart, digitsEnd, end int, err error) {
	if i >= len(key) {
		return decodedExponent{}, 0, 0, 0, ErrKeyTruncated
	}
	sign := key[i] ^ mask
	i++
	if sign == tagNumberZero {
		return decodedExponent{}, i, i, i, nil
	}
	if sign != tagNumberPositive && sign != tagNumberNegative {
		return decodedExponent{}, 0, 0, 0, ErrMalformedKey
	}
	// A negative number complements both its exponent and its base-100 mantissa
	// (including the 0x00 -> 0xFF terminator) on top of the direction mask, so
	// both complements compose into a single valMask.
	valMask := mask
	if sign == tagNumberNegative {
		valMask ^= 0xff
	}
	// Fast path for the overwhelmingly common 1-byte compact positive exponent.
	if i+2 <= len(key) && key[i]^valMask == expHeaderZero+1 {
		v := key[i+1] ^ valMask
		if v == 0 {
			return decodedExponent{}, 0, 0, 0, ErrMalformedKey
		}
		adjusted = decodedExponent{compact: int64(v)}
		i += 2
	} else {
		adjusted, i, err = decodeExponent(key, i, valMask)
		if err != nil {
			return decodedExponent{}, 0, 0, 0, err
		}
	}
	digitsStart = i
	for i < len(key) {
		b := key[i] ^ valMask
		if b == 0 {
			return adjusted, digitsStart, i, i + 1, nil
		}
		if b > 100 {
			return decodedExponent{}, 0, 0, 0, ErrMalformedKey
		}
		i++
	}
	return decodedExponent{}, 0, 0, 0, ErrKeyTruncated
}

// AscendingNumberEnd validates one canonical ascending number component
// starting at key[off] and returns its end offset without decoding decimal text
// or allocating. It rejects truncated, non-canonical, and malformed frames.
func AscendingNumberEnd(key []byte, off int) (int, bool) {
	if off < 0 || off >= len(key) || key[off] != tagNumber {
		return 0, false
	}
	if off+1 >= len(key) {
		return 0, false
	}
	sign := key[off+1]
	if sign == tagNumberZero {
		return off + 2, true
	}
	_, digitsStart, digitsEnd, end, err := numberSpan(key, off+1, 0x00)
	if err != nil {
		return 0, false
	}
	if digitsEnd <= digitsStart {
		return 0, false
	}
	valMask := byte(0x00)
	if sign == tagNumberNegative {
		valMask = 0xff
	}
	firstPair := (key[digitsStart] ^ valMask) - 1
	lastPair := (key[digitsEnd-1] ^ valMask) - 1
	if firstPair < 10 || lastPair == 0 {
		return 0, false
	}
	return end, true
}

// DecodeComponent decodes the component at key[off:], appending its payload to
// dst. It returns the component, the grown buffer, and the offset of the next
// component.
//
// Numbers round-trip by value, not by spelling: the encoder canonicalizes, so
// decoding a key built from "1.0" or "1e0" yields "1". Re-encoding any decoded
// number reproduces the same key bytes, which is the property callers rely on.
func DecodeComponent(dst, key []byte, off int) (Component, []byte, int, error) {
	tag, mask, err := maskAt(key, off)
	if err != nil {
		return Component{}, dst, 0, err
	}
	c := Component{Descending: mask == 0xff, PayloadStart: len(dst), PayloadEnd: len(dst)}
	switch tag {
	case tagNull:
		return c, dst, off + 1, nil
	case tagFalse, tagTrue:
		c.Kind = KindBool
		c.Bool = tag == tagTrue
		return c, dst, off + 1, nil
	case tagString:
		c.Kind = KindString
		out, next, allASCII, err := decodeString(dst, key, off+1, mask)
		if err != nil {
			return Component{}, dst[:], 0, err
		}
		// AppendString only ever encodes valid UTF-8, so content that is not
		// valid UTF-8 did not come from this encoder. Pure-ASCII strings were
		// already verified during single-pass SWAR decoding.
		if !allASCII && !utf8.Valid(out[c.PayloadStart:]) {
			return Component{}, dst[:], 0, ErrMalformedKey
		}
		c.PayloadEnd = len(out)
		return c, out, next, nil
	default:
		c.Kind = KindNumber
		out, next, err := decodeNumber(dst, key, off+1, mask)
		if err != nil {
			return Component{}, dst[:], 0, err
		}
		c.PayloadEnd = len(out)
		return c, out, next, nil
	}
}

func decodeString(dst, key []byte, i int, mask byte) ([]byte, int, bool, error) {
	keyLen := len(key)
	mask64 := uint64(0)
	if mask != 0 {
		mask64 = ^uint64(0)
	}
	allASCII := true

	for i < keyLen {
		// Single-pass 8-byte SWAR ASCII loop: pre-size output span once per chunk
		// so the inner loop has zero capacity checks or slice reslicing.
		for remKey := keyLen - i; remKey >= 8; remKey = keyLen - i {
			pos := len(dst)
			avail := cap(dst) - pos
			if avail < 8 {
				grow := remKey
				if grow > 64 {
					grow = 64
				}
				dst = slices.Grow(dst, grow)
				avail = cap(dst) - pos
			}
			limit := remKey
			if avail < limit {
				limit = avail
			}
			src := key[i : i+limit]
			out := dst[pos : pos+limit]
			j := 0
			for ; j+32 <= limit; j += 32 {
				sw := src[j : j+32 : j+32]
				ow := out[j : j+32 : j+32]
				w0 := binary.LittleEndian.Uint64(sw[0:8]) ^ mask64
				w1 := binary.LittleEndian.Uint64(sw[8:16]) ^ mask64
				w2 := binary.LittleEndian.Uint64(sw[16:24]) ^ mask64
				w3 := binary.LittleEndian.Uint64(sw[24:32]) ^ mask64
				bad := (w0 | (w0 - 0x0101010101010101)) |
					(w1 | (w1 - 0x0101010101010101)) |
					(w2 | (w2 - 0x0101010101010101)) |
					(w3 | (w3 - 0x0101010101010101))
				if bad&0x8080808080808080 != 0 {
					break
				}
				binary.LittleEndian.PutUint64(ow[0:8], w0)
				binary.LittleEndian.PutUint64(ow[8:16], w1)
				binary.LittleEndian.PutUint64(ow[16:24], w2)
				binary.LittleEndian.PutUint64(ow[24:32], w3)
			}
			for ; j+8 <= limit; j += 8 {
				w := binary.LittleEndian.Uint64(src[j:j+8]) ^ mask64
				if (w|(w-0x0101010101010101))&0x8080808080808080 != 0 {
					break
				}
				binary.LittleEndian.PutUint64(out[j:j+8], w)
			}
			dst = dst[:pos+j]
			i += j
			if j+8 <= limit {
				break
			}
		}
		for i < keyLen {
			b := key[i] ^ mask
			if b == 0 {
				if i+1 >= keyLen {
					return dst, 0, false, ErrKeyTruncated
				}
				switch key[i+1] ^ mask {
				case 0x00:
					return dst, i + 2, allASCII, nil
				case 0xff:
					dst = append(dst, 0)
					i += 2
				default:
					return dst, 0, false, ErrMalformedKey
				}
				break
			}
			if b >= 0x80 {
				allASCII = false
				// Copy remaining non-zero bytes up to next sentinel in bulk.
				sentinel := mask // 0x00 ascending, 0xff descending
				idx := bytes.IndexByte(key[i:], sentinel)
				if idx < 0 {
					return dst, 0, false, ErrKeyTruncated
				}
				pos := len(dst)
				dst = append(dst, key[i:i+idx]...)
				if mask != 0 {
					invert(dst[pos:])
				}
				i += idx
				continue
			}
			dst = append(dst, b)
			i++
		}
	}
	return dst, 0, false, ErrKeyTruncated
}

// decodeNumber rebuilds canonical decimal text. The encoded form is a sign, an
// order-preserving adjusted exponent, and base-100 packed significant digits
// with leading and trailing zeros already stripped, so the value is
// 0.<digits> * 10^adjusted.
func decodeNumber(dst, key []byte, i int, mask byte) ([]byte, int, error) {
	if i >= len(key) {
		return dst, 0, ErrKeyTruncated
	}
	sign := key[i] ^ mask
	if sign == tagNumberZero {
		return append(dst, '0'), i + 1, nil
	}
	exponent, digitsStart, digitsEnd, end, err := numberSpan(key, i, mask)
	if err != nil {
		return dst, 0, err
	}
	negative := sign == tagNumberNegative
	valMask := mask
	if negative {
		valMask ^= 0xff
	}

	m := digitsEnd - digitsStart
	if m == 0 {
		// A non-zero sign with no digits has no decimal reading.
		return dst, 0, ErrMalformedKey
	}
	firstPair := (key[digitsStart] ^ valMask) - 1
	lastPair := (key[digitsEnd-1] ^ valMask) - 1
	// The encoder strips leading and trailing zeros, so a canonical key never
	// carries a leading zero (firstPair < 10) or a zero trailing pair
	// (lastPair == 0). Rejecting them here keeps decode total on corrupted
	// input instead of emitting text that re-encodes to different bytes.
	if firstPair < 10 || lastPair == 0 {
		return dst, 0, ErrMalformedKey
	}
	n := m * 2
	if lastPair%10 == 0 {
		n--
	}

	if negative {
		dst = append(dst, '-')
	}
	pairs := key[digitsStart:digitsEnd]
	if exponent.wide {
		// 0.<digits> contributes no exponent adjustment when it is encoded,
		// so this compact scientific spelling reproduces even an exponent far
		// outside any machine integer without arithmetic or a temporary copy.
		expLen := exponent.digitsEnd - exponent.digitsStart
		need := 3 + n + expLen
		if exponent.negative {
			need++
		}
		dst = slices.Grow(dst, need)
		dst = append(dst, '0', '.')
		dst = appendDecodedPairs(dst, pairs, valMask, n)
		dst = append(dst, 'e')
		if exponent.negative {
			dst = append(dst, '-')
		}
		pos := len(dst)
		dst = dst[:pos+expLen]
		outExp := dst[pos : pos+expLen]
		if exponent.digitMask == 0 {
			copy(outExp, key[exponent.digitsStart:exponent.digitsEnd])
		} else {
			for j := 0; j < expLen; j++ {
				outExp[j] = key[exponent.digitsStart+j] ^ exponent.digitMask
			}
		}
		return dst, end, nil
	}
	adjusted := exponent.compact
	switch {
	case adjusted >= int64(n) && adjusted <= 21:
		// Plain integer with trailing zeros: 0.125*10^5 is 12500.
		total := int(adjusted)
		pos := len(dst)
		if cap(dst)-pos < total {
			dst = slices.Grow(dst, total)
		}
		dst = dst[:pos+total]
		out := dst[pos : pos+total]
		writeDecodedPairs(out, pairs, valMask, n)
		for j := n; j < total; j++ {
			out[j] = '0'
		}
	case adjusted > 0 && adjusted < int64(n):
		dst = appendDecodedPairsWithDot(dst, pairs, valMask, n, int(adjusted))
	case adjusted <= 0 && adjusted >= -6:
		zeros := int(-adjusted)
		total := 2 + zeros + n
		pos := len(dst)
		if cap(dst)-pos < total {
			dst = slices.Grow(dst, total)
		}
		dst = dst[:pos+total]
		out := dst[pos : pos+total]
		out[0] = '0'
		out[1] = '.'
		for j := 0; j < zeros; j++ {
			out[2+j] = '0'
		}
		writeDecodedPairs(out[2+zeros:], pairs, valMask, n)
	default:
		// Scientific notation keeps extreme exponents compact. The spelling is
		// "0.<digits>e<adjusted>" rather than the more usual
		// "<d0>.<rest>e<adjusted-1>" precisely so the exponent written out is
		// adjusted itself: re-encoding "0.D" contributes a delta of zero, so no
		// ±1 is needed, including at the machine-integer boundaries.
		dst = slices.Grow(dst, 3+n+20)
		dst = append(dst, '0', '.')
		dst = appendDecodedPairs(dst, pairs, valMask, n)
		dst = append(dst, 'e')
		dst = fastconv.AppendInt64(dst, adjusted)
	}
	return dst, end, nil
}

func appendDecodedPairs(dst, pairs []byte, valMask byte, n int) []byte {
	pos := len(dst)
	if cap(dst)-pos < n {
		dst = slices.Grow(dst, n)
	}
	dst = dst[:pos+n]
	writeDecodedPairs(dst[pos:pos+n], pairs, valMask, n)
	return dst
}

func writeDecodedPairs(out, pairs []byte, valMask byte, n int) {
	last := len(pairs) - 1
	pos := 0
	for k := 0; k < last; k++ {
		binary.LittleEndian.PutUint16(out[pos:], base100DigitsU16[(pairs[k]^valMask)-1])
		pos += 2
	}
	d := base100DigitsU16[(pairs[last]^valMask)-1]
	if n&1 == 0 {
		binary.LittleEndian.PutUint16(out[pos:], d)
	} else {
		out[pos] = byte(d)
	}
}

func appendDecodedPairsWithDot(dst, pairs []byte, valMask byte, n, dotAt int) []byte {
	total := n + 1
	start := len(dst)
	if cap(dst)-start < total {
		dst = slices.Grow(dst, total)
	}
	dst = dst[:start+total]
	out := dst[start : start+total]

	fullBefore := dotAt / 2
	pos := 0
	for k := 0; k < fullBefore; k++ {
		binary.LittleEndian.PutUint16(out[pos:], base100DigitsU16[(pairs[k]^valMask)-1])
		pos += 2
	}
	k := fullBefore
	if dotAt&1 == 1 {
		d := base100DigitsU16[(pairs[k]^valMask)-1]
		out[pos] = byte(d)
		out[pos+1] = '.'
		pos += 2
		if k*2+1 < n {
			out[pos] = byte(d >> 8)
			pos++
		}
		k++
	} else {
		out[pos] = '.'
		pos++
	}
	last := len(pairs) - 1
	for ; k < last; k++ {
		binary.LittleEndian.PutUint16(out[pos:], base100DigitsU16[(pairs[k]^valMask)-1])
		pos += 2
	}
	if k == last {
		d := base100DigitsU16[(pairs[last]^valMask)-1]
		if n&1 == 0 {
			binary.LittleEndian.PutUint16(out[pos:], d)
		} else {
			out[pos] = byte(d)
		}
	}
	return dst
}
