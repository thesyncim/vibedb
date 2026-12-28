package orderedkey

import (
	"encoding/binary"
	"math"
	"math/bits"
	"slices"
)

// The adjusted exponent is stored in an order-preserving variable-length form.
// The common int64 range stays compact, so a small integer key does not pay for
// the worst case. JSON itself places no width limit on an exponent, however, so
// two escape headers extend that compact form with an arbitrary-width decimal
// magnitude. A plain varint is unusable here: byte order must equal numeric
// order, and every length-prefixed varint whose prefix is not itself ordered
// gets this wrong — a 2-byte 256 would sort before a 1-byte 255 if the payload
// were compared before the length.
//
// For compact exponents, the binary-magnitude length is made order-carrying by
// folding it into a single header byte centred on 0x80:
//
//	header = 0x80 + L   for a positive exponent of L significant bytes
//	header = 0x80       for exponent zero, with no payload
//	header = 0x80 - L   for a negative exponent of L significant bytes
//
// Positive exponents then sort after zero, which sorts after negatives, purely
// on the header. Within the positives a longer exponent is a larger one, and
// 0x80+L grows with L, so the header alone already orders across the length
// boundary; the big-endian payload only has to break ties between equal
// lengths. Within the negatives the relationship inverts — a longer exponent is
// a *smaller* number — which 0x80-L delivers, and the payload is stored
// complemented so that a larger magnitude sorts earlier.
//
// Headers 0x89 and 0x77 sort just outside the compact positive and negative
// ranges. They carry an 8-byte big-endian decimal-digit count followed by the
// magnitude's ASCII digits. The negative form complements both fields so that
// a larger magnitude sorts earlier. Fixed-width length bytes make digit count
// order-carrying while keeping the representation prefix-free.
//
// Every payload is minimal (no leading zero byte/digit). That is what makes the
// encoding canonical: were 1 storable in two forms, an equality probe could
// miss rows, so the decoder also rejects a wide encoding of an int64 exponent.
//
// The header also states its own length, so the exponent stays self-delimiting
// and a component can still be skipped in one forward pass.
const (
	expHeaderWideNegative byte = 0x77
	expHeaderZero         byte = 0x80
	expHeaderWidePositive byte = 0x89
	expWideLengthBytes    int  = 8
)

type decimalExponent[S ~[]byte | ~string] struct {
	negative bool
	digits   S
}

type magnitudeOperation uint8

const (
	magnitudeDirect magnitudeOperation = iota
	magnitudeCopy
	magnitudeAdd
	magnitudeSubtract
)

// adjustedExponent is either the byte-compatible compact int64 form or a view
// describing how to materialize a wide decimal magnitude directly into dst.
// Keeping the operation rather than its result is what makes the wide path
// allocation-free once the caller has reserved destination capacity.
type adjustedExponent[S ~[]byte | ~string] struct {
	compact   bool
	value     int64
	negative  bool
	digits    int
	source    S
	delta     uint64
	operation magnitudeOperation
}

// appendExponentMasked writes a compact adjusted exponent XORed with xorMask
// (0xff when negative-number XOR descending is set).
func appendExponentMasked(dst []byte, adjusted int64, xorMask byte) []byte {
	if adjusted == 0 {
		return append(dst, expHeaderZero^xorMask)
	}
	if adjusted > 0 {
		if adjusted <= 0xff {
			return append(dst, (expHeaderZero+1)^xorMask, byte(adjusted)^xorMask)
		}
		u := uint64(adjusted)
		leadZeroBytes := bits.LeadingZeros64(u) >> 3
		n := 8 - leadZeroBytes
		var buf [9]byte
		buf[0] = (expHeaderZero + byte(n)) ^ xorMask
		var word [8]byte
		binary.BigEndian.PutUint64(word[:], u)
		if xorMask == 0 {
			copy(buf[1:1+n], word[leadZeroBytes:])
		} else {
			for k := 0; k < n; k++ {
				buf[1+k] = word[leadZeroBytes+k] ^ xorMask
			}
		}
		return append(dst, buf[:1+n]...)
	}
	if adjusted >= -0xff {
		return append(dst, (expHeaderZero-1)^xorMask, (^byte(-adjusted))^xorMask)
	}
	u := uint64(-adjusted)
	leadZeroBytes := bits.LeadingZeros64(u) >> 3
	n := 8 - leadZeroBytes
	payloadMask := ^xorMask
	var buf [9]byte
	buf[0] = (expHeaderZero - byte(n)) ^ xorMask
	var word [8]byte
	binary.BigEndian.PutUint64(word[:], u)
	for k := 0; k < n; k++ {
		buf[1+k] = word[leadZeroBytes+k] ^ payloadMask
	}
	return append(dst, buf[:1+n]...)
}

type decodedExponent struct {
	compact     int64
	wide        bool
	negative    bool
	digitsStart int
	digitsEnd   int
	digitMask   byte
}

// decodeExponent reads either exponent form. mask maps bytes back through the
// direction and negative-number complements. It rejects non-minimal payloads,
// including a wide spelling of a compact exponent, so one value has one key.
func decodeExponent(key []byte, i int, mask byte) (decodedExponent, int, error) {
	if i >= len(key) {
		return decodedExponent{}, 0, ErrKeyTruncated
	}
	header := key[i] ^ mask
	i++
	switch {
	case header == expHeaderZero:
		return decodedExponent{}, i, nil
	case header == expHeaderZero+1:
		if i >= len(key) {
			return decodedExponent{}, 0, ErrKeyTruncated
		}
		v := key[i] ^ mask
		if v == 0 {
			return decodedExponent{}, 0, ErrMalformedKey
		}
		return decodedExponent{compact: int64(v)}, i + 1, nil
	case header > expHeaderZero+1 && header < expHeaderWidePositive:
		n := int(header - expHeaderZero)
		if i+n > len(key) {
			return decodedExponent{}, 0, ErrKeyTruncated
		}
		var v uint64
		for _, b := range key[i : i+n] {
			v = v<<8 | uint64(b^mask)
		}
		// Minimal length and int64 range: a leading zero byte or a value with
		// the sign bit set could not have been produced by appendExponent.
		if v>>((n-1)*8) == 0 || v > uint64(math.MaxInt64) {
			return decodedExponent{}, 0, ErrMalformedKey
		}
		return decodedExponent{compact: int64(v)}, i + n, nil
	case header < expHeaderZero && header > expHeaderWideNegative:
		n := int(expHeaderZero - header)
		if i+n > len(key) {
			return decodedExponent{}, 0, ErrKeyTruncated
		}
		var v uint64
		for _, b := range key[i : i+n] {
			v = v<<8 | uint64(^(b ^ mask))
		}
		if v>>((n-1)*8) == 0 || v > uint64(math.MaxInt64) {
			return decodedExponent{}, 0, ErrMalformedKey
		}
		return decodedExponent{compact: -int64(v)}, i + n, nil
	case header == expHeaderWidePositive || header == expHeaderWideNegative:
		payloadMask := mask
		negative := header == expHeaderWideNegative
		if negative {
			payloadMask ^= 0xff
		}
		if len(key)-i < expWideLengthBytes {
			return decodedExponent{}, 0, ErrKeyTruncated
		}
		var n uint64
		for _, b := range key[i : i+expWideLengthBytes] {
			n = n<<8 | uint64(b^payloadMask)
		}
		i += expWideLengthBytes
		if n == 0 {
			return decodedExponent{}, 0, ErrMalformedKey
		}
		if n > uint64(len(key)-i) {
			return decodedExponent{}, 0, ErrKeyTruncated
		}
		end := i + int(n)
		for j := i; j < end; j++ {
			digit := key[j] ^ payloadMask
			if uint(digit-'0') > 9 || (j == i && digit == '0') {
				return decodedExponent{}, 0, ErrMalformedKey
			}
		}
		// Values within int64 must use the compact representation. A lexical
		// comparison suffices because the wide magnitude has no leading zero.
		const maxInt64Decimal = "9223372036854775807"
		if n < uint64(len(maxInt64Decimal)) {
			return decodedExponent{}, 0, ErrMalformedKey
		}
		if n == uint64(len(maxInt64Decimal)) {
			for j := range maxInt64Decimal {
				got := key[i+j] ^ payloadMask
				if got < maxInt64Decimal[j] {
					return decodedExponent{}, 0, ErrMalformedKey
				}
				if got > maxInt64Decimal[j] {
					break
				}
				if j == len(maxInt64Decimal)-1 {
					return decodedExponent{}, 0, ErrMalformedKey
				}
			}
		}
		return decodedExponent{
			wide:        true,
			negative:    negative,
			digitsStart: i,
			digitsEnd:   end,
			digitMask:   payloadMask,
		}, end, nil
	default:
		return decodedExponent{}, 0, ErrMalformedKey
	}
}

func makeAdjustedExponent[S ~[]byte | ~string](explicit decimalExponent[S], delta int64) adjustedExponent[S] {
	var zero S
	if len(explicit.digits) == 0 {
		if delta != math.MinInt64 {
			return adjustedExponent[S]{compact: true, value: delta}
		}
		return finishAdjustedExponent(true, zero, absInt64(delta), magnitudeDirect)
	}
	if len(explicit.digits) <= 18 {
		// Any <=18-digit decimal is < 10^18; combined with |delta| <= 8*10^18,
		// the sum fits strictly within [-MaxInt64, +MaxInt64] with no overflow.
		const maxFastDelta = 8_000_000_000_000_000_000
		if delta >= -maxFastDelta && delta <= maxFastDelta {
			v := int64(parseDecimalMagnitude(explicit.digits))
			if explicit.negative {
				v = -v
			}
			return adjustedExponent[S]{compact: true, value: v + delta}
		}
	}
	if delta == 0 {
		return finishAdjustedExponent(explicit.negative, explicit.digits, 0, magnitudeCopy)
	}

	deltaNegative := delta < 0
	deltaMagnitude := uint64(delta)
	if deltaNegative {
		deltaMagnitude = absInt64(delta)
	}
	if explicit.negative == deltaNegative {
		return finishAdjustedExponent(
			explicit.negative, explicit.digits, deltaMagnitude, magnitudeAdd,
		)
	}

	switch compareDecimalMagnitude(explicit.digits, deltaMagnitude) {
	case 0:
		return adjustedExponent[S]{compact: true}
	case -1:
		// The explicit magnitude is smaller, so it necessarily fits uint64.
		// The result inherits delta's sign and is already materialized as one
		// machine word; this path is compact for every realizable JSON slice,
		// but finishAdjustedExponent also handles the theoretical 2^63 case.
		explicitMagnitude := parseDecimalMagnitude(explicit.digits)
		return finishAdjustedExponent(
			deltaNegative, zero, deltaMagnitude-explicitMagnitude, magnitudeDirect,
		)
	default:
		return finishAdjustedExponent(
			explicit.negative, explicit.digits, deltaMagnitude, magnitudeSubtract,
		)
	}
}

func finishAdjustedExponent[S ~[]byte | ~string](
	negative bool,
	source S,
	delta uint64,
	operation magnitudeOperation,
) adjustedExponent[S] {
	switch operation {
	case magnitudeCopy:
		if len(source) > 19 {
			// source has no leading zeros, so >19 decimal digits strictly exceeds MaxInt64.
			return adjustedExponent[S]{
				negative:  negative,
				digits:    len(source),
				source:    source,
				operation: magnitudeCopy,
			}
		}
	case magnitudeAdd:
		if len(source) > 19 {
			return adjustedExponent[S]{
				negative:  negative,
				digits:    addWideMeta(source, delta),
				source:    source,
				delta:     delta,
				operation: magnitudeAdd,
			}
		}
	case magnitudeSubtract:
		if len(source) > 20 {
			return adjustedExponent[S]{
				negative:  negative,
				digits:    subWideMeta(source, delta),
				source:    source,
				delta:     delta,
				operation: magnitudeSubtract,
			}
		}
	}
	digits, magnitude, magnitudeOK := magnitudeMetadata(source, delta, operation)
	if digits == 0 {
		return adjustedExponent[S]{compact: true}
	}
	if magnitudeOK && magnitude <= uint64(math.MaxInt64) {
		value := int64(magnitude)
		if negative {
			value = -value
		}
		return adjustedExponent[S]{compact: true, value: value}
	}
	return adjustedExponent[S]{
		negative:  negative,
		digits:    digits,
		source:    source,
		delta:     delta,
		operation: operation,
	}
}

func appendAdjustedExponent[S ~[]byte | ~string](dst []byte, adjusted adjustedExponent[S], xorMask byte) []byte {
	if adjusted.compact {
		return appendExponentMasked(dst, adjusted.value, xorMask)
	}
	header := byte(expHeaderWidePositive)
	payloadMask := xorMask
	if adjusted.negative {
		header = expHeaderWideNegative
		payloadMask = ^xorMask
	}
	dst = slices.Grow(dst, 1+expWideLengthBytes+adjusted.digits)
	dst = append(dst, header^xorMask)
	payloadStart := len(dst)
	var length [expWideLengthBytes]byte
	binary.BigEndian.PutUint64(length[:], uint64(adjusted.digits))
	dst = append(dst, length[:]...)
	dst = appendMagnitude(dst, adjusted)
	if payloadMask != 0 {
		invert(dst[payloadStart:])
	}
	return dst
}

func adjustedEncodedSize[S ~[]byte | ~string](adjusted adjustedExponent[S]) (int, bool) {
	if !adjusted.compact {
		if adjusted.digits > math.MaxInt-1-expWideLengthBytes {
			return 0, false
		}
		return 1 + expWideLengthBytes + adjusted.digits, true
	}
	if adjusted.value == 0 {
		return 1, true
	}
	magnitude := uint64(adjusted.value)
	if adjusted.value < 0 {
		magnitude = uint64(-adjusted.value)
	}
	return 1 + ((bits.Len64(magnitude) + 7) >> 3), true
}

func absInt64(value int64) uint64 {
	if value >= 0 {
		return uint64(value)
	}
	return uint64(-(value + 1)) + 1
}

func compareDecimalMagnitude[S ~[]byte | ~string](digits S, value uint64) int {
	valueDigits := 1
	for rest := value; rest >= 10; rest /= 10 {
		valueDigits++
	}
	if len(digits) < valueDigits {
		return -1
	}
	if len(digits) > valueDigits {
		return 1
	}
	parsed := parseDecimalMagnitude(digits)
	switch {
	case parsed < value:
		return -1
	case parsed > value:
		return 1
	default:
		return 0
	}
}

func parseDecimalMagnitude[S ~[]byte | ~string](digits S) uint64 {
	var value uint64
	for i := 0; i < len(digits); i++ {
		value = value*10 + uint64(digits[i]-'0')
	}
	return value
}
