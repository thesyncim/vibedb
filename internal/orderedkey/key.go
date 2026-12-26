// Package orderedkey encodes typed JSON scalars so ordinary byte comparison is
// semantic query order. It is the shared storage primitive for ordered
// secondary indexes; readable query syntax and transport framing deliberately
// live elsewhere.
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

// Direction selects one component's index order.
type Direction uint8

const (
	Ascending Direction = iota
	Descending
)

// Type tags leave intentional gaps. A future ordered scalar family can be
// assigned between existing families without renumbering every persisted key.
const (
	tagNull byte = 0x10

	tagFalse byte = 0x20
	tagTrue  byte = 0x21

	tagNumber         byte = 0x30
	tagNumberNegative byte = 0x10
	tagNumberZero     byte = 0x20
	tagNumberPositive byte = 0x30

	tagString byte = 0x40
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

// appendExponent writes a compact adjusted exponent. For a negative *number*
// the whole exponent is complemented, because a larger exponent then means a
// more negative value that must sort earlier.
func appendExponent(dst []byte, adjusted int64, negative bool) []byte {
	var xorMask byte
	if negative {
		xorMask = 0xff
	}
	return appendExponentMasked(dst, adjusted, xorMask)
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

// AppendNull appends one prefix-free null component.
func AppendNull(dst []byte, direction Direction) ([]byte, bool) {
	if direction > Descending {
		return dst, false
	}
	if direction == Descending {
		return append(dst, ^tagNull), true
	}
	return append(dst, tagNull), true
}

// AppendBool appends one prefix-free Boolean component.
func AppendBool(dst []byte, value bool, direction Direction) ([]byte, bool) {
	if direction > Descending {
		return dst, false
	}
	tag := byte(tagFalse)
	if value {
		tag = tagTrue
	}
	if direction == Descending {
		tag = ^tag
	}
	return append(dst, tag), true
}

// AppendNumber canonicalizes one validated JSON number into order-preserving
// bytes. Equivalent spellings such as 1, 1.0, and 1e0 produce identical keys;
// finite JSON decimals never pass through float64.
//
// Significant mantissa digits are packed in base-100 (two decimal digits per
// byte, 00..99 mapped to 1..100 with 0x00 terminator for positive numbers, and
// bitwise-complemented 254..155 with 0xFF terminator for negative numbers).
// Odd-length mantissas pad the final pair with a trailing zero, which stays
// unambiguously distinguishable from even-length mantissas because canonical
// mantissas never end in zero.
//
// False reports invalid JSON-number syntax or an invalid direction. Exponents
// have JSON's full lexical range rather than an implementation-sized subset.
//
//go:noinline
func AppendNumber(dst, number []byte, direction Direction) ([]byte, bool) {
	return appendNumber(dst, number, direction)
}

// AppendNumberString is identical to AppendNumber but reads the JSON number
// spelling directly from a string without allocating a temporary byte slice.
//
//go:noinline
func AppendNumberString(dst []byte, number string, direction Direction) ([]byte, bool) {
	return appendNumber(dst, number, direction)
}

func appendNumber[S ~[]byte | ~string](dst []byte, number S, direction Direction) ([]byte, bool) {
	if direction > Descending {
		return dst, false
	}
	negative, integerDigits, first, last, explicitExponent, ok := numberParts(number)
	if !ok {
		return dst, false
	}
	dirMask := byte(0)
	if direction == Descending {
		dirMask = 0xff
	}
	if first < 0 {
		return append(dst, tagNumber^dirMask, tagNumberZero^dirMask), true
	}
	delta := int64(integerDigits) - int64(first)
	adjusted := makeAdjustedExponent(explicitExponent, delta)
	sign := byte(tagNumberPositive)
	xorMask := dirMask
	intStart := 0
	if negative {
		sign = tagNumberNegative
		xorMask = ^dirMask
		intStart = 1
	}

	pairCount := (last-first)/2 + 1
	start := len(dst)
	if adjusted.compact && adjusted.value > 0 && adjusted.value <= 0xff {
		// Common compact positive-exponent fast path (all int64 magnitudes and
		// values in [1, 10^255]): single capacity check and direct stores.
		total := 5 + pairCount
		if cap(dst)-start < total {
			dst = slices.Grow(dst, total)
		}
		out := dst[start : start+total]
		_ = out[total-1]
		out[0] = tagNumber ^ dirMask
		out[1] = sign ^ dirMask
		out[2] = (expHeaderZero + 1) ^ xorMask
		out[3] = byte(adjusted.value) ^ xorMask
		writeNumberMantissa(out[4:], number, intStart, integerDigits, first, last, xorMask)
		out[4+pairCount] = xorMask
		return dst[:start+total], true
	}
	if adjusted.compact {
		// Pre-grow once for the entire compact component: tag(1)+sign(1)+exp(<=9)+pairs+term(1).
		dst = slices.Grow(dst, 12+pairCount)
	}
	dst = append(dst, tagNumber^dirMask, sign^dirMask)
	dst = appendAdjustedExponent(dst, adjusted, xorMask)

	// Forward magnitude: pairs 00..99 mapped to 1..100 (0x01..0x64) + 0x00.
	// Negative magnitude / descending direction compose into a single xorMask.
	start = len(dst)
	if cap(dst)-start < pairCount+1 {
		dst = slices.Grow(dst, pairCount+1)
	}
	out := dst[start : start+pairCount+1]
	_ = out[pairCount]
	writeNumberMantissa(out, number, intStart, integerDigits, first, last, xorMask)
	out[pairCount] = xorMask
	return dst[:start+pairCount+1], true
}

func writeNumberMantissa[S ~[]byte | ~string](out []byte, number S, intStart, integerDigits, first, last int, xorMask byte) {
	switch {
	case last < integerDigits:
		writeBase100Pairs(out, number[intStart+first:intStart+last+1], xorMask)
	case first >= integerDigits:
		writeBase100Pairs(out, number[intStart+first+1:intStart+last+2], xorMask)
	default:
		intPart := number[intStart+first : intStart+integerDigits]
		fracPart := number[intStart+integerDigits+1 : intStart+last+2]
		i := 0
		k := 0
		for ; i+1 < len(intPart); i += 2 {
			out[k] = ((intPart[i]-'0')*10 + (intPart[i+1] - '0') + 1) ^ xorMask
			k++
		}
		if i < len(intPart) {
			out[k] = ((intPart[i]-'0')*10 + (fracPart[0] - '0') + 1) ^ xorMask
			k++
			fracPart = fracPart[1:]
		}
		writeBase100Pairs(out[k:], fracPart, xorMask)
	}
}

func writeBase100Pairs[S ~[]byte | ~string](out []byte, digits S, xorMask byte) {
	i := 0
	k := 0
	for ; i+1 < len(digits); i += 2 {
		out[k] = ((digits[i]-'0')*10 + (digits[i+1] - '0') + 1) ^ xorMask
		k++
	}
	if i < len(digits) {
		out[k] = ((digits[i]-'0')*10 + 1) ^ xorMask
	}
}

// NumberEncodedSize reports the exact byte length AppendNumber would append.
// It validates and normalizes without materializing coefficient digits, so a
// caller can enforce a key-size bound before giving append room to grow.
func NumberEncodedSize(number []byte) (int, bool) {
	_, integerDigits, first, last, explicitExponent, ok := numberParts(number)
	if !ok {
		return 0, false
	}
	if first < 0 {
		return 2, true // number tag plus zero tag
	}
	delta := int64(integerDigits) - int64(first)
	adjusted := makeAdjustedExponent(explicitExponent, delta)
	exponentBytes, ok := adjustedEncodedSize(adjusted)
	if !ok {
		return 0, false
	}
	coefficientBytes := (last-first)/2 + 1
	if exponentBytes > math.MaxInt-3 ||
		coefficientBytes > math.MaxInt-3-exponentBytes {
		return 0, false
	}
	return 3 + exponentBytes + coefficientBytes, true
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

type magnitudeCursor[S ~[]byte | ~string] struct {
	sourceIndex int
	source      S
	delta       uint64
	carry       int
	operation   magnitudeOperation
}

func newMagnitudeCursor[S ~[]byte | ~string](
	source S,
	delta uint64,
	operation magnitudeOperation,
) magnitudeCursor[S] {
	return magnitudeCursor[S]{
		sourceIndex: len(source) - 1,
		source:      source,
		delta:       delta,
		operation:   operation,
	}
}

// next returns result digits from least to most significant.
func (cursor *magnitudeCursor[S]) next() (byte, bool) {
	switch cursor.operation {
	case magnitudeDirect:
		if cursor.delta == 0 {
			return 0, false
		}
		digit := byte(cursor.delta % 10)
		cursor.delta /= 10
		return digit, true
	case magnitudeCopy:
		if cursor.sourceIndex < 0 {
			return 0, false
		}
		digit := cursor.source[cursor.sourceIndex] - '0'
		cursor.sourceIndex--
		return digit, true
	case magnitudeAdd:
		if cursor.sourceIndex < 0 && cursor.delta == 0 && cursor.carry == 0 {
			return 0, false
		}
		sum := cursor.carry
		if cursor.sourceIndex >= 0 {
			sum += int(cursor.source[cursor.sourceIndex] - '0')
			cursor.sourceIndex--
		}
		if cursor.delta != 0 {
			sum += int(cursor.delta % 10)
			cursor.delta /= 10
		}
		cursor.carry = sum / 10
		return byte(sum % 10), true
	default:
		if cursor.sourceIndex < 0 {
			return 0, false
		}
		difference := int(cursor.source[cursor.sourceIndex]-'0') - cursor.carry
		cursor.sourceIndex--
		if cursor.delta != 0 {
			difference -= int(cursor.delta % 10)
			cursor.delta /= 10
		}
		if difference < 0 {
			difference += 10
			cursor.carry = 1
		} else {
			cursor.carry = 0
		}
		return byte(difference), true
	}
}

func magnitudeMetadata[S ~[]byte | ~string](
	source S,
	delta uint64,
	operation magnitudeOperation,
) (digits int, value uint64, valueOK bool) {
	cursor := newMagnitudeCursor(source, delta, operation)
	place := uint64(1)
	position := 0
	for {
		digit, ok := cursor.next()
		if !ok {
			break
		}
		if digit != 0 {
			digits = position + 1
		}
		if position < 19 {
			value += uint64(digit) * place
			if position < 18 {
				place *= 10
			}
		}
		position++
	}
	return digits, value, digits <= 19
}

func appendMagnitude[S ~[]byte | ~string](dst []byte, adjusted adjustedExponent[S]) []byte {
	switch adjusted.operation {
	case magnitudeCopy:
		return append(dst, adjusted.source...)
	case magnitudeAdd:
		if len(adjusted.source) > 19 {
			return appendWideAdd(dst, adjusted.source, adjusted.delta)
		}
	case magnitudeSubtract:
		if len(adjusted.source) > 20 {
			return appendWideSub(dst, adjusted.source, adjusted.delta)
		}
	}
	dst = slices.Grow(dst, adjusted.digits)
	start := len(dst)
	dst = dst[:start+adjusted.digits]
	cursor := newMagnitudeCursor(adjusted.source, adjusted.delta, adjusted.operation)
	for position := 0; ; position++ {
		digit, ok := cursor.next()
		if !ok {
			break
		}
		if position < adjusted.digits {
			dst[start+adjusted.digits-1-position] = '0' + digit
		}
	}
	return dst
}

func decimalDigitCount(v uint64) int {
	n := 1
	for v >= 10 {
		v /= 10
		n++
	}
	return n
}

func addWideMeta[S ~[]byte | ~string](source S, delta uint64) int {
	k := decimalDigitCount(delta)
	prefixEnd := len(source) - k
	rest := delta
	carry := 0
	for pos := k - 1; pos >= 0; pos-- {
		sum := int(source[prefixEnd+pos]-'0') + int(rest%10) + carry
		rest /= 10
		carry = sum / 10
	}
	if carry == 0 {
		return len(source)
	}
	p := prefixEnd - 1
	for p >= 0 && source[p] == '9' {
		p--
	}
	if p < 0 {
		return len(source) + 1
	}
	return len(source)
}

func subWideMeta[S ~[]byte | ~string](source S, delta uint64) int {
	k := decimalDigitCount(delta)
	prefixEnd := len(source) - k
	rest := delta
	borrow := 0
	for pos := k - 1; pos >= 0; pos-- {
		diff := int(source[prefixEnd+pos]-'0') - int(rest%10) - borrow
		rest /= 10
		if diff < 0 {
			borrow = 1
		} else {
			borrow = 0
		}
	}
	if borrow == 0 {
		return len(source)
	}
	p := prefixEnd - 1
	for p >= 0 && source[p] == '0' {
		p--
	}
	if p == 0 && source[0] == '1' {
		return len(source) - 1
	}
	return len(source)
}

func appendWideAdd[S ~[]byte | ~string](dst []byte, source S, delta uint64) []byte {
	var tail [20]byte
	k := decimalDigitCount(delta)
	prefixEnd := len(source) - k
	rest := delta
	carry := 0
	for pos := k - 1; pos >= 0; pos-- {
		sum := int(source[prefixEnd+pos]-'0') + int(rest%10) + carry
		rest /= 10
		tail[pos] = byte(sum%10) + '0'
		carry = sum / 10
	}
	if carry == 0 {
		dst = append(dst, source[:prefixEnd]...)
		return append(dst, tail[:k]...)
	}
	p := prefixEnd - 1
	for p >= 0 && source[p] == '9' {
		p--
	}
	if p >= 0 {
		dst = append(dst, source[:p]...)
		dst = append(dst, source[p]+1)
		dst = appendRepeatedByte(dst, '0', prefixEnd-p-1)
	} else {
		dst = append(dst, '1')
		dst = appendRepeatedByte(dst, '0', prefixEnd)
	}
	return append(dst, tail[:k]...)
}

func appendWideSub[S ~[]byte | ~string](dst []byte, source S, delta uint64) []byte {
	var tail [20]byte
	k := decimalDigitCount(delta)
	prefixEnd := len(source) - k
	rest := delta
	borrow := 0
	for pos := k - 1; pos >= 0; pos-- {
		diff := int(source[prefixEnd+pos]-'0') - int(rest%10) - borrow
		rest /= 10
		if diff < 0 {
			diff += 10
			borrow = 1
		} else {
			borrow = 0
		}
		tail[pos] = byte(diff) + '0'
	}
	if borrow == 0 {
		dst = append(dst, source[:prefixEnd]...)
		return append(dst, tail[:k]...)
	}
	p := prefixEnd - 1
	for p >= 0 && source[p] == '0' {
		p--
	}
	dst = append(dst, source[:p]...)
	if middle := source[p] - 1; p > 0 || middle != '0' {
		dst = append(dst, middle)
	}
	dst = appendRepeatedByte(dst, '9', prefixEnd-p-1)
	return append(dst, tail[:k]...)
}

func appendRepeatedByte(dst []byte, b byte, n int) []byte {
	if n <= 0 {
		return dst
	}
	dst = slices.Grow(dst, n)
	start := len(dst)
	dst = dst[:start+n]
	fill := dst[start:]
	for i := range fill {
		fill[i] = b
	}
	return dst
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
	out := dst[start : start+n+3]

	mask := byte(0)
	mask64 := uint64(0)
	if direction == Descending {
		mask = 0xff
		mask64 = ^uint64(0)
	}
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
		bad := (w0 | (w0 - 0x0101010101010101)) |
			(w1 | (w1 - 0x0101010101010101)) |
			(w2 | (w2 - 0x0101010101010101)) |
			(w3 | (w3 - 0x0101010101010101))
		if bad&0x8080808080808080 != 0 {
			break
		}
		binary.LittleEndian.PutUint64(ow[0:8], w0^mask64)
		binary.LittleEndian.PutUint64(ow[8:16], w1^mask64)
		binary.LittleEndian.PutUint64(ow[16:24], w2^mask64)
		binary.LittleEndian.PutUint64(ow[24:32], w3^mask64)
	}
	for ; i+8 <= n; i += 8 {
		w := binary.LittleEndian.Uint64(decoded[i : i+8])
		if (w|(w-0x0101010101010101))&0x8080808080808080 != 0 {
			goto slow
		}
		binary.LittleEndian.PutUint64(payload[i:i+8], w^mask64)
	}
	for ; i < n; i++ {
		b := decoded[i]
		if b == 0 || b >= 0x80 {
			goto slow
		}
		payload[i] = b ^ mask
	}
	out[1+n] = mask
	out[2+n] = mask
	return dst[:start+n+3], true

slow:
	if !utf8.Valid(decoded[i:]) {
		return dst[:start], false
	}
	dst = dst[:start+1+i]
	tailStart := len(dst)
	for rem := decoded[i:]; len(rem) > 0; {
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

// AppendStringString is identical to AppendString but reads decoded UTF-8 bytes
// directly from a string without allocating a temporary byte slice.
func AppendStringString(dst []byte, decoded string, direction Direction) ([]byte, bool) {
	if direction > Descending {
		return dst, false
	}
	n := len(decoded)
	start := len(dst)
	if cap(dst)-start < n+3 {
		dst = slices.Grow(dst, n+3)
	}
	out := dst[start : start+n+3]

	mask := byte(0)
	mask64 := uint64(0)
	if direction == Descending {
		mask = 0xff
		mask64 = ^uint64(0)
	}
	out[0] = tagString ^ mask
	payload := out[1 : 1+n]

	i := 0
	for ; i+32 <= n; i += 32 {
		w0 := uint64(decoded[i]) | uint64(decoded[i+1])<<8 | uint64(decoded[i+2])<<16 | uint64(decoded[i+3])<<24 |
			uint64(decoded[i+4])<<32 | uint64(decoded[i+5])<<40 | uint64(decoded[i+6])<<48 | uint64(decoded[i+7])<<56
		w1 := uint64(decoded[i+8]) | uint64(decoded[i+9])<<8 | uint64(decoded[i+10])<<16 | uint64(decoded[i+11])<<24 |
			uint64(decoded[i+12])<<32 | uint64(decoded[i+13])<<40 | uint64(decoded[i+14])<<48 | uint64(decoded[i+15])<<56
		w2 := uint64(decoded[i+16]) | uint64(decoded[i+17])<<8 | uint64(decoded[i+18])<<16 | uint64(decoded[i+19])<<24 |
			uint64(decoded[i+20])<<32 | uint64(decoded[i+21])<<40 | uint64(decoded[i+22])<<48 | uint64(decoded[i+23])<<56
		w3 := uint64(decoded[i+24]) | uint64(decoded[i+25])<<8 | uint64(decoded[i+26])<<16 | uint64(decoded[i+27])<<24 |
			uint64(decoded[i+28])<<32 | uint64(decoded[i+29])<<40 | uint64(decoded[i+30])<<48 | uint64(decoded[i+31])<<56
		bad := (w0 | (w0 - 0x0101010101010101)) |
			(w1 | (w1 - 0x0101010101010101)) |
			(w2 | (w2 - 0x0101010101010101)) |
			(w3 | (w3 - 0x0101010101010101))
		if bad&0x8080808080808080 != 0 {
			break
		}
		ow := payload[i : i+32 : i+32]
		binary.LittleEndian.PutUint64(ow[0:8], w0^mask64)
		binary.LittleEndian.PutUint64(ow[8:16], w1^mask64)
		binary.LittleEndian.PutUint64(ow[16:24], w2^mask64)
		binary.LittleEndian.PutUint64(ow[24:32], w3^mask64)
	}
	for ; i+8 <= n; i += 8 {
		w := uint64(decoded[i]) |
			uint64(decoded[i+1])<<8 |
			uint64(decoded[i+2])<<16 |
			uint64(decoded[i+3])<<24 |
			uint64(decoded[i+4])<<32 |
			uint64(decoded[i+5])<<40 |
			uint64(decoded[i+6])<<48 |
			uint64(decoded[i+7])<<56
		if (w|(w-0x0101010101010101))&0x8080808080808080 != 0 {
			goto slow
		}
		binary.LittleEndian.PutUint64(payload[i:i+8], w^mask64)
	}
	for ; i < n; i++ {
		b := decoded[i]
		if b == 0 || b >= 0x80 {
			goto slow
		}
		payload[i] = b ^ mask
	}
	out[1+n] = mask
	out[2+n] = mask
	return dst[:start+n+3], true

slow:
	if !utf8.ValidString(decoded[i:]) {
		return dst[:start], false
	}
	dst = dst[:start+1+i]
	tailStart := len(dst)
	for rem := decoded[i:]; len(rem) > 0; {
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
	for ; i+32 <= n; i += 32 {
		sw := decoded[i : i+32 : i+32]
		w0 := binary.LittleEndian.Uint64(sw[0:8])
		w1 := binary.LittleEndian.Uint64(sw[8:16])
		w2 := binary.LittleEndian.Uint64(sw[16:24])
		w3 := binary.LittleEndian.Uint64(sw[24:32])
		bad := (w0 | (w0 - 0x0101010101010101)) |
			(w1 | (w1 - 0x0101010101010101)) |
			(w2 | (w2 - 0x0101010101010101)) |
			(w3 | (w3 - 0x0101010101010101))
		if bad&0x8080808080808080 != 0 {
			break
		}
	}
	for ; i+8 <= n; i += 8 {
		w := binary.LittleEndian.Uint64(decoded[i : i+8])
		if (w|(w-0x0101010101010101))&0x8080808080808080 != 0 {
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
	mask := byte(0)
	if direction == Descending {
		mask = 0xff
	}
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
			if cap(dst)-len(dst) >= end-i {
				pos := len(dst)
				outBuf := dst[pos : pos+(end-i)]
				k := 0
				for ; i+8 <= end; i += 8 {
					w := binary.LittleEndian.Uint64(raw[i : i+8])
					xq := w ^ 0x2222222222222222
					xb := w ^ 0x5c5c5c5c5c5c5c5c
					bad := ((w - 0x2020202020202020) | w |
						((xq - 0x0101010101010101) &^ xq) |
						((xb - 0x0101010101010101) &^ xb)) & 0x8080808080808080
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
					xq := w ^ 0x2222222222222222
					xb := w ^ 0x5c5c5c5c5c5c5c5c
					bad := ((w - 0x2020202020202020) | w |
						((xq - 0x0101010101010101) &^ xq) |
						((xb - 0x0101010101010101) &^ xb)) & 0x8080808080808080
					if bad != 0 {
						i += bits.TrailingZeros64(bad) >> 3
						goto scanEmitDone
					}
				}
				for i < end {
					b := raw[i]
					if b < 0x20 || b >= 0x80 || b == '"' || b == '\\' {
						break
					}
					i++
				}
			scanEmitDone:
				if i > runStart {
					encodedBytes += i - runStart
					if mask == 0 {
						dst = append(dst, raw[runStart:i]...)
					} else {
						pos := len(dst)
						dst = append(dst, raw[runStart:i]...)
						invert(dst[pos:])
					}
					if i == end {
						break
					}
				}
			}
		} else {
			for ; i+8 <= end; i += 8 {
				w := binary.LittleEndian.Uint64(raw[i : i+8])
				xq := w ^ 0x2222222222222222
				xb := w ^ 0x5c5c5c5c5c5c5c5c
				bad := ((w - 0x2020202020202020) | w |
					((xq - 0x0101010101010101) &^ xq) |
					((xb - 0x0101010101010101) &^ xb)) & 0x8080808080808080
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
			if r == 0 {
				encodedBytes += 2
				if emit {
					dst = append(dst, 0^mask, 0xff^mask)
				}
			} else if r < utf8.RuneSelf {
				encodedBytes++
				if emit {
					dst = append(dst, byte(r)^mask)
				}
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

func appendStringByte(dst []byte, b byte) []byte {
	if b == 0 {
		return append(dst, 0, 0xff)
	}
	return append(dst, b)
}

func invert(value []byte) {
	i := 0
	for ; i+8 <= len(value); i += 8 {
		w := binary.LittleEndian.Uint64(value[i : i+8])
		binary.LittleEndian.PutUint64(value[i:i+8], ^w)
	}
	for ; i < len(value); i++ {
		value[i] = ^value[i]
	}
}

// numberParts validates RFC 8259 JSON number syntax and returns normalized
// decimal geometry in a single pass without materializing a digit buffer.
// first and last address the combined integer+fraction sequence; first < 0
// denotes zero.
func numberParts[S ~[]byte | ~string](number S) (
	negative bool,
	integerDigits, first, last int,
	exponent decimalExponent[S],
	ok bool,
) {
	n := len(number)
	if n == 0 {
		return false, 0, 0, 0, decimalExponent[S]{}, false
	}
	i := 0
	if number[0] == '-' {
		negative = true
		i = 1
		if i == n {
			return false, 0, 0, 0, decimalExponent[S]{}, false
		}
	}
	integerStart := i
	first, last = -1, -1
	digitIndex := 0
	c0 := number[i]
	if c0 == '0' {
		i++
		digitIndex = 1
		if i < n && uint(number[i]-'0') <= 9 {
			return false, 0, 0, 0, decimalExponent[S]{}, false
		}
	} else if uint(c0-'1') <= 8 {
		first = 0
		last = 0
		i++
		digitIndex = 1
		for i < n {
			c := number[i]
			if uint(c-'0') > 9 {
				break
			}
			if c != '0' {
				last = digitIndex
			}
			digitIndex++
			i++
		}
	} else {
		return false, 0, 0, 0, decimalExponent[S]{}, false
	}
	integerDigits = i - integerStart
	if i < n && number[i] == '.' {
		i++
		fracStart := i
		for i < n {
			c := number[i]
			if uint(c-'0') > 9 {
				break
			}
			if c != '0' {
				if first < 0 {
					first = digitIndex
				}
				last = digitIndex
			}
			digitIndex++
			i++
		}
		if i == fracStart {
			return false, 0, 0, 0, decimalExponent[S]{}, false
		}
	}
	if i == n {
		return negative, integerDigits, first, last, decimalExponent[S]{}, true
	}
	if number[i] != 'e' && number[i] != 'E' {
		return false, 0, 0, 0, decimalExponent[S]{}, false
	}
	i++ // e/E
	if i < n && (number[i] == '+' || number[i] == '-') {
		exponent.negative = number[i] == '-'
		i++
	}
	expStart := i
	for i < n && number[i] == '0' {
		i++
	}
	sigStart := i
	for i < n && uint(number[i]-'0') <= 9 {
		i++
	}
	if i == expStart || i != n {
		return false, 0, 0, 0, decimalExponent[S]{}, false
	}
	if sigStart < i {
		exponent.digits = number[sigStart:i]
	} else {
		exponent.negative = false
	}
	return negative, integerDigits, first, last, exponent, true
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
