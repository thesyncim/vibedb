// Package orderedkey encodes typed JSON scalars so ordinary byte comparison is
// semantic query order. It is the shared storage primitive for ordered
// secondary indexes; readable query syntax and transport framing deliberately
// live elsewhere.
package orderedkey

import (
	"encoding/binary"
	"math"
	"slices"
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

// AppendNull appends one prefix-free null component.
func AppendNull(dst []byte, direction Direction) ([]byte, bool) {
	if direction > Descending {
		return dst, false
	}
	return append(dst, tagNull^-byte(direction)), true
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
	return append(dst, tag^-byte(direction)), true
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
