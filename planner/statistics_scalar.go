package planner

import (
	"bytes"
	"errors"
	"fmt"
	"math/big"
	"strconv"
	"strings"
	"unicode/utf8"

	vibejson "github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/x/byteview"
	"github.com/thesyncim/vibejson/x/jsoncmp"
)

// CanonicalScalarJSON is the string compatibility boundary for
// [AppendCanonicalScalarJSON]. New request paths should retain byte ownership
// and call the append form directly.
func CanonicalScalarJSON(value string) (string, error) {
	var buf [64]byte
	encoded, err := AppendCanonicalScalarJSON(buf[:0], byteview.Bytes(value))
	if err != nil {
		return "", err
	}
	if len(encoded) == len(value) && string(encoded) == value {
		return value, nil
	}
	return string(encoded), nil
}

// AppendCanonicalScalarJSON validates one JSON scalar and appends its stable
// spelling to dst. Equal numbers share one normalized scientific spelling and
// strings are decoded and re-escaped directly from vibejson's validated byte
// stream, without an intermediate Go string.
func AppendCanonicalScalarJSON(dst, value []byte) ([]byte, error) {
	value = trimJSONSpaceBytes(value)
	if len(value) == 0 {
		return dst, errors.New("value is empty JSON")
	}
	switch value[0] {
	case 'n':
		if !bytes.Equal(value, []byte("null")) {
			return dst, errors.New("value is not JSON null")
		}
		return append(dst, "null"...), nil
	case 't', 'f':
		if !bytes.Equal(value, []byte("true")) && !bytes.Equal(value, []byte("false")) {
			return dst, errors.New("value is not a JSON boolean")
		}
		return append(dst, value...), nil
	case '"':
		if !vibejson.Valid(value) || len(value) < 2 || value[len(value)-1] != '"' {
			return dst, errors.New("value is not a JSON string")
		}
		return appendCanonicalStatisticJSONString(dst, value[1:len(value)-1]), nil
	case '-', '0', '1', '2', '3', '4', '5', '6', '7', '8', '9':
		return AppendCanonicalStatisticNumber(dst, value)
	default:
		return dst, errors.New("value is not a scalar")
	}
}

// CanonicalStatisticString returns the canonical JSON spelling of one raw
// UTF-8 string without reparsing an intermediate quoted representation.
func CanonicalStatisticString(value string) (string, error) {
	var buf [64]byte
	encoded, err := AppendCanonicalStatisticStringBytes(buf[:0], byteview.Bytes(value))
	if err != nil {
		return "", err
	}
	return string(encoded), nil
}

// AppendCanonicalStatisticString appends the canonical JSON spelling of raw to
// dst. Callers with request-local scratch can perform a skew lookup without a
// transient heap string.
func AppendCanonicalStatisticString(dst []byte, value string) ([]byte, error) {
	return AppendCanonicalStatisticStringBytes(dst, byteview.Bytes(value))
}

// AppendCanonicalStatisticStringBytes appends the canonical JSON spelling of
// raw UTF-8 bytes to dst. The source is borrowed and never retained.
func AppendCanonicalStatisticStringBytes(dst, value []byte) ([]byte, error) {
	if !utf8.Valid(value) {
		return dst, errors.New("string is invalid UTF-8")
	}
	dst = append(dst, '"')
	for index := 0; index < len(value); index++ {
		char := value[index]
		if char == 0xe2 && index+2 < len(value) && value[index+1] == 0x80 &&
			(value[index+2] == 0xa8 || value[index+2] == 0xa9) {
			dst = appendCanonicalStatisticLineSeparator(dst, value[index+2])
			index += 2
			continue
		}
		dst = appendCanonicalStatisticByte(dst, char)
	}
	return append(dst, '"'), nil
}

func appendCanonicalStatisticJSONString(dst, interior []byte) []byte {
	dst = append(dst, '"')
	iterator := jsoncmp.StringByteIter{Raw: interior}
	for {
		char, ok := iterator.Next()
		if !ok {
			break
		}
		if char == 0xe2 {
			second, _ := iterator.Next()
			third, _ := iterator.Next()
			if second == 0x80 && (third == 0xa8 || third == 0xa9) {
				dst = appendCanonicalStatisticLineSeparator(dst, third)
			} else {
				dst = append(dst, char, second, third)
			}
			continue
		}
		dst = appendCanonicalStatisticByte(dst, char)
	}
	return append(dst, '"')
}

func appendCanonicalStatisticByte(dst []byte, char byte) []byte {
	if char >= utf8.RuneSelf {
		return append(dst, char)
	}
	const hex = "0123456789abcdef"
	switch char {
	case '\\', '"':
		return append(dst, '\\', char)
	case '\b':
		return append(dst, '\\', 'b')
	case '\f':
		return append(dst, '\\', 'f')
	case '\n':
		return append(dst, '\\', 'n')
	case '\r':
		return append(dst, '\\', 'r')
	case '\t':
		return append(dst, '\\', 't')
	case '<', '>', '&':
		return append(dst, '\\', 'u', '0', '0', hex[char>>4], hex[char&0xf])
	default:
		if char < 0x20 {
			return append(dst, '\\', 'u', '0', '0', hex[char>>4], hex[char&0xf])
		}
		return append(dst, char)
	}
}

func appendCanonicalStatisticLineSeparator(dst []byte, tail byte) []byte {
	return append(dst, '\\', 'u', '2', '0', '2', "89"[tail-0xa8])
}

// CanonicalStatisticNumber validates and canonicalizes one JSON number. It is
// the direct path for already typed routing numbers and avoids interface-based
// generic JSON decoding.
func CanonicalStatisticNumber(value string) (string, error) {
	var buf [64]byte
	encoded, err := AppendCanonicalStatisticNumber(buf[:0], byteview.Bytes(value))
	if err != nil {
		return "", err
	}
	if len(encoded) == len(value) && string(encoded) == value {
		return value, nil
	}
	return string(encoded), nil
}

// AppendCanonicalStatisticNumber validates one unpadded JSON number and
// appends its normalized scientific spelling. It scans borrowed bytes and uses
// math/big only for the unbounded decimal exponent; no intermediate strings or
// mantissa buffers are constructed.
func AppendCanonicalStatisticNumber(dst, value []byte) ([]byte, error) {
	if err := validateJSONNumberBytes(value); err != nil {
		return dst, err
	}
	negative := value[0] == '-'
	mantissaStart := 0
	if negative {
		mantissaStart = 1
	}
	exponentAt := len(value)
	pointAt := -1
	for index := mantissaStart; index < len(value); index++ {
		switch value[index] {
		case '.':
			pointAt = index
		case 'e', 'E':
			exponentAt = index
			index = len(value)
		}
	}

	first, last := -1, -1
	for index := mantissaStart; index < exponentAt; index++ {
		if value[index] != '.' && value[index] != '0' {
			first = index
			break
		}
	}
	if first < 0 {
		return append(dst, '0'), nil
	}
	for index := exponentAt - 1; index >= first; index-- {
		if value[index] != '.' && value[index] != '0' {
			last = index
			break
		}
	}

	fractionDigits := int64(0)
	if pointAt >= 0 {
		fractionDigits = int64(exponentAt - pointAt - 1)
	}
	trailingZeros := int64(0)
	for index := last + 1; index < exponentAt; index++ {
		if value[index] == '0' {
			trailingZeros++
		}
	}
	significantDigits := int64(0)
	for index := first; index <= last; index++ {
		if value[index] != '.' {
			significantDigits++
		}
	}

	adjustment := -fractionDigits + trailingZeros + significantDigits - 1
	expBytes := value[exponentAt:]
	if exponentAt < len(value) {
		expBytes = value[exponentAt+1:]
	}
	var expInt int64
	fastExp := len(value) < (1 << 30)
	if fastExp && exponentAt < len(value) {
		negExp := false
		i := 0
		if expBytes[0] == '-' {
			negExp = true
			i = 1
		} else if expBytes[0] == '+' {
			i = 1
		}
		if len(expBytes)-i > 17 {
			fastExp = false
		} else {
			var mag int64
			for ; i < len(expBytes); i++ {
				mag = mag*10 + int64(expBytes[i]-'0')
			}
			if negExp {
				expInt = -mag
			} else {
				expInt = mag
			}
		}
	}
	if fastExp {
		expTotal := expInt + adjustment
		if negative {
			dst = append(dst, '-')
		}
		dst = append(dst, value[first])
		if significantDigits > 1 {
			dst = append(dst, '.')
			for index := first + 1; index <= last; index++ {
				if value[index] != '.' {
					dst = append(dst, value[index])
				}
			}
		}
		if expTotal != 0 {
			dst = append(dst, 'e')
			dst = strconv.AppendInt(dst, expTotal, 10)
		}
		return dst, nil
	}

	var exponent big.Int
	if exponentAt < len(value) {
		if _, ok := exponent.SetString(byteview.String(expBytes), 10); !ok {
			return dst, errors.New("number has an invalid exponent")
		}
	}
	var adjustmentInteger big.Int
	adjustmentInteger.SetInt64(adjustment)
	exponent.Add(&exponent, &adjustmentInteger)

	if negative {
		dst = append(dst, '-')
	}
	dst = append(dst, value[first])
	if significantDigits > 1 {
		dst = append(dst, '.')
		for index := first + 1; index <= last; index++ {
			if value[index] != '.' {
				dst = append(dst, value[index])
			}
		}
	}
	if exponent.Sign() != 0 {
		dst = append(dst, 'e')
		dst = exponent.Append(dst, 10)
	}
	return dst, nil
}

func trimJSONSpaceBytes(value []byte) []byte {
	start, end := 0, len(value)
	for start < end && isJSONSpace(value[start]) {
		start++
	}
	for end > start && isJSONSpace(value[end-1]) {
		end--
	}
	return value[start:end]
}

func isJSONSpace(value byte) bool {
	return value == ' ' || value == '\t' || value == '\r' || value == '\n'
}

func validateJSONNumberBytes(value []byte) error {
	if len(value) == 0 {
		return errors.New("number is empty")
	}
	index := 0
	if value[index] == '-' {
		index++
		if index == len(value) {
			return errors.New("number has no integer digits")
		}
	}
	if value[index] == '0' {
		index++
		if index < len(value) && value[index] >= '0' && value[index] <= '9' {
			return errors.New("number has a leading zero")
		}
	} else {
		if value[index] < '1' || value[index] > '9' {
			return errors.New("number has an invalid integer part")
		}
		for index < len(value) && value[index] >= '0' && value[index] <= '9' {
			index++
		}
	}
	if index < len(value) && value[index] == '.' {
		index++
		start := index
		for index < len(value) && value[index] >= '0' && value[index] <= '9' {
			index++
		}
		if index == start {
			return errors.New("number has no fractional digits")
		}
	}
	if index < len(value) && (value[index] == 'e' || value[index] == 'E') {
		index++
		if index < len(value) && (value[index] == '+' || value[index] == '-') {
			index++
		}
		start := index
		for index < len(value) && value[index] >= '0' && value[index] <= '9' {
			index++
		}
		if index == start {
			return errors.New("number has no exponent digits")
		}
	}
	if index != len(value) {
		return errors.New("number has trailing syntax")
	}
	return nil
}

type canonicalStatisticNumber struct {
	negative    bool
	coefficient string
	digitCount  int
	dot         int
	exponent    string
}

func parseCanonicalStatisticNumber(value string) (canonicalStatisticNumber, error) {
	result := canonicalStatisticNumber{}
	if len(value) != 0 && value[0] == '-' {
		result.negative = true
		value = value[1:]
	}
	result.exponent = "0"
	if index := strings.IndexByte(value, 'e'); index >= 0 {
		result.exponent = value[index+1:]
		value = value[:index]
	}
	if err := validateCanonicalInteger(result.exponent); err != nil {
		return canonicalStatisticNumber{}, fmt.Errorf("canonical number exponent: %w", err)
	}
	result.coefficient = value
	result.dot = strings.IndexByte(value, '.')
	result.digitCount = len(value)
	if result.dot >= 0 {
		result.digitCount--
		if result.dot != 1 || len(value) < 3 {
			return canonicalStatisticNumber{}, errors.New("canonical number has an invalid decimal point")
		}
	}
	if result.digitCount == 0 {
		return canonicalStatisticNumber{}, errors.New("canonical number has no digits")
	}
	for index, digit := range value {
		if index == result.dot {
			continue
		}
		if digit < '0' || digit > '9' {
			return canonicalStatisticNumber{}, errors.New("canonical number has a non-digit coefficient")
		}
	}
	if result.digitCount > 1 && (value[0] == '0' || value[len(value)-1] == '0') {
		return canonicalStatisticNumber{}, errors.New("canonical number has a non-normalized coefficient")
	}
	if result.digitCount == 1 && value[0] == '0' {
		result.negative = false
	}
	return result, nil
}

func validateCanonicalInteger(value string) error {
	if value == "" {
		return errors.New("integer is empty")
	}
	start := 0
	if value[0] == '-' {
		start = 1
		if start == len(value) {
			return errors.New("integer has no digits")
		}
	}
	if len(value)-start > 1 && value[start] == '0' {
		return errors.New("integer has a leading zero")
	}
	for index := start; index < len(value); index++ {
		if value[index] < '0' || value[index] > '9' {
			return errors.New("integer has a non-digit")
		}
	}
	return nil
}

func (n canonicalStatisticNumber) digit(index int) byte {
	if n.dot >= 0 && index >= n.dot {
		index++
	}
	return n.coefficient[index]
}

// CompareCanonicalScalarJSON compares two outputs of [CanonicalScalarJSON]
// under null < bool < number < string. Exact number comparison is proportional
// to the spelling length and never expands a decimal exponent.
func CompareCanonicalScalarJSON(left, right string) (int, error) {
	leftKind, err := canonicalStatisticKind(left)
	if err != nil {
		return 0, err
	}
	rightKind, err := canonicalStatisticKind(right)
	if err != nil {
		return 0, err
	}
	if leftKind != rightKind {
		if leftKind < rightKind {
			return -1, nil
		}
		return 1, nil
	}
	switch leftKind {
	case ckStatisticNull:
		return 0, nil
	case ckStatisticBool:
		return strings.Compare(left, right), nil
	case ckStatisticNumber:
		return compareCanonicalStatisticNumbers(left, right)
	case ckStatisticString:
		return compareCanonicalStatisticStrings(left, right)
	default:
		return 0, errors.New("unknown canonical statistic scalar kind")
	}
}

type canonicalStringCursor struct {
	value string
	index int
}

func compareCanonicalStatisticStrings(left, right string) (int, error) {
	if len(left) < 2 || left[0] != '"' || left[len(left)-1] != '"' ||
		len(right) < 2 || right[0] != '"' || right[len(right)-1] != '"' {
		return 0, errors.New("canonical string is not quoted")
	}
	a := canonicalStringCursor{value: left, index: 1}
	b := canonicalStringCursor{value: right, index: 1}
	for {
		leftRune, leftOK, err := a.next()
		if err != nil {
			return 0, err
		}
		rightRune, rightOK, err := b.next()
		if err != nil {
			return 0, err
		}
		if !leftOK || !rightOK {
			if leftOK {
				return 1, nil
			}
			if rightOK {
				return -1, nil
			}
			return 0, nil
		}
		if leftRune < rightRune {
			return -1, nil
		}
		if leftRune > rightRune {
			return 1, nil
		}
	}
}

func (c *canonicalStringCursor) next() (rune, bool, error) {
	end := len(c.value) - 1
	if c.index >= end {
		return 0, false, nil
	}
	char := c.value[c.index]
	if char != '\\' {
		if char < 0x20 || char == '"' {
			return 0, false, errors.New("canonical string contains an unescaped character")
		}
		runeValue, width := utf8.DecodeRuneInString(c.value[c.index:end])
		if runeValue == utf8.RuneError && width == 1 {
			return 0, false, errors.New("canonical string contains invalid UTF-8")
		}
		c.index += width
		return runeValue, true, nil
	}
	if c.index+1 >= end {
		return 0, false, errors.New("canonical string has a truncated escape")
	}
	escape := c.value[c.index+1]
	c.index += 2
	switch escape {
	case '"', '\\', '/':
		return rune(escape), true, nil
	case 'b':
		return '\b', true, nil
	case 'f':
		return '\f', true, nil
	case 'n':
		return '\n', true, nil
	case 'r':
		return '\r', true, nil
	case 't':
		return '\t', true, nil
	case 'u':
		if c.index+4 > end {
			return 0, false, errors.New("canonical string has a truncated Unicode escape")
		}
		var runeValue rune
		for offset := 0; offset < 4; offset++ {
			nibble, ok := hexNibble(c.value[c.index+offset])
			if !ok {
				return 0, false, errors.New("canonical string has an invalid Unicode escape")
			}
			runeValue = runeValue<<4 | rune(nibble)
		}
		c.index += 4
		if runeValue >= 0xd800 && runeValue <= 0xdfff {
			return 0, false, errors.New("canonical string contains a surrogate escape")
		}
		return runeValue, true, nil
	default:
		return 0, false, errors.New("canonical string has an invalid escape")
	}
}

func hexNibble(value byte) (byte, bool) {
	switch {
	case value >= '0' && value <= '9':
		return value - '0', true
	case value >= 'a' && value <= 'f':
		return value - 'a' + 10, true
	case value >= 'A' && value <= 'F':
		return value - 'A' + 10, true
	default:
		return 0, false
	}
}

const (
	ckStatisticNull = iota
	ckStatisticBool
	ckStatisticNumber
	ckStatisticString
)

func canonicalStatisticKind(value string) (int, error) {
	switch {
	case value == "null":
		return ckStatisticNull, nil
	case value == "false" || value == "true":
		return ckStatisticBool, nil
	case len(value) != 0 && value[0] == '"':
		return ckStatisticString, nil
	case len(value) != 0:
		return ckStatisticNumber, nil
	default:
		return 0, errors.New("empty canonical statistic scalar")
	}
}

func compareCanonicalStatisticNumbers(left, right string) (int, error) {
	a, err := parseCanonicalStatisticNumber(left)
	if err != nil {
		return 0, err
	}
	b, err := parseCanonicalStatisticNumber(right)
	if err != nil {
		return 0, err
	}
	aZero := a.digitCount == 1 && a.coefficient[0] == '0'
	bZero := b.digitCount == 1 && b.coefficient[0] == '0'
	if aZero || bZero {
		if aZero && bZero {
			return 0, nil
		}
		if aZero {
			if b.negative {
				return 1, nil
			}
			return -1, nil
		}
		if a.negative {
			return -1, nil
		}
		return 1, nil
	}
	if a.negative != b.negative {
		if a.negative {
			return -1, nil
		}
		return 1, nil
	}
	comparison := compareCanonicalInteger(a.exponent, b.exponent)
	if comparison == 0 {
		width := max(a.digitCount, b.digitCount)
		for i := 0; i < width; i++ {
			leftDigit, rightDigit := byte('0'), byte('0')
			if i < a.digitCount {
				leftDigit = a.digit(i)
			}
			if i < b.digitCount {
				rightDigit = b.digit(i)
			}
			if leftDigit < rightDigit {
				comparison = -1
				break
			}
			if leftDigit > rightDigit {
				comparison = 1
				break
			}
		}
	}
	if a.negative {
		comparison = -comparison
	}
	return comparison, nil
}

func compareCanonicalInteger(left, right string) int {
	leftNegative := left[0] == '-'
	rightNegative := right[0] == '-'
	if leftNegative != rightNegative {
		if leftNegative {
			return -1
		}
		return 1
	}
	leftDigits, rightDigits := left, right
	if leftNegative {
		leftDigits, rightDigits = left[1:], right[1:]
	}
	comparison := 0
	if len(leftDigits) < len(rightDigits) {
		comparison = -1
	} else if len(leftDigits) > len(rightDigits) {
		comparison = 1
	} else {
		comparison = strings.Compare(leftDigits, rightDigits)
	}
	if leftNegative {
		return -comparison
	}
	return comparison
}

// CanonicalNumberFitsDecimalBytes reports whether materializing canonical as
// a plain finite decimal is conservatively bounded by maxBytes. It rejects a
// huge positive or negative exponent using only exponent-sized arithmetic.
func CanonicalNumberFitsDecimalBytes(canonical string, maxBytes uint64) bool {
	if maxBytes == 0 {
		return true
	}
	number, err := parseCanonicalStatisticNumber(canonical)
	if err != nil {
		return false
	}
	digits := big.NewInt(int64(number.digitCount))
	var exponent big.Int
	if _, ok := exponent.SetString(number.exponent, 10); !ok {
		return false
	}
	var needed big.Int
	if exponent.Sign() >= 0 {
		digitsMinusOne := new(big.Int).Sub(new(big.Int).Set(digits), big.NewInt(1))
		if exponent.Cmp(digitsMinusOne) >= 0 {
			needed.Add(&exponent, big.NewInt(1))
		} else {
			needed.Add(digits, big.NewInt(1)) // decimal point inside the coefficient
		}
	} else {
		needed.Neg(&exponent)
		needed.Add(&needed, digits)
		needed.Add(&needed, big.NewInt(1)) // leading "0."
	}
	if number.negative {
		needed.Add(&needed, big.NewInt(1))
	}
	return needed.Cmp(new(big.Int).SetUint64(maxBytes)) <= 0
}
