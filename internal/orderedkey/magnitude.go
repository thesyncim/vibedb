package orderedkey

import (
	"slices"
)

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
