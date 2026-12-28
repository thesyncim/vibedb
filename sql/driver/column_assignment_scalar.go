package driver

import (
	"math"
	"strconv"
)

// canonicalComputedInteger converts an exact JSON number whose mathematical
// value is integral into the exponent-free spelling required by INTEGER schema
// fields. The scalar runtime deliberately emits normalized scientific notation
// (for example 12 as 1.2e1); SELECT keeps that representation, while assignment
// materialization applies the target document's JSON integer boundary. Growth
// is capped before allocation so an attacker-sized exponent cannot bypass the
// document limit.
func canonicalComputedInteger(value []byte, maxBytes int) ([]byte, bool) {
	return canonicalComputedIntegerInto(nil, value, maxBytes)
}

func canonicalComputedIntegerInto(dst, value []byte, maxBytes int) ([]byte, bool) {
	if len(value) == 0 || maxBytes <= 0 {
		return nil, false
	}
	index := 0
	negative := false
	if value[index] == '-' {
		negative = true
		index++
		if index == len(value) {
			return nil, false
		}
	}
	integerStart := index
	for index < len(value) && value[index] >= '0' && value[index] <= '9' {
		index++
	}
	integerEnd := index
	if integerEnd == integerStart {
		return nil, false
	}
	fractionStart, fractionEnd := index, index
	if index < len(value) && value[index] == '.' {
		index++
		fractionStart = index
		for index < len(value) && value[index] >= '0' && value[index] <= '9' {
			index++
		}
		fractionEnd = index
		if fractionEnd == fractionStart {
			return nil, false
		}
	}
	exponent := int64(0)
	if index < len(value) && (value[index] == 'e' || value[index] == 'E') {
		index++
		start := index
		if index < len(value) && (value[index] == '+' || value[index] == '-') {
			index++
		}
		digits := index
		for index < len(value) && value[index] >= '0' && value[index] <= '9' {
			index++
		}
		if digits == index {
			return nil, false
		}
		parsed, err := strconv.ParseInt(string(value[start:index]), 10, 64)
		if err != nil {
			return nil, false
		}
		exponent = parsed
	}
	if index != len(value) {
		return nil, false
	}
	fractionDigits := fractionEnd - fractionStart
	if exponent < math.MinInt64+int64(fractionDigits) {
		return nil, false
	}
	scale := exponent - int64(fractionDigits)
	totalDigits := integerEnd - integerStart + fractionDigits
	digitAt := func(ordinal int) byte {
		integerDigits := integerEnd - integerStart
		if ordinal < integerDigits {
			return value[integerStart+ordinal]
		}
		return value[fractionStart+ordinal-integerDigits]
	}
	nonzero := false
	for ordinal := 0; ordinal < totalDigits; ordinal++ {
		if digitAt(ordinal) != '0' {
			nonzero = true
			break
		}
	}
	if !nonzero {
		return append(dst, '0'), true
	}
	outputDigits := totalDigits
	zeros := int64(0)
	if scale < 0 {
		if scale == math.MinInt64 {
			return nil, false
		}
		remove := -scale
		if remove >= int64(totalDigits) {
			return nil, false
		}
		outputDigits -= int(remove)
		for ordinal := outputDigits; ordinal < totalDigits; ordinal++ {
			if digitAt(ordinal) != '0' {
				return nil, false
			}
		}
	} else {
		zeros = scale
	}
	first := 0
	for first < outputDigits && digitAt(first) == '0' {
		first++
	}
	if first == outputDigits {
		return append(dst, '0'), true
	}
	width := int64(outputDigits-first) + zeros
	if negative {
		width++
	}
	if width <= 0 || width > int64(maxBytes) || width > int64(^uint(0)>>1) {
		return nil, false
	}
	integer := dst
	if cap(integer) < int(width) {
		integer = make([]byte, 0, int(width))
	}
	if negative {
		integer = append(integer, '-')
	}
	for ordinal := first; ordinal < outputDigits; ordinal++ {
		integer = append(integer, digitAt(ordinal))
	}
	for ; zeros > 0; zeros-- {
		integer = append(integer, '0')
	}
	return integer, true
}
