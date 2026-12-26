package pginput

import (
	"math"
	"strconv"
)

// AppendFloat8 appends float8out's spelling of v: the shortest digits that
// read back as v, positional for exponents from -4 to 14.
func AppendFloat8(dst []byte, v float64) []byte {
	switch abs := math.Abs(v); {
	case v != v:
		return append(dst, "NaN"...)
	case abs > math.MaxFloat64:
		if v < 0 {
			dst = append(dst, '-')
		}
		return append(dst, "Infinity"...)
	case abs >= 1e-4 && abs < 1e15 || abs == 0:
		return strconv.AppendFloat(dst, v, 'f', -1, 64)
	default:
		return strconv.AppendFloat(dst, v, 'e', -1, 64)
	}
}

// IsPlainFloat8 reports whether the JSON number src is certainly spelled as
// AppendFloat8 spells it: at most 15 digits, no exponent, no trailing zero
// after the point, and not a small fraction.
func IsPlainFloat8(src []byte) bool {
	if len(src) != 0 && src[0] == '-' {
		src = src[1:]
		if string(src) == "0" {
			return false
		}
	}
	if len(src) == 0 || len(src) > 16 {
		return false
	}
	point := -1
	for i, c := range src {
		if c == '.' {
			point = i
		} else if c < '0' || c > '9' {
			return false
		}
	}
	if point < 0 {
		return len(src) <= 15
	}
	if src[len(src)-1] == '0' {
		return false
	}
	return src[0] != '0' || src[point+1] != '0'
}
