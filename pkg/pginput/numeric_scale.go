package pginput

import "math"

// NumericScale is the display scale (dscale) PostgreSQL gives a numeric
// input, read from an exact JSON number spelling: its fraction digits less
// its exponent, never negative. 1.50 has scale 2, 15e-1 scale 1 and 1e3
// scale 0. A scale past int32 saturates; such a value
// could not be held under any aggregate budget anyway.
func NumericScale(raw []byte) int32 {
	i := 0
	if i < len(raw) && raw[i] == '-' {
		i++
	}
	for i < len(raw) && raw[i] >= '0' && raw[i] <= '9' {
		i++
	}
	frac := int64(0)
	if i < len(raw) && raw[i] == '.' {
		i++
		for i < len(raw) && raw[i] >= '0' && raw[i] <= '9' {
			frac++
			i++
		}
	}
	if i >= len(raw) || raw[i] != 'e' && raw[i] != 'E' {
		return int32(min(frac, math.MaxInt32))
	}
	i++
	neg := false
	if i < len(raw) && (raw[i] == '+' || raw[i] == '-') {
		neg = raw[i] == '-'
		i++
	}
	for i < len(raw) && raw[i] == '0' {
		i++
	}
	if len(raw)-i > 10 {
		if neg {
			return math.MaxInt32
		}
		return 0
	}
	exp := int64(0)
	for ; i < len(raw); i++ {
		exp = exp*10 + int64(raw[i]-'0')
	}
	if neg {
		return int32(min(frac+exp, math.MaxInt32))
	}
	return int32(max(frac-exp, 0))
}
