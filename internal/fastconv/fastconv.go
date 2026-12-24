// Package fastconv provides shared, zero-unsafe, zero-allocation numeric,
// calendar, and SWAR byte-scanning helpers.
package fastconv

import "math"

// DigitPairs holds ASCII digit pairs "00".."99" in an L1-friendly fixed array
// for two-digits-at-a-time integer and timestamp formatting.
var DigitPairs = [200]byte{
	'0', '0', '0', '1', '0', '2', '0', '3', '0', '4', '0', '5', '0', '6', '0', '7', '0', '8', '0', '9',
	'1', '0', '1', '1', '1', '2', '1', '3', '1', '4', '1', '5', '1', '6', '1', '7', '1', '8', '1', '9',
	'2', '0', '2', '1', '2', '2', '2', '3', '2', '4', '2', '5', '2', '6', '2', '7', '2', '8', '2', '9',
	'3', '0', '3', '1', '3', '2', '3', '3', '3', '4', '3', '5', '3', '6', '3', '7', '3', '8', '3', '9',
	'4', '0', '4', '1', '4', '2', '4', '3', '4', '4', '4', '5', '4', '6', '4', '7', '4', '8', '4', '9',
	'5', '0', '5', '1', '5', '2', '5', '3', '5', '4', '5', '5', '5', '6', '5', '7', '5', '8', '5', '9',
	'6', '0', '6', '1', '6', '2', '6', '3', '6', '4', '6', '5', '6', '6', '6', '7', '6', '8', '6', '9',
	'7', '0', '7', '1', '7', '2', '7', '3', '7', '4', '7', '5', '7', '6', '7', '7', '7', '8', '7', '9',
	'8', '0', '8', '1', '8', '2', '8', '3', '8', '4', '8', '5', '8', '6', '8', '7', '8', '8', '8', '9',
	'9', '0', '9', '1', '9', '2', '9', '3', '9', '4', '9', '5', '9', '6', '9', '7', '9', '8', '9', '9',
}

var pow10 = [23]float64{
	1e0, 1e1, 1e2, 1e3, 1e4, 1e5, 1e6, 1e7,
	1e8, 1e9, 1e10, 1e11, 1e12, 1e13, 1e14, 1e15,
	1e16, 1e17, 1e18, 1e19, 1e20, 1e21, 1e22,
}

const (
	swarMask01 uint64 = 0x0101010101010101
	swarMask7F uint64 = 0x7F7F7F7F7F7F7F7F
)

// AppendUint64 appends the base-10 ASCII representation of v to dst with zero
// heap allocations.
func AppendUint64(dst []byte, v uint64) []byte {
	if v < 10 {
		return append(dst, byte('0'+v))
	}
	if v < 100 {
		p := v * 2
		return append(dst, DigitPairs[p], DigitPairs[p+1])
	}
	var buf [20]byte
	i := len(buf)
	for v >= 100 {
		q := v / 100
		p := (v - q*100) * 2
		i -= 2
		buf[i] = DigitPairs[p]
		buf[i+1] = DigitPairs[p+1]
		v = q
	}
	if v < 10 {
		i--
		buf[i] = byte('0' + v)
	} else {
		p := v * 2
		i -= 2
		buf[i] = DigitPairs[p]
		buf[i+1] = DigitPairs[p+1]
	}
	return append(dst, buf[i:]...)
}

// AppendInt64 appends the base-10 ASCII representation of v to dst with zero
// heap allocations, handling math.MinInt64 exactly.
func AppendInt64(dst []byte, v int64) []byte {
	if v < 0 {
		dst = append(dst, '-')
		return AppendUint64(dst, uint64(-v))
	}
	return AppendUint64(dst, uint64(v))
}

// ParseFloat64Fast parses decimal ASCII float64 values with exact IEEE-754
// rounding via Clinger's fast path (<=15 significant digits and |exp10|<=22),
// preserving negative zero (-0.0). Returns (0, false) for inputs outside that
// exact domain (long mantissas, large exponents, subnormals, NaN/Inf, hex
// floats, or malformed syntax) so callers can delegate to strconv.ParseFloat.
func ParseFloat64Fast(raw []byte) (float64, bool) {
	n := len(raw)
	if n == 0 || n > 64 {
		return 0, false
	}
	i := 0
	neg := false
	if raw[0] == '-' {
		neg = true
		i = 1
	} else if raw[0] == '+' {
		i = 1
	}
	if i >= n {
		return 0, false
	}
	var mant uint64
	sigDigits := 0
	totalDigits := 0
	fracDigits := 0
	sawDot := false
	for i < n {
		c := raw[i]
		if c >= '0' && c <= '9' {
			totalDigits++
			if sigDigits > 0 || c != '0' {
				sigDigits++
				if sigDigits > 15 {
					return 0, false
				}
				mant = mant*10 + uint64(c-'0')
			}
			if sawDot {
				fracDigits++
			}
			i++
			continue
		}
		if c == '.' && !sawDot {
			sawDot = true
			i++
			continue
		}
		break
	}
	if totalDigits == 0 {
		return 0, false
	}
	exp := 0
	if i < n && (raw[i] == 'e' || raw[i] == 'E') {
		i++
		expNeg := false
		if i < n && (raw[i] == '-' || raw[i] == '+') {
			expNeg = raw[i] == '-'
			i++
		}
		expDigits := 0
		for i < n {
			d := raw[i] - '0'
			if d > 9 {
				return 0, false
			}
			expDigits++
			if exp <= 1000 {
				exp = exp*10 + int(d)
			}
			i++
		}
		if expDigits == 0 || exp > 1000 {
			return 0, false
		}
		if expNeg {
			exp = -exp
		}
	}
	if i != n {
		return 0, false
	}
	if mant == 0 {
		if neg {
			return math.Copysign(0, -1), true
		}
		return 0, true
	}
	exp10 := exp - fracDigits
	if exp10 < -22 || exp10 > 22 {
		return 0, false
	}
	v := float64(mant)
	if exp10 > 0 {
		v *= pow10[exp10]
	} else if exp10 < 0 {
		v /= pow10[-exp10]
	}
	if neg {
		v = -v
	}
	return v, true
}

// FastDaysFromCivil returns the number of days since 1970-01-01 using Howard
// Hinnant's civil-to-days algorithm.
func FastDaysFromCivil(y, m, d int) int32 {
	yy := int64(y)
	if m <= 2 {
		yy--
	}
	era := yy
	if era < 0 {
		era -= 399
	}
	era /= 400
	yoe := yy - era*400
	mm := int64(m)
	if mm > 2 {
		mm -= 3
	} else {
		mm += 9
	}
	doy := (153*mm+2)/5 + int64(d) - 1
	doe := yoe*365 + yoe/4 - yoe/100 + doy
	return int32(era*146097 + doe - 719468)
}

// SWARMatchByte returns 0x80 in every byte lane of w equal to b and 0x00 in all
// other lanes. The formula is carry-free, so matches in byte i never leak into
// byte i+1.
func SWARMatchByte(w uint64, b byte) uint64 {
	x := w ^ (uint64(b) * swarMask01)
	return ^(((x & swarMask7F) + swarMask7F) | x | swarMask7F)
}
