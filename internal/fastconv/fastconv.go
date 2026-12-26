// Package fastconv provides shared, zero-unsafe, zero-allocation numeric,
// calendar, and SWAR byte-scanning helpers.
package fastconv

import (
	"encoding/binary"
	"math"
)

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

// digitPairsU16 packs ASCII digit pairs "00".."99" as little-endian uint16s
// for single-store two-digit formatting.
var digitPairsU16 = func() (out [100]uint16) {
	for i := range 100 {
		out[i] = uint16('0'+i/10) | uint16('0'+i%10)<<8
	}
	return out
}()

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
// heap allocations, processing 4 digits per division via digitPairsU16.
func AppendUint64(dst []byte, v uint64) []byte {
	if v < 10 {
		return append(dst, byte('0'+v))
	}
	if v < 100 {
		d := digitPairsU16[v]
		return append(dst, byte(d), byte(d>>8))
	}
	var buf [20]byte
	i := len(buf)
	for v >= 10000 {
		q := v / 10000
		r := v - q*10000
		// Exact for all r in [0, 9999]: 5243/2^19 = 0.0100002289.
		hi := (r * 5243) >> 19
		lo := r - hi*100
		i -= 4
		binary.LittleEndian.PutUint16(buf[i:], digitPairsU16[hi])
		binary.LittleEndian.PutUint16(buf[i+2:], digitPairsU16[lo])
		v = q
	}
	if v >= 100 {
		q := (v * 5243) >> 19
		i -= 2
		binary.LittleEndian.PutUint16(buf[i:], digitPairsU16[v-q*100])
		v = q
	}
	if v < 10 {
		i--
		buf[i] = byte('0' + v)
	} else {
		i -= 2
		binary.LittleEndian.PutUint16(buf[i:], digitPairsU16[v])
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

// SWARIs4Digits reports whether all 4 bytes of w are ASCII digits '0'..'9'.
// Exact for all 2^32 inputs.
func SWARIs4Digits(w uint32) bool {
	return (((w + 0x46464646) | (w - 0x30303030)) & 0x80808080) == 0
}

// SWARIs8Digits reports whether all 8 bytes of w are ASCII digits '0'..'9'.
// Exact for all 2^64 inputs: any byte outside ['0','9'] sets bit 7 in either
// (b + 0x46) or (b - 0x30) at or before any borrow/carry can propagate.
func SWARIs8Digits(w uint64) bool {
	return (((w + 0x4646464646464646) | (w - 0x3030303030303030)) & 0x8080808080808080) == 0
}

// parse8DigitsLE converts 8 little-endian ASCII digit bytes ('d0'..'d7') to
// their base-10 uint64 value with zero branches and zero unsafe.
// Intermediate sums fit within each lane (<=99, <=9999, <=99999999), so
// masking is only needed once after each stage.
func parse8DigitsLE(w uint64) uint64 {
	v := w - 0x3030303030303030
	v = (v*10 + (v >> 8)) & 0x00FF00FF00FF00FF
	v = (v*100 + (v >> 16)) & 0x0000FFFF0000FFFF
	return (v*10000 + (v >> 32)) & 0x00000000FFFFFFFF
}

// SWARParse8DigitsLE validates and parses 8 little-endian ASCII digits into [0, 99999999].
func SWARParse8DigitsLE(w uint64) (uint64, bool) {
	if !SWARIs8Digits(w) {
		return 0, false
	}
	return parse8DigitsLE(w), true
}

// SWARParse4DigitsLE validates and parses 4 little-endian ASCII digits into [0, 9999].
func SWARParse4DigitsLE(w uint32) (uint32, bool) {
	if !SWARIs4Digits(w) {
		return 0, false
	}
	v := w - 0x30303030
	v = (v*10 + (v >> 8)) & 0x00FF00FF
	return (v*100 + (v >> 16)) & 0x0000FFFF, true
}

// ParseUint64Fast parses an unsigned decimal ASCII integer using SWAR 8-digit
// chunks with exact overflow detection and zero allocations.
func ParseUint64Fast(raw []byte) (uint64, bool) {
	n := len(raw)
	if n == 0 || n > 20 {
		return 0, false
	}
	var v uint64
	i := 0
	for i < 16 && i+8 <= n {
		w := binary.LittleEndian.Uint64(raw[i:])
		if !SWARIs8Digits(w) {
			break
		}
		v = v*100000000 + parse8DigitsLE(w)
		i += 8
	}
	for i < n {
		d := raw[i] - '0'
		if d > 9 {
			return 0, false
		}
		if v >= 1844674407370955161 {
			if v > 1844674407370955161 || d > 5 {
				return 0, false
			}
		}
		v = v*10 + uint64(d)
		i++
	}
	return v, true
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
		if i+8 <= n && (sigDigits > 0 || raw[i] != '0') {
			w := binary.LittleEndian.Uint64(raw[i:])
			if SWARIs8Digits(w) {
				if sigDigits > 7 {
					return 0, false
				}
				mant = mant*100000000 + parse8DigitsLE(w)
				sigDigits += 8
				totalDigits += 8
				if sawDot {
					fracDigits += 8
				}
				i += 8
				continue
			}
		}
		c := raw[i]
		if d := c - '0'; d <= 9 {
			totalDigits++
			if sigDigits > 0 || d != 0 {
				sigDigits++
				if sigDigits > 15 {
					return 0, false
				}
				mant = mant*10 + uint64(d)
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
// Hinnant's civil-to-days algorithm in branchless form.
func FastDaysFromCivil(y, m, d int) int32 {
	b := int64(m-3) >> 63 // -1 for Jan/Feb, 0 otherwise
	yy := int64(y) + b
	era := (yy - ((yy >> 63) & 399)) / 400
	yoe := yy - era*400
	mm := int64(m) - 3 - (b & -12) // +9 for Jan/Feb, -3 otherwise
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
