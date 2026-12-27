package pgwire

import (
	"encoding/binary"
	"math"

	"github.com/thesyncim/vibedb/internal/fastconv"
)

// appendScaledIntNumericBinary encodes mant * 10^(-scale) directly into
// PostgreSQL numeric binary format (base-10000 int16 groups) with zero ASCII
// formatting or parsing.
func appendScaledIntNumericBinary(dst []byte, mant int64, scale int) []byte {
	var sign uint16
	u := uint64(mant)
	if mant < 0 {
		sign = 0x4000
		u = -u
	}
	if u == 0 {
		// ndigits=0, weight=0, sign=0, dscale=scale
		return append(dst,
			0, 0, 0, 8,
			0, 0,
			0, 0,
			0, 0,
			byte(scale>>8), byte(scale),
		)
	}
	// Align fractional digits to a multiple of 4 so groups split at base 10000.
	rem := scale & 3
	if rem != 0 {
		pad := 4 - rem
		mul := pow10[pad]
		if u <= math.MaxUint64/mul {
			u *= mul
			return appendAlignedBase10000(dst, u, (scale+pad)/4, sign, uint16(scale))
		}
		// Fallback for ultra-large mantissas near uint64 limit.
		var tmp [32]byte
		buf := appendScaledDecimalDigits(tmp[:0], mant, scale)
		spec, _ := parsePGNumericSpec(buf)
		at := len(dst)
		dst = append(dst, 0, 0, 0, 0)
		dst = appendPGNumericBinarySpec(dst, spec)
		binary.BigEndian.PutUint32(dst[at:], uint32(len(dst)-at-4))
		return dst
	}
	return appendAlignedBase10000(dst, u, scale/4, sign, uint16(scale))
}

func appendAlignedBase10000(dst []byte, u uint64, fracGroups int, sign, dscale uint16) []byte {
	var groups [8]uint16
	n := 0
	for u > 0 {
		q := u / 10000
		groups[n] = uint16(u - q*10000)
		u = q
		n++
	}
	// Groups are stored least-significant first in groups[0:n].
	// Weight is the exponent of the most-significant group relative to decimal point.
	weight := n - 1 - fracGroups
	// Trim trailing zero groups (least significant).
	lo := 0
	for lo < n && groups[lo] == 0 {
		lo++
	}
	ndigits := n - lo
	wireLen := uint32(8 + ndigits*2)
	dst = appendUint32(dst, wireLen)
	dst = binary.BigEndian.AppendUint16(dst, uint16(ndigits))
	dst = binary.BigEndian.AppendUint16(dst, uint16(int16(weight)))
	dst = binary.BigEndian.AppendUint16(dst, sign)
	dst = binary.BigEndian.AppendUint16(dst, dscale)
	for i := n - 1; i >= lo; i-- {
		dst = binary.BigEndian.AppendUint16(dst, groups[i])
	}
	return dst
}

func appendScaledDecimalDigits(dst []byte, mant int64, scale int) []byte {
	neg := mant < 0
	u := uint64(mant)
	if neg {
		u = -u
	}
	var digits [24]byte
	i := len(digits)
	for u >= 100 {
		q := u / 100
		r := (u - q*100) * 2
		u = q
		i -= 2
		digits[i], digits[i+1] = fastconv.DigitPairs[r], fastconv.DigitPairs[r+1]
	}
	if u >= 10 {
		i -= 2
		digits[i], digits[i+1] = fastconv.DigitPairs[u*2], fastconv.DigitPairs[u*2+1]
	} else {
		i--
		digits[i] = byte('0' + u)
	}
	d := digits[i:]
	if neg {
		dst = append(dst, '-')
	}
	if scale == 0 {
		return append(dst, d...)
	}
	if len(d) <= scale {
		dst = append(dst, '0', '.')
		for range scale - len(d) {
			dst = append(dst, '0')
		}
		return append(dst, d...)
	}
	split := len(d) - scale
	dst = append(dst, d[:split]...)
	dst = append(dst, '.')
	return append(dst, d[split:]...)
}

func appendScaledIntNumericText(dst []byte, mant int64, scale int, jsonb bool) []byte {
	at := len(dst)
	dst = append(dst, 0, 0, 0, 0)
	if jsonb {
		dst = append(dst, 1)
	}
	dst = appendScaledDecimalDigits(dst, mant, scale)
	binary.BigEndian.PutUint32(dst[at:], uint32(len(dst)-at-4))
	return dst
}

func appendJSONNumberField(dst, raw []byte) ([]byte, error) {
	if hasExponent(raw) {
		at := len(dst)
		dst = append(dst, 0, 0, 0, 0)
		var ok bool
		dst, ok = appendPositionalDecimal(dst, raw)
		if !ok {
			return dst[:at], rowTooLarge()
		}
		binary.BigEndian.PutUint32(dst[at:], uint32(len(dst)-at-4))
		return dst, nil
	}
	return appendField(dst, raw), nil
}

func appendJSONBNumberField(dst, raw []byte) ([]byte, error) {
	at := len(dst)
	dst = append(dst, 0, 0, 0, 0, 1)
	if hasExponent(raw) {
		var ok bool
		dst, ok = appendPositionalDecimal(dst, raw)
		if !ok {
			return dst[:at], rowTooLarge()
		}
	} else {
		dst = append(dst, raw...)
	}
	binary.BigEndian.PutUint32(dst[at:], uint32(len(dst)-at-4))
	return dst, nil
}

func appendNumericTextField(dst, raw []byte) ([]byte, error) {
	if len(raw) > 1 && raw[0] == '-' && raw[1] == '0' && isZero(raw) {
		raw = raw[1:]
	}
	return appendJSONNumberField(dst, raw)
}

// appendPositionalDecimal expands a JSON number with an exponent (e.g. 1.5e-4,
// 2.5E+3) into exact positional digits without float64.
func appendPositionalDecimal(dst, raw []byte) ([]byte, bool) {
	i := 0
	neg := false
	if i < len(raw) && raw[i] == '-' {
		neg = true
		i++
	}
	var digits [128]byte
	dn := 0
	intLen := 0
	seenDot := false
	for i < len(raw) {
		c := raw[i]
		if c|0x20 == 'e' {
			break
		}
		if c == '.' {
			seenDot = true
			i++
			continue
		}
		if c < '0' || c > '9' {
			return dst, false
		}
		if dn < len(digits) {
			digits[dn] = c
			dn++
		}
		if !seenDot {
			intLen++
		}
		i++
	}
	exp := 0
	if i < len(raw) && raw[i]|0x20 == 'e' {
		i++
		eneg := false
		if i < len(raw) && (raw[i] == '+' || raw[i] == '-') {
			eneg = raw[i] == '-'
			i++
		}
		for i < len(raw) {
			c := raw[i]
			if c < '0' || c > '9' {
				return dst, false
			}
			if exp > maxDataRowBytes {
				return dst, false
			}
			exp = exp*10 + int(c-'0')
			i++
		}
		if eneg {
			exp = -exp
		}
	}
	lead := 0
	for lead < dn && digits[lead] == '0' {
		lead++
	}
	if lead == dn {
		if neg {
			dst = append(dst, '-')
		}
		return append(dst, '0'), true
	}
	point := intLen + exp
	d := digits[lead:dn]
	point -= lead
	extra := 0
	switch {
	case point <= 0:
		extra = 2 + (-point) + len(d)
	case point >= len(d):
		extra = point
	default:
		extra = 1 + len(d)
	}
	if extra > maxDataRowBytes {
		return dst, false
	}
	if neg {
		dst = append(dst, '-')
	}
	switch {
	case point <= 0:
		dst = append(dst, '0', '.')
		for range -point {
			dst = append(dst, '0')
		}
		return append(dst, d...), true
	case point >= len(d):
		dst = append(dst, d...)
		for range point - len(d) {
			dst = append(dst, '0')
		}
		return dst, true
	default:
		dst = append(dst, d[:point]...)
		dst = append(dst, '.')
		return append(dst, d[point:]...), true
	}
}
