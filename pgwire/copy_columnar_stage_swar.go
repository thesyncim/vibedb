package pgwire

import (
	"encoding/binary"
	"math"
	"math/bits"
	"strconv"

	"github.com/thesyncim/vibejson/x/byteview"
)

const (
	swarMask01 = uint64(0x0101010101010101)
	swarMask7F = uint64(0x7f7f7f7f7f7f7f7f)

	// pgEpochUnixDays is 2000-01-01 relative to Unix epoch 1970-01-01 in days
	// (946684800 / 86400 == 10957 exact).
	pgEpochUnixDays int64 = 10957
	microsPerDay    int64 = 86_400_000_000
	microsPerSecond int64 = 1_000_000
)

// float64Pow10 holds exact IEEE-754 float64 powers of ten for 10^0..10^22.
// Because 5^22 < 2^53, every entry is represented with zero rounding error,
// guaranteeing single-rounding Clinger exactness for mantissas < 2^53.
var float64Pow10 = [23]float64{
	1e0, 1e1, 1e2, 1e3, 1e4, 1e5, 1e6, 1e7,
	1e8, 1e9, 1e10, 1e11, 1e12, 1e13, 1e14, 1e15,
	1e16, 1e17, 1e18, 1e19, 1e20, 1e21, 1e22,
}

// swarMatchByte returns 0x80 in every byte lane of w equal to b and 0x00 in
// all other lanes. The expression is carry-free, so a match in byte i never
// produces a false positive in byte i+1.
func swarMatchByte(w uint64, b byte) uint64 {
	x := w ^ (uint64(b) * swarMask01)
	return ^(((x & swarMask7F) + swarMask7F) | x | swarMask7F)
}

// swarFindTextNewline returns the index of the first '\n' in buf, or -1 if none.
func swarFindTextNewline(buf []byte) int {
	n := len(buf)
	i := 0
	for n-i >= 8 {
		w := binary.LittleEndian.Uint64(buf[i : i+8])
		if m := swarMatchByte(w, '\n'); m != 0 {
			return i + bits.TrailingZeros64(m)>>3
		}
		i += 8
	}
	for ; i < n; i++ {
		if buf[i] == '\n' {
			return i
		}
	}
	return -1
}

// swarFindTextDelimOrEscape returns the index of the first delim or '\\' byte
// in src, or -1 if none.
func swarFindTextDelimOrEscape(src []byte, delim byte) int {
	n := len(src)
	i := 0
	for n-i >= 8 {
		w := binary.LittleEndian.Uint64(src[i : i+8])
		if m := swarMatchByte(w, delim) | swarMatchByte(w, '\\'); m != 0 {
			return i + bits.TrailingZeros64(m)>>3
		}
		i += 8
	}
	for ; i < n; i++ {
		if src[i] == delim || src[i] == '\\' {
			return i
		}
	}
	return -1
}

// swarFindTextSpecial returns the index of the first byte in src matching
// delim, '\\', '\n', or '\r', or -1 if src contains none of them.
func swarFindTextSpecial(src []byte, delim byte) int {
	n := len(src)
	i := 0
	for n-i >= 8 {
		w := binary.LittleEndian.Uint64(src[i : i+8])
		m := swarMatchByte(w, delim) |
			swarMatchByte(w, '\\') |
			swarMatchByte(w, '\n') |
			swarMatchByte(w, '\r')
		if m != 0 {
			return i + bits.TrailingZeros64(m)>>3
		}
		i += 8
	}
	for ; i < n; i++ {
		c := src[i]
		if c == delim || c == '\\' || c == '\n' || c == '\r' {
			return i
		}
	}
	return -1
}

// swarFindCSVSpecial returns the index of the first byte in src matching
// delim, quote, escape, '\n', or '\r', or -1 if src contains none of them.
func swarFindCSVSpecial(src []byte, delim, quote, escape byte) int {
	n := len(src)
	i := 0
	for n-i >= 8 {
		w := binary.LittleEndian.Uint64(src[i : i+8])
		m := swarMatchByte(w, delim) |
			swarMatchByte(w, quote) |
			swarMatchByte(w, '\n') |
			swarMatchByte(w, '\r')
		if escape != quote {
			m |= swarMatchByte(w, escape)
		}
		if m != 0 {
			return i + bits.TrailingZeros64(m)>>3
		}
		i += 8
	}
	for ; i < n; i++ {
		c := src[i]
		if c == delim || c == quote || c == '\n' || c == '\r' || (escape != quote && c == escape) {
			return i
		}
	}
	return -1
}

// swarFindCSVRecord returns the index of the first unquoted '\n' in buf using
// carry-free 8-byte SWAR scanning, or -1 if buf ends mid-record.
func swarFindCSVRecord(buf []byte, delim, quote, escape byte) int {
	n := len(buf)
	inQuote := false
	atFieldStart := true
	i := 0
	for i < n {
		if inQuote {
			for n-i >= 8 {
				w := binary.LittleEndian.Uint64(buf[i : i+8])
				m := swarMatchByte(w, quote)
				if escape != quote {
					m |= swarMatchByte(w, escape)
				}
				if m != 0 {
					i += bits.TrailingZeros64(m) >> 3
					break
				}
				i += 8
			}
			if i >= n {
				return -1
			}
			c := buf[i]
			if c == escape {
				if escape == quote {
					if i+1 < n {
						if buf[i+1] == quote {
							i += 2
							continue
						}
						inQuote = false
						i++
						continue
					}
					return -1
				}
				if i+1 < n {
					i += 2
					continue
				}
				return -1
			}
			if c == quote {
				inQuote = false
			}
			i++
			continue
		}
		if !atFieldStart {
			for n-i >= 8 {
				w := binary.LittleEndian.Uint64(buf[i : i+8])
				m := swarMatchByte(w, delim) | swarMatchByte(w, '\n')
				if m != 0 {
					i += bits.TrailingZeros64(m) >> 3
					break
				}
				i += 8
			}
			if i >= n {
				return -1
			}
		}
		c := buf[i]
		if atFieldStart && c == quote {
			inQuote = true
			atFieldStart = false
			i++
			continue
		}
		if c == '\n' {
			return i
		}
		atFieldStart = (c == delim)
		i++
	}
	return -1
}

// parseInt64Fast parses signed base-10 ASCII integers without allocations.
// Values with up to 18 digits accumulate without per-digit overflow branches;
// 19-digit boundary values (including MinInt64/MaxInt64) are checked exactly,
// and longer inputs (such as leading-zero padded integers) delegate to
// strconv.ParseInt.
func parseInt64Fast(raw []byte) (int64, bool) {
	n := len(raw)
	if n == 0 {
		return 0, false
	}
	neg := false
	i := 0
	if raw[0] == '-' {
		neg = true
		i = 1
	} else if raw[0] == '+' {
		i = 1
	}
	digits := n - i
	if digits <= 0 {
		return 0, false
	}
	if digits <= 18 {
		var u uint64
		for ; i < n; i++ {
			d := raw[i] - '0'
			if d > 9 {
				return 0, false
			}
			u = u*10 + uint64(d)
		}
		if neg {
			return -int64(u), true
		}
		return int64(u), true
	}
	if digits == 19 {
		var u uint64
		for ; i < n; i++ {
			d := raw[i] - '0'
			if d > 9 {
				return 0, false
			}
			u = u*10 + uint64(d)
		}
		if neg {
			if u > uint64(math.MaxInt64)+1 {
				return 0, false
			}
			if u == uint64(math.MaxInt64)+1 {
				return math.MinInt64, true
			}
			return -int64(u), true
		}
		if u > math.MaxInt64 {
			return 0, false
		}
		return int64(u), true
	}
	v, err := strconv.ParseInt(byteview.String(raw), 10, 64)
	if err != nil {
		return 0, false
	}
	return v, true
}

// parseFloat64Fast decodes decimal ASCII float64 values with exact IEEE-754
// rounding via Clinger's fast path (<=15 significant digits and |exp10|<=22).
// Any input outside that exact domain (long mantissas, large exponents,
// subnormals, hex floats, NaN/Inf, or malformed syntax) falls back to
// strconv.ParseFloat with zero allocations.
func parseFloat64Fast(raw []byte) (float64, bool) {
	n := len(raw)
	if n == 0 {
		return 0, false
	}
	if n <= 64 {
		i := 0
		neg := false
		if raw[0] == '-' {
			neg = true
			i = 1
		} else if raw[0] == '+' {
			i = 1
		}
		if i < n {
			var mant uint64
			sigDigits := 0
			totalDigits := 0
			fracDigits := 0
			sawDot := false
			okFast := true
			for i < n {
				c := raw[i]
				if c >= '0' && c <= '9' {
					totalDigits++
					if sigDigits > 0 || c != '0' {
						sigDigits++
						if sigDigits > 15 {
							okFast = false
							break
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
			exp := 0
			if okFast && totalDigits > 0 && i < n && (raw[i] == 'e' || raw[i] == 'E') {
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
						okFast = false
						break
					}
					expDigits++
					if exp <= 1000 {
						exp = exp*10 + int(d)
					}
					i++
				}
				if expDigits == 0 || exp > 1000 {
					okFast = false
				} else if expNeg {
					exp = -exp
				}
			}
			if okFast && totalDigits > 0 && i == n {
				if mant == 0 {
					if neg {
						return math.Copysign(0, -1), true
					}
					return 0, true
				}
				exp10 := exp - fracDigits
				if exp10 >= -22 && exp10 <= 22 {
					v := float64(mant)
					if exp10 > 0 {
						v *= float64Pow10[exp10]
					} else if exp10 < 0 {
						v /= float64Pow10[-exp10]
					}
					if neg {
						v = -v
					}
					return v, true
				}
			}
		}
	}
	v, err := strconv.ParseFloat(byteview.String(raw), 64)
	if err != nil {
		return 0, false
	}
	return v, true
}

// appendPGDateDaysDirect decodes PostgreSQL's 4-byte big-endian int32 days
// since 2000-01-01 directly into canonical "YYYY-MM-DD" without time.Time.
// Matches bindBinaryDate validation and output byte-for-byte.
func appendPGDateDaysDirect(dst, raw []byte) ([]byte, error) {
	if len(raw) != 4 {
		return dst, badBinary("date", len(raw), 4)
	}
	days := int32(binary.BigEndian.Uint32(raw))
	if days == math.MinInt32 || days == math.MaxInt32 {
		return dst, newError(sqlstateNumericValueOutOfRange, "a binary date parameter is infinite")
	}
	if days < minISODateDays || days > maxISODateDays {
		return dst, newError(sqlstateNumericValueOutOfRange, "a binary date parameter is out of supported range")
	}
	y, m, d := civilFromDays(int64(days) + pgEpochUnixDays)
	yh := y / 100
	yl := y - yh*100
	var buf [10]byte
	buf[0] = digitPairs[yh*2]
	buf[1] = digitPairs[yh*2+1]
	buf[2] = digitPairs[yl*2]
	buf[3] = digitPairs[yl*2+1]
	buf[4] = '-'
	buf[5] = digitPairs[m*2]
	buf[6] = digitPairs[m*2+1]
	buf[7] = '-'
	buf[8] = digitPairs[d*2]
	buf[9] = digitPairs[d*2+1]
	return append(dst, buf[:]...), nil
}

// appendPGTimestampMicrosDirect decodes PostgreSQL's 8-byte big-endian int64
// microseconds since 2000-01-01 00:00:00[Z] directly into canonical UTC text
// ("YYYY-MM-DD HH:MM:SS[.ffffff]" or "YYYY-MM-DDTHH:MM:SS[.ffffff]Z" with
// trailing fractional zeros stripped) using Hinnant civil-date arithmetic and
// digitPairs lookup. Matches bindBinaryTimestamp byte-for-byte with zero
// time.Time calls and zero allocations.
func appendPGTimestampMicrosDirect(dst, raw []byte, withTZ bool) ([]byte, error) {
	if len(raw) != 8 {
		name := "timestamp"
		if withTZ {
			name = "timestamptz"
		}
		return dst, badBinary(name, len(raw), 8)
	}
	us := int64(binary.BigEndian.Uint64(raw))
	if us == math.MinInt64 || us == math.MaxInt64 {
		name := "timestamp"
		if withTZ {
			name = "timestamptz"
		}
		return dst, newError(sqlstateNumericValueOutOfRange, "a binary "+name+" parameter is infinite")
	}
	if us < minISOTimestampMicros || us > maxISOTimestampMicros {
		name := "timestamp"
		if withTZ {
			name = "timestamptz"
		}
		return dst, newError(sqlstateNumericValueOutOfRange, "a binary "+name+" parameter is out of supported range")
	}

	// Euclidean floor division keeps dayUS in [0, microsPerDay) even for pre-2000 negative us.
	days := us / microsPerDay
	dayUS := us % microsPerDay
	if dayUS < 0 {
		dayUS += microsPerDay
		days--
	}
	y, m, d := civilFromDays(days + pgEpochUnixDays)
	daySec := int(dayUS / microsPerSecond)
	micros := int(dayUS % microsPerSecond)
	h := daySec / 3600
	remSec := daySec - h*3600
	mi := remSec / 60
	se := remSec - mi*60

	yh := y / 100
	yl := y - yh*100
	var buf [27]byte
	buf[0] = digitPairs[yh*2]
	buf[1] = digitPairs[yh*2+1]
	buf[2] = digitPairs[yl*2]
	buf[3] = digitPairs[yl*2+1]
	buf[4] = '-'
	buf[5] = digitPairs[m*2]
	buf[6] = digitPairs[m*2+1]
	buf[7] = '-'
	buf[8] = digitPairs[d*2]
	buf[9] = digitPairs[d*2+1]
	if withTZ {
		buf[10] = 'T'
	} else {
		buf[10] = ' '
	}
	buf[11] = digitPairs[h*2]
	buf[12] = digitPairs[h*2+1]
	buf[13] = ':'
	buf[14] = digitPairs[mi*2]
	buf[15] = digitPairs[mi*2+1]
	buf[16] = ':'
	buf[17] = digitPairs[se*2]
	buf[18] = digitPairs[se*2+1]
	n := 19
	if micros > 0 {
		fHi := micros / 10000
		fRem := micros - fHi*10000
		fMid := fRem / 100
		fLo := fRem - fMid*100
		buf[19] = '.'
		buf[20] = digitPairs[fHi*2]
		buf[21] = digitPairs[fHi*2+1]
		buf[22] = digitPairs[fMid*2]
		buf[23] = digitPairs[fMid*2+1]
		buf[24] = digitPairs[fLo*2]
		buf[25] = digitPairs[fLo*2+1]
		n = 26
		for n > 20 && buf[n-1] == '0' {
			n--
		}
	}
	if withTZ {
		buf[n] = 'Z'
		n++
	}
	return append(dst, buf[:n]...), nil
}
