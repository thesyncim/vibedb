package pgwire

import (
	"encoding/binary"
	"math"
	"math/bits"
	"strconv"

	"github.com/thesyncim/vibejson/x/byteview"
	"github.com/thesyncim/vibekit/fastconv"
)

const (
	swarMask01 = uint64(0x0101010101010101)
	swarMask7F = uint64(0x7f7f7f7f7f7f7f7f)
	swarMask80 = uint64(0x8080808080808080)

	// pgEpochUnixDays is 2000-01-01 relative to Unix epoch 1970-01-01 in days
	// (946684800 / 86400 == 10957 exact).
	pgEpochUnixDays int64 = 10957
	microsPerDay    int64 = 86_400_000_000
	microsPerSecond int64 = 1_000_000

	// SWAR ASCII digit detection and multiplication constants (zero unsafe).
	swarDigitAdd uint64 = 0x4646464646464646 // 0x7f - '9'
	swarDigitSub uint64 = 0x3030303030303030 // '0'
	swar8DigMask uint64 = 0x000000ff000000ff
	swar8DigMul1 uint64 = 0x000f424000000064 // 100 + (1000000 << 32)
	swar8DigMul2 uint64 = 0x0000271000000001 // 1 + (10000 << 32)

	swar4DigAdd uint32 = 0x46464646
	swar4DigSub uint32 = 0x30303030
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
	return fastconv.SWARMatchByte(w, b)
}

// swarHasZeroByte returns a non-zero mask whose lowest set 0x80 bit identifies
// the first zero byte in x using 3 ALU ops: (x - mask01) &^ x & mask80.
// NOTE: When retaining multiple hits inside one word (wordMask), callers must
// either use carry-free swarMatchByte or validate bytes after the first hit,
// because a 0x00 lane borrows into an immediately following 0x01 lane.
func swarHasZeroByte(x uint64) uint64 {
	return (x - swarMask01) &^ x & swarMask80
}

// swarFindTextNewline returns the index of the first '\n' in buf, or -1 if none.
func swarFindTextNewline(buf []byte) int {
	const nlMask = uint64('\n') * swarMask01
	i := 0
	for len(buf)-i >= 8 {
		w := binary.LittleEndian.Uint64(buf[i : i+8])
		if m := swarHasZeroByte(w ^ nlMask); m != 0 {
			return i + bits.TrailingZeros64(m)>>3
		}
		i += 8
	}
	for ; i < len(buf); i++ {
		if buf[i] == '\n' {
			return i
		}
	}
	return -1
}

// swarFindAny2 returns the index of the first byte equal to a or b, or -1.
func swarFindAny2(src []byte, a, b byte) int {
	ma, mb := uint64(a)*swarMask01, uint64(b)*swarMask01
	i := 0
	for len(src)-i >= 8 {
		w := binary.LittleEndian.Uint64(src[i : i+8])
		if m := swarHasZeroByte(w^ma) | swarHasZeroByte(w^mb); m != 0 {
			return i + bits.TrailingZeros64(m)>>3
		}
		i += 8
	}
	for ; i < len(src); i++ {
		if src[i] == a || src[i] == b {
			return i
		}
	}
	return -1
}

// swarFindAny4 returns the index of the first byte matching a, b, c, or d, or -1.
func swarFindAny4(src []byte, a, b, c, d byte) int {
	ma, mb, mc, md := uint64(a)*swarMask01, uint64(b)*swarMask01, uint64(c)*swarMask01, uint64(d)*swarMask01
	i := 0
	for len(src)-i >= 8 {
		w := binary.LittleEndian.Uint64(src[i : i+8])
		if m := swarHasZeroByte(w^ma) | swarHasZeroByte(w^mb) | swarHasZeroByte(w^mc) | swarHasZeroByte(w^md); m != 0 {
			return i + bits.TrailingZeros64(m)>>3
		}
		i += 8
	}
	for ; i < len(src); i++ {
		if x := src[i]; x == a || x == b || x == c || x == d {
			return i
		}
	}
	return -1
}

// swarFindTextDelimOrEscape returns the index of the first delim or '\\' byte
// in src, or -1 if none.
func swarFindTextDelimOrEscape(src []byte, delim byte) int {
	return swarFindAny2(src, delim, '\\')
}

// swarFindTextSpecial returns the index of the first byte in src matching
// delim, '\\', '\n', or '\r', or -1 if src contains none of them.
func swarFindTextSpecial(src []byte, delim byte) int {
	return swarFindAny4(src, delim, '\\', '\n', '\r')
}

// swarFindTextEscape returns the index of the first byte in src requiring
// PostgreSQL COPY TEXT escaping ('\\', delimiter, or control '\b'..'\r'),
// or -1 if src can be copied verbatim.
func swarFindTextEscape(src []byte, delimiter byte) int {
	const bsMask = uint64('\\') * swarMask01
	const lt0E = uint64(0x0e) * swarMask01
	checkDelim := delimiter < '\b' || delimiter > '\r'
	delimMask := uint64(delimiter) * swarMask01
	i := 0
	for len(src)-i >= 8 {
		w := binary.LittleEndian.Uint64(src[i : i+8])
		m := ((w - lt0E) &^ w) | swarHasZeroByte(w^bsMask)
		if checkDelim {
			m |= swarHasZeroByte(w ^ delimMask)
		}
		if m&swarMask80 != 0 {
			for j := i; j < i+8; j++ {
				if c := src[j]; c == '\\' || (checkDelim && c == delimiter) || (c >= '\b' && c <= '\r') {
					return j
				}
			}
		}
		i += 8
	}
	for ; i < len(src); i++ {
		if c := src[i]; c == '\\' || (checkDelim && c == delimiter) || (c >= '\b' && c <= '\r') {
			return i
		}
	}
	return -1
}

// swarFindCSVSpecial returns the index of the first byte in src matching
// delim, quote, escape, '\n', or '\r', or -1 if src contains none of them.
func swarFindCSVSpecial(src []byte, delim, quote, escape byte) int {
	if escape == quote {
		return swarFindAny4(src, delim, quote, '\n', '\r')
	}
	md, mq, me := uint64(delim)*swarMask01, uint64(quote)*swarMask01, uint64(escape)*swarMask01
	const mn, mr = uint64('\n') * swarMask01, uint64('\r') * swarMask01
	i := 0
	for len(src)-i >= 8 {
		w := binary.LittleEndian.Uint64(src[i : i+8])
		m := swarHasZeroByte(w^md) | swarHasZeroByte(w^mq) | swarHasZeroByte(w^me) | swarHasZeroByte(w^mn) | swarHasZeroByte(w^mr)
		if m != 0 {
			return i + bits.TrailingZeros64(m)>>3
		}
		i += 8
	}
	for ; i < len(src); i++ {
		if c := src[i]; c == delim || c == quote || c == escape || c == '\n' || c == '\r' {
			return i
		}
	}
	return -1
}

// swarNextQuoteOrEscape advances pos to the next byte matching quote (or
// escape when !sameEsc) using 8-byte SWAR scanning.
func swarNextQuoteOrEscape(buf []byte, pos int, sameEsc bool, quoteMask, escMask uint64) int {
	n := len(buf)
	for n-pos >= 8 {
		w := binary.LittleEndian.Uint64(buf[pos : pos+8])
		xq := w ^ quoteMask
		m := (xq - swarMask01) &^ xq
		if !sameEsc {
			xe := w ^ escMask
			m |= (xe - swarMask01) &^ xe
		}
		if m &= swarMask80; m != 0 {
			return pos + bits.TrailingZeros64(m)>>3
		}
		pos += 8
	}
	return pos
}

// swarNext3CarryFree advances (i, wordPos, wordMask) to the next byte matching
// any of the three replicated byte masks using carry-free 8-byte SWAR matching.
// When wordMask holds remaining hits from wordPos, it pops the lowest match
// without reloading buf.
func swarNext3CarryFree(buf []byte, i, wordPos int, wordMask, m1, m2, m3 uint64) (pos, nextI, nextWordPos int, nextMask uint64, ok bool) {
	if wordMask != 0 {
		off := bits.TrailingZeros64(wordMask) >> 3
		return wordPos + off, i, wordPos, wordMask & (wordMask - 1), true
	}
	n := len(buf)
	for n-i >= 8 {
		w := binary.LittleEndian.Uint64(buf[i : i+8])
		x1, x2, x3 := w^m1, w^m2, w^m3
		m := ^((((x1&swarMask7F)+swarMask7F)|x1)&
			(((x2&swarMask7F)+swarMask7F)|x2)&
			(((x3&swarMask7F)+swarMask7F)|x3) | swarMask7F)
		if m != 0 {
			off := bits.TrailingZeros64(m) >> 3
			return i + off, i + 8, i, m & (m - 1), true
		}
		i += 8
	}
	b1, b2, b3 := byte(m1), byte(m2), byte(m3)
	for ; i < n; i++ {
		if c := buf[i]; c == b1 || c == b2 || c == b3 {
			return i, i + 1, wordPos, 0, true
		}
	}
	return i, i, wordPos, 0, false
}

// swarFindCSVRecord returns the index of the first unquoted '\n' in buf using
// 8-byte SWAR scanning, or -1 if buf ends mid-record.
func swarFindCSVRecord(buf []byte, delim, quote, escape byte) int {
	n := len(buf)
	delimMask := uint64(delim) * swarMask01
	quoteMask := uint64(quote) * swarMask01
	escMask := uint64(escape) * swarMask01
	const nlMask = uint64('\n') * swarMask01
	sameEsc := escape == quote
	inQuote := false
	atFieldStart := true
	i := 0
	for i < n {
		if inQuote {
			i = swarNextQuoteOrEscape(buf, i, sameEsc, quoteMask, escMask)
			if i >= n {
				return -1
			}
			c := buf[i]
			if c == escape {
				if sameEsc {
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
				xd := w ^ delimMask
				xn := w ^ nlMask
				if m := (((xd - swarMask01) &^ xd) | ((xn - swarMask01) &^ xn)) & swarMask80; m != 0 {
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

// isEightDigits returns true iff all 8 little-endian bytes of val are ASCII
// decimal digits '0'..'9' (exact for all 2^64 inputs, zero false positives).
func isEightDigits(val uint64) bool {
	return (((val + swarDigitAdd) | (val - swarDigitSub)) & swarMask80) == 0
}

// parseEightDigits converts 8 verified ASCII digits loaded as little-endian
// uint64 into their base-10 value in [0, 99999999] with zero branches.
func parseEightDigits(val uint64) uint64 {
	val -= swarDigitSub
	val = (val * 10) + (val >> 8)
	return (((val & swar8DigMask) * swar8DigMul1) + (((val >> 16) & swar8DigMask) * swar8DigMul2)) >> 32
}

// isFourDigits returns true iff all 4 little-endian bytes of val are ASCII
// decimal digits '0'..'9' (exact for all 2^32 inputs).
func isFourDigits(val uint32) bool {
	return (((val + swar4DigAdd) | (val - swar4DigSub)) & 0x80808080) == 0
}

// parseFourDigits converts 4 verified ASCII digits loaded as little-endian
// uint32 into their base-10 value in [0, 9999] with zero branches.
func parseFourDigits(val uint32) uint64 {
	val -= swar4DigSub
	val = (val * 10) + (val >> 8)
	return uint64(((val & 0x00ff) * 100) + ((val >> 16) & 0x00ff))
}

// parseInt64SWAR parses signed base-10 ASCII integers using SWAR 8-digit and
// 4-digit chunk conversion (zero unsafe, zero allocations). Handles all 19-digit
// int64 boundaries (MinInt64/MaxInt64) exactly and delegates longer inputs
// (such as leading-zero padded integers) to strconv.ParseInt.
func parseInt64SWAR(raw []byte) (int64, bool) {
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
		if digits >= 8 {
			w := binary.LittleEndian.Uint64(raw[i : i+8])
			if !isEightDigits(w) {
				return 0, false
			}
			u = parseEightDigits(w)
			i += 8
			digits -= 8
			if digits >= 8 {
				w2 := binary.LittleEndian.Uint64(raw[i : i+8])
				if !isEightDigits(w2) {
					return 0, false
				}
				u = u*100_000_000 + parseEightDigits(w2)
				i += 8
				digits -= 8
			}
		}
		if digits >= 4 {
			w4 := binary.LittleEndian.Uint32(raw[i : i+4])
			if !isFourDigits(w4) {
				return 0, false
			}
			u = u*10_000 + parseFourDigits(w4)
			i += 4
		}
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
		w1 := binary.LittleEndian.Uint64(raw[i : i+8])
		w2 := binary.LittleEndian.Uint64(raw[i+8 : i+16])
		if !isEightDigits(w1) || !isEightDigits(w2) {
			return 0, false
		}
		u := parseEightDigits(w1)*100_000_000 + parseEightDigits(w2)
		d16 := raw[i+16] - '0'
		d17 := raw[i+17] - '0'
		d18 := raw[i+18] - '0'
		if d16 > 9 || d17 > 9 || d18 > 9 {
			return 0, false
		}
		u = u*1000 + uint64(d16)*100 + uint64(d17)*10 + uint64(d18)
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

func parseInt64Fast(raw []byte) (int64, bool) {
	return parseInt64SWAR(raw)
}

// appendInt64Fast appends signed base-10 ASCII representation of v to dst
// using the 200-byte fastconv.DigitPairs lookup table and 4-digit division
// chunking (zero allocations, handles math.MinInt64 exactly).
func appendInt64Fast(dst []byte, v int64) []byte {
	var u uint64
	if v < 0 {
		dst = append(dst, '-')
		u = uint64(-v)
	} else {
		u = uint64(v)
	}
	if u < 10 {
		return append(dst, byte('0'+u))
	}
	if u < 100 {
		p := u * 2
		return append(dst, fastconv.DigitPairs[p], fastconv.DigitPairs[p+1])
	}
	if u < 10000 {
		q := u / 100
		r := (u - q*100) * 2
		if q < 10 {
			return append(dst, byte('0'+q), fastconv.DigitPairs[r], fastconv.DigitPairs[r+1])
		}
		p := q * 2
		return append(dst, fastconv.DigitPairs[p], fastconv.DigitPairs[p+1], fastconv.DigitPairs[r], fastconv.DigitPairs[r+1])
	}
	var buf [20]byte
	i := 20
	for u >= 10000 {
		q := u / 10000
		rem := u - q*10000
		hi := rem / 100
		lo := rem - hi*100
		hi2 := hi * 2
		lo2 := lo * 2
		i -= 4
		buf[i] = fastconv.DigitPairs[hi2]
		buf[i+1] = fastconv.DigitPairs[hi2+1]
		buf[i+2] = fastconv.DigitPairs[lo2]
		buf[i+3] = fastconv.DigitPairs[lo2+1]
		u = q
	}
	if u >= 100 {
		q := u / 100
		r := (u - q*100) * 2
		i -= 2
		buf[i] = fastconv.DigitPairs[r]
		buf[i+1] = fastconv.DigitPairs[r+1]
		u = q
	}
	if u >= 10 {
		p := u * 2
		i -= 2
		buf[i] = fastconv.DigitPairs[p]
		buf[i+1] = fastconv.DigitPairs[p+1]
	} else {
		i--
		buf[i] = byte('0' + u)
	}
	return append(dst, buf[i:]...)
}

// parseFloat64Fast uses a streamlined branch-minimal Clinger exact IEEE-754
// fast path for decimal numbers without exponents (<=15 significant digits,
// <=22 fractional digits), delegating scientific notation and edge cases to
// fastconv.ParseFloat64Fast and strconv.ParseFloat with zero allocations.
func parseFloat64Fast(raw []byte) (float64, bool) {
	n := len(raw)
	if n == 0 {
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
	// Fast path: non-zero leading digit or single '0' followed by '.'.
	if n-i <= 16 && (raw[i] != '0' || (i+1 < n && raw[i+1] == '.')) {
		var mant uint64
		// Parse integer part.
		intStart := i
		for i < n {
			d := raw[i] - '0'
			if d > 9 {
				break
			}
			mant = mant*10 + uint64(d)
			i++
		}
		intDigits := i - intStart
		if i == n && intDigits > 0 && intDigits <= 15 {
			v := float64(mant)
			if neg {
				v = -v
			}
			return v, true
		}
		if i < n && raw[i] == '.' {
			i++
			fracStart := i
			for i < n {
				d := raw[i] - '0'
				if d > 9 {
					break
				}
				mant = mant*10 + uint64(d)
				i++
			}
			fracDigits := i - fracStart
			if i == n && (intDigits+fracDigits) > 0 && (intDigits+fracDigits) <= 15 {
				if mant == 0 {
					if neg {
						return math.Copysign(0, -1), true
					}
					return 0, true
				}
				v := float64(mant)
				if fracDigits > 0 {
					v /= float64Pow10[fracDigits]
				}
				if neg {
					v = -v
				}
				return v, true
			}
		}
	}
	if v, ok := fastconv.ParseFloat64Fast(raw); ok {
		return v, true
	}
	v, err := strconv.ParseFloat(byteview.String(raw), 64)
	if err != nil {
		return 0, false
	}
	return v, true
}

func writeDateYYYYMMDD(out []byte, y, m, d int) {
	yh := y / 100
	yl := y - yh*100
	out[0] = fastconv.DigitPairs[yh*2]
	out[1] = fastconv.DigitPairs[yh*2+1]
	out[2] = fastconv.DigitPairs[yl*2]
	out[3] = fastconv.DigitPairs[yl*2+1]
	out[4] = '-'
	out[5] = fastconv.DigitPairs[m*2]
	out[6] = fastconv.DigitPairs[m*2+1]
	out[7] = '-'
	out[8] = fastconv.DigitPairs[d*2]
	out[9] = fastconv.DigitPairs[d*2+1]
}

// appendPGDateDaysDirect decodes PostgreSQL's 4-byte big-endian int32 days
// since 2000-01-01 directly into canonical "YYYY-MM-DD" without time.Time or
// intermediate stack buffer copies.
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
	start := len(dst)
	if cap(dst)-start < 10 {
		dst = append(dst, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0)
	} else {
		dst = dst[:start+10]
	}
	writeDateYYYYMMDD(dst[start:start+10], y, m, d)
	return dst, nil
}

// pgTimestampCache caches the most recently formatted UTC date ("YYYY-MM-DD")
// and second ("YYYY-MM-DD[T| ]HH:MM:SS") prefixes inside a single COPY batch
// call. Range comparisons on [secStartUS, secStartUS+1e6) and
// [dayStartUS, dayStartUS+86400e6) eliminate all divisions, civilFromDays, and
// DigitPairs lookups on clustered time-series and log streams.
type pgTimestampCache struct {
	dayStartUS int64
	secStartUS int64
	hasDays    bool
	hasDaySec  bool
	prefixBuf  [19]byte // "YYYY-MM-DD?HH:MM:SS"
}

// appendPGTimestampMicrosDirect decodes PostgreSQL's 8-byte big-endian int64
// microseconds since 2000-01-01 00:00:00[Z] directly into dst without time.Time.
func appendPGTimestampMicrosDirect(dst, raw []byte, withTZ bool) ([]byte, error) {
	return appendPGTimestampMicrosCached(dst, raw, withTZ, nil)
}

// appendPGTimestampMicrosCached writes canonical UTC timestamp text directly
// into dst (avoiding stack-buffer memmove), optionally reusing cache across
// rows within one batch.
func appendPGTimestampMicrosCached(dst, raw []byte, withTZ bool, cache *pgTimestampCache) ([]byte, error) {
	tsName := "timestamp"
	if withTZ {
		tsName = "timestamptz"
	}
	if len(raw) != 8 {
		return dst, badBinary(tsName, len(raw), 8)
	}
	us := int64(binary.BigEndian.Uint64(raw[:8]))
	if us == math.MinInt64 || us == math.MaxInt64 {
		return dst, newError(sqlstateNumericValueOutOfRange, "a binary "+tsName+" parameter is infinite")
	}
	if us < minISOTimestampMicros || us > maxISOTimestampMicros {
		return dst, newError(sqlstateNumericValueOutOfRange, "a binary "+tsName+" parameter is out of supported range")
	}

	start := len(dst)
	if cap(dst)-start < 27 {
		var grow [27]byte
		dst = append(dst, grow[:]...)
	} else {
		dst = dst[:start+27]
	}
	out := dst[start : start+27]

	sep := byte(' ')
	if withTZ {
		sep = 'T'
	}

	var micros int
	if cache != nil && cache.hasDaySec && us >= cache.secStartUS && us < cache.secStartUS+microsPerSecond {
		micros = int(us - cache.secStartUS)
		copy(out[0:19], cache.prefixBuf[:])
		out[10] = sep
	} else {
		var dayUS int64
		var dayStartUS int64
		if cache != nil && cache.hasDays && us >= cache.dayStartUS && us < cache.dayStartUS+microsPerDay {
			dayStartUS = cache.dayStartUS
			dayUS = us - dayStartUS
			copy(out[0:10], cache.prefixBuf[0:10])
		} else {
			// Euclidean floor division keeps dayUS in [0, microsPerDay) even for pre-2000 negative us.
			days := us / microsPerDay
			dayUS = us % microsPerDay
			if dayUS < 0 {
				dayUS += microsPerDay
				days--
			}
			dayStartUS = us - dayUS
			y, m, d := civilFromDays(days + pgEpochUnixDays)
			writeDateYYYYMMDD(out[0:10], y, m, d)
			if cache != nil {
				copy(cache.prefixBuf[0:10], out[0:10])
				cache.dayStartUS = dayStartUS
				cache.hasDays = true
			}
		}
		out[10] = sep
		daySec := int(dayUS / microsPerSecond)
		micros = int(dayUS - int64(daySec)*microsPerSecond)
		h := daySec / 3600
		remSec := daySec - h*3600
		mi := remSec / 60
		se := remSec - mi*60
		out[11] = fastconv.DigitPairs[h*2]
		out[12] = fastconv.DigitPairs[h*2+1]
		out[13] = ':'
		out[14] = fastconv.DigitPairs[mi*2]
		out[15] = fastconv.DigitPairs[mi*2+1]
		out[16] = ':'
		out[17] = fastconv.DigitPairs[se*2]
		out[18] = fastconv.DigitPairs[se*2+1]
		if cache != nil {
			copy(cache.prefixBuf[10:19], out[10:19])
			cache.secStartUS = dayStartUS + int64(daySec)*microsPerSecond
			cache.hasDaySec = true
		}
	}

	n := 19
	if micros > 0 {
		fHi := micros / 10000
		fRem := micros - fHi*10000
		fMid := fRem / 100
		fLo := fRem - fMid*100
		out[19] = '.'
		out[20] = fastconv.DigitPairs[fHi*2]
		out[21] = fastconv.DigitPairs[fHi*2+1]
		out[22] = fastconv.DigitPairs[fMid*2]
		out[23] = fastconv.DigitPairs[fMid*2+1]
		out[24] = fastconv.DigitPairs[fLo*2]
		out[25] = fastconv.DigitPairs[fLo*2+1]
		n = 26
		for n > 20 && out[n-1] == '0' {
			n--
		}
	}
	if withTZ {
		out[n] = 'Z'
		n++
	}
	return dst[:start+n], nil
}
