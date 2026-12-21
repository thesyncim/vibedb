package jsonb

import (
	"encoding/binary"
	"math"
	"math/bits"
)

// PostgreSQL numeric bounds that jsonb numbers inherit: at most 131072
// digits before the decimal point and a display scale of at most 16383.
const (
	maxWeightDigits = 131072
	maxDisplayScale = 16383
)

// decimal is a parsed number: (-1)^neg × 0.d1d2…dn × 10^point, with d1 and
// dn nonzero, displayed with scale fraction digits. A zero has no digits.
// digits indexes the encoder's digit buffer, or points into a value.
type decimal struct {
	neg    bool
	point  int // digits before the decimal point; may be negative or > n
	scale  int // display scale (PostgreSQL dscale)
	digits []byte
}

// parseNumber reads a JSON number from s starting at i. It returns the end
// offset, the decimal (digits appended to buf) and whether it is valid. The
// grammar is RFC 8259's; the bounds are PostgreSQL numeric's.
func parseNumber(s []byte, i int, buf []byte) (end int, d decimal, out []byte, err error) {
	start := len(buf)
	if i < len(s) && s[i] == '-' {
		d.neg = true
		i++
	}
	if i >= len(s) {
		return i, d, buf, errSyntax
	}
	intDigits, fracDigits := 0, 0
	leading := true
	lead := 0 // leading zeros dropped before the point
	switch c := s[i]; {
	case c == '0':
		i++
	case c >= '1' && c <= '9':
		for i < len(s) && s[i] >= '0' && s[i] <= '9' {
			if leading && s[i] == '0' {
				lead++
			} else {
				leading = false
				buf = append(buf, s[i])
			}
			intDigits++
			i++
		}
	default:
		return i, d, buf, errSyntax
	}
	if leading && intDigits == 0 {
		// A lone "0" integer part.
	}
	fracLead := 0 // zeros after the point before the first significant digit
	if i < len(s) && s[i] == '.' {
		i++
		if i >= len(s) || s[i] < '0' || s[i] > '9' {
			return i, d, buf, errSyntax
		}
		for i < len(s) && s[i] >= '0' && s[i] <= '9' {
			if leading && s[i] == '0' {
				fracLead++
			} else {
				leading = false
				buf = append(buf, s[i])
			}
			fracDigits++
			i++
		}
	}
	exp := 0
	if i < len(s) && (s[i] == 'e' || s[i] == 'E') {
		i++
		eneg := false
		if i < len(s) && (s[i] == '+' || s[i] == '-') {
			eneg = s[i] == '-'
			i++
		}
		if i >= len(s) || s[i] < '0' || s[i] > '9' {
			return i, d, buf, errSyntax
		}
		for i < len(s) && s[i] >= '0' && s[i] <= '9' {
			if exp < 1<<30 {
				exp = exp*10 + int(s[i]-'0')
			}
			i++
		}
		if eneg {
			exp = -exp
		}
	}
	scale := fracDigits - exp
	if scale < 0 {
		scale = 0
	}
	// Trim trailing zeros from the significant digits.
	digits := buf[start:]
	for len(digits) > 0 && digits[len(digits)-1] == '0' {
		digits = digits[:len(digits)-1]
	}
	buf = buf[:start+len(digits)]
	d.scale = scale
	d.digits = digits
	if len(digits) == 0 {
		d.neg = false // numeric has no negative zero
		d.point = 0
	} else if intDigits > lead {
		d.point = intDigits - lead + exp
	} else {
		d.point = -fracLead + exp
	}
	if scale > maxDisplayScale || (len(digits) > 0 && d.point > maxWeightDigits) {
		return i, d, buf, errNumericRange
	}
	return i, d, buf, nil
}

// int64Value reports d as an int64 when it is an integer displayed without
// a fraction and fits.
func (d decimal) int64Value() (int64, bool) {
	if d.scale != 0 {
		return 0, false
	}
	return d.mantissa()
}

// scaledValue reports d × 10^scale when the scale is 1 to 15 and it fits an
// int64: the scaled-integer form.
func (d decimal) scaledValue() (int64, bool) {
	if d.scale < 1 || d.scale > maxScaledScale {
		return 0, false
	}
	return d.mantissa()
}

// mantissa returns d × 10^scale as an int64 when it fits.
func (d decimal) mantissa() (int64, bool) {
	if len(d.digits) == 0 {
		return 0, true
	}
	total := d.point + d.scale // digits in the mantissa
	if total < len(d.digits) || total > 19 {
		return 0, false
	}
	var u uint64
	for _, c := range d.digits {
		u = u*10 + uint64(c-'0')
	}
	for k := len(d.digits); k < total; k++ {
		hi, lo := bits.Mul64(u, 10)
		if hi != 0 {
			return 0, false
		}
		u = lo
	}
	if d.neg {
		if u > 1<<63 {
			return 0, false
		}
		return int64(-u), true
	}
	if u > math.MaxInt64 {
		return 0, false
	}
	return int64(u), true
}

// numberSize is the encoded size of d, including its tag.
func numberSize(d decimal) int {
	if v, ok := d.int64Value(); ok {
		return intSize(v)
	}
	if m, ok := d.scaledValue(); ok {
		return 1 + uvarintLen(zigzag(m))
	}
	return 1 + uvarintLen(uint64(d.scale)<<1) + uvarintLen(zigzag(int64(d.point))) +
		uvarintLen(uint64(len(d.digits))) + (len(d.digits)+1)/2
}

func intSize(v int64) int {
	if v >= 0 && v < 16 {
		return 1
	}
	return 1 + intBytes(v)
}

// intBytes is the number of little-endian two's-complement bytes v needs.
func intBytes(v int64) int {
	n := 1
	for n < 8 && (v < -(1<<(8*n-1)) || v >= 1<<(8*n-1)) {
		n++
	}
	return n
}

func appendNumber(dst []byte, d decimal) []byte {
	if v, ok := d.int64Value(); ok {
		return appendInt(dst, v)
	}
	if m, ok := d.scaledValue(); ok {
		dst = append(dst, tagScaled|byte(d.scale))
		return binary.AppendUvarint(dst, zigzag(m))
	}
	sign := uint64(0)
	if d.neg {
		sign = 1
	}
	dst = append(dst, tagDecimal)
	dst = binary.AppendUvarint(dst, uint64(d.scale)<<1|sign)
	dst = binary.AppendUvarint(dst, zigzag(int64(d.point)))
	dst = binary.AppendUvarint(dst, uint64(len(d.digits)))
	for i := 0; i < len(d.digits); i += 2 {
		b := (d.digits[i] - '0') << 4
		if i+1 < len(d.digits) {
			b |= d.digits[i+1] - '0'
		}
		dst = append(dst, b)
	}
	return dst
}

func appendInt(dst []byte, v int64) []byte {
	if v >= 0 && v < 16 {
		return append(dst, tagSmallInt|byte(v))
	}
	n := intBytes(v)
	dst = append(dst, tagInt|byte(n))
	u := uint64(v)
	for k := 0; k < n; k++ {
		dst = append(dst, byte(u>>(8*k)))
	}
	return dst
}

func zigzag(v int64) uint64   { return uint64(v<<1) ^ uint64(v>>63) }
func unzigzag(u uint64) int64 { return int64(u>>1) ^ -int64(u&1) }

func uvarintLen(u uint64) int {
	return (bits.Len64(u|1) + 6) / 7
}

// numView is a decoded number from a value: either an integer i shown with
// iscale fraction digits (i × 10^-iscale), or a packed decimal whose digits
// are nibbles.
type numView struct {
	isInt  bool
	i      int64
	iscale int
	neg    bool
	point  int
	scale  int
	n      int    // digit count
	packed []byte // nibble-packed digits
}

func (v numView) digit(k int) byte {
	b := v.packed[k>>1]
	if k&1 == 0 {
		return b >> 4
	}
	return b & 0xf
}

// decodeNumber decodes the number at the start of b (a validated value).
func decodeNumber(b []byte) numView {
	tag := b[0]
	switch tag & 0xf0 {
	case tagSmallInt:
		return numView{isInt: true, i: int64(tag & 0x0f)}
	case tagInt:
		n := int(tag & 0x0f)
		var u uint64
		for k := 0; k < n; k++ {
			u |= uint64(b[1+k]) << (8 * k)
		}
		shift := 64 - 8*n
		return numView{isInt: true, i: int64(u<<shift) >> shift}
	case tagScaled:
		u, _ := binary.Uvarint(b[1:])
		return numView{isInt: true, i: unzigzag(u), iscale: int(tag & 0x0f)}
	}
	p := 1
	hdr, k := binary.Uvarint(b[p:])
	p += k
	pt, k := binary.Uvarint(b[p:])
	p += k
	n, k := binary.Uvarint(b[p:])
	p += k
	return numView{neg: hdr&1 == 1, scale: int(hdr >> 1), point: int(unzigzag(pt)), n: int(n), packed: b[p : p+(int(n)+1)/2]}
}

// asDecimal converts an integer view to sign/point/digit form in buf.
func (v numView) digitsOf(buf *[20]byte) (neg bool, point int, digits []byte) {
	if !v.isInt {
		panic("jsonb: digitsOf on decimal")
	}
	u := uint64(v.i)
	if v.i < 0 {
		neg = true
		u = -u
	}
	if u == 0 {
		return false, 0, nil
	}
	k := len(buf)
	for u > 0 {
		k--
		buf[k] = byte('0' + u%10)
		u /= 10
	}
	digits = buf[k:]
	point = len(digits) - v.iscale
	for len(digits) > 0 && digits[len(digits)-1] == '0' {
		digits = digits[:len(digits)-1]
	}
	return neg, point, digits
}

// digitAt returns significant digit k of a number (0 beyond the digits).
type digitSource struct {
	ascii  []byte
	packed numView
	n      int
	isPack bool
}

func (s digitSource) at(k int) byte {
	if k >= s.n {
		return 0
	}
	if s.isPack {
		return s.packed.digit(k)
	}
	return s.ascii[k] - '0'
}

func (v numView) source(buf *[20]byte) (neg bool, point int, src digitSource) {
	if v.isInt {
		neg, point, d := v.digitsOf(buf)
		return neg, point, digitSource{ascii: d, n: len(d)}
	}
	return v.neg, v.point, digitSource{packed: v, n: v.n, isPack: true}
}

// compareNumbers orders two numbers by value, ignoring display scale.
func compareNumbers(a, b numView) int {
	if a.isInt && b.isInt && a.iscale == b.iscale {
		switch {
		case a.i < b.i:
			return -1
		case a.i > b.i:
			return 1
		}
		return 0
	}
	var ab, bb [20]byte
	an, ap, as := a.source(&ab)
	bn, bp, bs := b.source(&bb)
	az, bz := as.n == 0, bs.n == 0
	sa, sb := sign(an, az), sign(bn, bz)
	if sa != sb {
		if sa < sb {
			return -1
		}
		return 1
	}
	if sa == 0 {
		return 0
	}
	c := 0
	if ap != bp {
		if ap < bp {
			c = -1
		} else {
			c = 1
		}
	} else {
		n := max(as.n, bs.n)
		for k := 0; k < n && c == 0; k++ {
			x, y := as.at(k), bs.at(k)
			if x < y {
				c = -1
			} else if x > y {
				c = 1
			}
		}
	}
	if sa < 0 {
		c = -c
	}
	return c
}

func sign(neg, zero bool) int {
	switch {
	case zero:
		return 0
	case neg:
		return -1
	}
	return 1
}

// appendNumberText writes PostgreSQL's numeric_out spelling.
func appendNumberText(dst []byte, v numView) []byte {
	if v.isInt {
		if v.iscale == 0 {
			return appendIntText(dst, v.i)
		}
		return appendScaledText(dst, v.i, v.iscale)
	}
	if v.neg && v.n > 0 {
		dst = append(dst, '-')
	}
	// Integer part.
	if v.point <= 0 || v.n == 0 {
		dst = append(dst, '0')
	} else {
		for k := 0; k < v.point; k++ {
			if k < v.n {
				dst = append(dst, '0'+v.digit(k))
			} else {
				dst = append(dst, '0')
			}
		}
	}
	if v.scale > 0 {
		dst = append(dst, '.')
		for f := 0; f < v.scale; f++ {
			k := v.point + f // digit index of this fraction position
			if v.n > 0 && k >= 0 && k < v.n {
				dst = append(dst, '0'+v.digit(k))
			} else {
				dst = append(dst, '0')
			}
		}
	}
	return dst
}

func appendIntText(dst []byte, i int64) []byte {
	var buf [20]byte
	u := uint64(i)
	if i < 0 {
		dst = append(dst, '-')
		u = -u
	}
	k := len(buf)
	for {
		k--
		buf[k] = byte('0' + u%10)
		u /= 10
		if u == 0 {
			break
		}
	}
	return append(dst, buf[k:]...)
}

// appendScaledText writes m × 10^-scale with exactly scale fraction digits.
func appendScaledText(dst []byte, m int64, scale int) []byte {
	var buf [24]byte
	u := uint64(m)
	if m < 0 {
		dst = append(dst, '-')
		u = -u
	}
	k := len(buf)
	for u > 0 || len(buf)-k <= scale {
		k--
		buf[k] = byte('0' + u%10)
		u /= 10
	}
	digits := buf[k:]
	point := len(digits) - scale
	dst = append(dst, digits[:point]...)
	dst = append(dst, '.')
	return append(dst, digits[point:]...)
}
