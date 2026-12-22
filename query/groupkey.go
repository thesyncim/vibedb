package query

import (
	"encoding/binary"

	"github.com/thesyncim/vibedb/internal/filterterm"
)

// GROUP BY key encoding.
//
// A group key is a self-delimiting byte string with one property: two scalars
// encode to equal bytes exactly when compareScalar reports them equal. GROUP
// BY can then intern the encoded key through the core's KeyInterner and treat
// interner-identity as group-identity, one hash-and-probe per row, while the
// reference executor partitions by compareScalar directly — the differential
// checks the two partitions match, which is only meaningful because the
// encoding and the order agree by construction.
//
// The tricky case is numbers: equal *values* with different spellings (1 and
// 1.0, 100 and 1e2, 0 and -0) must land in one group. The key therefore
// encodes a number's exact decimal decomposition — sign, arbitrary-precision
// weight, and trimmed significant digits — never its spelling and never a
// float64, matching the value equality compareScalar uses.
//
// Composite keys (GROUP BY over several paths) concatenate each component's
// encoding; every component is self-delimiting, so the concatenation is
// unambiguous.

const (
	gkNull      = 0x00
	gkBool      = 0x01
	gkNumber    = 0x02
	gkString    = 0x03
	gkContainer = 0x04
)

func scalarGroupKeyBytes(s scalar) int64 {
	switch s.kind {
	case kindNull:
		return 1
	case kindBool:
		return 2
	case kindNumber:
		if len(s.num) > 0 {
			if n, ok := plainIntegerGroupKeyBytes(s.num); ok {
				return n
			}
		}
		if s.isInt {
			return int64GroupKeyBytes(s.ival)
		}
		d := filterterm.ParseDecimal(s.num)
		if d.Zero {
			return 2
		}
		var weightBytes int64
		if !d.Weight.Wide {
			weightBytes = compactWeightKeyBytes(d.Weight.Compact)
		} else {
			magnitude := filterterm.WeightLen(&d.Weight)
			weightBytes = 1
			if magnitude != 0 {
				weightBytes = saturatedBytes(
					2+groupKeyUvarintBytes(uint64(magnitude)),
					int64(magnitude),
				)
			}
		}
		digits := saturatedBytes(int64(len(d.IntDigits)), int64(len(d.FracDigits)))
		return saturatedBytes(
			3,
			saturatedBytes(
				weightBytes,
				saturatedBytes(groupKeyUvarintBytes(uint64(digits)), digits),
			),
		)
	case kindString:
		n := int64(len(s.sval))
		return saturatedBytes(
			1+groupKeyUvarintBytes(uint64(n)),
			n,
		)
	default:
		n := int64(len(s.raw))
		return saturatedBytes(
			1+groupKeyUvarintBytes(uint64(n)),
			n,
		)
	}
}

// scalarGroupKeyUpperBound returns a cheap O(1) upper bound on the encoded
// group-key byte length of s without parsing decimal numbers. Callers use it
// to prove whether scratch admission is guaranteed to succeed so encoding can
// run in a single pass instead of sizing then encoding.
func scalarGroupKeyUpperBound(s scalar) int64 {
	switch s.kind {
	case kindNull:
		return 1
	case kindBool:
		return 2
	case kindNumber:
		if s.isInt {
			// Max int64 encoding: tag(1)+nz(1)+sign(1)+weight(5)+len(1)+digits(19) = 28.
			return 28
		}
		// tag(1)+nz(1)+sign(1)+weight_hdr(2+10)+max(exp+1,20)+sig_uvarint(10)+sig
		// Since exp+sig <= len(num), len(num)+48 is an O(1) upper bound.
		return saturatedBytes(int64(len(s.num)), 48)
	case kindString:
		return saturatedBytes(int64(len(s.sval)), 11)
	default:
		return saturatedBytes(int64(len(s.raw)), 11)
	}
}

func compactWeightKeyBytes(compact int64) int64 {
	if compact == 0 {
		return 1
	}
	u := absInt64(compact)
	if u < 10 {
		return 4
	}
	if u < 100 {
		return 5
	}
	d := int64(uintDigits(u))
	// d <= 19 < 0x80, so groupKeyUvarintBytes(d) == 1.
	return 3 + d
}

func int64GroupKeyBytes(v int64) int64 {
	if v == 0 {
		return 2
	}
	u := absInt64(v)
	total := int64(0)
	trailing := int64(0)
	for u > 0 && u%10 == 0 {
		trailing++
		total++
		u /= 10
	}
	for u > 0 {
		total++
		u /= 10
	}
	weight := total - 1 // 0..18
	sigLen := total - trailing
	var weightBytes int64
	switch {
	case weight == 0:
		weightBytes = 1
	case weight < 10:
		weightBytes = 4
	default:
		weightBytes = 5
	}
	// sigLen is in 1..19 (< 0x80), so uvarint is 1 byte.
	return 3 + weightBytes + 1 + sigLen
}

func plainIntegerGroupKeyBytes(num []byte) (int64, bool) {
	if len(num) == 0 {
		return 0, false
	}
	digits := num
	if digits[0] == '-' {
		digits = digits[1:]
		if len(digits) == 0 {
			return 0, false
		}
	}
	if digits[0] == '0' {
		if len(digits) == 1 {
			return 2, true
		}
		return 0, false
	}
	for i := 0; i < len(digits); i++ {
		if digits[i] < '0' || digits[i] > '9' {
			return 0, false
		}
	}
	weight := int64(len(digits) - 1)
	sigEnd := len(digits)
	for sigEnd > 1 && digits[sigEnd-1] == '0' {
		sigEnd--
	}
	sigLen := int64(sigEnd)
	return saturatedBytes(
		3,
		saturatedBytes(
			compactWeightKeyBytes(weight),
			saturatedBytes(groupKeyUvarintBytes(uint64(sigLen)), sigLen),
		),
	), true
}

func groupKeyUvarintBytes(n uint64) int64 {
	if n < 0x80 {
		return 1
	}
	bytes := int64(1)
	for n >= 0x80 {
		bytes++
		n >>= 7
	}
	return bytes
}

// appendGroupKey appends s's group-key encoding to dst and returns it.
func appendGroupKey(dst []byte, s scalar) []byte {
	switch s.kind {
	case kindNull:
		return append(dst, gkNull)
	case kindBool:
		b := byte(0)
		if s.bval {
			b = 1
		}
		return append(dst, gkBool, b)
	case kindNumber:
		if len(s.num) > 0 {
			if out, ok := appendPlainIntegerNumberKey(dst, s.num); ok {
				return out
			}
		}
		if s.isInt {
			return appendInt64NumberKey(dst, s.ival)
		}
		return appendNumberKey(dst, s.num)
	case kindString:
		dst = append(dst, gkString)
		if len(s.sval) < 0x80 {
			dst = append(dst, byte(len(s.sval)))
		} else {
			dst = binary.AppendUvarint(dst, uint64(len(s.sval)))
		}
		return append(dst, s.sval...)
	default:
		dst = append(dst, gkContainer)
		if len(s.raw) < 0x80 {
			dst = append(dst, byte(len(s.raw)))
		} else {
			dst = binary.AppendUvarint(dst, uint64(len(s.raw)))
		}
		return append(dst, s.raw...)
	}
}

func appendPlainIntegerNumberKey(dst, num []byte) ([]byte, bool) {
	if len(num) == 0 {
		return dst, false
	}
	neg := byte(0)
	digits := num
	if digits[0] == '-' {
		neg = 1
		digits = digits[1:]
		if len(digits) == 0 {
			return dst, false
		}
	}
	if digits[0] == '0' {
		if len(digits) == 1 {
			return append(dst, gkNumber, 0x00), true
		}
		return dst, false
	}
	for i := 0; i < len(digits); i++ {
		if digits[i] < '0' || digits[i] > '9' {
			return dst, false
		}
	}
	weight := len(digits) - 1
	sigEnd := len(digits)
	for sigEnd > 1 && digits[sigEnd-1] == '0' {
		sigEnd--
	}
	sig := digits[:sigEnd]
	dst = append(dst, gkNumber, 0x01, neg)
	dst = appendCompactWeightKey(dst, int64(weight))
	if len(sig) < 0x80 {
		dst = append(dst, byte(len(sig)))
	} else {
		dst = binary.AppendUvarint(dst, uint64(len(sig)))
	}
	return append(dst, sig...), true
}

func appendInt64NumberKey(dst []byte, v int64) []byte {
	if v == 0 {
		return append(dst, gkNumber, 0x00)
	}
	neg := byte(0)
	if v < 0 {
		neg = 1
	}
	u := absInt64(v)
	var buf [20]byte
	i := len(buf)
	for u > 0 {
		i--
		buf[i] = byte(u%10) + '0'
		u /= 10
	}
	digits := buf[i:]
	weight := len(digits) - 1 // 0..18
	sigEnd := len(digits)
	for sigEnd > 1 && digits[sigEnd-1] == '0' {
		sigEnd--
	}
	sig := digits[:sigEnd]
	dst = append(dst, gkNumber, 0x01, neg)
	switch {
	case weight == 0:
		dst = append(dst, 0x00)
	case weight < 10:
		dst = append(dst, 0x01, 0x00, 0x01, byte('0'+weight))
	default:
		dst = append(dst, 0x01, 0x00, 0x02, '1', byte('0'+weight-10))
	}
	dst = append(dst, byte(len(sig)))
	return append(dst, sig...)
}

func appendCompactWeightKey(dst []byte, compact int64) []byte {
	if compact == 0 {
		return append(dst, 0x00)
	}
	neg := byte(0)
	if compact < 0 {
		neg = 1
	}
	u := absInt64(compact)
	if u < 10 {
		return append(dst, 0x01, neg, 0x01, byte('0'+u))
	}
	if u < 100 {
		return append(dst, 0x01, neg, 0x02, byte('0'+u/10), byte('0'+u%10))
	}
	var buf [20]byte
	i := len(buf)
	for u > 0 {
		i--
		buf[i] = byte(u%10) + '0'
		u /= 10
	}
	digits := buf[i:]
	dst = append(dst, 0x01, neg, byte(len(digits)))
	return append(dst, digits...)
}

// appendNumberKey encodes a JSON number by its exact decimal decomposition so
// that all spellings of one value share a key. It encodes the sign, the
// weight, and the *concatenated* significant-digit sequence — the same
// sequence compareMagnitude walks — never the integer/fraction split, since
// one value can place its digits either side of the point (1 and 0.1e1 both
// reduce to the sequence "1" at weight 0). A zero carries no sign (−0 and 0 are
// one value). The weight is emitted as its canonical signed decimal integer,
// including the mantissa-position adjustment. Thus exponent spellings on
// opposite sides of an int64 boundary, and spellings that induce an
// arbitrarily long carry or borrow, still share a key exactly when their
// adjusted weights are equal.
func appendNumberKey(dst []byte, num []byte) []byte {
	if out, ok := appendPlainIntegerNumberKey(dst, num); ok {
		return out
	}
	d := filterterm.ParseDecimal(num)
	dst = append(dst, gkNumber)
	if d.Zero {
		return append(dst, 0x00) // zero marker, unsigned
	}
	neg := byte(0)
	if d.Neg {
		neg = 1
	}
	dst = append(dst, 0x01, neg)
	dst = appendWeightKey(dst, d.Weight)
	sigLen := len(d.IntDigits) + len(d.FracDigits)
	if sigLen < 0x80 {
		dst = append(dst, byte(sigLen))
	} else {
		dst = binary.AppendUvarint(dst, uint64(sigLen))
	}
	dst = append(dst, d.IntDigits...)
	return append(dst, d.FracDigits...)
}

// appendWeightKey emits one canonical adjusted decimal weight. It appends
// directly from the weight's source view and fixed tail; no exponent-sized
// intermediate is allocated.
func appendWeightKey(dst []byte, w filterterm.DecimalWeight) []byte {
	if !w.Wide {
		return appendCompactWeightKey(dst, w.Compact)
	}
	n := filterterm.WeightLen(&w)
	if n == 0 {
		return append(dst, 0x00)
	}
	neg := byte(0)
	if w.Neg {
		neg = 1
	}
	dst = append(dst, 0x01, neg)
	dst = binary.AppendUvarint(dst, uint64(n))
	dst = append(dst, w.Prefix...)
	if w.HasMiddle {
		dst = append(dst, w.Middle)
	}
	for i := 0; i < w.FillLen; i++ {
		dst = append(dst, w.Fill)
	}
	start := int(w.TailStart)
	return append(dst, w.Tail[start:start+int(w.TailLen)]...)
}
