package pgwire

import (
	"encoding/binary"
	"math"
	"slices"

	"github.com/thesyncim/vibedb/internal/fastconv"
	"github.com/thesyncim/vibedb/internal/pginput"
)

const csb2HexLower = "000102030405060708090a0b0c0d0e0f" +
	"101112131415161718191a1b1c1d1e1f" +
	"202122232425262728292a2b2c2d2e2f" +
	"303132333435363738393a3b3c3d3e3f" +
	"404142434445464748494a4b4c4d4e4f" +
	"505152535455565758595a5b5c5d5e5f" +
	"606162636465666768696a6b6c6d6e6f" +
	"707172737475767778797a7b7c7d7e7f" +
	"808182838485868788898a8b8c8d8e8f" +
	"909192939495969798999a9b9c9d9e9f" +
	"a0a1a2a3a4a5a6a7a8a9aaabacadaeaf" +
	"b0b1b2b3b4b5b6b7b8b9babbbcbdbebf" +
	"c0c1c2c3c4c5c6c7c8c9cacbcccdcecf" +
	"d0d1d2d3d4d5d6d7d8d9dadbdcdddedf" +
	"e0e1e2e3e4e5e6e7e8e9eaebecedeeef" +
	"f0f1f2f3f4f5f6f7f8f9fafbfcfdfeff"

var csb2HexUpperPairs = func() [512]byte {
	var lut [512]byte
	const digits = "0123456789ABCDEF"
	for i := range 256 {
		lut[i*2] = digits[i>>4]
		lut[i*2+1] = digits[i&15]
	}
	return lut
}()

func appendCSB2UUIDText(dst []byte, st *csb2ColState, row int) []byte {
	at := len(dst)
	if cap(dst)-at < 40 {
		dst = slices.Grow(dst, 40)
	}
	return appendCSB2UUIDTextBounded(dst, st, row)
}

func appendCSB2UUIDTextBounded(dst []byte, st *csb2ColState, row int) []byte {
	off := row * 16
	src := st.uuidData[off : off+16]
	_ = src[15]
	upper := st.uuidMode == 1 || (st.uuidMode == 2 && (st.uuidBits[row>>3]>>(uint(row)&7))&1 != 0)
	at := len(dst)
	dst = dst[:at+40]
	out := dst[at : at+40]
	_ = out[39]
	binary.BigEndian.PutUint32(out[0:4], 36)
	out[12], out[17], out[22], out[27] = '-', '-', '-', '-'
	if upper {
		lut := &csb2HexUpperPairs
		for i, o := range [16]uint8{4, 6, 8, 10, 13, 15, 18, 20, 23, 25, 28, 30, 32, 34, 36, 38} {
			j := int(src[i]) * 2
			out[o], out[o+1] = lut[j], lut[j+1]
		}
		return dst
	}
	const lut = csb2HexLower
	j := int(src[0]) * 2
	out[4], out[5] = lut[j], lut[j+1]
	j = int(src[1]) * 2
	out[6], out[7] = lut[j], lut[j+1]
	j = int(src[2]) * 2
	out[8], out[9] = lut[j], lut[j+1]
	j = int(src[3]) * 2
	out[10], out[11] = lut[j], lut[j+1]
	j = int(src[4]) * 2
	out[13], out[14] = lut[j], lut[j+1]
	j = int(src[5]) * 2
	out[15], out[16] = lut[j], lut[j+1]
	j = int(src[6]) * 2
	out[18], out[19] = lut[j], lut[j+1]
	j = int(src[7]) * 2
	out[20], out[21] = lut[j], lut[j+1]
	j = int(src[8]) * 2
	out[23], out[24] = lut[j], lut[j+1]
	j = int(src[9]) * 2
	out[25], out[26] = lut[j], lut[j+1]
	j = int(src[10]) * 2
	out[28], out[29] = lut[j], lut[j+1]
	j = int(src[11]) * 2
	out[30], out[31] = lut[j], lut[j+1]
	j = int(src[12]) * 2
	out[32], out[33] = lut[j], lut[j+1]
	j = int(src[13]) * 2
	out[34], out[35] = lut[j], lut[j+1]
	j = int(src[14]) * 2
	out[36], out[37] = lut[j], lut[j+1]
	j = int(src[15]) * 2
	out[38], out[39] = lut[j], lut[j+1]
	return dst
}

func appendCSB2Float8TextBounded(dst []byte, v float64) []byte {
	// Exact tenths in this range round-trip through the integer representation.
	abs := math.Abs(v)
	if abs >= 0.1 && abs < 1e6 {
		t := int64(math.Round(v * 10))
		if float64(t)/10 == v {
			at := len(dst)
			dst = dst[:at+28]
			out := dst[at : at+28]
			_ = out[27]
			p := 4
			if t < 0 {
				out[p] = '-'
				p++
				t = -t
			}
			u := uint64(t)
			q := u / 10
			rem := byte('0' + (u - q*10))
			var tmp [12]byte
			tp := len(tmp)
			if q == 0 {
				tp--
				tmp[tp] = '0'
			} else {
				for q >= 100 {
					q2 := q / 100
					r := (q - q2*100) * 2
					tp -= 2
					tmp[tp], tmp[tp+1] = fastconv.DigitPairs[r], fastconv.DigitPairs[r+1]
					q = q2
				}
				if q >= 10 {
					r := q * 2
					tp -= 2
					tmp[tp], tmp[tp+1] = fastconv.DigitPairs[r], fastconv.DigitPairs[r+1]
				} else {
					tp--
					tmp[tp] = byte('0' + q)
				}
			}
			p += copy(out[p:], tmp[tp:])
			if rem != '0' {
				out[p] = '.'
				out[p+1] = rem
				p += 2
			}
			out[0], out[1], out[2], out[3] = 0, 0, 0, byte(p-4)
			return dst[:at+p]
		}
	}
	return appendFloat8TextField(dst, v)
}

func appendFloat8TextField(dst []byte, v float64) []byte {
	at := len(dst)
	dst = pginput.AppendFloat8(append(dst, 0, 0, 0, 0), v)
	dst[at+3] = byte(len(dst) - at - 4)
	return dst
}

func appendCSB2DecimalFORTextBounded(dst []byte, mant int64, scale uint8) []byte {
	neg := mant < 0
	u := uint64(mant)
	if neg {
		u = 0 - u
	}
	if scale == 2 && u < 1_000_000_000 {
		at := len(dst)
		dst = dst[:at+24]
		out := dst[at : at+24]
		_ = out[23]
		p := 4
		if neg {
			out[p] = '-'
			p++
		}
		whole := u / 100
		frac := (u - whole*100) * 2
		if whole == 0 {
			out[p], out[p+1], out[p+2], out[p+3] = '0', '.', fastconv.DigitPairs[frac], fastconv.DigitPairs[frac+1]
			p += 4
		} else {
			var tmp [12]byte
			tp := len(tmp)
			for whole >= 100 {
				q := whole / 100
				r := (whole - q*100) * 2
				tp -= 2
				tmp[tp], tmp[tp+1] = fastconv.DigitPairs[r], fastconv.DigitPairs[r+1]
				whole = q
			}
			if whole >= 10 {
				r := whole * 2
				tp -= 2
				tmp[tp], tmp[tp+1] = fastconv.DigitPairs[r], fastconv.DigitPairs[r+1]
			} else {
				tp--
				tmp[tp] = byte('0' + whole)
			}
			p += copy(out[p:], tmp[tp:])
			out[p], out[p+1], out[p+2] = '.', fastconv.DigitPairs[frac], fastconv.DigitPairs[frac+1]
			p += 3
		}
		out[0], out[1], out[2], out[3] = 0, 0, 0, byte(p-4)
		return dst[:at+p]
	}
	return appendScaledIntNumericText(dst, mant, int(scale), false)
}

func appendCSB2BytesField(dst, raw []byte, op wireOp, end int) ([]byte, error) {
	switch op {
	case opString, opJSON, opNumeric:
		if len(dst)+4+len(raw) > end {
			return dst, rowTooLarge()
		}
		return appendField(dst, raw), nil
	case opJSONBBinary:
		if len(dst)+5+len(raw) > end {
			return dst, rowTooLarge()
		}
		return append(append(appendUint32(dst, uint32(1+len(raw))), 1), raw...), nil
	case opNumericBinary:
		return appendCSB2DecimalField(dst, raw, op, end)
	default:
		return appendParsedField(dst, raw, op, end)
	}
}

func appendCSB2DecimalField(dst, raw []byte, op wireOp, end int) ([]byte, error) {
	switch op {
	case opNumeric:
		if hasExponent(raw) {
			at := len(dst)
			dst = append(dst, 0, 0, 0, 0)
			dst = appendCSB2PositionalNumeric(dst, raw)
			n := len(dst) - at - 4
			if len(dst) > end {
				return dst[:at], rowTooLarge()
			}
			binary.BigEndian.PutUint32(dst[at:], uint32(n))
			return dst, nil
		}
		if len(dst)+4+len(raw) > end {
			return dst, rowTooLarge()
		}
		return appendField(dst, raw), nil
	case opString, opJSON:
		if len(dst)+4+len(raw) > end {
			return dst, rowTooLarge()
		}
		return appendField(dst, raw), nil
	case opNumericBinary:
		if neg, digits, scale, ok := parsePlainDecimalBytes(raw); ok {
			return appendNumericField(dst, neg, digits, scale), nil
		}
		spec, err := parsePGNumericSpec(raw)
		if err != nil {
			return dst, cellNotBinary()
		}
		if len(dst)+4+spec.wireLen > end {
			return dst, rowTooLarge()
		}
		return appendPGNumericBinarySpec(appendUint32(dst, uint32(spec.wireLen)), spec), nil
	default:
		return appendParsedField(dst, raw, op, end)
	}
}

func appendCSB2PositionalNumeric(dst, raw []byte) []byte {
	e := -1
	for i, c := range raw {
		if c == 'e' || c == 'E' {
			e = i
			break
		}
	}
	if e < 0 {
		return append(dst, raw...)
	}
	mant, exp := raw[:e], raw[e+1:]
	negExp := false
	if len(exp) > 0 && (exp[0] == '+' || exp[0] == '-') {
		negExp = exp[0] == '-'
		exp = exp[1:]
	}
	if len(exp) == 0 || len(exp) > 9 {
		return append(dst, raw...)
	}
	shift := 0
	for _, c := range exp {
		if c < '0' || c > '9' {
			return append(dst, raw...)
		}
		shift = shift*10 + int(c-'0')
	}
	if negExp {
		shift = -shift
	}
	neg := false
	if len(mant) > 0 && mant[0] == '-' {
		neg = true
		mant = mant[1:]
	}
	intPart, fracPart := mant, mant[:0]
	for i, c := range mant {
		if c == '.' {
			intPart, fracPart = mant[:i], mant[i+1:]
			break
		}
	}
	if len(intPart) == 0 {
		return append(dst, raw...)
	}
	for _, c := range intPart {
		if c < '0' || c > '9' {
			return append(dst, raw...)
		}
	}
	for _, c := range fracPart {
		if c < '0' || c > '9' {
			return append(dst, raw...)
		}
	}
	nd := len(intPart) + len(fracPart)
	point := len(intPart) + shift
	digit := func(i int) byte {
		if i < len(intPart) {
			return intPart[i]
		}
		return fracPart[i-len(intPart)]
	}
	allZero := true
	for i := range nd {
		if digit(i) != '0' {
			allZero = false
			break
		}
	}
	if allZero {
		return append(dst, '0')
	}
	if neg {
		dst = append(dst, '-')
	}
	if point <= 0 {
		dst = append(dst, '0', '.')
		for range -point {
			dst = append(dst, '0')
		}
		for i := range nd {
			dst = append(dst, digit(i))
		}
		return dst
	}
	start := 0
	for start < nd-1 && start < point-1 && digit(start) == '0' {
		start++
	}
	if point >= nd {
		for i := start; i < nd; i++ {
			dst = append(dst, digit(i))
		}
		for range point - nd {
			dst = append(dst, '0')
		}
		return dst
	}
	for i := start; i < point; i++ {
		dst = append(dst, digit(i))
	}
	dst = append(dst, '.')
	for i := point; i < nd; i++ {
		dst = append(dst, digit(i))
	}
	return dst
}

func parsePlainDecimalBytes(number []byte) (neg bool, digits uint64, scale int, ok bool) {
	if len(number) == 0 {
		return false, 0, 0, false
	}
	i := 0
	if number[0] == '-' {
		neg = true
		i = 1
	} else if number[0] == '+' {
		i = 1
	}
	if i >= len(number) {
		return false, 0, 0, false
	}
	seenDot := false
	seenDigit := false
	digitCount := 0
	for ; i < len(number); i++ {
		c := number[i]
		if c == '.' {
			if seenDot {
				return false, 0, 0, false
			}
			seenDot = true
			continue
		}
		if c < '0' || c > '9' {
			return false, 0, 0, false
		}
		seenDigit = true
		if digits != 0 || c != '0' {
			digitCount++
			if digitCount > 16 {
				return false, 0, 0, false
			}
			digits = digits*10 + uint64(c-'0')
		}
		if seenDot {
			scale++
		}
	}
	if !seenDigit {
		return false, 0, 0, false
	}
	if digits == 0 {
		return false, 0, scale, true
	}
	return neg, digits, scale, true
}
