package replication

import (
	"encoding/binary"
	"math"
)

func scanJSONNumberTail(src []byte, i int) int {
	n := len(src)
	for i < n {
		d := src[i]
		if (d >= '0' && d <= '9') || d == '.' || d == 'e' || d == 'E' || d == '+' || d == '-' {
			i++
			continue
		}
		break
	}
	return i
}

func scanJSONStringEndScalar(src []byte, start int) int {
	if start >= len(src) || src[start] != '"' {
		return -1
	}
	return scanJSONStringTailScalar(src, start+1)
}

func scanJSONStringTailScalar(src []byte, i int) int {
	n := len(src)
	for i < n {
		c := src[i]
		if c == '"' {
			return i + 1
		}
		if c == '\\' {
			i += 2
			if i > n {
				return -1
			}
			continue
		}
		i++
	}
	return -1
}

func scanJSONValue(src []byte, start int) int {
	n := len(src)
	if start >= n {
		return -1
	}
	c := src[start]
	if c == '"' {
		return scanJSONStringEnd(src, start)
	}
	if c >= '0' && c <= '9' {
		return scanJSONNumberTail(src, start+1)
	}
	return scanJSONValueSlow(src, start)
}

func scanJSONValueSlow(src []byte, start int) int {
	n := len(src)
	if start >= n {
		return -1
	}
	switch src[start] {
	case '-':
		return scanJSONNumberTail(src, start+1)
	case '[':
		depth := 0
		i := start
		for i < n {
			ch := src[i]
			if ch == '"' {
				e := scanJSONStringEnd(src, i)
				if e < 0 {
					return -1
				}
				i = e
				continue
			}
			if ch == '[' {
				depth++
			} else if ch == ']' {
				depth--
				if depth == 0 {
					return i + 1
				}
			}
			i++
		}
		return -1
	case 't':
		if start+4 <= n && binary.LittleEndian.Uint32(src[start:start+4]) == 0x65757274 { // "true"
			return start + 4
		}
		return -1
	case 'f':
		if start+5 <= n && binary.LittleEndian.Uint32(src[start:start+4]) == 0x736c6166 && src[start+4] == 'e' { // "false"
			return start + 5
		}
		return -1
	case 'n':
		if start+4 <= n && binary.LittleEndian.Uint32(src[start:start+4]) == 0x6c6c756e { // "null"
			return start + 4
		}
		return -1
	default:
		return -1
	}
}

func parseCanonicalIntStrict(b []byte) (int64, bool) {
	n := len(b)
	if n == 0 || n > 18 || b[0] < '0' || b[0] > '9' || (n > 1 && b[0] == '0') {
		return parseCanonicalIntSlow(b)
	}
	u := int64(b[0] - '0')
	for i := 1; i < n; i++ {
		c := b[i]
		if c < '0' || c > '9' {
			return 0, false
		}
		u = u*10 + int64(c-'0')
	}
	return u, true
}

func parseCanonicalIntSlow(b []byte) (int64, bool) {
	n := len(b)
	if n == 0 || n > 20 {
		return 0, false
	}
	c0 := b[0]
	neg := false
	i := 0
	if c0 == '-' {
		neg = true
		i = 1
		if i >= n {
			return 0, false
		}
	}
	if n-i > 1 && b[i] == '0' {
		return 0, false
	}
	var u uint64
	const maxPos = uint64(1)<<63 - 1
	const maxNeg = uint64(1) << 63
	for ; i < n; i++ {
		c := b[i]
		if c < '0' || c > '9' {
			return 0, false
		}
		d := uint64(c - '0')
		if neg {
			if u > (maxNeg-d)/10 {
				return 0, false
			}
		} else {
			if u > (maxPos-d)/10 {
				return 0, false
			}
		}
		u = u*10 + d
	}
	if neg {
		if u == 0 {
			return 0, false // preserve "-0"
		}
		if u == maxNeg {
			return math.MinInt64, true
		}
		return -int64(u), true
	}
	return int64(u), true
}

func appendSignedInt(dst []byte, v int64) []byte {
	neg := v < 0
	u := uint64(v)
	if neg {
		u = 0 - u
	}
	return appendUintDecimal(dst, u, 0, neg)
}

func appendUintDecimal(dst []byte, u uint64, padWidth uint8, neg bool) []byte {
	var buf [24]byte
	pos := len(buf)
	if u == 0 {
		pos--
		buf[pos] = '0'
	} else {
		for u > 0 {
			pos--
			buf[pos] = byte('0' + u%10)
			u /= 10
		}
	}
	for len(buf)-pos < int(padWidth) {
		pos--
		buf[pos] = '0'
	}
	if neg {
		pos--
		buf[pos] = '-'
	}
	return append(dst, buf[pos:]...)
}
