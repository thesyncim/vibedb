package storeio

import (
	"math"
	"strconv"
	"unicode/utf8"
)

type jsonValKind uint8

const (
	jvNull jsonValKind = iota
	jvInt
	jvFloat
	jvBool
	jvString
	jvOther
)

type jsonKV struct {
	key  []byte
	raw  []byte
	kind jsonValKind
	iv   int64
	fv   float64
	bv   bool
	sv   []byte
}

func skipJSONWS(b []byte, i int) int {
	for i < len(b) {
		switch b[i] {
		case ' ', '\t', '\n', '\r':
			i++
		default:
			return i
		}
	}
	return i
}

func scanJSONStringEnd(b []byte, start int) (end int, hasEsc bool, err error) {
	i := start + 1
	for i < len(b) {
		c := b[i]
		if c == '"' {
			return i + 1, hasEsc, nil
		}
		if c == '\\' {
			hasEsc = true
			i += 2
			if i > len(b) {
				return 0, false, ErrShredCorrupt
			}
			continue
		}
		if c < 0x20 {
			return 0, false, ErrShredCorrupt
		}
		i++
	}
	return 0, false, ErrShredCorrupt
}

func unescapeJSONInto(dst []byte, raw []byte) ([]byte, error) {
	// raw excludes outer quotes.
	i := 0
	for i < len(raw) {
		c := raw[i]
		if c != '\\' {
			dst = append(dst, c)
			i++
			continue
		}
		if i+1 >= len(raw) {
			return nil, ErrShredCorrupt
		}
		i++
		switch raw[i] {
		case '"', '\\', '/':
			dst = append(dst, raw[i])
			i++
		case 'b':
			dst = append(dst, '\b')
			i++
		case 'f':
			dst = append(dst, '\f')
			i++
		case 'n':
			dst = append(dst, '\n')
			i++
		case 'r':
			dst = append(dst, '\r')
			i++
		case 't':
			dst = append(dst, '\t')
			i++
		case 'u':
			if i+5 > len(raw) {
				return nil, ErrShredCorrupt
			}
			r1, ok := vjsParseHex4(raw[i+1 : i+5])
			if !ok {
				return nil, ErrShredCorrupt
			}
			i += 5
			if r1 >= 0xD800 && r1 <= 0xDBFF && i+6 <= len(raw) && raw[i] == '\\' && raw[i+1] == 'u' {
				if r2, ok2 := vjsParseHex4(raw[i+2 : i+6]); ok2 && r2 >= 0xDC00 && r2 <= 0xDFFF {
					r1 = 0x10000 + ((r1 - 0xD800) << 10) + (r2 - 0xDC00)
					i += 6
				}
			}
			dst = utf8.AppendRune(dst, r1)
		default:
			return nil, ErrShredCorrupt
		}
	}
	return dst, nil
}

func vjsParseHex4(b []byte) (rune, bool) {
	var v rune
	for _, c := range b {
		v <<= 4
		switch {
		case c >= '0' && c <= '9':
			v |= rune(c - '0')
		case c >= 'a' && c <= 'f':
			v |= rune(c - 'a' + 10)
		case c >= 'A' && c <= 'F':
			v |= rune(c - 'A' + 10)
		default:
			return 0, false
		}
	}
	return v, true
}

func skipJSONCompound(b []byte, i int) (int, error) {
	depth := 0
	for i < len(b) {
		c := b[i]
		if c == '"' {
			end, _, err := scanJSONStringEnd(b, i)
			if err != nil {
				return 0, err
			}
			i = end
			continue
		}
		if c == '{' || c == '[' {
			depth++
		} else if c == '}' || c == ']' {
			depth--
			if depth == 0 {
				return i + 1, nil
			}
		}
		i++
	}
	return 0, ErrShredCorrupt
}

func isNegZeroRaw(raw []byte) bool {
	return len(raw) == 2 && raw[0] == '-' && raw[1] == '0'
}

func parseJSONValue(b []byte, i int, unesc *[]byte) (next int, raw []byte, kind jsonValKind, iv int64, fv float64, bv bool, sv []byte, err error) {
	if i >= len(b) {
		return 0, nil, 0, 0, 0, false, nil, ErrShredCorrupt
	}
	switch b[i] {
	case '"':
		end, hasEsc, err := scanJSONStringEnd(b, i)
		if err != nil {
			return 0, nil, 0, 0, 0, false, nil, err
		}
		raw = b[i:end]
		if !hasEsc {
			sv = b[i+1 : end-1]
		} else {
			base := len(*unesc)
			*unesc, err = unescapeJSONInto(*unesc, b[i+1:end-1])
			if err != nil {
				return 0, nil, 0, 0, 0, false, nil, err
			}
			sv = (*unesc)[base:]
		}
		return end, raw, jvString, 0, 0, false, sv, nil
	case 't':
		if i+4 <= len(b) && string(b[i:i+4]) == "true" {
			return i + 4, b[i : i+4], jvBool, 0, 0, true, nil, nil
		}
		return 0, nil, 0, 0, 0, false, nil, ErrShredCorrupt
	case 'f':
		if i+5 <= len(b) && string(b[i:i+5]) == "false" {
			return i + 5, b[i : i+5], jvBool, 0, 0, false, nil, nil
		}
		return 0, nil, 0, 0, 0, false, nil, ErrShredCorrupt
	case 'n':
		if i+4 <= len(b) && string(b[i:i+4]) == "null" {
			return i + 4, b[i : i+4], jvNull, 0, 0, false, nil, nil
		}
		return 0, nil, 0, 0, 0, false, nil, ErrShredCorrupt
	case '{', '[':
		end, err := skipJSONCompound(b, i)
		if err != nil {
			return 0, nil, 0, 0, 0, false, nil, err
		}
		return end, b[i:end], jvOther, 0, 0, false, nil, nil
	default:
		end := i
		isFloat := false
		for end < len(b) {
			c := b[end]
			if c == '.' || c == 'e' || c == 'E' {
				isFloat = true
			}
			if (c >= '0' && c <= '9') || c == '-' || c == '+' || c == '.' || c == 'e' || c == 'E' {
				end++
				continue
			}
			break
		}
		if end == i {
			return 0, nil, 0, 0, 0, false, nil, ErrShredCorrupt
		}
		raw = b[i:end]
		if !isFloat && !isNegZeroRaw(raw) {
			if x, ok := parseInt64Bytes(raw); ok {
				return end, raw, jvInt, x, 0, false, nil, nil
			}
		}
		f, err := parseFloat64Bytes(raw)
		if err != nil {
			return 0, nil, 0, 0, 0, false, nil, ErrShredCorrupt
		}
		return end, raw, jvFloat, 0, f, false, nil, nil
	}
}

func parseInt64Bytes(b []byte) (int64, bool) {
	if len(b) == 0 {
		return 0, false
	}
	neg := false
	i := 0
	if b[0] == '-' {
		neg = true
		i = 1
		if i == len(b) {
			return 0, false
		}
	}
	var u uint64
	const maxPos = uint64(math.MaxInt64)
	const maxNeg = uint64(math.MaxInt64) + 1
	for ; i < len(b); i++ {
		d := b[i] - '0'
		if d > 9 {
			return 0, false
		}
		if u > (maxNeg-uint64(d))/10 {
			return 0, false
		}
		u = u*10 + uint64(d)
	}
	if neg {
		if u > maxNeg {
			return 0, false
		}
		if u == maxNeg {
			return math.MinInt64, true
		}
		return -int64(u), true
	}
	if u > maxPos {
		return 0, false
	}
	return int64(u), true
}

func parseFloat64Bytes(b []byte) (float64, error) {
	return strconv.ParseFloat(string(b), 64)
}

func scanJSONObject(b []byte, fn func(key, rawVal []byte, kind jsonValKind, iv int64, fv float64, bv bool, sv []byte), unesc *[]byte) error {
	i := skipJSONWS(b, 0)
	if i >= len(b) || b[i] != '{' {
		return ErrShredCorrupt
	}
	i = skipJSONWS(b, i+1)
	if i >= len(b) {
		return ErrShredCorrupt
	}
	if b[i] == '}' {
		return nil
	}
	for {
		if i >= len(b) || b[i] != '"' {
			return ErrShredCorrupt
		}
		kEnd, kEsc, err := scanJSONStringEnd(b, i)
		if err != nil {
			return err
		}
		var key []byte
		if !kEsc {
			key = b[i+1 : kEnd-1]
		} else {
			base := len(*unesc)
			*unesc, err = unescapeJSONInto(*unesc, b[i+1:kEnd-1])
			if err != nil {
				return err
			}
			key = (*unesc)[base:]
		}
		i = skipJSONWS(b, kEnd)
		if i >= len(b) || b[i] != ':' {
			return ErrShredCorrupt
		}
		i = skipJSONWS(b, i+1)
		next, rawVal, kind, iv, fv, bv, sv, err := parseJSONValue(b, i, unesc)
		if err != nil {
			return err
		}
		fn(key, rawVal, kind, iv, fv, bv, sv)
		i = skipJSONWS(b, next)
		if i >= len(b) {
			return ErrShredCorrupt
		}
		if b[i] == '}' {
			return nil
		}
		if b[i] != ',' {
			return ErrShredCorrupt
		}
		i = skipJSONWS(b, i+1)
	}
}

func scanJSONObjectKinds(b []byte, fn func(key []byte, kind jsonValKind), unesc *[]byte) error {
	i := skipJSONWS(b, 0)
	if i >= len(b) || b[i] != '{' {
		return ErrShredCorrupt
	}
	i = skipJSONWS(b, i+1)
	if i >= len(b) {
		return ErrShredCorrupt
	}
	if b[i] == '}' {
		return nil
	}
	for {
		if i >= len(b) || b[i] != '"' {
			return ErrShredCorrupt
		}
		kEnd, kEsc, err := scanJSONStringEnd(b, i)
		if err != nil {
			return err
		}
		var key []byte
		if !kEsc {
			key = b[i+1 : kEnd-1]
		} else {
			base := len(*unesc)
			*unesc, err = unescapeJSONInto(*unesc, b[i+1:kEnd-1])
			if err != nil {
				return err
			}
			key = (*unesc)[base:]
		}
		i = skipJSONWS(b, kEnd)
		if i >= len(b) || b[i] != ':' {
			return ErrShredCorrupt
		}
		i = skipJSONWS(b, i+1)
		if i >= len(b) {
			return ErrShredCorrupt
		}
		var kind jsonValKind
		switch b[i] {
		case '"':
			end, _, err := scanJSONStringEnd(b, i)
			if err != nil {
				return err
			}
			i, kind = end, jvString
		case 't':
			if i+4 > len(b) || string(b[i:i+4]) != "true" {
				return ErrShredCorrupt
			}
			i, kind = i+4, jvBool
		case 'f':
			if i+5 > len(b) || string(b[i:i+5]) != "false" {
				return ErrShredCorrupt
			}
			i, kind = i+5, jvBool
		case 'n':
			if i+4 > len(b) || string(b[i:i+4]) != "null" {
				return ErrShredCorrupt
			}
			i, kind = i+4, jvNull
		case '{', '[':
			end, err := skipJSONCompound(b, i)
			if err != nil {
				return err
			}
			i, kind = end, jvOther
		default:
			start := i
			isFloat := false
			for i < len(b) {
				c := b[i]
				if c == '.' || c == 'e' || c == 'E' {
					isFloat = true
				}
				if (c >= '0' && c <= '9') || c == '-' || c == '+' || c == '.' || c == 'e' || c == 'E' {
					i++
					continue
				}
				break
			}
			if i == start {
				return ErrShredCorrupt
			}
			if isFloat || isNegZeroRaw(b[start:i]) {
				kind = jvFloat
			} else if _, ok := parseInt64Bytes(b[start:i]); ok {
				kind = jvInt
			} else {
				kind = jvFloat
			}
		}
		fn(key, kind)
		i = skipJSONWS(b, i)
		if i >= len(b) {
			return ErrShredCorrupt
		}
		if b[i] == '}' {
			return nil
		}
		if b[i] != ',' {
			return ErrShredCorrupt
		}
		i = skipJSONWS(b, i+1)
	}
}

func appendJSONString(dst []byte, s []byte) []byte {
	dst = append(dst, '"')
	const hex = "0123456789abcdef"
	start := 0
	for i := range s {
		c := s[i]
		if c >= 0x20 && c != '"' && c != '\\' {
			continue
		}
		dst = append(dst, s[start:i]...)
		switch c {
		case '"':
			dst = append(dst, '\\', '"')
		case '\\':
			dst = append(dst, '\\', '\\')
		case '\b':
			dst = append(dst, '\\', 'b')
		case '\f':
			dst = append(dst, '\\', 'f')
		case '\n':
			dst = append(dst, '\\', 'n')
		case '\r':
			dst = append(dst, '\\', 'r')
		case '\t':
			dst = append(dst, '\\', 't')
		default:
			dst = append(dst, '\\', 'u', '0', '0', hex[c>>4], hex[c&15])
		}
		start = i + 1
	}
	dst = append(dst, s[start:]...)
	return append(dst, '"')
}
