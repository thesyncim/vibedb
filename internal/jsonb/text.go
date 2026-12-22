package jsonb

import "encoding/binary"

// AppendText appends PostgreSQL's jsonb output text for v: ", " between
// elements, ": " after keys, numbers as numeric_out spells them and strings
// escaped as escape_json does. It is the jsonb text and binary wire payload
// (the binary form adds a leading version byte 1).
func (v Value) AppendText(dst []byte) []byte {
	if len(v) == 0 {
		return dst
	}
	switch v[0] & 0xf0 {
	case 0x00:
		switch v[0] {
		case tagNull:
			return append(dst, "null"...)
		case tagFalse:
			return append(dst, "false"...)
		case tagTrue:
			return append(dst, "true"...)
		}
	case tagSmallInt, tagInt, tagDecimal, tagScaled:
		return appendNumberText(dst, decodeNumber(v))
	case tagShortStr, tagString:
		s, _ := v.Str()
		return appendQuoted(dst, s)
	case tagArray:
		n := v.Len()
		dst = append(dst, '[')
		for i := 0; i < n; i++ {
			if i > 0 {
				dst = append(dst, ',', ' ')
			}
			e, ok := v.Index(i)
			if !ok {
				break
			}
			dst = e.AppendText(dst)
		}
		return append(dst, ']')
	case tagObject:
		n := v.Len()
		dst = append(dst, '{')
		for i := 0; i < n; i++ {
			if i > 0 {
				dst = append(dst, ',', ' ')
			}
			k, val, ok := v.Pair(i)
			if !ok {
				break
			}
			dst = appendQuoted(dst, k)
			dst = append(dst, ':', ' ')
			dst = val.AppendText(dst)
		}
		return append(dst, '}')
	}
	return dst
}

// AppendUnquoted appends the ->> / #>> text of v: a string's own bytes,
// any other value's jsonb text. The caller maps a JSON null to SQL NULL.
func (v Value) AppendUnquoted(dst []byte) []byte {
	if s, ok := v.Str(); ok {
		return append(dst, s...)
	}
	return v.AppendText(dst)
}

// TextLen returns len(v.AppendText(nil)) without writing.
func (v Value) TextLen() int {
	var buf [64]byte
	if len(v) == 0 {
		return 0
	}
	switch v[0] & 0xf0 {
	case 0x00:
		switch v[0] {
		case tagNull, tagTrue:
			return 4
		case tagFalse:
			return 5
		}
	case tagSmallInt, tagInt, tagScaled:
		return len(appendNumberText(buf[:0], decodeNumber(v)))
	case tagDecimal:
		n := decodeNumber(v)
		size := 0
		if n.neg && n.n > 0 {
			size++
		}
		if n.point <= 0 || n.n == 0 {
			size++
		} else {
			size += n.point
		}
		if n.scale > 0 {
			size += 1 + n.scale
		}
		return size
	case tagShortStr, tagString:
		s, _ := v.Str()
		return quotedLen(s)
	case tagArray:
		n := v.Len()
		size := 2
		if n > 1 {
			size += 2 * (n - 1)
		}
		for i := 0; i < n; i++ {
			e, ok := v.Index(i)
			if !ok {
				break
			}
			size += e.TextLen()
		}
		return size
	case tagObject:
		n := v.Len()
		size := 2
		if n > 1 {
			size += 2 * (n - 1)
		}
		for i := 0; i < n; i++ {
			k, val, ok := v.Pair(i)
			if !ok {
				break
			}
			size += quotedLen(k) + 2 + val.TextLen()
		}
		return size
	}
	return 0
}

// escapeTable maps bytes that escape_json rewrites to their escape letter,
// 'u' for \u00XX.
var escapeTable = func() (t [256]byte) {
	for c := 0; c < 0x20; c++ {
		t[c] = 'u'
	}
	t['\b'] = 'b'
	t['\f'] = 'f'
	t['\n'] = 'n'
	t['\r'] = 'r'
	t['\t'] = 't'
	t['"'] = '"'
	t['\\'] = '\\'
	return
}()

const hexDigits = "0123456789abcdef"

func scanEscapeScalar(s []byte, i int) int {
	for i+8 <= len(s) {
		x := binary.LittleEndian.Uint64(s[i:])
		q := x ^ (lsb * '"')
		b := x ^ (lsb * '\\')
		if ((q-lsb)&^q|(b-lsb)&^b|(x-lsb*0x20)&^x)&msb != 0 {
			break
		}
		i += 8
	}
	for i < len(s) {
		if escapeTable[s[i]] != 0 {
			return i
		}
		i++
	}
	return i
}

func scanEscape(s []byte, i int) int {
	if len(s)-i >= 16 {
		return scanEscapeLong(s, i)
	}
	return scanEscapeScalar(s, i)
}

func appendQuoted(dst, s []byte) []byte {
	dst = append(dst, '"')
	i := scanEscape(s, 0)
	if i == len(s) {
		dst = append(dst, s...)
		return append(dst, '"')
	}
	start := 0
	for i < len(s) {
		c := s[i]
		e := escapeTable[c]
		dst = append(dst, s[start:i]...)
		if e == 'u' {
			dst = append(dst, '\\', 'u', '0', '0', hexDigits[c>>4], hexDigits[c&0xf])
		} else {
			dst = append(dst, '\\', e)
		}
		start = i + 1
		i = scanEscape(s, start)
	}
	dst = append(dst, s[start:]...)
	return append(dst, '"')
}

func quotedLen(s []byte) int {
	n := len(s) + 2
	i := scanEscape(s, 0)
	for i < len(s) {
		if escapeTable[s[i]] == 'u' {
			n += 5
		} else {
			n++
		}
		i = scanEscape(s, i+1)
	}
	return n
}
