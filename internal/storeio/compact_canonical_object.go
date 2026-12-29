package storeio

import (
	"bytes"
	"unicode/utf8"
)

// UnescapeJSONStringInto decodes the body of a JSON string (without surrounding
// quotes) and appends the UTF-8 bytes onto dst. When rejectControl is true,
// unescaped bytes < 0x20 are rejected. Lone UTF-16 surrogates are rejected.
func UnescapeJSONStringInto(inner, dst []byte, rejectControl bool) ([]byte, bool) {
	out := dst
	for i := 0; i < len(inner); i++ {
		c := inner[i]
		if rejectControl && c < 0x20 {
			return nil, false
		}
		if c != '\\' {
			out = append(out, c)
			continue
		}
		i++
		if i >= len(inner) {
			return nil, false
		}
		switch inner[i] {
		case '"', '\\', '/':
			out = append(out, inner[i])
		case 'b':
			out = append(out, '\b')
		case 'f':
			out = append(out, '\f')
		case 'n':
			out = append(out, '\n')
		case 'r':
			out = append(out, '\r')
		case 't':
			out = append(out, '\t')
		case 'u':
			if i+4 >= len(inner) {
				return nil, false
			}
			r1, ok := parseHex4(inner[i+1 : i+5])
			if !ok {
				return nil, false
			}
			i += 4
			if r1 >= 0xD800 && r1 <= 0xDBFF {
				if i+6 >= len(inner) || inner[i+1] != '\\' || inner[i+2] != 'u' {
					return nil, false
				}
				r2, ok := parseHex4(inner[i+3 : i+7])
				if !ok || r2 < 0xDC00 || r2 > 0xDFFF {
					return nil, false
				}
				i += 6
				r1 = 0x10000 + ((r1 - 0xD800) << 10) + (r2 - 0xDC00)
			} else if r1 >= 0xDC00 && r1 <= 0xDFFF {
				return nil, false
			}
			out = utf8.AppendRune(out, r1)
		default:
			return nil, false
		}
	}
	return out, true
}

// unquoteUnionKey returns the unquoted UTF-8 bytes of a canonical JSON string.
// For clean keys without backslashes it borrows quoted[1:len-1] directly.
func unquoteUnionKey(quoted, dst []byte) ([]byte, bool) {
	if len(quoted) < 2 || quoted[0] != '"' || quoted[len(quoted)-1] != '"' {
		return nil, false
	}
	inner := quoted[1 : len(quoted)-1]
	if bytes.IndexByte(inner, '\\') < 0 {
		return inner, utf8.Valid(inner)
	}
	out, ok := UnescapeJSONStringInto(inner, dst, false)
	if !ok || !utf8.Valid(out[len(dst):]) {
		return nil, false
	}
	return out, true
}

func parseHex4(b []byte) (rune, bool) {
	if len(b) != 4 {
		return 0, false
	}
	var v rune
	for _, c := range b {
		v <<= 4
		switch {
		case c >= '0' && c <= '9':
			v |= rune(c - '0')
		case c >= 'a' && c <= 'f':
			v |= rune(c-'a') + 10
		case c >= 'A' && c <= 'F':
			v |= rune(c-'A') + 10
		default:
			return 0, false
		}
	}
	return v, true
}

// SkipJSONWS advances pos past ASCII JSON whitespace bytes.
func SkipJSONWS(src []byte, pos int) int {
	if pos < len(src) && src[pos] > ' ' {
		return pos
	}
	for pos < len(src) {
		switch src[pos] {
		case ' ', '\t', '\r', '\n':
			pos++
		default:
			return pos
		}
	}
	return pos
}

// ScanJSONString scans a JSON string literal starting at src[pos] == '"' within
// src[:end]. It returns the index immediately after the closing quote, whether
// any backslash escape was encountered, and whether the string is well-formed.
func ScanJSONString(src []byte, pos, end int, rejectControl bool) (next int, hasEsc, ok bool) {
	if pos >= end || src[pos] != '"' {
		return -1, false, false
	}
	pos++ // skip opening '"'
	for pos < end {
		c := src[pos]
		if c == '"' {
			return pos + 1, hasEsc, true
		}
		if c == '\\' {
			hasEsc = true
			pos += 2
			if rejectControl && pos > end {
				return -1, true, false
			}
			continue
		}
		if rejectControl && c < 0x20 {
			return -1, hasEsc, false
		}
		pos++
	}
	return -1, hasEsc, false
}

// SkipJSONValue advances past one JSON value within src[:end]. When allowWS is
// true, leading whitespace is skipped and raw control bytes inside strings are
// rejected; otherwise canonical (whitespace-free) framing is assumed.
func SkipJSONValue(src []byte, pos, end int, allowWS bool) int {
	if allowWS {
		pos = SkipJSONWS(src, pos)
	}
	if pos >= end {
		return -1
	}
	switch src[pos] {
	case '"':
		next, _, ok := ScanJSONString(src, pos, end, allowWS)
		if !ok {
			return -1
		}
		return next
	case '{', '[':
		depth := 1
		pos++
		for pos < end {
			switch src[pos] {
			case '"':
				next, _, ok := ScanJSONString(src, pos, end, allowWS)
				if !ok {
					return -1
				}
				pos = next
				continue
			case '{', '[':
				depth++
			case '}', ']':
				depth--
				if depth == 0 {
					return pos + 1
				}
			}
			pos++
		}
		return -1
	default:
		start := pos
		for pos < end {
			c := src[pos]
			if c == ',' || c == '}' || c == ']' || (allowWS && (c == ' ' || c == '\t' || c == '\n' || c == '\r')) {
				break
			}
			pos++
		}
		if allowWS && pos == start {
			return -1
		}
		return pos
	}
}

// scanCanonicalObjectMembers parses top-level "key":value pairs of a canonical
// JSON object without allocating. Keys must be strictly sorted in unquoted
// UTF-8 order. Returns ok=false for non-objects or malformed input.
func scanCanonicalObjectMembers(src []byte, out []unionMember) ([]unionMember, bool) {
	if len(src) < 2 || src[0] != '{' || src[len(src)-1] != '}' {
		return out, false
	}
	if len(src) == 2 {
		return out, true
	}
	pos := 1
	end := len(src) - 1
	for {
		if pos >= end || src[pos] != '"' {
			return out, false
		}
		keyStart := pos
		pos = skipJSONString(src, pos, end)
		if pos < 0 || pos >= end || src[pos] != ':' {
			return out, false
		}
		keyEnd := pos
		pos++
		valStart := pos
		pos = skipCanonicalJSONValue(src, pos, end)
		if pos < 0 {
			return out, false
		}
		valEnd := pos
		out = append(out, unionMember{
			keyStart: uint32(keyStart), keyEnd: uint32(keyEnd),
			valStart: uint32(valStart), valEnd: uint32(valEnd),
		})
		if pos == end {
			return out, true
		}
		if src[pos] != ',' {
			return out, false
		}
		pos++
	}
}

func skipJSONString(src []byte, pos, end int) int {
	next, _, ok := ScanJSONString(src, pos, end, false)
	if !ok {
		return -1
	}
	return next
}

func skipCanonicalJSONValue(src []byte, pos, end int) int {
	return SkipJSONValue(src, pos, end, false)
}

func findCanonicalObjectMember(src, target []byte) (val []byte, found, valid bool) {
	if len(src) < 2 || src[0] != '{' || src[len(src)-1] != '}' {
		return nil, false, false
	}
	if len(src) == 2 {
		return nil, false, true
	}
	var keyBuf [256]byte
	pos := 1
	end := len(src) - 1
	for {
		if pos >= end || src[pos] != '"' {
			return nil, false, false
		}
		keyStart := pos
		pos = skipJSONString(src, pos, end)
		if pos < 0 || pos >= end || src[pos] != ':' {
			return nil, false, false
		}
		keyEnd := pos
		pos++
		valStart := pos
		pos = skipCanonicalJSONValue(src, pos, end)
		if pos < 0 {
			return nil, false, false
		}
		valEnd := pos
		unquoted, ok := unquoteUnionKey(src[keyStart:keyEnd], keyBuf[:0])
		if !ok {
			return nil, false, false
		}
		if bytes.Equal(unquoted, target) {
			val = src[valStart:valEnd]
			found = true
		}
		if pos == end {
			return val, found, true
		}
		if src[pos] != ',' {
			return nil, false, false
		}
		pos++
	}
}
