package sqlfunc

import (
	"bytes"
	"fmt"
	"unicode/utf16"
	"unicode/utf8"
)

// appendArrayToString formats either a JSON array (`["a","b"]`) or a
// PostgreSQL text array (`{a,b,"c,d",NULL}`) directly into dst separated by
// sep, with 0 B/op, 0 allocs/op.
//
// If hasNullStr is false, NULL elements are omitted (matching PostgreSQL's
// 2-argument array_to_string). If hasNullStr is true, NULL elements are
// replaced by nullStr.
func appendArrayToString(dst, raw, sep, nullStr []byte, hasNullStr bool) ([]byte, error) {
	s := trimASCIISpace(raw)
	if len(s) < 2 {
		return dst, fmt.Errorf("%w: array_to_string expects JSON [...] or PostgreSQL {...} array", ErrTypeMismatch)
	}
	startLen := len(dst)
	switch s[0] {
	case '[':
		if s[len(s)-1] != ']' {
			return dst, fmt.Errorf("%w: malformed JSON array", ErrTypeMismatch)
		}
		var wrote bool
		var err error
		dst, _, err = walkJSONArrayToString(dst, s, sep, nullStr, hasNullStr, startLen, &wrote, 0)
		return dst, err
	case '{':
		if s[len(s)-1] != '}' {
			return dst, fmt.Errorf("%w: malformed PostgreSQL array", ErrTypeMismatch)
		}
		var wrote bool
		var err error
		dst, _, err = walkPGArrayToString(dst, s, sep, nullStr, hasNullStr, startLen, &wrote, 0)
		return dst, err
	default:
		return dst, fmt.Errorf("%w: array_to_string expects JSON [...] or PostgreSQL {...} array", ErrTypeMismatch)
	}
}

// countArrayElements counts the number of elements in a JSON `[...]` or
// PostgreSQL `{...}` array at 0 B/op, 0 allocs/op.
// If topLevelOnly is true, returns the length of dimension 1 (for array_length);
// if false, returns total leaf cardinality across nested arrays (for cardinality).
func countArrayElements(raw []byte, topLevelOnly bool) (int64, error) {
	s := trimASCIISpace(raw)
	if len(s) < 2 {
		return 0, fmt.Errorf("%w: expected JSON [...] or PostgreSQL {...} array", ErrTypeMismatch)
	}
	switch s[0] {
	case '[':
		if s[len(s)-1] != ']' {
			return 0, fmt.Errorf("%w: malformed JSON array", ErrTypeMismatch)
		}
		n, end, err := countJSONArray(s, topLevelOnly, 0)
		if err != nil {
			return 0, err
		}
		if len(trimASCIISpace(s[end:])) != 0 {
			return 0, fmt.Errorf("%w: trailing bytes after JSON array", ErrTypeMismatch)
		}
		return n, nil
	case '{':
		if s[len(s)-1] != '}' {
			return 0, fmt.Errorf("%w: malformed PostgreSQL array", ErrTypeMismatch)
		}
		n, end, err := countPGArray(s, topLevelOnly, 0)
		if err != nil {
			return 0, err
		}
		if len(trimASCIISpace(s[end:])) != 0 {
			return 0, fmt.Errorf("%w: trailing bytes after PostgreSQL array", ErrTypeMismatch)
		}
		return n, nil
	default:
		return 0, fmt.Errorf("%w: expected JSON [...] or PostgreSQL {...} array", ErrTypeMismatch)
	}
}

const maxArrayNestDepth = 16

func walkJSONArrayToString(dst, s, sep, nullStr []byte, hasNullStr bool, startLen int, wrote *bool, depth int) ([]byte, int, error) {
	if depth > maxArrayNestDepth {
		return dst, 0, fmt.Errorf("%w: array nesting depth exceeded", ErrTypeMismatch)
	}
	i := skipASCIISpace(s, 0)
	if i >= len(s) || s[i] != '[' {
		return dst, 0, fmt.Errorf("%w: expected '['", ErrTypeMismatch)
	}
	i = skipASCIISpace(s, i+1)
	if i < len(s) && s[i] == ']' {
		return dst, i + 1, nil
	}
	for {
		if i >= len(s) {
			return dst, 0, fmt.Errorf("%w: unterminated JSON array", ErrTypeMismatch)
		}
		switch s[i] {
		case '"':
			if *wrote {
				if len(dst)-startLen+len(sep) > MaxOutputBytes {
					return dst, 0, ErrOutputLimit
				}
				dst = append(dst, sep...)
			}
			var next int
			var err error
			dst, next, err = appendJSONStringUnescaped(dst, s, i, startLen)
			if err != nil {
				return dst, 0, err
			}
			*wrote = true
			i = next
		case '[':
			var next int
			var err error
			dst, next, err = walkJSONArrayToString(dst, s[i:], sep, nullStr, hasNullStr, startLen, wrote, depth+1)
			if err != nil {
				return dst, 0, err
			}
			i += next
		default:
			end, isNull, err := scanJSONPrimitiveOrObject(s, i)
			if err != nil {
				return dst, 0, err
			}
			if isNull {
				if hasNullStr {
					add := len(nullStr)
					if *wrote {
						add += len(sep)
					}
					if len(dst)-startLen+add > MaxOutputBytes {
						return dst, 0, ErrOutputLimit
					}
					if *wrote {
						dst = append(dst, sep...)
					}
					dst = append(dst, nullStr...)
					*wrote = true
				}
			} else {
				elem := s[i:end]
				add := len(elem)
				if *wrote {
					add += len(sep)
				}
				if len(dst)-startLen+add > MaxOutputBytes {
					return dst, 0, ErrOutputLimit
				}
				if *wrote {
					dst = append(dst, sep...)
				}
				dst = append(dst, elem...)
				*wrote = true
			}
			i = end
		}

		i = skipASCIISpace(s, i)
		if i >= len(s) {
			return dst, 0, fmt.Errorf("%w: unterminated JSON array", ErrTypeMismatch)
		}
		if s[i] == ']' {
			if depth == 0 && skipASCIISpace(s, i+1) != len(s) {
				return dst, 0, fmt.Errorf("%w: trailing bytes after JSON array", ErrTypeMismatch)
			}
			return dst, i + 1, nil
		}
		if s[i] != ',' {
			return dst, 0, fmt.Errorf("%w: expected ',' or ']' in JSON array", ErrTypeMismatch)
		}
		i = skipASCIISpace(s, i+1)
	}
}

func countJSONArray(s []byte, topLevelOnly bool, depth int) (int64, int, error) {
	if depth > maxArrayNestDepth {
		return 0, 0, fmt.Errorf("%w: array nesting depth exceeded", ErrTypeMismatch)
	}
	i := skipASCIISpace(s, 0)
	if i >= len(s) || s[i] != '[' {
		return 0, 0, fmt.Errorf("%w: expected '['", ErrTypeMismatch)
	}
	i = skipASCIISpace(s, i+1)
	if i < len(s) && s[i] == ']' {
		return 0, i + 1, nil
	}
	var count int64
	for {
		if i >= len(s) {
			return 0, 0, fmt.Errorf("%w: unterminated JSON array", ErrTypeMismatch)
		}
		switch s[i] {
		case '"':
			next, err := skipJSONString(s, i)
			if err != nil {
				return 0, 0, err
			}
			i = next
			count++
		case '[':
			subCount, next, err := countJSONArray(s[i:], false, depth+1)
			if err != nil {
				return 0, 0, err
			}
			i += next
			if topLevelOnly {
				count++
			} else {
				count += subCount
			}
		default:
			end, _, err := scanJSONPrimitiveOrObject(s, i)
			if err != nil {
				return 0, 0, err
			}
			i = end
			count++
		}
		i = skipASCIISpace(s, i)
		if i >= len(s) {
			return 0, 0, fmt.Errorf("%w: unterminated JSON array", ErrTypeMismatch)
		}
		if s[i] == ']' {
			return count, i + 1, nil
		}
		if s[i] != ',' {
			return 0, 0, fmt.Errorf("%w: expected ',' or ']' in JSON array", ErrTypeMismatch)
		}
		i = skipASCIISpace(s, i+1)
	}
}

func skipJSONString(s []byte, start int) (int, error) {
	i := start + 1
	for i < len(s) {
		rel := findJSONEscape(s[i:])
		if rel < 0 {
			return 0, fmt.Errorf("%w: unterminated JSON string", ErrTypeMismatch)
		}
		i += rel
		c := s[i]
		if c == '"' {
			return i + 1, nil
		}
		if c == '\\' {
			i += 2
			continue
		}
		return 0, fmt.Errorf("%w: unescaped control character in JSON string", ErrTypeMismatch)
	}
	return 0, fmt.Errorf("%w: unterminated JSON string", ErrTypeMismatch)
}

func appendJSONStringUnescaped(dst, s []byte, start, startLen int) ([]byte, int, error) {
	i := start + 1
	segStart := i
	for i < len(s) {
		rel := findJSONEscape(s[i:])
		if rel < 0 {
			return dst, 0, fmt.Errorf("%w: unterminated JSON string", ErrTypeMismatch)
		}
		i += rel
		c := s[i]
		if c == '"' {
			if len(dst)-startLen+(i-segStart) > MaxOutputBytes {
				return dst, 0, ErrOutputLimit
			}
			dst = append(dst, s[segStart:i]...)
			return dst, i + 1, nil
		}
		if c == '\\' {
			if len(dst)-startLen+(i-segStart)+4 > MaxOutputBytes {
				return dst, 0, ErrOutputLimit
			}
			dst = append(dst, s[segStart:i]...)
			i++
			if i >= len(s) {
				return dst, 0, fmt.Errorf("%w: unterminated JSON escape", ErrTypeMismatch)
			}
			switch s[i] {
			case '"', '\\', '/':
				dst = append(dst, s[i])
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
				if i+4 >= len(s) {
					return dst, 0, fmt.Errorf("%w: truncated \\u escape in JSON string", ErrTypeMismatch)
				}
				r1, ok := parseHex4(s[i+1 : i+5])
				if !ok {
					return dst, 0, fmt.Errorf("%w: invalid \\u escape in JSON string", ErrTypeMismatch)
				}
				i += 5
				r := rune(r1)
				if utf16.IsSurrogate(r) && i+5 < len(s) && s[i] == '\\' && s[i+1] == 'u' {
					if r2, ok2 := parseHex4(s[i+2 : i+6]); ok2 {
						r = utf16.DecodeRune(r, rune(r2))
						i += 6
					}
				}
				dst = utf8.AppendRune(dst, r)
			default:
				return dst, 0, fmt.Errorf("%w: invalid JSON escape \\%c", ErrTypeMismatch, s[i])
			}
			segStart = i
			continue
		}
		if c < 0x20 {
			return dst, 0, fmt.Errorf("%w: unescaped control character in JSON string", ErrTypeMismatch)
		}
		i++
	}
	return dst, 0, fmt.Errorf("%w: unterminated JSON string", ErrTypeMismatch)
}

func scanJSONPrimitiveOrObject(s []byte, start int) (end int, isNull bool, err error) {
	if start >= len(s) {
		return 0, false, fmt.Errorf("%w: unexpected end of JSON array", ErrTypeMismatch)
	}
	switch s[start] {
	case '{':
		// Balanced JSON object.
		depth := 0
		i := start
		for i < len(s) {
			switch s[i] {
			case '"':
				next, err := skipJSONString(s, i)
				if err != nil {
					return 0, false, err
				}
				i = next
				continue
			case '{':
				depth++
			case '}':
				depth--
				if depth == 0 {
					return i + 1, false, nil
				}
			}
			i++
		}
		return 0, false, fmt.Errorf("%w: unterminated JSON object", ErrTypeMismatch)
	case 'n':
		if start+4 <= len(s) && string(s[start:start+4]) == "null" {
			return start + 4, true, nil
		}
		return 0, false, fmt.Errorf("%w: invalid JSON token", ErrTypeMismatch)
	case 't':
		if start+4 <= len(s) && string(s[start:start+4]) == "true" {
			return start + 4, false, nil
		}
		return 0, false, fmt.Errorf("%w: invalid JSON token", ErrTypeMismatch)
	case 'f':
		if start+5 <= len(s) && string(s[start:start+5]) == "false" {
			return start + 5, false, nil
		}
		return 0, false, fmt.Errorf("%w: invalid JSON token", ErrTypeMismatch)
	default:
		// Number
		i := start
		if s[i] == '-' {
			i++
		}
		if i >= len(s) || s[i] < '0' || s[i] > '9' {
			return 0, false, fmt.Errorf("%w: invalid JSON element", ErrTypeMismatch)
		}
		for i < len(s) && s[i] >= '0' && s[i] <= '9' {
			i++
		}
		if i < len(s) && s[i] == '.' {
			i++
			if i >= len(s) || s[i] < '0' || s[i] > '9' {
				return 0, false, fmt.Errorf("%w: invalid JSON number", ErrTypeMismatch)
			}
			for i < len(s) && s[i] >= '0' && s[i] <= '9' {
				i++
			}
		}
		if i < len(s) && (s[i] == 'e' || s[i] == 'E') {
			i++
			if i < len(s) && (s[i] == '+' || s[i] == '-') {
				i++
			}
			if i >= len(s) || s[i] < '0' || s[i] > '9' {
				return 0, false, fmt.Errorf("%w: invalid JSON exponent", ErrTypeMismatch)
			}
			for i < len(s) && s[i] >= '0' && s[i] <= '9' {
				i++
			}
		}
		return i, false, nil
	}
}

func walkPGArrayToString(dst, s, sep, nullStr []byte, hasNullStr bool, startLen int, wrote *bool, depth int) ([]byte, int, error) {
	if depth > maxArrayNestDepth {
		return dst, 0, fmt.Errorf("%w: array nesting depth exceeded", ErrTypeMismatch)
	}
	i := skipASCIISpace(s, 0)
	if i >= len(s) || s[i] != '{' {
		return dst, 0, fmt.Errorf("%w: expected '{'", ErrTypeMismatch)
	}
	i = skipASCIISpace(s, i+1)
	if i < len(s) && s[i] == '}' {
		return dst, i + 1, nil
	}
	for {
		if i >= len(s) {
			return dst, 0, fmt.Errorf("%w: unterminated PostgreSQL array", ErrTypeMismatch)
		}
		switch s[i] {
		case '{':
			var next int
			var err error
			dst, next, err = walkPGArrayToString(dst, s[i:], sep, nullStr, hasNullStr, startLen, wrote, depth+1)
			if err != nil {
				return dst, 0, err
			}
			i += next
		case '"':
			if *wrote {
				if len(dst)-startLen+len(sep) > MaxOutputBytes {
					return dst, 0, ErrOutputLimit
				}
				dst = append(dst, sep...)
			}
			i++
			segStart := i
			closed := false
			for i < len(s) {
				rel := findQuoteOrSlash(s[i:])
				if rel < 0 {
					return dst, 0, fmt.Errorf("%w: unterminated quoted element in PostgreSQL array", ErrTypeMismatch)
				}
				i += rel
				if s[i] == '"' {
					if len(dst)-startLen+(i-segStart) > MaxOutputBytes {
						return dst, 0, ErrOutputLimit
					}
					dst = append(dst, s[segStart:i]...)
					i++
					closed = true
					break
				}
				if s[i] == '\\' {
					if len(dst)-startLen+(i-segStart)+1 > MaxOutputBytes {
						return dst, 0, ErrOutputLimit
					}
					dst = append(dst, s[segStart:i]...)
					i++
					if i >= len(s) {
						return dst, 0, fmt.Errorf("%w: unterminated escape in PostgreSQL array", ErrTypeMismatch)
					}
					dst = append(dst, s[i])
					i++
					segStart = i
					continue
				}
				i++
			}
			if !closed {
				return dst, 0, fmt.Errorf("%w: unterminated quoted element in PostgreSQL array", ErrTypeMismatch)
			}
			*wrote = true
		case ',', '}':
			return dst, 0, fmt.Errorf("%w: unexpected %q in PostgreSQL array", ErrTypeMismatch, s[i])
		default:
			elemStart := i
			for i < len(s) && s[i] != ',' && s[i] != '}' {
				if s[i] == '{' || s[i] == '"' || s[i] == '\\' {
					return dst, 0, fmt.Errorf("%w: invalid unquoted character %q in PostgreSQL array", ErrTypeMismatch, s[i])
				}
				i++
			}
			elem := trimASCIISpace(s[elemStart:i])
			if len(elem) == 0 {
				return dst, 0, fmt.Errorf("%w: empty unquoted element in PostgreSQL array", ErrTypeMismatch)
			}
			if equalASCIIFoldBytes(elem, "NULL") {
				if hasNullStr {
					add := len(nullStr)
					if *wrote {
						add += len(sep)
					}
					if len(dst)-startLen+add > MaxOutputBytes {
						return dst, 0, ErrOutputLimit
					}
					if *wrote {
						dst = append(dst, sep...)
					}
					dst = append(dst, nullStr...)
					*wrote = true
				}
			} else {
				add := len(elem)
				if *wrote {
					add += len(sep)
				}
				if len(dst)-startLen+add > MaxOutputBytes {
					return dst, 0, ErrOutputLimit
				}
				if *wrote {
					dst = append(dst, sep...)
				}
				dst = append(dst, elem...)
				*wrote = true
			}
		}

		i = skipASCIISpace(s, i)
		if i >= len(s) {
			return dst, 0, fmt.Errorf("%w: unterminated PostgreSQL array", ErrTypeMismatch)
		}
		if s[i] == '}' {
			if depth == 0 && skipASCIISpace(s, i+1) != len(s) {
				return dst, 0, fmt.Errorf("%w: trailing bytes after PostgreSQL array", ErrTypeMismatch)
			}
			return dst, i + 1, nil
		}
		if s[i] != ',' {
			return dst, 0, fmt.Errorf("%w: expected ',' or '}' in PostgreSQL array", ErrTypeMismatch)
		}
		i = skipASCIISpace(s, i+1)
	}
}

func countPGArray(s []byte, topLevelOnly bool, depth int) (int64, int, error) {
	if depth > maxArrayNestDepth {
		return 0, 0, fmt.Errorf("%w: array nesting depth exceeded", ErrTypeMismatch)
	}
	i := skipASCIISpace(s, 0)
	if i >= len(s) || s[i] != '{' {
		return 0, 0, fmt.Errorf("%w: expected '{'", ErrTypeMismatch)
	}
	i = skipASCIISpace(s, i+1)
	if i < len(s) && s[i] == '}' {
		return 0, i + 1, nil
	}
	var count int64
	for {
		if i >= len(s) {
			return 0, 0, fmt.Errorf("%w: unterminated PostgreSQL array", ErrTypeMismatch)
		}
		switch s[i] {
		case '{':
			sub, next, err := countPGArray(s[i:], false, depth+1)
			if err != nil {
				return 0, 0, err
			}
			i += next
			if topLevelOnly {
				count++
			} else {
				count += sub
			}
		case '"':
			i++
			closed := false
			for i < len(s) {
				rel := findQuoteOrSlash(s[i:])
				if rel < 0 {
					return 0, 0, fmt.Errorf("%w: unterminated quoted element in PostgreSQL array", ErrTypeMismatch)
				}
				i += rel
				if s[i] == '"' {
					i++
					closed = true
					break
				}
				i += 2
			}
			if !closed {
				return 0, 0, fmt.Errorf("%w: unterminated quoted element in PostgreSQL array", ErrTypeMismatch)
			}
			count++
		case ',', '}':
			return 0, 0, fmt.Errorf("%w: unexpected %q in PostgreSQL array", ErrTypeMismatch, s[i])
		default:
			elemStart := i
			for i < len(s) && s[i] != ',' && s[i] != '}' {
				if s[i] == '{' || s[i] == '"' || s[i] == '\\' {
					return 0, 0, fmt.Errorf("%w: invalid unquoted character in PostgreSQL array", ErrTypeMismatch)
				}
				i++
			}
			if len(trimASCIISpace(s[elemStart:i])) == 0 {
				return 0, 0, fmt.Errorf("%w: empty unquoted element in PostgreSQL array", ErrTypeMismatch)
			}
			count++
		}
		i = skipASCIISpace(s, i)
		if i >= len(s) {
			return 0, 0, fmt.Errorf("%w: unterminated PostgreSQL array", ErrTypeMismatch)
		}
		if s[i] == '}' {
			return count, i + 1, nil
		}
		if s[i] != ',' {
			return 0, 0, fmt.Errorf("%w: expected ',' or '}' in PostgreSQL array", ErrTypeMismatch)
		}
		i = skipASCIISpace(s, i+1)
	}
}

// appendStringToArray implements PostgreSQL string_to_array(src, delim [, nullStr])
// encoding the resulting array as a JSON array directly into dst at 0 allocs/op.
func appendStringToArray(dst, src, delim, nullStr []byte, delimNull, hasNullStr bool) ([]byte, error) {
	startLen := len(dst)
	dst = append(dst, '[')
	if len(src) == 0 {
		dst = append(dst, ']')
		return dst, nil
	}

	first := true
	if delimNull {
		// PostgreSQL: NULL delimiter splits string into single UTF-8 characters.
		for i := 0; i < len(src); {
			_, w := utf8.DecodeRune(src[i:])
			var err error
			dst, err = appendArrayElemJSON(dst, src[i:i+w], nullStr, hasNullStr, first, startLen)
			if err != nil {
				return dst, err
			}
			first = false
			i += w
		}
		dst = append(dst, ']')
		return dst, nil
	}

	if len(delim) == 0 {
		// PostgreSQL: empty delimiter returns a single-element array containing src.
		var err error
		dst, err = appendArrayElemJSON(dst, src, nullStr, hasNullStr, true, startLen)
		if err != nil {
			return dst, err
		}
		dst = append(dst, ']')
		return dst, nil
	}

	rest := src
	for {
		idx := bytes.Index(rest, delim)
		if idx < 0 {
			var err error
			dst, err = appendArrayElemJSON(dst, rest, nullStr, hasNullStr, first, startLen)
			if err != nil {
				return dst, err
			}
			break
		}
		var err error
		dst, err = appendArrayElemJSON(dst, rest[:idx], nullStr, hasNullStr, first, startLen)
		if err != nil {
			return dst, err
		}
		first = false
		rest = rest[idx+len(delim):]
	}
	dst = append(dst, ']')
	return dst, nil
}

func appendArrayElemJSON(dst, elem, nullStr []byte, hasNullStr, first bool, startLen int) ([]byte, error) {
	if !first {
		dst = append(dst, ',')
	}
	if hasNullStr && bytes.Equal(elem, nullStr) {
		dst = append(dst, "null"...)
		if len(dst)-startLen > MaxOutputBytes {
			return dst, ErrOutputLimit
		}
		return dst, nil
	}
	return appendJSONQuotedBytes(dst, elem, startLen)
}

func appendJSONQuotedBytes(dst, src []byte, startLen int) ([]byte, error) {
	dst = append(dst, '"')
	segStart := 0
	for i := 0; i < len(src); i++ {
		c := src[i]
		if c >= 0x20 && c != '"' && c != '\\' {
			continue
		}
		if len(dst)-startLen+(i-segStart)+6 > MaxOutputBytes {
			return dst, ErrOutputLimit
		}
		dst = append(dst, src[segStart:i]...)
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
			const hex = "0123456789abcdef"
			dst = append(dst, '\\', 'u', '0', '0', hex[c>>4], hex[c&0x0f])
		}
		segStart = i + 1
	}
	if len(dst)-startLen+(len(src)-segStart)+2 > MaxOutputBytes {
		return dst, ErrOutputLimit
	}
	dst = append(dst, src[segStart:]...)
	dst = append(dst, '"')
	return dst, nil
}

func skipASCIISpace(b []byte, i int) int {
	for i < len(b) && isASCIISpace(b[i]) {
		i++
	}
	return i
}

func trimASCIISpace(b []byte) []byte {
	start := 0
	for start < len(b) && isASCIISpace(b[start]) {
		start++
	}
	end := len(b)
	for end > start && isASCIISpace(b[end-1]) {
		end--
	}
	return b[start:end]
}

func isASCIISpace(c byte) bool {
	return c <= ' ' && (c == ' ' || c == '\t' || c == '\n' || c == '\r' || c == '\v' || c == '\f')
}

func equalASCIIFoldBytes(b []byte, asciiUpper string) bool {
	if len(b) != len(asciiUpper) {
		return false
	}
	for i := 0; i < len(b); i++ {
		c := b[i]
		if c >= 'a' && c <= 'z' {
			c -= 'a' - 'A'
		}
		if c != asciiUpper[i] {
			return false
		}
	}
	return true
}

func parseHex4(b []byte) (uint16, bool) {
	if len(b) != 4 {
		return 0, false
	}
	var v uint16
	for i := 0; i < 4; i++ {
		c := b[i]
		var d uint16
		switch {
		case c >= '0' && c <= '9':
			d = uint16(c - '0')
		case c >= 'a' && c <= 'f':
			d = uint16(c - 'a' + 10)
		case c >= 'A' && c <= 'F':
			d = uint16(c - 'A' + 10)
		default:
			return 0, false
		}
		v = (v << 4) | d
	}
	return v, true
}

// arraySubscriptBuiltinName is the internal call name the parser gives an
// array subscript expression. "[]" cannot be lexed as a function name, so no
// user function can shadow or invoke it directly.
const arraySubscriptBuiltinName = "[]"

// appendArrayElement appends the text of the index-th (1-based, as in
// PostgreSQL) top-level element of a JSON or PostgreSQL array literal to dst.
// found is false for an out-of-range index, a NULL element, or an element
// that is itself an array: PostgreSQL yields NULL for each of those when a
// one-dimensional subscript is applied.
func appendArrayElement(dst, raw []byte, index int64) (out []byte, found bool, err error) {
	i := skipASCIISpace(raw, 0)
	if i >= len(raw) || (raw[i] != '[' && raw[i] != '{') {
		return dst, false, fmt.Errorf("%w: expected '[' or '{'", ErrTypeMismatch)
	}
	open := raw[i]
	closeByte := byte(']')
	if open == '{' {
		closeByte = '}'
	}
	if index < 1 {
		return dst, false, nil
	}
	i = skipASCIISpace(raw, i+1)
	if i < len(raw) && raw[i] == closeByte {
		return dst, false, nil
	}
	for position := int64(1); ; position++ {
		start := i
		depth := 0
		quoted := false
	scan:
		for ; i < len(raw); i++ {
			c := raw[i]
			switch {
			case quoted:
				if c == '\\' {
					i++
				} else if c == '"' {
					quoted = false
				}
			case c == '"':
				quoted = true
			case c == '[' || c == '{':
				depth++
			case c == ']' || c == '}':
				if depth == 0 {
					break scan
				}
				depth--
			case c == ',' && depth == 0:
				break scan
			}
		}
		if i >= len(raw) {
			return dst, false, fmt.Errorf("%w: unterminated array", ErrTypeMismatch)
		}
		if position == index {
			return appendArrayElementText(dst, trimASCIISpace(raw[start:i]), open == '[')
		}
		if raw[i] != ',' {
			return dst, false, nil
		}
		i = skipASCIISpace(raw, i+1)
	}
}

// appendArrayElementText decodes one top-level element span.
func appendArrayElementText(dst, elem []byte, isJSON bool) ([]byte, bool, error) {
	if len(elem) == 0 {
		return dst, false, fmt.Errorf("%w: empty array element", ErrTypeMismatch)
	}
	startLen := len(dst)
	switch elem[0] {
	case '[', '{':
		return dst, false, nil
	case '"':
		if isJSON {
			out, _, err := appendJSONStringUnescaped(dst, elem, 0, startLen)
			if err != nil {
				return dst, false, err
			}
			return out, true, nil
		}
		if len(elem) < 2 || elem[len(elem)-1] != '"' {
			return dst, false, fmt.Errorf("%w: unterminated quoted array element", ErrTypeMismatch)
		}
		for j := 1; j < len(elem)-1; j++ {
			if elem[j] == '\\' && j+1 < len(elem)-1 {
				j++
			}
			dst = append(dst, elem[j])
		}
	default:
		if (isJSON && string(elem) == "null") || (!isJSON && equalASCIIFoldBytes(elem, "NULL")) {
			return dst, false, nil
		}
		dst = append(dst, elem...)
	}
	if len(dst)-startLen > MaxOutputBytes {
		return dst[:startLen], false, ErrOutputLimit
	}
	return dst, true, nil
}
