package query

import (
	"bytes"
	"cmp"
	"slices"
	"unicode/utf8"

	"github.com/thesyncim/vibedb/internal/filterterm"
	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/document"
	"github.com/thesyncim/vibejson/x/byteview"
)

// compareScalarSQL compares two scalars using PostgreSQL-compatible array
// prefix/element ordering while leaving compareScalar's raw-JSON total order
// intact for UNION/recursive distinct identity and internal indexes.
func compareScalarSQL(a, b scalar) int {
	if a.kind == kindContainer && b.kind == kindContainer {
		at := trimJSONWS(a.raw)
		bt := trimJSONWS(b.raw)
		if len(at) > 0 && at[0] == '[' && len(bt) > 0 && bt[0] == '[' {
			if c, ok := compareJSONArrayRaw(at, bt); ok {
				return c
			}
		}
	}
	return compareScalar(a, b)
}

func compareJSONArrayRaw(a, b []byte) (int, bool) {
	ia := skipJSONWS(a, 1)
	ib := skipJSONWS(b, 1)
	for {
		aEnd := ia < len(a) && a[ia] == ']'
		bEnd := ib < len(b) && b[ib] == ']'
		if aEnd && bEnd {
			return 0, true
		}
		if aEnd {
			return -1, true
		}
		if bEnd {
			return 1, true
		}
		ea, nextA, okA := scanJSONValue(a, ia)
		eb, nextB, okB := scanJSONValue(b, ib)
		if !okA || !okB {
			return 0, false
		}
		if c, ok := compareJSONRawValue(ea, eb); !ok {
			return 0, false
		} else if c != 0 {
			return c, true
		}
		ia = skipJSONComma(a, nextA, ']')
		ib = skipJSONComma(b, nextB, ']')
		if ia < 0 || ib < 0 {
			return 0, false
		}
	}
}

type jsonMemberSpan struct {
	key    []byte
	val    []byte
	keyBuf string
}

func compareJSONObjectRaw(a, b []byte) (int, bool) {
	var stackA [16]jsonMemberSpan
	var stackB [16]jsonMemberSpan
	ma, okA := collectJSONObjectMembers(a, stackA[:0])
	mb, okB := collectJSONObjectMembers(b, stackB[:0])
	if !okA || !okB {
		return 0, false
	}
	if len(ma) != len(mb) {
		if len(ma) < len(mb) {
			return -1, true
		}
		return 1, true
	}
	for i := range ma {
		if c := cmp.Compare(ma[i].keyBuf, mb[i].keyBuf); c != 0 {
			return c, true
		}
		if c, ok := compareJSONRawValue(ma[i].val, mb[i].val); !ok {
			return 0, false
		} else if c != 0 {
			return c, true
		}
	}
	return 0, true
}

func collectJSONObjectMembers(raw []byte, dst []jsonMemberSpan) ([]jsonMemberSpan, bool) {
	pos := skipJSONWS(raw, 1)
	if pos >= len(raw) {
		return nil, false
	}
	if raw[pos] == '}' {
		return dst[:0], true
	}
	members := dst
	for {
		keyRaw, afterKey, ok := scanJSONString(raw, pos)
		if !ok {
			return nil, false
		}
		pos = skipJSONWS(raw, afterKey)
		if pos >= len(raw) || raw[pos] != ':' {
			return nil, false
		}
		pos = skipJSONWS(raw, pos+1)
		valRaw, afterVal, ok := scanJSONValue(raw, pos)
		if !ok {
			return nil, false
		}
		decoded := decodeJSONStringToken(keyRaw)
		members = append(members, jsonMemberSpan{key: keyRaw, val: valRaw, keyBuf: decoded})
		pos = skipJSONComma(raw, afterVal, '}')
		if pos < 0 {
			return nil, false
		}
		if raw[pos] == '}' {
			break
		}
	}
	if len(members) <= 1 {
		return members, true
	}
	// Stable sort by decoded key, then collapse duplicates keeping last-wins.
	slices.SortStableFunc(members, func(x, y jsonMemberSpan) int {
		return cmp.Compare(x.keyBuf, y.keyBuf)
	})
	out := 0
	for i := 0; i < len(members); i++ {
		if out > 0 && members[out-1].keyBuf == members[i].keyBuf {
			members[out-1] = members[i]
		} else {
			members[out] = members[i]
			out++
		}
	}
	return members[:out], true
}

func jsonRawRank(v []byte) uint8 {
	if len(v) == 0 {
		return 0
	}
	switch v[0] {
	case 'n':
		return 0 // null
	case 'f', 't':
		return 1 // bool
	case '"':
		return 3 // string
	case '[':
		return 4 // array
	case '{':
		return 5 // object
	default:
		return 2 // number
	}
}

func compareJSONRawValue(a, b []byte) (int, bool) {
	if bytes.Equal(a, b) {
		return 0, true
	}
	if len(a) == 0 || len(b) == 0 {
		return 0, false
	}
	ra, rb := jsonRawRank(a), jsonRawRank(b)
	if ra != rb {
		if ra < rb {
			return -1, true
		}
		return 1, true
	}
	switch ra {
	case 0: // null
		return 0, true
	case 1: // bool
		ab := a[0] == 't'
		bb := b[0] == 't'
		if ab == bb {
			return 0, true
		}
		if !ab {
			return -1, true
		}
		return 1, true
	case 2: // number
		return filterterm.CompareValidatedJSONNumbers(a, b), true
	case 3: // string
		sa := decodeJSONStringToken(a)
		sb := decodeJSONStringToken(b)
		return cmp.Compare(sa, sb), true
	case 4: // array
		return compareJSONArrayRaw(a, b)
	case 5: // object
		return compareJSONObjectRaw(a, b)
	default:
		return bytes.Compare(a, b), true
	}
}

// appendCanonicalJSONB appends a canonical, whitespace-free, sorted-key JSONB
// spelling of raw (last-wins for duplicate keys, normalized JSON numbers).
// Valid JSON text is always preserved; invalid input is copied verbatim.
func appendCanonicalJSONB(dst, raw []byte) []byte {
	trimmed := trimJSONWS(raw)
	if len(trimmed) == 0 {
		return append(dst, raw...)
	}
	start := len(dst)
	if out, ok := appendCanonicalJSONValue(dst, trimmed); ok {
		return out
	}
	return append(dst[:start], raw...)
}

// appendJSONBNumber normalizes JSON number text (e.g. 1.0 -> 1, 1.50 -> 1.5, -0.0 -> 0).
func appendJSONBNumber(dst, raw []byte) []byte {
	// Keep exponent spellings intact via positional expansion when safe,
	// otherwise trim redundant fractional zeros (e.g. 1.0 -> 1, 1.50 -> 1.5).
	var posBuf [64]byte
	src := raw
	if hasASCIIExponentBytes(raw) {
		src = AppendPositionalNumber(posBuf[:0], raw)
	}
	if dot := bytes.IndexByte(src, '.'); dot >= 0 {
		end := len(src)
		for end > dot+1 && src[end-1] == '0' {
			end--
		}
		if end == dot+1 {
			end = dot
		}
		src = src[:end]
	}
	if len(src) == 2 && src[0] == '-' && src[1] == '0' {
		return append(dst, '0')
	}
	return append(dst, src...)
}

func appendCanonicalJSONValue(dst, v []byte) ([]byte, bool) {
	if len(v) == 0 {
		return dst, false
	}
	switch v[0] {
	case '[':
		dst = append(dst, '[')
		pos := skipJSONWS(v, 1)
		first := true
		for pos < len(v) && v[pos] != ']' {
			if !first {
				dst = append(dst, ',')
			}
			first = false
			elem, next, ok := scanJSONValue(v, pos)
			if !ok {
				return dst, false
			}
			var okVal bool
			dst, okVal = appendCanonicalJSONValue(dst, elem)
			if !okVal {
				return dst, false
			}
			pos = skipJSONComma(v, next, ']')
			if pos < 0 {
				return dst, false
			}
		}
		if pos >= len(v) {
			return dst, false
		}
		return append(dst, ']'), true
	case '{':
		var stack [16]jsonMemberSpan
		members, ok := collectJSONObjectMembers(v, stack[:0])
		if !ok {
			return dst, false
		}
		dst = append(dst, '{')
		for i, m := range members {
			if i > 0 {
				dst = append(dst, ',')
			}
			dst = appendJSONString(dst, m.keyBuf)
			dst = append(dst, ':')
			var okVal bool
			dst, okVal = appendCanonicalJSONValue(dst, m.val)
			if !okVal {
				return dst, false
			}
		}
		return append(dst, '}'), true
	case '"':
		return appendJSONString(dst, decodeJSONStringToken(v)), true
	case 't', 'f', 'n':
		return append(dst, v...), true
	default:
		// Canonicalize JSON numbers as valid JSON decimal text so 1, 1.0, and
		// 1e0 produce identical bytes while staying valid JSON.
		return appendJSONBNumber(dst, v), true
	}
}

func decodeJSONStringToken(raw []byte) string {
	if len(raw) >= 2 && raw[0] == '"' && raw[len(raw)-1] == '"' {
		inner := raw[1 : len(raw)-1]
		if bytes.IndexByte(inner, '\\') < 0 {
			return byteview.String(inner)
		}
	}
	rv := vibejson.RawValue{Src: raw}
	var scratch [64]byte
	if out, ok, err := rv.AppendText(scratch[:0]); err == nil && ok {
		return string(out)
	}
	return byteview.String(raw)
}

func trimJSONWS(b []byte) []byte {
	lo := skipJSONWS(b, 0)
	hi := len(b)
	for hi > lo && isJSONWS(b[hi-1]) {
		hi--
	}
	return b[lo:hi]
}

func isJSONWS(c byte) bool {
	return c == ' ' || c == '\t' || c == '\n' || c == '\r'
}

func skipJSONComma(b []byte, pos int, closeCh byte) int {
	pos = skipJSONWS(b, pos)
	if pos >= len(b) {
		return -1
	}
	if b[pos] == closeCh {
		return pos
	}
	if b[pos] != ',' {
		return -1
	}
	return skipJSONWS(b, pos+1)
}

func scanJSONString(b []byte, pos int) ([]byte, int, bool) {
	if pos >= len(b) || b[pos] != '"' {
		return nil, 0, false
	}
	i := pos + 1
	for i < len(b) {
		c := b[i]
		if c == '\\' {
			i += 2
			continue
		}
		if c == '"' {
			return b[pos : i+1], i + 1, true
		}
		i++
	}
	return nil, 0, false
}

func scanJSONValue(b []byte, pos int) ([]byte, int, bool) {
	pos = skipJSONWS(b, pos)
	if pos >= len(b) {
		return nil, 0, false
	}
	switch b[pos] {
	case '"':
		return scanJSONString(b, pos)
	case '{', '[':
		depth := 0
		i := pos
		for i < len(b) {
			switch b[i] {
			case '"':
				_, next, ok := scanJSONString(b, i)
				if !ok {
					return nil, 0, false
				}
				i = next
				continue
			case '{', '[':
				depth++
			case '}', ']':
				depth--
				if depth == 0 {
					return b[pos : i+1], i + 1, true
				}
			}
			i++
		}
		return nil, 0, false
	default:
		i := pos
		for i < len(b) {
			c := b[i]
			if isJSONWS(c) || c == ',' || c == ']' || c == '}' {
				break
			}
			i++
		}
		if i == pos {
			return nil, 0, false
		}
		return b[pos:i], i, true
	}
}

func hasASCIIExponentBytes(raw []byte) bool {
	for _, c := range raw {
		if c == 'e' || c == 'E' {
			return true
		}
	}
	return false
}

func truncateRunes(s string, maxRunes int) string {
	if maxRunes <= 0 {
		return ""
	}
	if len(s) <= maxRunes {
		return s
	}
	count := 0
	for i := range s {
		if count == maxRunes {
			return s[:i]
		}
		count++
	}
	return s
}

func trimRightASCIISpace(s string) string {
	end := len(s)
	for end > 0 && s[end-1] == ' ' {
		end--
	}
	return s[:end]
}

// appendJSONArrayAsPGArray formats a JSON array as a PostgreSQL array text
// literal (e.g. [1,2,3] -> {1,2,3}, ["a","b c",null] -> {a,"b c",NULL}).
func appendJSONArrayAsPGArray(dst, raw []byte) ([]byte, bool) {
	trimmed := trimJSONWS(raw)
	if len(trimmed) < 2 || trimmed[0] != '[' {
		return dst, false
	}
	dst = append(dst, '{')
	first := true
	err := vibejson.EachArray(trimmed, func(_ int, elem vibejson.RawValue) error {
		if !first {
			dst = append(dst, ',')
		}
		first = false
		switch elem.Kind() {
		case document.Null:
			dst = append(dst, "NULL"...)
		case document.Array:
			var ok bool
			dst, ok = appendJSONArrayAsPGArray(dst, elem.Bytes())
			if !ok {
				return ErrScalarType
			}
		case document.String:
			var scratch [64]byte
			out, ok, err := elem.AppendText(scratch[:0])
			if err != nil || !ok {
				return ErrScalarType
			}
			dst = appendPGArrayElementText(dst, out)
		case document.Number:
			b := elem.Bytes()
			if hasASCIIExponentBytes(b) {
				dst = AppendPositionalNumber(dst, b)
			} else {
				dst = append(dst, b...)
			}
		default:
			dst = append(dst, elem.Bytes()...)
		}
		return nil
	})
	if err != nil {
		return dst, false
	}
	return append(dst, '}'), true
}

func appendPGArrayElementText(dst, elem []byte) []byte {
	needQuote := len(elem) == 0 ||
		(len(elem) == 4 &&
			(elem[0]|0x20) == 'n' && (elem[1]|0x20) == 'u' &&
			(elem[2]|0x20) == 'l' && (elem[3]|0x20) == 'l')
	if !needQuote {
		for _, c := range elem {
			if c == ',' || c == '{' || c == '}' || c == '"' || c == '\\' || c <= ' ' || c == utf8.RuneSelf {
				needQuote = true
				break
			}
		}
	}
	if !needQuote {
		return append(dst, elem...)
	}
	dst = append(dst, '"')
	for _, c := range elem {
		if c == '"' || c == '\\' {
			dst = append(dst, '\\')
		}
		dst = append(dst, c)
	}
	return append(dst, '"')
}
