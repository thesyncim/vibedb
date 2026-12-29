package query

import (
	"fmt"
	"strings"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibejson"
)

// ParseIdentError matches PostgreSQL's 22023 invalid_parameter_value error
// from parse_ident().
type ParseIdentError struct {
	Msg        string
	DetailText string
}

func (e *ParseIdentError) Error() string     { return e.Msg }
func (e *ParseIdentError) SQLState() string  { return "22023" }
func (e *ParseIdentError) SQLDetail() string { return e.DetailText }

// parsePGIdent splits a qualified PostgreSQL identifier string according to
// PostgreSQL 18.6's parse_ident() (src/backend/utils/adt/varlena.c).
func parsePGIdent(str string, strict bool) ([]string, error) {
	invalid := func(detail string) ([]string, error) {
		return nil, &ParseIdentError{
			Msg:        fmt.Sprintf("string is not a valid identifier: %q", str),
			DetailText: detail,
		}
	}
	// PG's error message embeds raw bytes inside double quotes without Go escaping.
	invalidRaw := func(detail string) ([]string, error) {
		return nil, &ParseIdentError{
			Msg:        `string is not a valid identifier: "` + str + `"`,
			DetailText: detail,
		}
	}
	_ = invalid

	n := len(str)
	i := 0
	var result []string
	var buf strings.Builder

	skipWS := func() {
		for i < n && isPGIdentSpace(str[i]) {
			i++
		}
	}

	skipWS()
	for {
		if i >= n {
			if len(result) == 0 {
				return invalidRaw("")
			}
			return invalidRaw(`No valid identifier after ".".`)
		}
		if str[i] == '"' {
			// Quoted identifier.
			i++
			buf.Reset()
			closed := false
			for i < n {
				if str[i] == '"' {
					if i+1 < n && str[i+1] == '"' {
						buf.WriteByte('"')
						i += 2
						continue
					}
					i++
					closed = true
					break
				}
				buf.WriteByte(str[i])
				i++
			}
			if !closed || buf.Len() == 0 {
				if len(result) == 0 {
					return invalidRaw("")
				}
				return invalidRaw(`No valid identifier after ".".`)
			}
			result = append(result, buf.String())
		} else if isPGIdentStart(str[i]) {
			// Unquoted identifier: ASCII letters fold to lowercase.
			buf.Reset()
			buf.WriteByte(toLowerASCIIByte(str[i]))
			i++
			for i < n && isPGIdentCont(str[i]) {
				buf.WriteByte(toLowerASCIIByte(str[i]))
				i++
			}
			result = append(result, buf.String())
		} else {
			if len(result) == 0 {
				if str[i] == '.' {
					return invalidRaw(`No valid identifier before ".".`)
				}
				return invalidRaw("")
			}
			return invalidRaw(`No valid identifier after ".".`)
		}

		skipWS()
		if i >= n {
			return result, nil
		}
		if str[i] == '.' {
			i++
			skipWS()
			continue
		}
		if strict {
			return invalidRaw("")
		}
		return result, nil
	}
}

func isPGIdentSpace(b byte) bool {
	return b == ' ' || b == '\t' || b == '\n' || b == '\r' || b == '\f' || b == '\v'
}

func isPGIdentStart(b byte) bool {
	return (b >= 'a' && b <= 'z') || (b >= 'A' && b <= 'Z') || b == '_' || b >= 0x80
}

func isPGIdentCont(b byte) bool {
	return isPGIdentStart(b) || (b >= '0' && b <= '9') || b == '$'
}

func toLowerASCIIByte(b byte) byte {
	if b >= 'A' && b <= 'Z' {
		return b + ('a' - 'A')
	}
	return b
}

func (r *statementScalar) evalParseIdent(argIdx []int32, arena *[]byte) (statementScalarValue, error) {
	if len(argIdx) < 1 || len(argIdx) > 2 {
		return statementScalarValue{}, fmt.Errorf("%w: function parse_ident expects 1..2 arguments, got %d", ErrScalarType, len(argIdx))
	}
	first := r.values[argIdx[0]]
	if first.isNull() {
		return nullScalarValue(), nil
	}
	strict := true
	if len(argIdx) == 2 {
		second := r.values[argIdx[1]]
		if second.isNull() {
			return nullScalarValue(), nil
		}
		if second.value.kind == kindBool {
			strict = second.value.bval
		} else {
			return statementScalarValue{}, fmt.Errorf("%w: parse_ident strict flag must be boolean", ErrScalarType)
		}
	}
	src := first.value.sval
	if first.value.kind != kindString {
		var tmp [64]byte
		src = string(appendScalarDisplay(tmp[:0], first))
	}
	parts, err := parsePGIdent(src, strict)
	if err != nil {
		return statementScalarValue{}, err
	}
	start := len(*arena)
	*arena = append(*arena, '[')
	for i, part := range parts {
		if i > 0 {
			*arena = append(*arena, ',')
		}
		*arena = appendJSONString(*arena, part)
	}
	*arena = append(*arena, ']')
	return arenaJSONValue(arena, start), nil
}

// truncateJSONStringArrayNames truncates every string element of a JSON string
// array to PostgreSQL's 63-byte NAME limit.
func truncateJSONStringArrayNames(dst, raw []byte) ([]byte, bool) {
	vals, ok := decodeJSONStringArrayElements(raw)
	if !ok {
		return dst, false
	}
	dst = append(dst, '[')
	for i, v := range vals {
		if i > 0 {
			dst = append(dst, ',')
		}
		if len(v.Src) == 0 || (len(v.Src) == 4 && string(v.Src) == "null") {
			dst = append(dst, "null"...)
			continue
		}
		var tmp [256]byte
		s, clean := v.StringBytes()
		if !clean {
			decoded, ok, err := v.AppendText(tmp[:0])
			if err != nil || !ok {
				return dst, false
			}
			s = decoded
		}
		dst = appendJSONString(dst, string(sqlast.TruncatePGNameBytes(s)))
	}
	dst = append(dst, ']')
	return dst, true
}

func decodeJSONStringArrayElements(raw []byte) ([]vibejson.RawValue, bool) {
	var out []vibejson.RawValue
	if len(raw) == 0 || raw[0] != '[' {
		return nil, false
	}
	err := vibejson.EachArray(raw, func(_ int, v vibejson.RawValue) error {
		out = append(out, v)
		return nil
	})
	if err != nil {
		return nil, false
	}
	return out, true
}
