package driver

import (
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"

	"github.com/thesyncim/vibedb/query"
)

func isWordBoundary(s string, pos int) bool {
	if pos >= len(s) {
		return true
	}
	switch s[pos] {
	case ' ', '\t', '\n', '\r', '\f', '\v', ';', '(', '-', '/':
		return true
	default:
		return false
	}
}

func isSessionSQLIdentStart(b byte) bool {
	return (b >= 'a' && b <= 'z') || (b >= 'A' && b <= 'Z') || b == '_' || b >= 0x80
}

func isSessionSQLIdentPart(b byte) bool {
	return isSessionSQLIdentStart(b) || (b >= '0' && b <= '9') || b == '$'
}

// skipSQLWSAndComments skips ASCII whitespace and SQL line/block comments.
func skipSQLWSAndComments(s string, i int) int {
	for i < len(s) {
		switch s[i] {
		case ' ', '\t', '\n', '\r', '\f', '\v':
			i++
		case '-':
			if i+1 < len(s) && s[i+1] == '-' {
				i += 2
				for i < len(s) && s[i] != '\n' {
					i++
				}
				continue
			}
			return i
		case '/':
			if i+1 < len(s) && s[i+1] == '*' {
				i += 2
				depth := 1
				for i < len(s) && depth > 0 {
					if i+1 < len(s) && s[i] == '/' && s[i+1] == '*' {
						depth++
						i += 2
						continue
					}
					if i+1 < len(s) && s[i] == '*' && s[i+1] == '/' {
						depth--
						i += 2
						continue
					}
					i++
				}
				continue
			}
			return i
		default:
			return i
		}
	}
	return i
}

func readQuotedSQL(s string, start int, quote byte) (string, int, bool) {
	i := start + 1
	var buf strings.Builder
	for i < len(s) {
		if s[i] == quote {
			if i+1 < len(s) && s[i+1] == quote {
				buf.WriteByte(quote)
				i += 2
				continue
			}
			return buf.String(), i + 1, true
		}
		buf.WriteByte(s[i])
		i++
	}
	return "", i, false
}

func readSQLIdentifier(s string, i int, noun string) (name string, next int, err error) {
	i = skipSQLWSAndComments(s, i)
	if i >= len(s) {
		return "", i, &wasmFuncError{"42601", "expected " + noun}
	}
	if s[i] == '"' {
		val, end, closed := readQuotedSQL(s, i, '"')
		if !closed || len(val) == 0 {
			return "", end, &wasmFuncError{"42601", "malformed quoted " + noun}
		}
		return val, end, nil
	}
	if !isSessionSQLIdentStart(s[i]) {
		return "", i, &wasmFuncError{"42601", "invalid " + noun}
	}
	start := i
	i++
	for i < len(s) && isSessionSQLIdentPart(s[i]) {
		i++
	}
	return lowerASCIIOwned(s[start:i]), i, nil
}

func readSQLBareWord(s string, i int) (word string, next int) {
	i = skipSQLWSAndComments(s, i)
	if i >= len(s) || !isSessionSQLIdentStart(s[i]) {
		return "", i
	}
	start := i
	i++
	for i < len(s) && isSessionSQLIdentPart(s[i]) {
		i++
	}
	return s[start:i], i
}

func expectSQLEnd(s string, i int, stmtName string) error {
	i = skipSQLWSAndComments(s, i)
	if i < len(s) && s[i] == ';' {
		i = skipSQLWSAndComments(s, i+1)
	}
	if i < len(s) {
		return &wasmFuncError{"42601", "unexpected trailing input in " + stmtName}
	}
	return nil
}

func trimTrailingSemicolon(s string) (string, error) {
	s = strings.TrimSpace(s)
	if s == "" {
		return "", nil
	}
	// Strip a single trailing semicolon outside literals/comments.
	end := len(s)
	if end > 0 && s[end-1] == ';' {
		end--
	}
	return strings.TrimSpace(s[:end]), nil
}

func skipQuotedSpan(s string, i int, quote byte) int {
	i++
	for i < len(s) {
		if s[i] == quote {
			if i+1 < len(s) && s[i+1] == quote {
				i += 2
				continue
			}
			return i + 1
		}
		i++
	}
	return i
}

// skipSQLStringOrComment advances past a quoted string, dollar-quoted string,
// quoted identifier, or comment starting at i. Returns (next, true) if one started.
func skipSQLStringOrComment(s string, i int) (int, bool) {
	switch s[i] {
	case '\'', '"':
		return skipQuotedSpan(s, i, s[i]), true
	case '$':
		j := i + 1
		if j < len(s) && isSessionSQLIdentStart(s[j]) {
			j++
			for j < len(s) && isSessionSQLIdentPart(s[j]) {
				j++
			}
		}
		if j < len(s) && s[j] == '$' {
			tag := s[i : j+1]
			if end := strings.Index(s[j+1:], tag); end >= 0 {
				return j + 1 + end + len(tag), true
			}
			return len(s), true
		}
		return i, false
	case '-':
		if i+1 < len(s) && s[i+1] == '-' {
			i += 2
			for i < len(s) && s[i] != '\n' {
				i++
			}
			return i, true
		}
		return i, false
	case '/':
		if i+1 < len(s) && s[i+1] == '*' {
			return skipSQLWSAndComments(s, i), true
		}
		return i, false
	}
	return i, false
}

// splitSQLCommaList splits the text inside (...) at top-level commas.
func splitSQLCommaList(s string, openParen int) (items []string, closePos int, err error) {
	i := openParen + 1
	depth := 1
	itemStart := i
	for i < len(s) {
		if next, ok := skipSQLStringOrComment(s, i); ok {
			i = next
			continue
		}
		switch s[i] {
		case '(':
			depth++
			i++
		case ')':
			depth--
			if depth == 0 {
				part := strings.TrimSpace(s[itemStart:i])
				items = append(items, part)
				return items, i + 1, nil
			}
			i++
		case ',':
			if depth == 1 {
				items = append(items, strings.TrimSpace(s[itemStart:i]))
				itemStart = i + 1
			}
			i++
		default:
			i++
		}
	}
	return nil, i, &wasmFuncError{"42601", "unterminated parenthesized list"}
}

func parseSQLParamTypeName(raw string) (ParamType, error) {
	t := strings.TrimSpace(raw)
	if t == "" {
		return ParamTypeUnspecified, &wasmFuncError{"42601", "empty parameter type in PREPARE"}
	}
	// Strip optional array suffixes and type modifiers like varchar(32) / numeric(10,2).
	base := t
	for strings.HasSuffix(base, "[]") {
		base = strings.TrimSpace(strings.TrimSuffix(base, "[]"))
		return ParamTypeOther, nil
	}
	if idx := strings.IndexByte(base, '('); idx >= 0 {
		if !strings.HasSuffix(base, ")") {
			return ParamTypeUnspecified, &wasmFuncError{"42601", "malformed type modifier in PREPARE"}
		}
		base = strings.TrimSpace(base[:idx])
	}
	// Collapse internal whitespace and lowercase.
	var norm strings.Builder
	prevSpace := false
	for i := 0; i < len(base); i++ {
		c := base[i]
		if c == ' ' || c == '\t' || c == '\n' || c == '\r' {
			if !prevSpace && norm.Len() > 0 {
				norm.WriteByte(' ')
				prevSpace = true
			}
			continue
		}
		prevSpace = false
		if c >= 'A' && c <= 'Z' {
			c += 'a' - 'A'
		}
		norm.WriteByte(c)
	}
	name := strings.TrimSpace(norm.String())
	if strings.HasPrefix(name, "pg_catalog.") {
		name = strings.TrimPrefix(name, "pg_catalog.")
	}
	switch name {
	case "unknown":
		return ParamTypeUnspecified, nil
	case "bool", "boolean":
		return ParamTypeBool, nil
	case "text":
		return ParamTypeText, nil
	case "varchar", "character varying":
		return ParamTypeVarchar, nil
	case "name":
		return ParamTypeName, nil
	case "bpchar", "char", "character":
		return ParamTypeBPChar, nil
	case "int2", "smallint":
		return ParamTypeInt2, nil
	case "int4", "int", "integer":
		return ParamTypeInt4, nil
	case "int8", "bigint":
		return ParamTypeInt8, nil
	case "float4", "real", "float8", "double precision", "float",
		"numeric", "decimal", "number",
		"json", "jsonb", "bytea", "uuid",
		"date", "time", "time without time zone", "time with time zone", "timetz",
		"timestamp", "timestamp without time zone", "timestamp with time zone", "timestamptz",
		"interval", "vector", "sparsevec", "halfvec", "bit", "varbit", "bit varying",
		"inet", "cidr", "macaddr", "tsvector", "tsquery", "oid", "regclass", "regtype",
		"int4range", "int8range", "numrange", "tsrange", "tstzrange", "daterange":
		return ParamTypeOther, nil
	default:
		return ParamTypeUnspecified, &wasmFuncError{"42704", fmt.Sprintf("type %q does not exist", t)}
	}
}

// parseSQLExecuteLiteral parses common constant literals for EXECUTE arguments
// directly without spawning a nested SELECT. Returns ok=false for general
// expressions (arithmetic, function calls, etc.), which are evaluated at exec time.
func parseSQLExecuteLiteral(raw string) (any, bool, error) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return nil, false, &wasmFuncError{"42601", "empty argument in EXECUTE"}
	}
	// Strip a trailing simple ::type cast if present outside quotes.
	var castType string
	if idx := findTopLevelCast(s); idx >= 0 {
		castType = strings.TrimSpace(s[idx+2:])
		s = strings.TrimSpace(s[:idx])
	}
	var val any
	switch {
	case eqFoldASCII(s, "null"):
		val = nil
	case eqFoldASCII(s, "true"):
		val = true
	case eqFoldASCII(s, "false"):
		val = false
	case len(s) >= 2 && s[0] == '\'' && s[len(s)-1] == '\'':
		inner, end, ok := readQuotedSQL(s, 0, '\'')
		if !ok || end != len(s) {
			return nil, false, nil
		}
		val = inner
	default:
		// Signed integer or decimal number?
		numStr := s
		if numStr[0] == '+' || numStr[0] == '-' {
			numStr = numStr[1:]
		}
		if numStr == "" || numStr[0] < '0' || numStr[0] > '9' {
			return nil, false, nil
		}
		isFloat := false
		for j := 0; j < len(numStr); j++ {
			ch := numStr[j]
			if ch >= '0' && ch <= '9' {
				continue
			}
			if (ch == '.' || ch == 'e' || ch == 'E' || ((ch == '+' || ch == '-') && j > 0 && (numStr[j-1] == 'e' || numStr[j-1] == 'E'))) && !isFloat {
				isFloat = true
				continue
			}
			return nil, false, nil
		}
		if !isFloat {
			if n, err := strconv.ParseInt(s, 10, 64); err == nil {
				val = n
			} else {
				val = query.Number(s)
			}
		} else {
			if _, err := strconv.ParseFloat(s, 64); err != nil {
				return nil, false, nil
			}
			val = query.Number(s)
		}
	}
	if castType != "" {
		pt, err := parseSQLParamTypeName(castType)
		if err != nil {
			return nil, false, err
		}
		if pt != ParamTypeOther && pt != ParamTypeUnspecified {
			val, err = coerceSQLPrepareArg(val, pt)
			if err != nil {
				return nil, false, err
			}
		}
	}
	return val, true, nil
}

func findTopLevelCast(s string) int {
	depth := 0
	for i := 0; i < len(s); i++ {
		if next, ok := skipSQLStringOrComment(s, i); ok {
			i = next - 1
			continue
		}
		switch s[i] {
		case '(':
			depth++
		case ')':
			depth--
		case ':':
			if depth == 0 && i+1 < len(s) && s[i+1] == ':' {
				return i
			}
		}
	}
	return -1
}

func parseSQLPrepareInt(raw string) (int64, error) {
	n, err := strconv.ParseInt(strings.TrimSpace(raw), 10, 64)
	if err != nil {
		if errors.Is(err, strconv.ErrRange) {
			return 0, &wasmFuncError{"22003", "integer out of range"}
		}
		return 0, &wasmFuncError{"22P02", fmt.Sprintf("invalid input syntax for integer: %q", raw)}
	}
	return n, nil
}

func coerceSQLPrepareArg(val any, pt ParamType) (any, error) {
	if val == nil || pt == ParamTypeUnspecified || pt == ParamTypeOther {
		return val, nil
	}
	switch pt {
	case ParamTypeBool:
		switch v := val.(type) {
		case bool:
			return v, nil
		case string:
			switch strings.ToLower(strings.TrimSpace(v)) {
			case "true", "t", "1", "yes", "y", "on":
				return true, nil
			case "false", "f", "0", "no", "n", "off":
				return false, nil
			default:
				return nil, &wasmFuncError{"22P02", fmt.Sprintf("invalid input syntax for type boolean: %q", v)}
			}
		default:
			return nil, &wasmFuncError{"42804", fmt.Sprintf("parameter cannot be coerced to boolean: %T", val)}
		}
	case ParamTypeInt2, ParamTypeInt4, ParamTypeInt8:
		var (
			n   int64
			err error
		)
		switch v := val.(type) {
		case int64:
			n = v
		case query.Number:
			n, err = parseSQLPrepareInt(string(v))
		case string:
			n, err = parseSQLPrepareInt(v)
		default:
			return nil, &wasmFuncError{"42804", fmt.Sprintf("parameter cannot be coerced to integer: %T", val)}
		}
		if err != nil {
			return nil, err
		}
		if pt == ParamTypeInt2 && (n < math.MinInt16 || n > math.MaxInt16) {
			return nil, &wasmFuncError{"22003", "smallint out of range"}
		}
		if pt == ParamTypeInt4 && (n < math.MinInt32 || n > math.MaxInt32) {
			return nil, &wasmFuncError{"22003", "integer out of range"}
		}
		return n, nil
	case ParamTypeText, ParamTypeVarchar, ParamTypeName, ParamTypeBPChar:
		switch v := val.(type) {
		case string:
			return v, nil
		case int64:
			return strconv.FormatInt(v, 10), nil
		case bool:
			if v {
				return "true", nil
			}
			return "false", nil
		case query.Number:
			return string(v), nil
		default:
			return fmt.Sprint(val), nil
		}
	default:
		return val, nil
	}
}
