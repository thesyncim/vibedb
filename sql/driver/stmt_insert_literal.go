package driver

import (
	"context"
	sqldriver "database/sql/driver"
	"strconv"
	"strings"
)

// templateSQL builds the parameterized INSERT template SQL.
func (spec *simpleInsertSpec) templateSQL() string {
	var sb strings.Builder
	sb.Grow(32 + len(spec.table) + spec.nCols*12)
	sb.WriteString("INSERT INTO ")
	sb.WriteString(spec.table)
	sb.WriteString(" (")
	for i := range spec.nCols {
		if i > 0 {
			sb.WriteString(", ")
		}
		sb.WriteString(spec.cols[i])
	}
	sb.WriteString(") VALUES (")
	var numBuf [12]byte
	for i := range spec.nCols {
		if i > 0 {
			sb.WriteString(", ")
		}
		sb.WriteByte('$')
		sb.Write(strconv.AppendInt(numBuf[:0], int64(i+1), 10))
	}
	sb.WriteByte(')')
	return sb.String()
}

func (c *conn) execSimpleInsertTemplate(ctx context.Context, spec *simpleInsertSpec, meta *tableMeta, epoch *catalogLayoutEpoch) (sqldriver.Result, bool, error) {
	if c == nil || c.db == nil || c.open || c.tx != nil || c.memory != nil || meta == nil || spec.nCols == 0 {
		return nil, false, nil
	}
	// Bound string parameters bypass SQL string-literal coercion (such as 'null' -> JSON null
	// in operandValueWithValidation), so fall back to the full SQL path whenever a text literal
	// targets a JSON/JSONB column.
	if meta.hasJSONColumns() {
		for i := range spec.nCols {
			if spec.values[i].kind == simpleInsertLitText && meta.isJSONColumn(spec.cols[i]) {
				return nil, false, nil
			}
		}
	}
	st := c.simpleInserts.lookup(spec, meta, epoch)
	if st == nil {
		prepared, err := c.PrepareContext(ctx, spec.templateSQL())
		if err != nil {
			return nil, false, nil
		}
		var ok bool
		st, ok = prepared.(*stmt)
		if !ok || st == nil {
			_ = prepared.Close()
			return nil, false, nil
		}
		c.simpleInserts.store(spec, meta, epoch, st)
	}
	var args [simpleInsertMaxCols]sqldriver.NamedValue
	for i := range spec.nCols {
		lit := &spec.values[i]
		if lit.kind == simpleInsertLitInt {
			args[i] = sqldriver.NamedValue{Ordinal: i + 1, Value: lit.i64}
		} else {
			args[i] = sqldriver.NamedValue{Ordinal: i + 1, Value: lit.text}
		}
	}
	res, err := st.ExecContext(ctx, args[:spec.nCols])
	return res, true, err
}

type simpleInsertLiteralKind uint8

const (
	simpleInsertLitInt simpleInsertLiteralKind = iota + 1
	simpleInsertLitText
)

type simpleInsertLiteral struct {
	kind simpleInsertLiteralKind
	i64  int64
	text string
}

// simpleInsertSpec captures a parsed single-row literal INSERT statement
// without heap allocations:
//
//	INSERT INTO <table> (<col1>, <col2>, ...) VALUES (<lit1>, <lit2>, ...)
//
// Any expression, escape sequence, parameter placeholder, NULL, multi-row
// VALUES, ON CONFLICT, RETURNING, schema-qualified name, or quoted identifier
// returns ok=false so callers fall through to the full SQL parser.
type simpleInsertSpec struct {
	table  string
	nCols  int
	cols   [simpleInsertMaxCols]string
	values [simpleInsertMaxCols]simpleInsertLiteral
}

func skipWS[S ~string | ~[]byte](s S, i int) int {
	for i < len(s) {
		switch s[i] {
		case ' ', '\t', '\r', '\n':
			i++
		default:
			return i
		}
	}
	return i
}

func skipASCIIWhitespace(s string, i int) int {
	return skipWS(s, i)
}

func matchASCIIKeyword(s string, i int, kw string) (int, bool) {
	if i+len(kw) > len(s) {
		return i, false
	}
	for k := 0; k < len(kw); k++ {
		c := s[i+k]
		if c >= 'A' && c <= 'Z' {
			c += 'a' - 'A'
		}
		if c != kw[k] {
			return i, false
		}
	}
	end := i + len(kw)
	if end < len(s) && isSimpleIdentPart(s[end]) {
		return i, false
	}
	return end, true
}

func isSimpleIdentStart(c byte) bool {
	return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || c == '_'
}

func isSimpleIdentPart(c byte) bool {
	return isSimpleIdentStart(c) || (c >= '0' && c <= '9')
}

func scanSimpleIdent(s string, i int) (string, int, bool) {
	if i >= len(s) || !isSimpleIdentStart(s[i]) {
		return "", i, false
	}
	start := i
	i++
	for i < len(s) && isSimpleIdentPart(s[i]) {
		i++
	}
	return s[start:i], i, true
}

// parseSimpleInsertLiteral parses a single-row literal INSERT into dst with
// zero heap allocations. Trailing whitespace and a single optional semicolon are
// accepted.
func parseSimpleInsertLiteral(src string, dst *simpleInsertSpec) bool {
	table, nCols, i, ok := parseSimpleMultiInsertHeader(src, &dst.cols)
	if !ok {
		return false
	}
	i++
	nVals := 0
	for {
		i = skipASCIIWhitespace(src, i)
		if i >= len(src) || nVals >= nCols {
			return false
		}
		if src[i] == '\'' {
			i++
			start := i
			for i < len(src) && src[i] != '\'' {
				// Reject backslash/NUL/control edge cases to stay 100% faithful
				// to the full SQL lexer.
				if src[i] == '\\' || src[i] == 0 {
					return false
				}
				i++
			}
			if i >= len(src) || src[i] != '\'' {
				return false
			}
			text := src[start:i]
			i++
			// Doubled single quote ('') falls back to the full SQL lexer.
			if i < len(src) && src[i] == '\'' {
				return false
			}
			dst.values[nVals] = simpleInsertLiteral{
				kind: simpleInsertLitText,
				text: text,
			}
		} else if src[i] == '-' || (src[i] >= '0' && src[i] <= '9') {
			start := i
			if src[i] == '-' {
				i++
				if i >= len(src) || src[i] < '0' || src[i] > '9' {
					return false
				}
			}
			for i < len(src) && src[i] >= '0' && src[i] <= '9' {
				i++
			}
			// Reject floats/exponents/suffix identifiers.
			if i < len(src) && (src[i] == '.' || src[i] == 'e' || src[i] == 'E' || isSimpleIdentPart(src[i])) {
				return false
			}
			v, err := strconv.ParseInt(src[start:i], 10, 64)
			if err != nil {
				return false
			}
			dst.values[nVals] = simpleInsertLiteral{
				kind: simpleInsertLitInt,
				i64:  v,
			}
		} else {
			return false
		}
		nVals++
		i = skipASCIIWhitespace(src, i)
		if i >= len(src) {
			return false
		}
		if src[i] == ',' {
			i++
			continue
		}
		if src[i] == ')' {
			i++
			break
		}
		return false
	}
	if nVals != nCols {
		return false
	}
	i = skipASCIIWhitespace(src, i)
	if i < len(src) && src[i] == ';' {
		i = skipASCIIWhitespace(src, i+1)
	}
	if i != len(src) {
		return false
	}
	dst.table = table
	dst.nCols = nCols
	return true
}
