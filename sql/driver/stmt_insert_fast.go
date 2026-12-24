package driver

import (
	"context"
	sqldriver "database/sql/driver"
	"strconv"
	"strings"
)

const (
	simpleInsertMaxCols  = 32
	simpleInsertCacheCap = 8
)

type simpleInsertTemplate struct {
	table string
	nCols int
	cols  [simpleInsertMaxCols]string
	meta  *tableMeta
	epoch *catalogLayoutEpoch
	stmt  *stmt
}

// simpleInsertCache retains a bounded per-connection set of parameterized
// single-row INSERT statements so repeated ExecContext literal INSERTs on
// tables with secondary indexes or STORED generated columns skip SQL lexing,
// parsing, AST construction, and plan compilation while preserving full
// durability, index maintenance, and constraint semantics.
type simpleInsertCache struct {
	entries [simpleInsertCacheCap]simpleInsertTemplate
	next    int
	hits    int64
	misses  int64
}

func (sc *simpleInsertCache) lookup(spec *simpleInsertSpec, meta *tableMeta, epoch *catalogLayoutEpoch) *stmt {
	for i := range sc.entries {
		e := &sc.entries[i]
		if e.stmt == nil || e.meta != meta || e.epoch != epoch || e.nCols != spec.nCols || e.table != spec.table {
			continue
		}
		match := true
		for c := range spec.nCols {
			if e.cols[c] != spec.cols[c] {
				match = false
				break
			}
		}
		if match {
			sc.hits++
			return e.stmt
		}
	}
	return nil
}

func (sc *simpleInsertCache) store(spec *simpleInsertSpec, meta *tableMeta, epoch *catalogLayoutEpoch, st *stmt) {
	sc.misses++
	slot := -1
	for i := range sc.entries {
		e := &sc.entries[i]
		if e.stmt == nil || e.nCols != spec.nCols || e.table != spec.table {
			continue
		}
		match := true
		for c := range spec.nCols {
			if e.cols[c] != spec.cols[c] {
				match = false
				break
			}
		}
		if match {
			slot = i
			break
		}
	}
	if slot < 0 {
		slot = sc.next
		sc.next = (sc.next + 1) % simpleInsertCacheCap
	}
	if old := sc.entries[slot].stmt; old != nil {
		_ = old.Close()
	}
	e := &sc.entries[slot]
	e.table = spec.table
	e.nCols = spec.nCols
	e.cols = [simpleInsertMaxCols]string{}
	for c := range spec.nCols {
		e.cols[c] = spec.cols[c]
	}
	e.meta = meta
	e.epoch = epoch
	e.stmt = st
}

func (sc *simpleInsertCache) release() {
	for i := range sc.entries {
		if st := sc.entries[i].stmt; st != nil {
			_ = st.Close()
		}
		sc.entries[i] = simpleInsertTemplate{}
	}
	sc.next = 0
}

func buildSimpleInsertTemplateSQL(spec *simpleInsertSpec) string {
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
	st := c.simpleInserts.lookup(spec, meta, epoch)
	if st == nil {
		prepared, err := c.PrepareContext(ctx, buildSimpleInsertTemplateSQL(spec))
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

func skipASCIIWhitespace(s string, i int) int {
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
	i := skipASCIIWhitespace(src, 0)
	var ok bool
	if i, ok = matchASCIIKeyword(src, i, "insert"); !ok {
		return false
	}
	i = skipASCIIWhitespace(src, i)
	if i, ok = matchASCIIKeyword(src, i, "into"); !ok {
		return false
	}
	i = skipASCIIWhitespace(src, i)
	table, i, ok := scanSimpleIdent(src, i)
	if !ok {
		return false
	}
	i = skipASCIIWhitespace(src, i)
	if i >= len(src) || src[i] != '(' {
		return false
	}
	i++
	nCols := 0
	for {
		i = skipASCIIWhitespace(src, i)
		col, next, ok := scanSimpleIdent(src, i)
		if !ok || nCols >= simpleInsertMaxCols {
			return false
		}
		dst.cols[nCols] = col
		nCols++
		i = skipASCIIWhitespace(src, next)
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
	i = skipASCIIWhitespace(src, i)
	if i, ok = matchASCIIKeyword(src, i, "values"); !ok {
		return false
	}
	i = skipASCIIWhitespace(src, i)
	if i >= len(src) || src[i] != '(' {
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
