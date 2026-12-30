package driver

import (
	"context"
	sqldriver "database/sql/driver"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/query"
)

const maxSQLPrepares = 256

type sqlPrepareCmdKind uint8

const (
	sqlPrepareCmdPrepare sqlPrepareCmdKind = iota + 1
	sqlPrepareCmdExecute
	sqlPrepareCmdDeallocate
)

type sqlPreparedEntry struct {
	name             string
	sql              string
	stmt             *stmt
	declaredTypes    []ParamType
	hasDeclaredTypes bool
	gen              uint64
}

type sqlPrepareRegistry struct {
	entries []sqlPreparedEntry
	nextGen uint64
}

func (r *sqlPrepareRegistry) find(name string) *sqlPreparedEntry {
	for i := range r.entries {
		if r.entries[i].name == name {
			return &r.entries[i]
		}
	}
	return nil
}

func (r *sqlPrepareRegistry) findGen(name string, gen uint64) *sqlPreparedEntry {
	for i := range r.entries {
		if r.entries[i].name == name && r.entries[i].gen == gen {
			return &r.entries[i]
		}
	}
	return nil
}

func (r *sqlPrepareRegistry) deallocate(name string, all bool) (bool, error) {
	if all {
		r.reset()
		return true, nil
	}
	for i := range r.entries {
		if r.entries[i].name == name {
			err := r.entries[i].stmt.Close()
			last := len(r.entries) - 1
			r.entries[i] = r.entries[last]
			r.entries[last] = sqlPreparedEntry{}
			r.entries = r.entries[:last]
			if len(r.entries) == 0 && cap(r.entries) > 8 {
				r.entries = nil
			}
			return true, err
		}
	}
	return false, nil
}

func (r *sqlPrepareRegistry) reset() {
	for i := range r.entries {
		if r.entries[i].stmt != nil {
			_ = r.entries[i].stmt.Close()
			r.entries[i].stmt = nil
		}
	}
	clear(r.entries)
	r.entries = nil
}

func (c *conn) resetSQLPrepares() {
	if c != nil {
		c.sqlPrepares.reset()
	}
}

// DeallocateSQL removes one or all session-scoped SQL-level prepared statements.
// It returns found=false when a named statement is absent so wire adapters can
// unify extended-protocol and SQL-level DEALLOCATE lookup.
func (s *Session) DeallocateSQL(name string, all bool) (bool, error) {
	if err := s.ready(context.Background()); err != nil {
		return false, err
	}
	return s.conn.sqlPrepares.deallocate(name, all)
}

type sqlPrepareCommand struct {
	name             string
	bodySQL          string
	target           *stmt
	declaredTypes    []ParamType
	args             []any
	argExprs         []string
	targetGen        uint64
	kind             sqlPrepareCmdKind
	all              bool
	hasDeclaredTypes bool
}

func (cmd *sqlPrepareCommand) returnsRows() bool {
	if cmd == nil || cmd.kind != sqlPrepareCmdExecute || cmd.target == nil {
		return false
	}
	t := cmd.target
	return t.query != nil || t.explain || t.mutationCTE || t.outputProcedure() != nil
}

func (cmd *sqlPrepareCommand) targetKind() sqlast.Kind {
	if cmd != nil && cmd.target != nil && cmd.target.tree != nil {
		if cmd.target.explain {
			return sqlast.KindSelect
		}
		return cmd.target.tree.Kind
	}
	switch cmd.kind {
	case sqlPrepareCmdPrepare:
		return sqlast.KindPrepare
	case sqlPrepareCmdExecute:
		return sqlast.KindExecute
	case sqlPrepareCmdDeallocate:
		return sqlast.KindDeallocate
	default:
		return sqlast.KindSelect
	}
}

// matchSQLPrepareLead performs a zero-alloc prefix check for PREPARE, EXECUTE,
// or DEALLOCATE (ignoring leading ASCII whitespace).
func matchSQLPrepareLead(src string) (sqlPrepareCmdKind, int) {
	i := skipASCIIWhitespace(src, 0)
	if i >= len(src) {
		return 0, 0
	}
	rem := src[i:]
	switch rem[0] {
	case 'p', 'P':
		if len(rem) >= 7 && eqFoldASCII(rem[:7], "prepare") && isWordBoundary(rem, 7) {
			return sqlPrepareCmdPrepare, i + 7
		}
	case 'e', 'E':
		if len(rem) >= 7 && eqFoldASCII(rem[:7], "execute") && isWordBoundary(rem, 7) {
			return sqlPrepareCmdExecute, i + 7
		}
	case 'd', 'D':
		if len(rem) >= 10 && eqFoldASCII(rem[:10], "deallocate") && isWordBoundary(rem, 10) {
			return sqlPrepareCmdDeallocate, i + 10
		}
	}
	return 0, 0
}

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

func readSQLIdentifier(s string, i int, noun string) (name string, next int, err error) {
	i = skipSQLWSAndComments(s, i)
	if i >= len(s) {
		return "", i, &wasmFuncError{"42601", "expected " + noun}
	}
	if s[i] == '"' {
		i++
		var buf strings.Builder
		closed := false
		for i < len(s) {
			if s[i] == '"' {
				if i+1 < len(s) && s[i+1] == '"' {
					buf.WriteByte('"')
					i += 2
					continue
				}
				i++
				closed = true
				break
			}
			buf.WriteByte(s[i])
			i++
		}
		if !closed || buf.Len() == 0 {
			return "", i, &wasmFuncError{"42601", "malformed quoted " + noun}
		}
		return buf.String(), i, nil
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

// skipSQLStringOrComment advances past a quoted string, dollar-quoted string,
// quoted identifier, or comment starting at i. Returns (next, true) if one started.
func skipSQLStringOrComment(s string, i int) (int, bool) {
	switch s[i] {
	case '\'':
		i++
		for i < len(s) {
			if s[i] == '\'' {
				if i+1 < len(s) && s[i+1] == '\'' {
					i += 2
					continue
				}
				return i + 1, true
			}
			i++
		}
		return i, true
	case '"':
		i++
		for i < len(s) {
			if s[i] == '"' {
				if i+1 < len(s) && s[i+1] == '"' {
					i += 2
					continue
				}
				return i + 1, true
			}
			i++
		}
		return i, true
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

func (c *conn) prepareSQLPrepareStmt(_ context.Context, origSrc string) (*stmt, bool, error) {
	kind, pos := matchSQLPrepareLead(origSrc)
	if kind == 0 {
		return nil, false, nil
	}
	switch kind {
	case sqlPrepareCmdPrepare:
		cmd, err := parseSQLPrepare(origSrc, pos)
		if err != nil {
			return nil, true, err
		}
		return &stmt{
			conn:       c,
			text:       strings.Clone(origSrc),
			tree:       &sqlast.Statement{Kind: sqlast.KindPrepare},
			sqlPrepare: cmd,
		}, true, nil

	case sqlPrepareCmdDeallocate:
		cmd, err := parseSQLDeallocate(origSrc, pos)
		if err != nil {
			return nil, true, err
		}
		return &stmt{
			conn:       c,
			text:       strings.Clone(origSrc),
			tree:       &sqlast.Statement{Kind: sqlast.KindDeallocate},
			sqlPrepare: cmd,
		}, true, nil

	case sqlPrepareCmdExecute:
		cmd, err := c.parseSQLExecute(origSrc, pos)
		if err != nil {
			return nil, true, err
		}
		return &stmt{
			conn:       c,
			text:       strings.Clone(origSrc),
			tree:       &sqlast.Statement{Kind: cmd.targetKind()},
			sqlPrepare: cmd,
		}, true, nil
	}
	return nil, false, nil
}

func parseSQLPrepare(src string, pos int) (*sqlPrepareCommand, error) {
	name, next, err := readSQLIdentifier(src, pos, "prepared statement name")
	if err != nil {
		return nil, err
	}
	i := skipSQLWSAndComments(src, next)
	// Reject PREPARE TRANSACTION '...' explicitly while allowing a statement named "transaction".
	if w, after := readSQLBareWord(src, pos); eqFoldASCII(w, "transaction") {
		j := skipSQLWSAndComments(src, after)
		if j < len(src) && src[j] == '\'' {
			return nil, &wasmFuncError{"0A000", "prepared transactions are not supported"}
		}
	}
	var declaredTypes []ParamType
	var hasDeclaredTypes bool
	if i < len(src) && src[i] == '(' {
		items, closePos, err := splitSQLCommaList(src, i)
		if err != nil {
			return nil, err
		}
		if len(items) == 1 && items[0] == "" {
			return nil, &wasmFuncError{"42601", "PREPARE parameter type list cannot be empty"}
		}
		declaredTypes = make([]ParamType, len(items))
		for idx, item := range items {
			pt, err := parseSQLParamTypeName(item)
			if err != nil {
				return nil, err
			}
			declaredTypes[idx] = pt
		}
		hasDeclaredTypes = true
		i = skipSQLWSAndComments(src, closePos)
	}
	asWord, afterAs := readSQLBareWord(src, i)
	if !eqFoldASCII(asWord, "as") {
		return nil, &wasmFuncError{"42601", "PREPARE requires AS <statement>"}
	}
	body, err := trimTrailingSemicolon(src[afterAs:])
	if err != nil {
		return nil, err
	}
	if body == "" {
		return nil, &wasmFuncError{"42601", "PREPARE requires a statement after AS"}
	}
	// Disallow nested PREPARE / EXECUTE / DEALLOCATE / DECLARE / FETCH / MOVE / CLOSE.
	if k, _ := matchSQLPrepareLead(body); k != 0 {
		return nil, &wasmFuncError{"42601", "utility statements cannot be prepared with PREPARE"}
	}
	if matchSQLDeclareLead(body) != 0 {
		return nil, &wasmFuncError{"42601", "DECLARE CURSOR cannot be prepared with PREPARE"}
	}
	return &sqlPrepareCommand{
		kind:             sqlPrepareCmdPrepare,
		name:             name,
		bodySQL:          strings.Clone(body),
		declaredTypes:    declaredTypes,
		hasDeclaredTypes: hasDeclaredTypes,
	}, nil
}

func parseSQLDeallocate(src string, pos int) (*sqlPrepareCommand, error) {
	i := skipSQLWSAndComments(src, pos)
	if w, after := readSQLBareWord(src, i); eqFoldASCII(w, "prepare") {
		i = skipSQLWSAndComments(src, after)
	}
	if i >= len(src) {
		return nil, &wasmFuncError{"42601", "DEALLOCATE requires a prepared statement name or ALL"}
	}
	if src[i] != '"' {
		if w, after := readSQLBareWord(src, i); eqFoldASCII(w, "all") {
			if err := expectSQLEnd(src, after, "DEALLOCATE"); err != nil {
				return nil, err
			}
			return &sqlPrepareCommand{kind: sqlPrepareCmdDeallocate, all: true}, nil
		}
	}
	name, next, err := readSQLIdentifier(src, i, "prepared statement name")
	if err != nil {
		return nil, err
	}
	if err := expectSQLEnd(src, next, "DEALLOCATE"); err != nil {
		return nil, err
	}
	return &sqlPrepareCommand{kind: sqlPrepareCmdDeallocate, name: name}, nil
}

func (c *conn) parseSQLExecute(src string, pos int) (*sqlPrepareCommand, error) {
	name, next, err := readSQLIdentifier(src, pos, "prepared statement name")
	if err != nil {
		return nil, err
	}
	entry := c.sqlPrepares.find(name)
	if entry == nil {
		return nil, &wasmFuncError{"26000", fmt.Sprintf("prepared statement %q does not exist", name)}
	}
	i := skipSQLWSAndComments(src, next)
	var rawArgs []string
	if i < len(src) && src[i] == '(' {
		items, closePos, err := splitSQLCommaList(src, i)
		if err != nil {
			return nil, err
		}
		if len(items) == 1 && items[0] == "" {
			return nil, &wasmFuncError{"42601", "EXECUTE argument list cannot be empty"}
		}
		rawArgs = items
		i = closePos
	}
	if err := expectSQLEnd(src, i, "EXECUTE"); err != nil {
		return nil, err
	}
	expected := entry.stmt.NumInput()
	if entry.hasDeclaredTypes && len(entry.declaredTypes) > expected {
		expected = len(entry.declaredTypes)
	}
	if len(rawArgs) != expected {
		return nil, &wasmFuncError{"42601", fmt.Sprintf(
			"wrong number of parameters for prepared statement %q: expected %d, got %d",
			name, expected, len(rawArgs))}
	}
	var args []any
	var argExprs []string
	if len(rawArgs) > 0 {
		args = make([]any, len(rawArgs))
		for idx, expr := range rawArgs {
			val, ok, parseErr := parseSQLExecuteLiteral(expr)
			if parseErr != nil {
				return nil, parseErr
			}
			if ok {
				if idx < len(entry.declaredTypes) {
					val, err = coerceSQLPrepareArg(val, entry.declaredTypes[idx])
					if err != nil {
						return nil, err
					}
				}
				args[idx] = val
			} else {
				if argExprs == nil {
					argExprs = make([]string, len(rawArgs))
				}
				argExprs[idx] = strings.Clone(expr)
			}
		}
	}
	return &sqlPrepareCommand{
		kind:             sqlPrepareCmdExecute,
		name:             name,
		args:             args,
		argExprs:         argExprs,
		declaredTypes:    entry.declaredTypes,
		hasDeclaredTypes: entry.hasDeclaredTypes,
		target:           entry.stmt,
		targetGen:        entry.gen,
	}, nil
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
		inner, ok := unquoteSingleSQLString(s)
		if !ok {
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

func unquoteSingleSQLString(s string) (string, bool) {
	if len(s) < 2 || s[0] != '\'' || s[len(s)-1] != '\'' {
		return "", false
	}
	var buf strings.Builder
	for i := 1; i < len(s)-1; i++ {
		if s[i] == '\'' {
			if i+1 < len(s)-1 && s[i+1] == '\'' {
				buf.WriteByte('\'')
				i++
				continue
			}
			return "", false
		}
		buf.WriteByte(s[i])
	}
	return buf.String(), true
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
		var n int64
		switch v := val.(type) {
		case int64:
			n = v
		case query.Number:
			parsed, err := strconv.ParseInt(string(v), 10, 64)
			if err != nil {
				if errors.Is(err, strconv.ErrRange) {
					return nil, &wasmFuncError{"22003", "integer out of range"}
				}
				return nil, &wasmFuncError{"22P02", fmt.Sprintf("invalid input syntax for integer: %q", string(v))}
			}
			n = parsed
		case string:
			parsed, err := strconv.ParseInt(strings.TrimSpace(v), 10, 64)
			if err != nil {
				if errors.Is(err, strconv.ErrRange) {
					return nil, &wasmFuncError{"22003", "integer out of range"}
				}
				return nil, &wasmFuncError{"22P02", fmt.Sprintf("invalid input syntax for integer: %q", v)}
			}
			n = parsed
		default:
			return nil, &wasmFuncError{"42804", fmt.Sprintf("parameter cannot be coerced to integer: %T", val)}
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

func (c *conn) evalSQLPrepareArgExpr(ctx context.Context, expr string) (any, error) {
	evalSQL := "SELECT " + expr
	st, err := c.prepareContextMode(ctx, evalSQL, false, nil)
	if err != nil {
		return nil, err
	}
	defer st.Close()
	r, err := st.queryRows(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer r.Close()
	if !r.cursor.Next() {
		return nil, nil
	}
	val := r.value(r.cursor.Cell(0))
	if b, ok := val.([]byte); ok {
		val = string(b)
	}
	return val, nil
}

func (c *conn) resolveSQLPrepareArgs(ctx context.Context, cmd *sqlPrepareCommand) ([]any, error) {
	target := cmd.target
	userN := target.NumInput()
	if userN == 0 {
		return nil, nil
	}
	userArgs := make([]any, userN)
	for i := 0; i < userN && i < len(cmd.args); i++ {
		if cmd.argExprs != nil && cmd.argExprs[i] != "" {
			v, err := c.evalSQLPrepareArgExpr(ctx, cmd.argExprs[i])
			if err != nil {
				return nil, err
			}
			if i < len(cmd.declaredTypes) {
				v, err = coerceSQLPrepareArg(v, cmd.declaredTypes[i])
				if err != nil {
					return nil, err
				}
			}
			userArgs[i] = v
		} else {
			userArgs[i] = cmd.args[i]
		}
	}
	if len(target.paramOrder) == 0 {
		out := c.resetArgs(len(userArgs))
		copy(out, userArgs)
		return out, nil
	}
	out := c.resetArgs(len(target.paramOrder))
	for i, num := range target.paramOrder {
		if num < 1 || num > len(userArgs) {
			clear(out)
			return nil, fmt.Errorf("vibedb: invalid parameter index %d", num)
		}
		out[i] = userArgs[num-1]
	}
	return out, nil
}

func (c *conn) execSQLPrepare(ctx context.Context, cmd *sqlPrepareCommand) (sqldriver.Result, error) {
	switch cmd.kind {
	case sqlPrepareCmdPrepare:
		if c.sqlPrepares.find(cmd.name) != nil {
			return nil, &wasmFuncError{"42P05", fmt.Sprintf("prepared statement %q already exists", cmd.name)}
		}
		if len(c.sqlPrepares.entries) >= maxSQLPrepares {
			return nil, &wasmFuncError{"54000", "too many prepared statements"}
		}
		paramHints := prepareParamHintsForBody(cmd.bodySQL, cmd.declaredTypes)
		prevRetain := c.retainReadPreparation
		c.retainReadPreparation = true
		inner, err := c.prepareContextMode(ctx, cmd.bodySQL, false, paramHints)
		c.retainReadPreparation = prevRetain
		if err != nil {
			return nil, err
		}
		c.sqlPrepares.nextGen++
		c.sqlPrepares.entries = append(c.sqlPrepares.entries, sqlPreparedEntry{
			name:             cmd.name,
			sql:              cmd.bodySQL,
			stmt:             inner,
			declaredTypes:    cmd.declaredTypes,
			hasDeclaredTypes: cmd.hasDeclaredTypes,
			gen:              c.sqlPrepares.nextGen,
		})
		return sqldriver.RowsAffected(0), nil

	case sqlPrepareCmdDeallocate:
		found, err := c.sqlPrepares.deallocate(cmd.name, cmd.all)
		if err != nil {
			return nil, err
		}
		if !cmd.all && !found {
			return nil, &wasmFuncError{"26000", fmt.Sprintf("prepared statement %q does not exist", cmd.name)}
		}
		return sqldriver.RowsAffected(0), nil

	case sqlPrepareCmdExecute:
		if c.sqlPrepares.findGen(cmd.name, cmd.targetGen) == nil {
			return nil, &wasmFuncError{"26000", fmt.Sprintf("prepared statement %q does not exist", cmd.name)}
		}
		args, err := c.resolveSQLPrepareArgs(ctx, cmd)
		if err != nil {
			return nil, err
		}
		return cmd.target.exec(ctx, args)
	}
	return nil, errors.New("vibedb: invalid SQL prepare command")
}

func (c *conn) querySQLPrepare(ctx context.Context, cmd *sqlPrepareCommand) (*rows, error) {
	if cmd == nil || cmd.kind != sqlPrepareCmdExecute {
		return nil, errors.New("vibedb: invalid SQL execute query")
	}
	if c.sqlPrepares.findGen(cmd.name, cmd.targetGen) == nil {
		return nil, &wasmFuncError{"26000", fmt.Sprintf("prepared statement %q does not exist", cmd.name)}
	}
	args, err := c.resolveSQLPrepareArgs(ctx, cmd)
	if err != nil {
		return nil, err
	}
	return cmd.target.queryRows(ctx, args)
}

// prepareParamHintsForBody avoids passing trailing unused parameter type hints
// when the body SQL references fewer placeholders than declared in PREPARE.
func prepareParamHintsForBody(body string, declared []ParamType) []ParamType {
	if len(declared) == 0 {
		return nil
	}
	hasDollar := false
	qCount := 0
	for i := 0; i < len(body); i++ {
		if next, ok := skipSQLStringOrComment(body, i); ok {
			i = next - 1
			continue
		}
		switch body[i] {
		case '$':
			if i+1 < len(body) && body[i+1] >= '0' && body[i+1] <= '9' {
				hasDollar = true
			}
		case '?':
			qCount++
		}
	}
	if hasDollar {
		return declared
	}
	if qCount == 0 {
		return nil
	}
	if len(declared) > qCount {
		return declared[:qCount]
	}
	return declared
}
