package pgwire

import (
	_ "embed"
	"strconv"
	"strings"
	"sync"

	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/x/byteview"
	"github.com/thesyncim/vibekit/bytemap"
	"github.com/thesyncim/vibekit/pgscan"
)

// These are the installed JetBrains 2026.2 PostgreSQL-16 full/fragment
// introspection requests. They are a closed protocol contract, not a SQL
// evaluator. Whitespace/comments may vary; every semantic token must match.
// Only schema IDs and explicitly marked relation-name lists are captured.
// Recognition runs exclusively after normal SQL preparation refuses a query.
//
//go:embed catalog_goland_queries.json
var golandQueriesJSON string

//go:embed catalog_jdbc_queries.json
var jdbcQueriesJSON string

// Incremental requests are discovery refresh hints, not PostgreSQL MVCC:
// return the complete bounded snapshot, with NULL object state numbers.
//
//go:embed catalog_goland_incremental_queries.json
var golandIncrementalQueriesJSON string

//go:embed catalog_goland_aux_queries.json
var golandAuxQueriesJSON string

type discoveryShape struct {
	Name       string
	SQL        string
	Columns    []string
	tokens     []string
	resultCols []column
	colIndex   *bytemap.Table[uint32]
	uniqueOnly bool
}

var (
	dSmallInts  [65]string
	dBracedInts [65]string
)

func init() {
	for i := range dSmallInts {
		dSmallInts[i] = strconv.Itoa(i)
		dBracedInts[i] = "{" + dSmallInts[i] + "}"
	}
}

func dSmallIntVal(n int) string {
	if n >= 0 && n < len(dSmallInts) {
		return dSmallInts[n]
	}
	return strconv.Itoa(n)
}

func dBracedIntVal(n int) string {
	if n >= 0 && n < len(dBracedInts) {
		return dBracedInts[n]
	}
	return "{" + strconv.Itoa(n) + "}"
}

func dBoolVal(b bool) string { return boolWord(b, "t", "f") }

func (s *discoveryShape) slot(name string) int {
	if s.colIndex != nil {
		if idx, ok := s.colIndex.GetString(name); ok {
			return int(idx)
		}
	}
	return -1
}

type discoveryQuery struct {
	shape  *discoveryShape
	filter discoveryFilter
	tokens []string
}

var (
	discoveryShapesOnce sync.Once
	discoveryShapes     []discoveryShape
)

func loadDiscoveryShapes() []discoveryShape {
	discoveryShapesOnce.Do(func() {
		var shapes []discoveryShape
		for _, raw := range [...]string{golandQueriesJSON, jdbcQueriesJSON, golandIncrementalQueriesJSON, golandAuxQueriesJSON} {
			var batch []discoveryShape
			if err := vibejson.Unmarshal(byteview.Bytes(raw), &batch); err != nil {
				panic(err)
			}
			shapes = append(shapes, batch...)
		}
		for i := range shapes {
			shapes[i].tokens, _ = discoveryTokens(shapes[i].SQL, nil)
			shapes[i].resultCols = shapes[i].resultColumns()
			idx := bytemap.NewTable[uint32](len(shapes[i].resultCols))
			for ci, c := range shapes[i].resultCols {
				idx.PutString(c.name, uint32(ci))
			}
			shapes[i].colIndex = idx
			if strings.HasPrefix(shapes[i].Name, "JDBC ") {
				shapes[i].uniqueOnly = hasTokenSequence(shapes[i].tokens, "and", "i", ".", "indisunique")
			}
		}
		discoveryShapes = shapes
	})
	return discoveryShapes
}

func containsFoldASCII(s, needle string) bool {
	if len(needle) == 0 {
		return true
	}
	for i := 0; i+len(needle) <= len(s); i++ {
		if eqFoldASCIILower(s[i:i+len(needle)], needle) {
			return true
		}
	}
	return false
}

func mayMatchDiscovery(sql string) bool {
	return containsFoldASCII(sql, "pg_") ||
		containsFoldASCII(sql, "information_schema") ||
		containsFoldASCII(sql, "current_schema") ||
		containsFoldASCII(sql, "datestyle")
}

func hasTokenSequence(tokens []string, seq ...string) bool {
	if len(seq) == 0 {
		return false
	}
	for i := 0; i+len(seq) <= len(tokens); i++ {
		match := true
		for j := range seq {
			if tokens[i+j] != seq[j] {
				match = false
				break
			}
		}
		if match {
			return true
		}
	}
	return false
}

// A finite scanner, deliberately incapable of accepting unrecognized SQL.
// Quoted tokens keep their case and escapes; comments cannot join tokens.
func discoveryTokens(sql string, check func() error) ([]string, error) {
	return discoveryTokensInto(nil, sql, check)
}

func discoveryTokensInto(dst []string, sql string, check func() error) ([]string, error) {
	if len(sql) > 128<<10 {
		return nil, nil
	}
	out := dst[:0]
	for i := 0; i < len(sql); {
		if check != nil {
			if err := check(); err != nil {
				return nil, err
			}
		}
		c, start := sql[i], i
		if c == ' ' || c == '\t' || c == '\r' || c == '\n' {
			i++
			continue
		}
		if strings.HasPrefix(sql[i:], "--") {
			i, _ = pgscan.SkipLineCommentCancelable(sql, i, nil)
			continue
		}
		if strings.HasPrefix(sql[i:], "/*") {
			var ok bool
			i, ok, _ = pgscan.SkipBlockCommentCancelable(sql, i, nil)
			if !ok {
				return nil, nil
			}
			continue
		}
		if c == '\'' || c == '"' {
			var ok bool
			i, ok, _ = pgscan.SkipQuotedCheckedCancelable(sql, i, c, nil)
			if !ok {
				return nil, nil
			}
			out = append(out, sql[start:i])
			continue
		}
		if c == '$' && i+1 < len(sql) && sql[i+1] >= '0' && sql[i+1] <= '9' {
			i += 2
			for i < len(sql) && sql[i] >= '0' && sql[i] <= '9' {
				i++
			}
			out = append(out, sql[start:i])
			continue
		}
		if c == ':' {
			marker := ""
			for _, m := range [...]string{":schema_name", ":table_name", ":table_pattern", ":column_pattern", ":state", ":[*f_names]", ":[*schema_ids]", ":schema_id"} {
				if strings.HasPrefix(sql[i:], m) {
					marker = m
					break
				}
			}
			if marker != "" {
				out = append(out, marker)
				i += len(marker)
				continue
			}
			if strings.HasPrefix(sql[i:], "::") {
				out = append(out, "::")
				i += 2
				continue
			}
		}
		if c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c == '_' || c >= '0' && c <= '9' {
			i++
			for i < len(sql) && (sql[i] >= 'a' && sql[i] <= 'z' || sql[i] >= 'A' && sql[i] <= 'Z' || sql[i] >= '0' && sql[i] <= '9' || sql[i] == '_' || sql[i] == '$') {
				i++
			}
			out = append(out, toLowerASCIIIfNeeded(sql[start:i]))
			continue
		}
		out = append(out, sql[i:i+1])
		i++
	}
	if len(out) > 0 && out[len(out)-1] == ";" {
		out = out[:len(out)-1]
	}
	return out, nil
}

func toLowerASCIIIfNeeded(s string) string {
	return asciiLowerIfUpper(s)
}

type discoveryFilter struct {
	schema                                                         string
	names                                                          []string
	schemaName, tableName, tablePattern, columnPattern             string
	hasSchemaName, hasTableName, hasTablePattern, hasColumnPattern bool
}

func matchDiscovery(tokens, pattern []string) (discoveryFilter, bool) {
	var f discoveryFilter
	i := 0
	for _, want := range pattern {
		if i >= len(tokens) {
			return f, false
		}
		switch want {
		case ":state":
			v := strings.Trim(tokens[i], "'")
			if v != "null" && !strings.HasPrefix(v, "$") {
				if _, err := strconv.ParseUint(v, 10, 32); err != nil {
					return f, false
				}
			}
			i++
		case ":schema_name", ":table_name", ":table_pattern", ":column_pattern":
			t := tokens[i]
			if len(t) < 2 || t[0] != '\'' {
				return f, false
			}
			v := strings.ReplaceAll(t[1:len(t)-1], "''", "'")
			switch want {
			case ":schema_name":
				f.schemaName = v
				f.hasSchemaName = true
			case ":table_name":
				f.tableName = v
				f.hasTableName = true
			case ":table_pattern":
				f.tablePattern = v
				f.hasTablePattern = true
			case ":column_pattern":
				f.columnPattern = v
				f.hasColumnPattern = true
			}
			i++
		case ":schema_id", ":[*schema_ids]":
			if strings.HasPrefix(tokens[i], "$") {
				i++
				continue
			}
			v := strings.Trim(tokens[i], "'")
			if _, err := strconv.ParseUint(v, 10, 32); err != nil {
				return f, false
			}
			if f.schema != "" && f.schema != v {
				return f, false
			}
			f.schema = v
			i++
		case ":[*f_names]":
			// JetBrains renders an empty fragment selection as IN (NULL).
			// It matches no relation, not every relation.
			if tokens[i] == "null" {
				if len(f.names) != 0 {
					return f, false
				}
				f.names = []string{}
				i++
				continue
			}
			var names []string
			unbound := false
			for {
				if i < len(tokens) && strings.HasPrefix(tokens[i], "$") {
					unbound = true
					names = append(names, tokens[i])
					i++
					if i >= len(tokens) || tokens[i] != "," {
						break
					}
					i++
					continue
				}
				if i >= len(tokens) || len(tokens[i]) < 2 || tokens[i][0] != '\'' {
					return f, false
				}
				names = append(names, strings.ReplaceAll(tokens[i][1:len(tokens[i])-1], "''", "'"))
				i++
				if i >= len(tokens) || tokens[i] != "," {
					break
				}
				i++
			}
			if unbound {
				continue
			} // compare values after Bind, not parameter numbers
			if f.names != nil && strings.Join(f.names, "\x00") != strings.Join(names, "\x00") {
				return f, false
			}
			f.names = names
		default:
			if tokens[i] != want {
				return f, false
			}
			i++
		}
	}
	return f, i == len(tokens)
}

func (f discoveryFilter) includes(name string) bool {
	if f.hasSchemaName && !discoveryLike("public", f.schemaName) {
		return false
	}
	if f.hasTableName && f.tableName != name {
		return false
	}
	if f.hasTablePattern && !discoveryLike(name, f.tablePattern) {
		return false
	}
	if f.schema != "" && f.schema != "2200" {
		return false
	}
	if f.names == nil {
		return true
	}
	for _, n := range f.names {
		if n == name {
			return true
		}
	}
	return false
}

func (s *session) discoveryShim(text string, check func() error) (*fixedResult, bool, error) {
	if !mayMatchDiscovery(text) {
		return nil, false, nil
	}
	var tokBuf [64]string
	tokens, err := discoveryTokensInto(tokBuf[:0], text, check)
	if err != nil {
		return nil, false, err
	}
	if len(tokens) == 0 {
		return nil, false, nil
	}
	shapes := loadDiscoveryShapes()
	for i := range shapes {
		shape := &shapes[i]
		if check != nil {
			if err := check(); err != nil {
				return nil, false, err
			}
		}
		filter, ok := matchDiscovery(tokens, shape.tokens)
		if !ok {
			continue
		}
		owned := make([]string, len(tokens))
		copy(owned, tokens)
		return &fixedResult{cols: shape.resultCols, discovery: &discoveryQuery{shape: shape, filter: filter, tokens: owned}}, true, nil
	}
	return nil, false, nil
}

func (s *session) executeDiscovery(q *discoveryQuery, args []any) (*fixedResult, error) {
	f := q.filter
	if !strings.HasPrefix(q.shape.Name, "JDBC ") && len(args) > 0 {
		tokens := append([]string(nil), q.tokens...)
		for i, v := range tokens {
			if len(v) > 1 && v[0] == '$' {
				n, e := strconv.Atoi(v[1:])
				if e != nil || n < 1 || n > len(args) {
					return nil, newError(sqlstateInvalidParameterValue, "invalid metadata parameter")
				}
				if args[n-1] == nil {
					tokens[i] = "null"
					continue
				}
				value, ok := discoveryArgument(args[n-1])
				if !ok {
					return nil, newError(sqlstateInvalidParameterValue, "metadata parameter must be a string or integer")
				}
				tokens[i] = "'" + strings.ReplaceAll(value, "'", "''") + "'"
			}
		}
		var ok bool
		f, ok = matchDiscovery(tokens, q.shape.tokens)
		if !ok {
			return nil, newError(sqlstateInvalidParameterValue, "metadata arguments do not match the discovery contract")
		}
	}
	tables, err := s.sql.Tables(s.operationContext())
	if err != nil {
		return nil, err
	}
	if len(tables) > 16384 {
		return nil, newError(sqlstateProgramLimitExceeded, "catalog discovery exceeds its table bound")
	}
	objects := 0
	for _, t := range tables {
		objects += len(t.Columns) + len(t.Indexes) + 2
		if objects > 65536 {
			return nil, newError(sqlstateProgramLimitExceeded, "catalog discovery exceeds its object bound")
		}
	}
	oids := bytemap.NewTable[uint32](len(tables))
	for _, t := range tables {
		oid := s.server.discoveryOID(t.Name)
		if oid == 0 {
			return nil, newError(sqlstateProgramLimitExceeded, "catalog identity budget exhausted")
		}
		oids.PutString(t.Name, oid)
		if s.server.discoveryOID("index\x00"+t.Name+"\x00"+t.Name+"_pkey") == 0 {
			return nil, newError(sqlstateProgramLimitExceeded, "catalog identity budget exhausted")
		}
		for _, idx := range t.Indexes {
			if s.server.discoveryOID("index\x00"+t.Name+"\x00"+idx.Name) == 0 {
				return nil, newError(sqlstateProgramLimitExceeded, "catalog identity budget exhausted")
			}
		}
	}
	a := catalogAnswer{database: s.database, user: s.user, tables: tables, oidMap: oids}
	if strings.HasPrefix(q.shape.Name, "JDBC ") {
		return s.answerJDBCDiscovery(q.shape, q.filter, &a, args)
	}
	return s.answerDiscovery(q.shape, f, &a)
}
