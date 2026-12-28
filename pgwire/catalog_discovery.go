package pgwire

import (
	_ "embed"
	"strconv"
	"strings"
	"sync"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/x/byteview"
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

const (
	dValEmpty        = ""
	dValZero         = "0"
	dValNegOne       = "-1"
	dValOne          = "1"
	dValThree        = "3"
	dValFour         = "4"
	dValTrue         = "t"
	dValFalse        = "f"
	dValPublic       = "public"
	dValPublicArray  = "{public}"
	dValTable        = "TABLE"
	dValRelKindR     = "r"
	dValPersistenceP = "p"
	dValIndexTypeI   = "i"
	dValOnActionA    = "a"
	dValMatchTypeS   = "s"
	dValB            = "b"
	dValUTC          = "UTC"
	dValExact        = "exact"
	dValJSON         = "json"
	dValJSONOID      = "114"
	dValSchemaOID    = "2200"
	dValAMID         = "9000"
	dValBool         = "bool"
	dValInt8         = "int8"
	dValInt4         = "int4"
	dValText         = "text"
	dValNumeric      = "numeric"
	dValOIDBool      = "16"
	dValOIDInt8      = "20"
	dValOIDInt4      = "23"
	dValOIDText      = "25"
	dValOIDNumeric   = "1700"
)

var (
	dSmallInts = func() [65]string {
		var a [65]string
		for i := range a {
			a[i] = strconv.Itoa(i)
		}
		return a
	}()
	dBracedInts = func() [65]string {
		var a [65]string
		for i := range a {
			a[i] = "{" + strconv.Itoa(i) + "}"
		}
		return a
	}()
)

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

func dBoolVal(b bool) string {
	if b {
		return dValTrue
	}
	return dValFalse
}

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
	if len(s) < len(needle) {
		return false
	}
	first := needle[0]
	limit := len(s) - len(needle)
	for i := 0; i <= limit; i++ {
		c := s[i]
		if c >= 'A' && c <= 'Z' {
			c += 'a' - 'A'
		}
		if c != first {
			continue
		}
		match := true
		for j := 1; j < len(needle); j++ {
			b := s[i+j]
			if b >= 'A' && b <= 'Z' {
				b += 'a' - 'A'
			}
			if b != needle[j] {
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

func mayMatchDiscovery(sql string) bool {
	return containsFoldASCII(sql, "pg_") ||
		containsFoldASCII(sql, "information_schema") ||
		containsFoldASCII(sql, "current_schema") ||
		containsFoldASCII(sql, "datestyle")
}

func hasTokenSequence(tokens []string, seq ...string) bool {
	if len(seq) == 0 || len(tokens) < len(seq) {
		return false
	}
	limit := len(tokens) - len(seq)
	for i := 0; i <= limit; i++ {
		if tokens[i] != seq[0] {
			continue
		}
		match := true
		for j := 1; j < len(seq); j++ {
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
			for i < len(sql) && sql[i] != '\n' {
				i++
			}
			continue
		}
		if strings.HasPrefix(sql[i:], "/*") {
			i += 2
			depth := 1
			for i < len(sql) && depth > 0 {
				if strings.HasPrefix(sql[i:], "/*") {
					depth++
					i += 2
				} else if strings.HasPrefix(sql[i:], "*/") {
					depth--
					i += 2
				} else {
					i++
				}
			}
			if depth != 0 {
				return nil, nil
			}
			continue
		}
		if c == '\'' || c == '"' {
			i++
			closed := false
			for i < len(sql) {
				if sql[i] == c {
					i++
					if i < len(sql) && sql[i] == c {
						i++
						continue
					}
					closed = true
					break
				}
				i++
			}
			if !closed {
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

func discoveryArgument(v any) (string, bool) {
	switch v := v.(type) {
	case query.Number:
		return string(v), true
	case *query.Number:
		return string(*v), true
	case string:
		return v, true
	case *string:
		return *v, true
	case int64:
		return strconv.FormatInt(v, 10), true
	case *int64:
		return strconv.FormatInt(*v, 10), true
	}
	return "", false
}

// JDBC metadata patterns use SQL LIKE, not glob or regular expressions.
// This bounded dynamic program has no exponential wildcard backtracking.
func discoveryLike(value, pattern string) bool {
	if pattern == "%" {
		return true
	}
	if !strings.ContainsAny(pattern, "%_\\") {
		return value == pattern
	}
	v, p := []rune(value), []rune(pattern)
	if len(v) > 4096 || len(p) > 4096 {
		return false
	}
	var rowBuf [64]bool
	var row []bool
	if len(v)+1 <= len(rowBuf) {
		row = rowBuf[:len(v)+1]
	} else {
		row = make([]bool, len(v)+1)
	}
	row[0] = true
	for i := 0; i < len(p); i++ {
		c := p[i]
		literal := false
		if c == '\\' {
			i++
			if i == len(p) {
				return false
			}
			c = p[i]
			literal = true
		}
		if c == '%' && !literal {
			for j := 1; j <= len(v); j++ {
				row[j] = row[j] || row[j-1]
			}
			continue
		}
		for j := len(v); j > 0; j-- {
			row[j] = row[j-1] && (c == v[j-1] || c == '_' && !literal)
		}
		row[0] = false
	}
	return row[len(v)]
}

// discoveryColumnsVisit iterates a table's declared columns, synthetic primary
// key (if absent from declared columns), and trailing /$doc pseudo-column with
// zero slice allocation.
func discoveryColumnsVisit(t *sqldriver.TableInfo, fn func(pos int, path string, required bool, types sqlast.JSONType)) {
	foundPK := false
	pos := 1
	for i := range t.Columns {
		c := t.Columns[i]
		if c.Path == t.PrimaryKey {
			foundPK = true
		}
		fn(pos, c.Path, c.Required, c.Types)
		pos++
	}
	if !foundPK && t.PrimaryKey != "" {
		fn(pos, t.PrimaryKey, true, 0)
		pos++
	}
	fn(pos, "/$doc", true, 0)
}

func discoveryColumnPosition(t *sqldriver.TableInfo, path string) int {
	pos := 1
	foundPK := false
	for i := range t.Columns {
		cp := t.Columns[i].Path
		if cp == path {
			return pos
		}
		if cp == t.PrimaryKey {
			foundPK = true
		}
		pos++
	}
	if !foundPK && t.PrimaryKey != "" {
		if path == t.PrimaryKey {
			return pos
		}
		pos++
	}
	if path == "/$doc" {
		return pos
	}
	return 0
}

func (shape *discoveryShape) resultColumns() []column {
	cols := textCols(shape.Columns...)
	if shape.Name == "GoLand search path" {
		cols[1].typ = columnType{oid: 1009, size: -1}
	}
	if strings.HasPrefix(shape.Name, "JDBC ") {
		jdbcDiscoveryColumnTypes(cols)
		return cols
	}
	// Numbers and booleans have truthful wire types. State numbers are NULL:
	// this adapter has no PostgreSQL transaction IDs.
	for i := range cols {
		n := cols[i].name
		if strings.HasSuffix(n, "_id") || strings.HasSuffix(n, "_number") || n == "id" || n == "oid" || n == "indexrelid" || n == "schemaid" || n == "majoroid" || n == "position" || n == "column_position" || n == "col_idx" || n == "type_mod" || n == "column_options" || n == "startup_time" || n == "current_txid" {
			cols[i].typ = typeInt8
		}
		if strings.HasPrefix(n, "is_") || strings.HasPrefix(n, "can_") || n == "usesuper" || n == "mandatory" || n == "in_key" || n == "allow_connections" || n == "table_with_oids" || n == "column_is_inherited" || n == "column_is_dropped" || n == "nulls_not_distinct" || n == "no_inherit" {
			cols[i].typ = typeBool
		}
	}
	return cols
}

func (s *session) answerDiscovery(shape *discoveryShape, f discoveryFilter, a *catalogAnswer) (*fixedResult, error) {
	cols := shape.resultCols
	ncols := len(cols)
	rows := fixedRows{ncols: ncols}
	var buildErr error
	var totalBytes int64
	newRow := func() int {
		if buildErr != nil || ncols == 0 {
			return -1
		}
		if err := s.cancellationError(); err != nil {
			buildErr = err
			return -1
		}
		if s.server.opts.MaxResultRows >= 0 && rows.nrows >= s.server.opts.MaxResultRows {
			buildErr = newError(sqlstateProgramLimitExceeded, "catalog discovery exceeds its result budget")
			return -1
		}
		return rows.addBlankRow()
	}
	finishRow := func(base int) bool {
		if buildErr != nil {
			return false
		}
		charge := int64(24 + ncols*16)
		for i := range ncols {
			if rows.isValid(base + i) {
				charge += int64(len(rows.vals[base+i]))
			}
		}
		if s.server.opts.MaxResultBytes >= 0 && charge > s.server.opts.MaxResultBytes-totalBytes {
			rows.discardLastRow()
			buildErr = newError(sqlstateProgramLimitExceeded, "catalog discovery exceeds its result budget")
			return false
		}
		totalBytes += charge
		return true
	}
	ownerStr := a.user
	dbStr := a.database

	switch shape.Name {
	case "GoLand search path":
		if r := newRow(); r >= 0 {
			rows.set(r, shape.slot("a"), dbStr)
			rows.set(r, shape.slot("b"), dValPublicArray)
			finishRow(r)
		}
	case "ServerStartupTime":
		if r := newRow(); r >= 0 {
			rows.set(r, shape.slot("startup_time"), strconv.FormatInt((s.server.started.UnixMilli()+500)/1000, 10))
			finishRow(r)
		}
	case "IsSuperUser":
		if r := newRow(); r >= 0 {
			rows.set(r, shape.slot("usesuper"), dValFalse)
			finishRow(r)
		}
	case "ListDatabases":
		if r := newRow(); r >= 0 {
			rows.set(r, shape.slot("id"), dValOne)
			rows.set(r, shape.slot("name"), dbStr)
			rows.set(r, shape.slot("is_template"), dValFalse)
			rows.set(r, shape.slot("allow_connections"), dValTrue)
			rows.set(r, shape.slot("owner"), ownerStr)
			finishRow(r)
		}
	case "ListSchemas":
		if r := newRow(); r >= 0 {
			rows.set(r, shape.slot("id"), dValSchemaOID)
			rows.set(r, shape.slot("name"), dValPublic)
			rows.set(r, shape.slot("owner"), ownerStr)
			finishRow(r)
		}
	case "StateNumber", "CurrentXid":
		if r := newRow(); r >= 0 {
			finishRow(r)
		}
	case "RetrieveTimeZones":
		if r := newRow(); r >= 0 {
			rows.set(r, shape.slot("name"), dValUTC)
			rows.set(r, shape.slot("is_dst"), dValFalse)
			finishRow(r)
		}
	case "RetrieveAccessMethods":
		if r := newRow(); r >= 0 {
			rows.set(r, shape.slot("access_method_id"), dValAMID)
			rows.set(r, shape.slot("access_method_name"), dValExact)
			rows.set(r, shape.slot("access_method_type"), dValIndexTypeI)
			finishRow(r)
		}
	case "RetrieveExistentAccessMethods":
		if r := newRow(); r >= 0 {
			rows.set(r, shape.slot("oid"), dValAMID)
			finishRow(r)
		}
	case "RetrieveExistentTables":
		sOID := shape.slot("oid")
		rows.reserve(len(a.tables))
		for ti := range a.tables {
			t := &a.tables[ti]
			if !f.includes(t.Name) {
				continue
			}
			oid, _ := a.oidByName(t.Name)
			r := newRow()
			if r < 0 {
				break
			}
			rows.set(r, sOID, strconv.FormatUint(uint64(oid), 10))
			if !finishRow(r) {
				break
			}
		}
	case "RetrieveTables":
		sKind := shape.slot("table_kind")
		sName := shape.slot("table_name")
		sID := shape.slot("table_id")
		sWithOIDs := shape.slot("table_with_oids")
		sTS := shape.slot("tablespace_id")
		sPers := shape.slot("persistence")
		sPart := shape.slot("is_partition")
		sAM := shape.slot("am_id")
		sOwner := shape.slot("owner")
		rows.reserve(len(a.tables))
		for ti := range a.tables {
			t := &a.tables[ti]
			if !f.includes(t.Name) {
				continue
			}
			oid, _ := a.oidByName(t.Name)
			r := newRow()
			if r < 0 {
				break
			}
			rows.set(r, sKind, dValRelKindR)
			rows.set(r, sName, t.Name)
			rows.set(r, sID, strconv.FormatUint(uint64(oid), 10))
			rows.set(r, sWithOIDs, dValFalse)
			rows.set(r, sTS, dValZero)
			rows.set(r, sPers, dValPersistenceP)
			rows.set(r, sPart, dValFalse)
			rows.set(r, sAM, dValZero)
			rows.set(r, sOwner, ownerStr)
			if !finishRow(r) {
				break
			}
		}
	case "L1_ListAllExistentObjects", "L1_ListAllMajorNames":
		sOID := shape.slot("oid")
		sSchema := shape.slot("schemaid")
		sKind := shape.slot("kind")
		sName := shape.slot("name")
		rows.reserve(len(a.tables))
		for ti := range a.tables {
			t := &a.tables[ti]
			if !f.includes(t.Name) {
				continue
			}
			oid, _ := a.oidByName(t.Name)
			r := newRow()
			if r < 0 {
				break
			}
			rows.set(r, sOID, strconv.FormatUint(uint64(oid), 10))
			rows.set(r, sSchema, dValSchemaOID)
			rows.set(r, sKind, dValRelKindR)
			rows.set(r, sName, t.Name)
			if !finishRow(r) {
				break
			}
		}
	case "RetrieveColumns", "L1_RetrieveColumnNames":
		sTableID := shape.slot("table_id")
		sColPos := shape.slot("column_position")
		sColName := shape.slot("column_name")
		sTypeMod := shape.slot("type_mod")
		sDims := shape.slot("dimensions_number")
		sTypeSpec := shape.slot("type_spec")
		sTypeID := shape.slot("type_id")
		sMandatory := shape.slot("mandatory")
		sInherited := shape.slot("column_is_inherited")
		sDropped := shape.slot("column_is_dropped")
		sIdent := shape.slot("identity_kind")
		sGen := shape.slot("generated")
		sSchema := shape.slot("schemaid")
		sMajor := shape.slot("majoroid")
		sKind := shape.slot("kind")
		sPos := shape.slot("position")
		sName := shape.slot("name")
		colHint := 0
		for ti := range a.tables {
			t := &a.tables[ti]
			if f.includes(t.Name) {
				// discoveryColumnsVisit always appends /$doc (and PK when absent).
				n := len(t.Columns) + 1
				if t.PrimaryKey != "" {
					foundPK := false
					for ci := range t.Columns {
						if t.Columns[ci].Path == t.PrimaryKey {
							foundPK = true
							break
						}
					}
					if !foundPK {
						n++
					}
				}
				colHint += n
			}
		}
		rows.reserve(colHint)
		for ti := range a.tables {
			t := &a.tables[ti]
			if !f.includes(t.Name) {
				continue
			}
			oid, _ := a.oidByName(t.Name)
			idStr := strconv.FormatUint(uint64(oid), 10)
			discoveryColumnsVisit(t, func(pos int, path string, required bool, types sqlast.JSONType) {
				if buildErr != nil {
					return
				}
				r := newRow()
				if r < 0 {
					return
				}
				posStr := dSmallIntVal(pos)
				nameStr := pointerDisplayName(path)
				rows.set(r, sTableID, idStr)
				rows.set(r, sColPos, posStr)
				rows.set(r, sColName, nameStr)
				rows.set(r, sTypeMod, dValNegOne)
				rows.set(r, sDims, dValZero)
				rows.set(r, sTypeSpec, dValJSON)
				rows.set(r, sTypeID, dValJSONOID)
				rows.set(r, sMandatory, dBoolVal(required && types&sqlast.TypeNull == 0))
				rows.set(r, sInherited, dValFalse)
				rows.set(r, sDropped, dValFalse)
				rows.set(r, sIdent, dValEmpty)
				rows.set(r, sGen, dValEmpty)
				rows.set(r, sSchema, dValSchemaOID)
				rows.set(r, sMajor, idStr)
				rows.set(r, sKind, dValRelKindR)
				rows.set(r, sPos, posStr)
				rows.set(r, sName, nameStr)
				finishRow(r)
			})
			if buildErr != nil {
				break
			}
		}
	case "RetrieveExistentIndices", "RetrieveIndices", "RetrieveIndexColumns", "RetrieveExistentConstraints", "RetrieveConstraints":
		sIdxRelID := shape.slot("indexrelid")
		sTableID := shape.slot("table_id")
		sTableKind := shape.slot("table_kind")
		sIdxName := shape.slot("index_name")
		sIdxID := shape.slot("index_id")
		sUnique := shape.slot("is_unique")
		sPrimary := shape.slot("is_primary")
		sNulls := shape.slot("nulls_not_distinct")
		sTS := shape.slot("tablespace_id")
		sAM := shape.slot("access_method_id")
		sColIdx := shape.slot("col_idx")
		sInKey := shape.slot("in_key")
		sColPos := shape.slot("column_position")
		sColOpts := shape.slot("column_options")
		sCanOrder := shape.slot("can_order")
		sOID := shape.slot("oid")
		sConID := shape.slot("con_id")
		sConName := shape.slot("con_name")
		sConKind := shape.slot("con_kind")
		sConCols := shape.slot("con_columns")
		sRefTable := shape.slot("ref_table_id")
		sDefer := shape.slot("is_deferrable")
		sInitDef := shape.slot("is_init_deferred")
		sNotEnf := shape.slot("is_not_enforced")
		sNotVal := shape.slot("is_not_validated")
		sPeriod := shape.slot("is_defined_with_period")
		sNoInh := shape.slot("no_inherit")
		sOnUpd := shape.slot("on_update")
		sOnDel := shape.slot("on_delete")
		sMatch := shape.slot("match_type")
		emitIndex := func(t *sqldriver.TableInfo, idStr string, name string, paths []string, unique, primary bool) {
			if buildErr != nil {
				return
			}
			indexIDStr := strconv.FormatUint(uint64(s.server.discoveryOID("index\x00"+t.Name+"\x00"+name)), 10)
			switch shape.Name {
			case "RetrieveExistentIndices":
				if r := newRow(); r >= 0 {
					rows.set(r, sIdxRelID, indexIDStr)
					finishRow(r)
				}
			case "RetrieveIndices":
				if r := newRow(); r >= 0 {
					rows.set(r, sTableID, idStr)
					rows.set(r, sTableKind, dValRelKindR)
					rows.set(r, sIdxName, name)
					rows.set(r, sIdxID, indexIDStr)
					rows.set(r, sUnique, dBoolVal(unique))
					rows.set(r, sPrimary, dBoolVal(primary))
					rows.set(r, sNulls, dValFalse)
					rows.set(r, sTS, dValZero)
					rows.set(r, sAM, dValAMID)
					finishRow(r)
				}
			case "RetrieveIndexColumns":
				for k, path := range paths {
					if pos := discoveryColumnPosition(t, path); pos > 0 {
						r := newRow()
						if r < 0 {
							return
						}
						rows.set(r, sIdxID, indexIDStr)
						rows.set(r, sColIdx, dSmallIntVal(k+1))
						rows.set(r, sInKey, dValTrue)
						rows.set(r, sColPos, dSmallIntVal(pos))
						rows.set(r, sColOpts, dValZero)
						rows.set(r, sCanOrder, dValFalse)
						if !finishRow(r) {
							return
						}
					}
				}
			case "RetrieveExistentConstraints":
				if primary {
					if r := newRow(); r >= 0 {
						rows.set(r, sOID, indexIDStr)
						finishRow(r)
					}
				}
			case "RetrieveConstraints":
				if primary {
					if r := newRow(); r >= 0 {
						pos := discoveryColumnPosition(t, t.PrimaryKey)
						rows.set(r, sTableID, idStr)
						rows.set(r, sTableKind, dValRelKindR)
						rows.set(r, sConID, indexIDStr)
						rows.set(r, sConName, name)
						rows.set(r, sConKind, dValPersistenceP)
						rows.set(r, sConCols, dBracedIntVal(pos))
						rows.set(r, sIdxID, indexIDStr)
						rows.set(r, sRefTable, dValZero)
						rows.set(r, sDefer, dValFalse)
						rows.set(r, sInitDef, dValFalse)
						rows.set(r, sNotEnf, dValFalse)
						rows.set(r, sNotVal, dValFalse)
						rows.set(r, sPeriod, dValFalse)
						rows.set(r, sNoInh, dValTrue)
						rows.set(r, sOnUpd, dValOnActionA)
						rows.set(r, sOnDel, dValOnActionA)
						rows.set(r, sMatch, dValMatchTypeS)
						finishRow(r)
					}
				}
			}
		}
		var pkPath [1]string
		idxHint := 0
		for ti := range a.tables {
			if f.includes(a.tables[ti].Name) {
				idxHint++
				if shape.Name != "RetrieveExistentConstraints" && shape.Name != "RetrieveConstraints" {
					idxHint += len(a.tables[ti].Indexes)
				}
			}
		}
		rows.reserve(idxHint)
		for ti := range a.tables {
			t := &a.tables[ti]
			if !f.includes(t.Name) {
				continue
			}
			oid, _ := a.oidByName(t.Name)
			idStr := strconv.FormatUint(uint64(oid), 10)
			pkPath[0] = t.PrimaryKey
			emitIndex(t, idStr, t.Name+"_pkey", pkPath[:], true, true)
			if buildErr != nil {
				break
			}
			if shape.Name != "RetrieveExistentConstraints" && shape.Name != "RetrieveConstraints" {
				for ii := range t.Indexes {
					idx := &t.Indexes[ii]
					emitIndex(t, idStr, idx.Name, idx.Paths, idx.Unique, false)
					if buildErr != nil {
						break
					}
				}
			}
			if buildErr != nil {
				break
			}
		}
		// All other recognized requests describe object classes VibeDB does not
		// have: routines, views, foreign keys, triggers, roles, sequences, etc.
		// Their exact column contract is retained, with zero fabricated objects.
	}
	if buildErr != nil {
		return nil, buildErr
	}
	return catalogResult(cols, rows), nil
}

func (s *Server) discoveryOID(name string) uint32 {
	s.catalogMu.Lock()
	defer s.catalogMu.Unlock()
	if oid, ok := s.catalogIDs.GetString(name); ok {
		return oid
	}
	if s.catalogIDs.Len() >= 65536 || len(name) > (4<<20)-s.catalogNameBytes {
		return 0
	}
	if s.catalogNext == 0 {
		s.catalogNext = firstCatalogTableOID
	}
	oid := s.catalogNext
	s.catalogNext++
	s.catalogIDs.PutString(name, oid)
	s.catalogNameBytes += len(name)
	return oid
}
