package pgwire

import (
	_ "embed"
	"github.com/thesyncim/vibekit/pgscan"
	"strconv"
	"strings"
	"sync"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/query"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/x/byteview"
	"github.com/thesyncim/vibekit/bytemap"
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
	found := 0
	discoveryColumnsVisit(t, func(pos int, p string, _ bool, _ sqlast.JSONType) {
		if found == 0 && p == path {
			found = pos
		}
	})
	return found
}

var discoveryInt8Cols = map[string]bool{
	"id": true, "oid": true, "indexrelid": true, "schemaid": true,
	"majoroid": true, "position": true, "column_position": true,
	"col_idx": true, "type_mod": true, "column_options": true,
	"startup_time": true, "current_txid": true,
}

var discoveryBoolCols = map[string]bool{
	"usesuper": true, "mandatory": true, "in_key": true,
	"allow_connections": true, "table_with_oids": true,
	"column_is_inherited": true, "column_is_dropped": true,
	"nulls_not_distinct": true, "no_inherit": true,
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
		if discoveryInt8Cols[n] || strings.HasSuffix(n, "_id") || strings.HasSuffix(n, "_number") {
			cols[i].typ = typeInt8
		}
		if discoveryBoolCols[n] || strings.HasPrefix(n, "is_") || strings.HasPrefix(n, "can_") {
			cols[i].typ = typeBool
		}
	}
	return cols
}

type discoveryRowBuilder struct {
	s          *session
	rows       fixedRows
	ncols      int
	buildErr   error
	totalBytes int64
}

func newDiscoveryRowBuilder(s *session, ncols int) discoveryRowBuilder {
	return discoveryRowBuilder{s: s, rows: fixedRows{ncols: ncols}, ncols: ncols}
}

func (b *discoveryRowBuilder) newRow() int {
	if b.buildErr != nil || b.ncols == 0 {
		return -1
	}
	if err := b.s.cancellationError(); err != nil {
		b.buildErr = err
		return -1
	}
	if b.s.server.opts.MaxResultRows >= 0 && b.rows.nrows >= b.s.server.opts.MaxResultRows {
		b.buildErr = newError(sqlstateProgramLimitExceeded, "catalog discovery exceeds its result budget")
		return -1
	}
	return b.rows.addBlankRow()
}

func (b *discoveryRowBuilder) finishRow(base int) bool {
	if b.buildErr != nil {
		return false
	}
	charge := int64(24 + b.ncols*16)
	for i := range b.ncols {
		if b.rows.isValid(base + i) {
			charge += int64(len(b.rows.vals[base+i]))
		}
	}
	if b.s.server.opts.MaxResultBytes >= 0 && charge > b.s.server.opts.MaxResultBytes-b.totalBytes {
		b.rows.discardLastRow()
		b.buildErr = newError(sqlstateProgramLimitExceeded, "catalog discovery exceeds its result budget")
		return false
	}
	b.totalBytes += charge
	return true
}

func forEachFilteredTable(tables []sqldriver.TableInfo, f discoveryFilter, fn func(t *sqldriver.TableInfo) bool) {
	for ti := range tables {
		if t := &tables[ti]; f.includes(t.Name) && !fn(t) {
			return
		}
	}
}

func discoveryColHint(tables []sqldriver.TableInfo, f discoveryFilter) int {
	hint := 0
	forEachFilteredTable(tables, f, func(t *sqldriver.TableInfo) bool {
		discoveryColumnsVisit(t, func(int, string, bool, sqlast.JSONType) { hint++ })
		return true
	})
	return hint
}

func (b *discoveryRowBuilder) eachTable(a *catalogAnswer, f discoveryFilter, fn func(r int, t *sqldriver.TableInfo, oid uint32) error) {
	b.rows.reserve(len(a.tables))
	forEachFilteredTable(a.tables, f, func(t *sqldriver.TableInfo) bool {
		r := b.newRow()
		if r < 0 {
			return false
		}
		oid, _ := a.oidByName(t.Name)
		if err := fn(r, t, oid); err != nil {
			b.buildErr = err
			return false
		}
		return b.finishRow(r)
	})
}

func (b *discoveryRowBuilder) setCols(r int, colIdxs []int, vals ...string) {
	for i, c := range colIdxs {
		b.rows.set(r, c, vals[i])
	}
}

func (b *discoveryRowBuilder) emitCols(colIdxs []int, vals ...string) bool {
	r := b.newRow()
	if r < 0 {
		return false
	}
	b.setCols(r, colIdxs, vals...)
	return b.finishRow(r)
}

func (b *discoveryRowBuilder) eachTableColumn(a *catalogAnswer, f discoveryFilter, fn func(t *sqldriver.TableInfo, oid uint32, pos int, path string, required bool, types sqlast.JSONType)) {
	b.rows.reserve(discoveryColHint(a.tables, f))
	forEachFilteredTable(a.tables, f, func(t *sqldriver.TableInfo) bool {
		oid, _ := a.oidByName(t.Name)
		discoveryColumnsVisit(t, func(pos int, path string, required bool, types sqlast.JSONType) {
			if b.buildErr == nil {
				fn(t, oid, pos, path, required, types)
			}
		})
		return b.buildErr == nil
	})
}

func discoveryIndexHint(tables []sqldriver.TableInfo, f discoveryFilter, includeSecondary, uniqueOnly, perCol bool) int {
	hint := 0
	forEachFilteredTable(tables, f, func(t *sqldriver.TableInfo) bool {
		hint++
		if !includeSecondary {
			return true
		}
		for ii := range t.Indexes {
			if !uniqueOnly || t.Indexes[ii].Unique {
				if perCol {
					hint += len(t.Indexes[ii].Paths)
				} else {
					hint++
				}
			}
		}
		return true
	})
	return hint
}

func (b *discoveryRowBuilder) eachTableIndex(a *catalogAnswer, f discoveryFilter, includeSecondary, uniqueOnly bool, fn func(t *sqldriver.TableInfo, oid uint32, name string, paths []string, unique, primary bool)) {
	var pkPath [1]string
	forEachFilteredTable(a.tables, f, func(t *sqldriver.TableInfo) bool {
		oid, _ := a.oidByName(t.Name)
		pkPath[0] = t.PrimaryKey
		fn(t, oid, t.Name+"_pkey", pkPath[:], true, true)
		if b.buildErr != nil {
			return false
		}
		if includeSecondary {
			for ii := range t.Indexes {
				idx := &t.Indexes[ii]
				if uniqueOnly && !idx.Unique {
					continue
				}
				fn(t, oid, idx.Name, idx.Paths, idx.Unique, false)
				if b.buildErr != nil {
					return false
				}
			}
		}
		return true
	})
}

func (s *session) answerDiscovery(shape *discoveryShape, f discoveryFilter, a *catalogAnswer) (*fixedResult, error) {
	cols := shape.resultCols
	rb := newDiscoveryRowBuilder(s, len(cols))
	rows := &rb.rows
	newRow := rb.newRow
	finishRow := rb.finishRow
	set := func(r int, col, val string) { rows.set(r, shape.slot(col), val) }
	setAll := func(r int, kv ...string) {
		for i := 0; i < len(kv); i += 2 {
			rows.set(r, shape.slot(kv[i]), kv[i+1])
		}
	}
	eachTable := func(fn func(r int, t *sqldriver.TableInfo, oidStr string)) {
		rb.eachTable(a, f, func(r int, t *sqldriver.TableInfo, oid uint32) error {
			fn(r, t, strconv.FormatUint(uint64(oid), 10))
			return nil
		})
	}
	emitRow := func(kv ...string) {
		if r := newRow(); r >= 0 {
			setAll(r, kv...)
			finishRow(r)
		}
	}
	ownerStr := a.user
	dbStr := a.database

	switch shape.Name {
	case "GoLand search path":
		emitRow("a", dbStr, "b", "{public}")
	case "ServerStartupTime":
		emitRow("startup_time", strconv.FormatInt((s.server.started.UnixMilli()+500)/1000, 10))
	case "IsSuperUser":
		emitRow("usesuper", "f")
	case "ListDatabases":
		emitRow("id", "1", "name", dbStr, "is_template", "f", "allow_connections", "t", "owner", ownerStr)
	case "ListSchemas":
		emitRow("id", "2200", "name", "public", "owner", ownerStr)
	case "StateNumber", "CurrentXid":
		emitRow()
	case "RetrieveTimeZones":
		emitRow("name", "UTC", "is_dst", "f")
	case "RetrieveAccessMethods":
		emitRow("access_method_id", "9000", "access_method_name", "exact", "access_method_type", "i")
	case "RetrieveExistentAccessMethods":
		emitRow("oid", "9000")
	case "RetrieveExistentTables":
		sOID := shape.slot("oid")
		eachTable(func(r int, _ *sqldriver.TableInfo, oidStr string) {
			rows.set(r, sOID, oidStr)
		})
	case "RetrieveTables":
		eachTable(func(r int, t *sqldriver.TableInfo, oidStr string) {
			setAll(r, "table_kind", "r", "table_name", t.Name, "table_id", oidStr,
				"table_with_oids", "f", "tablespace_id", "0", "persistence", "p",
				"is_partition", "f", "am_id", "0", "owner", ownerStr)
		})
	case "L1_ListAllExistentObjects", "L1_ListAllMajorNames":
		eachTable(func(r int, t *sqldriver.TableInfo, oidStr string) {
			setAll(r, "oid", oidStr, "schemaid", "2200", "kind", "r", "name", t.Name)
		})
	case "RetrieveColumns", "L1_RetrieveColumnNames":
		rb.eachTableColumn(a, f, func(_ *sqldriver.TableInfo, oid uint32, pos int, path string, required bool, types sqlast.JSONType) {
			r := newRow()
			if r < 0 {
				return
			}
			idStr := strconv.FormatUint(uint64(oid), 10)
			posStr := dSmallIntVal(pos)
			nameStr := pointerDisplayName(path)
			setAll(r, "table_id", idStr, "column_position", posStr, "column_name", nameStr,
				"type_mod", "-1", "dimensions_number", "0", "type_spec", "json", "type_id", "114",
				"mandatory", dBoolVal(required && types&sqlast.TypeNull == 0),
				"column_is_inherited", "f", "column_is_dropped", "f",
				"identity_kind", "", "generated", "",
				"schemaid", "2200", "majoroid", idStr, "kind", "r", "position", posStr, "name", nameStr)
			finishRow(r)
		})
	case "RetrieveExistentIndices", "RetrieveIndices", "RetrieveIndexColumns", "RetrieveExistentConstraints", "RetrieveConstraints":
		includeSecondary := shape.Name != "RetrieveExistentConstraints" && shape.Name != "RetrieveConstraints"
		rows.reserve(discoveryIndexHint(a.tables, f, includeSecondary, false, false))
		rb.eachTableIndex(a, f, includeSecondary, false, func(t *sqldriver.TableInfo, oid uint32, name string, paths []string, unique, primary bool) {
			idStr := strconv.FormatUint(uint64(oid), 10)
			indexIDStr := strconv.FormatUint(uint64(s.server.discoveryOID("index\x00"+t.Name+"\x00"+name)), 10)
			switch shape.Name {
			case "RetrieveExistentIndices":
				if r := newRow(); r >= 0 {
					set(r, "indexrelid", indexIDStr)
					finishRow(r)
				}
			case "RetrieveIndices":
				if r := newRow(); r >= 0 {
					setAll(r, "table_id", idStr, "table_kind", "r", "index_name", name, "index_id", indexIDStr,
						"is_unique", dBoolVal(unique), "is_primary", dBoolVal(primary), "nulls_not_distinct", "f",
						"tablespace_id", "0", "access_method_id", "9000")
					finishRow(r)
				}
			case "RetrieveIndexColumns":
				for k, path := range paths {
					if pos := discoveryColumnPosition(t, path); pos > 0 {
						r := newRow()
						if r < 0 {
							return
						}
						setAll(r, "index_id", indexIDStr, "col_idx", dSmallIntVal(k+1), "in_key", "t",
							"column_position", dSmallIntVal(pos), "column_options", "0", "can_order", "f")
						if !finishRow(r) {
							return
						}
					}
				}
			case "RetrieveExistentConstraints":
				if primary {
					if r := newRow(); r >= 0 {
						set(r, "oid", indexIDStr)
						finishRow(r)
					}
				}
			case "RetrieveConstraints":
				if primary {
					if r := newRow(); r >= 0 {
						pos := discoveryColumnPosition(t, t.PrimaryKey)
						setAll(r, "table_id", idStr, "table_kind", "r", "con_id", indexIDStr, "con_name", name,
							"con_kind", "p", "con_columns", dBracedIntVal(pos), "index_id", indexIDStr,
							"ref_table_id", "0", "is_deferrable", "f", "is_init_deferred", "f",
							"is_not_enforced", "f", "is_not_validated", "f", "is_defined_with_period", "f",
							"no_inherit", "t", "on_update", "a", "on_delete", "a", "match_type", "s")
						finishRow(r)
					}
				}
			}
		})
		// All other recognized requests describe object classes VibeDB does not
		// have: routines, views, foreign keys, triggers, roles, sequences, etc.
		// Their exact column contract is retained, with zero fabricated objects.
	}
	if rb.buildErr != nil {
		return nil, rb.buildErr
	}
	return catalogResult(cols, rb.rows), nil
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
