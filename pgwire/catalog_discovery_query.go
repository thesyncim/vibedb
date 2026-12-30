package pgwire

import (
	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/query"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"strconv"
	"strings"
)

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
