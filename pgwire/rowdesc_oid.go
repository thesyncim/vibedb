package pgwire

import (
	"context"
	"math"
	"slices"
	"strings"

	sqlast "github.com/thesyncim/vibedb/sql"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

// PostgreSQL RowDescription table OID (pg_class.oid) and attribute number
// (pg_attribute.attnum) resolution.
//
// Both embedded (sql/driver/pg_catalog.go) and distributed cluster
// (sql/driver/pg_catalog_cluster.go) virtual pg_catalog tables assign
// deterministic OIDs in [16384, 2147483647) via FNV-1a 32-bit hashing with
// linear-probing collision avoidance over sorted catalog entries:
//   1. Tables (sorted by name): "rel:<name>", then "<name>_pkey" if non-matview
//      with primary key ("idx:<name>:<name>_pkey"), then each index
//      ("idx:<name>:<idxName>").
//   2. Views (sorted by name): "view:<name>".
//   3. Sequences (sorted by name): "seq:<name>".
//
// Table pg_attribute.attnum values are 1-based in the exact order:
//   1. Declared schema columns (TableInfo.Columns), deduplicated by Path.
//   2. TableInfo.PrimaryKey (if non-empty and not already seen).
//   3. TableInfo.Indexes[*].Paths (if not already seen).
// View pg_attribute.attnum values are 1-based over ViewInfo.Outputs.

const (
	pgCatalogMinOID uint32 = 16384
	pgCatalogMaxOID uint32 = 2147483647
	pgCatalogSpan   uint32 = pgCatalogMaxOID - pgCatalogMinOID

	maxRowDescSubqueryDepth = 8
)

type pgCatalogOIDKind uint8

const (
	oidKindRel pgCatalogOIDKind = iota + 1
	oidKindPKIdx
	oidKindIdx
	oidKindView
)

type pgCatalogOIDKey struct {
	kind pgCatalogOIDKind
	a    string
	b    string
}

func idxOIDKey(tableName, idxName string) pgCatalogOIDKey {
	if len(idxName) == len(tableName)+len("_pkey") &&
		strings.HasPrefix(idxName, tableName) &&
		strings.HasSuffix(idxName, "_pkey") {
		return pgCatalogOIDKey{kind: oidKindPKIdx, a: tableName}
	}
	return pgCatalogOIDKey{kind: oidKindIdx, a: tableName, b: idxName}
}

func pgCatalogBaseOID(parts ...string) uint32 {
	const (
		offset32 uint32 = 2166136261
		prime32  uint32 = 16777619
	)
	h := offset32
	for _, s := range parts {
		for i := 0; i < len(s); i++ {
			h ^= uint32(s[i])
			h *= prime32
		}
	}
	return pgCatalogMinOID + h%pgCatalogSpan
}

// pgCatalogOIDAlloc mirrors sql/driver's pgCatalogOIDAllocator without heap
// allocations for catalogs up to 64 objects.
type pgCatalogOIDAlloc struct {
	inlineOIDs [64]uint32
	inlineKeys [64]pgCatalogOIDKey
	inlineLen  int
	used       map[uint32]pgCatalogOIDKey
}

func (a *pgCatalogOIDAlloc) alloc(key pgCatalogOIDKey) uint32 {
	var oid uint32
	switch key.kind {
	case oidKindRel:
		oid = pgCatalogBaseOID("rel:", key.a)
	case oidKindPKIdx:
		oid = pgCatalogBaseOID("idx:", key.a, ":", key.a, "_pkey")
	case oidKindIdx:
		oid = pgCatalogBaseOID("idx:", key.a, ":", key.b)
	case oidKindView:
		oid = pgCatalogBaseOID("view:", key.a)
	default:
		return 0
	}
	for {
		if a.used == nil {
			taken := false
			for i := 0; i < a.inlineLen; i++ {
				if a.inlineOIDs[i] == oid {
					if a.inlineKeys[i] == key {
						return oid
					}
					taken = true
					break
				}
			}
			if !taken {
				if a.inlineLen < len(a.inlineOIDs) {
					a.inlineOIDs[a.inlineLen] = oid
					a.inlineKeys[a.inlineLen] = key
					a.inlineLen++
					return oid
				}
				a.used = make(map[uint32]pgCatalogOIDKey, len(a.inlineOIDs)*2)
				for i := 0; i < a.inlineLen; i++ {
					a.used[a.inlineOIDs[i]] = a.inlineKeys[i]
				}
				a.used[oid] = key
				return oid
			}
		} else {
			existing, taken := a.used[oid]
			if !taken || existing == key {
				a.used[oid] = key
				return oid
			}
		}
		oid++
		if oid >= pgCatalogMaxOID {
			oid = pgCatalogMinOID
		}
	}
}

type rowDescTableCol struct {
	attrNum    int16
	colInfo    sqldriver.ColumnInfo
	hasColInfo bool
}

type rowDescCatalog struct {
	session            *session
	epoch              uint64
	epochProvider      BackendCatalogEpoch
	cached             bool
	tables             []sqldriver.TableInfo
	tableByName        map[string]int
	hasMixedCaseTables bool
	tableCols          []map[string]rowDescTableCol
	tableOIDsInline    [16]uint32
	tableOIDsExtra     []uint32
	tableOIDDone       int
	views              []sqldriver.ViewInfo
	viewByName         map[string]int
	hasMixedCaseViews  bool
	viewsLoaded        bool
	viewOIDs           []uint32
	viewOIDDone        int
	alloc              pgCatalogOIDAlloc
}

func hasASCIIUpper(s string) bool {
	for i := 0; i < len(s); i++ {
		if s[i] >= 'A' && s[i] <= 'Z' {
			return true
		}
	}
	return false
}

func (c *rowDescCatalog) initTables(tables []sqldriver.TableInfo) {
	if !slices.IsSortedFunc(tables, func(a, b sqldriver.TableInfo) int {
		return strings.Compare(a.Name, b.Name)
	}) {
		tables = slices.Clone(tables)
		slices.SortFunc(tables, func(a, b sqldriver.TableInfo) int {
			return strings.Compare(a.Name, b.Name)
		})
	}
	c.tables = tables
	if len(tables) > len(c.tableOIDsInline) {
		c.tableOIDsExtra = make([]uint32, len(tables)-len(c.tableOIDsInline))
	}
	if c.cached && len(tables) > 0 {
		c.tableByName = make(map[string]int, len(tables))
		for i := range tables {
			name := tables[i].Name
			c.tableByName[name] = i
			if !c.hasMixedCaseTables && hasASCIIUpper(name) {
				c.hasMixedCaseTables = true
			}
		}
	}
}

func hasPGCatalogPrefix(name string) bool {
	return len(name) >= len("pg_catalog.") && strings.EqualFold(name[:len("pg_catalog.")], "pg_catalog.")
}

func (c *rowDescCatalog) findTable(name string) (int, bool) {
	if name == "" || hasPGCatalogPrefix(name) || len(c.tables) == 0 {
		return -1, false
	}
	if c.tableByName != nil {
		if idx, ok := c.tableByName[name]; ok {
			return idx, true
		}
		if c.hasMixedCaseTables || hasASCIIUpper(name) {
			for i := range c.tables {
				if strings.EqualFold(c.tables[i].Name, name) {
					return i, true
				}
			}
		}
		return -1, false
	}
	if idx, ok := slices.BinarySearchFunc(c.tables, name, func(t sqldriver.TableInfo, target string) int {
		return strings.Compare(t.Name, target)
	}); ok {
		return idx, true
	}
	for i := range c.tables {
		if strings.EqualFold(c.tables[i].Name, name) {
			return i, true
		}
	}
	return -1, false
}

func (c *rowDescCatalog) advanceTablesTo(count int) {
	for c.tableOIDDone < count && c.tableOIDDone < len(c.tables) {
		t := &c.tables[c.tableOIDDone]
		oid := c.alloc.alloc(pgCatalogOIDKey{kind: oidKindRel, a: t.Name})
		if c.tableOIDDone < len(c.tableOIDsInline) {
			c.tableOIDsInline[c.tableOIDDone] = oid
		} else {
			c.tableOIDsExtra[c.tableOIDDone-len(c.tableOIDsInline)] = oid
		}
		if t.MaterializedView == nil && t.PrimaryKey != "" {
			c.alloc.alloc(pgCatalogOIDKey{kind: oidKindPKIdx, a: t.Name})
		}
		for i := range t.Indexes {
			c.alloc.alloc(idxOIDKey(t.Name, t.Indexes[i].Name))
		}
		c.tableOIDDone++
	}
}

func (c *rowDescCatalog) tableOID(idx int) uint32 {
	if idx < 0 || idx >= len(c.tables) {
		return 0
	}
	c.advanceTablesTo(idx + 1)
	if idx < len(c.tableOIDsInline) {
		return c.tableOIDsInline[idx]
	}
	return c.tableOIDsExtra[idx-len(c.tableOIDsInline)]
}

func (c *rowDescCatalog) loadViews() {
	if c.viewsLoaded {
		return
	}
	c.viewsLoaded = true
	if c.session == nil || c.session.sql == nil {
		return
	}
	lister, ok := c.session.sql.(interface {
		Views(context.Context) ([]sqldriver.ViewInfo, error)
	})
	if !ok {
		return
	}
	views, err := lister.Views(c.session.operationContext())
	if err != nil {
		// Do not pin an error result across future queries.
		if c.cached {
			c.viewsLoaded = false
		}
		return
	}
	if c.cached && c.epochProvider != nil && c.epoch != 0 && c.epochProvider.CatalogEpoch() != c.epoch {
		// DDL raced with lazy view loading: drop the stale session cache entry
		// so the next query rebuilds at the new epoch.
		if c.session.rowDescCat == c {
			c.session.rowDescCat = nil
			c.session.rowDescEpoch = 0
		}
		c.cached = false
	}
	if len(views) == 0 {
		return
	}
	if !slices.IsSortedFunc(views, func(a, b sqldriver.ViewInfo) int {
		return strings.Compare(a.Name, b.Name)
	}) {
		views = slices.Clone(views)
		slices.SortFunc(views, func(a, b sqldriver.ViewInfo) int {
			return strings.Compare(a.Name, b.Name)
		})
	}
	c.views = views
	c.viewOIDs = make([]uint32, len(views))
	if c.cached {
		c.viewByName = make(map[string]int, len(views))
		for i := range views {
			name := views[i].Name
			c.viewByName[name] = i
			if !c.hasMixedCaseViews && hasASCIIUpper(name) {
				c.hasMixedCaseViews = true
			}
		}
	}
}

func (c *rowDescCatalog) findView(name string) (int, bool) {
	if name == "" || hasPGCatalogPrefix(name) {
		return -1, false
	}
	c.loadViews()
	if len(c.views) == 0 {
		return -1, false
	}
	if c.viewByName != nil {
		if idx, ok := c.viewByName[name]; ok {
			return idx, true
		}
		if c.hasMixedCaseViews || hasASCIIUpper(name) {
			for i := range c.views {
				if strings.EqualFold(c.views[i].Name, name) {
					return i, true
				}
			}
		}
		return -1, false
	}
	if idx, ok := slices.BinarySearchFunc(c.views, name, func(v sqldriver.ViewInfo, target string) int {
		return strings.Compare(v.Name, target)
	}); ok {
		return idx, true
	}
	for i := range c.views {
		if strings.EqualFold(c.views[i].Name, name) {
			return i, true
		}
	}
	return -1, false
}

func (c *rowDescCatalog) viewOID(idx int) uint32 {
	if idx < 0 || idx >= len(c.views) {
		return 0
	}
	// pg_catalog allocates all table & index OIDs before any view OID.
	c.advanceTablesTo(len(c.tables))
	for c.viewOIDDone <= idx {
		v := &c.views[c.viewOIDDone]
		c.viewOIDs[c.viewOIDDone] = c.alloc.alloc(pgCatalogOIDKey{kind: oidKindView, a: v.Name})
		c.viewOIDDone++
	}
	return c.viewOIDs[idx]
}

func (c *rowDescCatalog) ensureTableCols(idx int) map[string]rowDescTableCol {
	if idx < 0 || idx >= len(c.tables) {
		return nil
	}
	if c.tableCols == nil {
		c.tableCols = make([]map[string]rowDescTableCol, len(c.tables))
	}
	if cols := c.tableCols[idx]; cols != nil {
		return cols
	}
	info := &c.tables[idx]
	cols := make(map[string]rowDescTableCol, len(info.Columns)+1)
	attnum := int32(0)
	// 1. Declared schema columns in canonical order, skipping duplicates.
	for i := range info.Columns {
		p := info.Columns[i].Path
		if _, dup := cols[p]; dup {
			continue
		}
		attnum++
		if attnum > math.MaxInt16 {
			break
		}
		cols[p] = rowDescTableCol{
			attrNum:    int16(attnum),
			colInfo:    info.Columns[i],
			hasColInfo: true,
		}
	}
	// 2. Primary key pointer (e.g. schema-free table with PRIMARY KEY (id)).
	if info.PrimaryKey != "" && attnum < math.MaxInt16 {
		if _, seen := cols[info.PrimaryKey]; !seen {
			attnum++
			cols[info.PrimaryKey] = rowDescTableCol{
				attrNum: int16(attnum),
			}
		}
	}
	// 3. Indexed pointers not in schema or primary key.
	for ii := range info.Indexes {
		if attnum >= math.MaxInt16 {
			break
		}
		for _, ptr := range info.Indexes[ii].Paths {
			if _, seen := cols[ptr]; seen {
				continue
			}
			attnum++
			if attnum > math.MaxInt16 {
				break
			}
			cols[ptr] = rowDescTableCol{
				attrNum: int16(attnum),
			}
		}
	}
	c.tableCols[idx] = cols
	return cols
}

func (c *rowDescCatalog) lookupTableColumnBytes(idx int, ptr []byte) (rowDescTableCol, bool) {
	if idx < 0 || idx >= len(c.tables) {
		return rowDescTableCol{}, false
	}
	if c.cached || len(c.tables[idx].Columns) >= 16 {
		cols := c.ensureTableCols(idx)
		if cols == nil {
			return rowDescTableCol{}, false
		}
		entry, ok := cols[string(ptr)]
		return entry, ok
	}
	attrNum, colInfo, hasCol, ok := lookupTableColumn(c.tables[idx], string(ptr))
	if !ok {
		return rowDescTableCol{}, false
	}
	return rowDescTableCol{
		attrNum:    attrNum,
		colInfo:    colInfo,
		hasColInfo: hasCol,
	}, true
}

// lookupTableColumn finds pointer's 1-based pg_attribute.attnum and declared
// ColumnInfo (when present) on info, matching sql/driver's pg_attribute layout.
func lookupTableColumn(info sqldriver.TableInfo, pointer string) (attrNum int16, col sqldriver.ColumnInfo, hasCol bool, ok bool) {
	attnum := int32(0)
	// 1. Declared schema columns in canonical order, skipping duplicates.
	for i := range info.Columns {
		p := info.Columns[i].Path
		dup := false
		for j := 0; j < i; j++ {
			if info.Columns[j].Path == p {
				dup = true
				break
			}
		}
		if dup {
			continue
		}
		attnum++
		if p == pointer {
			if attnum > math.MaxInt16 {
				return 0, sqldriver.ColumnInfo{}, false, false
			}
			return int16(attnum), info.Columns[i], true, true
		}
	}
	// 2. Primary key pointer (e.g. schema-free table with PRIMARY KEY (id)).
	if info.PrimaryKey != "" {
		seen := false
		for i := range info.Columns {
			if info.Columns[i].Path == info.PrimaryKey {
				seen = true
				break
			}
		}
		if !seen {
			attnum++
			if info.PrimaryKey == pointer {
				if attnum > math.MaxInt16 {
					return 0, sqldriver.ColumnInfo{}, false, false
				}
				return int16(attnum), sqldriver.ColumnInfo{}, false, true
			}
		}
	}
	// 3. Indexed pointers not in schema or primary key.
	for ii := range info.Indexes {
		for pi, ptr := range info.Indexes[ii].Paths {
			if ptr == info.PrimaryKey {
				continue
			}
			seen := false
			for i := range info.Columns {
				if info.Columns[i].Path == ptr {
					seen = true
					break
				}
			}
			if seen {
				continue
			}
			for prevI := 0; prevI <= ii && !seen; prevI++ {
				limit := len(info.Indexes[prevI].Paths)
				if prevI == ii {
					limit = pi
				}
				for prevP := 0; prevP < limit; prevP++ {
					if info.Indexes[prevI].Paths[prevP] == ptr {
						seen = true
						break
					}
				}
			}
			if seen {
				continue
			}
			attnum++
			if ptr == pointer {
				if attnum > math.MaxInt16 {
					return 0, sqldriver.ColumnInfo{}, false, false
				}
				return int16(attnum), sqldriver.ColumnInfo{}, false, true
			}
		}
	}
	return 0, sqldriver.ColumnInfo{}, false, false
}

func lookupViewColumn(info sqldriver.ViewInfo, name string) (int16, bool) {
	for i, out := range info.Outputs {
		if out == name {
			if i+1 > math.MaxInt16 {
				return 0, false
			}
			return int16(i + 1), true
		}
	}
	for i, out := range info.Outputs {
		if strings.EqualFold(out, name) {
			if i+1 > math.MaxInt16 {
				return 0, false
			}
			return int16(i + 1), true
		}
	}
	return 0, false
}

func appendColumnPointer(dst []byte, name string) []byte {
	dst = append(dst, '/')
	if !strings.ContainsAny(name, "~/") {
		return append(dst, name...)
	}
	for i := 0; i < len(name); i++ {
		switch name[i] {
		case '~':
			dst = append(dst, '~', '0')
		case '/':
			dst = append(dst, '~', '1')
		default:
			dst = append(dst, name[i])
		}
	}
	return dst
}

type colOrigin struct {
	name       string
	tableOID   uint32
	attrNum    int16
	colInfo    sqldriver.ColumnInfo
	hasColInfo bool
}

type sourceRelKind uint8

const (
	sourceRelNone sourceRelKind = iota
	sourceRelTable
	sourceRelView
	sourceRelDerived
)

type sourceRelation struct {
	kind     sourceRelKind
	oid      uint32
	tableIdx int
	viewIdx  int
	derived  []colOrigin
}

func directFieldPath(field *sqlast.ResultColumn) (*sqlast.PathExpr, bool) {
	if field.Agg != sqlast.AggNone || field.Window != nil {
		return nil, false
	}
	if field.Scalar != nil {
		if field.Scalar.Kind == sqlast.ScalarPath && field.Scalar.Path != nil {
			return field.Scalar.Path, true
		}
		return nil, false
	}
	if field.Path != nil {
		return field.Path, true
	}
	return nil, false
}

func hasCandidateColumn(sel *sqlast.SelectStmt) bool {
	for i := range sel.Columns {
		if _, ok := directFieldPath(&sel.Columns[i]); ok {
			return true
		}
	}
	return false
}

func hasPhysicalSource(sel *sqlast.SelectStmt, dmlTable string, depth int) bool {
	if dmlTable != "" {
		return !hasPGCatalogPrefix(dmlTable)
	}
	if sel == nil || depth > maxRowDescSubqueryDepth {
		return false
	}
	for i := range sel.From {
		ref := &sel.From[i]
		switch ref.Kind {
		case sqlast.RelationCollection:
			if ref.Name != "" && !hasPGCatalogPrefix(ref.Name) {
				return true
			}
		case sqlast.RelationDerived:
			if ref.Query != nil {
				sub := unwrapSingleSelect(ref.Query)
				if sub != nil && hasPhysicalSource(sub, "", depth+1) {
					return true
				}
			}
		}
	}
	return false
}

// unwrapSingleSelect strips parenthesized SetGroupExpr wrappers and returns the
// underlying SelectStmt when the query expression is a single SELECT or TABLE
// leaf (not a binary set operation or VALUES).
func unwrapSingleSelect(sel *sqlast.SelectStmt) *sqlast.SelectStmt {
	if sel == nil {
		return nil
	}
	if sel.Set == nil {
		return sel
	}
	node := sel.Set.Root
	for node != nil && node.Kind == sqlast.SetGroupExpr {
		node = node.Child
	}
	if node != nil && (node.Kind == sqlast.SetSelectExpr || node.Kind == sqlast.SetTableExpr) && node.Select != nil {
		return node.Select
	}
	return nil
}

// enrichResultColumns populates RowDescription TableOID (pg_class.oid) and
// AttrNum (1-based pg_attribute.attnum, or 0 for whole-row document "*") for
// direct table/view column projections, and — when applyTyped is true — also
// upgrades plain typeJSON projections to native PostgreSQL wire type OIDs.
//
// Computed expressions (arithmetic, aggregates, window functions, literals,
// CASE, scalar functions, CAST, set operations) always keep TableOID = 0 and
// AttrNum = 0 per the PostgreSQL wire specification.
func (s *session) enrichResultColumns(cols []column, sqlText string, applyTyped bool) {
	if s == nil || s.sql == nil || len(cols) == 0 || sqlText == "" {
		return
	}
	if s.rowDescParser == nil {
		s.rowDescParser = new(sqlast.Parser)
	}
	if len(sqlText) > retainedBuffer {
		defer func() {
			s.rowDescParser.Release()
			s.rowDescParser = nil
		}()
	}
	var stmt sqlast.Statement
	if err := s.rowDescParser.ParseStatement(&stmt, sqlText); err != nil {
		return
	}
	if stmt.Explain {
		return
	}

	var sel *sqlast.SelectStmt
	var dmlTable string
	var mergeStmt *sqlast.MergeStmt
	switch stmt.Kind {
	case sqlast.KindSelect:
		sel = stmt.Select
	case sqlast.KindInsert:
		if stmt.Insert != nil {
			sel = stmt.Insert.Returning
			dmlTable = stmt.Insert.Table
		}
	case sqlast.KindUpdate:
		if stmt.Update != nil {
			sel = stmt.Update.Returning
			dmlTable = stmt.Update.Table
		}
	case sqlast.KindDelete:
		if stmt.Delete != nil {
			sel = stmt.Delete.Returning
			dmlTable = stmt.Delete.Table
		}
	case sqlast.KindMerge:
		if stmt.Merge != nil {
			sel = stmt.Merge.Returning
			dmlTable = stmt.Merge.TargetTable
			mergeStmt = stmt.Merge
		}
	default:
		return
	}
	if sel == nil {
		return
	}

	allowOID := true
	if sel.Set != nil {
		if single := unwrapSingleSelect(sel); single != nil {
			sel = single
		} else if applyTyped && sel.Set.First != nil {
			// Binary set operations (UNION/INTERSECT/EXCEPT) have no single
			// originating table: TableOID and AttrNum MUST stay 0, while
			// vibedb.typed_results may still infer native wire types from the
			// first branch.
			sel = sel.Set.First
			allowOID = false
		} else {
			return
		}
	}
	if sel == nil || len(sel.Columns) == 0 {
		return
	}
	if !hasCandidateColumn(sel) || !hasPhysicalSource(sel, dmlTable, 0) {
		return
	}

	cat, ok := s.acquireRowDescCatalog()
	if !ok {
		return
	}

	if mergeStmt != nil {
		cat.enrichMergeReturning(cols, sel, mergeStmt, allowOID, applyTyped)
		return
	}
	cat.enrichSelect(cols, sel, dmlTable, allowOID, applyTyped)
}

func (s *session) acquireRowDescCatalog() (*rowDescCatalog, bool) {
	if provider, hasEpoch := s.sql.(BackendCatalogEpoch); hasEpoch {
		epoch := provider.CatalogEpoch()
		if epoch != 0 {
			if s.rowDescCat != nil && s.rowDescEpoch == epoch {
				if len(s.rowDescCat.tables) == 0 && !s.hasViewLister() {
					return nil, false
				}
				return s.rowDescCat, true
			}
			tables, err := s.sql.Tables(s.operationContext())
			if err != nil {
				return nil, false
			}
			cat := &rowDescCatalog{
				session:       s,
				epoch:         epoch,
				epochProvider: provider,
				cached:        true,
			}
			cat.initTables(tables)
			if provider.CatalogEpoch() == epoch {
				s.rowDescCat = cat
				s.rowDescEpoch = epoch
			}
			if len(cat.tables) == 0 && !s.hasViewLister() {
				return nil, false
			}
			return cat, true
		}
	}

	tables, err := s.sql.Tables(s.operationContext())
	if err != nil {
		return nil, false
	}
	if len(tables) == 0 && !s.hasViewLister() {
		return nil, false
	}
	cat := &rowDescCatalog{session: s}
	cat.initTables(tables)
	return cat, true
}

func (s *session) hasViewLister() bool {
	_, ok := s.sql.(interface {
		Views(context.Context) ([]sqldriver.ViewInfo, error)
	})
	return ok
}

func (c *rowDescCatalog) buildSources(dst []sourceRelation, sel *sqlast.SelectStmt, dmlTable string, depth int) ([]sourceRelation, bool) {
	if dmlTable != "" {
		idx, ok := c.findTable(dmlTable)
		if !ok {
			return nil, false
		}
		dst = append(dst[:0], sourceRelation{
			kind:     sourceRelTable,
			oid:      c.tableOID(idx),
			tableIdx: idx,
		})
		return dst, true
	}
	if len(sel.From) == 0 {
		return nil, false
	}
	var sources []sourceRelation
	if len(sel.From) <= cap(dst) {
		sources = dst[:len(sel.From)]
		clear(sources)
	} else {
		sources = make([]sourceRelation, len(sel.From))
	}
	any := false
	for i := range sel.From {
		ref := &sel.From[i]
		switch ref.Kind {
		case sqlast.RelationCollection:
			if idx, ok := c.findTable(ref.Name); ok {
				sources[i] = sourceRelation{
					kind:     sourceRelTable,
					oid:      c.tableOID(idx),
					tableIdx: idx,
				}
				any = true
			} else if vIdx, ok := c.findView(ref.Name); ok {
				sources[i] = sourceRelation{
					kind:    sourceRelView,
					oid:     c.viewOID(vIdx),
					viewIdx: vIdx,
				}
				any = true
			}
		case sqlast.RelationDerived:
			if ref.Query != nil && depth < maxRowDescSubqueryDepth {
				if derived, ok := c.resolveDerivedOutputs(ref.Query, depth+1); ok {
					sources[i] = sourceRelation{
						kind:    sourceRelDerived,
						derived: derived,
					}
					any = true
				}
			}
		}
	}
	return sources, any
}

func (c *rowDescCatalog) resolveDerivedOutputs(q *sqlast.SelectStmt, depth int) ([]colOrigin, bool) {
	if q == nil || depth > maxRowDescSubqueryDepth {
		return nil, false
	}
	single := unwrapSingleSelect(q)
	if single == nil {
		// Binary set operation or VALUES inside a derived table: no single
		// originating table, but preserve column count/names when statically
		// known so sibling columns in an outer SELECT remain aligned.
		if q.Set != nil && !q.Set.ArityDeferred && len(q.Set.Outputs) > 0 {
			out := make([]colOrigin, len(q.Set.Outputs))
			for i, col := range q.Set.Outputs {
				if col.Deferred {
					return nil, false
				}
				out[i] = colOrigin{name: col.Name}
			}
			return out, true
		}
		return nil, false
	}
	var sourcesInline [4]sourceRelation
	sources, _ := c.buildSources(sourcesInline[:0], single, "", depth)
	out := make([]colOrigin, 0, len(single.Columns))
	for i := range single.Columns {
		field := &single.Columns[i]
		path, ok := directFieldPath(field)
		if !ok {
			out = append(out, colOrigin{name: derivedFieldName(field, nil)})
			continue
		}
		if len(path.Segments) == 0 {
			src := sourceForPath(single, sources, path)
			if src == nil {
				return nil, false
			}
			switch src.kind {
			case sourceRelDerived:
				out = append(out, src.derived...)
			case sourceRelView:
				for j, name := range c.views[src.viewIdx].Outputs {
					if j+1 > math.MaxInt16 {
						return nil, false
					}
					out = append(out, colOrigin{
						name:     name,
						tableOID: src.oid,
						attrNum:  int16(j + 1),
					})
				}
			case sourceRelTable:
				// Unexpanded whole-document wildcard from a physical table.
				name := field.Alias
				if name == "" {
					name = "*"
				}
				out = append(out, colOrigin{
					name:     name,
					tableOID: src.oid,
					attrNum:  0,
				})
			default:
				return nil, false
			}
			continue
		}
		origin := c.resolvePathOrigin(single, sources, path)
		origin.name = derivedFieldName(field, path)
		out = append(out, origin)
	}
	return out, true
}

func derivedFieldName(field *sqlast.ResultColumn, path *sqlast.PathExpr) string {
	if field.Alias != "" {
		return field.Alias
	}
	if path != nil && len(path.Segments) > 0 {
		last := path.Segments[len(path.Segments)-1]
		if !last.IsIndex {
			return last.Key
		}
	}
	return ""
}

func sourceForPath(sel *sqlast.SelectStmt, sources []sourceRelation, p *sqlast.PathExpr) *sourceRelation {
	if p == nil || len(sources) == 0 {
		return nil
	}
	srcIdx := p.Source
	if p.MergedUsing > 0 && p.MergedUsing < len(sel.From) {
		joinKind := sel.From[p.MergedUsing].Join
		if joinKind == sqlast.JoinFull {
			// FULL JOIN ... USING (col) produces COALESCE(left.col, right.col).
			return nil
		}
		if joinKind == sqlast.JoinRight {
			srcIdx = p.MergedUsing
		}
	}
	if srcIdx < 0 || srcIdx >= len(sources) {
		if len(sources) == 1 {
			srcIdx = 0
		} else {
			return nil
		}
	}
	if sources[srcIdx].kind == sourceRelNone {
		return nil
	}
	return &sources[srcIdx]
}

func (c *rowDescCatalog) resolvePathOrigin(sel *sqlast.SelectStmt, sources []sourceRelation, p *sqlast.PathExpr) colOrigin {
	src := sourceForPath(sel, sources, p)
	if src == nil || len(p.Segments) == 0 {
		return colOrigin{}
	}
	switch src.kind {
	case sourceRelTable:
		var ptrBuf [128]byte
		ptr := p.AppendPointer(ptrBuf[:0])
		if entry, ok := c.lookupTableColumnBytes(src.tableIdx, ptr); ok {
			return colOrigin{
				tableOID:   src.oid,
				attrNum:    entry.attrNum,
				colInfo:    entry.colInfo,
				hasColInfo: entry.hasColInfo,
			}
		}
		if len(p.Segments) == 1 && !p.Segments[0].IsIndex && p.Segments[0].Key == sqlast.DocumentColumn {
			return colOrigin{tableOID: src.oid, attrNum: 0}
		}
	case sourceRelView:
		if len(p.Segments) == 1 && !p.Segments[0].IsIndex {
			if attrNum, ok := lookupViewColumn(c.views[src.viewIdx], p.Segments[0].Key); ok {
				return colOrigin{tableOID: src.oid, attrNum: attrNum}
			}
		}
	case sourceRelDerived:
		if len(p.Segments) == 1 && !p.Segments[0].IsIndex {
			key := p.Segments[0].Key
			for i := range src.derived {
				if src.derived[i].name == key {
					return src.derived[i]
				}
			}
			for i := range src.derived {
				if strings.EqualFold(src.derived[i].name, key) {
					return src.derived[i]
				}
			}
		}
	}
	return colOrigin{}
}

func applyColOrigin(col *column, origin colOrigin, allowOID, applyTyped bool) {
	if allowOID && origin.tableOID != 0 {
		col.tableOID = origin.tableOID
		col.attrNum = origin.attrNum
	}
	if applyTyped && col.typ == typeJSON && origin.hasColInfo {
		if ct, ok := nativeColumnTypeForColumn(origin.colInfo); ok {
			col.typ = ct
		}
	}
}

func (c *rowDescCatalog) enrichSelect(cols []column, sel *sqlast.SelectStmt, dmlTable string, allowOID, applyTyped bool) {
	var sourcesInline [4]sourceRelation
	sources, ok := c.buildSources(sourcesInline[:0], sel, dmlTable, 0)
	if !ok {
		return
	}

	hasWildcard := false
	for i := range sel.Columns {
		if p, ok := directFieldPath(&sel.Columns[i]); ok && len(p.Segments) == 0 {
			hasWildcard = true
			break
		}
	}

	// Fast path: no wildcards -> 1:1 correspondence between sel.Columns and cols.
	if !hasWildcard {
		if len(sel.Columns) != len(cols) {
			return
		}
		for i := range sel.Columns {
			p, ok := directFieldPath(&sel.Columns[i])
			if !ok {
				continue
			}
			applyColOrigin(&cols[i], c.resolvePathOrigin(sel, sources, p), allowOID, applyTyped)
		}
		return
	}

	// Check whether every wildcard stayed an unexpanded whole-document column
	// (the standard VibeDB representation for SELECT * / RETURNING * on tables).
	if len(sel.Columns) == len(cols) {
		allUnexpanded := true
		for i := range sel.Columns {
			p, ok := directFieldPath(&sel.Columns[i])
			if !ok || len(p.Segments) != 0 {
				continue
			}
			name := cols[i].name
			if name != "*" && !strings.HasSuffix(name, ".*") && sel.Columns[i].Alias == "" {
				allUnexpanded = false
				break
			}
		}
		if allUnexpanded {
			for i := range sel.Columns {
				p, ok := directFieldPath(&sel.Columns[i])
				if !ok {
					continue
				}
				if len(p.Segments) == 0 {
					if src := sourceForPath(sel, sources, p); src != nil &&
						(src.kind == sourceRelTable || src.kind == sourceRelView) {
						applyColOrigin(&cols[i], colOrigin{tableOID: src.oid, attrNum: 0}, allowOID, false)
					}
					continue
				}
				applyColOrigin(&cols[i], c.resolvePathOrigin(sel, sources, p), allowOID, applyTyped)
			}
			return
		}
	}

	// Expanded wildcard path: align views, derived subqueries, and expanded
	// table wildcards against cols.
	expanded := make([]colOrigin, 0, len(cols))
	aligned := true
	for i := range sel.Columns {
		p, ok := directFieldPath(&sel.Columns[i])
		if !ok {
			expanded = append(expanded, colOrigin{})
			continue
		}
		if len(p.Segments) != 0 {
			expanded = append(expanded, c.resolvePathOrigin(sel, sources, p))
			continue
		}
		src := sourceForPath(sel, sources, p)
		if src == nil {
			aligned = false
			break
		}
		switch src.kind {
		case sourceRelDerived:
			expanded = append(expanded, src.derived...)
		case sourceRelView:
			for j, outName := range c.views[src.viewIdx].Outputs {
				if j+1 > math.MaxInt16 {
					aligned = false
					break
				}
				expanded = append(expanded, colOrigin{
					name:     outName,
					tableOID: src.oid,
					attrNum:  int16(j + 1),
				})
			}
		case sourceRelTable:
			if len(sel.Columns) == 1 {
				// Single expanded table wildcard: match each output column name
				// directly against src.table.
				var ptrBuf [128]byte
				for k := range cols {
					if cols[k].name == "" || cols[k].name == "*" || strings.HasSuffix(cols[k].name, ".*") {
						expanded = append(expanded, colOrigin{tableOID: src.oid, attrNum: 0})
						continue
					}
					ptr := appendColumnPointer(ptrBuf[:0], cols[k].name)
					if entry, ok := c.lookupTableColumnBytes(src.tableIdx, ptr); ok {
						expanded = append(expanded, colOrigin{
							tableOID:   src.oid,
							attrNum:    entry.attrNum,
							colInfo:    entry.colInfo,
							hasColInfo: entry.hasColInfo,
						})
					} else {
						expanded = append(expanded, colOrigin{})
					}
				}
			} else {
				// Mixed wildcard (e.g. physical table * alongside a derived/view *):
				// the physical table wildcard emits one whole-document column.
				expanded = append(expanded, colOrigin{tableOID: src.oid, attrNum: 0})
			}
		default:
			aligned = false
		}
		if !aligned {
			break
		}
	}
	if aligned && len(expanded) == len(cols) {
		for i := range cols {
			applyColOrigin(&cols[i], expanded[i], allowOID, applyTyped)
		}
		return
	}

	// Fallback for an expanded single wildcard whose exact width could not be
	// predicted statically: resolve each column name uniquely across table sources.
	if len(sel.Columns) != 1 {
		return
	}
	var ptrBuf [128]byte
	for i := range cols {
		name := cols[i].name
		if name == "" || name == "*" || strings.HasSuffix(name, ".*") {
			continue
		}
		ptr := appendColumnPointer(ptrBuf[:0], name)
		var matched colOrigin
		found := 0
		for si := range sources {
			if sources[si].kind != sourceRelTable {
				continue
			}
			if entry, ok := c.lookupTableColumnBytes(sources[si].tableIdx, ptr); ok {
				if found == 0 {
					matched = colOrigin{
						tableOID:   sources[si].oid,
						attrNum:    entry.attrNum,
						colInfo:    entry.colInfo,
						hasColInfo: entry.hasColInfo,
					}
					found = 1
				} else {
					found = 2 // ambiguous across joined tables
					break
				}
			}
		}
		if found == 1 {
			applyColOrigin(&cols[i], matched, allowOID, applyTyped)
		}
	}
}

func (c *rowDescCatalog) enrichMergeReturning(cols []column, sel *sqlast.SelectStmt, merge *sqlast.MergeStmt, allowOID, applyTyped bool) {
	if len(sel.Columns) != len(cols) {
		return
	}
	targetIdx, hasTarget := c.findTable(merge.TargetTable)
	var targetOID uint32
	if hasTarget {
		targetOID = c.tableOID(targetIdx)
	}
	sourceIdx, hasSource := -1, false
	var sourceOID uint32
	if merge.SourceTable != "" {
		sourceIdx, hasSource = c.findTable(merge.SourceTable)
		if hasSource {
			sourceOID = c.tableOID(sourceIdx)
		}
	}
	if !hasTarget && !hasSource {
		return
	}
	targetQual := merge.TargetTable
	if merge.TargetAlias != "" {
		targetQual = merge.TargetAlias
	}
	sourceQual := merge.SourceTable
	if merge.SourceAlias != "" {
		sourceQual = merge.SourceAlias
	}

	var ptrBuf [128]byte
	for i := range sel.Columns {
		p, ok := directFieldPath(&sel.Columns[i])
		if !ok {
			continue
		}
		if len(p.Segments) == 0 {
			if hasTarget {
				applyColOrigin(&cols[i], colOrigin{tableOID: targetOID, attrNum: 0}, allowOID, false)
			}
			continue
		}
		var tblIdx int
		var tblOID uint32
		var colName string
		switch len(p.Segments) {
		case 1:
			if p.Segments[0].IsIndex || !hasTarget {
				continue
			}
			tblIdx, tblOID, colName = targetIdx, targetOID, p.Segments[0].Key
		case 2:
			if p.Segments[0].IsIndex || p.Segments[1].IsIndex {
				continue
			}
			qual := p.Segments[0].Key
			switch {
			case hasTarget && strings.EqualFold(qual, targetQual):
				tblIdx, tblOID, colName = targetIdx, targetOID, p.Segments[1].Key
			case hasSource && sourceQual != "" && strings.EqualFold(qual, sourceQual):
				tblIdx, tblOID, colName = sourceIdx, sourceOID, p.Segments[1].Key
			default:
				continue
			}
		default:
			continue
		}
		ptr := appendColumnPointer(ptrBuf[:0], colName)
		if entry, ok := c.lookupTableColumnBytes(tblIdx, ptr); ok {
			applyColOrigin(&cols[i], colOrigin{
				tableOID:   tblOID,
				attrNum:    entry.attrNum,
				colInfo:    entry.colInfo,
				hasColInfo: entry.hasColInfo,
			}, allowOID, applyTyped)
		}
	}
}
