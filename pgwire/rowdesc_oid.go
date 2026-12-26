package pgwire

import (
	"context"
	"math"
	"slices"
	"strings"
	"sync"

	"github.com/thesyncim/vibedb/internal/bytemap"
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

type rowDescTableColIndex struct {
	entries []rowDescTableCol
	byPath  *bytemap.Table[uint32]
}

type rowDescCatalog struct {
	session            *session
	epoch              uint64
	epochProvider      BackendCatalogEpoch
	cached             bool
	tables             []sqldriver.TableInfo
	tableByName        *bytemap.Table[uint32]
	hasMixedCaseTables bool
	tableCols          []rowDescTableColIndex
	tableOIDsInline    [16]uint32
	tableOIDsExtra     []uint32
	tableOIDDone       int
	views              []sqldriver.ViewInfo
	viewByName         *bytemap.Table[uint32]
	hasMixedCaseViews  bool
	viewsLoaded        bool
	viewOIDs           []uint32
	viewOIDDone        int
	viewOrigins        map[int][]colOrigin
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
		c.tableByName = bytemap.NewTable[uint32](len(tables))
		for i := range tables {
			name := tables[i].Name
			c.tableByName.PutString(name, uint32(i))
			if !c.hasMixedCaseTables && hasASCIIUpper(name) {
				c.hasMixedCaseTables = true
			}
		}
	}
}

func hasPGCatalogPrefix(name string) bool {
	return hasPrefixFoldASCIIUpper(name, "PG_CATALOG.")
}

func hasVirtualCatalogPrefix(name string) bool {
	return hasPGCatalogPrefix(name) || hasPrefixFoldASCIIUpper(name, "INFORMATION_SCHEMA.")
}

func (c *rowDescCatalog) findTable(name string) (int, bool) {
	if name == "" || hasVirtualCatalogPrefix(name) || len(c.tables) == 0 {
		return -1, false
	}
	if c.tableByName != nil {
		if idx, ok := c.tableByName.GetString(name); ok {
			return int(idx), true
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
		c.viewByName = bytemap.NewTable[uint32](len(views))
		for i := range views {
			name := views[i].Name
			c.viewByName.PutString(name, uint32(i))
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
		if idx, ok := c.viewByName.GetString(name); ok {
			return int(idx), true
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

// viewColumns answers the columns of a view: numbered in the view and typed by
// the definition, as PostgreSQL records them when it creates the view.
func (c *rowDescCatalog) viewColumns(idx, depth int) []colOrigin {
	if out, ok := c.viewOrigins[idx]; ok {
		return out
	}
	view := &c.views[idx]
	var out []colOrigin
	if tree, err := sqlast.Parse(view.Query); err == nil {
		out, _ = c.resolveDerivedOutputs(tree, depth+1)
	}
	names := view.Outputs
	if len(names) == 0 {
		names = view.Columns
	}
	if len(out) < len(names) || len(view.Outputs) != 0 && len(out) != len(names) {
		out = make([]colOrigin, len(names))
	}
	for i := range out {
		if i < len(names) {
			out[i].name = names[i]
		}
		// pg_attribute numbers a view's columns by its recorded outputs.
		out[i].tableOID, out[i].attrNum = 0, 0
		if i < len(view.Outputs) && i < math.MaxInt16 {
			out[i].tableOID, out[i].attrNum = c.viewOID(idx), int16(i+1)
		}
	}
	if c.viewOrigins == nil {
		c.viewOrigins = make(map[int][]colOrigin)
	}
	c.viewOrigins[idx] = out
	return out
}

func (c *rowDescCatalog) ensureTableCols(idx int) *rowDescTableColIndex {
	if idx < 0 || idx >= len(c.tables) {
		return nil
	}
	if c.tableCols == nil {
		c.tableCols = make([]rowDescTableColIndex, len(c.tables))
	}
	slot := &c.tableCols[idx]
	if slot.byPath != nil {
		return slot
	}
	info := &c.tables[idx]
	capHint := len(info.Columns) + 1
	entries := make([]rowDescTableCol, 0, capHint)
	byPath := bytemap.NewTable[uint32](capHint)
	attnum := int32(0)
	// 1. Declared schema columns in catalog order, skipping duplicates.
	for i := range info.Columns {
		p := info.Columns[i].Path
		if byPath.HasString(p) {
			continue
		}
		attnum++
		if attnum > math.MaxInt16 {
			break
		}
		byPath.PutString(p, uint32(len(entries)))
		entries = append(entries, rowDescTableCol{
			attrNum:    int16(attnum),
			colInfo:    info.Columns[i],
			hasColInfo: true,
		})
	}
	// 2. Primary key pointer (e.g. schema-free table with PRIMARY KEY (id)).
	if info.PrimaryKey != "" && attnum < math.MaxInt16 {
		if !byPath.HasString(info.PrimaryKey) {
			attnum++
			byPath.PutString(info.PrimaryKey, uint32(len(entries)))
			entries = append(entries, rowDescTableCol{
				attrNum: int16(attnum),
			})
		}
	}
	// 3. Indexed pointers not in schema or primary key.
	for ii := range info.Indexes {
		if attnum >= math.MaxInt16 {
			break
		}
		for _, ptr := range info.Indexes[ii].Paths {
			if byPath.HasString(ptr) {
				continue
			}
			attnum++
			if attnum > math.MaxInt16 {
				break
			}
			byPath.PutString(ptr, uint32(len(entries)))
			entries = append(entries, rowDescTableCol{
				attrNum: int16(attnum),
			})
		}
	}
	slot.entries = entries
	slot.byPath = byPath
	return slot
}

func (c *rowDescCatalog) lookupTableColumnBytes(idx int, ptr []byte) (rowDescTableCol, bool) {
	if idx < 0 || idx >= len(c.tables) {
		return rowDescTableCol{}, false
	}
	if c.cached || len(c.tables[idx].Columns) >= 16 {
		cols := c.ensureTableCols(idx)
		if cols == nil || cols.byPath == nil {
			return rowDescTableCol{}, false
		}
		entryIdx, ok := cols.byPath.Get(ptr)
		if !ok {
			return rowDescTableCol{}, false
		}
		return cols.entries[entryIdx], true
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
	// 1. Declared schema columns in catalog order, skipping duplicates.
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
	name           string
	tableOID       uint32
	attrNum        int16
	colInfo        sqldriver.ColumnInfo
	hasColInfo     bool
	virtualType    columnType
	hasVirtualType bool
}

type sourceRelKind uint8

const (
	sourceRelNone sourceRelKind = iota
	sourceRelTable
	sourceRelView
	sourceRelDerived
	sourceRelVirtualCatalog
)

type sourceRelation struct {
	kind         sourceRelKind
	oid          uint32
	tableIdx     int
	derived      []colOrigin
	virtualTable string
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

// outputName is the name PostgreSQL gives a result column, or "" for a
// wildcard, whose columns keep their own names.
func outputName(field *sqlast.ResultColumn) string {
	switch {
	case field.Alias != "":
		return field.Alias
	case field.Window != nil:
		return strings.ToLower(field.Window.Kind.String())
	case field.Agg != sqlast.AggNone:
		return strings.ToLower(field.Agg.String())
	case field.Scalar != nil:
		if name := scalarOutputName(field.Scalar); name != "" {
			return name
		}
		return "?column?"
	}
	return pathOutputName(field.Path)
}

func pathOutputName(path *sqlast.PathExpr) string {
	if path == nil {
		return ""
	}
	for i := len(path.Segments) - 1; i >= 0; i-- {
		if !path.Segments[i].IsIndex {
			return path.Segments[i].Key
		}
	}
	return ""
}

func scalarOutputName(expr *sqlast.ScalarExpr) string {
	switch expr.Kind {
	case sqlast.ScalarPath:
		return pathOutputName(expr.Path)
	case sqlast.ScalarAggregate:
		return strings.ToLower(expr.Agg.String())
	case sqlast.ScalarFunc:
		return expr.Value.Text
	case sqlast.ScalarCase:
		return "case"
	case sqlast.ScalarSubquery:
		if sub := expr.Subquery(); sub != nil && len(sub.Columns) == 1 {
			return outputName(&sub.Columns[0])
		}
	case sqlast.ScalarCast:
		if name := scalarOutputName(expr.Left); name != "" {
			return name
		}
		return expr.CastTypeName()
	}
	return ""
}

func hasCandidateColumn(sel *sqlast.SelectStmt) bool {
	for i := range sel.Columns {
		if _, ok := directFieldPath(&sel.Columns[i]); ok || sel.Columns[i].Agg == sqlast.AggArrayAgg {
			return true
		}
	}
	return false
}

func hasPhysicalSource(sel *sqlast.SelectStmt, dmlTable string, depth int) bool {
	return hasEnrichableSource(sel, dmlTable, false, depth)
}

func hasEnrichableSource(sel *sqlast.SelectStmt, dmlTable string, includeVirtual bool, depth int) bool {
	return hasEnrichableSourceMemo(sel, dmlTable, includeVirtual, depth, nil)
}

func hasEnrichableSourceMemo(
	sel *sqlast.SelectStmt,
	dmlTable string,
	includeVirtual bool,
	depth int,
	memo map[*sqlast.SelectStmt]bool,
) bool {
	if dmlTable != "" {
		return !hasVirtualCatalogPrefix(dmlTable)
	}
	if sel == nil || depth > maxRowDescSubqueryDepth {
		return false
	}
	if memo != nil {
		if cached, ok := memo[sel]; ok {
			return cached
		}
		memo[sel] = false
	}
	if sel.With != nil {
		for i := range sel.With.CTEs {
			if sel.With.CTEs[i].MutationSQL != "" {
				if memo != nil {
					memo[sel] = true
				}
				return true
			}
		}
	}
	for i := range sel.From {
		ref := &sel.From[i]
		switch ref.Kind {
		case sqlast.RelationTable:
			if ref.Name != "" {
				if !hasVirtualCatalogPrefix(ref.Name) {
					if memo != nil {
						memo[sel] = true
					}
					return true
				}
				if includeVirtual {
					if _, ok := canonicalVirtualCatalogName(ref.Name); ok {
						if memo != nil {
							memo[sel] = true
						}
						return true
					}
				}
			}
		case sqlast.RelationDerived, sqlast.RelationCTE:
			if ref.Query != nil {
				sub := unwrapSingleSelect(ref.Query)
				if sub != nil {
					if memo == nil {
						memo = make(map[*sqlast.SelectStmt]bool)
						memo[sel] = false
					}
					if hasEnrichableSourceMemo(sub, "", includeVirtual, depth+1, memo) {
						memo[sel] = true
						return true
					}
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
var rowDescParserPool = sync.Pool{
	New: func() any { return new(sqlast.Parser) },
}

func acquireRowDescParser() *sqlast.Parser {
	return rowDescParserPool.Get().(*sqlast.Parser)
}

func releaseRowDescParser(p *sqlast.Parser, sqlLen int) {
	if p == nil {
		return
	}
	if sqlLen > retainedBuffer {
		p.Release()
		return
	}
	rowDescParserPool.Put(p)
}

func (s *session) enrichResultColumns(cols []column, sqlText string, applyTyped bool) {
	if s == nil || s.sql == nil || len(cols) == 0 || sqlText == "" {
		return
	}
	parser := acquireRowDescParser()
	defer releaseRowDescParser(parser, len(sqlText))
	var stmt sqlast.Statement
	if err := parser.ParseStatement(&stmt, sqlText); err != nil {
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
	if len(cols) == len(sel.Columns) {
		for i := range sel.Columns {
			// The parser goes back to its pool, and the columns outlive it.
			if name := outputName(&sel.Columns[i]); name != "" && name != cols[i].name {
				cols[i].name = strings.Clone(name)
			}
		}
	}
	// These built-ins return PostgreSQL int4, including calls with no FROM
	// clause. A UNION may widen the output beyond the first branch's type.
	if applyTyped && allowOID && len(cols) == len(sel.Columns) {
		for i := range sel.Columns {
			expr := sel.Columns[i].Scalar
			if expr == nil || expr.Kind != sqlast.ScalarFunc || len(expr.Whens) != 1 {
				continue
			}
			switch expr.Value.Text {
			case "length", "char_length", "character_length", "octet_length":
				cols[i].typ = typeInt4
			}
		}
	}
	hasPhys := hasPhysicalSource(sel, dmlTable, 0)
	if !hasCandidateColumn(sel) || (!hasPhys && (!applyTyped || !hasEnrichableSource(sel, dmlTable, true, 0))) {
		return
	}

	var cat *rowDescCatalog
	if hasPhys {
		var ok bool
		cat, ok = s.acquireRowDescCatalog()
		if !ok {
			if !applyTyped {
				return
			}
			cat = &rowDescCatalog{session: s}
		}
	} else {
		cat = &rowDescCatalog{session: s}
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

func collectCTEDefs(cteDefs map[*sqlast.SelectStmt]*sqlast.CommonTableExpr, sel *sqlast.SelectStmt) map[*sqlast.SelectStmt]*sqlast.CommonTableExpr {
	if sel == nil || sel.With == nil || len(sel.With.CTEs) == 0 {
		return cteDefs
	}
	if cteDefs == nil {
		cteDefs = make(map[*sqlast.SelectStmt]*sqlast.CommonTableExpr, len(sel.With.CTEs))
	}
	for i := range sel.With.CTEs {
		cte := &sel.With.CTEs[i]
		if cte.Query != nil {
			cteDefs[cte.Query] = cte
		}
	}
	return cteDefs
}

type cteOutputMemoEntry struct {
	cols []colOrigin
	ok   bool
}

func (c *rowDescCatalog) buildSources(dst []sourceRelation, sel *sqlast.SelectStmt, dmlTable string, depth int) ([]sourceRelation, bool) {
	return c.buildSourcesWithCTEs(dst, sel, dmlTable, nil, nil, depth)
}

func (c *rowDescCatalog) buildSourcesWithCTEs(
	dst []sourceRelation,
	sel *sqlast.SelectStmt,
	dmlTable string,
	cteDefs map[*sqlast.SelectStmt]*sqlast.CommonTableExpr,
	cteMemo map[*sqlast.SelectStmt]cteOutputMemoEntry,
	depth int,
) ([]sourceRelation, bool) {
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
	if sel == nil || len(sel.From) == 0 {
		return nil, false
	}
	cteDefs = collectCTEDefs(cteDefs, sel)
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
		case sqlast.RelationTable:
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
					derived: c.viewColumns(vIdx, depth),
				}
				any = true
			} else if vt, ok := canonicalVirtualCatalogName(ref.Name); ok {
				sources[i] = sourceRelation{
					kind:         sourceRelVirtualCatalog,
					virtualTable: vt,
				}
				any = true
			}
		case sqlast.RelationDerived:
			if ref.Query != nil && depth < maxRowDescSubqueryDepth {
				if derived, ok := c.resolveDerivedOutputsWithCTEs(ref.Query, "", cteDefs, cteMemo, depth+1); ok {
					sources[i] = sourceRelation{
						kind:    sourceRelDerived,
						derived: derived,
					}
					any = true
				}
			}
		case sqlast.RelationCTE:
			if ref.Query != nil && depth < maxRowDescSubqueryDepth {
				if cteMemo == nil {
					cteMemo = make(map[*sqlast.SelectStmt]cteOutputMemoEntry)
				}
				if derived, ok := c.resolveCTEOutputs(ref.Query, cteDefs, cteMemo, depth+1); ok {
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

func (c *rowDescCatalog) resolveCTEOutputs(
	q *sqlast.SelectStmt,
	cteDefs map[*sqlast.SelectStmt]*sqlast.CommonTableExpr,
	cteMemo map[*sqlast.SelectStmt]cteOutputMemoEntry,
	depth int,
) ([]colOrigin, bool) {
	if q == nil || depth > maxRowDescSubqueryDepth {
		return nil, false
	}
	if cteMemo != nil {
		if cached, ok := cteMemo[q]; ok {
			return cached.cols, cached.ok
		}
		// Mark in-progress to guard against recursive CTE cycles.
		cteMemo[q] = cteOutputMemoEntry{}
	}
	def := cteDefs[q]
	var out []colOrigin
	var ok bool
	if def != nil && def.MutationSQL != "" {
		var p sqlast.Parser
		var sub sqlast.Statement
		if err := p.ParseStatement(&sub, def.MutationSQL); err != nil {
			return nil, false
		}
		var retSel *sqlast.SelectStmt
		var tbl string
		switch sub.Kind {
		case sqlast.KindInsert:
			if sub.Insert != nil {
				retSel, tbl = sub.Insert.Returning, sub.Insert.Table
			}
		case sqlast.KindUpdate:
			if sub.Update != nil {
				retSel, tbl = sub.Update.Returning, sub.Update.Table
			}
		case sqlast.KindDelete:
			if sub.Delete != nil {
				retSel, tbl = sub.Delete.Returning, sub.Delete.Table
			}
		}
		if retSel == nil {
			return nil, false
		}
		out, ok = c.resolveDerivedOutputsWithCTEs(retSel, tbl, cteDefs, cteMemo, depth)
	} else {
		out, ok = c.resolveDerivedOutputsWithCTEs(q, "", cteDefs, cteMemo, depth)
	}
	if !ok {
		return nil, false
	}
	// CTE outputs report TableOID=0 and AttrNum=0 per PostgreSQL wire spec,
	// while retaining column type info (colInfo / virtualType) for typed results.
	for i := range out {
		out[i].tableOID = 0
		out[i].attrNum = 0
		if def != nil && i < len(def.Columns) && def.Columns[i] != "" {
			out[i].name = def.Columns[i]
		}
	}
	if cteMemo != nil {
		cteMemo[q] = cteOutputMemoEntry{cols: out, ok: true}
	}
	return out, true
}

func (c *rowDescCatalog) resolveDerivedOutputs(q *sqlast.SelectStmt, depth int) ([]colOrigin, bool) {
	return c.resolveDerivedOutputsWithCTEs(q, "", nil, nil, depth)
}

func (c *rowDescCatalog) resolveDerivedOutputsWithCTEs(
	q *sqlast.SelectStmt,
	dmlTable string,
	cteDefs map[*sqlast.SelectStmt]*sqlast.CommonTableExpr,
	cteMemo map[*sqlast.SelectStmt]cteOutputMemoEntry,
	depth int,
) ([]colOrigin, bool) {
	if q == nil || depth > maxRowDescSubqueryDepth {
		return nil, false
	}
	cteDefs = collectCTEDefs(cteDefs, q)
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
	sources, _ := c.buildSourcesWithCTEs(sourcesInline[:0], single, dmlTable, cteDefs, cteMemo, depth)
	out := make([]colOrigin, 0, len(single.Columns))
	for i := range single.Columns {
		field := &single.Columns[i]
		path, ok := directFieldPath(field)
		if !ok {
			origin := c.arrayAggOrigin(single, sources, field)
			origin.name = derivedFieldName(field, nil)
			out = append(out, origin)
			continue
		}
		if len(path.Segments) == 0 {
			src := sourceForPath(single, sources, path)
			if src == nil {
				return nil, false
			}
			switch src.kind {
			case sourceRelDerived, sourceRelView:
				out = append(out, src.derived...)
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
	if merged := int(p.MergedUsing); merged > 0 && merged < len(sel.From) {
		joinKind := sel.From[merged].Join
		if joinKind == sqlast.JoinFull {
			// FULL JOIN ... USING (col) produces COALESCE(left.col, right.col).
			return nil
		}
		if joinKind == sqlast.JoinRight {
			srcIdx = merged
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
	case sourceRelDerived, sourceRelView:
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
	case sourceRelVirtualCatalog:
		if len(p.Segments) == 1 && !p.Segments[0].IsIndex {
			if ct, ok := virtualCatalogColumnType(src.virtualTable, p.Segments[0].Key); ok {
				return colOrigin{
					virtualType:    ct,
					hasVirtualType: true,
				}
			}
		}
	}
	return colOrigin{}
}

// arrayAggOrigin is the array type of an array_agg over a typed column.
func (c *rowDescCatalog) arrayAggOrigin(sel *sqlast.SelectStmt, sources []sourceRelation, field *sqlast.ResultColumn) colOrigin {
	if field.Agg != sqlast.AggArrayAgg || field.Path == nil || len(field.Path.Segments) == 0 {
		return colOrigin{}
	}
	element := column{typ: typeJSON}
	applyColOrigin(&element, c.resolvePathOrigin(sel, sources, field.Path), false, true)
	array, ok := arrayOf(element.typ)
	return colOrigin{virtualType: array, hasVirtualType: ok}
}

func applyColOrigin(col *column, origin colOrigin, allowOID, applyTyped bool) {
	if allowOID && origin.tableOID != 0 {
		col.tableOID = origin.tableOID
		col.attrNum = origin.attrNum
	}
	if applyTyped && (col.typ == typeJSON || col.typ == typeText) {
		if origin.hasColInfo {
			if ct, ok := nativeColumnTypeForColumn(origin.colInfo); ok {
				if col.typ == typeJSON || ct == typeTimestamp || ct == typeTimestamptz {
					col.typ = ct
				}
			}
		} else if col.typ == typeJSON && origin.hasVirtualType {
			col.typ = origin.virtualType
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
				applyColOrigin(&cols[i], c.arrayAggOrigin(sel, sources, &sel.Columns[i]), false, applyTyped)
				continue
			}
			applyColOrigin(&cols[i], c.resolvePathOrigin(sel, sources, p), allowOID, applyTyped)
		}
		return
	}

	// Check whether every wildcard stayed an unexpanded whole-document column
	// (explicit "$doc", a nested declaration or a schemaless table).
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
		case sourceRelDerived, sourceRelView:
			expanded = append(expanded, src.derived...)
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
		case sourceRelVirtualCatalog:
			if len(sel.Columns) == 1 {
				for k := range cols {
					if ct, ok := virtualCatalogColumnType(src.virtualTable, cols[k].name); ok {
						expanded = append(expanded, colOrigin{virtualType: ct, hasVirtualType: true})
					} else {
						expanded = append(expanded, colOrigin{})
					}
				}
			} else {
				expanded = append(expanded, colOrigin{})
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

// inferColumnParamOIDs inspects a lowered prepared statement and populates
// p.colParamOIDs (for specialized typed columns and BOOL columns so Describe
// advertises JSONB/UUID/BYTEA/DATE/TIME/TIMESTAMP/TIMESTAMPTZ/NUMERIC/BOOL)
// and p.dmlValueParams (so INSERT/UPDATE/ON CONFLICT column assignments accept
// JSON object/array parameters in both text and binary wire formats).
func (s *session) inferColumnParamOIDs(p *prepared, sqlText string) {
	if s == nil || s.sql == nil || p == nil || p.wireParams == 0 || sqlText == "" {
		return
	}
	parser := acquireRowDescParser()
	defer releaseRowDescParser(parser, len(sqlText))
	var stmt sqlast.Statement
	if err := parser.ParseStatement(&stmt, sqlText); err != nil {
		return
	}
	needsPhysicalCatalog := true
	if stmt.Kind == sqlast.KindSelect && stmt.Select != nil {
		if single := unwrapSingleSelect(stmt.Select); single != nil && !hasPhysicalSource(single, "", 0) {
			needsPhysicalCatalog = false
		}
	}
	var cat *rowDescCatalog
	if needsPhysicalCatalog {
		var ok bool
		cat, ok = s.acquireRowDescCatalog()
		if !ok {
			cat = &rowDescCatalog{session: s}
		}
	} else {
		cat = &rowDescCatalog{session: s}
	}

	var (
		colOIDs []int32
		dmlVals []bool
	)
	record := func(occurrence int, oid int32, dmlValue bool) {
		wire := occurrence
		if p.paramOrder != nil {
			if occurrence < 0 || occurrence >= len(p.paramOrder) {
				return
			}
			wire = p.paramOrder[occurrence] - 1
		}
		if wire < 0 || wire >= p.wireParams {
			return
		}
		if dmlValue {
			if dmlVals == nil {
				dmlVals = make([]bool, p.wireParams)
			}
			dmlVals[wire] = true
		}
		if oid != 0 {
			if colOIDs == nil {
				colOIDs = make([]int32, p.wireParams)
			}
			if colOIDs[wire] == 0 {
				colOIDs[wire] = oid
			} else if colOIDs[wire] != oid {
				colOIDs[wire] = -1
			}
		}
	}

	lookupTableColOID := func(tblIdx int, hasTable bool, colName string, allowJSON bool) int32 {
		if !hasTable || colName == "" {
			return 0
		}
		var ptrBuf [128]byte
		ptr := appendColumnPointer(ptrBuf[:0], colName)
		if entry, found := cat.lookupTableColumnBytes(tblIdx, ptr); found && entry.hasColInfo {
			return inferredColumnParamOID(entry.colInfo, allowJSON)
		}
		return 0
	}

	offsetRecord := func(base int, inner func(int, int32, bool)) func(int, int32, bool) {
		if base == 0 {
			return inner
		}
		return func(occurrence int, oid int32, dmlValue bool) {
			inner(base+occurrence, oid, dmlValue)
		}
	}

	var walkStatement func(st *sqlast.Statement, rec func(int, int32, bool))
	walkStatement = func(st *sqlast.Statement, rec func(int, int32, bool)) {
		if st == nil {
			return
		}
		switch st.Kind {
		case sqlast.KindInsert:
			ins := st.Insert
			if ins == nil {
				return
			}
			tblIdx, hasTable := cat.findTable(ins.Table)
			if len(ins.Columns) > 0 {
				for ri := range ins.Rows {
					row := &ins.Rows[ri]
					for ci, op := range row.Values {
						if ci >= len(ins.Columns) || ins.Columns[ci] == nil || len(ins.Columns[ci].Segments) != 1 || ins.Columns[ci].Segments[0].IsIndex {
							continue
						}
						colName := ins.Columns[ci].Segments[0].Key
						colOID := lookupTableColOID(tblIdx, hasTable, colName, true)
						if op.Kind == sqlast.OperandParam {
							rec(op.Ordinal, colOID, true)
						} else if ci < len(row.Exprs) && row.Exprs[ci] != nil {
							walkDMLAssignedScalar(row.Exprs[ci], colOID, rec)
						}
					}
				}
			}
			if ins.OnConflictUpdate != nil {
				for ai := range ins.OnConflictUpdate.Assignments {
					a := &ins.OnConflictUpdate.Assignments[ai]
					colOID := lookupTableColOID(tblIdx, hasTable, a.Column, true)
					if a.Value.Kind == sqlast.OperandParam {
						rec(a.Value.Ordinal, colOID, true)
					}
					if a.Expr != nil {
						walkDMLAssignedScalar(a.Expr, colOID, rec)
					}
				}
				if ins.OnConflictUpdate.Where != nil && hasTable {
					singleSrc := []sourceRelation{{kind: sourceRelTable, oid: cat.tableOID(tblIdx), tableIdx: tblIdx}}
					cat.walkExprForParamOIDs(nil, singleSrc, ins.OnConflictUpdate.Where, rec, 0)
				}
			}
			if ins.Source != nil {
				cat.walkSelectForParamOIDs(ins.Source, offsetRecord(ins.Source.ParamBase, rec), 0)
			}
		case sqlast.KindUpdate:
			upd := st.Update
			if upd == nil {
				return
			}
			tblIdx, hasTable := cat.findTable(upd.Table)
			for ai := range upd.Assignments {
				a := &upd.Assignments[ai]
				colOID := lookupTableColOID(tblIdx, hasTable, a.Column, true)
				if a.Value.Kind == sqlast.OperandParam {
					rec(a.Value.Ordinal, colOID, true)
				}
				if a.Expr != nil {
					walkDMLAssignedScalar(a.Expr, colOID, rec)
				}
			}
			if upd.Filter != nil {
				cat.walkSelectForParamOIDs(upd.Filter, offsetRecord(upd.Filter.ParamBase, rec), 0)
			}
		case sqlast.KindDelete:
			if st.Delete != nil && st.Delete.Filter != nil {
				cat.walkSelectForParamOIDs(st.Delete.Filter, offsetRecord(st.Delete.Filter.ParamBase, rec), 0)
			}
		case sqlast.KindSelect:
			if st.Select == nil {
				return
			}
			if st.Select.With != nil {
				hasMut := false
				for i := range st.Select.With.CTEs {
					if st.Select.With.CTEs[i].MutationSQL != "" {
						hasMut = true
						break
					}
				}
				if hasMut {
					mutShift := 0
					for i := range st.Select.With.CTEs {
						cte := &st.Select.With.CTEs[i]
						if cte.MutationSQL != "" {
							var subParser sqlast.Parser
							var subStmt sqlast.Statement
							if err := subParser.ParseStatement(&subStmt, cte.MutationSQL); err != nil {
								return
							}
							// Non-mutation CTEs before this point have already
							// contributed to sel's own parameter count; track the
							// exact lexical position by summing prior CTE params.
							subBase := mutShift
							for prev := 0; prev < i; prev++ {
								if st.Select.With.CTEs[prev].MutationSQL == "" && st.Select.With.CTEs[prev].Query != nil {
									subBase += st.Select.With.CTEs[prev].Query.Params
								}
							}
							walkStatement(&subStmt, offsetRecord(subBase, rec))
							mutShift += subStmt.Params()
						} else if cte.Query != nil {
							cat.walkSelectForParamOIDs(cte.Query, offsetRecord(mutShift+cte.Query.ParamBase, rec), 1)
						}
					}
					// Walk the outer SELECT (skipping CTEs already walked above)
					// shifted by the total placeholder count of all mutation CTEs.
					cat.walkSelectBodyForParamOIDs(st.Select, offsetRecord(mutShift, rec), 0)
					return
				}
			}
			cat.walkSelectForParamOIDs(st.Select, rec, 0)
		}
	}

	walkStatement(&stmt, record)

	if colOIDs != nil {
		any := false
		for i := range colOIDs {
			if colOIDs[i] < 0 {
				colOIDs[i] = 0
			} else if colOIDs[i] > 0 {
				any = true
			}
		}
		if any {
			p.colParamOIDs = colOIDs
		}
	}
	if dmlVals != nil {
		p.dmlValueParams = dmlVals
	}
}

func walkDMLAssignedScalar(expr *sqlast.ScalarExpr, colOID int32, record func(int, int32, bool)) {
	if expr == nil {
		return
	}
	switch expr.Kind {
	case sqlast.ScalarLiteral:
		if expr.Value.Kind == sqlast.OperandParam {
			record(expr.Value.Ordinal, colOID, true)
		}
	case sqlast.ScalarCast:
		if expr.Left != nil && expr.Left.Kind == sqlast.ScalarLiteral && expr.Left.Value.Kind == sqlast.OperandParam {
			record(expr.Left.Value.Ordinal, colOID, true)
		}
	}
}

func shiftParamOIDRecord(base int, record func(int, int32, bool)) func(int, int32, bool) {
	if base == 0 {
		return record
	}
	return func(occurrence int, oid int32, dmlValue bool) {
		record(base+occurrence, oid, dmlValue)
	}
}

func (c *rowDescCatalog) walkSelectForParamOIDs(sel *sqlast.SelectStmt, record func(int, int32, bool), depth int) {
	if sel == nil || depth > maxRowDescSubqueryDepth {
		return
	}
	if sel.With != nil {
		for i := range sel.With.CTEs {
			if q := sel.With.CTEs[i].Query; q != nil {
				c.walkSelectForParamOIDs(q, shiftParamOIDRecord(q.ParamBase, record), depth+1)
			}
		}
	}
	c.walkSelectBodyForParamOIDs(sel, record, depth)
}

func (c *rowDescCatalog) walkSelectBodyForParamOIDs(sel *sqlast.SelectStmt, record func(int, int32, bool), depth int) {
	if sel == nil || depth > maxRowDescSubqueryDepth {
		return
	}
	if sel.Set != nil && sel.Set.Root != nil {
		c.walkSetExprForParamOIDs(sel.Set.Root, record, depth+1)
		return
	}
	var sourcesInline [4]sourceRelation
	sources, _ := c.buildSources(sourcesInline[:0], sel, "", depth)
	for i := range sel.From {
		ref := &sel.From[i]
		if ref.Kind == sqlast.RelationDerived && ref.Query != nil {
			c.walkSelectForParamOIDs(ref.Query, shiftParamOIDRecord(ref.Query.ParamBase, record), depth+1)
		}
		if ref.On != nil && ref.On.Expr != nil {
			c.walkExprForParamOIDs(sel, sources, ref.On.Expr, record, depth+1)
		}
	}
	if sel.Where != nil {
		c.walkExprForParamOIDs(sel, sources, sel.Where, record, depth+1)
	}
	if sel.Having != nil {
		c.walkExprForParamOIDs(sel, sources, sel.Having, record, depth+1)
	}
	for i := range sel.Columns {
		c.walkScalarForParamOIDs(sel, sources, sel.Columns[i].Scalar, record, depth+1)
	}
	for i := range sel.OrderBy {
		c.walkScalarForParamOIDs(sel, sources, sel.OrderBy[i].Scalar, record, depth+1)
	}
}

// isBareParam reports whether expr is exactly one parameter placeholder.
func isBareParam(expr *sqlast.ScalarExpr) bool {
	return expr != nil && expr.Kind == sqlast.ScalarLiteral &&
		expr.Value.Kind == sqlast.OperandParam
}

// builtinTextArgument reports whether argument arg of a call to the named
// built-in with argc arguments has PostgreSQL type text. A bare parameter in
// such a position is text: PostgreSQL resolves it from the function's
// signature, and no overload of these functions accepts a number there.
func builtinTextArgument(name string, arg, argc int) bool {
	switch name {
	case "upper", "lower", "initcap", "length", "char_length", "character_length",
		"octet_length", "md5", "ascii", "reverse", "ltrim", "rtrim", "trim", "btrim",
		"pg_input_is_valid", "starts_with", "strpos", "translate", "replace", "string_to_array",
		"regexp_like", "regexp_count", "regexp_substr", "regexp_replace",
		"regexp_match", "regexp_matches", "regexp_split_to_array",
		"unaccent", "similarity", "word_similarity", "strict_word_similarity",
		"soundex", "metaphone", "dmetaphone", "dmetaphone_alt", "difference",
		"quote_literal", "quote_ident", "quote_nullable", "bit_length":
		return true
	case "left", "right", "repeat", "substring", "substr", "date_trunc",
		"nextval", "currval", "setval":
		return arg == 0
	case "split_part":
		return arg < 2
	case "lpad", "rpad":
		return arg != 1
	case "levenshtein", "levenshtein_less_equal":
		return arg < 2
	case "array_to_string":
		return arg >= 1
	case "to_tsvector", "to_tsquery", "plainto_tsquery", "phraseto_tsquery",
		"websearch_to_tsquery":
		// The one-argument form takes the document or query text; the
		// two-argument form takes the configuration first.
		return arg == argc-1
	}
	return false
}

// builtinReturnsText reports whether the named built-in returns text, so a
// bare parameter compared with its result is text as well.
func builtinReturnsText(name string) bool {
	switch name {
	case "upper", "lower", "initcap", "md5", "reverse", "ltrim", "rtrim", "trim",
		"btrim", "translate", "replace", "left", "right", "repeat", "substring",
		"substr", "split_part", "lpad", "rpad", "array_to_string", "unaccent",
		"soundex", "metaphone", "dmetaphone", "dmetaphone_alt", "concat",
		"concat_ws", "regexp_replace", "regexp_substr", "quote_literal",
		"quote_ident", "quote_nullable", "to_char", "format":
		return true
	}
	return false
}

// walkScalarForParamOIDs records text for bare parameters that a computed
// scalar passes to a text argument of a built-in function, and descends into
// nested scalars, predicates, and subqueries.
func (c *rowDescCatalog) walkScalarForParamOIDs(
	sel *sqlast.SelectStmt,
	sources []sourceRelation,
	expr *sqlast.ScalarExpr,
	record func(int, int32, bool),
	depth int,
) {
	if expr == nil || depth > maxRowDescSubqueryDepth*4 {
		return
	}
	switch expr.Kind {
	case sqlast.ScalarFunc:
		for i := range expr.Whens {
			arg := expr.Whens[i].Result
			if isBareParam(arg) {
				if builtinTextArgument(expr.Value.Text, i, len(expr.Whens)) {
					record(arg.Value.Ordinal, oidText, false)
				}
				continue
			}
			c.walkScalarForParamOIDs(sel, sources, arg, record, depth+1)
		}
		return
	case sqlast.ScalarPredicate:
		c.walkExprForParamOIDs(sel, sources, expr.Predicate(), record, depth+1)
		return
	case sqlast.ScalarSubquery:
		if sub := expr.Subquery(); sub != nil {
			c.walkSelectForParamOIDs(sub, shiftParamOIDRecord(sub.ParamBase, record), depth+1)
		}
		return
	case sqlast.ScalarCase:
		for i := range expr.Whens {
			c.walkExprForParamOIDs(sel, sources, expr.Whens[i].Predicate, record, depth+1)
			c.walkScalarForParamOIDs(sel, sources, expr.Whens[i].Match, record, depth+1)
			c.walkScalarForParamOIDs(sel, sources, expr.Whens[i].Result, record, depth+1)
		}
	}
	c.walkScalarForParamOIDs(sel, sources, expr.Left, record, depth+1)
	c.walkScalarForParamOIDs(sel, sources, expr.Right, record, depth+1)
	c.walkScalarForParamOIDs(sel, sources, expr.Else, record, depth+1)
}

// scalarIsText reports whether a computed comparison operand is known to be
// text without consulting a bound value.
func (c *rowDescCatalog) scalarIsText(sel *sqlast.SelectStmt, sources []sourceRelation, expr *sqlast.ScalarExpr) bool {
	if expr == nil {
		return false
	}
	switch expr.Kind {
	case sqlast.ScalarCast:
		// JSON ->> lowers to a text cast. Resolve the other
		// operand before Bind can interpret "true" or "42" as JSON.
		return expr.Cast == sqlast.ScalarCastText
	case sqlast.ScalarFunc:
		return builtinReturnsText(expr.Value.Text)
	case sqlast.ScalarPath:
		return c.resolvePredicatePathOID(sel, sources, expr.Path) == oidText
	}
	return false
}

func (c *rowDescCatalog) walkSetExprForParamOIDs(node *sqlast.SetExpr, record func(int, int32, bool), depth int) {
	if node == nil || depth > maxRowDescSubqueryDepth {
		return
	}
	switch node.Kind {
	case sqlast.SetSelectExpr, sqlast.SetTableExpr:
		if node.Select != nil {
			c.walkSelectForParamOIDs(node.Select, shiftParamOIDRecord(node.Select.ParamBase, record), depth+1)
		}
	case sqlast.SetGroupExpr:
		c.walkSetExprForParamOIDs(node.Child, record, depth+1)
	case sqlast.SetBinaryExpr:
		c.walkSetExprForParamOIDs(node.Left, record, depth+1)
		c.walkSetExprForParamOIDs(node.Right, record, depth+1)
	}
}

func (c *rowDescCatalog) resolvePredicatePathOID(sel *sqlast.SelectStmt, sources []sourceRelation, p *sqlast.PathExpr) int32 {
	if p == nil || len(sources) == 0 {
		return 0
	}
	var origin colOrigin
	if sel != nil {
		origin = c.resolvePathOrigin(sel, sources, p)
	} else if len(sources) == 1 && sources[0].kind == sourceRelTable && len(p.Segments) > 0 {
		var ptrBuf [128]byte
		ptr := p.AppendPointer(ptrBuf[:0])
		if entry, ok := c.lookupTableColumnBytes(sources[0].tableIdx, ptr); ok && entry.hasColInfo {
			origin = colOrigin{colInfo: entry.colInfo, hasColInfo: true}
		}
	}
	if origin.hasColInfo {
		return inferredColumnParamOID(origin.colInfo, false)
	}
	if origin.hasVirtualType && origin.virtualType.oid == oidBool {
		return oidBool
	}
	return 0
}

func (c *rowDescCatalog) walkExprForParamOIDs(
	sel *sqlast.SelectStmt,
	sources []sourceRelation,
	expr *sqlast.Expr,
	record func(int, int32, bool),
	depth int,
) {
	if expr == nil || depth > maxRowDescSubqueryDepth*4 {
		return
	}
	if expr.Subquery != nil {
		c.walkSelectForParamOIDs(expr.Subquery, shiftParamOIDRecord(expr.Subquery.ParamBase, record), depth+1)
	}
	switch expr.Kind {
	case sqlast.ExprAnd, sqlast.ExprOr, sqlast.ExprNot:
		for _, kid := range expr.Kids {
			c.walkExprForParamOIDs(sel, sources, kid, record, depth+1)
		}
	case sqlast.ExprCompare, sqlast.ExprScalarCompare:
		if expr.Path != nil && expr.Value.Kind == sqlast.OperandParam {
			if oid := c.resolvePredicatePathOID(sel, sources, expr.Path); oid != 0 {
				record(expr.Value.Ordinal, oid, false)
			}
		} else if expr.ScalarLeft != nil && expr.ScalarRight != nil {
			if expr.ScalarLeft.Kind == sqlast.ScalarPath && expr.ScalarRight.Kind == sqlast.ScalarLiteral && expr.ScalarRight.Value.Kind == sqlast.OperandParam {
				if oid := c.resolvePredicatePathOID(sel, sources, expr.ScalarLeft.Path); oid != 0 {
					record(expr.ScalarRight.Value.Ordinal, oid, false)
				}
			} else if expr.ScalarRight.Kind == sqlast.ScalarPath && expr.ScalarLeft.Kind == sqlast.ScalarLiteral && expr.ScalarLeft.Value.Kind == sqlast.OperandParam {
				if oid := c.resolvePredicatePathOID(sel, sources, expr.ScalarRight.Path); oid != 0 {
					record(expr.ScalarLeft.Value.Ordinal, oid, false)
				}
			} else if isBareParam(expr.ScalarRight) && c.scalarIsText(sel, sources, expr.ScalarLeft) {
				record(expr.ScalarRight.Value.Ordinal, oidText, false)
			} else if isBareParam(expr.ScalarLeft) && c.scalarIsText(sel, sources, expr.ScalarRight) {
				record(expr.ScalarLeft.Value.Ordinal, oidText, false)
			}
		}
		c.walkScalarForParamOIDs(sel, sources, expr.ScalarLeft, record, depth+1)
		c.walkScalarForParamOIDs(sel, sources, expr.ScalarRight, record, depth+1)
	case sqlast.ExprLike, sqlast.ExprRegex:
		// A pattern is text whatever it spells.
		if expr.Value.Kind == sqlast.OperandParam {
			record(expr.Value.Ordinal, oidText, false)
		}
		c.walkScalarForParamOIDs(sel, sources, expr.ScalarLeft, record, depth+1)
	case sqlast.ExprIn, sqlast.ExprBetween:
		if expr.Path != nil {
			if oid := c.resolvePredicatePathOID(sel, sources, expr.Path); oid != 0 {
				for _, op := range expr.List {
					if op.Kind == sqlast.OperandParam {
						record(op.Ordinal, oid, false)
					}
				}
			}
		}
	}
}
