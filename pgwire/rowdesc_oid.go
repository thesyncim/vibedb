package pgwire

import (
	"context"
	"math"
	"slices"
	"strings"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibekit/bytemap"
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

type pgCatalogOIDSlot struct {
	oid uint32
	key pgCatalogOIDKey
}

// pgCatalogOIDAlloc mirrors sql/driver's pgCatalogOIDAllocator without heap
// allocations for catalogs up to 64 objects.
type pgCatalogOIDAlloc struct {
	inlineOIDs [64]uint32
	inlineKeys [64]pgCatalogOIDKey
	inlineLen  int
	slots      []pgCatalogOIDSlot
	usedCount  int
}

func (a *pgCatalogOIDAlloc) putSlot(oid uint32, key pgCatalogOIDKey) {
	if len(a.slots) == 0 || (a.usedCount+1)*4 >= len(a.slots)*3 {
		newCap := 256
		if len(a.slots) > 0 {
			newCap = len(a.slots) * 2
		}
		old := a.slots
		a.slots = make([]pgCatalogOIDSlot, newCap)
		a.usedCount = 0
		for i := range old {
			if old[i].oid != 0 {
				a.putSlotNoGrow(old[i].oid, old[i].key)
			}
		}
	}
	a.putSlotNoGrow(oid, key)
}

func (a *pgCatalogOIDAlloc) putSlotNoGrow(oid uint32, key pgCatalogOIDKey) {
	mask := len(a.slots) - 1
	idx := int(pgMix64(uint64(oid))) & mask
	for a.slots[idx].oid != 0 {
		if a.slots[idx].oid == oid {
			a.slots[idx].key = key
			return
		}
		idx = (idx + 1) & mask
	}
	a.slots[idx] = pgCatalogOIDSlot{oid: oid, key: key}
	a.usedCount++
}

func (a *pgCatalogOIDAlloc) lookupSlot(oid uint32) (pgCatalogOIDKey, bool) {
	mask := len(a.slots) - 1
	idx := int(pgMix64(uint64(oid))) & mask
	for a.slots[idx].oid != 0 {
		if a.slots[idx].oid == oid {
			return a.slots[idx].key, true
		}
		idx = (idx + 1) & mask
	}
	return pgCatalogOIDKey{}, false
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
		if a.slots == nil {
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
				a.slots = make([]pgCatalogOIDSlot, 256)
				a.usedCount = 0
				for i := 0; i < a.inlineLen; i++ {
					a.putSlotNoGrow(a.inlineOIDs[i], a.inlineKeys[i])
				}
				a.putSlotNoGrow(oid, key)
				return oid
			}
		} else {
			existing, taken := a.lookupSlot(oid)
			if !taken || existing == key {
				if !taken {
					a.putSlot(oid, key)
				}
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

type viewOriginEntry struct {
	cols []colOrigin
	ok   bool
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
	viewOrigins        []viewOriginEntry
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

func buildCatalogNameIndex[T any](items []T, nameOf func(*T) string, cached bool) ([]T, *bytemap.Table[uint32], bool) {
	cmpName := func(a, b T) int {
		return strings.Compare(nameOf(&a), nameOf(&b))
	}
	if !slices.IsSortedFunc(items, cmpName) {
		items = slices.Clone(items)
		slices.SortFunc(items, cmpName)
	}
	if !cached || len(items) == 0 {
		return items, nil, false
	}
	byName := bytemap.NewTable[uint32](len(items))
	mixed := false
	for i := range items {
		name := nameOf(&items[i])
		byName.PutString(name, uint32(i))
		if !mixed && hasASCIIUpper(name) {
			mixed = true
		}
	}
	return items, byName, mixed
}

func findCatalogNameIndex[T any](items []T, byName *bytemap.Table[uint32], mixed bool, nameOf func(*T) string, target string) (int, bool) {
	if len(items) == 0 {
		return -1, false
	}
	if byName != nil {
		if idx, ok := byName.GetString(target); ok {
			return int(idx), true
		}
		if !mixed && !hasASCIIUpper(target) {
			return -1, false
		}
	} else if idx, ok := slices.BinarySearchFunc(items, target, func(item T, want string) int {
		return strings.Compare(nameOf(&item), want)
	}); ok {
		return idx, true
	}
	for i := range items {
		if strings.EqualFold(nameOf(&items[i]), target) {
			return i, true
		}
	}
	return -1, false
}

func tableInfoName(t *sqldriver.TableInfo) string { return t.Name }
func viewInfoName(v *sqldriver.ViewInfo) string   { return v.Name }

func (c *rowDescCatalog) initTables(tables []sqldriver.TableInfo) {
	c.tables, c.tableByName, c.hasMixedCaseTables = buildCatalogNameIndex(tables, tableInfoName, c.cached)
	if len(c.tables) > len(c.tableOIDsInline) {
		c.tableOIDsExtra = make([]uint32, len(c.tables)-len(c.tableOIDsInline))
	}
}

func hasPGCatalogPrefix(name string) bool {
	return hasPrefixFoldASCIIUpper(name, "PG_CATALOG.")
}

func hasVirtualCatalogPrefix(name string) bool {
	return hasPGCatalogPrefix(name) || hasPrefixFoldASCIIUpper(name, "INFORMATION_SCHEMA.")
}

func (c *rowDescCatalog) findTable(name string) (int, bool) {
	if name == "" || hasVirtualCatalogPrefix(name) {
		return -1, false
	}
	return findCatalogNameIndex(c.tables, c.tableByName, c.hasMixedCaseTables, tableInfoName, name)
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

type rowDescViewLister interface {
	Views(context.Context) ([]sqldriver.ViewInfo, error)
}

func (c *rowDescCatalog) loadViews() {
	if c.viewsLoaded {
		return
	}
	c.viewsLoaded = true
	if c.session == nil || c.session.sql == nil {
		return
	}
	lister, ok := c.session.sql.(rowDescViewLister)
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
	c.views, c.viewByName, c.hasMixedCaseViews = buildCatalogNameIndex(views, viewInfoName, c.cached)
	c.viewOIDs = make([]uint32, len(c.views))
}

func (c *rowDescCatalog) findView(name string) (int, bool) {
	if name == "" || hasVirtualCatalogPrefix(name) {
		return -1, false
	}
	c.loadViews()
	return findCatalogNameIndex(c.views, c.viewByName, c.hasMixedCaseViews, viewInfoName, name)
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
	if idx < len(c.viewOrigins) && c.viewOrigins[idx].ok {
		return c.viewOrigins[idx].cols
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
	if len(c.viewOrigins) <= idx {
		c.viewOrigins = make([]viewOriginEntry, len(c.views))
	}
	c.viewOrigins[idx] = viewOriginEntry{cols: out, ok: true}
	return out
}

func (e rowDescTableCol) origin(tableOID uint32) colOrigin {
	return colOrigin{tableOID: tableOID, attrNum: e.attrNum, colInfo: e.colInfo, hasColInfo: e.hasColInfo}
}

// forEachTableAttr emits info's attributes in pg_attribute order: declared
// columns, primary key, then indexed paths, skipping names for which seen is true.
func forEachTableAttr(info sqldriver.TableInfo, seen func(string) bool, fn func(int16, string, sqldriver.ColumnInfo, bool) bool) {
	attnum := int32(0)
	emit := func(ptr string, col sqldriver.ColumnInfo, has bool) bool {
		if seen(ptr) {
			return true
		}
		attnum++
		return attnum <= math.MaxInt16 && fn(int16(attnum), ptr, col, has)
	}
	for i := range info.Columns {
		if !emit(info.Columns[i].Path, info.Columns[i], true) {
			return
		}
	}
	if info.PrimaryKey != "" && !emit(info.PrimaryKey, sqldriver.ColumnInfo{}, false) {
		return
	}
	for ii := range info.Indexes {
		for _, ptr := range info.Indexes[ii].Paths {
			if !emit(ptr, sqldriver.ColumnInfo{}, false) {
				return
			}
		}
	}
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
	info := c.tables[idx]
	capHint := len(info.Columns) + 1
	entries := make([]rowDescTableCol, 0, capHint)
	byPath := bytemap.NewTable[uint32](capHint)
	forEachTableAttr(info, byPath.HasString, func(num int16, p string, col sqldriver.ColumnInfo, has bool) bool {
		byPath.PutString(p, uint32(len(entries)))
		entries = append(entries, rowDescTableCol{attrNum: num, colInfo: col, hasColInfo: has})
		return true
	})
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
	return rowDescTableCol{attrNum: attrNum, colInfo: colInfo, hasColInfo: hasCol}, true
}

// lookupTableColumn finds pointer's 1-based pg_attribute.attnum and declared
// ColumnInfo (when present) on info, matching sql/driver's pg_attribute layout.
func lookupTableColumn(info sqldriver.TableInfo, pointer string) (attrNum int16, col sqldriver.ColumnInfo, hasCol bool, ok bool) {
	var stack [32]string
	seen := stack[:0]
	has := func(p string) bool {
		if slices.Contains(seen, p) {
			return true
		}
		seen = append(seen, p)
		return false
	}
	forEachTableAttr(info, has, func(num int16, p string, c sqldriver.ColumnInfo, hc bool) bool {
		if p == pointer {
			attrNum, col, hasCol, ok = num, c, hc, true
			return false
		}
		return true
	})
	return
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
	_, ok := s.sql.(rowDescViewLister)
	return ok
}
