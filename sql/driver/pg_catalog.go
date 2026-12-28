package driver

import (
	"context"
	"fmt"
	"slices"
	"strings"

	"github.com/thesyncim/vibedb/ext"
	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson/x/byteview"
)

const (
	pgNamespaceCatalogOID int64 = 11
	pgNamespacePublicOID  int64 = 2200
	pgNamespaceInfoOID    int64 = 13000
	pgSuperuserOID        int64 = 10
)

func sota5ToLowerASCII(b byte) byte {
	if b >= 'A' && b <= 'Z' {
		return b + ('a' - 'A')
	}
	return b
}

func sota5EqFoldASCII(a, b string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range len(a) {
		if sota5ToLowerASCII(a[i]) != sota5ToLowerASCII(b[i]) {
			return false
		}
	}
	return true
}

func sota5HasPrefixFoldASCII(s, prefix string) bool {
	if len(s) < len(prefix) {
		return false
	}
	for i := range len(prefix) {
		if sota5ToLowerASCII(s[i]) != sota5ToLowerASCII(prefix[i]) {
			return false
		}
	}
	return true
}

func sota5ToLowerASCIIFast(s string) string {
	for i := range len(s) {
		b := s[i]
		if b >= 'A' && b <= 'Z' || b >= 0x80 {
			return strings.ToLower(s)
		}
	}
	return s
}

func sota5ToUpperASCIIFast(s string) string {
	for i := range len(s) {
		b := s[i]
		if b >= 'a' && b <= 'z' || b >= 0x80 {
			return strings.ToUpper(s)
		}
	}
	return s
}

func sota5ContainsFoldASCII(s, needleLower string) bool {
	n := len(needleLower)
	if n == 0 {
		return true
	}
	if len(s) < n {
		return false
	}
	first := needleLower[0]
	limit := len(s) - n
	for i := 0; i <= limit; i++ {
		if sota5ToLowerASCII(s[i]) != first {
			continue
		}
		matched := true
		for j := 1; j < n; j++ {
			if sota5ToLowerASCII(s[i+j]) != needleLower[j] {
				matched = false
				break
			}
		}
		if matched {
			return true
		}
	}
	return false
}

// canonicalVirtualCatalogTable maps a qualified (pg_catalog.<name> or
// information_schema.<name>) or unqualified pg_catalog (<name>) SQL relation
// name to its canonical virtual catalog table name, or "" if it is not a
// built-in virtual catalog table.
func canonicalVirtualCatalogTable(name string) string {
	if len(name) < 5 {
		return ""
	}
	c0 := sota5ToLowerASCII(name[0])
	if c0 != 'p' && c0 != 'i' {
		return ""
	}
	if c0 == 'i' {
		if !sota5HasPrefixFoldASCII(name, "information_schema.") {
			return ""
		}
		rest := name[len("information_schema."):]
		switch {
		case sota5EqFoldASCII(rest, "tables"):
			return "information_schema.tables"
		case sota5EqFoldASCII(rest, "columns"):
			return "information_schema.columns"
		case sota5EqFoldASCII(rest, "views"):
			return "information_schema.views"
		case sota5EqFoldASCII(rest, "table_constraints"):
			return "information_schema.table_constraints"
		case sota5EqFoldASCII(rest, "key_column_usage"):
			return "information_schema.key_column_usage"
		case sota5EqFoldASCII(rest, "referential_constraints"):
			return "information_schema.referential_constraints"
		case sota5EqFoldASCII(rest, "constraint_column_usage"):
			return "information_schema.constraint_column_usage"
		case sota5EqFoldASCII(rest, "sequences"):
			return "information_schema.sequences"
		case sota5EqFoldASCII(rest, "schemata"):
			return "information_schema.schemata"
		default:
			return ""
		}
	}
	rest := name
	if sota5HasPrefixFoldASCII(name, "pg_catalog.") {
		rest = name[len("pg_catalog."):]
		if sota5EqFoldASCII(rest, "information_schema_sequences") {
			return "information_schema.sequences"
		}
	}
	if !sota5HasPrefixFoldASCII(rest, "pg_") {
		return ""
	}
	switch rest[3:] {
	case "namespace":
		return "pg_namespace"
	case "type":
		return "pg_type"
	case "class":
		return "pg_class"
	case "attribute":
		return "pg_attribute"
	case "index":
		return "pg_index"
	case "constraint":
		return "pg_constraint"
	case "attrdef":
		return "pg_attrdef"
	case "sequences":
		return "pg_sequences"
	case "matviews":
		return "pg_matviews"
	case "tables":
		return "pg_tables"
	case "views":
		return "pg_views"
	case "indexes":
		return "pg_indexes"
	case "roles":
		return "pg_roles"
	case "auth_members":
		return "pg_auth_members"
	case "description":
		return "pg_description"
	case "am":
		return "pg_am"
	case "enum":
		return "pg_enum"
	case "database":
		return "pg_database"
	case "extension":
		return "pg_extension"
	case "available_extensions":
		return "pg_available_extensions"
	}
	tail := rest[3:]
	switch {
	case sota5EqFoldASCII(tail, "namespace"):
		return "pg_namespace"
	case sota5EqFoldASCII(tail, "type"):
		return "pg_type"
	case sota5EqFoldASCII(tail, "class"):
		return "pg_class"
	case sota5EqFoldASCII(tail, "attribute"):
		return "pg_attribute"
	case sota5EqFoldASCII(tail, "index"):
		return "pg_index"
	case sota5EqFoldASCII(tail, "constraint"):
		return "pg_constraint"
	case sota5EqFoldASCII(tail, "attrdef"):
		return "pg_attrdef"
	case sota5EqFoldASCII(tail, "sequences"):
		return "pg_sequences"
	case sota5EqFoldASCII(tail, "matviews"):
		return "pg_matviews"
	case sota5EqFoldASCII(tail, "tables"):
		return "pg_tables"
	case sota5EqFoldASCII(tail, "views"):
		return "pg_views"
	case sota5EqFoldASCII(tail, "indexes"):
		return "pg_indexes"
	case sota5EqFoldASCII(tail, "roles"):
		return "pg_roles"
	case sota5EqFoldASCII(tail, "auth_members"):
		return "pg_auth_members"
	case sota5EqFoldASCII(tail, "description"):
		return "pg_description"
	case sota5EqFoldASCII(tail, "am"):
		return "pg_am"
	case sota5EqFoldASCII(tail, "enum"):
		return "pg_enum"
	case sota5EqFoldASCII(tail, "database"):
		return "pg_database"
	case sota5EqFoldASCII(tail, "extension"):
		return "pg_extension"
	case sota5EqFoldASCII(tail, "available_extensions"):
		return "pg_available_extensions"
	default:
		return ""
	}
}

func isVirtualCatalogTable(name string) bool {
	return canonicalVirtualCatalogTable(name) != ""
}

type pgTypeRow struct {
	oid         int64
	name        string
	typlen      int64
	typbyval    bool
	typtype     string
	typcategory string
	typarray    int64
}

var pgBuiltinTypes = []pgTypeRow{
	{16, "bool", 1, true, "b", "B", 1000},
	{17, "bytea", -1, false, "b", "U", 1001},
	{19, "name", 64, false, "b", "S", 1003},
	{20, "int8", 8, true, "b", "N", 1016},
	{21, "int2", 2, true, "b", "N", 1005},
	{23, "int4", 4, true, "b", "N", 1007},
	{25, "text", -1, false, "b", "S", 1009},
	{26, "oid", 4, true, "b", "N", 1028},
	{114, "json", -1, false, "b", "U", 199},
	{700, "float4", 4, true, "b", "N", 1021},
	{701, "float8", 8, true, "b", "N", 1022},
	{1042, "bpchar", -1, false, "b", "S", 1014},
	{1043, "varchar", -1, false, "b", "S", 1015},
	{1082, "date", 4, true, "b", "D", 1182},
	{1114, "timestamp", 8, true, "b", "D", 1115},
	{1184, "timestamptz", 8, true, "b", "D", 1185},
	{1700, "numeric", -1, false, "b", "N", 1231},
	{2950, "uuid", 16, false, "b", "U", 2951},
	{3802, "jsonb", -1, false, "b", "U", 3807},
	{1083, "time", 8, true, "b", "D", 1183},
	{1186, "interval", 16, false, "b", "T", 1187},
	{1266, "timetz", 12, false, "b", "D", 1270},
}

func pgTypeForSchemaMask(mask uint16) pgTypeRow {
	base := store.SchemaType(mask) &^ store.SchemaNull
	switch base {
	case store.SchemaBool:
		return pgBuiltinTypes[0] // bool (16)
	case store.SchemaInteger:
		return pgBuiltinTypes[3] // int8 (20)
	case store.SchemaNumber, store.SchemaNumber | store.SchemaInteger:
		return pgBuiltinTypes[10] // float8 (701)
	case store.SchemaString:
		return pgBuiltinTypes[6] // text (25)
	default:
		return pgBuiltinTypes[18] // jsonb (3802)
	}
}

type pgCatalogOIDEntry struct {
	oid int64
	key string
}

type pgCatalogOIDAllocator struct {
	slots []pgCatalogOIDEntry
	used  int
}

func newPGCatalogOIDAllocator() *pgCatalogOIDAllocator {
	return &pgCatalogOIDAllocator{}
}

func (a *pgCatalogOIDAllocator) grow() {
	newCap := len(a.slots) * 2
	if newCap < 64 {
		newCap = 64
	}
	next := make([]pgCatalogOIDEntry, newCap)
	mask := uint64(newCap - 1)
	for _, e := range a.slots {
		if e.oid == 0 {
			continue
		}
		idx := uint64(e.oid) & mask
		for next[idx].oid != 0 {
			idx = (idx + 1) & mask
		}
		next[idx] = e
	}
	a.slots = next
}

func (a *pgCatalogOIDAllocator) lookup(oid int64) (string, bool) {
	if len(a.slots) == 0 {
		return "", false
	}
	mask := uint64(len(a.slots) - 1)
	idx := uint64(oid) & mask
	for {
		e := a.slots[idx]
		if e.oid == 0 {
			return "", false
		}
		if e.oid == oid {
			return e.key, true
		}
		idx = (idx + 1) & mask
	}
}

func (a *pgCatalogOIDAllocator) insert(oid int64, key string) {
	if (a.used+1)*10 >= len(a.slots)*7 {
		a.grow()
	}
	mask := uint64(len(a.slots) - 1)
	idx := uint64(oid) & mask
	for {
		e := a.slots[idx]
		if e.oid == 0 {
			a.slots[idx] = pgCatalogOIDEntry{oid: oid, key: key}
			a.used++
			return
		}
		if e.oid == oid {
			a.slots[idx].key = key
			return
		}
		idx = (idx + 1) & mask
	}
}

// oidFor returns a deterministic, collision-free PostgreSQL-style OID in
// [16384, 2147483647] for key.
func (a *pgCatalogOIDAllocator) oidFor(key string) int64 {
	const (
		fnvOffset32 = 2166136261
		fnvPrime32  = 16777619
		minOID      = 16384
		span        = 2147483647 - minOID
	)
	h := uint32(fnvOffset32)
	for i := range len(key) {
		h ^= uint32(key[i])
		h *= fnvPrime32
	}
	oid := int64(minOID) + int64(h)%int64(span)
	for {
		existing, taken := a.lookup(oid)
		if !taken {
			a.insert(oid, key)
			return oid
		}
		if existing == key {
			return oid
		}
		oid++
		if oid >= 2147483647 {
			oid = minOID
		}
	}
}

type pgCatalogTableSnap struct {
	name     string
	oid      int64
	meta     *tableMeta
	rowCount uint64
	cols     []pgCatalogColSnap
	colByPtr *bytemap.Table[int64] // JSON pointer (e.g. "/id") -> 1-based attnum
	pkIdxOID int64
	idxOIDs  []int64
}

type pgCatalogColSnap struct {
	attnum           int64
	name             string
	pointer          string
	pgType           pgTypeRow
	typmod           int64 // as pg_attribute.atttypmod; 0 reads as -1
	notNull          bool
	defaultSQL       string
	identity         string
	identitySequence string
	serial           bool
	generatedExpr    string
}

type pgCatalogViewSnap struct {
	name string
	oid  int64
	meta *viewMeta
}

// Assign OIDs in name order so collisions resolve the same way for both
// memory and durable catalogs. A row only needs the graph name.
func pgPropertyGraphRows[T propertyGraph | propertyGraphMeta](graphs *nameTable[*T], oids *pgCatalogOIDAllocator) []pgPropertyGraphRow {
	if graphs.len() == 0 {
		return nil
	}
	rows := make([]pgPropertyGraphRow, 0, graphs.len())
	for name, g := range graphs.all {
		if g != nil {
			rows = append(rows, pgPropertyGraphRow{name: name})
		}
	}
	slices.SortFunc(rows, func(a, b pgPropertyGraphRow) int { return strings.Compare(a.name, b.name) })
	for i := range rows {
		rows[i].oid = oids.oidFor("propgraph:" + rows[i].name)
	}
	return rows
}

type pgPropertyGraphRow struct {
	name string
	oid  int64
}

type pgCatalogSeqSnap struct {
	owner     string
	catalog   string
	name      string
	oid       int64
	meta      sequenceMeta
	hasLast   bool
	lastValue int64
}

type pgCatalogSnapshot struct {
	dbName              string
	oids                *pgCatalogOIDAllocator
	tables              []pgCatalogTableSnap
	tableIdx            *bytemap.Table[uint32]
	views               []pgCatalogViewSnap
	propertyGraphs      []pgPropertyGraphRow
	sequences           []pgCatalogSeqSnap
	roles               []RoleInfo
	extensions          []ext.PGExtensionRow
	availableExtensions []ext.PGAvailableExtensionRow
	hnswIndexes         []hnswIndexMeta
	rangeIndexes        []rangeIndexMeta
	trgmIndexes         []trgmIndexMeta
	sparseIndexes       []sparseIndexMeta
	pgftsIndexes        []pgftsIndexMeta
}

func (s *pgCatalogSnapshot) tableByName(name string) *pgCatalogTableSnap {
	if s == nil || s.tableIdx == nil {
		return nil
	}
	idx, ok := s.tableIdx.GetString(name)
	if !ok {
		return nil
	}
	return &s.tables[idx]
}

func (s *pgCatalogSnapshot) catalogName() string {
	if s != nil && s.dbName != "" {
		return s.dbName
	}
	return "vibedb"
}

func (d *database) snapshotPGCatalogLocked() *pgCatalogSnapshot {
	snap := &pgCatalogSnapshot{
		oids:     newPGCatalogOIDAllocator(),
		tableIdx: bytemap.NewTable[uint32](d.tables.len()),
	}

	tableNames := make([]string, 0, d.tables.len())
	for name := range d.tables.all {
		tableNames = append(tableNames, name)
	}
	slices.Sort(tableNames)

	snap.tables = make([]pgCatalogTableSnap, 0, len(tableNames))
	var pkSet bytemap.Set
	var seenPtr bytemap.Set
	for _, name := range tableNames {
		t := d.tables.get(name)
		if t == nil || t.meta == nil {
			continue
		}
		tblOID := snap.oids.oidFor("rel:" + name)
		pkPtrs := t.meta.primaryKeyPointers()
		pkSet.Reset()
		for _, p := range pkPtrs {
			pkSet.AddString(p)
		}

		colHint := len(pkPtrs)
		if t.meta.Schema != nil {
			colHint += len(t.meta.Schema.Fields)
		}
		cols := make([]pgCatalogColSnap, 0, colHint)
		colByPtr := bytemap.NewTable[int64](colHint)
		seenPtr.Reset()

		if t.meta.Schema != nil && len(t.meta.Schema.Fields) > 0 {
			for _, f := range t.meta.Schema.Fields {
				if !seenPtr.AddString(f.Path) {
					continue
				}
				attnum := int64(len(cols) + 1)
				isPK := pkSet.HasString(f.Path)
				cols = append(cols, pgCatalogColSnap{
					attnum:           attnum,
					name:             columnNameFromPointer(f.Path),
					pointer:          f.Path,
					pgType:           pgTypeForSchemaField(f),
					typmod:           typeModifier(f.SQLType),
					notNull:          f.Required || isPK,
					defaultSQL:       f.DefaultSQL,
					identity:         f.Identity,
					identitySequence: f.IdentitySequence,
					serial:           f.Identity == "" && f.IdentitySequence != "",
					generatedExpr:    f.GeneratedExpr,
				})
				colByPtr.PutString(f.Path, attnum)
			}
		}
		// Ensure every primary key path appears even for schema-free tables.
		for _, ptr := range pkPtrs {
			if !seenPtr.AddString(ptr) {
				continue
			}
			attnum := int64(len(cols) + 1)
			cols = append(cols, pgCatalogColSnap{
				attnum:  attnum,
				name:    columnNameFromPointer(ptr),
				pointer: ptr,
				pgType:  pgBuiltinTypes[18], // jsonb
				notNull: true,
			})
			colByPtr.PutString(ptr, attnum)
		}
		// Ensure every indexed path appears so pg_index.indkey resolves cleanly.
		for _, idx := range t.meta.Indexes {
			for _, ptr := range idx.Paths {
				if !seenPtr.AddString(ptr) {
					continue
				}
				attnum := int64(len(cols) + 1)
				cols = append(cols, pgCatalogColSnap{
					attnum:  attnum,
					name:    columnNameFromPointer(ptr),
					pointer: ptr,
					pgType:  pgBuiltinTypes[18], // jsonb
					notNull: false,
				})
				colByPtr.PutString(ptr, attnum)
			}
		}

		var rowCount uint64
		if t.meta.Stats != nil {
			rowCount = t.meta.Stats.RowCount
		}

		var pkIdxOID int64
		if !t.meta.isMaterializedView() && len(pkPtrs) > 0 {
			pkIdxOID = snap.oids.oidFor("idx:" + name + ":" + name + "_pkey")
		}
		idxOIDs := make([]int64, len(t.meta.Indexes))
		for i, idx := range t.meta.Indexes {
			idxOIDs[i] = snap.oids.oidFor("idx:" + name + ":" + idx.Name)
		}

		snap.tables = append(snap.tables, pgCatalogTableSnap{
			name:     name,
			oid:      tblOID,
			meta:     t.meta,
			rowCount: rowCount,
			cols:     cols,
			colByPtr: colByPtr,
			pkIdxOID: pkIdxOID,
			idxOIDs:  idxOIDs,
		})
	}
	for i := range snap.tables {
		snap.tableIdx.PutString(snap.tables[i].name, uint32(i))
	}

	viewNames := make([]string, 0, d.catalog.Views.len())
	for name := range d.catalog.Views.all {
		viewNames = append(viewNames, name)
	}
	slices.Sort(viewNames)
	snap.views = make([]pgCatalogViewSnap, 0, len(viewNames))
	for _, name := range viewNames {
		vm := d.catalog.Views.get(name)
		if vm == nil {
			continue
		}
		snap.views = append(snap.views, pgCatalogViewSnap{
			name: name,
			oid:  snap.oids.oidFor("view:" + name),
			meta: vm,
		})
	}

	snap.propertyGraphs = pgPropertyGraphRows(d.catalog.PropertyGraphs, snap.oids)

	seqNames := make([]string, 0, d.catalog.Sequences.len())
	for name := range d.catalog.Sequences.all {
		seqNames = append(seqNames, name)
	}
	slices.Sort(seqNames)
	snap.sequences = make([]pgCatalogSeqSnap, 0, len(seqNames))
	seqSnap := d.seqSnap.Load()
	for _, name := range seqNames {
		sm := d.catalog.Sequences.get(name)
		if sm == nil {
			continue
		}
		entry := pgCatalogSeqSnap{
			name: name,
			oid:  snap.oids.oidFor("seq:" + name),
			meta: *sm,
		}
		if seqSnap != nil {
			if rt := seqSnap.lookup(name); rt != nil {
				at := rt.Position()
				entry.hasLast, entry.lastValue = at.Called, at.Last
			} else {
				entry.hasLast = sm.Called
				entry.lastValue = sm.Last
			}
		} else {
			entry.hasLast = sm.Called
			entry.lastValue = sm.Last
		}
		snap.sequences = append(snap.sequences, entry)
	}
	snap.roles = d.snapshotEmbeddedRolesLocked(snap.oids)
	d.snapshotEmbeddedExtensionsLocked(snap)
	if d.hnsw != nil {
		snap.hnswIndexes = d.hnsw.snapshotMetas()
	}
	if d.rangeIdx != nil {
		snap.rangeIndexes = d.rangeIdx.snapshotMetas()
	}
	if d.trgmIdx != nil {
		snap.trgmIndexes = d.trgmIdx.snapshotMetas()
	}
	if d.sparseIdx != nil {
		snap.sparseIndexes = d.sparseIdx.snapshotMetas()
	}
	if d.pgftsIdx != nil {
		snap.pgftsIndexes = d.pgftsIdx.snapshotMetas()
	}

	return snap
}

func columnNameFromPointer(ptr string) string {
	trimmed := strings.TrimPrefix(ptr, "/")
	if !strings.Contains(trimmed, "~") {
		return trimmed
	}
	return strings.ReplaceAll(strings.ReplaceAll(trimmed, "~1", "/"), "~0", "~")
}

const pgCatalogJoinIntermediateResource = "pg_catalog user-table join materialization"

// pgCatalogJoinScanHook is an internal test-only hook invoked after db.mu.RLock
// is released and before scanning user tables into the temporary catalog-join
// database. Nil in production.
var pgCatalogJoinScanHook func()

func (s *stmt) queryVirtualCatalogRows(ctx context.Context, args []any) (*rows, error) {
	if err := contextCheckpoint(ctx); err != nil {
		return nil, err
	}
	deps := s.dependencies
	driving := s.query.Table()
	if len(deps) == 0 && driving != "" {
		deps = []physicalDependency{{name: driving}}
	}
	if driving == "" && len(deps) > 0 {
		driving = deps[0].name
	}

	if err := rlockContext(ctx, &s.conn.db.mu); err != nil {
		return nil, err
	}
	if err := s.validateViewDependenciesLocked(); err != nil {
		s.conn.db.mu.RUnlock()
		return nil, err
	}
	catSnap := s.conn.db.snapshotPGCatalogLocked()

	// Partition dependencies into virtual pg_catalog tables vs physical user tables.
	var virtualDeps []string
	var physicalDeps []physicalDependency
	var seenDep bytemap.Set
	seenDep.Reserve(len(deps))
	for _, dep := range deps {
		if !seenDep.Add(byteview.Bytes(dep.name)) {
			continue
		}
		isVirtual := isVirtualCatalogTable(dep.name) &&
			(sota5HasPrefixFoldASCII(dep.name, "pg_catalog.") ||
				sota5HasPrefixFoldASCII(dep.name, "information_schema.") ||
				s.conn.db.tables.get(dep.name) == nil)
		if isVirtual {
			virtualDeps = append(virtualDeps, dep.name)
		} else {
			physicalDeps = append(physicalDeps, dep)
		}
	}

	// Acquire immutable user-table snapshot handles under db.mu.RLock and
	// release db.mu immediately before scanning or copying rows so concurrent
	// writers and DDL are never stalled behind a catalog-join table scan.
	type physicalTableSnap struct {
		name        string
		table       *table
		snap        *durable.Snapshot
		maxKeyBytes int
	}
	var physicalSnaps []physicalTableSnap
	closePhysicalSnaps := func() {
		for i := range physicalSnaps {
			if physicalSnaps[i].snap != nil {
				_ = physicalSnaps[i].snap.Close()
				physicalSnaps[i].snap = nil
			}
		}
	}
	if len(physicalDeps) > 0 && s.conn.tx == nil {
		physicalSnaps = make([]physicalTableSnap, 0, len(physicalDeps))
		for _, dep := range physicalDeps {
			t, ok := s.conn.db.tables.find(dep.name)
			if !ok {
				closePhysicalSnaps()
				s.conn.db.mu.RUnlock()
				return nil, missingTableDependency(dep.name, dep.pos, false)
			}
			var snap *durable.Snapshot
			var maxKeyBytes int
			if t.collection != nil {
				var snapErr error
				snap, snapErr = t.collection.Snapshot()
				if snapErr != nil {
					closePhysicalSnaps()
					s.conn.db.mu.RUnlock()
					return nil, snapErr
				}
				maxKeyBytes = t.collection.MaxKeyBytes()
			}
			physicalSnaps = append(physicalSnaps, physicalTableSnap{
				name:        dep.name,
				table:       t,
				snap:        snap,
				maxKeyBytes: maxKeyBytes,
			})
		}
	}
	s.conn.db.mu.RUnlock()
	defer closePhysicalSnaps()

	var virtualDB store.Database
	for _, depName := range virtualDeps {
		col, err := virtualDB.CreateTable(depName, store.Options{})
		if err != nil {
			return nil, err
		}
		if err := populateVirtualCatalogTable(col, canonicalVirtualCatalogTable(depName), catSnap); err != nil {
			return nil, err
		}
	}

	// If the query joins pg_catalog with any user tables, copy those user tables
	// into the same in-memory store.Database outside db.mu.RLock, checking
	// cancellation periodically and enforcing the IntermediateBytes budget.
	if len(physicalDeps) > 0 {
		budgetLimit := s.conn.exec.Options.IntermediateBytes
		switch {
		case budgetLimit < -1:
			return nil, fmt.Errorf(
				"query: IntermediateBytes must be -1, zero, or positive, got %d",
				budgetLimit,
			)
		case budgetLimit == 0:
			budgetLimit = query.DefaultIntermediateBytes
		}
		cancelFlag := s.conn.exec.Options.Cancel
		var materializedBytes int64
		var rowsCopied int
		checkRow := func(keyLen, docLen int) error {
			if rowsCopied&63 == 0 {
				if err := contextCheckpoint(ctx); err != nil {
					return err
				}
				if cancelFlag != nil && cancelFlag.Canceled() {
					return query.ErrCanceled
				}
			}
			rowsCopied++
			if budgetLimit < 0 {
				return nil
			}
			rowBytes := insertSelectSaturatedAdd(int64(keyLen)+int64(docLen), 64)
			next := insertSelectSaturatedAdd(materializedBytes, rowBytes)
			if next > budgetLimit {
				return &query.IntermediateBudgetError{
					Resource: pgCatalogJoinIntermediateResource,
					Bytes:    next,
					Limit:    budgetLimit,
				}
			}
			materializedBytes = next
			return nil
		}

		if s.conn.tx != nil {
			if err := s.conn.tx.beginVirtualCatalogQueryStatement(ctx, s, physicalDeps); err != nil {
				return nil, err
			}
			for _, dep := range physicalDeps {
				state, ok := s.conn.tx.tables.find(dep.name)
				if !ok {
					return nil, missingTableDependency(dep.name, dep.pos, true)
				}
				col, err := virtualDB.CreateTable(dep.name, store.Options{})
				if err != nil {
					return nil, err
				}
				if state.snapshot != nil {
					if err := state.incarnation.rangeSnapshotRaw(state.snapshot, state.limits.MaxKeyBytes, func(key, doc []byte) error {
						if shadowed := state.writes.has(string(key)); shadowed {
							return nil
						}
						if !state.Keep(key) {
							return nil
						}
						if err := checkRow(len(key), len(doc)); err != nil {
							return err
						}
						if _, err := col.Put(string(key), doc); err != nil {
							return err
						}
						return nil
					}); err != nil {
						return nil, err
					}
				}
				for wi := range state.writes.count() {
					key, m := state.writes.at(wi)
					if m.remove {
						continue
					}
					if err := checkRow(len(key), len(m.document())); err != nil {
						return nil, err
					}
					if _, err := col.Put(key, m.document()); err != nil {
						return nil, err
					}
				}
			}
		} else {
			if hook := pgCatalogJoinScanHook; hook != nil {
				hook()
			}
			for i := range physicalSnaps {
				ps := &physicalSnaps[i]
				col, err := virtualDB.CreateTable(ps.name, store.Options{})
				if err != nil {
					return nil, err
				}
				if ps.snap == nil {
					continue
				}
				rangeErr := ps.table.rangeSnapshotRaw(ps.snap, ps.maxKeyBytes, func(key, doc []byte) error {
					if err := checkRow(len(key), len(doc)); err != nil {
						return err
					}
					_, putErr := col.Put(string(key), doc)
					return putErr
				})
				closeErr := ps.snap.Close()
				ps.snap = nil
				if rangeErr != nil {
					return nil, rangeErr
				}
				if closeErr != nil {
					return nil, closeErr
				}
			}
		}
	}

	prevCatalogFuncs := s.conn.exec.Options.CatalogFuncs
	s.conn.exec.Options.CatalogFuncs = newPGCatalogFuncProvider(catSnap, catSnap.catalogName(), "")
	cursor, err := s.query.RunInto(
		&s.conn.exec,
		query.FromDatabase(virtualDB.Snapshot(), driving),
		args,
	)
	s.conn.exec.Options.CatalogFuncs = prevCatalogFuncs
	if err != nil {
		return nil, err
	}
	if err := contextCheckpoint(ctx); err != nil {
		return nil, err
	}
	s.conn.open = true
	return s.conn.resetRows(s, cursor, nil), nil
}

func populateVirtualCatalogTable(col *store.Table, canonical string, snap *pgCatalogSnapshot) error {
	switch canonical {
	case "pg_namespace":
		return populatePGNamespace(col)
	case "pg_type":
		return populatePGType(col)
	case "pg_class":
		return populatePGClass(col, snap)
	case "pg_attribute":
		return populatePGAttribute(col, snap)
	case "pg_index":
		return populatePGIndex(col, snap)
	case "pg_constraint":
		return populatePGConstraint(col, snap)
	case "pg_attrdef":
		return populatePGAttrdef(col, snap)
	case "pg_sequences":
		return populatePGSequences(col, snap)
	case "pg_matviews":
		return populatePGMatviews(col, snap)
	case "pg_tables":
		return populatePGTables(col, snap)
	case "pg_views":
		return populatePGViews(col, snap)
	case "pg_indexes":
		return populatePGIndexes(col, snap)
	case "pg_roles":
		return populatePGRoles(col, snap)
	case "pg_auth_members":
		return populatePGAuthMembers(col, snap)
	case "pg_description":
		return populatePGDescription(col)
	case "pg_am":
		return populatePGAM(col)
	case "pg_enum":
		return populatePGEnum(col)
	case "pg_database":
		return populatePGDatabase(col, snap)
	case "pg_extension":
		return populatePGExtension(col, snap)
	case "pg_available_extensions":
		return populatePGAvailableExtensions(col, snap)
	case "information_schema.tables":
		return populateInfoSchemaTables(col, snap)
	case "information_schema.columns":
		return populateInfoSchemaColumns(col, snap)
	case "information_schema.views":
		return populateInfoSchemaViews(col, snap)
	case "information_schema.table_constraints":
		return populateInfoSchemaTableConstraints(col, snap)
	case "information_schema.key_column_usage":
		return populateInfoSchemaKeyColumnUsage(col, snap)
	case "information_schema.referential_constraints":
		return populateInfoSchemaReferentialConstraints(col, snap)
	case "information_schema.constraint_column_usage":
		return populateInfoSchemaConstraintColumnUsage(col, snap)
	case "information_schema.sequences":
		return populateInfoSchemaSequencesFromSnap(col, snap)
	case "information_schema.schemata":
		return populateInfoSchemaSchemata(col, snap)
	default:
		return nil
	}
}

// pgCatalogFuncProvider implements query.CatalogFuncProvider over an immutable
// pgCatalogSnapshot so pg_get_indexdef, pg_get_constraintdef,
// pg_get_serial_sequence, current_database, current_user, and current_schema
// resolve against live database/cluster catalog metadata.
type pgCatalogFuncProvider struct {
	snap   *pgCatalogSnapshot
	dbName string
	user   string
}

func newPGCatalogFuncProvider(snap *pgCatalogSnapshot, dbName, user string) query.CatalogFuncProvider {
	return &pgCatalogFuncProvider{snap: snap, dbName: dbName, user: user}
}

func (p *pgCatalogFuncProvider) CurrentDatabase() string {
	if p.dbName != "" {
		return p.dbName
	}
	return "vibedb"
}

func (p *pgCatalogFuncProvider) CurrentUser() string {
	if p.user != "" {
		return p.user
	}
	return "postgres"
}

func (p *pgCatalogFuncProvider) CurrentSchema() string {
	return "public"
}

func (p *pgCatalogFuncProvider) SerialSequence(table, column string) (string, bool) {
	if p == nil || p.snap == nil {
		return "", false
	}
	t := p.snap.tableByName(table)
	if t == nil {
		for i := range p.snap.tables {
			if strings.EqualFold(p.snap.tables[i].name, table) {
				t = &p.snap.tables[i]
				break
			}
		}
	}
	if t == nil {
		return "", false
	}
	for _, c := range t.cols {
		if strings.EqualFold(c.name, column) && c.identitySequence != "" {
			return c.identitySequence, true
		}
	}
	return "", false
}

func (p *pgCatalogFuncProvider) IndexDef(indexOID int64, columnNo int) (string, bool) {
	if p == nil || p.snap == nil {
		return "", false
	}
	for i := range p.snap.tables {
		t := &p.snap.tables[i]
		if t.pkIdxOID == indexOID {
			pkPtrs := t.meta.primaryKeyPointers()
			if columnNo > 0 {
				if columnNo > len(pkPtrs) {
					return "", false
				}
				return columnNameFromPointer(pkPtrs[columnNo-1]), true
			}
			cols := make([]string, len(pkPtrs))
			for k, ptr := range pkPtrs {
				cols[k] = columnNameFromPointer(ptr)
			}
			return fmt.Sprintf("CREATE UNIQUE INDEX %s_pkey ON public.%s USING btree (%s)", t.name, t.name, strings.Join(cols, ", ")), true
		}
		for j, oid := range t.idxOIDs {
			if oid != indexOID {
				continue
			}
			idx := t.meta.Indexes[j]
			if columnNo > 0 {
				if columnNo > len(idx.Paths) {
					return "", false
				}
				return columnNameFromPointer(idx.Paths[columnNo-1]), true
			}
			cols := make([]string, len(idx.Paths))
			for k, ptr := range idx.Paths {
				cols[k] = columnNameFromPointer(ptr)
			}
			prefix := "CREATE INDEX"
			if idx.Unique {
				prefix = "CREATE UNIQUE INDEX"
			}
			method := "btree"
			if idx.Method != "" {
				method = idx.Method
			}
			return fmt.Sprintf("%s %s ON public.%s USING %s (%s)", prefix, idx.Name, t.name, method, strings.Join(cols, ", ")), true
		}
	}
	return "", false
}

func (p *pgCatalogFuncProvider) ConstraintDef(conOID int64) (string, bool) {
	if p == nil || p.snap == nil {
		return "", false
	}
	for i := range p.snap.tables {
		t := &p.snap.tables[i]
		if t.pkIdxOID != 0 {
			if p.snap.oids.oidFor("con:"+t.name+":"+t.name+"_pkey") == conOID {
				pkPtrs := t.meta.primaryKeyPointers()
				cols := make([]string, len(pkPtrs))
				for k, ptr := range pkPtrs {
					cols[k] = columnNameFromPointer(ptr)
				}
				return fmt.Sprintf("PRIMARY KEY (%s)", strings.Join(cols, ", ")), true
			}
		}
		for _, idx := range t.meta.Indexes {
			if !idx.Unique {
				continue
			}
			if p.snap.oids.oidFor("con:"+t.name+":u:"+idx.Name) == conOID {
				cols := make([]string, len(idx.Paths))
				for k, ptr := range idx.Paths {
					cols[k] = columnNameFromPointer(ptr)
				}
				return fmt.Sprintf("UNIQUE (%s)", strings.Join(cols, ", ")), true
			}
		}
		for _, fk := range t.meta.ForeignKeys {
			if p.snap.oids.oidFor("con:"+t.name+":f:"+fk.Name) == conOID {
				cols := make([]string, len(fk.Columns))
				for k, ptr := range fk.Columns {
					cols[k] = columnNameFromPointer(ptr)
				}
				refPtrs := fk.RefColumns
				if len(refPtrs) == 0 {
					if refTbl := p.snap.tableByName(fk.RefTable); refTbl != nil {
						refPtrs = refTbl.meta.primaryKeyPointers()
					}
				}
				refCols := make([]string, len(refPtrs))
				for k, ptr := range refPtrs {
					refCols[k] = columnNameFromPointer(ptr)
				}
				var b strings.Builder
				fmt.Fprintf(&b, "FOREIGN KEY (%s) REFERENCES %s(%s)", strings.Join(cols, ", "), fk.RefTable, strings.Join(refCols, ", "))
				if upd := pgFKActionSQLName(fk.OnUpdate); upd != "NO ACTION" {
					b.WriteString(" ON UPDATE ")
					b.WriteString(upd)
				}
				if del := pgFKActionSQLName(fk.OnDelete); del != "NO ACTION" {
					b.WriteString(" ON DELETE ")
					b.WriteString(del)
				}
				return b.String(), true
			}
		}
		for j, expr := range t.meta.Checks {
			conName := t.checkConstraintNameAt(j)
			if p.snap.oids.oidFor("con:"+t.name+":c:"+conName) == conOID {
				return fmt.Sprintf("CHECK (%s)", expr), true
			}
		}
	}
	return "", false
}

// isVirtualCatalogTextColumn reports whether col is a text/name column on one
// of the built-in pg_catalog or information_schema virtual tables. Declaring
// OutputSQLText for these columns lets pgwire advertise OID 25 (text) and emit
// unquoted strings rather than JSON-quoted strings ("\"public\"").
func isVirtualCatalogTextColumn(col string) bool {
	switch strings.ToLower(col) {
	case "nspname",
		"typname", "typtype", "typcategory", "typdelim",
		"relname", "relkind", "relpersistence", "relreplident",
		"attname", "attidentity", "attgenerated",
		"indkey",
		"conname", "contype", "confupdtype", "confdeltype", "confmatchtype",
		"adsrc", "adbin",
		"schemaname", "sequencename", "sequenceowner", "data_type",
		"matviewname", "matviewowner", "tablespace", "definition",
		"tablename", "tableowner",
		"viewname", "viewowner",
		"indexname", "indexdef",
		"rolname", "rolpassword", "rolvaliduntil",
		"description",
		"amname", "amhandler", "amtype",
		"enumlabel",
		"datname", "datcollate", "datctype",
		"table_catalog", "table_schema", "table_name", "table_type",
		"self_referencing_column_name", "reference_generation",
		"user_defined_type_catalog", "user_defined_type_schema", "user_defined_type_name",
		"is_insertable_into", "is_typed", "commit_action",
		"column_name", "column_default", "is_nullable",
		"udt_catalog", "udt_schema", "udt_name",
		"is_self_referencing", "is_identity", "identity_generation",
		"identity_start", "identity_increment", "identity_maximum", "identity_minimum", "identity_cycle",
		"is_generated", "generation_expression", "is_updatable",
		"view_definition", "check_option",
		"is_trigger_updatable", "is_trigger_deletable", "is_trigger_insertable_into",
		"constraint_catalog", "constraint_schema", "constraint_name", "constraint_type",
		"is_deferrable", "initially_deferred", "enforced",
		"unique_constraint_catalog", "unique_constraint_schema", "unique_constraint_name",
		"match_option", "update_rule", "delete_rule",
		"sequence_catalog", "sequence_schema", "sequence_name", "cycle_option",
		"catalog_name", "schema_name", "schema_owner",
		"default_character_set_catalog", "default_character_set_schema", "default_character_set_name",
		"sql_path",
		"extname", "extversion", "name", "default_version", "installed_version", "comment":
		return true
	default:
		return false
	}
}

func isVirtualCatalogBoolColumn(col string) bool {
	switch strings.ToLower(col) {
	case "rolsuper", "rolinherit", "rolcreaterole", "rolcreatedb",
		"rolcanlogin", "rolreplication", "rolbypassrls",
		"admin_option", "inherit_option", "set_option",
		"extrelocatable":
		return true
	default:
		return false
	}
}

func isVirtualCatalogInt8Column(col string, isRoleTable bool) bool {
	switch strings.ToLower(col) {
	case "rolconnlimit", "roleid", "member", "grantor", "extowner", "extnamespace":
		return true
	case "oid":
		return isRoleTable
	default:
		return false
	}
}

func selectTargetsRoleCatalog(tree *sqlast.SelectStmt) bool {
	if tree == nil {
		return false
	}
	for i := range tree.From {
		if tree.From[i].Kind == sqlast.RelationTable {
			c := canonicalVirtualCatalogTable(tree.From[i].Name)
			if c == "pg_roles" || c == "pg_auth_members" || c == "pg_extension" {
				return true
			}
		}
	}
	return false
}

func (s *stmt) applyVirtualCatalogOutputSchema(cols []query.OutputColumn) {
	if s == nil || !s.virtualCatalog {
		return
	}
	var tree *sqlast.SelectStmt
	if s.tree != nil {
		tree = s.tree.Select
	}
	isRoleTable := selectTargetsRoleCatalog(tree)
	for i := range cols {
		if cols[i].Representation != 0 || cols[i].Reduction != query.ReductionNone {
			continue
		}
		name := cols[i].Header
		if tree != nil && i < len(tree.Columns) {
			if path := tree.Columns[i].Path; path != nil && len(path.Segments) > 0 {
				if seg := path.Segments[len(path.Segments)-1]; !seg.IsIndex {
					name = seg.Key
				}
			}
		}
		switch {
		case isVirtualCatalogTextColumn(name):
			cols[i].Representation = query.OutputSQLText
		case isVirtualCatalogBoolColumn(name):
			cols[i].Representation = query.OutputSQLBool
		case isVirtualCatalogInt8Column(name, isRoleTable):
			cols[i].Reduction = query.ReductionWindowInteger
		}
	}
}
