package driver

import (
	"slices"
	"strings"

	ext "github.com/thesyncim/vibedb-ext"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibekit/bytemap"
)

const (
	pgNamespaceCatalogOID int64 = 11
	pgNamespacePublicOID  int64 = 2200
	pgNamespaceInfoOID    int64 = 13000
	pgSuperuserOID        int64 = 10
)

var virtualInfoSchemaTables = [...]string{
	"information_schema.tables",
	"information_schema.columns",
	"information_schema.views",
	"information_schema.table_constraints",
	"information_schema.key_column_usage",
	"information_schema.referential_constraints",
	"information_schema.constraint_column_usage",
	"information_schema.sequences",
	"information_schema.schemata",
}

var virtualPGCatalogTables = [...]string{
	"pg_namespace", "pg_type", "pg_class", "pg_attribute", "pg_index",
	"pg_constraint", "pg_attrdef", "pg_sequences", "pg_matviews", "pg_tables",
	"pg_views", "pg_indexes", "pg_roles", "pg_auth_members", "pg_description",
	"pg_am", "pg_enum", "pg_database", "pg_extension", "pg_available_extensions",
}

// canonicalVirtualCatalogTable maps a qualified (pg_catalog.<name> or
// information_schema.<name>) or unqualified pg_catalog (<name>) SQL relation
// name to its canonical virtual catalog table name, or "" if it is not a
// built-in virtual catalog table.
func canonicalVirtualCatalogTable(name string) string {
	if len(name) < 5 {
		return ""
	}
	c0 := lowerASCIIByte(name[0])
	if c0 != 'p' && c0 != 'i' {
		return ""
	}
	if c0 == 'i' {
		if !hasPrefixFoldASCII(name, "information_schema.") {
			return ""
		}
		suffix := name[len("information_schema."):]
		for _, canon := range virtualInfoSchemaTables {
			if eqFoldASCII(suffix, canon[len("information_schema."):]) {
				return canon
			}
		}
		return ""
	}
	rest := name
	if hasPrefixFoldASCII(name, "pg_catalog.") {
		rest = name[len("pg_catalog."):]
		if eqFoldASCII(rest, "information_schema_sequences") {
			return "information_schema.sequences"
		}
	}
	if !hasPrefixFoldASCII(rest, "pg_") {
		return ""
	}
	suffix := rest[3:]
	for _, canon := range virtualPGCatalogTables {
		if eqFoldASCII(suffix, canon[3:]) {
			return canon
		}
	}
	return ""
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

type pgCatalogOIDAllocator struct {
	used map[int64]string
}

func newPGCatalogOIDAllocator() *pgCatalogOIDAllocator {
	return &pgCatalogOIDAllocator{used: make(map[int64]string)}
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
	if a.used == nil {
		a.used = make(map[int64]string)
	}
	h := uint32(fnvOffset32)
	for i := range len(key) {
		h ^= uint32(key[i])
		h *= fnvPrime32
	}
	oid := int64(minOID) + int64(h)%int64(span)
	for {
		existing, taken := a.used[oid]
		if !taken {
			a.used[oid] = key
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
	typmod           int64 // as pg_attribute.atttypmod (-1 when unset)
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

func sortAndAssignPropertyGraphOIDs(rows []pgPropertyGraphRow, oids *pgCatalogOIDAllocator) []pgPropertyGraphRow {
	slices.SortFunc(rows, func(a, b pgPropertyGraphRow) int { return strings.Compare(a.name, b.name) })
	for i := range rows {
		rows[i].oid = oids.oidFor("propgraph:" + rows[i].name)
	}
	return rows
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
	return sortAndAssignPropertyGraphOIDs(rows, oids)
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

	tableNames := sortedNameTableKeys(d.tables)

	snap.tables = make([]pgCatalogTableSnap, 0, len(tableNames))
	var pkSet bytemap.Set
	var seenPtr bytemap.Set
	for _, name := range tableNames {
		t := d.tables.get(name)
		if t == nil || t.meta == nil {
			continue
		}
		pkPtrs := t.meta.primaryKeyPointers()
		var rowCount uint64
		if t.meta.Stats != nil {
			rowCount = t.meta.Stats.RowCount
		}
		cols, colByPtr := buildPGCatalogSchemaCols(t.meta, pkPtrs, &pkSet, &seenPtr, nil)
		snap.tables = append(snap.tables, buildPGCatalogTableSnap(
			snap.oids, name, t.meta, rowCount, cols, colByPtr, &seenPtr, pkPtrs,
		))
	}
	snap.indexTables()

	viewNames := sortedNameTableKeys(d.catalog.Views)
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

	seqNames := sortedNameTableKeys(d.catalog.Sequences)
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

func (s *pgCatalogSnapshot) indexTables() {
	for i := range s.tables {
		s.tableIdx.PutString(s.tables[i].name, uint32(i))
	}
}

func buildPGCatalogTableSnap(
	oids *pgCatalogOIDAllocator,
	name string,
	meta *tableMeta,
	rowCount uint64,
	cols []pgCatalogColSnap,
	colByPtr *bytemap.Table[int64],
	seenPtr *bytemap.Set,
	pkPtrs []string,
) pgCatalogTableSnap {
	tblOID := oids.oidFor("rel:" + name)
	// Ensure every primary key path appears even for schema-free tables.
	cols = appendPGCatalogJSONBCols(cols, colByPtr, seenPtr, pkPtrs, true)
	// Ensure every indexed path appears so pg_index.indkey resolves cleanly.
	for _, idx := range meta.Indexes {
		cols = appendPGCatalogJSONBCols(cols, colByPtr, seenPtr, idx.Paths, false)
	}
	var pkIdxOID int64
	if !meta.isMaterializedView() && len(pkPtrs) > 0 {
		pkIdxOID = oids.oidFor("idx:" + name + ":" + name + "_pkey")
	}
	idxOIDs := make([]int64, len(meta.Indexes))
	for i, idx := range meta.Indexes {
		idxOIDs[i] = oids.oidFor("idx:" + name + ":" + idx.Name)
	}
	return pgCatalogTableSnap{
		name:     name,
		oid:      tblOID,
		meta:     meta,
		rowCount: rowCount,
		cols:     cols,
		colByPtr: colByPtr,
		pkIdxOID: pkIdxOID,
		idxOIDs:  idxOIDs,
	}
}

func sortedNameTableKeys[T any](nt *nameTable[T]) []string {
	if nt == nil || nt.len() == 0 {
		return nil
	}
	names := make([]string, 0, nt.len())
	for name := range nt.all {
		names = append(names, name)
	}
	slices.Sort(names)
	return names
}

func columnNameFromPointer(ptr string) string {
	trimmed := strings.TrimPrefix(ptr, "/")
	if !strings.Contains(trimmed, "~") {
		return trimmed
	}
	return strings.ReplaceAll(strings.ReplaceAll(trimmed, "~1", "/"), "~0", "~")
}

func columnNamesFromPointers(ptrs []string) []string {
	cols := make([]string, len(ptrs))
	for i, ptr := range ptrs {
		cols[i] = columnNameFromPointer(ptr)
	}
	return cols
}

func formatPGIndexDef(tableName, indexName string, unique bool, method string, ptrs []string) string {
	prefix := "CREATE INDEX"
	if unique {
		prefix = "CREATE UNIQUE INDEX"
	}
	using := ""
	if method != "" {
		using = " USING " + method
	}
	return prefix + " " + indexName + " ON public." + tableName + using + " (" + strings.Join(columnNamesFromPointers(ptrs), ", ") + ")"
}

func appendPGCatalogJSONBCol(
	cols []pgCatalogColSnap,
	colByPtr *bytemap.Table[int64],
	seenPtr *bytemap.Set,
	name, ptr string,
	notNull bool,
) []pgCatalogColSnap {
	if !seenPtr.AddString(ptr) {
		return cols
	}
	attnum := int64(len(cols) + 1)
	cols = append(cols, pgCatalogColSnap{
		attnum:  attnum,
		name:    name,
		pointer: ptr,
		pgType:  pgBuiltinTypes[18], // jsonb
		typmod:  -1,
		notNull: notNull,
	})
	colByPtr.PutString(ptr, attnum)
	return cols
}

func appendPGCatalogJSONBCols(
	cols []pgCatalogColSnap,
	colByPtr *bytemap.Table[int64],
	seenPtr *bytemap.Set,
	paths []string,
	notNull bool,
) []pgCatalogColSnap {
	for _, ptr := range paths {
		cols = appendPGCatalogJSONBCol(cols, colByPtr, seenPtr, columnNameFromPointer(ptr), ptr, notNull)
	}
	return cols
}

func buildPGCatalogSchemaCols(
	meta *tableMeta,
	pkPtrs []string,
	pkSet, seenPtr *bytemap.Set,
	serialSet *bytemap.Set,
) ([]pgCatalogColSnap, *bytemap.Table[int64]) {
	pkSet.Reset()
	pkSet.Reserve(len(pkPtrs))
	for _, p := range pkPtrs {
		pkSet.AddString(p)
	}
	colHint := len(pkPtrs)
	if meta.Schema != nil {
		colHint += len(meta.Schema.Fields)
	}
	cols := make([]pgCatalogColSnap, 0, colHint)
	colByPtr := bytemap.NewTable[int64](colHint)
	seenPtr.Reset()
	seenPtr.Reserve(colHint)
	isMatView := meta.isMaterializedView()
	if meta.Schema != nil {
		for _, f := range meta.Schema.Fields {
			if isMatView && f.Path == matViewPrimaryKey {
				continue
			}
			isSerial := (serialSet != nil && serialSet.HasString(f.Path)) || (f.Identity == "" && f.IdentitySequence != "")
			defaultSQL := f.DefaultSQL
			if serialSet != nil && defaultSQL == "" && isSerial && f.IdentitySequence != "" {
				defaultSQL = "nextval('" + escapeSQLSingleQuote(f.IdentitySequence) + "')"
			}
			cols = appendPGCatalogSchemaField(cols, colByPtr, seenPtr, f, pkSet.HasString(f.Path), isSerial, defaultSQL)
		}
	}
	if isMatView && len(cols) == 0 {
		for _, outName := range meta.MaterializedView.Outputs {
			cols = appendPGCatalogJSONBCol(cols, colByPtr, seenPtr, outName, string(appendUpdateColumnPointer(nil, outName)), false)
		}
	}
	return cols, colByPtr
}

func appendPGCatalogSchemaField(
	cols []pgCatalogColSnap,
	colByPtr *bytemap.Table[int64],
	seenPtr *bytemap.Set,
	f schemaFieldMeta,
	isPK, isSerial bool,
	defaultSQL string,
) []pgCatalogColSnap {
	if !seenPtr.AddString(f.Path) {
		return cols
	}
	attnum := int64(len(cols) + 1)
	cols = append(cols, pgCatalogColSnap{
		attnum:           attnum,
		name:             columnNameFromPointer(f.Path),
		pointer:          f.Path,
		pgType:           pgTypeForSchemaField(f),
		typmod:           typeModifier(f.SQLType),
		notNull:          f.Required || isPK,
		defaultSQL:       defaultSQL,
		identity:         f.Identity,
		identitySequence: f.IdentitySequence,
		serial:           isSerial,
		generatedExpr:    f.GeneratedExpr,
	})
	colByPtr.PutString(f.Path, attnum)
	return cols
}
