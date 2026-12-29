package driver

import (
	"slices"
	"strings"

	"github.com/thesyncim/vibedb/ext"
	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/store"
)

const (
	pgNamespaceCatalogOID int64 = 11
	pgNamespacePublicOID  int64 = 2200
	pgNamespaceInfoOID    int64 = 13000
	pgSuperuserOID        int64 = 10
)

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
		rest := name[len("information_schema."):]
		switch {
		case eqFoldASCII(rest, "tables"):
			return "information_schema.tables"
		case eqFoldASCII(rest, "columns"):
			return "information_schema.columns"
		case eqFoldASCII(rest, "views"):
			return "information_schema.views"
		case eqFoldASCII(rest, "table_constraints"):
			return "information_schema.table_constraints"
		case eqFoldASCII(rest, "key_column_usage"):
			return "information_schema.key_column_usage"
		case eqFoldASCII(rest, "referential_constraints"):
			return "information_schema.referential_constraints"
		case eqFoldASCII(rest, "constraint_column_usage"):
			return "information_schema.constraint_column_usage"
		case eqFoldASCII(rest, "sequences"):
			return "information_schema.sequences"
		case eqFoldASCII(rest, "schemata"):
			return "information_schema.schemata"
		default:
			return ""
		}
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
	case eqFoldASCII(tail, "namespace"):
		return "pg_namespace"
	case eqFoldASCII(tail, "type"):
		return "pg_type"
	case eqFoldASCII(tail, "class"):
		return "pg_class"
	case eqFoldASCII(tail, "attribute"):
		return "pg_attribute"
	case eqFoldASCII(tail, "index"):
		return "pg_index"
	case eqFoldASCII(tail, "constraint"):
		return "pg_constraint"
	case eqFoldASCII(tail, "attrdef"):
		return "pg_attrdef"
	case eqFoldASCII(tail, "sequences"):
		return "pg_sequences"
	case eqFoldASCII(tail, "matviews"):
		return "pg_matviews"
	case eqFoldASCII(tail, "tables"):
		return "pg_tables"
	case eqFoldASCII(tail, "views"):
		return "pg_views"
	case eqFoldASCII(tail, "indexes"):
		return "pg_indexes"
	case eqFoldASCII(tail, "roles"):
		return "pg_roles"
	case eqFoldASCII(tail, "auth_members"):
		return "pg_auth_members"
	case eqFoldASCII(tail, "description"):
		return "pg_description"
	case eqFoldASCII(tail, "am"):
		return "pg_am"
	case eqFoldASCII(tail, "enum"):
		return "pg_enum"
	case eqFoldASCII(tail, "database"):
		return "pg_database"
	case eqFoldASCII(tail, "extension"):
		return "pg_extension"
	case eqFoldASCII(tail, "available_extensions"):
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
				cols = appendPGCatalogSchemaField(cols, colByPtr, &seenPtr, f, pkSet.HasString(f.Path), f.Identity == "" && f.IdentitySequence != "", f.DefaultSQL)
			}
		}
		// Ensure every primary key path appears even for schema-free tables.
		cols = appendPGCatalogJSONBCols(cols, colByPtr, &seenPtr, pkPtrs, true)
		// Ensure every indexed path appears so pg_index.indkey resolves cleanly.
		for _, idx := range t.meta.Indexes {
			cols = appendPGCatalogJSONBCols(cols, colByPtr, &seenPtr, idx.Paths, false)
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

func appendPGCatalogJSONBCols(
	cols []pgCatalogColSnap,
	colByPtr *bytemap.Table[int64],
	seenPtr *bytemap.Set,
	paths []string,
	notNull bool,
) []pgCatalogColSnap {
	for _, ptr := range paths {
		if !seenPtr.AddString(ptr) {
			continue
		}
		attnum := int64(len(cols) + 1)
		cols = append(cols, pgCatalogColSnap{
			attnum:  attnum,
			name:    columnNameFromPointer(ptr),
			pointer: ptr,
			pgType:  pgBuiltinTypes[18], // jsonb
			notNull: notNull,
		})
		colByPtr.PutString(ptr, attnum)
	}
	return cols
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
