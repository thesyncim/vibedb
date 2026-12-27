package driver

import (
	"context"
	"fmt"
	"slices"
	"strconv"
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
		tableIdx: bytemap.NewTable[uint32](len(d.tables)),
	}

	tableNames := make([]string, 0, len(d.tables))
	for name := range d.tables {
		tableNames = append(tableNames, name)
	}
	slices.Sort(tableNames)

	snap.tables = make([]pgCatalogTableSnap, 0, len(tableNames))
	var pkSet bytemap.Set
	var seenPtr bytemap.Set
	for _, name := range tableNames {
		t := d.tables[name]
		if t == nil || t.meta == nil {
			continue
		}
		tblOID := snap.oids.oidFor("rel:" + name)
		pkPtrs := tablePrimaryKeyPointers(t.meta)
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

	viewNames := make([]string, 0, len(d.catalog.Views))
	for name := range d.catalog.Views {
		viewNames = append(viewNames, name)
	}
	slices.Sort(viewNames)
	snap.views = make([]pgCatalogViewSnap, 0, len(viewNames))
	for _, name := range viewNames {
		vm := d.catalog.Views[name]
		if vm == nil {
			continue
		}
		snap.views = append(snap.views, pgCatalogViewSnap{
			name: name,
			oid:  snap.oids.oidFor("view:" + name),
			meta: vm,
		})
	}

	if len(d.catalog.PropertyGraphs) != 0 {
		pgNames := make([]string, 0, len(d.catalog.PropertyGraphs))
		for name := range d.catalog.PropertyGraphs {
			pgNames = append(pgNames, name)
		}
		slices.Sort(pgNames)
		snap.propertyGraphs = make([]pgPropertyGraphRow, 0, len(pgNames))
		for _, name := range pgNames {
			if d.catalog.PropertyGraphs[name] == nil {
				continue
			}
			snap.propertyGraphs = append(snap.propertyGraphs, pgPropertyGraphRow{
				name: name,
				oid:  snap.oids.oidFor("propgraph:" + name),
			})
		}
	}

	seqNames := make([]string, 0, len(d.catalog.Sequences))
	for name := range d.catalog.Sequences {
		seqNames = append(seqNames, name)
	}
	slices.Sort(seqNames)
	snap.sequences = make([]pgCatalogSeqSnap, 0, len(seqNames))
	seqSnap := d.seqSnap.Load()
	for _, name := range seqNames {
		sm := d.catalog.Sequences[name]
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
				s.conn.db.tables[dep.name] == nil)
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
			t, ok := s.conn.db.tables[dep.name]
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
				state, ok := s.conn.tx.tables[dep.name]
				if !ok {
					return nil, missingTableDependency(dep.name, dep.pos, true)
				}
				col, err := virtualDB.CreateTable(dep.name, store.Options{})
				if err != nil {
					return nil, err
				}
				if state.snapshot != nil {
					if err := rangeTableSnapshotRaw(state.incarnation, state.snapshot, state.limits.MaxKeyBytes, func(key, doc []byte) error {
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
				rangeErr := rangeTableSnapshotRaw(ps.table, ps.snap, ps.maxKeyBytes, func(key, doc []byte) error {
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

func putCatalogRow(col *store.Table, seq int, doc []byte) error {
	_, err := col.Put(strconv.Itoa(seq), doc)
	return err
}

type pgJSONBuilder struct {
	buf []byte
}

func newPGJSONBuilder(buf []byte) pgJSONBuilder {
	return pgJSONBuilder{buf: buf[:0]}
}

func (b pgJSONBuilder) RawUnchecked(s string) pgJSONBuilder {
	b.buf = append(b.buf, s...)
	return b
}

func (b pgJSONBuilder) RawByteUnchecked(c byte) pgJSONBuilder {
	b.buf = append(b.buf, c)
	return b
}

func (b pgJSONBuilder) Int(v int64) pgJSONBuilder {
	b.buf = strconv.AppendInt(b.buf, v, 10)
	return b
}

func (b pgJSONBuilder) Float64(v float64) pgJSONBuilder {
	b.buf = strconv.AppendFloat(b.buf, v, 'g', -1, 64)
	return b
}

func (b pgJSONBuilder) Bool(v bool) pgJSONBuilder {
	b.buf = strconv.AppendBool(b.buf, v)
	return b
}

func (b pgJSONBuilder) String(s string) pgJSONBuilder {
	b.buf = append(b.buf, '"')
	for i := 0; i < len(s); i++ {
		c := s[i]
		switch c {
		case '"':
			b.buf = append(b.buf, '\\', '"')
		case '\\':
			b.buf = append(b.buf, '\\', '\\')
		case '\b':
			b.buf = append(b.buf, '\\', 'b')
		case '\f':
			b.buf = append(b.buf, '\\', 'f')
		case '\n':
			b.buf = append(b.buf, '\\', 'n')
		case '\r':
			b.buf = append(b.buf, '\\', 'r')
		case '\t':
			b.buf = append(b.buf, '\\', 't')
		default:
			if c < 0x20 {
				const hex = "0123456789abcdef"
				b.buf = append(b.buf, '\\', 'u', '0', '0', hex[c>>4], hex[c&0x0f])
			} else {
				b.buf = append(b.buf, c)
			}
		}
	}
	b.buf = append(b.buf, '"')
	return b
}

func (b pgJSONBuilder) Bytes() []byte {
	return b.buf
}

func populatePGNamespace(col *store.Table) error {
	rows := []struct {
		oid  int64
		name string
	}{
		{pgNamespaceCatalogOID, "pg_catalog"},
		{pgNamespacePublicOID, "public"},
		{pgNamespaceInfoOID, "information_schema"},
	}
	var buf []byte
	for i, r := range rows {
		w := newPGJSONBuilder(buf[:0])
		w = w.RawUnchecked(`{"oid":`).Int(r.oid).
			RawUnchecked(`,"nspname":`).String(r.name).
			RawUnchecked(`,"nspowner":`).Int(pgSuperuserOID).
			RawUnchecked(`,"nspacl":null}`)
		buf = w.Bytes()
		if err := putCatalogRow(col, i+1, buf); err != nil {
			return err
		}
	}
	return nil
}

func populatePGType(col *store.Table) error {
	var buf []byte
	for i, t := range pgBuiltinTypes {
		w := newPGJSONBuilder(buf[:0])
		w = w.RawUnchecked(`{"oid":`).Int(t.oid).
			RawUnchecked(`,"typname":`).String(t.name).
			RawUnchecked(`,"typnamespace":`).Int(pgNamespaceCatalogOID).
			RawUnchecked(`,"typowner":`).Int(pgSuperuserOID).
			RawUnchecked(`,"typlen":`).Int(t.typlen).
			RawUnchecked(`,"typbyval":`).Bool(t.typbyval).
			RawUnchecked(`,"typtype":`).String(t.typtype).
			RawUnchecked(`,"typcategory":`).String(t.typcategory).
			RawUnchecked(`,"typisdefined":true,"typdelim":",","typrelid":0,"typelem":0,"typarray":`).Int(t.typarray).
			RawUnchecked(`,"typbasetype":0,"typtypmod":-1}`)
		buf = w.Bytes()
		if err := putCatalogRow(col, i+1, buf); err != nil {
			return err
		}
	}
	return nil
}

func populatePGClass(col *store.Table, snap *pgCatalogSnapshot) error {
	var buf []byte
	seq := 0
	emit := func(oid int64, relname, relkind string, relhasindex, relispopulated bool, relnatts, relchecks int, reltuples float64) error {
		seq++
		var relam int64
		switch relkind {
		case "r", "m":
			relam = 2 // heap
		case "i":
			relam = 403 // btree
		}
		w := newPGJSONBuilder(buf[:0])
		w = w.RawUnchecked(`{"oid":`).Int(oid).
			RawUnchecked(`,"relname":`).String(relname).
			RawUnchecked(`,"relnamespace":`).Int(pgNamespacePublicOID).
			RawUnchecked(`,"reltype":0,"relowner":`).Int(pgSuperuserOID).
			RawUnchecked(`,"relam":`).Int(relam).
			RawUnchecked(`,"relfilenode":`).Int(oid).
			RawUnchecked(`,"reltablespace":0,"relpages":0,"reltuples":`).Float64(reltuples).
			RawUnchecked(`,"relallvisible":0,"reltoastrelid":0,"relhasindex":`).Bool(relhasindex).
			RawUnchecked(`,"relisshared":false,"relpersistence":"p","relkind":`).String(relkind).
			RawUnchecked(`,"relnatts":`).Int(int64(relnatts)).
			RawUnchecked(`,"relchecks":`).Int(int64(relchecks)).
			RawUnchecked(`,"relhasrules":false,"relhastriggers":false,"relhassubclass":false,"relrowsecurity":false,"relforcerowsecurity":false,"relispopulated":`).Bool(relispopulated).
			RawUnchecked(`,"relreplident":"d","relispartition":false}`)
		buf = w.Bytes()
		return putCatalogRow(col, seq, buf)
	}

	for i := range snap.tables {
		t := &snap.tables[i]
		relkind := "r"
		populated := true
		if t.meta.isMaterializedView() {
			relkind = "m"
			populated = t.meta.MaterializedView.Populated
		}
		hasIdx := t.pkIdxOID != 0 || len(t.meta.Indexes) > 0
		if err := emit(t.oid, t.name, relkind, hasIdx, populated, len(t.cols), len(t.meta.Checks), float64(t.rowCount)); err != nil {
			return err
		}
		if t.pkIdxOID != 0 {
			pkLen := len(tablePrimaryKeyPointers(t.meta))
			if err := emit(t.pkIdxOID, t.name+"_pkey", "i", false, true, pkLen, 0, float64(t.rowCount)); err != nil {
				return err
			}
		}
		for j, idx := range t.meta.Indexes {
			if err := emit(t.idxOIDs[j], idx.Name, "i", false, true, len(idx.Paths), 0, float64(t.rowCount)); err != nil {
				return err
			}
		}
	}
	for i := range snap.views {
		v := &snap.views[i]
		if err := emit(v.oid, v.name, "v", false, true, len(v.meta.Outputs), 0, 0); err != nil {
			return err
		}
	}
	for i := range snap.sequences {
		s := &snap.sequences[i]
		if err := emit(s.oid, s.name, "S", false, true, 3, 0, 1); err != nil {
			return err
		}
	}
	for i := range snap.propertyGraphs {
		pg := &snap.propertyGraphs[i]
		if err := emit(pg.oid, pg.name, "g", false, true, 0, 0, 0); err != nil {
			return err
		}
	}
	return nil
}

func populatePGAttribute(col *store.Table, snap *pgCatalogSnapshot) error {
	var buf []byte
	seq := 0
	for i := range snap.tables {
		t := &snap.tables[i]
		for _, c := range t.cols {
			seq++
			attIdent := ""
			switch {
			case sota5EqFoldASCII(c.identity, "ALWAYS"):
				attIdent = "a"
			case sota5EqFoldASCII(c.identity, "BY DEFAULT") || sota5EqFoldASCII(c.identity, "BY_DEFAULT"):
				attIdent = "d"
			}
			attGen := ""
			if c.generatedExpr != "" {
				attGen = "s"
			}
			hasDef := c.defaultSQL != "" || c.generatedExpr != ""
			w := newPGJSONBuilder(buf[:0])
			w = w.RawUnchecked(`{"attrelid":`).Int(t.oid).
				RawUnchecked(`,"attname":`).String(c.name).
				RawUnchecked(`,"atttypid":`).Int(c.pgType.oid).
				RawUnchecked(`,"attlen":`).Int(c.pgType.typlen).
				RawUnchecked(`,"attnum":`).Int(c.attnum).
				RawUnchecked(`,"attndims":0,"atttypmod":`).Int(c.atttypmod()).
				RawUnchecked(`,"attbyval":`).Bool(c.pgType.typbyval).
				RawUnchecked(`,"attnotnull":`).Bool(c.notNull).
				RawUnchecked(`,"atthasdef":`).Bool(hasDef).
				RawUnchecked(`,"atthasmissing":false,"attidentity":`).String(attIdent).
				RawUnchecked(`,"attgenerated":`).String(attGen).
				RawUnchecked(`,"attisdropped":false,"attislocal":true,"attinhcount":0,"attcollation":0}`)
			buf = w.Bytes()
			if err := putCatalogRow(col, seq, buf); err != nil {
				return err
			}
		}
	}
	for i := range snap.views {
		v := &snap.views[i]
		textType := pgBuiltinTypes[6] // text
		for j, outName := range v.meta.Outputs {
			seq++
			w := newPGJSONBuilder(buf[:0])
			w = w.RawUnchecked(`{"attrelid":`).Int(v.oid).
				RawUnchecked(`,"attname":`).String(outName).
				RawUnchecked(`,"atttypid":`).Int(textType.oid).
				RawUnchecked(`,"attlen":`).Int(textType.typlen).
				RawUnchecked(`,"attnum":`).Int(int64(j + 1)).
				RawUnchecked(`,"attndims":0,"atttypmod":-1,"attbyval":`).Bool(textType.typbyval).
				RawUnchecked(`,"attnotnull":false,"atthasdef":false,"atthasmissing":false,"attidentity":"","attgenerated":"","attisdropped":false,"attislocal":true,"attinhcount":0,"attcollation":0}`)
			buf = w.Bytes()
			if err := putCatalogRow(col, seq, buf); err != nil {
				return err
			}
		}
	}
	return nil
}

func appendAttnumVector(dst []byte, colByPtr *bytemap.Table[int64], ptrs []string) []byte {
	for i, ptr := range ptrs {
		if i > 0 {
			dst = append(dst, ' ')
		}
		var attnum int64
		if colByPtr != nil {
			attnum, _ = colByPtr.GetString(ptr)
		}
		dst = strconv.AppendInt(dst, attnum, 10)
	}
	return dst
}

func populatePGIndex(col *store.Table, snap *pgCatalogSnapshot) error {
	var buf, vecBuf []byte
	seq := 0
	emit := func(idxOID, relOID int64, natts int, unique, primary bool, indkey []byte) error {
		seq++
		w := newPGJSONBuilder(buf[:0])
		w = w.RawUnchecked(`{"indexrelid":`).Int(idxOID).
			RawUnchecked(`,"indrelid":`).Int(relOID).
			RawUnchecked(`,"indnatts":`).Int(int64(natts)).
			RawUnchecked(`,"indnkeyatts":`).Int(int64(natts)).
			RawUnchecked(`,"indisunique":`).Bool(unique).
			RawUnchecked(`,"indnullsnotdistinct":false,"indisprimary":`).Bool(primary).
			RawUnchecked(`,"indisexclusion":false,"indimmediate":true,"indisclustered":false,"indisvalid":true,"indcheckxmin":false,"indisready":true,"indislive":true,"indisreplident":false,"indkey":`).String(byteview.String(indkey)).
			RawByteUnchecked('}')
		buf = w.Bytes()
		return putCatalogRow(col, seq, buf)
	}
	for i := range snap.tables {
		t := &snap.tables[i]
		if t.pkIdxOID != 0 {
			pkPtrs := tablePrimaryKeyPointers(t.meta)
			vecBuf = appendAttnumVector(vecBuf[:0], t.colByPtr, pkPtrs)
			if err := emit(t.pkIdxOID, t.oid, len(pkPtrs), true, true, vecBuf); err != nil {
				return err
			}
		}
		for j, idx := range t.meta.Indexes {
			vecBuf = appendAttnumVector(vecBuf[:0], t.colByPtr, idx.Paths)
			if err := emit(t.idxOIDs[j], t.oid, len(idx.Paths), idx.Unique, false, vecBuf); err != nil {
				return err
			}
		}
	}
	return nil
}

func pgFKActionCode(action string) string {
	trimmed := strings.TrimSpace(action)
	switch {
	case sota5EqFoldASCII(trimmed, "RESTRICT"):
		return "r"
	case sota5EqFoldASCII(trimmed, "CASCADE"):
		return "c"
	case sota5EqFoldASCII(trimmed, "SET NULL") || sota5EqFoldASCII(trimmed, "SET_NULL"):
		return "n"
	case sota5EqFoldASCII(trimmed, "SET DEFAULT") || sota5EqFoldASCII(trimmed, "SET_DEFAULT"):
		return "d"
	default:
		return "a" // NO ACTION
	}
}

func appendInt64ArrayJSON(w pgJSONBuilder, nums []int64) pgJSONBuilder {
	if nums == nil {
		return w.RawUnchecked("null")
	}
	w = w.RawByteUnchecked('[')
	for i, n := range nums {
		if i > 0 {
			w = w.RawByteUnchecked(',')
		}
		w = w.Int(n)
	}
	return w.RawByteUnchecked(']')
}

func attnumsForPointersInto(dst []int64, colByPtr *bytemap.Table[int64], ptrs []string) []int64 {
	if cap(dst) < len(ptrs) {
		dst = make([]int64, len(ptrs))
	} else {
		dst = dst[:len(ptrs)]
	}
	for i, ptr := range ptrs {
		var attnum int64
		if colByPtr != nil {
			attnum, _ = colByPtr.GetString(ptr)
		}
		dst[i] = attnum
	}
	return dst
}

func populatePGConstraint(col *store.Table, snap *pgCatalogSnapshot) error {
	var buf []byte
	var conkeyBuf, confkeyBuf []int64
	seq := 0
	emit := func(oid int64, conname, contype string, conrelid, conindid, confrelid int64, updType, delType, matchType string, conkey, confkey []int64) error {
		seq++
		w := newPGJSONBuilder(buf[:0])
		w = w.RawUnchecked(`{"oid":`).Int(oid).
			RawUnchecked(`,"conname":`).String(conname).
			RawUnchecked(`,"connamespace":`).Int(pgNamespacePublicOID).
			RawUnchecked(`,"contype":`).String(contype).
			RawUnchecked(`,"condeferrable":false,"condeferred":false,"convalidated":true,"conrelid":`).Int(conrelid).
			RawUnchecked(`,"contypid":0,"conindid":`).Int(conindid).
			RawUnchecked(`,"conparentid":0,"confrelid":`).Int(confrelid).
			RawUnchecked(`,"confupdtype":`).String(updType).
			RawUnchecked(`,"confdeltype":`).String(delType).
			RawUnchecked(`,"confmatchtype":`).String(matchType).
			RawUnchecked(`,"conislocal":true,"coninhcount":0,"connoinherit":true,"conkey":`)
		w = appendInt64ArrayJSON(w, conkey)
		w = w.RawUnchecked(`,"confkey":`)
		w = appendInt64ArrayJSON(w, confkey)
		w = w.RawByteUnchecked('}')
		buf = w.Bytes()
		return putCatalogRow(col, seq, buf)
	}

	for i := range snap.tables {
		t := &snap.tables[i]
		if t.pkIdxOID != 0 {
			pkPtrs := tablePrimaryKeyPointers(t.meta)
			conName := t.name + "_pkey"
			conOID := snap.oids.oidFor("con:" + t.name + ":" + conName)
			conkeyBuf = attnumsForPointersInto(conkeyBuf[:0], t.colByPtr, pkPtrs)
			if err := emit(conOID, conName, "p", t.oid, t.pkIdxOID, 0, " ", " ", " ", conkeyBuf, nil); err != nil {
				return err
			}
		}
		for j, idx := range t.meta.Indexes {
			if !idx.Unique {
				continue
			}
			conOID := snap.oids.oidFor("con:" + t.name + ":u:" + idx.Name)
			conkeyBuf = attnumsForPointersInto(conkeyBuf[:0], t.colByPtr, idx.Paths)
			if err := emit(conOID, idx.Name, "u", t.oid, t.idxOIDs[j], 0, " ", " ", " ", conkeyBuf, nil); err != nil {
				return err
			}
		}
		for _, fk := range t.meta.ForeignKeys {
			var refOID int64
			var confkey []int64
			if refTbl := snap.tableByName(fk.RefTable); refTbl != nil {
				refOID = refTbl.oid
				refPtrs := fk.RefColumns
				if len(refPtrs) == 0 {
					refPtrs = tablePrimaryKeyPointers(refTbl.meta)
				}
				confkeyBuf = attnumsForPointersInto(confkeyBuf[:0], refTbl.colByPtr, refPtrs)
				confkey = confkeyBuf
			}
			conOID := snap.oids.oidFor("con:" + t.name + ":f:" + fk.Name)
			conkeyBuf = attnumsForPointersInto(conkeyBuf[:0], t.colByPtr, fk.Columns)
			if err := emit(
				conOID, fk.Name, "f", t.oid, 0, refOID,
				pgFKActionCode(fk.OnUpdate), pgFKActionCode(fk.OnDelete), "s",
				conkeyBuf, confkey,
			); err != nil {
				return err
			}
		}
		for j := range t.meta.Checks {
			conName := ""
			if j < len(t.meta.CheckNames) {
				conName = t.meta.CheckNames[j]
			}
			if conName == "" {
				conName = fmt.Sprintf("%s_check_%d", t.name, j+1)
			}
			conOID := snap.oids.oidFor("con:" + t.name + ":c:" + conName)
			if err := emit(conOID, conName, "c", t.oid, 0, 0, " ", " ", " ", nil, nil); err != nil {
				return err
			}
		}
	}
	return nil
}

func populatePGAttrdef(col *store.Table, snap *pgCatalogSnapshot) error {
	var buf []byte
	seq := 0
	for i := range snap.tables {
		t := &snap.tables[i]
		for _, c := range t.cols {
			expr := c.defaultSQL
			if expr == "" {
				expr = c.generatedExpr
			}
			if expr == "" {
				continue
			}
			seq++
			oid := snap.oids.oidFor(fmt.Sprintf("attrdef:%s:%d", t.name, c.attnum))
			w := newPGJSONBuilder(buf[:0])
			w = w.RawUnchecked(`{"oid":`).Int(oid).
				RawUnchecked(`,"adrelid":`).Int(t.oid).
				RawUnchecked(`,"adnum":`).Int(c.attnum).
				RawUnchecked(`,"adbin":`).String(expr).
				RawByteUnchecked('}')
			buf = w.Bytes()
			if err := putCatalogRow(col, seq, buf); err != nil {
				return err
			}
		}
	}
	return nil
}

func populatePGSequences(col *store.Table, snap *pgCatalogSnapshot) error {
	var buf []byte
	for i, s := range snap.sequences {
		dataType := sota5ToLowerASCIIFast(s.meta.DataType)
		if dataType == "" {
			dataType = "bigint"
		}
		w := newPGJSONBuilder(buf[:0])
		w = w.RawUnchecked(`{"schemaname":"public","sequencename":`).String(s.name).
			RawUnchecked(`,"sequenceowner":`).String(sequenceOwnerName(s.owner)).RawUnchecked(`,"data_type":`).String(dataType).
			RawUnchecked(`,"start_value":`).Int(s.meta.Start).
			RawUnchecked(`,"min_value":`).Int(s.meta.MinValue).
			RawUnchecked(`,"max_value":`).Int(s.meta.MaxValue).
			RawUnchecked(`,"increment_by":`).Int(s.meta.Increment).
			RawUnchecked(`,"cycle":`).Bool(s.meta.Cycle).
			RawUnchecked(`,"cache_size":`).Int(s.meta.Cache).
			RawUnchecked(`,"last_value":`)
		if s.hasLast {
			w = w.Int(s.lastValue)
		} else {
			w = w.RawUnchecked("null")
		}
		w = w.RawByteUnchecked('}')
		buf = w.Bytes()
		if err := putCatalogRow(col, i+1, buf); err != nil {
			return err
		}
	}
	return nil
}

func populatePGMatviews(col *store.Table, snap *pgCatalogSnapshot) error {
	var buf []byte
	seq := 0
	for i := range snap.tables {
		t := &snap.tables[i]
		if !t.meta.isMaterializedView() {
			continue
		}
		seq++
		w := newPGJSONBuilder(buf[:0])
		w = w.RawUnchecked(`{"schemaname":"public","matviewname":`).String(t.name).
			RawUnchecked(`,"matviewowner":"vibedb","tablespace":null,"hasindexes":`).Bool(len(t.meta.Indexes) > 0).
			RawUnchecked(`,"ispopulated":`).Bool(t.meta.MaterializedView.Populated).
			RawUnchecked(`,"definition":`).String(t.meta.MaterializedView.Query).
			RawByteUnchecked('}')
		buf = w.Bytes()
		if err := putCatalogRow(col, seq, buf); err != nil {
			return err
		}
	}
	return nil
}

func populatePGTables(col *store.Table, snap *pgCatalogSnapshot) error {
	var buf []byte
	seq := 0
	for i := range snap.tables {
		t := &snap.tables[i]
		if t.meta.isMaterializedView() {
			continue
		}
		seq++
		hasIdx := t.pkIdxOID != 0 || len(t.meta.Indexes) > 0
		w := newPGJSONBuilder(buf[:0])
		w = w.RawUnchecked(`{"schemaname":"public","tablename":`).String(t.name).
			RawUnchecked(`,"tableowner":"vibedb","tablespace":null,"hasindexes":`).Bool(hasIdx).
			RawUnchecked(`,"hasrules":false,"hastriggers":false,"rowsecurity":false}`)
		buf = w.Bytes()
		if err := putCatalogRow(col, seq, buf); err != nil {
			return err
		}
	}
	return nil
}

func populatePGViews(col *store.Table, snap *pgCatalogSnapshot) error {
	var buf []byte
	for i, v := range snap.views {
		w := newPGJSONBuilder(buf[:0])
		w = w.RawUnchecked(`{"schemaname":"public","viewname":`).String(v.name).
			RawUnchecked(`,"viewowner":"vibedb","definition":`).String(v.meta.Query).
			RawByteUnchecked('}')
		buf = w.Bytes()
		if err := putCatalogRow(col, i+1, buf); err != nil {
			return err
		}
	}
	return nil
}

func populatePGIndexes(col *store.Table, snap *pgCatalogSnapshot) error {
	var buf []byte
	seq := 0
	for i := range snap.tables {
		t := &snap.tables[i]
		if t.pkIdxOID != 0 {
			pkPtrs := tablePrimaryKeyPointers(t.meta)
			cols := make([]string, len(pkPtrs))
			for k, ptr := range pkPtrs {
				cols[k] = columnNameFromPointer(ptr)
			}
			indexDef := fmt.Sprintf("CREATE UNIQUE INDEX %s_pkey ON public.%s (%s)", t.name, t.name, strings.Join(cols, ", "))
			seq++
			w := newPGJSONBuilder(buf[:0])
			w = w.RawUnchecked(`{"schemaname":"public","tablename":`).String(t.name).
				RawUnchecked(`,"indexname":`).String(t.name + "_pkey").
				RawUnchecked(`,"tablespace":null,"indexdef":`).String(indexDef).
				RawByteUnchecked('}')
			buf = w.Bytes()
			if err := putCatalogRow(col, seq, buf); err != nil {
				return err
			}
		}
		for _, idx := range t.meta.Indexes {
			cols := make([]string, len(idx.Paths))
			for k, ptr := range idx.Paths {
				cols[k] = columnNameFromPointer(ptr)
			}
			prefix := "CREATE INDEX"
			if idx.Unique {
				prefix = "CREATE UNIQUE INDEX"
			}
			method := ""
			if idx.Method != "" {
				method = " USING " + idx.Method
			}
			indexDef := fmt.Sprintf("%s %s ON public.%s%s (%s)", prefix, idx.Name, t.name, method, strings.Join(cols, ", "))
			seq++
			w := newPGJSONBuilder(buf[:0])
			w = w.RawUnchecked(`{"schemaname":"public","tablename":`).String(t.name).
				RawUnchecked(`,"indexname":`).String(idx.Name).
				RawUnchecked(`,"tablespace":null,"indexdef":`).String(indexDef).
				RawByteUnchecked('}')
			buf = w.Bytes()
			if err := putCatalogRow(col, seq, buf); err != nil {
				return err
			}
		}
	}
	seq, buf, err := populatePGHNSWIndexes(col, snap, seq, buf)
	if err != nil {
		return err
	}
	if _, _, err := populatePGSidecarIndexes(col, snap, seq, buf); err != nil {
		return err
	}
	return nil
}

func populatePGDescription(_ *store.Table) error {
	// VibeDB does not persist COMMENT ON metadata; an empty pg_description
	// relation allows ORM/psql/JDBC LEFT JOINs to resolve cleanly.
	return nil
}

func populatePGAM(col *store.Table) error {
	rows := []struct {
		oid     int64
		name    string
		handler string
		amtype  string
	}{
		{2, "heap", "heap_tableam_handler", "t"},
		{403, "btree", "bthandler", "i"},
		{405, "hash", "hashhandler", "i"},
		{783, "gist", "gisthandler", "i"},
		{2742, "gin", "ginhandler", "i"},
		{4096, "hnsw", "hnswhandler", "i"},
		{4097, "sparse", "sparsehandler", "i"},
	}
	var buf []byte
	for i, r := range rows {
		w := newPGJSONBuilder(buf[:0])
		w = w.RawUnchecked(`{"oid":`).Int(r.oid).
			RawUnchecked(`,"amname":`).String(r.name).
			RawUnchecked(`,"amhandler":`).String(r.handler).
			RawUnchecked(`,"amtype":`).String(r.amtype).
			RawByteUnchecked('}')
		buf = w.Bytes()
		if err := putCatalogRow(col, i+1, buf); err != nil {
			return err
		}
	}
	return nil
}

func populatePGEnum(_ *store.Table) error {
	// VibeDB does not define user ENUM types; expose an empty pg_enum relation
	// so Prisma/SQLAlchemy/GORM introspection queries execute without errors.
	return nil
}

func populatePGDatabase(col *store.Table, snap *pgCatalogSnapshot) error {
	dbName := snap.catalogName()
	oid := snap.oids.oidFor("db:" + dbName)
	w := newPGJSONBuilder(nil)
	w = w.RawUnchecked(`{"oid":`).Int(oid).
		RawUnchecked(`,"datname":`).String(dbName).
		RawUnchecked(`,"datdba":`).Int(pgSuperuserOID).
		RawUnchecked(`,"encoding":6,"datcollate":"en_US.UTF-8","datctype":"en_US.UTF-8","datistemplate":false,"datallowconn":true,"datconnlimit":-1,"datlastsysoid":16383,"datfrozenxid":1,"datminmxid":1,"dattablespace":1663,"datacl":null}`)
	return putCatalogRow(col, 1, w.Bytes())
}

func appendOptionalStringJSON(w pgJSONBuilder, s string, present bool) pgJSONBuilder {
	if !present {
		return w.RawUnchecked("null")
	}
	return w.String(s)
}

func infoSchemaDataType(t pgTypeRow) string {
	switch t.oid {
	case 16:
		return "boolean"
	case 17:
		return "bytea"
	case 19:
		return "name"
	case 20:
		return "bigint"
	case 21:
		return "smallint"
	case 23:
		return "integer"
	case 25:
		return "text"
	case 26:
		return "oid"
	case 114:
		return "json"
	case 700:
		return "real"
	case 701:
		return "double precision"
	case 1042:
		return "character"
	case 1043:
		return "character varying"
	case 1082:
		return "date"
	case 1083:
		return "time without time zone"
	case 1114:
		return "timestamp without time zone"
	case 1184:
		return "timestamp with time zone"
	case 1700:
		return "numeric"
	case 2950:
		return "uuid"
	case 3802:
		return "jsonb"
	default:
		return t.name
	}
}

func infoSchemaColumnDefault(c pgCatalogColSnap) string {
	if c.serial && c.identitySequence != "" {
		wantPlain := "nextval('" + escapeSQLSingleQuote(c.identitySequence) + "')"
		if c.defaultSQL == "" || c.defaultSQL == wantPlain {
			return "nextval('" + escapeSQLSingleQuote(c.identitySequence) + "'::regclass)"
		}
	}
	return c.defaultSQL
}

func pgFKActionSQLName(action string) string {
	trimmed := strings.TrimSpace(action)
	switch {
	case sota5EqFoldASCII(trimmed, "RESTRICT"):
		return "RESTRICT"
	case sota5EqFoldASCII(trimmed, "CASCADE"):
		return "CASCADE"
	case sota5EqFoldASCII(trimmed, "SET NULL") || sota5EqFoldASCII(trimmed, "SET_NULL"):
		return "SET NULL"
	case sota5EqFoldASCII(trimmed, "SET DEFAULT") || sota5EqFoldASCII(trimmed, "SET_DEFAULT"):
		return "SET DEFAULT"
	default:
		return "NO ACTION"
	}
}

func samePointerSet(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	if slices.Equal(a, b) {
		return true
	}
	for _, p := range a {
		if !slices.Contains(b, p) {
			return false
		}
	}
	return true
}

func resolveReferencedUniqueConstraintSnap(refTable string, refPtrs []string, snap *pgCatalogSnapshot) (string, []string) {
	refTbl := snap.tableByName(refTable)
	if refTbl == nil {
		return refTable + "_pkey", refPtrs
	}
	pkPtrs := tablePrimaryKeyPointers(refTbl.meta)
	if len(refPtrs) == 0 || samePointerSet(refPtrs, pkPtrs) {
		return refTbl.name + "_pkey", pkPtrs
	}
	for _, idx := range refTbl.meta.Indexes {
		if idx.Unique && samePointerSet(refPtrs, idx.Paths) {
			return idx.Name, idx.Paths
		}
	}
	return refTbl.name + "_pkey", pkPtrs
}

func checkConstraintNameAt(t *pgCatalogTableSnap, j int) string {
	if j < len(t.meta.CheckNames) && t.meta.CheckNames[j] != "" {
		return t.meta.CheckNames[j]
	}
	return fmt.Sprintf("%s_check_%d", t.name, j+1)
}

func populateInfoSchemaTables(col *store.Table, snap *pgCatalogSnapshot) error {
	dbName := snap.catalogName()
	var buf []byte
	seq := 0
	for i := range snap.tables {
		t := &snap.tables[i]
		if t.meta.isMaterializedView() {
			continue
		}
		seq++
		w := newPGJSONBuilder(buf[:0])
		w = w.RawUnchecked(`{"table_catalog":`).String(dbName).
			RawUnchecked(`,"table_schema":"public","table_name":`).String(t.name).
			RawUnchecked(`,"table_type":"BASE TABLE","self_referencing_column_name":null,"reference_generation":null,"user_defined_type_catalog":null,"user_defined_type_schema":null,"user_defined_type_name":null,"is_insertable_into":"YES","is_typed":"NO","commit_action":null}`)
		buf = w.Bytes()
		if err := putCatalogRow(col, seq, buf); err != nil {
			return err
		}
	}
	for i := range snap.views {
		v := &snap.views[i]
		seq++
		w := newPGJSONBuilder(buf[:0])
		w = w.RawUnchecked(`{"table_catalog":`).String(dbName).
			RawUnchecked(`,"table_schema":"public","table_name":`).String(v.name).
			RawUnchecked(`,"table_type":"VIEW","self_referencing_column_name":null,"reference_generation":null,"user_defined_type_catalog":null,"user_defined_type_schema":null,"user_defined_type_name":null,"is_insertable_into":"NO","is_typed":"NO","commit_action":null}`)
		buf = w.Bytes()
		if err := putCatalogRow(col, seq, buf); err != nil {
			return err
		}
	}
	return nil
}

func populateInfoSchemaColumns(col *store.Table, snap *pgCatalogSnapshot) error {
	dbName := snap.catalogName()
	var buf []byte
	seq := 0
	for i := range snap.tables {
		t := &snap.tables[i]
		if t.meta.isMaterializedView() {
			continue
		}
		for _, c := range t.cols {
			seq++
			nullable := "YES"
			if c.notNull {
				nullable = "NO"
			}
			colDefault := infoSchemaColumnDefault(c)
			isIdentity := "NO"
			idGen := ""
			switch {
			case sota5EqFoldASCII(c.identity, "ALWAYS"):
				isIdentity = "YES"
				idGen = "ALWAYS"
			case sota5EqFoldASCII(c.identity, "BY DEFAULT") || sota5EqFoldASCII(c.identity, "BY_DEFAULT"):
				isIdentity = "YES"
				idGen = "BY DEFAULT"
			}
			isGenerated := "NEVER"
			genExpr := ""
			isUpdatable := "YES"
			if c.generatedExpr != "" {
				isGenerated = "ALWAYS"
				genExpr = c.generatedExpr
				isUpdatable = "NO"
			}
			var numPrec, numRadix, numScale int64
			hasNumPrec := false
			hasNumScale := false
			charLen := int64(0)
			switch c.pgType.oid {
			case 1042, 1043:
				charLen = max(c.atttypmod()-4, 0)
			case 1700:
				if m := c.atttypmod() - 4; m >= 0 {
					// information_schema shows the raw 11-bit scale, so
					// PostgreSQL too reports a scale of -2 as 2046.
					numPrec, numScale = m>>16, m&0x7ff
					hasNumPrec, hasNumScale = true, true
				}
				numRadix = 10
			case 21:
				numPrec, numRadix, numScale, hasNumPrec, hasNumScale = 16, 2, 0, true, true
			case 23:
				numPrec, numRadix, numScale, hasNumPrec, hasNumScale = 32, 2, 0, true, true
			case 20:
				numPrec, numRadix, numScale, hasNumPrec, hasNumScale = 64, 2, 0, true, true
			case 700:
				numPrec, numRadix, hasNumPrec = 24, 2, true
			case 701:
				numPrec, numRadix, hasNumPrec = 53, 2, true
			}
			w := newPGJSONBuilder(buf[:0])
			w = w.RawUnchecked(`{"table_catalog":`).String(dbName).
				RawUnchecked(`,"table_schema":"public","table_name":`).String(t.name).
				RawUnchecked(`,"column_name":`).String(c.name).
				RawUnchecked(`,"ordinal_position":`).Int(c.attnum).
				RawUnchecked(`,"column_default":`)
			w = appendOptionalStringJSON(w, colDefault, colDefault != "")
			w = w.RawUnchecked(`,"is_nullable":`).String(nullable).
				RawUnchecked(`,"data_type":`).String(infoSchemaDataType(c.pgType)).
				RawUnchecked(`,"character_maximum_length":`)
			if charLen != 0 {
				// The octet length counts four bytes a character, as UTF8 does.
				w = w.Int(charLen).RawUnchecked(`,"character_octet_length":`).Int(charLen * 4)
			} else {
				w = w.RawUnchecked(`null,"character_octet_length":null`)
			}
			w = w.RawUnchecked(`,"numeric_precision":`)
			if hasNumPrec {
				w = w.Int(numPrec)
			} else {
				w = w.RawUnchecked("null")
			}
			w = w.RawUnchecked(`,"numeric_precision_radix":`)
			if numRadix != 0 {
				w = w.Int(numRadix)
			} else {
				w = w.RawUnchecked("null")
			}
			w = w.RawUnchecked(`,"numeric_scale":`)
			if hasNumScale {
				w = w.Int(numScale)
			} else {
				w = w.RawUnchecked("null")
			}
			w = w.RawUnchecked(`,"datetime_precision":null,"udt_catalog":`).String(dbName).
				RawUnchecked(`,"udt_schema":"pg_catalog","udt_name":`).String(c.pgType.name).
				RawUnchecked(`,"is_self_referencing":"NO","is_identity":`).String(isIdentity).
				RawUnchecked(`,"identity_generation":`)
			w = appendOptionalStringJSON(w, idGen, idGen != "")
			w = w.RawUnchecked(`,"identity_start":null,"identity_increment":null,"identity_maximum":null,"identity_minimum":null,"identity_cycle":`)
			w = appendOptionalStringJSON(w, "NO", isIdentity == "YES")
			w = w.RawUnchecked(`,"is_generated":`).String(isGenerated).
				RawUnchecked(`,"generation_expression":`)
			w = appendOptionalStringJSON(w, genExpr, genExpr != "")
			w = w.RawUnchecked(`,"is_updatable":`).String(isUpdatable).
				RawByteUnchecked('}')
			buf = w.Bytes()
			if err := putCatalogRow(col, seq, buf); err != nil {
				return err
			}
		}
	}
	for i := range snap.views {
		v := &snap.views[i]
		for j, outName := range v.meta.Outputs {
			seq++
			w := newPGJSONBuilder(buf[:0])
			w = w.RawUnchecked(`{"table_catalog":`).String(dbName).
				RawUnchecked(`,"table_schema":"public","table_name":`).String(v.name).
				RawUnchecked(`,"column_name":`).String(outName).
				RawUnchecked(`,"ordinal_position":`).Int(int64(j + 1)).
				RawUnchecked(`,"column_default":null,"is_nullable":"YES","data_type":"text","character_maximum_length":null,"character_octet_length":null,"numeric_precision":null,"numeric_precision_radix":null,"numeric_scale":null,"datetime_precision":null,"udt_catalog":`).String(dbName).
				RawUnchecked(`,"udt_schema":"pg_catalog","udt_name":"text","is_self_referencing":"NO","is_identity":"NO","identity_generation":null,"identity_start":null,"identity_increment":null,"identity_maximum":null,"identity_minimum":null,"identity_cycle":null,"is_generated":"NEVER","generation_expression":null,"is_updatable":"NO"}`)
			buf = w.Bytes()
			if err := putCatalogRow(col, seq, buf); err != nil {
				return err
			}
		}
	}
	return nil
}

func populateInfoSchemaViews(col *store.Table, snap *pgCatalogSnapshot) error {
	dbName := snap.catalogName()
	var buf []byte
	for i := range snap.views {
		v := &snap.views[i]
		w := newPGJSONBuilder(buf[:0])
		w = w.RawUnchecked(`{"table_catalog":`).String(dbName).
			RawUnchecked(`,"table_schema":"public","table_name":`).String(v.name).
			RawUnchecked(`,"view_definition":`).String(v.meta.Query).
			RawUnchecked(`,"check_option":"NONE","is_updatable":"NO","is_insertable_into":"NO","is_trigger_updatable":"NO","is_trigger_deletable":"NO","is_trigger_insertable_into":"NO"}`)
		buf = w.Bytes()
		if err := putCatalogRow(col, i+1, buf); err != nil {
			return err
		}
	}
	return nil
}

func populateInfoSchemaTableConstraints(col *store.Table, snap *pgCatalogSnapshot) error {
	dbName := snap.catalogName()
	var buf []byte
	seq := 0
	emit := func(conName, tblName, conType string) error {
		seq++
		w := newPGJSONBuilder(buf[:0])
		w = w.RawUnchecked(`{"constraint_catalog":`).String(dbName).
			RawUnchecked(`,"constraint_schema":"public","constraint_name":`).String(conName).
			RawUnchecked(`,"table_catalog":`).String(dbName).
			RawUnchecked(`,"table_schema":"public","table_name":`).String(tblName).
			RawUnchecked(`,"constraint_type":`).String(conType).
			RawUnchecked(`,"is_deferrable":"NO","initially_deferred":"NO","enforced":"YES"}`)
		buf = w.Bytes()
		return putCatalogRow(col, seq, buf)
	}
	for i := range snap.tables {
		t := &snap.tables[i]
		if t.meta.isMaterializedView() {
			continue
		}
		if t.pkIdxOID != 0 {
			if err := emit(t.name+"_pkey", t.name, "PRIMARY KEY"); err != nil {
				return err
			}
		}
		for _, idx := range t.meta.Indexes {
			if !idx.Unique {
				continue
			}
			if err := emit(idx.Name, t.name, "UNIQUE"); err != nil {
				return err
			}
		}
		for _, fk := range t.meta.ForeignKeys {
			if err := emit(fk.Name, t.name, "FOREIGN KEY"); err != nil {
				return err
			}
		}
		for j := range t.meta.Checks {
			if err := emit(checkConstraintNameAt(t, j), t.name, "CHECK"); err != nil {
				return err
			}
		}
	}
	return nil
}

func populateInfoSchemaKeyColumnUsage(col *store.Table, snap *pgCatalogSnapshot) error {
	dbName := snap.catalogName()
	var buf []byte
	seq := 0
	emit := func(conName, tblName, colName string, ord int, posInUnique int) error {
		seq++
		w := newPGJSONBuilder(buf[:0])
		w = w.RawUnchecked(`{"constraint_catalog":`).String(dbName).
			RawUnchecked(`,"constraint_schema":"public","constraint_name":`).String(conName).
			RawUnchecked(`,"table_catalog":`).String(dbName).
			RawUnchecked(`,"table_schema":"public","table_name":`).String(tblName).
			RawUnchecked(`,"column_name":`).String(colName).
			RawUnchecked(`,"ordinal_position":`).Int(int64(ord)).
			RawUnchecked(`,"position_in_unique_constraint":`)
		if posInUnique > 0 {
			w = w.Int(int64(posInUnique))
		} else {
			w = w.RawUnchecked("null")
		}
		w = w.RawByteUnchecked('}')
		buf = w.Bytes()
		return putCatalogRow(col, seq, buf)
	}
	for i := range snap.tables {
		t := &snap.tables[i]
		if t.meta.isMaterializedView() {
			continue
		}
		if t.pkIdxOID != 0 {
			for k, ptr := range tablePrimaryKeyPointers(t.meta) {
				if err := emit(t.name+"_pkey", t.name, columnNameFromPointer(ptr), k+1, 0); err != nil {
					return err
				}
			}
		}
		for _, idx := range t.meta.Indexes {
			if !idx.Unique {
				continue
			}
			for k, ptr := range idx.Paths {
				if err := emit(idx.Name, t.name, columnNameFromPointer(ptr), k+1, 0); err != nil {
					return err
				}
			}
		}
		for _, fk := range t.meta.ForeignKeys {
			_, refUniquePtrs := resolveReferencedUniqueConstraintSnap(fk.RefTable, fk.RefColumns, snap)
			for k, ptr := range fk.Columns {
				pos := k + 1
				if k < len(fk.RefColumns) {
					if idx := slices.Index(refUniquePtrs, fk.RefColumns[k]); idx >= 0 {
						pos = idx + 1
					}
				}
				if err := emit(fk.Name, t.name, columnNameFromPointer(ptr), k+1, pos); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

func populateInfoSchemaReferentialConstraints(col *store.Table, snap *pgCatalogSnapshot) error {
	dbName := snap.catalogName()
	var buf []byte
	seq := 0
	for i := range snap.tables {
		t := &snap.tables[i]
		if t.meta.isMaterializedView() {
			continue
		}
		for _, fk := range t.meta.ForeignKeys {
			uniqName, _ := resolveReferencedUniqueConstraintSnap(fk.RefTable, fk.RefColumns, snap)
			seq++
			w := newPGJSONBuilder(buf[:0])
			w = w.RawUnchecked(`{"constraint_catalog":`).String(dbName).
				RawUnchecked(`,"constraint_schema":"public","constraint_name":`).String(fk.Name).
				RawUnchecked(`,"unique_constraint_catalog":`).String(dbName).
				RawUnchecked(`,"unique_constraint_schema":"public","unique_constraint_name":`).String(uniqName).
				RawUnchecked(`,"match_option":"NONE","update_rule":`).String(pgFKActionSQLName(fk.OnUpdate)).
				RawUnchecked(`,"delete_rule":`).String(pgFKActionSQLName(fk.OnDelete)).
				RawByteUnchecked('}')
			buf = w.Bytes()
			if err := putCatalogRow(col, seq, buf); err != nil {
				return err
			}
		}
	}
	return nil
}

func populateInfoSchemaConstraintColumnUsage(col *store.Table, snap *pgCatalogSnapshot) error {
	dbName := snap.catalogName()
	var buf []byte
	seq := 0
	emit := func(tblName, colName, conName string) error {
		seq++
		w := newPGJSONBuilder(buf[:0])
		w = w.RawUnchecked(`{"table_catalog":`).String(dbName).
			RawUnchecked(`,"table_schema":"public","table_name":`).String(tblName).
			RawUnchecked(`,"column_name":`).String(colName).
			RawUnchecked(`,"constraint_catalog":`).String(dbName).
			RawUnchecked(`,"constraint_schema":"public","constraint_name":`).String(conName).
			RawByteUnchecked('}')
		buf = w.Bytes()
		return putCatalogRow(col, seq, buf)
	}
	for i := range snap.tables {
		t := &snap.tables[i]
		if t.meta.isMaterializedView() {
			continue
		}
		if t.pkIdxOID != 0 {
			for _, ptr := range tablePrimaryKeyPointers(t.meta) {
				if err := emit(t.name, columnNameFromPointer(ptr), t.name+"_pkey"); err != nil {
					return err
				}
			}
		}
		for _, idx := range t.meta.Indexes {
			if !idx.Unique {
				continue
			}
			for _, ptr := range idx.Paths {
				if err := emit(t.name, columnNameFromPointer(ptr), idx.Name); err != nil {
					return err
				}
			}
		}
		for _, fk := range t.meta.ForeignKeys {
			refPtrs := fk.RefColumns
			if len(refPtrs) == 0 {
				if refTbl := snap.tableByName(fk.RefTable); refTbl != nil {
					refPtrs = tablePrimaryKeyPointers(refTbl.meta)
				}
			}
			for _, ptr := range refPtrs {
				if err := emit(fk.RefTable, columnNameFromPointer(ptr), fk.Name); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

func populateInfoSchemaSequencesFromSnap(col *store.Table, snap *pgCatalogSnapshot) error {
	defaultCatalog := snap.catalogName()
	var buf []byte
	for i, s := range snap.sequences {
		catalogName := s.catalog
		if catalogName == "" {
			catalogName = defaultCatalog
		}
		dataType := sota5ToLowerASCIIFast(s.meta.DataType)
		if dataType == "" {
			dataType = "bigint"
		}
		var precision int64 = 64
		switch dataType {
		case "smallint":
			precision = 16
		case "integer":
			precision = 32
		}
		cycleOpt := "NO"
		if s.meta.Cycle {
			cycleOpt = "YES"
		}
		w := newPGJSONBuilder(buf[:0])
		w = w.RawUnchecked(`{"sequence_catalog":`).String(catalogName).
			RawUnchecked(`,"sequence_schema":"public","sequence_name":`).String(s.name).
			RawUnchecked(`,"data_type":`).String(dataType).
			RawUnchecked(`,"numeric_precision":`).Int(precision).
			RawUnchecked(`,"numeric_precision_radix":2,"numeric_scale":0,"start_value":`).Int(s.meta.Start).
			RawUnchecked(`,"minimum_value":`).Int(s.meta.MinValue).
			RawUnchecked(`,"maximum_value":`).Int(s.meta.MaxValue).
			RawUnchecked(`,"increment":`).Int(s.meta.Increment).
			RawUnchecked(`,"cycle_option":`).String(cycleOpt).
			RawByteUnchecked('}')
		buf = w.Bytes()
		if err := putCatalogRow(col, i+1, buf); err != nil {
			return err
		}
	}
	return nil
}

func populateInfoSchemaSchemata(col *store.Table, snap *pgCatalogSnapshot) error {
	dbName := snap.catalogName()
	schemas := []string{"pg_catalog", "public", "information_schema"}
	var buf []byte
	for i, name := range schemas {
		w := newPGJSONBuilder(buf[:0])
		w = w.RawUnchecked(`{"catalog_name":`).String(dbName).
			RawUnchecked(`,"schema_name":`).String(name).
			RawUnchecked(`,"schema_owner":"postgres","default_character_set_catalog":null,"default_character_set_schema":null,"default_character_set_name":null,"sql_path":null}`)
		buf = w.Bytes()
		if err := putCatalogRow(col, i+1, buf); err != nil {
			return err
		}
	}
	return nil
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
			pkPtrs := tablePrimaryKeyPointers(t.meta)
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
				pkPtrs := tablePrimaryKeyPointers(t.meta)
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
						refPtrs = tablePrimaryKeyPointers(refTbl.meta)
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
			conName := checkConstraintNameAt(t, j)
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

func applyVirtualCatalogOutputSchema(s *stmt, cols []query.OutputColumn) {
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
