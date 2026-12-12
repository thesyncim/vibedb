package driver

import (
	"context"
	"fmt"
	"hash/fnv"
	"slices"
	"strconv"
	"strings"

	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
)

const (
	pgNamespaceCatalogOID int64 = 11
	pgNamespacePublicOID  int64 = 2200
	pgNamespaceInfoOID    int64 = 13000
	pgSuperuserOID        int64 = 10
)

// canonicalVirtualCatalogTable maps a qualified (pg_catalog.<name>) or
// unqualified (<name>) SQL relation name to its canonical virtual catalog
// table name, or "" if it is not a built-in pg_catalog virtual table.
func canonicalVirtualCatalogTable(name string) string {
	lower := strings.ToLower(name)
	lower = strings.TrimPrefix(lower, "pg_catalog.")
	switch lower {
	case "pg_namespace",
		"pg_type",
		"pg_class",
		"pg_attribute",
		"pg_index",
		"pg_constraint",
		"pg_attrdef",
		"pg_sequences",
		"pg_matviews",
		"pg_tables",
		"pg_views",
		"pg_indexes",
		"pg_roles",
		"pg_auth_members":
		return lower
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
	h := fnv.New32a()
	_, _ = h.Write([]byte(key))
	const (
		minOID = 16384
		span   = 2147483647 - minOID
	)
	oid := int64(minOID) + int64(h.Sum32())%int64(span)
	for {
		existing, taken := a.used[oid]
		if !taken || existing == key {
			a.used[oid] = key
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
	colByPtr map[string]int64 // JSON pointer (e.g. "/id") -> 1-based attnum
	pkIdxOID int64
	idxOIDs  []int64
}

type pgCatalogColSnap struct {
	attnum        int64
	name          string
	pointer       string
	pgType        pgTypeRow
	notNull       bool
	defaultSQL    string
	identity      string
	generatedExpr string
}

type pgCatalogViewSnap struct {
	name string
	oid  int64
	meta *viewMeta
}

type pgCatalogSeqSnap struct {
	name      string
	oid       int64
	meta      sequenceMeta
	hasLast   bool
	lastValue int64
}

type pgCatalogSnapshot struct {
	oids       *pgCatalogOIDAllocator
	tables     []pgCatalogTableSnap
	tableByNam map[string]*pgCatalogTableSnap
	views      []pgCatalogViewSnap
	sequences  []pgCatalogSeqSnap
	roles      []RoleInfo
}

func (d *database) snapshotPGCatalogLocked() *pgCatalogSnapshot {
	snap := &pgCatalogSnapshot{
		oids:       newPGCatalogOIDAllocator(),
		tableByNam: make(map[string]*pgCatalogTableSnap, len(d.tables)),
	}

	tableNames := make([]string, 0, len(d.tables))
	for name := range d.tables {
		tableNames = append(tableNames, name)
	}
	slices.Sort(tableNames)

	snap.tables = make([]pgCatalogTableSnap, 0, len(tableNames))
	for _, name := range tableNames {
		t := d.tables[name]
		if t == nil || t.meta == nil {
			continue
		}
		tblOID := snap.oids.oidFor("rel:" + name)
		pkPtrs := tablePrimaryKeyPointers(t.meta)
		pkSet := make(map[string]struct{}, len(pkPtrs))
		for _, p := range pkPtrs {
			pkSet[p] = struct{}{}
		}

		cols := make([]pgCatalogColSnap, 0)
		colByPtr := make(map[string]int64)
		seenPtr := make(map[string]struct{})

		if t.meta.Schema != nil && len(t.meta.Schema.Fields) > 0 {
			for _, f := range t.meta.Schema.Fields {
				if _, dup := seenPtr[f.Path]; dup {
					continue
				}
				seenPtr[f.Path] = struct{}{}
				attnum := int64(len(cols) + 1)
				_, isPK := pkSet[f.Path]
				cols = append(cols, pgCatalogColSnap{
					attnum:        attnum,
					name:          columnNameFromPointer(f.Path),
					pointer:       f.Path,
					pgType:        pgTypeForSchemaMask(f.Types),
					notNull:       f.Required || isPK,
					defaultSQL:    f.DefaultSQL,
					identity:      f.Identity,
					generatedExpr: f.GeneratedExpr,
				})
				colByPtr[f.Path] = attnum
			}
		}
		// Ensure every primary key path appears even for schema-free tables.
		for _, ptr := range pkPtrs {
			if _, ok := seenPtr[ptr]; ok {
				continue
			}
			seenPtr[ptr] = struct{}{}
			attnum := int64(len(cols) + 1)
			cols = append(cols, pgCatalogColSnap{
				attnum:  attnum,
				name:    columnNameFromPointer(ptr),
				pointer: ptr,
				pgType:  pgBuiltinTypes[18], // jsonb
				notNull: true,
			})
			colByPtr[ptr] = attnum
		}
		// Ensure every indexed path appears so pg_index.indkey resolves cleanly.
		for _, idx := range t.meta.Indexes {
			for _, ptr := range idx.Paths {
				if _, ok := seenPtr[ptr]; ok {
					continue
				}
				seenPtr[ptr] = struct{}{}
				attnum := int64(len(cols) + 1)
				cols = append(cols, pgCatalogColSnap{
					attnum:  attnum,
					name:    columnNameFromPointer(ptr),
					pointer: ptr,
					pgType:  pgBuiltinTypes[18], // jsonb
					notNull: false,
				})
				colByPtr[ptr] = attnum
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
		snap.tableByNam[snap.tables[i].name] = &snap.tables[i]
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

	seqNames := make([]string, 0, len(d.catalog.Sequences))
	for name := range d.catalog.Sequences {
		seqNames = append(seqNames, name)
	}
	slices.Sort(seqNames)
	snap.sequences = make([]pgCatalogSeqSnap, 0, len(seqNames))
	d.seqMu.RLock()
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
		if rt := d.sequences[name]; rt != nil {
			rt.mu.Lock()
			entry.hasLast = rt.curCalled
			entry.lastValue = rt.curValue
			rt.mu.Unlock()
		} else {
			entry.hasLast = sm.IsCalled
			entry.lastValue = sm.PersistedValue
		}
		snap.sequences = append(snap.sequences, entry)
	}
	d.seqMu.RUnlock()
	snap.roles = d.snapshotEmbeddedRolesLocked(snap.oids)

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
	driving := s.query.Collection()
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
	seenDep := make(map[string]struct{}, len(deps))
	for _, dep := range deps {
		if _, dup := seenDep[dep.name]; dup {
			continue
		}
		seenDep[dep.name] = struct{}{}
		isVirtual := isVirtualCatalogTable(dep.name) &&
			(strings.HasPrefix(strings.ToLower(dep.name), "pg_catalog.") || s.conn.db.tables[dep.name] == nil)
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
		col, err := virtualDB.CreateCollection(depName, store.Options{})
		if err != nil {
			return nil, err
		}
		if err := populateVirtualCatalogCollection(col, canonicalVirtualCatalogTable(depName), catSnap); err != nil {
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
				col, err := virtualDB.CreateCollection(dep.name, store.Options{})
				if err != nil {
					return nil, err
				}
				if state.snapshot != nil {
					if err := rangeTableSnapshotRaw(state.incarnation, state.snapshot, state.limits.MaxKeyBytes, func(key, doc []byte) error {
						if _, shadowed := state.pending[string(key)]; shadowed {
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
				for _, key := range state.order {
					m := state.pending[key]
					if m.remove {
						continue
					}
					if err := checkRow(len(key), len(m.document)); err != nil {
						return nil, err
					}
					if _, err := col.Put(key, m.document); err != nil {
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
				col, err := virtualDB.CreateCollection(ps.name, store.Options{})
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

	cursor, err := s.query.RunInto(
		&s.conn.exec,
		query.FromDatabase(virtualDB.Snapshot(), driving),
		args,
	)
	if err != nil {
		return nil, err
	}
	if err := contextCheckpoint(ctx); err != nil {
		return nil, err
	}
	s.conn.open = true
	return s.conn.resetRows(s, cursor, nil), nil
}

func populateVirtualCatalogCollection(col *store.Collection, canonical string, snap *pgCatalogSnapshot) error {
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
	default:
		return nil
	}
}

func putCatalogRow(col *store.Collection, seq int, doc []byte) error {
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

func populatePGNamespace(col *store.Collection) error {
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

func populatePGType(col *store.Collection) error {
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

func populatePGClass(col *store.Collection, snap *pgCatalogSnapshot) error {
	var buf []byte
	seq := 0
	emit := func(oid int64, relname, relkind string, relhasindex, relispopulated bool, relnatts, relchecks int, reltuples float64) error {
		seq++
		w := newPGJSONBuilder(buf[:0])
		w = w.RawUnchecked(`{"oid":`).Int(oid).
			RawUnchecked(`,"relname":`).String(relname).
			RawUnchecked(`,"relnamespace":`).Int(pgNamespacePublicOID).
			RawUnchecked(`,"reltype":0,"relowner":`).Int(pgSuperuserOID).
			RawUnchecked(`,"relam":0,"relfilenode":`).Int(oid).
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
	return nil
}

func populatePGAttribute(col *store.Collection, snap *pgCatalogSnapshot) error {
	var buf []byte
	seq := 0
	for i := range snap.tables {
		t := &snap.tables[i]
		for _, c := range t.cols {
			seq++
			attIdent := ""
			switch strings.ToUpper(c.identity) {
			case "ALWAYS":
				attIdent = "a"
			case "BY DEFAULT":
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
				RawUnchecked(`,"attndims":0,"atttypmod":-1,"attbyval":`).Bool(c.pgType.typbyval).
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

func formatAttnumVector(colByPtr map[string]int64, ptrs []string) string {
	var b strings.Builder
	for i, ptr := range ptrs {
		if i > 0 {
			b.WriteByte(' ')
		}
		attnum := colByPtr[ptr]
		b.WriteString(strconv.FormatInt(attnum, 10))
	}
	return b.String()
}

func populatePGIndex(col *store.Collection, snap *pgCatalogSnapshot) error {
	var buf []byte
	seq := 0
	emit := func(idxOID, relOID int64, natts int, unique, primary bool, indkey string) error {
		seq++
		w := newPGJSONBuilder(buf[:0])
		w = w.RawUnchecked(`{"indexrelid":`).Int(idxOID).
			RawUnchecked(`,"indrelid":`).Int(relOID).
			RawUnchecked(`,"indnatts":`).Int(int64(natts)).
			RawUnchecked(`,"indnkeyatts":`).Int(int64(natts)).
			RawUnchecked(`,"indisunique":`).Bool(unique).
			RawUnchecked(`,"indnullsnotdistinct":false,"indisprimary":`).Bool(primary).
			RawUnchecked(`,"indisexclusion":false,"indimmediate":true,"indisclustered":false,"indisvalid":true,"indcheckxmin":false,"indisready":true,"indislive":true,"indisreplident":false,"indkey":`).String(indkey).
			RawByteUnchecked('}')
		buf = w.Bytes()
		return putCatalogRow(col, seq, buf)
	}
	for i := range snap.tables {
		t := &snap.tables[i]
		if t.pkIdxOID != 0 {
			pkPtrs := tablePrimaryKeyPointers(t.meta)
			if err := emit(t.pkIdxOID, t.oid, len(pkPtrs), true, true, formatAttnumVector(t.colByPtr, pkPtrs)); err != nil {
				return err
			}
		}
		for j, idx := range t.meta.Indexes {
			if err := emit(t.idxOIDs[j], t.oid, len(idx.Paths), idx.Unique, false, formatAttnumVector(t.colByPtr, idx.Paths)); err != nil {
				return err
			}
		}
	}
	return nil
}

func pgFKActionCode(action string) string {
	switch strings.ToUpper(strings.TrimSpace(action)) {
	case "RESTRICT":
		return "r"
	case "CASCADE":
		return "c"
	case "SET NULL", "SET_NULL":
		return "n"
	case "SET DEFAULT", "SET_DEFAULT":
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

func attnumsForPointers(colByPtr map[string]int64, ptrs []string) []int64 {
	out := make([]int64, len(ptrs))
	for i, ptr := range ptrs {
		out[i] = colByPtr[ptr]
	}
	return out
}

func populatePGConstraint(col *store.Collection, snap *pgCatalogSnapshot) error {
	var buf []byte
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
			if err := emit(conOID, conName, "p", t.oid, t.pkIdxOID, 0, " ", " ", " ", attnumsForPointers(t.colByPtr, pkPtrs), nil); err != nil {
				return err
			}
		}
		for j, idx := range t.meta.Indexes {
			if !idx.Unique {
				continue
			}
			conOID := snap.oids.oidFor("con:" + t.name + ":u:" + idx.Name)
			if err := emit(conOID, idx.Name, "u", t.oid, t.idxOIDs[j], 0, " ", " ", " ", attnumsForPointers(t.colByPtr, idx.Paths), nil); err != nil {
				return err
			}
		}
		for _, fk := range t.meta.ForeignKeys {
			var refOID int64
			var confkey []int64
			if refTbl := snap.tableByNam[fk.RefTable]; refTbl != nil {
				refOID = refTbl.oid
				confkey = attnumsForPointers(refTbl.colByPtr, fk.RefColumns)
			}
			conOID := snap.oids.oidFor("con:" + t.name + ":f:" + fk.Name)
			if err := emit(
				conOID, fk.Name, "f", t.oid, 0, refOID,
				pgFKActionCode(fk.OnUpdate), pgFKActionCode(fk.OnDelete), "s",
				attnumsForPointers(t.colByPtr, fk.Columns), confkey,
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

func populatePGAttrdef(col *store.Collection, snap *pgCatalogSnapshot) error {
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

func populatePGSequences(col *store.Collection, snap *pgCatalogSnapshot) error {
	var buf []byte
	for i, s := range snap.sequences {
		dataType := strings.ToLower(s.meta.DataType)
		if dataType == "" {
			dataType = "bigint"
		}
		w := newPGJSONBuilder(buf[:0])
		w = w.RawUnchecked(`{"schemaname":"public","sequencename":`).String(s.name).
			RawUnchecked(`,"sequenceowner":"vibedb","data_type":`).String(dataType).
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

func populatePGMatviews(col *store.Collection, snap *pgCatalogSnapshot) error {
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

func populatePGTables(col *store.Collection, snap *pgCatalogSnapshot) error {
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

func populatePGViews(col *store.Collection, snap *pgCatalogSnapshot) error {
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

func populatePGIndexes(col *store.Collection, snap *pgCatalogSnapshot) error {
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
	return nil
}


// isVirtualCatalogTextColumn reports whether col is a text/name column on one
// of the built-in pg_catalog virtual tables. Declaring OutputSQLText for these
// columns lets pgwire advertise OID 25 (text) and emit unquoted strings rather
// than JSON-quoted strings ("\"public\"").
func isVirtualCatalogTextColumn(col string) bool {
	switch strings.ToLower(col) {
	case "nspname",
		"typname", "typtype", "typcategory",
		"relname", "relkind",
		"attname",
		"conname", "contype",
		"adsrc", "adbin",
		"schemaname", "sequencename", "sequenceowner", "data_type",
		"matviewname", "matviewowner", "tablespace", "definition",
		"tablename", "tableowner",
		"viewname", "viewowner",
		"indexname", "indexdef",
		"rolname", "rolpassword", "rolvaliduntil":
		return true
	default:
		return false
	}
}

func isVirtualCatalogBoolColumn(col string) bool {
	switch strings.ToLower(col) {
	case "rolsuper", "rolinherit", "rolcreaterole", "rolcreatedb",
		"rolcanlogin", "rolreplication", "rolbypassrls",
		"admin_option", "inherit_option", "set_option":
		return true
	default:
		return false
	}
}

func isVirtualCatalogInt8Column(col string, isRoleTable bool) bool {
	switch strings.ToLower(col) {
	case "rolconnlimit", "roleid", "member", "grantor":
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
		if tree.From[i].Kind == sqlast.RelationCollection {
			c := canonicalVirtualCatalogTable(tree.From[i].Name)
			if c == "pg_roles" || c == "pg_auth_members" {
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
