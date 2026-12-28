package driver

import (
	"context"
	"fmt"
	"strings"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson/x/byteview"
)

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
			(hasPrefixFoldASCII(dep.name, "pg_catalog.") ||
				hasPrefixFoldASCII(dep.name, "information_schema.") ||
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
						if _, err := col.Put(key, doc); err != nil {
							return err
						}
						return nil
					}); err != nil {
						return nil, err
					}
				}
				var keyBuf [256]byte
				for wi := range state.writes.count() {
					key, m := state.writes.at(wi)
					if m.remove {
						continue
					}
					if err := checkRow(len(key), len(m.document())); err != nil {
						return nil, err
					}
					if _, err := col.Put(append(keyBuf[:0], key...), m.document()); err != nil {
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
					_, putErr := col.Put(key, doc)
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
	s.conn.exec.Options.CatalogFuncs = catSnap.funcProvider(catSnap.catalogName(), "")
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

func (snap *pgCatalogSnapshot) funcProvider(dbName, user string) query.CatalogFuncProvider {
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
	var fold foldBuffer
	switch fold.lower(col) {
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
	var fold foldBuffer
	switch fold.lower(col) {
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
	var fold foldBuffer
	switch fold.lower(col) {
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
