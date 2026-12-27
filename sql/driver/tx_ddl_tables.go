package driver

import (
	"bytes"
	"context"
	sqldriver "database/sql/driver"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	vibejson "github.com/thesyncim/vibejson"
)

// --- Transactional DDL Staging Entry Points ---

func (t *tx) execDDLStatement(
	ctx context.Context,
	statement *query.DMLStatement,
) (sqldriver.Result, error) {
	if t.done {
		return nil, errors.New("vibedb: transaction is finished")
	}
	if err := t.conn.requireDirectWriteAllowed(); err != nil {
		return nil, err
	}
	if t.refusesWrites() {
		return nil, ErrReadOnlyTransaction
	}
	if err := contextCheckpoint(ctx); err != nil {
		return nil, err
	}
	switch statement.Kind() {
	case query.DDLCreateTable:
		return t.stageCreateTable(ctx, statement)
	case query.DDLDropTable:
		return t.stageDropTable(ctx, statement)
	case query.DDLAlterTable:
		return t.stageAlterTable(ctx, statement)
	case query.DDLCreateIndex:
		return t.stageCreateIndex(ctx, statement)
	case query.DDLDropIndex:
		return t.stageDropIndex(ctx, statement)
	case query.DDLTruncate:
		return t.stageTruncate(ctx, statement)
	default:
		return nil, ErrDDLInTransaction
	}
}

func (t *tx) stageCreateTable(
	ctx context.Context,
	statement *query.DMLStatement,
) (sqldriver.Result, error) {
	definition, err := statement.LowerTable()
	if err != nil {
		return nil, err
	}
	if err := validateCatalogTableName(definition.Name); err != nil {
		return nil, fmt.Errorf("vibedb: CREATE TABLE: %w", err)
	}
	d := t.conn.db
	if err := rlockContext(ctx, &d.mu); err != nil {
		return nil, err
	}
	defer d.mu.RUnlock()
	if d.closed {
		return nil, sqldriver.ErrBadConn
	}

	if _, exists := t.effectiveTableLocked(definition.Name); exists {
		if definition.IfNotExists {
			return result{}, nil
		}
		return nil, fmt.Errorf("%w: %q", ErrTableExists, definition.Name)
	}
	if _, exists := t.views[definition.Name]; exists {
		if definition.IfNotExists {
			return result{}, nil
		}
		return nil, fmt.Errorf("%w: relation %q is an ordinary view", ErrTableExists, definition.Name)
	}
	if _, exists := t.effectivePropertyGraphsLocked()[definition.Name]; exists {
		return nil, fmt.Errorf("%w: relation %q is a property graph", ErrTableExists, definition.Name)
	}
	if err := checkCatalogTableCount(t.effectiveTableCountLocked() + 1); err != nil {
		return nil, fmt.Errorf("vibedb: CREATE TABLE %q: %w", definition.Name, err)
	}
	if len(definition.PrimaryKey) > maxPrimaryKeyColumns {
		return nil, fmt.Errorf("vibedb: CREATE TABLE requires at most %d PRIMARY KEY JSON paths", maxPrimaryKeyColumns)
	}
	var pointers []string
	var primaries []vibejson.CompiledPointer
	var pointer string
	var primary vibejson.CompiledPointer
	if len(definition.PrimaryKey) == 0 {
		pointer = syntheticRowIDPath
		compiled, cpErr := vibejson.CompilePointer(pointer)
		if cpErr != nil {
			return nil, fmt.Errorf("vibedb: compile synthetic primary-key path %q: %w", pointer, cpErr)
		}
		primary = compiled
		pointers = []string{pointer}
		primaries = []vibejson.CompiledPointer{primary}
	} else {
		pkPaths := statement.Tree().CreateTable.PrimaryKey
		pointers = make([]string, len(pkPaths))
		primaries = make([]vibejson.CompiledPointer, len(pkPaths))
		for i, path := range pkPaths {
			ptr := string(path.AppendPointer(nil))
			pointers[i] = ptr
			compiled, cpErr := vibejson.CompilePointer(ptr)
			if cpErr != nil {
				return nil, fmt.Errorf("vibedb: compile primary-key path %q: %w", ptr, cpErr)
			}
			primaries[i] = compiled
			if err := validatePrimarySchema(ptr, definition.Schema); err != nil {
				return nil, fmt.Errorf("vibedb: CREATE TABLE %q primary key: %w", definition.Name, err)
			}
		}
		pointer = pointers[0]
		primary = primaries[0]
	}
	if err := d.cluster.validatePlacementLocality(definition.Name, pointers); err != nil {
		return nil, err
	}

	var uniqueIndexes []indexMeta
	if ct := statement.Tree().CreateTable; ct != nil {
		idxOrdinal := 0
		addUnique := func(paths []string) {
			if len(paths) == 0 || slices.Equal(paths, pointers) {
				return
			}
			idxOrdinal++
			uniqueIndexes = append(uniqueIndexes, indexMeta{
				Name:   fmt.Sprintf("%s_uq_%d", definition.Name, idxOrdinal),
				Paths:  paths,
				Unique: true,
			})
		}
		for _, col := range ct.Columns {
			if col.Unique && col.Path != nil {
				addUnique([]string{string(col.Path.AppendPointer(nil))})
			}
		}
		for _, uq := range ct.UniqueConstraints {
			paths := make([]string, 0, len(uq))
			for _, p := range uq {
				if p != nil {
					paths = append(paths, string(p.AppendPointer(nil)))
				}
			}
			addUnique(paths)
		}
	}

	var primaryKeysMeta []string
	var tablePrimaries []vibejson.CompiledPointer
	if len(pointers) > 1 {
		primaryKeysMeta = pointers
		tablePrimaries = primaries
	}
	schemaMetaVal := schemaMetaForCreate(definition.Schema, statement.Tree().CreateTable)
	var checkSQLs []string
	var checkNames []string
	addCheck := func(name, sqlText string) {
		if sqlText == "" {
			return
		}
		checkSQLs = append(checkSQLs, sqlText)
		checkNames = append(checkNames, name)
	}
	var createdSeqs []shadowPendingSeq
	if ct := statement.Tree().CreateTable; ct != nil {
		var funcResolver func(string) bool
		if d.wasmFuncs != nil && d.wasmFuncs.Count() > 0 {
			funcResolver = d.wasmFuncs.HasFunc
		}
		if err := validateGeneratedColumnDefsWithResolver(ct.Columns, funcResolver); err != nil {
			return nil, err
		}
		if schemaMetaVal != nil {
			var colAttrs ddlRecordMap[createTableColAttr]
			for _, col := range ct.Columns {
				if col.Path != nil {
					colPath := string(col.Path.AppendPointer(nil))
					colName := strings.TrimPrefix(colPath, "/")
					var attr *createTableColAttr
					ensureAttr := func() *createTableColAttr {
						if attr == nil {
							attr = colAttrs.getOrAdd(colPath)
						}
						return attr
					}
					if col.HasDefault && col.DefaultSQL != "" {
						ensureAttr().defaultSQL = col.DefaultSQL
					}
					if col.HasGenerated && col.GeneratedSQL != "" {
						ensureAttr().generatedSQL = col.GeneratedSQL
					}
					if col.ExactNumeric {
						ensureAttr().exactNumeric = true
					}
					if col.SQLType != "" {
						ensureAttr().sqlType = col.SQLType
					}
					if col.Serial != sqlast.SerialNone || col.Identity != sqlast.IdentityNone {
						seqName := t.allocateShadowSequenceNameLocked(definition.Name, colName, createdSeqs)
						state, seqErr := columnSequence(col.Serial, col.IdentityOptions, definition.Name, colName)
						if seqErr != nil {
							return nil, seqErr
						}
						createdSeqs = append(createdSeqs, shadowPendingSeq{name: seqName, state: state})
						a := ensureAttr()
						a.identitySeq = seqName
						if col.Serial != sqlast.SerialNone {
							a.defaultSQL = "nextval('" + escapeSQLSingleQuote(seqName) + "')"
						} else if col.Identity == sqlast.IdentityAlways {
							a.identity = "always"
						} else if col.Identity == sqlast.IdentityByDefault {
							a.identity = "by_default"
						}
					}
				}
				if col.CheckSQL != "" {
					addCheck(col.CheckName, col.CheckSQL)
				}
			}
			for i := range schemaMetaVal.Fields {
				a, ok := colAttrs.get(schemaMetaVal.Fields[i].Path)
				if !ok {
					continue
				}
				if a.defaultSQL != "" {
					schemaMetaVal.Fields[i].DefaultSQL = a.defaultSQL
				}
				if a.identity != "" {
					schemaMetaVal.Fields[i].Identity = a.identity
				}
				if a.identitySeq != "" {
					schemaMetaVal.Fields[i].IdentitySequence = a.identitySeq
				}
				if a.generatedSQL != "" {
					schemaMetaVal.Fields[i].GeneratedExpr = a.generatedSQL
				}
				if a.exactNumeric {
					schemaMetaVal.Fields[i].ExactNumeric = true
				}
				if a.sqlType != "" {
					schemaMetaVal.Fields[i].SQLType = a.sqlType
				}
			}
		} else {
			for _, col := range ct.Columns {
				if col.CheckSQL != "" {
					addCheck(col.CheckName, col.CheckSQL)
				}
			}
		}
		for i, chkSQL := range ct.CheckSQLs {
			if chkSQL != "" {
				chkName := ""
				if i < len(ct.CheckNames) {
					chkName = ct.CheckNames[i]
				}
				addCheck(chkName, chkSQL)
			}
		}
	}
	if !hasNonEmptyString(checkNames) {
		checkNames = nil
	}
	columnar := false
	if ct := statement.Tree().CreateTable; ct != nil && ct.AccessMethod != "" {
		switch ct.AccessMethod {
		case "columnar":
			columnar = true
		case "row", "heap", "document":
		default:
			return nil, fmt.Errorf("vibedb: unsupported table access method %q", ct.AccessMethod)
		}
	}
	meta := &tableMeta{
		PrimaryKey:  pointer,
		PrimaryKeys: primaryKeysMeta,
		Schema:      schemaMetaVal,
		Indexes:     uniqueIndexes,
		Checks:      checkSQLs,
		CheckNames:  checkNames,
		Columnar:    columnar,
	}
	if err := meta.validateRules(); err != nil {
		return nil, err
	}
	if ct := statement.Tree().CreateTable; ct != nil {
		fkDefs := collectCreateTableForeignKeys(ct)
		if len(fkDefs) > 0 {
			fks, fkErr := t.buildShadowForeignKeysMetaLocked(definition.Name, meta, fkDefs)
			if fkErr != nil {
				return nil, fkErr
			}
			meta.ForeignKeys = fks
		}
	}
	candidate := &table{
		meta: meta, schema: definition.Schema, primary: primary, primaries: tablePrimaries,
	}
	if err := candidate.initColumnarLayout(); err != nil {
		return nil, err
	}
	if err := durable.ValidateOptions(durableOptions(candidate)); err != nil {
		return nil, fmt.Errorf("vibedb: CREATE TABLE %q cannot be represented durably: %w", definition.Name, err)
	}
	limits, err := tableMutationLimits(candidate)
	if err != nil {
		return nil, err
	}

	// All validation succeeded — now mutate tx shadow state cleanly.
	if err := t.prepareSavepointsForDDL(); err != nil {
		return nil, err
	}
	ddl := t.ensureDDLState()
	t.recordBaseTableLocked(definition.Name)

	t.ensureTables()
	state := &txTable{
		name:          definition.Name,
		incarnation:   candidate,
		primaryKey:    meta.PrimaryKey,
		primaryKeys:   primaryKeysMeta,
		primary:       primary,
		schema:        definition.Schema,
		uniqueIndexes: cloneUniqueIndexMeta(meta.Indexes),
		limits:        limits,
	}
	state.overlaySource = query.NewFileOverlaySource(state)
	t.tables[definition.Name] = state
	t.attachTableToSavepoints(state)

	ddl.unmarkTableDropped(definition.Name)
	ddl.setTableInfo(definition.Name, txShadowTableMeta{originName: ""})
	for i := range createdSeqs {
		t.createSequenceLocked(createdSeqs[i].name, createdSeqs[i].state)
	}
	ddl.opCount++
	return result{}, nil
}

type shadowPendingSeq struct {
	name  string
	state sequenceMeta
}

type createTableColAttr struct {
	defaultSQL   string
	identity     string
	identitySeq  string
	generatedSQL string
	sqlType      string
	exactNumeric bool
}

func (t *tx) allocateShadowSequenceNameLocked(owner, column string, pending []shadowPendingSeq) string {
	return columnSequenceName(owner, column, func(name string) bool {
		for i := range pending {
			if pending[i].name == name {
				return true
			}
		}
		_, hasTable := t.effectiveTableLocked(name)
		return hasTable || t.views[name] != nil || t.effectiveSequenceExistsLocked(name)
	})
}

func (t *tx) buildShadowForeignKeysMetaLocked(
	tableName string,
	selfMeta *tableMeta,
	fkDefs []sqlast.ForeignKeyDef,
) ([]foreignKeyMeta, error) {
	result := make([]foreignKeyMeta, 0, len(fkDefs))
	for _, fkDef := range fkDefs {
		fk, err := t.buildShadowForeignKeyMetaLocked(tableName, selfMeta, fkDef, result)
		if err != nil {
			return nil, err
		}
		result = append(result, fk)
	}
	return result, nil
}

func (t *tx) buildShadowForeignKeyMetaLocked(
	tableName string,
	selfMeta *tableMeta,
	fkDef sqlast.ForeignKeyDef,
	existing []foreignKeyMeta,
) (foreignKeyMeta, error) {
	if len(fkDef.Columns) == 0 || len(fkDef.Columns) > store.MaxIndexColumns {
		return foreignKeyMeta{}, fmt.Errorf("%w: foreign key must reference between 1 and %d columns", ErrInvalidForeignKey, store.MaxIndexColumns)
	}
	cols := make([]string, len(fkDef.Columns))
	for i, p := range fkDef.Columns {
		if p == nil {
			return foreignKeyMeta{}, fmt.Errorf("%w: invalid foreign key column", ErrInvalidForeignKey)
		}
		cols[i] = string(p.AppendPointer(nil))
	}
	var parentMeta *tableMeta
	if fkDef.RefTable == tableName {
		parentMeta = selfMeta
	} else {
		parentTbl, ok := t.effectiveTableLocked(fkDef.RefTable)
		if !ok || parentTbl.meta == nil {
			return foreignKeyMeta{}, fmt.Errorf("%w: referenced table %q does not exist", ErrTableNotFound, fkDef.RefTable)
		}
		parentMeta = parentTbl.meta
	}
	var refCols []string
	if len(fkDef.RefColumns) > 0 {
		if len(fkDef.RefColumns) != len(cols) {
			return foreignKeyMeta{}, fmt.Errorf("%w: foreign key column count (%d) does not match referenced columns (%d)", ErrInvalidForeignKey, len(cols), len(fkDef.RefColumns))
		}
		refCols = make([]string, len(fkDef.RefColumns))
		for i, p := range fkDef.RefColumns {
			if p == nil {
				return foreignKeyMeta{}, fmt.Errorf("%w: invalid referenced column", ErrInvalidForeignKey)
			}
			refCols[i] = string(p.AppendPointer(nil))
		}
	} else {
		pkPtrs := tablePrimaryKeyPointers(parentMeta)
		if len(pkPtrs) != len(cols) {
			return foreignKeyMeta{}, fmt.Errorf("%w: foreign key column count (%d) does not match primary key of %q (%d)", ErrInvalidForeignKey, len(cols), fkDef.RefTable, len(pkPtrs))
		}
		refCols = pkPtrs
	}
	if _, _, _, ok := matchUniqueBacking(parentMeta, refCols); !ok {
		return foreignKeyMeta{}, fmt.Errorf("%w: there is no unique constraint matching given keys for referenced table %q", ErrInvalidForeignKey, fkDef.RefTable)
	}
	name := fkDef.Name
	if name == "" {
		name = allocateForeignKeyName(tableName, cols, existing)
	}
	return foreignKeyMeta{
		Name:       name,
		Columns:    cols,
		RefTable:   fkDef.RefTable,
		RefColumns: refCols,
		OnDelete:   referentialActionToMeta(fkDef.OnDelete),
		OnUpdate:   referentialActionToMeta(fkDef.OnUpdate),
	}, nil
}

func (t *tx) firstDependentShadowView(name string, isView bool) string {
	return firstDependentView(t.views, name, isView)
}

func firstDependentView(views map[string]*viewMeta, name string, isView bool) string {
	var best string
	for candidate, meta := range views {
		if candidate == name || meta == nil {
			continue
		}
		if best != "" && candidate >= best {
			continue
		}
		list := meta.TableDependencies
		if isView {
			list = meta.ViewDependencies
		}
		for _, dep := range list {
			if dep == name {
				best = candidate
				break
			}
		}
	}
	return best
}

func (t *tx) firstReferencingShadowFK(name string, excludeSelf bool) (string, string) {
	var bestTable, bestFK string
	t.forEachEffectiveTableLocked(func(tblName string, tbl *table) bool {
		if (excludeSelf && tblName == name) || tbl.meta == nil {
			return true
		}
		if bestTable != "" && tblName >= bestTable {
			return true
		}
		for _, fk := range tbl.meta.ForeignKeys {
			if fk.RefTable == name {
				bestTable, bestFK = tblName, fk.Name
				break
			}
		}
		return true
	})
	return bestTable, bestFK
}

func (t *tx) stageDropTable(
	ctx context.Context,
	statement *query.DMLStatement,
) (sqldriver.Result, error) {
	drop := statement.Tree().DropTable
	name := drop.Table
	d := t.conn.db
	if err := lockContext(ctx, &d.mu); err != nil {
		return nil, err
	}
	defer d.mu.Unlock()
	d.drainPendingConflictsLocked()
	if d.closed {
		return nil, sqldriver.ErrBadConn
	}
	if _, isView := t.views[name]; isView {
		return nil, wrongViewTableTarget(statement.Tree(), t.views)
	}
	if err := wrongPropertyGraphTableTarget(statement.Tree(), t.effectivePropertyGraphsLocked()); err != nil {
		return nil, err
	}
	tbl, exists := t.effectiveTableLocked(name)
	if !exists {
		if drop.IfExists {
			return result{}, nil
		}
		return nil, fmt.Errorf("%w: %q", ErrTableNotFound, name)
	}
	if tbl.meta.isMaterializedView() {
		return nil, wrongMaterializedViewTableTarget(statement.Tree(), t.effectiveTablesLocked())
	}
	if !drop.Cascade {
		if dep := t.firstDependentShadowView(name, false); dep != "" {
			return nil, fmt.Errorf(
				"%w: table %q is required by view %q; DROP dependent views first",
				ErrDependentObjects, name, dep,
			)
		}
	}
	if !drop.Cascade {
		if dep := firstDependentPropertyGraph(t.effectivePropertyGraphsLocked(), name); dep != "" {
			return nil, fmt.Errorf(
				"%w: table %q is required by property graph %q; drop the property graph or use DROP TABLE ... CASCADE",
				ErrDependentObjects, name, dep,
			)
		}
	}
	if !drop.Cascade {
		if childTable, fkName := t.firstReferencingShadowFK(name, true); childTable != "" {
			return nil, fmt.Errorf(
				"%w: table %q is referenced by foreign key constraint %q on table %q; drop the constraint or use DROP TABLE ... CASCADE",
				ErrDependentObjects, name, fkName, childTable,
			)
		}
	}

	if err := t.prepareSavepointsForDDL(); err != nil {
		return nil, err
	}
	ddl := t.ensureDDLState()
	t.recordBaseTableLocked(name)

	// If CASCADE, remove referencing foreign keys from shadow copies of child tables.
	if drop.Cascade {
		if depViews := dependentViews(t.views, name, false); len(depViews) != 0 {
			t.ensureViewsClonedLocked()
			for _, dep := range depViews {
				t.recordBaseViewLocked(dep)
				delete(t.views, dep)
				ddl.markViewDropped(dep)
			}
		}
		var dropGraphs []string
		for gName, gMeta := range t.effectivePropertyGraphsLocked() {
			if gMeta != nil && (gMeta.Vertices == name || gMeta.Edges == name) {
				dropGraphs = append(dropGraphs, gName)
			}
		}
		if len(dropGraphs) > 0 {
			slices.Sort(dropGraphs)
			for _, gName := range dropGraphs {
				t.recordBasePropertyGraphLocked(gName)
				graphs := t.ensurePropertyGraphsClonedLocked()
				delete(graphs, gName)
				ddl.markGraphDropped(gName)
			}
		}
		var fkChildTables []string
		t.forEachEffectiveTableLocked(func(otherName string, otherTbl *table) bool {
			if otherName == name || otherTbl.meta == nil || len(otherTbl.meta.ForeignKeys) == 0 {
				return true
			}
			for _, fk := range otherTbl.meta.ForeignKeys {
				if fk.RefTable == name {
					fkChildTables = append(fkChildTables, otherName)
					return true
				}
			}
			return true
		})
		slices.Sort(fkChildTables)
		for _, otherName := range fkChildTables {
			otherState, err := t.ensureShadowTableMaterializedLocked(ctx, otherName)
			if err != nil {
				return nil, err
			}
			t.recordBaseTableLocked(otherName)
			cloned := cloneShadowTable(otherState.incarnation)
			var remaining []foreignKeyMeta
			for _, fk := range cloned.meta.ForeignKeys {
				if fk.RefTable != name {
					remaining = append(remaining, fk)
				}
			}
			cloned.meta.ForeignKeys = remaining
			otherState.incarnation = cloned
			info, ok := ddl.tableInfo(otherName)
			if !ok {
				info = txShadowTableMeta{originName: otherName}
			}
			info.altered = true
			ddl.setTableInfo(otherName, info)
		}
	}

	// Track whether an original committed table needs to be dropped on commit.
	origName := name
	if info, ok := ddl.tableInfo(name); ok {
		origName = info.originName
	}
	if origName != "" {
		rec := ddl.tables.getOrAdd(origName)
		rec.flags |= ddlTableDroppedOrig
		if drop.Cascade {
			rec.flags |= ddlTableDroppedCascade
		}
	}

	// Retain any snapshot from t.tables[name] so ROLLBACK TO SAVEPOINT can restore it.
	if st := t.tables[name]; st != nil {
		if st.snapshot != nil {
			ddl.retainedSnapshots = appendUniqueSnapshot(ddl.retainedSnapshots, st.snapshot)
		}
		delete(t.tables, name)
	}
	ddl.markTableDropped(name)

	for _, seqName := range t.ownedSequencesLocked(name, "") {
		t.dropSequenceLocked(seqName)
	}

	ddl.opCount++
	return result{}, nil
}

// visitVisibleTxRows streams every currently visible (key, doc) pair of state.
// validateVisibleRowsUnique checks that no two rows the transaction sees
// share a non-null tuple of idx.
func validateVisibleRowsUnique(state *txTable, idx indexMeta) error {
	compiled, err := compileUniqueIndexes([]indexMeta{idx})
	if err != nil {
		return err
	}
	var seenTuples bytemap.Set
	var tupleBuf []byte
	return visitVisibleTxRows(state, func(_ string, doc []byte) error {
		var found bool
		var kErr error
		tupleBuf, found, kErr = appendUniqueTupleKey(tupleBuf[:0], doc, compiled[0])
		if kErr != nil || !found {
			return kErr
		}
		if !seenTuples.Add(tupleBuf) {
			return fmt.Errorf("%w: index %q found duplicate existing values", ErrUniqueConstraint, idx.Name)
		}
		return nil
	})
}

// validateVisibleRowsForForeignKeyLocked checks every row the transaction
// sees in childName against fk's parent, as ALTER TABLE ... ADD FOREIGN KEY
// does outside a transaction. Parent lookups include the transaction's own
// writes. The caller holds db.mu.
func (t *tx) validateVisibleRowsForForeignKeyLocked(ctx context.Context, childName string, state *txTable, fk foreignKeyMeta) error {
	check, done, err := t.foreignKeyRowCheck(childName, fk)
	if err != nil {
		return err
	}
	defer done()
	rows := 0
	return visitVisibleTxRows(state, func(_ string, doc []byte) error {
		if rows&1023 == 0 {
			if err := contextCheckpoint(ctx); err != nil {
				return err
			}
		}
		rows++
		return check(doc)
	})
}

// foreignKeyRowCheck returns the check that one row of childName has its
// parent under fk, and the release of what the check holds.
func (t *tx) foreignKeyRowCheck(childName string, fk foreignKeyMeta) (check func([]byte) error, done func(), err error) {
	paths, err := compileFKPointers(fk.Columns)
	if err != nil {
		return nil, nil, err
	}
	plan := newFKMutationPlan(t.conn.db, t, t.conn.exprEnv())
	raw := make([][]byte, 0, store.MaxIndexColumns)
	return func(doc []byte) error {
		values, null, err := extractFKRawValues(doc, paths, raw[:0])
		if err != nil || null {
			return err
		}
		exists, err := plan.parentTupleExists(fk.RefTable, fk.RefColumns, values)
		if err != nil {
			return err
		}
		if !exists {
			return fkViolationError(childName, fk.Name, fk.RefTable)
		}
		return nil
	}, plan.close, nil
}

func visitVisibleTxRows(state *txTable, visit func(key string, doc []byte) error) error {
	if state == nil {
		return nil
	}
	if state.snapshot != nil && !state.truncated {
		if err := rangeTableSnapshotRaw(state.incarnation, state.snapshot, state.limits.MaxKeyBytes, func(key, doc []byte) error {
			ks := string(key)
			if m, shadowed := state.writes.get(ks); shadowed {
				if m.remove {
					return nil
				}
				return visit(ks, m.document())
			}
			return visit(ks, doc)
		}); err != nil {
			return err
		}
	}
	for wi := range state.writes.count() {
		key, m := state.writes.at(wi)
		if m.remove || (m.existed && !state.truncated) {
			continue
		}
		if err := visit(key, m.document()); err != nil {
			return err
		}
	}
	return nil
}

func (t *tx) stageAlterTable(
	ctx context.Context,
	statement *query.DMLStatement,
) (sqldriver.Result, error) {
	definition, err := statement.LowerAlterTable()
	if err != nil {
		return nil, err
	}
	alt := statement.Tree().AlterTable
	d := t.conn.db
	if err := lockContext(ctx, &d.mu); err != nil {
		return nil, err
	}
	defer d.mu.Unlock()
	d.drainPendingConflictsLocked()
	if d.closed {
		return nil, sqldriver.ErrBadConn
	}
	if _, isView := t.views[definition.Table]; isView {
		return nil, wrongViewTableTarget(statement.Tree(), t.views)
	}
	if err := wrongPropertyGraphTableTarget(statement.Tree(), t.effectivePropertyGraphsLocked()); err != nil {
		return nil, err
	}
	tbl, ok := t.effectiveTableLocked(definition.Table)
	if !ok {
		if definition.IfExists {
			return result{}, nil
		}
		return nil, fmt.Errorf("%w: %q", ErrTableNotFound, definition.Table)
	}
	if tbl.meta.isMaterializedView() {
		return nil, wrongMaterializedViewTableTarget(statement.Tree(), t.effectiveTablesLocked())
	}

	if len(tbl.meta.Triggers) > 0 {
		return nil, errTriggerDependency
	}
	// Ensure table is materialized into t.tables before mutating.
	if err := t.prepareSavepointsForDDL(); err != nil {
		return nil, err
	}
	state, err := t.ensureShadowTableMaterializedLocked(ctx, definition.Table)
	if err != nil {
		return nil, err
	}
	t.recordBaseTableLocked(definition.Table)

	cur := state.incarnation
	nextTable := cloneShadowTable(cur)
	nextMeta := nextTable.meta
	nextSchema := nextTable.schema
	var rowRewrites []stagedTxMutation
	var added *addedColumn
	var run *rewriteRun
	var dropOwnedCol string
	var renameColOld, renameColNew string

	switch definition.Action {
	case sqlast.AlterAddColumn:
		schema, noOp, err := compileAddedColumnSchema(nextMeta, definition.Field, definition.IfNotExists)
		if err != nil || noOp {
			return result{}, err
		}
		if alt.Column.HasGenerated {
			if err := validateAddedGeneratedColumn(nextMeta.Schema, alt.Column); err != nil {
				return nil, err
			}
		}
		if added, err = newAddedColumn(&alt.Column, t.conn.exprEnv()); err != nil {
			return nil, err
		}
		if added.ownsSequence() {
			name := t.allocateShadowSequenceNameLocked(definition.Table, added.key, nil)
			if err := added.newSequence(name, definition.Table); err != nil {
				return nil, err
			}
		}
		prevMeta := nextMeta.Schema
		nextMeta.Schema = schemaMetaFrom(schema)
		preserveSchemaFieldMetadata(nextMeta.Schema, prevMeta)
		nextSchema = schema
		nextTable.schema = schema
		added.declare(nextMeta)
		if err := added.prepare(nextMeta); err != nil {
			return nil, err
		}
		var checkForeignKey func([]byte) error
		if alt.Column.ForeignKey != nil {
			fk, err := t.buildShadowForeignKeyMetaLocked(definition.Table, nextMeta, *alt.Column.ForeignKey, nextMeta.ForeignKeys)
			if err != nil {
				return nil, err
			}
			check, done, err := t.foreignKeyRowCheck(definition.Table, fk)
			if err != nil {
				return nil, err
			}
			defer done()
			checkForeignKey = check
			nextMeta.ForeignKeys = append(nextMeta.ForeignKeys, fk)
		}
		// Every row is rewritten and checked before any is staged, so a row
		// that fails leaves the transaction as it was.
		run = &rewriteRun{catalog: d.path}
		defer run.close()
		if err := visitVisibleTxRows(state, func(key string, document []byte) error {
			if err := contextCheckpoint(ctx); err != nil {
				return err
			}
			row, err := added.rewrite(document, nextSchema, state.limits.MaxDocumentBytes)
			if err != nil {
				return err
			}
			if checkForeignKey != nil {
				if err := checkForeignKey(row); err != nil {
					return err
				}
			}
			if bytes.Equal(row, document) {
				return nil
			}
			return run.add(key, row)
		}); err != nil {
			return nil, err
		}

	case sqlast.AlterDropColumn:
		if definition.Field.Path == nextMeta.PrimaryKey {
			return nil, fmt.Errorf("%w: ALTER TABLE cannot drop primary key column %q", ErrDependentObjects, definition.Field.Path)
		}
		var depErr error
		t.forEachEffectiveTableLocked(func(otherName string, otherTbl *table) bool {
			if otherTbl.meta == nil {
				return true
			}
			for _, fk := range otherTbl.meta.ForeignKeys {
				if fk.RefTable == definition.Table && slices.Contains(fk.RefColumns, definition.Field.Path) {
					depErr = fmt.Errorf(
						"%w: cannot drop column %q of table %q because foreign key constraint %q on table %q depends on it",
						ErrDependentObjects, strings.TrimPrefix(definition.Field.Path, "/"), definition.Table, fk.Name, otherName,
					)
					return false
				}
			}
			return true
		})
		if depErr != nil {
			return nil, depErr
		}
		if genCol := columnReferencedByGenerated(nextMeta, definition.Field.Path); genCol != "" {
			return nil, fmt.Errorf(
				"%w: cannot drop column %q of table %q because generated column %q depends on it",
				ErrDependentObjects, strings.TrimPrefix(definition.Field.Path, "/"), definition.Table, genCol,
			)
		}
		schema, noOp, err := compileMutatedColumnSchema(nextMeta, definition.Field.Path, definition.IfExists, func(fields []store.SchemaField, idx int) ([]store.SchemaField, error) {
			return append(fields[:idx], fields[idx+1:]...), nil
		})
		if err != nil || noOp {
			return result{}, err
		}
		prevMeta := nextMeta.Schema
		nextMeta.Schema = schemaMetaFrom(schema)
		preserveSchemaFieldMetadata(nextMeta.Schema, prevMeta)
		nextSchema = schema
		nextTable.schema = schema
		var ok bool
		dropOwnedCol, ok = unescapeTopLevelPointerKey(definition.Field.Path)
		if !ok {
			return nil, fmt.Errorf("vibedb: DROP COLUMN requires a top-level field")
		}

	case sqlast.AlterSetNotNull:
		schema, noOp, err := compileMutatedColumnSchema(nextMeta, definition.Field.Path, false, func(fields []store.SchemaField, idx int) ([]store.SchemaField, error) {
			fields[idx].Required = true
			fields[idx].Types &^= store.SchemaNull
			return fields, nil
		})
		if err != nil || noOp {
			return result{}, err
		}
		var tape []vibejson.IndexEntry
		if err := visitVisibleTxRows(state, func(_ string, doc []byte) error {
			return validateDocument(schema, doc, state.limits.MaxDocumentBytes, &tape)
		}); err != nil {
			return nil, err
		}
		prevMeta := nextMeta.Schema
		nextMeta.Schema = schemaMetaFrom(schema)
		preserveSchemaFieldMetadata(nextMeta.Schema, prevMeta)
		nextSchema = schema
		nextTable.schema = schema

	case sqlast.AlterDropNotNull:
		if definition.Field.Path == nextMeta.PrimaryKey {
			return nil, fmt.Errorf("%w: ALTER TABLE cannot drop NOT NULL on primary key column %q", ErrInvalidTableDefinition, definition.Field.Path)
		}
		schema, noOp, err := compileMutatedColumnSchema(nextMeta, definition.Field.Path, false, func(fields []store.SchemaField, idx int) ([]store.SchemaField, error) {
			fields[idx].Required = false
			fields[idx].Types |= store.SchemaNull
			return fields, nil
		})
		if err != nil || noOp {
			return result{}, err
		}
		prevMeta := nextMeta.Schema
		nextMeta.Schema = schemaMetaFrom(schema)
		preserveSchemaFieldMetadata(nextMeta.Schema, prevMeta)
		nextSchema = schema
		nextTable.schema = schema

	case sqlast.AlterSetType:
		schema, noOp, err := compileMutatedColumnSchema(nextMeta, definition.Field.Path, false, func(fields []store.SchemaField, idx int) ([]store.SchemaField, error) {
			newTypes := definition.Field.Types
			if !fields[idx].Required {
				newTypes |= store.SchemaNull
			}
			fields[idx].Types = newTypes
			return fields, nil
		})
		if err != nil || noOp {
			return result{}, err
		}
		before := &tableMeta{Schema: nextMeta.Schema}
		prevMeta := nextMeta.Schema
		nextMeta.Schema = schemaMetaFrom(schema)
		preserveSchemaFieldMetadata(nextMeta.Schema, prevMeta)
		if alt != nil {
			for i := range nextMeta.Schema.Fields {
				if nextMeta.Schema.Fields[i].Path == definition.Field.Path {
					nextMeta.Schema.Fields[i].ExactNumeric = alt.Column.ExactNumeric
					nextMeta.Schema.Fields[i].SQLType = alt.Column.SQLType
					break
				}
			}
		}
		// A new typed input function (an integer width, a date/time type)
		// assigns every visible row again, exactly as an INSERT would.
		reassign := typedAssignmentChanged(before, nextMeta)
		nextMeta.compiledConstraints.Store(nil) // compiled for the old layout
		var tape []vibejson.IndexEntry
		if err := visitVisibleTxRows(state, func(key string, doc []byte) error {
			if reassign {
				assigned, err := applyGeneratedColumns(append([]byte(nil), doc...), nextMeta, state.limits.MaxDocumentBytes, false)
				if err != nil {
					return err
				}
				if !bytes.Equal(assigned, doc) {
					rowRewrites = append(rowRewrites, stagedTxMutation{key: key, document: assigned})
				}
				doc = assigned
			}
			return validateDocument(schema, doc, state.limits.MaxDocumentBytes, &tape)
		}); err != nil {
			return nil, err
		}
		nextSchema = schema
		nextTable.schema = schema

	case sqlast.AlterRenameColumn:
		if definition.Field.Path == nextMeta.PrimaryKey {
			return nil, fmt.Errorf("vibedb: ALTER TABLE cannot rename primary key column %q", definition.Field.Path)
		}
		if genCol := columnReferencedByGenerated(nextMeta, definition.Field.Path); genCol != "" {
			return nil, fmt.Errorf(
				"%w: cannot rename column %q of table %q because generated column %q depends on it",
				ErrDependentObjects, strings.TrimPrefix(definition.Field.Path, "/"), definition.Table, genCol,
			)
		}
		newPtr := string(appendUpdateColumnPointer(nil, definition.NewName))
		var renamedMeta schemaFieldMeta
		if nextMeta.Schema != nil {
			for _, f := range nextMeta.Schema.Fields {
				if f.Path == definition.Field.Path {
					renamedMeta = f
					break
				}
			}
		}
		schema, noOp, err := compileMutatedColumnSchema(nextMeta, definition.Field.Path, false, func(fields []store.SchemaField, idx int) ([]store.SchemaField, error) {
			for i := range fields {
				if fields[i].Path == newPtr {
					return nil, fmt.Errorf("%w: %q", ErrColumnExists, newPtr)
				}
			}
			fields[idx].Path = newPtr
			return fields, nil
		})
		if err != nil || noOp {
			return result{}, err
		}
		prevMeta := nextMeta.Schema
		nextMeta.Schema = schemaMetaFrom(schema)
		preserveSchemaFieldMetadata(nextMeta.Schema, prevMeta)
		for i := range nextMeta.Schema.Fields {
			if nextMeta.Schema.Fields[i].Path == newPtr {
				nextMeta.Schema.Fields[i].DefaultSQL = renamedMeta.DefaultSQL
				nextMeta.Schema.Fields[i].Identity = renamedMeta.Identity
				nextMeta.Schema.Fields[i].IdentitySequence = renamedMeta.IdentitySequence
				nextMeta.Schema.Fields[i].GeneratedExpr = renamedMeta.GeneratedExpr
				nextMeta.Schema.Fields[i].ExactNumeric = renamedMeta.ExactNumeric
				nextMeta.Schema.Fields[i].SQLType = renamedMeta.SQLType
				break
			}
		}
		nextSchema = schema
		nextTable.schema = schema
		var ok bool
		renameColOld, ok = unescapeTopLevelPointerKey(definition.Field.Path)
		if !ok {
			return nil, fmt.Errorf("vibedb: RENAME COLUMN requires a top-level field")
		}
		renameColNew = definition.NewName
		for i := range nextMeta.Indexes {
			for j, path := range nextMeta.Indexes[i].Paths {
				if path == definition.Field.Path {
					nextMeta.Indexes[i].Paths[j] = newPtr
				}
			}
		}
		for i := range nextMeta.ForeignKeys {
			for j := range nextMeta.ForeignKeys[i].Columns {
				if nextMeta.ForeignKeys[i].Columns[j] == definition.Field.Path {
					nextMeta.ForeignKeys[i].Columns[j] = newPtr
				}
			}
		}

	case sqlast.AlterSetDefault:
		if alt != nil && nextMeta.Schema != nil && alt.Column.Path != nil {
			ptr := string(alt.Column.Path.AppendPointer(nil))
			for i := range nextMeta.Schema.Fields {
				if nextMeta.Schema.Fields[i].Path == ptr {
					if nextMeta.Schema.Fields[i].GeneratedExpr != "" {
						return nil, fmt.Errorf("%w: column %q is a generated column and cannot have a DEFAULT", ErrInvalidTableDefinition, strings.TrimPrefix(ptr, "/"))
					}
					if nextMeta.Schema.Fields[i].Identity != "" {
						return nil, fmt.Errorf("%w: column %q is an identity column and cannot have a DEFAULT", ErrInvalidTableDefinition, strings.TrimPrefix(ptr, "/"))
					}
					nextMeta.Schema.Fields[i].DefaultSQL = alt.Column.DefaultSQL
					nextMeta.invalidateCompiledConstraints()
					break
				}
			}
		}

	case sqlast.AlterDropDefault:
		if alt != nil && nextMeta.Schema != nil && alt.Column.Path != nil {
			ptr := string(alt.Column.Path.AppendPointer(nil))
			for i := range nextMeta.Schema.Fields {
				if nextMeta.Schema.Fields[i].Path == ptr {
					if nextMeta.Schema.Fields[i].GeneratedExpr != "" {
						return nil, fmt.Errorf("%w: column %q is a generated column and cannot drop DEFAULT", ErrInvalidTableDefinition, strings.TrimPrefix(ptr, "/"))
					}
					if nextMeta.Schema.Fields[i].Identity != "" {
						return nil, fmt.Errorf("%w: column %q is an identity column and cannot drop DEFAULT", ErrInvalidTableDefinition, strings.TrimPrefix(ptr, "/"))
					}
					nextMeta.Schema.Fields[i].DefaultSQL = ""
					nextMeta.invalidateCompiledConstraints()
					break
				}
			}
		}

	case sqlast.AlterAddConstraint:
		if alt != nil && (len(alt.PrimaryKey) > 0 || alt.Exclude != nil) {
			return nil, sqlast.NewFeatureNotSupportedError("ALTER TABLE", 0, "adding a primary key or EXCLUDE constraint inside a transaction is not supported")
		}
		if alt != nil && len(alt.UniqueColumns) > 0 {
			idx, err := uniqueConstraintIndex(definition.Table, alt.NewName, alt.UniqueColumns, nextMeta)
			if err != nil {
				return nil, err
			}
			if err := d.cluster.validateUniqueIndexLocality(definition.Table, idx.Name, idx.Paths); err != nil {
				return nil, err
			}
			if err := validateVisibleRowsUnique(state, idx); err != nil {
				return nil, err
			}
			nextMeta.Indexes = append(nextMeta.Indexes, idx)
		}
		if alt != nil {
			if alt.ForeignKey != nil {
				fk, fkErr := t.buildShadowForeignKeyMetaLocked(definition.Table, nextMeta, *alt.ForeignKey, nextMeta.ForeignKeys)
				if fkErr != nil {
					return nil, fkErr
				}
				if err := t.validateVisibleRowsForForeignKeyLocked(ctx, definition.Table, state, fk); err != nil {
					return nil, err
				}
				nextMeta.ForeignKeys = append(nextMeta.ForeignKeys, fk)
			} else if alt.Column.CheckSQL != "" {
				nextMeta.addCheckConstraint(alt.NewName, alt.Column.CheckSQL)
				if err := nextMeta.validateRules(); err != nil {
					return nil, err
				}
				if err := visitVisibleTxRows(state, func(_ string, doc []byte) error {
					return validateCheckConstraints(nextMeta, doc, t.conn.sqlClock())
				}); err != nil {
					return nil, err
				}
			}
		}

	case sqlast.AlterDropConstraint:
		if alt != nil {
			cname := alt.NewName
			found := false
			for i := range nextMeta.ForeignKeys {
				if nextMeta.ForeignKeys[i].Name == cname {
					nextMeta.ForeignKeys = append(nextMeta.ForeignKeys[:i], nextMeta.ForeignKeys[i+1:]...)
					found = true
					break
				}
			}
			if !found && nextMeta.dropCheckConstraint(cname) {
				found = true
			}
			if !found {
				if definition.IfExists || alt.IfExists {
					return result{}, nil
				}
				return nil, fmt.Errorf("%w: constraint %q of relation %q does not exist", ErrConstraintNotFound, cname, definition.Table)
			}
		}

	case sqlast.AlterRenameConstraint:
		if alt != nil {
			oldName, newName := alt.OldName, alt.NewName
			if nextMeta.hasConstraintName(newName) {
				return nil, fmt.Errorf("%w: constraint %q for relation %q already exists", ErrConstraintExists, newName, definition.Table)
			}
			renamed := false
			for i := range nextMeta.ForeignKeys {
				if nextMeta.ForeignKeys[i].Name == oldName {
					nextMeta.ForeignKeys[i].Name = newName
					renamed = true
					break
				}
			}
			if !renamed && nextMeta.renameCheckConstraint(oldName, newName) {
				renamed = true
			}
			if !renamed {
				return nil, fmt.Errorf("%w: constraint %q of relation %q does not exist", ErrConstraintNotFound, oldName, definition.Table)
			}
		}

	case sqlast.AlterRenameTable:
		if _, exists := t.effectiveTableLocked(definition.NewName); exists {
			return nil, fmt.Errorf("%w: %q", ErrTableExists, definition.NewName)
		}
		if _, exists := t.views[definition.NewName]; exists {
			return nil, fmt.Errorf("%w: %q", ErrTableExists, definition.NewName)
		}
		if _, exists := t.effectivePropertyGraphsLocked()[definition.NewName]; exists {
			return nil, fmt.Errorf("%w: relation %q is a property graph", ErrTableExists, definition.NewName)
		}
		if err := checkPropertyGraphsForTableAlter(t.effectivePropertyGraphsLocked(), definition.Table, sqlast.AlterRenameTable, "", nextMeta, func(other string) *tableMeta {
			if ot, ok := t.effectiveTableLocked(other); ok {
				return ot.meta
			}
			return nil
		}, true); err != nil {
			return nil, err
		}
		ddl := t.ensureDDLState()
		t.recordBaseTableLocked(definition.NewName)
		info, hasInfo := ddl.tableInfo(definition.Table)
		if !hasInfo {
			info = txShadowTableMeta{originName: definition.Table}
		}
		info.altered = true
		if info.renamedFrom == "" {
			info.renamedFrom = definition.Table
		}
		ddl.markTableDropped(definition.Table)
		ddl.unmarkTableDropped(definition.NewName)
		ddl.setTableInfo(definition.NewName, info)

		state.name = definition.NewName
		delete(t.tables, definition.Table)
		t.tables[definition.NewName] = state
		// Update FK references in other shadow tables pointing to definition.Table.
		var fkChildTables []string
		t.forEachEffectiveTableLocked(func(otherName string, otherTbl *table) bool {
			if otherName == definition.Table || otherTbl.meta == nil {
				return true
			}
			for _, fk := range otherTbl.meta.ForeignKeys {
				if fk.RefTable == definition.Table {
					fkChildTables = append(fkChildTables, otherName)
					return true
				}
			}
			return true
		})
		slices.Sort(fkChildTables)
		for _, otherName := range fkChildTables {
			otherState, err := t.ensureShadowTableMaterializedLocked(ctx, otherName)
			if err != nil {
				return nil, err
			}
			t.recordBaseTableLocked(otherName)
			otherCloned := cloneShadowTable(otherState.incarnation)
			for i := range otherCloned.meta.ForeignKeys {
				if otherCloned.meta.ForeignKeys[i].RefTable == definition.Table {
					otherCloned.meta.ForeignKeys[i].RefTable = definition.NewName
				}
			}
			otherState.incarnation = otherCloned
			otherInfo, ok := ddl.tableInfo(otherName)
			if !ok {
				otherInfo = txShadowTableMeta{originName: otherName}
			}
			otherInfo.altered = true
			ddl.setTableInfo(otherName, otherInfo)
		}
		ddl.opCount++
		return result{}, nil

	case sqlast.AlterOwnerTo:
		if alt != nil {
			if err := t.conn.checkOwnerChangeAllowed(alt.NewName, "ALTER TABLE OWNER TO"); err != nil {
				return nil, err
			}
		}
		return result{}, nil

	default:
		return nil, fmt.Errorf("vibedb: unsupported ALTER TABLE action %d", definition.Action)
	}

	if err := nextTable.initColumnarLayout(); err != nil {
		return nil, err
	}
	if err := durable.ValidateOptions(durableOptions(nextTable)); err != nil {
		return nil, fmt.Errorf("vibedb: ALTER TABLE %q cannot be represented durably: %w", definition.Table, err)
	}
	nextLimits, err := tableMutationLimits(nextTable)
	if err != nil {
		return nil, err
	}
	nextLimits = stagedTransactionLimits(nextTable, nextLimits)

	// Transform visible rows before publishing the replacement schema. Existing
	// staged writes take precedence over the snapshot. No mutation becomes
	// visible if a row, cancellation or the statement budget stops the scan.
	if dropOwnedCol != "" || renameColOld != "" {
		transform := schemaDDLTransform{dropKey: dropOwnedCol, renameOldKey: renameColOld, renameNewKey: renameColNew}
		limit := t.conn.exec.Options.IntermediateBytes
		if limit == 0 {
			limit = query.DefaultIntermediateBytes
		}
		var used int64
		var tape []vibejson.IndexEntry
		if err := visitVisibleTxRows(state, func(key string, doc []byte) error {
			if err := contextCheckpoint(ctx); err != nil {
				return err
			}
			updated, err := transform.copyDocument(doc, nextLimits.MaxDocumentBytes)
			if err != nil {
				return err
			}
			if bytes.Equal(doc, updated) {
				return nil
			}
			if err := validateDocument(nextSchema, updated, nextLimits.MaxDocumentBytes, &tape); err != nil {
				return err
			}
			used = insertSelectSaturatedAdd(used, insertSelectStagedRowBytes(updated, key, tape))
			if limit >= 0 && used > limit {
				return &query.IntermediateBudgetError{Resource: "ALTER TABLE row rewrites", Bytes: used, Limit: limit}
			}
			rowRewrites = append(rowRewrites, stagedTxMutation{key: key, document: updated})
			return nil
		}); err != nil {
			return nil, err
		}
	}
	if err := t.resolveStagedMutationsContext(ctx, state, rowRewrites); err != nil {
		return nil, err
	}
	switch definition.Action {
	case sqlast.AlterDropColumn, sqlast.AlterRenameColumn, sqlast.AlterSetType, sqlast.AlterDropNotNull, sqlast.AlterDropConstraint:
		if err := checkPropertyGraphsForTableAlter(t.effectivePropertyGraphsLocked(), definition.Table, definition.Action, definition.Field.Path, nextMeta, func(other string) *tableMeta {
			if ot, ok := t.effectiveTableLocked(other); ok {
				return ot.meta
			}
			return nil
		}, true); err != nil {
			return nil, err
		}
	}

	// Apply validated mutations into tx shadow state.
	ddl := t.ensureDDLState()
	state.incarnation = nextTable
	state.schema = nextSchema
	state.uniqueIndexes = cloneUniqueIndexMeta(nextMeta.Indexes)
	state.limits = nextLimits

	if err := t.applyResolvedMutations(state, rowRewrites); err != nil {
		return nil, err
	}
	if err := run.each(func(rows []stagedTxMutation) error {
		// Only I/O can fail here, and it ends the transaction: the schema has
		// already changed and some rows may be staged.
		if err := t.resolveStagedMutationsContext(context.WithoutCancel(ctx), state, rows); err != nil {
			return err
		}
		return t.applyResolvedMutations(state, rows)
	}); err != nil {
		t.stagingErr = err
		return nil, err
	}
	if added != nil && added.sequence != nil {
		t.putSequenceLocked(added.sequence)
	}
	if dropOwnedCol != "" {
		for _, seqName := range t.ownedSequencesLocked(definition.Table, dropOwnedCol) {
			t.dropSequenceLocked(seqName)
		}
	}
	if renameColOld != "" && renameColNew != "" {
		for _, seqName := range t.ownedSequencesLocked(definition.Table, renameColOld) {
			t.recordBaseSequenceLocked(seqName)
			renamed := *t.sequenceLocked(seqName)
			renamed.column = renameColNew
			ddl.seqs.getOrAdd(seqName).shadow = &renamed
		}
	}
	info, hasInfo := ddl.tableInfo(definition.Table)
	if !hasInfo {
		info = txShadowTableMeta{originName: definition.Table}
	}
	info.altered = true
	ddl.setTableInfo(definition.Table, info)
	ddl.opCount++
	return result{}, nil
}

func (t *tx) stageCreateIndex(
	ctx context.Context,
	statement *query.DMLStatement,
) (sqldriver.Result, error) {
	definition, err := statement.LowerIndex()
	if err != nil {
		return nil, err
	}
	if err := validateIndexDefinition(definition); err != nil {
		return nil, err
	}
	d := t.conn.db
	if err := lockContext(ctx, &d.mu); err != nil {
		return nil, err
	}
	defer d.mu.Unlock()
	d.drainPendingConflictsLocked()
	if d.closed {
		return nil, sqldriver.ErrBadConn
	}
	if _, isView := t.views[definition.Table]; isView {
		return nil, wrongViewTableTarget(statement.Tree(), t.views)
	}
	if err := wrongPropertyGraphTableTarget(statement.Tree(), t.effectivePropertyGraphsLocked()); err != nil {
		return nil, err
	}
	tbl, exists := t.effectiveTableLocked(definition.Table)
	if !exists {
		return nil, fmt.Errorf("%w: %q", ErrTableNotFound, definition.Table)
	}
	if definition.Unique {
		if err := d.cluster.validateUniqueIndexLocality(
			definition.Table, definition.Definition.Name, definition.Definition.Paths,
		); err != nil {
			return nil, err
		}
	}
	for _, index := range tbl.meta.Indexes {
		if index.Name == definition.Definition.Name {
			if definition.IfNotExists {
				return result{}, nil
			}
			return nil, fmt.Errorf("%w: %q", ErrIndexExists, index.Name)
		}
	}

	if err := t.prepareSavepointsForDDL(); err != nil {
		return nil, err
	}
	state, err := t.ensureShadowTableMaterializedLocked(ctx, definition.Table)
	if err != nil {
		return nil, err
	}
	t.recordBaseTableLocked(definition.Table)

	nextTable := cloneShadowTable(state.incarnation)
	newIdx := indexMeta{
		Name:   definition.Definition.Name,
		Paths:  append([]string(nil), definition.Definition.Paths...),
		Unique: definition.Unique,
		Method: indexDefinitionMethod(definition),
	}
	nextTable.meta.Indexes = append(nextTable.meta.Indexes, newIdx)
	if err := durable.ValidateOptions(durableOptions(nextTable)); err != nil {
		return nil, fmt.Errorf("vibedb: CREATE INDEX %q cannot be represented durably: %w", definition.Definition.Name, err)
	}

	// If UNIQUE, validate uniqueness across all currently visible rows in tx.
	if definition.Unique {
		if err := validateVisibleRowsUnique(state, newIdx); err != nil {
			return nil, err
		}
	}

	nextLimits, err := tableMutationLimits(nextTable)
	if err != nil {
		return nil, err
	}

	ddl := t.ensureDDLState()
	state.incarnation = nextTable
	state.uniqueIndexes = cloneUniqueIndexMeta(nextTable.meta.Indexes)
	state.limits = nextLimits
	info, hasInfo := ddl.tableInfo(definition.Table)
	if !hasInfo {
		info = txShadowTableMeta{originName: definition.Table}
	}
	info.altered = true
	ddl.setTableInfo(definition.Table, info)
	ddl.opCount++
	return result{}, nil
}

func (t *tx) resolveShadowDropIndexLocked(drop *sqlast.DropIndexStmt) (string, bool, error) {
	if drop == nil {
		return "", false, errors.New("vibedb: DROP INDEX has no parsed definition")
	}
	if drop.HasTable {
		tbl, exists := t.effectiveTableLocked(drop.Table)
		if !exists {
			if drop.IfExists {
				return "", false, nil
			}
			return "", false, fmt.Errorf("%w: %q", ErrTableNotFound, drop.Table)
		}
		for i := range tbl.meta.Indexes {
			if tbl.meta.Indexes[i].Name == drop.Name {
				return drop.Table, true, nil
			}
		}
		if drop.IfExists {
			return "", false, nil
		}
		return "", false, fmt.Errorf("%w: %q on table %q", ErrIndexNotFound, drop.Name, drop.Table)
	}
	var first, second string
	t.forEachEffectiveTableLocked(func(name string, tbl *table) bool {
		if tbl.meta == nil {
			return true
		}
		hasIdx := false
		for i := range tbl.meta.Indexes {
			if tbl.meta.Indexes[i].Name == drop.Name {
				hasIdx = true
				break
			}
		}
		if !hasIdx {
			return true
		}
		if first == "" || name < first {
			second, first = first, name
		} else if second == "" || name < second {
			second = name
		}
		return true
	})
	if second != "" {
		return "", false, fmt.Errorf("%w: %q exists on tables %q and %q; add ON table", ErrIndexAmbiguous, drop.Name, first, second)
	}
	if first != "" || drop.IfExists {
		return first, first != "", nil
	}
	return "", false, fmt.Errorf("%w: %q", ErrIndexNotFound, drop.Name)
}

func (t *tx) stageDropIndex(
	ctx context.Context,
	statement *query.DMLStatement,
) (sqldriver.Result, error) {
	drop := statement.Tree().DropIndex
	d := t.conn.db
	if err := lockContext(ctx, &d.mu); err != nil {
		return nil, err
	}
	defer d.mu.Unlock()
	d.drainPendingConflictsLocked()
	if d.closed {
		return nil, sqldriver.ErrBadConn
	}
	if drop.HasTable {
		if _, isView := t.views[drop.Table]; isView {
			return nil, wrongViewTableTarget(statement.Tree(), t.views)
		}
		if err := wrongPropertyGraphTableTarget(statement.Tree(), t.effectivePropertyGraphsLocked()); err != nil {
			return nil, err
		}
	}
	tableName, found, err := t.resolveShadowDropIndexLocked(drop)
	if err != nil {
		return nil, err
	}
	if !found {
		return result{}, nil
	}
	tbl, _ := t.effectiveTableLocked(tableName)
	var remaining []indexMeta
	var dropped indexMeta
	for _, idx := range tbl.meta.Indexes {
		if idx.Name == drop.Name {
			dropped = idx
			continue
		}
		remaining = append(remaining, idx)
	}
	if dropped.Unique && dropped.Method == "" {
		prospective := cloneTableMeta(tbl.meta)
		prospective.Indexes = remaining
		var depErr error
		t.forEachEffectiveTableLocked(func(otherName string, otherTbl *table) bool {
			if otherTbl.meta == nil {
				return true
			}
			for _, fk := range otherTbl.meta.ForeignKeys {
				if fk.RefTable == tableName {
					if _, _, _, stillBacked := matchUniqueBacking(prospective, fk.RefColumns); !stillBacked {
						depErr = fmt.Errorf(
							"%w: cannot drop index %q on table %q because foreign key constraint %q on table %q depends on it",
							ErrDependentObjects, drop.Name, tableName, fk.Name, otherName,
						)
						return false
					}
				}
			}
			return true
		})
		if depErr != nil {
			return nil, depErr
		}
	}

	for gName, gMeta := range t.effectivePropertyGraphsLocked() {
		if gMeta != nil && gMeta.Edges == tableName {
			hasOther := false
			for _, idx := range remaining {
				if idx.Method == "" && len(idx.Paths) == 1 && idx.Paths[0] == gMeta.Source {
					hasOther = true
					break
				}
			}
			if !hasOther {
				return nil, fmt.Errorf("%w: cannot drop index %q on table %q because property graph %q requires an exact index on %s", ErrDependentObjects, drop.Name, tableName, gName, gMeta.Source)
			}
		}
	}
	if err := t.prepareSavepointsForDDL(); err != nil {
		return nil, err
	}
	state, err := t.ensureShadowTableMaterializedLocked(ctx, tableName)
	if err != nil {
		return nil, err
	}
	t.recordBaseTableLocked(tableName)

	nextTable := cloneShadowTable(state.incarnation)
	nextTable.meta.Indexes = remaining
	nextLimits, err := tableMutationLimits(nextTable)
	if err != nil {
		return nil, err
	}

	ddl := t.ensureDDLState()
	state.incarnation = nextTable
	state.uniqueIndexes = cloneUniqueIndexMeta(remaining)
	state.limits = nextLimits
	info, hasInfo := ddl.tableInfo(tableName)
	if !hasInfo {
		info = txShadowTableMeta{originName: tableName}
	}
	info.altered = true
	ddl.setTableInfo(tableName, info)
	ddl.opCount++
	return result{}, nil
}

func (t *tx) stageTruncate(
	ctx context.Context,
	statement *query.DMLStatement,
) (sqldriver.Result, error) {
	trunc := statement.Tree().Truncate
	if trunc == nil {
		return nil, errors.New("vibedb: TRUNCATE has no parsed definition")
	}
	rawTargets := trunc.Tables
	if len(rawTargets) == 0 && trunc.Table != "" {
		rawTargets = []string{trunc.Table}
	}
	if len(rawTargets) == 0 {
		return nil, errors.New("vibedb: TRUNCATE requires at least one table")
	}

	d := t.conn.db
	if err := lockContext(ctx, &d.mu); err != nil {
		return nil, err
	}
	defer d.mu.Unlock()
	d.drainPendingConflictsLocked()
	if d.closed {
		return nil, sqldriver.ErrBadConn
	}
	targets := make([]string, 0, len(rawTargets))
	var targetSet bytemap.Set
	if len(rawTargets) > 0 {
		targetSet.Reserve(len(rawTargets))
	}
	for i, name := range rawTargets {
		if targetSet.HasString(name) {
			continue
		}
		pos := trunc.Pos
		if i < len(trunc.Positions) {
			pos = trunc.Positions[i]
		}
		if _, isView := t.views[name]; isView {
			return nil, &wrongObjectTypeError{
				operation: "TRUNCATE", name: name, actual: "view", expected: "table",
				hint: "truncate a base table instead; views are read-only", pos: pos,
			}
		}
		tbl, ok := t.effectiveTableLocked(name)
		if !ok {
			return nil, fmt.Errorf("%w: %q", ErrTableNotFound, name)
		}
		if tbl.meta.isMaterializedView() {
			return nil, &wrongObjectTypeError{
				operation: "TRUNCATE", name: name, actual: "materialized view", expected: "table",
				hint: "materialized views are read-only; use REFRESH MATERIALIZED VIEW to update their contents", pos: pos,
			}
		}
		targetSet.AddString(name)
		targets = append(targets, name)
	}

	// Check FK RESTRICT / CASCADE against effective tables.
	if trunc.Cascade {
		for i := 0; i < len(targets); i++ {
			parent := targets[i]
			t.forEachEffectiveTableLocked(func(childName string, childTbl *table) bool {
				if childTbl.meta == nil {
					return true
				}
				for _, fk := range childTbl.meta.ForeignKeys {
					if fk.RefTable == parent {
						if targetSet.AddString(childName) {
							targets = append(targets, childName)
						}
					}
				}
				return true
			})
		}
	} else {
		for _, name := range targets {
			var depErr error
			t.forEachEffectiveTableLocked(func(childName string, childTbl *table) bool {
				if childName == name || childTbl.meta == nil {
					return true
				}
				for _, fk := range childTbl.meta.ForeignKeys {
					if fk.RefTable == name {
						if !targetSet.HasString(childName) {
							depErr = fmt.Errorf(
								"%w: cannot truncate table %q referenced by foreign key constraint %q on table %q",
								ErrDependentObjects, name, fk.Name, childName,
							)
							return false
						}
					}
				}
				return true
			})
			if depErr != nil {
				return nil, depErr
			}
		}
	}

	if err := t.prepareSavepointsForDDL(); err != nil {
		return nil, err
	}
	ddl := t.ensureDDLState()
	for _, name := range targets {
		state, err := t.ensureShadowTableMaterializedLocked(ctx, name)
		if err != nil {
			return nil, err
		}
		t.recordBaseTableLocked(name)
		if state.snapshot != nil {
			ddl.retainedSnapshots = appendUniqueSnapshot(ddl.retainedSnapshots, state.snapshot)
		}
		state.truncated = true
		state.writes.clear()
		state.stagedBytes = 0
		info, hasInfo := ddl.tableInfo(name)
		if !hasInfo {
			info = txShadowTableMeta{originName: name}
		}
		info.truncated = true
		ddl.setTableInfo(name, info)
	}

	if trunc.RestartIdentity {
		for _, name := range targets {
			for _, seqName := range t.ownedSequencesLocked(name, "") {
				if err := t.alterSequenceLocked(seqName, true, restartSequence); err != nil {
					return nil, err
				}
			}
		}
	}

	ddl.opCount++
	return result{}, nil
}
