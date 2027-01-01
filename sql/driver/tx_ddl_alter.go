package driver

import (
	"bytes"
	"context"
	sqldriver "database/sql/driver"
	"fmt"
	"slices"
	"strings"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/store"
	vibejson "github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibekit/bytemap"
)

type alterTableOp struct {
	tx           *tx
	ctx          context.Context
	db           *database
	def          query.AlterTableDefinition
	alt          *sqlast.AlterTableStmt
	state        *txTable
	nextTable    *table
	nextMeta     *tableMeta
	rowRewrites  []stagedTxMutation
	added        *addedColumn
	run          *rewriteRun
	fkDone       func()
	dropOwnedCol string
	dropColPath  string
	renameColOld string
	renameColNew string
}

func (op *alterTableOp) close() {
	if op.run != nil {
		op.run.close()
	}
	if op.fkDone != nil {
		op.fkDone()
	}
}

func (op *alterTableOp) applySchema(schema *store.Schema) {
	op.nextMeta.Schema = op.nextMeta.Schema.prepareAltered(schema)
	op.nextTable.schema = schema
}

func (op *alterTableOp) otherTableMeta(other string) *tableMeta {
	if ot, ok := op.tx.effectiveTableLocked(other); ok {
		return ot.meta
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
	d, err := t.lockDBForWriteDDL(ctx)
	if err != nil {
		return nil, err
	}
	defer d.mu.Unlock()
	tbl, ok, err := t.validateTableDDLTargetLocked(statement.Tree(), definition.Table, definition.IfExists)
	if err != nil || !ok {
		return result{}, err
	}
	if len(tbl.meta.Triggers) > 0 {
		return nil, errTriggerDependency
	}
	// Ensure table is materialized into t.tables before mutating.
	state, nextTable, err := t.prepareDDLTableChangeLocked(ctx, definition.Table)
	if err != nil {
		return nil, err
	}
	op := alterTableOp{
		tx:        t,
		ctx:       ctx,
		db:        d,
		def:       definition,
		alt:       statement.Tree().AlterTable,
		state:     state,
		nextTable: nextTable,
		nextMeta:  nextTable.meta,
	}
	defer op.close()

	apply, err := op.dispatch()
	if err != nil || !apply {
		return result{}, err
	}
	if err := op.finalize(); err != nil {
		return nil, err
	}
	return result{}, nil
}

func (op *alterTableOp) dispatch() (bool, error) {
	switch op.def.Action {
	case sqlast.AlterAddColumn:
		return op.addColumn()
	case sqlast.AlterDropColumn:
		return op.dropColumn()
	case sqlast.AlterSetNotNull:
		return op.setNotNull()
	case sqlast.AlterDropNotNull:
		return op.dropNotNull()
	case sqlast.AlterSetType:
		return op.setType()
	case sqlast.AlterRenameColumn:
		return op.renameColumn()
	case sqlast.AlterSetDefault, sqlast.AlterDropDefault:
		_, err := op.nextMeta.applyColumnDefaultChange(op.alt, op.def.Action, op.def.Field.Path)
		return err == nil, err
	case sqlast.AlterAddConstraint:
		return op.addConstraint()
	case sqlast.AlterDropConstraint:
		return op.dropConstraint()
	case sqlast.AlterRenameConstraint:
		return op.renameConstraint()
	case sqlast.AlterRenameTable:
		return op.renameTable()
	case sqlast.AlterOwnerTo:
		if op.alt != nil {
			if err := op.tx.conn.checkOwnerChangeAllowed(op.alt.NewName, "ALTER TABLE OWNER TO"); err != nil {
				return false, err
			}
		}
		return false, nil
	default:
		return false, fmt.Errorf("vibedb: unsupported ALTER TABLE action %d", op.def.Action)
	}
}

func (op *alterTableOp) addColumn() (bool, error) {
	schema, noOp, err := op.nextMeta.compileAddedColumnSchema(op.def.Field, op.def.IfNotExists)
	if err != nil || noOp {
		return false, err
	}
	if op.alt.Column.HasGenerated {
		if err := op.nextMeta.Schema.validateAddedGeneratedColumn(op.alt.Column); err != nil {
			return false, err
		}
	}
	added, err := newAddedColumn(&op.alt.Column, op.tx.conn.exprEnv())
	if err != nil {
		return false, err
	}
	op.added = added
	if added.ownsSequence() {
		name := op.tx.allocateShadowSequenceNameLocked(op.def.Table, added.key, nil)
		if err := added.newSequence(name, op.def.Table); err != nil {
			return false, err
		}
	}
	op.applySchema(schema)
	added.declare(op.nextMeta)
	if err := added.prepare(op.nextMeta); err != nil {
		return false, err
	}
	var checkForeignKey func([]byte) error
	if op.alt.Column.ForeignKey != nil {
		fk, err := op.tx.buildShadowForeignKeyMetaLocked(op.def.Table, op.nextMeta, *op.alt.Column.ForeignKey, op.nextMeta.ForeignKeys)
		if err != nil {
			return false, err
		}
		check, done, err := op.tx.foreignKeyRowCheck(op.def.Table, fk)
		if err != nil {
			return false, err
		}
		op.fkDone = done
		checkForeignKey = check
		op.nextMeta.ForeignKeys = append(op.nextMeta.ForeignKeys, fk)
	}
	// Every row is rewritten and checked before any is staged, so a row
	// that fails leaves the transaction as it was.
	op.run = &rewriteRun{catalog: op.db.path}
	if err := op.state.visitVisibleRows(func(key string, document []byte) error {
		if err := contextCheckpoint(op.ctx); err != nil {
			return err
		}
		row, err := added.rewrite(document, op.nextTable.schema, op.state.limits.MaxDocumentBytes)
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
		return op.run.add(key, row)
	}); err != nil {
		return false, err
	}
	return true, nil
}

func (op *alterTableOp) dropColumn() (bool, error) {
	if slices.Contains(op.nextMeta.primaryKeyPaths(), op.def.Field.Path) {
		return false, fmt.Errorf("%w: ALTER TABLE cannot drop primary key column %q", ErrDependentObjects, op.def.Field.Path)
	}
	for i := range op.nextMeta.ForeignKeys {
		fk := &op.nextMeta.ForeignKeys[i]
		if slices.Contains(fk.Columns, op.def.Field.Path) {
			return false, fmt.Errorf(
				"%w: cannot drop column %q of table %q because foreign key constraint %q on table %q depends on it",
				ErrDependentObjects, strings.TrimPrefix(op.def.Field.Path, "/"), op.def.Table, fk.Name, op.def.Table,
			)
		}
	}
	var depErr error
	op.tx.forEachReferencingFKLocked(op.def.Table, false, func(otherName string, fk foreignKeyMeta) bool {
		if slices.Contains(fk.RefColumns, op.def.Field.Path) {
			depErr = fmt.Errorf(
				"%w: cannot drop column %q of table %q because foreign key constraint %q on table %q depends on it",
				ErrDependentObjects, strings.TrimPrefix(op.def.Field.Path, "/"), op.def.Table, fk.Name, otherName,
			)
			return false
		}
		return true
	})
	if depErr != nil {
		return false, depErr
	}
	if err := op.nextMeta.checkGeneratedColumnDependency(op.def.Table, op.def.Field.Path, "drop"); err != nil {
		return false, err
	}
	if err := checkViewsAndMatViewsForTableAlter(op.tx.views, op.tx.forEachEffectiveTableLocked, op.def.Table, "drop", op.def.Field.Path); err != nil {
		return false, err
	}
	schema, noOp, err := op.nextMeta.compileDropColumnSchema(op.def.Field.Path, op.def.IfExists)
	if err != nil || noOp {
		return false, err
	}
	colKey, ok := unescapeTopLevelPointerKey(op.def.Field.Path)
	if !ok {
		return false, fmt.Errorf("vibedb: DROP COLUMN requires a top-level field")
	}
	excludeTable := op.def.Table
	if info, hasInfo := op.tx.ddl.tableInfo(op.def.Table); hasInfo && info.originName != "" {
		excludeTable = info.originName
	}
	nextIndexes, nextChecks, nextCheckNames, checksChanged, err := prepareDropColumnMetadata(
		op.def.Table, op.def.Field.Path, op.nextMeta,
		func(_, colPath string) (string, bool) {
			return op.db.excludeConstraintReferencesColumnLocked(excludeTable, colPath)
		},
	)
	if err != nil {
		return false, err
	}
	op.applySchema(schema)
	op.nextMeta.Indexes = nextIndexes
	if checksChanged {
		op.nextMeta.Checks = nextChecks
		op.nextMeta.CheckNames = nextCheckNames
		op.nextMeta.invalidateCompiledConstraints()
	}
	op.dropOwnedCol = colKey
	op.dropColPath = op.def.Field.Path
	return true, nil
}

func (op *alterTableOp) setNotNull() (bool, error) {
	schema, noOp, err := op.nextMeta.compileSetNullabilitySchema(op.def.Field.Path, true)
	if err != nil || noOp {
		return false, err
	}
	var tape []vibejson.IndexEntry
	if err := op.state.visitVisibleRows(func(_ string, doc []byte) error {
		return validateDocument(schema, doc, op.state.limits.MaxDocumentBytes, &tape)
	}); err != nil {
		return false, err
	}
	op.applySchema(schema)
	return true, nil
}

func (op *alterTableOp) dropNotNull() (bool, error) {
	if op.def.Field.Path == op.nextMeta.PrimaryKey {
		return false, fmt.Errorf("%w: ALTER TABLE cannot drop NOT NULL on primary key column %q", ErrInvalidTableDefinition, op.def.Field.Path)
	}
	schema, noOp, err := op.nextMeta.compileSetNullabilitySchema(op.def.Field.Path, false)
	if err != nil || noOp {
		return false, err
	}
	op.applySchema(schema)
	return true, nil
}

func (op *alterTableOp) setType() (bool, error) {
	usingSQL := ""
	if op.alt != nil {
		usingSQL = strings.TrimSpace(op.alt.UsingSQL)
	}
	schema, noOp, err := op.nextMeta.compileSetTypeSchema(op.def.Field.Path, op.def.Field.Types)
	if err != nil || (noOp && usingSQL == "") {
		return false, err
	}
	var conv *AlterTypeConverter
	if usingSQL != "" {
		colName, ok := unescapeTopLevelPointerKey(op.def.Field.Path)
		if !ok {
			return false, fmt.Errorf("vibedb: ALTER COLUMN TYPE USING requires a top-level field")
		}
		oldField, _ := op.nextMeta.Schema.findField(op.def.Field.Path)
		conv, err = NewAlterTypeConverter(colName, jsonTypeFromStore(op.def.Field.Types), oldField.Required, usingSQL, op.nextMeta)
		if err != nil {
			return false, err
		}
		defer conv.Close()
	}
	prevSchemaMeta := op.nextMeta.Schema
	prevTableSchema := op.nextTable.schema
	before := &tableMeta{Schema: prevSchemaMeta}
	op.nextMeta.Schema = prevSchemaMeta.prepareAltered(schema)
	if op.alt != nil {
		op.nextMeta.Schema.setColumnTypeMeta(op.def.Field.Path, op.alt.Column.ExactNumeric, op.alt.Column.SQLType)
	}
	restoreMeta := func() {
		op.nextMeta.Schema = prevSchemaMeta
		op.nextTable.schema = prevTableSchema
		op.nextMeta.compiledConstraints.Store(nil)
	}
	// A new typed input function (an integer width, a date/time type) or USING
	// expression assigns every visible row again, exactly as an INSERT would.
	reassign := conv != nil || before.typedAssignmentChangesTo(op.nextMeta)
	isPK := op.def.Field.Path == op.nextMeta.PrimaryKey || slices.Contains(op.nextMeta.PrimaryKeys, op.def.Field.Path)
	op.nextMeta.compiledConstraints.Store(nil) // compiled for the old layout
	var (
		tape      []vibejson.IndexEntry
		seenKeys  map[string]struct{}
		pkDeletes []stagedTxMutation
		pkPuts    []stagedTxMutation
	)
	if isPK {
		seenKeys = make(map[string]struct{})
	}
	var uniqueChecks []compiledUniqueIndex
	var uniqueSeen []bytemap.Set
	var uniqueBuf []byte
	var fkChecks []func([]byte) error
	var fkDones []func()
	defer func() {
		for _, done := range fkDones {
			done()
		}
	}()
	type incomingRefState struct {
		ref     referencingFK
		refPtrs []vibejson.CompiledPointer
		present bytemap.Set
	}
	var incomingRefs []incomingRefState
	if conv != nil {
		var relevantIdx []indexMeta
		for _, idx := range op.nextMeta.Indexes {
			if idx.Unique && slices.Contains(idx.Paths, op.def.Field.Path) {
				relevantIdx = append(relevantIdx, idx)
			}
		}
		if len(relevantIdx) > 0 {
			uniqueChecks, err = compileUniqueIndexes(relevantIdx)
			if err != nil {
				restoreMeta()
				return false, err
			}
			uniqueSeen = make([]bytemap.Set, len(uniqueChecks))
		}
		for _, fk := range op.nextMeta.ForeignKeys {
			if slices.Contains(fk.Columns, op.def.Field.Path) {
				chk, done, fkErr := op.tx.foreignKeyRowCheck(op.def.Table, fk)
				if fkErr != nil {
					restoreMeta()
					return false, fkErr
				}
				fkChecks = append(fkChecks, chk)
				fkDones = append(fkDones, done)
			}
		}
		var inErr error
		op.tx.forEachReferencingFKLocked(op.def.Table, false, func(childName string, fk foreignKeyMeta) bool {
			if !slices.Contains(fk.RefColumns, op.def.Field.Path) {
				return true
			}
			ptrs, pErr := compileFKPointers(fk.RefColumns)
			if pErr != nil {
				inErr = pErr
				return false
			}
			incomingRefs = append(incomingRefs, incomingRefState{ref: referencingFK{childTable: childName, fk: fk}, refPtrs: ptrs})
			return true
		})
		if inErr != nil {
			restoreMeta()
			return false, inErr
		}
	}
	var rawBuf [store.MaxIndexColumns][]byte
	var keyBuf [128]byte
	var selfDocs [][]byte
	if err := op.state.visitVisibleRows(func(key string, doc []byte) error {
		assigned := doc
		if conv != nil {
			var cErr error
			assigned, cErr = conv.ConvertDocument(doc, op.state.limits.MaxDocumentBytes)
			if cErr != nil {
				return cErr
			}
		}
		if reassign {
			var gErr error
			assigned, gErr = applyGeneratedColumns(append([]byte(nil), assigned...), op.nextMeta, op.state.limits.MaxDocumentBytes, false)
			if gErr != nil {
				return gErr
			}
		}
		if err := validateDocument(schema, assigned, op.state.limits.MaxDocumentBytes, &tape); err != nil {
			return err
		}
		if conv != nil && len(op.nextMeta.Checks) > 0 {
			if err := op.nextMeta.validateCheckConstraints(assigned, op.tx.conn.sqlClock()); err != nil {
				return err
			}
		}
		for i := range uniqueChecks {
			var found bool
			var kErr error
			uniqueBuf, found, kErr = appendUniqueTupleKey(uniqueBuf[:0], assigned, uniqueChecks[i])
			if kErr != nil {
				return kErr
			}
			if found && !uniqueSeen[i].Add(uniqueBuf) {
				return fmt.Errorf("%w: index %q found duplicate existing values", ErrUniqueConstraint, uniqueChecks[i].name)
			}
		}
		for _, chk := range fkChecks {
			if err := chk(assigned); err != nil {
				return err
			}
		}
		for i := range incomingRefs {
			vals, hasNull, eErr := extractFKRawValues(assigned, incomingRefs[i].refPtrs, rawBuf[:0])
			if eErr != nil {
				return eErr
			}
			if !hasNull {
				if tk, ok := appendOrderedTupleFromRaw(keyBuf[:0], vals, nil); ok {
					incomingRefs[i].present.Add(tk)
				}
			}
			if incomingRefs[i].ref.childTable == op.def.Table {
				selfDocs = append(selfDocs, assigned)
			}
		}
		if isPK {
			newKey, err := op.nextTable.documentKey(assigned, op.state.limits.MaxKeyBytes)
			if err != nil {
				return err
			}
			if _, dup := seenKeys[newKey]; dup {
				return op.tx.conn.duplicateKey(newKey)
			}
			seenKeys[newKey] = struct{}{}
			if newKey != key {
				pkDeletes = append(pkDeletes, stagedTxMutation{key: key, remove: true})
				pkPuts = append(pkPuts, stagedTxMutation{key: newKey, document: append([]byte(nil), assigned...)})
				return nil
			}
		}
		if reassign && !bytes.Equal(assigned, doc) {
			op.rowRewrites = append(op.rowRewrites, stagedTxMutation{key: key, document: assigned})
		}
		return nil
	}); err != nil {
		restoreMeta()
		return false, err
	}
	for i := range incomingRefs {
		ir := &incomingRefs[i]
		colPtrs, cErr := compileFKPointers(ir.ref.fk.Columns)
		if cErr != nil {
			restoreMeta()
			return false, cErr
		}
		if ir.ref.childTable == op.def.Table {
			for _, doc := range selfDocs {
				vals, hasNull, eErr := extractFKRawValues(doc, colPtrs, rawBuf[:0])
				if eErr != nil {
					restoreMeta()
					return false, eErr
				}
				if !hasNull {
					if tk, ok := appendOrderedTupleFromRaw(keyBuf[:0], vals, nil); !ok || !ir.present.Has(tk) {
						restoreMeta()
						return false, fkReferencingError(op.def.Table, ir.ref.fk.Name, ir.ref.childTable)
					}
				}
			}
			continue
		}
		childState, sErr := op.tx.ensureShadowTableMaterializedLocked(op.ctx, ir.ref.childTable)
		if sErr != nil {
			restoreMeta()
			return false, sErr
		}
		if vErr := childState.visitVisibleRows(func(_ string, doc []byte) error {
			vals, hasNull, eErr := extractFKRawValues(doc, colPtrs, rawBuf[:0])
			if eErr != nil || hasNull {
				return eErr
			}
			if tk, ok := appendOrderedTupleFromRaw(keyBuf[:0], vals, nil); !ok || !ir.present.Has(tk) {
				return fkReferencingError(op.def.Table, ir.ref.fk.Name, ir.ref.childTable)
			}
			return nil
		}); vErr != nil {
			restoreMeta()
			return false, vErr
		}
	}
	if len(pkDeletes) > 0 {
		op.rowRewrites = append(op.rowRewrites, pkDeletes...)
		op.rowRewrites = append(op.rowRewrites, pkPuts...)
	}
	op.nextTable.schema = schema
	return true, nil
}

func (op *alterTableOp) renameColumn() (bool, error) {
	if op.def.Field.Path == op.nextMeta.PrimaryKey {
		return false, fmt.Errorf("vibedb: ALTER TABLE cannot rename primary key column %q", op.def.Field.Path)
	}
	if err := op.nextMeta.checkGeneratedColumnDependency(op.def.Table, op.def.Field.Path, "rename"); err != nil {
		return false, err
	}
	if err := checkViewsAndMatViewsForTableAlter(op.tx.views, op.tx.forEachEffectiveTableLocked, op.def.Table, "rename", op.def.Field.Path); err != nil {
		return false, err
	}
	newPtr := string(appendUpdateColumnPointer(nil, op.def.NewName))
	renamedMeta, _ := op.nextMeta.Schema.findField(op.def.Field.Path)
	schema, noOp, err := op.nextMeta.compileRenameColumnSchema(op.def.Field.Path, newPtr)
	if err != nil || noOp {
		return false, err
	}
	op.applySchema(schema)
	op.nextMeta.Schema.copyColumnMetadata(newPtr, renamedMeta)
	var ok bool
	op.renameColOld, ok = unescapeTopLevelPointerKey(op.def.Field.Path)
	if !ok {
		return false, fmt.Errorf("vibedb: RENAME COLUMN requires a top-level field")
	}
	op.renameColNew = op.def.NewName
	replaceIndexPaths(op.nextMeta.Indexes, op.def.Field.Path, newPtr)
	replaceFKColumnPaths(op.nextMeta.ForeignKeys, op.def.Field.Path, newPtr)
	for i := range op.nextMeta.ForeignKeys {
		if op.nextMeta.ForeignKeys[i].RefTable == op.def.Table {
			replaceStringValue(op.nextMeta.ForeignKeys[i].RefColumns, op.def.Field.Path, newPtr)
		}
	}
	if err := op.tx.rewriteReferencingShadowFKsLocked(op.ctx, op.tx.ensureDDLState(), op.def.Table, func(fks []foreignKeyMeta) []foreignKeyMeta {
		for i := range fks {
			if fks[i].RefTable == op.def.Table {
				replaceStringValue(fks[i].RefColumns, op.def.Field.Path, newPtr)
			}
		}
		return fks
	}); err != nil {
		return false, err
	}
	return true, nil
}

func (op *alterTableOp) addConstraint() (bool, error) {
	if op.alt == nil {
		return true, nil
	}
	if len(op.alt.PrimaryKey) > 0 || op.alt.Exclude != nil {
		return false, sqlast.NewFeatureNotSupportedError("ALTER TABLE", 0, "adding a primary key or EXCLUDE constraint inside a transaction is not supported")
	}
	if len(op.alt.UniqueColumns) > 0 {
		idx, err := uniqueConstraintIndex(op.def.Table, op.alt.NewName, op.alt.UniqueColumns, op.nextMeta)
		if err != nil {
			return false, err
		}
		if err := op.db.clusterRoutingState().ValidateUniqueIndexLocality(op.def.Table, idx.Name, idx.Paths); err != nil {
			return false, err
		}
		if err := op.state.validateVisibleRowsUnique(idx); err != nil {
			return false, err
		}
		op.nextMeta.Indexes = append(op.nextMeta.Indexes, idx)
	}
	if op.alt.ForeignKey != nil {
		fk, fkErr := op.tx.buildShadowForeignKeyMetaLocked(op.def.Table, op.nextMeta, *op.alt.ForeignKey, op.nextMeta.ForeignKeys)
		if fkErr != nil {
			return false, fkErr
		}
		if err := op.tx.validateVisibleRowsForForeignKeyLocked(op.ctx, op.def.Table, op.state, fk); err != nil {
			return false, err
		}
		op.nextMeta.ForeignKeys = append(op.nextMeta.ForeignKeys, fk)
	} else if op.alt.Column.CheckSQL != "" {
		op.nextMeta.addCheckConstraint(op.alt.NewName, op.alt.Column.CheckSQL)
		if err := op.nextMeta.validateRules(); err != nil {
			return false, err
		}
		if err := op.state.visitVisibleRows(func(_ string, doc []byte) error {
			return op.nextMeta.validateCheckConstraints(doc, op.tx.conn.sqlClock())
		}); err != nil {
			return false, err
		}
	}
	return true, nil
}

func (op *alterTableOp) dropConstraint() (bool, error) {
	if op.alt == nil {
		return true, nil
	}
	if !op.nextMeta.dropForeignKeyOrCheck(op.alt.NewName) {
		if op.def.IfExists || op.alt.IfExists {
			return false, nil
		}
		return false, fmt.Errorf("%w: constraint %q of relation %q does not exist", ErrConstraintNotFound, op.alt.NewName, op.def.Table)
	}
	return true, nil
}

func (op *alterTableOp) renameConstraint() (bool, error) {
	if op.alt == nil {
		return true, nil
	}
	oldName, newName := op.alt.OldName, op.alt.NewName
	if op.nextMeta.hasConstraintName(newName) {
		return false, fmt.Errorf("%w: constraint %q for relation %q already exists", ErrConstraintExists, newName, op.def.Table)
	}
	if _, _, ok := op.nextMeta.renameForeignKey(oldName, newName); !ok && !op.nextMeta.renameCheckConstraint(oldName, newName) {
		return false, fmt.Errorf("%w: constraint %q of relation %q does not exist", ErrConstraintNotFound, oldName, op.def.Table)
	}
	return true, nil
}

func (op *alterTableOp) renameTable() (bool, error) {
	if _, exists := op.tx.effectiveTableLocked(op.def.NewName); exists {
		return false, fmt.Errorf("%w: %q", ErrTableExists, op.def.NewName)
	}
	if _, exists := op.tx.views.find(op.def.NewName); exists {
		return false, fmt.Errorf("%w: %q", ErrTableExists, op.def.NewName)
	}
	if _, exists := op.tx.effectivePropertyGraphsLocked().find(op.def.NewName); exists {
		return false, fmt.Errorf("%w: relation %q is a property graph", ErrTableExists, op.def.NewName)
	}
	if err := checkPropertyGraphsForTableAlter(op.tx.effectivePropertyGraphsLocked(), op.def.Table, sqlast.AlterRenameTable, "", op.nextMeta, op.otherTableMeta, true); err != nil {
		return false, err
	}
	if err := checkViewsAndMatViewsForTableAlter(op.tx.views, op.tx.forEachEffectiveTableLocked, op.def.Table, "rename", ""); err != nil {
		return false, err
	}
	ddl := op.tx.ensureDDLState()
	op.tx.recordBaseTableLocked(op.def.NewName)
	info := ddl.tableInfoOrOrigin(op.def.Table)
	info.altered = true
	if info.renamedFrom == "" {
		info.renamedFrom = op.def.Table
	}
	ddl.markTableDropped(op.def.Table)
	ddl.unmarkTableDropped(op.def.NewName)
	ddl.setTableInfo(op.def.NewName, info)

	op.state.name = op.def.NewName
	op.tx.tables.remove(op.def.Table)
	op.tx.tables.set(op.def.NewName, op.state)
	// Update FK references in other shadow tables pointing to op.def.Table.
	if err := op.tx.rewriteReferencingShadowFKsLocked(op.ctx, ddl, op.def.Table, func(fks []foreignKeyMeta) []foreignKeyMeta {
		for i := range fks {
			if fks[i].RefTable == op.def.Table {
				fks[i].RefTable = op.def.NewName
			}
		}
		return fks
	}); err != nil {
		return false, err
	}
	ddl.opCount++
	return false, nil
}

func (op *alterTableOp) finalize() error {
	nextLimits, err := op.nextTable.validateDurableAndLimits("ALTER TABLE", op.def.Table, true)
	if err != nil {
		return err
	}
	nextLimits = op.nextTable.stagedTransactionLimits(nextLimits)

	// Transform visible rows before publishing the replacement schema. Existing
	// staged writes take precedence over the snapshot. No mutation becomes
	// visible if a row, cancellation or the statement budget stops the scan.
	if op.dropOwnedCol != "" || op.renameColOld != "" {
		if err := op.rewriteDroppedOrRenamedRows(nextLimits.MaxDocumentBytes); err != nil {
			return err
		}
	}
	if err := op.tx.resolveStagedMutationsContext(op.ctx, op.state, op.rowRewrites); err != nil {
		return err
	}
	switch op.def.Action {
	case sqlast.AlterDropColumn, sqlast.AlterRenameColumn, sqlast.AlterSetType, sqlast.AlterDropNotNull, sqlast.AlterDropConstraint:
		if err := checkPropertyGraphsForTableAlter(op.tx.effectivePropertyGraphsLocked(), op.def.Table, op.def.Action, op.def.Field.Path, op.nextMeta, op.otherTableMeta, true); err != nil {
			return err
		}
	}

	// Apply validated mutations into tx shadow state.
	ddl := op.tx.ensureDDLState()
	op.tx.applyDDLTableChange(op.def.Table, op.state, op.nextTable, nextLimits)

	if err := op.tx.applyResolvedMutations(op.state, op.rowRewrites); err != nil {
		return err
	}
	if err := op.run.each(func(rows []stagedTxMutation) error {
		// Only I/O can fail here, and it ends the transaction: the schema has
		// already changed and some rows may be staged.
		if err := op.tx.resolveStagedMutationsContext(context.WithoutCancel(op.ctx), op.state, rows); err != nil {
			return err
		}
		return op.tx.applyResolvedMutations(op.state, rows)
	}); err != nil {
		op.tx.stagingErr = err
		return err
	}
	if op.added != nil && op.added.sequence != nil {
		op.tx.putSequenceLocked(op.added.sequence)
	}
	if op.dropOwnedCol != "" {
		for _, seqName := range op.tx.ownedSequencesLocked(op.def.Table, op.dropOwnedCol) {
			op.tx.dropSequenceLocked(seqName)
		}
	}
	if op.dropColPath != "" {
		info := ddl.tableInfoOrOrigin(op.def.Table)
		info.droppedCols = append(slices.Clone(info.droppedCols), op.dropColPath)
		ddl.setTableInfo(op.def.Table, info)
	}
	if op.renameColOld != "" && op.renameColNew != "" {
		for _, seqName := range op.tx.ownedSequencesLocked(op.def.Table, op.renameColOld) {
			op.tx.recordBaseSequenceLocked(seqName)
			renamed := *op.tx.sequenceLocked(seqName)
			renamed.column = op.renameColNew
			ddl.seqs.getOrAdd(seqName).shadow = &renamed
		}
	}
	return nil
}

func (op *alterTableOp) rewriteDroppedOrRenamedRows(maxDocBytes int) error {
	transform := schemaDDLTransform{dropKey: op.dropOwnedCol, renameOldKey: op.renameColOld, renameNewKey: op.renameColNew}
	limit := op.tx.conn.exec.Options.IntermediateBytes
	if limit == 0 {
		limit = query.DefaultIntermediateBytes
	}
	var used int64
	var tape []vibejson.IndexEntry
	return op.state.visitVisibleRows(func(key string, doc []byte) error {
		if err := contextCheckpoint(op.ctx); err != nil {
			return err
		}
		updated, err := transform.copyDocument(doc, maxDocBytes)
		if err != nil {
			return err
		}
		if bytes.Equal(doc, updated) {
			return nil
		}
		if err := validateDocument(op.nextTable.schema, updated, maxDocBytes, &tape); err != nil {
			return err
		}
		used = insertSelectSaturatedAdd(used, insertSelectStagedRowBytes(updated, key, tape))
		if limit >= 0 && used > limit {
			return &query.IntermediateBudgetError{Resource: "ALTER TABLE row rewrites", Bytes: used, Limit: limit}
		}
		op.rowRewrites = append(op.rowRewrites, stagedTxMutation{key: key, document: updated})
		return nil
	})
}
