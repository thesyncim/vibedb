package driver

import (
	"bytes"
	"context"
	sqldriver "database/sql/driver"
	"fmt"
	"slices"
	"strings"

	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	vibejson "github.com/thesyncim/vibejson"
)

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
	if _, isView := t.views.find(definition.Table); isView {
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
	nextTable := cur.cloneShadow()
	nextMeta := nextTable.meta
	nextSchema := nextTable.schema
	var rowRewrites []stagedTxMutation
	var added *addedColumn
	var run *rewriteRun
	var dropOwnedCol string
	var renameColOld, renameColNew string

	switch definition.Action {
	case sqlast.AlterAddColumn:
		schema, noOp, err := nextMeta.compileAddedColumnSchema(definition.Field, definition.IfNotExists)
		if err != nil || noOp {
			return result{}, err
		}
		if alt.Column.HasGenerated {
			if err := nextMeta.Schema.validateAddedGeneratedColumn(alt.Column); err != nil {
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
		nextMeta.Schema.preserveFieldMetadata(prevMeta)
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
		if err := state.visitVisibleRows(func(key string, document []byte) error {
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
		if genCol := nextMeta.columnReferencedByGenerated(definition.Field.Path); genCol != "" {
			return nil, fmt.Errorf(
				"%w: cannot drop column %q of table %q because generated column %q depends on it",
				ErrDependentObjects, strings.TrimPrefix(definition.Field.Path, "/"), definition.Table, genCol,
			)
		}
		schema, noOp, err := nextMeta.compileMutatedColumnSchema(definition.Field.Path, definition.IfExists, func(fields []store.SchemaField, idx int) ([]store.SchemaField, error) {
			return append(fields[:idx], fields[idx+1:]...), nil
		})
		if err != nil || noOp {
			return result{}, err
		}
		prevMeta := nextMeta.Schema
		nextMeta.Schema = schemaMetaFrom(schema)
		nextMeta.Schema.preserveFieldMetadata(prevMeta)
		nextSchema = schema
		nextTable.schema = schema
		var ok bool
		dropOwnedCol, ok = unescapeTopLevelPointerKey(definition.Field.Path)
		if !ok {
			return nil, fmt.Errorf("vibedb: DROP COLUMN requires a top-level field")
		}

	case sqlast.AlterSetNotNull:
		schema, noOp, err := nextMeta.compileMutatedColumnSchema(definition.Field.Path, false, func(fields []store.SchemaField, idx int) ([]store.SchemaField, error) {
			fields[idx].Required = true
			fields[idx].Types &^= store.SchemaNull
			return fields, nil
		})
		if err != nil || noOp {
			return result{}, err
		}
		var tape []vibejson.IndexEntry
		if err := state.visitVisibleRows(func(_ string, doc []byte) error {
			return validateDocument(schema, doc, state.limits.MaxDocumentBytes, &tape)
		}); err != nil {
			return nil, err
		}
		prevMeta := nextMeta.Schema
		nextMeta.Schema = schemaMetaFrom(schema)
		nextMeta.Schema.preserveFieldMetadata(prevMeta)
		nextSchema = schema
		nextTable.schema = schema

	case sqlast.AlterDropNotNull:
		if definition.Field.Path == nextMeta.PrimaryKey {
			return nil, fmt.Errorf("%w: ALTER TABLE cannot drop NOT NULL on primary key column %q", ErrInvalidTableDefinition, definition.Field.Path)
		}
		schema, noOp, err := nextMeta.compileMutatedColumnSchema(definition.Field.Path, false, func(fields []store.SchemaField, idx int) ([]store.SchemaField, error) {
			fields[idx].Required = false
			fields[idx].Types |= store.SchemaNull
			return fields, nil
		})
		if err != nil || noOp {
			return result{}, err
		}
		prevMeta := nextMeta.Schema
		nextMeta.Schema = schemaMetaFrom(schema)
		nextMeta.Schema.preserveFieldMetadata(prevMeta)
		nextSchema = schema
		nextTable.schema = schema

	case sqlast.AlterSetType:
		schema, noOp, err := nextMeta.compileMutatedColumnSchema(definition.Field.Path, false, func(fields []store.SchemaField, idx int) ([]store.SchemaField, error) {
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
		nextMeta.Schema.preserveFieldMetadata(prevMeta)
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
		reassign := before.typedAssignmentChangesTo(nextMeta)
		nextMeta.compiledConstraints.Store(nil) // compiled for the old layout
		var tape []vibejson.IndexEntry
		if err := state.visitVisibleRows(func(key string, doc []byte) error {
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
		if genCol := nextMeta.columnReferencedByGenerated(definition.Field.Path); genCol != "" {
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
		schema, noOp, err := nextMeta.compileMutatedColumnSchema(definition.Field.Path, false, func(fields []store.SchemaField, idx int) ([]store.SchemaField, error) {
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
		nextMeta.Schema.preserveFieldMetadata(prevMeta)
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
			if err := state.validateVisibleRowsUnique(idx); err != nil {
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
				if err := state.visitVisibleRows(func(_ string, doc []byte) error {
					return nextMeta.validateCheckConstraints(doc, t.conn.sqlClock())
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
		if _, exists := t.views.find(definition.NewName); exists {
			return nil, fmt.Errorf("%w: %q", ErrTableExists, definition.NewName)
		}
		if _, exists := t.effectivePropertyGraphsLocked().find(definition.NewName); exists {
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
		t.tables.remove(definition.Table)
		t.tables.set(definition.NewName, state)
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
			otherCloned := otherState.incarnation.cloneShadow()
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
	if err := durable.ValidateOptions(nextTable.durableOptions()); err != nil {
		return nil, fmt.Errorf("vibedb: ALTER TABLE %q cannot be represented durably: %w", definition.Table, err)
	}
	nextLimits, err := nextTable.mutationLimits()
	if err != nil {
		return nil, err
	}
	nextLimits = nextTable.stagedTransactionLimits(nextLimits)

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
		if err := state.visitVisibleRows(func(key string, doc []byte) error {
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
