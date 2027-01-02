package driver

import (
	"context"
	"fmt"
	"slices"
	"strings"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibekit/bytemap"
)

func (d *database) checkPropertyGraphsAlterLocked(tableName string, action sqlast.AlterTableAction, colPath string, prospective *tableMeta) error {
	return checkPropertyGraphsForTableAlter(d.catalog.PropertyGraphs, tableName, action, colPath, prospective, func(other string) *tableMeta {
		if ot := d.tables.get(other); ot != nil {
			return ot.meta
		}
		return nil
	}, true)
}

func (d *database) persistTableMetaChangeLocked(t *table, rollback func(), bumpOnPublished bool) error {
	if published, err := d.persistCatalogLocked(); err != nil {
		if !published {
			rollback()
		} else {
			if bumpOnPublished {
				t.schemaRev = d.nextTableSchemaRevLocked()
			}
			d.advanceLayoutEpochLocked()
		}
		return err
	}
	t.schemaRev = d.nextTableSchemaRevLocked()
	d.advanceLayoutEpochLocked()
	return nil
}

func (d *database) alterTableLockedContext(
	ctx context.Context,
	statement *query.DMLStatement,
	env ExprEnv,
) error {
	definition, err := statement.LowerAlterTable()
	if err != nil {
		return err
	}
	t, ok := d.tables.find(definition.Table)
	if !ok {
		if definition.IfExists {
			return nil
		}
		return fmt.Errorf("%w: %q", ErrTableNotFound, definition.Table)
	}
	if len(t.meta.Triggers) > 0 {
		return errTriggerDependency
	}
	switch definition.Action {
	case sqlast.AlterAddColumn:
		return d.alterAddColumnLocked(ctx, statement, t, definition, env)
	case sqlast.AlterDropColumn:
		return d.alterDropColumnLocked(ctx, t, definition)
	case sqlast.AlterSetNotNull:
		schema, noOp, err := t.meta.compileSetNullabilitySchema(definition.Field.Path, true)
		if err != nil || noOp {
			return err
		}
		return d.replaceTableStorageLockedContext(ctx, definition.Table, t.meta.Indexes, schema, true)
	case sqlast.AlterDropNotNull:
		if slices.Contains(t.meta.primaryKeyPaths(), definition.Field.Path) {
			return fmt.Errorf("%w: ALTER TABLE cannot drop NOT NULL on primary key column %q", ErrInvalidTableDefinition, definition.Field.Path)
		}
		schema, noOp, err := t.meta.compileSetNullabilitySchema(definition.Field.Path, false)
		if err != nil || noOp {
			return err
		}
		prospective := t.meta.clone()
		prospective.Schema = schemaMetaFrom(schema)
		if err := d.checkPropertyGraphsAlterLocked(definition.Table, sqlast.AlterDropNotNull, definition.Field.Path, prospective); err != nil {
			return err
		}
		return d.replaceTableStorageLockedContext(ctx, definition.Table, t.meta.Indexes, schema, true)
	case sqlast.AlterSetType:
		return d.alterSetColumnTypeLocked(ctx, statement, t, definition, env)
	case sqlast.AlterRenameColumn:
		return d.alterRenameColumnLocked(ctx, t, definition)
	case sqlast.AlterSetDefault, sqlast.AlterDropDefault:
		changed, err := t.meta.applyColumnDefaultChange(statement.Tree().AlterTable, definition.Action, definition.Field.Path)
		if err != nil || !changed {
			return err
		}
		if _, err := d.persistCatalogLocked(); err != nil {
			return err
		}
		t.schemaRev = d.nextTableSchemaRevLocked()
		d.advanceLayoutEpochLocked()
		return nil
	case sqlast.AlterAddConstraint:
		return d.alterAddConstraintLocked(ctx, statement, t, definition, env)
	case sqlast.AlterDropConstraint:
		return d.alterDropConstraintLocked(statement, t, definition)
	case sqlast.AlterRenameConstraint:
		return d.alterRenameConstraintLocked(statement, t, definition)
	case sqlast.AlterRenameTable:
		return d.alterRenameTableLocked(t, definition)
	case sqlast.AlterOwnerTo:
		// Ownership transfer is validated at the connection RBAC boundary.
		return nil
	default:
		return fmt.Errorf("vibedb: unsupported ALTER TABLE action %d", definition.Action)
	}
}

func (d *database) alterAddColumnLocked(
	ctx context.Context, statement *query.DMLStatement, t *table, definition query.AlterTableDefinition, env ExprEnv,
) error {
	schema, noOp, err := t.meta.compileAddedColumnSchema(definition.Field, definition.IfNotExists)
	if err != nil || noOp {
		return err
	}
	alt := statement.Tree().AlterTable
	if alt.Column.HasGenerated {
		if err := t.meta.Schema.validateAddedGeneratedColumn(alt.Column); err != nil {
			return err
		}
	}
	added, err := newAddedColumn(&alt.Column, env)
	if err != nil {
		return err
	}
	return d.addColumnLocked(ctx, definition.Table, t, schema, added)
}

func (d *database) alterDropColumnLocked(
	ctx context.Context, t *table, definition query.AlterTableDefinition,
) error {
	if slices.Contains(t.meta.primaryKeyPaths(), definition.Field.Path) {
		return fmt.Errorf("%w: ALTER TABLE cannot drop primary key column %q", ErrDependentObjects, definition.Field.Path)
	}
	if refTable, fkName := d.columnReferencedByForeignKeyLocked(definition.Table, definition.Field.Path); fkName != "" {
		return fmt.Errorf(
			"%w: cannot drop column %q of table %q because foreign key constraint %q on table %q depends on it",
			ErrDependentObjects, strings.TrimPrefix(definition.Field.Path, "/"), definition.Table, fkName, refTable,
		)
	}
	if err := t.meta.checkGeneratedColumnDependency(definition.Table, definition.Field.Path, "drop"); err != nil {
		return err
	}
	schema, noOp, err := t.meta.compileDropColumnSchema(definition.Field.Path, definition.IfExists)
	if err != nil || noOp {
		return err
	}
	key, ok := unescapeTopLevelPointerKey(definition.Field.Path)
	if !ok {
		return fmt.Errorf("vibedb: DROP COLUMN requires a top-level field")
	}
	nextIndexes, nextChecks, nextCheckNames, checksChanged, err := prepareDropColumnMetadata(
		definition.Table, definition.Field.Path, t.meta, d.excludeConstraintReferencesColumnLocked,
	)
	if err != nil {
		return err
	}
	prospective := t.meta.clone()
	prospective.Schema = schemaMetaFrom(schema)
	if err := d.checkPropertyGraphsAlterLocked(definition.Table, sqlast.AlterDropColumn, definition.Field.Path, prospective); err != nil {
		return err
	}
	if err := checkViewsAndMatViewsForTableAlter(d.catalog.Views, d.forEachTableLocked, definition.Table, "drop", definition.Field.Path); err != nil {
		return err
	}
	var mutateMeta func(*tableMeta)
	if checksChanged {
		mutateMeta = func(meta *tableMeta) {
			meta.Checks = nextChecks
			meta.CheckNames = nextCheckNames
			meta.invalidateCompiledConstraints()
		}
	}
	if err := d.replaceTableStorageWithGeneratedLockedContext(ctx, definition.Table, nextIndexes, schema, true, mutateMeta,
		&schemaDDLTransform{dropKey: key}, nil); err != nil {
		return err
	}
	d.hnswOnDropColumnLocked(definition.Table, definition.Field.Path)
	d.sidecarsOnDropColumnLocked(definition.Table, definition.Field.Path)
	return d.dropOwnedColumnSequencesLocked(definition.Table, key)
}

func (d *database) validateAlterSetTypeCandidateLocked(
	ctx context.Context, tableName, targetPtr string, candidate *table, clock query.Clock,
) error {
	if len(candidate.meta.Checks) > 0 {
		if err := validateStoredRowChecks(ctx, candidate, candidate.meta, clock); err != nil {
			return err
		}
	}
	var relevantIdx []indexMeta
	for _, idx := range candidate.meta.Indexes {
		if idx.Unique && slices.Contains(idx.Paths, targetPtr) {
			relevantIdx = append(relevantIdx, idx)
		}
	}
	if len(relevantIdx) > 0 && candidate.collection != nil {
		compiled, err := compileUniqueIndexes(relevantIdx)
		if err != nil {
			return err
		}
		seen := make([]bytemap.Set, len(compiled))
		var tupleBuf []byte
		snap, err := candidate.collection.Snapshot()
		if err != nil {
			return err
		}
		uErr := candidate.rangeSnapshotRaw(snap, candidate.collection.MaxKeyBytes(), func(_, doc []byte) error {
			if err := contextCheckpoint(ctx); err != nil {
				return err
			}
			for i := range compiled {
				var found bool
				var kErr error
				tupleBuf, found, kErr = appendUniqueTupleKey(tupleBuf[:0], doc, compiled[i])
				if kErr != nil {
					return kErr
				}
				if found && !seen[i].Add(tupleBuf) {
					return fmt.Errorf("%w: index %q found duplicate existing values", ErrUniqueConstraint, compiled[i].name)
				}
			}
			return nil
		})
		_ = snap.Close()
		if uErr != nil {
			return uErr
		}
	}
	for _, fk := range candidate.meta.ForeignKeys {
		if slices.Contains(fk.Columns, targetPtr) {
			if err := d.validateExistingRowsForForeignKeyLocked(ctx, tableName, candidate, fk); err != nil {
				return err
			}
		}
	}
	return d.validateIncomingFKsForCandidateLocked(ctx, tableName, targetPtr, candidate)
}

func (d *database) alterSetColumnTypeLocked(
	ctx context.Context, statement *query.DMLStatement, t *table, definition query.AlterTableDefinition, env ExprEnv,
) error {
	alt := statement.Tree().AlterTable
	usingSQL := ""
	exactNumeric := false
	sqlType := ""
	if alt != nil {
		usingSQL = strings.TrimSpace(alt.UsingSQL)
		exactNumeric = alt.Column.ExactNumeric
		sqlType = alt.Column.SQLType
	}
	schema, noOp, err := t.meta.compileSetTypeSchema(definition.Field.Path, definition.Field.Types)
	if err != nil || (noOp && usingSQL == "") {
		return err
	}
	prospective := t.meta.clone()
	prospective.Schema = schemaMetaFrom(schema)
	if err := d.checkPropertyGraphsAlterLocked(definition.Table, sqlast.AlterSetType, definition.Field.Path, prospective); err != nil {
		return err
	}
	targetPtr := definition.Field.Path
	var transform *schemaDDLTransform
	if usingSQL != "" {
		colName, ok := unescapeTopLevelPointerKey(targetPtr)
		if !ok {
			return fmt.Errorf("vibedb: ALTER COLUMN TYPE USING requires a top-level field")
		}
		oldField, _ := t.meta.Schema.findField(targetPtr)
		conv, convErr := NewAlterTypeConverter(colName, jsonTypeFromStore(definition.Field.Types), oldField.Required, usingSQL, t.meta)
		if convErr != nil {
			return convErr
		}
		defer conv.Close()
		transform = &schemaDDLTransform{typeConv: conv}
	}
	var beforePublish func(*table) error
	if transform != nil {
		beforePublish = func(candidate *table) error {
			return d.validateAlterSetTypeCandidateLocked(ctx, definition.Table, targetPtr, candidate, env.Clock)
		}
	}
	if err := d.replaceTableStorageWithGeneratedLockedContext(
		ctx, definition.Table, t.meta.Indexes, schema, true,
		func(meta *tableMeta) { meta.Schema.setColumnTypeMeta(targetPtr, exactNumeric, sqlType) }, transform, beforePublish,
	); err != nil {
		return err
	}
	if transform != nil {
		updated := d.tables.get(definition.Table)
		d.hnswRebuildColumnLocked(definition.Table, updated, targetPtr)
		d.sidecarsRebuildColumnLocked(definition.Table, updated, targetPtr)
	}
	return nil
}

func (d *database) validateIncomingFKsForCandidateLocked(
	ctx context.Context, parentName, colPath string, candidate *table,
) error {
	if candidate == nil || candidate.collection == nil {
		return nil
	}
	refs := d.referencingForeignKeysLocked(parentName)
	if len(refs) == 0 {
		return nil
	}
	var relevant []referencingFK
	for _, ref := range refs {
		if slices.Contains(ref.fk.RefColumns, colPath) {
			relevant = append(relevant, ref)
		}
	}
	if len(relevant) == 0 {
		return nil
	}
	snap, err := candidate.collection.Snapshot()
	if err != nil {
		return err
	}
	defer snap.Close()
	for _, ref := range relevant {
		childTbl, ok := d.tables.find(ref.childTable)
		if !ok || childTbl == nil || childTbl.collection == nil {
			continue
		}
		if ref.childTable == parentName {
			childTbl = candidate
		}
		refPtrs, err := compileFKPointers(ref.fk.RefColumns)
		if err != nil {
			return err
		}
		colPtrs, err := compileFKPointers(ref.fk.Columns)
		if err != nil {
			return err
		}
		var present bytemap.Set
		var rawBuf [store.MaxIndexColumns][]byte
		var keyBuf [128]byte
		if err := candidate.rangeSnapshotRaw(snap, candidate.collection.MaxKeyBytes(), func(_, doc []byte) error {
			if err := contextCheckpoint(ctx); err != nil {
				return err
			}
			vals, hasNull, err := extractFKRawValues(doc, refPtrs, rawBuf[:0])
			if err != nil || hasNull {
				return err
			}
			if tk, ok := appendOrderedTupleFromRaw(keyBuf[:0], vals, nil); ok {
				present.Add(tk)
			}
			return nil
		}); err != nil {
			return err
		}
		childSnap := snap
		if ref.childTable != parentName {
			childSnap, err = childTbl.collection.Snapshot()
			if err != nil {
				return err
			}
		}
		checkErr := childTbl.rangeSnapshotRaw(childSnap, childTbl.collection.MaxKeyBytes(), func(_, doc []byte) error {
			if err := contextCheckpoint(ctx); err != nil {
				return err
			}
			vals, hasNull, err := extractFKRawValues(doc, colPtrs, rawBuf[:0])
			if err != nil || hasNull {
				return err
			}
			if tk, ok := appendOrderedTupleFromRaw(keyBuf[:0], vals, nil); !ok || !present.Has(tk) {
				return fkReferencingError(parentName, ref.fk.Name, ref.childTable)
			}
			return nil
		})
		if ref.childTable != parentName {
			_ = childSnap.Close()
		}
		if checkErr != nil {
			return checkErr
		}
	}
	return nil
}

func (d *database) alterRenameColumnLocked(
	ctx context.Context, t *table, definition query.AlterTableDefinition,
) error {
	if slices.Contains(t.meta.primaryKeyPaths(), definition.Field.Path) {
		return fmt.Errorf("vibedb: ALTER TABLE cannot rename primary key column %q", definition.Field.Path)
	}
	if err := t.meta.checkGeneratedColumnDependency(definition.Table, definition.Field.Path, "rename"); err != nil {
		return err
	}
	oldKey, ok := unescapeTopLevelPointerKey(definition.Field.Path)
	if !ok {
		return fmt.Errorf("vibedb: RENAME COLUMN requires a top-level field")
	}
	newPtr := string(appendUpdateColumnPointer(nil, definition.NewName))
	prospective := t.meta.clone()
	if prospective.Schema != nil {
		prospective.Schema = &schemaMeta{Root: prospective.Schema.Root, Fields: slices.Clone(prospective.Schema.Fields)}
		if idx := prospective.Schema.fieldAt(definition.Field.Path); idx >= 0 {
			prospective.Schema.Fields[idx].Path = newPtr
		}
	}
	if err := d.checkPropertyGraphsAlterLocked(definition.Table, sqlast.AlterRenameColumn, definition.Field.Path, prospective); err != nil {
		return err
	}
	if err := checkViewsAndMatViewsForTableAlter(d.catalog.Views, d.forEachTableLocked, definition.Table, "rename", definition.Field.Path); err != nil {
		return err
	}
	var renamedMeta schemaFieldMeta
	if t.meta != nil {
		renamedMeta, _ = t.meta.Schema.findField(definition.Field.Path)
	}
	schema, noOp, err := t.meta.compileRenameColumnSchema(definition.Field.Path, newPtr)
	if err != nil || noOp {
		return err
	}
	var mutateRenamedMeta func(*tableMeta)
	if renamedMeta.ExactNumeric {
		mutateRenamedMeta = func(meta *tableMeta) {
			if idx := meta.Schema.fieldAt(newPtr); idx >= 0 {
				meta.Schema.Fields[idx].ExactNumeric = true
			}
		}
	}
	renamedIndexes := cloneIndexMeta(t.meta.Indexes)
	replaceIndexPaths(renamedIndexes, definition.Field.Path, newPtr)
	if err := d.replaceTableStorageWithGeneratedLockedContext(
		ctx, definition.Table, renamedIndexes, schema, true, mutateRenamedMeta,
		&schemaDDLTransform{renameOldKey: oldKey, renameNewKey: definition.NewName}, nil,
	); err != nil {
		return err
	}
	return d.updateRenamedColumnMetadataLocked(definition.Table, oldKey, definition.NewName, newPtr, renamedMeta)
}

func (d *database) alterAddConstraintLocked(
	ctx context.Context, statement *query.DMLStatement, t *table, definition query.AlterTableDefinition, env ExprEnv,
) error {
	alt := statement.Tree().AlterTable
	if alt == nil || t.meta == nil {
		return nil
	}
	if len(alt.PrimaryKey) > 0 {
		return d.replaceTablePrimaryKeyLockedContext(ctx, definition.Table, alt.PrimaryKey)
	}
	if len(alt.UniqueColumns) > 0 {
		return d.addUniqueConstraintLockedContext(ctx, definition.Table, alt.NewName, alt.UniqueColumns)
	}
	if alt.ForeignKey != nil {
		fk, fkErr := d.buildForeignKeyMetaLocked(definition.Table, t.meta, *alt.ForeignKey, t.meta.ForeignKeys)
		if fkErr != nil {
			return fkErr
		}
		if valErr := d.validateExistingRowsForForeignKeyLocked(ctx, definition.Table, t, fk); valErr != nil {
			return valErr
		}
		prev := t.meta.ForeignKeys
		t.meta.ForeignKeys = append(t.meta.ForeignKeys, fk)
		return d.persistTableMetaChangeLocked(t, func() { t.meta.ForeignKeys = prev }, false)
	}
	if alt.Exclude != nil {
		if err := d.registerTableExcludeConstraintsLocked(definition.Table, t, []sqlast.ExcludeConstraintDef{*alt.Exclude}); err != nil {
			return err
		}
		t.schemaRev = d.nextTableSchemaRevLocked()
		d.advanceLayoutEpochLocked()
		return nil
	}
	if alt.Column.CheckSQL != "" {
		next := t.meta.clone()
		next.addCheckConstraint(alt.NewName, alt.Column.CheckSQL)
		if err := next.validateRules(); err != nil {
			return err
		}
		next.invalidateCompiledConstraints()
		if err := validateStoredRowChecks(ctx, t, next, env.Clock); err != nil {
			return err
		}
		checks, names := t.meta.Checks, t.meta.CheckNames
		t.meta.Checks, t.meta.CheckNames = next.Checks, next.CheckNames
		t.meta.invalidateCompiledConstraints()
		if published, err := d.persistCatalogLocked(); err != nil {
			if !published {
				t.meta.Checks, t.meta.CheckNames = checks, names
				t.meta.invalidateCompiledConstraints()
			}
			return err
		}
		t.schemaRev = d.nextTableSchemaRevLocked()
		d.advanceLayoutEpochLocked()
	}
	return nil
}

func (d *database) alterDropConstraintLocked(
	statement *query.DMLStatement, t *table, definition query.AlterTableDefinition,
) error {
	alt := statement.Tree().AlterTable
	if alt == nil || t.meta == nil {
		return nil
	}
	cname := alt.NewName
	if idx := t.meta.findForeignKeyIndex(cname); idx >= 0 {
		prev := t.meta.ForeignKeys
		next := make([]foreignKeyMeta, 0, len(prev)-1)
		next = append(next, prev[:idx]...)
		next = append(next, prev[idx+1:]...)
		prospective := t.meta.clone()
		prospective.ForeignKeys = next
		if err := d.checkPropertyGraphsAlterLocked(definition.Table, sqlast.AlterDropConstraint, "", prospective); err != nil {
			return err
		}
		t.meta.ForeignKeys = next
		return d.persistTableMetaChangeLocked(t, func() { t.meta.ForeignKeys = prev }, true)
	}
	if dropped, dErr := d.dropExcludeConstraintLocked(definition.Table, cname); dropped {
		if dErr != nil {
			return dErr
		}
		t.schemaRev = d.nextTableSchemaRevLocked()
		d.advanceLayoutEpochLocked()
		return nil
	}
	prevChecks := slices.Clone(t.meta.Checks)
	prevNames := slices.Clone(t.meta.CheckNames)
	if t.meta.dropCheckConstraint(cname) {
		return d.persistTableMetaChangeLocked(t, func() {
			t.meta.Checks = prevChecks
			t.meta.CheckNames = prevNames
			t.meta.invalidateCompiledConstraints()
		}, true)
	}
	if definition.IfExists || alt.IfExists {
		return nil
	}
	return fmt.Errorf("%w: constraint %q of relation %q does not exist", ErrConstraintNotFound, cname, definition.Table)
}

func (d *database) alterRenameConstraintLocked(
	statement *query.DMLStatement, t *table, definition query.AlterTableDefinition,
) error {
	alt := statement.Tree().AlterTable
	if alt == nil || t.meta == nil {
		return nil
	}
	oldName, newName := alt.OldName, alt.NewName
	if t.meta.hasConstraintName(newName) {
		return fmt.Errorf("%w: constraint %q for relation %q already exists", ErrConstraintExists, newName, definition.Table)
	}
	if i, prev, ok := t.meta.renameForeignKey(oldName, newName); ok {
		return d.persistTableMetaChangeLocked(t, func() { t.meta.ForeignKeys[i].Name = prev }, false)
	}
	prevNames := slices.Clone(t.meta.CheckNames)
	if t.meta.renameCheckConstraint(oldName, newName) {
		return d.persistTableMetaChangeLocked(t, func() {
			t.meta.CheckNames = prevNames
			t.meta.invalidateCompiledConstraints()
		}, true)
	}
	return fmt.Errorf("%w: constraint %q of relation %q does not exist", ErrConstraintNotFound, oldName, definition.Table)
}

func (d *database) forEachTableLocked(fn func(name string, tbl *table) bool) {
	if d.tables == nil {
		return
	}
	for name, tbl := range d.tables.all {
		if !fn(name, tbl) {
			return
		}
	}
}

func (d *database) alterRenameTableLocked(t *table, definition query.AlterTableDefinition) error {
	if _, exists := d.tables.find(definition.NewName); exists {
		return fmt.Errorf("%w: %q", ErrTableExists, definition.NewName)
	}
	if _, exists := d.catalog.PropertyGraphs.find(definition.NewName); exists {
		return fmt.Errorf("%w: relation %q is a property graph", ErrTableExists, definition.NewName)
	}
	if err := d.checkPropertyGraphsAlterLocked(definition.Table, sqlast.AlterRenameTable, "", t.meta); err != nil {
		return err
	}
	if err := checkViewsAndMatViewsForTableAlter(d.catalog.Views, d.forEachTableLocked, definition.Table, "rename", ""); err != nil {
		return err
	}
	d.tables.set(definition.NewName, t)
	d.tables.remove(definition.Table)
	var oldCatMeta *tableMeta
	hadCatalogTables := d.catalog.Tables != nil
	if hadCatalogTables {
		oldCatMeta = d.catalog.Tables.get(definition.Table)
		d.catalog.Tables.set(definition.NewName, oldCatMeta)
		d.catalog.Tables.remove(definition.Table)
	}
	type renamedFKRef struct {
		table *table
		idx   int
	}
	var renamedFKs []renamedFKRef
	for _, otherTable := range d.tables.all {
		if otherTable == nil || otherTable.meta == nil {
			continue
		}
		for i := range otherTable.meta.ForeignKeys {
			if otherTable.meta.ForeignKeys[i].RefTable == definition.Table {
				otherTable.meta.ForeignKeys[i].RefTable = definition.NewName
				renamedFKs = append(renamedFKs, renamedFKRef{table: otherTable, idx: i})
			}
		}
	}
	savedGrants := cloneCatalogGrants(d.catalog.Grants)
	grantsChanged := d.renameObjectGrantsLocked(definition.Table, definition.NewName)
	published, err := d.persistCatalogLocked()
	if err != nil {
		if !published {
			d.tables.remove(definition.NewName)
			d.tables.set(definition.Table, t)
			if hadCatalogTables {
				d.catalog.Tables.remove(definition.NewName)
				d.catalog.Tables.set(definition.Table, oldCatMeta)
			}
			for _, ref := range renamedFKs {
				ref.table.meta.ForeignKeys[ref.idx].RefTable = definition.Table
			}
			if grantsChanged {
				d.catalog.Grants = savedGrants
			}
		} else {
			d.hnswOnRenameTableLocked(definition.Table, definition.NewName)
			d.sidecarsOnRenameTableLocked(definition.Table, definition.NewName)
			if grantsChanged {
				d.publishRBACSnapshotLocked()
			}
			d.advanceLayoutEpochLocked()
		}
		return err
	}
	d.hnswOnRenameTableLocked(definition.Table, definition.NewName)
	d.sidecarsOnRenameTableLocked(definition.Table, definition.NewName)
	if grantsChanged {
		d.publishRBACSnapshotLocked()
	}
	t.schemaRev = d.nextTableSchemaRevLocked()
	d.advanceLayoutEpochLocked()
	return nil
}

func (d *database) dropOwnedColumnSequencesLocked(tableName, colName string) error {
	type savedSequence struct {
		name string
		meta *sequenceMeta
	}
	var dropped []string
	var saved []savedSequence
	for name, meta := range d.catalog.Sequences.all {
		if meta != nil && meta.OwnerTable == tableName && meta.OwnerColumn == colName {
			saved = append(saved, savedSequence{name: name, meta: meta})
			dropped = append(dropped, name)
		}
	}
	if len(dropped) == 0 {
		return nil
	}
	for _, name := range dropped {
		d.catalog.Sequences.remove(name)
	}
	if published, err := d.persistCatalogLocked(); err != nil {
		if !published {
			for _, sv := range saved {
				d.catalog.Sequences.set(sv.name, sv.meta)
			}
		} else {
			_ = d.retireSequences(dropped)
		}
		return err
	}
	_ = d.retireSequences(dropped)
	return nil
}

func (d *database) updateRenamedColumnMetadataLocked(
	tableName, oldColName, newColName, newPtr string,
	oldField schemaFieldMeta,
) error {
	t := d.tables.get(tableName)
	if t == nil || t.meta == nil || t.meta.Schema == nil {
		return nil
	}
	changed := false
	if oldField.DefaultSQL != "" || oldField.Identity != "" || oldField.IdentitySequence != "" || oldField.GeneratedExpr != "" || oldField.ExactNumeric || oldField.SQLType != "" {
		changed = t.meta.Schema.copyColumnMetadata(newPtr, oldField)
	}
	for _, meta := range d.catalog.Sequences.all {
		if meta != nil && meta.OwnerTable == tableName && meta.OwnerColumn == oldColName {
			meta.OwnerColumn = newColName
			changed = true
		}
	}
	oldPtr := string(appendUpdateColumnPointer(nil, oldColName))
	if replaceFKColumnPaths(t.meta.ForeignKeys, oldPtr, newPtr) {
		changed = true
	}
	for _, otherTable := range d.tables.all {
		if otherTable == nil || otherTable.meta == nil {
			continue
		}
		for i := range otherTable.meta.ForeignKeys {
			if otherTable.meta.ForeignKeys[i].RefTable == tableName {
				if replaceStringValue(otherTable.meta.ForeignKeys[i].RefColumns, oldPtr, newPtr) {
					changed = true
				}
			}
		}
	}
	if !changed {
		return nil
	}
	if _, err := d.persistCatalogLocked(); err != nil {
		return err
	}
	d.advanceLayoutEpochLocked()
	return nil
}
