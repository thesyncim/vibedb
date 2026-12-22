package driver

import (
	"context"
	"fmt"
	"slices"
	"strings"

	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store"
)

const primaryKeySchemaTypes = store.SchemaBool | store.SchemaNumber | store.SchemaString

// compileAddedColumnSchema builds the complete immutable target schema for one
// additive ALTER. A schemaless SQL table still has a driver-enforced scalar
// primary key, so its first declared column also makes that invariant explicit.
func compileAddedColumnSchema(
	meta *tableMeta,
	field store.SchemaField,
	ifNotExists bool,
) (*store.Schema, bool, error) {
	if meta == nil {
		return nil, false, fmt.Errorf("vibedb: ALTER TABLE has no table metadata")
	}
	definition := store.SchemaDefinition{Root: store.SchemaObject}
	if meta.Schema == nil {
		for _, pkPtr := range tableMetaPrimaryKeys(meta) {
			definition.Fields = append(definition.Fields, store.SchemaField{
				Path: pkPtr, Types: primaryKeySchemaTypes, Required: true,
			})
		}
	} else {
		definition.Root = store.SchemaType(meta.Schema.Root)
		definition.Fields = make([]store.SchemaField, len(meta.Schema.Fields))
		for i := range meta.Schema.Fields {
			definition.Fields[i] = store.SchemaField{
				Path:     meta.Schema.Fields[i].Path,
				Types:    store.SchemaType(meta.Schema.Fields[i].Types),
				Required: meta.Schema.Fields[i].Required,
			}
		}
	}
	for i := range definition.Fields {
		if definition.Fields[i].Path != field.Path {
			continue
		}
		if ifNotExists {
			return nil, true, nil
		}
		return nil, false, fmt.Errorf("%w: %q", ErrColumnExists, field.Path)
	}
	definition.Fields = append(definition.Fields, field)
	schema, err := store.CompileSchema(definition)
	if err != nil {
		return nil, false, fmt.Errorf("vibedb: ALTER TABLE ADD COLUMN: %w", err)
	}
	for _, pkPtr := range tableMetaPrimaryKeys(meta) {
		if err := validatePrimarySchema(pkPtr, schema); err != nil {
			return nil, false, fmt.Errorf("vibedb: ALTER TABLE primary key: %w", err)
		}
	}
	return schema, false, nil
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
	t, ok := d.tables[definition.Table]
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
		schema, noOp, err := compileAddedColumnSchema(
			t.meta, definition.Field, definition.IfNotExists,
		)
		if err != nil || noOp {
			return err
		}
		alt := statement.Tree().AlterTable
		if alt.Column.HasGenerated {
			if err := validateAddedGeneratedColumn(t.meta.Schema, alt.Column); err != nil {
				return err
			}
		}
		added, err := newAddedColumn(&alt.Column, env)
		if err != nil {
			return err
		}
		return d.addColumnLocked(ctx, definition.Table, t, schema, added)
	case sqlast.AlterDropColumn:
		if slices.Contains(tableMetaPrimaryKeys(t.meta), definition.Field.Path) {
			return fmt.Errorf("%w: ALTER TABLE cannot drop primary key column %q", ErrDependentObjects, definition.Field.Path)
		}
		if refTable, fkName := d.columnReferencedByForeignKeyLocked(definition.Table, definition.Field.Path); fkName != "" {
			return fmt.Errorf(
				"%w: cannot drop column %q of table %q because foreign key constraint %q on table %q depends on it",
				ErrDependentObjects, strings.TrimPrefix(definition.Field.Path, "/"), definition.Table, fkName, refTable,
			)
		}
		if genCol := columnReferencedByGenerated(t.meta, definition.Field.Path); genCol != "" {
			return fmt.Errorf(
				"%w: cannot drop column %q of table %q because generated column %q depends on it",
				ErrDependentObjects, strings.TrimPrefix(definition.Field.Path, "/"), definition.Table, genCol,
			)
		}
		schema, noOp, err := compileMutatedColumnSchema(t.meta, definition.Field.Path, definition.IfExists, func(fields []store.SchemaField, idx int) ([]store.SchemaField, error) {
			return append(fields[:idx], fields[idx+1:]...), nil
		})
		if err != nil || noOp {
			return err
		}
		key, ok := unescapeTopLevelPointerKey(definition.Field.Path)
		if !ok {
			return fmt.Errorf("vibedb: DROP COLUMN requires a top-level field")
		}
		prospective := cloneTableMeta(t.meta)
		prospective.Schema = schemaMetaFrom(schema)
		if err := checkPropertyGraphsForTableAlter(d.catalog.PropertyGraphs, definition.Table, sqlast.AlterDropColumn, definition.Field.Path, prospective, func(other string) *tableMeta {
			if ot := d.tables[other]; ot != nil {
				return ot.meta
			}
			return nil
		}, true); err != nil {
			return err
		}
		if err := d.replaceTableStorageWithGeneratedLockedContext(ctx, definition.Table, t.meta.Indexes, schema, true, nil,
			&schemaDDLTransform{dropKey: key}, nil); err != nil {
			return err
		}
		return d.dropOwnedColumnSequencesLocked(definition.Table, key)
	case sqlast.AlterSetNotNull:
		json := isJSONColumnPath(t.meta, definition.Field.Path)
		schema, noOp, err := compileMutatedColumnSchema(t.meta, definition.Field.Path, false, func(fields []store.SchemaField, idx int) ([]store.SchemaField, error) {
			fields[idx].Required = true
			if !json {
				fields[idx].Types &^= store.SchemaNull
			}
			return fields, nil
		})
		if err != nil || noOp {
			return err
		}
		return d.replaceTableStorageLockedContext(ctx, definition.Table, t.meta.Indexes, schema, true)
	case sqlast.AlterDropNotNull:
		if slices.Contains(tableMetaPrimaryKeys(t.meta), definition.Field.Path) {
			return fmt.Errorf("%w: ALTER TABLE cannot drop NOT NULL on primary key column %q", ErrInvalidTableDefinition, definition.Field.Path)
		}
		schema, noOp, err := compileMutatedColumnSchema(t.meta, definition.Field.Path, false, func(fields []store.SchemaField, idx int) ([]store.SchemaField, error) {
			fields[idx].Required = false
			fields[idx].Types |= store.SchemaNull
			return fields, nil
		})
		if err != nil || noOp {
			return err
		}
		prospective := cloneTableMeta(t.meta)
		prospective.Schema = schemaMetaFrom(schema)
		if err := checkPropertyGraphsForTableAlter(d.catalog.PropertyGraphs, definition.Table, sqlast.AlterDropNotNull, definition.Field.Path, prospective, func(other string) *tableMeta {
			if ot := d.tables[other]; ot != nil {
				return ot.meta
			}
			return nil
		}, true); err != nil {
			return err
		}
		return d.replaceTableStorageLockedContext(ctx, definition.Table, t.meta.Indexes, schema, true)
	case sqlast.AlterSetType:
		toJSON := statement.Tree().AlterTable != nil && declaredJSONColumn(&statement.Tree().AlterTable.Column) != nil
		schema, noOp, err := compileMutatedColumnSchema(t.meta, definition.Field.Path, false, func(fields []store.SchemaField, idx int) ([]store.SchemaField, error) {
			newTypes := definition.Field.Types
			if !fields[idx].Required || toJSON {
				newTypes |= store.SchemaNull
			}
			fields[idx].Types = newTypes
			return fields, nil
		})
		if err != nil || noOp {
			return err
		}
		prospective := cloneTableMeta(t.meta)
		prospective.Schema = schemaMetaFrom(schema)
		if err := checkPropertyGraphsForTableAlter(d.catalog.PropertyGraphs, definition.Table, sqlast.AlterSetType, definition.Field.Path, prospective, func(other string) *tableMeta {
			if ot := d.tables[other]; ot != nil {
				return ot.meta
			}
			return nil
		}, true); err != nil {
			return err
		}
		exactNumeric := false
		sqlType := ""
		if alt := statement.Tree().AlterTable; alt != nil {
			exactNumeric = alt.Column.ExactNumeric
			sqlType = alt.Column.SQLType
		}
		targetPtr := definition.Field.Path
		conv, err := newJSONColumnConverter(t.meta, statement.Tree().AlterTable)
		if err != nil {
			return err
		}
		defer conv.Close()
		var transform *schemaDDLTransform
		if conv != nil {
			transform = &schemaDDLTransform{typeConv: conv}
		}
		return d.replaceTableStorageWithGeneratedLockedContext(
			ctx, definition.Table, t.meta.Indexes, schema, true,
			func(meta *tableMeta) {
				sm := meta.Schema
				for i := range sm.Fields {
					if sm.Fields[i].Path == targetPtr {
						sm.Fields[i].ExactNumeric = exactNumeric
						sm.Fields[i].SQLType = sqlType
						break
					}
				}
			}, nil, nil,
		)
	case sqlast.AlterRenameColumn:
		if slices.Contains(tableMetaPrimaryKeys(t.meta), definition.Field.Path) {
			return fmt.Errorf("vibedb: ALTER TABLE cannot rename primary key column %q", definition.Field.Path)
		}
		if genCol := columnReferencedByGenerated(t.meta, definition.Field.Path); genCol != "" {
			return fmt.Errorf(
				"%w: cannot rename column %q of table %q because generated column %q depends on it",
				ErrDependentObjects, strings.TrimPrefix(definition.Field.Path, "/"), definition.Table, genCol,
			)
		}
		oldKey, ok := unescapeTopLevelPointerKey(definition.Field.Path)
		if !ok {
			return fmt.Errorf("vibedb: RENAME COLUMN requires a top-level field")
		}
		prospective := cloneTableMeta(t.meta)
		if prospective.Schema != nil {
			prospective.Schema = &schemaMeta{Root: prospective.Schema.Root, Fields: slices.Clone(prospective.Schema.Fields)}
			newPtrCheck := string(appendUpdateColumnPointer(nil, definition.NewName))
			for i := range prospective.Schema.Fields {
				if prospective.Schema.Fields[i].Path == definition.Field.Path {
					prospective.Schema.Fields[i].Path = newPtrCheck
				}
			}
		}
		if err := checkPropertyGraphsForTableAlter(d.catalog.PropertyGraphs, definition.Table, sqlast.AlterRenameColumn, definition.Field.Path, prospective, func(other string) *tableMeta {
			if ot := d.tables[other]; ot != nil {
				return ot.meta
			}
			return nil
		}, true); err != nil {
			return err
		}
		newPtr := string(appendUpdateColumnPointer(nil, definition.NewName))
		var renamedMeta schemaFieldMeta
		if t.meta != nil && t.meta.Schema != nil {
			for _, f := range t.meta.Schema.Fields {
				if f.Path == definition.Field.Path {
					renamedMeta = f
					break
				}
			}
		}
		schema, noOp, err := compileMutatedColumnSchema(t.meta, definition.Field.Path, false, func(fields []store.SchemaField, idx int) ([]store.SchemaField, error) {
			for i := range fields {
				if fields[i].Path == newPtr {
					return nil, fmt.Errorf("%w: %q", ErrColumnExists, newPtr)
				}
			}
			fields[idx].Path = newPtr
			return fields, nil
		})
		if err != nil || noOp {
			return err
		}
		var mutateRenamedMeta func(*tableMeta)
		if renamedMeta.ExactNumeric {
			mutateRenamedMeta = func(meta *tableMeta) {
				sm := meta.Schema
				for i := range sm.Fields {
					if sm.Fields[i].Path == newPtr {
						sm.Fields[i].ExactNumeric = true
						break
					}
				}
			}
		}
		renamedIndexes := cloneIndexMeta(t.meta.Indexes)
		for i := range renamedIndexes {
			for j := range renamedIndexes[i].Paths {
				if renamedIndexes[i].Paths[j] == definition.Field.Path {
					renamedIndexes[i].Paths[j] = newPtr
				}
			}
		}
		if err := d.replaceTableStorageWithGeneratedLockedContext(
			ctx, definition.Table, renamedIndexes, schema, true, mutateRenamedMeta,
			&schemaDDLTransform{renameOldKey: oldKey, renameNewKey: definition.NewName}, nil,
		); err != nil {
			return err
		}
		return d.updateRenamedColumnMetadataLocked(
			definition.Table,
			oldKey,
			definition.NewName,
			newPtr,
			renamedMeta,
		)
	case sqlast.AlterSetDefault:
		if alt := statement.Tree().AlterTable; alt != nil && t.meta != nil && t.meta.Schema != nil && alt.Column.Path != nil {
			ptr := string(alt.Column.Path.AppendPointer(nil))
			for i := range t.meta.Schema.Fields {
				if t.meta.Schema.Fields[i].Path == ptr {
					if t.meta.Schema.Fields[i].GeneratedExpr != "" {
						return fmt.Errorf("%w: column %q is a generated column and cannot have a DEFAULT", ErrInvalidTableDefinition, strings.TrimPrefix(ptr, "/"))
					}
					if t.meta.Schema.Fields[i].Identity != "" {
						return fmt.Errorf("%w: column %q is an identity column and cannot have a DEFAULT", ErrInvalidTableDefinition, strings.TrimPrefix(ptr, "/"))
					}
					t.meta.Schema.Fields[i].DefaultSQL = alt.Column.DefaultSQL
					t.meta.invalidateCompiledConstraints()
					if _, err := d.persistCatalogLocked(); err != nil {
						return err
					}
					t.schemaRev = d.nextTableSchemaRevLocked()
					d.advanceLayoutEpochLocked()
					return nil
				}
			}
		}
		return nil
	case sqlast.AlterDropDefault:
		if alt := statement.Tree().AlterTable; alt != nil && t.meta != nil && t.meta.Schema != nil && alt.Column.Path != nil {
			ptr := string(alt.Column.Path.AppendPointer(nil))
			for i := range t.meta.Schema.Fields {
				if t.meta.Schema.Fields[i].Path == ptr {
					if t.meta.Schema.Fields[i].GeneratedExpr != "" {
						return fmt.Errorf("%w: column %q is a generated column and cannot drop DEFAULT", ErrInvalidTableDefinition, strings.TrimPrefix(ptr, "/"))
					}
					if t.meta.Schema.Fields[i].Identity != "" {
						return fmt.Errorf("%w: column %q is an identity column and cannot drop DEFAULT", ErrInvalidTableDefinition, strings.TrimPrefix(ptr, "/"))
					}
					t.meta.Schema.Fields[i].DefaultSQL = ""
					t.meta.invalidateCompiledConstraints()
					if _, err := d.persistCatalogLocked(); err != nil {
						return err
					}
					t.schemaRev = d.nextTableSchemaRevLocked()
					d.advanceLayoutEpochLocked()
					return nil
				}
			}
		}
		return nil
	case sqlast.AlterAddConstraint:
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
			if published, pErr := d.persistCatalogLocked(); pErr != nil {
				if !published {
					t.meta.ForeignKeys = prev
				} else {
					d.advanceLayoutEpochLocked()
				}
				return pErr
			}
			t.schemaRev = d.nextTableSchemaRevLocked()
			d.advanceLayoutEpochLocked()
			return nil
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
			next := cloneTableMeta(t.meta)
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
	case sqlast.AlterDropConstraint:
		alt := statement.Tree().AlterTable
		if alt == nil || t.meta == nil {
			return nil
		}
		cname := alt.NewName
		idx := -1
		for i := range t.meta.ForeignKeys {
			if t.meta.ForeignKeys[i].Name == cname {
				idx = i
				break
			}
		}
		if idx >= 0 {
			prev := t.meta.ForeignKeys
			next := make([]foreignKeyMeta, 0, len(prev)-1)
			next = append(next, prev[:idx]...)
			next = append(next, prev[idx+1:]...)
			prospective := cloneTableMeta(t.meta)
			prospective.ForeignKeys = next
			if err := checkPropertyGraphsForTableAlter(d.catalog.PropertyGraphs, definition.Table, sqlast.AlterDropConstraint, "", prospective, func(other string) *tableMeta {
				if ot := d.tables[other]; ot != nil {
					return ot.meta
				}
				return nil
			}, true); err != nil {
				return err
			}
			t.meta.ForeignKeys = next
			if published, pErr := d.persistCatalogLocked(); pErr != nil {
				if !published {
					t.meta.ForeignKeys = prev
				} else {
					d.advanceLayoutEpochLocked()
				}
				return pErr
			}
			t.schemaRev = d.nextTableSchemaRevLocked()
			d.advanceLayoutEpochLocked()
			return nil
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
			if published, pErr := d.persistCatalogLocked(); pErr != nil {
				if !published {
					t.meta.Checks = prevChecks
					t.meta.CheckNames = prevNames
					t.meta.invalidateCompiledConstraints()
				} else {
					t.schemaRev = d.nextTableSchemaRevLocked()
					d.advanceLayoutEpochLocked()
				}
				return pErr
			}
			t.schemaRev = d.nextTableSchemaRevLocked()
			d.advanceLayoutEpochLocked()
			return nil
		}
		if definition.IfExists || alt.IfExists {
			return nil
		}
		return fmt.Errorf("%w: constraint %q of relation %q does not exist", ErrConstraintNotFound, cname, definition.Table)
	case sqlast.AlterRenameConstraint:
		alt := statement.Tree().AlterTable
		if alt == nil || t.meta == nil {
			return nil
		}
		oldName, newName := alt.OldName, alt.NewName
		if t.meta.hasConstraintName(newName) {
			return fmt.Errorf("%w: constraint %q for relation %q already exists", ErrConstraintExists, newName, definition.Table)
		}
		for i := range t.meta.ForeignKeys {
			if t.meta.ForeignKeys[i].Name == oldName {
				prev := t.meta.ForeignKeys[i].Name
				t.meta.ForeignKeys[i].Name = newName
				if published, pErr := d.persistCatalogLocked(); pErr != nil {
					if !published {
						t.meta.ForeignKeys[i].Name = prev
					} else {
						d.advanceLayoutEpochLocked()
					}
					return pErr
				}
				t.schemaRev = d.nextTableSchemaRevLocked()
				d.advanceLayoutEpochLocked()
				return nil
			}
		}
		prevNames := slices.Clone(t.meta.CheckNames)
		if t.meta.renameCheckConstraint(oldName, newName) {
			if published, pErr := d.persistCatalogLocked(); pErr != nil {
				if !published {
					t.meta.CheckNames = prevNames
					t.meta.invalidateCompiledConstraints()
				} else {
					t.schemaRev = d.nextTableSchemaRevLocked()
					d.advanceLayoutEpochLocked()
				}
				return pErr
			}
			t.schemaRev = d.nextTableSchemaRevLocked()
			d.advanceLayoutEpochLocked()
			return nil
		}
		return fmt.Errorf("%w: constraint %q of relation %q does not exist", ErrConstraintNotFound, oldName, definition.Table)
	case sqlast.AlterRenameTable:
		if _, exists := d.tables[definition.NewName]; exists {
			return fmt.Errorf("%w: %q", ErrTableExists, definition.NewName)
		}
		if _, exists := d.catalog.PropertyGraphs[definition.NewName]; exists {
			return fmt.Errorf("%w: relation %q is a property graph", ErrTableExists, definition.NewName)
		}
		if err := checkPropertyGraphsForTableAlter(d.catalog.PropertyGraphs, definition.Table, sqlast.AlterRenameTable, "", t.meta, func(other string) *tableMeta {
			if ot := d.tables[other]; ot != nil {
				return ot.meta
			}
			return nil
		}, true); err != nil {
			return err
		}
		d.tables[definition.NewName] = t
		delete(d.tables, definition.Table)
		if d.catalog.Tables != nil {
			d.catalog.Tables[definition.NewName] = d.catalog.Tables[definition.Table]
			delete(d.catalog.Tables, definition.Table)
		}
		for _, otherTable := range d.tables {
			if otherTable == nil || otherTable.meta == nil {
				continue
			}
			for i := range otherTable.meta.ForeignKeys {
				if otherTable.meta.ForeignKeys[i].RefTable == definition.Table {
					otherTable.meta.ForeignKeys[i].RefTable = definition.NewName
				}
			}
		}
		savedGrants := cloneCatalogGrants(d.catalog.Grants)
		grantsChanged := d.renameObjectGrantsLocked(definition.Table, definition.NewName)
		published, err := d.persistCatalogLocked()
		if err != nil {
			if !published {
				if grantsChanged {
					d.catalog.Grants = savedGrants
				}
			} else {
				if grantsChanged {
					d.publishRBACSnapshotLocked()
				}
				d.advanceLayoutEpochLocked()
			}
			return err
		}
		if grantsChanged {
			d.publishRBACSnapshotLocked()
		}
		t.schemaRev = d.nextTableSchemaRevLocked()
		d.advanceLayoutEpochLocked()
		return nil
	case sqlast.AlterOwnerTo:
		// Ownership transfer is validated at the connection RBAC boundary.
		return nil
	default:
		return fmt.Errorf("vibedb: unsupported ALTER TABLE action %d", definition.Action)
	}
}

func compileMutatedColumnSchema(
	meta *tableMeta,
	path string,
	ifExists bool,
	mutate func(fields []store.SchemaField, idx int) ([]store.SchemaField, error),
) (*store.Schema, bool, error) {
	if meta == nil || meta.Schema == nil {
		if ifExists {
			return nil, true, nil
		}
		return nil, false, fmt.Errorf("%w: %q", query.ErrUndefinedColumn, path)
	}
	fields := make([]store.SchemaField, len(meta.Schema.Fields))
	idx := -1
	for i := range meta.Schema.Fields {
		fields[i] = store.SchemaField{
			Path:     meta.Schema.Fields[i].Path,
			Types:    store.SchemaType(meta.Schema.Fields[i].Types),
			Required: meta.Schema.Fields[i].Required,
		}
		if fields[i].Path == path {
			idx = i
		}
	}
	if idx < 0 {
		if ifExists {
			return nil, true, nil
		}
		return nil, false, fmt.Errorf("%w: %q", query.ErrUndefinedColumn, path)
	}
	nextFields, err := mutate(fields, idx)
	if err != nil {
		return nil, false, err
	}
	schema, err := store.CompileSchema(store.SchemaDefinition{
		Root:   store.SchemaType(meta.Schema.Root),
		Fields: nextFields,
	})
	if err != nil {
		return nil, false, fmt.Errorf("vibedb: ALTER TABLE: %w", err)
	}
	for _, pkPtr := range tableMetaPrimaryKeys(meta) {
		if err := validatePrimarySchema(pkPtr, schema); err != nil {
			return nil, false, fmt.Errorf("vibedb: ALTER TABLE primary key: %w", err)
		}
	}
	return schema, false, nil
}

// The storage schema sorts paths for stable hashing. The SQL catalog keeps
// declaration order so SELECT * and positional INSERT agree across reopen.
// Only DDL builds this temporary lookup. No ordinal is stored per field.
func (m *schemaMeta) fieldPositions() map[string]int {
	positions := make(map[string]int, len(m.Fields))
	for i := range m.Fields {
		positions[m.Fields[i].Path] = i
	}
	return positions
}

func (m *schemaMeta) moveField(positions map[string]int, from, to int) {
	if from != to {
		m.Fields[to], m.Fields[from] = m.Fields[from], m.Fields[to]
		positions[m.Fields[from].Path] = from
		positions[m.Fields[to].Path] = to
	}
}

func schemaMetaForCreate(schema *store.Schema, ct *sqlast.CreateTableStmt) *schemaMeta {
	m := schemaMetaFrom(schema)
	if m == nil || ct == nil || len(m.Fields) < 2 {
		return m
	}
	positions := m.fieldPositions()
	var buf [128]byte
	n := 0
	for i := range ct.Columns {
		if path := ct.Columns[i].Path; path != nil {
			if at, ok := positions[string(path.AppendPointer(buf[:0]))]; ok && at >= n {
				m.moveField(positions, at, n)
				n++
			}
		}
	}
	return m
}

// Keep surviving fields in their SQL order. A newly added field follows
// them. The compiled schema supplies the new type mask and nullability.
func preserveSchemaFieldMetadata(dst, src *schemaMeta) {
	if dst == nil || src == nil || len(dst.Fields) == 0 || len(src.Fields) == 0 {
		return
	}
	positions := dst.fieldPositions()
	n, missing := 0, -1
	for i, old := range src.Fields {
		at, ok := positions[old.Path]
		if !ok {
			missing = i
			continue
		}
		dst.moveField(positions, at, n)
		old.Types, old.Required = dst.Fields[n].Types, dst.Fields[n].Required
		dst.Fields[n] = old
		n++
	}
	// A single-column rename leaves exactly one new path at the end.
	// Keep the column at its old SQL ordinal.
	if missing >= 0 && len(dst.Fields) == len(src.Fields) && n+1 == len(dst.Fields) {
		renamed := dst.Fields[n]
		copy(dst.Fields[missing+1:], dst.Fields[missing:n])
		dst.Fields[missing] = renamed
	}
}

func (d *database) dropOwnedColumnSequencesLocked(tableName, colName string) error {
	var dropped []string
	var saved map[string]*sequenceMeta
	for name, meta := range d.catalog.Sequences {
		if meta != nil && meta.OwnerTable == tableName && meta.OwnerColumn == colName {
			if saved == nil {
				saved = make(map[string]*sequenceMeta)
			}
			saved[name] = meta
			dropped = append(dropped, name)
		}
	}
	if len(dropped) == 0 {
		return nil
	}
	for _, name := range dropped {
		delete(d.catalog.Sequences, name)
	}
	if published, err := d.persistCatalogLocked(); err != nil {
		if !published {
			for name, meta := range saved {
				d.catalog.Sequences[name] = meta
			}
		}
		return err
	}
	d.seqMu.Lock()
	for _, name := range dropped {
		if rt, ok := d.sequences[name]; ok {
			rt.mu.Lock()
			rt.dropped = true
			rt.mu.Unlock()
			delete(d.sequences, name)
		}
	}
	d.seqMu.Unlock()
	_ = d.deletePersistedSequenceEntries(dropped)
	return nil
}

func (d *database) updateRenamedColumnMetadataLocked(
	tableName, oldColName, newColName, newPtr string,
	oldField schemaFieldMeta,
) error {
	t := d.tables[tableName]
	if t == nil || t.meta == nil || t.meta.Schema == nil {
		return nil
	}
	changed := false
	if oldField.DefaultSQL != "" || oldField.Identity != "" || oldField.IdentitySequence != "" || oldField.GeneratedExpr != "" || oldField.ExactNumeric || oldField.SQLType != "" {
		for i := range t.meta.Schema.Fields {
			if t.meta.Schema.Fields[i].Path == newPtr {
				t.meta.Schema.Fields[i].DefaultSQL = oldField.DefaultSQL
				t.meta.Schema.Fields[i].Identity = oldField.Identity
				t.meta.Schema.Fields[i].IdentitySequence = oldField.IdentitySequence
				t.meta.Schema.Fields[i].GeneratedExpr = oldField.GeneratedExpr
				t.meta.Schema.Fields[i].ExactNumeric = oldField.ExactNumeric
				t.meta.Schema.Fields[i].SQLType = oldField.SQLType
				changed = true
				break
			}
		}
	}
	var updatedSeqs []string
	for name, meta := range d.catalog.Sequences {
		if meta != nil && meta.OwnerTable == tableName && meta.OwnerColumn == oldColName {
			meta.OwnerColumn = newColName
			updatedSeqs = append(updatedSeqs, name)
			changed = true
		}
	}
	oldPtr := string(appendUpdateColumnPointer(nil, oldColName))
	for i := range t.meta.ForeignKeys {
		for j := range t.meta.ForeignKeys[i].Columns {
			if t.meta.ForeignKeys[i].Columns[j] == oldPtr {
				t.meta.ForeignKeys[i].Columns[j] = newPtr
				changed = true
			}
		}
	}
	for _, otherTable := range d.tables {
		if otherTable == nil || otherTable.meta == nil {
			continue
		}
		for i := range otherTable.meta.ForeignKeys {
			if otherTable.meta.ForeignKeys[i].RefTable == tableName {
				for j := range otherTable.meta.ForeignKeys[i].RefColumns {
					if otherTable.meta.ForeignKeys[i].RefColumns[j] == oldPtr {
						otherTable.meta.ForeignKeys[i].RefColumns[j] = newPtr
						changed = true
					}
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
	if len(updatedSeqs) > 0 {
		d.seqMu.RLock()
		for _, name := range updatedSeqs {
			if rt, ok := d.sequences[name]; ok {
				rt.mu.Lock()
				rt.meta.OwnerColumn = newColName
				rt.mu.Unlock()
			}
		}
		d.seqMu.RUnlock()
	}
	d.advanceLayoutEpochLocked()
	return nil
}

// validateStoredRowChecks reports the first row of t that breaks a CHECK meta
// declares.
func validateStoredRowChecks(ctx context.Context, t *table, meta *tableMeta, clock query.Clock) error {
	if t.collection == nil {
		return nil
	}
	snapshot, err := t.collection.Snapshot()
	if err != nil {
		return err
	}
	defer snapshot.Close()
	return rangeTableSnapshotRaw(t, snapshot, t.collection.MaxKeyBytes(), func(_, document []byte) error {
		if err := contextCheckpoint(ctx); err != nil {
			return err
		}
		return validateCheckConstraints(meta, document, clock)
	})
}
