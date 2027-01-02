package driver

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibekit/bytemap"
)

const primaryKeySchemaTypes = store.SchemaBool | store.SchemaNumber | store.SchemaString

func (m *schemaMeta) fieldAt(path string) int {
	if m == nil {
		return -1
	}
	for i := range m.Fields {
		if m.Fields[i].Path == path {
			return i
		}
	}
	return -1
}

func (m *schemaMeta) findField(path string) (schemaFieldMeta, bool) {
	if idx := m.fieldAt(path); idx >= 0 {
		return m.Fields[idx], true
	}
	return schemaFieldMeta{}, false
}

func (m *schemaMeta) copyColumnMetadata(path string, src schemaFieldMeta) bool {
	if idx := m.fieldAt(path); idx >= 0 {
		dst := &m.Fields[idx]
		dst.DefaultSQL = src.DefaultSQL
		dst.Identity = src.Identity
		dst.IdentitySequence = src.IdentitySequence
		dst.GeneratedExpr = src.GeneratedExpr
		dst.ExactNumeric = src.ExactNumeric
		dst.SQLType = src.SQLType
		return true
	}
	return false
}

func (m *schemaMeta) setColumnTypeMeta(path string, exactNumeric bool, sqlType string) {
	if idx := m.fieldAt(path); idx >= 0 {
		m.Fields[idx].ExactNumeric = exactNumeric
		m.Fields[idx].SQLType = sqlType
	}
}

func (prevSchema *schemaMeta) prepareAltered(schema *store.Schema) *schemaMeta {
	nextSchema := schemaMetaFrom(schema)
	if prevSchema != nil && nextSchema != nil {
		nextSchema.preserveFieldMetadata(prevSchema)
	}
	return nextSchema
}

func (meta *tableMeta) checkGeneratedColumnDependency(tableName, colPath, verb string) error {
	if genCol := meta.columnReferencedByGenerated(colPath); genCol != "" {
		return fmt.Errorf(
			"%w: cannot %s column %q of table %q because generated column %q depends on it",
			ErrDependentObjects, verb, strings.TrimPrefix(colPath, "/"), tableName, genCol,
		)
	}
	return nil
}

func (meta *tableMeta) findForeignKeyIndex(name string) int {
	for i := range meta.ForeignKeys {
		if meta.ForeignKeys[i].Name == name {
			return i
		}
	}
	return -1
}

func (meta *tableMeta) dropForeignKeyOrCheck(name string) (dropped bool) {
	if idx := meta.findForeignKeyIndex(name); idx >= 0 {
		meta.ForeignKeys = append(meta.ForeignKeys[:idx], meta.ForeignKeys[idx+1:]...)
		return true
	}
	return meta.dropCheckConstraint(name)
}

func (meta *tableMeta) renameForeignKey(oldName, newName string) (idx int, prev string, ok bool) {
	if i := meta.findForeignKeyIndex(oldName); i >= 0 {
		prev = meta.ForeignKeys[i].Name
		meta.ForeignKeys[i].Name = newName
		return i, prev, true
	}
	return -1, "", false
}

func replaceStringValue(slice []string, oldVal, newVal string) bool {
	changed := false
	for i := range slice {
		if slice[i] == oldVal {
			slice[i] = newVal
			changed = true
		}
	}
	return changed
}

func replaceIndexPaths(indexes []indexMeta, oldPath, newPath string) {
	for i := range indexes {
		replaceStringValue(indexes[i].Paths, oldPath, newPath)
	}
}

func replaceFKColumnPaths(fks []foreignKeyMeta, oldPath, newPath string) bool {
	changed := false
	for i := range fks {
		if replaceStringValue(fks[i].Columns, oldPath, newPath) {
			changed = true
		}
	}
	return changed
}

func cloneSchemaFields(m *schemaMeta) []store.SchemaField {
	fields := make([]store.SchemaField, len(m.Fields))
	for i := range m.Fields {
		fields[i] = store.SchemaField{
			Path:     m.Fields[i].Path,
			Types:    store.SchemaType(m.Fields[i].Types),
			Required: m.Fields[i].Required,
		}
	}
	return fields
}

func (meta *tableMeta) compileAndValidateSchema(
	root store.SchemaType,
	fields []store.SchemaField,
	errPrefix string,
) (*store.Schema, error) {
	schema, err := store.CompileSchema(store.SchemaDefinition{
		Root:   root,
		Fields: fields,
	})
	if err != nil {
		return nil, fmt.Errorf("%s: %w", errPrefix, err)
	}
	for _, pkPtr := range meta.primaryKeyPaths() {
		if err := validatePrimarySchema(pkPtr, schema); err != nil {
			return nil, fmt.Errorf("vibedb: ALTER TABLE primary key: %w", err)
		}
	}
	return schema, nil
}

// compileAddedColumnSchema builds the complete immutable target schema for one
// additive ALTER. A schemaless SQL table still has a driver-enforced scalar
// primary key, so its first declared column also makes that invariant explicit.
func (meta *tableMeta) compileAddedColumnSchema(
	field store.SchemaField,
	ifNotExists bool,
) (*store.Schema, bool, error) {
	if meta == nil {
		return nil, false, fmt.Errorf("vibedb: ALTER TABLE has no table metadata")
	}
	root := store.SchemaObject
	var fields []store.SchemaField
	if meta.Schema == nil {
		for _, pkPtr := range meta.primaryKeyPaths() {
			fields = append(fields, store.SchemaField{
				Path: pkPtr, Types: primaryKeySchemaTypes, Required: true,
			})
		}
	} else {
		root = store.SchemaType(meta.Schema.Root)
		fields = cloneSchemaFields(meta.Schema)
	}
	for i := range fields {
		if fields[i].Path != field.Path {
			continue
		}
		if ifNotExists {
			return nil, true, nil
		}
		return nil, false, fmt.Errorf("%w: %q", ErrColumnExists, field.Path)
	}
	fields = append(fields, field)
	schema, err := meta.compileAndValidateSchema(root, fields, "vibedb: ALTER TABLE ADD COLUMN")
	return schema, false, err
}

func (meta *tableMeta) compileMutatedColumnSchema(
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
	fields := cloneSchemaFields(meta.Schema)
	idx := -1
	for i := range fields {
		if fields[i].Path == path {
			idx = i
			break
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
	schema, err := meta.compileAndValidateSchema(store.SchemaType(meta.Schema.Root), nextFields, "vibedb: ALTER TABLE")
	return schema, false, err
}

func (meta *tableMeta) compileSetNullabilitySchema(path string, notNull bool) (*store.Schema, bool, error) {
	return meta.compileMutatedColumnSchema(path, false, func(fields []store.SchemaField, idx int) ([]store.SchemaField, error) {
		fields[idx].Required = notNull
		if notNull {
			fields[idx].Types &^= store.SchemaNull
		} else {
			fields[idx].Types |= store.SchemaNull
		}
		return fields, nil
	})
}

func (meta *tableMeta) compileSetTypeSchema(path string, newTypes store.SchemaType) (*store.Schema, bool, error) {
	return meta.compileMutatedColumnSchema(path, false, func(fields []store.SchemaField, idx int) ([]store.SchemaField, error) {
		t := newTypes
		if !fields[idx].Required {
			t |= store.SchemaNull
		}
		fields[idx].Types = t
		return fields, nil
	})
}

func (meta *tableMeta) compileRenameColumnSchema(oldPath, newPath string) (*store.Schema, bool, error) {
	return meta.compileMutatedColumnSchema(oldPath, false, func(fields []store.SchemaField, idx int) ([]store.SchemaField, error) {
		for i := range fields {
			if fields[i].Path == newPath {
				return nil, fmt.Errorf("%w: %q", ErrColumnExists, newPath)
			}
		}
		fields[idx].Path = newPath
		return fields, nil
	})
}

func (meta *tableMeta) compileDropColumnSchema(path string, ifExists bool) (*store.Schema, bool, error) {
	return meta.compileMutatedColumnSchema(path, ifExists, func(fields []store.SchemaField, idx int) ([]store.SchemaField, error) {
		return append(fields[:idx], fields[idx+1:]...), nil
	})
}

func (meta *tableMeta) applyColumnDefaultChange(alt *sqlast.AlterTableStmt, action sqlast.AlterTableAction, fallbackPath string) (changed bool, err error) {
	if alt == nil || meta == nil || meta.Schema == nil || alt.Column.Path == nil {
		return false, nil
	}
	verb, val := "have a", alt.Column.DefaultSQL
	if action == sqlast.AlterDropDefault {
		verb, val = "drop a", ""
	}
	f, _, err := meta.mutableDefaultField(alt, fallbackPath, verb)
	if err != nil {
		if errors.Is(err, query.ErrUndefinedColumn) {
			return false, nil
		}
		return false, err
	}
	f.DefaultSQL = val
	meta.invalidateCompiledConstraints()
	return true, nil
}

func (meta *tableMeta) mutableDefaultField(alt *sqlast.AlterTableStmt, fallbackPath, verb string) (*schemaFieldMeta, string, error) {
	if meta.Schema == nil || alt.Column.Path == nil {
		return nil, "", fmt.Errorf("%w: %q", query.ErrUndefinedColumn, fallbackPath)
	}
	ptr := string(alt.Column.Path.AppendPointer(nil))
	for i := range meta.Schema.Fields {
		if meta.Schema.Fields[i].Path != ptr {
			continue
		}
		f := &meta.Schema.Fields[i]
		if f.GeneratedExpr != "" {
			return nil, "", fmt.Errorf("%w: column %q is a generated column and cannot %s DEFAULT", ErrInvalidTableDefinition, strings.TrimPrefix(ptr, "/"), verb)
		}
		if f.Identity != "" {
			return nil, "", fmt.Errorf("%w: column %q is an identity column and cannot %s DEFAULT", ErrInvalidTableDefinition, strings.TrimPrefix(ptr, "/"), verb)
		}
		return f, ptr, nil
	}
	return nil, "", fmt.Errorf("%w: %q", query.ErrUndefinedColumn, ptr)
}

func prepareDropColumnMetadata(
	tableName, colPath string,
	meta *tableMeta,
	checkExclude func(tableName, colPath string) (string, bool),
) (nextIndexes []indexMeta, nextChecks, nextCheckNames []string, checksChanged bool, err error) {
	colName := strings.TrimPrefix(colPath, "/")
	if checkExclude != nil {
		if excName, hasExc := checkExclude(tableName, colPath); hasExc {
			return nil, nil, nil, false, fmt.Errorf(
				"%w: cannot drop column %q of table %q because exclude constraint %q depends on it",
				ErrDependentObjects, colName, tableName, excName,
			)
		}
	}
	if meta != nil && len(meta.Checks) > 0 {
		var allCols []string
		if meta.Schema != nil {
			allCols = make([]string, 0, len(meta.Schema.Fields))
			for i := range meta.Schema.Fields {
				if k, ok := unescapeTopLevelPointerKey(meta.Schema.Fields[i].Path); ok {
					allCols = append(allCols, k)
				}
			}
		}
		for i, checkSQL := range meta.Checks {
			refsDrop, refsOther := ClassifyCheckColumnDependencies(checkSQL, colName, allCols)
			if refsDrop && refsOther {
				cName := fmt.Sprintf("check_%d", i+1)
				if i < len(meta.CheckNames) && meta.CheckNames[i] != "" {
					cName = meta.CheckNames[i]
				}
				return nil, nil, nil, false, fmt.Errorf(
					"%w: cannot drop column %q of table %q because check constraint %q depends on it",
					ErrDependentObjects, colName, tableName, cName,
				)
			}
			if refsDrop {
				checksChanged = true
				continue
			}
			nextChecks = append(nextChecks, checkSQL)
			if i < len(meta.CheckNames) {
				nextCheckNames = append(nextCheckNames, meta.CheckNames[i])
			} else {
				nextCheckNames = append(nextCheckNames, "")
			}
		}
	}
	if meta != nil {
		for _, idx := range meta.Indexes {
			if slices.Contains(idx.Paths, colPath) {
				if len(idx.Paths) > 1 {
					return nil, nil, nil, false, fmt.Errorf(
						"%w: cannot drop column %q of table %q because index %q depends on it",
						ErrDependentObjects, colName, tableName, idx.Name,
					)
				}
				continue
			}
			nextIndexes = append(nextIndexes, idx)
		}
	}
	return nextIndexes, nextChecks, nextCheckNames, checksChanged, nil
}

// The storage schema sorts paths for stable hashing. The SQL catalog keeps
// declaration order so SELECT * and positional INSERT agree across reopen.
// Only DDL builds this temporary lookup. No ordinal is stored per field.
func (m *schemaMeta) fieldPositions() bytemap.Table[int] {
	var positions bytemap.Table[int]
	positions.Reserve(len(m.Fields))
	for i := range m.Fields {
		positions.PutString(m.Fields[i].Path, i)
	}
	return positions
}

func (m *schemaMeta) moveField(positions *bytemap.Table[int], from, to int) {
	if from != to {
		m.Fields[to], m.Fields[from] = m.Fields[from], m.Fields[to]
		positions.PutString(m.Fields[from].Path, from)
		positions.PutString(m.Fields[to].Path, to)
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
			if at, ok := positions.Get(path.AppendPointer(buf[:0])); ok && at >= n {
				m.moveField(&positions, at, n)
				n++
			}
		}
	}
	return m
}

// Keep surviving fields in their SQL order. A newly added field follows
// them. The compiled schema supplies the new type mask and nullability.
func (dst *schemaMeta) preserveFieldMetadata(src *schemaMeta) {
	if dst == nil || src == nil || len(dst.Fields) == 0 || len(src.Fields) == 0 {
		return
	}
	positions := dst.fieldPositions()
	n, missing := 0, -1
	for i, old := range src.Fields {
		at, ok := positions.GetString(old.Path)
		if !ok {
			missing = i
			continue
		}
		dst.moveField(&positions, at, n)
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
	return t.rangeSnapshotRaw(snapshot, t.collection.MaxKeyBytes(), func(_, document []byte) error {
		if err := contextCheckpoint(ctx); err != nil {
			return err
		}
		return meta.validateCheckConstraints(document, clock)
	})
}
