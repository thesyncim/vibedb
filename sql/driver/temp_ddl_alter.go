package driver

import (
	"context"
	sqldriver "database/sql/driver"
	"fmt"
	"slices"
	"strings"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	vibejson "github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibekit/bytemap"
)

func (c *conn) execAlterTempTable(ctx context.Context, s *stmt) (sqldriver.Result, error) {
	if err := contextCheckpoint(ctx); err != nil {
		return nil, err
	}
	def, err := s.mutation.LowerAlterTable()
	if err != nil {
		return nil, err
	}
	tbl, bare, _ := c.temps.lookup(def.Table)
	if tbl == nil {
		if def.IfExists {
			return result{}, nil
		}
		return nil, fmt.Errorf("%w: %q", ErrTableNotFound, def.Table)
	}
	if len(tbl.meta.Triggers) > 0 {
		return nil, errTriggerDependency
	}
	alt := s.tree.AlterTable
	if c.memory == nil && alt != nil && (alt.ForeignKey != nil || alt.Column.ForeignKey != nil) {
		return nil, sqlast.NewFeatureNotSupportedError(s.text, 0, "temporary tables cannot have foreign keys")
	}
	if err := c.checkAlterTempDeps(bare, tbl, def.Action); err != nil {
		return nil, err
	}
	if def.Action == sqlast.AlterRenameTable {
		if err := c.checkAlterTempPropertyGraphs(bare, def.Action, "", tbl.meta); err != nil {
			return nil, err
		}
	}
	limits := tempMutationLimits()
	next := tbl.clone()

	switch def.Action {
	case sqlast.AlterAddColumn:
		noop, err := c.alterTempAddColumn(ctx, next, bare, def, alt, limits)
		if err != nil || noop {
			return result{}, err
		}
	case sqlast.AlterDropColumn:
		noop, err := c.alterTempDropColumn(next, bare, def, limits)
		if err != nil || noop {
			return result{}, err
		}
	case sqlast.AlterSetNotNull:
		if err := next.mutateColumnField(def.Field.Path, func(f *store.SchemaField) error {
			f.Required = true
			f.Types &^= store.SchemaNull
			return nil
		}); err != nil {
			return nil, err
		}
		if err := c.revalidateTempTableRows(next, limits); err != nil {
			return nil, err
		}
	case sqlast.AlterDropNotNull:
		if !next.syntheticPK && next.meta.isTempPKPath(def.Field.Path) {
			return nil, fmt.Errorf("%w: ALTER TABLE cannot drop NOT NULL on primary key column %q", ErrInvalidTableDefinition, def.Field.Path)
		}
		if err := next.mutateColumnField(def.Field.Path, func(f *store.SchemaField) error {
			f.Required = false
			f.Types |= store.SchemaNull
			return nil
		}); err != nil {
			return nil, err
		}
	case sqlast.AlterSetType:
		if err := c.alterTempSetType(next, def, alt, limits); err != nil {
			return nil, err
		}
	case sqlast.AlterSetDefault:
		if alt != nil {
			if err := next.setColumnDefault(&alt.Column, alt.Column.DefaultSQL, "have"); err != nil {
				return nil, err
			}
		}
	case sqlast.AlterDropDefault:
		if alt != nil {
			if err := next.setColumnDefault(&alt.Column, "", "drop"); err != nil {
				return nil, err
			}
		}
	case sqlast.AlterRenameColumn:
		if err := c.alterTempRenameColumn(next, bare, def, limits); err != nil {
			return nil, err
		}
	case sqlast.AlterRenameTable:
		if err := c.alterTempRenameTable(bare, next, def.NewName); err != nil {
			return nil, err
		}
		return result{}, nil
	case sqlast.AlterAddConstraint:
		if err := c.alterTempAddConstraint(ctx, s.text, bare, next, alt, limits); err != nil {
			return nil, err
		}
	case sqlast.AlterDropConstraint:
		if alt != nil {
			if err := c.checkAlterTempDropConstraintGraphs(bare, next.meta, alt.NewName); err != nil {
				return nil, err
			}
			if !c.temps.dropMemoryForeignKey(next, alt.NewName) && !next.meta.dropCheckConstraint(alt.NewName) {
				if !def.IfExists && !alt.IfExists {
					return nil, fmt.Errorf("%w: constraint %q of relation %q does not exist", ErrConstraintNotFound, alt.NewName, bare)
				}
			}
		}
	case sqlast.AlterRenameConstraint:
		if alt != nil {
			if next.meta.hasConstraintName(alt.NewName) {
				return nil, fmt.Errorf("%w: constraint %q for relation %q already exists", ErrConstraintExists, alt.NewName, bare)
			}
			if !next.meta.renameCheckConstraint(alt.OldName, alt.NewName) {
				return nil, fmt.Errorf("%w: constraint %q of relation %q does not exist", ErrConstraintNotFound, alt.OldName, bare)
			}
		}
	}

	switch def.Action {
	case sqlast.AlterDropColumn, sqlast.AlterRenameColumn, sqlast.AlterSetType, sqlast.AlterDropNotNull:
		if err := c.checkAlterTempPropertyGraphs(bare, def.Action, def.Field.Path, next.meta); err != nil {
			return nil, err
		}
	}
	c.temps.tables.set(bare, next)
	c.finishTempDDL(true)
	return result{}, nil
}

func (c *conn) checkAlterTempDropConstraintGraphs(bare string, meta *tableMeta, constraintName string) error {
	if c.memory == nil || c.temps.propertyGraphs.len() == 0 {
		return nil
	}
	prospective := meta.clone()
	if !prospective.dropForeignKeyOrCheck(constraintName) {
		return nil
	}
	return c.checkAlterTempPropertyGraphs(bare, sqlast.AlterDropConstraint, "", prospective)
}

func (c *conn) checkAlterTempPropertyGraphs(bare string, action sqlast.AlterTableAction, colPtr string, proposedMeta *tableMeta) error {
	if c.memory == nil || c.temps.propertyGraphs.len() == 0 {
		return nil
	}
	metas := newNameTable[*propertyGraphMeta](c.temps.propertyGraphs.len())
	for name, g := range c.temps.propertyGraphs.all {
		if g != nil && (g.Vertices == bare || g.Edges == bare) {
			metas.set(name, propertyGraphMetaFromDef(g.SessionGraphDefinition))
		}
	}
	if metas.len() == 0 {
		return nil
	}
	return checkPropertyGraphsForTableAlter(metas, bare, action, colPtr, proposedMeta, func(name string) *tableMeta {
		if t := c.temps.tables.get(name); t != nil {
			return t.meta
		}
		return nil
	}, false)
}

func (c *conn) checkAlterTempDeps(bare string, tbl *tempTable, action sqlast.AlterTableAction) error {
	switch action {
	case sqlast.AlterRenameTable, sqlast.AlterRenameColumn, sqlast.AlterDropColumn, sqlast.AlterSetType, sqlast.AlterDropNotNull, sqlast.AlterDropConstraint:
	default:
		return nil
	}
	if action == sqlast.AlterDropNotNull || action == sqlast.AlterDropConstraint {
		return nil
	}
	if tbl.incoming > 0 || len(tbl.fks) > 0 {
		return fmt.Errorf("%w: ALTER would invalidate memory foreign keys", ErrDependentObjects)
	}
	return c.temps.checkViewDependents(bare, false)
}

func (c *conn) alterTempAddColumn(ctx context.Context, next *tempTable, bare string, def query.AlterTableDefinition, alt *sqlast.AlterTableStmt, limits durable.Options) (bool, error) {
	fields := next.meta.Schema.fields()
	for _, f := range fields {
		if f.Path == def.Field.Path {
			if def.IfNotExists {
				return true, nil
			}
			return false, fmt.Errorf("%w: %q", ErrColumnExists, def.Field.Path)
		}
	}
	fields = append(fields, def.Field)
	schema, err := store.CompileSchema(store.SchemaDefinition{Root: store.SchemaObject, Fields: fields})
	if err != nil {
		return false, fmt.Errorf("vibedb: ALTER TABLE ADD COLUMN: %w", err)
	}
	if !next.syntheticPK {
		if err := validatePrimarySchema(next.meta.PrimaryKey, schema); err != nil {
			return false, fmt.Errorf("vibedb: ALTER TABLE primary key: %w", err)
		}
	}
	next.installCompiledSchema(schema, "", -1, schemaFieldMeta{})
	added, err := newAddedColumn(&alt.Column, c.exprEnv())
	if err != nil {
		return false, err
	}
	if added.ownsSequence() {
		if err := added.newSequence(c.temps.allocateOwnedSequenceName(bare, added.key, nil), bare); err != nil {
			return false, err
		}
	}
	added.declare(next.meta)
	if err := added.prepare(next.meta); err != nil {
		return false, err
	}
	for key, document := range next.rows.all {
		row, err := added.rewrite(document, next.schema, limits.MaxDocumentBytes)
		if err != nil {
			return false, err
		}
		next.rows.put(key, row)
	}
	if alt.Column.ForeignKey != nil {
		if err := c.addMemoryForeignKey(ctx, next, bare, *alt.Column.ForeignKey); err != nil {
			return false, err
		}
	}
	if added.sequence != nil {
		c.temps.sequences.set(added.sequence.Name(), added.sequence)
	}
	return false, nil
}

func (c *conn) alterTempDropColumn(next *tempTable, bare string, def query.AlterTableDefinition, limits durable.Options) (bool, error) {
	if !next.syntheticPK && next.meta.isTempPKPath(def.Field.Path) {
		return false, fmt.Errorf("%w: cannot DROP PRIMARY KEY column %q", ErrInvalidTableDefinition, def.Field.Path)
	}
	if err := next.meta.checkGeneratedColumnDependency(bare, def.Field.Path, "drop"); err != nil {
		return false, err
	}
	if next.meta.Schema == nil {
		if def.IfExists {
			return true, nil
		}
		return false, fmt.Errorf("vibedb: column %q does not exist", def.Field.Path)
	}
	found := false
	fields := make([]store.SchemaField, 0, len(next.meta.Schema.Fields))
	for _, f := range next.meta.Schema.Fields {
		if f.Path == def.Field.Path {
			found = true
			continue
		}
		fields = append(fields, store.SchemaField{Path: f.Path, Types: store.SchemaType(f.Types), Required: f.Required})
	}
	if !found {
		if def.IfExists {
			return true, nil
		}
		return false, fmt.Errorf("vibedb: column %q does not exist", def.Field.Path)
	}
	nextIndexes, nextChecks, nextCheckNames, checksChanged, err := prepareDropColumnMetadata(
		bare, def.Field.Path, next.meta, nil,
	)
	if err != nil {
		return false, err
	}
	var schema *store.Schema
	if len(fields) > 0 {
		var err error
		if schema, err = store.CompileSchema(store.SchemaDefinition{Root: store.SchemaObject, Fields: fields}); err != nil {
			return false, err
		}
	}
	next.installCompiledSchema(schema, "", -1, schemaFieldMeta{})
	next.meta.Indexes = nextIndexes
	if checksChanged {
		next.meta.Checks = nextChecks
		next.meta.CheckNames = nextCheckNames
		next.meta.invalidateCompiledConstraints()
	}
	next.rows.unique = nil
	colName, ok := unescapeTopLevelPointerKey(def.Field.Path)
	if !ok {
		return false, fmt.Errorf("vibedb: DROP COLUMN requires a top-level field")
	}
	for k, doc := range next.rows.all {
		updated, err := RewriteJSONDocumentDropColumn(doc, colName, limits.MaxDocumentBytes)
		if err != nil {
			return false, err
		}
		next.rows.put(k, updated)
	}
	if c.memory != nil {
		c.temps.alterOwnedSequenceColumn(bare, colName, "")
	}
	return false, nil
}

func (c *conn) alterTempSetType(next *tempTable, def query.AlterTableDefinition, alt *sqlast.AlterTableStmt, limits durable.Options) error {
	usingSQL := ""
	if alt != nil {
		usingSQL = strings.TrimSpace(alt.UsingSQL)
	}
	var conv *AlterTypeConverter
	if usingSQL != "" {
		colName, ok := unescapeTopLevelPointerKey(def.Field.Path)
		if !ok {
			return fmt.Errorf("vibedb: ALTER COLUMN TYPE USING requires a top-level field")
		}
		oldField, _ := next.meta.Schema.findField(def.Field.Path)
		var convErr error
		conv, convErr = NewAlterTypeConverter(colName, jsonTypeFromStore(def.Field.Types), oldField.Required, usingSQL, next.meta)
		if convErr != nil {
			return convErr
		}
		defer conv.Close()
	}
	if err := next.mutateColumnField(def.Field.Path, func(f *store.SchemaField) error {
		newTypes := def.Field.Types
		if !f.Required {
			newTypes |= store.SchemaNull
		}
		f.Types = newTypes
		return nil
	}); err != nil {
		return err
	}
	if alt != nil && next.meta.Schema != nil {
		for i := range next.meta.Schema.Fields {
			if next.meta.Schema.Fields[i].Path == def.Field.Path {
				next.meta.Schema.Fields[i].ExactNumeric = alt.Column.ExactNumeric
				next.meta.Schema.Fields[i].SQLType = alt.Column.SQLType
				break
			}
		}
	}
	if conv != nil {
		for k, doc := range next.rows.all {
			updated, err := conv.ConvertDocument(doc, limits.MaxDocumentBytes)
			if err != nil {
				return err
			}
			next.rows.put(k, updated)
		}
	}
	if err := c.revalidateTempTableRows(next, limits); err != nil {
		return err
	}
	if conv != nil {
		for _, doc := range next.rows.all {
			if err := next.meta.validateCheckConstraints(doc, c.sqlClock()); err != nil {
				return err
			}
		}
	}
	if !next.syntheticPK && next.meta.isTempPKPath(def.Field.Path) {
		var rekeyed memoryRows
		for _, doc := range next.rows.all {
			newKey, err := next.documentKey(doc, limits.MaxKeyBytes)
			if err != nil {
				return err
			}
			if _, idx := rekeyed.probe(newKey); idx >= 0 {
				return c.duplicateKey(newKey)
			}
			rekeyed.put(newKey, doc)
		}
		next.rows = rekeyed
	}
	next.rows.unique = nil
	return next.validateUniqueIndexOverDocs(next.meta.Indexes, &next.rows)
}

func (c *conn) alterTempRenameColumn(next *tempTable, bare string, def query.AlterTableDefinition, limits durable.Options) error {
	if !next.syntheticPK && next.meta.isTempPKPath(def.Field.Path) {
		return fmt.Errorf("vibedb: ALTER TABLE cannot rename primary key column %q", def.Field.Path)
	}
	if err := next.meta.checkGeneratedColumnDependency(bare, def.Field.Path, "rename"); err != nil {
		return err
	}
	oldCol, ok := unescapeTopLevelPointerKey(def.Field.Path)
	if !ok {
		return fmt.Errorf("vibedb: RENAME COLUMN requires a top-level field")
	}
	newPtr := string(appendUpdateColumnPointer(nil, def.NewName))
	if err := next.mutateColumnField(def.Field.Path, func(f *store.SchemaField) error {
		f.Path = newPtr
		return nil
	}); err != nil {
		return err
	}
	for k, doc := range next.rows.all {
		updated, err := rewriteJSONDocumentRenameColumn(doc, oldCol, def.NewName, limits.MaxDocumentBytes)
		if err != nil {
			return err
		}
		next.rows.put(k, updated)
	}
	replaceIndexPaths(next.meta.Indexes, def.Field.Path, newPtr)
	replaceFKColumnPaths(next.meta.ForeignKeys, def.Field.Path, newPtr)
	next.rows.unique = nil
	next.meta.invalidateCompiledConstraints()
	if c.memory != nil {
		c.temps.alterOwnedSequenceColumn(bare, oldCol, def.NewName)
	}
	return nil
}

func (c *conn) alterTempRenameTable(bare string, next *tempTable, rawNewName string) error {
	newName, _ := stripPGTempPrefix(rawNewName)
	if err := validateCatalogTableName(newName); err != nil {
		return err
	}
	if c.temps.nameExists(newName, c.memory != nil) {
		return fmt.Errorf("%w: %q", ErrTableExists, newName)
	}
	next.name = newName
	c.temps.tables.remove(bare)
	for seqName, seq := range c.temps.sequences.all {
		if seq.table == bare {
			renamed := *seq
			renamed.table = newName
			c.temps.sequences.set(seqName, &renamed)
		}
	}
	c.temps.tables.set(newName, next)
	c.finishTempDDL(true)
	return nil
}

func (c *conn) alterTempAddConstraint(ctx context.Context, stmtText, bare string, next *tempTable, alt *sqlast.AlterTableStmt, limits durable.Options) error {
	if alt == nil {
		return nil
	}
	if len(alt.PrimaryKey) > 0 {
		return sqlast.NewFeatureNotSupportedError(stmtText, 0, "adding a primary key to a temporary or memory table is not supported")
	}
	if alt.Exclude != nil {
		return sqlast.NewFeatureNotSupportedError(stmtText, 0, "EXCLUDE constraints on temporary or memory tables are not supported")
	}
	if len(alt.UniqueColumns) > 0 {
		if err := next.addUniqueConstraint(bare, alt.NewName, alt.UniqueColumns); err != nil {
			return err
		}
	}
	// Validate and apply CHECK constraints before addMemoryForeignKey so a
	// failing CHECK cannot leave parent.incoming incremented on a live table.
	if alt.Column.CheckSQL != "" {
		next.meta.addCheckConstraint(alt.NewName, alt.Column.CheckSQL)
		if err := next.meta.validateRules(); err != nil {
			return err
		}
		if err := c.revalidateTempTableRows(next, limits); err != nil {
			return err
		}
	}
	if alt.ForeignKey != nil {
		if err := c.addMemoryForeignKey(ctx, next, bare, *alt.ForeignKey); err != nil {
			return err
		}
	}
	return nil
}

func (m *schemaMeta) fields() []store.SchemaField {
	if m == nil {
		return nil
	}
	fields := make([]store.SchemaField, len(m.Fields))
	for i, f := range m.Fields {
		fields[i] = store.SchemaField{Path: f.Path, Types: store.SchemaType(f.Types), Required: f.Required}
	}
	return fields
}

func (tbl *tempTable) setColumnDefault(col *sqlast.ColumnDef, value, op string) error {
	if col.Path == nil || tbl.meta.Schema == nil {
		return nil
	}
	var ptrBuf [64]byte
	ptrStr := string(col.Path.AppendPointer(ptrBuf[:0]))
	for i := range tbl.meta.Schema.Fields {
		f := &tbl.meta.Schema.Fields[i]
		if f.Path != ptrStr {
			continue
		}
		if f.GeneratedExpr != "" {
			return fmt.Errorf("%w: column %q is a generated column and cannot %s a DEFAULT", ErrInvalidTableDefinition, strings.TrimPrefix(ptrStr, "/"), op)
		}
		if f.Identity != "" {
			return fmt.Errorf("%w: column %q is an identity column and cannot %s a DEFAULT", ErrInvalidTableDefinition, strings.TrimPrefix(ptrStr, "/"), op)
		}
		f.DefaultSQL = value
		tbl.meta.invalidateCompiledConstraints()
		return nil
	}
	return nil
}

func (meta *tableMeta) isTempPKPath(ptr string) bool {
	return meta != nil && (meta.PrimaryKey == ptr || slices.Contains(meta.PrimaryKeys, ptr))
}

func (tbl *tempTable) installCompiledSchema(schema *store.Schema, renamedPath string, oldIdx int, old schemaFieldMeta) {
	var newMeta *schemaMeta
	if schema != nil {
		newMeta = schemaMetaFrom(schema)
		newMeta.preserveFieldMetadata(tbl.meta.Schema)
		if renamedPath != "" && oldIdx >= 0 {
			for i := range newMeta.Fields {
				if newMeta.Fields[i].Path == renamedPath {
					copied := old
					copied.Path = renamedPath
					copied.Types = newMeta.Fields[i].Types
					copied.Required = newMeta.Fields[i].Required
					newMeta.Fields[i] = copied
					break
				}
			}
		}
	}
	tbl.meta.Schema = newMeta
	tbl.meta.invalidateCompiledConstraints()
	tbl.schema = schema
}

func (tbl *tempTable) mutateColumnField(ptr string, mutate func(*store.SchemaField) error) error {
	if tbl.meta == nil || tbl.meta.Schema == nil {
		return fmt.Errorf("vibedb: column %q does not exist", ptr)
	}
	fields := tbl.meta.Schema.fields()
	foundIdx := -1
	for i := range fields {
		if fields[i].Path == ptr {
			foundIdx = i
			break
		}
	}
	if foundIdx < 0 {
		return fmt.Errorf("vibedb: column %q does not exist", ptr)
	}
	if err := mutate(&fields[foundIdx]); err != nil {
		return err
	}
	schema, err := store.CompileSchema(store.SchemaDefinition{Root: store.SchemaObject, Fields: fields})
	if err != nil {
		return err
	}
	var old schemaFieldMeta
	renamed := ""
	if newPath := fields[foundIdx].Path; newPath != ptr {
		old, renamed = tbl.meta.Schema.Fields[foundIdx], newPath
	}
	tbl.installCompiledSchema(schema, renamed, foundIdx, old)
	return nil
}

func (c *conn) revalidateTempTableRows(tbl *tempTable, limits durable.Options) error {
	var tape []vibejson.IndexEntry
	for k, doc := range tbl.rows.all {
		doc, err := applyGeneratedColumns(doc, tbl.meta, limits.MaxDocumentBytes, false)
		if err != nil {
			return err
		}
		if err := validateDocument(tbl.schema, doc, limits.MaxDocumentBytes, &tape); err != nil {
			return err
		}
		if err := tbl.meta.validateCheckConstraints(doc, c.sqlClock()); err != nil {
			return err
		}
		tbl.rows.put(k, doc)
	}
	return nil
}

// --- Temp DML ----------------------------------------------------------------

// addUniqueConstraint adds a unique index to next, a private table clone,
// after checking that its rows hold no duplicate.
func (next *tempTable) addUniqueConstraint(bare, name string, cols []*sqlast.PathExpr) error {
	idx, err := uniqueConstraintIndex(bare, name, cols, next.meta)
	if err != nil {
		return err
	}
	if err := next.validateUniqueIndexOverDocs([]indexMeta{idx}, &next.rows); err != nil {
		return err
	}
	next.meta.Indexes = append(next.meta.Indexes, idx)
	return nil
}

func (tbl *tempTable) validateUniqueIndexOverDocs(indexes []indexMeta, rows *memoryRows) error {
	compiled, err := compileUniqueIndexes(indexes)
	if err != nil {
		return err
	}
	if len(compiled) == 0 {
		return nil
	}
	var scratch []byte
	var seen bytemap.Table[uint32]
	defer seen.Close()
	seen.Reserve(rows.count)
	pks := make([]string, 0, rows.count)
	for _, idx := range compiled {
		seen.Reset()
		clear(pks)
		pks = pks[:0]
		for pk, doc := range rows.all {
			var participates bool
			scratch, participates, err = appendUniqueTupleKey(scratch[:0], doc, idx)
			if err != nil {
				return err
			}
			if !participates {
				continue
			}
			if prevIdx, dup := seen.Get(scratch); dup {
				if pks[prevIdx] != pk {
					return fmt.Errorf("%w: index %q on table %q", ErrUniqueConstraint, idx.name, tbl.name)
				}
			} else {
				seen.Put(scratch, uint32(len(pks)))
				pks = append(pks, pk)
			}
		}
	}
	return nil
}
