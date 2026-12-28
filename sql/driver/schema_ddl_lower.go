//go:build !norepl

package driver

import (
	"bytes"
	"fmt"
	"slices"
	"strings"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
)

func (target *catalogFile) lowerReplicatedSchemaDDL(statement *query.DMLStatement) (truncate, noOp bool, err error) {
	transform, noOp, err := target.lowerReplicatedSchemaDDLWithTransform(statement)
	defer transform.close()
	return transform.truncate, noOp, err
}

func (prevSchema *schemaMeta) prepareAltered(schema *store.Schema) *schemaMeta {
	nextSchema := schemaMetaFrom(schema)
	if prevSchema != nil && nextSchema != nil {
		nextSchema.preserveFieldMetadata(prevSchema)
	}
	return nextSchema
}

func (meta *tableMeta) checkColumnNotReferenced(tableName, colPtr, verb string) error {
	colName := strings.TrimPrefix(colPtr, "/")
	for _, idx := range meta.Indexes {
		if slices.Contains(idx.Paths, colPtr) {
			return fmt.Errorf("%w: cannot %s indexed column %q of table %q", ErrDependentObjects, verb, colName, tableName)
		}
	}
	if genCol := meta.columnReferencedByGenerated(colPtr); genCol != "" {
		return fmt.Errorf("%w: cannot %s column %q of table %q because generated column %q depends on it", ErrDependentObjects, verb, colName, tableName, genCol)
	}
	for _, fk := range meta.ForeignKeys {
		if slices.Contains(fk.Columns, colPtr) {
			return fmt.Errorf("%w: cannot %s column %q of table %q because foreign key constraint %q depends on it", ErrDependentObjects, verb, colName, tableName, fk.Name)
		}
	}
	return nil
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

func (target *catalogFile) lowerReplicatedSchemaDDLWithTransform(statement *query.DMLStatement) (transform schemaDDLTransform, noOp bool, err error) {
	if target.ReplicatedShardStore == nil || target.ReplicatedApply == nil {
		return transform, false, ErrReplicatedSchemaCatalogImage
	}
	name := target.ReplicatedShardStore.UserTable
	meta := target.Tables.get(name)
	if meta == nil {
		return transform, false, ErrReplicatedSchemaCatalogImage
	}
	tree := statement.Tree()
	switch tree.Kind {
	case sqlast.KindAlterTable:
		return target.lowerReplicatedAlterTable(statement, tree, name, meta)
	case sqlast.KindCreateIndex:
		return target.lowerReplicatedCreateIndex(statement, tree, name, meta)
	case sqlast.KindDropIndex:
		return target.lowerReplicatedDropIndex(statement, tree, name, meta)
	case sqlast.KindTruncate:
		if tree.Truncate.Table != name {
			return transform, false, ErrTableNotFound
		}
		transform.truncate = true
		return transform, false, nil
	default:
		return transform, false, fmt.Errorf("%w: DDL target requires ALTER TABLE, CREATE INDEX, DROP INDEX or TRUNCATE", ErrReplicatedSchemaCatalogImage)
	}
}

func (target *catalogFile) lowerReplicatedAlterTable(statement *query.DMLStatement, tree *sqlast.Statement, name string, meta *tableMeta) (transform schemaDDLTransform, noOp bool, err error) {
	definition, err := statement.LowerAlterTable()
	if err != nil {
		return transform, false, err
	}
	if definition.Table != name {
		return transform, false, ErrTableNotFound
	}
	alt := tree.AlterTable
	if alt == nil {
		return transform, false, ErrReplicatedSchemaCatalogImage
	}
	if err := ValidateClusterSchemaStatement(statement.SQL(), tree, ClusterSchemaOnline); err != nil {
		return transform, false, err
	}
	if len(meta.Triggers) > 0 && !((alt.Action == sqlast.AlterAddConstraint || alt.Action == sqlast.AlterDropConstraint) && strings.HasPrefix(alt.NewName, ReplicatedTriggerPrefix)) {
		return transform, false, errTriggerDependency
	}
	switch alt.Action {
	case sqlast.AlterAddColumn:
		return target.lowerAlterAddColumn(name, meta, alt, definition)
	case sqlast.AlterRenameTable:
		return target.lowerAlterRenameTable(name, meta, alt)
	case sqlast.AlterDropColumn:
		return lowerAlterDropColumn(name, meta, definition)
	case sqlast.AlterRenameColumn:
		return lowerAlterRenameColumn(statement.SQL(), name, meta, alt, definition)
	case sqlast.AlterSetNotNull:
		return lowerAlterSetNotNull(meta, definition)
	case sqlast.AlterDropNotNull:
		return lowerAlterDropNotNull(meta, definition)
	case sqlast.AlterSetType:
		return lowerAlterSetType(statement.SQL(), name, meta, alt, definition)
	case sqlast.AlterSetDefault:
		return lowerAlterSetDefault(meta, alt, definition)
	case sqlast.AlterDropDefault:
		return lowerAlterDropDefault(meta, alt, definition)
	case sqlast.AlterAddConstraint:
		return lowerAlterAddConstraint(meta, alt)
	case sqlast.AlterDropConstraint:
		return lowerAlterDropConstraint(name, meta, alt, definition)
	case sqlast.AlterRenameConstraint:
		return lowerAlterRenameConstraint(name, meta, alt)
	case sqlast.AlterSeal:
		transform.seal = true
		return transform, false, nil
	case sqlast.AlterExpirePartitions:
		if meta.Partitioning == nil || !meta.Partitioning.isParent() {
			return transform, false, fmt.Errorf("vibedb: table %q is not a partitioned table", name)
		}
		if err := transform.prepareExpireTransform(meta.Partitioning, alt.ExpireBefore); err != nil {
			return transform, false, err
		}
		return transform, false, nil
	default:
		return transform, false, ErrReplicatedSchemaCatalogImage
	}
}

func (target *catalogFile) lowerAlterAddColumn(name string, meta *tableMeta, alt *sqlast.AlterTableStmt, definition query.AlterTableDefinition) (transform schemaDDLTransform, noOp bool, err error) {
	schema, noOp, err := meta.compileAddedColumnSchema(definition.Field, definition.IfNotExists)
	if err != nil || noOp {
		return transform, noOp, err
	}
	nextSchema := meta.Schema.prepareAltered(schema)
	if nextSchema != nil && alt.Column.Path != nil {
		colPtr := string(alt.Column.Path.AppendPointer(nil))
		var defaultSQL string
		var defaultVal []byte
		if alt.Column.HasDefault && strings.TrimSpace(alt.Column.DefaultSQL) != "" {
			defaultSQL = strings.TrimSpace(alt.Column.DefaultSQL)
			var evalErr error
			defaultVal, evalErr = evalClusterAddedColumnDefault(&alt.Column, target.ReplicatedShardStore.UserLimits.MaxDocumentBytes)
			if evalErr != nil {
				return transform, false, evalErr
			}
			if alt.Column.Required && bytes.Equal(bytes.TrimSpace(defaultVal), jsonNullBytes) {
				return transform, false, fmt.Errorf("%w: column %q of relation %q cannot have a NULL default when NOT NULL", store.ErrSchemaViolation, strings.TrimPrefix(colPtr, "/"), name)
			}
		}
		for i := range nextSchema.Fields {
			if nextSchema.Fields[i].Path == colPtr {
				nextSchema.Fields[i].ExactNumeric = alt.Column.ExactNumeric
				nextSchema.Fields[i].SQLType = alt.Column.SQLType
				if defaultSQL != "" {
					nextSchema.Fields[i].DefaultSQL = defaultSQL
				}
				break
			}
		}
		if len(defaultVal) != 0 {
			addCol := strings.TrimPrefix(colPtr, "/")
			if !strings.Contains(addCol, "/") {
				transform.addDefaultKey = addCol
				transform.addDefaultVal = defaultVal
			}
		}
	}
	meta.Schema = nextSchema
	meta.invalidateCompiledConstraints()
	return transform, false, nil
}

func (target *catalogFile) lowerAlterRenameTable(name string, meta *tableMeta, alt *sqlast.AlterTableStmt) (transform schemaDDLTransform, noOp bool, err error) {
	newName := alt.NewName
	if err := ValidateReplicatedUserTableName(newName); err != nil {
		return transform, false, err
	}
	if newName == name || target.Tables.get(newName) != nil {
		return transform, false, fmt.Errorf("%w: %q", ErrTableExists, newName)
	}
	target.Tables.set(newName, meta)
	target.Tables.remove(name)
	target.ReplicatedShardStore.UserTable = newName
	if len(target.ReplicatedShardStore.Relations) > 0 {
		target.ReplicatedShardStore.Relations[0].Table = newName
	}
	for i := range meta.ForeignKeys {
		if meta.ForeignKeys[i].RefTable == name {
			meta.ForeignKeys[i].RefTable = newName
		}
	}
	return transform, false, nil
}

func lowerAlterDropColumn(name string, meta *tableMeta, definition query.AlterTableDefinition) (transform schemaDDLTransform, noOp bool, err error) {
	prevSchema := meta.Schema
	colPtr := definition.Field.Path
	dropCol := strings.TrimPrefix(colPtr, "/")
	if slices.Contains(meta.primaryKeyPaths(), colPtr) {
		return transform, false, fmt.Errorf("%w: ALTER TABLE cannot drop primary key column %q", ErrDependentObjects, colPtr)
	}
	if err := meta.checkColumnNotReferenced(name, colPtr, "drop"); err != nil {
		return transform, false, err
	}
	var allCols []string
	if prevSchema != nil {
		allCols = make([]string, 0, len(prevSchema.Fields))
		for _, f := range prevSchema.Fields {
			allCols = append(allCols, strings.TrimPrefix(f.Path, "/"))
		}
	}
	for _, chk := range meta.Checks {
		if refsDrop, refsOther := ClassifyCheckColumnDependencies(chk, dropCol, allCols); refsDrop && refsOther {
			return transform, false, fmt.Errorf("%w: cannot drop column %q of table %q because a check constraint depends on it", ErrDependentObjects, dropCol, name)
		}
	}
	schema, noOp, err := meta.compileMutatedColumnSchema(colPtr, definition.IfExists, func(fields []store.SchemaField, idx int) ([]store.SchemaField, error) {
		return append(fields[:idx], fields[idx+1:]...), nil
	})
	if err != nil || noOp {
		return transform, noOp, err
	}
	meta.Schema = prevSchema.prepareAltered(schema)
	if len(meta.Checks) != 0 {
		keptChecks := make([]string, 0, len(meta.Checks))
		var keptNames []string
		for i, chk := range meta.Checks {
			if refsDrop, refsOther := ClassifyCheckColumnDependencies(chk, dropCol, allCols); refsDrop && !refsOther {
				continue
			}
			keptChecks = append(keptChecks, chk)
			if i < len(meta.CheckNames) {
				keptNames = append(keptNames, meta.CheckNames[i])
			} else if len(meta.CheckNames) != 0 {
				keptNames = append(keptNames, "")
			}
		}
		meta.Checks = keptChecks
		if hasNonEmptyString(keptNames) {
			meta.CheckNames = keptNames
		} else {
			meta.CheckNames = nil
		}
		meta.invalidateCompiledConstraints()
	}
	if !strings.Contains(dropCol, "/") {
		transform.dropKey = dropCol
	}
	return transform, false, nil
}

func lowerAlterRenameColumn(sqlText, name string, meta *tableMeta, alt *sqlast.AlterTableStmt, definition query.AlterTableDefinition) (transform schemaDDLTransform, noOp bool, err error) {
	prevSchema := meta.Schema
	colPtr := definition.Field.Path
	if slices.Contains(meta.primaryKeyPaths(), colPtr) {
		return transform, false, sqlast.NewFeatureNotSupportedError(sqlText, alt.Pos,
			fmt.Sprintf("ALTER TABLE cannot rename primary key column %q on a cluster table", strings.TrimPrefix(colPtr, "/")))
	}
	if err := meta.checkColumnNotReferenced(name, colPtr, "rename"); err != nil {
		return transform, false, err
	}
	oldCol := strings.TrimPrefix(colPtr, "/")
	newCol := alt.NewName
	newPtr := "/" + newCol
	var renamedField schemaFieldMeta
	if prevSchema != nil {
		for _, f := range prevSchema.Fields {
			if f.Path == colPtr {
				renamedField = f
				break
			}
		}
	}
	if renamedField.GeneratedExpr != "" {
		return transform, false, sqlast.NewFeatureNotSupportedError(sqlText, alt.Pos,
			fmt.Sprintf("ALTER TABLE RENAME COLUMN on generated column %q is not supported on the cluster endpoint", oldCol))
	}
	schema, noOp, err := meta.compileMutatedColumnSchema(colPtr, false, func(fields []store.SchemaField, idx int) ([]store.SchemaField, error) {
		for i := range fields {
			if fields[i].Path == newPtr {
				return nil, fmt.Errorf("%w: %q", ErrColumnExists, newPtr)
			}
		}
		fields[idx].Path = newPtr
		return fields, nil
	})
	if err != nil || noOp {
		return transform, noOp, err
	}
	nextSchema := schemaMetaFrom(schema)
	if prevSchema != nil && nextSchema != nil {
		nextSchema.preserveFieldMetadata(prevSchema)
		for i := range nextSchema.Fields {
			if nextSchema.Fields[i].Path == newPtr {
				nextSchema.Fields[i].DefaultSQL = renamedField.DefaultSQL
				nextSchema.Fields[i].Identity = renamedField.Identity
				nextSchema.Fields[i].IdentitySequence = renamedField.IdentitySequence
				nextSchema.Fields[i].GeneratedExpr = renamedField.GeneratedExpr
				nextSchema.Fields[i].ExactNumeric = renamedField.ExactNumeric
				nextSchema.Fields[i].SQLType = renamedField.SQLType
				break
			}
		}
	}
	meta.Schema = nextSchema
	for i := range meta.Checks {
		meta.Checks[i] = RewriteCheckColumnName(meta.Checks[i], oldCol, newCol)
	}
	meta.invalidateCompiledConstraints()
	transform.renameOldKey = oldCol
	transform.renameNewKey = newCol
	return transform, false, nil
}

func lowerAlterSetNotNull(meta *tableMeta, definition query.AlterTableDefinition) (transform schemaDDLTransform, noOp bool, err error) {
	prevSchema := meta.Schema
	if prevSchema != nil {
		for _, f := range prevSchema.Fields {
			if f.Path == definition.Field.Path && f.Required && store.SchemaType(f.Types)&store.SchemaNull == 0 {
				return transform, true, nil
			}
		}
	}
	schema, noOp, err := meta.compileMutatedColumnSchema(definition.Field.Path, false, func(fields []store.SchemaField, idx int) ([]store.SchemaField, error) {
		fields[idx].Required = true
		fields[idx].Types &^= store.SchemaNull
		return fields, nil
	})
	if err != nil || noOp {
		return transform, noOp, err
	}
	meta.Schema = prevSchema.prepareAltered(schema)
	return transform, false, nil
}

func lowerAlterDropNotNull(meta *tableMeta, definition query.AlterTableDefinition) (transform schemaDDLTransform, noOp bool, err error) {
	if slices.Contains(meta.primaryKeyPaths(), definition.Field.Path) {
		return transform, false, fmt.Errorf("%w: ALTER TABLE cannot drop NOT NULL on primary key column %q", ErrInvalidTableDefinition, definition.Field.Path)
	}
	prevSchema := meta.Schema
	if prevSchema != nil {
		for _, f := range prevSchema.Fields {
			if f.Path == definition.Field.Path && !f.Required && store.SchemaType(f.Types)&store.SchemaNull != 0 {
				return transform, true, nil
			}
		}
	}
	schema, noOp, err := meta.compileMutatedColumnSchema(definition.Field.Path, false, func(fields []store.SchemaField, idx int) ([]store.SchemaField, error) {
		fields[idx].Required = false
		fields[idx].Types |= store.SchemaNull
		return fields, nil
	})
	if err != nil || noOp {
		return transform, noOp, err
	}
	meta.Schema = prevSchema.prepareAltered(schema)
	return transform, false, nil
}

func lowerAlterSetType(sqlText, name string, meta *tableMeta, alt *sqlast.AlterTableStmt, definition query.AlterTableDefinition) (transform schemaDDLTransform, noOp bool, err error) {
	prevSchema := meta.Schema
	colPtr := definition.Field.Path
	colName := strings.TrimPrefix(colPtr, "/")
	if prevSchema == nil {
		return transform, false, fmt.Errorf("%w: %q", query.ErrUndefinedColumn, colPtr)
	}
	oldIdx := -1
	for i := range prevSchema.Fields {
		if prevSchema.Fields[i].Path == colPtr {
			oldIdx = i
			break
		}
	}
	if oldIdx < 0 {
		return transform, false, fmt.Errorf("%w: %q", query.ErrUndefinedColumn, colPtr)
	}
	oldField := prevSchema.Fields[oldIdx]
	oldSQLType := jsonTypeFromStore(store.SchemaType(oldField.Types))
	newSQLType := alt.Column.Type
	usingSQL := strings.TrimSpace(alt.UsingSQL)
	if slices.Contains(meta.primaryKeyPaths(), colPtr) {
		if (oldSQLType&^sqlast.TypeNull) != (newSQLType&^sqlast.TypeNull) || usingSQL != "" {
			return transform, false, sqlast.NewFeatureNotSupportedError(sqlText, alt.Pos,
				fmt.Sprintf("ALTER TABLE cannot change data type of primary key column %q on a cluster table", colName))
		}
	}
	if oldField.GeneratedExpr != "" {
		return transform, false, sqlast.NewFeatureNotSupportedError(sqlText, alt.Pos,
			fmt.Sprintf("ALTER TABLE ALTER COLUMN TYPE on generated column %q is not supported on the cluster endpoint", colName))
	}
	if genCol := meta.columnReferencedByGenerated(colPtr); genCol != "" {
		return transform, false, fmt.Errorf("%w: cannot alter type of column %q of table %q because generated column %q depends on it", ErrDependentObjects, colName, name, genCol)
	}
	if (oldSQLType &^ sqlast.TypeNull) != (newSQLType &^ sqlast.TypeNull) {
		for _, fk := range meta.ForeignKeys {
			if slices.Contains(fk.Columns, colPtr) {
				return transform, false, fmt.Errorf("%w: cannot alter type of column %q of table %q because foreign key constraint %q depends on it", ErrDependentObjects, colName, name, fk.Name)
			}
		}
	}
	if err := ValidateAlterTypeCompatibility(oldSQLType, newSQLType, usingSQL != ""); err != nil {
		return transform, false, err
	}
	if err := ValidateAlterTypeDefaultCompatibility(oldField.DefaultSQL, newSQLType); err != nil {
		return transform, false, err
	}
	schema, noOp, err := meta.compileMutatedColumnSchema(colPtr, false, func(fields []store.SchemaField, idx int) ([]store.SchemaField, error) {
		newTypes := definition.Field.Types
		if !fields[idx].Required {
			newTypes |= store.SchemaNull
		}
		fields[idx].Types = newTypes
		return fields, nil
	})
	if err != nil || noOp {
		return transform, noOp, err
	}
	nextSchema := prevSchema.prepareAltered(schema)
	if nextSchema != nil {
		for i := range nextSchema.Fields {
			if nextSchema.Fields[i].Path == colPtr {
				nextSchema.Fields[i].ExactNumeric = alt.Column.ExactNumeric
				nextSchema.Fields[i].SQLType = alt.Column.SQLType
				break
			}
		}
	}
	meta.Schema = nextSchema
	meta.invalidateCompiledConstraints()
	if AlterTypeNeedsRowRewrite(oldSQLType, newSQLType, usingSQL) {
		conv, convErr := NewAlterTypeConverter(colName, newSQLType, oldField.Required, usingSQL, &tableMeta{Schema: prevSchema})
		if convErr != nil {
			return transform, false, convErr
		}
		transform.typeConv = conv
	}
	return transform, false, nil
}

func lowerAlterSetDefault(meta *tableMeta, alt *sqlast.AlterTableStmt, definition query.AlterTableDefinition) (transform schemaDDLTransform, noOp bool, err error) {
	field, _, err := meta.mutableDefaultField(alt, definition.Field.Path, "have a")
	if err != nil {
		return transform, false, err
	}
	if err := ValidateAlterTypeDefaultCompatibility(alt.Column.DefaultSQL, jsonTypeFromStore(store.SchemaType(field.Types))); err != nil {
		return transform, false, err
	}
	field.DefaultSQL = strings.TrimSpace(alt.Column.DefaultSQL)
	meta.invalidateCompiledConstraints()
	return transform, false, nil
}

func lowerAlterDropDefault(meta *tableMeta, alt *sqlast.AlterTableStmt, definition query.AlterTableDefinition) (transform schemaDDLTransform, noOp bool, err error) {
	field, _, err := meta.mutableDefaultField(alt, definition.Field.Path, "drop")
	if err != nil {
		return transform, false, err
	}
	field.DefaultSQL = ""
	meta.invalidateCompiledConstraints()
	return transform, false, nil
}

func lowerAlterAddConstraint(meta *tableMeta, alt *sqlast.AlterTableStmt) (transform schemaDDLTransform, noOp bool, err error) {
	chkSQL := strings.TrimSpace(alt.Column.CheckSQL)
	if chkSQL == "" {
		return transform, false, ErrReplicatedSchemaCatalogImage
	}
	if tr, isTrigger, err := ParseReplicatedTriggerCheck(alt.NewName, chkSQL); isTrigger {
		if err != nil {
			return transform, false, err
		}
		if err = meta.addReplicatedTrigger(tr); err != nil {
			return transform, false, err
		}
		if err = meta.validateReplicatedTriggers(); err != nil {
			return transform, false, err
		}
	} else {
		meta.addCheckConstraint(alt.NewName, chkSQL)
	}
	if err := meta.validateRules(); err != nil {
		return transform, false, err
	}
	return transform, false, nil
}

func lowerAlterDropConstraint(name string, meta *tableMeta, alt *sqlast.AlterTableStmt, definition query.AlterTableDefinition) (transform schemaDDLTransform, noOp bool, err error) {
	cname := alt.NewName
	if tr, isTrigger, err := ParseReplicatedTriggerCheck(cname, ""); isTrigger {
		if err != nil {
			return transform, false, err
		}
		i := slices.Index(meta.Triggers, tr)
		if i < 0 {
			return transform, false, ErrConstraintNotFound
		}
		meta.Triggers = slices.Delete(slices.Clone(meta.Triggers), i, i+1)
		meta.invalidateCompiledConstraints()
		return transform, false, nil
	}
	idx := -1
	for i := range meta.ForeignKeys {
		if meta.ForeignKeys[i].Name == cname {
			idx = i
			break
		}
	}
	if idx >= 0 {
		meta.ForeignKeys = append(meta.ForeignKeys[:idx], meta.ForeignKeys[idx+1:]...)
		return transform, false, nil
	}
	if meta.dropCheckConstraint(cname) {
		return transform, false, nil
	}
	if definition.IfExists || alt.IfExists {
		return transform, true, nil
	}
	return transform, false, fmt.Errorf("%w: constraint %q of relation %q does not exist", ErrConstraintNotFound, cname, name)
}

func lowerAlterRenameConstraint(name string, meta *tableMeta, alt *sqlast.AlterTableStmt) (transform schemaDDLTransform, noOp bool, err error) {
	oldName, newName := alt.OldName, alt.NewName
	if meta.hasConstraintName(newName) {
		return transform, false, fmt.Errorf("%w: constraint %q for relation %q already exists", ErrConstraintExists, newName, name)
	}
	renamed := false
	for i := range meta.ForeignKeys {
		if meta.ForeignKeys[i].Name == oldName {
			meta.ForeignKeys[i].Name = newName
			renamed = true
			break
		}
	}
	if !renamed && meta.renameCheckConstraint(oldName, newName) {
		renamed = true
	}
	if !renamed {
		return transform, false, fmt.Errorf("%w: constraint %q of relation %q does not exist", ErrConstraintNotFound, oldName, name)
	}
	return transform, false, nil
}

func (target *catalogFile) lowerReplicatedCreateIndex(statement *query.DMLStatement, tree *sqlast.Statement, name string, meta *tableMeta) (transform schemaDDLTransform, noOp bool, err error) {
	if err := ValidateClusterSchemaStatement(statement.SQL(), tree, ClusterSchemaOnline); err != nil {
		return transform, false, err
	}
	definition, err := statement.LowerIndex()
	if err != nil {
		return transform, false, err
	}
	if definition.Table != name {
		return transform, false, ErrTableNotFound
	}
	if definition.Unique || len(definition.Include) != 0 {
		return target.lowerReplicatedCreateGlobalIndex(statement.SQL(), name, meta, definition)
	}
	index, err := compileReplicatedLocalIndex(definition.Definition)
	if err != nil {
		return transform, false, err
	}
	for _, existing := range meta.Indexes {
		if existing.Name == index.Name {
			if definition.IfNotExists {
				return transform, true, nil
			}
			return transform, false, ErrIndexExists
		}
	}
	meta.Indexes = append(meta.Indexes, index)
	return transform, false, nil
}

func (target *catalogFile) lowerReplicatedCreateGlobalIndex(sqlText, name string, meta *tableMeta, definition query.IndexDefinition) (transform schemaDDLTransform, noOp bool, err error) {
	if len(definition.Definition.Paths) < 1 || len(definition.Definition.Paths) > 4 {
		return transform, false, sqlast.NewFeatureNotSupportedError(
			sqlText, 0,
			"a global index on the cluster endpoint supports between 1 and 4 columns",
		)
	}
	// A unique entry locates its row by the placement key. A covering
	// entry carries the primary key and the INCLUDE columns.
	locators := 1
	if !definition.Unique {
		locator, ok := CoveringIndexLocator(target.ReplicatedShardStore.UserPrimaryKeys, definition.Include)
		if !ok {
			return transform, false, sqlast.NewFeatureNotSupportedError(sqlText, 0,
				"CREATE INDEX ... INCLUDE on the cluster endpoint stores at most 8 columns with the primary key")
		}
		locators = len(locator)
	}
	if _, err := store.CompileExactIndex(definition.Definition); err != nil {
		return transform, false, err
	}
	for _, existing := range meta.Indexes {
		if existing.Name == definition.Definition.Name {
			if definition.IfNotExists {
				return transform, true, nil
			}
			return transform, false, ErrIndexExists
		}
	}
	dir, hasDir, dirErr := ParseReplicatedGlobalIndexDDLDirective(sqlText)
	if dirErr != nil {
		return transform, false, dirErr
	}
	relName := UniqueGlobalIndexRelationName(name, definition.Definition.Name)
	bucketBits := uint8(distribution.DefaultVirtualBucketBits)
	var indexID uint64
	if hasDir {
		relName = dir.Relation
		indexID = dir.IndexID
		bucketBits = dir.BucketBits
	} else {
		var maxID uint64
		for _, rel := range target.ReplicatedShardStore.Relations[1:] {
			if rel.IndexID > maxID {
				maxID = rel.IndexID
			}
		}
		indexID = maxID + 1
	}
	if err := validateReplicatedBundleRelationName(relName); err != nil {
		return transform, false, err
	}
	for _, rel := range target.ReplicatedShardStore.Relations {
		if rel.Table == relName || (hasDir && rel.Kind == ReplicatedShardRelationGlobalIndex && rel.IndexID == indexID) {
			if definition.IfNotExists {
				return transform, true, nil
			}
			return transform, false, ErrIndexExists
		}
	}
	if len(target.ReplicatedShardStore.Relations) >= replication.MaxRelationsPerBundle {
		return transform, false, fmt.Errorf("%w: relation bundle limit (%d) reached", ErrReplicatedShardStoreProfile, replication.MaxRelationsPerBundle)
	}
	relMeta := &tableMeta{
		PrimaryKey:                 "/key",
		Materialized:               true,
		SealedRecoveryJournalBytes: target.ReplicatedShardStore.Sidecars.UserRecoveryJournalBytes,
	}
	normalized, normErr := durable.NormalizeOptions((&table{meta: relMeta}).durableOptions())
	if normErr != nil {
		return transform, false, normErr
	}
	limits := ReplicatedShardStoreLimits{
		MaxKeyBytes:       normalized.MaxKeyBytes,
		MaxDocumentBytes:  normalized.MaxDocumentBytes,
		MaxBatchDocuments: normalized.MaxBatchDocuments,
		MaxBatchBytes:     normalized.MaxBatchBytes,
	}
	target.ReplicatedShardStore.Relations = append(target.ReplicatedShardStore.Relations, ReplicatedShardRelationIdentity{
		Relation:      uint16(len(target.ReplicatedShardStore.Relations) + 1),
		Kind:          ReplicatedShardRelationGlobalIndex,
		Table:         relName,
		Limits:        limits,
		IndexID:       indexID,
		Incarnation:   1,
		LocatorCount:  uint8(locators),
		Unique:        definition.Unique,
		KeyEncoding:   ReplicatedRelationKeyCanonicalTuple,
		KeyArity:      uint8(len(definition.Definition.Paths)),
		TupleVersion:  distribution.CurrentTupleVersion,
		MapperVersion: distribution.NativeMapperVersion,
		BucketBits:    bucketBits,
	})
	target.ReplicatedShardStore.RelationCount = uint16(len(target.ReplicatedShardStore.Relations))
	target.Tables.set(relName, relMeta)
	return transform, false, nil
}

func (target *catalogFile) lowerReplicatedDropIndex(statement *query.DMLStatement, tree *sqlast.Statement, name string, meta *tableMeta) (transform schemaDDLTransform, noOp bool, err error) {
	if tree.DropIndex.HasTable && tree.DropIndex.Table != name {
		return transform, false, ErrTableNotFound
	}
	for i, index := range meta.Indexes {
		if index.Name == tree.DropIndex.Name {
			meta.Indexes = append(meta.Indexes[:i], meta.Indexes[i+1:]...)
			return transform, false, nil
		}
	}
	dir, hasDir, dirErr := ParseReplicatedGlobalIndexDDLDirective(statement.SQL())
	if dirErr != nil {
		return transform, false, dirErr
	}
	defaultRel := UniqueGlobalIndexRelationName(name, tree.DropIndex.Name)
	for i := 1; i < len(target.ReplicatedShardStore.Relations); i++ {
		rel := target.ReplicatedShardStore.Relations[i]
		if rel.Kind != ReplicatedShardRelationGlobalIndex {
			continue
		}
		matched := (hasDir && rel.Table == dir.Relation) || (!hasDir && (rel.Table == defaultRel || rel.Table == name+"__"+tree.DropIndex.Name))
		if !matched {
			continue
		}
		target.Tables.remove(rel.Table)
		target.ReplicatedShardStore.Relations = append(
			target.ReplicatedShardStore.Relations[:i],
			target.ReplicatedShardStore.Relations[i+1:]...,
		)
		for j := range target.ReplicatedShardStore.Relations {
			target.ReplicatedShardStore.Relations[j].Relation = uint16(j + 1)
		}
		target.ReplicatedShardStore.RelationCount = uint16(len(target.ReplicatedShardStore.Relations))
		return transform, false, nil
	}
	if tree.DropIndex.IfExists {
		return transform, true, nil
	}
	return transform, false, ErrIndexNotFound
}
