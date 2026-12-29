package clusterdriver

import (
	"bytes"
	"fmt"
	"slices"
	"strings"

	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	driver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
)

func lowerReplicatedSchemaDDL(target *catalogFile, statement *query.DMLStatement) (truncate, noOp bool, err error) {
	transform, noOp, err := lowerReplicatedSchemaDDLWithTransform(target, statement)
	// TODO(seam): export SchemaDDLTransform field accessors and Close/PrepareExpireTransform in sql/driver/cluster_seam_schema.go
	defer transform.close()
	return transform.truncate, noOp, err
}

func checkColumnNotReferenced(meta *tableMeta, tableName, colPtr, verb string) error {
	colName := strings.TrimPrefix(colPtr, "/")
	for _, idx := range meta.Indexes {
		if slices.Contains(idx.Paths, colPtr) {
			return fmt.Errorf("%w: cannot %s indexed column %q of table %q", driver.ErrDependentObjects, verb, colName, tableName)
		}
	}
	if genCol := driver.AsTableMetaOps(meta).ColumnReferencedByGenerated(colPtr); genCol != "" {
		return fmt.Errorf("%w: cannot %s column %q of table %q because generated column %q depends on it", driver.ErrDependentObjects, verb, colName, tableName, genCol)
	}
	for _, fk := range meta.ForeignKeys {
		if slices.Contains(fk.Columns, colPtr) {
			return fmt.Errorf("%w: cannot %s column %q of table %q because foreign key constraint %q depends on it", driver.ErrDependentObjects, verb, colName, tableName, fk.Name)
		}
	}
	return nil
}

func lowerReplicatedSchemaDDLWithTransform(target *catalogFile, statement *query.DMLStatement) (transform schemaDDLTransform, noOp bool, err error) {
	// TODO(seam): export CatalogFile.Get/SetReplicatedShardStore(), HasReplicatedApply(), and Tables.Get/Set/Remove in sql/driver/cluster_seam_schema.go
	rs := target.getReplicatedShardStore()
	if rs == nil || !target.hasReplicatedApply() {
		return transform, false, ErrReplicatedSchemaCatalogImage
	}
	transform, noOp, err = lowerReplicatedSchemaDDLForIdentity(target, statement, rs)
	if err == nil && !noOp {
		target.setReplicatedShardStore(rs)
	}
	return transform, noOp, err
}

func lowerReplicatedSchemaDDLForIdentity(target *catalogFile, statement *query.DMLStatement, rs *ReplicatedShardStoreIdentity) (transform schemaDDLTransform, noOp bool, err error) {
	if rs == nil || !target.hasReplicatedApply() {
		return transform, false, ErrReplicatedSchemaCatalogImage
	}
	name := rs.UserTable
	meta := target.Tables.get(name)
	if meta == nil {
		return transform, false, ErrReplicatedSchemaCatalogImage
	}
	tree := statement.Tree()
	switch tree.Kind {
	case sqlast.KindAlterTable:
		return lowerReplicatedAlterTable(target, statement, tree, name, meta, rs)
	case sqlast.KindCreateIndex:
		return lowerReplicatedCreateIndex(target, statement, tree, name, meta, rs)
	case sqlast.KindDropIndex:
		return lowerReplicatedDropIndex(target, statement, tree, name, meta, rs)
	case sqlast.KindTruncate:
		if tree.Truncate.Table != name {
			return transform, false, driver.ErrTableNotFound
		}
		transform.truncate = true
		return transform, false, nil
	default:
		return transform, false, fmt.Errorf("%w: DDL target requires ALTER TABLE, CREATE INDEX, DROP INDEX or TRUNCATE", ErrReplicatedSchemaCatalogImage)
	}
}

func lowerReplicatedAlterTable(target *catalogFile, statement *query.DMLStatement, tree *sqlast.Statement, name string, meta *tableMeta, rs *ReplicatedShardStoreIdentity) (transform schemaDDLTransform, noOp bool, err error) {
	definition, err := statement.LowerAlterTable()
	if err != nil {
		return transform, false, err
	}
	if definition.Table != name {
		return transform, false, driver.ErrTableNotFound
	}
	alt := tree.AlterTable
	if alt == nil {
		return transform, false, ErrReplicatedSchemaCatalogImage
	}
	if err := driver.ValidateClusterSchemaStatement(statement.SQL(), tree, driver.ClusterSchemaOnline); err != nil {
		return transform, false, err
	}
	if len(meta.Triggers) > 0 && !((alt.Action == sqlast.AlterAddConstraint || alt.Action == sqlast.AlterDropConstraint) && strings.HasPrefix(alt.NewName, driver.ReplicatedTriggerPrefix)) {
		return transform, false, errTriggerDependency
	}
	switch alt.Action {
	case sqlast.AlterAddColumn:
		return lowerAlterAddColumn(target, name, meta, alt, definition, rs)
	case sqlast.AlterRenameTable:
		return lowerAlterRenameTable(target, name, meta, alt, rs)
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
		// TODO(seam): export Partitioning.IsParent() in sql/driver/cluster_seam_schema.go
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

func lowerAlterAddColumn(target *catalogFile, name string, meta *tableMeta, alt *sqlast.AlterTableStmt, definition query.AlterTableDefinition, rs *ReplicatedShardStoreIdentity) (transform schemaDDLTransform, noOp bool, err error) {
	ops := driver.AsTableMetaOps(meta)
	schema, noOp, err := ops.CompileAddedColumnSchema(definition.Field, definition.IfNotExists)
	if err != nil || noOp {
		return transform, noOp, err
	}
	nextSchema := driver.PrepareAlteredSchema(meta.Schema, schema)
	if nextSchema != nil && alt.Column.Path != nil {
		colPtr := string(alt.Column.Path.AppendPointer(nil))
		var defaultSQL string
		var defaultVal []byte
		if alt.Column.HasDefault && strings.TrimSpace(alt.Column.DefaultSQL) != "" {
			defaultSQL = strings.TrimSpace(alt.Column.DefaultSQL)
			var evalErr error
			defaultVal, evalErr = driver.EvalClusterAddedColumnDefault(&alt.Column, rs.UserLimits.MaxDocumentBytes)
			if evalErr != nil {
				return transform, false, evalErr
			}
			if alt.Column.Required && bytes.Equal(bytes.TrimSpace(defaultVal), driver.JSONNullBytes()) {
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
	ops.InvalidateCompiledConstraints()
	return transform, false, nil
}

func lowerAlterRenameTable(target *catalogFile, name string, meta *tableMeta, alt *sqlast.AlterTableStmt, rs *ReplicatedShardStoreIdentity) (transform schemaDDLTransform, noOp bool, err error) {
	newName := alt.NewName
	if err := validateReplicatedUserTableName(newName); err != nil {
		return transform, false, err
	}
	if newName == name || target.Tables.get(newName) != nil {
		return transform, false, fmt.Errorf("%w: %q", driver.ErrTableExists, newName)
	}
	target.Tables.set(newName, meta)
	target.Tables.remove(name)
	rs.UserTable = newName
	if len(rs.Relations) > 0 {
		rs.Relations[0].Table = newName
	}
	for i := range meta.ForeignKeys {
		if meta.ForeignKeys[i].RefTable == name {
			meta.ForeignKeys[i].RefTable = newName
		}
	}
	return transform, false, nil
}

func lowerAlterDropColumn(name string, meta *tableMeta, definition query.AlterTableDefinition) (transform schemaDDLTransform, noOp bool, err error) {
	ops := driver.AsTableMetaOps(meta)
	prevSchema := meta.Schema
	colPtr := definition.Field.Path
	dropCol := strings.TrimPrefix(colPtr, "/")
	if slices.Contains(ops.PrimaryKeyPaths(), colPtr) {
		return transform, false, fmt.Errorf("%w: ALTER TABLE cannot drop primary key column %q", driver.ErrDependentObjects, colPtr)
	}
	if err := checkColumnNotReferenced(meta, name, colPtr, "drop"); err != nil {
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
		if refsDrop, refsOther := driver.ClassifyCheckColumnDependencies(chk, dropCol, allCols); refsDrop && refsOther {
			return transform, false, fmt.Errorf("%w: cannot drop column %q of table %q because a check constraint depends on it", driver.ErrDependentObjects, dropCol, name)
		}
	}
	schema, noOp, err := ops.CompileDropColumnSchema(colPtr, definition.IfExists)
	if err != nil || noOp {
		return transform, noOp, err
	}
	meta.Schema = driver.PrepareAlteredSchema(prevSchema, schema)
	if len(meta.Checks) != 0 {
		keptChecks := make([]string, 0, len(meta.Checks))
		var keptNames []string
		for i, chk := range meta.Checks {
			if refsDrop, refsOther := driver.ClassifyCheckColumnDependencies(chk, dropCol, allCols); refsDrop && !refsOther {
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
		if driver.HasNonEmptyString(keptNames) {
			meta.CheckNames = keptNames
		} else {
			meta.CheckNames = nil
		}
		ops.InvalidateCompiledConstraints()
	}
	if !strings.Contains(dropCol, "/") {
		transform.dropKey = dropCol
	}
	return transform, false, nil
}

func lowerAlterRenameColumn(sqlText, name string, meta *tableMeta, alt *sqlast.AlterTableStmt, definition query.AlterTableDefinition) (transform schemaDDLTransform, noOp bool, err error) {
	ops := driver.AsTableMetaOps(meta)
	prevSchema := meta.Schema
	colPtr := definition.Field.Path
	if slices.Contains(ops.PrimaryKeyPaths(), colPtr) {
		return transform, false, sqlast.NewFeatureNotSupportedError(sqlText, alt.Pos,
			fmt.Sprintf("ALTER TABLE cannot rename primary key column %q on a cluster table", strings.TrimPrefix(colPtr, "/")))
	}
	if err := checkColumnNotReferenced(meta, name, colPtr, "rename"); err != nil {
		return transform, false, err
	}
	oldCol := strings.TrimPrefix(colPtr, "/")
	newCol := alt.NewName
	newPtr := "/" + newCol
	renamedField, _ := driver.FindSchemaField(prevSchema, colPtr)
	if renamedField.GeneratedExpr != "" {
		return transform, false, sqlast.NewFeatureNotSupportedError(sqlText, alt.Pos,
			fmt.Sprintf("ALTER TABLE RENAME COLUMN on generated column %q is not supported on the cluster endpoint", oldCol))
	}
	schema, noOp, err := ops.CompileRenameColumnSchema(colPtr, newPtr)
	if err != nil || noOp {
		return transform, noOp, err
	}
	nextSchema := driver.PrepareAlteredSchema(prevSchema, schema)
	driver.CopySchemaColumnMetadata(nextSchema, newPtr, renamedField)
	meta.Schema = nextSchema
	for i := range meta.Checks {
		meta.Checks[i] = RewriteCheckColumnName(meta.Checks[i], oldCol, newCol)
	}
	ops.InvalidateCompiledConstraints()
	transform.renameOldKey = oldCol
	transform.renameNewKey = newCol
	return transform, false, nil
}

func lowerAlterSetNotNull(meta *tableMeta, definition query.AlterTableDefinition) (transform schemaDDLTransform, noOp bool, err error) {
	ops := driver.AsTableMetaOps(meta)
	prevSchema := meta.Schema
	if f, ok := driver.FindSchemaField(prevSchema, definition.Field.Path); ok && f.Required && store.SchemaType(f.Types)&store.SchemaNull == 0 {
		return transform, true, nil
	}
	schema, noOp, err := ops.CompileSetNullabilitySchema(definition.Field.Path, true)
	if err != nil || noOp {
		return transform, noOp, err
	}
	meta.Schema = driver.PrepareAlteredSchema(prevSchema, schema)
	return transform, false, nil
}

func lowerAlterDropNotNull(meta *tableMeta, definition query.AlterTableDefinition) (transform schemaDDLTransform, noOp bool, err error) {
	ops := driver.AsTableMetaOps(meta)
	if slices.Contains(ops.PrimaryKeyPaths(), definition.Field.Path) {
		return transform, false, fmt.Errorf("%w: ALTER TABLE cannot drop NOT NULL on primary key column %q", driver.ErrInvalidTableDefinition, definition.Field.Path)
	}
	prevSchema := meta.Schema
	if f, ok := driver.FindSchemaField(prevSchema, definition.Field.Path); ok && !f.Required && store.SchemaType(f.Types)&store.SchemaNull != 0 {
		return transform, true, nil
	}
	schema, noOp, err := ops.CompileSetNullabilitySchema(definition.Field.Path, false)
	if err != nil || noOp {
		return transform, noOp, err
	}
	meta.Schema = driver.PrepareAlteredSchema(prevSchema, schema)
	return transform, false, nil
}

func lowerAlterSetType(sqlText, name string, meta *tableMeta, alt *sqlast.AlterTableStmt, definition query.AlterTableDefinition) (transform schemaDDLTransform, noOp bool, err error) {
	ops := driver.AsTableMetaOps(meta)
	prevSchema := meta.Schema
	colPtr := definition.Field.Path
	colName := strings.TrimPrefix(colPtr, "/")
	oldField, ok := driver.FindSchemaField(prevSchema, colPtr)
	if !ok {
		return transform, false, fmt.Errorf("%w: %q", query.ErrUndefinedColumn, colPtr)
	}
	oldSQLType := driver.JSONTypeFromStore(store.SchemaType(oldField.Types))
	newSQLType := alt.Column.Type
	usingSQL := strings.TrimSpace(alt.UsingSQL)
	if slices.Contains(ops.PrimaryKeyPaths(), colPtr) {
		if (oldSQLType&^sqlast.TypeNull) != (newSQLType&^sqlast.TypeNull) || usingSQL != "" {
			return transform, false, sqlast.NewFeatureNotSupportedError(sqlText, alt.Pos,
				fmt.Sprintf("ALTER TABLE cannot change data type of primary key column %q on a cluster table", colName))
		}
	}
	if oldField.GeneratedExpr != "" {
		return transform, false, sqlast.NewFeatureNotSupportedError(sqlText, alt.Pos,
			fmt.Sprintf("ALTER TABLE ALTER COLUMN TYPE on generated column %q is not supported on the cluster endpoint", colName))
	}
	if err := ops.CheckGeneratedColumnDependency(name, colPtr, "alter type of"); err != nil {
		return transform, false, err
	}
	if (oldSQLType &^ sqlast.TypeNull) != (newSQLType &^ sqlast.TypeNull) {
		for _, fk := range meta.ForeignKeys {
			if slices.Contains(fk.Columns, colPtr) {
				return transform, false, fmt.Errorf("%w: cannot alter type of column %q of table %q because foreign key constraint %q depends on it", driver.ErrDependentObjects, colName, name, fk.Name)
			}
		}
	}
	if err := driver.ValidateAlterTypeCompatibility(oldSQLType, newSQLType, usingSQL != ""); err != nil {
		return transform, false, err
	}
	if err := driver.ValidateAlterTypeDefaultCompatibility(oldField.DefaultSQL, newSQLType); err != nil {
		return transform, false, err
	}
	schema, noOp, err := ops.CompileSetTypeSchema(colPtr, definition.Field.Types)
	if err != nil || noOp {
		return transform, noOp, err
	}
	nextSchema := driver.PrepareAlteredSchema(prevSchema, schema)
	driver.SetSchemaColumnTypeMeta(nextSchema, colPtr, alt.Column.ExactNumeric, alt.Column.SQLType)
	meta.Schema = nextSchema
	ops.InvalidateCompiledConstraints()
	if driver.AlterTypeNeedsRowRewrite(oldSQLType, newSQLType, usingSQL) {
		conv, convErr := driver.NewAlterTypeConverter(colName, newSQLType, oldField.Required, usingSQL, &tableMeta{Schema: prevSchema})
		if convErr != nil {
			return transform, false, convErr
		}
		transform.typeConv = conv
	}
	return transform, false, nil
}

func lowerAlterSetDefault(meta *tableMeta, alt *sqlast.AlterTableStmt, definition query.AlterTableDefinition) (transform schemaDDLTransform, noOp bool, err error) {
	ops := driver.AsTableMetaOps(meta)
	field, _, err := ops.MutableDefaultField(alt, definition.Field.Path, "have a")
	if err != nil {
		return transform, false, err
	}
	if err := driver.ValidateAlterTypeDefaultCompatibility(alt.Column.DefaultSQL, driver.JSONTypeFromStore(store.SchemaType(field.Types))); err != nil {
		return transform, false, err
	}
	field.DefaultSQL = strings.TrimSpace(alt.Column.DefaultSQL)
	ops.InvalidateCompiledConstraints()
	return transform, false, nil
}

func lowerAlterDropDefault(meta *tableMeta, alt *sqlast.AlterTableStmt, definition query.AlterTableDefinition) (transform schemaDDLTransform, noOp bool, err error) {
	ops := driver.AsTableMetaOps(meta)
	field, _, err := ops.MutableDefaultField(alt, definition.Field.Path, "drop")
	if err != nil {
		return transform, false, err
	}
	field.DefaultSQL = ""
	ops.InvalidateCompiledConstraints()
	return transform, false, nil
}

func lowerAlterAddConstraint(meta *tableMeta, alt *sqlast.AlterTableStmt) (transform schemaDDLTransform, noOp bool, err error) {
	ops := driver.AsTableMetaOps(meta)
	chkSQL := strings.TrimSpace(alt.Column.CheckSQL)
	if chkSQL == "" {
		return transform, false, ErrReplicatedSchemaCatalogImage
	}
	if tr, isTrigger, err := driver.ParseReplicatedTriggerCheck(alt.NewName, chkSQL); isTrigger {
		if err != nil {
			return transform, false, err
		}
		if err = ops.AddReplicatedTrigger(tr); err != nil {
			return transform, false, err
		}
		if err = ops.ValidateReplicatedTriggers(); err != nil {
			return transform, false, err
		}
	} else {
		ops.AddCheckConstraint(alt.NewName, chkSQL)
	}
	if err := ops.ValidateRules(); err != nil {
		return transform, false, err
	}
	return transform, false, nil
}

func lowerAlterDropConstraint(name string, meta *tableMeta, alt *sqlast.AlterTableStmt, definition query.AlterTableDefinition) (transform schemaDDLTransform, noOp bool, err error) {
	ops := driver.AsTableMetaOps(meta)
	cname := alt.NewName
	if tr, isTrigger, err := driver.ParseReplicatedTriggerCheck(cname, ""); isTrigger {
		if err != nil {
			return transform, false, err
		}
		i := slices.Index(meta.Triggers, tr)
		if i < 0 {
			return transform, false, driver.ErrConstraintNotFound
		}
		meta.Triggers = slices.Delete(slices.Clone(meta.Triggers), i, i+1)
		ops.InvalidateCompiledConstraints()
		return transform, false, nil
	}
	if ops.DropForeignKeyOrCheck(cname) {
		return transform, false, nil
	}
	if definition.IfExists || alt.IfExists {
		return transform, true, nil
	}
	return transform, false, fmt.Errorf("%w: constraint %q of relation %q does not exist", driver.ErrConstraintNotFound, cname, name)
}

func lowerAlterRenameConstraint(name string, meta *tableMeta, alt *sqlast.AlterTableStmt) (transform schemaDDLTransform, noOp bool, err error) {
	ops := driver.AsTableMetaOps(meta)
	oldName, newName := alt.OldName, alt.NewName
	if ops.HasConstraintName(newName) {
		return transform, false, fmt.Errorf("%w: constraint %q for relation %q already exists", driver.ErrConstraintExists, newName, name)
	}
	renamed := false
	for i := range meta.ForeignKeys {
		if meta.ForeignKeys[i].Name == oldName {
			meta.ForeignKeys[i].Name = newName
			renamed = true
			break
		}
	}
	if !renamed && ops.RenameCheckConstraint(oldName, newName) {
		renamed = true
	}
	if !renamed {
		return transform, false, fmt.Errorf("%w: constraint %q of relation %q does not exist", driver.ErrConstraintNotFound, oldName, name)
	}
	return transform, false, nil
}

func lowerReplicatedCreateIndex(target *catalogFile, statement *query.DMLStatement, tree *sqlast.Statement, name string, meta *tableMeta, rs *ReplicatedShardStoreIdentity) (transform schemaDDLTransform, noOp bool, err error) {
	if err := driver.ValidateClusterSchemaStatement(statement.SQL(), tree, driver.ClusterSchemaOnline); err != nil {
		return transform, false, err
	}
	definition, err := statement.LowerIndex()
	if err != nil {
		return transform, false, err
	}
	if definition.Table != name {
		return transform, false, driver.ErrTableNotFound
	}
	if definition.Unique || len(definition.Include) != 0 {
		return lowerReplicatedCreateGlobalIndex(target, statement.SQL(), name, meta, definition, rs)
	}
	index, err := driver.CompileReplicatedLocalIndex(definition.Definition)
	if err != nil {
		return transform, false, err
	}
	for _, existing := range meta.Indexes {
		if existing.Name == index.Name {
			if definition.IfNotExists {
				return transform, true, nil
			}
			return transform, false, driver.ErrIndexExists
		}
	}
	meta.Indexes = append(meta.Indexes, index)
	return transform, false, nil
}

func lowerReplicatedCreateGlobalIndex(target *catalogFile, sqlText, name string, meta *tableMeta, definition query.IndexDefinition, rs *ReplicatedShardStoreIdentity) (transform schemaDDLTransform, noOp bool, err error) {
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
		locator, ok := driver.CoveringIndexLocator(rs.UserPrimaryKeys, definition.Include)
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
			return transform, false, driver.ErrIndexExists
		}
	}
	dir, hasDir, dirErr := ParseReplicatedGlobalIndexDDLDirective(sqlText)
	if dirErr != nil {
		return transform, false, dirErr
	}
	relName := UniqueGlobalIndexRelationName(name, definition.Definition.Name)
	bucketBits := clusterDefaultVirtualBucketBits
	var indexID uint64
	if hasDir {
		relName = dir.Relation
		indexID = dir.IndexID
		bucketBits = dir.BucketBits
	} else {
		var maxID uint64
		for _, rel := range rs.Relations[1:] {
			if rel.IndexID > maxID {
				maxID = rel.IndexID
			}
		}
		indexID = maxID + 1
	}
	if err := validateReplicatedBundleRelationName(relName); err != nil {
		return transform, false, err
	}
	for _, rel := range rs.Relations {
		if rel.Table == relName || (hasDir && rel.Kind == ReplicatedShardRelationGlobalIndex && rel.IndexID == indexID) {
			if definition.IfNotExists {
				return transform, true, nil
			}
			return transform, false, driver.ErrIndexExists
		}
	}
	if len(rs.Relations) >= clusterMaxRelationsPerBundle {
		return transform, false, fmt.Errorf("%w: relation bundle limit (%d) reached", ErrReplicatedShardStoreProfile, clusterMaxRelationsPerBundle)
	}
	relMeta := &tableMeta{
		PrimaryKey:                 "/key",
		Materialized:               true,
		SealedRecoveryJournalBytes: rs.Sidecars.UserRecoveryJournalBytes,
	}
	normalized, normErr := durable.NormalizeOptions(driver.AsTableHost(driver.CloneTableForReplacement(nil, relMeta)).DurableOptions())
	if normErr != nil {
		return transform, false, normErr
	}
	limits := ReplicatedShardStoreLimits{
		MaxKeyBytes:       normalized.MaxKeyBytes,
		MaxDocumentBytes:  normalized.MaxDocumentBytes,
		MaxBatchDocuments: normalized.MaxBatchDocuments,
		MaxBatchBytes:     normalized.MaxBatchBytes,
	}
	rs.Relations = append(rs.Relations, ReplicatedShardRelationIdentity{
		Relation:      uint16(len(rs.Relations) + 1),
		Kind:          ReplicatedShardRelationGlobalIndex,
		Table:         relName,
		Limits:        limits,
		IndexID:       indexID,
		Incarnation:   1,
		LocatorCount:  uint8(locators),
		Unique:        definition.Unique,
		KeyEncoding:   ReplicatedRelationKeyCanonicalTuple,
		KeyArity:      uint8(len(definition.Definition.Paths)),
		TupleVersion:  clusterCurrentTupleVersion,
		MapperVersion: clusterNativeMapperVersion,
		BucketBits:    bucketBits,
	})
	rs.RelationCount = uint16(len(rs.Relations))
	target.Tables.set(relName, relMeta)
	return transform, false, nil
}

func lowerReplicatedDropIndex(target *catalogFile, statement *query.DMLStatement, tree *sqlast.Statement, name string, meta *tableMeta, rs *ReplicatedShardStoreIdentity) (transform schemaDDLTransform, noOp bool, err error) {
	if tree.DropIndex.HasTable && tree.DropIndex.Table != name {
		return transform, false, driver.ErrTableNotFound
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
	for i := 1; i < len(rs.Relations); i++ {
		rel := rs.Relations[i]
		if rel.Kind != ReplicatedShardRelationGlobalIndex {
			continue
		}
		matched := (hasDir && rel.Table == dir.Relation) || (!hasDir && (rel.Table == defaultRel || rel.Table == name+"__"+tree.DropIndex.Name))
		if !matched {
			continue
		}
		target.Tables.remove(rel.Table)
		rs.Relations = append(
			rs.Relations[:i],
			rs.Relations[i+1:]...,
		)
		for j := range rs.Relations {
			rs.Relations[j].Relation = uint16(j + 1)
		}
		rs.RelationCount = uint16(len(rs.Relations))
		return transform, false, nil
	}
	if tree.DropIndex.IfExists {
		return transform, true, nil
	}
	return transform, false, driver.ErrIndexNotFound
}
