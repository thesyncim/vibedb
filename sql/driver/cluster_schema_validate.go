package driver

import (
	"errors"
	"strings"

	vibesql "github.com/thesyncim/vibedb-ext/sql"
)

// ClusterSchemaPath names the entry through which a schema statement reaches
// a replicated cluster table. Each path enforces a different set of
// declarations, and ValidateClusterSchemaStatement accepts exactly that set.
type ClusterSchemaPath uint8

const (
	// ClusterSchemaOnline is DDL issued through a gateway's PostgreSQL
	// endpoint (CREATE TABLE, ALTER TABLE, CREATE INDEX) and executed by the
	// online provisioning and schema-rollout paths.
	ClusterSchemaOnline ClusterSchemaPath = iota + 1
	// ClusterSchemaProvisioning is a declaration provisioned with its table
	// before the group serves writes: `vibedb cluster dev --table-schema`, a
	// shard preparation manifest, or an operator bootstrap input. It accepts
	// what online DDL accepts plus CREATE UNIQUE INDEX (1 to 4 columns), which
	// provisioning stores as a unique global-index relation that every write
	// checks; the relation starts empty, so no coordinated build is needed.
	ClusterSchemaProvisioning
)

func validateClusterTriggerOrFunc(text string, statement *vibesql.Statement, path ClusterSchemaPath) error {
	refuse := func(pos int, reason string) error {
		return vibesql.NewFeatureNotSupportedError(text, pos, reason)
	}
	switch statement.Kind {
	case vibesql.KindCreateTrigger, vibesql.KindDropTrigger:
		if path == ClusterSchemaProvisioning {
			return refuse(0, "trigger bindings require the online schema coordinator")
		}
		if statement.Kind == vibesql.KindCreateTrigger {
			t := statement.CreateTrigger
			if t == nil || t.Events == 0 || t.Events&^(vibesql.TriggerInsert|vibesql.TriggerUpdate|vibesql.TriggerDelete) != 0 {
				return refuse(0, "triggers require INSERT, UPDATE or DELETE")
			}
		}
	case vibesql.KindCreateFunction:
		f := statement.CreateFunction
		if path != ClusterSchemaOnline || f == nil || f.ReturnType != "TRIGGER" || f.Language != "plpgsql" || len(f.Params) != 0 {
			return refuse(0, "distributed functions require a zero-argument PL/pgSQL trigger")
		}
	case vibesql.KindDropFunction:
		if path != ClusterSchemaOnline || statement.DropFunction == nil || statement.DropFunction.Cascade {
			return refuse(0, "distributed DROP FUNCTION requires RESTRICT")
		}
	}
	return nil
}

func validateClusterCreateTableAccessAndPartition(text string, create *vibesql.CreateTableStmt) error {
	refuse := func(pos int, reason string) error {
		return vibesql.NewFeatureNotSupportedError(text, pos, reason)
	}
	if create.AccessMethod != "" {
		switch {
		case eqFoldASCII(create.AccessMethod, "columnar"):
			if len(create.Columns) == 0 {
				return refuse(create.Pos, "CREATE TABLE ... USING columnar requires declared typed columns")
			}
			for i := range create.Columns {
				col := &create.Columns[i]
				if col.Path == nil || len(col.Path.Segments) != 1 || col.Path.Segments[0].IsIndex {
					return refuse(col.Pos, "CREATE TABLE ... USING columnar requires top-level columns")
				}
			}
		case eqFoldASCII(create.AccessMethod, "row") ||
			eqFoldASCII(create.AccessMethod, "heap") ||
			eqFoldASCII(create.AccessMethod, "document"):
		default:
			return refuse(create.Pos, "CREATE TABLE ... USING "+create.AccessMethod+" is not supported on the cluster endpoint")
		}
	}
	if len(create.StorageOptions) > 0 {
		if _, _, _, _, err := parsePartitionOptions(create.StorageOptions); err != nil {
			return refuse(create.Pos, err.Error())
		}
	}
	if create.PartitionBy != nil {
		if create.PartitionBy.Strategy != "RANGE" {
			return refuse(create.PartitionBy.Pos, "only PARTITION BY RANGE is supported on the cluster endpoint")
		}
		if create.PartitionBy.Column == nil || len(create.PartitionBy.Column.Segments) == 0 {
			return refuse(create.PartitionBy.Pos, "PARTITION BY RANGE requires a column name")
		}
	}
	return nil
}

func validateClusterCreateTablePK(text string, create *vibesql.CreateTableStmt) error {
	refuse := func(pos int, reason string) error {
		return vibesql.NewFeatureNotSupportedError(text, pos, reason)
	}
	const maxClusterPrimaryKeyColumns = 4
	if len(create.PrimaryKey) < 1 || len(create.PrimaryKey) > maxClusterPrimaryKeyColumns {
		return refuse(create.Pos, "a cluster table requires a PRIMARY KEY of 1 to 4 columns, which is its placement key")
	}
	var pkPtrs [maxClusterPrimaryKeyColumns]string
	for i, pkPath := range create.PrimaryKey {
		if pkPath == nil || len(pkPath.Segments) == 0 {
			return refuse(create.Pos, "PRIMARY KEY column path on the cluster endpoint must be non-empty")
		}
		ptr := string(pkPath.AppendPointer(nil))
		for j := 0; j < i; j++ {
			if pkPtrs[j] == ptr {
				return refuse(create.Pos, "PRIMARY KEY on the cluster endpoint cannot repeat column "+strings.TrimPrefix(ptr, "/"))
			}
		}
		pkPtrs[i] = ptr
		for ci := range create.Columns {
			col := &create.Columns[ci]
			if col.Path != nil && string(col.Path.AppendPointer(nil)) == ptr {
				nonNull := col.Type &^ vibesql.TypeNull
				if nonNull != 0 && (nonNull&(vibesql.TypeString|vibesql.TypeNumber|vibesql.TypeInteger)) == 0 {
					return refuse(col.Pos, "PRIMARY KEY column "+strings.TrimPrefix(ptr, "/")+" on the cluster endpoint must be a string or numeric type")
				}
				break
			}
		}
	}
	return nil
}

func validateClusterCreateTable(text string, create *vibesql.CreateTableStmt, path ClusterSchemaPath) error {
	if create == nil {
		return nil
	}
	refuse := func(pos int, reason string) error {
		return vibesql.NewFeatureNotSupportedError(text, pos, reason)
	}
	if create.AsQuery != nil {
		if path == ClusterSchemaProvisioning {
			return refuse(create.Pos, "CREATE TABLE ... AS cannot provision a cluster table: provisioning runs no query")
		}
		return nil
	}
	if err := validateClusterCreateTableAccessAndPartition(text, create); err != nil {
		return err
	}
	if create.PartitionOf != nil {
		if create.PartitionOf.Parent == "" {
			return refuse(create.PartitionOf.Pos, "PARTITION OF requires a parent table name")
		}
		return nil
	}
	if err := validateClusterCreateTablePK(text, create); err != nil {
		return err
	}
	if len(create.Excludes) != 0 {
		return refuse(create.Pos, "EXCLUDE constraints are not supported on the cluster endpoint")
	}
	for _, uq := range create.UniqueConstraints {
		if len(uq) < 1 || len(uq) > 4 {
			return refuse(create.Pos, "UNIQUE constraints on the cluster endpoint support between 1 and 4 columns")
		}
	}
	if len(create.CheckConstraints) != 0 {
		for i := range create.CheckSQLs {
			if err := validateClusterCheckExpression(text, create.Pos, create.CheckSQLs[i]); err != nil {
				return err
			}
		}
		if len(create.CheckSQLs) != len(create.CheckConstraints) {
			return refuse(create.Pos, "CHECK constraints without raw SQL text are not supported on the cluster endpoint")
		}
	}
	for i := range create.ForeignKeys {
		if err := validateClusterForeignKeyDef(text, &create.ForeignKeys[i]); err != nil {
			return err
		}
	}
	if err := validateGeneratedColumnDefs(create.Columns); errors.Is(err, ErrNotImmutable) {
		return err
	} else if err != nil {
		return refuse(create.Pos, err.Error())
	}
	for i := range create.Columns {
		if err := clusterColumnRefusal(text, &create.Columns[i], false); err != nil {
			return err
		}
	}
	compiled, err := CompileClusterTableConstraints(text)
	if err != nil {
		return err
	}
	if compiled != nil {
		return compiled.meta.validateRules()
	}
	return nil
}

func validateClusterAlterTable(text string, alter *vibesql.AlterTableStmt, path ClusterSchemaPath) error {
	if alter == nil {
		return nil
	}
	refuse := func(pos int, reason string) error {
		return vibesql.NewFeatureNotSupportedError(text, pos, reason)
	}
	if path == ClusterSchemaProvisioning {
		return refuse(alter.Pos, "ALTER TABLE cannot be part of a provisioned table declaration")
	}
	switch alter.Action {
	case vibesql.AlterAddColumn:
		return clusterColumnRefusal(text, &alter.Column, true)
	case vibesql.AlterDropColumn, vibesql.AlterSetNotNull, vibesql.AlterDropNotNull, vibesql.AlterDropDefault, vibesql.AlterDropConstraint, vibesql.AlterRenameConstraint:
		return nil
	case vibesql.AlterAttachPartition, vibesql.AlterDetachPartition:
		return refuse(alter.Pos, "ALTER TABLE ATTACH/DETACH PARTITION is not supported on the cluster endpoint")
	case vibesql.AlterExpirePartitions, vibesql.AlterSeal:
		return nil
	case vibesql.AlterRenameTable:
		if alter.NewName == "" {
			return refuse(alter.Pos, "ALTER TABLE RENAME TO requires a valid table name")
		}
		return nil
	case vibesql.AlterRenameColumn:
		if alter.Column.Path == nil || len(alter.Column.Path.Segments) != 1 || alter.Column.Path.Segments[0].IsIndex || alter.NewName == "" {
			return refuse(alter.Pos, "ALTER TABLE RENAME COLUMN on the cluster endpoint supports only top-level columns")
		}
		return nil
	case vibesql.AlterSetType:
		if alter.Column.Path == nil || len(alter.Column.Path.Segments) != 1 || alter.Column.Path.Segments[0].IsIndex {
			return refuse(alter.Pos, "ALTER TABLE ALTER COLUMN TYPE on the cluster endpoint supports only top-level columns")
		}
		if alter.UsingSQL != "" {
			if err := validateAlterTypeUsingExpr(text, alter.Pos, alter.UsingExpr, alter.UsingSQL); err != nil {
				return err
			}
		}
		return nil
	case vibesql.AlterSetDefault:
		return validateClusterDefaultExpression(text, alter.Pos, &alter.Column)
	case vibesql.AlterAddConstraint:
		if alter.ForeignKey != nil {
			return refuse(alter.Pos, "ALTER TABLE ADD CONSTRAINT FOREIGN KEY is not supported on the cluster endpoint: declare FOREIGN KEY on CREATE TABLE")
		}
		if alter.Column.CheckExpr == nil || strings.TrimSpace(alter.Column.CheckSQL) == "" {
			return refuse(alter.Pos, "ALTER TABLE ADD CONSTRAINT on the cluster endpoint supports only CHECK constraints")
		}
		return validateClusterCheckExpression(text, alter.Pos, alter.Column.CheckSQL)
	default:
		return refuse(alter.Pos, "ALTER TABLE action is not supported on the cluster endpoint")
	}
}

func validateClusterCreateIndex(text string, index *vibesql.CreateIndexStmt, path ClusterSchemaPath) error {
	refuse := func(pos int, reason string) error {
		return vibesql.NewFeatureNotSupportedError(text, pos, reason)
	}
	if ClusterCoveringIndex(index) {
		if path == ClusterSchemaProvisioning {
			return refuse(0, "CREATE INDEX ... INCLUDE requires the online schema coordinator")
		}
		if len(index.Paths) < 1 || len(index.Paths) > 4 {
			return refuse(0, "CREATE INDEX ... INCLUDE on the cluster endpoint supports between 1 and 4 key columns")
		}
		if index.Method != "" || index.Where != nil {
			return refuse(0, "CREATE INDEX ... INCLUDE on the cluster endpoint supports only exact scalar indexes over all rows: no access method or WHERE")
		}
		if len(index.Include) >= clusterKeyspaceWidth {
			return refuse(0, "CREATE INDEX ... INCLUDE on the cluster endpoint stores at most 8 columns with the primary key")
		}
		for i, include := range index.Include {
			for _, prior := range index.Include[:i] {
				if include.Spec() == prior.Spec() {
					return refuse(0, "CREATE INDEX ... INCLUDE cannot repeat column "+include.Spec())
				}
			}
		}
		return nil
	}
	if index == nil || !index.Unique {
		return nil
	}
	if len(index.Paths) < 1 || len(index.Paths) > 4 {
		return refuse(0, "CREATE UNIQUE INDEX on the cluster endpoint supports between 1 and 4 columns")
	}
	if index.Method != "" || index.Where != nil || len(index.Include) != 0 {
		return refuse(0, "CREATE UNIQUE INDEX on the cluster endpoint supports only exact scalar indexes over all rows: no access method, WHERE, or INCLUDE")
	}
	return index.CheckUnique(text)
}

// ValidateClusterSchemaStatement refuses, by name, every schema statement the
// cluster cannot carry out and then enforce on the given path. A replicated
// table is a placement keyed by one primary-key column whose rows the shard
// validates only against column types and NOT NULL; a constraint accepted in
// the declaration but never checked on a write would silently admit violating
// rows. ALTER TABLE accepts only ADD COLUMN of a nullable column with no
// constraints: every other action would need a coordinated rewrite of
// existing rows that does not exist, and a NOT NULL column cannot be added to
// rows that lack it.
func ValidateClusterSchemaStatement(text string, statement *vibesql.Statement, path ClusterSchemaPath) error {
	if statement == nil {
		return nil
	}
	switch statement.Kind {
	case vibesql.KindCreateTrigger, vibesql.KindDropTrigger, vibesql.KindCreateFunction, vibesql.KindDropFunction:
		return validateClusterTriggerOrFunc(text, statement, path)
	case vibesql.KindCreateTable:
		return validateClusterCreateTable(text, statement.CreateTable, path)
	case vibesql.KindAlterTable:
		return validateClusterAlterTable(text, statement.AlterTable, path)
	case vibesql.KindCreateIndex:
		return validateClusterCreateIndex(text, statement.CreateIndex, path)
	case vibesql.KindCreatePropertyGraph:
		_, err := DescribePropertyGraph(statement.CreatePropertyGraph, text)
		return err
	case vibesql.KindDropPropertyGraph:
		return nil
	}
	return nil
}

// constantClusterDefault reports whether every replica computes the same value
// for the DEFAULT of an added column. Each replica fills the existing rows
// itself, so the default has to be a constant.
func constantClusterDefault(column *vibesql.ColumnDef) bool {
	if vibesql.CallsFunction(column.DefaultSQL) != "" {
		return false
	}
	local := vibesql.LocalValue(column.DefaultSQL)
	if strings.HasPrefix(local, "'") {
		// The word is only text unless something reads it as a date.
		if _, literal := parseStaticDefaultLiteralJSON(column.DefaultSQL); literal {
			return !declaredSpecialSQLType(column.SQLType).IsDateTime()
		}
	}
	return local == ""
}

func clusterAddedDefaultRefusal(text string, pos int, what string) error {
	return vibesql.NewFeatureNotSupportedError(text, pos,
		"ALTER TABLE ADD COLUMN with "+what+" is not supported on the cluster endpoint: each replica fills the existing rows itself, so only a constant default is the same on all of them. "+
			"Add the column without a default, UPDATE the rows, then ALTER COLUMN SET DEFAULT")
}

func clusterColumnRefusal(text string, column *vibesql.ColumnDef, added bool) error {
	refuse := func(what string) error {
		return vibesql.NewFeatureNotSupportedError(text, column.Pos,
			what+" is not supported on the cluster endpoint: cluster writes do not apply or enforce it")
	}
	if column.Unique && added {
		return refuse("a column UNIQUE constraint on ALTER TABLE ADD COLUMN")
	}
	if added && column.Serial != vibesql.SerialNone {
		return clusterAddedDefaultRefusal(text, column.Pos, "SERIAL")
	}
	if added && column.Identity != vibesql.IdentityNone {
		return refuse("GENERATED AS IDENTITY on ALTER TABLE ADD COLUMN")
	}
	if column.ForeignKey != nil || column.References != "" {
		if added {
			return refuse("REFERENCES (a foreign key) on ALTER TABLE ADD COLUMN")
		}
		if column.ForeignKey != nil {
			if err := validateClusterForeignKeyDef(text, column.ForeignKey); err != nil {
				return err
			}
		}
	}
	if column.HasGenerated {
		if added {
			return refuse("a GENERATED ALWAYS AS (...) STORED column on ALTER TABLE ADD COLUMN")
		}
		if containsFoldASCII(column.GeneratedSQL, "nextval(") ||
			containsFoldASCII(column.GeneratedSQL, "currval(") ||
			containsFoldASCII(column.GeneratedSQL, "lastval(") ||
			containsFoldASCII(column.GeneratedSQL, "setval(") {
			return refuse("sequence-backed GENERATED column")
		}
	}
	if column.HasDefault {
		if added && !constantClusterDefault(column) {
			return clusterAddedDefaultRefusal(text, column.Pos, "DEFAULT "+strings.TrimSpace(column.DefaultSQL))
		}
		if err := validateClusterDefaultExpression(text, column.Pos, column); err != nil {
			return err
		}
	}
	if column.CheckExpr != nil {
		if added {
			return refuse("a column CHECK constraint on ALTER TABLE ADD COLUMN")
		}
		if err := validateClusterCheckExpression(text, column.Pos, column.CheckSQL); err != nil {
			return err
		}
	}
	if added && column.PrimaryKey {
		return vibesql.NewFeatureNotSupportedError(text, column.Pos,
			"ALTER TABLE ... ADD COLUMN PRIMARY KEY is not supported on the cluster endpoint")
	}
	if added && column.Required && !column.HasDefault {
		return vibesql.NewFeatureNotSupportedError(text, column.Pos,
			"ALTER TABLE ... ADD COLUMN on the cluster endpoint adds a nullable column only unless a DEFAULT is specified: existing rows have no value for a NOT NULL column")
	}
	return nil
}
