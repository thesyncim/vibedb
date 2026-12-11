package driver

import (
	"strings"

	vibesql "github.com/thesyncim/vibedb/sql"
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
	// what online DDL accepts plus a single-column CREATE UNIQUE INDEX, which
	// provisioning stores as a unique global-index relation that every write
	// checks; the relation starts empty, so no coordinated build is needed.
	ClusterSchemaProvisioning
)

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
	refuse := func(pos int, reason string) error {
		return vibesql.NewFeatureNotSupportedError(text, pos, reason)
	}
	switch statement.Kind {
	case vibesql.KindCreateTable:
		create := statement.CreateTable
		if create == nil {
			return nil
		}
		if create.AsQuery != nil {
			if path == ClusterSchemaProvisioning {
				return refuse(create.Pos, "CREATE TABLE ... AS cannot provision a cluster table: provisioning runs no query")
			}
			return nil
		}
		if create.AccessMethod != "" {
			return refuse(create.Pos, "CREATE TABLE ... USING is not supported on the cluster endpoint")
		}
		if len(create.PrimaryKey) != 1 {
			return refuse(create.Pos, "a cluster table requires exactly one single-column PRIMARY KEY, which is its placement key")
		}
		if len(create.UniqueConstraints) != 0 {
			for _, uq := range create.UniqueConstraints {
				if len(uq) != 1 {
					return refuse(create.Pos, "multi-column UNIQUE constraints are not supported on the cluster endpoint: a colocated unique global index is keyed by one column")
				}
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
		if err := validateGeneratedColumnDefs(create.Columns); err != nil {
			return refuse(create.Pos, err.Error())
		}
		for i := range create.Columns {
			if err := clusterColumnRefusal(text, &create.Columns[i], false); err != nil {
				return err
			}
		}
	case vibesql.KindAlterTable:
		alter := statement.AlterTable
		if alter == nil {
			return nil
		}
		if path == ClusterSchemaProvisioning {
			return refuse(alter.Pos, "ALTER TABLE cannot be part of a provisioned table declaration")
		}
		switch alter.Action {
		case vibesql.AlterAddColumn:
			return clusterColumnRefusal(text, &alter.Column, true)
		case vibesql.AlterDropColumn, vibesql.AlterSetNotNull, vibesql.AlterDropNotNull, vibesql.AlterDropDefault, vibesql.AlterDropConstraint, vibesql.AlterRenameConstraint:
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
	case vibesql.KindCreateIndex:
		index := statement.CreateIndex
		if index == nil || !index.Unique {
			return nil
		}
		if len(index.Paths) != 1 {
			return refuse(0, "CREATE UNIQUE INDEX on the cluster endpoint supports only single-column unique indexes")
		}
		if index.Method != "" || index.Where != nil || len(index.Include) != 0 {
			return refuse(0, "CREATE UNIQUE INDEX on the cluster endpoint supports only exact scalar indexes over all rows: no access method, WHERE, or INCLUDE")
		}
	}
	return nil
}

func clusterColumnRefusal(text string, column *vibesql.ColumnDef, added bool) error {
	refuse := func(what string) error {
		return vibesql.NewFeatureNotSupportedError(text, column.Pos,
			what+" is not supported on the cluster endpoint: cluster writes do not apply or enforce it")
	}
	if column.Unique && added {
		return refuse("a column UNIQUE constraint on ALTER TABLE ADD COLUMN")
	}
	if column.Serial != vibesql.SerialNone {
		if added {
			return refuse("SERIAL (a sequence-backed default) on ALTER TABLE ADD COLUMN")
		}
	}
	if column.Identity != vibesql.IdentityNone {
		if added {
			return refuse("GENERATED AS IDENTITY on ALTER TABLE ADD COLUMN")
		}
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
		lowerGen := strings.ToLower(column.GeneratedSQL)
		if strings.Contains(lowerGen, "nextval(") || strings.Contains(lowerGen, "currval(") ||
			strings.Contains(lowerGen, "lastval(") || strings.Contains(lowerGen, "setval(") {
			return refuse("sequence-backed GENERATED column")
		}
	}
	if column.HasDefault {
		if added {
			return refuse("a column DEFAULT on ALTER TABLE ADD COLUMN")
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
	if added && (column.PrimaryKey || column.Required) {
		return vibesql.NewFeatureNotSupportedError(text, column.Pos,
			"ALTER TABLE ... ADD COLUMN on the cluster endpoint adds a nullable column only: existing rows have no value for a NOT NULL or PRIMARY KEY column")
	}
	return nil
}
