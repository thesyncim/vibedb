package gateway

import (
	"context"
	"slices"
	"strings"

	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/sql/driver"
)

var errClusterTriggerDependency = sqlStateError{"2BP01", "drop dependent triggers before altering the table"}

func triggerDDL(kind sqlast.Kind) bool {
	return kind == sqlast.KindCreateTrigger || kind == sqlast.KindDropTrigger
}

// Only the coordinator can generate physical bindings. Check parsed names
// here, before both direct execution and staging in a transactional batch.
func referencesPhysicalTrigger(stmt *sqlast.Statement) bool {
	reserved := func(name string) bool { return strings.HasPrefix(name, driver.ReplicatedTriggerPrefix) }
	if ct := stmt.CreateTable; ct != nil {
		if slices.ContainsFunc(ct.CheckNames, reserved) {
			return true
		}
		for i := range ct.Columns {
			if reserved(ct.Columns[i].CheckName) {
				return true
			}
		}
	}
	if alt := stmt.AlterTable; alt != nil {
		for i := range alt.Actions {
			op := &alt.Actions[i]
			if reserved(op.Column.CheckName) {
				return true
			}
			switch op.Action {
			case sqlast.AlterAddConstraint, sqlast.AlterDropConstraint, sqlast.AlterRenameConstraint:
				if reserved(op.OldName) || reserved(op.NewName) {
					return true
				}
			}
		}
	}
	return false
}

// Resolve once under the table and function schema queues. The rollout
// carries the immutable binding through the existing shard schema protocol.
// Neither row evaluation nor shard recovery consults the function store.
func (p *postgresDDLStatement) execTrigger(ctx context.Context) (resultErr error) {
	statement, err := sqlast.ParseStatement(p.text)
	if err != nil {
		return err
	}
	s := p.session
	b := s.backend
	if tr := statement.CreateTrigger; tr != nil {
		finish, err := s.holdTriggerFunction(ctx, tr.Function)
		if err != nil {
			return err
		}
		defer func() { resultErr = finish(resultErr) }()
	}
	snap, err := b.triggerSnapshot(ctx)
	if err != nil {
		return err
	}
	info, ok := snap.lookupDeclaration(p.jobTable)
	if !ok {
		return driver.ErrTableNotFound
	}
	ddl, err := b.triggerAlterSQL(ctx, statement, info)
	if err != nil || ddl == "" {
		return err
	}
	if b.DDLBatch != nil {
		return b.DDLBatch(ctx, s.authority, snap.Generation(), []string{ddl})
	}
	return b.DDL(ctx, s.authority, ddl)
}

func (b *PostgreSQLBackend) triggerAlterSQL(ctx context.Context, stmt *sqlast.Statement, info driver.TableInfo) (string, error) {
	find := func(name string) (driver.TriggerInfo, bool) {
		for _, tr := range info.Triggers {
			if tr.Name == name {
				return tr, true
			}
		}
		return driver.TriggerInfo{}, false
	}
	if drop := stmt.DropTrigger; drop != nil {
		old, found := find(drop.Name)
		if !found {
			if drop.IfExists {
				return "", nil
			}
			return "", sqlStateError{"42704", "trigger does not exist: " + drop.Name}
		}
		name, _, err := driver.ReplicatedTriggerCheck(old)
		if err != nil {
			return "", err
		}
		return "ALTER TABLE " + quoteSQLIdentifier(info.Name) + " DROP CONSTRAINT " + quoteSQLIdentifier(name), nil
	}
	create := stmt.CreateTrigger
	if create == nil || info.Columnar || len(info.Columns) == 0 {
		return "", sqlStateError{"0A000", "trigger requires a declared row table"}
	}
	old, found := find(create.Name)
	if found && !create.Replace {
		return "", sqlStateError{"42710", "trigger already exists: " + create.Name}
	}
	if !found && len(info.Triggers) >= 128 {
		return "", sqlStateError{"54000", "too many triggers on table"}
	}
	fn, err := b.resolveTriggerFunction(ctx, create.Function)
	if err != nil {
		return "", err
	}
	for _, column := range fn.Columns {
		ptr := string(appendJSONColumnPointer(nil, column))
		idx := slices.IndexFunc(info.Columns, func(c driver.ColumnInfo) bool { return c.Path == ptr })
		if idx < 0 {
			return "", sqlStateError{"42703", "NEW has no column " + column}
		}
		if info.Columns[idx].GeneratedExpr != "" {
			return "", sqlStateError{"0A000", "BEFORE trigger cannot read a generated column"}
		}
	}
	generated := slices.ContainsFunc(info.Columns, func(c driver.ColumnInfo) bool { return c.GeneratedExpr != "" })
	tr, err := driver.BindRowTrigger(create, fn, info.PrimaryKey, info.PrimaryKeys, generated)
	if err != nil {
		return "", err
	}
	if found {
		if tr == old {
			return "", nil
		}
		// Two separate publications would temporarily admit forbidden writes.
		return "", sqlStateError{"0A000", "drop the distributed trigger before changing its binding"}
	}
	name, check, err := driver.ReplicatedTriggerCheck(tr)
	if err != nil {
		return "", err
	}
	return "ALTER TABLE " + quoteSQLIdentifier(info.Name) + " ADD CONSTRAINT " + quoteSQLIdentifier(name) + " CHECK (" + check + ")", nil
}
