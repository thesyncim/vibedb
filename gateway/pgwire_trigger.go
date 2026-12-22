package gateway

import (
	"context"
	"slices"
	"strings"

	"github.com/thesyncim/vibedb/internal/sqlfunc"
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
	column := func(name string) (generated, found bool) {
		ptr := string(appendJSONColumnPointer(nil, name))
		i := slices.IndexFunc(info.Columns, func(c driver.ColumnInfo) bool { return c.Path == ptr })
		return i >= 0 && info.Columns[i].GeneratedExpr != "", i >= 0
	}
	table := driver.TriggerTable{
		Triggers: info.Triggers, PrimaryKey: info.PrimaryKey, PrimaryKeys: info.PrimaryKeys,
		Declared:  len(info.Columns) != 0 && !info.Columnar,
		Generated: slices.ContainsFunc(info.Columns, func(c driver.ColumnInfo) bool { return c.GeneratedExpr != "" }),
		Column:    column,
	}
	old, tr, err := table.Change(stmt, func(name string) (*sqlfunc.Trigger, error) {
		return b.resolveTriggerFunction(ctx, name)
	})
	if err != nil || old == nil && tr == nil {
		return "", err
	}
	if tr == nil {
		name, _, err := driver.ReplicatedTriggerCheck(*old)
		if err != nil {
			return "", err
		}
		return "ALTER TABLE " + quoteSQLIdentifier(info.Name) + " DROP CONSTRAINT " + quoteSQLIdentifier(name), nil
	}
	if old != nil {
		if *tr == *old {
			return "", nil
		}
		// Two separate publications would temporarily admit forbidden writes.
		return "", sqlStateError{"0A000", "drop the distributed trigger before changing its binding"}
	}
	name, check, err := driver.ReplicatedTriggerCheck(*tr)
	if err != nil {
		return "", err
	}
	return "ALTER TABLE " + quoteSQLIdentifier(info.Name) + " ADD CONSTRAINT " + quoteSQLIdentifier(name) + " CHECK (" + check + ")", nil
}
