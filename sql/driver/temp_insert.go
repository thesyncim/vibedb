package driver

import (
	"context"
	sqldriver "database/sql/driver"
	"errors"
	"fmt"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/query"
)

func (c *conn) execInsertTemp(ctx context.Context, s *stmt, args []any, returning *query.Statement, returned *query.Cursor) (res sqldriver.Result, resultErr error) {
	if err := contextCheckpoint(ctx); err != nil {
		return nil, err
	}
	tree := s.tree.Insert
	tbl, _, _ := c.temps.lookup(tree.Table)
	if tbl == nil {
		return nil, fmt.Errorf("%w: %q", ErrTableNotFound, tree.Table)
	}
	// Name resolution and conflict-action checks precede every trigger, as
	// PostgreSQL resolves them while planning.
	arbiter, err := conflictArbiter(tree, tbl.meta)
	if err != nil {
		return nil, err
	}
	if err := validateConflictAction(s.mutation, tbl.name, tbl.meta, args); err != nil {
		return nil, err
	}
	// The query reads the tables as the statement found them. Writes by a
	// BEFORE STATEMENT trigger, which runs before the scan, stay invisible
	// to it, as in PostgreSQL.
	var source query.Source
	if s.insertSource != nil {
		var err error
		if source, err = c.snapshotInsertSource(ctx, s.insertSource); err != nil {
			return nil, err
		}
	}

	actions := tbl.meta.hasTriggerActions()
	useRowUndo := !actions && !tree.HasConflictAction() && c.triggerDepth == 0 && returning == nil && s.insertSource == nil && c.temps.canUseRowUndo(tbl)
	if !useRowUndo {
		c.temps.beforeWrite()
	}
	var triggers dmlTriggers
	if actions {
		meta := tbl.meta
		if s.transitionChild != nil {
			meta = s.transitionChild
		}
		triggers = s.dmlTriggers(meta, sqlast.TriggerInsert, tree.OnConflictUpdate != nil)
	}
	if actions {
		if (triggers.beforeStatement || triggers.afterStatement || triggers.afterRows || triggers.beforeDynamic) && c.triggerDepth == 0 {
			tx, err := s.beginMemoryTrigger(ctx, tbl)
			if err != nil {
				return nil, err
			}
			defer func() { resultErr = c.finishMemoryTrigger(tx, resultErr) }()
		}
		if err := triggers.fireBefore(ctx); err != nil {
			return nil, err
		}
		// A BEFORE STATEMENT action may have written this table and
		// published a new version of it.
		if tbl, _, _ = c.temps.lookup(tree.Table); tbl == nil {
			return nil, fmt.Errorf("%w: %q", ErrTableNotFound, tree.Table)
		}
		if arbiter, err = conflictArbiter(tree, tbl.meta); err != nil {
			return nil, err
		}
	}

	if !useRowUndo && !actions && !tree.HasConflictAction() && c.memory != nil && c.triggerDepth == 0 && returning == nil && s.insertSource == nil {
		if ok, err := s.insertColumns(ctx, tbl, args); err != nil {
			return nil, err
		} else if ok {
			if !c.inActiveTx() {
				c.temps.applyOnCommit()
			}
			return result{affected: int64(len(tree.Rows))}, nil
		}
	}
	var selected [][]byte
	if s.insertSource != nil {
		var err error
		if selected, err = c.selectMemoryRows(s.insertSource, source, args, tree); err != nil {
			return nil, err
		}
	}
	affected, err := c.insertRowsMemory(ctx, s, tbl, args, selected, actions, arbiter, &triggers, returning, returned, useRowUndo)
	if err != nil {
		return nil, err
	}
	if !c.inActiveTx() && c.triggerDepth == 0 {
		c.temps.applyOnCommit()
	}
	return result{affected: affected}, nil
}

// selectMemoryRows runs the whole query of an INSERT ... SELECT.
func (c *conn) selectMemoryRows(plan *insertSelectPlan, source query.Source, args []any, tree *sqlast.InsertStmt) ([][]byte, error) {
	if n := plan.statement.NumParams(); len(args) > n {
		args = args[:n]
	}
	cursor, err := plan.statement.RunInto(&c.exec, source, args)
	if err != nil {
		return nil, err
	}
	rows := make([][]byte, 0, 16)
	for cursor.Next() {
		if len(plan.fields) > 0 {
			rows = append(rows, plan.appendRow(nil, &cursor, tempMutationLimits().MaxDocumentBytes))
			continue
		}
		cell := cursor.Cell(0)
		if cell.Kind() != query.TypeJSON {
			return nil, &query.InsertSelectShapeError{
				Pos: insertSelectOutputPosition(tree), Columns: 1, Type: cell.Kind(), Row: len(rows),
			}
		}
		rows = append(rows, append([]byte(nil), cell.Payload()...))
	}
	return rows, nil
}

// snapshotInsertSource captures the tables an INSERT ... SELECT reads from
// temporary tables, beside the transaction view of the durable ones. The
// returned source keeps that state while the statement's own triggers write.
func (c *conn) snapshotInsertSource(ctx context.Context, plan *insertSelectPlan) (query.Source, error) {
	deps := plan.dependencies
	if len(deps) == 0 && plan.tree != nil {
		deps = selectExecutablePhysicalDependencies(plan.tree)
	}
	if len(deps) == 0 {
		return query.Source{}, nil
	}
	tables, err := c.snapshotTables(ctx, deps, "")
	if err != nil {
		return query.Source{}, err
	}
	driving := plan.statement.Table()
	if driving == "" {
		driving = deps[0].name
	}
	return query.FromNamedSnapshots(tables, driving), nil
}

// execInsertPermFromTemp runs an INSERT into a durable table whose query
// reads temporary tables. It is the durable INSERT ... SELECT in every
// respect, conflict arbiter, conflict action, triggers and RETURNING
// included; only the query reads a snapshot taken before the statement's
// BEFORE STATEMENT triggers fire.
func (c *conn) execInsertPermFromTemp(ctx context.Context, s *stmt, args []any, returning *query.Statement, returned *query.Cursor) (sqldriver.Result, error) {
	if c.db == nil {
		return nil, fmt.Errorf("%w: %q", ErrTableNotFound, s.tree.Insert.Table)
	}
	if err := c.requireDirectWriteAllowed(); err != nil {
		return nil, err
	}
	if s.insertSource == nil {
		return nil, errors.New("vibedb: expected INSERT ... SELECT source")
	}
	if c.tx != nil {
		return c.execInsertPermFromTempTx(ctx, s, args, returning, returned)
	}
	tx, err := c.BeginTx(ctx, sqldriver.TxOptions{})
	if err != nil {
		return nil, err
	}
	res, err := c.execInsertPermFromTempTx(ctx, s, args, returning, returned)
	if err != nil {
		return nil, errors.Join(err, tx.Rollback())
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	return res, nil
}

func (c *conn) execInsertPermFromTempTx(ctx context.Context, s *stmt, args []any, returning *query.Statement, returned *query.Cursor) (sqldriver.Result, error) {
	source, err := c.snapshotInsertSource(ctx, s.insertSource)
	if err != nil {
		return nil, err
	}
	plan := s.insertSource
	prev := plan.snapshot
	plan.snapshot = &source
	defer func() { plan.snapshot = prev }()
	res, handled, err := c.tx.tryExecExtendedMutationCore(ctx, s, args, returning, returned)
	if !handled {
		res, err = c.tx.execMutationCore(ctx, s.mutation, args, returning, returned, s)
	}
	return res, err
}
