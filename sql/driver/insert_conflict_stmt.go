package driver

import (
	"bytes"
	"context"
	"errors"
	"fmt"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	dml "github.com/thesyncim/vibedb/pkg/stmt"
	"github.com/thesyncim/vibedb/pkg/tableaccess"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/store/durable"
)

// conflictUpdate is DO UPDATE's SET and WHERE over one table.
type conflictUpdate struct {
	c          *conn
	work       *insertWork
	maxBytes   int
	rowActions bool
	keepsKey   bool // no update changes the primary key
}

// Update implements dml.ConflictAction.
func (u *conflictUpdate) Update(ctx context.Context, dst, old, excluded []byte) ([]byte, int, bool, error) {
	f := &u.work.values
	r := &f.rows
	if r.triggerPlan != nil {
		prev := r.triggerPlan.ctx
		r.triggerPlan.ctx = ctx
		defer func() { r.triggerPlan.ctx = prev }()
	}
	doc, ok, err := u.c.conflictUpdateRow(
		&u.c.exec, f.statement, f.insert.Table, old, excluded, f.args, r.schema, r.meta, u.maxBytes, r.tape, r.env, u.rowActions, r.triggerPlan,
	)
	if err != nil || !ok {
		return dst, 0, false, err
	}
	if u.c.tx != nil && u.c.tx.partConflict != nil {
		pc := u.c.tx.partConflict
		var keyScratch []byte
		kNum, kStr, kIsNum, pkErr := extractDocPartitionKey(doc, pc.pm, &keyScratch)
		if pkErr != nil {
			return dst, 0, false, newPartitionError("23514", ErrCheckViolation, "vibedb: %s", pkErr.Error())
		}
		dstName, _, covered := pc.pm.findForKey(kNum, kStr, kIsNum)
		if !covered {
			return dst, 0, false, newPartitionError("23514", ErrCheckViolation,
				"vibedb: new row for relation %q violates partition constraint: no partition covers key %q",
				pc.parentName, kStr)
		}
		if dstName != pc.srcName {
			var oldKey []byte
			if !isSyntheticRowID(r.meta.PrimaryKey) {
				var kErr error
				oldKey, kErr = f.appendKey(nil, old)
				if kErr != nil {
					return dst, 0, false, kErr
				}
			}
			pc.moves = append(pc.moves, partitionConflictMove{
				srcName: pc.srcName,
				oldKey:  oldKey,
				oldDoc:  bytes.Clone(old),
				dstName: dstName,
				newDoc:  bytes.Clone(doc),
			})
			return dst, 0, false, nil
		}
	}
	key := 0
	if !u.keepsKey && !isSyntheticRowID(r.meta.PrimaryKey) {
		start := len(dst)
		if dst, err = f.appendKey(dst, doc); err != nil {
			return dst[:start], 0, false, err
		}
		key = len(dst) - start
	}
	return append(dst, doc...), key, true, nil
}

// conflictArbiter names the unique index that decides the statement's
// conflicts, "" for the primary key.
func conflictArbiter(insert *sqlast.InsertStmt, meta *tableMeta) (string, error) {
	if insert.OnConflictDoNothing && insert.ConflictTarget == nil && len(insert.ConflictTargets) == 0 {
		return tableaccess.AnyIndex, nil
	}
	index, err := resolveInsertConflictTarget(insert, meta)
	if err != nil || index == nil {
		return "", err
	}
	return index.Name, nil
}

// source is where the statement's changes come from: its rows, or with ON
// CONFLICT what those rows do to the table.
func (w *insertWork) source(c *conn, table tableaccess.Prober, writer tableaccess.Writer, limits durable.Options, rowActions bool) (dml.Source, dml.Rules, error) {
	insert := w.values.insert
	if !insert.HasConflictAction() {
		return w, w, nil
	}
	meta := w.values.rows.meta
	arbiter := w.arbiter
	if !w.hasArbiter {
		var err error
		if arbiter, err = conflictArbiter(insert, meta); err != nil {
			return nil, nil, err
		}
	}
	u := &w.upsert
	u.Rows, u.Rules, u.Table, u.Writer, u.Arbiter, u.Action = w, nil, table, writer, arbiter, nil
	w.encode = true
	if set := insert.OnConflictUpdate; set != nil {
		w.conflict = conflictUpdate{c: c, work: w, maxBytes: limits.MaxDocumentBytes, rowActions: rowActions}
		u.Action, u.Keeps = &w.conflict, false
		if !rowActions {
			w.conflict.keepsKey = !conflictAssignsKey(set, meta)
			if arbiter != "" && arbiter != tableaccess.AnyIndex {
				for i := range meta.Indexes {
					if index := &meta.Indexes[i]; index.Name == arbiter {
						u.Keeps = !assignsAny(set, meta, index.Paths)
						break
					}
				}
			}
		}
	}
	return u, nil, nil
}

// conflictError gives an ON CONFLICT error its SQL meaning.
func conflictError(err error) error {
	if errors.Is(err, dml.ErrRowChangedTwice) {
		return ErrUpsertCardinality
	}
	return err
}

// updatedParents applies the ON UPDATE rules of the foreign keys that refer
// to the rows an ON CONFLICT changed, once all rows are written.
type updatedParents struct {
	t     *tx
	owner *stmt
	table string
	rows  []fkRowUpdate
	copy  tableaccess.RowBatch
}

func (p *updatedParents) Changed(_ context.Context, c *tableaccess.Changes) error {
	for i := range c.Len() {
		if c.Kind(i) != tableaccess.Update {
			continue
		}
		_, old := c.Old(i)
		_, document := c.New(i)
		p.copy.Append(old, document)
	}
	return nil
}

func (p *updatedParents) Done(ctx context.Context) error {
	if p.copy.Len() == 0 {
		return nil
	}
	for i := range p.copy.Len() {
		p.rows = append(p.rows, fkRowUpdate{oldDoc: p.copy.Key(i), newDoc: p.copy.Doc(i)})
	}
	c := p.t.conn
	c.db.mu.RLock()
	defer c.db.mu.RUnlock()
	plan := c.exprEnv().newFKMutationPlan(c.db, p.t)
	plan.triggerOwner = p.owner
	defer plan.close()
	if err := plan.propagateUpdateBatch(ctx, p.table, p.rows, 0); err != nil {
		return err
	}
	if plan.actions != nil {
		return plan.applyTriggeredTx(ctx)
	}
	return plan.applyToTx(ctx)
}

// referenced reports whether a foreign key refers to table.
func (t *tx) referenced(table string) bool {
	db := t.conn.db
	db.mu.RLock()
	defer db.mu.RUnlock()
	if t.ddl != nil {
		return t.hasReferencingShadowForeignKeysLocked(table)
	}
	return db.hasReferencingForeignKeysLocked(table)
}

// selectConflictRows reads the whole query of an INSERT ... SELECT with ON
// CONFLICT that cannot stream.
func (t *tx) selectConflictRows(ctx context.Context, m *txStatement, args []any) ([][]byte, error) {
	cursor, retained, err := t.runInsertSource(ctx, m.prepared.insertSource, args)
	if err != nil {
		return nil, err
	}
	return t.conn.collectInsertRows(ctx, m.prepared.insertSource, m.statement.Tree().Insert, &cursor, retained, m.limits)
}

// collectInsertRows copies the rows of an INSERT's query, within the
// statement's memory budget.
func (c *conn) collectInsertRows(ctx context.Context, plan *insertSelectPlan, insert *sqlast.InsertStmt, cursor *query.Cursor, retained int64, limits durable.Options) ([][]byte, error) {
	budget, err := newInsertSelectIntermediateBudget(c.exec.Options, retained)
	if err != nil {
		return nil, err
	}
	rows := make([][]byte, 0, 16)
	for {
		next, err := cursor.NextWithCancel(c.exec.Options.Cancel)
		if err != nil || !next {
			return rows, err
		}
		if err := contextCheckpoint(ctx); err != nil {
			return nil, err
		}
		if len(rows) == limits.MaxBatchDocuments {
			return nil, fmt.Errorf(
				"vibedb: INSERT SELECT has more than %d rows for table %q: %w",
				limits.MaxBatchDocuments, insert.Table, durable.ErrBatchTooLarge,
			)
		}
		var row []byte
		if len(plan.fields) > 0 {
			row = plan.appendRow(nil, cursor, limits.MaxDocumentBytes)
		} else {
			cell := cursor.Cell(0)
			if cell.Kind() != query.TypeJSON {
				return nil, &query.InsertSelectShapeError{
					Pos: insertSelectOutputPosition(insert), Columns: 1, Type: cell.Kind(), Row: len(rows),
				}
			}
			row = append(row, cell.Payload()...)
		}
		if err := budget.admit(int64(cap(row)) + 24); err != nil {
			return nil, err
		}
		rows = append(rows, row)
	}
}

// validateConflictAction checks an ON CONFLICT DO UPDATE clause and its
// arguments before any row is read. A statement without one passes.
func validateConflictAction(statement *query.DMLStatement, table string, meta *tableMeta, args []any) error {
	tree := statement.Tree().Insert
	action := tree.OnConflictUpdate
	if action == nil {
		return nil
	}
	if err := validateUpsertConflictAction(table, mutationTargetRelation(table, tree.Alias), meta, action); err != nil {
		return err
	}
	if err := validateColumnAssignmentBindings(action.Assignments, args); err != nil {
		return err
	}
	return statement.ValidateConflictUpdateExpressionBindings(args)
}
