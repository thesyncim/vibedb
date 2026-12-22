package driver

import (
	"context"
	sqldriver "database/sql/driver"
	"errors"
	"fmt"

	sqlstmt "github.com/thesyncim/vibedb/internal/stmt"
	"github.com/thesyncim/vibedb/query"
	ast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store/durable"
)

// AFTER fires after publication to the transaction overlay. A single
// statement-local arena retains OLD and DELETE RETURNING across that change.
// A statement that performs two events, INSERT ... ON CONFLICT DO UPDATE,
// also records which event wrote each row; an inserted row has no OLD image.
type txTriggerImages struct {
	data   []byte
	ends   []int
	events []ast.TriggerEvent
}

func (p *txTriggerImages) add(row []byte, limit int) error {
	if len(row) > limit-len(p.data) {
		return fmt.Errorf("%w: trigger OLD rows exceed %d bytes: %w", ErrTransactionTooLarge, limit, durable.ErrBatchTooLarge)
	}
	p.data = append(p.data, row...)
	p.ends = append(p.ends, len(p.data))
	return nil
}

// addEvent records the row written at the next staged position with the
// event that wrote it. old is nil for an inserted row.
func (p *txTriggerImages) addEvent(old []byte, event ast.TriggerEvent, limit int) error {
	if err := p.add(old, limit); err != nil {
		return err
	}
	p.events = append(p.events, event)
	return nil
}

func (p *txTriggerImages) get(i int) []byte {
	if len(p.ends) == 0 {
		return nil
	}
	start := 0
	if i > 0 {
		start = p.ends[i-1]
	}
	if start == p.ends[i] {
		return nil
	}
	return p.data[start:p.ends[i]:p.ends[i]]
}

// event reports the event that wrote staged row i.
func (p *txTriggerImages) event(i int, statement ast.TriggerEvent) ast.TriggerEvent {
	if i < len(p.events) {
		return p.events[i]
	}
	return statement
}

// dmlTriggers is one statement's trigger work, shared by every row selector:
// key and join-selected UPDATE and DELETE, INSERT from VALUES or a query,
// INSERT ... ON CONFLICT DO UPDATE and MERGE. sqlstmt.Triggers decides the
// order; the statement's trigger plan runs the bodies.
type dmlTriggers struct {
	sqlstmt.Triggers[tableMeta]
	owner *stmt
	meta  *tableMeta

	beforeStatement, afterStatement, afterRows bool
}

func newDMLTriggers(owner *stmt, meta *tableMeta, event ast.TriggerEvent, upsert bool) dmlTriggers {
	if upsert {
		return newEventTriggers(owner, meta, event, ast.TriggerUpdate)
	}
	return newEventTriggers(owner, meta, event)
}

// newEventTriggers selects the trigger work of a statement that performs
// events, in INSERT, UPDATE, DELETE order.
func newEventTriggers(owner *stmt, meta *tableMeta, events ...ast.TriggerEvent) dmlTriggers {
	d := dmlTriggers{owner: owner, meta: meta}
	d.Table = meta
	// The parent's transition program starts and ends the statement triggers
	// of a nested transition insert.
	nested := owner.transitionChild != nil
	for _, e := range events {
		statement := false
		for i := range meta.Triggers {
			tr := &meta.Triggers[i]
			if !tr.matchesEvent(e) {
				continue
			}
			if tr.Statement && !nested {
				statement = true
				// Transition rows open with the BEFORE triggers.
				d.beforeStatement = d.beforeStatement || !tr.After || tr.Transition
				d.afterStatement = d.afterStatement || tr.After
			}
			d.afterRows = d.afterRows || tr.Transition || tr.After && !tr.Statement
		}
		d.Add(e, statement)
	}
	// A table with only BEFORE ROW triggers needs no plan.
	if d.beforeStatement || d.afterStatement || d.afterRows {
		d.Engine = owner.localTriggers()
	}
	return d
}

// fireBefore runs the BEFORE statement triggers and opens each event's
// transition rows.
func (d *dmlTriggers) fireBefore(ctx context.Context) error {
	if !d.beforeStatement {
		return nil
	}
	return d.Before(ctx)
}

// fireRow runs the AFTER row triggers of the event that wrote one row.
func (d *dmlTriggers) fireRow(ctx context.Context, doc, old []byte, event ast.TriggerEvent) error {
	if !d.afterRows {
		return nil
	}
	return d.Row(ctx, event, doc, old)
}

// fireAfter runs the AFTER statement triggers, the last event first.
func (d *dmlTriggers) fireAfter(ctx context.Context) error {
	if !d.afterStatement {
		return nil
	}
	return d.Done(ctx)
}

// detachStagedDocuments moves staged rows out of connection scratch into one
// statement-owned arena. A nested trigger statement may reuse that scratch
// while the outer statement still fires AFTER actions and builds RETURNING.
func detachStagedDocuments(staged []stagedTxMutation) {
	n := 0
	for i := range staged {
		n += len(staged[i].document)
	}
	arena := make([]byte, 0, n)
	for i := range staged {
		start := len(arena)
		arena = append(arena, staged[i].document...)
		staged[i].document = arena[start:len(arena):len(arena)]
	}
}

// txStatementTriggers selects the trigger work of a transactional DML
// statement on its target, or reports that it has none.
func txStatementTriggers(owner *stmt, state *txTable, event ast.TriggerEvent, upsert bool) (dmlTriggers, bool) {
	if state.incarnation == nil {
		return dmlTriggers{}, false
	}
	meta := state.incarnation.meta
	if !hasTriggerActions(meta) || event == ast.TriggerDelete && !hasDeleteTriggers(meta) {
		return dmlTriggers{}, false
	}
	return newDMLTriggers(owner, meta, event, upsert), true
}

// execTriggeredTempDependentMutation applies a join-selected UPDATE or DELETE
// of a table with triggers whose filter reads a temporary table. It runs as
// one statement, so statement triggers fire once and every row's triggers see
// the statement's undo boundary; the filter reads the temporary tables beside
// the transaction view.
func (c *conn) execTriggeredTempDependentMutation(
	ctx context.Context,
	s *stmt,
	args []any,
	returning *query.Statement,
	returned *query.Cursor,
	filter *ast.SelectStmt,
) (sqldriver.Result, error) {
	jf := s.mutation.JoinFilter()
	rows := func() (query.Cursor, error) {
		deps := selectExecutablePhysicalDependencies(filter)
		tables, err := c.snapshotTables(ctx, deps, "")
		if err != nil {
			return query.Cursor{}, err
		}
		driving := jf.Table()
		if driving == "" && len(deps) > 0 {
			driving = deps[0].name
		}
		return jf.RunInto(&c.exec, query.FromNamedSnapshots(tables, driving), args)
	}
	if c.tx != nil {
		return c.tx.execMutationOver(ctx, s.mutation, args, returning, returned, s, rows)
	}
	tx, err := c.BeginTx(ctx, sqldriver.TxOptions{})
	if err != nil {
		return nil, err
	}
	res, err := c.tx.execMutationOver(ctx, s.mutation, args, returning, returned, s, rows)
	if err != nil {
		return nil, errors.Join(err, tx.Rollback())
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	return res, nil
}

// durableDependencies drops the connection's temporary tables from deps.
// Without one it returns deps itself.
func (c *conn) durableDependencies(deps []physicalDependency) []physicalDependency {
	if c.temps == nil || len(c.temps.tables) == 0 {
		return deps
	}
	i := 0
	for i < len(deps) && c.lookupTempTable(deps[i].name) == nil {
		i++
	}
	if i == len(deps) {
		return deps
	}
	durable := make([]physicalDependency, 0, len(deps))
	for _, dep := range deps {
		if c.lookupTempTable(dep.name) == nil {
			durable = append(durable, dep)
		}
	}
	return durable
}

// fireStatementTriggersAlone fires the statement triggers of a write that
// selected no rows on a durable table: PostgreSQL fires them for every
// statement. It runs in the open transaction or in its own.
func (c *conn) fireStatementTriggersAlone(ctx context.Context, s *stmt, table string, event ast.TriggerEvent) (err error) {
	if err := rlockContext(ctx, &c.db.mu); err != nil {
		return err
	}
	var meta *tableMeta
	if t := c.db.tables[table]; t != nil {
		meta = t.meta
	}
	c.db.mu.RUnlock()
	if !hasStatementTriggers(meta, event) {
		return nil
	}
	if c.tx == nil {
		tx, err := c.BeginTx(ctx, sqldriver.TxOptions{})
		if err != nil {
			return err
		}
		if err := c.fireStatementTriggersAlone(ctx, s, table, event); err != nil {
			return errors.Join(err, tx.Rollback())
		}
		return tx.Commit()
	}
	triggers := newDMLTriggers(s, meta, event, false)
	if c.triggerDepth == 0 {
		if err := c.tx.savepoint(triggerMark); err != nil {
			return err
		}
		defer func() { err = finishTriggerMark(c.tx, err) }()
	}
	if err := triggers.fireBefore(ctx); err != nil {
		return err
	}
	return triggers.fireAfter(ctx)
}
