package driver

import (
	"context"
	sqldriver "database/sql/driver"
	"errors"

	sqlstmt "github.com/thesyncim/vibedb/internal/stmt"
	"github.com/thesyncim/vibedb/query"
	ast "github.com/thesyncim/vibedb/sql"
)

// AFTER fires after publication to the transaction overlay. A single
// statement-local arena retains OLD and DELETE RETURNING across that change.
type txTriggerImages struct {
	data []byte
	ends []int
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

// dmlTriggers is one statement's trigger work, shared by every row selector:
// key and join-selected UPDATE and DELETE, INSERT from VALUES or a query,
// INSERT ... ON CONFLICT DO UPDATE and MERGE. sqlstmt.Triggers decides the
// order; the statement's trigger plan runs the bodies.
type dmlTriggers struct {
	sqlstmt.Triggers[tableMeta]
	owner *stmt
	meta  *tableMeta

	beforeStatement, afterStatement, afterRows, beforeDynamic bool
}

func (owner *stmt) dmlTriggers(meta *tableMeta, event ast.TriggerEvent, upsert bool) dmlTriggers {
	if upsert {
		return owner.eventTriggers(meta, event, ast.TriggerUpdate)
	}
	return owner.eventTriggers(meta, event)
}

// eventTriggers selects the trigger work of a statement that performs
// events, in INSERT, UPDATE, DELETE order.
func (owner *stmt) eventTriggers(meta *tableMeta, events ...ast.TriggerEvent) dmlTriggers {
	d := dmlTriggers{owner: owner, meta: meta}
	d.Table = meta
	// The parent's transition program starts and ends the statement triggers
	// of a nested transition insert.
	nested := owner.transitionChild != nil
	checks := meta.compiledConstraintsFor().checks
	for _, e := range events {
		statement := false
		for i := range meta.Triggers {
			tr := &meta.Triggers[i]
			if !tr.matchesEvent(e) {
				continue
			}
			if !tr.After && !tr.Statement && checks[i].action != nil && checks[i].action.fn.VM != nil && checks[i].action.fn.VM.HasDynamic {
				d.beforeDynamic = true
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
	// A table with only static BEFORE ROW triggers needs no plan.
	if d.beforeStatement || d.afterStatement || d.afterRows || d.beforeDynamic {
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
	if c.temps == nil || c.temps.tables.len() == 0 {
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
