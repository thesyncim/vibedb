package stmt

import (
	"context"

	"github.com/thesyncim/vibedb/internal/tableaccess"
	ast "github.com/thesyncim/vibedb/sql"
)

// TriggerEngine runs the trigger bodies of a table M. slot numbers the event
// within the statement, so an engine can keep each event's OLD and NEW rows
// apart. Implementations are long-lived pointers: passing one never
// allocates.
type TriggerEngine[M any] interface {
	// FireStatement runs the statement triggers of event, in name order.
	// The BEFORE call also starts the event's transition rows, and the AFTER
	// call ends them.
	FireStatement(ctx context.Context, table *M, slot int, event ast.TriggerEvent, after bool) error
	// FireRow adds one written row to the event's transition rows and runs
	// its AFTER ROW triggers, in name order. doc is nil for a DELETE and old
	// for an INSERT.
	FireRow(ctx context.Context, table *M, slot int, event ast.TriggerEvent, doc, old []byte) error
}

// Triggers orders the triggers of one write statement on one table, as
// PostgreSQL does: BEFORE STATEMENT of every event the statement can perform,
// in INSERT, UPDATE, DELETE order; AFTER ROW of the event that wrote each row,
// in the order the rows were written; AFTER STATEMENT in the reverse order.
// Statement triggers fire once per event even when no row matches. An upsert
// performs INSERT and UPDATE; MERGE performs every action its WHEN clauses
// name.
//
// Before runs ahead of the statement's first read. The rest is an After step:
// a Reader of the statement's Log, behind foreign keys and ahead of RETURNING.
// The zero value has no work.
type Triggers[M any] struct {
	Table  *M
	Engine TriggerEngine[M]
	events [3]ast.TriggerEvent
	// statement marks the events with statement triggers.
	statement [3]bool
	// moved marks the events whose AFTER STATEMENT triggers a cascade runs.
	moved [3]bool
	n     int
}

// Add names the next event the statement can perform, and whether the table
// has statement triggers for it.
func (t *Triggers[M]) Add(event ast.TriggerEvent, statement bool) {
	t.events[t.n], t.statement[t.n], t.moved[t.n] = event, statement, false
	t.n++
}

// Event returns the event in slot i.
func (t *Triggers[M]) Event(i int) ast.TriggerEvent { return t.events[i] }

// Take hands the AFTER STATEMENT triggers of event to a cascade that performs
// the event on the statement's own table: the actions belong to the
// statement, so those triggers run once, behind the last action. It returns
// the event's slot, and false when the statement does not perform the event.
func (t *Triggers[M]) Take(event ast.TriggerEvent) (slot int, ok bool) {
	for i := range t.n {
		if t.events[i] == event {
			t.moved[i] = true
			return i, true
		}
	}
	return 0, false
}

func (t *Triggers[M]) slot(event ast.TriggerEvent) int {
	i := 0
	for i < t.n-1 && t.events[i] != event {
		i++
	}
	return i
}

// Before runs the BEFORE STATEMENT triggers.
func (t *Triggers[M]) Before(ctx context.Context) error {
	for i := range t.n {
		if !t.statement[i] {
			continue
		}
		if err := t.Engine.FireStatement(ctx, t.Table, i, t.events[i], false); err != nil {
			return err
		}
	}
	return nil
}

// Row runs the AFTER ROW triggers of a row that event wrote.
func (t *Triggers[M]) Row(ctx context.Context, event ast.TriggerEvent, doc, old []byte) error {
	return t.Engine.FireRow(ctx, t.Table, t.slot(event), event, doc, old)
}

// Changed runs the AFTER ROW triggers of a batch.
func (t *Triggers[M]) Changed(ctx context.Context, c *tableaccess.Changes) error {
	for i := range c.Len() {
		var doc, old []byte
		event := ast.TriggerInsert
		switch c.Kind(i) {
		case tableaccess.Insert:
			_, doc = c.New(i)
		case tableaccess.Update:
			event = ast.TriggerUpdate
			_, doc = c.New(i)
			_, old = c.Old(i)
		case tableaccess.Delete:
			event = ast.TriggerDelete
			_, old = c.Old(i)
		}
		if err := t.Row(ctx, event, doc, old); err != nil {
			return err
		}
	}
	return nil
}

// Done runs the AFTER STATEMENT triggers.
func (t *Triggers[M]) Done(ctx context.Context) error {
	for i := t.n - 1; i >= 0; i-- {
		if !t.statement[i] || t.moved[i] {
			continue
		}
		if err := t.Engine.FireStatement(ctx, t.Table, i, t.events[i], true); err != nil {
			return err
		}
	}
	return nil
}

// RowStream is an INSERT a transition trigger feeds one row at a time. It is
// one statement: its BEFORE STATEMENT triggers run before the first row, or
// at the end when there is none, and its AFTER STATEMENT triggers at the end.
type RowStream[M any] struct {
	Triggers[M]
	started bool
}

// Start begins the statement unless a row already has.
func (r *RowStream[M]) Start(ctx context.Context) error {
	if r.started {
		return nil
	}
	if err := r.Before(ctx); err != nil {
		return err
	}
	r.started = true
	return nil
}

// End finishes the statement and makes the stream ready for the next one.
func (r *RowStream[M]) End(ctx context.Context) error {
	if err := r.Start(ctx); err != nil {
		return err
	}
	r.started = false
	return r.Done(ctx)
}

// maxTriggerDepth is how deep triggers may fire each other. PostgreSQL 16
// stops a table whose trigger inserts into it again at 664 levels, with the
// default max_stack_depth.
const maxTriggerDepth = 664

var (
	// ErrTriggerDepth reports triggers that fire each other without end.
	ErrTriggerDepth error = &triggerError{"54001", "trigger nesting depth exceeded"}
	// ErrTriggerShape reports a trigger action the engine cannot run.
	ErrTriggerShape error = &triggerError{"0A000", "trigger actions require a plain INSERT, UPDATE or DELETE"}
)

type triggerError struct{ state, message string }

func (e *triggerError) Error() string    { return e.message }
func (e *triggerError) SQLState() string { return e.state }

// EnterTrigger counts one more level of nested triggers in *depth. After it
// succeeds the caller counts the level down when the trigger returns.
func EnterTrigger(depth *int) error {
	if *depth >= maxTriggerDepth {
		return ErrTriggerDepth
	}
	*depth++
	return nil
}
