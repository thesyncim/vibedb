package driver

import (
	"context"
	sqldriver "database/sql/driver"
	"fmt"
	"sync"
	"time"

	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store/durable"
)

// Statements that change a few rows hold the database's lock for less time than
// the scheduler takes to wake the next one. So a statement that finds the lock
// taken does not wait for it: it leaves its work, a writeTurn, in a queue, and
// the statement at the head of the queue runs the turns behind its own while it
// has the lock. It then syncs the journal once for all of them and wakes each
// client with its result.

// writeTurnsFor bounds how long one statement keeps running the turns of
// others, whose results and its own wait until it stops.
const writeTurnsFor = 500 * time.Microsecond

// writeTurnPoll is how often a queued statement looks for a cancellation that
// has no channel. Its turn wakes it at once.
const writeTurnPoll = time.Millisecond

// writeTurn is one statement's work under the database's exclusive lock. Each
// connection has one, because it runs one statement at a time.
type writeTurn struct {
	conn      *conn
	ctx       context.Context
	statement *query.DMLStatement
	args      []any
	prepared  *stmt
	returning *query.Statement
	cursor    *query.Cursor

	res sqldriver.Result
	err error
	// trigger asks the owner to run the statement as a transaction, without
	// the lock.
	trigger  bool
	ack      durable.WriteAck
	panicked any

	next  *writeTurn
	wake  chan writeTurnSignal
	timer *time.Timer
}

func (t *writeTurn) set(
	c *conn, ctx context.Context, statement *query.DMLStatement, args []any, prepared *stmt,
) {
	if t.wake == nil {
		t.conn, t.wake = c, make(chan writeTurnSignal, 1)
	}
	t.ctx, t.statement, t.args, t.prepared = ctx, statement, args, prepared
}

type writeTurnSignal uint8

const (
	turnDone writeTurnSignal = iota // the turn ran, and its rows are durable
	turnRan                         // the turn ran; its owner waits for the sync
	turnLead                        // the owner is at the head of the queue
)

// writeTurns is the queue of statements that wait for the exclusive lock.
type writeTurns struct {
	mu         sync.Mutex
	head, tail *writeTurn
	led        bool // a statement is at the head and will take the lock
}

// join adds t to the queue, and reports whether it is the head.
func (q *writeTurns) join(t *writeTurn) (lead bool) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if !q.led {
		q.led = true
		return true
	}
	if q.tail == nil {
		q.head = t
	} else {
		q.tail.next = t
	}
	q.tail = t
	return false
}

// leave takes t out of the queue, and reports false when it is no longer there.
func (q *writeTurns) leave(t *writeTurn) bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	var before *writeTurn
	for at := q.head; at != nil; before, at = at, at.next {
		if at != t {
			continue
		}
		if before == nil {
			q.head = t.next
		} else {
			before.next = t.next
		}
		if q.tail == t {
			q.tail = before
		}
		t.next = nil
		return true
	}
	return false
}

// takeBrief removes the first turn if it is brief. The caller holds d.mu.
func (d *database) takeBrief() *writeTurn {
	q := &d.turns
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.head == nil || !q.head.briefLocked() {
		return nil
	}
	return q.pop()
}

func (q *writeTurns) pop() *writeTurn {
	t := q.head
	if q.head = t.next; q.head == nil {
		q.tail = nil
	}
	t.next = nil
	return t
}

// pass makes the first waiting statement the head of the queue.
func (q *writeTurns) pass() {
	q.mu.Lock()
	if q.head == nil {
		q.led = false
		q.mu.Unlock()
		return
	}
	t := q.pop()
	q.mu.Unlock()
	t.wake <- turnLead
}

// runTurn runs t's statement under the exclusive lock, here or on the goroutine
// of another connection, and returns once its rows are durable. trigger reports
// a statement that has not run and needs a transaction.
func (d *database) runTurn(t *writeTurn) (res sqldriver.Result, trigger bool, err error) {
	defer func() {
		t.ctx, t.statement, t.args, t.prepared, t.returning, t.cursor = nil, nil, nil, nil, nil, nil
		t.res, t.err, t.trigger, t.panicked = nil, nil, false, nil
	}()
	signal := turnLead
	if !d.turns.join(t) {
		if signal, err = d.awaitTurn(t); err != nil {
			return nil, false, err
		}
	}
	if signal == turnLead {
		if err := lockWriterContext(t.ctx, &d.mu); err != nil {
			d.turns.pass()
			return nil, false, err
		}
		d.leadTurns(t)
	}
	if signal == turnRan {
		t.wait()
	}
	if t.panicked != nil {
		panic(t.panicked)
	}
	return t.res, t.trigger, t.err
}

// awaitTurn waits until t ran or is at the head of the queue.
func (d *database) awaitTurn(t *writeTurn) (writeTurnSignal, error) {
	if !contextCanCancel(t.ctx) {
		return <-t.wake, nil
	}
	if t.timer == nil {
		t.timer = time.NewTimer(writeTurnPoll)
	} else {
		t.timer.Reset(writeTurnPoll)
	}
	defer t.timer.Stop()
	done := t.ctx.Done()
	for {
		select {
		case signal := <-t.wake:
			return signal, nil
		case <-done:
			done = nil
		case <-t.timer.C:
			t.timer.Reset(writeTurnPoll)
		}
		if err := contextCancellationError(t.ctx); err != nil && d.turns.leave(t) {
			return 0, err
		}
	}
}

// leadTurns runs t and the turns behind it, gives up the lock, and syncs once
// for all of them.
func (d *database) leadTurns(t *writeTurn) {
	ran, last := t, t
	t.run()
	if t.briefLocked() {
		for start := time.Now(); time.Since(start) < writeTurnsFor; {
			next := d.takeBrief()
			if next == nil {
				break
			}
			next.run()
			last.next, last = next, next
		}
	}
	d.mu.Unlock()
	d.turns.pass()
	for ran != nil {
		turn := ran
		ran, turn.next = turn.next, nil
		if turn != t && !turn.ack.SameTable(t.ack) {
			turn.wake <- turnRan
			continue
		}
		turn.wait()
		if turn != t {
			turn.wake <- turnDone
		}
	}
}

// run executes the turn. The caller holds the exclusive lock.
func (t *writeTurn) run() {
	var held *table
	defer func() {
		t.panicked = recover()
		if held != nil {
			t.ack = held.collection.TakeAck()
		}
	}()
	c := t.conn
	if !c.db.closed && (c.triggerTargetLocked(t.statement) || c.streamInsertTargetLocked(t.statement, t.prepared)) {
		t.trigger = true
		return
	}
	t.res, t.err = c.changeTableLocked(t, &held)
}

// wait returns once the turn's rows, and those it read, are durable.
func (t *writeTurn) wait() {
	if err := t.ack.Wait(); err != nil && t.err == nil {
		t.res, t.err = nil, err
	}
	t.ack = durable.WriteAck{}
}

// briefLocked reports whether the statement changes a few rows that it names,
// so that running it for its client delays the others in the queue little.
func (t *writeTurn) briefLocked() bool {
	const rows = 16
	if t.prepared == nil || !t.prepared.serialMutationSafe {
		return false
	}
	tree := t.statement.Tree()
	if tree.Kind == sqlast.KindInsert {
		return len(tree.Insert.Rows) <= rows
	}
	table := t.conn.db.tables[t.statement.Table()]
	return table != nil && t.prepared.pointCandidate && t.prepared.pointPath == table.rowKeyPath()
}

// changeTableLocked runs an INSERT, UPDATE or DELETE. It sets held to the table
// if the changes are not durable yet.
func (c *conn) changeTableLocked(t *writeTurn, held **table) (sqldriver.Result, error) {
	d, ctx, statement := c.db, t.ctx, t.statement
	if d.closed {
		return nil, sqldriver.ErrBadConn
	}
	if err := contextCheckpoint(ctx); err != nil {
		return nil, err
	}
	if err := d.settleCatalogLocked(); err != nil {
		return nil, err
	}
	if t.prepared != nil {
		if err := t.prepared.validateViewDependenciesLocked(); err != nil {
			return nil, err
		}
	}
	if err := d.validateViewTableTargetLocked(statement.Tree()); err != nil {
		return nil, err
	}
	target, ok := d.tables[statement.Table()]
	if !ok {
		return nil, fmt.Errorf("%w: %q", ErrTableNotFound, statement.Table())
	}
	if d.holdWritesLocked(statement.Table(), target) {
		*held = target
	}
	if statement.Kind() != query.DMLInsert {
		return c.changeRowsLocked(ctx, statement, t.args, target, t.returning, t.cursor)
	}
	var source *insertSelectPlan
	if t.prepared != nil {
		source = t.prepared.insertSource
	}
	return c.insertLocked(ctx, statement, t.args, target, source, t.returning, t.cursor)
}
