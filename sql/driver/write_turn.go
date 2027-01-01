package driver

import (
	"context"
	sqldriver "database/sql/driver"
	"errors"
	"fmt"
	"sync"
	"time"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson/x/byteview"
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

// writeTurnRows is the most rows of an INSERT that runs for another client.
const writeTurnRows = 16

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

	next   *writeTurn
	waiter *lockWaiter
	signal writeTurnSignal
}

func (t *writeTurn) set(
	c *conn, ctx context.Context, statement *query.DMLStatement, args []any, prepared *stmt,
) {
	t.conn = c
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
	// Install the private waiter before the queue can expose this turn.
	t.waiter = t.conn.db.mu.takeWaiter()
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
	t.notify(turnLead)
}

// runTurn runs t's statement under the exclusive lock, here or on the goroutine
// of another connection, and returns once its rows are durable. trigger reports
// a statement that has not run and needs a transaction.
func (d *database) runTurn(t *writeTurn) (res sqldriver.Result, trigger bool, err error) {
	defer func() {
		t.conn = nil
		t.ctx, t.statement, t.args, t.prepared, t.returning, t.cursor = nil, nil, nil, nil, nil, nil
		t.res, t.err, t.trigger, t.panicked = nil, nil, false, nil
	}()
	t.conn.warmRows(t)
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

// rowKeys tells which operands of a prepared statement are the keys of its rows.
type rowKeys struct {
	table  *durable.Table
	column int // of the key in an INSERT, or -1 if warmRows can't tell
}

// learnRowKeysLocked fills in s.rowKeys, which the next execution reads before
// it has the lock. The table may be another one by then, or closed.
func (s *stmt) learnRowKeysLocked(statement *query.DMLStatement, t *table) {
	s.rowKeys = rowKeys{t.collection, -1}
	if !s.serialMutationSafe || t.isColumnar() || len(t.primaries) > 1 {
		return
	}
	tree := statement.Tree()
	switch tree.Kind {
	case sqlast.KindInsert:
		for i, column := range tree.Insert.Columns {
			if column.IsPointer(t.meta.PrimaryKey) {
				s.rowKeys.column = i
			}
		}
	case sqlast.KindUpdate, sqlast.KindDelete:
		if s.pointCandidate && s.pointPath == t.rowKeyPath() {
			s.rowKeys.column = 0
		}
	}
}

// warmRows loads the leaves that t's rows belong to, before t waits for the
// lock. Loading one takes longer than the rest of a small statement, and the
// clients that wait can do it at the same time.
func (c *conn) warmRows(t *writeTurn) {
	if t.prepared == nil || t.prepared.rowKeys.table == nil || t.prepared.rowKeys.column < 0 {
		return
	}
	keys := t.prepared.rowKeys
	tree := t.statement.Tree()
	switch tree.Kind {
	case sqlast.KindInsert:
		if len(tree.Insert.Rows) > writeTurnRows {
			return
		}
		for i := range tree.Insert.Rows {
			row := &tree.Insert.Rows[i]
			if keys.column < len(row.Values) && (row.Exprs == nil || row.Exprs[keys.column] == nil) {
				c.warmRow(keys.table, &row.Values[keys.column], t.args)
			}
		}
	case sqlast.KindUpdate:
		c.warmWhere(keys.table, tree.Update.Filter.Where, t.args)
	case sqlast.KindDelete:
		c.warmWhere(keys.table, tree.Delete.Filter.Where, t.args)
	}
}

func (c *conn) warmWhere(table *durable.Table, where *sqlast.Expr, args []any) {
	if where != nil && where.Kind == sqlast.ExprCompare && where.RightPath == nil {
		c.warmRow(table, &where.Value, args)
	}
}

func (c *conn) warmRow(table *durable.Table, operand *sqlast.Operand, args []any) {
	const longest = 256
	var matchable bool
	var err error
	switch {
	case operand.Kind == sqlast.OperandNumber:
		c.warmKey, matchable, err = appendBoundedPrimaryNumber(c.warmKey[:0], byteview.Bytes(operand.Text), longest)
	case operand.Kind == sqlast.OperandParam && operand.Ordinal < len(args) && args[operand.Ordinal] != nil:
		if text, ok := args[operand.Ordinal].([]byte); ok {
			c.warmKey, matchable, err = appendBoundedPrimaryString(c.warmKey[:0], text, longest)
		} else {
			c.warmKey, matchable, err = appendBoundedPrimaryScalarKey(c.warmKey[:0], args[operand.Ordinal], longest)
		}
	}
	if matchable && err == nil {
		table.WarmKey(c.warmKey)
	}
}

// notify is the final access by the owner that popped a queued turn.
// The receive publishes both the signal and the statement result.
func (t *writeTurn) notify(signal writeTurnSignal) {
	t.signal = signal
	t.waiter.wake <- struct{}{}
}

// awaitTurn returns the waiter only after unlinking the turn or receiving
// its one notification. Cancellation cannot reclaim a turn already taken.
func (d *database) awaitTurn(t *writeTurn) (writeTurnSignal, error) {
	w := t.waiter
	defer func() {
		t.waiter = nil
		d.mu.releaseWaiter(w)
	}()
	poll := w.poll(t.ctx)
	done := t.ctx.Done()
	for {
		select {
		case <-w.wake:
			return t.signal, nil
		case <-done:
		case <-poll:
			w.timer.Reset(contextLockPoll)
		}
		if err := contextCancellationError(t.ctx); err != nil {
			if d.turns.leave(t) {
				return 0, err
			}
			<-w.wake
			return t.signal, nil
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
			turn.notify(turnRan)
			continue
		}
		turn.wait()
		if turn != t {
			turn.notify(turnDone)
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
	if !c.db.closed && (c.triggerTargetLocked(t.statement) || c.streamInsertTargetLocked(t.statement, t.prepared) || c.partitionedParentTargetLocked(t.statement) || c.rowLockConflictTargetLocked(t.statement)) {
		t.trigger = true
		return
	}
	t.res, t.err = c.changeTableLocked(t, &held)
	if errors.Is(t.err, errRetryWithRowLocks) {
		held = nil
		t.res, t.err, t.trigger = nil, nil, true
	}
}

func (c *conn) rowLockConflictTargetLocked(m *query.DMLStatement) bool {
	if m == nil || (m.Kind() != query.DMLUpdate && m.Kind() != query.DMLDelete) {
		return false
	}
	return c.db.rowLocks.hasActive()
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
	if t.prepared == nil || !t.prepared.serialMutationSafe || t.conn.db.rowLocks.hasActive() {
		return false
	}
	tree := t.statement.Tree()
	if tree.Kind == sqlast.KindInsert {
		return len(tree.Insert.Rows) <= writeTurnRows
	}
	table := t.conn.db.tables.get(t.statement.Table())
	if table == nil || table.meta.Partitioning != nil {
		return false
	}
	if t.prepared.pointCandidate && t.prepared.pointPath == table.rowKeyPath() {
		return true
	}
	if len(table.primaries) > 1 && len(table.meta.PrimaryKeys) > 1 && len(table.meta.PrimaryKeys) <= compositePKMaxCols {
		var where *sqlast.Expr
		switch tree.Kind {
		case sqlast.KindUpdate:
			if tree.Update != nil && tree.Update.Filter != nil {
				where = tree.Update.Filter.Where
			}
		case sqlast.KindDelete:
			if tree.Delete != nil && tree.Delete.Filter != nil {
				where = tree.Delete.Filter.Where
			}
		}
		_, _, ok := matchCompositePKPointPredicate(where, table.meta.PrimaryKeys)
		return ok
	}
	return false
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
	target, ok := d.tables.find(statement.Table())
	if !ok {
		return nil, fmt.Errorf("%w: %q", ErrTableNotFound, statement.Table())
	}
	if target.meta.Partitioning != nil {
		if target.meta.Partitioning.isParent() {
			if statement.Kind() != query.DMLInsert {
				return nil, errors.New("vibedb: internal error: partitioned UPDATE/DELETE must execute through transactional routing")
			}
			return nil, errors.New("vibedb: internal error: partitioned INSERT must execute through transactional routing")
		}
		if statement.Kind() == query.DMLInsert && target.meta.Partitioning.isChild() {
			if statement.Tree().Insert.Source != nil {
				var source *insertSelectPlan
				if t.prepared != nil {
					source = t.prepared.insertSource
				}
				return c.execAutocommitChildInsertSelectLocked(ctx, statement, t.args, target, source, t.returning, t.cursor)
			}
			if err := c.validateChildPartitionInsertLocked(statement.Tree().Insert, t.args, target); err != nil {
				return nil, err
			}
		}
	}
	if t.prepared != nil && t.prepared.rowKeys.table != target.collection {
		t.prepared.learnRowKeysLocked(statement, target)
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
