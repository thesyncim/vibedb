package driver

import (
	"context"
	"time"

	"github.com/thesyncim/vibedb/query"
)

// statementClock is a connection's record of when its current transaction
// and statement began, which the SQL date/time value functions report (see
// query.Clock). database/sql has no client messages, so each top-level Exec
// or Query starts a statement and BeginTx starts a transaction. A protocol
// frontend that owns those boundaries itself, such as the PostgreSQL wire
// server, supplies the clock per statement with Session.SetClock instead.
type statementClock struct {
	// txn is when the open explicit transaction began, or zero.
	txn int64
	// depth counts nested statement executions (trigger bodies, procedure
	// statements): only the outermost one starts a statement, as only a
	// client command moves PostgreSQL's statement_timestamp().
	depth int32
	// external is set once a frontend supplies the clock.
	external bool
}

func (c *conn) inExplicitTransaction() bool {
	return c.tx != nil || (c.temps != nil && c.temps.inTx)
}

// beginTransactionClock records the start of an explicit transaction.
func (c *conn) beginTransactionClock() {
	if !c.clock.external {
		c.clock.txn = time.Now().UnixMicro()
	}
}

// enterStatement starts a top-level statement's clock, or joins the
// enclosing statement's. A context that carries a clock (query.ClockContext)
// supplies it; otherwise the connection stamps its own. Every call is paired
// with leaveStatement.
func (c *conn) enterStatement(ctx context.Context) {
	if c.clock.depth == 0 {
		if clock, ok := query.ContextClock(ctx); ok {
			c.exec.Options.Clock = clock
		} else if !c.clock.external {
			c.stampStatement()
		}
	}
	c.clock.depth++
}

// stampStatement reads the system clock for a statement of a connection
// that has no frontend clock.
func (c *conn) stampStatement() {
	now := time.Now().UnixMicro()
	txn := now
	if c.inExplicitTransaction() && c.clock.txn != 0 {
		txn = c.clock.txn
	} else {
		c.clock.txn = 0
	}
	c.exec.Options.Clock = query.Clock{Transaction: txn, Statement: now}
}

// transactionNow is the instant 'now' and 'today' name as date and time
// input: the transaction's start, as in PostgreSQL.
func (c *conn) transactionNow() time.Time {
	if at := c.exec.Options.Clock.Transaction; at != 0 {
		return time.UnixMicro(at)
	}
	return time.Now()
}

func (c *conn) leaveStatement() {
	if c.clock.depth--; c.clock.depth == 0 {
		c.sequences.Settle()
	}
}

// sqlClock is the current statement's clock, for executions that run on an
// Exec of their own.
func (c *conn) sqlClock() query.Clock { return c.exec.Options.Clock }

// adoptClock makes a connection that serves another process's statement
// (an RF3 shard read session) report that statement's clock. A zero clock
// leaves the connection stamping its own.
func (c *conn) adoptClock(clock query.Clock) {
	external := clock != (query.Clock{})
	c.clock.external = external
	if external || c.clock.depth == 0 {
		c.exec.Options.Clock = clock
	}
}

// SetClock supplies the transaction and statement start the SQL date/time
// value functions report for the statements that follow, until the next
// SetClock. A frontend that owns statement boundaries calls it before each
// statement, and the session then stops reading the system clock for
// statements and transactions itself. The zero Clock returns the session to
// stamping each statement and transaction on its own.
func (s *Session) SetClock(clock query.Clock) {
	if s == nil || s.conn == nil {
		return
	}
	s.conn.adoptClock(clock)
}

// ExprEnv is the session state that an expression evaluated on an Exec of
// its own reads, such as a column DEFAULT, an INSERT VALUES expression or
// an UPDATE assignment: sequence functions and the statement's clock.
type ExprEnv struct {
	Sequences query.SequenceProvider
	Settings  query.SessionSettingProvider
	Clock     query.Clock
	// Replay is [query.ExecOptions.Replay]: replicated apply sets it.
	Replay bool
}

// bind installs env on an Exec's options for one evaluation.
func (env ExprEnv) bind(o *query.ExecOptions) {
	o.Sequences = env.Sequences
	o.Settings = env.Settings
	o.Clock = env.Clock
	o.Replay = env.Replay
}

// exprEnv is the connection's environment for the current statement.
func (c *conn) exprEnv() ExprEnv {
	return ExprEnv{
		Sequences: &c.sequences,
		Settings:  c.exec.Options.Settings,
		Clock:     c.sqlClock(),
	}
}
