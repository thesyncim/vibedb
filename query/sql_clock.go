package query

import (
	"context"
	"errors"
	"fmt"
	"time"
)

// Clock is the time the SQL date/time value functions report for one
// execution, in microseconds since the Unix epoch (UTC). PostgreSQL fixes
// two instants and reads the system clock for a third:
//
//   - Transaction is the start of the current transaction: now(),
//     transaction_timestamp(), CURRENT_TIMESTAMP, CURRENT_DATE,
//     CURRENT_TIME, LOCALTIMESTAMP and LOCALTIME return it for every
//     statement of the transaction.
//   - Statement is when the current client command arrived:
//     statement_timestamp() returns it. For a statement that starts its own
//     transaction the two are equal.
//   - clock_timestamp() reads the system clock at each call, unless
//     Submitted fixes what it returns. A replicated entry carries Submitted
//     so that every replica that applies it reads one instant.
//
// A session owns its Clock and passes it in [ExecOptions.Clock] for each
// statement, so every execution that serves the statement — subqueries,
// defaults, triggers, and the remote shards of a distributed plan — reports
// the same instants. A zero field means unset: the execution pins the
// current time once at entry, which is the right answer for a standalone
// statement outside any session.
type Clock struct {
	Transaction int64
	Statement   int64
	Submitted   int64
}

// ErrNotReplayable reports an expression that reads local state (a clock,
// randomness, a sequence) under [ExecOptions.Replay]. The result would
// differ between the replicas that evaluate it.
var ErrNotReplayable = errors.New("query: expression depends on local state during replicated apply")

// replayError refuses, under Replay, a function whose result the execution's
// clock does not determine.
func (r *statementScalar) replayError(name string) error {
	set := true
	switch name {
	case "now", "transaction_timestamp", "current_timestamp", "localtimestamp",
		"current_time", "localtime", "current_date":
		set = r.clock.Transaction != 0
	case "statement_timestamp":
		set = r.clock.Statement != 0
	case "clock_timestamp":
		set = r.clock.Submitted != 0
	case "gen_random_uuid", "nextval", "currval", "lastval", "setval":
		set = false
	}
	if set {
		return nil
	}
	return fmt.Errorf("%w: %s()", ErrNotReplayable, name)
}

// ClockNow returns a Clock whose transaction and statement both start now.
func ClockNow() Clock {
	now := time.Now().UnixMicro()
	return Clock{Transaction: now, Statement: now}
}

// resolved fills unset fields: an unset statement time is now, and an unset
// transaction time is the statement's.
func (c Clock) resolved() Clock {
	if c.Statement == 0 {
		c.Statement = time.Now().UnixMicro()
	}
	if c.Transaction == 0 {
		c.Transaction = c.Statement
	}
	return c
}

func (c Clock) pinned() bool { return c.Statement != 0 && c.Transaction != 0 }

// pinExecClock resolves e's Clock for one top-level execution and returns
// the value to restore afterwards, so a caller-owned Exec that is reused
// for later statements never keeps a stale instant.
func pinExecClock(e *Exec) (restore Clock, pinned bool) {
	if e.Options.Replay || e.Options.Clock.pinned() {
		return Clock{}, false
	}
	restore = e.Options.Clock
	e.Options.Clock = restore.resolved()
	return restore, true
}

func microsTime(us int64) time.Time { return time.UnixMicro(us).UTC() }

// ClockContextKey is the context key under which a context carries the
// Clock of the statement it serves, as a *Clock. A protocol frontend that
// owns statement boundaries puts the clock in the context it executes each
// statement with; [ClockContext] does so without allocating.
type ClockContextKey struct{}

// ContextClock returns the statement clock ctx carries, if any.
func ContextClock(ctx context.Context) (Clock, bool) {
	if ctx == nil {
		return Clock{}, false
	}
	if c, ok := ctx.Value(ClockContextKey{}).(*Clock); ok && c != nil && c.pinned() {
		return *c, true
	}
	return Clock{}, false
}

// ClockContext is a reusable context that carries Clock under
// [ClockContextKey] and defers everything else to Context. The owner updates
// Clock between statements; a statement must not outlive the value it was
// started with.
type ClockContext struct {
	context.Context
	Clock Clock
}

// Value implements context.Context.
func (c *ClockContext) Value(key any) any {
	if key == (ClockContextKey{}) {
		return &c.Clock
	}
	return c.Context.Value(key)
}
