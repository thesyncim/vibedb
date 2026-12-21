package gateway

import (
	"context"
	"time"

	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/sql/driver"
)

// sqlClockFrom returns the clock of the statement ctx serves: the instants
// now(), statement_timestamp() and the other SQL date/time value functions
// report, wherever the gateway or a shard evaluates them for the statement.
// A statement context carries it under query.ClockContextKey. It is zero
// outside a statement.
func sqlClockFrom(ctx context.Context) query.Clock {
	clock, _ := query.ContextClock(ctx)
	return clock
}

// sessionClock is a session's record of when its transaction and statement
// began. The PostgreSQL wire server owns statement boundaries and passes
// each statement's clock in its context; a native SQLSession has no client
// messages, so each statement and each BEGIN reads the system clock, as an
// embedded database/sql connection does.
type sessionClock struct {
	current query.Clock
	txn     int64
}

// beginTransactionClock records an explicit transaction's start.
func (s *postgresSession) beginTransactionClock() {
	s.clock.txn = time.Now().UnixMicro()
}

// stampStatementClock fixes the clock of the statement that is starting,
// from the frontend's context when it carries one, and hands it to the
// session's temporary-table session.
func (s *postgresSession) stampStatementClock(parent context.Context) query.Clock {
	if clock, ok := query.ContextClock(parent); ok {
		s.clock.current = clock
	} else {
		now := time.Now().UnixMicro()
		txn := now
		if s.state != driver.SessionIdle && s.clock.txn != 0 {
			txn = s.clock.txn
		} else {
			s.clock.txn = 0
		}
		s.clock.current = query.Clock{Transaction: txn, Statement: now}
	}
	if s.tempSession != nil {
		s.tempSession.SetClock(s.clock.current)
	}
	return s.clock.current
}

// statementSequencesKey is the context key under which a statement context
// carries its session's sequence provider.
type statementSequencesKey struct{}

// sqlExprEnv is the evaluation environment of the statement ctx serves: its
// clock and, when the statement runs in a PostgreSQL session, that session's
// sequences. Outside a session it returns fallback as the sequence provider.
func sqlExprEnv(ctx context.Context, fallback query.SequenceProvider) driver.ExprEnv {
	env := driver.ExprEnv{Sequences: fallback, Clock: sqlClockFrom(ctx)}
	if ctx != nil {
		if sequences, ok := ctx.Value(statementSequencesKey{}).(query.SequenceProvider); ok && sequences != nil {
			env.Sequences = sequences
		}
	}
	return env
}
