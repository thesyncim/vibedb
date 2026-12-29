package pgwire

import (
	"time"

	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

const transactionTimeoutMessage = "terminating connection due to transaction timeout"

// armTransactionDeadline starts the transaction_timeout clock when a command
// opens a transaction and returns the bound for the command's timer: the
// sooner of statement_timeout and the transaction deadline, and whether the
// deadline is the bound. PostgreSQL applies transaction_timeout to an
// explicit block and to the implicit transaction of a single statement
// alike, so the clock starts with the first command outside an open block.
func (s *session) armTransactionDeadline(statement time.Duration) (time.Duration, bool) {
	now := time.Now()
	if s.txDeadline.IsZero() {
		s.txDeadline = now.Add(s.transactionTimeout)
	}
	remaining := s.txDeadline.Sub(now)
	if remaining <= 0 {
		remaining = time.Nanosecond
	}
	if statement > 0 && statement <= remaining {
		return statement, false
	}
	return remaining, true
}

// transactionIdleWait bounds an idle wait inside a transaction block by the
// transaction deadline.
func (s *session) transactionIdleWait(wait time.Duration, kind waitKind) (time.Duration, waitKind) {
	remaining := time.Until(s.txDeadline)
	if remaining <= 0 {
		remaining = time.Nanosecond
	}
	if wait == 0 || remaining < wait {
		return remaining, waitTransaction
	}
	return wait, kind
}

func (s *session) wasTransactionTimeout() bool {
	s.cancelMu.Lock()
	timedOut := s.txTimedOut
	s.cancelMu.Unlock()
	return timedOut
}

// transactionTimeoutError is the FATAL a command reports when the
// transaction deadline cancelled it. The message loop closes the session
// after the command, without sending the FATAL twice.
func (s *session) transactionTimeoutError() *pgError {
	s.txTimeoutReported = true
	return fatal(sqlstateTransactionTimeout, transactionTimeoutMessage)
}

// endTimedOutTransaction rolls back the transaction whose deadline passed and
// terminates the session, as PostgreSQL does for transaction_timeout.
func (s *session) endTimedOutTransaction() error {
	if s.sql != nil && s.sql.State() != sqldriver.SessionIdle {
		s.closeRuntimePortals()
		s.rollbackHoldCursors()
		_ = s.sql.Rollback(s.operationContext())
		s.restoreTxParams(true)
		s.discardTxNotifications()
	}
	e := fatal(sqlstateTransactionTimeout, transactionTimeoutMessage)
	if s.txTimeoutReported {
		_ = s.flush()
		return e
	}
	return s.die(e)
}
