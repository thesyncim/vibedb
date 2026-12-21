package pgwire

import (
	"time"

	"github.com/thesyncim/vibedb/query"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

// The SQL clock follows PostgreSQL's two timestamps. statement_timestamp()
// is when the current client message arrived: a simple Query, or the
// Execute of the extended protocol (Parse and Bind stamp too, but only an
// Execute runs a statement). now() and the other transaction-stable value
// functions report when the transaction began: the arrival of the message
// that started it. Outside a transaction block that is the first message
// since the last Sync or Query, because PostgreSQL's implicit transaction
// starts there (a Parse sent well before its Execute starts the
// transaction); BEGIN keeps that start for the whole block.
//
// Every backend operation runs with s.baseContext, which is s.clockCtx, so
// each statement reads the clock in effect when it starts without an
// allocation. A pipelined write captures it in its job instead.
type sessionClock struct {
	// message is the arrival of the current client message.
	message int64
	// implicit is the start of the implicit transaction, or zero before the
	// first message after a Sync, a Query or the end of a block.
	implicit int64
	// block is the start of the open transaction block, or zero.
	block int64
}

// stampMessage records a Query, Parse, Bind or Execute arriving.
func (s *session) stampMessage() {
	now := time.Now().UnixMicro()
	s.clock.message = now
	if s.clock.implicit == 0 {
		s.clock.implicit = now
	}
	s.refreshClock()
}

// endImplicitTransaction marks the end of a Query or a Sync batch: the next
// message starts a new transaction.
func (s *session) endImplicitTransaction() {
	s.clock.implicit = 0
}

// beginBlockClock records that BEGIN opened a transaction block, which
// keeps the start of the transaction it was part of.
func (s *session) beginBlockClock() {
	s.clock.block = s.clock.implicit
	if s.clock.block == 0 {
		s.clock.block = s.clock.message
	}
	s.refreshClock()
}

// endBlockClock records that COMMIT or ROLLBACK ran: once the transaction
// has ended, a statement after it starts a new one. A COMMIT that failed and
// left the transaction open keeps its start.
func (s *session) endBlockClock() {
	if s.sql != nil && s.sql.State() != sqldriver.SessionIdle {
		return
	}
	s.clock.block = 0
	s.clock.implicit = 0
	s.refreshClock()
}

// refreshClock publishes the clock the next statement reads.
func (s *session) refreshClock() {
	if s.clock.block != 0 && (s.sql == nil || s.sql.State() == sqldriver.SessionIdle) {
		// The block ended without COMMIT or ROLLBACK reaching this session
		// (the backend closed it).
		s.clock.block = 0
	}
	txn := s.clock.block
	if txn == 0 {
		txn = s.clock.implicit
	}
	if txn == 0 {
		txn = s.clock.message
	}
	s.clockCtx.Clock = query.Clock{Transaction: txn, Statement: s.clock.message}
}
