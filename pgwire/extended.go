package pgwire

import (
	"fmt"
	"strings"
	"time"

	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

// The extended query protocol: Parse, Bind, Describe, Execute, Close, Flush,
// Sync.
//
// This is what real client libraries use. The SQL database maps Parse, Bind,
// and Execute onto the shared typed SQL runtime, including DDL, DML, SELECT,
// transaction state, and scalar-versus-document parameter roles. Named
// statements retain one parsed plan instead of reparsing at Execute.
//
// # The error state
//
// The protocol's rule is that after an error the backend discards every message
// up to and including the next Sync, and answers that Sync with ReadyForQuery.
// Failing to implement it is not a cosmetic bug: a client that pipelines
// Parse/Bind/Execute/Sync in one write expects a failed Bind to suppress the
// Execute, and a server that ran the Execute anyway would execute a portal that
// was never successfully bound. The flag is [session.failed] and it is cleared
// only by Sync.
//
// # Parameter types
//
// A statement's placeholders are schemaless by default: ParameterDescription
// reports type 0, "unspecified", unless Parse declared a type or SQL analysis
// selected one. Typed VALUES and set-operation contexts infer bool/text exactly
// and therefore advertise those OIDs even when Parse omitted them. A compatible
// client-declared OID is preserved; an incompatible declaration is rejected at
// Parse, before a portal can bind bytes under the wrong domain.
//
// Only a still-unspecified scalar pushes the question onto Bind; its rule is
// stated on [bindValue]. A parameter that spells a JSON scalar is that scalar,
// and anything else is a string. Inferred and declared types bypass that
// compatibility inference and use their exact textual/binary input grammar.

// extended handles one extended-protocol message.
func (s *session) extended(tag byte) error {
	// Sync is the resynchronization point and is processed even in the error
	// state; every other message is discarded there.
	if tag == msgSync {
		return s.finishExtendedBatch()
	}
	if s.failed {
		return nil
	}
	if tag == msgFlush {
		if len(s.directPending) > 0 {
			return s.drainDirectPending()
		}
		return s.flush()
	}
	// Close answers with an unconditional CloseComplete that, like the
	// statement-target branch of Describe, has no queued-item representation
	// — draining first keeps it correctly ordered relative to any deferred
	// write still pending. Parse, Bind, Execute, and Describe(Portal) need no
	// such handling: each answers through directPending itself when its
	// statement is pipeline-deferred (see deferOrWriteParseComplete,
	// handleBind, describeRows, executeRuntimeExecAsync), so nothing here has
	// to decide in advance whether a given message can be answered early.
	if tag == msgClose && len(s.directPending) > 0 {
		if err := s.drainDirectPending(); err != nil {
			return err
		}
		if s.failed {
			return nil
		}
	}

	var err error
	switch tag {
	case msgParse:
		err = s.handleCancelableParse()
	case msgBind:
		err = s.handleCancelableBind()
	case msgDescribe:
		err = s.handleDescribe()
	case msgExecute:
		err = s.handleExecute()
	case msgClose:
		err = s.handleClose()
	}
	if err == nil {
		return nil
	}
	return s.rejectExtended(err)
}

// rejectExtended publishes one non-transport extended-protocol failure and
// enters PostgreSQL's discard-until-Sync state. Keeping this transition in one
// function makes execution failures, including SQLSTATE 40003 unknown commit
// outcomes, follow exactly the same recovery boundary as Parse and Bind
// failures. Sync remains the sole operation that clears failed.
func (s *session) rejectExtended(err error) error {
	pg, ok := classifiedProtocolError(err)
	if !ok {
		return err
	}
	// Every Parse/Bind/Describe/Execute/Close failure reaches an ErrorResponse
	// through here. Whatever this failing message's own statement did or
	// didn't queue, an earlier statement's still-pending direct-pipeline
	// answer is earlier in submission order and must be written first.
	if len(s.directPending) > 0 {
		if drainErr := s.drainDirectPending(); drainErr != nil {
			return drainErr
		}
		if s.failed {
			return nil
		}
	}
	s.markTransactionFailed()
	s.failed = true
	s.w.errorResponse(pg)
	// The error is pushed now rather than left for the next Sync. A client is
	// entitled to send Flush after any extended-protocol message and wait for
	// the result, and a Flush that arrives in the error state is discarded along
	// with everything else up to Sync — so an unflushed error would leave that
	// client blocked on a message this server had already written and not sent.
	if err := s.flush(); err != nil {
		return err
	}
	if pg.severity == "FATAL" {
		return pg
	}
	return nil
}

func (s *session) handleCancelableParse() error {
	s.beginCancelable()
	defer s.endCancelable()
	return s.handleParse()
}

func (s *session) handleCancelableBind() error {
	s.beginCancelable()
	defer s.endCancelable()
	return s.handleBind()
}

func (s *session) finishExtendedBatch() error {
	s.beginCancelable()
	defer s.endCancelable()

	if s.implicitExtended {
		// A non-holdable portal cannot survive the end of its implicit
		// transaction. Close every live runtime cursor before commit/rollback
		// so snapshot ownership is balanced even when Execute suspended it.
		s.closeRuntimePortals()
		if !s.failed && s.sql.State() == sqldriver.SessionInTransaction &&
			s.takeCancel() {
			s.markTransactionFailed()
			s.w.errorResponse(s.queryCanceledError())
		}
		var err error
		switch s.sql.State() {
		case sqldriver.SessionFailedTransaction:
			err = s.sql.Rollback(s.operationContext())
			s.discardTxNotifications()
			s.restoreTxParams(true)
			s.rollbackHoldCursors()
		case sqldriver.SessionInTransaction:
			err = s.sql.Commit(s.operationContext())
			if err == nil {
				s.commitTxNotifications()
				s.restoreTxParams(false)
				s.commitHoldCursors()
			} else {
				s.discardTxNotifications()
				s.restoreTxParams(true)
				s.rollbackHoldCursors()
			}
		}
		if err != nil {
			s.reportTransactionCompletionError(err)
		}
		// A transaction command refused inside this implicit block may have
		// left the backend strong; the block is over, so restore the session's
		// policy.
		s.syncTransactionReadPolicy()
	} else if s.extendedStandalone || (s.extendedSQL && s.sql != nil && s.sql.State() == sqldriver.SessionIdle) {
		// DDL and direct-autocommit statements run outside an implicit
		// transaction overlay, but their non-holdable protocol portals still
		// end at Sync.
		s.closeRuntimePortals()
	}
	// A cancel racing with transaction finalization, or arriving while no
	// Execute was active between protocol messages, belongs to this completed
	// batch and must not poison the next one.
	_ = s.takeCancel()
	s.failed = false
	s.implicitExtended = false
	s.extendedStandalone = false
	s.extendedSQL = false
	s.extendedSessionChange = false
	// This backend requires exactly one autocommit write per Sync-delimited
	// unit (the DDL-conflict check above), so a pipelining client's Nth
	// statement carries its own Sync too — draining here unconditionally
	// would answer statement N before ever reading statement N+1's Parse,
	// which is no different from the fully synchronous path this feature
	// exists to avoid. What actually distinguishes the two client shapes is
	// whether statement N+1 has already been written to the wire: a client
	// that pipelined ahead has its next request sitting in this connection's
	// read buffer already (pgconn flushes a batch together once its own
	// GetResults calls need an answer); a client sending one statement at a
	// time, as ordinary synchronous clients (and this backend's own tests)
	// do, has not. Checking that costs nothing and blocks on nothing — it is
	// exactly the buffered-byte count bufio.Reader already tracks — and lets
	// this Sync's answer wait only when there is something to overlap it
	// with, so the fallback for the single-connection case stays exactly the
	// immediate answer it always was.
	// Only defer flushing this Sync's ReadyForQuery when another complete
	// Sync, Flush, or Terminate frame is already buffered in s.r. Deferring
	// merely because *any* message (such as a follow-up Parse/Bind/Execute
	// sent before \getresults) is buffered deadlocks clients that block
	// waiting for ReadyForQuery of the earlier \syncpipeline before sending
	// the next Sync.
	if len(s.directPending) == 0 {
		s.writeReadyForQuery()
		if s.r.hasBufferedSyncOrFlush() && s.w.available() >= 256 && !s.failed {
			return nil
		}
		return s.flush()
	}
	if !s.r.hasBufferedSyncOrFlush() {
		if err := s.drainDirectPending(); err != nil {
			return err
		}
		s.failed = false
		s.writeReadyForQuery()
		return s.flush()
	}
	// Another Sync/Flush/Terminate is already buffered: let the read loop
	// reach it instead of draining now, and queue this Sync's own
	// ReadyForQuery in the same submission-ordered queue as everything
	// already pending, so it still answers in the right place once something
	// does drain.
	s.directPending = append(s.directPending, pendingDirectExec{kind: pendingDirectReadyForQuery, txStatus: s.transactionStatus()})
	return nil
}

func (s *session) handleParse() error {
	m := &s.msg
	old, _ := s.statements.get(m.name)
	if m.name != "" {
		// The unnamed statement is replaceable by design; a named one is not,
		// and silently replacing it would strand any portal built from it on a
		// plan the client believes it still has.
		if old != nil {
			return newError(sqlstateDuplicateStatement,
				fmt.Sprintf("prepared statement %q already exists", m.name))
		}
		if s.statements.namedLen() >= maxStatements {
			return newError(sqlstateProgramLimitExceeded, fmt.Sprintf(
				"this connection already holds %d prepared statements", maxStatements))
		}
	}
	if old != nil && s.reuseUnnamedParse(old, m) {
		return s.answerOrDefer(s.canDeferPipeline(old), pendingDirectParseComplete, s.w.parseComplete)
	}
	if m.name == "" && s.unparkFor(m) {
		return s.answerOrDefer(s.canDeferPipeline(s.statements.unnamed), pendingDirectParseComplete, s.w.parseComplete)
	}
	replaceBytes := 0
	if old != nil {
		replaceBytes = old.retainedBytes
	}
	stmt, retained, err := s.admitPreparedStatement(m.name, m.query, m.paramOIDs, 0, replaceBytes, sqlstateProtocolViolation, true)
	if err != nil {
		return err
	}
	ownedName := stmt.name
	if err := s.commitAdmittedStatement(stmt, retained); err != nil {
		return err
	}
	if old != nil {
		// Replacing the unnamed statement. Every portal built from it is
		// invalidated, because its plan is about to be released.
		// Its memory is out of statementBytes already.
		s.closePortalsOf(old)
		s.statementBindBytes -= old.bindBytes
		s.parkStatement(old)
		_ = s.syncConnMem()
	}
	if ownedName != "" {
		stmt.prepareTime = time.Now().UTC()
	}
	s.statements.set(ownedName, stmt)
	stmt.pipelineDeferred = directPipelineEligible(s.sql, stmt)
	if stmt.pipelineDeferred {
		stmt.pipelineSpec = s.refineDirectPipelineSpec(analyzeDirectPipelineSpec(stmt.lowered))
	}
	return s.answerOrDefer(s.canDeferPipeline(stmt), pendingDirectParseComplete, s.w.parseComplete)
}

// answerOrDefer queues one static handshake response (ParseComplete,
// BindComplete, or NoData) instead of writing it immediately when its
// statement was marked pipeline-deferred, so it lands in the same
// submission-ordered queue as that statement's eventual CommandComplete. A
// non-deferred statement's response is written immediately, as it always was
// — but only after draining anything already queued, since that queue holds
// an earlier statement's not-yet-answered responses, which must be answered
// first regardless of what this later, non-deferred statement does.
func (s *session) answerOrDefer(deferred bool, kind pendingDirectKind, write func()) error {
	if deferred {
		s.directPending = append(s.directPending, pendingDirectExec{kind: kind})
		return nil
	}
	if len(s.directPending) > 0 {
		if err := s.drainDirectPending(); err != nil {
			return err
		}
		if s.failed {
			return nil
		}
	}
	write()
	return nil
}

func (s *session) handleBind() error {
	if err := s.cancellationError(); err != nil {
		return asPGError(err)
	}
	m := &s.msg
	stmt, ok := s.statements.get(m.name)
	if !ok {
		return newError(sqlstateInvalidStatementName,
			fmt.Sprintf("prepared statement %q does not exist", m.name))
	}
	if stmt.runtime == nil && stmt.sharedMeta != nil {
		if err := s.materializeSharedRuntime(stmt); err != nil {
			return err
		}
	}
	if m.portal != "" {
		if _, exists := s.portals.get(m.portal); exists {
			return newError(sqlstateDuplicateCursor,
				fmt.Sprintf("portal %q already exists", m.portal))
		}
		if s.portals.namedLen() >= maxPortals {
			return newError(sqlstateProgramLimitExceeded, fmt.Sprintf(
				"this connection already holds %d portals", maxPortals))
		}
	}
	want := stmt.wireParams
	if len(m.params) != want {
		return newError(sqlstateProtocolViolation, fmt.Sprintf(
			"bind message supplies %d parameters, but the statement requires %d",
			len(m.params), want))
	}
	// Both format-code arrays follow the protocol's 0-or-1-or-one-per-item rule,
	// and both are checked. Letting a wrong parameter count through is not
	// laxity: formatFor answers text for an index past the array, so a client
	// that sent two codes for three binary parameters would have its third
	// parameter decoded as text and would get wrong rows with no error at all.
	if err := checkFormats("parameter", m.paramFormats, len(m.params)); err != nil {
		return err
	}
	if err := checkFormats("result", m.resultFormats, len(stmt.cols)); err != nil {
		return err
	}

	// The existing portal of this name is destroyed before the new one is bound,
	// which is what PostgreSQL does and what makes a failed Bind safe. Reusing
	// the old portal's argument storage — the point of which is that re-binding
	// the unnamed portal, the hot path, allocates nothing — writes over the old
	// portal's own arguments in place, so leaving it reachable after a bind that
	// failed halfway would leave it holding a mixture of the old values and the
	// new ones. That produced wrong rows rather than an error.
	var p *portal
	reused := false
	if old, ok := s.portals.get(m.portal); ok {
		s.portals.delete(m.portal)
		s.portalBytes -= old.retainedBytes
		old.resetForBind(m.portal, stmt)
		p = old
		reused = true
	} else if m.portal == "" {
		p = &s.unnamedBind.portal
		p.resetForBind("", stmt)
		p.session = s
		reused = true
	} else if s.sparePortal != nil {
		p = s.sparePortal
		s.sparePortal = nil
		p.resetForBind(m.portal, stmt)
		p.session = s
		reused = true
	} else {
		p = &portal{session: s, name: m.portal, stmt: stmt}
	}
	published := false
	defer func() {
		if !published && reused {
			s.recyclePortal(p)
		}
	}()
	p.retainedBytes = p.charge(m, stmt)
	if p.retainedBytes > maxPortalBytes-s.portalBytes {
		return newError(sqlstateProgramLimitExceeded, fmt.Sprintf(
			"bound portals on one connection may retain at most %d bytes",
			maxPortalBytes))
	}
	if err := s.bindInto(p, m, stmt); err != nil {
		return asPGError(err)
	}
	bindBytes := max(stmt.bindBytes, boundLiteralCharge(p.literalCharges, stmt))
	if bindBytes-stmt.bindBytes > maxPreparedBindBytes-s.statementBindBytes {
		return newError(sqlstateProgramLimitExceeded, fmt.Sprintf(
			"bound literals retained by prepared statements on one connection may use "+
				"at most %d bytes", maxPreparedBindBytes))
	}
	// Publication is the commit point. Every conversion and both aggregate
	// budgets have succeeded, so an Execute can no longer observe a
	// half-bound portal and a failed Bind retains no new session object.
	// Message names borrow the reader body. A published named portal outlives
	// that body, so take ownership only at the successful Bind commit point.
	if err := s.cancellationError(); err != nil {
		return asPGError(err)
	}
	s.portalBytes += p.retainedBytes
	if err := s.syncConnMem(); err != nil {
		s.portalBytes -= p.retainedBytes
		return err
	}
	if p.name != "" {
		p.name = strings.Clone(p.name)
	}
	s.portals.set(p.name, p)
	published = true
	s.statementBindBytes += bindBytes - stmt.bindBytes
	stmt.bindBytes = bindBytes
	return s.answerOrDefer(s.canDeferPipeline(stmt), pendingDirectBindComplete, s.w.bindComplete)
}

// bindInto converts and accounts one Bind without publishing it. handleBind
// publishes only after the separate compiler-retention budget also succeeds.
func (s *session) bindInto(p *portal, m *frontendMessage, stmt *prepared) error {
	p.formats = append(p.formats[:0], m.resultFormats...)
	storeSlack := max(0, maxPortalBytes-s.portalBytes-p.retainedBytes)
	var err error
	if p.args, p.wireArgs, p.valueSlots, p.argStore, p.decodeStore, err = bindArgsWithSlack(
		p.args, p.wireArgs, p.valueSlots, p.argStore, p.decodeStore, m, stmt,
		storeSlack, s.cancelCheck,
	); err != nil {
		return err
	}
	p.literalCharges = fillStatementLiteralCharges(
		p.literalCharges, p.wireArgs, stmt,
	)
	// append may round a slice's capacity above the exact count charged before
	// binding. Account the capacity that will really remain reachable, and fail
	// closed if the allocator's growth crossed the bound.
	p.retainedBytes = p.capacityCharge()
	if p.retainedBytes > maxPortalBytes-s.portalBytes {
		return newError(sqlstateProgramLimitExceeded, fmt.Sprintf(
			"bound portals on one connection may retain at most %d bytes",
			maxPortalBytes))
	}
	return nil
}

// checkFormats enforces the protocol's rule for a format-code array: none, one
// that applies to every item, or exactly one per item.
func checkFormats(what string, codes []int16, items int) error {
	switch len(codes) {
	case 0, 1:
		return nil
	case items:
		return nil
	}
	return newError(sqlstateProtocolViolation, fmt.Sprintf(
		"bind message supplies %d %s format codes for %d %ss",
		len(codes), what, items, what))
}

func (s *session) handleDescribe() error {
	m := &s.msg
	if m.target == targetStatement {
		stmt, ok := s.statements.get(m.name)
		if !ok {
			return newError(sqlstateInvalidStatementName,
				fmt.Sprintf("prepared statement %q does not exist", m.name))
		}
		if stmt.runtime == nil && stmt.sharedMeta != nil {
			if err := s.materializeSharedRuntime(stmt); err != nil {
				return err
			}
		}
		if _, err := rowDescriptionSize(stmt.cols); err != nil {
			return err
		}
		if len(s.directPending) > 0 {
			// Describe(Statement) — unlike this backend's own pipelined
			// clients, which only ever Describe(Portal) — needs
			// parameterDesc's bytes right now, and that has no queued-item
			// representation. Draining first keeps ordering correct at the
			// cost of the overlap this rare combination would have had.
			if err := s.drainDirectPending(); err != nil {
				return err
			}
		}
		s.w.parameterDesc(stmt)
		return s.describeRows(stmt, stmt.cursorFormats())
	}
	p, ok := s.portals.get(m.portal)
	if !ok {
		return newError(sqlstateInvalidCursorName,
			fmt.Sprintf("portal %q does not exist", m.portal))
	}
	formats := p.formats
	if len(formats) == 0 {
		formats = p.stmt.cursorFormats()
	}
	return s.describeRows(p.stmt, formats)
}

// describeRows writes the RowDescription, or NoData for a statement that
// returns no rows.
func (s *session) describeRows(stmt *prepared, formats []int16) error {
	if len(stmt.cols) == 0 {
		return s.answerOrDefer(s.canDeferPipeline(stmt), pendingDirectNoData, s.w.noData)
	}
	if err := s.drainDirectPendingIfAny(); err != nil {
		return err
	}
	if s.failed {
		return nil
	}
	return s.w.preparedRowDescription(stmt, formats)
}

func (s *session) handleExecute() error {
	s.beginCancelable()
	defer s.endCancelable()
	if s.rate != nil {
		if e := s.admitStatement(); e != nil {
			return e
		}
	}

	m := &s.msg
	p, ok := s.portals.get(m.portal)
	if !ok {
		return newError(sqlstateInvalidCursorName,
			fmt.Sprintf("portal %q does not exist", m.portal))
	}
	if p.state == portalActiveRuntime && s.sql != nil && s.sql.State() == sqldriver.SessionIdle &&
		!s.extendedStandalone && !s.extendedSessionChange {
		// Resuming a read-only portal that started at SessionIdle stays at
		// SessionIdle instead of wrapping its remaining rows in a new implicit
		// transaction.
	} else if err := s.beforeExtendedExecute(p.stmt); err != nil {
		return err
	}
	// Only the extended-protocol path answers through finishExtendedBatch, so
	// only here can an eligible write's response be safely deferred; the
	// simple-query path (runSimple) calls execute directly and writes its
	// response itself, with no queue to drain it later.
	if handled, err := s.executeRuntimeExecAsync(p); handled {
		return err
	}
	return s.execute(p, m.maxRows)
}

func (s *session) handleClose() error {
	m := &s.msg
	if m.target == targetStatement {
		if stmt, ok := s.statements.get(m.name); ok {
			s.closePortalsOf(stmt)
			stmt.release()
			s.statements.delete(m.name)
			s.statementBytes -= stmt.retainedBytes
			s.statementBindBytes -= stmt.bindBytes
		}
	} else if p, ok := s.portals.get(m.portal); ok {
		s.portals.delete(m.portal)
		s.portalBytes -= p.retainedBytes
		s.recyclePortal(p)
	}
	_ = s.syncConnMem()
	// Close of something that does not exist is not an error; the protocol says
	// so explicitly, and a client closing a statement it is not sure it created
	// is an ordinary shape.
	if err := s.drainDirectPendingIfAny(); err != nil {
		return err
	}
	if s.failed {
		return nil
	}
	s.w.closeComplete()
	return nil
}

// closePortalsOf drops every portal built from stmt. Closing a statement
// destroys its plan, and a portal that outlived the plan it was bound to would
// be a dangling pointer with a wire protocol in front of it.
func (s *session) closePortalsOf(stmt *prepared) {
	s.dropPortals(dropPortalsOfStmt, stmt)
}
