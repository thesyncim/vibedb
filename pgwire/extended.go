package pgwire

import (
	"fmt"
	"slices"
	"strings"
	"time"
	"unsafe"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/query"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibejson/x/byteview"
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
			if err := s.drainDirectPending(); err != nil {
				return err
			}
			return nil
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
		stmt.pipelineSpec = analyzeDirectPipelineSpec(stmt.lowered)
	}
	return s.answerOrDefer(s.canDeferPipeline(stmt), pendingDirectParseComplete, s.w.parseComplete)
}

func (s *session) commitAdmittedStatement(stmt *prepared, retained int) error {
	added := retained - s.statementBytes
	s.statementBytes = retained
	if err := s.syncConnMem(); err != nil {
		s.statementBytes -= added
		stmt.release()
		return err
	}
	return nil
}

func (s *session) admitPreparedStatement(
	name, queryText string,
	paramOIDs []int32,
	extraCharge, replaceBytes int,
	paramCountCode string,
	exactOIDCopy bool,
) (*prepared, int, error) {
	charge := preparedChargeAdd(preparedInputCharge(name, queryText, len(paramOIDs)), extraCharge)
	if s.statementBytes+charge > maxPreparedInputBytes {
		s.dropParked()
	}
	retained := s.statementBytes + charge - replaceBytes
	if charge > maxPreparedInputBytes || retained > maxPreparedInputBytes {
		return nil, 0, newError(sqlstateProgramLimitExceeded, fmt.Sprintf(
			"prepared statements on one connection may retain at most %d bytes of "+
				"names, SQL, and parameter type metadata", maxPreparedInputBytes))
	}
	ownedName, ownedQuery, err := ownPreparedTextCancelable(name, queryText, s.cancelCheck)
	if err != nil {
		return nil, 0, asPGErrorIn(err, queryText)
	}
	stmt, err := s.prepare(ownedName, ownedQuery, paramOIDs)
	if err != nil {
		return nil, 0, err
	}
	if len(paramOIDs) > stmt.wireParams {
		stmt.release()
		return nil, 0, newError(paramCountCode, fmt.Sprintf(
			"statement declares %d parameter types, but has %d wire parameters",
			len(paramOIDs), stmt.wireParams))
	}
	derivedCharge := stmt.derivedCharge()
	if parked := s.statementBytes; retained > maxPreparedInputBytes-derivedCharge && s.dropParked() {
		retained -= parked - s.statementBytes
	}
	if derivedCharge > maxPreparedInputBytes-charge || retained > maxPreparedInputBytes-derivedCharge {
		stmt.release()
		return nil, 0, newError(sqlstateProgramLimitExceeded, fmt.Sprintf(
			"prepared statements on one connection may retain at most %d bytes of "+
				"input, numbered-parameter mappings, and wire-parameter metadata",
			maxPreparedInputBytes))
	}
	charge += derivedCharge
	retained += derivedCharge
	stmt.retainedBytes = charge
	if len(paramOIDs) != 0 {
		if exactOIDCopy {
			stmt.paramOIDs = make([]int32, len(paramOIDs))
			copy(stmt.paramOIDs, paramOIDs)
		} else {
			stmt.paramOIDs = append([]int32(nil), paramOIDs...)
		}
	}
	if err := stmt.validateDeclaredParamOIDs(); err != nil {
		stmt.release()
		return nil, 0, err
	}
	return stmt, retained, nil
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
	}
	write()
	return nil
}

// reuseUnnamedParse keeps the still-live runtime when a client repeats the
// exact unnamed Parse contract. The old statement is available here because
// replacement is transactional: handleParse does not close it until a new
// prepare succeeds. Reusing it avoids protocol classification, parameter
// rewriting, semantic compilation, and RowDescription construction.
func (s *session) reuseUnnamedParse(old *prepared, m *frontendMessage) bool {
	if old == nil || m == nil || m.name != "" || old.name != "" ||
		old.runtime == nil || old.sql != m.query ||
		old.typedResults != s.typedResults ||
		!slices.Equal(old.paramOIDs, m.paramOIDs) {
		return false
	}
	if s.cancelCheck != nil && s.cancelCheck() != nil {
		return false
	}
	reuser, ok := old.runtime.(BackendStatementParseReuser)
	if !ok || !reuser.ReusableForParse() || !s.catalogEpochCurrent(old) {
		return false
	}
	// Parse replacement destroys every portal derived from the prior unnamed
	// statement even though its immutable plan can stay live.
	prevPortalBytes := s.portalBytes
	s.closePortalsOf(old)
	s.statementBindBytes -= old.bindBytes
	old.bindBytes = 0
	old.statTable = nil
	old.statEntry = nil
	old.statDB = ""
	old.statUser = ""
	if s.portalBytes != prevPortalBytes {
		_ = s.syncConnMem()
	}
	return true
}

const (
	// Every prepared plan owns parser/compiler objects and the first chunks of
	// several pointer-stable arenas even when its SQL is terse.
	preparedPlanFixedBytes = 8 << 10
	// SQL structure cannot grow without source tokens. This deliberately loose
	// multiplier covers AST nodes, lowered plan nodes, path registries, output
	// metadata, arena geometric slack, and worst-case JSON literal escaping.
	// It is an admission bound, not a claim about a Go struct's exact size.
	preparedPlanByteMultiplier = 128
)

// derivedCharge conservatively accounts client-shaped storage created
// by parsing/lowering and by adapting PostgreSQL placeholders to the shared SQL
// runtime.
//
// Numbered parameters retain an occurrence-to-wire mapping. Their rewritten
// SQL also remains reachable through the prepared AST/plan, alongside the
// original SQL retained for diagnostics. Both are selected by client input and
// therefore belong under the aggregate prepared-input bound rather than being
// waved away as implementation metadata. Capacity, not length, is charged for
// slices because that is what the garbage collector keeps reachable.
func (p *prepared) derivedCharge() int {
	if p == nil {
		return 0
	}
	// The named protocol index copies the key when the plan is published.
	// Charge it here, after the cancellable input copy and before publication.
	charge := preparedChargeAdd(preparedPlanFixedBytes, len(p.name))
	if retained, ok := p.backendRetainedBytes(); ok {
		// A backend-owned statement can replace the generic SQL-derived
		// estimate only when it accounts its complete reachable representation.
		// Unknown or compiled shapes stay on the conservative multiplier path.
		charge = preparedChargeAdd(charge, retained)
	} else {
		charge = preparedChargeMul(charge, len(p.sql), preparedPlanByteMultiplier)
		if p.paramOrder != nil {
			// rewriteNumberedParameters preserves byte length.
			charge = preparedChargeAdd(charge, len(p.sql))
		}
	}
	charge = preparedChargeMul(charge, cap(p.paramKinds), int(unsafe.Sizeof(sqldriver.ParamKind(0))))
	charge = preparedChargeMul(charge, cap(p.paramTypes), int(unsafe.Sizeof(sqldriver.ParamType(0))))
	charge = preparedChargeMul(charge, cap(p.paramTypePositions), int(unsafe.Sizeof(int(0))))
	charge = preparedChargeMul(charge, cap(p.paramPositions), int(unsafe.Sizeof(int(0))))
	charge = preparedChargeMul(charge, cap(p.paramOrder), int(unsafe.Sizeof(int(0))))
	charge = preparedChargeMul(charge, cap(p.colParamOIDs), 4)
	return preparedChargeMul(charge, cap(p.dmlValueParams), 1)
}

func (p *prepared) backendRetainedBytes() (int, bool) {
	if p == nil || p.runtime == nil {
		return 0, false
	}
	reporter, ok := p.runtime.(BackendStatementRetainedBytes)
	if !ok {
		return 0, false
	}
	return reporter.RetainedBytes()
}

func saturatingChargeMul(total, n, multiplier, limit int) int {
	if total < 0 || n < 0 || multiplier <= 0 || total > limit || n > (limit-total)/multiplier {
		return limit + 1
	}
	return total + n*multiplier
}

func saturatingChargeAdd(total, n, limit int) int {
	if total < 0 || n < 0 || total > limit || n > limit-total {
		return limit + 1
	}
	return total + n
}

func preparedChargeMul(total, n, multiplier int) int {
	return saturatingChargeMul(total, n, multiplier, maxPreparedInputBytes)
}

func preparedChargeAdd(total, n int) int {
	return saturatingChargeAdd(total, n, maxPreparedInputBytes)
}

// preparedInputCharge is the exact byte count of client-selected storage a
// prepared statement retains. The parser/compiler's derived representation is
// bounded separately; this charge closes the easy aggregate-retention path
// through a tiny SQL string carrying tens of thousands of copied OIDs.
func preparedInputCharge(name, query string, oidCount int) int {
	return preparedChargeMul(len(name)+len(query), oidCount, 4)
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

// ownPreparedText copies a Parse message's name and SQL into one allocation.
// Both returned strings view that one immutable backing block. The prepared
// object and its map key retain them together, so separate allocations would
// buy no lifetime advantage.

func ownPreparedTextCancelable(
	name string,
	sql string,
	check func() error,
) (string, string, error) {
	if check != nil {
		if err := check(); err != nil {
			return "", "", err
		}
	}
	if len(name)+len(sql) == 0 {
		return "", "", nil
	}
	buf := make([]byte, len(name)+len(sql))
	copyAt := func(at int, src string) error {
		for len(src) != 0 {
			chunk := min(len(src), protocolCancelByteInterval)
			copy(buf[at:at+chunk], src[:chunk])
			at += chunk
			src = src[chunk:]
			if len(src) != 0 && check != nil {
				if err := check(); err != nil {
					return err
				}
			}
		}
		return nil
	}
	if err := copyAt(0, name); err != nil {
		return "", "", err
	}
	if err := copyAt(len(name), sql); err != nil {
		return "", "", err
	}
	text := byteview.String(buf)
	return text[:len(name)], text[len(name):], nil
}

// bindInto converts and accounts one Bind without publishing it. handleBind
// publishes only after the separate compiler-retention budget also succeeds.
func (s *session) bindInto(p *portal, m *frontendMessage, stmt *prepared) error {
	p.formats = append(p.formats[:0], m.resultFormats...)
	var err error
	if p.args, p.wireArgs, p.valueSlots, p.argStore, p.decodeStore, err = bindArgs(
		p.args, p.wireArgs, p.valueSlots, p.argStore, p.decodeStore, m, stmt,
		s.cancelCheck,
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

// charge conservatively accounts everything a bound portal retains.
//
// The portal and its index each own the name. Each placeholder occupies one
// interface slot in args, each wire parameter one in wireArgs and one
// 64-byte-conservative stable scalar slot, and the per-wire literal charge
// cache one machine word. These deliberately conservative sizes work on both
// 32- and 64-bit targets without importing unsafe merely to reproduce one
// toolchain's current layouts.
func (p *portal) charge(m *frontendMessage, stmt *prepared) int {
	nameBytes := 2 * max(len(m.portal), len(p.name))
	formatBytes := 2 * max(len(m.resultFormats), cap(p.formats))
	storeBytes := cap(p.argStore)
	rawBytes := 0
	for _, raw := range m.params {
		rawBytes += len(raw)
	}
	storeBytes = max(storeBytes, rawBytes)
	decodeBytes := max(cap(p.decodeStore), m.paramDecodeReserve(stmt))
	wireArgs := max(len(m.params), cap(p.wireArgs))
	valueSlots := max(len(m.params), cap(p.valueSlots))
	args := len(m.params)
	if stmt.paramOrder != nil {
		args = len(stmt.paramOrder)
	}
	args = max(args, cap(p.args))
	charges := max(len(m.params), cap(p.literalCharges))
	return nameBytes + formatBytes + storeBytes + decodeBytes + 16*wireArgs +
		64*valueSlots + 16*args + 8*charges
}

func (p *portal) capacityCharge() int {
	return 2*len(p.name) + cap(p.argStore) + cap(p.decodeStore) +
		16*cap(p.wireArgs) + 64*cap(p.valueSlots) + 16*cap(p.args) +
		8*cap(p.literalCharges) + 2*cap(p.formats)
}

// fillLiteralCharges computes one compiler high-water upper bound per decoded
// wire value. Repeated numbered parameters then reuse the cached integer rather
// than rescanning a large string once per $1 occurrence.
func fillLiteralCharges(dst []int, values []any) []int {
	return fillStatementLiteralCharges(dst, values, nil)
}

func fillStatementLiteralCharges(
	dst []int,
	values []any,
	stmt *prepared,
) []int {
	dst = dst[:0]
	for i, value := range values {
		if stmt != nil && stmt.paramKind(i) == sqldriver.ParamDocument {
			// A whole document is validated and written directly. It never
			// enters the predicate compiler's retained literal arenas; its
			// bytes are already charged exactly by the portal store.
			dst = append(dst, 0)
			continue
		}
		dst = append(dst, compilerLiteralCharge(value))
	}
	return dst
}

// compilerLiteralCharge conservatively bounds all storage a single bound
// occurrence can make the reusable compiler retain.
//
// A string can be interned and also rendered as a JSON equality needle.
// encodedJSONStringLen is exact; four times the decoded length covers its text
// arena reservation and geometric chunk slack, and eight times the encoded
// length covers both the needle arena and reusable formatting scratch with the
// same slack. An exact Number can occupy three digit runs, so twelve times its
// spelling covers them. The fixed kibibyte covers pointer boxes, predicate and
// tape entries, primitive numeric renderings, and arena first-chunk slack.
//
// The estimate intentionally describes the worst comparison shape because the
// public Statement does not expose which parameter occurs under equality. It
// may reject an unusually huge value early, but it never admits a value on the
// assumption that a cheaper operator will remain cheaper in a future lowering.
func compilerLiteralCharge(value any) int {
	const fixed = 1 << 10
	total := fixed
	switch value := value.(type) {
	case string:
		total = bindChargeMul(total, len(value), 4)
		total = bindChargeMul(total, encodedJSONStringLen(value), 8)
	case *string:
		total = bindChargeMul(total, len(*value), 4)
		total = bindChargeMul(total, encodedJSONStringLen(*value), 8)
	case query.Number:
		total = bindChargeMul(total, len(value), 12)
	case *query.Number:
		total = bindChargeMul(total, len(*value), 12)
	}
	return total
}

// encodedJSONStringLen is the exact number of bytes appendJSONString in the
// query compiler emits, saturating once the bind budget has already been
// exceeded. Bind has validated UTF-8 before this point; JSON escaping is
// byte-oriented for ASCII control characters and preserves every other byte.
func encodedJSONStringLen(value string) int {
	total := 2 // surrounding quotes
	for i := 0; i < len(value); i++ {
		n := 1
		switch value[i] {
		case '"', '\\', '\n', '\r', '\t':
			n = 2
		default:
			if value[i] < 0x20 {
				n = 6
			}
		}
		total = bindChargeAdd(total, n)
		if total > maxPreparedBindBytes {
			return total
		}
	}
	return total
}

func bindChargeMul(total, n, multiplier int) int {
	return saturatingChargeMul(total, n, multiplier, maxPreparedBindBytes)
}

func bindChargeAdd(total, n int) int {
	return saturatingChargeAdd(total, n, maxPreparedBindBytes)
}

// boundLiteralCharge sums cached per-wire bounds in placeholder-occurrence
// order. A repeated $1 therefore stores and scans its bytes once in the portal
// but is charged once per compiler occurrence, exactly where the compiler's
// reusable arenas expand.
func boundLiteralCharge(charges []int, stmt *prepared) int {
	if stmt.paramOrder == nil {
		total := 0
		for _, charge := range charges {
			total = bindChargeAdd(total, charge)
			if total > maxPreparedBindBytes {
				break
			}
		}
		return total
	}
	total := 0
	for _, wire := range stmt.paramOrder {
		total = bindChargeAdd(total, charges[wire-1])
		if total > maxPreparedBindBytes {
			break
		}
	}
	return total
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

func (s *session) beforeExtendedExecute(stmt *prepared) error {
	if s.sql == nil || stmt == nil {
		return nil
	}
	if stmt.kind == kindSet || stmt.kind == kindReset || stmt.kind == kindDiscard {
		if s.extendedSQL {
			return newError(sqlstateFeatureNotSupported,
				"SET, RESET, and DISCARD require their own Sync-delimited batch").
				withHint("send Sync before changing session parameters")
		}
		s.extendedSessionChange = true
		return nil
	}
	if isTransactionCommandKind(stmt.kind) {
		if s.extendedStandalone || s.extendedSessionChange {
			return newError(sqlstateFeatureNotSupported,
				"transaction control cannot share a batch with a standalone command or session-parameter change")
		}
		s.extendedSQL = true
		return nil
	}
	if stmt.runtime == nil {
		return nil
	}
	if s.extendedSessionChange {
		return newError(sqlstateFeatureNotSupported,
			"SET, RESET, and DISCARD require their own Sync-delimited batch").
			withHint("send Sync after the session command before executing stored-row SQL")
	}
	kind := stmt.runtime.Kind()
	sessionLocal := isSessionLocalStatement(stmt.runtime)
	atomicWrite := !sessionLocal && autocommitWrites(s.sql) && kind != sqlast.KindSelect
	if atomicWrite && s.sql.State() != sqldriver.SessionIdle {
		return newError(sqlstateFeatureNotSupported,
			"distributed writes require auto-commit mode")
	}
	directIdleWrite := !sessionLocal && directAutocommit(s.sql) && s.sql.State() == sqldriver.SessionIdle && kind != sqlast.KindSelect
	standalone := (!sessionLocal && runtimeKindIsDDL(kind)) || atomicWrite || directIdleWrite
	if op, ok := stmt.runtime.(BackendStatementAutocommit); ok && op.RequiresAutocommit() {
		if s.sql.State() != sqldriver.SessionIdle {
			return newError(sqlstateActiveSQLTransaction, "this statement requires autocommit")
		}
		standalone = true
	}
	// A lone write is its whole implicit transaction, so it commits by itself,
	// as in a simple Query, and shares its sync with other sessions.
	if (kind == sqlast.KindInsert || kind == sqlast.KindUpdate || kind == sqlast.KindDelete) &&
		!stmt.runtime.ReturnsRows() && !s.extendedSQL && s.sql.State() == sqldriver.SessionIdle && s.r.syncFollows() &&
		s.defaultTransactionMode().autocommits() {
		standalone = true
	}
	if standalone {
		if s.extendedSQL {
			return newError(sqlstateFeatureNotSupported,
				"this statement requires its own PostgreSQL Sync batch").
				withHint("send Sync after the preceding command")
		}
		s.extendedStandalone = true
		s.extendedSQL = true
		return nil
	}
	if s.extendedStandalone {
		return newError(sqlstateFeatureNotSupported,
			"this statement requires its own PostgreSQL Sync batch").
			withHint("send Sync before executing another command")
	}
	if s.sql.State() == sqldriver.SessionIdle {
		if directAutocommit(s.sql) {
			s.extendedSQL = true
			return nil
		}
		if kind == sqlast.KindSelect {
			// Match simpleQuery's single-SELECT fast path: keep read-only
			// SELECTs at SessionIdle unless an implicit transaction has
			// already been started for this Sync batch. This lets single
			// extended SELECTs use the idle durable index plan instead of
			// entering the transaction overlay path, and keeps suspended
			// portal error semantics identical when another SELECT runs in
			// the same batch. finishExtendedBatch closes any suspended
			// runtime portal at Sync.
			s.extendedSQL = true
			return nil
		}
		if err := s.beginImplicitTransaction(); err != nil {
			return asPGErrorIn(err, stmt.sql)
		}
		s.implicitExtended = true
	}
	s.extendedSQL = true
	return nil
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
	s.w.closeComplete()
	return nil
}

// closePortalsOf drops every portal built from stmt. Closing a statement
// destroys its plan, and a portal that outlived the plan it was bound to would
// be a dangling pointer with a wire protocol in front of it.
func (s *session) closePortalsOf(stmt *prepared) {
	s.dropPortals(dropPortalsOfStmt, stmt)
}
