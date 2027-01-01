package pgwire

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strings"
	"time"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/query"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

// A portal is one bound, executable instance of a prepared statement.
//
// A suspended portal borrows the session's one executor. The next execution
// invalidates it rather than allocating one executor per portal. Resumption
// after invalidation returns 55000; silently reading overwritten result storage
// is never an option.
type portalState uint8

const (
	portalBound portalState = iota
	portalActiveRuntime
	portalInvalidated
	portalExhausted
)

type portal struct {
	session *session
	name    string
	stmt    *prepared
	// args are the bound parameters, copied out of the Bind message because the
	// message's buffer is reused by the next one.
	args []any
	// wireArgs holds each wire parameter exactly once. args is then a cheap
	// permutation of these values for $n placeholders, including repeated
	// references. Without this intermediate vector a statement containing $1
	// many times copied the same value many times and defeated the message-size
	// bound.
	wireArgs []any
	// valueSlots own pointer-shaped scalar boxes for wireArgs. Returning a
	// string or Number directly as any makes Go allocate an interface payload
	// on every Bind; pointing at a stable slot keeps the hot unnamed-portal path
	// allocation-free while retaining the same typed value.
	valueSlots []boundValueSlot
	// argStore backs the string and []byte arguments for the same reason.
	argStore []byte
	// decodeStore owns decoded JSON string contents. The wire spelling remains
	// in argStore for exact accounting and portal lifetime; escaped JSON strings
	// need a distinct destination because their comparison value is the decoded
	// string, not the quoted wire representation.
	decodeStore []byte
	formats     []int16
	// literalCharges holds one compiler-retention upper bound per wire
	// parameter. Keeping it beside wireArgs means a repeated $1 scans and
	// classifies the value once, then sums a machine word per occurrence.
	literalCharges []int
	// retainedBytes is this portal's conservative charge against the
	// session-wide portal bound.
	retainedBytes int

	// row is the next row ordinal sent.
	row           int
	execStart     time.Time
	runtime       BackendRows
	discoveryRows *fixedResult
	// state tracks the portal's explicit execution lifecycle.
	state        portalState
	rowsVerified bool
}

// boundValueSlot has one stable address for every scalar representation the
// PostgreSQL decoder can produce. Only one field is live for a given Bind.
// query.Statement accepts the corresponding pointer-shaped literals and copies
// their bytes into its own reusable compiler arena before execution.
type boundValueSlot struct {
	text     string
	number   query.Number
	integer  int64
	floating float64
	boolean  bool
}

// bindSlot owns the small argument vectors for the unnamed portal and the
// transient descriptor slices used to decode a Bind. The wire views end at
// releaseBodyViews. Decoded values live until portal close or replacement.
// A named or suspended sibling must never borrow these argument vectors.
type bindSlot struct {
	portal        portal
	params        [2][]byte
	input, output [2]int16
	args, wire    [2]any
	values        [2]boundValueSlot
	store         [16]byte
	formats       [2]int16
	charges       [2]int
}

func (b *bindSlot) init(m *frontendMessage) {
	m.params = b.params[:0]
	m.paramFormats = b.input[:0]
	m.resultFormats = b.output[:0]
	p := &b.portal
	p.args, p.wireArgs = b.args[:0], b.wire[:0]
	p.valueSlots, p.argStore = b.values[:0], b.store[:0]
	p.formats, p.literalCharges = b.formats[:0], b.charges[:0]
}

func (p *portal) release() {
	p.discoveryRows = nil
	if p.state == portalActiveRuntime {
		_ = p.runtime.Close()
		p.state = portalBound
	}
}

// recyclePortal returns an existing portal object to its just-created state
// while preserving the reusable argument buffers. The unnamed portal is
// replaced on nearly every prepared execution; reusing the object as well as
// its buffers is what makes that steady-state path allocation-free.
func (s *session) recyclePortal(p *portal) {
	p.release()
	own := p == &s.unnamedBind.portal
	if !own && s.sparePortal != nil {
		return
	}
	clear(p.args[:cap(p.args)])
	clear(p.wireArgs[:cap(p.wireArgs)])
	clear(p.valueSlots[:cap(p.valueSlots)])
	p.args = p.args[:0]
	p.wireArgs = p.wireArgs[:0]
	p.valueSlots = p.valueSlots[:0]
	p.formats = p.formats[:0]
	p.literalCharges = p.literalCharges[:0]
	// Drop oversized backing stores rather than discarding the whole portal
	// struct and its small reusable vectors.
	if cap(p.argStore) > maxRecycledBindStore {
		p.argStore = nil
	} else {
		p.argStore = p.argStore[:0]
	}
	if cap(p.decodeStore) > maxRecycledBindStore {
		p.decodeStore = nil
	} else {
		p.decodeStore = p.decodeStore[:0]
	}
	p.name = ""
	p.stmt = nil
	p.retainedBytes = 0
	p.state = portalBound
	p.rowsVerified = false
	p.row = 0
	p.runtime = BackendRows{}
	p.discoveryRows = nil
	if !own {
		s.sparePortal = p
	}
}

func (p *portal) resetForBind(name string, stmt *prepared) {
	p.release()
	p.name = name
	p.stmt = stmt
	p.retainedBytes = 0
	p.state = portalBound
	p.rowsVerified = false
	p.row = 0
}

func (p *portal) operationContext() context.Context {
	if p != nil && p.session != nil {
		return p.session.operationContext()
	}
	return context.Background()
}

// execute runs a portal for up to limit rows, writing DataRows and finishing
// with either CommandComplete or PortalSuspended.
//
// limit is Execute's row maximum; zero means every remaining row.
func (s *session) execute(p *portal, limit int32) error {
	stmt := p.stmt
	if s.sql != nil && s.sql.State() == sqldriver.SessionFailedTransaction &&
		stmt.kind != kindCommit && stmt.kind != kindRollback &&
		stmt.kind != kindRollbackToSavepoint {
		return asPGError(sqldriver.ErrTransactionFailed)
	}
	if s.sql != nil && s.sql.State() == sqldriver.SessionInTransaction &&
		stmt.kind != kindCommit && stmt.kind != kindRollback {
		if checker, ok := s.sql.(BackendSessionTransactionChecker); ok {
			if err := checker.CheckTransaction(s.operationContext()); err != nil {
				return s.backendError(err, stmt.sql)
			}
		}
	}
	if s.takeCancel() {
		return s.queryCanceledError()
	}
	if stmt.kind.takesSnapshot() && s.sql != nil && s.sql.State() == sqldriver.SessionInTransaction {
		s.transactionUsed = true
	}
	switch {
	case stmt.kind == kindSet || stmt.kind == kindReset:
		if err := s.applySet(stmt.set); err != nil {
			return err
		}
		_ = s.takeCancel()
		s.w.commandComplete(stmt.tag)
		return nil

	case stmt.kind == kindDiscard:
		if s.sql != nil && s.sql.State() != sqldriver.SessionIdle {
			return newError(sqlstateActiveSQLTransaction,
				"DISCARD ALL cannot run inside a transaction block")
		}
		// DISCARD is honoured rather than ignored, because everything it names
		// that exists here really is discardable: the prepared statements and
		// the portals. A client pooling connections uses it to be sure it got a
		// clean one, and a server that answered "DISCARD" without discarding
		// would be answering a question about state with a lie. The read policy
		// and staleness are reset with them: a pooled connection must not hand
		// the next borrower follower or stale reads it never asked for.
		if err := s.resetReadSettings(); err != nil {
			return err
		}
		// DISCARD ALL includes RESET ALL, which also empties custom
		// placeholders, so a pooled connection carries no setting from its
		// previous borrower.
		if err := s.applySet(setCommand{all: true, reset: true}); err != nil {
			return err
		}
		s.discardAll()
		_ = s.takeCancel()
		s.w.commandComplete(stmt.tag)
		return nil

	case stmt.kind == kindPrepare:
		return s.executeSQLPrepare(stmt.sqlPrepare)

	case stmt.kind == kindExecute:
		return s.executeSQLExecute(p, limit, false)

	case stmt.kind == kindDeallocate:
		if stmt.deallocateAll {
			s.deallocateAllStatements(stmt)
			if dealloc, ok := s.sql.(BackendSQLDeallocator); ok {
				if _, err := dealloc.DeallocateSQL("", true); err != nil {
					return s.backendError(err, stmt.sql)
				}
			}
		} else {
			target, ok := s.statements.get(stmt.deallocateName)
			if ok {
				if target != stmt {
					s.closePortalsOf(target)
				}
				target.release()
				s.statements.delete(stmt.deallocateName)
				s.statementBytes -= target.retainedBytes
				s.statementBindBytes -= target.bindBytes
				_ = s.syncConnMem()
			} else if dealloc, ok := s.sql.(BackendSQLDeallocator); ok {
				found, err := dealloc.DeallocateSQL(stmt.deallocateName, false)
				if err != nil {
					return s.backendError(err, stmt.sql)
				}
				if !found {
					return newError(sqlstateInvalidStatementName,
						fmt.Sprintf("prepared statement %q does not exist", stmt.deallocateName))
				}
			} else {
				return newError(sqlstateInvalidStatementName,
					fmt.Sprintf("prepared statement %q does not exist", stmt.deallocateName))
			}
		}
		_ = s.takeCancel()
		s.w.commandComplete(stmt.tag)
		return nil

	case stmt.kind == kindDeclare:
		return s.executeDeclare(p, stmt.cursor)

	case stmt.kind == kindFetch || stmt.kind == kindMove:
		if stmt.cursor != nil {
			return s.executeFetchOrMove(p, stmt.cursor)
		}
		return s.executeRuntimeQuery(p, limit)

	case stmt.kind == kindClose:
		return s.executeClose(stmt.cursor)

	case stmt.kind == kindCopy:
		return s.executeCopy(stmt.copy)

	case stmt.kind == kindListen:
		return s.executeListen(stmt.notify)

	case stmt.kind == kindUnlisten:
		return s.executeUnlisten(stmt.notify)

	case stmt.kind == kindNotify:
		return s.executeNotify(stmt.notify)

	case stmt.kind == kindPGNotify:
		return s.executePGNotify(p, limit)

	case stmt.kind == kindSettingSelect:
		return s.executeSettingSelect(p)

	case stmt.fixed != nil:
		return s.executeFixed(p, limit)

	case stmt.kind == kindBegin || stmt.kind == kindCommit || stmt.kind == kindRollback:
		return s.executeTransaction(stmt)

	case isSavepointCommandKind(stmt.kind):
		return s.executeSavepoint(stmt)

	case stmt.runtime != nil && stmt.runtime.ReturnsRows():
		return s.executeRuntimeQuery(p, limit)

	case stmt.runtime != nil:
		return s.executeRuntimeExec(p)
	}

	_ = s.takeCancel()
	s.w.emptyQueryResponse()
	return nil
}

func (s *session) executeTransaction(stmt *prepared) error {
	defer s.syncTransactionReadPolicy()
	if s.takeCancel() {
		return s.queryCanceledError()
	}
	var err error
	tag := stmt.tag
	switch stmt.kind {
	case kindBegin:
		mode, defaults := stmt.txMode, s.defaultTransactionMode()
		txOpts := sqldriver.TxOptions{ReadOnly: mode.readOnly, Isolation: mode.isolation}
		uncommitted := mode.uncommitted
		if txOpts.Isolation == sqldriver.IsolationDefault {
			txOpts.Isolation, uncommitted = defaults.isolation, defaults.uncommitted
		}
		if !mode.accessSet {
			txOpts.ReadOnly = defaults.readOnly
		}
		deferrable := mode.deferrable
		if !mode.deferrableSet {
			deferrable = defaults.deferrable
		}
		err = s.sql.Begin(s.operationContext(), txOpts)
		if err == nil {
			s.transactionIsolation = txOpts.Isolation
			s.transactionUncommitted = uncommitted
			s.transactionReadOnly = txOpts.ReadOnly
			s.transactionDeferrable = deferrable
			s.transactionUsed = false
			s.beginBlockClock()
		}
	case kindCommit:
		s.closeRuntimePortals()
		err = s.sql.Commit(s.operationContext())
		if errors.Is(err, sqldriver.ErrTransactionFailed) {
			// PostgreSQL treats COMMIT in an aborted transaction as a rollback
			// and reports ROLLBACK rather than returning another transaction
			// error. The runtime has already discarded every staged write.
			err = nil
			tag = "ROLLBACK"
			s.restoreTxParams(true)
			s.discardTxNotifications()
			s.rollbackHoldCursors()
		} else if err == nil {
			s.restoreTxParams(false)
			s.commitTxNotifications()
			s.commitHoldCursors()
		} else {
			if s.sql.State() == sqldriver.SessionIdle {
				s.restoreTxParams(true)
				s.rollbackHoldCursors()
			}
			s.discardTxNotifications()
		}
		s.implicitExtended = false
		s.endBlockClock()
	case kindRollback:
		s.closeRuntimePortals()
		s.rollbackHoldCursors()
		err = s.sql.Rollback(s.operationContext())
		s.restoreTxParams(true)
		s.discardTxNotifications()
		s.implicitExtended = false
		s.endBlockClock()
	}
	pendingCancel := s.takeCancel()
	if err != nil {
		return s.backendError(err, stmt.sql)
	}
	if pendingCancel && stmt.kind == kindBegin {
		return s.cancelSuccessfulBegin(stmt)
	}
	s.w.commandComplete(tag)
	return nil
}

func (s *session) cancelSuccessfulBegin(stmt *prepared) error {
	rollbackErr := s.sql.Rollback(s.operationContext())
	if rollbackErr == nil {
		return s.queryCanceledError()
	}
	return asPGErrorIn(errors.Join(s.queryCanceledError(), rollbackErr), stmt.sql)
}

func (s *session) executeSavepoint(stmt *prepared) error {
	if s.takeCancel() {
		return s.queryCanceledError()
	}
	// Clone the mark name before it escapes into the typed session: simple
	// Query text is a view into the reader's reused body buffer, and the
	// savepoint stack must outlive that message.
	name := strings.Clone(stmt.savepointName)
	var err error
	switch stmt.kind {
	case kindSavepoint:
		err = s.sql.Savepoint(s.operationContext(), name)
		if err == nil {
			s.recordNotifySavepoint(name)
			s.recordHoldCursorSavepoint(name)
		}
	case kindReleaseSavepoint:
		err = s.sql.ReleaseSavepoint(s.operationContext(), name)
		if err == nil {
			s.releaseHoldCursorSavepoint(name)
			if readOnly, ok := s.releaseNotifySavepoint(name); ok {
				err = s.restoreTransactionReadOnly(readOnly)
			}
		}
	case kindRollbackToSavepoint:
		// ROLLBACK TO recovers SessionFailedTransaction to SessionInTransaction
		// at the runtime; ReadyForQuery then reports T rather than E.
		err = s.sql.RollbackTo(s.operationContext(), name)
		if err == nil {
			s.rollbackHoldCursorSavepoint(name)
			if readOnly, ok := s.rollbackNotifySavepoint(name); ok {
				err = s.restoreTransactionReadOnly(readOnly)
			}
		}
	default:
		return newError(sqlstateInternalError, "invalid savepoint command kind")
	}
	_ = s.takeCancel()
	if err != nil {
		return s.backendError(err, stmt.sql)
	}
	s.w.commandComplete(stmt.tag)
	return nil
}

func (s *session) executeRuntimeExec(p *portal) error {
	kind := p.stmt.runtime.Kind()
	if p.state == portalExhausted {
		s.w.commandCompleteRuntime(kind, 0, p.stmt.sql)
		return nil
	}
	if s.takeCancel() {
		return s.queryCanceledError()
	}
	s.invalidateRuntimePortals(p)
	var execStart time.Time
	if s.server != nil && s.server.stmtStats != nil {
		execStart = time.Now()
	}
	result, err := p.stmt.runtime.Exec(p.operationContext(), p.args)
	if err != nil {
		_ = s.takeCancel()
		return s.backendError(err, p.stmt.sql)
	}
	sessionLocal := isSessionLocalStatement(p.stmt.runtime)
	if s.takeCancel() {
		if (!runtimeKindIsDDL(kind) || sessionLocal) && !autocommitWrites(s.sql) &&
			!((directAutocommit(s.sql) || s.extendedStandalone) && s.sql.State() == sqldriver.SessionIdle) {
			return s.queryCanceledError()
		}
		// DDL's atomic catalog publication is the commit point and cannot
		// participate in the transaction overlay. Once it succeeds, a cancel
		// racing with the acknowledgement is consumed but cannot truthfully
		// turn that durable success into a 57014 failure.
	}
	p.state = portalExhausted
	if kind == sqlast.KindSetRole || kind == sqlast.KindResetRole {
		if provider, ok := s.sql.(BackendActiveRoleProvider); ok {
			s.activeRoleSet = provider.ActiveRole() != ""
		} else if kind == sqlast.KindSetRole {
			s.activeRoleSet = !isSetRoleNoneSQL(p.stmt.sql)
		} else {
			s.activeRoleSet = false
		}
		s.clearSimpleCache()
	} else if kind == sqlast.KindCreateRole || kind == sqlast.KindAlterRole ||
		kind == sqlast.KindDropRole || kind == sqlast.KindGrant || kind == sqlast.KindRevoke {
		s.clearSimpleCache()
	}
	if runtimeKindIsDDL(kind) && !sessionLocal {
		s.server.recordCatalogDDLWithProbe(p.stmt.sql, s.probeSequenceCurrval)
	}
	if s.server != nil && s.server.stmtStats != nil {
		s.server.recordStatementStatForPrepared(p.stmt, s.database, s.user, time.Since(execStart), result.RowsAffected)
	}
	s.w.commandCompleteRuntime(kind, result.RowsAffected, p.stmt.sql)
	return nil
}

func (s *session) executeRuntimeQuery(p *portal, limit int32) error {
	kind := p.stmt.runtime.Kind()
	switch p.state {
	case portalExhausted:
		if kind == sqlast.KindSelect {
			s.w.commandCompleteSelect(0)
		} else {
			s.w.commandCompleteRuntime(kind, 0, "")
		}
		return nil
	case portalInvalidated:
		return invalidatedPortalError()
	case portalBound:
		if s.takeCancel() {
			return s.queryCanceledError()
		}
		if s.server != nil && s.server.stmtStats != nil {
			p.execStart = time.Now()
		}
		if handled, err := s.tryExecuteDirectPGv3(p, kind, limit); handled {
			return err
		}
		p.runtime.AllowStreaming(limit == 0)
		p.runtime.AllowWireDirect(true)
		if err := s.startRuntime(p); err != nil {
			_ = s.takeCancel()
			return s.backendError(err, p.stmt.sql)
		}
		if s.takeCancel() {
			p.cancel()
			return s.queryCanceledError()
		}
	case portalActiveRuntime:
		// Resuming a suspended runtime portal.
	}

	s.rows.reset(p.stmt.cols, p.formats)
	err := s.sendRuntimeRows(p, kind, limit)
	s.rows.release()
	return err
}

// sendRuntimeRows sends up to limit rows of p, or all of them. Rows are encoded
// directly into w.out and leave once the buffer reaches flushAt (or on final
// flush). Until the first ones leave, an error or a cancel discards them back
// to base, and before they do the rows after them are checked. So a result
// fails before its first row or not at all, except on the later pages of a
// streamed one.
func (s *session) sendRuntimeRows(p *portal, kind sqlast.Kind, limit int32) error {
	w, e := s.w, &s.rows
	if len(w.out) >= retainedBuffer {
		_ = w.flush()
	}
	base := len(w.out)
	send := func(force bool) {
		p.rowsVerified = true
		if len(w.out) > base {
			w.sent += int64(len(w.out) - base)
			if force || len(w.out) >= w.flushAt {
				_ = w.flush()
			}
			base = len(w.out)
		}
	}
	fail := func(err error) error {
		if p.rowsVerified {
			send(true)
		} else {
			w.out = w.out[:base]
		}
		p.cancel()
		return err
	}
	want := math.MaxInt
	if limit > 0 {
		want = int(limit)
	}
	sentRows := 0
	for want != 0 && !e.last {
		n, err := p.runtime.nextRun(want, e)
		if err != nil {
			return fail(err)
		}
		if n == 0 {
			break
		}
		want -= n
		for at := 0; at < n; {
			if s.takeCancel() {
				return fail(s.queryCanceledError())
			}
			from := at
			w.out, at, err = e.appendRows(w.out, from, n, retainedBuffer)
			delta := at - from
			p.row += delta
			sentRows += delta
			if err != nil {
				return fail(err)
			}
			if at == from && base > 0 {
				_ = w.flush()
				base = len(w.out)
				if w.err != nil {
					p.cancel()
					return w.err
				}
				continue
			}
			if at == n && want != 0 {
				break
			}
			// The buffer is full, or the portal has sent the rows asked for.
			if s.takeCancel() {
				return fail(s.queryCanceledError())
			}
			if !p.rowsVerified {
				if err := e.verify(at, n, p.runtime.Snapshot(), w.out); err != nil {
					return fail(err)
				}
			}
			send(at < n)
			if w.err != nil {
				p.cancel()
				return w.err
			}
		}
	}
	if want == 0 {
		w.portalSuspended()
		return nil
	}
	if s.takeCancel() {
		return fail(s.queryCanceledError())
	}
	p.state = portalExhausted
	if err := p.runtime.Close(); err != nil {
		if p.rowsVerified {
			send(true)
		} else {
			w.out = w.out[:base]
		}
		return asPGErrorIn(err, p.stmt.sql)
	}
	send(false)
	if s.server != nil && s.server.stmtStats != nil {
		s.server.recordStatementStatForPrepared(p.stmt, s.database, s.user, time.Since(p.execStart), int64(p.row))
	}
	if kind == sqlast.KindSelect {
		s.w.commandCompleteSelect(sentRows)
	} else {
		s.w.commandCompleteRuntime(kind, int64(sentRows), "")
	}
	return nil
}

func (s *session) startRuntime(p *portal) error {
	s.invalidateRuntimePortals(p)
	if len(p.stmt.cols) > maxResultColumns {
		return newError(sqlstateProgramLimitExceeded,
			"a result row has too many columns for the PostgreSQL protocol boundary")
	}
	if 2+4*len(p.stmt.cols) > maxDataRowBytes {
		return newError(sqlstateProgramLimitExceeded,
			"a result row has too many columns for the PostgreSQL message bound")
	}
	if err := p.stmt.runtime.QueryInto(p.operationContext(), p.args, &p.runtime); err != nil {
		return err
	}
	p.rowsVerified = false
	p.state = portalActiveRuntime
	return nil
}

func (s *session) invalidateRuntimePortals(current *portal) {
	if p := s.portals.unnamed; p != nil && p != current && p.state == portalActiveRuntime {
		_ = p.runtime.Close()
		p.state = portalInvalidated
	}
	if s.portals.namedLen() == 0 {
		return
	}
	for _, candidate := range s.portals.eachNamed {
		if candidate == current || candidate.state != portalActiveRuntime {
			continue
		}
		_ = candidate.runtime.Close()
		candidate.state = portalInvalidated
	}
}

type portalDropMode uint8

const (
	dropPortalsRuntime portalDropMode = iota
	dropPortalsOfStmt
	dropPortalsExceptStmt
)

func matchDropPortal(p *portal, mode portalDropMode, target *prepared) bool {
	switch mode {
	case dropPortalsRuntime:
		return p.stmt != nil && p.stmt.runtime != nil
	case dropPortalsOfStmt:
		return p.stmt == target
	default:
		return p.stmt != target
	}
}

func (s *session) dropPortals(mode portalDropMode, target *prepared) bool {
	changed := false
	if p := s.portals.unnamed; p != nil && matchDropPortal(p, mode, target) {
		s.portals.unnamed = nil
		s.portalBytes -= p.retainedBytes
		s.recyclePortal(p)
		changed = true
	}
	if s.portals.namedLen() != 0 {
		for name, candidate := range s.portals.eachNamed {
			if !matchDropPortal(candidate, mode, target) {
				continue
			}
			s.portals.deleteNamed(name)
			s.portalBytes -= candidate.retainedBytes
			s.recyclePortal(candidate)
			changed = true
		}
	}
	return changed
}

// closeRuntimePortals applies PostgreSQL's non-holdable portal lifetime at a
// transaction boundary. Prepared statements survive; every bound runtime
// portal and its copied arguments, result formats, snapshot, and cursor do not.
func (s *session) closeRuntimePortals() {
	if s.dropPortals(dropPortalsRuntime, nil) {
		_ = s.syncConnMem()
	}
}

func invalidatedPortalError() *pgError {
	return newError(sqlstateObjectNotInPrereqState,
		"this suspended portal can no longer be resumed because another statement has "+
			"executed on the same connection").
		withHint("this server holds one result set per connection; read a portal to " +
			"completion before executing anything else on the same connection, or run " +
			"the statement without a row limit")
}

func (s *session) releaseStatements() {
	if st := s.statements.unnamed; st != nil {
		st.release()
		s.statements.unnamed = nil
	}
	for _, st := range s.statements.eachNamed {
		st.release()
	}
	s.statements.resetNamed()
}

func (s *session) deallocateAllStatements(running *prepared) {
	s.dropPortals(dropPortalsExceptStmt, running)
	s.releaseStatements()
	s.dropParked()
	s.statementBytes = 0
	s.statementBindBytes = 0
	_ = s.syncConnMem()
}

func (s *session) discardAll() {
	if p := s.portals.unnamed; p != nil {
		s.portals.unnamed = nil
		s.recyclePortal(p)
	}
	for _, p := range s.portals.eachNamed {
		s.recyclePortal(p)
	}
	s.portals.resetNamed()
	s.closeAllHoldCursors()
	s.portalBytes = 0
	s.releaseStatements()
	s.dropParked()
	s.clearSimpleCache()
	s.statementBytes = 0
	s.statementBindBytes = 0
	_ = s.syncConnMem()
	s.rowDescCat = nil
	s.rowDescEpoch = 0
	s.clearDirectPoolCaches()
	s.unlistenAll()
	if discarder, ok := s.sql.(BackendSessionTempDiscarder); ok {
		discarder.DiscardTemp()
	}
}

func (p *portal) cancel() {
	p.release()
	p.state = portalExhausted
}
