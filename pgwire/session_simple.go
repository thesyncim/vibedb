package pgwire

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"time"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

// simpleInsertFastExecutor is an optional session hook for executing a single
// literal autocommit INSERT without opening an implicit transaction envelope
// or double-scanning the simple Query text.
type simpleInsertFastExecutor interface {
	TryExecSimpleInsert(ctx context.Context, sql string) (rows int64, handled bool, err error)
}

// simpleMultiInsertFastExecutor is an optional session hook for executing a
// multi-row literal autocommit INSERT without opening an implicit transaction
// envelope or double-scanning the simple Query text.
type simpleMultiInsertFastExecutor interface {
	TryExecSimpleMultiInsert(ctx context.Context, sql string) (rows int64, handled bool, err error)
}

func (s *session) replySimpleFastInsert(sql string, rows int64, execStart time.Time, err error) error {
	if err != nil {
		if pg := s.writeDMLError(err, sql, false); pg != nil {
			return pg
		}
	} else {
		if !execStart.IsZero() {
			s.server.recordBorrowedStatementStat(s.database, s.user, sql, time.Since(execStart), rows)
		}
		s.appendDMLComplete(sqlast.KindInsert, rows)
	}
	_ = s.takeCancel()
	s.writeReadyForQuery()
	return s.flush()
}

// simpleQuery runs the 'Q' path: split, run each statement, and finish with one
// ReadyForQuery.
//
// The protocol's rule is that an error abandons the rest of the message, and
// that exactly one ReadyForQuery closes it however it went. Sending one per
// statement is the classic bug and desynchronizes every client that counts
// them.
func (s *session) simpleQuery(sql string) error {
	s.beginCancelable()
	defer s.endCancelable()
	if s.rate != nil {
		if e := s.admitStatement(); e != nil {
			s.markTransactionFailed()
			s.w.errorResponse(e)
			s.writeReadyForQuery()
			return s.flush()
		}
	}

	// PostgreSQL defines a simple Query as destroying both unnamed extended-
	// protocol objects. Closing the unnamed statement also closes every portal
	// built from it, including named portals; the remaining unnamed portal may
	// have been built from a named statement and is closed separately.
	s.destroyUnnamed()
	if s.defaultTransactionMode().autocommits() {
		if handled, err := s.tryShapedWrite(sql); handled {
			return err
		}
		if s.sql.State() == sqldriver.SessionIdle {
			fast, okSingle := s.sql.(simpleInsertFastExecutor)
			multi, okMulti := s.sql.(simpleMultiInsertFastExecutor)
			if okSingle || okMulti {
				if s.takeCancel() {
					s.w.errorResponse(s.queryCanceledError())
					s.writeReadyForQuery()
					return s.flush()
				}
				if rows, execStart, handled, err := s.execSimpleFastInsert(fast, okSingle, multi, okMulti, sql); handled {
					return s.replySimpleFastInsert(sql, rows, execStart, err)
				}
			}
		}
	}
	implicit, preflightErr := s.preflightSimpleQuery(sql)
	if preflightErr != nil {
		s.markTransactionFailed()
		s.w.errorResponse(asPGErrorIn(preflightErr, sql))
		s.writeReadyForQuery()
		return s.flush()
	}
	if implicit {
		if err := s.beginImplicitTransaction(); err != nil {
			s.w.errorResponse(asPGError(err))
			s.writeReadyForQuery()
			return s.flush()
		}
	}

	iter := statementIterator{src: sql, check: s.cancelCheck}
	count := 0
	failed := false
	for {
		text, ok, nextErr := iter.next()
		if nextErr != nil {
			s.markTransactionFailed()
			s.w.errorResponse(asPGErrorIn(nextErr, sql))
			failed = true
			break
		}
		if !ok {
			break
		}
		count++
		if count > maxSimpleStatements {
			s.w.errorResponse(newError(sqlstateProgramLimitExceeded, fmt.Sprintf(
				"a simple Query message may contain at most %d non-empty statements",
				maxSimpleStatements)))
			failed = true
			break
		}
		if s.takeCancel() {
			s.markTransactionFailed()
			s.w.errorResponse(s.queryCanceledError())
			failed = true
			break
		}
		if err := s.runSimple(text); err != nil {
			pg, ok := classifiedProtocolError(err)
			if !ok {
				return err
			}
			s.markTransactionFailed()
			s.w.errorResponse(pg)
			failed = true
			if pg.severity == "FATAL" {
				_ = s.flush()
				return pg
			}
			break
		}
	}
	if implicit {
		if !failed && s.takeCancel() {
			s.markTransactionFailed()
			s.w.errorResponse(s.queryCanceledError())
			failed = true
		}
		if failed {
			if err := s.sql.Rollback(s.operationContext()); err != nil {
				s.reportTransactionCompletionError(err)
			}
			s.discardTxNotifications()
			s.restoreTxParams(true)
			s.rollbackHoldCursors()
		} else if err := s.sql.Commit(s.operationContext()); err != nil {
			s.reportTransactionCompletionError(err)
			s.discardTxNotifications()
			s.restoreTxParams(true)
			s.rollbackHoldCursors()
		} else {
			s.commitTxNotifications()
			s.restoreTxParams(false)
			s.commitHoldCursors()
		}
		s.syncTransactionReadPolicy()
		// A cancel racing with the indivisible commit/rollback step cannot
		// replace the storage outcome that operation returned (including an
		// explicitly unknown durability outcome) and must not leak into the
		// next Query message.
		_ = s.takeCancel()
	}
	// Every non-fatal exit completes this Query message. Consume a cancel
	// that raced with final encoding or cleanup so it cannot affect the
	// next message; earlier checkpoints already turned every cancel seen
	// before a reversible outcome into 57014.
	_ = s.takeCancel()
	s.writeReadyForQuery()
	return s.flush()
}

func (s *session) preflightSimpleQuery(src string) (bool, error) {
	iter := statementIterator{src: src, check: s.cancelCheck}
	count := 0
	var first statementKind
	catalogSQL := false
	ddl := false
	dml := false
	notifyOp := false
	sessionChange := false
	txCount := 0
	beginCount := 0
	terminalCount := 0
	terminalAt := 0
	for {
		text, ok, err := iter.next()
		if err != nil {
			return false, err
		}
		if !ok {
			break
		}
		count++
		if count > maxSimpleStatements {
			return false, newError(sqlstateProgramLimitExceeded, fmt.Sprintf(
				"a simple Query message may contain at most %d non-empty statements",
				maxSimpleStatements))
		}
		kind, _, err := classifyCancelable(text, s.cancelCheck)
		if err != nil {
			return false, err
		}
		if count == 1 {
			first = kind
		}
		switch kind {
		case kindSelect:
			catalogSQL = true
		case kindCatalogSQL:
			catalogSQL = true
			scan := newScanner(text, s.cancelCheck)
			word := scan.word()
			if scan.CancelErr != nil {
				return false, scan.CancelErr
			}
			if isCatalogDDLWord(word) && !isTempTableDDLText(text) {
				ddl = true
			} else if eqFoldASCIIUpper(word, "SET") || eqFoldASCIIUpper(word, "RESET") {
				// SET ROLE / RESET ROLE modify session state without opening
				// an implicit transaction.
			} else if isSessionControlSQLWord(word) {
				// Session-scoped PREPARE/EXECUTE/DEALLOCATE and DECLARE/FETCH/
				// MOVE/CLOSE must not be wrapped in an implicit transaction so
				// non-HOLD DECLARE outside a transaction block returns 25P01.
			} else {
				dml = true
			}
		case kindSet, kindReset, kindDiscard:
			sessionChange = true
		case kindListen, kindUnlisten, kindNotify:
			notifyOp = true
		case kindBegin:
			txCount++
			beginCount++
		case kindCommit, kindRollback:
			txCount++
			terminalCount++
			terminalAt = count
		case kindSavepoint, kindReleaseSavepoint, kindRollbackToSavepoint:
			// Savepoint commands are non-terminal members of a transaction
			// block: they may appear between BEGIN and a final COMMIT/ROLLBACK,
			// including ROLLBACK TO recovering a failed transaction mid-batch.
			txCount++
		}
	}
	if dml && autocommitWrites(s.sql) {
		if count != 1 || s.sql.State() != sqldriver.SessionIdle {
			return false, newError(sqlstateFeatureNotSupported,
				"distributed writes require one statement in auto-commit mode")
		}
		return false, nil
	}
	if count <= 1 {
		if directAutocommit(s.sql) && (!dml || s.defaultTransactionMode().autocommits()) {
			return false, nil
		}
		// A simple DML Query is an implicit transaction even when it carries
		// one statement. Wrapping that mutation matters for
		// cancellation: a CancelRequest observed after DML has staged its
		// result but before CommandComplete can still roll the mutation back.
		// DDL is the deliberate exception because the catalog cannot publish it
		// through the transaction overlay.
		return count == 1 && s.sql.State() == sqldriver.SessionIdle && dml, nil
	}
	if ddl {
		return false, newError(sqlstateFeatureNotSupported,
			"DDL must be the only non-empty statement in a simple Query message").
			withHint("send each CREATE, ALTER, DROP, or TRUNCATE statement in its own Query message")
	}
	if txCount != 0 {
		state := s.sql.State()
		switch {
		case state == sqldriver.SessionIdle && first != kindBegin:
			return false, newError(sqlstateFeatureNotSupported,
				"a multi-statement transaction command must begin with BEGIN")
		case state != sqldriver.SessionIdle && beginCount != 0:
			return false, newError(sqlstateFeatureNotSupported,
				"BEGIN cannot appear inside an active transaction")
		case beginCount > 1:
			return false, newError(sqlstateFeatureNotSupported,
				"a simple Query message may open at most one explicit transaction")
		case terminalCount > 1:
			return false, newError(sqlstateFeatureNotSupported,
				"a simple Query message may contain at most one terminal COMMIT or ROLLBACK")
		case terminalCount == 1 && terminalAt != count:
			return false, newError(sqlstateFeatureNotSupported,
				"COMMIT or ROLLBACK must be the final statement in this simple Query message")
		}
		return false, nil
	}
	// As in PostgreSQL, the statements of one Query message outside a block
	// form one implicit transaction: a SET in it is undone if a later
	// statement fails, SET LOCAL lasts to the end of the message, and SET
	// TRANSACTION applies to it.
	return s.sql.State() == sqldriver.SessionIdle && (catalogSQL || notifyOp || sessionChange), nil
}

func (s *session) destroyUnnamed() {
	changed := false
	if s.statements.unnamed != nil {
		s.replaceUnnamed(nil)
		changed = true
	}
	if p := s.portals.unnamed; p != nil {
		s.portals.unnamed = nil
		s.portalBytes -= p.retainedBytes
		s.recyclePortal(p)
		changed = true
	}
	if changed {
		_ = s.syncConnMem()
	}
}

// runSimple executes one statement of a simple query, in text format
// throughout, as the protocol requires: the simple query message has no place
// to request a format, so every column is text.
func (s *session) runSimple(text string) error {
	if ran, err := s.runShaped(text); ran {
		return err
	}
	stmt, release, err := s.prepareSimple(text)
	if err != nil {
		return err
	}
	// An uncached simple-query statement is not retained, so its plan is
	// released as soon as the rows are gone; a borrowed cache hit runs
	// under a no-op release instead.
	defer release()
	s.planShape(text, stmt)

	if stmt.kind == kindEmpty {
		s.w.emptyQueryResponse()
		return nil
	}
	p := s.simplePortal
	if p == nil {
		p = new(portal)
		s.simplePortal = p
	}
	p.session, p.stmt = s, stmt
	defer func() { p.release(); *p = portal{} }()
	if (stmt.runtime != nil && stmt.runtime.NumParams() != 0) ||
		((stmt.kind == kindPGNotify || stmt.kind == kindSettingSelect) && stmt.wireParams != 0) {
		return newError(sqlstateSyntaxError,
			"a statement with placeholders cannot be run through the simple query "+
				"protocol; use Parse and Bind, which every client library exposes")
	}
	if stmt.kind == kindExecute {
		return s.executeSQLExecute(p, 0, true)
	}
	if len(stmt.cols) != 0 && !(stmt.kind == kindFetch && stmt.cursor != nil) {
		if err := s.w.preparedRowDescription(stmt, nil); err != nil {
			return err
		}
	}
	return s.execute(p, 0)
}

// runShaped is runSimple with the plan of another statement of its shape. It
// reports false when there is none, or when text has a value that only its own
// plan reads, such as 'today' or one that is wrong.
func (s *session) runShaped(text string) (bool, error) {
	stmt := s.shaped(text)
	if stmt == nil {
		return false, nil
	}
	p := s.sparePortal
	s.sparePortal = nil
	if p == nil {
		p = new(portal)
	}
	defer s.recyclePortal(p)
	if s.bindShape(p, stmt, text) != nil {
		return false, nil
	}
	if len(stmt.cols) != 0 {
		if err := s.w.preparedRowDescription(stmt, nil); err != nil {
			return true, err
		}
	}
	return true, s.shapeError(s.execute(p, 0), text)
}

// shapeError points err into the text of the statement that ran. When a shaped
// statement fails on a leading literal cast/range error whose parameterized
// stmt.sql ($1) failed extractLeadingLiteralCast, re-format from pg.cause
// against text while preserving parameter redaction for non-literal casts.
func (s *session) shapeError(err error, text string) error {
	var pg *pgError
	if !errors.As(err, &pg) || pg == nil {
		return err
	}
	if reformatted := reformatShapedLiteralCastError(pg, text); reformatted != nil {
		return reformatted
	}
	if pg.position != 0 {
		pg.position = s.shape.position(pg.position-1) + 1
	}
	return err
}

var runtimeStaticTags = [...]string{
	sqlast.KindCreateTable:             "CREATE TABLE",
	sqlast.KindCreateIndex:             "CREATE INDEX",
	sqlast.KindAlterTable:              "ALTER TABLE",
	sqlast.KindDropTable:               "DROP TABLE",
	sqlast.KindTruncate:                "TRUNCATE TABLE",
	sqlast.KindDropIndex:               "DROP INDEX",
	sqlast.KindRefreshMaterializedView: "REFRESH MATERIALIZED VIEW",
	sqlast.KindAnalyze:                 "ANALYZE",
	sqlast.KindCreateRole:              "CREATE ROLE",
	sqlast.KindAlterRole:               "ALTER ROLE",
	sqlast.KindDropRole:                "DROP ROLE",
	sqlast.KindGrant:                   "GRANT",
	sqlast.KindRevoke:                  "REVOKE",
	sqlast.KindSetRole:                 "SET",
	sqlast.KindResetRole:               "RESET",
	sqlast.KindCreateSequence:          "CREATE SEQUENCE",
	sqlast.KindAlterSequence:           "ALTER SEQUENCE",
	sqlast.KindDropSequence:            "DROP SEQUENCE",
	sqlast.KindCreateExtension:         "CREATE EXTENSION",
	sqlast.KindDropExtension:           "DROP EXTENSION",
	sqlast.KindCreateProcedure:         "CREATE PROCEDURE",
	sqlast.KindDropProcedure:           "DROP PROCEDURE",
	sqlast.KindCreatePropertyGraph:     "CREATE PROPERTY GRAPH",
	sqlast.KindDropPropertyGraph:       "DROP PROPERTY GRAPH",
	sqlast.KindDo:                      "DO",
	sqlast.KindCloseCursor:             "CLOSE CURSOR",
	sqlast.KindCall:                    "CALL",
	sqlast.KindCreateFunction:          "CREATE FUNCTION",
	sqlast.KindDropFunction:            "DROP FUNCTION",
	sqlast.KindCreateTrigger:           "CREATE TRIGGER",
	sqlast.KindDropTrigger:             "DROP TRIGGER",
	sqlast.KindComment:                 "COMMENT",
}

func appendRuntimeCommandTag(dst []byte, kind sqlast.Kind, rows int64, src string) []byte {
	switch kind {
	case sqlast.KindInsert:
		return strconv.AppendInt(append(dst, "INSERT 0 "...), rows, 10)
	case sqlast.KindUpdate:
		return strconv.AppendInt(append(dst, "UPDATE "...), rows, 10)
	case sqlast.KindDelete:
		return strconv.AppendInt(append(dst, "DELETE "...), rows, 10)
	case sqlast.KindMerge:
		return strconv.AppendInt(append(dst, "MERGE "...), rows, 10)
	case sqlast.KindFetch:
		return strconv.AppendInt(append(dst, "FETCH "...), rows, 10)
	case sqlast.KindCreateView:
		if isMaterializedViewSQL(src) {
			return append(dst, "CREATE MATERIALIZED VIEW"...)
		}
		return append(dst, "CREATE VIEW"...)
	case sqlast.KindDropView:
		if isMaterializedViewSQL(src) {
			return append(dst, "DROP MATERIALIZED VIEW"...)
		}
		return append(dst, "DROP VIEW"...)
	case sqlast.KindAlterSetting:
		return append(dst, alterSettingTag(src)...)
	case sqlast.KindMove:
		return strconv.AppendInt(append(dst, "MOVE "...), rows, 10)
	case sqlast.KindAlterOwner:
		if isMaterializedViewAlterSQL(src) {
			return append(dst, "ALTER MATERIALIZED VIEW"...)
		}
		if isViewAlterSQL(src) {
			return append(dst, "ALTER VIEW"...)
		}
		return append(dst, "ALTER FUNCTION"...)
	}
	if int(kind) < len(runtimeStaticTags) {
		if tag := runtimeStaticTags[kind]; tag != "" {
			return append(dst, tag...)
		}
	}
	return append(dst, kind.String()...)
}

func isSessionControlSQLWord(word string) bool {
	switch len(word) {
	case 4:
		return eqFoldASCIIUpper(word, "MOVE")
	case 5:
		return eqFoldASCIIUpper(word, "FETCH") || eqFoldASCIIUpper(word, "CLOSE")
	case 7:
		return eqFoldASCIIUpper(word, "PREPARE") || eqFoldASCIIUpper(word, "EXECUTE") || eqFoldASCIIUpper(word, "DECLARE")
	case 10:
		return eqFoldASCIIUpper(word, "DEALLOCATE")
	default:
		return false
	}
}

func isCatalogDDLWord(word string) bool {
	switch len(word) {
	case 4:
		return eqFoldASCIIUpper(word, "DROP")
	case 5:
		return eqFoldASCIIUpper(word, "ALTER") || eqFoldASCIIUpper(word, "GRANT")
	case 6:
		return eqFoldASCIIUpper(word, "CREATE") || eqFoldASCIIUpper(word, "REVOKE")
	case 7:
		return eqFoldASCIIUpper(word, "REFRESH") || eqFoldASCIIUpper(word, "ANALYZE") || eqFoldASCIIUpper(word, "ANALYSE")
	case 8:
		return eqFoldASCIIUpper(word, "TRUNCATE")
	default:
		return false
	}
}

func hasLeadingTwoWords(src, first, second string) bool {
	if src == "" {
		return false
	}
	sc := newScanner(src, nil)
	return eqFoldASCIIUpper(sc.word(), first) && eqFoldASCIIUpper(sc.word(), second)
}

func isMaterializedViewAlterSQL(src string) bool {
	return hasLeadingTwoWords(src, "ALTER", "MATERIALIZED")
}

func isViewAlterSQL(src string) bool {
	return hasLeadingTwoWords(src, "ALTER", "VIEW")
}

func isMaterializedViewSQL(src string) bool {
	if src == "" {
		return false
	}
	sc := newScanner(src, nil)
	first := sc.word()
	return (eqFoldASCIIUpper(first, "CREATE") || eqFoldASCIIUpper(first, "DROP")) && eqFoldASCIIUpper(sc.word(), "MATERIALIZED")
}

func isSetRoleNoneSQL(src string) bool {
	sc := newScanner(src, nil)
	if !eqFoldASCIIUpper(sc.word(), "SET") || !eqFoldASCIIUpper(sc.word(), "ROLE") {
		return false
	}
	target := sc.word()
	return eqFoldASCIIUpper(target, "NONE") || eqFoldASCIIUpper(target, "DEFAULT")
}

func isTempTableDDLText(src string) bool {
	sc := newScanner(src, nil)
	first := sc.word()
	switch {
	case eqFoldASCIIUpper(first, "CREATE"):
		next := sc.word()
		if eqFoldASCIIUpper(next, "LOCAL") || eqFoldASCIIUpper(next, "GLOBAL") {
			next = sc.word()
		}
		if eqFoldASCIIUpper(next, "TEMP") || eqFoldASCIIUpper(next, "TEMPORARY") {
			return eqFoldASCIIUpper(sc.word(), "TABLE")
		}
		if eqFoldASCIIUpper(next, "TABLE") {
			w := sc.word()
			if eqFoldASCIIUpper(w, "IF") {
				_ = sc.word() // NOT
				_ = sc.word() // EXISTS
				w = sc.word()
			}
			return eqFoldASCIIUpper(w, "PG_TEMP") && sc.symbol('.')
		}
	case eqFoldASCIIUpper(first, "DROP"), eqFoldASCIIUpper(first, "ALTER"), eqFoldASCIIUpper(first, "TRUNCATE"):
		next := sc.word()
		if eqFoldASCIIUpper(next, "TABLE") {
			next = sc.word()
		}
		if eqFoldASCIIUpper(next, "IF") {
			_ = sc.word() // EXISTS
			next = sc.word()
		}
		return eqFoldASCIIUpper(next, "PG_TEMP") && sc.symbol('.')
	}
	return false
}

func runtimeKindIsDDL(kind sqlast.Kind) bool {
	switch kind {
	case sqlast.KindCreateTable, sqlast.KindCreateIndex, sqlast.KindAlterTable, sqlast.KindDropTable,
		sqlast.KindTruncate, sqlast.KindDropIndex,
		sqlast.KindCreateView, sqlast.KindDropView, sqlast.KindRefreshMaterializedView,
		sqlast.KindAnalyze,
		sqlast.KindCreateRole, sqlast.KindAlterRole, sqlast.KindDropRole,
		sqlast.KindGrant, sqlast.KindRevoke,
		sqlast.KindCreateSequence, sqlast.KindAlterSequence, sqlast.KindDropSequence,
		sqlast.KindCreateExtension, sqlast.KindDropExtension,
		sqlast.KindCreateFunction, sqlast.KindDropFunction, sqlast.KindCreateProcedure, sqlast.KindDropProcedure,
		sqlast.KindCreateTrigger, sqlast.KindDropTrigger,
		sqlast.KindComment, sqlast.KindAlterOwner,
		sqlast.KindCreatePropertyGraph, sqlast.KindDropPropertyGraph:
		return true
	default:
		return false
	}
}

// executeFixed serves rows from a result this package produced itself.
func (s *session) executeFixed(p *portal, limit int32) error {
	fixed := p.stmt.fixed
	if p.stmt.showTransaction != "" {
		var err error
		if fixed, err = s.showResult(p.stmt.showTransaction); err != nil {
			return err
		}
	}
	if fixed.eval != nil {
		if p.discoveryRows == nil {
			p.discoveryRows = &fixedResult{
				cols: fixed.cols,
				rows: fixed.eval(),
				tag:  fixed.tag,
			}
		}
		fixed = p.discoveryRows
	}
	if fixed.discovery != nil || fixed.liveJobs != nil {
		if p.discoveryRows == nil {
			var result *fixedResult
			var err error
			if fixed.liveJobs != nil {
				// Each bound portal sees current job state. Suspended portals
				// continue reading their own snapshot on subsequent Execute calls.
				var ok bool
				result, ok, err = s.virtualCatalogRows(*fixed.liveJobs, false)
				if err == nil && !ok {
					return newError(sqlstateInternalError, "job directory unavailable")
				}
			} else {
				result, err = s.executeDiscovery(fixed.discovery, p.args)
			}
			if err != nil {
				return err
			}
			charge := 16*cap(result.rows.vals) + 8*cap(result.rows.valid)
			for i, v := range result.rows.vals {
				if result.rows.isValid(i) {
					charge += len(v)
				}
			}
			if charge > maxPortalBytes-s.portalBytes {
				return newError(sqlstateProgramLimitExceeded, "catalog discovery exceeds the session portal budget")
			}
			if cur, ok := s.portals.get(p.name); ok && cur == p {
				p.retainedBytes += charge
				s.portalBytes += charge
			}
			p.discoveryRows = result
		}
		fixed = p.discoveryRows
	}
	sent := 0
	ncols := fixed.rows.ncols
	for p.row < fixed.rows.nrows {
		if s.takeCancel() {
			return s.queryCanceledError()
		}
		if limit > 0 && int32(sent) >= limit {
			s.w.portalSuspended()
			return nil
		}
		off := p.row * ncols
		if err := s.w.fixedRow(fixed.cols, fixed.rows.vals[off:off+ncols], fixed.rows.valid, off, p.formats); err != nil {
			return err
		}
		p.row++
		sent++
	}
	if s.takeCancel() {
		return s.queryCanceledError()
	}
	for _, msg := range fixed.notices {
		s.w.noticeResponse("NOTICE", "00000", msg)
	}
	s.w.commandComplete(fixed.tag)
	return nil
}
