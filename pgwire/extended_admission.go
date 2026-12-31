package pgwire

import (
	"fmt"
	"slices"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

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
	directIdleWrite := !sessionLocal && directAutocommit(s.sql) && s.sql.State() == sqldriver.SessionIdle && kind != sqlast.KindSelect && s.defaultTransactionMode().autocommits()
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
		if directAutocommit(s.sql) && (kind == sqlast.KindSelect || s.defaultTransactionMode().autocommits()) {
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
