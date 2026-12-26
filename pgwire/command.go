package pgwire

import (
	"strings"

	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

// The layer in front of the SQL engine: statement splitting, statement
// classification, run-time parameters, and the small fixed result sets a
// driver's startup handshake asks for.
//
// # Why classification happens before parsing
//
// The unified SQL front end parses the bounded SELECT, stored-row mutation,
// and catalog DDL surface. Protocol-only session commands and transaction
// aliases still need routing before that parse. Missing SQL features do not:
// all non-protocol statement kinds reach the shared SQL front end, whose typed
// FeatureNotSupportedError keeps 0A000 and 42601 stable across pgwire and
// database/sql. See pgerror.go.
//
// # Why an unsupported SET is refused
//
// A run-time parameter that this server accepts and ignores is a parameter the
// client believes is in effect. For most of PostgreSQL's parameters that is
// harmless here only because the feature they govern does not exist: there is
// no float this server formats, so extra_float_digits cannot change a result;
// no timestamp, so TimeZone cannot; no date, so DateStyle cannot. Those are
// accepted, and each entry in the table in command_params.go records which of
// those arguments makes it safe.
//
// Other namespaces are refused: public is the only wire namespace, resolving
// directly to the stored catalog. statement_timeout,
// idle_in_transaction_session_timeout and idle_session_timeout are enforced
// per statement, per idle transaction window and per idle wait outside a
// transaction, respectively. Silent acceptance of an unenforced
// parameter would make a client misread its own configuration, which is
// exactly the outcome a silent accept is worse than an error for.

// A statementKind is what the leading keyword says a statement is.
type statementKind int

const (
	// kindSelect is handed to the SQL front end.
	kindSelect statementKind = iota
	// kindCatalogSQL is stored-row DML or catalog DDL. The shared typed SQL
	// runtime parses the precise bounded subset and supplies DDL/DML semantics.
	kindCatalogSQL
	kindBegin
	kindCommit
	kindRollback
	// kindSavepoint is SAVEPOINT name.
	kindSavepoint
	// kindReleaseSavepoint is RELEASE [SAVEPOINT] name.
	kindReleaseSavepoint
	// kindRollbackToSavepoint is ROLLBACK TO [SAVEPOINT] name. It is distinct
	// from kindRollback so a failed transaction can recover without ending.
	kindRollbackToSavepoint
	// kindEmpty is a statement with no tokens: whitespace, comments, or a bare
	// semicolon. The protocol has its own reply for it.
	kindEmpty
	kindSet
	kindReset
	kindShow
	kindDiscard
	kindDeallocate
	kindCopy
	kindListen
	kindUnlisten
	kindNotify
	kindPGNotify
	// kindSettingSelect is a SELECT whose list is set_config and
	// current_setting calls (settings.go).
	kindSettingSelect
	// kindUnknown is a leading token that is not a statement keyword at all,
	// which is a syntax error rather than a missing feature.
	kindUnknown
)

// unsupportedStatementReason maps a leading keyword onto the feature it needs
// and this server does not have. Every entry is a deliberate refusal with a
// reason a reader of the message can act on, which is the whole reason the
// switch exists instead of a default branch saying "unsupported statement".
func unsupportedStatementReason(upper string) string {
	switch upper {
	case "REPLACE":
		return "REPLACE is not supported; INSERT into an existing key is refused, and deliberate overwrites use UPDATE"
	case "VACUUM", "REINDEX", "CLUSTER":
		return "storage maintenance is the owning application's, not a client's"
	case "PREPARE":
		return "SQL-level PREPARE is not supported: use the extended query protocol's Parse message, which every client library exposes"
	case "EXECUTE":
		return "SQL-level EXECUTE is not supported: use the extended query protocol's Bind and Execute messages"
	case "DECLARE", "MOVE":
		return "cursors are not supported: the extended query protocol's portals are the row-at-a-time mechanism here"
	case "LOCK":
		return "there is no lock manager: readers never block and there is nothing to lock against"
	default:
		return ""
	}
}

// classify reports what kind of statement src is, from its leading keyword.
// The second result is a specific refusal or syntax-error message when one is
// available.
func classify(src string) (statementKind, string) {
	kind, reason, _ := classifyCancelable(src, nil)
	return kind, reason
}

func eqUpperASCII(s, upper string) bool { return eqFoldASCIIUpper(s, upper) }

func classifyWord(word string, s *scanner) (statementKind, string) {
	switch len(word) {
	case 0:
		return kindEmpty, ""
	case 2:
		if eqUpperASCII(word, "DO") {
			return kindCatalogSQL, ""
		}
	case 3:
		switch {
		case eqUpperASCII(word, "SET"):
			if eqUpperASCII(s.word(), "ROLE") {
				// Distinguish SQL `SET ROLE <name|NONE|DEFAULT>` from GUC
				// assignment `SET role = <val>` / `SET role TO <val>`.
				if !s.symbol('=') && !eqUpperASCII(s.peekWord(), "TO") {
					return kindCatalogSQL, ""
				}
			}
			return kindSet, ""
		case eqUpperASCII(word, "END"):
			return kindCommit, ""
		}
	case 4:
		switch {
		case eqUpperASCII(word, "WITH"):
			return kindSelect, ""
		case eqUpperASCII(word, "DROP"), eqUpperASCII(word, "CALL"):
			return kindCatalogSQL, ""
		case eqUpperASCII(word, "SHOW"):
			return kindShow, ""
		case eqUpperASCII(word, "COPY"):
			return kindCopy, ""
		case eqUpperASCII(word, "MOVE"):
			return kindCatalogSQL, unsupportedStatementReason("MOVE")
		case eqUpperASCII(word, "LOCK"):
			return kindCatalogSQL, unsupportedStatementReason("LOCK")
		}
	case 5:
		switch {
		case eqUpperASCII(word, "TABLE"):
			return kindSelect, ""
		case eqUpperASCII(word, "MERGE"), eqUpperASCII(word, "ALTER"),
			eqUpperASCII(word, "GRANT"), eqUpperASCII(word, "FETCH"),
			eqUpperASCII(word, "CLOSE"):
			return kindCatalogSQL, ""
		case eqUpperASCII(word, "BEGIN"), eqUpperASCII(word, "START"):
			return kindBegin, ""
		case eqUpperASCII(word, "ABORT"):
			return kindRollback, ""
		case eqUpperASCII(word, "RESET"):
			if eqUpperASCII(s.peekWord(), "ROLE") {
				return kindCatalogSQL, ""
			}
			return kindReset, ""
		}
	case 6:
		switch {
		case eqUpperASCII(word, "SELECT"), eqUpperASCII(word, "VALUES"):
			return kindSelect, ""
		case eqUpperASCII(word, "INSERT"), eqUpperASCII(word, "UPDATE"),
			eqUpperASCII(word, "DELETE"), eqUpperASCII(word, "CREATE"),
			eqUpperASCII(word, "REVOKE"):
			return kindCatalogSQL, ""
		case eqUpperASCII(word, "COMMIT"):
			return kindCommit, ""
		case eqUpperASCII(word, "NOTIFY"):
			return kindNotify, ""
		case eqUpperASCII(word, "LISTEN"):
			return kindListen, ""
		case eqUpperASCII(word, "VACUUM"):
			return kindCatalogSQL, unsupportedStatementReason("VACUUM")
		}
	case 7:
		switch {
		case eqUpperASCII(word, "EXPLAIN"):
			return kindSelect, ""
		case eqUpperASCII(word, "COMMENT"), eqUpperASCII(word, "REFRESH"),
			eqUpperASCII(word, "ANALYZE"), eqUpperASCII(word, "ANALYSE"):
			return kindCatalogSQL, ""
		case eqUpperASCII(word, "RELEASE"):
			return kindReleaseSavepoint, ""
		case eqUpperASCII(word, "DISCARD"):
			return kindDiscard, ""
		case eqUpperASCII(word, "REPLACE"):
			return kindCatalogSQL, unsupportedStatementReason("REPLACE")
		case eqUpperASCII(word, "REINDEX"):
			return kindCatalogSQL, unsupportedStatementReason("REINDEX")
		case eqUpperASCII(word, "CLUSTER"):
			return kindCatalogSQL, unsupportedStatementReason("CLUSTER")
		case eqUpperASCII(word, "PREPARE"):
			return kindCatalogSQL, unsupportedStatementReason("PREPARE")
		case eqUpperASCII(word, "EXECUTE"):
			return kindCatalogSQL, unsupportedStatementReason("EXECUTE")
		case eqUpperASCII(word, "DECLARE"):
			return kindCatalogSQL, unsupportedStatementReason("DECLARE")
		}
	case 8:
		switch {
		case eqUpperASCII(word, "ROLLBACK"):
			// ROLLBACK TO is a savepoint command, not a transaction-ending
			// ROLLBACK. Peek before committing the kind so chained-transaction
			// and bare-ROLLBACK parsing stay on the terminal path.
			if eqUpperASCII(s.peekWord(), "TO") {
				return kindRollbackToSavepoint, ""
			}
			return kindRollback, ""
		case eqUpperASCII(word, "TRUNCATE"):
			return kindCatalogSQL, ""
		case eqUpperASCII(word, "UNLISTEN"):
			return kindUnlisten, ""
		}
	case 9:
		if eqUpperASCII(word, "SAVEPOINT") {
			return kindSavepoint, ""
		}
	case 10:
		if eqUpperASCII(word, "DEALLOCATE") {
			return kindDeallocate, ""
		}
	}
	return kindCatalogSQL, ""
}

func classifyCancelable(
	src string,
	check func() error,
) (statementKind, string, error) {
	s := newScanner(src, check)
	word := s.word()
	if s.cancelErr != nil {
		return kindUnknown, "", s.cancelErr
	}
	if s.malformed {
		return kindUnknown, "unterminated block comment", nil
	}
	// A parenthesized query expression has no leading keyword at this protocol
	// layer. Route it through the SELECT path and let the real SQL parser prove
	// that the parentheses contain a valid grouped set expression. Treating the
	// scanner's empty word as empty SQL would emit EmptyQueryResponse for valid
	// `(SELECT ...) UNION ...` text and bypass every typed/positioned diagnostic.
	if word == "" && s.pos < len(s.src) && s.src[s.pos] == '(' {
		return kindSelect, "", nil
	}
	kind, reason := classifyWord(word, &s)
	return kind, reason, nil
}

type transactionMode struct {
	readOnly  bool
	isolation sqldriver.IsolationLevel
	// uncommitted labels ISOLATION LEVEL READ UNCOMMITTED. As in PostgreSQL
	// it runs as READ COMMITTED (isolation holds that), but it is a level of
	// its own for SHOW transaction_isolation and for SET TRANSACTION's
	// "before any query" check.
	uncommitted bool
	// accessSet records that the list named READ ONLY or READ WRITE: BEGIN
	// READ WRITE overrides default_transaction_read_only = on.
	accessSet bool
	// deferrableSet records that the list named [NOT] DEFERRABLE, and
	// deferrable which one.
	deferrableSet bool
	deferrable    bool
}

// isolationName is a transaction's isolation level as SHOW
// transaction_isolation spells it.
func isolationName(level sqldriver.IsolationLevel, uncommitted bool) string {
	switch {
	case uncommitted:
		return "read uncommitted"
	case level == sqldriver.IsolationRepeatableRead:
		return "repeatable read"
	case level == sqldriver.IsolationSerializable:
		return "serializable"
	}
	return "read committed"
}

// parseIsolationName reads an isolation level as default_transaction_isolation
// and transaction_isolation spell it.
func parseIsolationName(value string) (level sqldriver.IsolationLevel, uncommitted, ok bool) {
	v := strings.TrimSpace(strings.Trim(value, "'\""))
	switch {
	case eqUpperASCII(v, "READ UNCOMMITTED"):
		return sqldriver.IsolationReadCommitted, true, true
	case eqUpperASCII(v, "READ COMMITTED"):
		return sqldriver.IsolationReadCommitted, false, true
	case eqUpperASCII(v, "REPEATABLE READ"):
		return sqldriver.IsolationRepeatableRead, false, true
	case eqUpperASCII(v, "SERIALIZABLE"):
		return sqldriver.IsolationSerializable, false, true
	}
	return sqldriver.IsolationDefault, false, false
}

// parseTransactionCommandCancelable admits the transaction grammar implemented
// by the typed runtime and returns every mode explicitly so none can be
// accepted and then silently ignored.
func parseTransactionCommandCancelable(
	src string,
	kind statementKind,
	check func() error,
) (modeResult transactionMode, err error) {
	s := newScanner(src, check)
	defer func() {
		if s.cancelErr != nil {
			modeResult = transactionMode{}
			err = s.cancelErr
		}
	}()
	mode := transactionMode{}
	leading := s.word()
	switch kind {
	case kindBegin:
		// IsolationDefault leaves the level to default_transaction_isolation.
		if eqUpperASCII(leading, "START") {
			if !eqUpperASCII(s.word(), "TRANSACTION") {
				return transactionMode{}, newError(sqlstateSyntaxError,
					"START must be followed by TRANSACTION")
			}
		} else if next := s.peekWord(); eqUpperASCII(next, "WORK") ||
			eqUpperASCII(next, "TRANSACTION") {
			s.word()
		}
		if _, _, err := parseTransactionModes(&s, &mode, "BEGIN"); err != nil {
			return transactionMode{}, err
		}
		return mode, nil
	case kindCommit, kindRollback:
		if next := s.peekWord(); eqUpperASCII(next, "WORK") ||
			eqUpperASCII(next, "TRANSACTION") {
			s.word()
		}
	default:
		return transactionMode{}, newError(sqlstateInternalError, "invalid transaction command kind")
	}
	if !s.atEnd() {
		// SAVEPOINT / RELEASE / ROLLBACK TO are classified separately. What
		// remains here is AND CHAIN and other trailing modes this server
		// refuses rather than silently ignore.
		return transactionMode{}, newError(sqlstateFeatureNotSupported,
			"chained transactions and additional transaction modes are not supported")
	}
	return mode, nil
}

// parseTransactionModes reads the transaction_mode list shared by BEGIN,
// SET TRANSACTION, and SET SESSION CHARACTERISTICS AS TRANSACTION through the
// end of the statement. It reports which modes were named, so a SET can change
// only those. The accepted modes are exactly BEGIN's: every statement that
// sets a transaction mode admits the same set. As in PostgreSQL's grammar the
// commas are optional and a mode named again replaces the earlier one.
func parseTransactionModes(s *scanner, mode *transactionMode, statement string) (seenIsolation, seenAccess bool, err error) {
	afterComma := false
	for {
		next := s.peekWord()
		switch {
		case next == "":
			if afterComma || !s.atEnd() {
				return false, false, newError(sqlstateSyntaxError,
					"malformed "+statement+" transaction mode")
			}
			return seenIsolation, seenAccess, nil
		case eqUpperASCII(next, "READ"):
			s.word()
			access := s.word()
			isOnly := eqUpperASCII(access, "ONLY")
			if !isOnly && !eqUpperASCII(access, "WRITE") {
				return false, false, newError(sqlstateSyntaxError,
					"READ must be followed by ONLY or WRITE")
			}
			seenAccess = true
			mode.accessSet = true
			mode.readOnly = isOnly
			afterComma = s.symbol(',')
		case eqUpperASCII(next, "ISOLATION"):
			s.word()
			if !eqUpperASCII(s.word(), "LEVEL") {
				return false, false, newError(sqlstateSyntaxError,
					"ISOLATION must be followed by LEVEL and an isolation mode")
			}
			mode.uncommitted = false
			switch level := s.word(); {
			case eqUpperASCII(level, "READ"):
				switch next := s.word(); {
				case eqUpperASCII(next, "COMMITTED"):
					mode.isolation = sqldriver.IsolationReadCommitted
				case eqUpperASCII(next, "UNCOMMITTED"):
					mode.isolation = sqldriver.IsolationReadCommitted
					mode.uncommitted = true
				default:
					return false, false, newError(sqlstateSyntaxError,
						"READ must be followed by COMMITTED or UNCOMMITTED")
				}
			case eqUpperASCII(level, "REPEATABLE"):
				if !eqUpperASCII(s.word(), "READ") {
					return false, false, newError(sqlstateSyntaxError,
						"REPEATABLE must be followed by READ")
				}
				mode.isolation = sqldriver.IsolationRepeatableRead
			case eqUpperASCII(level, "SERIALIZABLE"):
				mode.isolation = sqldriver.IsolationSerializable
			default:
				return false, false, newError(sqlstateSyntaxError,
					"ISOLATION LEVEL must be followed by READ UNCOMMITTED, READ COMMITTED, REPEATABLE READ, or SERIALIZABLE")
			}
			seenIsolation = true
			afterComma = s.symbol(',')
		case eqUpperASCII(next, "DEFERRABLE"), eqUpperASCII(next, "NOT"):
			s.word()
			isNot := eqUpperASCII(next, "NOT")
			if isNot && !eqUpperASCII(s.word(), "DEFERRABLE") {
				return false, false, newError(sqlstateSyntaxError,
					"NOT must be followed by DEFERRABLE")
			}
			mode.deferrableSet = true
			mode.deferrable = !isNot
			afterComma = s.symbol(',')
		default:
			return false, false, newError(sqlstateSyntaxError,
				"malformed "+statement+" transaction mode")
		}
	}
}

// parseSavepointCommandCancelable admits SAVEPOINT, RELEASE [SAVEPOINT], and
// ROLLBACK TO [SAVEPOINT] name. The name is a bare identifier; quoted names
// and parameters are outside this surface.
func parseSavepointCommandCancelable(
	src string,
	kind statementKind,
	check func() error,
) (nameResult string, err error) {
	s := newScanner(src, check)
	defer func() {
		if s.cancelErr != nil {
			nameResult = ""
			err = s.cancelErr
		}
	}()
	switch kind {
	case kindSavepoint:
		if !eqUpperASCII(s.word(), "SAVEPOINT") {
			return "", newError(sqlstateSyntaxError, "expected SAVEPOINT")
		}
		name := s.word()
		if name == "" {
			return "", newError(sqlstateSyntaxError, "SAVEPOINT requires a name")
		}
		if !s.atEnd() {
			return "", newError(sqlstateSyntaxError, "malformed SAVEPOINT command")
		}
		return name, nil
	case kindReleaseSavepoint:
		if !eqUpperASCII(s.word(), "RELEASE") {
			return "", newError(sqlstateSyntaxError, "expected RELEASE")
		}
		if eqUpperASCII(s.peekWord(), "SAVEPOINT") {
			s.word()
		}
		name := s.word()
		if name == "" {
			return "", newError(sqlstateSyntaxError, "RELEASE requires a savepoint name")
		}
		if !s.atEnd() {
			return "", newError(sqlstateSyntaxError, "malformed RELEASE command")
		}
		return name, nil
	case kindRollbackToSavepoint:
		if !eqUpperASCII(s.word(), "ROLLBACK") {
			return "", newError(sqlstateSyntaxError, "expected ROLLBACK")
		}
		if !eqUpperASCII(s.word(), "TO") {
			return "", newError(sqlstateSyntaxError, "ROLLBACK TO requires TO")
		}
		if eqUpperASCII(s.peekWord(), "SAVEPOINT") {
			s.word()
		}
		name := s.word()
		if name == "" {
			return "", newError(sqlstateSyntaxError, "ROLLBACK TO requires a savepoint name")
		}
		if !s.atEnd() {
			return "", newError(sqlstateSyntaxError, "malformed ROLLBACK TO command")
		}
		return name, nil
	default:
		return "", newError(sqlstateInternalError, "invalid savepoint command kind")
	}
}

func isSavepointCommandKind(kind statementKind) bool {
	switch kind {
	case kindSavepoint, kindReleaseSavepoint, kindRollbackToSavepoint:
		return true
	default:
		return false
	}
}

// takesSnapshot reports whether a statement of this kind takes the open
// transaction's first snapshot, after which SET TRANSACTION may no longer
// change its isolation level, make it read-write, or set DEFERRABLE. It
// follows PostgreSQL's PlannedStmtRequiresSnapshot: transaction control,
// SET, RESET, SHOW, LISTEN, UNLISTEN and NOTIFY take none; every query,
// including one this server answers itself, does, and so does DEALLOCATE.
// DISCARD cannot run inside a block at all.
func (kind statementKind) takesSnapshot() bool {
	switch kind {
	case kindEmpty, kindBegin, kindCommit, kindRollback,
		kindSavepoint, kindReleaseSavepoint, kindRollbackToSavepoint,
		kindSet, kindReset, kindShow, kindDiscard,
		kindListen, kindUnlisten, kindNotify:
		return false
	default:
		return true
	}
}

func isTransactionCommandKind(kind statementKind) bool {
	switch kind {
	case kindBegin, kindCommit, kindRollback,
		kindSavepoint, kindReleaseSavepoint, kindRollbackToSavepoint:
		return true
	default:
		return false
	}
}
