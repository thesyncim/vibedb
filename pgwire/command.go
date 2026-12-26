package pgwire

import (
	"context"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/thesyncim/vibedb/internal/settings"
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
// accepted, and each entry in the table below records which of those arguments
// makes it safe.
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

// eqUpperASCII reports whether s equals upper (an ASCII uppercase literal)
// under ASCII case folding without allocating.
func eqUpperASCII(s, upper string) bool {
	if len(s) != len(upper) {
		return false
	}
	for i := range len(s) {
		c := s[i]
		if c >= 'a' && c <= 'z' {
			c -= 'a' - 'A'
		}
		if c != upper[i] {
			return false
		}
	}
	return true
}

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

// parseTransactionCommand admits the transaction grammar implemented by the
// typed runtime and returns every mode explicitly so none can be accepted and
// then silently ignored.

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
		if strings.EqualFold(leading, "START") {
			if !strings.EqualFold(s.word(), "TRANSACTION") {
				return transactionMode{}, newError(sqlstateSyntaxError,
					"START must be followed by TRANSACTION")
			}
		} else if next := s.peekWord(); strings.EqualFold(next, "WORK") ||
			strings.EqualFold(next, "TRANSACTION") {
			s.word()
		}
		if _, _, err := parseTransactionModes(&s, &mode, "BEGIN"); err != nil {
			return transactionMode{}, err
		}
		return mode, nil
	case kindCommit:
		if next := s.peekWord(); strings.EqualFold(next, "WORK") ||
			strings.EqualFold(next, "TRANSACTION") {
			s.word()
		}
	case kindRollback:
		if next := s.peekWord(); strings.EqualFold(next, "WORK") ||
			strings.EqualFold(next, "TRANSACTION") {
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
		case strings.EqualFold(next, "READ"):
			s.word()
			access := s.word()
			if !strings.EqualFold(access, "ONLY") && !strings.EqualFold(access, "WRITE") {
				return false, false, newError(sqlstateSyntaxError,
					"READ must be followed by ONLY or WRITE")
			}
			seenAccess = true
			mode.accessSet = true
			mode.readOnly = strings.EqualFold(access, "ONLY")
			afterComma = s.symbol(',')
		case strings.EqualFold(next, "ISOLATION"):
			s.word()
			if !strings.EqualFold(s.word(), "LEVEL") {
				return false, false, newError(sqlstateSyntaxError,
					"ISOLATION must be followed by LEVEL and an isolation mode")
			}
			mode.uncommitted = false
			switch level := s.word(); {
			case strings.EqualFold(level, "READ"):
				switch next := s.word(); {
				case strings.EqualFold(next, "COMMITTED"):
					mode.isolation = sqldriver.IsolationReadCommitted
				case strings.EqualFold(next, "UNCOMMITTED"):
					mode.isolation = sqldriver.IsolationReadCommitted
					mode.uncommitted = true
				default:
					return false, false, newError(sqlstateSyntaxError,
						"READ must be followed by COMMITTED or UNCOMMITTED")
				}
			case strings.EqualFold(level, "REPEATABLE"):
				if !strings.EqualFold(s.word(), "READ") {
					return false, false, newError(sqlstateSyntaxError,
						"REPEATABLE must be followed by READ")
				}
				mode.isolation = sqldriver.IsolationRepeatableRead
			case strings.EqualFold(level, "SERIALIZABLE"):
				mode.isolation = sqldriver.IsolationSerializable
			default:
				return false, false, newError(sqlstateSyntaxError,
					"ISOLATION LEVEL must be followed by READ UNCOMMITTED, READ COMMITTED, REPEATABLE READ, or SERIALIZABLE")
			}
			seenIsolation = true
			afterComma = s.symbol(',')
		case strings.EqualFold(next, "DEFERRABLE"), strings.EqualFold(next, "NOT"):
			s.word()
			if strings.EqualFold(next, "NOT") && !strings.EqualFold(s.word(), "DEFERRABLE") {
				return false, false, newError(sqlstateSyntaxError,
					"NOT must be followed by DEFERRABLE")
			}
			mode.deferrableSet = true
			mode.deferrable = !strings.EqualFold(next, "NOT")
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
		if !strings.EqualFold(s.word(), "SAVEPOINT") {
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
		if !strings.EqualFold(s.word(), "RELEASE") {
			return "", newError(sqlstateSyntaxError, "expected RELEASE")
		}
		if strings.EqualFold(s.peekWord(), "SAVEPOINT") {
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
		if !strings.EqualFold(s.word(), "ROLLBACK") {
			return "", newError(sqlstateSyntaxError, "expected ROLLBACK")
		}
		if !strings.EqualFold(s.word(), "TO") {
			return "", newError(sqlstateSyntaxError, "ROLLBACK TO requires TO")
		}
		if strings.EqualFold(s.peekWord(), "SAVEPOINT") {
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

const protocolCancelByteInterval = 4 << 10

func cancellationAt(
	check func() error,
	at int,
	next *int,
) error {
	if check == nil || at < *next {
		return nil
	}
	*next = at + protocolCancelByteInterval
	return check()
}

func indexByteCancelable(src string, needle byte, check func() error) (int, error) {
	if check == nil {
		return strings.IndexByte(src, needle), nil
	}
	next := 0
	for i := 0; i < len(src); i++ {
		if err := cancellationAt(check, i, &next); err != nil {
			return -1, err
		}
		if src[i] == needle {
			return i, nil
		}
	}
	return -1, nil
}

func indexStringCancelable(src, needle string, check func() error) (int, error) {
	if check == nil {
		return strings.Index(src, needle), nil
	}
	if needle == "" {
		if err := check(); err != nil {
			return -1, err
		}
		return 0, nil
	}
	for start := 0; start+len(needle) <= len(src); start += protocolCancelByteInterval {
		if err := check(); err != nil {
			return -1, err
		}
		end := min(len(src), start+protocolCancelByteInterval+len(needle)-1)
		if index := strings.Index(src[start:end], needle); index >= 0 {
			return start + index, nil
		}
	}
	return -1, nil
}

func trimSpaceCancelable(src string, check func() error) (string, error) {
	if check == nil {
		return strings.TrimSpace(src), nil
	}
	next := 0
	start := 0
	for start < len(src) {
		if err := cancellationAt(check, start, &next); err != nil {
			return "", err
		}
		r, size := utf8.DecodeRuneInString(src[start:])
		if !unicode.IsSpace(r) {
			break
		}
		start += size
	}
	next = 0
	end := len(src)
	for end > start {
		if err := cancellationAt(check, len(src)-end, &next); err != nil {
			return "", err
		}
		r, size := utf8.DecodeLastRuneInString(src[start:end])
		if !unicode.IsSpace(r) {
			break
		}
		end -= size
	}
	return src[start:end], nil
}

func validUTF8Cancelable(src string, check func() error) (bool, error) {
	if check == nil {
		return utf8.ValidString(src), nil
	}
	for start := 0; start < len(src); {
		if err := check(); err != nil {
			return false, err
		}
		end := min(len(src), start+protocolCancelByteInterval)
		if end < len(src) && !utf8.RuneStart(src[end]) {
			// Keep a valid multi-byte rune wholly inside the next chunk. A valid
			// encoding has at most UTFMax-1 continuation bytes; a longer run is
			// invalid and can be rejected by the ordinary validator immediately.
			boundary := end
			for boundary > start && end-boundary < utf8.UTFMax &&
				!utf8.RuneStart(src[boundary]) {
				boundary--
			}
			if utf8.RuneStart(src[boundary]) {
				end = boundary
			}
		}
		if end == start || !utf8.ValidString(src[start:end]) {
			return false, nil
		}
		start = end
	}
	return true, nil
}

// A scanner walks SQL text past whitespace and comments. It is the smallest
// thing that can answer "what is the first word" and "where does this statement
// end" without a second SQL parser, and it deliberately understands only the
// four lexical constructs this dialect has: '--' to end of line, '/* */',
// single-quoted strings with ” escaping, and double-quoted identifiers with ""
// escaping.
type scanner struct {
	src       string
	pos       int
	malformed bool
	check     func() error
	nextCheck int
	cancelErr error
}

func newScanner(src string, check func() error) scanner {
	return scanner{src: src, check: check}
}

func (s *scanner) canceledAt(at int) bool {
	if s.cancelErr != nil {
		return true
	}
	if err := cancellationAt(s.check, at, &s.nextCheck); err != nil {
		s.cancelErr = err
		return true
	}
	return false
}

// skip advances past whitespace and comments. Block comments do not nest here,
// matching this dialect's lexer.
func (s *scanner) skip() {
	for s.pos < len(s.src) {
		if s.canceledAt(s.pos) {
			return
		}
		c := s.src[s.pos]
		switch {
		case c == ' ' || c == '\t' || c == '\n' || c == '\r' || c == '\f' || c == '\v':
			s.pos++
		case c == '-' && s.pos+1 < len(s.src) && s.src[s.pos+1] == '-':
			i, err := indexByteCancelable(s.src[s.pos:], '\n', s.check)
			if err != nil {
				s.cancelErr = err
				return
			}
			if i < 0 {
				s.pos = len(s.src)
			} else {
				s.pos += i + 1
			}
		case c == '/' && s.pos+1 < len(s.src) && s.src[s.pos+1] == '*':
			i, err := indexStringCancelable(s.src[s.pos+2:], "*/", s.check)
			if err != nil {
				s.cancelErr = err
				return
			}
			if i < 0 {
				s.pos = len(s.src)
				s.malformed = true
			} else {
				s.pos += i + 4
			}
		default:
			return
		}
	}
}

// word returns the next bare identifier or keyword, or "" if the next token is
// not one.
func (s *scanner) word() string {
	s.skip()
	if s.cancelErr != nil {
		return ""
	}
	start := s.pos
	for s.pos < len(s.src) && isWordByte(s.src[s.pos]) {
		if s.canceledAt(s.pos) {
			return ""
		}
		s.pos++
	}
	return s.src[start:s.pos]
}

// parameterName returns the next run-time parameter name for SET, RESET, and
// SHOW: one or more identifiers joined by '.', each a bare word or a
// double-quoted identifier, as PostgreSQL's var_name grammar. A dotted name is
// a custom placeholder unless the registry provides it (see settings.go). A
// malformed name (a trailing or doubled dot, an unterminated quote) returns "".
func (s *scanner) parameterName() string {
	s.skip()
	if s.cancelErr != nil {
		return ""
	}
	first, ok := s.parameterNamePart()
	if !ok {
		return ""
	}
	if s.pos >= len(s.src) || s.src[s.pos] != '.' {
		return first
	}
	var stack [128]byte
	name := append(stack[:0], first...)
	for s.pos < len(s.src) && s.src[s.pos] == '.' {
		s.pos++
		part, ok := s.parameterNamePart()
		if !ok {
			return ""
		}
		name = append(name, '.')
		name = append(name, part...)
	}
	return string(name)
}

// parameterNamePart reads one identifier of a parameter name at the current
// position: a bare word, or a double-quoted identifier with "" escaping.
func (s *scanner) parameterNamePart() (string, bool) {
	if s.pos < len(s.src) && s.src[s.pos] == '"' {
		var stack [128]byte
		out := stack[:0]
		for i := s.pos + 1; i < len(s.src); i++ {
			if s.canceledAt(i) {
				return "", false
			}
			if s.src[i] != '"' {
				out = append(out, s.src[i])
				continue
			}
			if i+1 < len(s.src) && s.src[i+1] == '"' {
				out = append(out, '"')
				i++
				continue
			}
			s.pos = i + 1
			return string(out), len(out) > 0
		}
		return "", false
	}
	start := s.pos
	for s.pos < len(s.src) && isWordByte(s.src[s.pos]) {
		if s.canceledAt(s.pos) {
			return "", false
		}
		s.pos++
	}
	return s.src[start:s.pos], s.pos > start
}

// peekWord returns the next word without consuming it.
func (s *scanner) peekWord() string {
	save := s.pos
	saveNext := s.nextCheck
	w := s.word()
	s.pos = save
	if s.cancelErr == nil {
		s.nextCheck = saveNext
	}
	return w
}

// symbol consumes c if it is the next non-space byte.
func (s *scanner) symbol(c byte) bool {
	s.skip()
	if s.cancelErr != nil {
		return false
	}
	if s.pos < len(s.src) && s.src[s.pos] == c {
		s.pos++
		return true
	}
	return false
}

// atEnd reports whether only whitespace, comments, and an optional trailing
// semicolon remain.
func (s *scanner) atEnd() bool {
	s.skip()
	if s.malformed || s.cancelErr != nil {
		return false
	}
	if s.pos < len(s.src) && s.src[s.pos] == ';' {
		s.pos++
		s.skip()
	}
	return !s.malformed && s.pos >= len(s.src)
}

// rest returns the remaining text with surrounding space, trailing comments,
// and one statement terminator removed. The bool is false for an unterminated
// quote/comment or for a second statement. It is how a SET value is taken:
// PostgreSQL's SET accepts a comma-separated list of bare words, numbers, and
// strings, and reproducing every parameter-specific grammar to then ignore
// most values would add a second SQL parser here.
func (s *scanner) rest() (string, bool) {
	s.skip()
	if s.malformed || s.cancelErr != nil {
		return "", false
	}
	start := s.pos
	semanticEnd := start
	for s.pos < len(s.src) {
		if s.canceledAt(s.pos) {
			return "", false
		}
		switch c := s.src[s.pos]; {
		case c == ' ' || c == '\t' || c == '\n' || c == '\r' || c == '\f' || c == '\v':
			s.pos++
		case c == '\'' || c == '"':
			end, ok, err := skipQuotedCheckedCancelable(
				s.src, s.pos, c, s.check,
			)
			if err != nil {
				s.cancelErr = err
				return "", false
			}
			if !ok {
				s.pos = len(s.src)
				return "", false
			}
			s.pos = end
			semanticEnd = end
		case c == '-' && s.pos+1 < len(s.src) && s.src[s.pos+1] == '-':
			i, err := indexByteCancelable(s.src[s.pos:], '\n', s.check)
			if err != nil {
				s.cancelErr = err
				return "", false
			}
			if i < 0 {
				s.pos = len(s.src)
			} else {
				s.pos += i + 1
			}
		case c == '/' && s.pos+1 < len(s.src) && s.src[s.pos+1] == '*':
			i, err := indexStringCancelable(s.src[s.pos+2:], "*/", s.check)
			if err != nil {
				s.cancelErr = err
				return "", false
			}
			if i < 0 {
				s.pos = len(s.src)
				s.malformed = true
				return "", false
			} else {
				s.pos += i + 4
			}
		case c == ';':
			s.pos++
			s.skip()
			if s.malformed || s.pos != len(s.src) {
				return "", false
			}
		default:
			s.pos++
			semanticEnd = s.pos
		}
	}
	text, err := trimSpaceCancelable(s.src[start:semanticEnd], s.check)
	if err != nil {
		s.cancelErr = err
		return "", false
	}
	s.pos = len(s.src)
	return text, true
}

// quoted reads a single-quoted string literal, returning its decoded value.
func (s *scanner) quoted() (string, bool) {
	s.skip()
	if s.cancelErr != nil || s.pos >= len(s.src) || s.src[s.pos] != '\'' {
		return "", false
	}
	var stack [128]byte
	out := stack[:0]
	i := s.pos + 1
	for i < len(s.src) {
		if s.canceledAt(i) {
			return "", false
		}
		if s.src[i] != '\'' {
			out = append(out, s.src[i])
			i++
			continue
		}
		if i+1 < len(s.src) && s.src[i+1] == '\'' {
			out = append(out, '\'')
			i += 2
			continue
		}
		s.pos = i + 1
		return string(out), true
	}
	return "", false
}

// number reads an unsigned integer literal.
func (s *scanner) number() (string, bool) {
	s.skip()
	if s.cancelErr != nil {
		return "", false
	}
	start := s.pos
	for s.pos < len(s.src) && s.src[s.pos] >= '0' && s.src[s.pos] <= '9' {
		if s.canceledAt(s.pos) {
			return "", false
		}
		s.pos++
	}
	if s.pos == start {
		return "", false
	}
	return s.src[start:s.pos], true
}

func isWordByte(c byte) bool {
	return c == '_' || c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9'
}

// statementIterator walks a simple-query message one statement at a time.
//
// The simple query protocol allows several statements in one message, and a
// naive split on ';' would cut a semicolon inside a string literal, a quoted
// identifier, or a comment. That is not a hypothetical: a WHERE clause
// comparing against a document value containing a semicolon is ordinary. The
// iterator therefore tracks exactly the four constructs this dialect's lexer
// tracks, and nothing else.
//
// It is an iterator rather than a []string builder for a security reason: a
// legal 16 MiB message can contain millions of semicolons. Materializing one
// string header per separator turned the input bound into hundreds of
// megabytes of allocation before the first statement reached the parser.
type statementIterator struct {
	src       string
	pos       int
	done      bool
	saw       bool
	sentEmpty bool
	check     func() error
	nextCheck int
}

func (s *statementIterator) next() (string, bool, error) {
	for !s.done {
		start := s.pos
		i := start
		for i < len(s.src) {
			if err := cancellationAt(s.check, i, &s.nextCheck); err != nil {
				return "", false, err
			}
			switch s.src[i] {
			case '\'':
				end, err := skipQuotedCancelable(s.src, i, '\'', s.check)
				if err != nil {
					return "", false, err
				}
				i = end
			case '"':
				end, err := skipQuotedCancelable(s.src, i, '"', s.check)
				if err != nil {
					return "", false, err
				}
				i = end
			case '$':
				end, isDollar, err := skipDollarQuotedCancelable(s.src, i, s.check)
				if err != nil {
					return "", false, err
				}
				if isDollar {
					i = end
				} else {
					i++
				}
			case '-':
				if i+1 < len(s.src) && s.src[i+1] == '-' {
					n, err := indexByteCancelable(s.src[i:], '\n', s.check)
					if err != nil {
						return "", false, err
					}
					if n < 0 {
						i = len(s.src)
					} else {
						i += n + 1
					}
				} else {
					i++
				}
			case '/':
				if i+1 < len(s.src) && s.src[i+1] == '*' {
					n, err := indexStringCancelable(s.src[i+2:], "*/", s.check)
					if err != nil {
						return "", false, err
					}
					if n < 0 {
						i = len(s.src)
					} else {
						i += n + 4
					}
				} else {
					i++
				}
			case ';':
				text := s.src[start:i]
				s.pos = i + 1
				trimmed, err := trimSpaceCancelable(text, s.check)
				if err != nil {
					return "", false, err
				}
				if trimmed != "" {
					s.saw = true
					return text, true, nil
				}
				i = s.pos
				start = i
			default:
				i++
			}
		}
		s.done = true
		s.pos = len(s.src)
		text := s.src[start:]
		trimmed, err := trimSpaceCancelable(text, s.check)
		if err != nil {
			return "", false, err
		}
		if trimmed != "" {
			s.saw = true
			return text, true, nil
		}
	}
	// An empty statement between two semicolons is dropped rather than answered
	// with an EmptyQueryResponse: PostgreSQL's grammar has no production for it,
	// and a client counting one response per statement it wrote would be handed
	// one more than it expected. A query string that is empty *in its entirety*
	// is a different thing, and does get an EmptyQueryResponse, which is why the
	// iterator yields one empty statement when everything was empty.
	if !s.saw && !s.sentEmpty {
		s.sentEmpty = true
		return "", true, nil
	}
	return "", false, nil
}

// skipQuoted advances past a quoted run starting at i, where the quote is
// escaped by doubling. It is used for both string literals and quoted
// identifiers because this dialect escapes both the same way, and because
// standard_conforming_strings is reported as on, so a backslash is an ordinary
// byte.

func skipQuotedChecked(src string, i int, quote byte) (int, bool) {
	i++
	for i < len(src) {
		if src[i] != quote {
			i++
			continue
		}
		if i+1 < len(src) && src[i+1] == quote {
			i += 2
			continue
		}
		return i + 1, true
	}
	return len(src), false
}

func skipQuotedCheckedCancelable(
	src string,
	i int,
	quote byte,
	check func() error,
) (int, bool, error) {
	if check == nil {
		end, ok := skipQuotedChecked(src, i, quote)
		return end, ok, nil
	}
	start := i
	i++
	next := 0
	for i < len(src) {
		if err := cancellationAt(check, i-start, &next); err != nil {
			return 0, false, err
		}
		if src[i] != quote {
			i++
			continue
		}
		if i+1 < len(src) && src[i+1] == quote {
			i += 2
			continue
		}
		return i + 1, true, nil
	}
	return len(src), false, nil
}

// A parameter is one run-time setting this server recognizes.
type parameter struct {
	// report marks a parameter PostgreSQL flags GUC_REPORT, meaning a change
	// must be announced with a ParameterStatus message. Clients cache these and
	// a change they are not told about is a change they act on wrongly.
	report bool
	// initial is the value a fresh session has.
	initial string
	// check validates a proposed value, or is nil to accept any. It exists for
	// the parameters whose safety argument depends on the value: this server
	// really does emit UTF-8 and really does treat backslashes literally, so a
	// client setting either the other way must be told no rather than allowed
	// to misdecode every string it receives.
	check func(string) error
	// fixed marks a parameter PostgreSQL defines as internal: SHOW reports
	// it and SET and RESET are refused with 55P02.
	fixed bool
	// setting is the registry definition of this parameter: its type,
	// context, category and description for pg_settings, and the privilege
	// SET needs. See registry.go.
	setting *settings.Setting
	// why records the argument that makes ignoring this parameter safe. It is a
	// field rather than a comment because the table is the place someone will
	// look when adding an entry, and "why is it safe to ignore this one" is the
	// question they have to answer.
	why string
}

// parameters is the complete set of run-time settings this server provides.
// resolveSetting (settings.go) classifies every other name: a custom
// placeholder, a PostgreSQL parameter this server does not provide, or an
// unknown name.
var parameters = map[string]*parameter{
	"search_path": {initial: "public", check: requirePublicSearchPath, why: "public is the only namespace; qualification resolves to the same catalog"},
	"application_name": {
		report: true, initial: "",
		why: "a label carried for the client's own logs; nothing here reads it",
	},
	"client_encoding": {
		report: true, initial: "UTF8", check: requireEncoding,
		why: "this server emits UTF-8 and only UTF-8, so the only accepted value is the one already in effect",
	},
	"DateStyle": {
		report: true, initial: "ISO, MDY",
		why: "no column this server produces is a date or a timestamp, so output formatting cannot be affected",
	},
	"IntervalStyle": {
		report: true, initial: "postgres",
		why: "no column this server produces is an interval",
	},
	"TimeZone": {
		report: true, initial: "UTC",
		why: "no column this server produces carries a time zone",
	},
	"extra_float_digits": {
		initial: "1",
		why:     "this server formats no floats: a projected number is sent as the document's own decimal digits and an aggregate as the engine's own rendering",
	},
	"standard_conforming_strings": {
		report: true, initial: "on", check: requireOn,
		why: "this dialect's lexer treats a backslash in a string literal as an ordinary byte, which is what 'on' means; 'off' would change how the client escapes what it sends",
	},
	"bytea_output": {
		initial: "hex",
		why:     "no column this server produces is a bytea",
	},
	"statement_timeout": {
		initial: "0", check: requireDurationGUC,
		why: "enforced per statement via session context timeout when > 0; a session starts at the server's StatementTimeout",
	},
	"lock_timeout": {
		initial: "0", check: requireDurationGUC,
		why: "enforced on pessimistic row-lock waits (SELECT ... FOR UPDATE/SHARE) returning SQLSTATE 55P03 when > 0",
	},
	"idle_in_transaction_session_timeout": {
		initial: "0", check: requireDurationGUC,
		why: "enforced on idle open transactions via socket read deadline and FATAL 25P03 termination when > 0; a session starts at the server's IdleInTransactionSessionTimeout",
	},
	"idle_session_timeout": {
		initial: "0", check: requireDurationGUC,
		why: "enforced on idle sessions outside a transaction block via socket read deadline and FATAL 57P05 termination when > 0; a session starts at the server's IdleSessionTimeout",
	},
	"default_transaction_isolation": {
		initial: "read committed", check: requireIsolationGUC,
		why: "applied to BEGIN statements that do not specify an explicit isolation level",
	},
	"default_transaction_read_only": {
		initial: "off", check: requireBoolGUC,
		why: "applied to BEGIN statements that do not specify READ ONLY or READ WRITE",
	},
	"default_transaction_deferrable": {
		initial: "off", check: requireBoolGUC,
		why: "applied to BEGIN statements that do not specify DEFERRABLE or NOT DEFERRABLE",
	},
	"client_min_messages": {
		initial: "notice",
		why:     "advisory client message severity threshold",
	},
	"check_function_bodies": {
		initial: "on", check: requireBoolGUC,
		why: "accepted for pg_dump compatibility; function body validation runs at CREATE FUNCTION time",
	},
	"xmloption": {
		initial: "content",
		why:     "accepted for pg_dump preamble compatibility",
	},
	"row_security": {
		initial: "on", check: requireBoolGUC,
		why: "accepted for pg_dump preamble compatibility",
	},
	"default_tablespace": {
		initial: "",
		why:     "accepted for pg_dump preamble compatibility; VibeDB stores all tables in the single database directory",
	},
	"default_table_access_method": {
		initial: "heap",
		why:     "accepted for pg_dump preamble compatibility",
	},
	"transaction_timeout": {
		initial: "0", check: requireDurationGUC,
		why: "enforced on every transaction, explicit or implicit, with FATAL 25P04 termination when > 0",
	},
	"synchronous_commit": {
		initial: "on",
		why:     "durable sync-journal commit profile is active",
	},
	"work_mem": {
		initial: "64MB",
		why:     "advisory workspace memory setting",
	},
	"server_encoding": {
		initial: "UTF8", fixed: true,
		why: "this server always uses UTF-8 encoding",
	},
	"server_version": {
		initial: serverVersion, fixed: true,
		why: "the version version() and the startup ParameterStatus report",
	},
	"server_version_num": {
		initial: serverVersionNum, fixed: true,
		why: "server_version as an integer",
	},
	"integer_datetimes": {
		initial: "on", fixed: true,
		why: "standard PostgreSQL integer datetimes flag",
	},
	readPolicyParameter: {
		initial: "strong", check: requireReadPolicy,
		why: "applied by the backend to read-only statements outside explicit transaction blocks; a backend that cannot serve follower or stale reads refuses the value",
	},
	readStalenessParameter: {
		initial: "3s", check: requireReadStaleness,
		why: "the bound vibedb.read_policy = stale reads at; validated and applied by the backend, which refuses a bound below its servable minimum",
	},
	typedResultsParameter: {
		initial: "off", check: requireBoolGUC,
		why: "when on, plain column projections on declared tables emit native PostgreSQL column OIDs (text, int8, float8, bool, date, time, timestamp, timestamptz, uuid, bytea, numeric) instead of json",
	},
	copyChunkRowsParameter: {
		initial: "0", check: requireCopyChunkRows,
		why: "when positive and outside an explicit transaction block, COPY FROM commits in streaming chunks of at most this many rows instead of one atomic transaction",
	},
	hnswEfSearchParameter: {
		initial: "40", check: requirePositiveRangeGUC(hnswEfSearchParameter, 1, 65536),
		why: "controls HNSW beam width (ef_search) for vector ANN index searches",
	},
	ivfflatProbesParameter: {
		initial: "1", check: requirePositiveRangeGUC(ivfflatProbesParameter, 1, 65536),
		why: "controls IVFFlat probe count for vector ANN index searches",
	},
	pgTrgmSimThresholdParameter: {
		initial: "0.3", check: requireUnitFloatGUC(pgTrgmSimThresholdParameter),
		why: "minimum trigram similarity threshold for the pg_trgm % operator",
	},
	pgTrgmWordSimThresholdParameter: {
		initial: "0.6", check: requireUnitFloatGUC(pgTrgmWordSimThresholdParameter),
		why: "minimum trigram word similarity threshold for pg_trgm <% and %> operators",
	},
}

// readPolicyParameter, readStalenessParameter, typedResultsParameter, and
// copyChunkRowsParameter are the dot-qualified VibeDB session parameters.
const (
	readPolicyParameter             = "vibedb.read_policy"
	readStalenessParameter          = "vibedb.read_staleness"
	typedResultsParameter           = "vibedb.typed_results"
	copyChunkRowsParameter          = "vibedb.copy_chunk_rows"
	hnswEfSearchParameter           = "hnsw.ef_search"
	ivfflatProbesParameter          = "ivfflat.probes"
	pgTrgmSimThresholdParameter     = "pg_trgm.similarity_threshold"
	pgTrgmWordSimThresholdParameter = "pg_trgm.word_similarity_threshold"
)

func requirePositiveRangeGUC(name string, minVal, maxVal int) func(string) error {
	return func(v string) error {
		s := strings.TrimSpace(strings.Trim(v, "'\""))
		n, err := strconv.Atoi(s)
		if err != nil || n < minVal || n > maxVal {
			return newError(sqlstateInvalidParameterValue,
				fmt.Sprintf("%s must be an integer between %d and %d", name, minVal, maxVal))
		}
		return nil
	}
}

func requireUnitFloatGUC(name string) func(string) error {
	return func(v string) error {
		s := strings.TrimSpace(strings.Trim(v, "'\""))
		f, err := strconv.ParseFloat(s, 64)
		if err != nil || f < 0 || f > 1 {
			return newError(sqlstateInvalidParameterValue,
				fmt.Sprintf("%s must be a number between 0 and 1", name))
		}
		return nil
	}
}

func requireCopyChunkRows(v string) error {
	s := strings.TrimSpace(strings.Trim(v, "'\""))
	n, err := strconv.Atoi(s)
	if err != nil || n < 0 || n > 100000 {
		return newError(sqlstateInvalidParameterValue,
			"vibedb.copy_chunk_rows must be an integer between 0 and 100000")
	}
	return nil
}

// parseReadPolicy decodes a vibedb.read_policy value case-insensitively.
func parseReadPolicy(v string) (ReadPolicy, bool) {
	switch s := strings.TrimSpace(strings.Trim(v, "'\"")); {
	case strings.EqualFold(s, "strong"):
		return ReadPolicyStrong, true
	case strings.EqualFold(s, "follower"):
		return ReadPolicyFollower, true
	case strings.EqualFold(s, "stale"):
		return ReadPolicyStale, true
	}
	return ReadPolicyStrong, false
}

func readPolicyName(policy ReadPolicy) string {
	switch policy {
	case ReadPolicyFollower:
		return "follower"
	case ReadPolicyStale:
		return "stale"
	}
	return "strong"
}

func requireReadPolicy(v string) error {
	if _, ok := parseReadPolicy(v); ok {
		return nil
	}
	return fmt.Errorf("invalid value for parameter %q: %q (accepted values: strong, follower, stale)",
		readPolicyParameter, v)
}

// maxReadStalenessMillis keeps a vibedb.read_staleness representable as a
// time.Duration; a larger value would wrap into an arbitrary bound.
const maxReadStalenessMillis = math.MaxInt64 / int64(time.Millisecond)

// parseReadStaleness decodes a vibedb.read_staleness value with the
// statement_timeout syntax: an integer with an optional ms, s, min, h, or d
// unit, milliseconds when bare. Only a positive, representable bound parses;
// the servable minimum is the backend's to enforce.
func parseReadStaleness(v string) (time.Duration, bool) {
	ms, err := parsePGDurationMillis(v)
	if err != nil || ms <= 0 || ms > maxReadStalenessMillis {
		return 0, false
	}
	return time.Duration(ms) * time.Millisecond, true
}

func requireReadStaleness(v string) error {
	if _, ok := parseReadStaleness(v); ok {
		return nil
	}
	return fmt.Errorf("invalid value for parameter %q: %q (a positive duration is required, such as 3s or 3000ms)",
		readStalenessParameter, v)
}

// refusalHint gives a longer answer for the parameters clients most often try
// to set and this server refuses.
func refusalHint(name string) (string, bool) {
	if eqUpperASCII(name, "ROLE") || eqUpperASCII(name, "SESSION_AUTHORIZATION") {
		return "there is no role system", true
	}
	return "", false
}

func requireDurationGUC(v string) error {
	_, err := parsePGDurationMillis(v)
	return err
}

func parsePGDurationMillis(v string) (int64, error) {
	s := strings.TrimSpace(strings.Trim(v, "'\""))
	if s == "" {
		return 0, fmt.Errorf("invalid duration value %q", v)
	}
	mult := int64(1)
	switch {
	case strings.HasSuffix(s, "ms"):
		s = strings.TrimSpace(s[:len(s)-2])
	case strings.HasSuffix(s, "min"):
		mult = 60 * 1000
		s = strings.TrimSpace(s[:len(s)-3])
	case strings.HasSuffix(s, "s"):
		mult = 1000
		s = strings.TrimSpace(s[:len(s)-1])
	case strings.HasSuffix(s, "h"):
		mult = 3600 * 1000
		s = strings.TrimSpace(s[:len(s)-1])
	case strings.HasSuffix(s, "d"):
		mult = 86400 * 1000
		s = strings.TrimSpace(s[:len(s)-1])
	}
	n, err := strconv.ParseInt(s, 10, 64)
	// A product past maxReadStalenessMillis (MaxInt64/Millisecond) would wrap
	// time.Duration(ms)*time.Millisecond into an arbitrary, possibly small,
	// duration.
	if err != nil || n < 0 || n > maxReadStalenessMillis/mult {
		return 0, fmt.Errorf("invalid duration value %q", v)
	}
	return n * mult, nil
}

func requireIsolationGUC(v string) error {
	if _, _, ok := parseIsolationName(v); ok {
		return nil
	}
	return fmt.Errorf("unsupported default_transaction_isolation %q", v)
}

func requireBoolGUC(v string) error {
	switch strings.ToLower(strings.TrimSpace(strings.Trim(v, "'\""))) {
	case "on", "off", "true", "false", "1", "0", "yes", "no":
		return nil
	}
	return fmt.Errorf("invalid boolean parameter value %q", v)
}

func requireEncoding(v string) error {
	switch strings.ToUpper(strings.Trim(v, "'\"")) {
	case "UTF8", "UNICODE", "UTF-8":
		return nil
	}
	return fmt.Errorf("this server emits UTF-8 only, and cannot serve client_encoding %s", v)
}

func requireOn(v string) error {
	if strings.EqualFold(strings.Trim(v, "'\""), "on") {
		return nil
	}
	return fmt.Errorf("this server's lexer conforms to the standard; %s cannot be turned off", v)
}

// lookupParameter finds a parameter by its case-insensitive name, returning the
// canonical spelling. PostgreSQL folds parameter names to lower case, so
// "DateStyle" and "datestyle" are one setting, and a session map keyed by the
// spelling the client happened to use would answer SHOW with whichever it set
// last.
func lookupParameter(name string) (string, *parameter, bool) {
	for canonical, p := range parameters {
		if strings.EqualFold(canonical, name) {
			return canonical, p, true
		}
	}
	return name, nil, false
}

// unsupportedParameter builds the 0A000 for a setting this server will not
// accept.
func unsupportedParameter(name string) *pgError {
	e := newError(sqlstateFeatureNotSupported,
		fmt.Sprintf("unrecognized or unsupported run-time parameter %q", name))
	if hint, ok := refusalHint(name); ok {
		return e.withHint(hint)
	}
	return e.withHint(
		"this server refuses a parameter it would only ignore, because a setting the client " +
			"believes is in effect and is not is how results get misread")
}

// A setCommand is a decoded SET.
type setCommand struct {
	name  string
	value string
	// local marks SET LOCAL, whose value reverts at transaction end.
	local bool
	// reset marks SET name = DEFAULT and RESET name, which restore the initial
	// value rather than assigning one.
	reset bool
	// all marks RESET ALL.
	all bool
	// args is the number of comma-separated arguments the value spells.
	// Only a list parameter (settings.FlagListInput) takes more than one.
	args int
	// transaction is set for SET TRANSACTION and SET SESSION CHARACTERISTICS
	// AS TRANSACTION, which name transaction modes rather than a parameter.
	transaction *setTransaction
}

// setTransaction is one SET TRANSACTION (session false) or SET SESSION
// CHARACTERISTICS AS TRANSACTION (session true). Only the modes it names
// change; isolation and access record which ones those are.
type setTransaction struct {
	mode      transactionMode
	isolation bool
	access    bool
	session   bool
	// parameter marks SET [LOCAL] transaction_isolation, transaction_read_only
	// or transaction_deferrable: outside a transaction block PostgreSQL
	// accepts it silently, where SET TRANSACTION warns. local marks SET LOCAL.
	parameter bool
	local     bool
}

// parseSetTransactionModes reads the mode list after SET TRANSACTION or SET
// SESSION CHARACTERISTICS AS TRANSACTION with BEGIN's grammar, so SET admits
// exactly the modes BEGIN admits. SET TRANSACTION SNAPSHOT names a snapshot
// export this server does not have.
func parseSetTransactionModes(s *scanner, session bool) (setCommand, error) {
	if strings.EqualFold(s.peekWord(), "SNAPSHOT") {
		return setCommand{}, newError(sqlstateFeatureNotSupported,
			"SET TRANSACTION SNAPSHOT is not supported: there are no exported snapshots")
	}
	cmd := &setTransaction{session: session}
	statement := "SET TRANSACTION"
	if session {
		statement = "SET SESSION CHARACTERISTICS"
	}
	isolation, access, err := parseTransactionModes(s, &cmd.mode, statement)
	if err != nil {
		return setCommand{}, err
	}
	if !isolation && !access && !cmd.mode.deferrableSet {
		return setCommand{}, newError(sqlstateSyntaxError, statement+" requires a transaction mode")
	}
	cmd.isolation, cmd.access = isolation, access
	return setCommand{transaction: cmd}, nil
}

// transactionParameterSet turns SET [LOCAL] transaction_isolation,
// transaction_read_only and transaction_deferrable into the SET TRANSACTION
// they are in PostgreSQL, so both spellings pass the same transaction-state
// checks. ok is false for any other parameter. PostgreSQL refuses RESET (and
// SET ... DEFAULT) of these three outright.
func transactionParameterSet(cmd setCommand) (result setCommand, ok bool, err error) {
	if cmd.all || cmd.transaction != nil {
		return cmd, false, nil
	}
	name := strings.ToLower(cmd.name)
	switch name {
	case "transaction_isolation", "transaction_read_only", "transaction_deferrable":
	default:
		return cmd, false, nil
	}
	if cmd.reset {
		return setCommand{}, true, newError(sqlstateFeatureNotSupported,
			fmt.Sprintf("parameter %q cannot be reset", name))
	}
	value := strings.TrimSpace(cmd.value)
	tx := &setTransaction{parameter: true, local: cmd.local}
	switch name {
	case "transaction_isolation":
		tx.isolation = true
		level, uncommitted, ok := parseIsolationName(value)
		tx.mode.isolation, tx.mode.uncommitted = level, uncommitted
		if !ok {
			return setCommand{}, true, newError(sqlstateInvalidParameterValue,
				fmt.Sprintf("invalid value for parameter %q: %q", name, value)).
				withHint("Available values: serializable, repeatable read, read committed, read uncommitted.")
		}
	case "transaction_read_only", "transaction_deferrable":
		on, valid := parseBoolSetting(value)
		if !valid {
			return setCommand{}, true, newError(sqlstateInvalidParameterValue,
				fmt.Sprintf("parameter %q requires a Boolean value", name))
		}
		if name == "transaction_read_only" {
			tx.access, tx.mode.readOnly = true, on
		} else {
			tx.mode.deferrableSet, tx.mode.deferrable = true, on
		}
	}
	return setCommand{transaction: tx}, true, nil
}

// parseBoolSetting reads a Boolean run-time parameter value the way
// PostgreSQL's parse_bool does: any unique prefix of true, false, yes, no,
// on (at least "on"), off (at least "of"), and 1 or 0.
func parseBoolSetting(value string) (on, ok bool) {
	v := strings.ToLower(value)
	if v == "" {
		return false, false
	}
	switch {
	case v == "1":
		return true, true
	case v == "0":
		return false, true
	case strings.HasPrefix("true", v), strings.HasPrefix("yes", v):
		return true, true
	case strings.HasPrefix("false", v), strings.HasPrefix("no", v):
		return false, true
	case len(v) >= 2 && strings.HasPrefix("on", v):
		return true, true
	case len(v) >= 2 && strings.HasPrefix("off", v):
		return false, true
	}
	return false, false
}

// parseSet decodes "SET [SESSION|LOCAL] name [=|TO] value" and PostgreSQL's
// special forms: SET TIME ZONE, SET NAMES, SET SCHEMA, SET XML OPTION, SET
// [LOCAL] TRANSACTION and SET SESSION CHARACTERISTICS. SET SESSION
// AUTHORIZATION and SET CONSTRAINTS are refused as unsupported features.
//
// SET LOCAL lasts until the end of the transaction block; outside one it
// warns and changes nothing (see applySet).

func parseSetCancelable(
	src string,
	check func() error,
) (cmdResult setCommand, err error) {
	s := newScanner(src, check)
	defer func() {
		if s.cancelErr != nil {
			cmdResult = setCommand{}
			err = s.cancelErr
		}
	}()
	s.word() // SET
	local := false
	switch next := s.peekWord(); {
	case strings.EqualFold(next, "SESSION"):
		s.word()
		if strings.EqualFold(s.peekWord(), "CHARACTERISTICS") {
			s.word()
			if !strings.EqualFold(s.word(), "AS") || !strings.EqualFold(s.word(), "TRANSACTION") {
				return setCommand{}, newError(sqlstateSyntaxError,
					"SET SESSION CHARACTERISTICS must be followed by AS TRANSACTION")
			}
			return parseSetTransactionModes(&s, true)
		}
		if strings.EqualFold(s.peekWord(), "AUTHORIZATION") {
			return setCommand{}, newError(sqlstateFeatureNotSupported,
				"SET SESSION AUTHORIZATION is not supported").
				withHint("use SET ROLE to change the active role")
		}
	case strings.EqualFold(next, "LOCAL"):
		local = true
		s.word()
	case strings.EqualFold(next, "CONSTRAINTS"):
		return setCommand{}, newError(sqlstateFeatureNotSupported,
			"SET CONSTRAINTS is not supported: constraints are not deferrable")
	}
	name := s.parameterName()
	if name == "" {
		return setCommand{}, newError(sqlstateSyntaxError, "SET requires a parameter name")
	}
	if strings.EqualFold(name, "TRANSACTION") {
		// SET LOCAL TRANSACTION is SET TRANSACTION: its modes are
		// transaction-scoped either way.
		return parseSetTransactionModes(&s, false)
	}
	// SET SCHEMA 'name' is search_path, and SET XML OPTION is xmloption.
	if strings.EqualFold(name, "SCHEMA") {
		value, ok := s.rest()
		if !ok || value == "" {
			return setCommand{}, newError(sqlstateSyntaxError, "SET SCHEMA requires a schema name")
		}
		value, err = unquoteCancelable(value, check)
		if err != nil {
			return setCommand{}, err
		}
		return setCommand{name: "search_path", value: value, local: local}, nil
	}
	if strings.EqualFold(name, "XML") && strings.EqualFold(s.peekWord(), "OPTION") {
		s.word()
		value := s.word()
		if !s.atEnd() || !strings.EqualFold(value, "DOCUMENT") && !strings.EqualFold(value, "CONTENT") {
			return setCommand{}, newError(sqlstateSyntaxError, "SET XML OPTION requires DOCUMENT or CONTENT")
		}
		return setCommand{name: "xmloption", value: strings.ToLower(value), local: local}, nil
	}
	// SET TIME ZONE and SET NAMES are PostgreSQL's two spellings that do not
	// name their parameter directly. Clients do send them.
	if strings.EqualFold(name, "TIME") && strings.EqualFold(s.peekWord(), "ZONE") {
		s.word()
		value, ok := s.rest()
		if !ok || value == "" {
			return setCommand{}, newError(sqlstateSyntaxError, "SET TIME ZONE requires a value")
		}
		if strings.EqualFold(value, "DEFAULT") {
			return setCommand{name: "TimeZone", local: local, reset: true}, nil
		}
		value, err = unquoteCancelable(value, check)
		if err != nil {
			return setCommand{}, err
		}
		return setCommand{name: "TimeZone", value: value, local: local}, nil
	}
	if strings.EqualFold(name, "NAMES") {
		value, ok := s.rest()
		if !ok || value == "" {
			return setCommand{}, newError(sqlstateSyntaxError, "SET NAMES requires a value")
		}
		if strings.EqualFold(value, "DEFAULT") {
			return setCommand{name: "client_encoding", local: local, reset: true}, nil
		}
		value, err = unquoteCancelable(value, check)
		if err != nil {
			return setCommand{}, err
		}
		return setCommand{name: "client_encoding", value: value, local: local}, nil
	}
	if !s.symbol('=') {
		if !strings.EqualFold(s.peekWord(), "TO") {
			return setCommand{}, newError(sqlstateSyntaxError,
				"SET requires '=' or TO between the parameter name and its value")
		}
		s.word()
	}
	value, ok := s.rest()
	if !ok || value == "" {
		return setCommand{}, newError(sqlstateSyntaxError, "SET requires a value")
	}
	if strings.EqualFold(value, "DEFAULT") {
		return setCommand{name: name, local: local, reset: true}, nil
	}
	args, err := countSetArgs(value, check)
	if err != nil {
		return setCommand{}, err
	}
	value, err = unquoteCancelable(value, check)
	if err != nil {
		return setCommand{}, err
	}
	return setCommand{name: name, value: value, local: local, args: args}, nil
}

// countSetArgs counts the comma-separated arguments of a SET value, outside
// single-quoted strings and double-quoted identifiers.
func countSetArgs(value string, check func() error) (int, error) {
	args, next := 1, 0
	var quote byte
	for i := 0; i < len(value); i++ {
		if err := cancellationAt(check, i, &next); err != nil {
			return 0, err
		}
		c := value[i]
		switch {
		case quote != 0:
			if c == quote {
				if i+1 < len(value) && value[i+1] == quote {
					i++
				} else {
					quote = 0
				}
			}
		case c == '\'' || c == '"':
			quote = c
		case c == ',':
			args++
		}
	}
	return args, nil
}

// parseReset decodes "RESET name" and "RESET ALL".

func parseResetCancelable(
	src string,
	check func() error,
) (cmdResult setCommand, err error) {
	s := newScanner(src, check)
	defer func() {
		if s.cancelErr != nil {
			cmdResult = setCommand{}
			err = s.cancelErr
		}
	}()
	s.word() // RESET
	name := s.parameterName()
	var cmd setCommand
	switch {
	case name == "":
		return setCommand{}, newError(sqlstateSyntaxError, "RESET requires a parameter name or ALL")
	case strings.EqualFold(name, "ALL"):
		cmd = setCommand{all: true, reset: true}
	case strings.EqualFold(name, "TIME") && strings.EqualFold(s.peekWord(), "ZONE"):
		s.word()
		cmd = setCommand{name: "TimeZone", reset: true}
	default:
		cmd = setCommand{name: name, reset: true}
	}
	if !s.atEnd() {
		return setCommand{}, newError(sqlstateSyntaxError,
			"RESET has unexpected tokens after the parameter name")
	}
	return cmd, nil
}

// parseShow decodes "SHOW name", "SHOW ALL", and "SHOW TIME ZONE".

func parseShowCancelable(
	src string,
	check func() error,
) (nameResult string, err error) {
	s := newScanner(src, check)
	defer func() {
		if s.cancelErr != nil {
			nameResult = ""
			err = s.cancelErr
		}
	}()
	s.word() // SHOW
	name := s.parameterName()
	var result string
	switch {
	case name == "":
		return "", newError(sqlstateSyntaxError, "SHOW requires a parameter name or ALL")
	case strings.EqualFold(name, "TIME") && strings.EqualFold(s.peekWord(), "ZONE"):
		s.word()
		result = "TimeZone"
	case strings.EqualFold(name, "TRANSACTION") && strings.EqualFold(s.word(), "ISOLATION") && strings.EqualFold(s.word(), "LEVEL"):
		result = "transaction_isolation"
	default:
		result = name
	}
	if !s.atEnd() {
		return "", newError(sqlstateSyntaxError,
			"SHOW has unexpected tokens after the parameter name")
	}
	return result, nil
}

func parseDiscardCancelable(src string, check func() error) (err error) {
	s := newScanner(src, check)
	defer func() {
		if s.cancelErr != nil {
			err = s.cancelErr
		}
	}()
	s.word() // DISCARD
	if !strings.EqualFold(s.word(), "ALL") || !s.atEnd() {
		return newError(sqlstateSyntaxError,
			"this server supports DISCARD ALL and no other DISCARD form")
	}
	return nil
}

func parseDeallocateCancelable(src string, check func() error) (nameResult string, allResult bool, err error) {
	s := newScanner(src, check)
	defer func() {
		if s.cancelErr != nil {
			nameResult = ""
			allResult = false
			err = s.cancelErr
		}
	}()
	s.word() // DEALLOCATE
	if strings.EqualFold(s.peekWord(), "PREPARE") {
		s.word()
	}
	s.skip()
	if s.cancelErr != nil {
		return "", false, s.cancelErr
	}
	if s.malformed || s.pos >= len(s.src) {
		return "", false, newError(sqlstateSyntaxError,
			"DEALLOCATE requires a prepared statement name or ALL")
	}
	if s.src[s.pos] == '"' {
		s.pos++
		var stack [128]byte
		buf := stack[:0]
		closed := false
		for s.pos < len(s.src) {
			if s.canceledAt(s.pos) {
				return "", false, s.cancelErr
			}
			c := s.src[s.pos]
			s.pos++
			if c == '"' {
				if s.pos < len(s.src) && s.src[s.pos] == '"' {
					buf = append(buf, '"')
					s.pos++
					continue
				}
				closed = true
				break
			}
			buf = append(buf, c)
		}
		if !closed || len(buf) == 0 {
			return "", false, newError(sqlstateSyntaxError,
				"malformed quoted statement name in DEALLOCATE")
		}
		if !s.atEnd() {
			return "", false, newError(sqlstateSyntaxError,
				"DEALLOCATE has unexpected tokens after the statement name")
		}
		return string(buf), false, nil
	}
	tok := s.word()
	if tok == "" || !s.atEnd() {
		return "", false, newError(sqlstateSyntaxError,
			"DEALLOCATE requires a prepared statement name or ALL")
	}
	if strings.EqualFold(tok, "ALL") {
		return "", true, nil
	}
	return strings.ToLower(tok), false, nil
}

// unquote strips one layer of single quotes from a SET value.

// appendUnquoteCancelable strips one layer of single quotes from a SET value
// into dst, reporting whether dst was populated (false means v or its inner
// substring can be returned without copying).
func appendUnquoteCancelable(dst []byte, v string, check func() error) ([]byte, string, bool, error) {
	if len(v) < 2 || v[0] != '\'' || v[len(v)-1] != '\'' {
		return dst, v, false, nil
	}
	inner := v[1 : len(v)-1]
	next := 0
	first := -1
	for i := 0; i+1 < len(inner); i++ {
		if check != nil {
			if err := cancellationAt(check, i, &next); err != nil {
				return dst, "", false, err
			}
		}
		if inner[i] == '\'' && inner[i+1] == '\'' {
			first = i
			break
		}
	}
	if first < 0 {
		return dst, inner, false, nil
	}
	dst = append(dst, inner[:first]...)
	next = 0
	for i := first; i < len(inner); {
		if check != nil {
			if err := cancellationAt(check, i-first, &next); err != nil {
				return dst, "", false, err
			}
		}
		if i+1 < len(inner) && inner[i] == '\'' && inner[i+1] == '\'' {
			dst = append(dst, '\'')
			i += 2
			continue
		}
		dst = append(dst, inner[i])
		i++
	}
	return dst, "", true, nil
}

func unquoteCancelable(v string, check func() error) (string, error) {
	var stack [128]byte
	buf, raw, usedBuf, err := appendUnquoteCancelable(stack[:0], v, check)
	if err != nil {
		return "", err
	}
	if !usedBuf {
		return raw, nil
	}
	return string(buf), nil
}

// A fixedResult is a result set this package produces itself rather than
// executing: SHOW, and the handful of niladic expressions a driver's handshake
// asks for.
type fixedResult struct {
	discovery *discoveryQuery
	liveJobs  *virtualCatalogQuery
	// eval, when non-nil, computes the result rows at Execute time rather than
	// Parse time. Side-effecting shim functions (pg_stat_statements_reset,
	// pg_cancel_backend, pg_terminate_backend) MUST use eval so Parse/Describe
	// and malformed queries never trigger side effects and repeated Executions
	// of a prepared statement re-run the function.
	eval func() [][]*string
	cols []column
	rows [][]*string
	// tag is the CommandComplete tag, which for a fixed result is always one of
	// PostgreSQL's own command tags so a client's tag parsing keeps working.
	tag string
}

// shimFunctions is the complete set of expressions the literal-SELECT shim
// evaluates. It is a fixed table and not an expression evaluator, and the
// distinction matters: this exists so a client's connect sequence and health
// check succeed, not so that arbitrary SQL scalar expressions work. Anything
// not in it falls through to the real SQL front end, which refuses it with a
// position.
//
// The values are computed per session because two of them depend on it.
type shimFunctions struct {
	session     *session
	database    string
	user        string
	currentUser func() string
	pid         int32
	server      *Server
}

// A shimColumn is one recognized select-list item.
type shimColumn struct {
	name  string
	value *string
	eval  func() *string
	typ   columnType
}

// parseFixedSelect recognizes a SELECT with no FROM whose every item is a
// literal or one of the niladic expressions above, and returns its result.
//
// The second result reports whether the statement was one of those. A false
// means "not mine", not "invalid": the caller hands it to the SQL front end,
// which is the thing that knows how to reject it accurately.
func (fn shimFunctions) parseFixedSelect(src string) (fixedResult, bool, error) {
	return fn.parseFixedSelectCancelable(src, nil)
}

func (fn shimFunctions) parseFixedSelectCancelable(
	src string,
	check func() error,
) (result fixedResult, recognized bool, err error) {
	s := newScanner(src, check)
	defer func() {
		if s.cancelErr != nil {
			result = fixedResult{}
			recognized = false
			err = s.cancelErr
		}
	}()
	if !strings.EqualFold(s.word(), "SELECT") {
		return fixedResult{}, false, nil
	}
	var cols []column
	var row []*string
	var evals []func() *string
	hasEval := false
	for {
		col, ok := fn.parseShimItem(&s)
		if !ok {
			return fixedResult{}, false, nil
		}
		// An explicit output name wins, exactly as AS does in real SQL.
		if alias, ok := parseAlias(&s); ok {
			col.name = alias
		}
		if len(cols) >= maxResultColumns {
			return fixedResult{}, true, newError(sqlstateProgramLimitExceeded, fmt.Sprintf(
				"a SELECT list may hold at most %d columns", maxResultColumns))
		}
		cols = append(cols, column{name: col.name, typ: col.typ})
		row = append(row, col.value)
		evals = append(evals, col.eval)
		if col.eval != nil {
			hasEval = true
		}
		if !s.symbol(',') {
			break
		}
	}
	if !s.atEnd() {
		return fixedResult{}, false, nil
	}
	if hasEval {
		baseRow := row
		colEvals := evals
		return fixedResult{
			cols: cols,
			eval: func() [][]*string {
				out := make([]*string, len(baseRow))
				copy(out, baseRow)
				for i, ev := range colEvals {
					if ev != nil {
						out[i] = ev()
					}
				}
				return [][]*string{out}
			},
			tag: "SELECT 1",
		}, true, nil
	}
	return fixedResult{
		cols: cols,
		rows: [][]*string{row},
		tag:  "SELECT 1",
	}, true, nil
}

// integerLiteral types a decimal integer constant the way PostgreSQL's
// lexer does: int4 when it fits, then int8, else numeric. Its text is the
// value's output form, without leading zeros.
func integerLiteral(digits string) (string, columnType) {
	i := 0
	for i < len(digits)-1 && digits[i] == '0' {
		i++
	}
	digits = digits[i:]
	n, err := strconv.ParseInt(digits, 10, 64)
	switch {
	case err != nil:
		return digits, typeNumeric
	case n <= math.MaxInt32:
		return digits, typeInt4
	default:
		return digits, typeInt8
	}
}

// parseShimItem recognizes one select-list item.
func (fn shimFunctions) parseShimItem(s *scanner) (shimColumn, bool) {
	if n, ok := s.number(); ok {
		// Only a plain decimal integer is the shim's. A digit run that
		// continues as a word, a fraction or an exponent (0x10, 1_000, 1.5,
		// 1e3, 1abc) belongs to the SQL lexer, which spells it exactly as
		// PostgreSQL does.
		if s.pos < len(s.src) && (isWordByte(s.src[s.pos]) || s.src[s.pos] == '.') {
			return shimColumn{}, false
		}
		v, typ := integerLiteral(n)
		return shimColumn{name: "?column?", value: &v, typ: typ}, true
	}
	if str, ok := s.quoted(); ok {
		v := str
		return shimColumn{name: "?column?", value: &v, typ: typeText}, true
	}
	word := s.word()
	if word == "" {
		return shimColumn{}, false
	}
	// A pg_catalog qualifier is stripped, because pg_catalog is the implicit
	// schema of every built-in and clients write it both ways.
	if strings.EqualFold(word, "pg_catalog") && s.symbol('.') {
		word = s.word()
	}
	canonical := ""
	switch {
	case strings.EqualFold(word, "null"):
		return shimColumn{name: "?column?", value: nil, typ: typeText}, true
	case strings.EqualFold(word, "true"), strings.EqualFold(word, "false"):
		v := "t"
		if strings.EqualFold(word, "false") {
			v = "f"
		}
		return shimColumn{name: "?column?", value: &v, typ: typeBool}, true
	case strings.EqualFold(word, "current_user"):
		canonical = "current_user"
		if fn.currentUser != nil {
			get := fn.currentUser
			return shimColumn{
				name: canonical,
				typ:  typeText,
				eval: func() *string {
					v := get()
					return &v
				},
			}, true
		}
		v := fn.user
		return shimColumn{name: canonical, value: &v, typ: typeText}, true
	case strings.EqualFold(word, "session_user"):
		v := fn.user
		return shimColumn{name: "session_user", value: &v, typ: typeText}, true
	case strings.EqualFold(word, "user"):
		if fn.currentUser != nil {
			get := fn.currentUser
			return shimColumn{
				name: "user",
				typ:  typeText,
				eval: func() *string {
					v := get()
					return &v
				},
			}, true
		}
		v := fn.user
		return shimColumn{name: "user", value: &v, typ: typeText}, true
	case strings.EqualFold(word, "current_catalog"):
		v := fn.database
		return shimColumn{name: "current_catalog", value: &v, typ: typeText}, true
	}
	if strings.EqualFold(word, "vibedb_cancel_job") && fn.session != nil && s.symbol('(') {
		lit, ok := s.number()
		id, err := strconv.ParseUint(lit, 10, 63)
		if !ok || err != nil || !s.symbol(')') {
			return shimColumn{}, false
		}
		return shimColumn{name: "vibedb_cancel_job", typ: typeBool, eval: func() *string {
			v := "f"
			if c, ok := fn.session.sql.(interface {
				CancelJob(context.Context, uint64) (bool, error)
			}); ok {
				if cancelled, _ := c.CancelJob(fn.session.operationContext(), id); cancelled {
					v = "t"
				}
			}
			return &v
		}}, true
	}
	// Single-argument backend control functions: pg_cancel_backend(pid) and
	// pg_terminate_backend(pid).
	if strings.EqualFold(word, "pg_cancel_backend") || strings.EqualFold(word, "pg_terminate_backend") {
		if !s.symbol('(') {
			return shimColumn{}, false
		}
		pidLit, ok := s.number()
		if !ok || !s.symbol(')') {
			return shimColumn{}, false
		}
		pidVal, err := strconv.ParseInt(pidLit, 10, 32)
		if err != nil {
			return shimColumn{}, false
		}
		isTerminate := strings.EqualFold(word, "pg_terminate_backend")
		name := "pg_cancel_backend"
		if isTerminate {
			name = "pg_terminate_backend"
		}
		srv, user, targetPID := fn.server, fn.user, int32(pidVal)
		return shimColumn{
			name: name,
			typ:  typeBool,
			eval: func() *string {
				var signaled bool
				if isTerminate {
					signaled = srv.terminateBackendByPID(user, targetPID)
				} else {
					signaled = srv.cancelBackendByPID(user, targetPID)
				}
				v := "f"
				if signaled {
					v = "t"
				}
				return &v
			},
		}, true
	}
	if strings.EqualFold(word, "current_schemas") {
		if !s.symbol('(') {
			return shimColumn{}, false
		}
		arg := s.word()
		if !s.symbol(')') {
			return shimColumn{}, false
		}
		var v string
		switch {
		case strings.EqualFold(arg, "false"):
			v = "{public}"
		case strings.EqualFold(arg, "true"):
			v = "{pg_catalog,public}"
		default:
			return shimColumn{}, false
		}
		return shimColumn{name: "current_schemas", value: &v, typ: columnType{oid: 1009, size: -1}}, true
	}
	// The remaining forms are function calls and must be followed by "()".
	if !s.symbol('(') || !s.symbol(')') {
		return shimColumn{}, false
	}
	switch {
	case strings.EqualFold(word, "version"):
		v := versionString
		return shimColumn{name: "version", value: &v, typ: typeText}, true
	case strings.EqualFold(word, "current_database"):
		v := fn.database
		return shimColumn{name: "current_database", value: &v, typ: typeText}, true
	case strings.EqualFold(word, "current_schema"):
		v := "public"
		return shimColumn{name: "current_schema", value: &v, typ: typeText}, true
	case strings.EqualFold(word, "current_user"):
		canonical = "current_user"
		if fn.currentUser != nil {
			get := fn.currentUser
			return shimColumn{
				name: canonical,
				typ:  typeText,
				eval: func() *string {
					v := get()
					return &v
				},
			}, true
		}
		v := fn.user
		return shimColumn{name: canonical, value: &v, typ: typeText}, true
	case strings.EqualFold(word, "session_user"):
		v := fn.user
		return shimColumn{name: "session_user", value: &v, typ: typeText}, true
	case strings.EqualFold(word, "user"):
		if fn.currentUser != nil {
			get := fn.currentUser
			return shimColumn{
				name: "user",
				typ:  typeText,
				eval: func() *string {
					v := get()
					return &v
				},
			}, true
		}
		v := fn.user
		return shimColumn{name: "user", value: &v, typ: typeText}, true
	case strings.EqualFold(word, "pg_backend_pid"):
		v := strconv.Itoa(int(fn.pid))
		return shimColumn{name: "pg_backend_pid", value: &v, typ: typeInt8}, true
	case strings.EqualFold(word, "pg_stat_statements_reset"):
		srv := fn.server
		return shimColumn{
			name: "pg_stat_statements_reset",
			typ:  typeText,
			eval: func() *string {
				if srv != nil {
					srv.resetStatementStats()
				}
				return nil
			},
		}, true
	}
	return shimColumn{}, false
}

// parseAlias reads an optional output name, with or without AS.
func parseAlias(s *scanner) (string, bool) {
	save := s.pos
	word := s.word()
	if word == "" {
		s.pos = save
		return "", false
	}
	if strings.EqualFold(word, "AS") {
		name := s.word()
		if name == "" {
			s.pos = save
			return "", false
		}
		return name, true
	}
	// A bare word here is an alias only if the item is complete; anything else
	// means this is not a statement the shim understands, and the caller's
	// atEnd check will reject it.
	return word, true
}

// Numbered parameters.
//
// Every PostgreSQL client library writes $1, $2, $3; this dialect's placeholder
// is '?'. That is not a cosmetic difference — it is the difference between a
// server real drivers can run a parameterized query against and one they
// cannot, because a driver builds the placeholder text itself and does not ask
// what spelling the server prefers. So a statement's numbered parameters are
// rewritten to '?' here, in front of the parser, and the mapping is kept so
// Bind can reorder the values.
//
// Rewriting rather than teaching the parser a second placeholder syntax is the
// deliberate choice, and the reason is that '$n' and '?' are not the same
// feature. '?' is positional: the n-th placeholder takes the n-th argument.
// '$n' names an argument, so it may appear out of order and may appear more
// than once, and "$1 = a AND $1 = b" is an ordinary thing for a driver to
// generate. Making the engine's literal binding understand naming would change
// a compiler this package has no business changing. Rewriting handles the whole
// of it: "$2, $1" becomes "?, ?" with the arguments swapped at Bind, and a
// repeated "$1" becomes two '?' bound to one value.
//
// The rewrite preserves byte offsets. A "$12" becomes "?" followed by two
// spaces rather than a shorter string, so a parse error's position still points
// at the same byte of the statement the client wrote — which is the whole point
// of reporting a position at all.

// errMixedPlaceholders reports a statement using both spellings, which has no
// unambiguous reading: the two count parameters differently and there is no
// rule for interleaving them that a client could have intended.
var errMixedPlaceholders = newError(sqlstateSyntaxError,
	"a statement may use '?' placeholders or $n numbered parameters, not both")

// rewriteNumberedParameters replaces $n with '?', preserving byte offsets, and
// returns the mapping from each '?' position to its 1-based parameter number
// along with the highest number seen.
//
// A statement with no $n is returned unchanged with a nil order, which is the
// signal that binding is positional and needs no permutation.
func rewriteNumberedParameters(
	src string,
	check func() error,
) (string, []int, int, error) {
	hasDollar := false
	if check == nil {
		hasDollar = strings.ContainsRune(src, '$')
	} else {
		for i := 0; i < len(src); i++ {
			if i%protocolCancelByteInterval == 0 {
				if err := check(); err != nil {
					return "", nil, 0, err
				}
			}
			if src[i] == '$' {
				hasDollar = true
				break
			}
		}
	}
	if !hasDollar {
		return src, nil, 0, nil
	}
	var order []int
	highest := 0
	sawQuestion := false
	i := 0
	// The scan is a straight pass with the same four lexical constructs the
	// splitter tracks, because a '$1' inside a string literal or a comment is
	// text and not a parameter.
	out := make([]byte, 0, len(src))
	for i < len(src) {
		if check != nil && i%protocolCancelByteInterval == 0 {
			if err := check(); err != nil {
				return "", nil, 0, err
			}
		}
		switch src[i] {
		case '\'', '"':
			end, appendErr := skipQuotedCancelable(src, i, src[i], check)
			if appendErr != nil {
				return "", nil, 0, appendErr
			}
			out, appendErr = appendStringCancelable(out, src[i:end], check)
			if appendErr != nil {
				return "", nil, 0, appendErr
			}
			i = end
		case '-':
			if i+1 < len(src) && src[i+1] == '-' {
				end := len(src)
				for at := i; at < len(src); at++ {
					if check != nil && (at-i)%protocolCancelByteInterval == 0 {
						if err := check(); err != nil {
							return "", nil, 0, err
						}
					}
					if src[at] == '\n' {
						end = at + 1
						break
					}
				}
				var appendErr error
				out, appendErr = appendStringCancelable(out, src[i:end], check)
				if appendErr != nil {
					return "", nil, 0, appendErr
				}
				i = end
				continue
			}
			out = append(out, src[i])
			i++
		case '/':
			if i+1 < len(src) && src[i+1] == '*' {
				end := len(src)
				for at := i + 2; at+1 < len(src); at++ {
					if check != nil && (at-i)%protocolCancelByteInterval == 0 {
						if err := check(); err != nil {
							return "", nil, 0, err
						}
					}
					if src[at] == '*' && src[at+1] == '/' {
						end = at + 2
						break
					}
				}
				var appendErr error
				out, appendErr = appendStringCancelable(out, src[i:end], check)
				if appendErr != nil {
					return "", nil, 0, appendErr
				}
				i = end
				continue
			}
			out = append(out, src[i])
			i++
		case '?':
			sawQuestion = true
			out = append(out, '?')
			i++
		case '$':
			if end, isDollar, dqErr := skipDollarQuotedCancelable(src, i, check); dqErr != nil {
				return "", nil, 0, dqErr
			} else if isDollar {
				var appendErr error
				out, appendErr = appendStringCancelable(out, src[i:end], check)
				if appendErr != nil {
					return "", nil, 0, appendErr
				}
				i = end
				continue
			}
			start := i
			i++
			for i < len(src) && src[i] >= '0' && src[i] <= '9' {
				if check != nil && (i-start)%protocolCancelByteInterval == 0 {
					if err := check(); err != nil {
						return "", nil, 0, err
					}
				}
				i++
			}
			digits := src[start+1 : i]
			if digits == "" {
				// The scanner has already skipped any dollar-quoted body.
				// Leave a lone '$' for the SQL parser.
				out = append(out, '$')
				continue
			}
			n, err := strconv.Atoi(digits)
			if err != nil || n < 1 {
				return "", nil, 0, newError(sqlstateSyntaxError,
					"$"+digits+" is not a usable parameter number")
			}
			if n > maxParameters {
				return "", nil, 0, newError(sqlstateSyntaxError,
					"$"+digits+" exceeds the "+strconv.Itoa(maxParameters)+
						" parameters a Bind message can carry")
			}
			order = append(order, n)
			if n > highest {
				highest = n
			}
			// One '?' plus one space per remaining byte of "$n", so every later
			// byte keeps the offset the client wrote it at.
			out = append(out, '?')
			for range i - start - 1 {
				out = append(out, ' ')
			}
		default:
			out = append(out, src[i])
			i++
		}
	}
	if order == nil {
		return src, nil, 0, nil
	}
	if sawQuestion {
		return "", nil, 0, errMixedPlaceholders
	}
	return string(out), order, highest, nil
}

func skipQuotedCancelable(
	src string,
	i int,
	quote byte,
	check func() error,
) (int, error) {
	end, _, err := skipQuotedCheckedCancelable(src, i, quote, check)
	return end, err
}

func appendStringCancelable(
	dst []byte,
	src string,
	check func() error,
) ([]byte, error) {
	if check == nil {
		return append(dst, src...), nil
	}
	for len(src) > 0 {
		if err := check(); err != nil {
			return dst, err
		}
		chunk := min(len(src), protocolCancelByteInterval)
		dst = append(dst, src[:chunk]...)
		src = src[chunk:]
	}
	return dst, nil
}
