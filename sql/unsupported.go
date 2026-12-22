package sql

import "strings"

// FeatureNotSupportedError is a positioned refusal of a valid SQL statement
// kind that this engine deliberately does not implement. It unwraps to its
// ParseError so callers keep byte/line/column diagnostics while adapters can
// map the semantic class without matching prose (for example pgwire maps it to
// SQLSTATE 0A000).
type FeatureNotSupportedError struct {
	ParseError
}

func (e *FeatureNotSupportedError) Unwrap() error {
	if e == nil {
		return nil
	}
	return &e.ParseError
}

// WriteInWithReason refuses a data-modifying common table expression where
// nothing would run its write.
const WriteInWithReason = "INSERT, UPDATE or DELETE inside WITH is not supported here"

func newFeatureNotSupportedError(
	src string, pos int, reason string,
) *FeatureNotSupportedError {
	return NewFeatureNotSupportedError(src, pos, reason)
}

// NewFeatureNotSupportedError constructs a typed, source-positioned refusal
// for a valid SQL shape that a lowering or execution layer cannot implement
// faithfully yet. It lets downstream SQL consumers preserve the parser's
// FeatureNotSupportedError contract and protocol adapters' SQLSTATE 0A000
// mapping without matching error prose.
func NewFeatureNotSupportedError(
	src string, pos int, reason string,
) *FeatureNotSupportedError {
	return &FeatureNotSupportedError{ParseError: parseErrorAt(src, pos, reason)}
}

// unsupportedStatements is the one shared taxonomy for leading SQL kinds the
// runtime does not implement. Database/sql receives the typed parser error and
// pgwire maps that same type and reason to 0A000; neither adapter owns a second
// opinion about the feature boundary.
var unsupportedStatements = map[string]string{
	"REPLACE": "REPLACE is not supported; INSERT into an existing key is refused, and deliberate overwrites use UPDATE",
	"COPY":    "COPY is not a SQL statement here: database/sql has no copy channel; the PostgreSQL wire endpoint implements COPY FROM STDIN and COPY TO STDOUT",

	"VACUUM":  "storage maintenance is the owning application's, not a client's",
	"REINDEX": "storage maintenance is the owning application's, not a client's",
	"CLUSTER": "storage maintenance is the owning application's, not a client's",

	"PREPARE":    "SQL-level PREPARE is not supported: use the adapter's prepared-statement API",
	"EXECUTE":    "SQL-level EXECUTE is not supported: use the adapter's prepared-statement API",
	"DEALLOCATE": "SQL-level DEALLOCATE is not supported: close the adapter's prepared statement",

	"DECLARE": "cursors are not supported: use the adapter's streaming rows or pgwire portals",
	"FETCH":   "SQL cursors are not supported: use the adapter's streaming rows or pgwire portals",
	"MOVE":    "SQL cursors are not supported: use the adapter's streaming rows or pgwire portals",

	"LISTEN":   "asynchronous notification is a PostgreSQL wire-protocol feature: database/sql has no notification channel",
	"NOTIFY":   "asynchronous notification is a PostgreSQL wire-protocol feature: database/sql has no notification channel",
	"UNLISTEN": "asynchronous notification is a PostgreSQL wire-protocol feature: database/sql has no notification channel",

	"LOCK": "there is no SQL lock manager: immutable readers never block writers",
}

func unsupportedStatementReason(tok token) (string, bool) {
	if tok.kind != tokIdent {
		return "", false
	}
	// These are admitted leading kinds. Avoid case folding or a map lookup on
	// every successful parse; classification belongs only on the cold refusal
	// path.
	switch tok.kw {
	case kwSelect, kwInsert, kwUpdate, kwDelete, kwCreate, kwDrop, kwTruncate,
		kwSavepoint, kwRelease, kwRollback:
		return "", false
	}
	reason, ok := unsupportedStatements[strings.ToUpper(tok.text)]
	return reason, ok
}

func (p *Parser) featureNotSupportedHere(reason string) error {
	return newFeatureNotSupportedError(p.lx.src, p.tok.pos, reason)
}
