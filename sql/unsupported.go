package sql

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

// unsupportedStatementReason classifies leading SQL kinds the runtime does
// not implement, without allocating or scanning a map on any path.
func unsupportedStatementReason(tok token) (string, bool) {
	if tok.kind != tokIdent {
		return "", false
	}
	// Admitted leading kinds exit immediately without inspecting text.
	switch tok.kw {
	case kwSelect, kwInsert, kwUpdate, kwDelete, kwCreate, kwDrop, kwTruncate,
		kwSavepoint, kwRelease, kwRollback, kwWith, kwExplain, kwAlter, kwSet,
		kwValues, kwMerge, kwAnalyze:
		return "", false
	}
	switch len(tok.text) {
	case 4:
		switch {
		case equalFoldASCII(tok.text, "COPY"):
			return "COPY is not a SQL statement here: database/sql has no copy channel; the PostgreSQL wire endpoint implements COPY FROM STDIN and COPY TO STDOUT", true
		case equalFoldASCII(tok.text, "MOVE"):
			return "SQL cursors are not supported: use the adapter's streaming rows or pgwire portals", true
		case equalFoldASCII(tok.text, "LOCK"):
			return "there is no SQL lock manager: immutable readers never block writers", true
		}
	case 5:
		if equalFoldASCII(tok.text, "FETCH") {
			return "SQL cursors are not supported: use the adapter's streaming rows or pgwire portals", true
		}
	case 6:
		switch {
		case equalFoldASCII(tok.text, "VACUUM"):
			return "storage maintenance is the owning application's, not a client's", true
		case equalFoldASCII(tok.text, "LISTEN"):
			return "asynchronous notification is a PostgreSQL wire-protocol feature: database/sql has no notification channel", true
		case equalFoldASCII(tok.text, "NOTIFY"):
			return "asynchronous notification is a PostgreSQL wire-protocol feature: database/sql has no notification channel", true
		}
	case 7:
		switch {
		case equalFoldASCII(tok.text, "REPLACE"):
			return "REPLACE is not supported; INSERT into an existing key is refused, and deliberate overwrites use UPDATE", true
		case equalFoldASCII(tok.text, "REINDEX"):
			return "storage maintenance is the owning application's, not a client's", true
		case equalFoldASCII(tok.text, "CLUSTER"):
			return "storage maintenance is the owning application's, not a client's", true
		case equalFoldASCII(tok.text, "PREPARE"):
			return "SQL-level PREPARE is not supported: use the adapter's prepared-statement API", true
		case equalFoldASCII(tok.text, "EXECUTE"):
			return "SQL-level EXECUTE is not supported: use the adapter's prepared-statement API", true
		case equalFoldASCII(tok.text, "DECLARE"):
			return "cursors are not supported: use the adapter's streaming rows or pgwire portals", true
		}
	case 8:
		if equalFoldASCII(tok.text, "UNLISTEN") {
			return "asynchronous notification is a PostgreSQL wire-protocol feature: database/sql has no notification channel", true
		}
	case 10:
		if equalFoldASCII(tok.text, "DEALLOCATE") {
			return "SQL-level DEALLOCATE is not supported: close the adapter's prepared statement", true
		}
	}
	return "", false
}

func (p *Parser) featureNotSupportedHere(reason string) error {
	return newFeatureNotSupportedError(p.lx.src, p.tok.pos, reason)
}
