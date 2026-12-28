package sql

import (
	"strings"
	"time"

	"github.com/thesyncim/vibedb/internal/pginput"
)

// LocalValue returns the first part of an expression whose value depends on
// when or on which node the expression runs, or "" when there is none: the
// clock, the session, randomness, a sequence, or a date word such as 'today'.
// Replicas that each evaluate such an expression store different rows.
//
// It reads tokens, so it also finds a part the parser has folded. Any string
// that is valid relative date input counts, because the expression around it
// may read it as a date.
func LocalValue(expr string) string {
	name := ""
	scanExpression(expr, func(prev, tok, next token) bool {
		switch {
		case tok.kind == tokString && relativeTimeInput(tok.text):
			name = "'" + tok.text + "'"
		case tok.kind != tokIdent && tok.kind != tokQuotedIdent || prev.kind == tokDot:
		default:
			if tok.kind == tokIdent {
				name = localKeyword(tok.text)
			}
			if name == "" && next.kind == tokLParen {
				name = localFunction(tok.text)
			}
		}
		return name == ""
	})
	return name
}

// CallsFunction returns the first function call in an expression, or "".
func CallsFunction(expr string) string {
	name := ""
	scanExpression(expr, func(prev, tok, next token) bool {
		if next.kind != tokLParen || tok.kind != tokIdent && tok.kind != tokQuotedIdent {
			return true
		}
		// A type's length or precision follows '::', AS or the type's first word.
		if prev.kind == tokDoubleColon || prev.kind == tokIdent {
			return true
		}
		if matchASCII(tok.text, "cast", "not", "case") != "" {
			return true
		}
		if builtin, ok := builtinScalarFuncName(tok); ok {
			name = builtin
		} else if name = localFunction(tok.text); name == "" {
			// The caller retains the spelling of an arbitrary user function.
			name = lowerASCIIIfNeeded(tok.text)
		}
		return false
	})
	return name
}

func lowerASCIIIfNeeded(s string) string {
	for i := range len(s) {
		c := s[i]
		if c >= 0x80 {
			return strings.ToLower(s)
		}
		if c >= 'A' && c <= 'Z' {
			var b strings.Builder
			b.Grow(len(s))
			b.WriteString(s[:i])
			for j := i; j < len(s); j++ {
				ch := s[j]
				if ch >= 0x80 {
					return strings.ToLower(s)
				}
				if ch >= 'A' && ch <= 'Z' {
					ch += 'a' - 'A'
				}
				b.WriteByte(ch)
			}
			return b.String()
		}
	}
	return s
}

// scanExpression calls visit with every token of expr and its neighbors until
// visit returns false.
func scanExpression(expr string, visit func(prev, tok, next token) bool) {
	lx := lexer{src: expr}
	var prev token
	for tok := lx.next(); tok.kind != tokEOF && tok.kind != tokError; {
		next := lx.next()
		if !visit(prev, tok, next) {
			return
		}
		prev, tok = tok, next
	}
}

func localKeyword(name string) string {
	return matchASCII(name, "current_date", "current_time", "current_timestamp", "localtime", "localtimestamp",
		"current_user", "session_user", "current_role", "current_catalog", "current_schema")
}

func localFunction(name string) string {
	return matchASCII(name, "now", "transaction_timestamp", "statement_timestamp", "clock_timestamp", "timeofday", "age",
		"current_database", "current_schemas", "current_setting", "pg_backend_pid", "txid_current",
		"random", "random_normal", "setseed", "gen_random_uuid", "gen_random_bytes", "gen_salt", "uuidv4", "uuidv7",
		"uuid_generate_v1", "uuid_generate_v1mc", "uuid_generate_v4",
		"nextval", "currval", "lastval", "setval")
}

// relativeTimeInput reports a date or time input that names a moment by the
// clock, such as 'now' or 'tomorrow 10:00'.
func relativeTimeInput(text string) bool {
	if !namesRelativeTime(SQLTypeTimestampTZ, text) {
		return false
	}
	at := time.Unix(0, 0).UTC()
	if _, err := pginput.ParseDate(text, at); err == nil {
		return true
	}
	if _, _, err := pginput.ParseTimestamp(text, true, at); err == nil {
		return true
	}
	_, _, err := pginput.ParseTime(text, true, at)
	return err == nil
}
