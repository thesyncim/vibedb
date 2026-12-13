package pgdump

import (
	"bytes"
	"strings"
)

// dumpStmtClass tells a bulk import what to do with one SQL statement of a
// dump stream. See classifyDumpStatement.
type dumpStmtClass uint8

const (
	// stmtBarrier is the fail-safe default: the statement may observe an
	// object or row state that a deferred statement would create, so every
	// deferred statement is replayed before it runs.
	stmtBarrier dumpStmtClass = iota
	// stmtNeutral runs immediately and cannot observe deferred statements:
	// session settings, pg_dump's setval/set_config calls, plain INSERT
	// ... VALUES rows, and privileges.
	stmtNeutral
	// stmtPrimaryKey is ALTER TABLE ... ADD [CONSTRAINT name] PRIMARY KEY. It
	// runs immediately: on a table that holds no rows yet it only updates the
	// catalog, so a schema-first stream loads every row under its final key.
	stmtPrimaryKey
	// stmtDeferred is a post-data statement (index, non-primary constraint,
	// trigger, rule, policy, statistics, publication, subscription, event
	// trigger, REFRESH MATERIALIZED VIEW, and comments/ALTERs on those
	// objects). A bulk import queues it and replays the queue in order after
	// the data.
	stmtDeferred
)

func (c dumpStmtClass) String() string {
	switch c {
	case stmtNeutral:
		return "neutral"
	case stmtPrimaryKey:
		return "primary-key"
	case stmtDeferred:
		return "deferred"
	default:
		return "barrier"
	}
}

// classifyDumpStatement classifies one statement as produced by StreamReader
// (comments stripped, no trailing semicolon). It reads tokens, never
// substrings, so names, string literals and CHECK bodies cannot match a
// keyword. Anything it does not recognise is a barrier.
func classifyDumpStatement(src []byte) dumpStmtClass {
	lx := sqlLexer{src: src}
	t := lx.next()
	if t.kind != tokWord {
		return stmtBarrier
	}
	switch {
	case t.is("SET"):
		if lx.next().is("CONSTRAINTS") {
			return stmtBarrier
		}
		return stmtNeutral
	case t.is("RESET"), t.is("GRANT"), t.is("REVOKE"):
		return stmtNeutral
	case t.is("INSERT"):
		if isPlainInsertValues(&lx) {
			return stmtNeutral
		}
		return stmtBarrier
	case t.is("SELECT"):
		if isDumpSessionCall(&lx) {
			return stmtNeutral
		}
		return stmtBarrier
	case t.is("REFRESH"):
		if lx.next().is("MATERIALIZED") {
			return stmtDeferred
		}
		return stmtBarrier
	case t.is("CREATE"):
		return classifyCreate(&lx)
	case t.is("ALTER"):
		return classifyAlter(&lx)
	case t.is("COMMENT"):
		if !lx.next().is("ON") {
			return stmtBarrier
		}
		if isPostDataObjectKind(&lx) {
			return stmtDeferred
		}
		return stmtBarrier
	case t.is("SECURITY"):
		// SECURITY LABEL [FOR provider] ON kind ...
		if !lx.next().is("LABEL") {
			return stmtBarrier
		}
		k := lx.next()
		if k.is("FOR") {
			lx.next()
			k = lx.next()
		}
		if k.is("ON") && isPostDataObjectKind(&lx) {
			return stmtDeferred
		}
		return stmtBarrier
	}
	return stmtBarrier
}

// isPostDataObjectKind reads the object kind of COMMENT ON / SECURITY LABEL ON
// and reports whether pg_dump creates that kind of object in post-data.
func isPostDataObjectKind(lx *sqlLexer) bool {
	k := lx.next()
	switch {
	case k.is("INDEX"), k.is("CONSTRAINT"), k.is("TRIGGER"), k.is("RULE"),
		k.is("POLICY"), k.is("STATISTICS"), k.is("PUBLICATION"), k.is("SUBSCRIPTION"):
		return true
	case k.is("EVENT"):
		return lx.next().is("TRIGGER")
	}
	return false
}

func classifyCreate(lx *sqlLexer) dumpStmtClass {
	t := lx.next()
	if t.is("OR") {
		if !lx.next().is("REPLACE") {
			return stmtBarrier
		}
		t = lx.next()
	}
	switch {
	case t.is("UNIQUE"):
		if lx.next().is("INDEX") {
			return stmtDeferred
		}
	case t.is("INDEX"), t.is("TRIGGER"), t.is("RULE"), t.is("POLICY"),
		t.is("STATISTICS"), t.is("PUBLICATION"), t.is("SUBSCRIPTION"):
		return stmtDeferred
	case t.is("CONSTRAINT"), t.is("EVENT"):
		if lx.next().is("TRIGGER") {
			return stmtDeferred
		}
	}
	return stmtBarrier
}

func classifyAlter(lx *sqlLexer) dumpStmtClass {
	t := lx.next()
	switch {
	case t.is("TABLE"):
		return classifyAlterTable(lx)
	case t.is("INDEX"), t.is("TRIGGER"), t.is("STATISTICS"), t.is("POLICY"),
		t.is("PUBLICATION"), t.is("SUBSCRIPTION"):
		return stmtDeferred
	case t.is("EVENT"):
		if lx.next().is("TRIGGER") {
			return stmtDeferred
		}
	case t.is("DEFAULT"):
		if lx.next().is("PRIVILEGES") {
			return stmtNeutral
		}
	}
	return stmtBarrier
}

// classifyAlterTable reads ALTER TABLE [IF EXISTS] [ONLY] name [*] action
// after the TABLE keyword. Only single-action forms that pg_dump emits are
// recognised.
func classifyAlterTable(lx *sqlLexer) dumpStmtClass {
	t := lx.next()
	if t.is("IF") {
		if !lx.next().is("EXISTS") {
			return stmtBarrier
		}
		t = lx.next()
	}
	if t.is("ONLY") {
		t = lx.next()
	}
	if !lx.skipQualifiedName(t) {
		return stmtBarrier
	}
	t = lx.next()
	if t.isPunct('*') {
		t = lx.next()
	}
	switch {
	case t.is("ADD"):
		k := lx.next()
		if k.is("CONSTRAINT") {
			if name := lx.next(); name.kind != tokWord && name.kind != tokQuotedIdent {
				return stmtBarrier
			}
			k = lx.next()
		}
		switch {
		case k.is("PRIMARY"):
			if !lx.next().is("KEY") {
				return stmtBarrier
			}
			// PRIMARY KEY USING INDEX name adopts an index that may itself be
			// deferred; USING INDEX TABLESPACE only places the new one.
			for {
				w := lx.next()
				if w.kind == tokEOF {
					return stmtPrimaryKey
				}
				if w.is("USING") && lx.peek().is("INDEX") {
					lx.next()
					if !lx.peek().is("TABLESPACE") {
						return stmtDeferred
					}
				}
			}
		case k.is("UNIQUE"), k.is("FOREIGN"), k.is("EXCLUDE"), k.is("CHECK"):
			return stmtDeferred
		}
	case t.is("CLUSTER"), t.is("REPLICA"):
		return stmtDeferred
	case t.is("ENABLE"), t.is("DISABLE"):
		k := lx.next()
		if k.is("ALWAYS") || (k.is("REPLICA") && !lx.peek().is("IDENTITY")) {
			k = lx.next()
		}
		if k.is("TRIGGER") || k.is("RULE") {
			return stmtDeferred
		}
		if k.is("ROW") && lx.next().is("LEVEL") {
			return stmtDeferred
		}
	}
	return stmtBarrier
}

// isPlainInsertValues reports whether the rest of an INSERT is
// INTO name [(columns)] [OVERRIDING ... VALUE] VALUES (...) [, ...] [RETURNING
// columns] with only literal values: no sub-select, no ON CONFLICT (which
// observes unique indexes), and no function call (which could read anything).
// A cast's type modifier, as in '1'::numeric(10,2), is not a call.
func isPlainInsertValues(lx *sqlLexer) bool {
	if !lx.next().is("INTO") {
		return false
	}
	if !lx.skipQualifiedName(lx.next()) {
		return false
	}
	var prev2, prev sqlToken
	for {
		t := lx.next()
		switch t.kind {
		case tokEOF:
			return true
		case tokWord:
			if t.is("SELECT") || t.is("CONFLICT") {
				return false
			}
		case tokPunct:
			if t.isPunct('(') && (prev.kind == tokWord || prev.kind == tokQuotedIdent) &&
				!prev.is("VALUES") && !prev2.isCast() {
				return false
			}
		}
		prev2, prev = prev, t
	}
}

// isDumpSessionCall reports whether the rest of a SELECT is a single
// [pg_catalog.]setval(...) or [pg_catalog.]set_config(...) call over literal
// arguments, as pg_dump emits.
func isDumpSessionCall(lx *sqlLexer) bool {
	t := lx.next()
	if t.is("pg_catalog") {
		if !lx.next().isPunct('.') {
			return false
		}
		t = lx.next()
	}
	if !t.is("setval") && !t.is("set_config") {
		return false
	}
	if !lx.next().isPunct('(') {
		return false
	}
	depth := 1
	var prev2, prev sqlToken
	for depth > 0 {
		t = lx.next()
		switch {
		case t.kind == tokEOF, t.is("SELECT"):
			return false
		case t.isPunct('('):
			// Only a cast's type modifier may open a parenthesis.
			if prev.kind != tokWord || !prev2.isCast() {
				return false
			}
			depth++
		case t.isPunct(')'):
			depth--
		}
		prev2, prev = prev, t
	}
	return lx.next().kind == tokEOF
}

type tokKind uint8

const (
	tokEOF tokKind = iota
	tokWord
	tokQuotedIdent
	tokString
	tokNumber
	tokPunct
)

type sqlToken struct {
	kind tokKind
	text string
}

func (t sqlToken) is(kw string) bool {
	return t.kind == tokWord && strings.EqualFold(t.text, kw)
}

func (t sqlToken) isPunct(c byte) bool {
	return t.kind == tokPunct && len(t.text) == 1 && t.text[0] == c
}

func (t sqlToken) isCast() bool {
	return t.kind == tokPunct && t.text == "::"
}

// sqlLexer is a minimal PostgreSQL tokenizer for statement classification:
// words, quoted identifiers, string literals (standard, escape-prefixed, and
// dollar-quoted), numbers and punctuation. Comments are skipped.
type sqlLexer struct {
	src []byte
	pos int
}

func (lx *sqlLexer) peek() sqlToken {
	save := lx.pos
	t := lx.next()
	lx.pos = save
	return t
}

// skipQualifiedName consumes the rest of a possibly schema-qualified name
// whose first part is first.
func (lx *sqlLexer) skipQualifiedName(first sqlToken) bool {
	if first.kind != tokWord && first.kind != tokQuotedIdent {
		return false
	}
	for lx.peek().isPunct('.') {
		lx.next()
		part := lx.next()
		if part.kind != tokWord && part.kind != tokQuotedIdent {
			return false
		}
	}
	return true
}

func (lx *sqlLexer) next() sqlToken {
	src := lx.src
	for lx.pos < len(src) {
		c := src[lx.pos]
		switch {
		case c == ' ' || c == '\t' || c == '\n' || c == '\r' || c == '\f':
			lx.pos++
		case c == '-' && lx.pos+1 < len(src) && src[lx.pos+1] == '-':
			for lx.pos < len(src) && src[lx.pos] != '\n' {
				lx.pos++
			}
		case c == '/' && lx.pos+1 < len(src) && src[lx.pos+1] == '*':
			depth := 0
			for lx.pos < len(src) {
				if src[lx.pos] == '/' && lx.pos+1 < len(src) && src[lx.pos+1] == '*' {
					depth++
					lx.pos += 2
				} else if src[lx.pos] == '*' && lx.pos+1 < len(src) && src[lx.pos+1] == '/' {
					depth--
					lx.pos += 2
					if depth == 0 {
						break
					}
				} else {
					lx.pos++
				}
			}
		default:
			return lx.token()
		}
	}
	return sqlToken{}
}

func (lx *sqlLexer) token() sqlToken {
	src := lx.src
	start := lx.pos
	c := src[start]
	switch {
	case (c == 'E' || c == 'e') && start+1 < len(src) && src[start+1] == '\'':
		lx.pos = scanQuoted(src, start+1, '\'', true)
		return sqlToken{kind: tokString, text: string(src[start:lx.pos])}
	case isSQLIdentStart(c):
		lx.pos++
		for lx.pos < len(src) && (isSQLIdentCont(src[lx.pos]) || src[lx.pos] == '$') {
			lx.pos++
		}
		return sqlToken{kind: tokWord, text: string(src[start:lx.pos])}
	case c == '\'':
		lx.pos = scanQuoted(src, start, '\'', false)
		return sqlToken{kind: tokString, text: string(src[start:lx.pos])}
	case c == '"':
		lx.pos = scanQuoted(src, start, '"', false)
		return sqlToken{kind: tokQuotedIdent, text: string(src[start:lx.pos])}
	case c == '$':
		if tag, end, ok := matchDollarTag(src, start); ok {
			if idx := bytes.Index(src[end:], tag); idx >= 0 {
				lx.pos = end + idx + len(tag)
			} else {
				lx.pos = len(src)
			}
			return sqlToken{kind: tokString, text: string(src[start:lx.pos])}
		}
	case c >= '0' && c <= '9' || c == '.' && start+1 < len(src) && src[start+1] >= '0' && src[start+1] <= '9':
		lx.pos++
		for lx.pos < len(src) && (isSQLIdentCont(src[lx.pos]) || src[lx.pos] == '.') {
			lx.pos++
		}
		return sqlToken{kind: tokNumber, text: string(src[start:lx.pos])}
	case c == ':' && start+1 < len(src) && src[start+1] == ':':
		lx.pos += 2
		return sqlToken{kind: tokPunct, text: "::"}
	}
	lx.pos++
	return sqlToken{kind: tokPunct, text: string(src[start:lx.pos])}
}

// scanQuoted returns the offset just past the quoted run opening at
// src[open] (a doubled quote is an escaped quote; backslash escapes apply to
// escape-prefixed strings). An unterminated run extends to the end.
func scanQuoted(src []byte, open int, quote byte, backslash bool) int {
	i := open + 1
	for i < len(src) {
		switch src[i] {
		case '\\':
			if backslash {
				i += 2
				continue
			}
		case quote:
			if i+1 < len(src) && src[i+1] == quote {
				i += 2
				continue
			}
			return i + 1
		}
		i++
	}
	return len(src)
}
