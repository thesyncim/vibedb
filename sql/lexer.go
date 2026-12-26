package sql

import (
	"fmt"
	"strings"
)

// The hand-written lexer. It is hand-written rather than generated or
// regexp-driven for two reasons the repository already holds itself to: the
// root module has no third-party dependencies, and regexp would put a compiled
// automaton plus a per-match allocation on a path whose contract is zero
// steady-state allocation.
//
// Every path through next either consumes at least one byte or returns tokEOF
// or tokError. That invariant is what makes the fuzz target's "never hangs"
// property structural rather than empirical: no input can leave the scanner in
// place, so the parser's token loops always terminate.

// A lexer scans src left to right. pos is the offset of the next unlexed byte.
// After next returns a token, pos sits exactly one byte past that token's last
// byte — the invariant the '@>' needle scan depends on, since it reads raw JSON
// straight out of the source starting from pos.
type lexer struct {
	src            string
	pos            int
	cancel         func() error
	cancelErr      error
	nextCancelByte int
	tokens         uint
}

const (
	parserCancelByteInterval  = 4 << 10
	parserCancelTokenInterval = 256
)

func (lx *lexer) captureCancellation() bool {
	if lx.cancelErr != nil {
		return true
	}
	if err := lx.cancel(); err != nil {
		lx.cancelErr = err
		return true
	}
	return false
}

func (lx *lexer) cancelAtToken() bool {
	if lx.cancel == nil {
		return false
	}
	lx.tokens++
	return lx.tokens%parserCancelTokenInterval == 1 && lx.captureCancellation()
}

func (lx *lexer) cancelAtByte() bool {
	if lx.cancel == nil || lx.pos < lx.nextCancelByte {
		return false
	}
	lx.nextCancelByte = lx.pos + parserCancelByteInterval
	return lx.captureCancellation()
}

func (lx *lexer) canceledToken() token {
	return errorToken(lx.pos, "parsing canceled")
}

// next returns the token beginning at or after pos and advances past it.
func (lx *lexer) next() token {
	if lx.cancelAtToken() {
		return lx.canceledToken()
	}
	for {
		if lx.cancel == nil {
			i := lx.pos
			if simdLexEnabled && len(lx.src)-i >= 16 {
				i = skipSpaceSIMD(lx.src, i)
			} else {
				for i < len(lx.src) && byteClass[lx.src[i]] == spaceByte {
					i++
				}
			}
			lx.pos = i
		} else if !lx.skipSpace() {
			return lx.canceledToken()
		}
		if lx.pos >= len(lx.src) {
			return token{kind: tokEOF, pos: lx.pos}
		}
		c := lx.src[lx.pos]
		if c == '-' && lx.pos+1 < len(lx.src) && lx.src[lx.pos+1] == '-' {
			if !lx.skipLineComment() {
				return lx.canceledToken()
			}
			continue
		}
		if c == '/' && lx.pos+1 < len(lx.src) && lx.src[lx.pos+1] == '*' {
			if bad, ok := lx.skipBlockComment(); !ok {
				return bad
			}
			continue
		}
		break
	}

	start := lx.pos
	c := lx.src[lx.pos]
	switch {
	case (c == 'E' || c == 'e') && lx.pos+1 < len(lx.src) && lx.src[lx.pos+1] == '\'':
		return lx.lexEscapeString()
	case isIdentStart(c):
		return lx.lexIdent()
	case c == '$' && lx.pos+1 < len(lx.src) && (lx.src[lx.pos+1] == '$' || isIdentStart(lx.src[lx.pos+1])):
		return lx.lexDollarString()
	case c >= '0' && c <= '9':
		return lx.lexNumber()
	case c == '-' && lx.pos+1 < len(lx.src) && isDigit(lx.src[lx.pos+1]):
		// A leading '-' is part of the numeric literal rather than a unary
		// operator, because the engine's literal space is JSON's and a JSON
		// number carries its own sign. The scalar parser reinterprets such a
		// token as subtraction when it follows a completed left expression.
		return lx.lexNumber()
	case c == '\'':
		return lx.lexQuoted('\'', tokString)
	case c == '"':
		return lx.lexQuoted('"', tokQuotedIdent)
	}

	lx.pos++
	switch c {
	case '*':
		return token{kind: tokStar, pos: start}
	case '+':
		return token{kind: tokPlus, pos: start}
	case '-':
		if lx.accept('>') {
			if lx.accept('>') {
				return token{kind: tokJSONText, pos: start}
			}
			return token{kind: tokJSONArrow, pos: start}
		}
		return token{kind: tokMinus, pos: start}
	case '/':
		return token{kind: tokSlash, pos: start}
	case '%':
		return token{kind: tokPercent, pos: start}
	case ',':
		return token{kind: tokComma, pos: start}
	case ';':
		return token{kind: tokSemicolon, pos: start}
	case '(':
		return token{kind: tokLParen, pos: start}
	case ')':
		return token{kind: tokRParen, pos: start}
	case '[':
		return token{kind: tokLBracket, pos: start}
	case ']':
		return token{kind: tokRBracket, pos: start}
	case '{':
		// A JSON document position consumes the complete object directly from
		// source text. Give its opener a constant token so looking ahead does
		// not format an "unexpected character" error that the JSON scanner
		// would immediately discard.
		return token{kind: tokLBrace, pos: start}
	case '.':
		return token{kind: tokDot, pos: start}
	case '?':
		if lx.accept('|') {
			return token{kind: tokJSONAnyKey, pos: start}
		}
		if lx.accept('&') {
			return token{kind: tokJSONAllKeys, pos: start}
		}
		return token{kind: tokParam, pos: start}
	case '=':
		// `==>` is the full-text match operator; a bare `=` stays equality
		// and `==` without `>` is refused rather than guessed at.
		if lx.accept('=') {
			if lx.accept('>') {
				return token{kind: tokMatch, pos: start}
			}
			return errorToken(start, "expected '>' after '=='; full-text match is spelled '==>'")
		}
		return token{kind: tokEq, pos: start}
	case '!':
		if lx.accept('=') {
			return token{kind: tokNe, pos: start}
		}
		if lx.accept('~') {
			if lx.accept('*') {
				return token{kind: tokRegexNotIMatch, pos: start}
			}
			return token{kind: tokRegexNotMatch, pos: start}
		}
		return errorToken(start, "expected '=' after '!'")
	case '<':
		if lx.accept('=') {
			if lx.accept('>') {
				return token{kind: tokVecCosineDist, pos: start}
			}
			return token{kind: tokLe, pos: start}
		}
		if lx.accept('>') {
			return token{kind: tokNe, pos: start}
		}
		if lx.accept('@') {
			return token{kind: tokContainedBy, pos: start}
		}
		if lx.pos+1 < len(lx.src) && lx.src[lx.pos] == '-' && lx.src[lx.pos+1] == '>' {
			lx.pos += 2
			return token{kind: tokVecL2Dist, pos: start}
		}
		if lx.pos+1 < len(lx.src) && lx.src[lx.pos] == '#' && lx.src[lx.pos+1] == '>' {
			lx.pos += 2
			return token{kind: tokVecInnerProduct, pos: start}
		}
		return token{kind: tokLt, pos: start}
	case '>':
		if lx.accept('=') {
			return token{kind: tokGe, pos: start}
		}
		return token{kind: tokGt, pos: start}
	case '@':
		if lx.accept('>') {
			return token{kind: tokContains, pos: start}
		}
		if lx.accept('@') {
			return token{kind: tokTSMatch, pos: start}
		}
		return errorToken(start, "expected '>' or '@' after '@'; containment is spelled '@>' and text-search match is '@@'")
	case '|':
		if lx.accept('|') {
			return token{kind: tokConcat, pos: start}
		}
		return errorToken(start, "bitwise operators are not supported")
	case ':':
		if lx.accept(':') {
			return token{kind: tokDoubleColon, pos: start}
		}
		return errorToken(start, "named parameters are not supported; use '?' placeholders")
	case '$':
		return errorToken(start, "numbered parameters are not supported; use '?' placeholders")
	case '&':
		if lx.accept('&') {
			return token{kind: tokOverlaps, pos: start}
		}
		return errorToken(start, "bitwise operators are not supported")
	case '^', '#':
		return errorToken(start, "bitwise operators are not supported")
	case '~':
		if lx.accept('*') {
			return token{kind: tokRegexIMatch, pos: start}
		}
		return token{kind: tokRegexMatch, pos: start}
	}
	return errfToken(start, "unexpected character %q", string(rune(c)))
}

func (lx *lexer) skipSpace() bool {
	for lx.pos < len(lx.src) {
		if lx.cancelAtByte() {
			return false
		}
		if byteClass[lx.src[lx.pos]] != spaceByte {
			break
		}
		lx.pos++
	}
	return true
}

// skipLineComment consumes "-- ..." through the end of the line. The newline
// itself is left for skipSpace, so line counting in errors stays correct.
func (lx *lexer) skipLineComment() bool {
	lx.pos += 2
	if lx.cancel == nil {
		if j := strings.IndexByte(lx.src[lx.pos:], '\n'); j >= 0 {
			lx.pos += j
		} else {
			lx.pos = len(lx.src)
		}
		return true
	}
	for lx.pos < len(lx.src) && lx.src[lx.pos] != '\n' {
		if lx.cancelAtByte() {
			return false
		}
		lx.pos++
	}
	return true
}

// skipBlockComment consumes "/* ... */". Block comments do not nest, matching
// the SQL standard: nesting them would make an unterminated inner comment
// swallow the rest of a statement silently instead of being reported.
func (lx *lexer) lexDollarString() token {
	start := lx.pos
	i := start + 1
	for i < len(lx.src) && lx.src[i] != '$' {
		if !isIdentStart(lx.src[i]) && !isDigit(lx.src[i]) {
			lx.pos = start + 1
			return errorToken(start, "invalid dollar-quoted string tag")
		}
		i++
	}
	if i >= len(lx.src) || lx.src[i] != '$' {
		lx.pos = len(lx.src)
		return errorToken(start, "unterminated dollar-quoted string tag")
	}
	tag := lx.src[start : i+1]
	bodyStart := i + 1
	rel := strings.Index(lx.src[bodyStart:], tag)
	if rel < 0 {
		lx.pos = len(lx.src)
		return errorToken(start, "unterminated dollar-quoted string literal")
	}
	closeIdx := bodyStart + rel
	lx.pos = closeIdx + len(tag)
	return token{kind: tokString, text: lx.src[bodyStart:closeIdx], pos: start}
}

func (lx *lexer) lexEscapeString() token {
	start := lx.pos
	lx.pos += 2 // skip E'
	bodyStart := lx.pos
	var buf []byte
	for lx.pos < len(lx.src) {
		ch := lx.src[lx.pos]
		lx.pos++
		if ch == '\'' {
			if lx.pos < len(lx.src) && lx.src[lx.pos] == '\'' {
				if buf == nil {
					buf = append(buf, lx.src[bodyStart:lx.pos-1]...)
				}
				buf = append(buf, '\'')
				lx.pos++
				continue
			}
			if buf == nil {
				return token{kind: tokString, text: lx.src[bodyStart : lx.pos-1], pos: start}
			}
			return token{kind: tokString, text: string(buf), pos: start}
		}
		if ch == '\\' && lx.pos < len(lx.src) {
			if buf == nil {
				buf = append(buf, lx.src[bodyStart:lx.pos-1]...)
			}
			esc := lx.src[lx.pos]
			lx.pos++
			switch esc {
			case 'n':
				buf = append(buf, '\n')
			case 'r':
				buf = append(buf, '\r')
			case 't':
				buf = append(buf, '\t')
			case 'b':
				buf = append(buf, '\b')
			case 'f':
				buf = append(buf, '\f')
			case '\\', '\'':
				buf = append(buf, esc)
			default:
				buf = append(buf, esc)
			}
			continue
		}
		if buf != nil {
			buf = append(buf, ch)
		}
	}
	return errorToken(start, "unterminated escape string literal")
}

func (lx *lexer) skipBlockComment() (token, bool) {
	start := lx.pos
	lx.pos += 2
	if lx.cancel == nil {
		if j := strings.Index(lx.src[lx.pos:], "*/"); j >= 0 {
			lx.pos += j + 2
			return token{}, true
		}
		lx.pos = len(lx.src)
		return errorToken(start, "unterminated block comment"), false
	}
	for lx.pos+1 < len(lx.src) {
		if lx.cancelAtByte() {
			return lx.canceledToken(), false
		}
		if lx.src[lx.pos] == '*' && lx.src[lx.pos+1] == '/' {
			lx.pos += 2
			return token{}, true
		}
		lx.pos++
	}
	lx.pos = len(lx.src)
	return errorToken(start, "unterminated block comment"), false
}

// accept consumes the next byte when it is c.
func (lx *lexer) accept(c byte) bool {
	if lx.pos < len(lx.src) && lx.src[lx.pos] == c {
		lx.pos++
		return true
	}
	return false
}

func (lx *lexer) lexIdent() token {
	start := lx.pos
	if lx.cancel == nil {
		i := start + 1
		if simdLexEnabled && len(lx.src)-i >= 16 {
			i = scanIdentSIMD(lx.src, i)
		} else {
			for i < len(lx.src) && isIdentPart(lx.src[i]) {
				i++
			}
		}
		lx.pos = i
	} else {
		for lx.pos < len(lx.src) && isIdentPart(lx.src[lx.pos]) {
			if lx.cancelAtByte() {
				return lx.canceledToken()
			}
			lx.pos++
		}
	}
	text := lx.src[start:lx.pos]
	return token{kind: tokIdent, kw: keywordOf(text), text: text, pos: start}
}

// lexQuoted scans a quoted run closed by quote, where a doubled quote stands
// for one literal quote — SQL's rule for both '...' strings and "..."
// identifiers. The returned text is the undecoded body; esc records whether a
// doubled quote was seen, so the parser decodes only the rare literal that
// needs it.
func (lx *lexer) lexQuoted(quote byte, kind tokenKind) token {
	start := lx.pos
	lx.pos++ // opening quote
	body := lx.pos
	escaped := false
	if lx.cancel == nil {
		for lx.pos < len(lx.src) {
			j := strings.IndexByte(lx.src[lx.pos:], quote)
			if j < 0 {
				lx.pos = len(lx.src)
				break
			}
			lx.pos += j
			if lx.pos+1 < len(lx.src) && lx.src[lx.pos+1] == quote {
				escaped = true
				lx.pos += 2
				continue
			}
			text := lx.src[body:lx.pos]
			lx.pos++ // closing quote
			return token{kind: kind, text: text, pos: start, esc: escaped}
		}
		if quote == '\'' {
			return errorToken(start, "unterminated string literal")
		}
		return errorToken(start, "unterminated quoted identifier")
	}
	for lx.pos < len(lx.src) {
		if lx.cancelAtByte() {
			return lx.canceledToken()
		}
		if lx.src[lx.pos] != quote {
			lx.pos++
			continue
		}
		if lx.pos+1 < len(lx.src) && lx.src[lx.pos+1] == quote {
			escaped = true
			lx.pos += 2
			continue
		}
		text := lx.src[body:lx.pos]
		lx.pos++ // closing quote
		return token{kind: kind, text: text, pos: start, esc: escaped}
	}
	if quote == '\'' {
		return errorToken(start, "unterminated string literal")
	}
	return errorToken(start, "unterminated quoted identifier")
}

// lexNumber scans a numeric literal and holds it to JSON's number grammar
// rather than SQL's looser one.
//
// The narrower grammar is the right one because the literal is destined for the
// engine's exact-decimal literal space, which validates its spelling as JSON.
// Accepting "007" or "1." here would produce a statement that parses and then
// fails when it is lowered — exactly the split-brain rejection this package
// exists to avoid.
func (lx *lexer) lexNumber() token {
	start := lx.pos
	lx.accept('-')
	intStart := lx.pos
	if lx.cancel == nil && simdLexEnabled && len(lx.src)-lx.pos >= 16 {
		lx.pos = scanDigitsSIMD(lx.src, lx.pos)
	} else {
		for lx.pos < len(lx.src) && isDigit(lx.src[lx.pos]) {
			if lx.cancelAtByte() {
				return lx.canceledToken()
			}
			lx.pos++
		}
	}
	switch {
	case lx.pos == intStart:
		return errorToken(start, "expected a digit in numeric literal")
	case lx.pos-intStart > 1 && lx.src[intStart] == '0':
		return errorToken(start, "numeric literal has a leading zero")
	}
	if lx.pos < len(lx.src) && lx.src[lx.pos] == '.' {
		lx.pos++
		fracStart := lx.pos
		for lx.pos < len(lx.src) && isDigit(lx.src[lx.pos]) {
			if lx.cancelAtByte() {
				return lx.canceledToken()
			}
			lx.pos++
		}
		if lx.pos == fracStart {
			return errorToken(start, "expected a digit after '.' in numeric literal")
		}
	}
	if lx.pos < len(lx.src) && (lx.src[lx.pos] == 'e' || lx.src[lx.pos] == 'E') {
		lx.pos++
		if lx.pos < len(lx.src) && (lx.src[lx.pos] == '+' || lx.src[lx.pos] == '-') {
			lx.pos++
		}
		expStart := lx.pos
		for lx.pos < len(lx.src) && isDigit(lx.src[lx.pos]) {
			if lx.cancelAtByte() {
				return lx.canceledToken()
			}
			lx.pos++
		}
		if lx.pos == expStart {
			return errorToken(start, "expected a digit in the exponent of a numeric literal")
		}
	}
	// A number butted against an identifier ("1abc") is a typo, not two
	// tokens: silently lexing it as 1 followed by abc would turn a mistyped
	// literal into a confusing error somewhere else in the statement.
	if lx.pos < len(lx.src) && isIdentStart(lx.src[lx.pos]) {
		return errorToken(lx.pos, "unexpected character after a numeric literal")
	}
	return token{kind: tokNumber, text: lx.src[start:lx.pos], pos: start}
}

func errorToken(pos int, msg string) token {
	return token{kind: tokError, text: msg, pos: pos}
}

func errfToken(pos int, format string, args ...any) token {
	return token{kind: tokError, text: fmt.Sprintf(format, args...), pos: pos}
}

const (
	spaceByte = 1 << iota
	identStartByte
	identPartByte
)

// Admission validates UTF-8 before lexing. All bytes of a multibyte rune
// therefore belong to the same unquoted identifier.
var byteClass = func() [256]byte {
	var table [256]byte
	for i := range table {
		c := byte(i)
		switch {
		case c == ' ' || c >= '\t' && c <= '\r':
			table[i] = spaceByte
		case c == '_' || c >= 'A' && c <= 'Z' || c >= 'a' && c <= 'z' || c >= 0x80:
			table[i] = identStartByte | identPartByte
		case isDigit(c):
			table[i] = identPartByte
		}
	}
	return table
}()

func isIdentStart(c byte) bool { return byteClass[c]&identStartByte != 0 }
func isIdentPart(c byte) bool  { return byteClass[c]&identPartByte != 0 }
func isDigit(c byte) bool      { return c >= '0' && c <= '9' }

func skipSpaceScalar(src string, i int) int {
	for i < len(src) && byteClass[src[i]] == spaceByte {
		i++
	}
	return i
}

func scanIdentScalar(src string, i int) int {
	for i < len(src) && isIdentPart(src[i]) {
		i++
	}
	return i
}

func scanDigitsScalar(src string, i int) int {
	for i < len(src) && isDigit(src[i]) {
		i++
	}
	return i
}
