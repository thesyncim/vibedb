package sqlfunc

import (
	"fmt"
	"math"
	"strconv"
	"strings"
	"unicode/utf8"
)

// ---------------------------------------------------------------------------
// Lexer
// ---------------------------------------------------------------------------

type tokKind uint8

const (
	tokEOF tokKind = iota
	tokIdent
	tokInt
	tokFloat
	tokString
	tokParam // $1, $2, ...

	tokLParen
	tokRParen
	tokLBracket
	tokRBracket
	tokComma
	tokSemi
	tokDot
	tokDotDot    // ..
	tokAssign    // :=
	tokColonCast // ::
	tokConcat    // ||

	tokPlus
	tokMinus
	tokStar
	tokSlash
	tokPercent

	tokEq
	tokNeq // <> or !=
	tokLt
	tokLte
	tokGt
	tokGte

	tokRegexMatch    // ~
	tokRegexIMatch   // ~*
	tokRegexNotMatch // !~
	tokRegexNotIMat  // !~*

	tokLabelStart // <<
	tokLabelEnd   // >>
	tokStaticInto // synthetic target span in a SQL statement
)

type token struct {
	kind     tokKind
	lit      string // unquoted/unescaped value
	raw      string // original source text
	start    int
	end      int
	quoted   bool
	paramIdx int
}

func (t token) isKeyword(upper string) bool {
	return t.kind == tokIdent && !t.quoted && strings.EqualFold(t.lit, upper)
}

type lexer struct {
	src  string
	pos  int
	buf  [2]token
	nbuf int
}

func newLexer(src string) *lexer {
	return &lexer{src: src}
}

func (l *lexer) peek() (token, error) {
	if l.nbuf >= 1 {
		return l.buf[0], nil
	}
	t, err := l.scan()
	if err != nil {
		return token{}, err
	}
	l.buf[0] = t
	l.nbuf = 1
	return t, nil
}

func (l *lexer) peek2() (token, error) {
	if l.nbuf >= 2 {
		return l.buf[1], nil
	}
	if l.nbuf == 0 {
		t0, err := l.scan()
		if err != nil {
			return token{}, err
		}
		l.buf[0] = t0
		l.nbuf = 1
	}
	t1, err := l.scan()
	if err != nil {
		return token{}, err
	}
	l.buf[1] = t1
	l.nbuf = 2
	return t1, nil
}

func (l *lexer) next() (token, error) {
	if l.nbuf > 0 {
		t := l.buf[0]
		if l.nbuf == 2 {
			l.buf[0] = l.buf[1]
		}
		l.nbuf--
		return t, nil
	}
	return l.scan()
}

func (l *lexer) skipSpaceAndComments() error {
	n := len(l.src)
	for l.pos < n {
		c := l.src[l.pos]
		if c == ' ' || c == '\t' || c == '\n' || c == '\r' || c == '\v' || c == '\f' {
			l.pos++
			continue
		}
		// Line comment: -- ...
		if c == '-' && l.pos+1 < n && l.src[l.pos+1] == '-' {
			l.pos += 2
			for l.pos < n && l.src[l.pos] != '\n' {
				l.pos++
			}
			continue
		}
		// Nested block comment: /* ... */
		if c == '/' && l.pos+1 < n && l.src[l.pos+1] == '*' {
			l.pos += 2
			depth := 1
			for l.pos < n && depth > 0 {
				if l.src[l.pos] == '/' && l.pos+1 < n && l.src[l.pos+1] == '*' {
					depth++
					l.pos += 2
				} else if l.src[l.pos] == '*' && l.pos+1 < n && l.src[l.pos+1] == '/' {
					depth--
					l.pos += 2
				} else {
					l.pos++
				}
			}
			if depth > 0 {
				return fmt.Errorf("%w: unterminated block comment", ErrCompile)
			}
			continue
		}
		break
	}
	return nil
}

func (l *lexer) scan() (token, error) {
	if err := l.skipSpaceAndComments(); err != nil {
		return token{}, err
	}
	n := len(l.src)
	if l.pos >= n {
		return token{kind: tokEOF, start: n, end: n}, nil
	}

	start := l.pos
	c := l.src[l.pos]

	// Escape string E'...' / e'...'
	if (c == 'E' || c == 'e') && l.pos+1 < n && l.src[l.pos+1] == '\'' {
		l.pos++ // skip E
		lit, err := l.scanSingleQuotedString(true)
		if err != nil {
			return token{}, err
		}
		return token{kind: tokString, lit: lit, raw: l.src[start:l.pos], start: start, end: l.pos}, nil
	}

	// Standard single-quoted string '...'
	if c == '\'' {
		lit, err := l.scanSingleQuotedString(false)
		if err != nil {
			return token{}, err
		}
		return token{kind: tokString, lit: lit, raw: l.src[start:l.pos], start: start, end: l.pos}, nil
	}

	// Double-quoted identifier "..."
	if c == '"' {
		lit, err := l.scanDoubleQuotedIdent()
		if err != nil {
			return token{}, err
		}
		return token{kind: tokIdent, lit: lit, raw: l.src[start:l.pos], start: start, end: l.pos, quoted: true}, nil
	}

	// Dollar-quoted string ($tag$...$tag$) OR positional parameter ($1, $2, ...)
	if c == '$' {
		if tag, tagEnd, ok := matchDollarTag(l.src, l.pos); ok {
			closeRel := strings.Index(l.src[tagEnd:], tag)
			if closeRel < 0 {
				return token{}, fmt.Errorf("%w: unterminated dollar-quoted string %s", ErrCompile, tag)
			}
			body := l.src[tagEnd : tagEnd+closeRel]
			l.pos = tagEnd + closeRel + len(tag)
			return token{kind: tokString, lit: body, raw: l.src[start:l.pos], start: start, end: l.pos}, nil
		}
		if l.pos+1 < n && l.src[l.pos+1] >= '0' && l.src[l.pos+1] <= '9' {
			l.pos++
			numStart := l.pos
			for l.pos < n && l.src[l.pos] >= '0' && l.src[l.pos] <= '9' {
				l.pos++
			}
			idx, err := strconv.Atoi(l.src[numStart:l.pos])
			if err != nil || idx <= 0 {
				return token{}, fmt.Errorf("%w: invalid positional parameter %s", ErrCompile, l.src[start:l.pos])
			}
			return token{kind: tokParam, lit: l.src[start:l.pos], raw: l.src[start:l.pos], start: start, end: l.pos, paramIdx: idx}, nil
		}
		return token{}, fmt.Errorf("%w: unexpected '$' at offset %d", ErrCompile, start)
	}

	// Numbers (note: do NOT consume '..' in FOR i IN 1..10 as a float dot!)
	if (c >= '0' && c <= '9') || (c == '.' && l.pos+1 < n && l.src[l.pos+1] >= '0' && l.src[l.pos+1] <= '9') {
		isFloat := false
		if c == '.' {
			isFloat = true
			l.pos++
		}
		for l.pos < n && l.src[l.pos] >= '0' && l.src[l.pos] <= '9' {
			l.pos++
		}
		if !isFloat && l.pos < n && l.src[l.pos] == '.' && !(l.pos+1 < n && l.src[l.pos+1] == '.') {
			isFloat = true
			l.pos++
			for l.pos < n && l.src[l.pos] >= '0' && l.src[l.pos] <= '9' {
				l.pos++
			}
		}
		if l.pos < n && (l.src[l.pos] == 'e' || l.src[l.pos] == 'E') {
			isFloat = true
			l.pos++
			if l.pos < n && (l.src[l.pos] == '+' || l.src[l.pos] == '-') {
				l.pos++
			}
			expDigits := 0
			for l.pos < n && l.src[l.pos] >= '0' && l.src[l.pos] <= '9' {
				l.pos++
				expDigits++
			}
			if expDigits == 0 {
				return token{}, fmt.Errorf("%w: invalid float exponent at offset %d", ErrCompile, start)
			}
		}
		raw := l.src[start:l.pos]
		kind := tokInt
		if isFloat {
			kind = tokFloat
		}
		return token{kind: kind, lit: raw, raw: raw, start: start, end: l.pos}, nil
	}

	// Identifiers / keywords
	if isIdentStart(c) {
		l.pos++
		for l.pos < n && isIdentCont(l.src[l.pos]) {
			l.pos++
		}
		raw := l.src[start:l.pos]
		return token{kind: tokIdent, lit: raw, raw: raw, start: start, end: l.pos}, nil
	}

	// Multi-char and single-char punctuation/operators
	nextChar := byte(0)
	if l.pos+1 < n {
		nextChar = l.src[l.pos+1]
	}

	switch c {
	case '(':
		l.pos++
		return token{kind: tokLParen, lit: "(", raw: "(", start: start, end: l.pos}, nil
	case ')':
		l.pos++
		return token{kind: tokRParen, lit: ")", raw: ")", start: start, end: l.pos}, nil
	case '[':
		l.pos++
		return token{kind: tokLBracket, lit: "[", raw: "[", start: start, end: l.pos}, nil
	case ']':
		l.pos++
		return token{kind: tokRBracket, lit: "]", raw: "]", start: start, end: l.pos}, nil
	case ',':
		l.pos++
		return token{kind: tokComma, lit: ",", raw: ",", start: start, end: l.pos}, nil
	case ';':
		l.pos++
		return token{kind: tokSemi, lit: ";", raw: ";", start: start, end: l.pos}, nil
	case '.':
		if nextChar == '.' {
			l.pos += 2
			return token{kind: tokDotDot, lit: "..", raw: "..", start: start, end: l.pos}, nil
		}
		l.pos++
		return token{kind: tokDot, lit: ".", raw: ".", start: start, end: l.pos}, nil
	case ':':
		if nextChar == '=' {
			l.pos += 2
			return token{kind: tokAssign, lit: ":=", raw: ":=", start: start, end: l.pos}, nil
		}
		if nextChar == ':' {
			l.pos += 2
			return token{kind: tokColonCast, lit: "::", raw: "::", start: start, end: l.pos}, nil
		}
		return token{}, fmt.Errorf("%w: unexpected ':' at offset %d", ErrCompile, start)
	case '|':
		if nextChar == '|' {
			l.pos += 2
			return token{kind: tokConcat, lit: "||", raw: "||", start: start, end: l.pos}, nil
		}
		return token{}, fmt.Errorf("%w: unexpected '|' at offset %d", ErrCompile, start)
	case '+':
		l.pos++
		return token{kind: tokPlus, lit: "+", raw: "+", start: start, end: l.pos}, nil
	case '-':
		l.pos++
		return token{kind: tokMinus, lit: "-", raw: "-", start: start, end: l.pos}, nil
	case '*':
		l.pos++
		return token{kind: tokStar, lit: "*", raw: "*", start: start, end: l.pos}, nil
	case '/':
		l.pos++
		return token{kind: tokSlash, lit: "/", raw: "/", start: start, end: l.pos}, nil
	case '%':
		l.pos++
		return token{kind: tokPercent, lit: "%", raw: "%", start: start, end: l.pos}, nil
	case '=':
		l.pos++
		return token{kind: tokEq, lit: "=", raw: "=", start: start, end: l.pos}, nil
	case '<':
		if nextChar == '>' {
			l.pos += 2
			return token{kind: tokNeq, lit: "<>", raw: "<>", start: start, end: l.pos}, nil
		}
		if nextChar == '=' {
			l.pos += 2
			return token{kind: tokLte, lit: "<=", raw: "<=", start: start, end: l.pos}, nil
		}
		if nextChar == '<' {
			l.pos += 2
			return token{kind: tokLabelStart, lit: "<<", raw: "<<", start: start, end: l.pos}, nil
		}
		l.pos++
		return token{kind: tokLt, lit: "<", raw: "<", start: start, end: l.pos}, nil
	case '>':
		if nextChar == '=' {
			l.pos += 2
			return token{kind: tokGte, lit: ">=", raw: ">=", start: start, end: l.pos}, nil
		}
		if nextChar == '>' {
			l.pos += 2
			return token{kind: tokLabelEnd, lit: ">>", raw: ">>", start: start, end: l.pos}, nil
		}
		l.pos++
		return token{kind: tokGt, lit: ">", raw: ">", start: start, end: l.pos}, nil
	case '!':
		if nextChar == '=' {
			l.pos += 2
			return token{kind: tokNeq, lit: "!=", raw: "!=", start: start, end: l.pos}, nil
		}
		if nextChar == '~' {
			if l.pos+2 < n && l.src[l.pos+2] == '*' {
				l.pos += 3
				return token{kind: tokRegexNotIMat, lit: "!~*", raw: "!~*", start: start, end: l.pos}, nil
			}
			l.pos += 2
			return token{kind: tokRegexNotMatch, lit: "!~", raw: "!~", start: start, end: l.pos}, nil
		}
		return token{}, fmt.Errorf("%w: unexpected '!' at offset %d", ErrCompile, start)
	case '~':
		if nextChar == '*' {
			l.pos += 2
			return token{kind: tokRegexIMatch, lit: "~*", raw: "~*", start: start, end: l.pos}, nil
		}
		l.pos++
		return token{kind: tokRegexMatch, lit: "~", raw: "~", start: start, end: l.pos}, nil
	default:
		return token{}, fmt.Errorf("%w: unexpected character %q at offset %d", ErrCompile, c, start)
	}
}

func (l *lexer) scanSingleQuotedString(cEscapes bool) (string, error) {
	l.pos++ // skip opening '\''
	var b strings.Builder
	n := len(l.src)
	for l.pos < n {
		c := l.src[l.pos]
		if c == '\'' {
			if l.pos+1 < n && l.src[l.pos+1] == '\'' {
				b.WriteByte('\'')
				l.pos += 2
				continue
			}
			l.pos++
			return b.String(), nil
		}
		if cEscapes && c == '\\' {
			l.pos++
			if l.pos >= n {
				return "", fmt.Errorf("%w: unterminated escape sequence in string literal", ErrCompile)
			}
			esc := l.src[l.pos]
			l.pos++
			switch esc {
			case 'n':
				b.WriteByte('\n')
			case 'r':
				b.WriteByte('\r')
			case 't':
				b.WriteByte('\t')
			case 'b':
				b.WriteByte('\b')
			case 'f':
				b.WriteByte('\f')
			case '\\', '\'':
				b.WriteByte(esc)
			case 'x':
				if l.pos+2 <= n {
					if v, err := strconv.ParseUint(l.src[l.pos:l.pos+2], 16, 8); err == nil {
						b.WriteByte(byte(v))
						l.pos += 2
						continue
					}
				}
				return "", fmt.Errorf("%w: invalid \\x escape in string literal", ErrCompile)
			case 'u':
				if l.pos+4 <= n {
					if v, err := strconv.ParseUint(l.src[l.pos:l.pos+4], 16, 32); err == nil {
						var tmp [4]byte
						w := utf8.EncodeRune(tmp[:], rune(v))
						b.Write(tmp[:w])
						l.pos += 4
						continue
					}
				}
				return "", fmt.Errorf("%w: invalid \\u escape in string literal", ErrCompile)
			default:
				b.WriteByte(esc)
			}
			continue
		}
		b.WriteByte(c)
		l.pos++
	}
	return "", fmt.Errorf("%w: unterminated string literal", ErrCompile)
}

func (l *lexer) scanDoubleQuotedIdent() (string, error) {
	l.pos++ // skip opening '"'
	var b strings.Builder
	n := len(l.src)
	for l.pos < n {
		c := l.src[l.pos]
		if c == '"' {
			if l.pos+1 < n && l.src[l.pos+1] == '"' {
				b.WriteByte('"')
				l.pos += 2
				continue
			}
			l.pos++
			return b.String(), nil
		}
		b.WriteByte(c)
		l.pos++
	}
	return "", fmt.Errorf("%w: unterminated quoted identifier", ErrCompile)
}

// ---------------------------------------------------------------------------
// Compile-time AST (discarded after bytecode emission)
// ---------------------------------------------------------------------------

type exprNode interface {
	exprTag()
}

type litExpr struct {
	kind ValueKind
	b    bool
	i    int64
	f    float64
	s    string
}

func (*litExpr) exprTag() {}

type identExpr struct {
	name string
}

func (*identExpr) exprTag() {}

type paramExpr struct {
	index int // 1-based
}

func (*paramExpr) exprTag() {}

type unaryExpr struct {
	op   tokKind // tokMinus, tokPlus, or 0 for NOT
	not  bool
	expr exprNode
}

func (*unaryExpr) exprTag() {}

type binaryExpr struct {
	op    tokKind
	kwOp  string // "AND", "OR", "LIKE", "ILIKE", "IS_DISTINCT", "IS_NOT_DISTINCT"
	not   bool   // for NOT LIKE / NOT ILIKE
	esc   byte   // optional LIKE escape byte
	left  exprNode
	right exprNode
}

func (*binaryExpr) exprTag() {}

type isExpr struct {
	expr   exprNode
	target string // "NULL", "TRUE", "FALSE"
	not    bool
}

func (*isExpr) exprTag() {}

type betweenExpr struct {
	expr exprNode
	low  exprNode
	high exprNode
	not  bool
}

func (*betweenExpr) exprTag() {}

type inExpr struct {
	expr  exprNode
	items []exprNode
	not   bool
}

func (*inExpr) exprTag() {}

type castExpr struct {
	expr   exprNode
	target castTarget
}

func (*castExpr) exprTag() {}

type callExpr struct {
	schema string // lowercase
	name   string // lowercase
	args   []exprNode
}

func (*callExpr) exprTag() {}

type coalesceExpr struct {
	args []exprNode
}

func (*coalesceExpr) exprTag() {}

type caseWhen struct {
	cond exprNode
	then exprNode
}

type caseExpr struct {
	switchExpr exprNode // nil for searched CASE WHEN
	whens      []caseWhen
	elseExpr   exprNode
}

func (*caseExpr) exprTag() {}

// PL/pgSQL Statement AST
type stmtNode interface {
	stmtTag()
}

type declVar struct {
	cursorArgs  []cursorParam
	noScroll    bool
	cursorQuery stmtNode
	name        string // lowercase
	typeName    string
	isConst     bool
	notNull     bool
	initExpr    exprNode
}

type blockStmt struct {
	handlers []exceptionClause
	decls    []declVar
	stmts    []stmtNode
}

func (*blockStmt) stmtTag() {}

type assignStmt struct {
	varName string // lowercase
	expr    exprNode
}

func (*assignStmt) stmtTag() {}

type returnStmt struct {
	expr exprNode // nil => RETURN NULL
}

func (*returnStmt) stmtTag() {}

type nullStmt struct{}

func (*nullStmt) stmtTag() {}

type performStmt struct {
	expr exprNode
}

func (*performStmt) stmtTag() {}

type ifBranch struct {
	cond  exprNode
	stmts []stmtNode
}

type ifStmt struct {
	branches  []ifBranch
	elseStmts []stmtNode
}

func (*ifStmt) stmtTag() {}

type whileStmt struct {
	cond  exprNode
	stmts []stmtNode
}

func (*whileStmt) stmtTag() {}

type loopStmt struct {
	stmts []stmtNode
}

func (*loopStmt) stmtTag() {}

type forRangeStmt struct {
	varName   string // lowercase
	reverse   bool
	startExpr exprNode
	endExpr   exprNode
	stepExpr  exprNode // optional BY step
	stmts     []stmtNode
}

func (*forRangeStmt) stmtTag() {}

type caseStmtBranch struct {
	conds []exprNode
	stmts []stmtNode
}

type caseStmt struct {
	switchExpr exprNode
	branches   []caseStmtBranch
	elseStmts  []stmtNode
	hasElse    bool
}

func (*caseStmt) stmtTag() {}

type exitContinueStmt struct {
	isContinue bool
	whenExpr   exprNode
}

func (*exitContinueStmt) stmtTag() {}

// ---------------------------------------------------------------------------
// Parser
// ---------------------------------------------------------------------------

type parser struct {
	hasCursor bool
	l         *lexer
	allowDML  bool
}

func newParser(src string) *parser {
	return &parser{l: newLexer(src)}
}

func (p *parser) parseSQLBody() ([]exprNode, error) {
	var exprs []exprNode
	for {
		pk, err := p.l.peek()
		if err != nil {
			return nil, err
		}
		if pk.kind == tokEOF {
			break
		}
		if pk.kind == tokSemi {
			_, _ = p.l.next()
			continue
		}
		if pk.isKeyword("SELECT") {
			_, _ = p.l.next()
		}
		e, err := p.parseExpr()
		if err != nil {
			return nil, err
		}
		// Optional column alias: SELECT expr [AS alias]
		pk, err = p.l.peek()
		if err != nil {
			return nil, err
		}
		if pk.isKeyword("AS") {
			_, _ = p.l.next()
			alias, err := p.l.next()
			if err != nil || alias.kind != tokIdent {
				return nil, fmt.Errorf("%w: expected alias after AS", ErrCompile)
			}
			pk, err = p.l.peek()
			if err != nil {
				return nil, err
			}
		}
		if pk.isKeyword("FROM") {
			return nil, fmt.Errorf("%w: SELECT ... FROM is not supported in scalar LANGUAGE sql functions", ErrCompile)
		}
		if pk.kind == tokSemi {
			_, _ = p.l.next()
		} else if pk.kind != tokEOF {
			return nil, fmt.Errorf("%w: unexpected token %q in SQL function body", ErrCompile, pk.raw)
		}
		exprs = append(exprs, e)
	}
	if len(exprs) == 0 {
		return nil, fmt.Errorf("%w: empty LANGUAGE sql function body", ErrCompile)
	}
	return exprs, nil
}

func (p *parser) parsePLpgSQLBody() (*blockStmt, error) {
	blk, err := p.parseBlock()
	if err != nil {
		return nil, err
	}
	for {
		pk, err := p.l.peek()
		if err != nil {
			return nil, err
		}
		if pk.kind == tokSemi {
			_, _ = p.l.next()
			continue
		}
		if pk.kind != tokEOF {
			return nil, fmt.Errorf("%w: unexpected trailing token %q after END", ErrCompile, pk.raw)
		}
		break
	}
	return blk, nil
}

func (p *parser) parseBlock() (*blockStmt, error) {
	// Optional <<label>>
	var label string
	pk, err := p.l.peek()
	if err != nil {
		return nil, err
	}
	if pk.kind == tokLabelStart {
		_, _ = p.l.next()
		lbl, err := p.l.next()
		if err != nil || lbl.kind != tokIdent {
			return nil, fmt.Errorf("%w: expected label identifier after <<", ErrCompile)
		}
		label = lbl.lit
		endLbl, err := p.l.next()
		if err != nil || endLbl.kind != tokLabelEnd {
			return nil, fmt.Errorf("%w: expected >> after block label", ErrCompile)
		}
		pk, err = p.l.peek()
		if err != nil {
			return nil, err
		}
	}

	var decls []declVar
	if pk.isKeyword("DECLARE") {
		_, _ = p.l.next()
		for {
			dp, err := p.l.peek()
			if err != nil {
				return nil, err
			}
			if dp.isKeyword("BEGIN") || dp.kind == tokEOF {
				break
			}
			if dp.kind == tokSemi {
				_, _ = p.l.next()
				continue
			}
			d, err := p.parseDeclVar()
			if err != nil {
				return nil, err
			}
			decls = append(decls, d)
		}
	}

	beginTok, err := p.l.next()
	if err != nil {
		return nil, err
	}
	if !beginTok.isKeyword("BEGIN") {
		return nil, fmt.Errorf("%w: expected BEGIN in PL/pgSQL block, got %q", ErrCompile, beginTok.raw)
	}

	stmts, err := p.parseStmtList("END", "EXCEPTION")
	if err != nil {
		return nil, err
	}
	handlers, err := p.parseExceptionClauses()
	if err != nil {
		return nil, err
	}
	endTok, err := p.l.next()
	if err != nil || !endTok.isKeyword("END") {
		return nil, fmt.Errorf("%w: expected END to close BEGIN block", ErrCompile)
	}
	// Optional block label after END
	afterEnd, err := p.l.peek()
	if err != nil {
		return nil, err
	}
	if afterEnd.kind == tokIdent && !afterEnd.isKeyword("IF") && !afterEnd.isKeyword("LOOP") && !afterEnd.isKeyword("CASE") {
		if label == "" || !strings.EqualFold(label, afterEnd.lit) {
			return nil, fmt.Errorf("%w: unmatched END label %q", ErrCompile, afterEnd.raw)
		}
		_, _ = p.l.next()
	}
	return &blockStmt{decls: decls, stmts: stmts, handlers: handlers}, nil
}

func (p *parser) parseDeclVar() (declVar, error) {
	nameTok, err := p.l.next()
	if err != nil {
		return declVar{}, err
	}
	if nameTok.kind != tokIdent {
		return declVar{}, fmt.Errorf("%w: expected variable name in DECLARE, got %q", ErrCompile, nameTok.raw)
	}
	d := declVar{name: strings.ToLower(nameTok.lit)}

	pk, err := p.l.peek()
	if err != nil {
		return declVar{}, err
	}
	if p.allowDML && (pk.isKeyword("CURSOR") || pk.isKeyword("REFCURSOR") || pk.isKeyword("SCROLL") || pk.isKeyword("NO")) {
		return p.parseCursorDecl(d)
	}
	if pk.isKeyword("CONSTANT") {
		_, _ = p.l.next()
		d.isConst = true
	}

	// Parse type name up to NOT NULL / := / = / DEFAULT / ;
	var typeToks []token
	depth := 0
	for {
		tp, err := p.l.peek()
		if err != nil {
			return declVar{}, err
		}
		if tp.kind == tokEOF || depth == 0 && (tp.kind == tokSemi || tp.kind == tokAssign || tp.kind == tokEq ||
			tp.isKeyword("DEFAULT") || tp.isKeyword("NOT")) {
			break
		}
		t, err := p.l.next()
		if err != nil {
			return declVar{}, err
		}
		if t.kind == tokLParen {
			depth++
		} else if t.kind == tokRParen {
			depth--
		}
		typeToks = append(typeToks, t)
	}
	if len(typeToks) == 0 {
		return declVar{}, fmt.Errorf("%w: missing type for declared variable %q", ErrCompile, d.name)
	}
	d.typeName = joinTypeTokens(typeToks)

	pk, err = p.l.peek()
	if err != nil {
		return declVar{}, err
	}
	if pk.isKeyword("NOT") {
		_, _ = p.l.next()
		nullTok, err := p.l.next()
		if err != nil || !nullTok.isKeyword("NULL") {
			return declVar{}, fmt.Errorf("%w: expected NULL after NOT in DECLARE", ErrCompile)
		}
		d.notNull = true
		pk, err = p.l.peek()
		if err != nil {
			return declVar{}, err
		}
	}

	if pk.kind == tokAssign || pk.kind == tokEq || pk.isKeyword("DEFAULT") {
		_, _ = p.l.next()
		initExpr, err := p.parseExpr()
		if err != nil {
			return declVar{}, err
		}
		d.initExpr = initExpr
	}

	semi, err := p.l.next()
	if err != nil || semi.kind != tokSemi {
		return declVar{}, fmt.Errorf("%w: expected ';' after variable declaration %q, got %q", ErrCompile, d.name, semi.raw)
	}
	return d, nil
}

func (p *parser) parseStmtList(stopKeywords ...string) ([]stmtNode, error) {
	var stmts []stmtNode
	for {
		pk, err := p.l.peek()
		if err != nil {
			return nil, err
		}
		if pk.kind == tokEOF {
			break
		}
		if pk.kind == tokSemi {
			_, _ = p.l.next()
			continue
		}
		stop := false
		for _, kw := range stopKeywords {
			if pk.isKeyword(kw) {
				stop = true
				break
			}
		}
		if stop {
			break
		}
		st, err := p.parseStmt()
		if err != nil {
			return nil, err
		}
		stmts = append(stmts, st)
	}
	return stmts, nil
}

func (p *parser) parseStmt() (stmtNode, error) {
	pk, err := p.l.peek()
	if err != nil {
		return nil, err
	}
	switch {
	case p.allowDML && (pk.isKeyword("OPEN") || pk.isKeyword("MOVE") || pk.isKeyword("FETCH") || pk.isKeyword("CLOSE")):
		return p.parseCursorStmt()
	case p.allowDML && pk.isKeyword("EXECUTE"):
		return p.parseExecute()
	case p.allowDML && (pk.isKeyword("INSERT") || pk.isKeyword("UPDATE") || pk.isKeyword("DELETE")):
		return p.parseMutation()
	case pk.isKeyword("GET") && p.isStackedDiagnostics():
		return p.parseDiagnostics()
	case pk.isKeyword("RAISE"):
		return p.parseRaise()
	case pk.isKeyword("ASSERT"):
		return p.parseAssert()
	case pk.isKeyword("RETURN"):
		_, _ = p.l.next()
		nextPk, err := p.l.peek()
		if err != nil {
			return nil, err
		}
		var e exprNode
		if nextPk.kind != tokSemi {
			e, err = p.parseExpr()
			if err != nil {
				return nil, err
			}
		}
		if err := p.expectSemi("RETURN"); err != nil {
			return nil, err
		}
		return &returnStmt{expr: e}, nil

	case pk.isKeyword("NULL"):
		_, _ = p.l.next()
		if err := p.expectSemi("NULL"); err != nil {
			return nil, err
		}
		return &nullStmt{}, nil

	case pk.isKeyword("PERFORM"):
		_, _ = p.l.next()
		e, err := p.parseExpr()
		if err != nil {
			return nil, err
		}
		if err := p.expectSemi("PERFORM"); err != nil {
			return nil, err
		}
		return &performStmt{expr: e}, nil

	case p.allowDML && pk.isKeyword("SELECT") && p.tableSelect():
		return p.parseMutation()
	case pk.isKeyword("SELECT"):
		// SELECT expr INTO [STRICT] var;
		_, _ = p.l.next()
		e, err := p.parseExpr()
		if err != nil {
			return nil, err
		}
		intoTok, err := p.l.next()
		if err != nil || !intoTok.isKeyword("INTO") {
			return nil, fmt.Errorf("%w: expected INTO in PL/pgSQL SELECT statement, got %q", ErrCompile, intoTok.raw)
		}
		t2, err := p.l.peek()
		if err != nil {
			return nil, err
		}
		if t2.isKeyword("STRICT") {
			_, _ = p.l.next()
		}
		varTok, err := p.l.next()
		if err != nil || varTok.kind != tokIdent {
			return nil, fmt.Errorf("%w: expected target variable after INTO", ErrCompile)
		}
		if err := p.expectSemi("SELECT INTO"); err != nil {
			return nil, err
		}
		return &assignStmt{varName: strings.ToLower(varTok.lit), expr: e}, nil

	case pk.isKeyword("IF"):
		return p.parseIfStmt()

	case pk.isKeyword("WHILE"):
		return p.parseWhileStmt()

	case pk.isKeyword("FOR"):
		return p.parseForStmt()

	case pk.isKeyword("LOOP"):
		return p.parseLoopStmt()

	case pk.isKeyword("CASE"):
		return p.parseCaseStmt()

	case pk.isKeyword("EXIT"), pk.isKeyword("CONTINUE"):
		isCont := pk.isKeyword("CONTINUE")
		_, _ = p.l.next()
		var whenExpr exprNode
		nxt, err := p.l.peek()
		if err != nil {
			return nil, err
		}
		if nxt.isKeyword("WHEN") {
			_, _ = p.l.next()
			whenExpr, err = p.parseExpr()
			if err != nil {
				return nil, err
			}
		}
		if err := p.expectSemi("EXIT/CONTINUE"); err != nil {
			return nil, err
		}
		return &exitContinueStmt{isContinue: isCont, whenExpr: whenExpr}, nil

	case pk.isKeyword("DECLARE"), pk.isKeyword("BEGIN"), pk.kind == tokLabelStart:
		blk, err := p.parseBlock()
		if err != nil {
			return nil, err
		}
		if err := p.expectSemi("nested block END"); err != nil {
			return nil, err
		}
		return blk, nil

	case pk.kind == tokIdent:
		// Variable assignment: var := expr; or var = expr;
		p2, err := p.l.peek2()
		if err != nil {
			return nil, err
		}
		if p2.kind == tokAssign || p2.kind == tokEq {
			varTok, _ := p.l.next()
			_, _ = p.l.next()
			e, err := p.parseExpr()
			if err != nil {
				return nil, err
			}
			if err := p.expectSemi("assignment"); err != nil {
				return nil, err
			}
			return &assignStmt{varName: strings.ToLower(varTok.lit), expr: e}, nil
		}
		return nil, fmt.Errorf("%w starting with %q", ErrUnsupportedBlock, pk.raw)

	default:
		return nil, fmt.Errorf("%w: unexpected token %q in PL/pgSQL statement", ErrCompile, pk.raw)
	}
}

func (p *parser) expectSemi(ctx string) error {
	t, err := p.l.next()
	if err != nil {
		return err
	}
	if t.kind != tokSemi {
		return fmt.Errorf("%w: expected ';' after %s, got %q", ErrCompile, ctx, t.raw)
	}
	return nil
}

func (p *parser) parseIfStmt() (*ifStmt, error) {
	_, _ = p.l.next() // IF
	cond, err := p.parseExpr()
	if err != nil {
		return nil, err
	}
	thenTok, err := p.l.next()
	if err != nil || !thenTok.isKeyword("THEN") {
		return nil, fmt.Errorf("%w: expected THEN after IF condition, got %q", ErrCompile, thenTok.raw)
	}
	body, err := p.parseStmtList("ELSIF", "ELSEIF", "ELSE", "END")
	if err != nil {
		return nil, err
	}
	stmt := &ifStmt{branches: []ifBranch{{cond: cond, stmts: body}}}

	for {
		pk, err := p.l.peek()
		if err != nil {
			return nil, err
		}
		if pk.isKeyword("ELSIF") || pk.isKeyword("ELSEIF") {
			_, _ = p.l.next()
			eCond, err := p.parseExpr()
			if err != nil {
				return nil, err
			}
			tTok, err := p.l.next()
			if err != nil || !tTok.isKeyword("THEN") {
				return nil, fmt.Errorf("%w: expected THEN after ELSIF condition, got %q", ErrCompile, tTok.raw)
			}
			eBody, err := p.parseStmtList("ELSIF", "ELSEIF", "ELSE", "END")
			if err != nil {
				return nil, err
			}
			stmt.branches = append(stmt.branches, ifBranch{cond: eCond, stmts: eBody})
			continue
		}
		if pk.isKeyword("ELSE") {
			_, _ = p.l.next()
			elseBody, err := p.parseStmtList("END")
			if err != nil {
				return nil, err
			}
			stmt.elseStmts = elseBody
		}
		break
	}

	endTok, err := p.l.next()
	if err != nil || !endTok.isKeyword("END") {
		return nil, fmt.Errorf("%w: expected END IF, got %q", ErrCompile, endTok.raw)
	}
	ifTok, err := p.l.next()
	if err != nil || !ifTok.isKeyword("IF") {
		return nil, fmt.Errorf("%w: expected IF after END, got %q", ErrCompile, ifTok.raw)
	}
	if err := p.expectSemi("END IF"); err != nil {
		return nil, err
	}
	return stmt, nil
}

func (p *parser) parseWhileStmt() (*whileStmt, error) {
	_, _ = p.l.next() // WHILE
	cond, err := p.parseExpr()
	if err != nil {
		return nil, err
	}
	loopTok, err := p.l.next()
	if err != nil || !loopTok.isKeyword("LOOP") {
		return nil, fmt.Errorf("%w: expected LOOP after WHILE condition, got %q", ErrCompile, loopTok.raw)
	}
	body, err := p.parseLoopBody()
	if err != nil {
		return nil, err
	}
	return &whileStmt{cond: cond, stmts: body}, nil
}

func (p *parser) parseLoopStmt() (*loopStmt, error) {
	_, _ = p.l.next() // LOOP
	body, err := p.parseLoopBody()
	if err != nil {
		return nil, err
	}
	return &loopStmt{stmts: body}, nil
}

func (p *parser) parseForStmt() (*forRangeStmt, error) {
	_, _ = p.l.next() // FOR
	varTok, err := p.l.next()
	if err != nil || varTok.kind != tokIdent {
		return nil, fmt.Errorf("%w: expected loop variable after FOR, got %q", ErrCompile, varTok.raw)
	}
	inTok, err := p.l.next()
	if err != nil || !inTok.isKeyword("IN") {
		return nil, fmt.Errorf("%w: expected IN after FOR variable, got %q", ErrCompile, inTok.raw)
	}
	reverse := false
	pk, err := p.l.peek()
	if err != nil {
		return nil, err
	}
	if pk.isKeyword("REVERSE") {
		_, _ = p.l.next()
		reverse = true
	}
	startExpr, err := p.parseExpr()
	if err != nil {
		return nil, err
	}
	dd, err := p.l.next()
	if err != nil || dd.kind != tokDotDot {
		return nil, fmt.Errorf("%w: expected '..' in FOR range loop, got %q", ErrCompile, dd.raw)
	}
	endExpr, err := p.parseExpr()
	if err != nil {
		return nil, err
	}
	var stepExpr exprNode
	pk, err = p.l.peek()
	if err != nil {
		return nil, err
	}
	if pk.isKeyword("BY") {
		_, _ = p.l.next()
		stepExpr, err = p.parseExpr()
		if err != nil {
			return nil, err
		}
	}
	loopTok, err := p.l.next()
	if err != nil || !loopTok.isKeyword("LOOP") {
		return nil, fmt.Errorf("%w: expected LOOP in FOR statement, got %q", ErrCompile, loopTok.raw)
	}
	body, err := p.parseLoopBody()
	if err != nil {
		return nil, err
	}
	return &forRangeStmt{
		varName:   strings.ToLower(varTok.lit),
		reverse:   reverse,
		startExpr: startExpr,
		endExpr:   endExpr,
		stepExpr:  stepExpr,
		stmts:     body,
	}, nil
}

func (p *parser) parseLoopBody() ([]stmtNode, error) {
	body, err := p.parseStmtList("END")
	if err != nil {
		return nil, err
	}
	if err := p.expectEndLoop(); err != nil {
		return nil, err
	}
	return body, nil
}

func (p *parser) expectEndLoop() error {
	endTok, err := p.l.next()
	if err != nil || !endTok.isKeyword("END") {
		return fmt.Errorf("%w: expected END LOOP, got %q", ErrCompile, endTok.raw)
	}
	loopTok, err := p.l.next()
	if err != nil || !loopTok.isKeyword("LOOP") {
		return fmt.Errorf("%w: expected LOOP after END, got %q", ErrCompile, loopTok.raw)
	}
	return p.expectSemi("END LOOP")
}

func (p *parser) parseCaseStmt() (*caseStmt, error) {
	_, _ = p.l.next() // CASE
	cs := &caseStmt{}
	pk, err := p.l.peek()
	if err != nil {
		return nil, err
	}
	if !pk.isKeyword("WHEN") {
		cs.switchExpr, err = p.parseExpr()
		if err != nil {
			return nil, err
		}
	}
	for {
		pk, err = p.l.peek()
		if err != nil {
			return nil, err
		}
		if pk.isKeyword("WHEN") {
			_, _ = p.l.next()
			var conds []exprNode
			for {
				c, err := p.parseExpr()
				if err != nil {
					return nil, err
				}
				conds = append(conds, c)
				cp, err := p.l.peek()
				if err != nil {
					return nil, err
				}
				if cp.kind == tokComma {
					_, _ = p.l.next()
					continue
				}
				break
			}
			thenTok, err := p.l.next()
			if err != nil || !thenTok.isKeyword("THEN") {
				return nil, fmt.Errorf("%w: expected THEN in CASE statement, got %q", ErrCompile, thenTok.raw)
			}
			body, err := p.parseStmtList("WHEN", "ELSE", "END")
			if err != nil {
				return nil, err
			}
			cs.branches = append(cs.branches, caseStmtBranch{conds: conds, stmts: body})
			continue
		}
		if pk.isKeyword("ELSE") {
			_, _ = p.l.next()
			cs.hasElse = true
			cs.elseStmts, err = p.parseStmtList("END")
			if err != nil {
				return nil, err
			}
		}
		break
	}
	endTok, err := p.l.next()
	if err != nil || !endTok.isKeyword("END") {
		return nil, fmt.Errorf("%w: expected END CASE, got %q", ErrCompile, endTok.raw)
	}
	caseTok, err := p.l.next()
	if err != nil || !caseTok.isKeyword("CASE") {
		return nil, fmt.Errorf("%w: expected CASE after END, got %q", ErrCompile, caseTok.raw)
	}
	if err := p.expectSemi("END CASE"); err != nil {
		return nil, err
	}
	if len(cs.branches) == 0 {
		return nil, fmt.Errorf("%w: CASE requires a WHEN branch", ErrCompile)
	}
	return cs, nil
}

// ---------------------------------------------------------------------------
// Expression Parser (PostgreSQL precedence)
// ---------------------------------------------------------------------------

func (p *parser) parseExpr() (exprNode, error) {
	return p.parseOr()
}

func (p *parser) parseOr() (exprNode, error) {
	left, err := p.parseAnd()
	if err != nil {
		return nil, err
	}
	for {
		pk, err := p.l.peek()
		if err != nil {
			return nil, err
		}
		if !pk.isKeyword("OR") {
			return left, nil
		}
		_, _ = p.l.next()
		right, err := p.parseAnd()
		if err != nil {
			return nil, err
		}
		left = &binaryExpr{kwOp: "OR", left: left, right: right}
	}
}

func (p *parser) parseAnd() (exprNode, error) {
	left, err := p.parseNot()
	if err != nil {
		return nil, err
	}
	for {
		pk, err := p.l.peek()
		if err != nil {
			return nil, err
		}
		if !pk.isKeyword("AND") {
			return left, nil
		}
		_, _ = p.l.next()
		right, err := p.parseNot()
		if err != nil {
			return nil, err
		}
		left = &binaryExpr{kwOp: "AND", left: left, right: right}
	}
}

func (p *parser) parseNot() (exprNode, error) {
	pk, err := p.l.peek()
	if err != nil {
		return nil, err
	}
	if pk.isKeyword("NOT") {
		_, _ = p.l.next()
		e, err := p.parseNot()
		if err != nil {
			return nil, err
		}
		return &unaryExpr{not: true, expr: e}, nil
	}
	return p.parseIs()
}

func (p *parser) parseIs() (exprNode, error) {
	left, err := p.parseComparison()
	if err != nil {
		return nil, err
	}
	for {
		pk, err := p.l.peek()
		if err != nil {
			return nil, err
		}
		if !pk.isKeyword("IS") {
			return left, nil
		}
		_, _ = p.l.next()
		not := false
		pk, err = p.l.peek()
		if err != nil {
			return nil, err
		}
		if pk.isKeyword("NOT") {
			not = true
			_, _ = p.l.next()
			pk, err = p.l.peek()
			if err != nil {
				return nil, err
			}
		}
		switch {
		case pk.isKeyword("NULL"):
			_, _ = p.l.next()
			left = &isExpr{expr: left, target: "NULL", not: not}
		case pk.isKeyword("TRUE"):
			_, _ = p.l.next()
			left = &isExpr{expr: left, target: "TRUE", not: not}
		case pk.isKeyword("FALSE"):
			_, _ = p.l.next()
			left = &isExpr{expr: left, target: "FALSE", not: not}
		case pk.isKeyword("DISTINCT"):
			_, _ = p.l.next()
			fromTok, err := p.l.next()
			if err != nil || !fromTok.isKeyword("FROM") {
				return nil, fmt.Errorf("%w: expected FROM after IS [NOT] DISTINCT", ErrCompile)
			}
			right, err := p.parseComparison()
			if err != nil {
				return nil, err
			}
			kw := "IS_DISTINCT"
			if not {
				kw = "IS_NOT_DISTINCT"
			}
			left = &binaryExpr{kwOp: kw, left: left, right: right}
		default:
			return nil, fmt.Errorf("%w: unexpected token %q after IS", ErrCompile, pk.raw)
		}
	}
}

func (p *parser) parseComparison() (exprNode, error) {
	left, err := p.parseConcat()
	if err != nil {
		return nil, err
	}
	for {
		pk, err := p.l.peek()
		if err != nil {
			return nil, err
		}
		switch pk.kind {
		case tokEq, tokNeq, tokLt, tokLte, tokGt, tokGte,
			tokRegexMatch, tokRegexIMatch, tokRegexNotMatch, tokRegexNotIMat:
			opTok, _ := p.l.next()
			right, err := p.parseConcat()
			if err != nil {
				return nil, err
			}
			left = &binaryExpr{op: opTok.kind, left: left, right: right}
			continue
		}

		// [NOT] LIKE / ILIKE / BETWEEN / IN
		not := false
		if pk.isKeyword("NOT") {
			p2, err := p.l.peek2()
			if err != nil {
				return nil, err
			}
			if p2.isKeyword("LIKE") || p2.isKeyword("ILIKE") || p2.isKeyword("BETWEEN") || p2.isKeyword("IN") {
				not = true
				_, _ = p.l.next()
				pk, err = p.l.peek()
				if err != nil {
					return nil, err
				}
			} else {
				return left, nil
			}
		}

		if pk.isKeyword("LIKE") || pk.isKeyword("ILIKE") {
			kw := strings.ToUpper(pk.lit)
			_, _ = p.l.next()
			right, err := p.parseConcat()
			if err != nil {
				return nil, err
			}
			var esc byte = '\\'
			ep, err := p.l.peek()
			if err != nil {
				return nil, err
			}
			if ep.isKeyword("ESCAPE") {
				_, _ = p.l.next()
				et, err := p.l.next()
				if err != nil || et.kind != tokString {
					return nil, fmt.Errorf("%w: expected string literal after ESCAPE", ErrCompile)
				}
				if len(et.lit) == 0 {
					esc = 0
				} else if len(et.lit) == 1 {
					esc = et.lit[0]
				} else {
					return nil, fmt.Errorf("%w: ESCAPE string must be zero or one byte", ErrCompile)
				}
			}
			left = &binaryExpr{kwOp: kw, not: not, esc: esc, left: left, right: right}
			continue
		}

		if pk.isKeyword("BETWEEN") {
			_, _ = p.l.next()
			low, err := p.parseConcat()
			if err != nil {
				return nil, err
			}
			andTok, err := p.l.next()
			if err != nil || !andTok.isKeyword("AND") {
				return nil, fmt.Errorf("%w: expected AND in BETWEEN expression", ErrCompile)
			}
			high, err := p.parseConcat()
			if err != nil {
				return nil, err
			}
			left = &betweenExpr{expr: left, low: low, high: high, not: not}
			continue
		}

		if pk.isKeyword("IN") {
			_, _ = p.l.next()
			lp, err := p.l.next()
			if err != nil || lp.kind != tokLParen {
				return nil, fmt.Errorf("%w: expected '(' after IN", ErrCompile)
			}
			var items []exprNode
			for {
				item, err := p.parseExpr()
				if err != nil {
					return nil, err
				}
				items = append(items, item)
				sep, err := p.l.next()
				if err != nil {
					return nil, err
				}
				if sep.kind == tokRParen {
					break
				}
				if sep.kind != tokComma {
					return nil, fmt.Errorf("%w: expected ',' or ')' in IN list", ErrCompile)
				}
			}
			left = &inExpr{expr: left, items: items, not: not}
			continue
		}

		return left, nil
	}
}

func (p *parser) parseConcat() (exprNode, error) {
	left, err := p.parseAdditive()
	if err != nil {
		return nil, err
	}
	for {
		pk, err := p.l.peek()
		if err != nil {
			return nil, err
		}
		if pk.kind != tokConcat {
			return left, nil
		}
		_, _ = p.l.next()
		right, err := p.parseAdditive()
		if err != nil {
			return nil, err
		}
		left = &binaryExpr{op: tokConcat, left: left, right: right}
	}
}

func (p *parser) parseAdditive() (exprNode, error) {
	left, err := p.parseMultiplicative()
	if err != nil {
		return nil, err
	}
	for {
		pk, err := p.l.peek()
		if err != nil {
			return nil, err
		}
		if pk.kind != tokPlus && pk.kind != tokMinus {
			return left, nil
		}
		opTok, _ := p.l.next()
		right, err := p.parseMultiplicative()
		if err != nil {
			return nil, err
		}
		left = &binaryExpr{op: opTok.kind, left: left, right: right}
	}
}

func (p *parser) parseMultiplicative() (exprNode, error) {
	left, err := p.parseUnary()
	if err != nil {
		return nil, err
	}
	for {
		pk, err := p.l.peek()
		if err != nil {
			return nil, err
		}
		if pk.kind != tokStar && pk.kind != tokSlash && pk.kind != tokPercent {
			return left, nil
		}
		opTok, _ := p.l.next()
		right, err := p.parseUnary()
		if err != nil {
			return nil, err
		}
		left = &binaryExpr{op: opTok.kind, left: left, right: right}
	}
}

func (p *parser) parseUnary() (exprNode, error) {
	pk, err := p.l.peek()
	if err != nil {
		return nil, err
	}
	if pk.kind == tokMinus || pk.kind == tokPlus {
		opTok, _ := p.l.next()
		e, err := p.parseUnary()
		if err != nil {
			return nil, err
		}
		return &unaryExpr{op: opTok.kind, expr: e}, nil
	}
	return p.parsePostfix()
}

func (p *parser) parsePostfix() (exprNode, error) {
	expr, err := p.parsePrimary()
	if err != nil {
		return nil, err
	}
	for {
		pk, err := p.l.peek()
		if err != nil {
			return nil, err
		}
		if pk.kind == tokLBracket {
			// Array element access: m[1], regexp_match(...)[2].
			_, _ = p.l.next()
			index, err := p.parseExpr()
			if err != nil {
				return nil, err
			}
			rb, err := p.l.next()
			if err != nil {
				return nil, err
			}
			if rb.kind != tokRBracket {
				return nil, fmt.Errorf("%w: expected ']' after array subscript, got %q", ErrCompile, rb.raw)
			}
			expr = &callExpr{name: arraySubscriptBuiltinName, args: []exprNode{expr, index}}
			continue
		}
		if pk.kind != tokColonCast {
			return expr, nil
		}
		_, _ = p.l.next()
		typeName, err := p.parseCastTypeName()
		if err != nil {
			return nil, err
		}
		target, err := parseCastTarget(typeName)
		if err != nil {
			return nil, err
		}
		expr = &castExpr{expr: expr, target: target}
	}
}

func (p *parser) parseCastTypeName() (string, error) {
	t0, err := p.l.next()
	if err != nil || t0.kind != tokIdent {
		return "", fmt.Errorf("%w: expected type name in cast, got %q", ErrCompile, t0.raw)
	}
	var b strings.Builder
	b.WriteString(t0.lit)

	// Handle multi-word PostgreSQL type names: double precision, character varying.
	pk, err := p.l.peek()
	if err != nil {
		return "", err
	}
	if (strings.EqualFold(t0.lit, "DOUBLE") && pk.isKeyword("PRECISION")) ||
		(strings.EqualFold(t0.lit, "CHARACTER") && pk.isKeyword("VARYING")) {
		t1, _ := p.l.next()
		b.WriteByte(' ')
		b.WriteString(t1.lit)
		pk, err = p.l.peek()
		if err != nil {
			return "", err
		}
	}

	// Optional type modifier: varchar(255), numeric(10, 2)
	if pk.kind == tokLParen {
		_, _ = p.l.next()
		depth := 1
		for depth > 0 {
			t, err := p.l.next()
			if err != nil || t.kind == tokEOF {
				return "", fmt.Errorf("%w: unterminated type modifier in cast", ErrCompile)
			}
			if t.kind == tokLParen {
				depth++
			} else if t.kind == tokRParen {
				depth--
			}
		}
		pk, err = p.l.peek()
		if err != nil {
			return "", err
		}
	}

	// Optional array brackets: text[]
	for pk.kind == tokLBracket {
		_, _ = p.l.next()
		rb, err := p.l.next()
		if err != nil || rb.kind != tokRBracket {
			return "", fmt.Errorf("%w: expected ']' in array type cast", ErrCompile)
		}
		b.WriteString("[]")
		pk, err = p.l.peek()
		if err != nil {
			return "", err
		}
	}
	return b.String(), nil
}

func (p *parser) parsePrimary() (exprNode, error) {
	tok, err := p.l.next()
	if err != nil {
		return nil, err
	}
	switch tok.kind {
	case tokInt:
		v, err := strconv.ParseInt(tok.lit, 10, 64)
		if err != nil {
			// Fall back to float64 for out-of-int64 literals like 99999999999999999999.
			f, fErr := strconv.ParseFloat(tok.lit, 64)
			if fErr != nil {
				return nil, fmt.Errorf("%w: invalid numeric literal %q", ErrCompile, tok.lit)
			}
			return &litExpr{kind: KindFloat64, f: f}, nil
		}
		return &litExpr{kind: KindInt64, i: v}, nil

	case tokFloat:
		f, err := strconv.ParseFloat(tok.lit, 64)
		if err != nil {
			return nil, fmt.Errorf("%w: invalid float literal %q", ErrCompile, tok.lit)
		}
		return &litExpr{kind: KindFloat64, f: f}, nil

	case tokString:
		return &litExpr{kind: KindText, s: tok.lit}, nil

	case tokParam:
		return &paramExpr{index: tok.paramIdx}, nil

	case tokLParen:
		e, err := p.parseExpr()
		if err != nil {
			return nil, err
		}
		rp, err := p.l.next()
		if err != nil || rp.kind != tokRParen {
			return nil, fmt.Errorf("%w: expected ')', got %q", ErrCompile, rp.raw)
		}
		return e, nil

	case tokIdent:
		if !tok.quoted {
			upper := strings.ToUpper(tok.lit)
			switch upper {
			case "NULL":
				return &litExpr{kind: KindNull}, nil
			case "TRUE":
				return &litExpr{kind: KindBool, b: true}, nil
			case "FALSE":
				return &litExpr{kind: KindBool, b: false}, nil
			case "CASE":
				return p.parseCaseExpr()
			case "CAST":
				return p.parseCastFuncExpr()
			case "COALESCE":
				return p.parseCoalesceExpr()
			case "TRIM":
				pk, err := p.l.peek()
				if err != nil {
					return nil, err
				}
				if pk.kind == tokLParen {
					return p.parseTrimExpr()
				}
			case "SUBSTRING":
				pk, err := p.l.peek()
				if err != nil {
					return nil, err
				}
				if pk.kind == tokLParen {
					return p.parseSubstringExpr()
				}
			case "POSITION":
				pk, err := p.l.peek()
				if err != nil {
					return nil, err
				}
				if pk.kind == tokLParen {
					return p.parsePositionExpr()
				}
			}
		}

		// Check for schema.func(...) or func(...)
		pk, err := p.l.peek()
		if err != nil {
			return nil, err
		}
		if pk.kind == tokDot {
			_, _ = p.l.next()
			fnTok, err := p.l.next()
			if err != nil || fnTok.kind != tokIdent {
				return nil, fmt.Errorf("%w: expected identifier after '.'", ErrCompile)
			}
			lp, err := p.l.peek()
			if err != nil {
				return nil, err
			}
			if lp.kind != tokLParen {
				return &identExpr{name: strings.ToLower(tok.lit + "." + fnTok.lit)}, nil
			}
			_, _ = p.l.next()
			args, err := p.parseCallArgs()
			if err != nil {
				return nil, err
			}
			return &callExpr{
				schema: strings.ToLower(tok.lit),
				name:   strings.ToLower(fnTok.lit),
				args:   args,
			}, nil
		}
		if pk.kind == tokLParen {
			_, _ = p.l.next()
			args, err := p.parseCallArgs()
			if err != nil {
				return nil, err
			}
			return &callExpr{
				name: strings.ToLower(tok.lit),
				args: args,
			}, nil
		}
		return &identExpr{name: strings.ToLower(tok.lit)}, nil

	default:
		return nil, fmt.Errorf("%w: unexpected token %q in expression", ErrCompile, tok.raw)
	}
}

func (p *parser) parseCallArgs() ([]exprNode, error) {
	pk, err := p.l.peek()
	if err != nil {
		return nil, err
	}
	if pk.kind == tokRParen {
		_, _ = p.l.next()
		return nil, nil
	}
	var args []exprNode
	for {
		arg, err := p.parseExpr()
		if err != nil {
			return nil, err
		}
		args = append(args, arg)
		sep, err := p.l.next()
		if err != nil {
			return nil, err
		}
		if sep.kind == tokRParen {
			break
		}
		if sep.kind != tokComma {
			return nil, fmt.Errorf("%w: expected ',' or ')' in function call, got %q", ErrCompile, sep.raw)
		}
	}
	return args, nil
}

func (p *parser) parseCastFuncExpr() (exprNode, error) {
	lp, err := p.l.next()
	if err != nil || lp.kind != tokLParen {
		return nil, fmt.Errorf("%w: expected '(' after CAST", ErrCompile)
	}
	e, err := p.parseExpr()
	if err != nil {
		return nil, err
	}
	asTok, err := p.l.next()
	if err != nil || !asTok.isKeyword("AS") {
		return nil, fmt.Errorf("%w: expected AS inside CAST(...)", ErrCompile)
	}
	typeName, err := p.parseCastTypeName()
	if err != nil {
		return nil, err
	}
	rp, err := p.l.next()
	if err != nil || rp.kind != tokRParen {
		return nil, fmt.Errorf("%w: expected ')' after CAST type", ErrCompile)
	}
	target, err := parseCastTarget(typeName)
	if err != nil {
		return nil, err
	}
	return &castExpr{expr: e, target: target}, nil
}

func (p *parser) parseCoalesceExpr() (exprNode, error) {
	lp, err := p.l.next()
	if err != nil || lp.kind != tokLParen {
		return nil, fmt.Errorf("%w: expected '(' after COALESCE", ErrCompile)
	}
	args, err := p.parseCallArgs()
	if err != nil {
		return nil, err
	}
	if len(args) == 0 {
		return nil, fmt.Errorf("%w: COALESCE requires at least 1 argument", ErrCompile)
	}
	return &coalesceExpr{args: args}, nil
}

func (p *parser) parseCaseExpr() (exprNode, error) {
	ce := &caseExpr{}
	pk, err := p.l.peek()
	if err != nil {
		return nil, err
	}
	if !pk.isKeyword("WHEN") {
		ce.switchExpr, err = p.parseExpr()
		if err != nil {
			return nil, err
		}
	}
	for {
		pk, err = p.l.peek()
		if err != nil {
			return nil, err
		}
		if pk.isKeyword("WHEN") {
			_, _ = p.l.next()
			cond, err := p.parseExpr()
			if err != nil {
				return nil, err
			}
			thenTok, err := p.l.next()
			if err != nil || !thenTok.isKeyword("THEN") {
				return nil, fmt.Errorf("%w: expected THEN in CASE expression", ErrCompile)
			}
			val, err := p.parseExpr()
			if err != nil {
				return nil, err
			}
			ce.whens = append(ce.whens, caseWhen{cond: cond, then: val})
			continue
		}
		if pk.isKeyword("ELSE") {
			_, _ = p.l.next()
			ce.elseExpr, err = p.parseExpr()
			if err != nil {
				return nil, err
			}
		}
		break
	}
	endTok, err := p.l.next()
	if err != nil || !endTok.isKeyword("END") {
		return nil, fmt.Errorf("%w: expected END to close CASE expression, got %q", ErrCompile, endTok.raw)
	}
	if len(ce.whens) == 0 {
		return nil, fmt.Errorf("%w: CASE expression requires at least one WHEN branch", ErrCompile)
	}
	return ce, nil
}

func (p *parser) parseTrimExpr() (exprNode, error) {
	_, _ = p.l.next() // '('
	fnName := "trim"
	pk, err := p.l.peek()
	if err != nil {
		return nil, err
	}
	hasMode := false
	switch {
	case pk.isKeyword("LEADING"):
		_, _ = p.l.next()
		fnName = "ltrim"
		hasMode = true
	case pk.isKeyword("TRAILING"):
		_, _ = p.l.next()
		fnName = "rtrim"
		hasMode = true
	case pk.isKeyword("BOTH"):
		_, _ = p.l.next()
		fnName = "trim"
		hasMode = true
	}

	pk, err = p.l.peek()
	if err != nil {
		return nil, err
	}
	if pk.isKeyword("FROM") {
		_, _ = p.l.next()
		src, err := p.parseExpr()
		if err != nil {
			return nil, err
		}
		rp, err := p.l.next()
		if err != nil || rp.kind != tokRParen {
			return nil, fmt.Errorf("%w: expected ')' in TRIM", ErrCompile)
		}
		return &callExpr{name: fnName, args: []exprNode{src}}, nil
	}

	first, err := p.parseExpr()
	if err != nil {
		return nil, err
	}
	pk, err = p.l.peek()
	if err != nil {
		return nil, err
	}
	if pk.isKeyword("FROM") {
		_, _ = p.l.next()
		src, err := p.parseExpr()
		if err != nil {
			return nil, err
		}
		rp, err := p.l.next()
		if err != nil || rp.kind != tokRParen {
			return nil, fmt.Errorf("%w: expected ')' in TRIM(... FROM ...)", ErrCompile)
		}
		return &callExpr{name: fnName, args: []exprNode{src, first}}, nil
	}
	if hasMode {
		if pk.kind == tokRParen {
			_, _ = p.l.next()
			return &callExpr{name: fnName, args: []exprNode{first}}, nil
		}
		return nil, fmt.Errorf("%w: expected FROM in TRIM(LEADING|TRAILING|BOTH ...)", ErrCompile)
	}
	if pk.kind == tokComma {
		_, _ = p.l.next()
		second, err := p.parseExpr()
		if err != nil {
			return nil, err
		}
		rp, err := p.l.next()
		if err != nil || rp.kind != tokRParen {
			return nil, fmt.Errorf("%w: expected ')' in trim(a, b)", ErrCompile)
		}
		return &callExpr{name: fnName, args: []exprNode{first, second}}, nil
	}
	if pk.kind == tokRParen {
		_, _ = p.l.next()
		return &callExpr{name: fnName, args: []exprNode{first}}, nil
	}
	return nil, fmt.Errorf("%w: unexpected token %q in trim(...)", ErrCompile, pk.raw)
}

func (p *parser) parseSubstringExpr() (exprNode, error) {
	_, _ = p.l.next() // '('
	src, err := p.parseExpr()
	if err != nil {
		return nil, err
	}
	pk, err := p.l.peek()
	if err != nil {
		return nil, err
	}
	if pk.isKeyword("FROM") {
		_, _ = p.l.next()
		startExpr, err := p.parseExpr()
		if err != nil {
			return nil, err
		}
		args := []exprNode{src, startExpr}
		pk, err = p.l.peek()
		if err != nil {
			return nil, err
		}
		if pk.isKeyword("FOR") {
			_, _ = p.l.next()
			lenExpr, err := p.parseExpr()
			if err != nil {
				return nil, err
			}
			args = append(args, lenExpr)
		}
		rp, err := p.l.next()
		if err != nil || rp.kind != tokRParen {
			return nil, fmt.Errorf("%w: expected ')' in SUBSTRING(... FROM ...)", ErrCompile)
		}
		return &callExpr{name: "substring", args: args}, nil
	}
	// Regular comma form: substring(src, start [, len])
	args := []exprNode{src}
	for {
		sep, err := p.l.next()
		if err != nil {
			return nil, err
		}
		if sep.kind == tokRParen {
			break
		}
		if sep.kind != tokComma {
			return nil, fmt.Errorf("%w: expected ',' or ')' in substring(...)", ErrCompile)
		}
		a, err := p.parseExpr()
		if err != nil {
			return nil, err
		}
		args = append(args, a)
	}
	return &callExpr{name: "substring", args: args}, nil
}

func (p *parser) parsePositionExpr() (exprNode, error) {
	_, _ = p.l.next() // '('
	// Parse with parseConcat so the 'IN' delimiter keyword is not consumed as
	// an SQL `expr IN (...)` comparison operator.
	first, err := p.parseConcat()
	if err != nil {
		return nil, err
	}
	pk, err := p.l.peek()
	if err != nil {
		return nil, err
	}
	if pk.isKeyword("IN") {
		_, _ = p.l.next()
		haystack, err := p.parseExpr()
		if err != nil {
			return nil, err
		}
		rp, err := p.l.next()
		if err != nil || rp.kind != tokRParen {
			return nil, fmt.Errorf("%w: expected ')' in POSITION(sub IN str)", ErrCompile)
		}
		// builtinStrpos takes (haystack, needle).
		return &callExpr{name: "strpos", args: []exprNode{haystack, first}}, nil
	}
	// Fallback: position(str, sub) if called with comma.
	if pk.kind == tokComma {
		_, _ = p.l.next()
		second, err := p.parseExpr()
		if err != nil {
			return nil, err
		}
		rp, err := p.l.next()
		if err != nil || rp.kind != tokRParen {
			return nil, fmt.Errorf("%w: expected ')' in position(...)", ErrCompile)
		}
		return &callExpr{name: "strpos", args: []exprNode{first, second}}, nil
	}
	return nil, fmt.Errorf("%w: expected IN inside POSITION(sub IN str)", ErrCompile)
}

// ---------------------------------------------------------------------------
// Bytecode Emitter
// ---------------------------------------------------------------------------

type localBinding struct {
	cursorArg bool
	cursor    *declVar
	record    *recordLayout
	slot      uint32
	isConst   bool
	notNull   bool
	typed     bool
	target    castTarget
}

type loopCtx struct {
	protected     int
	continueJumps []int
	exitJumps     []int
}

type namedBinding struct {
	name    string
	binding localBinding
}

type compiler struct {
	foundSlot    uint32
	handler      int
	handlerDepth int
	protected    int
	fn           *CompiledFunc
	addMutation  func(string, []int) error
	mutations    uint32
	bindings     []namedBinding
	scopeMarks   []int
	loops        []loopCtx
	numParam     int
}

// Compile parses and compiles a FuncSpec into an immutable, concurrency-safe
// CompiledFunc ready for zero-alloc VM evaluation.
func Compile(spec FuncSpec) (*CompiledFunc, error) {
	norm, err := spec.Normalized()
	if err != nil {
		return nil, err
	}
	return compileNormalized(norm)
}

func compileNormalized(norm FuncSpec) (*CompiledFunc, error) {
	return compileProgram(norm, nil)
}

func compileProgram(norm FuncSpec, addMutation func(string, []int) error) (*CompiledFunc, error) {
	minArgs := norm.MinArgs()
	maxArgs := len(norm.Params)
	strictUnaryArgc := -1
	if norm.Strict && minArgs <= 1 && maxArgs >= 1 {
		strictUnaryArgc = 1
	}
	fn := &CompiledFunc{
		spec:            norm,
		numLocals:       maxArgs,
		minArgs:         minArgs,
		maxArgs:         maxArgs,
		strictUnaryArgc: strictUnaryArgc,
		strict:          norm.Strict,
	}

	c := &compiler{
		fn:          fn,
		addMutation: addMutation,
		numParam:    len(norm.Params),
		bindings:    make([]namedBinding, 0, max(8, len(norm.Params)+4)),
		scopeMarks:  []int{0},
	}

	p := newParser(norm.Body)
	p.allowDML = addMutation != nil
	for i, param := range norm.Params {
		if param.Name != "" {
			b := localBinding{slot: uint32(i)}
			if p.allowDML && strings.EqualFold(param.Type, "refcursor") {
				p.hasCursor = true
				// OPEN and FETCH use slot+1 as the call-local cursor ID.
				// The scalar value at the slot is the external portal name.
				b.cursor = &declVar{name: param.Name, typeName: "refcursor"}
				b.typed, b.target = true, castText
			}
			c.bindLocal(param.Name, b)
		}
	}

	// Pre-compile any default parameter expressions.
	if fn.minArgs < fn.maxArgs {
		fn.defaults = make([]*CompiledFunc, len(norm.Params))
		for i, param := range norm.Params {
			if !param.HasDefault {
				continue
			}
			defSpec := FuncSpec{
				Schema:     norm.Schema,
				Name:       norm.Name + "$default",
				ReturnType: param.Type,
				Language:   "sql",
				Body:       "SELECT " + param.Default,
			}
			defFn, err := Compile(defSpec)
			if err != nil {
				return nil, fmt.Errorf("%w: parameter %d default expression: %v", ErrCompile, i+1, err)
			}
			fn.defaults[i] = defFn
		}
	}

	switch norm.Language {
	case "sql":
		exprs, err := p.parseSQLBody()
		if err != nil {
			return nil, err
		}
		for i, e := range exprs {
			if err := c.emitExpr(e); err != nil {
				return nil, err
			}
			if i < len(exprs)-1 {
				c.emit(opPop, 0, 0)
			}
		}
		c.emit(opReturn, 0, 0)

	case "plpgsql":
		blk, err := p.parsePLpgSQLBody()
		if err != nil {
			return nil, err
		}
		if p.hasCursor {
			c.foundSlot = c.allocLocal()
			c.bindLocal("found", localBinding{slot: c.foundSlot})
			c.emit(opPushBool, 0, 0)
			c.emit(opStoreLocal, c.foundSlot, 0)
		}
		if err := c.emitBlock(blk); err != nil {
			return nil, err
		}
		// Implicit trailing RETURN NULL if control reaches END without RETURN.
		c.emit(opPushNull, 0, 0)
		c.emit(opReturn, 0, 0)

	default:
		return nil, fmt.Errorf("%w: unsupported language %q", ErrCompile, norm.Language)
	}

	return fn, nil
}

func (c *compiler) emit(op opcode, arg, aux uint32) int {
	idx := len(c.fn.code)
	c.fn.code = append(c.fn.code, inst{op: op, arg: arg, aux: aux})
	return idx
}

func (c *compiler) patchJump(instIdx int, targetPC int) {
	c.fn.code[instIdx].arg = uint32(targetPC)
}

func (c *compiler) addIntConst(v int64) uint32 {
	idx := uint32(len(c.fn.constInts))
	c.fn.constInts = append(c.fn.constInts, v)
	return idx
}

func (c *compiler) addFloatConst(v float64) uint32 {
	idx := uint32(len(c.fn.constFloats))
	c.fn.constFloats = append(c.fn.constFloats, v)
	return idx
}

func (c *compiler) addBytesConst(s string) uint32 {
	idx := uint32(len(c.fn.constBytes))
	c.fn.constBytes = append(c.fn.constBytes, []byte(s))
	return idx
}

func (c *compiler) addRegexConst(re *compiledRegex) uint32 {
	idx := uint32(len(c.fn.regexes))
	c.fn.regexes = append(c.fn.regexes, re)
	return idx
}

func (c *compiler) addUserCall(schema, name string) uint32 {
	qual := name
	if schema != "" {
		qual = schema + "." + name
	}
	idx := uint32(len(c.fn.userCalls))
	c.fn.userCalls = append(c.fn.userCalls, userCallRef{
		schema:    schema,
		name:      name,
		qualified: qual,
	})
	return idx
}

func (c *compiler) allocLocal() uint32 {
	slot := uint32(c.fn.numLocals)
	c.fn.numLocals++
	return slot
}

func (c *compiler) pushScope() {
	c.scopeMarks = append(c.scopeMarks, len(c.bindings))
}

func (c *compiler) popScope() {
	last := len(c.scopeMarks) - 1
	mark := c.scopeMarks[last]
	c.scopeMarks = c.scopeMarks[:last]
	clear(c.bindings[mark:])
	c.bindings = c.bindings[:mark]
}

func (c *compiler) bindLocal(name string, b localBinding) {
	c.bindings = append(c.bindings, namedBinding{name: name, binding: b})
}

func (c *compiler) hasLocalInCurrentScope(name string) bool {
	mark := c.scopeMarks[len(c.scopeMarks)-1]
	for i := len(c.bindings) - 1; i >= mark; i-- {
		if c.bindings[i].name == name {
			return true
		}
	}
	return false
}

func (c *compiler) lookupLocal(name string) (localBinding, bool) {
	for i := len(c.bindings) - 1; i >= 0; i-- {
		if c.bindings[i].name == name {
			return c.bindings[i].binding, true
		}
	}
	return localBinding{}, false
}

func (c *compiler) emitBlock(blk *blockStmt) error {
	c.pushScope()
	defer c.popScope()

	for i := range blk.decls {
		d := &blk.decls[i]
		if c.hasLocalInCurrentScope(d.name) {
			return fmt.Errorf("%w: duplicate variable %q in DECLARE block", ErrCompile, d.name)
		}
		b := localBinding{slot: c.allocLocal(), isConst: d.isConst, notNull: d.notNull}
		if d.typeName == "refcursor" && c.addMutation != nil {
			b.cursor = d
			b.isConst = true
			c.bindLocal(d.name, b)
			continue
		}
		if strings.EqualFold(c.fn.spec.ReturnType, "void") {
			if strings.EqualFold(d.typeName, "record") {
				if d.notNull || d.initExpr != nil || d.isConst {
					return fmt.Errorf("%w: record declaration modifiers", ErrUnsupportedBlock)
				}
				b.record = &recordLayout{}
				c.emit(opPushNull, 0, 0)
				c.storeBinding(b)
				c.bindLocal(d.name, b)
				continue
			}
			if d.notNull && d.initExpr == nil {
				return &blockError{"22004", fmt.Errorf("%w: variable %q declared NOT NULL needs a default", ErrCompile, d.name)}
			}
			target, err := parseCastTarget(d.typeName)
			if err != nil {
				return fmt.Errorf("%w: declaration type %q", ErrUnsupportedBlock, d.typeName)
			}
			b.typed, b.target = true, target
		}
		if d.initExpr != nil {
			if err := c.emitExpr(d.initExpr); err != nil {
				return err
			}
		} else {
			c.emit(opPushNull, 0, 0)
		}
		c.storeBinding(b)
		c.bindLocal(d.name, b)
	}

	if len(blk.handlers) > 0 {
		return c.emitProtectedBlock(blk)
	}
	for _, st := range blk.stmts {
		if err := c.emitStmt(st); err != nil {
			return err
		}
	}
	return nil
}

func (c *compiler) storeBinding(b localBinding) {
	if b.typed {
		c.emit(opCast, uint32(b.target), 0)
	}
	var notNull uint32
	if b.notNull {
		notNull = 1
	}
	c.emit(opStoreLocal, b.slot, notNull)
}

func (c *compiler) emitStmt(st stmtNode) error {
	switch s := st.(type) {
	case *cursorStmt:
		return c.emitCursor(s)
	case *executeStmt:
		return c.emitExecute(s)
	case *mutationStmt:
		return c.emitMutation(s)
	case *blockStmt:
		return c.emitBlock(s)

	case *nullStmt:
		return nil
	case *stackedDiagnostics:
		return c.emitDiagnostics(*s)
	case *raiseStmt:
		return c.emitRaise(s)

	case *performStmt:
		if err := c.emitExpr(s.expr); err != nil {
			return err
		}
		c.emit(opPop, 0, 0)
		return nil

	case *returnStmt:
		if s.expr == nil {
			c.emit(opPushNull, 0, 0)
		} else if strings.EqualFold(c.fn.spec.ReturnType, "void") {
			return &blockError{"42804", fmt.Errorf("%w: RETURN cannot have a parameter in a void block", ErrCompile)}
		} else if err := c.emitExpr(s.expr); err != nil {
			return err
		}
		c.emit(opReturn, 0, 0)
		return nil

	case *assignStmt:
		b, ok := c.lookupLocal(s.varName)
		if !ok {
			return fmt.Errorf("%w: assignment to undeclared variable %q", ErrCompile, s.varName)
		}
		if b.record != nil {
			return fmt.Errorf("%w: record requires row assignment", ErrCompile)
		}
		if b.isConst {
			return fmt.Errorf("%w: cannot assign to CONSTANT variable %q", ErrCompile, s.varName)
		}
		if err := c.emitExpr(s.expr); err != nil {
			return err
		}
		c.storeBinding(b)
		return nil

	case *ifStmt:
		var endJumps []int
		for _, br := range s.branches {
			if err := c.emitExpr(br.cond); err != nil {
				return err
			}
			skipBranch := c.emit(opJumpIfFalseOrNull, 0, 0)
			for _, sub := range br.stmts {
				if err := c.emitStmt(sub); err != nil {
					return err
				}
			}
			endJumps = append(endJumps, c.emit(opJump, 0, 0))
			c.patchJump(skipBranch, len(c.fn.code))
		}
		for _, sub := range s.elseStmts {
			if err := c.emitStmt(sub); err != nil {
				return err
			}
		}
		endPC := len(c.fn.code)
		for _, j := range endJumps {
			c.patchJump(j, endPC)
		}
		return nil

	case *whileStmt:
		c.loops = append(c.loops, loopCtx{protected: c.protected})
		loopStart := len(c.fn.code)
		if err := c.emitExpr(s.cond); err != nil {
			return err
		}
		exitJump := c.emit(opJumpIfFalseOrNull, 0, 0)
		c.emit(opLoopTick, 0, 0)
		for _, sub := range s.stmts {
			if err := c.emitStmt(sub); err != nil {
				return err
			}
		}
		c.emit(opJump, uint32(loopStart), 0)
		endPC := len(c.fn.code)
		c.patchJump(exitJump, endPC)

		lc := c.loops[len(c.loops)-1]
		c.loops = c.loops[:len(c.loops)-1]
		for _, j := range lc.continueJumps {
			c.patchJump(j, loopStart)
		}
		for _, j := range lc.exitJumps {
			c.patchJump(j, endPC)
		}
		return nil

	case *loopStmt:
		c.loops = append(c.loops, loopCtx{protected: c.protected})
		loopStart := len(c.fn.code)
		c.emit(opLoopTick, 0, 0)
		for _, sub := range s.stmts {
			if err := c.emitStmt(sub); err != nil {
				return err
			}
		}
		c.emit(opJump, uint32(loopStart), 0)
		endPC := len(c.fn.code)

		lc := c.loops[len(c.loops)-1]
		c.loops = c.loops[:len(c.loops)-1]
		for _, j := range lc.continueJumps {
			c.patchJump(j, loopStart)
		}
		for _, j := range lc.exitJumps {
			c.patchJump(j, endPC)
		}
		return nil

	case *forRangeStmt:
		// Evaluate bounds and step once before entering loop.
		// In PG: FOR i IN a..b LOOP iterates i = a, a+step, ... while i <= b.
		// FOR i IN REVERSE b..a LOOP iterates i = b, b-step, ... while i >= a.
		startSlot := c.allocLocal()
		endSlot := c.allocLocal()
		stepSlot := c.allocLocal()

		if err := c.emitExpr(s.startExpr); err != nil {
			return err
		}
		c.emit(opCast, uint32(castBigInt), 0)
		c.emit(opStoreLocal, startSlot, 1) // NOT NULL

		if err := c.emitExpr(s.endExpr); err != nil {
			return err
		}
		c.emit(opCast, uint32(castBigInt), 0)
		c.emit(opStoreLocal, endSlot, 1) // NOT NULL

		if s.stepExpr != nil {
			if err := c.emitExpr(s.stepExpr); err != nil {
				return err
			}
			c.emit(opCast, uint32(castBigInt), 0)
			c.emit(opStoreLocal, stepSlot, 1)
			c.emit(opCheckPositiveStep, stepSlot, 0)
		} else {
			c.emit(opPushInt, c.addIntConst(1), 0)
			c.emit(opStoreLocal, stepSlot, 0)
		}

		// Implicit loop variable scoped to FOR body (shadows outer var).
		c.pushScope()
		loopVarSlot := c.allocLocal()
		c.bindLocal(s.varName, localBinding{slot: loopVarSlot})
		c.loops = append(c.loops, loopCtx{protected: c.protected})

		// Initialize loopVar = startSlot (in PostgreSQL, FOR REVERSE 10..1 starts at 10 and counts down to 1).
		c.emit(opLoadLocal, startSlot, 0)
		c.emit(opStoreLocal, loopVarSlot, 0)

		condPC := len(c.fn.code)
		c.emit(opLoadLocal, loopVarSlot, 0)
		c.emit(opLoadLocal, endSlot, 0)
		if s.reverse {
			c.emit(opGte, 0, 0)
		} else {
			c.emit(opLte, 0, 0)
		}
		exitJump := c.emit(opJumpIfFalseOrNull, 0, 0)
		c.emit(opLoopTick, 0, 0)

		for _, sub := range s.stmts {
			if err := c.emitStmt(sub); err != nil {
				return err
			}
		}

		stepPC := len(c.fn.code)
		c.emit(opLoadLocal, loopVarSlot, 0)
		c.emit(opLoadLocal, stepSlot, 0)
		if s.reverse {
			c.emit(opSub, 0, 0)
		} else {
			c.emit(opAdd, 0, 0)
		}
		c.emit(opStoreLocal, loopVarSlot, 0)
		c.emit(opJump, uint32(condPC), 0)

		endPC := len(c.fn.code)
		c.patchJump(exitJump, endPC)

		lc := c.loops[len(c.loops)-1]
		c.loops = c.loops[:len(c.loops)-1]
		c.popScope()

		for _, j := range lc.continueJumps {
			c.patchJump(j, stepPC)
		}
		for _, j := range lc.exitJumps {
			c.patchJump(j, endPC)
		}
		return nil

	case *caseStmt:
		var switchSlot uint32
		hasSwitch := s.switchExpr != nil
		if hasSwitch {
			switchSlot = c.allocLocal()
			if err := c.emitExpr(s.switchExpr); err != nil {
				return err
			}
			c.emit(opStoreLocal, switchSlot, 0)
		}

		var endJumps []int
		for _, br := range s.branches {
			var bodyJumps []int
			for _, cond := range br.conds {
				if hasSwitch {
					c.emit(opLoadLocal, switchSlot, 0)
					if err := c.emitExpr(cond); err != nil {
						return err
					}
					c.emit(opEq, 0, 0)
				} else {
					if err := c.emitExpr(cond); err != nil {
						return err
					}
				}
				// If true, jump to branch body.
				skipTry := c.emit(opJumpIfFalseOrNull, 0, 0)
				bodyJumps = append(bodyJumps, c.emit(opJump, 0, 0))
				c.patchJump(skipTry, len(c.fn.code))
			}
			skipBranch := c.emit(opJump, 0, 0)
			bodyPC := len(c.fn.code)
			for _, j := range bodyJumps {
				c.patchJump(j, bodyPC)
			}
			for _, sub := range br.stmts {
				if err := c.emitStmt(sub); err != nil {
					return err
				}
			}
			endJumps = append(endJumps, c.emit(opJump, 0, 0))
			c.patchJump(skipBranch, len(c.fn.code))
		}
		if !s.hasElse {
			c.emit(opCaseNotFound, 0, 0)
		}
		for _, sub := range s.elseStmts {
			if err := c.emitStmt(sub); err != nil {
				return err
			}
		}
		endPC := len(c.fn.code)
		for _, j := range endJumps {
			c.patchJump(j, endPC)
		}
		return nil

	case *exitContinueStmt:
		if len(c.loops) == 0 {
			return fmt.Errorf("%w: EXIT/CONTINUE used outside of a loop", ErrCompile)
		}
		lc := &c.loops[len(c.loops)-1]
		skip := -1
		if s.whenExpr != nil {
			if err := c.emitExpr(s.whenExpr); err != nil {
				return err
			}
			skip = c.emit(opJumpIfFalseOrNull, 0, 0)
		}
		// The jump crosses exactly the protected regions entered after
		// the loop. Never release a savepoint surrounding the loop.
		jump := opJump
		if c.protected != lc.protected {
			jump = opLeaveBlock
		}
		j := c.emit(jump, 0, uint32(lc.protected))
		if s.isContinue {
			lc.continueJumps = append(lc.continueJumps, j)
		} else {
			lc.exitJumps = append(lc.exitJumps, j)
		}
		if skip >= 0 {
			c.patchJump(skip, len(c.fn.code))
		}
		return nil
	default:
		return fmt.Errorf("%w: unsupported statement node %T", ErrCompile, st)
	}
}

func (c *compiler) emitExpr(node exprNode) error {
	switch e := node.(type) {
	case *litExpr:
		switch e.kind {
		case KindNull:
			c.emit(opPushNull, 0, 0)
		case KindBool:
			v := uint32(0)
			if e.b {
				v = 1
			}
			c.emit(opPushBool, v, 0)
		case KindInt64:
			c.emit(opPushInt, c.addIntConst(e.i), 0)
		case KindFloat64:
			c.emit(opPushFloat, c.addFloatConst(e.f), 0)
		case KindText:
			c.emit(opPushText, c.addBytesConst(e.s), 0)
		}
		return nil

	case *paramExpr:
		if e.index < 1 || e.index > c.numParam {
			return &blockError{"42P02", fmt.Errorf("%w: parameter $%d out of range (function has %d parameters)", ErrCompile, e.index, c.numParam)}
		}
		c.emit(opLoadLocal, uint32(e.index-1), 0)
		return nil

	case *identExpr:
		if base, name, ok := strings.Cut(e.name, "."); ok {
			return c.emitRecordExpr(base, name)
		}
		b, ok := c.lookupLocal(e.name)
		if b.record != nil {
			return fmt.Errorf("%w: expected a record field", ErrCompile)
		}
		if !ok {
			return fmt.Errorf("%w: unknown identifier %q", ErrCompile, e.name)
		}
		c.emit(opLoadLocal, b.slot, 0)
		return nil

	case *unaryExpr:
		if err := c.emitExpr(e.expr); err != nil {
			return err
		}
		if e.not {
			c.emit(opNot, 0, 0)
			return nil
		}
		if e.op == tokMinus {
			c.emit(opNeg, 0, 0)
		} else {
			c.emit(opPos, 0, 0)
		}
		return nil

	case *isExpr:
		if err := c.emitExpr(e.expr); err != nil {
			return err
		}
		switch e.target {
		case "NULL":
			if e.not {
				c.emit(opIsNotNull, 0, 0)
			} else {
				c.emit(opIsNull, 0, 0)
			}
		case "TRUE":
			if e.not {
				c.emit(opIsNotTrue, 0, 0)
			} else {
				c.emit(opIsTrue, 0, 0)
			}
		case "FALSE":
			if e.not {
				c.emit(opIsNotFalse, 0, 0)
			} else {
				c.emit(opIsFalse, 0, 0)
			}
		}
		return nil

	case *castExpr:
		if err := c.emitExpr(e.expr); err != nil {
			return err
		}
		c.emit(opCast, uint32(e.target), 0)
		return nil

	case *coalesceExpr:
		var doneJumps []int
		for i, arg := range e.args {
			if err := c.emitExpr(arg); err != nil {
				return err
			}
			if i < len(e.args)-1 {
				doneJumps = append(doneJumps, c.emit(opJumpIfNotNull, 0, 0))
				c.emit(opPop, 0, 0)
			}
		}
		endPC := len(c.fn.code)
		for _, j := range doneJumps {
			c.patchJump(j, endPC)
		}
		return nil

	case *caseExpr:
		var switchSlot uint32
		hasSwitch := e.switchExpr != nil
		if hasSwitch {
			switchSlot = c.allocLocal()
			if err := c.emitExpr(e.switchExpr); err != nil {
				return err
			}
			c.emit(opStoreLocal, switchSlot, 0)
		}
		var endJumps []int
		for _, w := range e.whens {
			if hasSwitch {
				c.emit(opLoadLocal, switchSlot, 0)
				if err := c.emitExpr(w.cond); err != nil {
					return err
				}
				c.emit(opEq, 0, 0)
			} else {
				if err := c.emitExpr(w.cond); err != nil {
					return err
				}
			}
			skip := c.emit(opJumpIfFalseOrNull, 0, 0)
			if err := c.emitExpr(w.then); err != nil {
				return err
			}
			endJumps = append(endJumps, c.emit(opJump, 0, 0))
			c.patchJump(skip, len(c.fn.code))
		}
		if e.elseExpr != nil {
			if err := c.emitExpr(e.elseExpr); err != nil {
				return err
			}
		} else {
			c.emit(opPushNull, 0, 0)
		}
		endPC := len(c.fn.code)
		for _, j := range endJumps {
			c.patchJump(j, endPC)
		}
		return nil

	case *betweenExpr:
		// Store val once so expr isn't evaluated twice.
		valSlot := c.allocLocal()
		if err := c.emitExpr(e.expr); err != nil {
			return err
		}
		c.emit(opStoreLocal, valSlot, 0)

		c.emit(opLoadLocal, valSlot, 0)
		if err := c.emitExpr(e.low); err != nil {
			return err
		}
		c.emit(opGte, 0, 0)

		c.emit(opLoadLocal, valSlot, 0)
		if err := c.emitExpr(e.high); err != nil {
			return err
		}
		c.emit(opLte, 0, 0)

		c.emit(opAnd3VL, 0, 0)
		if e.not {
			c.emit(opNot, 0, 0)
		}
		return nil

	case *inExpr:
		valSlot := c.allocLocal()
		if err := c.emitExpr(e.expr); err != nil {
			return err
		}
		c.emit(opStoreLocal, valSlot, 0)
		for i, item := range e.items {
			c.emit(opLoadLocal, valSlot, 0)
			if err := c.emitExpr(item); err != nil {
				return err
			}
			c.emit(opEq, 0, 0)
			if i > 0 {
				c.emit(opOr3VL, 0, 0)
			}
		}
		if e.not {
			c.emit(opNot, 0, 0)
		}
		return nil

	case *binaryExpr:
		return c.emitBinaryExpr(e)

	case *callExpr:
		return c.emitCallExpr(e)

	default:
		return fmt.Errorf("%w: unsupported expression node %T", ErrCompile, node)
	}
}

func (c *compiler) emitBinaryExpr(e *binaryExpr) error {
	// Short-circuit 3VL AND / OR:
	// - FALSE AND rhs => FALSE (skip rhs)
	// - TRUE OR rhs => TRUE (skip rhs)
	if e.kwOp == "AND" {
		if err := c.emitExpr(e.left); err != nil {
			return err
		}
		shortFalse := c.emit(opJumpIfFalse, 0, 0)
		if err := c.emitExpr(e.right); err != nil {
			return err
		}
		c.emit(opAnd3VL, 0, 0)
		c.patchJump(shortFalse, len(c.fn.code))
		return nil
	}
	if e.kwOp == "OR" {
		if err := c.emitExpr(e.left); err != nil {
			return err
		}
		shortTrue := c.emit(opJumpIfTrue, 0, 0)
		if err := c.emitExpr(e.right); err != nil {
			return err
		}
		c.emit(opOr3VL, 0, 0)
		c.patchJump(shortTrue, len(c.fn.code))
		return nil
	}

	// Regex match operators: ~, ~*, !~, !~*
	if e.op == tokRegexMatch || e.op == tokRegexIMatch || e.op == tokRegexNotMatch || e.op == tokRegexNotIMat {
		foldCase := e.op == tokRegexIMatch || e.op == tokRegexNotIMat
		negate := e.op == tokRegexNotMatch || e.op == tokRegexNotIMat
		if err := c.emitExpr(e.left); err != nil {
			return err
		}
		if lit, ok := e.right.(*litExpr); ok && lit.kind == KindText {
			re, err := compilePGRegex(lit.s, "", foldCase)
			if err != nil {
				return err
			}
			negFlag := uint32(0)
			if negate {
				negFlag = 1
			}
			c.emit(opRegexpTestConst, c.addRegexConst(re), negFlag)
			return nil
		}
		if err := c.emitExpr(e.right); err != nil {
			return err
		}
		var flags uint32
		if foldCase {
			flags |= 1
		}
		if negate {
			flags |= 2
		}
		c.emit(opRegexpTestDyn, flags, 0)
		return nil
	}

	if err := c.emitExpr(e.left); err != nil {
		return err
	}
	if err := c.emitExpr(e.right); err != nil {
		return err
	}

	switch e.kwOp {
	case "LIKE":
		c.emit(opLike, uint32(e.esc), 0)
		if e.not {
			c.emit(opNot, 0, 0)
		}
		return nil
	case "ILIKE":
		c.emit(opILike, uint32(e.esc), 0)
		if e.not {
			c.emit(opNot, 0, 0)
		}
		return nil
	case "IS_DISTINCT":
		c.emit(opIsDistinct, 0, 0)
		return nil
	case "IS_NOT_DISTINCT":
		c.emit(opIsNotDistinct, 0, 0)
		return nil
	}

	switch e.op {
	case tokConcat:
		c.emit(opConcat, 0, 0)
	case tokPlus:
		c.emit(opAdd, 0, 0)
	case tokMinus:
		c.emit(opSub, 0, 0)
	case tokStar:
		c.emit(opMul, 0, 0)
	case tokSlash:
		c.emit(opDiv, 0, 0)
	case tokPercent:
		c.emit(opMod, 0, 0)
	case tokEq:
		c.emit(opEq, 0, 0)
	case tokNeq:
		c.emit(opNeq, 0, 0)
	case tokLt:
		c.emit(opLt, 0, 0)
	case tokLte:
		c.emit(opLte, 0, 0)
	case tokGt:
		c.emit(opGt, 0, 0)
	case tokGte:
		c.emit(opGte, 0, 0)
	default:
		return fmt.Errorf("%w: unsupported binary operator", ErrCompile)
	}
	return nil
}

func (c *compiler) emitCallExpr(e *callExpr) error {
	// Special compile-time pre-compilation for regexp_replace and regexp_match.
	if e.schema == "" || e.schema == "pg_catalog" || e.schema == "public" {
		if e.name == "regexp_replace" {
			return c.emitRegexpReplaceCall(e.args)
		}
		if e.name == "regexp_match" {
			return c.emitRegexpMatchCall(e.args)
		}
	}

	// Emit arguments left-to-right onto stack.
	if len(e.args) > math.MaxUint16 {
		return fmt.Errorf("%w: too many arguments in call to %s", ErrCompile, e.name)
	}
	for _, arg := range e.args {
		if err := c.emitExpr(arg); err != nil {
			return err
		}
	}

	if id, ok := lookupBuiltin(e.schema, e.name); ok {
		c.emit(opCallBuiltin, uint32(id), uint32(len(e.args)))
		return nil
	}

	refIdx := c.addUserCall(e.schema, e.name)
	c.emit(opCallUser, refIdx, uint32(len(e.args)))
	return nil
}

func (c *compiler) emitRegexpReplaceCall(args []exprNode) error {
	if len(args) < 3 || len(args) > 4 {
		return fmt.Errorf("%w: regexp_replace expects 3 or 4 arguments, got %d", ErrCompile, len(args))
	}
	patLit, patConst := args[1].(*litExpr)
	flagsConst := len(args) == 3
	flagsStr := ""
	if len(args) == 4 {
		if fl, ok := args[3].(*litExpr); ok && fl.kind == KindText {
			flagsConst = true
			flagsStr = fl.s
		}
	}
	if patConst && patLit.kind == KindText && flagsConst {
		re, err := compilePGRegex(patLit.s, flagsStr, false)
		if err != nil {
			return err
		}
		if err := c.emitExpr(args[0]); err != nil {
			return err
		}
		if err := c.emitExpr(args[2]); err != nil {
			return err
		}
		c.emit(opRegexpReplaceConst, c.addRegexConst(re), 0)
		return nil
	}

	for _, a := range args {
		if err := c.emitExpr(a); err != nil {
			return err
		}
	}
	c.emit(opRegexpReplaceDyn, uint32(len(args)), 0)
	return nil
}

func (c *compiler) emitRegexpMatchCall(args []exprNode) error {
	if len(args) < 2 || len(args) > 3 {
		return fmt.Errorf("%w: regexp_match expects 2 or 3 arguments, got %d", ErrCompile, len(args))
	}
	patLit, patConst := args[1].(*litExpr)
	flagsConst := len(args) == 2
	flagsStr := ""
	if len(args) == 3 {
		if fl, ok := args[2].(*litExpr); ok && fl.kind == KindText {
			flagsConst = true
			flagsStr = fl.s
		}
	}
	if patConst && patLit.kind == KindText && flagsConst {
		re, err := compilePGRegex(patLit.s, flagsStr, false)
		if err != nil {
			return err
		}
		if err := c.emitExpr(args[0]); err != nil {
			return err
		}
		c.emit(opRegexpMatchConst, c.addRegexConst(re), 0)
		return nil
	}

	for _, a := range args {
		if err := c.emitExpr(a); err != nil {
			return err
		}
	}
	c.emit(opRegexpMatchDyn, uint32(len(args)), 0)
	return nil
}
