package sqlfunc

import (
	"fmt"
	"strconv"
	"strings"

	"github.com/thesyncim/vibedb/internal/textscan"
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
	quoted   bool
	lit      string // unquoted/unescaped value
	raw      string // original source text
	start    int
	end      int
	paramIdx int
}

func (t token) isKeyword(upper string) bool {
	return t.kind == tokIdent && !t.quoted && strings.EqualFold(t.lit, upper)
}

func (t token) keyword(words ...string) string {
	if t.kind != tokIdent || t.quoted {
		return ""
	}
	return matchWord(t.lit, words...)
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
		if l.pos+1 < n && textscan.IsDigit(l.src[l.pos+1]) {
			l.pos++
			numStart := l.pos
			for l.pos < n && textscan.IsDigit(l.src[l.pos]) {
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
	if textscan.IsDigit(c) || (c == '.' && l.pos+1 < n && textscan.IsDigit(l.src[l.pos+1])) {
		isFloat := false
		if c == '.' {
			isFloat = true
			l.pos++
		}
		for l.pos < n && textscan.IsDigit(l.src[l.pos]) {
			l.pos++
		}
		if !isFloat && l.pos < n && l.src[l.pos] == '.' && !(l.pos+1 < n && l.src[l.pos+1] == '.') {
			isFloat = true
			l.pos++
			for l.pos < n && textscan.IsDigit(l.src[l.pos]) {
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
			for l.pos < n && textscan.IsDigit(l.src[l.pos]) {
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
					hi, lo := textscan.HexDigit(l.src[l.pos]), textscan.HexDigit(l.src[l.pos+1])
					if hi|lo <= 15 {
						b.WriteByte(hi<<4 | lo)
						l.pos += 2
						continue
					}
				}
				return "", fmt.Errorf("%w: invalid \\x escape in string literal", ErrCompile)
			case 'u':
				if l.pos+4 <= n {
					d := l.src[l.pos : l.pos+4]
					if v := textscan.Hex4(d[0], d[1], d[2], d[3]); v >= 0 {
						b.WriteRune(rune(v))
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
