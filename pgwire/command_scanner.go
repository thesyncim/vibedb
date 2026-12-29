package pgwire

import (
	"errors"

	"github.com/thesyncim/vibekit/pgscan"
)

const protocolCancelByteInterval = pgscan.CancelByteInterval

func cancellationAt(check func() error, at int, next *int) error {
	return pgscan.CancellationAt(check, at, next)
}

func indexByteCancelable(src string, needle byte, check func() error) (int, error) {
	return pgscan.IndexByteCancelable(src, needle, check)
}

func skipLineCommentCancelable(src string, start int, check func() error) (int, error) {
	return pgscan.SkipLineCommentCancelable(src, start, check)
}

func skipBlockCommentCancelable(src string, start int, check func() error) (int, bool, error) {
	return pgscan.SkipBlockCommentCancelable(src, start, check)
}

func indexStringCancelable(src, needle string, check func() error) (int, error) {
	return pgscan.IndexStringCancelable(src, needle, check)
}

func trimSpaceCancelable(src string, check func() error) (string, error) {
	return pgscan.TrimSpaceCancelable(src, check)
}

func validUTF8Cancelable(src string, check func() error) (bool, error) {
	return pgscan.ValidUTF8Cancelable(src, check)
}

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
			end, err := skipLineCommentCancelable(s.src, s.pos, s.check)
			if err != nil {
				s.cancelErr = err
				return
			}
			s.pos = end
		case c == '/' && s.pos+1 < len(s.src) && s.src[s.pos+1] == '*':
			end, ok, err := skipBlockCommentCancelable(s.src, s.pos, s.check)
			if err != nil {
				s.cancelErr = err
				return
			}
			s.pos = end
			if !ok {
				s.malformed = true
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

func (s *scanner) readQuoted(quote byte) (string, bool) {
	var stack [128]byte
	out := stack[:0]
	for i := s.pos + 1; i < len(s.src); i++ {
		if s.canceledAt(i) {
			return "", false
		}
		if s.src[i] != quote {
			out = append(out, s.src[i])
			continue
		}
		if i+1 < len(s.src) && s.src[i+1] == quote {
			out = append(out, quote)
			i++
			continue
		}
		s.pos = i + 1
		return string(out), true
	}
	return "", false
}

// readDoubleQuoted reads a double-quoted identifier at s.pos with "" escaping.
func (s *scanner) readDoubleQuoted() (string, bool) {
	return s.readQuoted('"')
}

// parameterNamePart reads one identifier of a parameter name at the current
// position: a bare word, or a double-quoted identifier with "" escaping.
func (s *scanner) parameterNamePart() (string, bool) {
	if s.pos < len(s.src) && s.src[s.pos] == '"' {
		name, ok := s.readDoubleQuoted()
		return name, ok && len(name) > 0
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
			end, err := skipLineCommentCancelable(s.src, s.pos, s.check)
			if err != nil {
				s.cancelErr = err
				return "", false
			}
			s.pos = end
		case c == '/' && s.pos+1 < len(s.src) && s.src[s.pos+1] == '*':
			end, ok, err := skipBlockCommentCancelable(s.src, s.pos, s.check)
			if err != nil {
				s.cancelErr = err
				return "", false
			}
			s.pos = end
			if !ok {
				s.malformed = true
				return "", false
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
	return s.readQuoted('\'')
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
	return pgscan.IsWordByte(c)
}

type statementIterator struct {
	src   string
	check func() error
	inner pgscan.StatementIterator
	init  bool
}

func (s *statementIterator) next() (string, bool, error) {
	if !s.init {
		s.inner = pgscan.NewStatementIterator(s.src, s.check)
		s.init = true
	}
	return s.inner.Next()
}

func skipSQLNonCodeCancelable(src string, i int, check func() error) (int, bool, error) {
	return pgscan.SkipSQLNonCodeCancelable(src, i, check)
}

func skipQuotedCheckedCancelable(src string, i int, quote byte, check func() error) (int, bool, error) {
	return pgscan.SkipQuotedCheckedCancelable(src, i, quote, check)
}

func skipQuotedCancelable(src string, i int, quote byte, check func() error) (int, error) {
	return pgscan.SkipQuotedCancelable(src, i, quote, check)
}

func appendStringCancelable(dst []byte, src string, check func() error) ([]byte, error) {
	return pgscan.AppendStringCancelable(dst, src, check)
}

var errMixedPlaceholders = newError(sqlstateSyntaxError, pgscan.ErrMixedPlaceholders.Error())

func rewriteNumberedParameters(src string, check func() error) (string, []int, int, error) {
	out, order, highest, err := pgscan.RewriteNumberedParameters(src, check)
	if err != nil {
		if errors.Is(err, pgscan.ErrMixedPlaceholders) {
			return "", nil, 0, errMixedPlaceholders
		}
		if errors.Is(err, pgscan.ErrInvalidParameter) {
			return "", nil, 0, newError(sqlstateProtocolViolation, err.Error())
		}
		return "", nil, 0, err
	}
	return out, order, highest, nil
}
