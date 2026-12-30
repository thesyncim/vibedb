package pgwire

import (
	"errors"

	"github.com/thesyncim/vibekit/pgscan"
)

const protocolCancelByteInterval = pgscan.CancelByteInterval

type scanner struct {
	pgscan.Scanner
	check     func() error
	nextCheck int
}

func newScanner(src string, check func() error) scanner {
	return scanner{Scanner: pgscan.New(src, check), check: check}
}

func scanWithCancel[T any](src string, check func() error, fn func(*scanner) (T, error)) (T, error) {
	s := newScanner(src, check)
	v, err := fn(&s)
	if s.CancelErr != nil {
		var zero T
		return zero, s.CancelErr
	}
	return v, err
}

func (s *scanner) canceledAt(at int) bool {
	if s.CancelErr != nil {
		return true
	}
	if err := pgscan.CancellationAt(s.check, at, &s.nextCheck); err != nil {
		s.CancelErr = err
		return true
	}
	return false
}

func (s *scanner) skip()                 { s.Skip() }
func (s *scanner) word() string          { return s.Word() }
func (s *scanner) parameterName() string { return s.ParameterName() }
func (s *scanner) parameterNamePart() (string, bool) {
	if s.Pos < len(s.Src) && s.Src[s.Pos] == '"' {
		name, ok := s.readDoubleQuoted()
		return name, ok && len(name) > 0
	}
	start := s.Pos
	for s.Pos < len(s.Src) && pgscan.IsWordByte(s.Src[s.Pos]) {
		if s.canceledAt(s.Pos) {
			return "", false
		}
		s.Pos++
	}
	return s.Src[start:s.Pos], s.Pos > start
}
func (s *scanner) readDoubleQuoted() (string, bool) { return s.ReadDoubleQuoted() }
func (s *scanner) peekWord() string                 { return s.PeekWord() }
func (s *scanner) symbol(c byte) bool               { return s.Symbol(c) }
func (s *scanner) atEnd() bool                      { return s.AtEnd() }
func (s *scanner) rest() (string, bool)             { return s.Rest() }
func (s *scanner) quoted() (string, bool)           { return s.Quoted() }
func (s *scanner) number() (string, bool)           { return s.Number() }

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
