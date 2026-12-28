package pgwire

import (
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"
)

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

func skipBlockCommentCancelable(src string, start int, check func() error) (int, bool, error) {
	depth := 1
	i := start + 2
	next := 0
	for i+1 < len(src) {
		if err := cancellationAt(check, i, &next); err != nil {
			return 0, false, err
		}
		c := src[i]
		if c == '/' && src[i+1] == '*' {
			depth++
			i += 2
			continue
		}
		if c == '*' && src[i+1] == '/' {
			depth--
			i += 2
			if depth == 0 {
				return i, true, nil
			}
			continue
		}
		i++
	}
	return len(src), false, nil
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
					end, _, err := skipBlockCommentCancelable(s.src, i, s.check)
					if err != nil {
						return "", false, err
					}
					i = end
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
		hasDollar = strings.IndexByte(src, '$') >= 0
	} else {
		idx, err := indexByteCancelable(src, '$', check)
		if err != nil {
			return "", nil, 0, err
		}
		hasDollar = idx >= 0
	}
	if !hasDollar {
		return src, nil, 0, nil
	}
	var (
		order       []int
		highest     int
		sawQuestion bool
		out         []byte
		copied      int
		nextCheck   int
	)
	// The scan is a straight pass with the same four lexical constructs the
	// splitter tracks, because a '$1' inside a string literal or a comment is
	// text and not a parameter. out is allocated lazily on the first real $n
	// so statements containing only dollar-quoted literals allocate nothing.
	for i := 0; i < len(src); {
		if err := cancellationAt(check, i, &nextCheck); err != nil {
			return "", nil, 0, err
		}
		switch src[i] {
		case '\'', '"':
			end, err := skipQuotedCancelable(src, i, src[i], check)
			if err != nil {
				return "", nil, 0, err
			}
			i = end
		case '-':
			if i+1 < len(src) && src[i+1] == '-' {
				n, err := indexByteCancelable(src[i:], '\n', check)
				if err != nil {
					return "", nil, 0, err
				}
				if n < 0 {
					i = len(src)
				} else {
					i += n + 1
				}
				continue
			}
			i++
		case '/':
			if i+1 < len(src) && src[i+1] == '*' {
				end, _, err := skipBlockCommentCancelable(src, i, check)
				if err != nil {
					return "", nil, 0, err
				}
				i = end
				continue
			}
			i++
		case '?':
			sawQuestion = true
			i++
		case '$':
			if end, isDollar, dqErr := skipDollarQuotedCancelable(src, i, check); dqErr != nil {
				return "", nil, 0, dqErr
			} else if isDollar {
				i = end
				continue
			}
			start := i
			i++
			var digitCheck int
			for i < len(src) && src[i] >= '0' && src[i] <= '9' {
				if err := cancellationAt(check, i-start, &digitCheck); err != nil {
					return "", nil, 0, err
				}
				i++
			}
			digits := src[start+1 : i]
			if digits == "" {
				// The scanner has already skipped any dollar-quoted body.
				// Leave a lone '$' for the SQL parser.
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
			if out == nil {
				out = make([]byte, 0, len(src))
			}
			var appendErr error
			out, appendErr = appendStringCancelable(out, src[copied:start], check)
			if appendErr != nil {
				return "", nil, 0, appendErr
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
			copied = i
		default:
			i++
		}
	}
	if order == nil {
		return src, nil, 0, nil
	}
	if sawQuestion {
		return "", nil, 0, errMixedPlaceholders
	}
	var appendErr error
	out, appendErr = appendStringCancelable(out, src[copied:], check)
	if appendErr != nil {
		return "", nil, 0, appendErr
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
