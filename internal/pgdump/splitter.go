package pgdump

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"io"
	"strings"
)

// ChunkKind classifies each top-level directive emitted by StreamReader.
type ChunkKind uint8

const (
	ChunkSQL ChunkKind = iota + 1
	ChunkCopy
)

// CopyHeader describes a parsed `COPY [schema.]table [(cols...)] FROM stdin;`
// header ready to consume inline TSV lines until `\.`.
type CopyHeader struct {
	Schema  string
	Table   string
	Columns []string
	RawSQL  string
}

type countingReader struct {
	r io.Reader
	n int64
}

func (c *countingReader) Read(p []byte) (int, error) {
	k, err := c.r.Read(p)
	c.n += int64(k)
	return k, err
}

// StreamReader streams a PostgreSQL pg_dump SQL script from an io.Reader in
// O(1) memory (using bufio.Reader.ReadSlice — never bufio.Scanner — so single
// rows or SQL statements of 10+ MiB work cleanly without token-size caps).
type StreamReader struct {
	cr      countingReader
	br      *bufio.Reader
	lineBuf []byte
	stmtBuf []byte
	pending []byte // unconsumed remainder of the current line after ';'
	eof     bool
}

const (
	defaultReadBufBytes  = 256 << 10
	maxRetainedLineBytes = 4 << 20
)

// NewStreamReader constructs a streaming pg_dump splitter over r.
func NewStreamReader(r io.Reader) *StreamReader {
	sr := &StreamReader{
		cr:      countingReader{r: r},
		lineBuf: make([]byte, 0, 16<<10),
		stmtBuf: make([]byte, 0, 16<<10),
	}
	sr.br = bufio.NewReaderSize(&sr.cr, defaultReadBufBytes)
	return sr
}

// BytesRead returns the total raw bytes read from the underlying io.Reader.
func (s *StreamReader) BytesRead() int64 {
	return s.cr.n
}

// ReadCopyLine reads the next raw line (including trailing `\n` when present)
// from a COPY ... FROM stdin data block into s's reusable line buffer.
// Callers must consume or copy the returned slice before calling ReadCopyLine
// or NextStatement again.
func (s *StreamReader) ReadCopyLine() ([]byte, error) {
	if len(s.pending) > 0 {
		rem := s.pending
		s.pending = nil
		// If only trailing whitespace or a `--` comment remained after
		// `COPY ... FROM stdin;` on the same line, discard it and read the
		// first real data line.
		trimmed := bytes.TrimSpace(rem)
		if len(trimmed) == 0 || (len(trimmed) >= 2 && trimmed[0] == '-' && trimmed[1] == '-') {
			return s.readLine()
		}
		return rem, nil
	}
	return s.readLine()
}

func (s *StreamReader) readLine() ([]byte, error) {
	if s.eof {
		return nil, io.EOF
	}
	// Shrink lineBuf back down after an outlier multi-MB row so resident memory
	// stays bounded on 20+ GiB pipes.
	if cap(s.lineBuf) > maxRetainedLineBytes {
		s.lineBuf = make([]byte, 0, 64<<10)
	}
	s.lineBuf = s.lineBuf[:0]
	for {
		frag, err := s.br.ReadSlice('\n')
		s.lineBuf = append(s.lineBuf, frag...)
		if err == nil {
			return s.lineBuf, nil
		}
		if errors.Is(err, bufio.ErrBufferFull) {
			continue
		}
		if errors.Is(err, io.EOF) {
			s.eof = true
			if len(s.lineBuf) > 0 {
				return s.lineBuf, nil
			}
			return nil, io.EOF
		}
		return nil, err
	}
}

type lexMode uint8

const (
	lexNormal lexMode = iota
	lexSingleQuote
	lexEscapeQuote
	lexDoubleQuote
	lexDollarQuote
	lexBlockComment
)

// NextStatement returns the next complete SQL statement or COPY FROM stdin
// header from the dump stream. The returned sqlText slice aliases s's reusable
// statement buffer and is valid until the next call to NextStatement.
func (s *StreamReader) NextStatement() (ChunkKind, []byte, CopyHeader, error) {
	if cap(s.stmtBuf) > maxRetainedLineBytes {
		s.stmtBuf = make([]byte, 0, 64<<10)
	}
	s.stmtBuf = s.stmtBuf[:0]

	mode := lexNormal
	blockDepth := 0
	var dollarTag []byte
	hasCode := false

	for {
		var chunk []byte
		if len(s.pending) > 0 {
			chunk = s.pending
			s.pending = nil
		} else {
			var err error
			chunk, err = s.readLine()
			if err != nil {
				if errors.Is(err, io.EOF) {
					if !hasCode {
						return 0, nil, CopyHeader{}, io.EOF
					}
					if mode != lexNormal {
						return 0, nil, CopyHeader{}, errors.New("pgdump: unterminated quoted string or block comment at EOF")
					}
					return s.finalizeStatement()
				}
				return 0, nil, CopyHeader{}, err
			}
		}

		// When at the start of a statement in normal mode, skip blank lines,
		// `--` line comments, and psql backslash meta-commands (`\restrict`,
		// `\unrestrict`, `\connect`, `\encoding`, etc.) with zero buffering.
		if !hasCode && mode == lexNormal {
			trimmed := bytes.TrimLeft(chunk, " \t\r\n")
			if len(trimmed) == 0 {
				continue
			}
			if len(trimmed) >= 2 && trimmed[0] == '-' && trimmed[1] == '-' {
				continue
			}
			if trimmed[0] == '\\' {
				continue
			}
		}

		i := 0
		n := len(chunk)
		for i < n {
			switch mode {
			case lexNormal:
				if run := findSQLNormalSpecial(chunk[i:]); run < 0 {
					hasCode = true
					s.stmtBuf = append(s.stmtBuf, chunk[i:]...)
					i = n
					continue
				} else if run > 0 {
					hasCode = true
					s.stmtBuf = append(s.stmtBuf, chunk[i:i+run]...)
					i += run
				}
				c := chunk[i]
				switch c {
				case ' ', '\t', '\r', '\n':
					if hasCode {
						s.stmtBuf = append(s.stmtBuf, c)
					}
					i++
				case ';':
					if hasCode {
						// Preserve trailing remainder of this line for the next statement.
						if i+1 < n {
							s.pending = chunk[i+1:]
						}
						return s.finalizeStatement()
					}
					// Bare semicolon: skip.
					i++
				case '-':
					if i+1 < n && chunk[i+1] == '-' {
						// Line comment runs to end of line; drop comment text if no code yet,
						// or preserve a newline separator if inside a statement.
						if hasCode {
							s.stmtBuf = append(s.stmtBuf, '\n')
						}
						i = n
					} else {
						hasCode = true
						s.stmtBuf = append(s.stmtBuf, c)
						i++
					}
				case '/':
					if i+1 < n && chunk[i+1] == '*' {
						mode = lexBlockComment
						blockDepth = 1
						if hasCode {
							s.stmtBuf = append(s.stmtBuf, ' ')
						}
						i += 2
					} else {
						hasCode = true
						s.stmtBuf = append(s.stmtBuf, c)
						i++
					}
				case '\'':
					hasCode = true
					s.stmtBuf = append(s.stmtBuf, c)
					mode = lexSingleQuote
					i++
				case 'E', 'e':
					hasCode = true
					s.stmtBuf = append(s.stmtBuf, c)
					if i+1 < n && chunk[i+1] == '\'' && (i == 0 || !isSQLIdentCont(chunk[i-1])) {
						s.stmtBuf = append(s.stmtBuf, '\'')
						mode = lexEscapeQuote
						i += 2
					} else {
						i++
					}
				case '"':
					hasCode = true
					s.stmtBuf = append(s.stmtBuf, c)
					mode = lexDoubleQuote
					i++
				case '$':
					if tag, endIdx, ok := matchDollarTag(chunk, i); ok {
						hasCode = true
						s.stmtBuf = append(s.stmtBuf, tag...)
						dollarTag = append(dollarTag[:0], tag...)
						mode = lexDollarQuote
						i = endIdx
					} else {
						hasCode = true
						s.stmtBuf = append(s.stmtBuf, c)
						i++
					}
				default:
					hasCode = true
					s.stmtBuf = append(s.stmtBuf, c)
					i++
				}

			case lexSingleQuote:
				if next := bytes.IndexByte(chunk[i:], '\''); next < 0 {
					s.stmtBuf = append(s.stmtBuf, chunk[i:]...)
					i = n
					continue
				} else {
					s.stmtBuf = append(s.stmtBuf, chunk[i:i+next+1]...)
					i += next + 1
					if i < n && chunk[i] == '\'' {
						s.stmtBuf = append(s.stmtBuf, '\'')
						i++
					} else {
						mode = lexNormal
					}
				}

			case lexEscapeQuote:
				if next := findQuoteOrSlash(chunk[i:]); next < 0 {
					s.stmtBuf = append(s.stmtBuf, chunk[i:]...)
					i = n
					continue
				} else {
					c := chunk[i+next]
					s.stmtBuf = append(s.stmtBuf, chunk[i:i+next+1]...)
					i += next + 1
					if c == '\\' && i < n {
						s.stmtBuf = append(s.stmtBuf, chunk[i])
						i++
					} else if c == '\'' {
						if i < n && chunk[i] == '\'' {
							s.stmtBuf = append(s.stmtBuf, '\'')
							i++
						} else {
							mode = lexNormal
						}
					}
				}

			case lexDoubleQuote:
				if next := bytes.IndexByte(chunk[i:], '"'); next < 0 {
					s.stmtBuf = append(s.stmtBuf, chunk[i:]...)
					i = n
					continue
				} else {
					s.stmtBuf = append(s.stmtBuf, chunk[i:i+next+1]...)
					i += next + 1
					if i < n && chunk[i] == '"' {
						s.stmtBuf = append(s.stmtBuf, '"')
						i++
					} else {
						mode = lexNormal
					}
				}

			case lexDollarQuote:
				if next := bytes.IndexByte(chunk[i:], '$'); next < 0 {
					s.stmtBuf = append(s.stmtBuf, chunk[i:]...)
					i = n
					continue
				} else {
					if next > 0 {
						s.stmtBuf = append(s.stmtBuf, chunk[i:i+next]...)
						i += next
					}
					if i+len(dollarTag) <= n && bytes.Equal(chunk[i:i+len(dollarTag)], dollarTag) {
						s.stmtBuf = append(s.stmtBuf, dollarTag...)
						i += len(dollarTag)
						mode = lexNormal
					} else {
						s.stmtBuf = append(s.stmtBuf, '$')
						i++
					}
				}

			case lexBlockComment:
				if next := findCommentSpecial(chunk[i:]); next < 0 {
					i = n
					continue
				} else {
					i += next
					c := chunk[i]
					if c == '/' && i+1 < n && chunk[i+1] == '*' {
						blockDepth++
						i += 2
					} else if c == '*' && i+1 < n && chunk[i+1] == '/' {
						blockDepth--
						i += 2
						if blockDepth == 0 {
							mode = lexNormal
						}
					} else {
						i++
					}
				}
			}
		}
	}
}

func (s *StreamReader) finalizeStatement() (ChunkKind, []byte, CopyHeader, error) {
	trimmed := bytes.TrimSpace(s.stmtBuf)
	if len(trimmed) == 0 {
		return s.NextStatement()
	}
	if hasLeadingKeywordFold(trimmed, "COPY") {
		hdr, ok, err := parseCopyFromStdinHeader(string(trimmed))
		if err != nil {
			return 0, nil, CopyHeader{}, err
		}
		if ok {
			return ChunkCopy, trimmed, hdr, nil
		}
	}
	return ChunkSQL, trimmed, CopyHeader{}, nil
}

func isSQLIdentStart(b byte) bool {
	return (b >= 'a' && b <= 'z') || (b >= 'A' && b <= 'Z') || b == '_' || b >= 0x80
}

func isSQLIdentCont(b byte) bool {
	return isSQLIdentStart(b) || (b >= '0' && b <= '9')
}

func matchDollarTag(src []byte, pos int) ([]byte, int, bool) {
	if pos >= len(src) || src[pos] != '$' {
		return nil, pos, false
	}
	j := pos + 1
	if j >= len(src) {
		return nil, pos, false
	}
	if src[j] == '$' {
		return src[pos : j+1], j + 1, true
	}
	if !isSQLIdentStart(src[j]) {
		return nil, pos, false
	}
	j++
	for j < len(src) && isSQLIdentCont(src[j]) {
		j++
	}
	if j < len(src) && src[j] == '$' {
		return src[pos : j+1], j + 1, true
	}
	return nil, pos, false
}

func hasLeadingKeywordFold(src []byte, kw string) bool {
	if len(src) < len(kw) {
		return false
	}
	for i := 0; i < len(kw); i++ {
		c := src[i]
		if c >= 'a' && c <= 'z' {
			c -= 'a' - 'A'
		}
		if c != kw[i] {
			return false
		}
	}
	if len(src) == len(kw) {
		return true
	}
	next := src[len(kw)]
	return next == ' ' || next == '\t' || next == '\r' || next == '\n' || next == '('
}

// parseCopyFromStdinHeader parses `COPY [schema.]table [(c1, c2, ...)] FROM stdin [options]`.
// Returns ok=false only if the statement is not a COPY ... FROM stdin (e.g. COPY TO).
func parseCopyFromStdinHeader(raw string) (CopyHeader, bool, error) {
	hdr := CopyHeader{RawSQL: raw}
	i := 0
	skipWS := func() {
		for i < len(raw) && (raw[i] == ' ' || raw[i] == '\t' || raw[i] == '\r' || raw[i] == '\n') {
			i++
		}
	}
	readWord := func() string {
		skipWS()
		start := i
		for i < len(raw) && isSQLIdentCont(raw[i]) {
			i++
		}
		return raw[start:i]
	}
	readIdent := func() (string, error) {
		skipWS()
		if i >= len(raw) {
			return "", fmt.Errorf("pgdump: unexpected end of COPY header")
		}
		if raw[i] == '"' {
			i++
			var sb strings.Builder
			for i < len(raw) {
				if raw[i] == '"' {
					if i+1 < len(raw) && raw[i+1] == '"' {
						sb.WriteByte('"')
						i += 2
						continue
					}
					i++
					return sb.String(), nil
				}
				sb.WriteByte(raw[i])
				i++
			}
			return "", fmt.Errorf("pgdump: unterminated quoted identifier in COPY header")
		}
		w := readWord()
		if w == "" {
			return "", fmt.Errorf("pgdump: expected identifier in COPY header near %q", raw[i:])
		}
		return strings.ToLower(w), nil
	}

	kw := readWord()
	if !strings.EqualFold(kw, "COPY") {
		return CopyHeader{}, false, nil
	}
	skipWS()
	if i < len(raw) && raw[i] == '(' {
		return CopyHeader{}, false, nil // COPY (query) TO ...
	}
	first, err := readIdent()
	if err != nil {
		return CopyHeader{}, false, err
	}
	skipWS()
	if i < len(raw) && raw[i] == '.' {
		i++
		tbl, err := readIdent()
		if err != nil {
			return CopyHeader{}, false, err
		}
		hdr.Schema = first
		hdr.Table = tbl
	} else {
		hdr.Table = first
	}
	skipWS()
	if i < len(raw) && raw[i] == '(' {
		i++
		for {
			col, err := readIdent()
			if err != nil {
				return CopyHeader{}, false, err
			}
			hdr.Columns = append(hdr.Columns, col)
			skipWS()
			if i < len(raw) && raw[i] == ',' {
				i++
				continue
			}
			if i < len(raw) && raw[i] == ')' {
				i++
				break
			}
			return CopyHeader{}, false, fmt.Errorf("pgdump: expected ',' or ')' in COPY column list")
		}
	}
	dir := readWord()
	if !strings.EqualFold(dir, "FROM") {
		return CopyHeader{}, false, nil
	}
	src := readWord()
	if !strings.EqualFold(src, "STDIN") {
		return CopyHeader{}, false, nil
	}
	return hdr, true, nil
}
