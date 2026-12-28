package pgwire

import (
	"fmt"
	"strings"
)

type copyDirection uint8

const (
	copyFromStdin copyDirection = iota
	copyToStdout
)

type copyFormat uint8

const (
	copyFormatText copyFormat = iota
	copyFormatCSV
	copyFormatBinary
)

type copyCommand struct {
	dir          copyDirection
	schema       string
	table        string
	columns      []string
	query        string // non-empty for COPY (SELECT ...) TO STDOUT
	format       copyFormat
	delimiter    byte
	quote        byte
	escape       byte
	nullStr      string
	header       bool
	forceNull    []string // column names, or ["*"] for FORCE_NULL *
	forceNotNull []string // column names, or ["*"] for FORCE_NOT_NULL *
	forceQuote   []string // column names, or ["*"] for FORCE_QUOTE *
}

// parseCopyCommand parses PostgreSQL COPY statements:
//
//	COPY [schema.]table [(col1, col2, ...)] FROM STDIN [WITH] [(options...)]
//	COPY [schema.]table [(col1, col2, ...)] TO STDOUT [WITH] [(options...)]
//	COPY (query) TO STDOUT [WITH] [(options...)]
func parseCopyCommand(src string) (*copyCommand, error) {
	s := newScanner(src, nil)
	word := s.word()
	if !strings.EqualFold(word, "COPY") {
		return nil, newError(sqlstateSyntaxError, "expected COPY")
	}
	cmd := &copyCommand{
		format:    copyFormatText,
		delimiter: '\t',
		quote:     '"',
		escape:    '"',
		nullStr:   `\N`,
	}
	delimiterSet := false
	nullSet := false
	escapeSet := false

	s.skip()
	if s.pos < len(s.src) && s.src[s.pos] == '(' {
		// COPY (SELECT ...) TO STDOUT
		start := s.pos + 1
		depth := 0
		inSingle, inDouble := false, false
		for s.pos < len(s.src) {
			c := s.src[s.pos]
			if inSingle {
				if c == '\'' {
					if s.pos+1 < len(s.src) && s.src[s.pos+1] == '\'' {
						s.pos += 2
						continue
					}
					inSingle = false
				}
				s.pos++
				continue
			}
			if inDouble {
				if c == '"' {
					if s.pos+1 < len(s.src) && s.src[s.pos+1] == '"' {
						s.pos += 2
						continue
					}
					inDouble = false
				}
				s.pos++
				continue
			}
			switch c {
			case '\'':
				inSingle = true
			case '"':
				inDouble = true
			case '(':
				depth++
			case ')':
				depth--
				if depth == 0 {
					cmd.query = strings.TrimSpace(s.src[start:s.pos])
					s.pos++
					goto afterTarget
				}
			}
			s.pos++
		}
		return nil, newError(sqlstateSyntaxError, "unterminated '(' in COPY query")
	} else {
		tbl, err := s.parseCopyIdent()
		if err != nil {
			return nil, err
		}
		// Optional schema qualification: public.tbl or pg_temp.tbl
		s.skip()
		if s.pos < len(s.src) && s.src[s.pos] == '.' {
			s.pos++
			if strings.EqualFold(tbl, "pg_temp") {
				cmd.schema = "pg_temp"
			} else if !strings.EqualFold(tbl, "public") {
				return nil, newError(sqlstateCopyInvalidSchema,
					fmt.Sprintf("schema %q does not exist", tbl))
			}
			tbl, err = s.parseCopyIdent()
			if err != nil {
				return nil, err
			}
		}
		cmd.table = tbl
		s.skip()
		if s.pos < len(s.src) && s.src[s.pos] == '(' {
			s.pos++
			for {
				col, err := s.parseCopyIdent()
				if err != nil {
					return nil, err
				}
				cmd.columns = append(cmd.columns, col)
				s.skip()
				if s.pos < len(s.src) && s.src[s.pos] == ',' {
					s.pos++
					continue
				}
				if s.pos < len(s.src) && s.src[s.pos] == ')' {
					s.pos++
					break
				}
				return nil, newError(sqlstateSyntaxError, "expected ',' or ')' in COPY column list")
			}
		}
	}

afterTarget:
	s.skip()
	if cmd.query != "" && s.pos < len(s.src) && s.src[s.pos] == '(' {
		e := newError(sqlstateSyntaxError, `syntax error at or near "("`)
		e.position = charPosition(s.src, s.pos)
		return nil, e
	}
	if cmd.query != "" && copyQueryHasSelectInto(cmd.query) {
		return nil, newError(sqlstateFeatureNotSupported, "COPY (SELECT INTO) is not supported")
	}
	dirPos := s.pos
	dirWord := s.word()
	switch {
	case strings.EqualFold(dirWord, "FROM"):
		if cmd.query != "" {
			e := newError(sqlstateSyntaxError, fmt.Sprintf("syntax error at or near %q", asciiLowerIfUpper(dirWord)))
			e.position = charPosition(s.src, dirPos)
			return nil, e
		}
		cmd.dir = copyFromStdin
		s.skip()
		if s.pos < len(s.src) && s.src[s.pos] == '\'' {
			return nil, newError(sqlstateFeatureNotSupported,
				"COPY FROM file is not supported: use COPY ... FROM STDIN")
		}
		srcWord := s.word()
		if strings.EqualFold(srcWord, "PROGRAM") {
			return nil, newError(sqlstateFeatureNotSupported,
				"COPY FROM PROGRAM is not supported: use COPY ... FROM STDIN")
		}
		if !strings.EqualFold(srcWord, "STDIN") {
			return nil, newError(sqlstateSyntaxError, "expected STDIN after COPY ... FROM")
		}
	case strings.EqualFold(dirWord, "TO"):
		cmd.dir = copyToStdout
		s.skip()
		if s.pos < len(s.src) && s.src[s.pos] == '\'' {
			return nil, newError(sqlstateFeatureNotSupported,
				"COPY TO file is not supported: use COPY ... TO STDOUT")
		}
		dstWord := s.word()
		if strings.EqualFold(dstWord, "PROGRAM") {
			return nil, newError(sqlstateFeatureNotSupported,
				"COPY TO PROGRAM is not supported: use COPY ... TO STDOUT")
		}
		if !strings.EqualFold(dstWord, "STDOUT") {
			return nil, newError(sqlstateSyntaxError, "expected STDOUT after COPY ... TO")
		}
	default:
		return nil, newError(sqlstateSyntaxError, "expected FROM or TO in COPY")
	}

	// Optional WITH (...) or legacy unparenthesized options.
	s.skip()
	if s.pos < len(s.src) && s.src[s.pos] != ';' {
		if strings.EqualFold(s.peekWord(), "WITH") {
			_ = s.word()
			s.skip()
		}
		if s.pos < len(s.src) && s.src[s.pos] == '(' {
			s.pos++
			for {
				s.skip()
				if s.pos < len(s.src) && s.src[s.pos] == ')' {
					s.pos++
					break
				}
				if err := s.parseCopyOption(cmd, &delimiterSet, &nullSet, &escapeSet); err != nil {
					return nil, err
				}
				s.skip()
				if s.pos < len(s.src) && s.src[s.pos] == ',' {
					s.pos++
					continue
				}
				if s.pos < len(s.src) && s.src[s.pos] == ')' {
					s.pos++
					break
				}
				return nil, newError(sqlstateSyntaxError, "expected ',' or ')' in COPY options")
			}
		} else {
			for {
				s.skip()
				if s.pos >= len(s.src) || s.src[s.pos] == ';' {
					break
				}
				if err := s.parseCopyOption(cmd, &delimiterSet, &nullSet, &escapeSet); err != nil {
					return nil, err
				}
			}
		}
	}

	if cmd.format == copyFormatCSV {
		if !delimiterSet {
			cmd.delimiter = ','
		}
		if !nullSet {
			cmd.nullStr = ""
		}
	}
	if !escapeSet {
		cmd.escape = cmd.quote
	}
	if cmd.delimiter == '\n' || cmd.delimiter == '\r' {
		return nil, newError(sqlstateInvalidParameterValue,
			"COPY delimiter cannot be newline or carriage return")
	}
	if cmd.format == copyFormatText && cmd.delimiter == '\\' {
		return nil, newError(sqlstateInvalidParameterValue,
			"COPY delimiter cannot be backslash in text format")
	}
	if strings.ContainsAny(cmd.nullStr, "\r\n") {
		return nil, newError(sqlstateInvalidParameterValue,
			"COPY null representation cannot use newline or carriage return")
	}
	if strings.IndexByte(cmd.nullStr, cmd.delimiter) >= 0 {
		return nil, newError(sqlstateInvalidParameterValue,
			"COPY delimiter cannot appear in the NULL specification")
	}
	if cmd.format == copyFormatCSV {
		if cmd.quote == '\n' || cmd.quote == '\r' {
			return nil, newError(sqlstateInvalidParameterValue,
				"COPY quote cannot be newline or carriage return")
		}
		if cmd.escape == '\n' || cmd.escape == '\r' {
			return nil, newError(sqlstateInvalidParameterValue,
				"COPY escape cannot be newline or carriage return")
		}
		if cmd.delimiter == cmd.quote {
			return nil, newError(sqlstateInvalidParameterValue,
				"COPY delimiter and quote must be different")
		}
		if cmd.delimiter == cmd.escape {
			return nil, newError(sqlstateInvalidParameterValue,
				"COPY delimiter and escape must be different")
		}
	}
	if len(cmd.forceNull) > 0 || len(cmd.forceNotNull) > 0 {
		if cmd.format != copyFormatCSV {
			return nil, newError(sqlstateFeatureNotSupported,
				"COPY FORCE_NULL/FORCE_NOT_NULL is only supported in CSV mode")
		}
		if cmd.dir != copyFromStdin {
			return nil, newError(sqlstateFeatureNotSupported,
				"COPY FORCE_NULL/FORCE_NOT_NULL is only supported in COPY FROM")
		}
	}
	if len(cmd.forceQuote) > 0 {
		if cmd.format != copyFormatCSV {
			return nil, newError(sqlstateFeatureNotSupported,
				"COPY FORCE_QUOTE is only supported in CSV mode")
		}
		if cmd.dir != copyToStdout {
			return nil, newError(sqlstateFeatureNotSupported,
				"COPY FORCE_QUOTE is only supported in COPY TO")
		}
	}
	return cmd, nil
}

// copyQueryHasSelectInto reports whether a COPY (SELECT ...) query contains a
// top-level SELECT ... INTO clause (unsupported in PostgreSQL COPY queries).
func copyQueryHasSelectInto(q string) bool {
	s := newScanner(q, nil)
	if !strings.EqualFold(s.word(), "SELECT") {
		return false
	}
	depth := 0
	for {
		s.skip()
		if s.pos >= len(s.src) {
			return false
		}
		c := s.src[s.pos]
		switch c {
		case '\'':
			_, _ = s.quoted()
			continue
		case '"':
			s.pos++
			for s.pos < len(s.src) {
				if s.src[s.pos] == '"' {
					if s.pos+1 < len(s.src) && s.src[s.pos+1] == '"' {
						s.pos += 2
						continue
					}
					s.pos++
					break
				}
				s.pos++
			}
			continue
		case '(':
			depth++
			s.pos++
			continue
		case ')':
			if depth > 0 {
				depth--
			}
			s.pos++
			continue
		}
		if depth == 0 {
			if w := s.word(); w != "" {
				if strings.EqualFold(w, "INTO") {
					return true
				}
				if strings.EqualFold(w, "FROM") || strings.EqualFold(w, "UNION") ||
					strings.EqualFold(w, "INTERSECT") || strings.EqualFold(w, "EXCEPT") {
					return false
				}
				continue
			}
		}
		s.pos++
	}
}

func (s *scanner) parseCopyIdent() (string, error) {
	s.skip()
	if s.pos >= len(s.src) {
		return "", newError(sqlstateSyntaxError, "unexpected end of COPY statement")
	}
	if s.src[s.pos] == '"' {
		s.pos++
		var stack [128]byte
		buf := stack[:0]
		for s.pos < len(s.src) {
			if s.src[s.pos] == '"' {
				if s.pos+1 < len(s.src) && s.src[s.pos+1] == '"' {
					buf = append(buf, '"')
					s.pos += 2
					continue
				}
				s.pos++
				return string(buf), nil
			}
			buf = append(buf, s.src[s.pos])
			s.pos++
		}
		return "", newError(sqlstateSyntaxError, "unterminated quoted identifier in COPY")
	}
	w := s.word()
	if w == "" {
		return "", newError(sqlstateSyntaxError, "expected identifier in COPY")
	}
	return asciiLowerIfUpper(w), nil
}

func (s *scanner) parseCopyStringLit() (string, error) {
	s.skip()
	if s.pos >= len(s.src) {
		return "", newError(sqlstateSyntaxError, "expected string literal in COPY option")
	}
	escape := false
	if (s.src[s.pos] == 'E' || s.src[s.pos] == 'e') && s.pos+1 < len(s.src) && s.src[s.pos+1] == '\'' {
		escape = true
		s.pos++
	}
	if s.src[s.pos] != '\'' {
		return "", newError(sqlstateSyntaxError, "expected single-quoted string in COPY option")
	}
	s.pos++
	var stack [128]byte
	buf := stack[:0]
	for s.pos < len(s.src) {
		c := s.src[s.pos]
		if escape && c == '\\' && s.pos+1 < len(s.src) {
			s.pos++
			switch s.src[s.pos] {
			case 't':
				buf = append(buf, '\t')
			case 'n':
				buf = append(buf, '\n')
			case 'r':
				buf = append(buf, '\r')
			case '\\':
				buf = append(buf, '\\')
			case '\'':
				buf = append(buf, '\'')
			default:
				buf = append(buf, s.src[s.pos])
			}
			s.pos++
			continue
		}
		if c == '\'' {
			if s.pos+1 < len(s.src) && s.src[s.pos+1] == '\'' {
				buf = append(buf, '\'')
				s.pos += 2
				continue
			}
			s.pos++
			return string(buf), nil
		}
		buf = append(buf, c)
		s.pos++
	}
	return "", newError(sqlstateSyntaxError, "unterminated string literal in COPY option")
}

func (s *scanner) parseCopyOption(cmd *copyCommand, delimiterSet, nullSet, escapeSet *bool) error {
	var buf [32]byte
	opt := appendASCIIUpper(buf[:0], s.word())
	switch string(opt) {
	case "FORMAT":
		val := appendASCIIUpper(buf[:0], s.word())
		switch string(val) {
		case "TEXT":
			cmd.format = copyFormatText
		case "CSV":
			cmd.format = copyFormatCSV
		case "BINARY":
			cmd.format = copyFormatBinary
		default:
			return newError(sqlstateSyntaxError, fmt.Sprintf("unrecognized COPY format %q", string(val)))
		}
	case "CSV":
		cmd.format = copyFormatCSV
	case "BINARY":
		cmd.format = copyFormatBinary
	case "DELIMITER":
		if strings.EqualFold(s.peekWord(), "AS") {
			_ = s.word()
		}
		val, err := s.parseCopyStringLit()
		if err != nil {
			return err
		}
		if len(val) != 1 {
			return newError(sqlstateInvalidParameterValue, "COPY delimiter must be a single one-byte character")
		}
		cmd.delimiter = val[0]
		*delimiterSet = true
	case "NULL":
		if strings.EqualFold(s.peekWord(), "AS") {
			_ = s.word()
		}
		val, err := s.parseCopyStringLit()
		if err != nil {
			return err
		}
		cmd.nullStr = val
		*nullSet = true
	case "QUOTE":
		if strings.EqualFold(s.peekWord(), "AS") {
			_ = s.word()
		}
		val, err := s.parseCopyStringLit()
		if err != nil {
			return err
		}
		if len(val) != 1 {
			return newError(sqlstateInvalidParameterValue, "COPY quote must be a single one-byte character")
		}
		cmd.quote = val[0]
	case "ESCAPE":
		if strings.EqualFold(s.peekWord(), "AS") {
			_ = s.word()
		}
		val, err := s.parseCopyStringLit()
		if err != nil {
			return err
		}
		if len(val) != 1 {
			return newError(sqlstateInvalidParameterValue, "COPY escape must be a single one-byte character")
		}
		cmd.escape = val[0]
		*escapeSet = true
	case "FORCE_NULL":
		cols, err := s.parseCopyColumnList()
		if err != nil {
			return err
		}
		cmd.forceNull = append(cmd.forceNull, cols...)
	case "FORCE_NOT_NULL":
		cols, err := s.parseCopyColumnList()
		if err != nil {
			return err
		}
		cmd.forceNotNull = append(cmd.forceNotNull, cols...)
	case "FORCE_QUOTE":
		cols, err := s.parseCopyColumnList()
		if err != nil {
			return err
		}
		cmd.forceQuote = append(cmd.forceQuote, cols...)
	case "FORCE":
		if strings.EqualFold(s.peekWord(), "NOT") {
			_ = s.word()
			if !strings.EqualFold(s.word(), "NULL") {
				return newError(sqlstateSyntaxError, "expected NULL after FORCE NOT in COPY")
			}
			for {
				col, err := s.parseCopyIdent()
				if err != nil {
					return err
				}
				cmd.forceNotNull = append(cmd.forceNotNull, col)
				s.skip()
				if s.pos < len(s.src) && s.src[s.pos] == ',' {
					s.pos++
					continue
				}
				break
			}
		} else if strings.EqualFold(s.peekWord(), "QUOTE") {
			_ = s.word()
			s.skip()
			if s.pos < len(s.src) && s.src[s.pos] == '*' {
				s.pos++
				cmd.forceQuote = append(cmd.forceQuote, "*")
			} else {
				for {
					col, err := s.parseCopyIdent()
					if err != nil {
						return err
					}
					cmd.forceQuote = append(cmd.forceQuote, col)
					s.skip()
					if s.pos < len(s.src) && s.src[s.pos] == ',' {
						s.pos++
						continue
					}
					break
				}
			}
		} else {
			return newError(sqlstateSyntaxError, "expected NOT NULL or QUOTE after FORCE in COPY")
		}
	case "HEADER":
		switch matchLower(s.peekWord(), "true", "on", "1", "false", "off", "0") {
		case "true", "on", "1":
			_ = s.word()
			cmd.header = true
		case "false", "off", "0":
			_ = s.word()
			cmd.header = false
		default:
			cmd.header = true
		}
	case "ENCODING":
		_, err := s.parseCopyStringLit()
		if err != nil {
			return err
		}
	default:
		return newError(sqlstateSyntaxError, fmt.Sprintf("unrecognized COPY option %q", string(opt)))
	}
	return nil
}

func (s *scanner) parseCopyColumnList() ([]string, error) {
	s.skip()
	if s.pos < len(s.src) && s.src[s.pos] == '*' {
		s.pos++
		return []string{"*"}, nil
	}
	if s.pos >= len(s.src) || s.src[s.pos] != '(' {
		return nil, newError(sqlstateSyntaxError, "expected '(' or '*' in COPY column list option")
	}
	s.pos++
	var cols []string
	for {
		col, err := s.parseCopyIdent()
		if err != nil {
			return nil, err
		}
		cols = append(cols, col)
		s.skip()
		if s.pos < len(s.src) && s.src[s.pos] == ',' {
			s.pos++
			continue
		}
		if s.pos < len(s.src) && s.src[s.pos] == ')' {
			s.pos++
			return cols, nil
		}
		return nil, newError(sqlstateSyntaxError, "expected ',' or ')' in COPY column list option")
	}
}

func resolveCopyForceFlags(cols []string, names []string) ([]bool, error) {
	if len(names) == 0 {
		return nil, nil
	}
	flags := make([]bool, len(cols))
	for _, name := range names {
		if name == "*" {
			for i := range flags {
				flags[i] = true
			}
			continue
		}
		matched := false
		for i, col := range cols {
			if strings.EqualFold(col, name) {
				flags[i] = true
				matched = true
				break
			}
		}
		if !matched {
			return nil, newError(sqlstateInvalidParameterValue,
				fmt.Sprintf("COPY column %q does not exist in target column list", name))
		}
	}
	return flags, nil
}
