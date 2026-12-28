// Package sqllogictest implements a SQLLogicTest (.test) parser and runner
// compatible with the SQLite/DuckDB/CockroachDB SQLLogicTest specification.
package sqllogictest

import (
	"bufio"
	"bytes"
	"fmt"
	"io"
	"os"
	"regexp"
	"strconv"
	"strings"
)

// RecordKind identifies the kind of directive in a SQLLogicTest script.
type RecordKind int

const (
	RecordStatement RecordKind = iota + 1
	RecordQuery
	RecordHashThreshold
	RecordHalt
)

func (k RecordKind) String() string {
	switch k {
	case RecordStatement:
		return "statement"
	case RecordQuery:
		return "query"
	case RecordHashThreshold:
		return "hash-threshold"
	case RecordHalt:
		return "halt"
	default:
		return "unknown"
	}
}

// SortMode controls how query results are ordered before comparison or hashing.
type SortMode int

const (
	SortNone SortMode = iota
	SortRow
	SortValue
)

func (m SortMode) String() string {
	switch m {
	case SortNone:
		return "nosort"
	case SortRow:
		return "rowsort"
	case SortValue:
		return "valuesort"
	default:
		return "unknown"
	}
}

// Script is a parsed SQLLogicTest (.test) file.
type Script struct {
	File    string
	Records []Record
}

// Record is a single parsed directive from a SQLLogicTest script.
type Record struct {
	Kind RecordKind
	Line int

	SkipIf []string
	OnlyIf []string

	// Statement fields.
	ExpectError bool
	ErrorRegex  string
	errorRe     *regexp.Regexp

	// Query fields.
	ColTypes          string
	Sort              SortMode
	Label             string
	HasResults        bool
	ExpectedValues    []string
	ExpectedHash      string
	ExpectedHashCount int

	// SQL text for statement and query records.
	SQL string

	// HashThreshold value for hash-threshold records.
	HashThreshold int
}

var hashLinePattern = regexp.MustCompile(`^([0-9]+)\s+values\s+hashing\s+to\s+([0-9a-fA-F]{32})$`)

// ParseFile reads and parses a SQLLogicTest .test file from disk.
func ParseFile(path string) (*Script, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	return Parse(path, f)
}

// ParseBytes parses a SQLLogicTest script from an in-memory byte slice.
func ParseBytes(name string, data []byte) (*Script, error) {
	return Parse(name, bytes.NewReader(data))
}

// Parse parses a SQLLogicTest script from r.
func Parse(name string, r io.Reader) (*Script, error) {
	if name == "" {
		name = "<memory>"
	}
	lr := newLineReader(r)
	script := &Script{File: name}

	var pendingSkipIf []string
	var pendingOnlyIf []string
	pendingCondLine := 0

	for {
		line, lineNum, ok, err := lr.next()
		if err != nil {
			return nil, fmt.Errorf("%s:%d: read error: %w", name, lineNum, err)
		}
		if !ok {
			if len(pendingSkipIf) > 0 || len(pendingOnlyIf) > 0 {
				return nil, fmt.Errorf("%s:%d: dangling skipif/onlyif directive at EOF", name, pendingCondLine)
			}
			break
		}

		trimmed := strings.TrimSpace(line)
		if trimmed == "" {
			if len(pendingSkipIf) > 0 || len(pendingOnlyIf) > 0 {
				return nil, fmt.Errorf("%s:%d: dangling skipif/onlyif directive before blank line", name, pendingCondLine)
			}
			continue
		}
		if strings.HasPrefix(trimmed, "#") {
			continue
		}

		fields := strings.Fields(trimmed)
		keyword := fields[0]

		switch keyword {
		case "skipif":
			if len(fields) != 2 {
				return nil, fmt.Errorf("%s:%d: skipif expects exactly 1 dialect argument", name, lineNum)
			}
			if pendingCondLine == 0 {
				pendingCondLine = lineNum
			}
			pendingSkipIf = append(pendingSkipIf, lowerASCIIIfNeeded(fields[1]))
			continue

		case "onlyif":
			if len(fields) != 2 {
				return nil, fmt.Errorf("%s:%d: onlyif expects exactly 1 dialect argument", name, lineNum)
			}
			if pendingCondLine == 0 {
				pendingCondLine = lineNum
			}
			pendingOnlyIf = append(pendingOnlyIf, lowerASCIIIfNeeded(fields[1]))
			continue

		case "halt":
			if len(fields) != 1 {
				return nil, fmt.Errorf("%s:%d: halt does not accept arguments", name, lineNum)
			}
			rec := Record{
				Kind:   RecordHalt,
				Line:   lineNum,
				SkipIf: pendingSkipIf,
				OnlyIf: pendingOnlyIf,
			}
			pendingSkipIf, pendingOnlyIf, pendingCondLine = nil, nil, 0
			script.Records = append(script.Records, rec)
			// Per SQLLogicTest spec, an unconditional halt stops parsing the remainder of the file.
			if len(rec.SkipIf) == 0 && len(rec.OnlyIf) == 0 {
				return script, nil
			}

		case "hash-threshold":
			if len(fields) != 2 {
				return nil, fmt.Errorf("%s:%d: hash-threshold expects exactly 1 integer argument", name, lineNum)
			}
			n, err := strconv.Atoi(fields[1])
			if err != nil || n < 0 {
				return nil, fmt.Errorf("%s:%d: invalid hash-threshold %q", name, lineNum, fields[1])
			}
			rec := Record{
				Kind:          RecordHashThreshold,
				Line:          lineNum,
				SkipIf:        pendingSkipIf,
				OnlyIf:        pendingOnlyIf,
				HashThreshold: n,
			}
			pendingSkipIf, pendingOnlyIf, pendingCondLine = nil, nil, 0
			script.Records = append(script.Records, rec)

		case "statement":
			rec, err := parseStatement(name, lineNum, trimmed, fields, lr)
			if err != nil {
				return nil, err
			}
			rec.SkipIf = pendingSkipIf
			rec.OnlyIf = pendingOnlyIf
			pendingSkipIf, pendingOnlyIf, pendingCondLine = nil, nil, 0
			script.Records = append(script.Records, rec)

		case "query":
			rec, err := parseQuery(name, lineNum, fields, lr)
			if err != nil {
				return nil, err
			}
			rec.SkipIf = pendingSkipIf
			rec.OnlyIf = pendingOnlyIf
			pendingSkipIf, pendingOnlyIf, pendingCondLine = nil, nil, 0
			script.Records = append(script.Records, rec)

		default:
			return nil, fmt.Errorf("%s:%d: unexpected directive %q", name, lineNum, keyword)
		}
	}

	return script, nil
}

func parseStatement(name string, lineNum int, header string, fields []string, lr *lineReader) (Record, error) {
	if len(fields) < 2 {
		return Record{}, fmt.Errorf("%s:%d: statement requires ok or error", name, lineNum)
	}
	rec := Record{
		Kind: RecordStatement,
		Line: lineNum,
	}
	switch fields[1] {
	case "ok":
		if len(fields) != 2 {
			return Record{}, fmt.Errorf("%s:%d: unexpected arguments after 'statement ok'", name, lineNum)
		}
	case "error":
		rec.ExpectError = true
		// Preserve exact regex text after "statement error"
		idx := strings.Index(header, "error")
		rest := strings.TrimSpace(header[idx+len("error"):])
		if rest != "" {
			re, err := regexp.Compile(rest)
			if err != nil {
				return Record{}, fmt.Errorf("%s:%d: invalid statement error regex %q: %w", name, lineNum, rest, err)
			}
			rec.ErrorRegex = rest
			rec.errorRe = re
		}
	default:
		return Record{}, fmt.Errorf("%s:%d: statement expects 'ok' or 'error', got %q", name, lineNum, fields[1])
	}

	var sqlLines []string
	for {
		line, ln, ok, err := lr.next()
		if err != nil {
			return Record{}, fmt.Errorf("%s:%d: read error: %w", name, ln, err)
		}
		if !ok || strings.TrimSpace(line) == "" {
			break
		}
		if strings.TrimSpace(line) == "----" {
			return Record{}, fmt.Errorf("%s:%d: statement record cannot have '----' results section", name, ln)
		}
		sqlLines = append(sqlLines, line)
	}
	if len(sqlLines) == 0 {
		return Record{}, fmt.Errorf("%s:%d: statement has empty SQL body", name, lineNum)
	}
	rec.SQL = strings.Join(sqlLines, "\n")
	return rec, nil
}

func parseQuery(name string, lineNum int, fields []string, lr *lineReader) (Record, error) {
	if len(fields) < 2 || len(fields) > 4 {
		return Record{}, fmt.Errorf("%s:%d: query expects <type-string> [<sort-mode>] [<label>]", name, lineNum)
	}
	colTypes := fields[1]
	if len(colTypes) == 0 {
		return Record{}, fmt.Errorf("%s:%d: query requires non-empty column type string", name, lineNum)
	}
	for i := 0; i < len(colTypes); i++ {
		switch colTypes[i] {
		case 'I', 'R', 'T', 'B':
		default:
			return Record{}, fmt.Errorf("%s:%d: invalid column type %q in %q (allowed: I, R, T, B)", name, lineNum, colTypes[i], colTypes)
		}
	}

	rec := Record{
		Kind:     RecordQuery,
		Line:     lineNum,
		ColTypes: colTypes,
		Sort:     SortNone,
	}

	if len(fields) >= 3 {
		switch fields[2] {
		case "nosort":
			rec.Sort = SortNone
		case "rowsort":
			rec.Sort = SortRow
		case "valuesort":
			rec.Sort = SortValue
		default:
			return Record{}, fmt.Errorf("%s:%d: invalid sort mode %q (allowed: nosort, rowsort, valuesort)", name, lineNum, fields[2])
		}
	}
	if len(fields) == 4 {
		rec.Label = fields[3]
	}

	var sqlLines []string
	foundSep := false
	for {
		line, ln, ok, err := lr.next()
		if err != nil {
			return Record{}, fmt.Errorf("%s:%d: read error: %w", name, ln, err)
		}
		if !ok || strings.TrimSpace(line) == "" {
			break
		}
		if strings.TrimSpace(line) == "----" {
			foundSep = true
			break
		}
		sqlLines = append(sqlLines, line)
	}
	if len(sqlLines) == 0 {
		return Record{}, fmt.Errorf("%s:%d: query has empty SQL body", name, lineNum)
	}
	rec.SQL = strings.Join(sqlLines, "\n")

	if !foundSep {
		return rec, nil
	}
	rec.HasResults = true

	var rawResultLines []string
	for {
		line, ln, ok, err := lr.next()
		if err != nil {
			return Record{}, fmt.Errorf("%s:%d: read error: %w", name, ln, err)
		}
		if !ok || line == "" {
			break
		}
		rawResultLines = append(rawResultLines, line)
	}

	if len(rawResultLines) == 1 {
		if m := hashLinePattern.FindStringSubmatch(strings.TrimSpace(rawResultLines[0])); m != nil {
			cnt, err := strconv.Atoi(m[1])
			if err != nil || cnt < 0 {
				return Record{}, fmt.Errorf("%s:%d: invalid hash value count %q", name, lineNum, m[1])
			}
			rec.ExpectedHashCount = cnt
			rec.ExpectedHash = lowerASCIIIfNeeded(m[2])
			return rec, nil
		}
	}

	values, err := expandExpectedLines(name, lineNum, len(colTypes), rawResultLines)
	if err != nil {
		return Record{}, err
	}
	rec.ExpectedValues = values
	return rec, nil
}

func lowerASCIIIfNeeded(s string) string {
	for i := range len(s) {
		c := s[i]
		if c >= 'A' && c <= 'Z' {
			var buf [64]byte
			out := buf[:0]
			if len(s) > len(buf) {
				out = make([]byte, 0, len(s))
			}
			out = append(out, s[:i]...)
			for j := i; j < len(s); j++ {
				ch := s[j]
				if ch >= 'A' && ch <= 'Z' {
					ch += 'a' - 'A'
				}
				out = append(out, ch)
			}
			return string(out)
		}
	}
	return s
}

// expandExpectedLines parses literal expected result lines into a flat slice of
// cell values. It supports both standard SQLite SQLLogicTest format (one value
// per line) and DuckDB/CockroachDB tab-separated row format (one row per line
// with numCols-1 tabs).
func expandExpectedLines(name string, lineNum int, numCols int, lines []string) ([]string, error) {
	if len(lines) == 0 {
		return nil, nil
	}
	if numCols > 1 {
		allTabSeparated := true
		for _, l := range lines {
			if strings.Count(l, "\t") != numCols-1 {
				allTabSeparated = false
				break
			}
		}
		if allTabSeparated {
			out := make([]string, 0, len(lines)*numCols)
			for _, l := range lines {
				parts := strings.Split(l, "\t")
				out = append(out, parts...)
			}
			return out, nil
		}
	}
	if len(lines)%numCols != 0 {
		return nil, fmt.Errorf(
			"%s:%d: expected result has %d value lines which is not divisible by %d columns",
			name, lineNum, len(lines), numCols,
		)
	}
	out := make([]string, len(lines))
	copy(out, lines)
	return out, nil
}

// lineReader reads arbitrary-length lines (avoiding bufio.Scanner's 64KB limit)
// and strips trailing \r\n or \n while tracking 1-based line numbers.
type lineReader struct {
	br   *bufio.Reader
	line int
	eof  bool
}

func newLineReader(r io.Reader) *lineReader {
	return &lineReader{br: bufio.NewReaderSize(r, 16*1024)}
}

func (l *lineReader) next() (string, int, bool, error) {
	if l.eof {
		return "", l.line, false, nil
	}
	s, err := l.br.ReadString('\n')
	if err != nil {
		if err == io.EOF {
			l.eof = true
			if len(s) == 0 {
				return "", l.line, false, nil
			}
		} else {
			return "", l.line + 1, false, err
		}
	}
	l.line++
	s = strings.TrimSuffix(s, "\n")
	s = strings.TrimSuffix(s, "\r")
	return s, l.line, true, nil
}
