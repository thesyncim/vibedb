package pgwire

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"math/bits"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/dbjob"
	"github.com/thesyncim/vibedb/internal/pginput"
	"github.com/thesyncim/vibedb/internal/resourceguard"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/x/byteview"
)

const (
	sqlstateCopyDataException = "22P04"
	sqlstateCopyInvalidSchema = "3F000"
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
		tbl, err := parseCopyIdent(&s)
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
			tbl, err = parseCopyIdent(&s)
			if err != nil {
				return nil, err
			}
		}
		cmd.table = tbl
		s.skip()
		if s.pos < len(s.src) && s.src[s.pos] == '(' {
			s.pos++
			for {
				col, err := parseCopyIdent(&s)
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
	dirWord := s.word()
	switch {
	case strings.EqualFold(dirWord, "FROM"):
		if cmd.query != "" {
			return nil, newError(sqlstateSyntaxError, "COPY (query) only supports TO STDOUT")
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
				if err := parseCopyOption(&s, cmd, &delimiterSet, &nullSet, &escapeSet); err != nil {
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
				if err := parseCopyOption(&s, cmd, &delimiterSet, &nullSet, &escapeSet); err != nil {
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
	return cmd, nil
}

func parseCopyIdent(s *scanner) (string, error) {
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
	return strings.ToLower(w), nil
}

func parseCopyStringLit(s *scanner) (string, error) {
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

func parseCopyOption(s *scanner, cmd *copyCommand, delimiterSet, nullSet, escapeSet *bool) error {
	opt := strings.ToUpper(s.word())
	switch opt {
	case "FORMAT":
		val := strings.ToUpper(s.word())
		switch val {
		case "TEXT":
			cmd.format = copyFormatText
		case "CSV":
			cmd.format = copyFormatCSV
		case "BINARY":
			cmd.format = copyFormatBinary
		default:
			return newError(sqlstateSyntaxError, fmt.Sprintf("unrecognized COPY format %q", val))
		}
	case "CSV":
		cmd.format = copyFormatCSV
	case "BINARY":
		cmd.format = copyFormatBinary
	case "DELIMITER":
		if strings.EqualFold(s.peekWord(), "AS") {
			_ = s.word()
		}
		val, err := parseCopyStringLit(s)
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
		val, err := parseCopyStringLit(s)
		if err != nil {
			return err
		}
		cmd.nullStr = val
		*nullSet = true
	case "QUOTE":
		if strings.EqualFold(s.peekWord(), "AS") {
			_ = s.word()
		}
		val, err := parseCopyStringLit(s)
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
		val, err := parseCopyStringLit(s)
		if err != nil {
			return err
		}
		if len(val) != 1 {
			return newError(sqlstateInvalidParameterValue, "COPY escape must be a single one-byte character")
		}
		cmd.escape = val[0]
		*escapeSet = true
	case "FORCE_NULL":
		cols, err := parseCopyColumnList(s)
		if err != nil {
			return err
		}
		cmd.forceNull = append(cmd.forceNull, cols...)
	case "FORCE_NOT_NULL":
		cols, err := parseCopyColumnList(s)
		if err != nil {
			return err
		}
		cmd.forceNotNull = append(cmd.forceNotNull, cols...)
	case "FORCE":
		if strings.EqualFold(s.peekWord(), "NOT") {
			_ = s.word()
			if !strings.EqualFold(s.word(), "NULL") {
				return newError(sqlstateSyntaxError, "expected NULL after FORCE NOT in COPY")
			}
			for {
				col, err := parseCopyIdent(s)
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
		} else {
			return newError(sqlstateSyntaxError, "expected NOT NULL after FORCE in COPY")
		}
	case "HEADER":
		next := strings.ToUpper(s.peekWord())
		switch next {
		case "TRUE", "ON", "1":
			_ = s.word()
			cmd.header = true
		case "FALSE", "OFF", "0":
			_ = s.word()
			cmd.header = false
		default:
			cmd.header = true
		}
	case "ENCODING":
		_, err := parseCopyStringLit(s)
		if err != nil {
			return err
		}
	default:
		return newError(sqlstateSyntaxError, fmt.Sprintf("unrecognized COPY option %q", opt))
	}
	return nil
}

func parseCopyColumnList(s *scanner) ([]string, error) {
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
		col, err := parseCopyIdent(s)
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

func (s *session) executeCopy(cmd *copyCommand) error {
	if s.sql == nil {
		return newError(sqlstateFeatureNotSupported,
			"COPY requires a writable SQL catalog session")
	}
	if cmd.dir == copyFromStdin {
		return s.executeCopyFromStdin(cmd)
	}
	return s.executeCopyToStdout(cmd)
}

type copyColIndex struct {
	cols    []sqldriver.ColumnInfo
	byLower *bytemap.Table[uint32]
}

func appendASCIILower(dst []byte, s string) []byte {
	for i := range len(s) {
		c := s[i]
		if c >= 'A' && c <= 'Z' {
			c += 'a' - 'A'
		}
		dst = append(dst, c)
	}
	return dst
}

func newCopyColIndex(cols []sqldriver.ColumnInfo) copyColIndex {
	ci := copyColIndex{cols: cols}
	if len(cols) > 8 {
		tbl := bytemap.NewTable[uint32](len(cols))
		var buf [128]byte
		for i := range cols {
			name := strings.TrimPrefix(cols[i].Path, "/")
			tbl.Put(appendASCIILower(buf[:0], name), uint32(i))
		}
		ci.byLower = tbl
	}
	return ci
}

func (ci *copyColIndex) lookup(name string) (sqldriver.ColumnInfo, bool) {
	if ci.byLower != nil {
		var buf [128]byte
		idx, ok := ci.byLower.Get(appendASCIILower(buf[:0], name))
		if !ok {
			return sqldriver.ColumnInfo{}, false
		}
		return ci.cols[idx], true
	}
	for i := range ci.cols {
		colName := strings.TrimPrefix(ci.cols[i].Path, "/")
		if strings.EqualFold(colName, name) {
			return ci.cols[i], true
		}
	}
	return sqldriver.ColumnInfo{}, false
}

func (s *session) resolveCopyColumns(cmd *copyCommand) ([]string, copyColIndex, error) {
	ctx := s.operationContext()
	tables, err := s.sql.Tables(ctx)
	if err != nil {
		return nil, copyColIndex{}, asPGError(err)
	}
	var tableInfo *sqldriver.TableInfo
	for i := range tables {
		if strings.EqualFold(tables[i].Name, cmd.table) {
			tableInfo = &tables[i]
			break
		}
	}
	if tableInfo == nil {
		return nil, copyColIndex{}, newError(sqlstateUndefinedTable,
			fmt.Sprintf("relation %q does not exist", cmd.table))
	}
	colIdx := newCopyColIndex(tableInfo.Columns)
	if len(cmd.columns) > 0 {
		return cmd.columns, colIdx, nil
	}
	if len(tableInfo.Columns) == 0 {
		return nil, copyColIndex{}, newError(sqlstateSyntaxError,
			fmt.Sprintf("COPY on schemaless table %q requires an explicit column list", cmd.table))
	}
	cols := make([]string, 0, len(tableInfo.Columns))
	for _, c := range tableInfo.Columns {
		if c.GeneratedExpr != "" {
			continue
		}
		cols = append(cols, strings.TrimPrefix(c.Path, "/"))
	}
	return cols, colIdx, nil
}

var (
	copyTrueBytes  = []byte{'t'}
	copyFalseBytes = []byte{'f'}
)

type copyField struct {
	data   []byte
	isNull bool
}

type copyLineParser struct {
	fields  []copyField
	scratch []byte
}

type copyValueSlot struct {
	i64     int64
	f64     float64
	boolean bool
	str     string
	buf     []byte
}

const (
	defaultCopyBatchRows      = 4096
	copyBatchSavepointName    = "__vibedb_copy_batch"
	copyBatchMaxRetainedArena = 2 << 20
)

func appendCopyTableRef(dst []byte, schema, table string) []byte {
	if schema == "pg_temp" {
		dst = append(dst, "pg_temp."...)
	}
	return appendCopyIdentQuoted(dst, table)
}

func appendCopyInsertSQL(dst []byte, schema, table string, cols []string, rows int) []byte {
	dst = append(dst, "INSERT INTO "...)
	dst = appendCopyTableRef(dst, schema, table)
	wholeDoc := len(cols) == 1 && cols[0] == "$doc"
	if !wholeDoc {
		dst = append(dst, " ("...)
		for i, c := range cols {
			if i > 0 {
				dst = append(dst, ", "...)
			}
			dst = appendCopyIdentQuoted(dst, c)
		}
		dst = append(dst, ')')
	}
	dst = append(dst, " VALUES "...)
	for r := range rows {
		if r > 0 {
			dst = append(dst, ", "...)
		}
		dst = append(dst, '(')
		if wholeDoc {
			dst = append(dst, '?')
		} else {
			for i := range cols {
				if i > 0 {
					dst = append(dst, ", "...)
				}
				dst = append(dst, '?')
			}
		}
		dst = append(dst, ')')
	}
	return dst
}

func buildCopyInsertSQL(schema, table string, cols []string, rows int) string {
	var stack [256]byte
	return string(appendCopyInsertSQL(stack[:0], schema, table, cols, rows))
}

func appendCopySelectSQL(dst []byte, schema, table string, cols []string) []byte {
	dst = append(dst, "SELECT "...)
	if len(cols) == 0 {
		dst = append(dst, '*')
	} else {
		for i, c := range cols {
			if i > 0 {
				dst = append(dst, ", "...)
			}
			dst = appendCopyIdentQuoted(dst, c)
		}
	}
	dst = append(dst, " FROM "...)
	return appendCopyTableRef(dst, schema, table)
}

func copyLineError(err error, table string, lineNum int64) *pgError {
	pg := asPGError(err)
	if pg.where == "" {
		var withWhere interface{ Where() string }
		if errors.As(err, &withWhere) {
			pg.where = withWhere.Where()
		} else if lineNum > 0 {
			pg.where = fmt.Sprintf("COPY %s, line %d", table, lineNum)
		}
	}
	return pg
}

func copyColumnRetainsBytes(col sqldriver.ColumnInfo) bool {
	switch col.Types &^ sqlast.TypeNull {
	case sqlast.TypeInteger,
		sqlast.TypeNumber,
		sqlast.TypeInteger | sqlast.TypeNumber,
		sqlast.TypeBool:
		return false
	default:
		return true
	}
}

// BackendCopyColumnarConsumer is optionally implemented by a backend session
// (such as the distributed gateway) to receive COPY FROM STDIN rows decoded
// through CopyColumnarStage's SWAR columnar pipeline instead of the per-row
// text/CSV/binary parser.
type BackendCopyColumnarConsumer interface {
	BeginCopyColumnar(ctx context.Context, schema, table string, cols []string, colInfos []sqldriver.ColumnInfo, stmt1 BackendStatement) (BackendCopyColumnarWriter, bool, error)
}

// BackendCopyColumnarWriter consumes column-major COPY batches inside the
// active transaction. firstLine is the 1-based input line number of row 0 in
// the batch (accounting for optional HEADER). Close releases reusable scratch.
type BackendCopyColumnarWriter interface {
	WriteBatch(ctx context.Context, cols []CopyColumnSlab, rows int, firstLine int64) error
	Close()
}

func (s *session) executeCopyFromStdin(cmd *copyCommand) (resultErr error) {
	cols, colMap, err := s.resolveCopyColumns(cmd)
	if err != nil {
		return err
	}
	forceNull, err := resolveCopyForceFlags(cols, cmd.forceNull)
	if err != nil {
		return err
	}
	forceNotNull, err := resolveCopyForceFlags(cols, cmd.forceNotNull)
	if err != nil {
		return err
	}
	numCols := len(cols)
	colInfos := make([]sqldriver.ColumnInfo, numCols)
	colKinds := make([]copyBinaryKind, numCols)
	colRetains := make([]bool, numCols)
	for i, colName := range cols {
		colInfos[i], _ = colMap.lookup(colName)
		colKinds[i] = resolveCopyBinaryKind(colInfos[i])
		colRetains[i] = copyColumnRetainsBytes(colInfos[i])
	}
	if cmd.format == copyFormatBinary && (len(cmd.forceNull) > 0 || len(cmd.forceNotNull) > 0 || cmd.header) {
		return newError(sqlstateFeatureNotSupported,
			"COPY HEADER/FORCE_NULL/FORCE_NOT_NULL are not supported in binary format")
	}
	ctx := s.operationContext()
	// Prepare the 1-row INSERT up front to validate target table/columns and
	// permissions before entering CopyIn mode. This statement also serves 1-row
	// tails and row-by-row diagnostic replay when a multi-row batch fails.
	stmt1, err := s.sql.Prepare(ctx, buildCopyInsertSQL(cmd.schema, cmd.table, cols, 1))
	if err != nil {
		return asPGError(err)
	}
	defer stmt1.Close()

	if autocommitWrites(s.sql) && !isSessionLocalStatement(stmt1) {
		// Each row would be its own durable request, so a failure part way
		// through would leave a committed prefix. COPY is atomic or refused.
		return newError(sqlstateFeatureNotSupported,
			"COPY FROM is not supported on this endpoint: its writes are individually committed, so a failed load would leave a partial prefix")
	}
	if checker, ok := s.sql.(BackendPrivilegeChecker); ok {
		if err := checker.CheckTablePrivilege(ctx, cmd.table, sqlast.PrivInsert); err != nil {
			return asPGError(err)
		}
	}
	var handle dbjob.Handle
	var job *dbjob.Job
	var sealed bool
	if source, ok := s.sql.(interface {
		BeginImport(context.Context, string) (context.Context, dbjob.Handle, error)
	}); ok {
		ctx, handle, err = source.BeginImport(ctx, cmd.table)
		job = handle.Job()
		if err != nil {
			return asPGError(err)
		}
		defer func() { resultErr = job.Complete(ctx, resultErr) }()
	}
	rowLimit := copyRowLimit(s.sql)
	if isSessionLocalStatement(stmt1) {
		rowLimit = 0
	}

	// COPY FROM is one statement and commits atomically: outside a block it
	// runs in its own transaction, inside one it joins the block. A backend
	// that cannot begin that transaction refuses the load rather than
	// committing it row by row.
	startedTx := false
	if s.sql.State() == sqldriver.SessionIdle {
		if beginErr := s.sql.Begin(ctx, sqldriver.TxOptions{}); beginErr != nil {
			return asPGError(beginErr)
		}
		startedTx = true
	}

	// Send CopyInResponse and flush so the client begins streaming CopyData.
	wireFormat := byte(formatText)
	if cmd.format == copyFormatBinary {
		wireFormat = byte(formatBinary)
	}
	s.w.copyInResponse(wireFormat, numCols)
	if err := s.w.flush(); err != nil {
		if startedTx {
			_ = s.sql.Rollback(context.WithoutCancel(ctx))
		}
		return err
	}

	rollbackIfNeeded := func() {
		if startedTx {
			_ = s.sql.Rollback(context.WithoutCancel(ctx))
			startedTx = false
		}
	}

	chunkLimit := 0
	if startedTx && s.copyChunkRows > 0 {
		chunkLimit = s.copyChunkRows
		if rowLimit > 0 && chunkLimit > rowLimit {
			chunkLimit = rowLimit
		}
	}

	// Fast path: stream COPY TEXT/CSV/BINARY directly through CopyColumnarStage
	// into sql/driver's direct typed bulk overlay writer (including in-memory
	// and pg_temp tables) or an optional BackendCopyColumnarConsumer (such as
	// the distributed gateway), bypassing per-row text/CSV/binary parsing.
	if len(cmd.forceNull) == 0 && len(cmd.forceNotNull) == 0 {
		if startedTx && chunkLimit == 0 {
			if bulkSess, ok := s.sql.(interface {
				BeginCopyBulk(context.Context, string, []string) (*sqldriver.CopyBulkWriter, bool, error)
			}); ok {
				if specs, specsOK := copyStageSpecsForColumns(colKinds); specsOK {
					bulkName := cmd.table
					if cmd.schema == "pg_temp" {
						bulkName = "pg_temp." + cmd.table
					}
					bulkWriter, eligible, bulkErr := bulkSess.BeginCopyBulk(ctx, bulkName, cols)
					if bulkErr != nil {
						rollbackIfNeeded()
						return asPGError(bulkErr)
					}
					if eligible && bulkWriter != nil {
						return s.executeCopyFromStdinColumnar(ctx, cmd, specs, bulkWriter, nil, &startedTx, job, rowLimit, chunkLimit)
					}
				}
			}
		}
		if cmd.schema != "pg_temp" && s.sql.State() == sqldriver.SessionInTransaction {
			if consumer, ok := s.sql.(BackendCopyColumnarConsumer); ok {
				if specs, specsOK := copyStageSpecsForColumns(colKinds); specsOK {
					writer, eligible, cErr := consumer.BeginCopyColumnar(ctx, cmd.schema, cmd.table, cols, colInfos, stmt1)
					if cErr != nil {
						rollbackIfNeeded()
						return asPGError(cErr)
					}
					if eligible && writer != nil {
						return s.executeCopyFromStdinColumnar(ctx, cmd, specs, nil, writer, &startedTx, job, rowLimit, chunkLimit)
					}
				}
			}
		}
	}

	batchRows := defaultCopyBatchRows
	if maxByParams := maxParameters / numCols; maxByParams < batchRows {
		batchRows = maxByParams
	}
	if chunkLimit > 0 && chunkLimit < batchRows {
		batchRows = chunkLimit
	}
	if rowLimit > 0 && rowLimit < batchRows {
		batchRows = rowLimit
	}
	if batchRows < 1 {
		batchRows = 1
	}

	var stmtBatch BackendStatement
	defer func() {
		if stmtBatch != nil {
			_ = stmtBatch.Close()
		}
	}()

	var (
		pending    []byte
		rowCount   int64
		chunkRows  int
		lineNum    int64
		eofMarker  bool
		copyErr    error
		parser     = copyLineParser{fields: make([]copyField, 0, numCols)}
		batchSlots = make([]copyValueSlot, batchRows*numCols)
		batchArgs  = make([]any, batchRows*numCols)
		batchLines = make([]int64, batchRows)
		batchCount int
		batchArena []byte
	)
	if batchRows > 1 {
		batchArena = make([]byte, 0, min(batchRows*128, 128<<10))
	}
	var binDec copyBinaryDecoder
	if cmd.format == copyFormatBinary {
		binDec.reset(numCols)
	}

	flushBatch := func() error {
		if batchCount == 0 {
			return nil
		}
		n := batchCount
		defer func() {
			clear(batchArgs[:n*numCols])
			clear(batchSlots[:n*numCols])
			batchCount = 0
			if cap(batchArena) > copyBatchMaxRetainedArena {
				batchArena = nil
			} else {
				batchArena = batchArena[:0]
			}
		}()

		if s.takeCancel() {
			return s.queryCanceledError()
		}

		if n == 1 {
			if _, execErr := stmt1.Exec(ctx, batchArgs[:numCols]); execErr != nil {
				return copyLineError(execErr, cmd.table, batchLines[0])
			}
			rowCount++
			chunkRows++
			return nil
		}

		var execStmt BackendStatement
		var closeTemp bool
		if n == batchRows {
			if stmtBatch == nil {
				var prepErr error
				stmtBatch, prepErr = s.sql.Prepare(ctx, buildCopyInsertSQL(cmd.schema, cmd.table, cols, batchRows))
				if prepErr != nil {
					return asPGError(prepErr)
				}
			}
			execStmt = stmtBatch
		} else {
			var prepErr error
			execStmt, prepErr = s.sql.Prepare(ctx, buildCopyInsertSQL(cmd.schema, cmd.table, cols, n))
			if prepErr != nil {
				return asPGError(prepErr)
			}
			closeTemp = true
		}
		if closeTemp {
			defer execStmt.Close()
		}

		saved := false
		if s.sql.State() == sqldriver.SessionInTransaction {
			if spErr := s.sql.Savepoint(ctx, copyBatchSavepointName); spErr == nil {
				saved = true
			} else {
				// Savepoint unavailable (e.g. caller exhausted nested savepoint
				// frames or custom backend without savepoint support): fall back
				// to 1-row execution when the transaction is still healthy so
				// line diagnostics remain exact without risking partial replay.
				if s.sql.State() != sqldriver.SessionInTransaction {
					return asPGError(spErr)
				}
				for i := 0; i < n; i++ {
					if _, rowErr := stmt1.Exec(ctx, batchArgs[i*numCols:(i+1)*numCols]); rowErr != nil {
						return copyLineError(rowErr, cmd.table, batchLines[i])
					}
					rowCount++
					chunkRows++
				}
				return nil
			}
		}

		_, execErr := execStmt.Exec(ctx, batchArgs[:n*numCols])
		if execErr == nil {
			if saved {
				if relErr := s.sql.ReleaseSavepoint(ctx, copyBatchSavepointName); relErr != nil {
					return asPGError(relErr)
				}
			}
			rowCount += int64(n)
			chunkRows += n
			return nil
		}

		// Batch execution failed. Only replay row-by-row when protected by our
		// savepoint and not canceled, so we preserve both transaction atomicity
		// and exact `COPY <table>, line N` diagnostics.
		if !saved || ctx.Err() != nil {
			return asPGError(execErr)
		}
		if rbErr := s.sql.RollbackTo(ctx, copyBatchSavepointName); rbErr != nil {
			return asPGError(execErr)
		}
		var diagErr *pgError
		for i := 0; i < n; i++ {
			if _, rowErr := stmt1.Exec(ctx, batchArgs[i*numCols:(i+1)*numCols]); rowErr != nil {
				diagErr = copyLineError(rowErr, cmd.table, batchLines[i])
				break
			}
		}
		// Rewind any prefix rows staged during diagnostic replay and drop our
		// internal savepoint so an outer BEGIN block stays clean (with its own
		// savepoints intact) and enters the failed-transaction state.
		_ = s.sql.RollbackTo(ctx, copyBatchSavepointName)
		_ = s.sql.ReleaseSavepoint(ctx, copyBatchSavepointName)
		if !startedTx {
			s.sql.MarkFailed()
		}
		if diagErr != nil {
			return diagErr
		}
		return asPGError(execErr)
	}

	processLine := func(line []byte) error {
		lineNum++
		// Strip trailing \r for CRLF inputs.
		if len(line) > 0 && line[len(line)-1] == '\r' {
			line = line[:len(line)-1]
		}
		if cmd.format == copyFormatText && len(line) == 2 && line[0] == '\\' && line[1] == '.' {
			eofMarker = true
			return flushBatch()
		}
		if cmd.header && lineNum == 1 {
			return nil
		}
		if parseErr := parser.parseLine(line, cmd, forceNull, forceNotNull); parseErr != nil {
			return copyLineError(parseErr, cmd.table, lineNum)
		}
		if chunkLimit > 0 && chunkRows+batchCount >= chunkLimit {
			if flushErr := flushBatch(); flushErr != nil {
				return flushErr
			}
			if diskErr := resourceguard.CheckDiskWatermark(); diskErr != nil {
				return asPGError(diskErr)
			}
			if job != nil && !sealed {
				if err := job.Publish(ctx, uint64(rowCount)); err != nil {
					return asPGError(err)
				}
				sealed = true
			}
			if commitErr := s.sql.Commit(ctx); commitErr != nil {
				startedTx = false
				return asPGError(commitErr)
			}
			startedTx = false
			if beginErr := s.sql.Begin(ctx, sqldriver.TxOptions{}); beginErr != nil {
				return asPGError(beginErr)
			}
			startedTx = true
			chunkRows = 0
		} else if total := rowCount + int64(batchCount); total > 0 && total%64 == 0 {
			if job != nil && total%4096 == 0 {
				if e := job.Report(ctx, uint64(rowCount)); e != nil {
					return asPGError(e)
				}
			}
			if diskErr := resourceguard.CheckDiskWatermark(); diskErr != nil {
				return asPGError(diskErr)
			}
		}
		if chunkLimit == 0 && rowLimit > 0 && rowCount+int64(batchCount) >= int64(rowLimit) {
			return newError(sqlstateProgramLimitExceeded, fmt.Sprintf(
				"COPY FROM on this endpoint is atomic and carries at most %d rows in one transaction; "+
					"the load was rolled back with nothing written: split it into loads of at most %d rows or SET vibedb.copy_chunk_rows = %d",
				rowLimit, rowLimit, rowLimit))
		}
		if len(parser.fields) != numCols {
			return newError(sqlstateCopyDataException,
				fmt.Sprintf("COPY line %d: expected %d columns, got %d", lineNum, numCols, len(parser.fields))).
				withWhere(fmt.Sprintf("COPY %s, line %d", cmd.table, lineNum))
		}
		base := batchCount * numCols
		for i, f := range parser.fields {
			if f.isNull {
				batchArgs[base+i] = nil
				continue
			}
			raw := f.data
			if batchRows > 1 && colRetains[i] {
				if len(raw) == 0 {
					raw = nil
				} else {
					start := len(batchArena)
					batchArena = append(batchArena, raw...)
					raw = batchArena[start:len(batchArena):len(batchArena)]
				}
			}
			val, convErr := convertCopyFieldSlot(raw, colInfos[i], &batchSlots[base+i])
			if convErr != nil {
				// A typed input function's own SQLSTATE and message (22003
				// out of range, 22P02 syntax) stand as PostgreSQL reports
				// them, with the line in CONTEXT.
				var typed *pgError
				if errors.As(convErr, &typed) {
					return newError(typed.code, typed.message).
						withWhere(fmt.Sprintf("COPY %s, line %d, column %s: %q", cmd.table, lineNum, cols[i], raw))
				}
				return newError(sqlstateInvalidTextRepresentation,
					fmt.Sprintf("COPY line %d, column %s: %v", lineNum, cols[i], convErr)).
					withWhere(fmt.Sprintf("COPY %s, line %d", cmd.table, lineNum))
			}
			batchArgs[base+i] = val
		}
		batchLines[batchCount] = lineNum
		batchCount++
		if batchCount >= batchRows {
			return flushBatch()
		}
		return nil
	}

	processBinaryRow := func(fields []copyField) error {
		lineNum++
		if chunkLimit > 0 && chunkRows+batchCount >= chunkLimit {
			if flushErr := flushBatch(); flushErr != nil {
				return flushErr
			}
			if diskErr := resourceguard.CheckDiskWatermark(); diskErr != nil {
				return asPGError(diskErr)
			}
			if job != nil && !sealed {
				if err := job.Publish(ctx, uint64(rowCount)); err != nil {
					return asPGError(err)
				}
				sealed = true
			}
			if commitErr := s.sql.Commit(ctx); commitErr != nil {
				startedTx = false
				return asPGError(commitErr)
			}
			startedTx = false
			if beginErr := s.sql.Begin(ctx, sqldriver.TxOptions{}); beginErr != nil {
				return asPGError(beginErr)
			}
			startedTx = true
			chunkRows = 0
		} else if total := rowCount + int64(batchCount); total > 0 && total%256 == 0 {
			if job != nil && total%4096 == 0 {
				if e := job.Report(ctx, uint64(rowCount)); e != nil {
					return asPGError(e)
				}
			}
			if diskErr := resourceguard.CheckDiskWatermark(); diskErr != nil {
				return asPGError(diskErr)
			}
		}
		if chunkLimit == 0 && rowLimit > 0 && rowCount+int64(batchCount) >= int64(rowLimit) {
			return newError(sqlstateProgramLimitExceeded, fmt.Sprintf(
				"COPY FROM on this endpoint is atomic and carries at most %d rows in one transaction; "+
					"the load was rolled back with nothing written: split it into loads of at most %d rows or SET vibedb.copy_chunk_rows = %d",
				rowLimit, rowLimit, rowLimit))
		}
		base := batchCount * numCols
		for i, f := range fields {
			if f.isNull {
				batchArgs[base+i] = nil
				continue
			}
			val, convErr := convertCopyBinaryFieldSlot(f.data, colKinds[i], &batchSlots[base+i], &batchArena)
			if convErr != nil {
				return copyLineError(convErr, cmd.table, lineNum)
			}
			batchArgs[base+i] = val
		}
		batchLines[batchCount] = lineNum
		batchCount++
		if batchCount >= batchRows {
			return flushBatch()
		}
		return nil
	}

	for {
		tag, body, readErr := s.nextMessage(maxMessageBody, s.server.opts.MessageReadTimeout, waitCopyData)
		if readErr != nil {
			rollbackIfNeeded()
			return readErr
		}
		switch tag {
		case msgCopyData:
			if copyErr != nil || eofMarker {
				continue
			}
			if cmd.format == copyFormatBinary {
				if err := binDec.feed(body, numCols, processBinaryRow); err != nil {
					copyErr = copyLineError(err, cmd.table, lineNum)
				}
				if binDec.eofTrailer {
					eofMarker = true
				}
				continue
			}
			var buf []byte
			usingPending := len(pending) > 0
			if usingPending {
				pending = append(pending, body...)
				buf = pending
			} else {
				buf = body
			}
			consumed := 0
			for consumed < len(buf) {
				var nl int
				if cmd.format == copyFormatCSV {
					nl = scanCSVRecord(buf[consumed:], cmd.delimiter, cmd.quote, cmd.escape)
				} else {
					nl = bytes.IndexByte(buf[consumed:], '\n')
				}
				if nl < 0 {
					break
				}
				line := buf[consumed : consumed+nl]
				consumed += nl + 1
				if err := processLine(line); err != nil {
					copyErr = err
					break
				}
				if eofMarker {
					consumed = len(buf)
					break
				}
			}
			if copyErr != nil || eofMarker {
				pending = pending[:0]
			} else if usingPending {
				if consumed == len(pending) {
					pending = pending[:0]
				} else if consumed > 0 {
					rem := copy(pending, pending[consumed:])
					pending = pending[:rem]
				}
			} else if consumed < len(body) {
				pending = append(pending[:0], body[consumed:]...)
			}
		case msgCopyDone:
			if cmd.format == copyFormatBinary {
				if copyErr == nil {
					if err := binDec.finish(); err != nil {
						copyErr = copyLineError(err, cmd.table, lineNum)
					}
				}
			} else if copyErr == nil && !eofMarker && len(pending) > 0 {
				copyErr = processLine(pending)
			}
			if copyErr == nil {
				copyErr = flushBatch()
			}
			if copyErr == nil && job != nil {
				if e := job.Publish(ctx, uint64(rowCount)); e != nil {
					copyErr = asPGError(e)
				}
			}
			if copyErr != nil {
				rollbackIfNeeded()
				return copyErr
			}
			if startedTx {
				if commitErr := s.sql.Commit(ctx); commitErr != nil {
					return asPGError(commitErr)
				}
				startedTx = false
			}
			s.w.commandCompleteCopy(rowCount)
			return nil
		case msgCopyFail:
			rollbackIfNeeded()
			msg := string(bytes.TrimRight(body, "\x00"))
			if msg == "" {
				msg = "COPY from stdin failed"
			}
			return newError(sqlstateQueryCanceled, msg)
		case msgFlush, msgSync:
			// Ignore Flush/Sync while draining CopyIn until CopyDone/CopyFail.
			continue
		default:
			rollbackIfNeeded()
			return newError(sqlstateProtocolViolation,
				fmt.Sprintf("unexpected message %q during COPY FROM STDIN", tag))
		}
	}
}

func copyStageSpecsForColumns(kinds []copyBinaryKind) ([]CopyStageColumnSpec, bool) {
	specs := make([]CopyStageColumnSpec, len(kinds))
	for i, k := range kinds {
		switch k {
		case copyBinInt2:
			specs[i] = CopyStageColInt64(16)
		case copyBinInt4:
			specs[i] = CopyStageColInt64(32)
		case copyBinInt8:
			specs[i] = CopyStageColInt64(64)
		case copyBinFloat4:
			specs[i] = CopyStageColFloat32()
		case copyBinFloat8:
			specs[i] = CopyStageColFloat64()
		case copyBinFloatAny:
			specs[i] = CopyStageColFloatAny()
		case copyBinBool:
			specs[i] = CopyStageColBool()
		case copyBinText:
			specs[i] = CopyStageColText()
		case copyBinBytea:
			specs[i] = CopyStageColBytea()
		case copyBinUUID:
			specs[i] = CopyStageColUUID()
		case copyBinDate:
			specs[i] = CopyStageColDate()
		case copyBinTimestamp:
			specs[i] = CopyStageColTimestamp()
		case copyBinTimestamptz:
			specs[i] = CopyStageColTimestamptz()
		default:
			return nil, false
		}
	}
	return specs, true
}

type pooledCopyColumnar struct {
	stage    *CopyColumnarStage
	bulkCols []sqldriver.CopyColumnBatch
}

var copyColumnarPool sync.Pool

func acquireCopyColumnarStage(specs []CopyStageColumnSpec, opts CopyStageOptions) (*pooledCopyColumnar, error) {
	if opts.BatchRows <= 0 {
		opts.BatchRows = CopyStageBatchRows
	}
	if opts.Format != CopyStageBinary {
		if opts.Delimiter == 0 {
			if opts.Format == CopyStageCSV {
				opts.Delimiter = ','
			} else {
				opts.Delimiter = '\t'
			}
		}
		if opts.Format == CopyStageCSV {
			if opts.Quote == 0 {
				opts.Quote = '"'
			}
			if opts.Escape == 0 {
				opts.Escape = opts.Quote
			}
		}
		if !opts.NullSet {
			if opts.Format == CopyStageText {
				opts.NullStr = `\N`
			} else {
				opts.NullStr = ""
			}
		}
	}
	if opts.BatchRows <= CopyStageBatchRows {
		if pooled, ok := copyColumnarPool.Get().(*pooledCopyColumnar); ok && pooled != nil && pooled.stage != nil {
			st := pooled.stage
			if st.batchRows == opts.BatchRows && len(st.specs) == len(specs) {
				match := true
				for i := range specs {
					if st.specs[i] != specs[i] {
						match = false
						break
					}
				}
				if match && !(opts.Format == CopyStageBinary && opts.Header) {
					st.opts = opts
					st.Reset()
					return pooled, nil
				}
			}
		}
	}
	st, err := NewCopyColumnarStage(specs, opts)
	if err != nil {
		return nil, err
	}
	return &pooledCopyColumnar{
		stage:    st,
		bulkCols: make([]sqldriver.CopyColumnBatch, len(specs)),
	}, nil
}

func releaseCopyColumnarStage(pooled *pooledCopyColumnar) {
	if pooled == nil || pooled.stage == nil {
		return
	}
	st := pooled.stage
	if st.batchRows > CopyStageBatchRows || cap(st.pending) > 256<<10 || cap(st.fieldScratch) > 64<<10 {
		return
	}
	for i := range st.slabs {
		if cap(st.slabs[i].Data) > 1<<20 {
			return
		}
	}
	clear(pooled.bulkCols)
	st.Reset()
	copyColumnarPool.Put(pooled)
}

func (s *session) executeCopyFromStdinColumnar(
	ctx context.Context,
	cmd *copyCommand,
	specs []CopyStageColumnSpec,
	bulkWriter *sqldriver.CopyBulkWriter,
	consumerWriter BackendCopyColumnarWriter,
	startedTx *bool,
	job *dbjob.Job,
	rowLimit int,
	chunkLimit int,
) error {
	if bulkWriter != nil {
		defer bulkWriter.Close()
	}
	if consumerWriter != nil {
		defer consumerWriter.Close()
	}
	rollbackIfNeeded := func() {
		if *startedTx {
			_ = s.sql.Rollback(context.WithoutCancel(ctx))
			*startedTx = false
		}
	}
	markFailedIfNeeded := func() {
		if !*startedTx && s.sql.State() == sqldriver.SessionInTransaction {
			s.sql.MarkFailed()
		}
	}
	stageFmt := CopyStageText
	switch cmd.format {
	case copyFormatCSV:
		stageFmt = CopyStageCSV
	case copyFormatBinary:
		stageFmt = CopyStageBinary
	}
	batchRows := CopyStageBatchRows
	if consumerWriter != nil && len(specs) > 0 {
		if maxByParams := maxParameters / len(specs); maxByParams < batchRows {
			batchRows = maxByParams
		}
	}
	if chunkLimit > 0 && chunkLimit < batchRows {
		batchRows = chunkLimit
	}
	if rowLimit > 0 && rowLimit < batchRows {
		batchRows = rowLimit
	}
	if batchRows < 1 {
		batchRows = 1
	}
	pooled, err := acquireCopyColumnarStage(specs, CopyStageOptions{
		Format:    stageFmt,
		Delimiter: cmd.delimiter,
		Quote:     cmd.quote,
		Escape:    cmd.escape,
		NullStr:   cmd.nullStr,
		NullSet:   true,
		Header:    cmd.header,
		BatchRows: batchRows,
	})
	if err != nil {
		rollbackIfNeeded()
		return asPGError(err)
	}
	defer releaseCopyColumnarStage(pooled)
	stage := pooled.stage
	bulkCols := pooled.bulkCols
	var (
		rowCount      int64
		chunkRows     int
		sealed        bool
		lastJobReport = time.Now()
	)
	onBatch := func(cols []CopyColumnSlab, rows int) error {
		if s.takeCancel() {
			return s.queryCanceledError()
		}
		if err := ctx.Err(); err != nil {
			return asPGError(err)
		}
		if chunkLimit == 0 && rowLimit > 0 && rowCount+int64(rows) > int64(rowLimit) {
			return newError(sqlstateProgramLimitExceeded, fmt.Sprintf(
				"COPY FROM on this endpoint is atomic and carries at most %d rows in one transaction; "+
					"the load was rolled back with nothing written: split it into loads of at most %d rows or SET vibedb.copy_chunk_rows = %d",
				rowLimit, rowLimit, rowLimit))
		}
		if diskErr := resourceguard.CheckDiskWatermark(); diskErr != nil {
			return asPGError(diskErr)
		}
		if job != nil && rowCount > 0 && time.Since(lastJobReport) >= 250*time.Millisecond {
			if e := job.Report(ctx, uint64(rowCount)); e != nil {
				return asPGError(e)
			}
			lastJobReport = time.Now()
		}
		if consumerWriter != nil {
			firstLine := stage.lineNum - int64(rows) + 1
			if firstLine < 1 {
				firstLine = 1
			}
			if err := consumerWriter.WriteBatch(ctx, cols, rows, firstLine); err != nil {
				markFailedIfNeeded()
				return copyLineError(err, cmd.table, stage.lineNum)
			}
			rowCount += int64(rows)
			chunkRows += rows
			if chunkLimit > 0 && chunkRows >= chunkLimit {
				if diskErr := resourceguard.CheckDiskWatermark(); diskErr != nil {
					return asPGError(diskErr)
				}
				if job != nil && !sealed {
					if e := job.Publish(ctx, uint64(rowCount)); e != nil {
						return asPGError(e)
					}
					sealed = true
				}
				if commitErr := s.sql.Commit(ctx); commitErr != nil {
					*startedTx = false
					return asPGError(commitErr)
				}
				*startedTx = false
				if beginErr := s.sql.Begin(ctx, sqldriver.TxOptions{}); beginErr != nil {
					return asPGError(beginErr)
				}
				*startedTx = true
				chunkRows = 0
			}
			return nil
		}
		for i := range cols {
			c := &cols[i]
			bulkCols[i] = sqldriver.CopyColumnBatch{
				Kind:      sqldriver.CopyColumnKind(c.Kind),
				Ints:      c.Ints,
				Floats:    c.Floats,
				Bools:     c.Bools,
				Data:      c.Data,
				Offsets:   c.Offsets,
				Nulls:     c.Nulls,
				NullCount: c.NullCount,
			}
		}
		if err := bulkWriter.WriteBatch(bulkCols, rows); err != nil {
			return copyLineError(err, cmd.table, stage.lineNum)
		}
		rowCount += int64(rows)
		return nil
	}

	var copyErr error
	for {
		tag, body, readErr := s.nextMessage(maxMessageBody, s.server.opts.MessageReadTimeout, waitCopyData)
		if readErr != nil {
			rollbackIfNeeded()
			return readErr
		}
		switch tag {
		case msgCopyData:
			if copyErr != nil || stage.eofSeen {
				continue
			}
			if feedErr := stage.Feed(body, onBatch); feedErr != nil {
				copyErr = copyLineError(feedErr, cmd.table, stage.lineNum)
			}
		case msgCopyDone:
			if copyErr == nil {
				if finErr := stage.Finish(onBatch); finErr != nil {
					copyErr = copyLineError(finErr, cmd.table, stage.lineNum)
				}
			}
			if copyErr == nil && job != nil && !sealed {
				if e := job.Publish(ctx, uint64(rowCount)); e != nil {
					copyErr = asPGError(e)
				}
			}
			if copyErr != nil {
				rollbackIfNeeded()
				markFailedIfNeeded()
				return copyErr
			}
			if *startedTx {
				if commitErr := s.sql.Commit(ctx); commitErr != nil {
					*startedTx = false
					return asPGError(commitErr)
				}
				*startedTx = false
			}
			s.w.commandCompleteCopy(rowCount)
			return nil
		case msgCopyFail:
			rollbackIfNeeded()
			msg := string(bytes.TrimRight(body, "\x00"))
			if msg == "" {
				msg = "COPY from stdin failed"
			}
			return newError(sqlstateQueryCanceled, msg)
		case msgFlush, msgSync:
			continue
		default:
			rollbackIfNeeded()
			return newError(sqlstateProtocolViolation,
				fmt.Sprintf("unexpected message %q during COPY FROM STDIN", tag))
		}
	}
}

func (s *session) executeCopyToStdout(cmd *copyCommand) error {
	ctx := s.operationContext()
	if cmd.table != "" {
		if checker, ok := s.sql.(BackendPrivilegeChecker); ok {
			if err := checker.CheckTablePrivilege(ctx, cmd.table, sqlast.PrivSelect); err != nil {
				return asPGError(err)
			}
		}
		if handled, err := s.executeCopyToStdoutDirect(cmd); handled || err != nil {
			return err
		}
	}
	var selectSQL string
	if cmd.query != "" {
		selectSQL = cmd.query
	} else {
		var sqlBuf [256]byte
		selectSQL = string(appendCopySelectSQL(sqlBuf[:0], cmd.schema, cmd.table, cmd.columns))
	}

	stmt, err := s.sql.Prepare(ctx, selectSQL)
	if err != nil {
		return asPGError(err)
	}
	defer stmt.Close()

	var rows BackendRows
	if err := stmt.QueryInto(ctx, nil, &rows); err != nil {
		return asPGError(err)
	}
	defer rows.Close()

	colNames := stmt.Columns()
	var stackKinds [32]copyBinaryKind
	var colKinds []copyBinaryKind
	if len(colNames) <= len(stackKinds) {
		colKinds = stackKinds[:len(colNames)]
	} else {
		colKinds = make([]copyBinaryKind, len(colNames))
	}
	srcTable := cmd.table
	srcSchema := cmd.schema
	if srcTable == "" && cmd.query != "" {
		if sel, pErr := sqlast.Parse(cmd.query); pErr == nil && len(sel.From) == 1 && sel.From[0].Kind == sqlast.RelationTable {
			srcTable = sel.From[0].Name
		}
	}
	if srcTable != "" {
		tmpCmd := &copyCommand{schema: srcSchema, table: srcTable}
		if _, colMap, rErr := s.resolveCopyColumns(tmpCmd); rErr == nil {
			for i, name := range colNames {
				if info, ok := colMap.lookup(name); ok {
					colKinds[i] = resolveCopyBinaryKind(info)
				}
			}
		}
	}
	wireFormat := byte(formatText)
	if cmd.format == copyFormatBinary {
		wireFormat = byte(formatBinary)
	}
	s.w.copyOutResponse(wireFormat, len(colNames))

	exp := acquireCopyExportBuffer()
	defer releaseCopyExportBuffer(exp)
	buf := beginCopyDataFrame(exp.frame)
	cellScratch := exp.cell
	safe := computeCopyExportSafeOptions(cmd)

	if cmd.format == copyFormatBinary {
		buf = appendCopyBinaryHeader(buf)
	} else if cmd.header {
		buf = appendCopyHeaderRow(buf, colNames, cmd)
		if len(buf) >= copyExportFrameBytes+5 {
			var fErr error
			buf, fErr = flushCopyDataFrame(s.w, buf)
			if fErr != nil {
				exp.frame, exp.cell = buf, cellScratch
				return fErr
			}
			buf = beginCopyDataFrame(buf)
		}
	}

	var count int64
	if cmd.format == copyFormatBinary {
		var fcBuf [2]byte
		binary.BigEndian.PutUint16(fcBuf[:], uint16(len(colNames)))
		for rows.Next() {
			if count&255 == 0 {
				if s.w.err != nil {
					exp.frame, exp.cell = buf, cellScratch
					return s.w.err
				}
				if s.takeCancel() {
					exp.frame, exp.cell = buf, cellScratch
					return s.queryCanceledError()
				}
			}
			buf = append(buf, fcBuf[:]...)
			for i := range colNames {
				var encErr error
				buf, cellScratch, encErr = appendCopyBinaryCellFast(buf, cellScratch, rows.Cell(i), colKinds[i])
				if encErr != nil {
					exp.frame, exp.cell = buf, cellScratch
					return encErr
				}
			}
			count++
			if len(buf) >= copyExportFrameBytes+5 {
				var fErr error
				buf, fErr = flushCopyDataFrame(s.w, buf)
				if fErr != nil {
					exp.frame, exp.cell = buf, cellScratch
					return fErr
				}
				buf = beginCopyDataFrame(buf)
			}
		}
		buf = appendCopyBinaryTrailer(buf)
	} else {
		delim := cmd.delimiter
		for rows.Next() {
			if count&255 == 0 {
				if s.w.err != nil {
					exp.frame, exp.cell = buf, cellScratch
					return s.w.err
				}
				if s.takeCancel() {
					exp.frame, exp.cell = buf, cellScratch
					return s.queryCanceledError()
				}
			}
			for i := range colNames {
				if i > 0 {
					buf = append(buf, delim)
				}
				buf, cellScratch = appendCopyCellExportFast(buf, cellScratch, rows.Cell(i), colKinds[i], cmd, safe)
			}
			buf = append(buf, '\n')
			count++
			if len(buf) >= copyExportFrameBytes+5 {
				var fErr error
				buf, fErr = flushCopyDataFrame(s.w, buf)
				if fErr != nil {
					exp.frame, exp.cell = buf, cellScratch
					return fErr
				}
				buf = beginCopyDataFrame(buf)
			}
		}
	}
	if err := rows.Close(); err != nil {
		exp.frame, exp.cell = buf, cellScratch
		_ = s.takeCancel()
		return s.backendError(err, selectSQL)
	}
	if s.takeCancel() {
		exp.frame, exp.cell = buf, cellScratch
		return s.queryCanceledError()
	}
	var fErr error
	buf, fErr = flushCopyDataFrame(s.w, buf)
	exp.frame, exp.cell = buf, cellScratch
	if fErr != nil {
		return fErr
	}
	s.w.copyDone()
	s.w.commandCompleteCopy(count)
	return nil
}

func appendCopyIdentQuoted(dst []byte, name string) []byte {
	dst = append(dst, '"')
	if strings.IndexByte(name, '"') < 0 {
		dst = append(dst, name...)
		return append(dst, '"')
	}
	for i := range len(name) {
		c := name[i]
		dst = append(dst, c)
		if c == '"' {
			dst = append(dst, '"')
		}
	}
	return append(dst, '"')
}

const (
	swarLo = uint64(0x0101010101010101)
	swarHi = uint64(0x8080808080808080)
)

func swarHasByte(w uint64, b byte) uint64 {
	x := w ^ (uint64(b) * swarLo)
	return (x - swarLo) & ^x & swarHi
}

func swarHasLess(w uint64, n byte) uint64 {
	return (w - uint64(n)*swarLo) & ^w & swarHi
}

func isCopyTextSpecial(c, delimiter byte) bool {
	return c == '\\' || c == delimiter || (c >= '\b' && c <= '\r')
}

// findCopyTextSpecial returns the index of the first byte in src requiring
// PostgreSQL COPY TEXT escaping, or -1 if src can be copied verbatim.
func findCopyTextSpecial(src []byte, delimiter byte) int {
	n := len(src)
	i := 0
	for n-i >= 8 {
		w := binary.LittleEndian.Uint64(src[i : i+8])
		mask := swarHasLess(w, 0x0e) | swarHasByte(w, '\\') | swarHasByte(w, delimiter)
		if mask != 0 {
			for j := i; j < i+8; j++ {
				if isCopyTextSpecial(src[j], delimiter) {
					return j
				}
			}
		}
		i += 8
	}
	for ; i < n; i++ {
		if isCopyTextSpecial(src[i], delimiter) {
			return i
		}
	}
	return -1
}

// findCopyCSVSpecial returns the index of the first byte in src requiring
// CSV quoting, or -1 if src can be emitted unquoted verbatim.
func findCopyCSVSpecial(src []byte, delimiter, quote, escape byte) int {
	n := len(src)
	i := 0
	for n-i >= 8 {
		w := binary.LittleEndian.Uint64(src[i : i+8])
		mask := swarHasByte(w, delimiter) | swarHasByte(w, quote) | swarHasByte(w, '\n') | swarHasByte(w, '\r')
		if escape != quote {
			mask |= swarHasByte(w, escape)
		}
		if mask != 0 {
			return i + bits.TrailingZeros64(mask)/8
		}
		i += 8
	}
	for ; i < n; i++ {
		c := src[i]
		if c == delimiter || c == quote || c == '\n' || c == '\r' || (escape != quote && c == escape) {
			return i
		}
	}
	return -1
}

// scanCSVRecord returns the index of the first unquoted '\n' in buf,
// or -1 if buf does not yet contain a complete CSV record.
func scanCSVRecord(buf []byte, delim, quote, escape byte) int {
	n := len(buf)
	inQuote := false
	atFieldStart := true
	i := 0
	for i < n {
		if inQuote {
			for n-i >= 8 {
				w := binary.LittleEndian.Uint64(buf[i : i+8])
				mask := swarHasByte(w, quote) | swarHasByte(w, escape)
				if mask != 0 {
					i += bits.TrailingZeros64(mask) / 8
					break
				}
				i += 8
			}
			if i >= n {
				break
			}
			c := buf[i]
			if c == escape {
				if escape == quote {
					if i+1 < n {
						if buf[i+1] == quote {
							i += 2
							continue
						}
						inQuote = false
						i++
						continue
					}
					// Quote at end of chunk: wait for next chunk or CopyDone.
					return -1
				}
				if i+1 < n {
					i += 2
					continue
				}
				return -1
			}
			if c == quote {
				inQuote = false
			}
			i++
			continue
		}
		if !atFieldStart {
			for n-i >= 8 {
				w := binary.LittleEndian.Uint64(buf[i : i+8])
				mask := swarHasByte(w, delim) | swarHasByte(w, '\n')
				if mask != 0 {
					i += bits.TrailingZeros64(mask) / 8
					break
				}
				i += 8
			}
			if i >= n {
				break
			}
		}
		c := buf[i]
		if atFieldStart && c == quote {
			inQuote = true
			atFieldStart = false
			i++
			continue
		}
		if c == '\n' {
			return i
		}
		atFieldStart = (c == delim)
		i++
	}
	return -1
}

func (p *copyLineParser) parseLine(line []byte, cmd *copyCommand, forceNull, forceNotNull []bool) error {
	p.fields = p.fields[:0]
	p.scratch = p.scratch[:0]
	if cmd.format == copyFormatCSV {
		return p.parseCSVLine(line, cmd, forceNull, forceNotNull)
	}
	return p.parseTextLine(line, cmd)
}

func (p *copyLineParser) parseTextLine(line []byte, cmd *copyCommand) error {
	delim := cmd.delimiter
	nullStr := cmd.nullStr
	// Single-pass SWAR scan handles clean lines (no backslash) with zero pre-pass.
	n := len(line)
	start := 0
	hasBackslash := false
	i := 0
	for i < n {
		for n-i >= 8 {
			w := binary.LittleEndian.Uint64(line[i : i+8])
			mask := swarHasByte(w, delim) | swarHasByte(w, '\\')
			if mask != 0 {
				i += bits.TrailingZeros64(mask) / 8
				break
			}
			i += 8
		}
		if i >= n {
			break
		}
		c := line[i]
		if c == '\\' {
			if i+1 >= n {
				return newError(sqlstateCopyDataException, "invalid TEXT line: trailing backslash at end of line")
			}
			hasBackslash = true
			i += 2
			continue
		}
		if c == delim {
			part := line[start:i]
			if len(part) == len(nullStr) && string(part) == nullStr {
				p.fields = append(p.fields, copyField{isNull: true})
			} else if hasBackslash {
				p.fields = append(p.fields, copyField{data: p.unescapeText(part)})
			} else {
				p.fields = append(p.fields, copyField{data: part})
			}
			start = i + 1
			hasBackslash = false
		}
		i++
	}
	part := line[start:]
	if len(part) == len(nullStr) && string(part) == nullStr {
		p.fields = append(p.fields, copyField{isNull: true})
	} else if hasBackslash {
		p.fields = append(p.fields, copyField{data: p.unescapeText(part)})
	} else {
		p.fields = append(p.fields, copyField{data: part})
	}
	return nil
}

func (p *copyLineParser) parseCSVLine(line []byte, cmd *copyCommand, forceNull, forceNotNull []bool) error {
	n := len(line)
	delim := cmd.delimiter
	quote := cmd.quote
	escape := cmd.escape
	nullStr := cmd.nullStr
	if n == 0 {
		// An empty CSV line represents a single empty unquoted field (e.g. NULL in a 1-column table).
		isNull := len(nullStr) == 0
		if forceNotNull != nil && len(forceNotNull) > 0 && forceNotNull[0] {
			isNull = false
		}
		p.fields = append(p.fields, copyField{isNull: isNull})
		return nil
	}
	i := 0
	for {
		colIdx := len(p.fields)
		var data []byte
		quoted := false

		if i < n && line[i] == quote {
			quoted = true
			i++ // skip opening quote
			start := i
			needScratch := false
			closed := false
			for i < n {
				for n-i >= 8 {
					w := binary.LittleEndian.Uint64(line[i : i+8])
					mask := swarHasByte(w, quote)
					if escape != quote {
						mask |= swarHasByte(w, escape)
					}
					if mask != 0 {
						i += bits.TrailingZeros64(mask) / 8
						break
					}
					i += 8
				}
				if i >= n {
					break
				}
				c := line[i]
				if c == escape {
					if escape == quote {
						if i+1 < n && line[i+1] == quote {
							needScratch = true
							break
						}
						// Closing quote
						data = line[start:i]
						i++
						closed = true
						break
					}
					needScratch = true
					break
				}
				if c == quote {
					data = line[start:i]
					i++
					closed = true
					break
				}
				i++
			}
			if needScratch {
				sStart := len(p.scratch)
				p.scratch = append(p.scratch, line[start:i]...)
				for i < n {
					c := line[i]
					if c == escape {
						if escape == quote {
							if i+1 < n && line[i+1] == quote {
								p.scratch = append(p.scratch, quote)
								i += 2
								continue
							}
							i++
							closed = true
							break
						}
						if i+1 >= n {
							return newError(sqlstateCopyDataException, "invalid CSV line: unterminated escape sequence")
						}
						p.scratch = append(p.scratch, line[i+1])
						i += 2
						continue
					}
					if c == quote {
						i++
						closed = true
						break
					}
					p.scratch = append(p.scratch, c)
					i++
				}
				data = p.scratch[sStart:len(p.scratch):len(p.scratch)]
			}
			if !closed {
				return newError(sqlstateCopyDataException, "invalid CSV line: unterminated quoted field")
			}
			if i < n && line[i] != delim {
				return newError(sqlstateCopyDataException, "invalid CSV line: unexpected character after closing quote")
			}
		} else {
			start := i
			for n-i >= 8 {
				w := binary.LittleEndian.Uint64(line[i : i+8])
				mask := swarHasByte(w, delim) | swarHasByte(w, quote)
				if mask != 0 {
					i += bits.TrailingZeros64(mask) / 8
					break
				}
				i += 8
			}
			for i < n && line[i] != delim {
				if line[i] == quote {
					return newError(sqlstateCopyDataException, "invalid CSV line: unescaped quote in unquoted field")
				}
				i++
			}
			data = line[start:i]
		}

		var isNull bool
		if forceNotNull != nil && colIdx < len(forceNotNull) && forceNotNull[colIdx] {
			isNull = false
		} else if forceNull != nil && colIdx < len(forceNull) && forceNull[colIdx] {
			isNull = len(data) == len(nullStr) && string(data) == nullStr
		} else {
			isNull = !quoted && len(data) == len(nullStr) && string(data) == nullStr
		}
		p.fields = append(p.fields, copyField{data: data, isNull: isNull})

		if i >= n {
			return nil
		}
		// line[i] == delim
		i++
		if i == n {
			// Trailing delimiter produces one final empty unquoted field.
			colIdx = len(p.fields)
			var tailNull bool
			if forceNotNull != nil && colIdx < len(forceNotNull) && forceNotNull[colIdx] {
				tailNull = false
			} else {
				tailNull = len(nullStr) == 0
			}
			p.fields = append(p.fields, copyField{isNull: tailNull})
			return nil
		}
	}
}

func (p *copyLineParser) unescapeText(b []byte) []byte {
	first := bytes.IndexByte(b, '\\')
	if first < 0 {
		return b
	}
	start := len(p.scratch)
	p.scratch = append(p.scratch, b[:first]...)
	for i := first; i < len(b); i++ {
		if b[i] == '\\' && i+1 < len(b) {
			i++
			c := b[i]
			switch c {
			case 'b':
				p.scratch = append(p.scratch, '\b')
			case 'f':
				p.scratch = append(p.scratch, '\f')
			case 'n':
				p.scratch = append(p.scratch, '\n')
			case 'r':
				p.scratch = append(p.scratch, '\r')
			case 't':
				p.scratch = append(p.scratch, '\t')
			case 'v':
				p.scratch = append(p.scratch, '\v')
			case '\\':
				p.scratch = append(p.scratch, '\\')
			case '0', '1', '2', '3', '4', '5', '6', '7':
				val := c - '0'
				for k := 0; k < 2 && i+1 < len(b); k++ {
					next := b[i+1]
					if next < '0' || next > '7' {
						break
					}
					val = (val << 3) | (next - '0')
					i++
				}
				p.scratch = append(p.scratch, val)
			case 'x':
				if i+1 < len(b) {
					if d1, ok := copyHexDigit(b[i+1]); ok {
						i++
						val := d1
						if i+1 < len(b) {
							if d2, ok := copyHexDigit(b[i+1]); ok {
								i++
								val = (val << 4) | d2
							}
						}
						p.scratch = append(p.scratch, val)
						continue
					}
				}
				p.scratch = append(p.scratch, 'x')
			default:
				p.scratch = append(p.scratch, c)
			}
			continue
		}
		p.scratch = append(p.scratch, b[i])
	}
	return p.scratch[start:len(p.scratch):len(p.scratch)]
}

func copyHexDigit(b byte) (byte, bool) {
	switch {
	case b >= '0' && b <= '9':
		return b - '0', true
	case b >= 'a' && b <= 'f':
		return b - 'a' + 10, true
	case b >= 'A' && b <= 'F':
		return b - 'A' + 10, true
	default:
		return 0, false
	}
}

func parseCopyBool(raw []byte) (bool, bool) {
	switch len(raw) {
	case 1:
		switch raw[0] | 0x20 {
		case 't', 'y':
			return true, true
		case 'f', 'n':
			return false, true
		}
		if raw[0] == '1' {
			return true, true
		}
		if raw[0] == '0' {
			return false, true
		}
	case 2:
		c0, c1 := raw[0]|0x20, raw[1]|0x20
		if c0 == 'o' && c1 == 'n' {
			return true, true
		}
		if c0 == 'n' && c1 == 'o' {
			return false, true
		}
	case 3:
		c0, c1, c2 := raw[0]|0x20, raw[1]|0x20, raw[2]|0x20
		if c0 == 'y' && c1 == 'e' && c2 == 's' {
			return true, true
		}
		if c0 == 'o' && c1 == 'f' && c2 == 'f' {
			return false, true
		}
	case 4:
		if raw[0]|0x20 == 't' && raw[1]|0x20 == 'r' && raw[2]|0x20 == 'u' && raw[3]|0x20 == 'e' {
			return true, true
		}
	case 5:
		if raw[0]|0x20 == 'f' && raw[1]|0x20 == 'a' && raw[2]|0x20 == 'l' && raw[3]|0x20 == 's' && raw[4]|0x20 == 'e' {
			return false, true
		}
	}
	return false, false
}

func isCopyIntBytes(raw []byte) bool {
	if len(raw) == 0 {
		return false
	}
	i := 0
	if raw[0] == '-' || raw[0] == '+' {
		i = 1
		if i == len(raw) {
			return false
		}
	}
	for ; i < len(raw); i++ {
		if raw[i] < '0' || raw[i] > '9' {
			return false
		}
	}
	return true
}

func convertCopyFieldSlot(raw []byte, col sqldriver.ColumnInfo, slot *copyValueSlot) (any, error) {
	t := col.Types &^ sqlast.TypeNull
	switch t {
	case sqlast.TypeInteger:
		// int2in/int4in/int8in for the declared width; an undeclared
		// width is int8.
		bits, name := 64, "bigint"
		switch sqldriver.ColumnSQLType(col) {
		case sqlast.SQLTypeInt2:
			bits, name = 16, "smallint"
		case sqlast.SQLTypeInt4:
			bits, name = 32, "integer"
		}
		if v, okFast := parseCopyInt64Fast(raw); okFast {
			switch bits {
			case 64:
				slot.i64 = v
				return &slot.i64, nil
			case 32:
				if v >= math.MinInt32 && v <= math.MaxInt32 {
					slot.i64 = v
					return &slot.i64, nil
				}
			case 16:
				if v >= math.MinInt16 && v <= math.MaxInt16 {
					slot.i64 = v
					return &slot.i64, nil
				}
			}
		}
		v, err := pginput.Integer(byteview.String(raw), bits, nil)
		switch err {
		case nil:
		case pginput.ErrIntegerRange:
			return nil, newError(sqlstateNumericValueOutOfRange,
				fmt.Sprintf("value %q is out of range for type %s", raw, name))
		default:
			return nil, newError(sqlstateInvalidTextRepresentation,
				fmt.Sprintf("invalid input syntax for type %s: %q", name, raw))
		}
		slot.i64 = v
		return &slot.i64, nil
	case sqlast.TypeNumber, sqlast.TypeInteger | sqlast.TypeNumber:
		s := byteview.String(raw)
		if isCopyIntBytes(raw) {
			if v, err := strconv.ParseInt(s, 10, 64); err == nil {
				slot.i64 = v
				return &slot.i64, nil
			}
		}
		v, err := strconv.ParseFloat(s, 64)
		if err != nil || math.IsNaN(v) || math.IsInf(v, 0) {
			return nil, fmt.Errorf("invalid input syntax for type numeric: %q", raw)
		}
		slot.f64 = v
		return &slot.f64, nil
	case sqlast.TypeBool:
		b, ok := parseCopyBool(raw)
		if !ok {
			return nil, fmt.Errorf("invalid input syntax for type boolean: %q", raw)
		}
		slot.boolean = b
		return &slot.boolean, nil
	case sqlast.TypeObject:
		trimmed := (vibejson.RawValue{Src: raw}).TrimSpace()
		if len(trimmed.Src) == 0 || trimmed.Src[0] != '{' || vibejson.Validate(trimmed.Src) != nil {
			return nil, fmt.Errorf("invalid input syntax for type json object")
		}
		return trimmed, nil
	case sqlast.TypeArray:
		trimmed := (vibejson.RawValue{Src: raw}).TrimSpace()
		if len(trimmed.Src) >= 2 && trimmed.Src[0] == '{' && trimmed.Src[len(trimmed.Src)-1] == '}' {
			converted, ok := appendCopyPGArrayToJSON(slot.buf[:0], trimmed.Src)
			if !ok {
				return nil, fmt.Errorf("invalid input syntax for type array")
			}
			slot.buf = converted
			return vibejson.RawValue{Src: slot.buf}, nil
		}
		if len(trimmed.Src) == 0 || trimmed.Src[0] != '[' || vibejson.Validate(trimmed.Src) != nil {
			return nil, fmt.Errorf("invalid input syntax for type json array")
		}
		return trimmed, nil
	case sqlast.TypeObject | sqlast.TypeArray:
		trimmed := (vibejson.RawValue{Src: raw}).TrimSpace()
		if len(trimmed.Src) == 0 || (trimmed.Src[0] != '{' && trimmed.Src[0] != '[') || vibejson.Validate(trimmed.Src) != nil {
			return nil, fmt.Errorf("invalid input syntax for type json")
		}
		return trimmed, nil
	case sqlast.TypeAny &^ sqlast.TypeNull:
		trimmed := (vibejson.RawValue{Src: raw}).TrimSpace()
		if len(trimmed.Src) > 0 && (trimmed.Src[0] == '{' || trimmed.Src[0] == '[') && vibejson.Valid(trimmed.Src) {
			return trimmed, nil
		}
		slot.str = byteview.String(raw)
		return &slot.str, nil
	default:
		slot.str = byteview.String(raw)
		return &slot.str, nil
	}
}

// appendCopyPGArrayToJSON converts a PostgreSQL text array literal (`{}`,
// `{a,b}`, `{"direito civil","art. 1.º, \"caput\""}`, `{NULL,a}`) into a
// canonical JSON array appended into dst with zero allocations once dst is warm.
func appendCopyPGArrayToJSON(dst, src []byte) ([]byte, bool) {
	if len(src) < 2 || src[0] != '{' || src[len(src)-1] != '}' {
		return dst, false
	}
	start := len(dst)
	dst = append(dst, '[')
	inner := src[1 : len(src)-1]
	allSpace := true
	for _, b := range inner {
		if b != ' ' && b != '\t' && b != '\r' && b != '\n' {
			allSpace = false
			break
		}
	}
	if allSpace {
		return append(dst, ']'), true
	}
	first := true
	for i := 0; i < len(inner); {
		if !first {
			dst = append(dst, ',')
		}
		first = false
		for i < len(inner) && (inner[i] == ' ' || inner[i] == '\t' || inner[i] == '\r' || inner[i] == '\n') {
			i++
		}
		if i >= len(inner) {
			return dst[:start], false
		}
		if inner[i] == '{' {
			depth := 0
			inQuote := false
			subStart := i
			for i < len(inner) {
				c := inner[i]
				if inQuote {
					if c == '\\' && i+1 < len(inner) {
						i += 2
						continue
					}
					if c == '"' {
						inQuote = false
					}
					i++
					continue
				}
				if c == '"' {
					inQuote = true
				} else if c == '{' {
					depth++
				} else if c == '}' {
					depth--
					if depth == 0 {
						i++
						break
					}
				}
				i++
			}
			if depth != 0 {
				return dst[:start], false
			}
			var ok bool
			dst, ok = appendCopyPGArrayToJSON(dst, inner[subStart:i])
			if !ok {
				return dst[:start], false
			}
			for i < len(inner) && (inner[i] == ' ' || inner[i] == '\t' || inner[i] == '\r' || inner[i] == '\n') {
				i++
			}
			if i < len(inner) {
				if inner[i] != ',' {
					return dst[:start], false
				}
				i++
				if i == len(inner) {
					return dst[:start], false
				}
			}
			continue
		}
		if inner[i] == '"' {
			i++
			dst = append(dst, '"')
			closed := false
			for i < len(inner) {
				c := inner[i]
				if c == '\\' && i+1 < len(inner) {
					i++
					dst = appendCopyJSONEscapedByte(dst, inner[i])
					i++
					continue
				}
				if c == '"' {
					if i+1 < len(inner) && inner[i+1] == '"' {
						dst = appendCopyJSONEscapedByte(dst, '"')
						i += 2
						continue
					}
					i++
					closed = true
					break
				}
				dst = appendCopyJSONEscapedByte(dst, c)
				i++
			}
			if !closed {
				return dst[:start], false
			}
			dst = append(dst, '"')
			for i < len(inner) && (inner[i] == ' ' || inner[i] == '\t' || inner[i] == '\r' || inner[i] == '\n') {
				i++
			}
			if i < len(inner) {
				if inner[i] != ',' {
					return dst[:start], false
				}
				i++
				if i == len(inner) {
					return dst[:start], false
				}
			}
			continue
		}
		elemStart := i
		for i < len(inner) && inner[i] != ',' {
			if inner[i] == '\\' && i+1 < len(inner) {
				i += 2
				continue
			}
			i++
		}
		rawElem := inner[elemStart:i]
		for len(rawElem) > 0 && (rawElem[0] == ' ' || rawElem[0] == '\t' || rawElem[0] == '\r' || rawElem[0] == '\n') {
			rawElem = rawElem[1:]
		}
		for len(rawElem) > 0 && (rawElem[len(rawElem)-1] == ' ' || rawElem[len(rawElem)-1] == '\t' || rawElem[len(rawElem)-1] == '\r' || rawElem[len(rawElem)-1] == '\n') {
			rawElem = rawElem[:len(rawElem)-1]
		}
		if i < len(inner) && inner[i] == ',' {
			i++
			if i == len(inner) {
				return dst[:start], false
			}
		}
		if len(rawElem) == 0 {
			return dst[:start], false
		}
		if len(rawElem) == 4 &&
			(rawElem[0]|0x20) == 'n' && (rawElem[1]|0x20) == 'u' &&
			(rawElem[2]|0x20) == 'l' && (rawElem[3]|0x20) == 'l' {
			dst = append(dst, "null"...)
			continue
		}
		dst = append(dst, '"')
		for j := 0; j < len(rawElem); j++ {
			if rawElem[j] == '\\' && j+1 < len(rawElem) {
				j++
			}
			dst = appendCopyJSONEscapedByte(dst, rawElem[j])
		}
		dst = append(dst, '"')
	}
	return append(dst, ']'), true
}

func appendCopyJSONEscapedByte(dst []byte, c byte) []byte {
	switch c {
	case '"':
		return append(dst, '\\', '"')
	case '\\':
		return append(dst, '\\', '\\')
	case '\b':
		return append(dst, '\\', 'b')
	case '\f':
		return append(dst, '\\', 'f')
	case '\n':
		return append(dst, '\\', 'n')
	case '\r':
		return append(dst, '\\', 'r')
	case '\t':
		return append(dst, '\\', 't')
	default:
		if c < 0x20 {
			const hexDigits = "0123456789abcdef"
			return append(dst, '\\', 'u', '0', '0', hexDigits[c>>4], hexDigits[c&0x0f])
		}
		return append(dst, c)
	}
}

func appendCopyHeaderRow(dst []byte, colNames []string, cmd *copyCommand) []byte {
	for i, name := range colNames {
		if i > 0 {
			dst = append(dst, cmd.delimiter)
		}
		raw := byteview.Bytes(name)
		if cmd.format == copyFormatCSV {
			dst = appendCopyCSVField(dst, raw, cmd.delimiter, cmd.quote, cmd.escape, cmd.nullStr, false)
		} else {
			dst = appendCopyTextField(dst, raw, cmd.delimiter)
		}
	}
	return append(dst, '\n')
}

func appendCopyCell(dst, cellScratch []byte, cell query.Cell, cmd *copyCommand) ([]byte, []byte) {
	return appendCopyCellTyped(dst, cellScratch, cell, copyBinText, cmd)
}

func appendCopyCellTyped(dst, cellScratch []byte, cell query.Cell, kind copyBinaryKind, cmd *copyCommand) ([]byte, []byte) {
	if cell.IsNull() {
		return append(dst, cmd.nullStr...), cellScratch
	}
	var val []byte
	switch cell.Type() {
	case query.TypeString:
		val, _ = cell.TextBytes()
		if kind == copyBinTimestamp || kind == copyBinTimestamptz {
			if formatted, ok := appendTimestampText(cellScratch[:0], val, kind == copyBinTimestamptz); ok {
				cellScratch = formatted
				val = cellScratch
			}
		}
	case query.TypeBool:
		if b, _ := cell.Bool(); b {
			val = copyTrueBytes
		} else {
			val = copyFalseBytes
		}
	case query.TypeNumber:
		if iv, ok := cell.Int64(); ok {
			cellScratch = strconv.AppendInt(cellScratch[:0], iv, 10)
			val = cellScratch
		} else if raw := cell.Payload(); raw != nil {
			val = raw
		} else {
			cellScratch = cell.AppendJSON(cellScratch[:0])
			val = cellScratch
		}
	default:
		if raw := cell.Payload(); raw != nil {
			val = raw
		} else {
			cellScratch = cell.AppendJSON(cellScratch[:0])
			val = cellScratch
		}
	}
	if cmd.format == copyFormatCSV {
		return appendCopyCSVField(dst, val, cmd.delimiter, cmd.quote, cmd.escape, cmd.nullStr, true), cellScratch
	}
	return appendCopyTextField(dst, val, cmd.delimiter), cellScratch
}

func appendCopyTextField(dst, src []byte, delimiter byte) []byte {
	first := findCopyTextSpecial(src, delimiter)
	if first < 0 {
		return append(dst, src...)
	}
	dst = append(dst, src[:first]...)
	start := first
	for i := first; i < len(src); i++ {
		c := src[i]
		var esc byte
		switch c {
		case '\\':
			esc = '\\'
		case '\b':
			esc = 'b'
		case '\f':
			esc = 'f'
		case '\n':
			esc = 'n'
		case '\r':
			esc = 'r'
		case '\t':
			esc = 't'
		case '\v':
			esc = 'v'
		default:
			if c == delimiter {
				esc = delimiter
			} else {
				continue
			}
		}
		dst = append(dst, src[start:i]...)
		dst = append(dst, '\\', esc)
		start = i + 1
	}
	return append(dst, src[start:]...)
}

func appendCopyCSVField(dst, src []byte, delimiter, quote, escape byte, nullStr string, checkNull bool) []byte {
	needsQuote := checkNull && len(src) == len(nullStr) && string(src) == nullStr
	if !needsQuote && findCopyCSVSpecial(src, delimiter, quote, escape) < 0 {
		return append(dst, src...)
	}
	dst = append(dst, quote)
	start := 0
	for i := 0; i < len(src); i++ {
		c := src[i]
		if c == quote || c == escape {
			dst = append(dst, src[start:i]...)
			dst = append(dst, escape, c)
			start = i + 1
		}
	}
	dst = append(dst, src[start:]...)
	return append(dst, quote)
}
