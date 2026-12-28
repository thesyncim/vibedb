package pgwire

import (
	"errors"
	"fmt"
	"strings"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/textscan"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

const (
	sqlstateCopyDataException = "22P04"
	sqlstateCopyInvalidSchema = "3F000"
)

func (cmd *copyCommand) wireFormat() byte {
	if cmd.format == copyFormatBinary {
		return byte(formatBinary)
	}
	return byte(formatText)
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
		dst = append(dst, textscan.Lower(s[i]))
	}
	return dst
}

func appendASCIIUpper(dst []byte, s string) []byte {
	for i := range len(s) {
		dst = append(dst, textscan.Upper(s[i]))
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

func appendCopyTableRef(dst []byte, schema, table string) []byte {
	if schema == "pg_temp" {
		dst = append(dst, "pg_temp."...)
	}
	return appendCopyIdentQuoted(dst, table)
}

func appendCopyColumnNames(dst []byte, cols []string) []byte {
	for i, c := range cols {
		if i > 0 {
			dst = append(dst, ", "...)
		}
		dst = appendCopyIdentQuoted(dst, c)
	}
	return dst
}

func appendCopyInsertSQL(dst []byte, schema, table string, cols []string, rows int) []byte {
	dst = append(dst, "INSERT INTO "...)
	dst = appendCopyTableRef(dst, schema, table)
	wholeDoc := len(cols) == 1 && cols[0] == "$doc"
	if !wholeDoc {
		dst = append(dst, " ("...)
		dst = appendCopyColumnNames(dst, cols)
		dst = append(dst, ')')
	}
	dst = append(dst, " VALUES "...)
	for r := range rows {
		if r > 0 {
			dst = append(dst, ", "...)
		}
		dst = append(dst, '(')
		for i := range cols {
			if i > 0 {
				dst = append(dst, ", "...)
			}
			dst = append(dst, '?')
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
		dst = appendCopyColumnNames(dst, cols)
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
