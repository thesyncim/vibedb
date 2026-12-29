package driver

import (
	"context"
	sqldriver "database/sql/driver"
	"fmt"
	"slices"
	"strings"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/query"
)

const maxSQLCursors = 64

type sqlCursorCommand struct {
	name        string
	querySQL    string
	binary      bool
	insensitive bool
	noScroll    bool
	withHold    bool
}

// matchSQLDeclareLead performs a zero-alloc prefix check for DECLARE.
func matchSQLDeclareLead(src string) int {
	i := skipASCIIWhitespace(src, 0)
	if i >= len(src) {
		return 0
	}
	rem := src[i:]
	if (rem[0] == 'd' || rem[0] == 'D') &&
		len(rem) >= 7 && eqFoldASCII(rem[:7], "declare") && isWordBoundary(rem, 7) {
		return i + 7
	}
	return 0
}

func (c *conn) prepareSQLCursorStmt(_ context.Context, origSrc string) (*stmt, bool, error) {
	pos := matchSQLDeclareLead(origSrc)
	if pos == 0 {
		return nil, false, nil
	}
	cmd, err := parseSQLDeclareCursor(origSrc, pos)
	if err != nil {
		return nil, true, err
	}
	return &stmt{
		conn:      c,
		text:      strings.Clone(origSrc),
		tree:      &sqlast.Statement{Kind: sqlast.KindDeclareCursor},
		sqlCursor: cmd,
	}, true, nil
}

func parseSQLDeclareCursor(src string, pos int) (*sqlCursorCommand, error) {
	name, next, err := readSQLIdentifier(src, pos, "cursor name")
	if err != nil {
		return nil, err
	}
	cmd := &sqlCursorCommand{name: name}
	i := skipSQLWSAndComments(src, next)
	sawScroll := false
	sawNoScroll := false
	sawCursor := false
	for {
		w, after := readSQLBareWord(src, i)
		if w == "" {
			return nil, &wasmFuncError{"42601", "DECLARE requires CURSOR"}
		}
		switch {
		case eqFoldASCII(w, "binary"):
			cmd.binary = true
			i = after
		case eqFoldASCII(w, "insensitive"):
			cmd.insensitive = true
			i = after
		case eqFoldASCII(w, "asensitive"):
			i = after
		case eqFoldASCII(w, "scroll"):
			if sawNoScroll {
				return nil, &wasmFuncError{"42601", "cannot specify both SCROLL and NO SCROLL"}
			}
			sawScroll = true
			cmd.noScroll = false
			i = after
		case eqFoldASCII(w, "no"):
			w2, after2 := readSQLBareWord(src, after)
			if !eqFoldASCII(w2, "scroll") {
				return nil, &wasmFuncError{"42601", "NO must be followed by SCROLL in DECLARE CURSOR"}
			}
			if sawScroll {
				return nil, &wasmFuncError{"42601", "cannot specify both SCROLL and NO SCROLL"}
			}
			sawNoScroll = true
			cmd.noScroll = true
			i = after2
		case eqFoldASCII(w, "cursor"):
			sawCursor = true
			i = after
		default:
			return nil, &wasmFuncError{"42601", fmt.Sprintf("unexpected option %q in DECLARE CURSOR", w)}
		}
		if sawCursor {
			break
		}
	}
	w, after := readSQLBareWord(src, i)
	if eqFoldASCII(w, "with") || eqFoldASCII(w, "without") {
		isWith := eqFoldASCII(w, "with")
		w2, after2 := readSQLBareWord(src, after)
		if !eqFoldASCII(w2, "hold") {
			return nil, &wasmFuncError{"42601", "expected HOLD after WITH/WITHOUT in DECLARE CURSOR"}
		}
		cmd.withHold = isWith
		i = after2
		w, after = readSQLBareWord(src, i)
	}
	if !eqFoldASCII(w, "for") {
		return nil, &wasmFuncError{"42601", "DECLARE CURSOR requires FOR <query>"}
	}
	querySQL, err := trimTrailingSemicolon(src[after:])
	if err != nil {
		return nil, err
	}
	if querySQL == "" {
		return nil, &wasmFuncError{"42601", "DECLARE CURSOR requires a query after FOR"}
	}
	cmd.querySQL = strings.Clone(querySQL)
	return cmd, nil
}

type sqlCursorRowsAdapter struct {
	rows *rows
	err  error
}

func (a *sqlCursorRowsAdapter) Next() bool {
	if a.rows == nil || a.rows.closed {
		return false
	}
	for !a.rows.cursor.Next() {
		if a.rows.more == nil {
			return false
		}
		ok, err := a.rows.more.next(&a.rows.cursor)
		if err != nil {
			a.err = err
			a.rows.more.close()
			a.rows.more = nil
			return false
		}
		if !ok {
			a.rows.more.close()
			a.rows.more = nil
			return false
		}
	}
	return true
}

func (a *sqlCursorRowsAdapter) Cell(i int) query.Cell {
	return a.rows.cursor.Cell(i)
}

func (a *sqlCursorRowsAdapter) Close() error {
	if a.rows == nil {
		return nil
	}
	return a.rows.Close()
}

func cloneStrings(src []string) []string {
	if len(src) == 0 {
		return nil
	}
	out := make([]string, len(src))
	for i, s := range src {
		out[i] = strings.Clone(s)
	}
	return out
}

func cloneOutputSchema(src []query.OutputColumn) []query.OutputColumn {
	if len(src) == 0 {
		return nil
	}
	out := slices.Clone(src)
	for i := range out {
		out[i].Header = strings.Clone(out[i].Header)
	}
	return out
}

func (c *conn) execSQLDeclareCursor(ctx context.Context, cmd *sqlCursorCommand, args []any) (sqldriver.Result, error) {
	inTx := c.inExplicitTransaction()
	if !cmd.withHold && !inTx {
		return nil, &wasmFuncError{"25P01", "DECLARE CURSOR can only be used in transaction blocks"}
	}
	if c.portals.find(cmd.name) != nil {
		return nil, &wasmFuncError{"42P03", fmt.Sprintf("cursor %q already exists", cmd.name)}
	}
	if len(c.portals.entries) >= maxSQLCursors {
		return nil, &wasmFuncError{"54000", "too many open cursors"}
	}
	target, err := c.prepareContextMode(ctx, cmd.querySQL, false, nil)
	if err != nil {
		return nil, err
	}
	defer target.Close()
	if target.query == nil && !target.explain && !target.mutationCTE {
		return nil, &wasmFuncError{"42601", "DECLARE CURSOR query must return rows"}
	}
	var cols []string
	var schema []query.OutputColumn
	switch {
	case target.explain:
		cols = []string{"QUERY PLAN"}
		schema = []query.OutputColumn{{
			Header: "QUERY PLAN", Type: query.TypeString, Representation: query.OutputSQLText,
		}}
	case target.mutationCTE:
		cols = cloneStrings(target.mutCTECols)
		schema = cloneOutputSchema(target.mutCTESchema)
	default:
		cols = cloneStrings(target.query.Columns())
		schema = cloneOutputSchema(target.query.AppendSchema(nil))
		if target.virtualCatalog {
			target.applyVirtualCatalogOutputSchema(schema)
		}
	}
	r, err := target.queryRows(ctx, args)
	if err != nil {
		return nil, err
	}
	adapter := &sqlCursorRowsAdapter{rows: r}
	held := cmd.withHold && !inTx
	if err := c.portals.openSQLPortal(ctx, cmd.name, cmd.withHold, held, cmd.noScroll, cols, schema, adapter); err != nil {
		return nil, err
	}
	if adapter.err != nil {
		_ = (PortalCommand{Name: cmd.name, IsClose: true}).Close(&c.portals)
		return nil, adapter.err
	}
	if c.temps != nil && inTx {
		c.temps.portals = &c.portals
	}
	return sqldriver.RowsAffected(0), nil
}
