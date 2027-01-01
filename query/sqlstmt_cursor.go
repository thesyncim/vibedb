package query

import (
	"fmt"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/x/byteview"
)

// A Cursor walks the rows of an executed [Statement] that survive the clauses
// the plan could not carry: the HAVING filter, and the OFFSET and LIMIT the
// plan could not push down. Its zero value is an exhausted cursor.
//
// It is a value, not a handle: it holds no storage of its own and allocates
// nothing, so a driver can keep one inline in its rows object.
type Cursor struct {
	st  *Statement
	res *Result
	// row is the next result row to consider, cur the one Cell reads, skip the
	// surviving rows OFFSET still has to discard, and left the rows still
	// allowed under a cursor-applied LIMIT, or -1 when the plan applied the
	// limit itself. fast caches that the cursor is unfiltered, zero-offset,
	// and has no cursor-applied limit; Next still checks c.res.RowCount live
	// so invalidating/resetting c.res stops stale cursors immediately.
	row  int
	cur  int
	skip int
	left int
	fast bool
}

// NewTextCursor creates a one-row text cursor for protocol metadata such as a
// compile-time EXPLAIN result. The returned cursor owns its small result and
// follows the same value lifetime as every other Cursor; Close is represented
// by dropping the value.
func NewTextCursor(header, text string) Cursor {
	raw, _ := vibejson.Marshal(&text)
	statement := &Statement{outputs: 1}
	result := &Result{
		Columns: []ResultColumn{{
			Header: header,
			Cells:  []Cell{{kind: TypeString, text: text, raw: raw}},
		}},
		RowCount: 1,
	}
	return statement.cursor(result)
}

// Next advances to the next surviving row, reporting false at the end.
func (c *Cursor) Next() bool {
	if c.fast && c.row < c.res.RowCount {
		c.cur = c.row
		c.row++
		return true
	}
	return c.nextSlow()
}

func (c *Cursor) nextSlow() bool {
	c.fast = false
	if c.res == nil || c.left == 0 {
		c.cur = -1
		return false
	}
	if (c.st == nil || !c.st.having.active) && c.skip == 0 && c.left < 0 && c.row < c.res.RowCount {
		c.fast = true
		c.cur = c.row
		c.row++
		return true
	}
	next, _ := c.NextWithCancel(nil)
	return next
}

// NextWithCancel advances like [Cursor.Next], but observes cancel while it
// walks underlying rows rejected by HAVING or OFFSET. Callers that perform a
// second, atomic operation from a query cursor use this form so cancellation
// latency is bounded even when the query yields no visible rows. A nil flag is
// the same allocation-free path as Next.
func (c *Cursor) NextWithCancel(cancel *CancelFlag) (bool, error) {
	if c.res == nil || c.left == 0 {
		c.cur = -1
		return false, nil
	}
	if err := cancel.err(); err != nil {
		return false, err
	}
	// Without HAVING each physical row survives. Skip the entire offset
	// in one bounded step, even for an offset larger than the result.
	if c.st == nil || !c.st.having.active {
		if c.skip > 0 {
			n := min(c.skip, c.res.RowCount-c.row)
			c.row += n
			c.skip -= n
		}
		if c.row >= c.res.RowCount {
			c.cur = -1
			return false, nil
		}
		c.cur = c.row
		c.row++
		if c.left > 0 {
			c.left--
		}
		return true, nil
	}
	for c.row < c.res.RowCount {
		row := c.row
		c.row++
		if err := cancel.checkpoint(row); err != nil {
			return false, err
		}
		if !c.st.having.keep(c.res, row) {
			continue
		}
		if c.skip > 0 {
			c.skip--
			continue
		}
		c.cur = row
		if c.left > 0 {
			c.left--
		}
		return true, nil
	}
	c.cur = -1
	return false, nil
}

// Cell returns the value of output column col in the current row. Calling it
// before the first Next, or after Next reported false, returns a null cell.
func (c *Cursor) Cell(col int) Cell {
	if c.cur < 0 || c.res == nil || uint(col) >= uint(len(c.res.Columns)) {
		return nullCell()
	}
	if c.st != nil && col >= c.st.outputs {
		return nullCell()
	}
	return c.res.Columns[col].Cells[c.cur]
}

// Row returns the underlying result-row index of the current row, or -1.
func (c *Cursor) Row() int { return c.cur }

// spec renders p in whichever namespace lowering is currently building for: the
// query's, where a joined path is qualified by its alias, or a join clause's
// own, where it is not.
func (s *Statement) spec(p *sqlast.PathExpr) string { return s.render(p, s.joinFilter) }

// localSpec renders p relative to its own table, unqualified. It is the
// spelling a join clause's ON key and its own filter take, both of which are
// compiled against the joined table alone.
func (s *Statement) localSpec(p *sqlast.PathExpr) string { return s.render(p, true) }

// render produces the engine's path spelling for p, memoizing the result.
//
// The memo is a linear scan rather than a map because a statement names a
// handful of paths and each is looked up once per clause that reads it: a map
// would cost one allocation to build and a hash per lookup to save a pointer
// comparison that the first word already decides.
func (s *Statement) drivingSource() int {
	if s.swapLegacyJoin {
		return 1
	}
	return 0
}

func (s *Statement) render(p *sqlast.PathExpr, local bool) string {
	if p == nil {
		return ""
	}
	if s.relationJoin() != nil || s.hasRelationBinding() && p.Source == 0 {
		return s.renderDerived(p, local)
	}
	qualified := !local && p.Source != s.drivingSource()
	if len(p.Segments) == 0 && !qualified {
		return ""
	}
	for i := range s.specs {
		if s.specs[i].path == p && s.specs[i].local == local {
			return s.specs[i].text
		}
	}
	start := len(s.specBuf)
	if qualified {
		// The engine resolves a qualified path by splitting at the first dot
		// and matching the head against a declared alias, so the alias goes in
		// front of whatever AppendSpec renders — including a JSON Pointer,
		// which the engine never treats as qualified on its own and which
		// therefore has to be told which document it is rooted at.
		s.specBuf = append(s.specBuf, s.tree.From[p.Source].Alias...)
		s.specBuf = append(s.specBuf, '.')
	}
	s.specBuf = p.AppendSpec(s.specBuf)
	if !qualified {
		s.specBuf = s.unshadow(start)
	}
	// The three-index slice is what makes the view immune to specBuf growing:
	// a later append writes at or past the view's end, never inside it, and a
	// reallocation leaves the view pointing at the old array, which is still
	// exactly the bytes it described.
	text := byteview.String(s.specBuf[start:len(s.specBuf):len(s.specBuf)])
	s.specs = append(s.specs, pathSpec{path: p, local: local, text: text})
	return text
}

// unshadow re-renders a driving-table path as a JSON Pointer when its
// leading segment happens to spell a declared join alias.
//
// SQL and the engine agree that an alias wins over a field of the same name,
// and that agreement is exactly the problem here: "u.o.total" says
// unambiguously that o is a field of the driving table, but it renders as
// "o.total", which the engine reads as the joined table's total. Both
// readings are right for what they are looking at, so the fix is to hand the
// engine a spelling that cannot be qualified. A JSON Pointer is that spelling.
//
// The conversion needs no escaping. AppendSpec only produced a dotted form
// because no segment held a '.', a '/', a '~', an index, or an empty key —
// which is precisely the set of things a pointer token would have had to
// escape — so replacing the separators is the whole of it.
func (s *Statement) unshadow(start int) []byte {
	spec := s.specBuf[start:]
	if len(spec) == 0 || spec[0] == '/' {
		return s.specBuf
	}
	dot := -1
	for i := range spec {
		if spec[i] == '.' {
			dot = i
			break
		}
	}
	// A path with no dot cannot be read as qualified, so it cannot collide.
	if dot <= 0 {
		return s.specBuf
	}
	head := byteview.String(spec[:dot])
	shadowed := false
	driving := s.drivingSource()
	for i := 0; i < len(s.tree.From); i++ {
		if i == driving {
			continue
		}
		if s.tree.From[i].Alias == head {
			shadowed = true
			break
		}
	}
	if !shadowed {
		return s.specBuf
	}
	// Shift the rendered path one byte right to make room for the leading
	// separator. The slice is re-derived after the growth, because appending
	// may have moved the backing array out from under the view taken above.
	buf := append(s.specBuf, 0)
	copy(buf[start+1:], buf[start:len(buf)-1])
	buf[start] = '/'
	for i := start + 1; i < len(buf); i++ {
		if buf[i] == '.' {
			buf[i] = '/'
		}
	}
	return buf
}

// maxSelectOutputColumns mirrors PostgreSQL's MaxTupleAttributeNumber (1664)
// so nested duplicate-wildcard queries (SELECT *, *, * FROM (...)) fail fast
// instead of expanding exponentially during prepare.
const maxSelectOutputColumns = 1664

// describe computes the output schema and the parts of the statement that do
// not depend on a binding. It runs once, at prepare.
func (s *Statement) describe() error {
	if s.window() != nil {
		return nil
	}
	s.outputs = 0
	capacity := len(s.tree.Columns)
	if s.hasRelationBinding() {
		for source := range s.tree.From {
			capacity += len(s.relationBindingForSource(source).names)
		}
	}
	if capacity > maxSelectOutputColumns {
		capacity = maxSelectOutputColumns
	}
	s.names = reserve(s.names[:0], capacity)
	for i := range s.tree.Columns {
		column := &s.tree.Columns[i]
		if column.Scalar != nil {
			if s.outputs+1 > maxSelectOutputColumns {
				return fmt.Errorf("query: target list can have at most %d entries", maxSelectOutputColumns)
			}
			s.names = append(s.names, s.columnName(column))
			s.outputs++
			continue
		}
		if s.hasRelationBinding() && column.Agg == sqlast.AggNone &&
			column.Path != nil && len(column.Path.Segments) == 0 {
			relation := s.relationBindingForSource(column.Path.Source)
			if column.Alias != "" {
				return fmt.Errorf(
					"query: relation wildcard expands to %d columns and cannot have the single alias %q",
					len(relation.names), column.Alias,
				)
			}
			if s.outputs+len(relation.names) > maxSelectOutputColumns {
				return fmt.Errorf("query: target list can have at most %d entries", maxSelectOutputColumns)
			}
			s.names = append(s.names, relation.names...)
			s.outputs += len(relation.names)
			continue
		}
		if s.outputs+1 > maxSelectOutputColumns {
			return fmt.Errorf("query: target list can have at most %d entries", maxSelectOutputColumns)
		}
		s.names = append(s.names, s.columnName(column))
		s.outputs++
	}
	return nil
}

// columnName answers the output header for one result column.
func (s *Statement) columnName(col *sqlast.ResultColumn) string {
	if col.Alias != "" {
		return col.Alias
	}
	if col.Scalar != nil {
		if col.Scalar.Kind == sqlast.ScalarAggregate {
			// PostgreSQL names a bare aggregate call after its function.
			return aggName(col.Scalar.Agg)
		}
		return "?column?"
	}
	spec := s.spec(col.Path)
	if s.relationJoin() != nil && col.Path != nil {
		spec = s.relationJoinDisplaySpec(col.Path)
	} else if s.hasRelationBinding() && col.Path != nil {
		spec = s.derivedDisplaySpec(col.Path)
	}
	if col.Agg == sqlast.AggNone {
		if spec == "" {
			// The whole document, which '*' and 'alias.*' parse to. The engine
			// spells that path as the empty string, which is not a name a
			// result schema can use, so the SQL spelling stands in.
			return "*"
		}
		return spec
	}
	if col.Agg == sqlast.AggCount && col.Path == nil {
		return "count(*)"
	}
	return s.header(aggName(col.Agg), spec)
}

func (s *Statement) relationJoinDisplaySpec(path *sqlast.PathExpr) string {
	if path == nil {
		return ""
	}
	start := len(s.specBuf)
	qualified := path.MergedUsing == 0 && path.Source > 0 && path.Source < len(s.tree.From)
	if qualified {
		s.specBuf = append(s.specBuf, s.tree.From[path.Source].Alias...)
		s.specBuf = append(s.specBuf, '.')
	}
	specStart := len(s.specBuf)
	s.specBuf = path.AppendSpec(s.specBuf)
	if qualified && len(s.specBuf) == specStart {
		s.specBuf = append(s.specBuf, '*')
	}
	return byteview.String(s.specBuf[start:len(s.specBuf):len(s.specBuf)])
}

// header renders "name(spec)" into the statement's own spec buffer, matching
// the engine's header spelling without concatenating two strings onto the heap.
func (s *Statement) header(name, spec string) string {
	start := len(s.specBuf)
	s.specBuf = append(s.specBuf, name...)
	s.specBuf = append(s.specBuf, '(')
	s.specBuf = append(s.specBuf, spec...)
	s.specBuf = append(s.specBuf, ')')
	return byteview.String(s.specBuf[start:len(s.specBuf):len(s.specBuf)])
}

// aggName answers the engine's lowercase header spelling for an aggregate.
func aggName(a sqlast.AggKind) string {
	switch a {
	case sqlast.AggCount:
		return "count"
	case sqlast.AggSum:
		return "sum"
	case sqlast.AggAvg:
		return "avg"
	case sqlast.AggMin:
		return "min"
	case sqlast.AggMax:
		return "max"
	case sqlast.AggStringAgg:
		return "string_agg"
	case sqlast.AggArrayAgg:
		return "array_agg"
	case sqlast.AggJsonAgg:
		return "json_agg"
	case sqlast.AggBoolAnd:
		return "bool_and"
	case sqlast.AggBoolOr:
		return "bool_or"
	}
	return ""
}
