package sql

import (
	"slices"
	"strconv"
	"strings"

	"github.com/thesyncim/vibemem/memlife"
)

// UnprintableError reports a syntax tree that [AppendSelect] has no SQL text
// for. The printer refuses such a tree instead of printing a near equivalent.
type UnprintableError struct{ Reason string }

func (e *UnprintableError) Error() string { return "cannot print this query as SQL: " + e.Reason }

var printerPool = memlife.NewPool(nil, (*printer).resetForPool)

func (p *printer) resetForPool() bool {
	// Nested queries pop their CTEs before returning. Clear the full backing
	// store, including the names and query pointers above the current length.
	*p = printer{ctes: memlife.ResetSlice(p.ctes[:cap(p.ctes)], maxClauseItems)}
	return true
}

// AppendSelect appends SQL text for stmt to dst. Parsing the text yields the
// same tree, positions aside: the same nodes, operand order, placeholder
// numbering, names and lowered forms. A tree without such text is an
// [UnprintableError].
func AppendSelect(dst []byte, stmt *SelectStmt) ([]byte, error) {
	p := printerPool.Get()
	p.dst = dst
	p.query(stmt, nil, nil)
	if p.err == nil && p.params != stmt.Params {
		p.fail("placeholders are not in source order")
	}
	out, err := p.dst, p.err
	printerPool.Put(p)
	if err != nil {
		return dst, err
	}
	return out, nil
}

type printer struct {
	dst      []byte
	err      error
	params   int
	base     int
	ctes     []printedCTE
	scope    *printScope
	scopes   [8]printScope
	scopeTop int
}

type printedCTE struct {
	name  string
	query *SelectStmt
}

// printScope is one SELECT whose range variables names resolve against. outer
// is the scope a correlated name reaches next; spec records such names. bare is
// set where a column needs no range variable: a statement over one table has no
// other owner for it, outside the clauses that read output names.
type printScope struct {
	stmt  *SelectStmt
	bare  bool
	outer *printScope
	spec  *CorrelationSpec
}

func (p *printer) fail(reason string) {
	if p.err == nil {
		p.err = &UnprintableError{Reason: reason}
	}
}

// word appends one token run, separated from the previous one so that adjacent
// tokens never merge.
func (p *printer) word(s string) {
	if n := len(p.dst); n != 0 && p.dst[n-1] != '(' && p.dst[n-1] != ' ' {
		p.dst = append(p.dst, ' ')
	}
	p.dst = append(p.dst, s...)
}

func (p *printer) raw(s string) { p.dst = append(p.dst, s...) }

func (p *printer) wordInt(n int64) {
	if l := len(p.dst); l != 0 && p.dst[l-1] != '(' && p.dst[l-1] != ' ' {
		p.dst = append(p.dst, ' ')
	}
	p.dst = strconv.AppendInt(p.dst, n, 10)
}

func (p *printer) rawInt(n int64) {
	p.dst = strconv.AppendInt(p.dst, n, 10)
}

func (p *printer) quoted(quote byte, s string) {
	p.dst = append(p.dst, quote)
	for {
		i := strings.IndexByte(s, quote)
		if i < 0 {
			break
		}
		p.dst = append(append(p.dst, s[:i+1]...), quote)
		s = s[i+1:]
	}
	p.dst = append(append(p.dst, s...), quote)
}

func (p *printer) rawIdent(name string) {
	if name == "" || strings.IndexByte(name, 0) >= 0 {
		p.fail("a name that no identifier can spell")
	}
	p.quoted('"', name)
}

func (p *printer) ident(name string) {
	p.word("")
	p.rawIdent(name)
}

func (p *printer) str(s string) {
	p.word("")
	p.quoted('\'', s)
}

// list appends n comma-separated items.
func (p *printer) list(n int, item func(i int)) {
	for i := range n {
		if i > 0 {
			p.raw(",")
		}
		item(i)
	}
}

func (p *printer) paren(fn func()) {
	p.word("(")
	fn()
	p.raw(")")
}

func (p *printer) names(names []string) {
	p.paren(func() { p.list(len(names), func(i int) { p.ident(names[i]) }) })
}

// --- queries --------------------------------------------------------------

// query prints a statement or a subquery body. Its placeholders restart at
// zero, offset by the number printed before it.
func (p *printer) pushScope(s *SelectStmt, outer *printScope, spec *CorrelationSpec) (saved *printScope, savedBase, savedTop int) {
	saved, savedBase, savedTop = p.scope, p.base, p.scopeTop
	if p.scopeTop < len(p.scopes) {
		sc := &p.scopes[p.scopeTop]
		*sc = printScope{stmt: s, outer: outer, spec: spec}
		p.scope = sc
		p.scopeTop++
	} else {
		p.scope = &printScope{stmt: s, outer: outer, spec: spec}
	}
	if s.ParamBase != p.params-p.base {
		p.fail("placeholders are not in source order")
	}
	p.base = p.params
	return saved, savedBase, savedTop
}

func (p *printer) popScope(saved *printScope, savedBase, savedTop int) {
	if p.scopeTop > savedTop {
		p.scopes[savedTop] = printScope{}
	}
	p.scope, p.base, p.scopeTop = saved, savedBase, savedTop
}

func (p *printer) query(s *SelectStmt, outer *printScope, spec *CorrelationSpec) {
	if s == nil {
		p.fail("a query without a body")
		return
	}
	savedCTEs := len(p.ctes)
	saved, savedBase, savedTop := p.pushScope(s, outer, spec)
	if s.Set != nil {
		p.setExpr(s.Set.Root, s.Set.Tail)
	} else {
		p.selectBody(s)
	}
	p.popScope(saved, savedBase, savedTop)
	p.ctes = p.ctes[:savedCTEs]
}

func (p *printer) with(w *WithClause) {
	if w == nil {
		return
	}
	p.word("WITH")
	if w.Recursive {
		p.word("RECURSIVE")
	}
	p.list(len(w.CTEs), func(i int) {
		cte := &w.CTEs[i]
		p.ident(cte.Name)
		if len(cte.Columns) != 0 {
			p.names(cte.Columns)
		}
		p.word("AS")
		switch cte.Materialization {
		case CTEMaterialized:
			p.word("MATERIALIZED")
		case CTENotMaterialized:
			p.word("NOT MATERIALIZED")
		}
		p.word("(")
		outside := len(p.ctes)
		if cte.Recursive.Anchor != nil {
			// The recursive term reads the rows its anchor started.
			p.ctes = append(p.ctes, printedCTE{cte.Name, cte.Recursive.Anchor})
		}
		if cte.MutationSQL != "" {
			p.raw(cte.MutationSQL)
		} else {
			// A CTE body sees the ranges around the WITH, not the ones beside it.
			p.query(cte.Query, p.scope.outer, p.scope.spec)
		}
		p.raw(")")
		p.ctes = append(p.ctes[:outside], printedCTE{cte.Name, cte.Query})
	})
}

func (p *printer) selectBody(s *SelectStmt) {
	p.with(s.With)
	p.word("SELECT")
	ext := s.Extensions
	if ext == nil {
		ext = &SelectExtensions{}
	}
	if len(ext.DistinctOn) != 0 {
		p.word("DISTINCT ON (")
		p.list(len(ext.DistinctOn), func(i int) {
			key := ext.DistinctOn[i]
			if column := s.columnOf(key.Path, key); column > 0 {
				p.wordInt(int64(column))
			} else {
				p.key(key.Path, key)
			}
		})
		p.raw(")")
	}
	if s.Distinct {
		p.word("DISTINCT")
	}
	bare := p.scope.outer == nil && len(s.From) == 1 && s.From[0].Kind == RelationTable
	p.scope.bare = bare
	p.list(len(s.Columns), func(i int) { p.column(&s.Columns[i]) })
	p.scope.bare = false
	p.from(s.From)
	if asOf := ext.AsOf; asOf != nil {
		p.word("AS OF SYSTEM TIME")
		if asOf.FollowerRead {
			p.word("follower_read_timestamp()")
		} else {
			p.str(asOf.Raw)
		}
	}
	if s.Where != nil {
		p.word("WHERE")
		p.scope.bare = bare
		p.expr(s.Where)
		p.scope.bare = false
	}
	if !s.DistinctGrouped {
		p.groupBy(s, ext.GroupByScalars)
	}
	if s.Having != nil {
		p.word("HAVING")
		p.expr(s.Having)
	}
	if len(s.Windows) != 0 {
		p.word("WINDOW")
		p.list(len(s.Windows), func(i int) {
			p.ident(s.Windows[i].Name)
			p.word("AS")
			p.windowSpec(&s.Windows[i].Spec)
		})
	}
	p.orderBy(s, ext.DistinctOn)
	p.rowCounts(s.Limit, s.Offset, ext.FetchWithTies)
	p.locking(s, ext.LockTables)
}

// columnOf answers the one-based SELECT-list position that shares path or
// scalar, or zero. A shared node was named by position or alias.
func (s *SelectStmt) columnOf(path *PathExpr, scalar *ScalarExpr) int {
	for i := range s.Columns {
		column := &s.Columns[i]
		if column.Agg == AggNone && (path != nil && column.Path == path || scalar != nil && column.Scalar == scalar) {
			return i + 1
		}
	}
	return 0
}

func (p *printer) column(c *ResultColumn) {
	name := c.Alias
	switch {
	case c.Window != nil:
		p.window(c.Window)
	case c.Agg != AggNone:
		p.aggregate(c.Agg, c.AggDistinct, c.Path, nil, c.AggSeparator, c.AggOrder, c.AggFilter)
	case c.Scalar != nil && c.Scalar.Kind == ScalarPredicate:
		p.expr(c.Scalar.Predicate())
	case c.Scalar != nil && c.Scalar.Kind == ScalarAggregate:
		p.group(c.Scalar)
	case c.Scalar != nil:
		p.scalar(c.Scalar, 1)
	case c.Path == nil:
		p.fail("a SELECT item without an expression")
	default:
		if fn := p.selectUnnest(c.Path); fn != nil {
			p.word("unnest(")
			p.scalar(fn.Args[0], 1)
			p.raw(")")
			break
		}
		if len(c.Path.Segments) != 0 {
			p.path(c.Path)
		} else if len(p.scope.stmt.From) == 1 && name == "" && p.binding(c.Path) == nil {
			p.word("*")
		} else {
			p.word("")
			p.source(c.Path)
			p.raw(".*")
		}
	}
	if name != "" {
		p.word("AS")
		p.ident(name)
	}
}

// selectUnnest answers the hidden FROM item a SELECT-list unnest(...) reads.
func (p *printer) selectUnnest(path *PathExpr) *TableFunction {
	from := p.scope.stmt.From
	if path.Source < 0 || path.Source >= len(from) || from[path.Source].Alias != selectSRFName {
		return nil
	}
	return from[path.Source].Function
}

func (p *printer) from(from []TableRef) {
	for i := range from {
		ref := &from[i]
		if ref.Alias == selectSRFName {
			continue
		}
		p.word([...]string{"FROM", "JOIN", "LEFT JOIN", "RIGHT JOIN", "FULL JOIN", "CROSS JOIN"}[ref.Join])
		if (i == 0) != (ref.Join == JoinNone) {
			p.fail("a FROM item without its join")
		}
		p.tableRef(ref, i)
		if on := ref.On; on != nil {
			if on.Using {
				p.word("USING")
				p.names(on.UsingColumns)
			} else {
				p.word("ON")
				p.expr(on.Expr)
			}
		}
	}
}

func (p *printer) tableRef(ref *TableRef, index int) {
	alias := true
	switch ref.Kind {
	case RelationTable, RelationCTE:
		p.relationName(ref)
		alias = ref.HasAlias
	case RelationFunction:
		fn := ref.Function
		p.word("unnest(")
		inner := p.scope
		p.scope = inner.before(index)
		wrapFirst := len(fn.Args) > 0 && allUnnestArgsLiteralArrays(fn.Args)
		p.list(len(fn.Args), func(i int) {
			if i == 0 && wrapFirst {
				p.group(fn.Args[i])
			} else {
				p.scalar(fn.Args[i], 1)
			}
		})
		p.scope = inner
		p.raw(")")
		if fn.Ordinality {
			p.word("WITH ORDINALITY")
		}
		if ref.HasAlias {
			p.word("AS")
			p.ident(ref.Alias)
		}
		p.names(fn.Columns)
		return
	case RelationDerived:
		if ref.Query != nil && ref.Query.Set != nil && ref.Query.Set.Tail == nil && ref.Query.Set.Root.Kind == SetValuesExpr {
			p.derivedValues(ref)
			return
		}
		var outer *printScope
		if ref.Lateral != nil {
			p.word("LATERAL")
			outer = p.scope.before(index)
		}
		p.word("(")
		p.query(ref.Query, outer, ref.Lateral)
		p.raw(")")
	default:
		p.fail("an unknown FROM item")
	}
	if alias {
		p.word("AS")
		p.ident(ref.Alias)
	}
	if ref.ColumnAliasCount > 0 {
		p.raw(" (")
		for i := range ref.ColumnAliasCount {
			if i > 0 {
				p.raw(", ")
			}
			p.raw("c")
			p.rawInt(int64(i + 1))
		}
		p.raw(")")
	}
}

// derivedValues prints a VALUES list with its column names. An empty list,
// which unnest(ARRAY[]) produces, has no VALUES spelling.
func (p *printer) derivedValues(ref *TableRef) {
	set := ref.Query.Set
	rows := set.Root.Values.Rows
	if first, last, step, ok := numberSeries(rows); ok {
		p.word("generate_series(")
		p.list(3, func(i int) { p.wordInt([...]int64{first, last, step}[i]) })
		p.raw(")")
	} else if len(rows) != 0 {
		p.word("(")
		p.query(ref.Query, nil, nil)
		p.raw(")")
	} else {
		p.word("unnest(")
		p.list(len(set.Outputs), func(int) { p.word("ARRAY[]") })
		p.raw(")")
	}
	p.word("AS")
	p.ident(ref.Alias)
	p.word("(")
	p.list(len(set.Outputs), func(i int) { p.ident(set.Outputs[i].Name) })
	p.raw(")")
}

// numberSeries recognises the rows that generate_series lowers to, whose own
// spelling can hold more rows than a VALUES list may.
func numberSeries(rows []SetValuesRow) (first, last, step int64, ok bool) {
	previous := int64(0)
	for i := range rows {
		if len(rows[i].Values) != 1 {
			return 0, 0, 0, false
		}
		value := rows[i].Values[0]
		n, err := strconv.ParseInt(value.Operand.Text, 10, 64)
		var intBuf [24]byte
		if value.Null || value.TypedConstant || value.Cast != 0 ||
			value.Operand.Kind != OperandNumber || err != nil || string(strconv.AppendInt(intBuf[:0], n, 10)) != value.Operand.Text {
			return 0, 0, 0, false
		}
		switch i {
		case 0:
			first = n
		case 1:
			step = n - first
		}
		if i > 0 && (n-previous != step || step == 0 || (step > 0) != (n > previous)) {
			return 0, 0, 0, false
		}
		previous = n
	}
	return first, previous, step, len(rows) > 1
}

// relationName prints a stored relation or a common table expression, and
// refuses a name that would reach the other one.
func (p *printer) relationName(ref *TableRef) {
	var visible *printedCTE
	for i := len(p.ctes) - 1; i >= 0; i-- {
		if p.ctes[i].name == ref.Name {
			visible = &p.ctes[i]
			break
		}
	}
	if ref.Kind == RelationCTE {
		if visible == nil || visible.query != ref.Query {
			p.fail("a common table expression outside its scope")
		}
		p.ident(ref.Name)
		return
	}
	name := ref.Name
	schema := ""
	for _, prefix := range [...]string{"pg_catalog.", "information_schema.", "pg_temp."} {
		if stripped, ok := strings.CutPrefix(ref.Name, prefix); ok {
			schema, name = prefix, stripped
			break
		}
	}
	p.word(schema)
	if schema == "" && visible != nil {
		p.raw("public.")
	}
	if !ref.HasAlias && name != ref.Alias && equalFoldASCII(name, ref.Alias) && canPrintUnquotedRelation(ref.Alias) {
		p.raw(ref.Alias)
		return
	}
	p.rawIdent(name)
}

func canPrintUnquotedRelation(name string) bool {
	if name == "" || !isIdentStart(name[0]) {
		return false
	}
	for i := 1; i < len(name); i++ {
		if !isIdentPart(name[i]) {
			return false
		}
	}
	return !reserved(keywordOf(name))
}

func (p *printer) groupBy(s *SelectStmt, scalars []*ScalarExpr) {
	paths := len(s.GroupBy)
	if paths+len(scalars) == 0 {
		return
	}
	p.word("GROUP BY")
	p.list(paths+len(scalars), func(i int) {
		var path *PathExpr
		var scalar *ScalarExpr
		if i < paths {
			path = s.GroupBy[i]
		} else {
			scalar = scalars[i-paths]
		}
		if column := s.columnOf(path, scalar); column > 0 {
			p.wordInt(int64(column))
			return
		}
		p.groupKey(path, scalar)
	})
}

func allUnnestArgsLiteralArrays(args []*ScalarExpr) bool {
	for _, arg := range args {
		if arg == nil || arg.Kind != ScalarFunc || arg.Value.Text != "jsonb_build_array" || arg.Value.Type != SQLTypeArray {
			return false
		}
		for i := range arg.Whens {
			el := arg.Whens[i].Result
			if el == nil {
				return false
			}
			switch el.Kind {
			case ScalarNull:
			case ScalarLiteral:
				switch el.Value.Kind {
				case OperandString, OperandNumber, OperandParam, OperandBool:
				default:
					return false
				}
			case ScalarUnary:
				if el.Op != ScalarNegative || el.Left == nil || el.Left.Kind != ScalarLiteral ||
					(el.Left.Value.Kind != OperandNumber && el.Left.Value.Kind != OperandParam) {
					return false
				}
			default:
				return false
			}
		}
	}
	return true
}

func scalarStartsWithNumber(e *ScalarExpr) bool {
	for e != nil {
		switch e.Kind {
		case ScalarLiteral:
			return e.Value.Kind == OperandNumber
		case ScalarBinary:
			if e.Op.Conditional() {
				return false
			}
			e = e.Left
		case ScalarCast:
			if e.TypedConstant || (e.Left != nil && e.Left.Kind == ScalarLiteral && e.Left.Value.Kind == OperandBool) {
				return false
			}
			e = e.Left
		default:
			return false
		}
	}
	return false
}

// groupKey prints a plain GROUP BY key. Unlike ORDER BY / PARTITION BY,
// wrapping a non-numeric-leading expression in parentheses would be parsed as
// a GROUPING SETS element.
func (p *printer) groupKey(path *PathExpr, scalar *ScalarExpr) {
	if scalar == nil || scalar.Kind == ScalarPath {
		if scalar != nil {
			path = scalar.Path
		}
		p.path(path)
		return
	}
	if !scalarStartsWithNumber(scalar) && scalar.Kind != ScalarFunc {
		p.scalar(scalar, 1)
		return
	}
	if scalar.Kind == ScalarFunc && !(scalar.Value.Text == "jsonb_build_array" && scalar.Value.Type == SQLTypeArray) {
		p.scalar(scalar, 1)
		return
	}
	p.group(scalar)
}

func (p *printer) orderBy(s *SelectStmt, distinctOn []*ScalarExpr) {
	terms := s.OrderBy
	if len(terms) == 0 {
		return
	}
	wildcard := s.hasStar()
	// DISTINCT ON appended the keys that ORDER BY left out, and the parser will
	// append them again.
	for n := 1; n < len(terms); n++ {
		if s.appendsKeys(terms[:n], terms[n:], distinctOn) {
			terms = terms[:n]
			break
		}
	}
	p.word("ORDER BY")
	p.list(len(terms), func(i int) {
		term := &terms[i]
		switch shared := s.columnOf(term.Path, nil); {
		case term.Output < 0 || term.Output > len(s.Columns):
			p.fail("an ORDER BY position outside the SELECT list")
		case term.Output != 0 && !wildcard:
			p.wordInt(int64(term.Output))
		case term.Output != 0:
			// The width of a wildcard is unknown, so only a name can say it.
			p.ident(s.Columns[term.Output-1].Alias)
		case shared != 0 && s.Columns[shared-1].Alias != "":
			p.ident(s.Columns[shared-1].Alias)
		default:
			p.key(term.Path, term.Scalar)
		}
		p.direction(term.Desc, term.Nulls)
	})
}

// appendsKeys reports whether rest is what DISTINCT ON appends to terms: its
// keys that terms lack, ascending and in their own order.
func (s *SelectStmt) appendsKeys(terms, rest []OrderTerm, keys []*ScalarExpr) bool {
	for k, key := range keys {
		if slices.ContainsFunc(terms, func(term OrderTerm) bool { return s.distinctOnKeyOf(&term, keys) == k }) {
			continue
		}
		if len(rest) == 0 || rest[0].Output != 0 || rest[0].Desc || rest[0].Nulls != 0 ||
			rest[0].Scalar != key && (rest[0].Path == nil || rest[0].Path != key.Path) {
			return false
		}
		rest = rest[1:]
	}
	return len(rest) == 0
}

// key prints a sort, group or partition key. Parentheses keep a computed key
// from reading as an output position.
func (p *printer) key(path *PathExpr, scalar *ScalarExpr) {
	if scalar == nil || scalar.Kind == ScalarPath {
		if scalar != nil {
			path = scalar.Path
		}
		p.path(path)
		return
	}
	p.group(scalar)
}

func (p *printer) direction(desc bool, nulls WindowNullOrder) {
	if desc {
		p.word("DESC")
	}
	switch nulls {
	case WindowNullsFirst:
		p.word("NULLS FIRST")
	case WindowNullsLast:
		p.word("NULLS LAST")
	}
}

func (p *printer) rowCounts(limit, offset *Operand, withTies bool) {
	offsetFirst := limit != nil && offset != nil && offset.Kind == OperandParam &&
		limit.Kind == OperandParam && offset.Ordinal < limit.Ordinal
	if offsetFirst {
		p.word("OFFSET")
		p.operand(*offset)
	}
	if limit != nil {
		if withTies {
			p.word("FETCH FIRST")
			p.operand(*limit)
			p.word("ROWS WITH TIES")
		} else {
			p.word("LIMIT")
			p.operand(*limit)
		}
	}
	if offset != nil && !offsetFirst {
		p.word("OFFSET")
		p.operand(*offset)
	}
}

func (p *printer) locking(s *SelectStmt, tables []string) {
	if s.LockMode == RowLockNone {
		return
	}
	p.word([...]string{"", "FOR UPDATE", "FOR NO KEY UPDATE", "FOR SHARE", "FOR KEY SHARE"}[s.LockMode])
	if len(tables) != 0 {
		p.word("OF")
		p.list(len(tables), func(i int) {
			if name, ok := strings.CutPrefix(tables[i], "pg_temp."); ok {
				p.word("pg_temp.")
				p.rawIdent(name)
				return
			}
			p.ident(tables[i])
		})
	}
	if s.NoWait {
		p.word("NOWAIT")
	}
	if s.SkipLocked {
		p.word("SKIP LOCKED")
	}
}

// --- set expressions ------------------------------------------------------

func (p *printer) setExpr(e *SetExpr, tail *SetTail) {
	switch e.Kind {
	case SetSelectExpr:
		// The leaf's WITH stays visible to the operands after it.
		saved, savedBase, savedTop := p.pushScope(e.Select, p.scope.outer, p.scope.spec)
		p.selectBody(e.Select)
		p.popScope(saved, savedBase, savedTop)
	case SetValuesExpr:
		p.word("VALUES")
		rows := e.Values.Rows
		if len(rows) > maxClauseItems {
			p.fail("a VALUES list longer than the parser accepts")
			return
		}
		p.list(len(rows), func(i int) {
			p.paren(func() {
				p.list(len(rows[i].Values), func(j int) { p.setValue(&rows[i].Values[j]) })
			})
		})
	case SetTableExpr:
		if s := e.Select; s.From[0].Kind == RelationDerived || s.Where != nil || len(s.Columns) != 1 || len(s.Columns[0].Path.Segments) != 0 {
			p.selectBody(s) // TABLE of an expanded view
			break
		}
		p.word("TABLE")
		p.relationName(&e.Select.From[0])
	case SetGroupExpr:
		p.word("(")
		ctes := len(p.ctes)
		p.setExpr(e.Child, e.Tail)
		p.ctes = p.ctes[:ctes]
		p.raw(")")
	case SetBinaryExpr:
		if e.Left.precedence() < e.precedence() || e.Right.precedence() <= e.precedence() {
			p.fail("a set operation without its parentheses")
		}
		p.setExpr(e.Left, nil)
		p.word([...]string{"UNION ALL", "UNION", "INTERSECT ALL", "INTERSECT", "EXCEPT ALL", "EXCEPT"}[e.Operation])
		p.setExpr(e.Right, nil)
	default:
		p.fail("an unknown set expression")
	}
	if tail == nil {
		return
	}
	if len(tail.OrderBy) != 0 {
		p.word("ORDER BY")
		p.list(len(tail.OrderBy), func(i int) {
			term := &tail.OrderBy[i]
			if term.Name != "" {
				p.ident(term.Name)
			} else {
				p.wordInt(int64(term.Output))
			}
			p.direction(term.Desc, term.Nulls)
		})
	}
	if len(tail.OrderBy) == 0 && tail.Limit == nil && tail.Offset == nil {
		p.word("LIMIT ALL")
	}
	p.rowCounts(tail.Limit, tail.Offset, tail.FetchWithTies)
}

func (e *SetExpr) precedence() int {
	if e.Kind != SetBinaryExpr {
		return 3
	}
	if e.Operation == SetIntersectAll || e.Operation == SetIntersectDistinct {
		return 2
	}
	return 1
}

func (p *printer) setValue(v *SetValue) {
	switch {
	case v.Null:
		p.word("NULL")
	case v.TypedConstant:
		p.typedConstant(v.Cast, v.CastHint, v.Operand)
	case v.Cast == ScalarCastNumeric:
		hint := v.CastHint
		if hint == ScalarCastHintNone {
			hint = ScalarCastHintInt8
		}
		p.typedConstant(v.Cast, hint, v.Operand)
	case v.Operand.Type != SQLTypeUnknown && (v.Operand.Kind == OperandNumber || v.Operand.Kind == OperandString):
		p.operand(Operand{Kind: v.Operand.Kind, Text: v.Operand.Text})
		p.raw("::")
		p.raw(sqlTypeCastSpelling(v.Operand.Type))
	default:
		p.operand(v.Operand)
	}
}

var sqlTypeCastSpellings = [...]string{
	SQLTypeInt2:    "int2",
	SQLTypeInt4:    "int4",
	SQLTypeInt8:    "int8",
	SQLTypeFloat4:  "float4",
	SQLTypeFloat8:  "float8",
	SQLTypeNumeric: "numeric",
	SQLTypeBool:    "bool",
}

func sqlTypeCastSpelling(t SQLType) string {
	if int(t) < len(sqlTypeCastSpellings) && sqlTypeCastSpellings[t] != "" {
		return sqlTypeCastSpellings[t]
	}
	return "text"
}

// --- names and operands ---------------------------------------------------

// before narrows a query's scope to the FROM items ahead of one of its own.
func (s *printScope) before(index int) *printScope {
	visible, stmt := *s, *s.stmt
	stmt.From = stmt.From[:index]
	visible.stmt = &stmt
	return &visible
}

// binding answers how a path reaches a query around its own, or nil.
func (p *printer) binding(path *PathExpr) *CorrelationBinding {
	for owner := p.scope; owner != nil && owner.spec != nil; owner = owner.outer {
		for i := range owner.spec.References {
			if owner.spec.References[i].Path == path {
				return &owner.spec.Bindings[owner.spec.References[i].Binding]
			}
		}
	}
	return nil
}

// source prints the range variable a path reads.
func (p *printer) source(path *PathExpr) {
	scope := p.scope
	depth, source := 0, path.Source
	if outer := p.binding(path); outer != nil {
		depth, source = outer.Depth, outer.Source
	}
	innerStart := scope
	for d := depth; d > 0 && scope != nil; d-- {
		scope = scope.outer
	}
	if scope == nil || source < 0 || source >= len(scope.stmt.From) {
		p.fail("a path without a FROM item")
		return
	}
	alias := scope.stmt.From[source].Alias
	if alias == DocumentColumn {
		p.fail("a FROM item with a reserved name")
	}
	inner := innerStart
	for d := depth; d > 0 && inner != nil; d-- {
		for i := range inner.stmt.From {
			if inner.stmt.From[i].Alias == alias {
				p.fail("an outer name hidden by an inner one")
			}
		}
		inner = inner.outer
	}
	p.rawIdent(alias)
}

func (p *printer) path(path *PathExpr) {
	p.printPath(path, false)
}

func (p *printer) printPath(path *PathExpr, asText bool) {
	if path == nil {
		p.fail("a missing path")
		return
	}
	p.word("")
	segments := path.Segments
	if path.MergedUsing > 0 {
		// A column merged by USING belongs to no single relation.
		if len(segments) != 1 || segments[0].IsIndex {
			p.fail("a USING column that is not one name")
			return
		}
		p.rawIdent(segments[0].Key)
		return
	}
	if p.scope.bare && len(segments) == 1 && segments[0].named() && path.Source == 0 && segments[0].Key != p.scope.stmt.From[0].Alias {
		p.rawIdent(segments[0].Key)
		return
	}
	p.source(path)
	if len(segments) == 0 || !segments[0].named() {
		p.raw(`."` + DocumentColumn + `"`)
	}
	for i := range segments {
		segment := &segments[i]
		switch {
		case i == len(segments)-1 && asText && path.textStep():
			p.word("->>")
			if segment.IsIndex {
				p.wordInt(int64(segment.Index))
			} else {
				p.word("")
				p.quoted('\'', segment.Key)
			}
		case segment.IsIndex:
			p.raw("[")
			p.rawInt(int64(segment.Index))
			p.raw("]")
		case segment.namedAt(i) && !(path.JSONStep && i == len(segments)-1):
			p.raw(".")
			p.rawIdent(segment.Key)
		case i == len(segments)-1 && i > 0 && !path.JSONStep && !segment.IsIndex && segment.Key == "":
			p.raw(`.""`)
		case i == len(segments)-1 && path.textStep():
			p.fail("a path whose last step requires ->>")
		default:
			p.raw("[")
			p.quoted('\'', segment.Key)
			p.raw("]")
		}
	}
}

// textStep reports a path whose last step only ->> can spell: no name does,
// and [ ] would read a JSON value.
func (p *PathExpr) textStep() bool {
	last := len(p.Segments) - 1
	return last > 0 && !p.JSONStep && !p.Segments[last].namedAt(last)
}

// named reports whether an identifier can spell the segment.
func (s *Segment) named() bool {
	return !s.IsIndex && s.Key != "" && s.Key != DocumentColumn && strings.IndexByte(s.Key, 0) < 0
}

// namedAt is named for the segment at i of a path. Past the first one, the
// reserved name is an ordinary field name.
func (s *Segment) namedAt(i int) bool {
	return s.named() || i > 0 && !s.IsIndex && s.Key == DocumentColumn
}

func (p *printer) operand(op Operand) {
	if op.Type == SQLTypeText && op.Kind == OperandString {
		p.word("text")
		p.str(op.Text)
		return
	}
	if op.Type != SQLTypeUnknown {
		p.fail("a typed operand")
	}
	switch op.Kind {
	case OperandString:
		p.str(op.Text)
	case OperandNumber:
		lx := lexer{src: op.Text}
		if tok := lx.next(); tok.kind != tokNumber || lx.pos != len(op.Text) {
			p.fail("a number that no literal can spell")
		}
		p.word(op.Text)
	case OperandBool:
		if op.Bool {
			p.word("TRUE")
		} else {
			p.word("FALSE")
		}
	case OperandNull:
		p.word("NULL")
	case OperandParam:
		if p.base+op.Ordinal != p.params {
			p.fail("placeholders are not in source order")
		}
		p.params++
		p.word("?")
	default:
		p.fail("an operand without a literal")
	}
}

func (p *printer) operands(ops []Operand) {
	p.list(len(ops), func(i int) {
		if ops[i].Type != SQLTypeUnknown {
			p.fail("a typed operand")
		}
		p.operand(ops[i])
	})
}
