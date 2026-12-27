package sql

import (
	"slices"
	"strconv"
	"strings"
	"sync"
)

// UnprintableError reports a syntax tree that [AppendSelect] has no SQL text
// for. The printer refuses such a tree instead of printing a near equivalent.
type UnprintableError struct{ Reason string }

func (e *UnprintableError) Error() string { return "cannot print this query as SQL: " + e.Reason }

var printerPool = sync.Pool{New: func() any { return new(printer) }}

// AppendSelect appends SQL text for stmt to dst. Parsing the text yields the
// same tree, positions aside: the same nodes, operand order, placeholder
// numbering, names and lowered forms. A tree without such text is an
// [UnprintableError].
//
// The parser lowers several spellings to one tree, so the text is not the
// authored one: x::uuid and x::date are the same node and print the same.
func AppendSelect(dst []byte, stmt *SelectStmt) ([]byte, error) {
	p := printerPool.Get().(*printer)
	p.dst = dst
	p.err = nil
	p.params = 0
	p.base = 0
	p.ctes = p.ctes[:0]
	p.scope = nil
	p.scopeTop = 0
	p.query(stmt, nil, nil)
	if p.err == nil && p.params != stmt.Params {
		p.fail("placeholders are not in source order")
	}
	out, err := p.dst, p.err
	p.dst = nil
	p.scope = nil
	p.err = nil
	clear(p.ctes)
	p.ctes = p.ctes[:0]
	p.scopes[0] = printScope{}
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

func (p *printer) names(names []string) {
	p.word("(")
	p.list(len(names), func(i int) { p.ident(names[i]) })
	p.raw(")")
}

// --- queries --------------------------------------------------------------

// query prints a statement or a subquery body. Its placeholders restart at
// zero, offset by the number printed before it.
func (p *printer) query(s *SelectStmt, outer *printScope, spec *CorrelationSpec) {
	if s == nil {
		p.fail("a query without a body")
		return
	}
	savedScope, savedBase, savedCTEs, savedTop := p.scope, p.base, len(p.ctes), p.scopeTop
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
	if s.Set != nil {
		p.setExpr(s.Set.Root, s.Set.Tail)
	} else {
		p.selectBody(s)
	}
	if p.scopeTop > savedTop {
		p.scopes[savedTop] = printScope{}
	}
	p.scope, p.base, p.ctes, p.scopeTop = savedScope, savedBase, p.ctes[:savedCTEs], savedTop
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
	p.rowCounts(s.Limit, s.Offset)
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
		switch ref.Join {
		case JoinNone:
			p.word("FROM")
		case JoinInner:
			p.word("JOIN")
		case JoinLeft:
			p.word("LEFT JOIN")
		case JoinRight:
			p.word("RIGHT JOIN")
		case JoinFull:
			p.word("FULL JOIN")
		default:
			p.word("CROSS JOIN")
		}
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
		p.list(len(fn.Args), func(i int) { p.scalar(fn.Args[i], 1) })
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
	for _, schema := range [...]string{"pg_catalog.", "information_schema.", "pg_temp."} {
		if name, ok := strings.CutPrefix(ref.Name, schema); ok {
			if !ref.HasAlias && equalFoldASCII(name, ref.Alias) {
				name = ref.Alias // the range keeps the authored case
			}
			p.word(schema)
			p.rawIdent(name)
			return
		}
	}
	p.word("")
	if visible != nil {
		p.raw("public.")
	}
	p.rawIdent(ref.Name)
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
		p.key(path, scalar)
	})
}

func (p *printer) orderBy(s *SelectStmt, distinctOn []*ScalarExpr) {
	terms := s.OrderBy
	wildcard := false
	for i := range s.Columns {
		column := &s.Columns[i]
		wildcard = wildcard || column.Agg == AggNone && column.Path != nil && len(column.Path.Segments) == 0
	}
	if len(terms) == 0 {
		return
	}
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

func (p *printer) rowCounts(limit, offset *Operand) {
	offsetFirst := limit != nil && offset != nil && offset.Kind == OperandParam &&
		limit.Kind == OperandParam && offset.Ordinal < limit.Ordinal
	if offsetFirst {
		p.word("OFFSET")
		p.operand(*offset)
	}
	if limit != nil {
		p.word("LIMIT")
		p.operand(*limit)
	}
	if offset != nil && !offsetFirst {
		p.word("OFFSET")
		p.operand(*offset)
	}
}

func (p *printer) locking(s *SelectStmt, tables []string) {
	switch s.LockMode {
	case RowLockNone:
		return
	case RowLockUpdate:
		p.word("FOR UPDATE")
	case RowLockNoKeyUpdate:
		p.word("FOR NO KEY UPDATE")
	case RowLockShare:
		p.word("FOR SHARE")
	case RowLockKeyShare:
		p.word("FOR KEY SHARE")
	}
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
		savedScope, savedBase, savedTop := p.scope, p.base, p.scopeTop
		if p.scopeTop < len(p.scopes) {
			sc := &p.scopes[p.scopeTop]
			*sc = printScope{stmt: e.Select, outer: savedScope.outer, spec: savedScope.spec}
			p.scope = sc
			p.scopeTop++
		} else {
			p.scope = &printScope{stmt: e.Select, outer: savedScope.outer, spec: savedScope.spec}
		}
		if e.Select.ParamBase != p.params-p.base {
			p.fail("placeholders are not in source order")
		}
		p.base = p.params
		p.selectBody(e.Select)
		if p.scopeTop > savedTop {
			p.scopes[savedTop] = printScope{}
		}
		p.scope, p.base, p.scopeTop = savedScope, savedBase, savedTop
	case SetValuesExpr:
		p.word("VALUES")
		rows := e.Values.Rows
		if len(rows) > maxClauseItems {
			p.fail("a VALUES list longer than the parser accepts")
			return
		}
		p.list(len(rows), func(i int) {
			p.word("(")
			p.list(len(rows[i].Values), func(j int) { p.setValue(&rows[i].Values[j]) })
			p.raw(")")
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
		if setPrecedence(e.Left) < setPrecedence(e) || setPrecedence(e.Right) <= setPrecedence(e) {
			p.fail("a set operation without its parentheses")
		}
		p.setExpr(e.Left, nil)
		switch e.Operation {
		case SetUnionAll:
			p.word("UNION ALL")
		case SetUnionDistinct:
			p.word("UNION")
		case SetIntersectAll:
			p.word("INTERSECT ALL")
		case SetIntersectDistinct:
			p.word("INTERSECT")
		case SetExceptAll:
			p.word("EXCEPT ALL")
		case SetExceptDistinct:
			p.word("EXCEPT")
		}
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
	p.rowCounts(tail.Limit, tail.Offset)
}

func setPrecedence(e *SetExpr) int {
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
		p.typedConstant(v.Cast, ScalarCastHintNone, v.Operand)
	case v.Cast == ScalarCastNumeric:
		p.typedConstant(v.Cast, ScalarCastHintInt8, v.Operand)
	default:
		p.operand(v.Operand)
	}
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
		case i == len(segments)-1 && asText && textStep(path):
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
		case i == len(segments)-1 && textStep(path):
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
func textStep(path *PathExpr) bool {
	last := len(path.Segments) - 1
	return last > 0 && !path.JSONStep && !path.Segments[last].namedAt(last)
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

// --- scalar expressions ---------------------------------------------------

// scalar prints e where an operator of at least the given precedence may
// follow or precede it: 1 concatenation, 2 addition, 3 multiplication, 4 a
// sign, 5 a cast or subscript.
func (p *printer) scalar(e *ScalarExpr, precedence int) {
	if e == nil {
		p.fail("a missing expression")
		return
	}
	if scalarPrecedence(e) < precedence {
		p.group(e)
		return
	}
	switch e.Kind {
	case ScalarPath:
		p.path(e.Path)
	case ScalarLiteral:
		if e.Value.Type != SQLTypeUnknown {
			p.fail("a typed operand")
		}
		p.operand(e.Value)
	case ScalarNull:
		p.word("NULL")
	case ScalarUnary:
		if e.Op == ScalarNegative {
			p.word("-")
		} else {
			p.word("+")
		}
		p.scalar(e.Left, 4)
	case ScalarBinary:
		p.binary(e)
	case ScalarAggregate:
		p.scalarAggregate(e)
	case ScalarCast:
		p.cast(e)
	case ScalarCase:
		p.word("CASE")
		if e.Left != nil {
			p.scalar(e.Left, 1)
		}
		for i := range e.Whens {
			p.word("WHEN")
			if when := &e.Whens[i]; when.Predicate != nil {
				p.expr(when.Predicate)
			} else {
				p.scalar(when.Match, 1)
			}
			p.word("THEN")
			p.scalar(e.Whens[i].Result, 1)
		}
		if e.Else != nil {
			p.word("ELSE")
			p.scalar(e.Else, 1)
		}
		p.word("END")
	case ScalarScore:
		p.word("SCORE()")
	case ScalarFunc:
		p.word(e.Value.Text)
		if len(e.Whens) == 0 && isNiladicBuiltinScalarFunc(e.Value.Text) {
			return
		}
		p.raw("(")
		p.list(len(e.Whens), func(i int) { p.scalar(e.Whens[i].Result, 1) })
		p.raw(")")
	case ScalarPredicate:
		if e.Predicate().Kind == ExprConstant {
			p.fail("a constant condition used as a value")
		}
		p.word("(")
		p.expr(e.Predicate())
		p.raw(")")
	case ScalarSubquery:
		if e.IsExists() {
			p.word("EXISTS")
		}
		p.subquery(e.Subquery())
	default:
		p.fail("an unknown expression")
	}
}

// scalarPrecedence is the binding strength of e's own text.
func scalarPrecedence(e *ScalarExpr) int {
	switch e.Kind {
	case ScalarUnary:
		return 4
	case ScalarBinary:
		switch e.Op {
		case ScalarConcat, ScalarVecCosineDist, ScalarVecL2Dist, ScalarVecInnerProduct:
			return 1
		case ScalarAdd, ScalarSubtract:
			return 2
		case ScalarMultiply, ScalarDivide, ScalarModulo:
			return 3
		}
	}
	return 5
}

func (p *printer) group(e *ScalarExpr) {
	if e.Kind == ScalarPredicate {
		p.scalar(e, 5)
		return
	}
	p.word("(")
	p.scalar(e, 1)
	p.raw(")")
}

func (p *printer) subquery(s *SelectStmt) {
	p.word("(")
	var spec *CorrelationSpec
	if s != nil {
		spec = s.Correlation
	}
	p.query(s, p.scope, spec)
	p.raw(")")
}

func (p *printer) binary(e *ScalarExpr) {
	operator := ""
	switch e.Op {
	case ScalarAdd:
		operator = "+"
	case ScalarSubtract:
		operator = "-"
	case ScalarMultiply:
		operator = "*"
	case ScalarDivide:
		operator = "/"
	case ScalarModulo:
		operator = "%"
	case ScalarConcat:
		operator = "||"
	case ScalarVecCosineDist:
		operator = "<=>"
	case ScalarVecL2Dist:
		operator = "<->"
	case ScalarVecInnerProduct:
		operator = "<#>"
	case ScalarSubscript:
		// A path would take the subscript as one more path segment.
		if e.Left.Kind == ScalarPath {
			p.group(e.Left)
		} else {
			p.scalar(e.Left, 5)
		}
		p.raw("[")
		p.scalar(e.Right, 1)
		p.raw("]")
		return
	default:
		if !e.Op.Conditional() {
			p.fail("a comparison used as a value")
			return
		}
		// The parser halves a longer argument list into the same nested pairs.
		p.word([...]string{"COALESCE(", "GREATEST(", "LEAST(", "NULLIF("}[e.Op-ScalarCoalesce])
		p.scalar(e.Left, 1)
		p.raw(",")
		p.scalar(e.Right, 1)
		p.raw(")")
		return
	}
	precedence := scalarPrecedence(e)
	p.scalar(e.Left, precedence)
	p.word(operator)
	p.scalar(e.Right, precedence+1)
}

func (p *printer) cast(e *ScalarExpr) {
	if e.TypedConstant {
		p.typedConstant(e.Cast, e.CastHint, e.Left.Value)
		return
	}
	if e.Cast == ScalarCastText && e.CastHint == ScalarCastHintNone && e.Left.Kind == ScalarPath && textStep(e.Left.Path) {
		p.word("(")
		p.printPath(e.Left.Path, true)
		p.raw(")")
		return
	}
	if e.Left.Kind == ScalarLiteral && e.Left.Value.Kind == OperandBool {
		// A condition reads TRUE as complete before it sees a ::.
		p.word("CAST(")
		p.operand(e.Left.Value)
		p.word("AS ")
		defer p.raw(")")
	} else {
		p.scalar(e.Left, 5)
		p.raw("::")
	}
	switch e.Cast {
	case ScalarCastText:
		p.raw(textTypeName(e.CastHint))
	case ScalarCastNumeric:
		p.raw(numericTypeName(e.CastHint))
	case ScalarCastBoolean:
		p.raw("bool")
	case ScalarCastJSON:
		p.raw("json")
	case ScalarCastArray:
		p.raw("text[]")
	case ScalarCastVector:
		p.raw("vector")
	}
}

func textTypeName(hint ScalarCastHint) string {
	switch hint {
	case ScalarCastHintInterval:
		return "interval"
	case ScalarCastHintTimestamp:
		return "timestamp"
	case ScalarCastHintTimestamptz:
		return "timestamptz"
	case ScalarCastHintOther:
		return "date"
	}
	return "text"
}

func numericTypeName(hint ScalarCastHint) string {
	switch hint {
	case ScalarCastHintInt2:
		return "int2"
	case ScalarCastHintInt4:
		return "int4"
	case ScalarCastHintInt8:
		return "int8"
	case ScalarCastHintFloat4:
		return "float4"
	case ScalarCastHintFloat8:
		return "float8"
	}
	return "numeric"
}

// typedConstant prints type 'literal', which is not the cast 'literal'::type:
// only the former has a type before the statement is planned.
func (p *printer) typedConstant(target ScalarCastTarget, hint ScalarCastHint, value Operand) {
	text := value.Text
	switch target {
	case ScalarCastText:
		p.word(textTypeName(hint))
	case ScalarCastBoolean:
		p.word("bool")
		text = strconv.FormatBool(value.Bool)
	case ScalarCastNumeric:
		p.word(numericTypeName(hint))
	default:
		p.fail("a constant of an unknown type")
	}
	p.str(text)
}

func aggregateName(agg AggKind) string {
	switch agg {
	case AggCount:
		return "count("
	case AggSum:
		return "sum("
	case AggAvg:
		return "avg("
	case AggMin:
		return "min("
	case AggMax:
		return "max("
	case AggStringAgg:
		return "string_agg("
	case AggArrayAgg:
		return "array_agg("
	case AggJsonAgg:
		return "json_agg("
	case AggBoolAnd:
		return "bool_and("
	default:
		return "bool_or("
	}
}

func (p *printer) aggregate(
	agg AggKind, distinct bool, path *PathExpr, argument *ScalarExpr,
	separator string, order []WindowOrderTerm, filter *Expr,
) {
	p.word(aggregateName(agg))
	if distinct {
		p.word("DISTINCT")
	}
	p.argument(agg == AggCount, path, argument)
	if agg == AggStringAgg {
		p.raw(",")
		p.str(separator)
	}
	p.windowOrder(order)
	p.raw(")")
	if filter != nil {
		p.word("FILTER (WHERE")
		p.expr(filter)
		p.raw(")")
	}
}

// argument prints one aggregate or window argument; count(*) has none.
func (p *printer) argument(star bool, path *PathExpr, scalar *ScalarExpr) {
	switch {
	case scalar != nil:
		p.scalar(scalar, 1)
	case path == nil && star:
		p.word("*")
	default:
		p.path(path)
	}
}

// scalarAggregate unpacks the aggregate that newAggregateCall packs into the
// general expression fields.
func (p *printer) scalarAggregate(e *ScalarExpr) {
	var orderBuf [4]WindowOrderTerm
	var order []WindowOrderTerm
	if len(e.Whens) <= len(orderBuf) {
		order = orderBuf[:len(e.Whens)]
	} else {
		order = make([]WindowOrderTerm, len(e.Whens))
	}
	for i := range e.Whens {
		order[i].Scalar = e.Whens[i].Match
		if tag := e.Whens[i].Result; tag != nil && len(tag.Value.Text) > 0 {
			order[i].Desc = tag.Value.Text[0] == 'D'
			switch tag.Value.Text[len(tag.Value.Text)-1] {
			case 'F':
				order[i].Nulls = WindowNullsFirst
			case 'L':
				order[i].Nulls = WindowNullsLast
			}
		}
	}
	var filter *Expr
	if e.Right != nil {
		filter = e.Right.Whens[0].Predicate
	}
	p.aggregate(e.Agg, e.TypedConstant, e.Path, e.Left, e.Value.Text, order, filter)
}

// --- windows --------------------------------------------------------------

func (p *printer) window(w *WindowExpr) {
	p.word([...]string{
		"row_number(", "rank(", "dense_rank(", "lag(", "lead(", "count(", "sum(", "avg(", "min(", "max(",
		"ntile(", "percent_rank(", "cume_dist(", "first_value(", "last_value(", "nth_value(",
	}[w.Kind])
	if w.Distinct {
		p.word("DISTINCT")
	}
	switch w.Kind {
	case WindowRowNumber, WindowRank, WindowDenseRank, WindowPercentRank, WindowCumeDist:
	case WindowNTile:
		p.operand(w.Buckets)
	default:
		p.argument(w.Kind == WindowCount, w.Argument, w.ArgumentScalar)
	}
	if w.HasNth {
		p.raw(",")
		p.operand(w.Nth)
	}
	if w.HasOffset {
		p.raw(",")
		p.operand(w.Offset)
	}
	if w.HasDefault {
		p.raw(",")
		if w.DefaultNull {
			p.word("NULL")
		} else {
			p.operand(w.Default)
		}
	}
	p.raw(")")
	if w.FromLast {
		p.word("FROM LAST")
	}
	if w.IgnoreNulls {
		p.word("IGNORE NULLS")
	}
	p.word("OVER")
	if w.DirectName {
		p.ident(w.Spec.Name)
	} else {
		p.windowSpec(&w.Spec)
	}
}

func (p *printer) windowSpec(spec *WindowSpec) {
	p.word("(")
	if spec.Name != "" {
		p.ident(spec.Name)
	}
	if len(spec.PartitionBy) != 0 && !spec.PartitionInherited {
		p.word("PARTITION BY")
		p.list(len(spec.PartitionBy), func(i int) {
			var scalar *ScalarExpr
			if len(spec.PartitionScalars) != 0 {
				scalar = spec.PartitionScalars[i]
			}
			p.key(spec.PartitionBy[i], scalar)
		})
	}
	if !spec.OrderInherited {
		p.windowOrder(spec.OrderBy)
	}
	if frame := &spec.Frame; frame.Explicit && !spec.FrameInherited {
		p.word([...]string{"ROWS", "GROUPS", "RANGE"}[frame.Unit])
		p.word("BETWEEN")
		p.frameBound(&frame.Start)
		p.word("AND")
		p.frameBound(&frame.End)
		if frame.ExclusionExplicit {
			p.word([...]string{
				"EXCLUDE NO OTHERS", "EXCLUDE CURRENT ROW", "EXCLUDE GROUP", "EXCLUDE TIES",
			}[frame.Exclusion])
		}
	}
	p.raw(")")
}

func (p *printer) windowOrder(terms []WindowOrderTerm) {
	if len(terms) == 0 {
		return
	}
	p.word("ORDER BY")
	p.list(len(terms), func(i int) {
		p.key(terms[i].Path, terms[i].Scalar)
		p.direction(terms[i].Desc, terms[i].Nulls)
	})
}

func (p *printer) frameBound(bound *WindowFrameBound) {
	if bound.Kind == WindowPreceding || bound.Kind == WindowFollowing {
		p.operand(bound.Offset)
	}
	p.word([...]string{
		"UNBOUNDED PRECEDING", "PRECEDING", "CURRENT ROW", "FOLLOWING", "UNBOUNDED FOLLOWING",
	}[bound.Kind])
}

// --- predicates -----------------------------------------------------------

func (p *printer) expr(e *Expr) {
	if e == nil {
		p.fail("a missing condition")
		return
	}
	switch e.Kind {
	case ExprAnd, ExprOr:
		p.boolean(e)
	case ExprNot:
		if len(e.Kids) != 1 {
			p.fail("a NOT condition without one operand")
			return
		}
		p.word("NOT (")
		p.expr(e.Kids[0])
		p.raw(")")
	case ExprConstant:
		p.operand(e.Value)
	case ExprExists:
		p.word("EXISTS")
		p.subquery(e.Subquery)
	case ExprCompare:
		p.leaf(e)
		p.comparison(e.Op)
		switch {
		case e.Subquery != nil:
			p.subquery(e.Subquery)
		case e.RightPath != nil:
			p.path(e.RightPath)
		default:
			p.operand(e.Value)
		}
	case ExprIn:
		p.leaf(e)
		p.not(e)
		p.word("IN")
		if e.Subquery != nil {
			p.subquery(e.Subquery)
			return
		}
		p.word("(")
		p.operands(e.List)
		p.raw(")")
	case ExprBetween:
		if len(e.List) != 2 {
			p.fail("a BETWEEN condition without two bounds")
			return
		}
		p.leaf(e)
		p.not(e)
		p.word("BETWEEN")
		p.operand(e.List[0])
		p.word("AND")
		p.operand(e.List[1])
	case ExprIsNull, ExprScalarIsNull, ExprIsMissing:
		if e.Kind == ExprScalarIsNull {
			p.left(e.ScalarLeft)
		} else {
			p.leaf(e)
		}
		p.word("IS")
		p.not(e)
		if e.Kind == ExprIsMissing {
			p.word("MISSING")
		} else {
			p.word("NULL")
		}
	case ExprContains:
		p.path(e.Path)
		p.word("@>")
		switch {
		case len(e.List) != 0:
			p.array(e.List)
		case e.Value.Kind == OperandJSON:
			p.str(e.Value.Text)
		default:
			p.operand(e.Value)
		}
	case ExprLike:
		if e.ScalarLeft != nil {
			p.left(e.ScalarLeft)
		} else {
			p.path(e.Path)
		}
		p.not(e)
		if e.Insensitive {
			p.word("ILIKE")
		} else {
			p.word("LIKE")
		}
		if e.ScalarRight != nil {
			p.group(e.ScalarRight)
		} else {
			p.operand(e.Value)
		}
	case ExprRegex:
		p.path(e.Path)
		switch {
		case e.Negated && e.Insensitive:
			p.word("!~*")
		case e.Negated:
			p.word("!~")
		case e.Insensitive:
			p.word("~*")
		default:
			p.word("~")
		}
		p.operand(e.Value)
	case ExprJSONExists:
		p.path(e.Path)
		switch {
		case e.List == nil:
			if e.Value.Type != SQLTypeUnknown {
				p.fail("a typed operand")
			}
			p.word("?")
			p.operand(e.Value)
			return
		case e.Insensitive:
			p.word("?&")
		default:
			p.word("?|")
		}
		p.array(e.List)
	case ExprMatch:
		p.path(e.Path)
		p.not(e)
		p.word("==>")
		p.operand(e.Value)
	case ExprArrayQuant:
		p.quantified(e)
	case ExprScalarCompare:
		p.scalarComparison(e)
	case ExprScalarTruth:
		p.truth(e)
	default:
		p.fail("an unknown condition")
	}
}

func (p *printer) not(e *Expr) {
	if e.Negated {
		p.word("NOT")
	}
}

func (p *printer) comparison(op CmpOp) {
	p.word([...]string{"=", "<>", "<", "<=", ">", ">="}[op])
}

func (p *printer) array(ops []Operand) {
	p.word("ARRAY[")
	p.operands(ops)
	p.raw("]")
}

// leaf prints the stored value or aggregate a simple condition tests.
func (p *printer) leaf(e *Expr) {
	if e.Agg != AggNone {
		p.aggregate(e.Agg, e.AggDistinct, e.Path, nil, "", nil, nil)
		return
	}
	p.path(e.Path)
}

// left prints the computed value a condition tests. A bare path or aggregate
// would read as a simple condition, so it takes parentheses.
func (p *printer) left(e *ScalarExpr) {
	if e != nil && (e.Kind == ScalarPath || e.Kind == ScalarAggregate) {
		p.group(e)
		return
	}
	p.scalar(e, 1)
}

func (p *printer) scalarComparison(e *Expr) {
	lowered := *e
	if !lowerConstantPathComparison(&lowered) {
		lowerTextPathEquality(&lowered)
	}
	p.left(e.ScalarLeft)
	p.comparison(e.Op)
	if lowered.Kind == ExprScalarCompare {
		p.scalar(e.ScalarRight, 1)
		return
	}
	// The plain spelling would become a stored-path comparison.
	p.word("ANY(ARRAY[")
	p.scalar(e.ScalarRight, 1)
	p.raw("])")
}

func (p *printer) quantified(e *Expr) {
	switch {
	case e.Path != nil && e.ScalarRight != nil:
		p.leaf(e)
	case e.ScalarLeft != nil:
		p.left(e.ScalarLeft)
	default:
		p.operand(e.Value)
	}
	p.comparison(e.Op)
	if e.Insensitive {
		p.word("ALL(")
	} else {
		p.word("ANY(")
	}
	if e.ScalarRight != nil {
		p.scalar(e.ScalarRight, 1)
	} else {
		p.path(e.Path)
	}
	p.raw(")")
}

// truth prints a value used as a condition, and the comparisons and tests
// that the parser lowers to one.
func (p *printer) truth(e *Expr) {
	value := e.ScalarLeft
	if tested, truth, ok := booleanTest(value); ok {
		p.left(tested)
		p.word("IS")
		p.not(e)
		p.operand(Operand{Kind: OperandBool, Bool: truth})
		return
	}
	if e.Negated {
		p.fail("a negated value")
		return
	}
	if value.Kind == ScalarBinary {
		operator := ""
		switch value.Op {
		case ScalarDistinct:
			operator = "IS DISTINCT FROM"
		case ScalarNotDistinct:
			operator = "IS NOT DISTINCT FROM"
		case ScalarOverlaps:
			operator = "&&"
		case ScalarTSMatch:
			operator = "@@"
		}
		if operator != "" {
			p.left(value.Left)
			p.word(operator)
			p.scalar(value.Right, 1)
			return
		}
	}
	p.group(value)
}

// booleanTest recognises the CASE that scalarBooleanTest builds for IS TRUE and
// IS FALSE.
func booleanTest(e *ScalarExpr) (tested *ScalarExpr, truth, ok bool) {
	if e.Kind != ScalarCase || e.Left != nil || len(e.Whens) != 1 ||
		!isBoolLiteral(e.Whens[0].Result, true) || !isBoolLiteral(e.Else, false) {
		return nil, false, false
	}
	test := e.Whens[0].Predicate
	if test == nil {
		return nil, false, false
	}
	if truth = test.Kind != ExprNot; !truth {
		if len(test.Kids) != 1 || test.Kids[0] == nil {
			return nil, false, false
		}
		test = test.Kids[0]
	}
	return test.ScalarLeft, truth, test.Kind == ExprScalarTruth && !test.Negated
}

func isBoolLiteral(e *ScalarExpr, value bool) bool {
	return e != nil && e.Kind == ScalarLiteral && e.Value.Kind == OperandBool && e.Value.Bool == value
}

// boolean prints an AND or OR. The parser lowers membership, ranges and row
// comparisons to one with a shared left side; such a run prints in its own
// form again, because repeating the left side would evaluate it, and number
// its placeholders, more than once.
func (p *printer) boolean(e *Expr) {
	joiner := "OR"
	if e.Kind == ExprAnd {
		joiner = "AND"
	}
	for i := 0; i < len(e.Kids); {
		if i > 0 {
			p.word(joiner)
		}
		kids := e.Kids[i:]
		if n := rowComparisonRun(e.Kind, kids); n > 1 {
			p.rowComparison(kids[:n])
			i += n
			continue
		}
		if n := sharedLeftRun(kids); n > 1 {
			i += p.sharedLeft(e.Kind, kids[:n])
			continue
		}
		if kid := e.Kids[i]; kid.Kind == ExprOr && e.Kind == ExprAnd {
			p.word("(")
			p.expr(kid)
			p.raw(")")
		} else if kid.Kind == e.Kind {
			p.fail("a nested condition that the parser flattens")
		} else {
			p.expr(kid)
		}
		i++
	}
}

type sharedKey struct {
	path   *PathExpr
	scalar *ScalarExpr
}

// sharedNode identifies the left side that a lowered comparison shares with
// its neighbours.
func sharedNode(e *Expr) sharedKey {
	switch {
	case e.Kind == ExprCompare && e.Subquery == nil && e.Path != nil:
		return sharedKey{path: e.Path}
	case e.Kind == ExprScalarCompare && e.ScalarLeft != nil:
		if left := e.ScalarLeft; left.Path != nil {
			return sharedKey{path: left.Path}
		}
		return sharedKey{scalar: e.ScalarLeft}
	}
	return sharedKey{}
}

func sharedLeftRun(kids []*Expr) int {
	node := sharedNode(kids[0])
	if node == (sharedKey{}) {
		return 0
	}
	n := 1
	for n < len(kids) && sharedNode(kids[n]) == node {
		n++
	}
	return n
}

// sharedLeft prints the first lowered comparison in a run that shares one left
// side and answers how many conditions it covered.
func (p *printer) sharedLeft(kind ExprKind, kids []*Expr) int {
	first := kids[0]
	computed := true
	n := 0
	for _, kid := range kids {
		if kid.Op != first.Op {
			break
		}
		computed = computed && kid.Kind == ExprScalarCompare
		n++
	}
	if kind == ExprAnd && n == 1 && first.Op == OpGe && kids[1].Op == OpLe &&
		computed && kids[1].Kind == ExprScalarCompare {
		p.left(first.ScalarLeft)
		p.word("BETWEEN")
		p.scalar(first.ScalarRight, 1)
		p.word("AND")
		p.scalar(kids[1].ScalarRight, 1)
		return 2
	}
	if n == 1 {
		p.fail("conditions that share one operand")
		return len(kids)
	}
	membership := kind == ExprOr && first.Op == OpEq && !computed
	switch {
	case computed:
		p.left(first.ScalarLeft)
	case first.Kind == ExprScalarCompare:
		p.scalar(first.ScalarLeft, 5)
	default:
		p.leaf(first)
	}
	if membership {
		// A computed item keeps the list from becoming a stored-path IN; a
		// parenthesis makes the first item one.
		p.word("IN (")
	} else {
		p.comparison(first.Op)
		if kind == ExprAnd {
			p.word("ALL(ARRAY[")
		} else {
			p.word("ANY(ARRAY[")
		}
	}
	p.list(n, func(i int) {
		kid := kids[i]
		parenthesis := membership && i == 0
		if parenthesis {
			p.word("(")
		}
		switch {
		case kid.Kind == ExprScalarCompare:
			p.scalar(kid.ScalarRight, 1)
		case kid.RightPath != nil:
			p.path(kid.RightPath)
		default:
			p.operand(kid.Value)
		}
		if parenthesis {
			p.raw(")")
		}
	})
	if membership {
		p.raw(")")
	} else {
		p.raw("])")
	}
	return n
}

// rowComparisonRun counts the leading branches that lower one ordered row
// comparison: a < 1 OR a = 1 AND b < 2 shares a's path between branches.
func rowComparisonRun(kind ExprKind, kids []*Expr) int {
	if kind != ExprOr || kids[0].Kind != ExprCompare || kids[0].Path == nil {
		return 0
	}
	n := 1
	for n < len(kids) {
		branch := kids[n]
		if branch.Kind != ExprAnd || len(branch.Kids) != n+1 {
			break
		}
		for i, kid := range branch.Kids[:n] {
			if kid.Kind != ExprCompare || kid.Op != OpEq || kid.Path != rowColumn(kids, i).Path {
				return n
			}
		}
		if rowColumn(kids, n).Kind != ExprCompare {
			break
		}
		n++
	}
	return n
}

func rowColumn(branches []*Expr, i int) *Expr {
	if i == 0 {
		return branches[0]
	}
	return branches[i].Kids[i]
}

func (p *printer) rowComparison(branches []*Expr) {
	p.word("(")
	p.list(len(branches), func(i int) { p.path(rowColumn(branches, i).Path) })
	p.raw(")")
	p.comparison(rowColumn(branches, len(branches)-1).Op)
	p.word("(")
	p.list(len(branches), func(i int) { p.operand(rowColumn(branches, i).Value) })
	p.raw(")")
}
