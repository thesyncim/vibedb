package query

import (
	"slices"
	"strconv"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
)

func (c *colCompiler) sources(e *colExpr) uint64 {
	set := uint64(0)
	e.uses(func(slot int) { set |= 1 << c.block.slots[slot].source })
	return set
}

func (c *colCompiler) condition(e *colExpr, on int) bool {
	if e == nil {
		return false
	}
	b := c.block
	set := c.sources(e)
	if e.op == colOpCompare && e.cmp == sqlast.OpEq {
		l, r := c.sources(e.kids[0]), c.sources(e.kids[1])
		if colSingle(l) && colSingle(r) && l != r && colKeyable(e.kids[0].typ) && colKeyable(e.kids[1].typ) {
			b.edges = append(b.edges, colEdge{
				left: e.kids[0], right: e.kids[1], on: on, pred: e,
				sources: [2]int{colSourceOf(l), colSourceOf(r)},
			})
			return true
		}
	}
	return c.place(colPred{expr: e, sources: set}, on)
}

func colSingle(set uint64) bool { return set != 0 && set&(set-1) == 0 }

func colSourceOf(set uint64) int {
	n := 0
	for set > 1 {
		set, n = set>>1, n+1
	}
	return n
}

func colKeyable(t colType) bool { return t.integral() || t.kind == colText || t.kind == colBool }

func (c *colCompiler) place(p colPred, on int) bool {
	b := c.block
	if on >= 0 {
		if p.sources != 1<<on {
			return false
		}
	} else if colSingle(p.sources) && b.sources[colSourceOf(p.sources)].nullable || p.sources == 0 {
		p.final = true
		b.preds = append(b.preds, p)
		return true
	}
	if colSingle(p.sources) {
		f := &b.sources[colSourceOf(p.sources)].filter
		if p.semi != nil {
			f.semis = append(f.semis, p.semi)
		} else {
			f.preds = append(f.preds, p.expr)
		}
		return true
	}
	for i := range b.sources {
		if p.sources&(1<<i) != 0 && b.sources[i].nullable {
			p.final = true
		}
	}
	b.preds = append(b.preds, p)
	return true
}

// semi compiles EXISTS over a query whose references to this one are all in
// equalities, or IN when in is the left side.
func (c *colCompiler) semi(tree *sqlast.SelectStmt, in *sqlast.PathExpr, anti bool, on int) bool {
	if tree == nil || c.post || c.depth != 0 {
		return false
	}
	s := &colSemi{anti: anti}
	if in != nil {
		q := c.query(tree)
		x := c.path(in)
		if q == nil || x == nil || q.width != 1 || q.limit.set || q.offset.set {
			return false
		}
		inner := q.output.exprs[0]
		if !colKeyable(x.typ) || !colKeyable(inner.typ) || !x.unify(inner) {
			return false
		}
		s.query, s.outer.exprs, s.inner.exprs = q, []*colExpr{x}, []*colExpr{inner}
	} else {
		if tree.Correlation == nil || tree.Set != nil || tree.With != nil || len(tree.GroupBy) != 0 || tree.Having != nil ||
			tree.Limit != nil || tree.Offset != nil || tree.Extensions != nil || tree.Distinct {
			return false
		}
		for i := range tree.Columns {
			if tree.Columns[i].Agg != sqlast.AggNone || tree.Columns[i].Scalar != nil && tree.Columns[i].Scalar.Kind != sqlast.ScalarLiteral ||
				tree.Columns[i].Window != nil {
				return false
			}
		}
		nested := colCompiler{tree: tree, depth: c.depth + 1, base: c.base + tree.ParamBase, block: &colBlock{}}
		nested.outer = make([]outerBindingEntry, 0, len(tree.Correlation.References))
		for _, ref := range tree.Correlation.References {
			binding := &tree.Correlation.Bindings[ref.Binding]
			if binding.Depth != 1 || len(binding.Segments) != 1 || binding.Segments[0].IsIndex {
				return false
			}
			nested.outer = append(nested.outer, outerBindingEntry{path: ref.Path, binding: binding})
		}
		if tree.LockMode != 0 || len(tree.From) == 0 || !nested.from() {
			return false
		}
		var conjunctsBuf [1]*sqlast.Expr
		conjunctsBuf[0] = tree.Where
		conjuncts := conjunctsBuf[:]
		if tree.Where != nil && tree.Where.Kind == sqlast.ExprAnd {
			conjuncts = tree.Where.Kids
		}
		for _, e := range conjuncts {
			if e == nil {
				return false
			}
			if e.Kind == sqlast.ExprCompare && e.Path != nil && e.RightPath != nil && e.Agg == sqlast.AggNone {
				inner, outer := e.Path, e.RightPath
				if nested.outerBinding(inner) != nil {
					inner, outer = outer, inner
				}
				if binding := nested.outerBinding(outer); binding != nil {
					x := c.column(binding.Source, binding.Segments[0].Key, outer.Type)
					y := nested.path(inner)
					if e.Op != sqlast.OpEq || x == nil || y == nil || !colKeyable(x.typ) || !x.unify(y) {
						return false
					}
					s.outer.exprs, s.inner.exprs = append(s.outer.exprs, x), append(s.inner.exprs, y)
					continue
				}
			}
			if !nested.where(e, -1) {
				return false
			}
		}
		if len(s.outer.exprs) == 0 || len(nested.block.semis) != 0 {
			return false
		}
		nested.block.output.exprs = s.inner.exprs
		if !nested.block.finish() {
			return false
		}
		s.query = nested.block
	}
	c.block.semis = append(c.block.semis, s)
	set := uint64(0)
	for _, x := range s.outer.exprs {
		set |= c.sources(x)
	}
	return c.place(colPred{semi: s, sources: set}, on)
}

// grouping compiles the grouping keys when the query groups or aggregates.
func (c *colCompiler) grouping() bool {
	t, b := c.tree, c.block
	grouped := len(t.GroupBy) != 0 || len(t.GroupByScalarExprs()) != 0 || t.Having != nil
	for i := range t.Columns {
		grouped = grouped || t.Columns[i].Agg != sqlast.AggNone || scalarHasAggregate(t.Columns[i].Scalar)
	}
	if !grouped {
		return true
	}
	for _, p := range t.GroupBy {
		c.keys = append(c.keys, c.path(p))
	}
	for _, e := range t.GroupByScalarExprs() {
		c.keys = append(c.keys, c.scalar(e, colType{}))
	}
	for _, key := range c.keys {
		if key == nil || !colKeyable(key.typ) {
			return false
		}
	}
	b.group = &colGrouping{}
	b.group.keys.exprs = c.keys
	c.post = true
	return true
}

// key returns the grouping key that compile yields over rows, if it is one.
func (c *colCompiler) key(compile func(*colCompiler) *colExpr) *colExpr {
	b := c.block
	slots, params, scalars, reads := len(b.slots), len(b.params), len(b.scalars), len(b.reads)
	c.post = false
	e := compile(c)
	c.post = true
	b.slots, b.params, b.scalars, b.reads = b.slots[:slots], b.params[:params], b.scalars[:scalars], b.reads[:reads]
	if e != nil {
		for i, key := range c.keys {
			if key.equal(e) {
				return &colExpr{op: colOpSlot, slot: i, typ: key.typ}
			}
		}
	}
	return nil
}

func (c *colCompiler) aggregate(kind sqlast.AggKind, distinct bool, path *sqlast.PathExpr, arg *sqlast.ScalarExpr, filter *sqlast.Expr, extended bool) *colExpr {
	if !c.post || extended {
		return nil
	}
	a := colAgg{kind: kind, distinct: distinct, typ: colType{kind: colInt, width: 8}}
	c.post = false
	if path != nil {
		a.arg = c.path(path)
	} else if arg != nil {
		a.arg = c.scalar(arg, colType{})
	}
	if filter != nil {
		a.filter = c.predicate(filter)
	}
	c.post = true
	if (path != nil || arg != nil) && a.arg == nil || filter != nil && a.filter == nil ||
		a.arg == nil && (kind != sqlast.AggCount || distinct) {
		return nil
	}
	if distinct {
		if !colKeyable(a.arg.typ) {
			return nil
		}
	}
	switch kind {
	case sqlast.AggCount:
	case sqlast.AggSum, sqlast.AggAvg:
		switch {
		case !a.arg.typ.integral():
			return nil
		case kind == sqlast.AggAvg:
			a.typ = colType{kind: colAvg}
		case a.arg.typ.kind == colNum || a.arg.typ.width == 8:
			a.typ = colType{kind: colNum}
		}
	case sqlast.AggMin, sqlast.AggMax:
		if a.typ = a.arg.typ; !a.typ.integral() && a.typ.kind != colText {
			return nil
		}
	default:
		return nil
	}
	g := c.block.group
	for i := range g.aggs {
		o := &g.aggs[i]
		if o.kind == a.kind && o.distinct == a.distinct && (o.arg == nil) == (a.arg == nil) && (o.filter == nil) == (a.filter == nil) &&
			(a.arg == nil || a.arg.equal(o.arg)) && (a.filter == nil || a.filter.equal(o.filter)) {
			return &colExpr{op: colOpSlot, slot: len(c.keys) + i, typ: a.typ}
		}
	}
	g.aggs = append(g.aggs, a)
	return &colExpr{op: colOpSlot, slot: len(c.keys) + len(g.aggs) - 1, typ: a.typ}
}

func (c *colCompiler) selectList() bool {
	for i := range c.tree.Columns {
		if c.tree.Columns[i].Window != nil {
			return c.windowed()
		}
	}
	o := &c.block.output
	for i := range c.tree.Columns {
		column := &c.tree.Columns[i]
		if q := c.star(column); q != nil {
			for _, name := range q.names {
				o.exprs = append(o.exprs, c.column(column.Path.Source, name, sqlast.SQLTypeUnknown))
			}
			continue
		}
		e := c.document(column)
		if e == nil {
			e = c.item(column)
		}
		if e == nil {
			e = c.untyped(column)
		}
		if e == nil {
			return false
		}
		o.exprs = append(o.exprs, e)
	}
	c.block.width = len(o.exprs)
	return true
}

// star returns the derived table whose columns an entry of the select list
// stands for. A stored table's star is one document instead.
func (c *colCompiler) star(column *sqlast.ResultColumn) *colBlock {
	p := column.Path
	if p == nil || c.post || column.Scalar != nil || column.Window != nil || column.Agg != sqlast.AggNone || column.Alias != "" ||
		len(p.Segments) != 0 || p.JSONStep || c.outerBinding(p) != nil || p.Source < 0 || p.Source >= len(c.block.sources) {
		return nil
	}
	c.starred = true
	return c.block.sources[p.Source].query
}

// item compiles an entry of the select list that is not a window function.
func (c *colCompiler) item(column *sqlast.ResultColumn) (e *colExpr) {
	switch {
	case column.Scalar != nil:
		e = c.scalar(column.Scalar, colType{})
	case column.Agg != sqlast.AggNone:
		if column.Agg == sqlast.AggStringAgg || column.Agg == sqlast.AggArrayAgg || column.Agg == sqlast.AggJsonAgg {
			return c.collected(column)
		}
		e = c.aggregate(column.Agg, column.AggDistinct, column.Path, nil, column.AggFilter, len(column.AggOrder) != 0)
	default:
		e = c.value(column.Path, nil)
	}
	if e != nil && e.typ.kind == colNull {
		return nil
	}
	return e
}

// value compiles a column or an expression that rows or groups have.
func (c *colCompiler) value(path *sqlast.PathExpr, scalar *sqlast.ScalarExpr) *colExpr {
	switch {
	case scalar != nil:
		return c.scalar(scalar, colType{})
	case c.post:
		return c.key(func(p *colCompiler) *colExpr { return p.path(path) })
	}
	return c.path(path)
}

func (c *colCompiler) having() bool {
	if c.tree.Having == nil {
		return true
	}
	e := c.predicate(c.tree.Having)
	if e == nil {
		return false
	}
	c.block.having.preds = append(c.block.having.preds, e)
	return true
}

func (c *colCompiler) orderBy() bool {
	o := &c.block.output
	if c.windows != nil {
		o = &c.windows.block.output
	}
	for i := range c.tree.OrderBy {
		term := &c.tree.OrderBy[i]
		key := colOrder{desc: term.Desc, nullsFirst: term.Desc}
		if term.Nulls != sqlast.WindowNullsDefault {
			key.nullsFirst = term.Nulls == sqlast.WindowNullsFirst
		}
		if term.Output > 0 {
			if c.starred {
				return false
			}
			key.col = term.Output - 1
		} else {
			e := c.value(term.Path, term.Scalar)
			if e == nil {
				return false
			}
			if c.windows != nil {
				e = c.windows.input(e)
			}
			key.col = slices.IndexFunc(o.exprs, e.equal)
			if key.col < 0 {
				key.col = len(o.exprs)
				o.exprs = append(o.exprs, e)
			}
		}
		if key.col >= len(o.exprs) || o.exprs[key.col].typ.kind >= colSpell {
			return false
		}
		o.order = append(o.order, key)
	}
	return true
}

func (c *colCompiler) count(o *sqlast.Operand, n *colCount) bool {
	if o == nil {
		return true
	}
	n.set = true
	switch o.Kind {
	case sqlast.OperandNumber:
		v, err := strconv.Atoi(o.Text)
		n.n = v
		return err == nil && v >= 0 && v < 1<<30
	case sqlast.OperandParam:
		n.param = 1 + c.base + o.Ordinal
		return true
	}
	return false
}

// finish records which columns the block reads.
func (b *colBlock) finish() bool {
	use := func(e *colExpr) {
		if e != nil {
			e.uses(func(slot int) { b.slots[slot].used = true })
			e.lists(func(slot int) { b.slots[slot].listed = true })
		}
	}
	b.conditions(use)
	b.rowExprs(use)
	if b.group != nil {
		for i := range len(b.group.keys.exprs) + len(b.group.aggs) {
			b.having.carry = append(b.having.carry, i)
		}
	}
	for i := range b.slots {
		if s := &b.slots[i]; s.used {
			b.sources[s.source].slots = append(b.sources[s.source].slots, i)
		}
	}
	for i, s := range b.sources {
		if s.outer && !slices.ContainsFunc(b.edges, func(e colEdge) bool { return e.on == i }) {
			return false
		}
	}
	return true
}

// conditions visits the expressions that decide which rows b joins and keeps.
func (b *colBlock) conditions(use func(*colExpr)) {
	filters := func(f *colFilter) {
		for _, e := range f.preds {
			use(e)
		}
		for _, s := range f.semis {
			for _, e := range s.outer.exprs {
				use(e)
			}
		}
	}
	for _, s := range b.sources {
		filters(&s.filter)
	}
	for i := range b.edges {
		use(b.edges[i].pred)
	}
	for i := range b.preds {
		if p := &b.preds[i]; p.semi != nil {
			for _, e := range p.semi.outer.exprs {
				use(e)
			}
		} else {
			use(p.expr)
		}
	}
}

// rowExprs visits the expressions over joined rows that end the pipeline.
func (b *colBlock) rowExprs(visit func(*colExpr)) {
	if b.group == nil {
		for _, e := range b.output.exprs {
			visit(e)
		}
		return
	}
	for _, e := range b.group.keys.exprs {
		visit(e)
	}
	for i := range b.group.aggs {
		visit(b.group.aggs[i].arg)
		visit(b.group.aggs[i].filter)
		if kept := b.group.aggs[i].kept; kept != nil {
			for _, e := range kept.exprs[1:] {
				visit(e)
			}
		}
	}
}
