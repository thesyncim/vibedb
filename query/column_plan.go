package query

import (
	"github.com/thesyncim/vibedb-ext/sqlscalar"
	"slices"
	"strconv"
	"strings"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibejson/x/byteview"
)

// colSlot is one column of a block's rows before grouping.
type colSlot struct {
	source int
	path   string // a JSON pointer, for a table
	output int    // the select-list position, for a derived table
	typ    colType
	used   bool
	key    bool // a join, grouping or membership key by itself
	listed bool // some expression reads its dictionary; see colLines
	need   int  // the last pipeline stage that reads it; see colBlock.arrange
}

// colSource is one FROM item.
type colSource struct {
	table string
	name  string      // its alias
	query *colBlock   // of a derived table or CTE
	more  []*colBlock // the other operands of a set operation
	// operand holds the number of the one whose rows are being read.
	operand colVec
	reading *colBlock
	pass    func(*colBatch) error
	// nullable is set for the right side of a LEFT JOIN, whose rows WHERE
	// must not filter before the join.
	nullable bool
	outer    bool
	filter   colFilter
	slots    []int
	scan     colScan
	rows     int
	derived  colBatch
	lower    []byte // the keys a worker reads
	upper    []byte
	picked   []colGather

	run      *colRun
	block    *colBlock
	emit     func(*colBatch) error
	filtered func(*colBatch) error
}

// colEdge equates an expression of one source with one of another.
type colEdge struct {
	left, right *colExpr
	sources     [2]int
	on          int // the LEFT JOIN whose condition holds it, or -1
	pred        *colExpr
	placed      bool
}

// colPred is a condition that reads several sources, or one only after a join.
type colPred struct {
	expr    *colExpr
	semi    *colSemi
	sources uint64
	final   bool // applies after every join
	placed  bool
}

// colCount is a LIMIT or OFFSET.
type colCount struct {
	set   bool
	n     int
	param int // 1 + its placeholder
}

// colBlock is one SELECT compiled to run over columns.
type colBlock struct {
	slots   []colSlot
	sources []*colSource
	edges   []colEdge
	preds   []colPred
	group   *colGrouping // nil without grouping or aggregates
	having  colFilter
	output  colOutput
	late    []colLate   // columns of the result read once its rows are known
	shown   []int       // unless nil, per result column its output, or -1 if late
	windows *colWindows // of a block that adds them to the rows of its source
	width   int         // the select list's length
	names   []string
	limit   colCount
	offset  colCount
	scalars []*colBlock // single-value subqueries
	semis   []*colSemi
	params  []*colExpr // constants to bind
	reads   []*colExpr // constants read from scalars

	plan   *colPlan // of the outermost block
	run    *colRun
	driver *colSource
	steps  []colJoin
	order  []int
	sink   func(*colBatch) error
	drive  func(*colBatch) error
	keep   func(*colBatch) error
}

type outerBindingEntry struct {
	path    *sqlast.PathExpr
	binding *sqlast.CorrelationBinding
}

// colCompiler compiles one SELECT and the queries inside it.
type colCompiler struct {
	block *colBlock
	tree  *sqlast.SelectStmt
	depth int
	base  int                 // the number of the first placeholder of tree
	outer []outerBindingEntry // paths of the enclosing query
	keys  []*colExpr          // the grouping keys, once compiled
	post  bool                // over groups rather than rows

	windows *colWindows // once a window function is met
	starred bool        // the select list has a star, so its positions differ

	outermost bool // its rows are the statement's result
}

func (c *colCompiler) outerBinding(p *sqlast.PathExpr) *sqlast.CorrelationBinding {
	for i := range c.outer {
		if c.outer[i].path == p {
			return c.outer[i].binding
		}
	}
	return nil
}

// compileColumnPlan returns a plan for tree, or nil when tree needs something
// column plans do not do.
func compileColumnPlan(tree *sqlast.SelectStmt) *colBlock {
	if tree.Set == nil && len(tree.From) == 0 {
		return nil
	}
	c := colCompiler{tree: tree, base: tree.ParamBase, outermost: true}
	if !c.compile() {
		return nil
	}
	return c.block
}

// colNesting is how deep the SELECTs of a plan may nest.
const colNesting = 8

func (c *colCompiler) compile() bool {
	t := c.tree
	if t.Set != nil {
		return c.depth <= colNesting && c.set()
	}
	if len(t.From) == 0 || len(t.From) > 32 || t.LockMode != 0 ||
		t.Distinct && !t.DistinctGrouped || t.FetchWithTies() || c.depth > colNesting {
		return false
	}
	if x := t.Extensions; x != nil && (len(x.DistinctOn) != 0 || x.AsOf != nil || len(x.LockTables) != 0) {
		return false
	}
	if t.With != nil {
		for i := range t.With.CTEs {
			if cte := &t.With.CTEs[i]; cte.MutationSQL != "" || cte.Recursive.Anchor != nil || cte.ColumnArityDeferred {
				return false
			}
		}
	}
	c.block = &colBlock{}
	if !c.from() || !c.where(t.Where, -1) || !c.grouping() || !c.selectList() || !c.having() || !c.orderBy() {
		return false
	}
	if c.windows != nil {
		if !c.block.finish() {
			return false
		}
		c.block = c.windows.block
	}
	return c.count(t.Limit, &c.block.limit) && c.count(t.Offset, &c.block.offset) && c.postpone() && c.block.finish()
}

func (c *colCompiler) from() bool {
	b := c.block
	for i := range c.tree.From {
		ref := &c.tree.From[i]
		s := &colSource{table: ref.Name, name: ref.Alias}
		switch ref.Kind {
		case sqlast.RelationTable:
			if ref.UnresolvedCTE.Kind != sqlast.CTEReferenceNone {
				return false
			}
		case sqlast.RelationDerived, sqlast.RelationCTE:
			if ref.Lateral != nil || ref.Query == nil {
				return false
			}
			if s.query = c.query(ref.Query); s.query == nil || !c.outputNames(ref, s.query) {
				return false
			}
		default:
			return false
		}
		switch ref.Join {
		case sqlast.JoinNone, sqlast.JoinInner, sqlast.JoinCross:
		case sqlast.JoinLeft:
			s.nullable, s.outer = true, true
		default:
			return false
		}
		b.sources = append(b.sources, s)
	}
	for i := range c.tree.From {
		on := c.tree.From[i].On
		if on == nil {
			continue
		}
		join := -1
		if b.sources[i].outer {
			join = i
		}
		if on.Expr != nil {
			if !c.where(on.Expr, join) {
				return false
			}
			continue
		}
		if len(on.Keys) == 0 {
			return false
		}
		for _, key := range on.Keys {
			l, r := c.path(key.Left), c.path(key.Right)
			if l == nil || r == nil || !c.condition(c.compare(sqlast.OpEq, l, r), join) {
				return false
			}
		}
	}
	return true
}

// query compiles a nested SELECT that reads nothing of this one.
func (c *colCompiler) query(tree *sqlast.SelectStmt) *colBlock {
	if tree.Correlation != nil {
		return nil
	}
	nested := colCompiler{tree: tree, depth: c.depth + 1, base: c.base + tree.ParamBase}
	if !nested.compile() {
		return nil
	}
	return nested.block
}

func (c *colCompiler) outputNames(ref *sqlast.TableRef, b *colBlock) bool {
	for i := range ref.Query.Columns {
		column := &ref.Query.Columns[i]
		if p := column.Path; p != nil && len(p.Segments) == 0 && column.Agg == sqlast.AggNone && column.Alias == "" {
			from := b
			if b.windows != nil {
				from = b.windows.inner
			}
			for _, name := range from.sources[p.Source].query.names {
				if slices.Contains(b.names, name) {
					return false
				}
				b.names = append(b.names, name)
			}
			continue
		}
		name := column.Alias
		if name == "" {
			if column.Path != nil && column.Agg == sqlast.AggNone && len(column.Path.Segments) == 1 {
				name = column.Path.Segments[0].Key
			} else {
				return false
			}
		}
		if slices.Contains(b.names, name) {
			return false
		}
		b.names = append(b.names, name)
	}
	if ref.Kind == sqlast.RelationCTE {
		if c.tree.With == nil {
			return false
		}
		for i := range c.tree.With.CTEs {
			if cte := &c.tree.With.CTEs[i]; cte.Query == ref.Query && len(cte.Columns) != 0 {
				return false
			}
		}
	}
	return true
}

func colTypeOf(t sqlast.SQLType) colType {
	switch t {
	case sqlast.SQLTypeBool:
		return colType{kind: colBool}
	case sqlast.SQLTypeInt2:
		return colType{kind: colInt, width: 2}
	case sqlast.SQLTypeInt4:
		return colType{kind: colInt, width: 4}
	case sqlast.SQLTypeInt8:
		return colType{kind: colInt, width: 8}
	case sqlast.SQLTypeText:
		return colType{kind: colText}
	}
	return colType{kind: colSpell}
}

// path compiles a column reference, and returns nil for any other path.
func (c *colCompiler) path(p *sqlast.PathExpr) *colExpr {
	if p == nil || c.post || c.outerBinding(p) != nil || p.JSONStep || len(p.Segments) != 1 || p.Segments[0].IsIndex ||
		p.Source < 0 || p.Source >= len(c.block.sources) {
		return nil
	}
	return c.column(p.Source, p.Segments[0].Key, p.Type)
}

func (c *colCompiler) column(source int, key string, typ sqlast.SQLType) *colExpr {
	b := c.block
	slot := colSlot{source: source}
	if q := b.sources[source].query; q != nil {
		slot.output = slices.Index(q.names, key)
		if slot.output < 0 {
			return nil
		}
		slot.typ = q.output.exprs[slot.output].typ
		slot.path = key
	} else {
		if typ == sqlast.SQLTypeUnknown {
			return nil
		}
		slot.typ = colTypeOf(typ)
		slot.path = colPointer(key)
	}
	return c.slot(slot)
}

func colPointer(key string) string {
	if !strings.ContainsAny(key, "~/") {
		return "/" + key
	}
	return "/" + strings.NewReplacer("~", "~0", "/", "~1").Replace(key)
}

// slot returns a reference to slot, which it adds to the block unless there.
func (c *colCompiler) slot(slot colSlot) *colExpr {
	b := c.block
	for i := range b.slots {
		if b.slots[i].source == slot.source && b.slots[i].path == slot.path {
			return &colExpr{op: colOpSlot, slot: i, typ: b.slots[i].typ}
		}
	}
	b.slots = append(b.slots, slot)
	return &colExpr{op: colOpSlot, slot: len(b.slots) - 1, typ: slot.typ}
}

func colConst(typ colType, v int64) *colExpr {
	return &colExpr{op: colOpConst, typ: typ, out: colVec{ints: []int64{v}, constant: true}}
}

func colTextConst(s string) *colExpr {
	e := colConst(colType{kind: colText}, 0)
	e.out.dict = []colString{{text: byteview.Bytes(s)}}
	return e
}

func (e *colExpr) setNull() {
	e.konstN = true
	e.out = colVec{ints: []int64{0}, nulls: []bool{true}, aux: []int64{1}, dict: []colString{{}}, constant: true}
}

func colNullConst(typ colType) *colExpr {
	e := &colExpr{op: colOpConst, typ: typ}
	e.setNull()
	return e
}

func colIntType(v int64) colType {
	if int64(int32(v)) == v {
		return colType{kind: colInt, width: 4}
	}
	return colType{kind: colInt, width: 8}
}

// operand compiles a constant. A quoted literal and a placeholder take the
// type of what they meet.
func (c *colCompiler) operand(o *sqlast.Operand, meets colType) *colExpr {
	switch o.Kind {
	case sqlast.OperandNull:
		return colNullConst(meets)
	case sqlast.OperandBool:
		return colConst(colType{kind: colBool}, colBit(o.Bool))
	case sqlast.OperandNumber:
		v, err := strconv.ParseInt(o.Text, 10, 64)
		if err != nil {
			return nil
		}
		return colConst(colIntType(v), v)
	case sqlast.OperandString:
		if o.Type != sqlast.SQLTypeUnknown && o.Type != sqlast.SQLTypeText {
			return nil
		}
		switch meets.kind {
		case colText, colNull:
			return colTextConst(o.Text)
		case colInt, colNum:
			if v, err := strconv.ParseInt(o.Text, 10, 64); err == nil && o.Type == sqlast.SQLTypeUnknown {
				return colConst(meets, v)
			}
		}
	case sqlast.OperandParam:
		if meets.kind != colInt && meets.kind != colText && meets.kind != colBool && meets.kind != colNum {
			return nil
		}
		e := colConst(meets, 0)
		e.param = 1 + c.base + o.Ordinal
		e.out.dict, e.out.nulls = make([]colString, 1), nil
		c.block.params = append(c.block.params, e)
		return e
	}
	return nil
}

// scalar compiles a computed expression.
func (c *colCompiler) scalar(e *sqlast.ScalarExpr, meets colType) *colExpr {
	if e == nil {
		return nil
	}
	if c.post {
		if key := c.key(func(p *colCompiler) *colExpr { return p.scalar(e, meets) }); key != nil {
			return key
		}
	}
	switch e.Kind {
	case sqlast.ScalarPath:
		return c.path(e.Path)
	case sqlast.ScalarNull:
		return colNullConst(meets)
	case sqlast.ScalarLiteral:
		return c.operand(&e.Value, meets)
	case sqlast.ScalarAggregate:
		if len(e.Whens) != 0 || e.Value.Text != "" {
			return nil
		}
		return c.aggregate(e.Agg, e.TypedConstant, e.Path, e.Left, e.Right.Predicate(), false)
	case sqlast.ScalarUnary:
		x := c.scalar(e.Left, colType{})
		if x == nil || x.typ.kind != colInt {
			return nil
		}
		if e.Op == sqlast.ScalarPositive {
			return x
		}
		return &colExpr{op: colOpNegate, typ: x.typ, kids: []*colExpr{x}}
	case sqlast.ScalarBinary:
		return c.binary(e, meets)
	case sqlast.ScalarCast:
		return c.cast(e)
	case sqlast.ScalarCase:
		return c.caseOf(e, meets)
	case sqlast.ScalarFunc:
		return c.function(e)
	case sqlast.ScalarPredicate:
		return c.predicate(e.Predicate())
	case sqlast.ScalarSubquery:
		return c.single(e.Subquery())
	}
	return nil
}

func (c *colCompiler) binary(e *sqlast.ScalarExpr, meets colType) *colExpr {
	op := colOpAdd
	switch e.Op {
	case sqlast.ScalarAdd:
	case sqlast.ScalarSubtract:
		op = colOpSubtract
	case sqlast.ScalarMultiply:
		op = colOpMultiply
	case sqlast.ScalarDivide:
		op = colOpDivide
	case sqlast.ScalarModulo:
		op = colOpModulo
	case sqlast.ScalarCoalesce, sqlast.ScalarNullIf:
		x, y := c.pair(e.Left, e.Right, meets)
		if x == nil || y == nil || !x.unify(y) {
			return nil
		}
		out := &colExpr{op: colOpCoalesce, typ: colWiden(x.typ, y.typ), kids: []*colExpr{x, y}}
		if e.Op == sqlast.ScalarNullIf {
			if out.op, out.typ = colOpNullIf, x.typ; x.typ.kind == colAvg {
				return nil
			}
		}
		return out
	default:
		return nil
	}
	x, y := c.scalar(e.Left, colType{}), c.scalar(e.Right, colType{})
	if x == nil || y == nil || x.typ.kind != colInt || y.typ.kind != colInt {
		return nil
	}
	return &colExpr{op: op, typ: colWiden(x.typ, y.typ), kids: []*colExpr{x, y}}
}

func colWiden(a, b colType) colType {
	if a.kind == colNull || b.kind == colNum {
		return b
	}
	if a.kind == colInt && b.kind == colInt {
		a.width = max(a.width, b.width)
	}
	return a
}

// unify reports whether two expressions compare, giving an untyped NULL the
// other's type.
func (x *colExpr) unify(y *colExpr) bool {
	if x.typ.kind == colNull {
		x.typ = y.typ
	}
	if y.typ.kind == colNull {
		y.typ = x.typ
	}
	a, b := x.typ, y.typ
	return a.kind != colNull && a.kind != colSpell &&
		(a.kind == b.kind || a.integral() && b.integral() ||
			a.kind == colAvg && b.integral() || a.integral() && b.kind == colAvg)
}

// pair compiles two operands, each giving the other's literals a type.
func (c *colCompiler) pair(l, r *sqlast.ScalarExpr, meets colType) (*colExpr, *colExpr) {
	untyped := func(e *sqlast.ScalarExpr) bool {
		return e != nil && (e.Kind == sqlast.ScalarNull || e.Kind == sqlast.ScalarLiteral)
	}
	if untyped(l) && !untyped(r) {
		y := c.scalar(r, meets)
		if y == nil {
			return nil, nil
		}
		return c.scalar(l, y.typ), y
	}
	x := c.scalar(l, meets)
	if x == nil {
		return nil, nil
	}
	return x, c.scalar(r, x.typ)
}

func (c *colCompiler) cast(e *sqlast.ScalarExpr) *colExpr {
	if e.TypedConstant || e.Cast != sqlast.ScalarCastNumeric {
		return nil
	}
	width := uint8(0)
	switch e.CastHint {
	case sqlast.ScalarCastHintInt2:
		width = 2
	case sqlast.ScalarCastHintInt4:
		width = 4
	case sqlast.ScalarCastHintInt8:
		width = 8
	default:
		return nil
	}
	x := c.scalar(e.Left, colType{})
	if x == nil {
		return nil
	}
	out := &colExpr{op: colOpResize, typ: colType{kind: colInt, width: width}, kids: []*colExpr{x}}
	switch x.typ.kind {
	case colInt, colNum:
		return out
	case colAvg:
		out.op = colOpRound
		return out
	}
	return nil
}

func (c *colCompiler) caseOf(e *sqlast.ScalarExpr, meets colType) *colExpr {
	out := &colExpr{op: colOpCase}
	var valuesBuf [8]*colExpr
	values := valuesBuf[:0]
	for i := range e.Whens {
		arm := &e.Whens[i]
		var cond *colExpr
		if e.Left != nil {
			x, y := c.pair(e.Left, arm.Match, colType{})
			if x == nil || y == nil {
				return nil
			}
			cond = c.compare(sqlast.OpEq, x, y)
		} else {
			cond = c.predicate(arm.Predicate)
		}
		if cond == nil {
			return nil
		}
		out.kids = append(out.kids, cond, nil)
	}
	for i := 0; i <= len(e.Whens); i++ {
		from := e.Else
		if i < len(e.Whens) {
			from = e.Whens[i].Result
		}
		value := colNullConst(meets)
		if from != nil {
			value = c.scalar(from, meets)
		}
		if value == nil {
			return nil
		}
		values = append(values, value)
		if out.typ.kind != colNull && value.typ.kind != colNull &&
			!(out.typ.kind == value.typ.kind || out.typ.integral() && value.typ.integral()) {
			return nil
		}
		out.typ = colWiden(out.typ, value.typ)
	}
	if out.typ.kind == colNull || out.typ.kind == colSpell || out.typ.kind == colAvg {
		return nil
	}
	for i := range e.Whens {
		out.kids[2*i+1] = values[i]
	}
	out.kids = append(out.kids, values[len(e.Whens)])
	return out
}

func (c *colCompiler) function(e *sqlast.ScalarExpr) *colExpr {
	if len(e.Whens) != 1 {
		return nil
	}
	x := c.scalar(e.Whens[0].Result, colType{})
	if x == nil {
		return nil
	}
	out := &colExpr{kids: []*colExpr{x}, typ: colType{kind: colInt, width: 4}}
	name := e.Value.Text
	switch {
	case sqlscalar.EqualFoldASCII(name, "length"), sqlscalar.EqualFoldASCII(name, "char_length"), sqlscalar.EqualFoldASCII(name, "character_length"):
		out.op = colOpLength
	case sqlscalar.EqualFoldASCII(name, "octet_length"):
		out.op = colOpOctets
	case sqlscalar.EqualFoldASCII(name, "upper"):
		out.op, out.typ = colOpUpper, x.typ
	case sqlscalar.EqualFoldASCII(name, "lower"):
		out.op, out.typ = colOpLower, x.typ
	case sqlscalar.EqualFoldASCII(name, "abs"):
		if out.op, out.typ = colOpAbs, x.typ; x.typ.kind == colInt {
			return out
		}
		return nil
	default:
		return nil
	}
	if x.typ.kind != colText {
		return nil
	}
	return out
}

// single compiles a subquery that yields one value.
func (c *colCompiler) single(tree *sqlast.SelectStmt) *colExpr {
	if tree == nil || len(tree.Columns) != 1 {
		return nil
	}
	q := c.query(tree)
	if q == nil {
		return nil
	}
	typ := q.output.exprs[0].typ
	if typ.kind == colSpell {
		return nil
	}
	c.block.scalars = append(c.block.scalars, q)
	e := colConst(typ, 0)
	e.scalar = q
	c.block.reads = append(c.block.reads, e)
	return e
}
