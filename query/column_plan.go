package query

import (
	"slices"
	"strconv"
	"strings"

	sqlast "github.com/thesyncim/vibedb/sql"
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

// colCompiler compiles one SELECT and the queries inside it.
type colCompiler struct {
	block *colBlock
	tree  *sqlast.SelectStmt
	depth int
	base  int                                             // the number of the first placeholder of tree
	outer map[*sqlast.PathExpr]*sqlast.CorrelationBinding // paths of the enclosing query
	keys  []*colExpr                                      // the grouping keys, once compiled
	post  bool                                            // over groups rather than rows

	windows *colWindows // once a window function is met
	starred bool        // the select list has a star, so its positions differ

	outermost bool // its rows are the statement's result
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
		t.Distinct && !t.DistinctGrouped || c.depth > colNesting {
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
	if p == nil || c.post || c.outer[p] != nil || p.JSONStep || len(p.Segments) != 1 || p.Segments[0].IsIndex ||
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
		if x == nil || y == nil || !colUnify(x, y) {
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

// colUnify reports whether two expressions compare, giving an untyped NULL the
// other's type.
func colUnify(x, y *colExpr) bool {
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
	switch strings.ToLower(e.Value.Text) {
	case "length", "char_length", "character_length":
		out.op = colOpLength
	case "octet_length":
		out.op = colOpOctets
	case "upper":
		out.op, out.typ = colOpUpper, x.typ
	case "lower":
		out.op, out.typ = colOpLower, x.typ
	case "abs":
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

func (c *colCompiler) compare(op sqlast.CmpOp, x, y *colExpr) *colExpr {
	if x == nil || y == nil || !colUnify(x, y) {
		return nil
	}
	if x.op == colOpConst && y.op != colOpConst {
		x, y = y, x
		switch op {
		case sqlast.OpLt:
			op = sqlast.OpGt
		case sqlast.OpLe:
			op = sqlast.OpGe
		case sqlast.OpGt:
			op = sqlast.OpLt
		case sqlast.OpGe:
			op = sqlast.OpLe
		}
	}
	return &colExpr{op: colOpCompare, cmp: op, typ: colType{kind: colBool}, kids: []*colExpr{x, y}}
}

// subject compiles the left side of a predicate's leaf.
func (c *colCompiler) subject(e *sqlast.Expr) *colExpr {
	if e.Agg != sqlast.AggNone {
		return c.aggregate(e.Agg, e.AggDistinct, e.Path, nil, nil, false)
	}
	if c.post {
		return c.key(func(p *colCompiler) *colExpr { return p.path(e.Path) })
	}
	return c.path(e.Path)
}

// predicate compiles a condition. Subquery memberships are where's to compile.
func (c *colCompiler) predicate(e *sqlast.Expr) *colExpr {
	if e == nil {
		return nil
	}
	boolean := colType{kind: colBool}
	switch e.Kind {
	case sqlast.ExprAnd, sqlast.ExprOr:
		out := &colExpr{op: colOpAnd, typ: boolean}
		if e.Kind == sqlast.ExprOr {
			out.op = colOpOr
		}
		for _, kid := range e.Kids {
			x := c.predicate(kid)
			if x == nil {
				return nil
			}
			out.kids = append(out.kids, x)
		}
		return out
	case sqlast.ExprNot:
		x := c.predicate(e.Kids[0])
		if x == nil {
			return nil
		}
		return &colExpr{op: colOpNot, typ: boolean, kids: []*colExpr{x}}
	case sqlast.ExprConstant:
		if e.Value.Kind != sqlast.OperandBool {
			return nil
		}
		return colConst(boolean, colBit(e.Value.Bool != e.Negated))
	case sqlast.ExprCompare:
		x := c.subject(e)
		if x == nil {
			return nil
		}
		switch {
		case e.RightPath != nil:
			if c.post {
				return nil
			}
			return c.compare(e.Op, x, c.path(e.RightPath))
		case e.Subquery != nil:
			return c.compare(e.Op, x, c.single(e.Subquery))
		}
		return c.compare(e.Op, x, c.operand(&e.Value, x.typ))
	case sqlast.ExprScalarCompare:
		x, y := c.pair(e.ScalarLeft, e.ScalarRight, colType{})
		return c.compare(e.Op, x, y)
	case sqlast.ExprIsNull:
		if x := c.subject(e); x != nil {
			return &colExpr{op: colOpIsNull, typ: boolean, negated: e.Negated, kids: []*colExpr{x}}
		}
	case sqlast.ExprScalarIsNull:
		if x := c.scalar(e.ScalarLeft, colType{}); x != nil {
			return &colExpr{op: colOpIsNull, typ: boolean, negated: e.Negated, kids: []*colExpr{x}}
		}
	case sqlast.ExprScalarTruth:
		if x := c.scalar(e.ScalarLeft, boolean); x != nil && x.typ.kind == colBool {
			return x
		}
	case sqlast.ExprBetween:
		x := c.subject(e)
		if x == nil || len(e.List) != 2 {
			return nil
		}
		low := c.compare(sqlast.OpGe, x, c.operand(&e.List[0], x.typ))
		high := c.compare(sqlast.OpLe, x, c.operand(&e.List[1], x.typ))
		if low == nil || high == nil {
			return nil
		}
		out := &colExpr{op: colOpAnd, typ: boolean, kids: []*colExpr{low, high}}
		if e.Negated {
			out = &colExpr{op: colOpNot, typ: boolean, kids: []*colExpr{out}}
		}
		return out
	case sqlast.ExprIn:
		x := c.subject(e)
		if x == nil || e.Subquery != nil || len(e.List) == 0 || len(e.List) > 32 ||
			x.typ.kind != colText && !x.typ.integral() {
			return nil
		}
		out := &colExpr{op: colOpIn, typ: boolean, negated: e.Negated, kids: []*colExpr{x}}
		for i := range e.List {
			if e.List[i].Kind == sqlast.OperandParam {
				return nil
			}
			y := c.operand(&e.List[i], x.typ)
			if y == nil || !colUnify(x, y) {
				return nil
			}
			out.list = append(out.list, *y)
		}
		return out
	case sqlast.ExprLike:
		x := c.subject(e)
		if x == nil || x.typ.kind != colText || e.Insensitive || e.Value.Kind != sqlast.OperandString ||
			strings.Contains(e.Value.Text, `\`) {
			return nil
		}
		out := &colExpr{op: colOpLike, typ: boolean, negated: e.Negated, kids: []*colExpr{x}}
		out.like.compile(e.Value.Text)
		return out
	}
	return nil
}

// where splits e into conditions and places each as early as it may run. on is
// the LEFT JOIN that e belongs to, or -1.
func (c *colCompiler) where(e *sqlast.Expr, on int) bool {
	if e == nil {
		return true
	}
	switch {
	case e.Kind == sqlast.ExprAnd:
		for _, kid := range e.Kids {
			if !c.where(kid, on) {
				return false
			}
		}
		return true
	case e.Kind == sqlast.ExprExists && !e.Negated:
		return c.semi(e.Subquery, nil, false, on)
	case e.Kind == sqlast.ExprNot && e.Kids[0].Kind == sqlast.ExprExists:
		return c.semi(e.Kids[0].Subquery, nil, true, on)
	case e.Kind == sqlast.ExprIn && e.Subquery != nil:
		return !e.Negated && c.semi(e.Subquery, e.Path, false, on)
	}
	return c.condition(c.predicate(e), on)
}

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
		if !colKeyable(x.typ) || !colKeyable(inner.typ) || !colUnify(x, inner) {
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
		nested.outer = make(map[*sqlast.PathExpr]*sqlast.CorrelationBinding)
		for _, ref := range tree.Correlation.References {
			binding := &tree.Correlation.Bindings[ref.Binding]
			if binding.Depth != 1 || len(binding.Segments) != 1 || binding.Segments[0].IsIndex {
				return false
			}
			nested.outer[ref.Path] = binding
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
				if nested.outer[inner] != nil {
					inner, outer = outer, inner
				}
				if binding := nested.outer[outer]; binding != nil {
					x := c.column(binding.Source, binding.Segments[0].Key, outer.Type)
					y := nested.path(inner)
					if e.Op != sqlast.OpEq || x == nil || y == nil || !colKeyable(x.typ) || !colUnify(x, y) {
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
		len(p.Segments) != 0 || p.JSONStep || c.outer[p] != nil || p.Source < 0 || p.Source >= len(c.block.sources) {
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
