package query

import (
	"fmt"
	"slices"
	"strconv"

	"github.com/thesyncim/vibedb-ext/qcell"
	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb-ext/sqlscalar"
	"github.com/thesyncim/vibejson/x/byteview"
)

type scalarSubqueryArgSlot struct {
	b   bool
	i64 int64
	num Number
	str string
}

type statementScalarSubquery struct {
	tree        *sqlast.SelectStmt
	stmt        *Statement
	exec        Exec
	exists      bool
	correlated  bool
	paramBase   int
	origParams  int
	outType     ValueType
	outRepr     OutputRepresentation
	depIndices  []int32
	bindingPos  []int
	containerOK []bool
	args        []any
	slots       []scalarSubqueryArgSlot
	cached      statementScalarValue
	cachedArena []byte
	cachedValid bool
}

type statementScalarSubqueries struct {
	entries []statementScalarSubquery
	ctx     scalarSubqueryExecContext
}

type scalarSubqueryExecContext struct {
	owner   *Statement
	parent  *Exec
	src     Source
	args    []any
	frame   *statementFrame
	options ExecOptions
}

func (r *statementScalar) compileScalarSubquery(s *Statement, expr *sqlast.ScalarExpr) (int32, error) {
	sub := expr.Subquery()
	if sub == nil {
		return 0, fmt.Errorf("query: nil scalar subquery expression")
	}
	exists := expr.IsExists()
	childLimit := uint8(2)
	if exists {
		childLimit = 1
	}

	var (
		childStmt  *Statement
		err        error
		correlated bool
		depIndices []int32
		bindingPos []int
	)
	if sub.Correlation != nil && len(sub.Correlation.Bindings) > 0 {
		correlated = true
		depIndices = make([]int32, len(sub.Correlation.Bindings))
		bindingPos = make([]int, len(sub.Correlation.Bindings))
		childOuterParams := make([]outerParamBinding, len(sub.Correlation.Bindings))
		for i := range sub.Correlation.Bindings {
			b := &sub.Correlation.Bindings[i]
			if b.Depth != 1 {
				argIdx, ok := lookupOuterParamBinding(s, b)
				if !ok {
					return 0, sqlast.NewFeatureNotSupportedError(s.text, b.Pos,
						"multi-level outer correlation inside SELECT scalar subqueries is not supported yet")
				}
				depIndices[i], bindingPos[i] = ^int32(argIdx), b.Pos
			} else {
				outerPath := &sqlast.PathExpr{Source: b.Source, Segments: b.Segments, Pos: b.Pos}
				nodeIdx, depErr := r.compileDependency(s, outerPath, sqlast.AggNone, b.Pos)
				if depErr != nil {
					return 0, depErr
				}
				depIndices[i], bindingPos[i] = r.state.Nodes[nodeIdx].Dependency, b.Pos
			}
			childOuterParams[i] = outerParamBinding{depth: b.Depth, source: b.Source, segments: b.Segments, argIdx: sub.Params + i}
		}
		cloned, cloneErr := cloneCorrelatedScalarSubquery(s.text, sub)
		if cloneErr != nil {
			return 0, cloneErr
		}
		childStmt, err = prepareTreeInContext(
			s.text, &cloned, childLimit, s.cteCatalog(), s.paramBase+sub.ParamBase, nil,
			unknownOutputPrepareMode{outerParams: childOuterParams},
		)
	} else {
		childStmt, err = prepareTreeInContext(
			s.text, sub, childLimit, s.cteCatalog(), s.paramBase+sub.ParamBase,
			s.parameterTypeHints, s.childPrepareMode(false, false),
		)
	}
	if err != nil {
		return 0, err
	}

	outType, outRepr := TypeAny, OutputJSON
	if exists {
		outType, outRepr = TypeBool, OutputSQLBool
	} else if schema := childStmt.AppendSchema(nil); len(schema) == 1 {
		outType, outRepr = schema[0].Type, schema[0].Representation
	}
	if childStmt.Table() != "" || childStmt.RequiresCatalog() {
		s.requiresCatalog = true
	}
	if r.subqueries == nil {
		r.subqueries = &statementScalarSubqueries{}
	}
	// Built in place because Exec carries a noCopy budget.
	subIdx := int32(len(r.subqueries.entries))
	r.subqueries.entries = append(r.subqueries.entries, statementScalarSubquery{
		tree: sub, stmt: childStmt, exists: exists, correlated: correlated,
		paramBase: sub.ParamBase, origParams: sub.Params,
		outType: outType, outRepr: outRepr,
		depIndices: depIndices, bindingPos: bindingPos,
	})
	entry := &r.subqueries.entries[subIdx]
	if correlated {
		entry.containerOK = correlationContainerBindings(sub)
	}
	if totalArgs := sub.Params + len(depIndices); totalArgs > 0 {
		entry.args = make([]any, totalArgs)
	}
	if len(depIndices) > 0 {
		entry.slots = make([]scalarSubqueryArgSlot, len(depIndices))
	}
	r.state.Nodes = append(r.state.Nodes, statementScalarNode{
		Kind: statementScalarSubqueryNode, Left: -1, Right: -1,
		SubqueryIndex: subIdx, Pos: expr.Pos,
	})
	return int32(len(r.state.Nodes) - 1), nil
}

func (r *statementScalar) requiresCatalog() bool {
	if r == nil || r.subqueries == nil {
		return false
	}
	for i := range r.subqueries.entries {
		if child := r.subqueries.entries[i].stmt; child != nil && (child.Table() != "" || child.RequiresCatalog()) {
			return true
		}
	}
	return false
}

func (r *statementScalar) resetSubqueryCache() {
	if r == nil || r.subqueries == nil {
		return
	}
	for i := range r.subqueries.entries {
		r.subqueries.entries[i].cachedValid = false
	}
}

func (r *statementScalar) evalScalarSubqueryNode(
	node *statementScalarNode, result *Result, row int, arena *[]byte,
) (statementScalarValue, error) {
	sub := &r.subqueries.entries[node.SubqueryIndex]
	if sub.correlated {
		return sub.runSingle(&r.subqueries.ctx, result, row, arena)
	}
	if sub.cachedValid {
		return sub.cached, nil
	}
	sub.cachedArena = sub.cachedArena[:0]
	val, err := sub.runSingle(&r.subqueries.ctx, result, row, &sub.cachedArena)
	if err != nil {
		return statementScalarValue{}, err
	}
	sub.cached, sub.cachedValid = val, true
	return val, nil
}

func (sub *statementScalarSubquery) runSingle(
	ctx *scalarSubqueryExecContext, result *Result, row int, arena *[]byte,
) (statementScalarValue, error) {
	if ctx.owner == nil || ctx.frame == nil {
		return statementScalarValue{}, fmt.Errorf("query: missing scalar subquery execution context")
	}
	if sub.paramBase < 0 || sub.paramBase+sub.origParams > len(ctx.args) {
		return statementScalarValue{}, fmt.Errorf("query: invalid scalar subquery placeholder range")
	}
	if sub.origParams > 0 {
		copy(sub.args[:sub.origParams], ctx.args[sub.paramBase:sub.paramBase+sub.origParams])
	}
	for b, depIdx := range sub.depIndices {
		if depIdx < 0 {
			sub.args[sub.origParams+b] = ctx.args[^depIdx]
			continue
		}
		val, err := bindScalarSubqueryCorrelationCell(
			result.Columns[depIdx].Cells[row], &sub.slots[b], b, sub.bindingPos[b],
			b < len(sub.containerOK) && sub.containerOK[b],
		)
		if err != nil {
			return statementScalarValue{}, err
		}
		sub.args[sub.origParams+b] = val
	}

	var nestedSource Source
	switch {
	case sub.stmt.Table() == "" && !sub.stmt.RequiresCatalog():
		nestedSource = sourceIndependentSQLSource()
	case sub.stmt.Table() == "":
		nestedSource = ctx.src
	default:
		var err error
		if nestedSource, err = ctx.src.subquerySource(ctx.owner.Table(), sub.stmt.Table()); err != nil {
			return statementScalarValue{}, err
		}
	}

	sub.exec.Options = ctx.options
	sub.exec.Options.ResultRows = -1
	sub.exec.Options.ResultBytes = -1

	defer func() {
		sub.exec.clearBorrowedViews()
		sub.stmt.releaseRelations(ctx.frame)
	}()

	cursor, err := sub.stmt.runIntoFrame(&sub.exec, nestedSource, sub.args, ctx.frame, "scalar subquery result")
	if err != nil {
		return statementScalarValue{}, err
	}
	cancel := ctx.options.Cancel
	hasFirst, err := cursor.NextWithCancel(cancel)
	if err != nil {
		return statementScalarValue{}, err
	}
	if sub.exists {
		return statementScalarValue{Value: sqlscalar.Scalar{Kind: kindBool, BVal: hasFirst}}, nil
	}
	if !hasFirst {
		return statementScalarValue{Value: sqlscalar.Scalar{Kind: kindNull}}, nil
	}
	val := copyScalarSubqueryCell(cursor.Cell(0), arena)
	hasSecond, err := cursor.NextWithCancel(cancel)
	if err != nil {
		return statementScalarValue{}, err
	}
	if hasSecond {
		return statementScalarValue{}, &CardinalityViolationError{}
	}
	return val, nil
}

func lookupOuterParamBinding(s *Statement, b *sqlast.CorrelationBinding) (int, bool) {
	if s == nil || s.nested == nil || b == nil {
		return 0, false
	}
	wantDepth := b.Depth - 1
	for i := range s.nested.outerParams {
		o := &s.nested.outerParams[i]
		if o.depth == wantDepth && o.source == b.Source && slices.Equal(o.segments, b.Segments) {
			return o.argIdx, true
		}
	}
	return 0, false
}

func bindScalarSubqueryCorrelationCell(
	cell Cell, slot *scalarSubqueryArgSlot, bindingIdx, pos int, containerOK bool,
) (any, error) {
	if containerOK && cell.Kind() == TypeJSON {
		slot.str = byteview.String(cell.JSON())
		return &slot.str, nil
	}
	switch cell.Kind() {
	case TypeNull:
		return nil, nil
	case TypeBool:
		slot.b, _ = cell.Bool()
		return &slot.b, nil
	case TypeNumber:
		if i, ok := cell.Int64(); ok {
			slot.i64 = i
			return &slot.i64, nil
		}
		slot.num = Number(string(cell.JSON()))
		return &slot.num, nil
	case TypeString:
		slot.str, _ = cell.Text()
		return &slot.str, nil
	default:
		return nil, &LateralBindingValueError{Binding: bindingIdx, Pos: pos, Kind: cell.Kind()}
	}
}

func copyScalarSubqueryCell(cell Cell, arena *[]byte) statementScalarValue {
	start := len(*arena)
	switch cell.Kind() {
	case TypeNull:
		return statementScalarValue{Value: sqlscalar.Scalar{Kind: kindNull}}
	case TypeBool:
		b, _ := cell.Bool()
		return statementScalarValue{Value: sqlscalar.Scalar{Kind: kindBool, BVal: b}}
	case TypeNumber:
		if i, ok := cell.Int64(); ok {
			*arena = strconv.AppendInt(*arena, i, 10)
			raw := (*arena)[start:len(*arena):len(*arena)]
			return statementScalarValue{
				Value: sqlscalar.Scalar{Kind: kindNumber, IsInt: true, IVal: i, Num: raw, Raw: raw},
				Cell:  qcell.Cell{Kind: qcell.KindNumber, IsInt: true, Int: i, Word: uint64(i), Raw: raw},
				Exact: true,
			}
		}
		*arena = cell.AppendJSON(*arena)
		raw := (*arena)[start:len(*arena):len(*arena)]
		return statementScalarValue{
			Value: toSScalar(classifyComputedNumber(raw)),
			Cell:  qcell.NumberCell(raw),
			Exact: true,
		}
	case TypeString:
		s, _ := cell.Text()
		*arena = append(*arena, s...)
		return statementScalarValue{Value: sqlscalar.Scalar{Kind: kindString, SVal: byteview.String((*arena)[start:len(*arena):len(*arena)])}}
	default:
		*arena = cell.AppendJSON(*arena)
		raw := (*arena)[start:len(*arena):len(*arena)]
		return statementScalarValue{
			Value: sqlscalar.Scalar{Kind: kindContainer, Raw: raw},
			Cell:  qcell.RawCell(qcell.KindContainer, raw),
			Exact: true,
		}
	}
}

func (r *statementScalar) releaseSubqueries() {
	if r == nil || r.subqueries == nil {
		return
	}
	for i := range r.subqueries.entries {
		e := &r.subqueries.entries[i]
		e.stmt.Release()
		e.exec.Release()
		e.cachedArena, e.args, e.slots = nil, nil, nil
	}
	r.subqueries = nil
}

func (r *statementScalar) resetSubqueryRelations(frame *statementFrame, discard bool) {
	if r == nil || r.subqueries == nil {
		return
	}
	for i := range r.subqueries.entries {
		e := &r.subqueries.entries[i]
		e.exec.clearBorrowedViews()
		if discard {
			e.stmt.discardRelations()
		} else {
			e.stmt.releaseRelations(frame)
		}
		e.cachedValid = false
	}
}

func (r *statementScalar) releaseSubqueryRelations(frame *statementFrame) {
	r.resetSubqueryRelations(frame, false)
}

func (r *statementScalar) discardSubqueryRelations() {
	r.resetSubqueryRelations(nil, true)
}

// --- Correlated Scalar Subquery Cloner ---------------------------------------

type scalarCorrRef struct {
	path    *sqlast.PathExpr
	binding int
	used    bool
}

type scalarSubqueryCloner struct {
	text      string
	paramBase int
	refsBuf   [8]scalarCorrRef
	refs      []scalarCorrRef
}

func (c *scalarSubqueryCloner) findRef(path *sqlast.PathExpr) int {
	for i := range c.refs {
		if c.refs[i].path == path {
			return i
		}
	}
	return -1
}

func (c *scalarSubqueryCloner) use(path *sqlast.PathExpr) int {
	if idx := c.findRef(path); idx >= 0 {
		c.refs[idx].used = true
		return c.refs[idx].binding
	}
	return 0
}

func (c *scalarSubqueryCloner) checkAllRewritten() error {
	for i := range c.refs {
		if !c.refs[i].used {
			return sqlast.NewFeatureNotSupportedError(c.text, c.refs[i].path.Pos,
				"an outer reference in this part of a correlated scalar or EXISTS subquery is not supported")
		}
	}
	return nil
}

func cloneCorrelatedScalarSubquery(src string, sub *sqlast.SelectStmt) (sqlast.SelectStmt, error) {
	if sub.Set != nil {
		pos := sub.Correlation.Pos
		if len(sub.Correlation.References) != 0 {
			pos = sub.Correlation.References[0].Path.Pos
		}
		return sqlast.SelectStmt{}, sqlast.NewFeatureNotSupportedError(src, pos,
			"a correlated scalar or EXISTS subquery over UNION/INTERSECT/EXCEPT is not supported")
	}
	c := scalarSubqueryCloner{text: src, paramBase: sub.Params}
	if len(sub.Correlation.References) <= len(c.refsBuf) {
		c.refs = c.refsBuf[:0]
	} else {
		c.refs = make([]scalarCorrRef, 0, len(sub.Correlation.References))
	}
	for i := range sub.Correlation.References {
		ref := &sub.Correlation.References[i]
		if idx := c.findRef(ref.Path); idx >= 0 {
			c.refs[idx].binding = ref.Binding
			continue
		}
		c.refs = append(c.refs, scalarCorrRef{path: ref.Path, binding: ref.Binding})
	}

	out := *sub
	out.Correlation = nil
	out.ParamBase = 0
	out.Params = sub.Params + len(sub.Correlation.Bindings)

	var err error
	if len(sub.Columns) > 0 {
		out.Columns = make([]sqlast.ResultColumn, len(sub.Columns))
		for i := range sub.Columns {
			if out.Columns[i], err = c.cloneResultColumn(&sub.Columns[i]); err != nil {
				return sqlast.SelectStmt{}, err
			}
		}
	}
	if len(sub.From) > 0 {
		out.From = make([]sqlast.TableRef, len(sub.From))
		for i := range sub.From {
			ref := sub.From[i]
			if ref.On != nil {
				onCopy := *ref.On
				if onCopy.Expr != nil {
					if onCopy.Expr, err = c.cloneExpr(onCopy.Expr); err != nil {
						return sqlast.SelectStmt{}, err
					}
				}
				ref.On = &onCopy
			}
			if ref.Function != nil {
				fn := *ref.Function
				fn.Args = make([]*sqlast.ScalarExpr, len(ref.Function.Args))
				for k, arg := range ref.Function.Args {
					if fn.Args[k], err = c.cloneScalar(arg); err != nil {
						return sqlast.SelectStmt{}, err
					}
				}
				ref.Function = &fn
			}
			out.From[i] = ref
		}
	}
	if sub.Where != nil {
		if out.Where, err = c.cloneExpr(sub.Where); err != nil {
			return sqlast.SelectStmt{}, err
		}
	}
	if sub.Having != nil {
		if out.Having, err = c.cloneExpr(sub.Having); err != nil {
			return sqlast.SelectStmt{}, err
		}
	}
	if len(sub.OrderBy) > 0 {
		out.OrderBy = make([]sqlast.OrderTerm, len(sub.OrderBy))
		for i := range sub.OrderBy {
			term := sub.OrderBy[i]
			if term.Scalar != nil {
				if term.Scalar, err = c.cloneScalar(term.Scalar); err != nil {
					return sqlast.SelectStmt{}, err
				}
			}
			out.OrderBy[i] = term
		}
	}
	if err := c.checkAllRewritten(); err != nil {
		return sqlast.SelectStmt{}, err
	}
	return out, nil
}

func (c *scalarSubqueryCloner) paramOperand(binding, pos int) sqlast.Operand {
	return sqlast.Operand{Kind: sqlast.OperandParam, Ordinal: c.paramBase + binding, Pos: pos}
}

func (c *scalarSubqueryCloner) paramScalar(binding, pos int) *sqlast.ScalarExpr {
	return &sqlast.ScalarExpr{Kind: sqlast.ScalarLiteral, Value: c.paramOperand(binding, pos), Pos: pos}
}

func (c *scalarSubqueryCloner) cloneResultColumn(col *sqlast.ResultColumn) (sqlast.ResultColumn, error) {
	out := *col
	var err error
	if col.AggFilter != nil {
		if out.AggFilter, err = c.cloneExpr(col.AggFilter); err != nil {
			return sqlast.ResultColumn{}, err
		}
	}
	if col.Scalar != nil {
		out.Scalar, err = c.cloneScalar(col.Scalar)
		return out, err
	}
	if col.Agg == sqlast.AggNone && col.Path != nil && c.findRef(col.Path) >= 0 {
		out.Path = nil
		out.Scalar = c.paramScalar(c.use(col.Path), col.Path.Pos)
	}
	return out, nil
}

func (c *scalarSubqueryCloner) cloneScalar(sc *sqlast.ScalarExpr) (*sqlast.ScalarExpr, error) {
	out, _, err := c.mapScalar(sc)
	return out, err
}

func (c *scalarSubqueryCloner) mapScalar(sc *sqlast.ScalarExpr) (*sqlast.ScalarExpr, bool, error) {
	if sc == nil {
		return nil, false, nil
	}
	if sc.Kind == sqlast.ScalarPath && sc.Path != nil && c.findRef(sc.Path) >= 0 {
		return c.paramScalar(c.use(sc.Path), sc.Pos), true, nil
	}
	return mapScalarChildren(sc, c.mapScalar, func(e *sqlast.Expr) (*sqlast.Expr, bool, error) {
		cloned, err := c.cloneExpr(e)
		return cloned, cloned != e, err
	})
}

func (c *scalarSubqueryCloner) cloneExpr(e *sqlast.Expr) (*sqlast.Expr, error) {
	if e == nil {
		return nil, nil
	}
	out := *e
	var err error
	if len(e.Kids) > 0 {
		out.Kids = make([]*sqlast.Expr, len(e.Kids))
		for i, kid := range e.Kids {
			if out.Kids[i], err = c.cloneExpr(kid); err != nil {
				return nil, err
			}
		}
	}
	if e.ScalarLeft != nil {
		if out.ScalarLeft, err = c.cloneScalar(e.ScalarLeft); err != nil {
			return nil, err
		}
	}
	if e.ScalarRight != nil {
		if out.ScalarRight, err = c.cloneScalar(e.ScalarRight); err != nil {
			return nil, err
		}
	}

	leftCorr := c.findRef(e.Path) >= 0
	rightCorr := c.findRef(e.RightPath) >= 0

	switch e.Kind {
	case sqlast.ExprCompare:
		if leftCorr && rightCorr {
			return &sqlast.Expr{
				Kind: sqlast.ExprScalarCompare, Op: e.Op, Negated: e.Negated, Column: -1,
				ScalarLeft:  c.paramScalar(c.use(e.Path), e.Path.Pos),
				ScalarRight: c.paramScalar(c.use(e.RightPath), e.RightPath.Pos),
				Pos:         e.Pos,
			}, nil
		}
		if rightCorr && e.Path != nil {
			out.RightPath = nil
			out.Value = c.paramOperand(c.use(e.RightPath), e.RightPath.Pos)
			return &out, nil
		}
		if leftCorr {
			if e.RightPath != nil {
				out.Path, out.RightPath = e.RightPath, nil
				out.Op = reverseSQLCmpOp(e.Op)
				out.Value = c.paramOperand(c.use(e.Path), e.Path.Pos)
				return &out, nil
			}
			return &sqlast.Expr{
				Kind: sqlast.ExprScalarCompare, Op: e.Op, Negated: e.Negated, Column: -1,
				ScalarLeft:  c.paramScalar(c.use(e.Path), e.Path.Pos),
				ScalarRight: operandToScalar(e.Value),
				Pos:         e.Pos,
			}, nil
		}
	case sqlast.ExprIsNull:
		if leftCorr {
			return &sqlast.Expr{
				Kind: sqlast.ExprScalarIsNull, Negated: e.Negated, Column: -1,
				ScalarLeft: c.paramScalar(c.use(e.Path), e.Path.Pos), Pos: e.Pos,
			}, nil
		}
	case sqlast.ExprLike:
		if leftCorr {
			out.Path = nil
			out.ScalarLeft = c.paramScalar(c.use(e.Path), e.Path.Pos)
			return &out, nil
		}
	case sqlast.ExprIn:
		if leftCorr && e.Subquery == nil {
			if len(e.List) == 0 {
				return &sqlast.Expr{
					Kind: sqlast.ExprConstant, Column: -1,
					Value: sqlast.Operand{Kind: sqlast.OperandBool, Bool: e.Negated, Pos: e.Pos}, Pos: e.Pos,
				}, nil
			}
			leftSc := c.paramScalar(c.use(e.Path), e.Path.Pos)
			kids := make([]*sqlast.Expr, len(e.List))
			for i, item := range e.List {
				kids[i] = &sqlast.Expr{
					Kind: sqlast.ExprScalarCompare, Op: sqlast.OpEq, Column: -1,
					ScalarLeft: leftSc, ScalarRight: operandToScalar(item), Pos: e.Pos,
				}
			}
			res := conjoinOrExprs(kids, e.Pos)
			if e.Negated {
				return &sqlast.Expr{Kind: sqlast.ExprNot, Column: -1, Kids: []*sqlast.Expr{res}, Pos: e.Pos}, nil
			}
			return res, nil
		}
	case sqlast.ExprArrayQuant:
		if leftCorr {
			out.Path = nil
			if e.ScalarRight != nil {
				out.ScalarLeft = c.paramScalar(c.use(e.Path), e.Path.Pos)
				return &out, nil
			}
			out.ScalarRight = c.paramScalar(c.use(e.Path), e.Path.Pos)
			if out.ScalarLeft == nil {
				out.ScalarLeft = operandToScalar(e.Value)
				out.Value = sqlast.Operand{}
			}
			return &out, nil
		}
	}
	return &out, nil
}

func conjoinOrExprs(kids []*sqlast.Expr, pos int) *sqlast.Expr {
	if len(kids) == 1 {
		return kids[0]
	}
	return &sqlast.Expr{Kind: sqlast.ExprOr, Column: -1, Kids: kids, Pos: pos}
}

func reverseSQLCmpOp(op sqlast.CmpOp) sqlast.CmpOp {
	switch op {
	case sqlast.OpLt:
		return sqlast.OpGt
	case sqlast.OpLe:
		return sqlast.OpGe
	case sqlast.OpGt:
		return sqlast.OpLt
	case sqlast.OpGe:
		return sqlast.OpLe
	default:
		return op
	}
}

// correlationContainerBindings marks each binding whose every reference reads
// it as a whole array (FROM function argument or ANY/ALL(path)).
func correlationContainerBindings(sub *sqlast.SelectStmt) []bool {
	if sub == nil || sub.Correlation == nil {
		return nil
	}
	var inArgsBuf [8]*sqlast.PathExpr
	inArgs := inArgsBuf[:0]
	recordScalar := func(sc *sqlast.ScalarExpr) bool {
		if sc.Path != nil {
			inArgs = append(inArgs, sc.Path)
		}
		return false
	}
	recordArray := func(e *sqlast.Expr) bool {
		if e.Kind == sqlast.ExprArrayQuant && e.ScalarRight == nil && e.Path != nil {
			inArgs = append(inArgs, e.Path)
		}
		return false
	}
	for i := range sub.From {
		if fn := sub.From[i].Function; fn != nil {
			for _, arg := range fn.Args {
				walkScalarExpr(arg, recordScalar, nil)
			}
		}
		if on := sub.From[i].On; on != nil {
			walkExprTree(on.Expr, nil, recordArray)
		}
	}
	walkExprTree(sub.Where, nil, recordArray)
	walkExprTree(sub.Having, nil, recordArray)
	if len(inArgs) == 0 {
		return nil
	}
	ok := make([]bool, len(sub.Correlation.Bindings))
	var seenBuf [8]bool
	seen := seenBuf[:0]
	if len(ok) <= len(seenBuf) {
		seen = seenBuf[:len(ok)]
	} else {
		seen = make([]bool, len(ok))
	}
	for _, ref := range sub.Correlation.References {
		if ref.Binding < 0 || ref.Binding >= len(ok) {
			continue
		}
		inArg := slices.Contains(inArgs, ref.Path)
		if !seen[ref.Binding] {
			seen[ref.Binding], ok[ref.Binding] = true, inArg
		} else if !inArg {
			ok[ref.Binding] = false
		}
	}
	return ok
}

// existsTruth lowers an EXISTS predicate to the truth of its boolean scalar
// subquery so it evaluates per row wherever scalar predicates do.
func existsTruth(expr *sqlast.Expr) *sqlast.Expr {
	holder := *expr
	holder.Negated = false
	value := &sqlast.ScalarExpr{
		Kind:  sqlast.ScalarSubquery,
		Whens: []sqlast.ScalarWhen{{Predicate: &holder, Pos: expr.Pos}},
		Pos:   expr.Pos,
	}
	truth := &sqlast.Expr{Kind: sqlast.ExprScalarTruth, Column: -1, ScalarLeft: value, Pos: expr.Pos}
	if expr.Negated {
		return &sqlast.Expr{Kind: sqlast.ExprNot, Column: -1, Kids: []*sqlast.Expr{truth}, Pos: expr.Pos}
	}
	return truth
}
