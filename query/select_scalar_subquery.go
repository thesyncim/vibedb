package query

import (
	"fmt"
	"strconv"

	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibejson/x/byteview"
)

type scalarSubqueryArgSlot struct {
	b   bool
	i64 int64
	num Number
	str string
}

type statementScalarSubquery struct {
	tree *sqlast.SelectStmt
	stmt *Statement
	exec Exec
	// exists evaluates EXISTS (subquery): TRUE when a row is produced.
	exists     bool
	correlated bool
	paramBase  int
	origParams int
	outType    ValueType
	outRepr    OutputRepresentation

	depIndices []int32
	bindingPos []int
	// containerOK marks bindings read only as FROM function arguments
	// (unnest), which may carry an array value into the child.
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

func (r *statementScalar) compileScalarSubquery(
	s *Statement,
	expr *sqlast.ScalarExpr,
) (int32, error) {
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
					return 0, sqlast.NewFeatureNotSupportedError(
						s.text, b.Pos,
						"multi-level outer correlation inside SELECT scalar subqueries is not supported yet",
					)
				}
				depIndices[i] = ^int32(argIdx)
				bindingPos[i] = b.Pos
			} else {
				outerPath := &sqlast.PathExpr{
					Source:   b.Source,
					Segments: b.Segments,
					Pos:      b.Pos,
				}
				nodeIdx, depErr := r.compileDependency(s, outerPath, sqlast.AggNone, b.Pos)
				if depErr != nil {
					return 0, depErr
				}
				depIndices[i] = r.nodes[nodeIdx].dependency
				bindingPos[i] = b.Pos
			}
			childOuterParams[i] = outerParamBinding{
				depth:    b.Depth,
				source:   b.Source,
				segments: b.Segments,
				argIdx:   sub.Params + i,
			}
		}
		cloned, cloneErr := cloneCorrelatedScalarSubquery(s.text, sub)
		if cloneErr != nil {
			return 0, cloneErr
		}
		childStmt, err = prepareTreeInContext(
			s.text, &cloned, childLimit, s.cteCatalog(),
			s.paramBase+sub.ParamBase, nil,
			unknownOutputPrepareMode{outerParams: childOuterParams},
		)
	} else {
		childStmt, err = prepareTreeInContext(
			s.text, sub, childLimit, s.cteCatalog(),
			s.paramBase+sub.ParamBase, s.parameterTypeHints,
			s.childPrepareMode(false, false),
		)
	}
	if err != nil {
		return 0, err
	}

	outType := TypeAny
	outRepr := OutputJSON
	if exists {
		outType, outRepr = TypeBool, OutputSQLBool
	} else if schema := childStmt.AppendSchema(nil); len(schema) == 1 {
		outType = schema[0].Type
		outRepr = schema[0].Representation
	}

	totalArgs := sub.Params + len(depIndices)
	if childStmt.Table() != "" || childStmt.RequiresCatalog() {
		s.requiresCatalog = true
	}
	if r.subqueries == nil {
		r.subqueries = &statementScalarSubqueries{}
	}
	// The entry embeds an Exec (which carries a noCopy budget), so it is
	// built in place in the slice instead of being copied in from a local.
	subIdx := int32(len(r.subqueries.entries))
	r.subqueries.entries = append(r.subqueries.entries, statementScalarSubquery{
		tree:       sub,
		stmt:       childStmt,
		exists:     exists,
		correlated: correlated,
		paramBase:  sub.ParamBase,
		origParams: sub.Params,
		outType:    outType,
		outRepr:    outRepr,
		depIndices: depIndices,
		bindingPos: bindingPos,
	})
	entry := &r.subqueries.entries[subIdx]
	if correlated {
		entry.containerOK = correlationContainerBindings(sub)
	}
	if totalArgs > 0 {
		entry.args = make([]any, totalArgs)
	}
	if len(depIndices) > 0 {
		entry.slots = make([]scalarSubqueryArgSlot, len(depIndices))
	}
	r.nodes = append(r.nodes, statementScalarNode{
		kind:          statementScalarSubqueryNode,
		left:          -1,
		right:         -1,
		subqueryIndex: subIdx,
		pos:           expr.Pos,
	})
	return int32(len(r.nodes) - 1), nil
}

func (r *statementScalar) requiresCatalog() bool {
	if r == nil || r.subqueries == nil {
		return false
	}
	for i := range r.subqueries.entries {
		child := r.subqueries.entries[i].stmt
		if child != nil && (child.Table() != "" || child.RequiresCatalog()) {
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
	node *statementScalarNode,
	result *Result,
	row int,
	arena *[]byte,
) (statementScalarValue, error) {
	sub := &r.subqueries.entries[node.subqueryIndex]
	if !sub.correlated {
		if sub.cachedValid {
			return sub.cached, nil
		}
		sub.cachedArena = sub.cachedArena[:0]
		val, err := sub.runSingle(&r.subqueries.ctx, result, row, &sub.cachedArena)
		if err != nil {
			return statementScalarValue{}, err
		}
		sub.cached = val
		sub.cachedValid = true
		return val, nil
	}
	return sub.runSingle(&r.subqueries.ctx, result, row, arena)
}

func (sub *statementScalarSubquery) runSingle(
	ctx *scalarSubqueryExecContext,
	result *Result,
	row int,
	arena *[]byte,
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
			// Inherited from an outer query level: already bound in ctx.args.
			sub.args[sub.origParams+b] = ctx.args[^depIdx]
			continue
		}
		cell := result.Columns[depIdx].Cells[row]
		val, err := bindScalarSubqueryCorrelationCell(cell, &sub.slots[b], b, sub.bindingPos[b],
			b < len(sub.containerOK) && sub.containerOK[b])
		if err != nil {
			return statementScalarValue{}, err
		}
		sub.args[sub.origParams+b] = val
	}

	var nestedSource Source
	if sub.stmt.Table() == "" && !sub.stmt.RequiresCatalog() {
		nestedSource = sourceIndependentSQLSource()
	} else if sub.stmt.Table() == "" {
		nestedSource = ctx.src
	} else {
		var err error
		nestedSource, err = ctx.src.subquerySource(ctx.owner.Table(), sub.stmt.Table())
		if err != nil {
			return statementScalarValue{}, err
		}
	}

	sub.exec.Options = ctx.options
	sub.exec.Options.ResultRows = -1
	sub.exec.Options.ResultBytes = -1

	cursor, err := sub.stmt.runIntoFrame(
		&sub.exec, nestedSource, sub.args, ctx.frame, "scalar subquery result",
	)
	if err != nil {
		sub.exec.clearBorrowedViews()
		sub.stmt.releaseRelations(ctx.frame)
		return statementScalarValue{}, err
	}

	cancel := ctx.options.Cancel
	hasFirst, err := cursor.NextWithCancel(cancel)
	if err != nil {
		sub.exec.clearBorrowedViews()
		sub.stmt.releaseRelations(ctx.frame)
		return statementScalarValue{}, err
	}
	if sub.exists {
		sub.exec.clearBorrowedViews()
		sub.stmt.releaseRelations(ctx.frame)
		return statementScalarValue{value: scalar{kind: kindBool, bval: hasFirst}}, nil
	}
	if !hasFirst {
		sub.exec.clearBorrowedViews()
		sub.stmt.releaseRelations(ctx.frame)
		return statementScalarValue{value: scalar{kind: kindNull}}, nil
	}

	val := copyScalarSubqueryCell(cursor.Cell(0), arena)

	hasSecond, err := cursor.NextWithCancel(cancel)
	sub.exec.clearBorrowedViews()
	sub.stmt.releaseRelations(ctx.frame)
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
		if o.depth == wantDepth && o.source == b.Source &&
			lateralSegmentsEqual(o.segments, b.Segments) {
			return o.argIdx, true
		}
	}
	return 0, false
}

func bindScalarSubqueryCorrelationCell(
	cell Cell,
	slot *scalarSubqueryArgSlot,
	bindingIdx int,
	pos int,
	containerOK bool,
) (any, error) {
	if containerOK && cell.Kind() == TypeJSON {
		// The child reads this binding only as an unnest argument, which
		// accepts the array's JSON text; no comparison can observe it as text.
		slot.str = byteview.String(cell.JSON())
		return &slot.str, nil
	}
	switch cell.Kind() {
	case TypeNull:
		return nil, nil
	case TypeBool:
		b, _ := cell.Bool()
		slot.b = b
		return &slot.b, nil
	case TypeNumber:
		if i, ok := cell.Int64(); ok {
			slot.i64 = i
			return &slot.i64, nil
		}
		raw := cell.JSON()
		slot.num = Number(string(raw))
		return &slot.num, nil
	case TypeString:
		s, _ := cell.Text()
		slot.str = s
		return &slot.str, nil
	default:
		return nil, &LateralBindingValueError{
			Binding: bindingIdx,
			Pos:     pos,
			Kind:    cell.Kind(),
		}
	}
}

func copyScalarSubqueryCell(cell Cell, arena *[]byte) statementScalarValue {
	switch cell.Kind() {
	case TypeNull:
		return statementScalarValue{value: scalar{kind: kindNull}}
	case TypeBool:
		b, _ := cell.Bool()
		return statementScalarValue{value: scalar{kind: kindBool, bval: b}}
	case TypeNumber:
		if i, ok := cell.Int64(); ok {
			start := len(*arena)
			*arena = strconv.AppendInt(*arena, i, 10)
			raw := (*arena)[start:len(*arena):len(*arena)]
			return statementScalarValue{
				value: scalar{kind: kindNumber, isInt: true, ival: i, num: raw, raw: raw},
				cell:  Cell{kind: TypeNumber, flag: cellInteger, word: uint64(i), raw: raw},
				exact: true,
			}
		}
		start := len(*arena)
		*arena = cell.AppendJSON(*arena)
		raw := (*arena)[start:len(*arena):len(*arena)]
		return statementScalarValue{
			value: classifyComputedNumber(raw),
			cell:  Cell{kind: TypeNumber, flag: cellNumberRaw, raw: raw},
			exact: true,
		}
	case TypeString:
		s, _ := cell.Text()
		start := len(*arena)
		*arena = append(*arena, s...)
		copied := byteview.String((*arena)[start:len(*arena):len(*arena)])
		return statementScalarValue{value: scalar{kind: kindString, sval: copied}}
	default:
		start := len(*arena)
		*arena = cell.AppendJSON(*arena)
		raw := (*arena)[start:len(*arena):len(*arena)]
		return statementScalarValue{
			value: scalar{kind: kindContainer, raw: raw},
			cell:  Cell{kind: TypeJSON, raw: raw},
			exact: true,
		}
	}
}

func (r *statementScalar) releaseSubqueries() {
	if r == nil || r.subqueries == nil {
		return
	}
	for i := range r.subqueries.entries {
		r.subqueries.entries[i].stmt.Release()
		r.subqueries.entries[i].exec.Release()
		r.subqueries.entries[i].cachedArena = nil
		r.subqueries.entries[i].args = nil
		r.subqueries.entries[i].slots = nil
	}
	r.subqueries = nil
}

func (r *statementScalar) releaseSubqueryRelations(frame *statementFrame) {
	if r == nil || r.subqueries == nil {
		return
	}
	for i := range r.subqueries.entries {
		r.subqueries.entries[i].exec.clearBorrowedViews()
		r.subqueries.entries[i].stmt.releaseRelations(frame)
		r.subqueries.entries[i].cachedValid = false
	}
}

func (r *statementScalar) discardSubqueryRelations() {
	if r == nil || r.subqueries == nil {
		return
	}
	for i := range r.subqueries.entries {
		r.subqueries.entries[i].exec.clearBorrowedViews()
		r.subqueries.entries[i].stmt.discardRelations()
		r.subqueries.entries[i].cachedValid = false
	}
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

// use returns the parameter binding of an outer reference and records that
// the clone rewrote it.
func (c *scalarSubqueryCloner) use(path *sqlast.PathExpr) int {
	if idx := c.findRef(path); idx >= 0 {
		c.refs[idx].used = true
		return c.refs[idx].binding
	}
	return 0
}

// checkAllRewritten refuses a clone that left an outer reference in a part
// of the subquery it does not rewrite (a set operand, a nested WITH body,
// GROUP BY, ...): running it would read the outer column as unbound.
func (c *scalarSubqueryCloner) checkAllRewritten(sub *sqlast.SelectStmt) error {
	for i := range c.refs {
		if c.refs[i].used {
			continue
		}
		return sqlast.NewFeatureNotSupportedError(c.text, c.refs[i].path.Pos,
			"an outer reference in this part of a correlated scalar or EXISTS subquery is not supported")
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
	var c scalarSubqueryCloner
	c.text = src
	c.paramBase = sub.Params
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

	if len(sub.Columns) > 0 {
		out.Columns = make([]sqlast.ResultColumn, len(sub.Columns))
		for i := range sub.Columns {
			col, err := c.cloneResultColumn(&sub.Columns[i])
			if err != nil {
				return sqlast.SelectStmt{}, err
			}
			out.Columns[i] = col
		}
	}
	if len(sub.From) > 0 {
		out.From = make([]sqlast.TableRef, len(sub.From))
		for i := range sub.From {
			ref := sub.From[i]
			if ref.On != nil {
				onCopy := *ref.On
				if onCopy.Expr != nil {
					clonedExpr, err := c.cloneExpr(onCopy.Expr)
					if err != nil {
						return sqlast.SelectStmt{}, err
					}
					onCopy.Expr = clonedExpr
				}
				ref.On = &onCopy
			}
			if ref.Function != nil {
				fn := *ref.Function
				fn.Args = make([]*sqlast.ScalarExpr, len(ref.Function.Args))
				for k, arg := range ref.Function.Args {
					cloned, err := c.cloneScalar(arg)
					if err != nil {
						return sqlast.SelectStmt{}, err
					}
					fn.Args[k] = cloned
				}
				ref.Function = &fn
			}
			out.From[i] = ref
		}
	}
	if sub.Where != nil {
		w, err := c.cloneExpr(sub.Where)
		if err != nil {
			return sqlast.SelectStmt{}, err
		}
		out.Where = w
	}
	if sub.Having != nil {
		h, err := c.cloneExpr(sub.Having)
		if err != nil {
			return sqlast.SelectStmt{}, err
		}
		out.Having = h
	}
	if len(sub.OrderBy) > 0 {
		out.OrderBy = make([]sqlast.OrderTerm, len(sub.OrderBy))
		for i := range sub.OrderBy {
			term := sub.OrderBy[i]
			if term.Scalar != nil {
				sc, err := c.cloneScalar(term.Scalar)
				if err != nil {
					return sqlast.SelectStmt{}, err
				}
				term.Scalar = sc
			}
			out.OrderBy[i] = term
		}
	}
	if err := c.checkAllRewritten(sub); err != nil {
		return sqlast.SelectStmt{}, err
	}
	return out, nil
}

func (c *scalarSubqueryCloner) paramOperand(binding, pos int) sqlast.Operand {
	return sqlast.Operand{
		Kind:    sqlast.OperandParam,
		Ordinal: c.paramBase + binding,
		Pos:     pos,
	}
}

func (c *scalarSubqueryCloner) paramScalar(binding, pos int) *sqlast.ScalarExpr {
	return &sqlast.ScalarExpr{
		Kind:  sqlast.ScalarLiteral,
		Value: c.paramOperand(binding, pos),
		Pos:   pos,
	}
}

func (c *scalarSubqueryCloner) cloneResultColumn(col *sqlast.ResultColumn) (sqlast.ResultColumn, error) {
	out := *col
	if col.AggFilter != nil {
		f, err := c.cloneExpr(col.AggFilter)
		if err != nil {
			return sqlast.ResultColumn{}, err
		}
		out.AggFilter = f
	}
	if col.Scalar != nil {
		sc, err := c.cloneScalar(col.Scalar)
		if err != nil {
			return sqlast.ResultColumn{}, err
		}
		out.Scalar = sc
		return out, nil
	}
	if col.Agg == sqlast.AggNone && col.Path != nil {
		if c.findRef(col.Path) >= 0 {
			out.Path = nil
			out.Scalar = c.paramScalar(c.use(col.Path), col.Path.Pos)
		}
	}
	return out, nil
}

func (c *scalarSubqueryCloner) cloneScalar(sc *sqlast.ScalarExpr) (*sqlast.ScalarExpr, error) {
	if sc == nil {
		return nil, nil
	}
	if sc.Kind == sqlast.ScalarPath && sc.Path != nil {
		if c.findRef(sc.Path) >= 0 {
			return c.paramScalar(c.use(sc.Path), sc.Pos), nil
		}
	}
	out := *sc
	var err error
	if sc.Left != nil {
		if out.Left, err = c.cloneScalar(sc.Left); err != nil {
			return nil, err
		}
	}
	if sc.Right != nil {
		if out.Right, err = c.cloneScalar(sc.Right); err != nil {
			return nil, err
		}
	}
	if sc.Else != nil {
		if out.Else, err = c.cloneScalar(sc.Else); err != nil {
			return nil, err
		}
	}
	if len(sc.Whens) > 0 {
		out.Whens = make([]sqlast.ScalarWhen, len(sc.Whens))
		for i := range sc.Whens {
			arm := sc.Whens[i]
			if arm.Predicate != nil {
				if arm.Predicate, err = c.cloneExpr(arm.Predicate); err != nil {
					return nil, err
				}
			}
			if arm.Match != nil {
				if arm.Match, err = c.cloneScalar(arm.Match); err != nil {
					return nil, err
				}
			}
			if arm.Result != nil {
				if arm.Result, err = c.cloneScalar(arm.Result); err != nil {
					return nil, err
				}
			}
			out.Whens[i] = arm
		}
	}
	return &out, nil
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
				Kind:        sqlast.ExprScalarCompare,
				Op:          e.Op,
				Negated:     e.Negated,
				Column:      -1,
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
				out.Path = e.RightPath
				out.RightPath = nil
				out.Op = reverseSQLCmpOp(e.Op)
				out.Value = c.paramOperand(c.use(e.Path), e.Path.Pos)
				return &out, nil
			}
			rhs := &sqlast.ScalarExpr{Kind: sqlast.ScalarLiteral, Value: e.Value, Pos: e.Value.Pos}
			if e.Value.Kind == sqlast.OperandNull {
				rhs.Kind = sqlast.ScalarNull
			}
			return &sqlast.Expr{
				Kind:        sqlast.ExprScalarCompare,
				Op:          e.Op,
				Negated:     e.Negated,
				Column:      -1,
				ScalarLeft:  c.paramScalar(c.use(e.Path), e.Path.Pos),
				ScalarRight: rhs,
				Pos:         e.Pos,
			}, nil
		}
	case sqlast.ExprIsNull:
		if leftCorr {
			return &sqlast.Expr{
				Kind:       sqlast.ExprScalarIsNull,
				Negated:    e.Negated,
				Column:     -1,
				ScalarLeft: c.paramScalar(c.use(e.Path), e.Path.Pos),
				Pos:        e.Pos,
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
					Kind:   sqlast.ExprConstant,
					Column: -1,
					Value:  sqlast.Operand{Kind: sqlast.OperandBool, Bool: e.Negated, Pos: e.Pos},
					Pos:    e.Pos,
				}, nil
			}
			leftSc := c.paramScalar(c.use(e.Path), e.Path.Pos)
			kids := make([]*sqlast.Expr, len(e.List))
			for i, item := range e.List {
				rhs := &sqlast.ScalarExpr{Kind: sqlast.ScalarLiteral, Value: item, Pos: item.Pos}
				if item.Kind == sqlast.OperandNull {
					rhs.Kind = sqlast.ScalarNull
				}
				kids[i] = &sqlast.Expr{
					Kind:        sqlast.ExprScalarCompare,
					Op:          sqlast.OpEq,
					Column:      -1,
					ScalarLeft:  leftSc,
					ScalarRight: rhs,
					Pos:         e.Pos,
				}
			}
			res := &sqlast.Expr{Kind: sqlast.ExprOr, Column: -1, Kids: kids, Pos: e.Pos}
			if len(kids) == 1 {
				res = kids[0]
			}
			if e.Negated {
				return &sqlast.Expr{Kind: sqlast.ExprNot, Column: -1, Kids: []*sqlast.Expr{res}, Pos: e.Pos}, nil
			}
			return res, nil
		}
	case sqlast.ExprArrayQuant:
		if leftCorr && e.ScalarRight != nil {
			out.Path = nil
			out.ScalarLeft = c.paramScalar(c.use(e.Path), e.Path.Pos)
			return &out, nil
		}
		if leftCorr && e.ScalarRight == nil {
			// x = ANY(outer.array): the outer array arrives as a parameter,
			// which is the scalar-operand form ANY(?) already evaluates.
			out.Path = nil
			out.ScalarRight = c.paramScalar(c.use(e.Path), e.Path.Pos)
			if out.ScalarLeft == nil {
				lhs := &sqlast.ScalarExpr{Kind: sqlast.ScalarLiteral, Value: e.Value, Pos: e.Value.Pos}
				if e.Value.Kind == sqlast.OperandNull {
					lhs.Kind = sqlast.ScalarNull
				}
				out.ScalarLeft = lhs
				out.Value = sqlast.Operand{}
			}
			return &out, nil
		}
	}
	return &out, nil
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

// correlationContainerBindings marks each correlation binding of sub whose
// every reference reads it as a whole array: a path inside a FROM function
// argument, or the array operand of ANY/ALL(path). Such a binding may carry
// an array value into the child as its JSON text.
func correlationContainerBindings(sub *sqlast.SelectStmt) []bool {
	if sub == nil || sub.Correlation == nil {
		return nil
	}
	var inArgsBuf [8]*sqlast.PathExpr
	inArgs := inArgsBuf[:0]
	for i := range sub.From {
		if fn := sub.From[i].Function; fn != nil {
			for _, arg := range fn.Args {
				inArgs = appendScalarPaths(inArgs, arg)
			}
		}
		if on := sub.From[i].On; on != nil {
			inArgs = appendArrayQuantPaths(inArgs, on.Expr)
		}
	}
	inArgs = appendArrayQuantPaths(inArgs, sub.Where)
	inArgs = appendArrayQuantPaths(inArgs, sub.Having)
	if len(inArgs) == 0 {
		return nil
	}
	ok := make([]bool, len(sub.Correlation.Bindings))
	var seenBuf [8]bool
	var seen []bool
	if len(ok) <= len(seenBuf) {
		seen = seenBuf[:len(ok)]
	} else {
		seen = make([]bool, len(ok))
	}
	for _, ref := range sub.Correlation.References {
		if ref.Binding < 0 || ref.Binding >= len(ok) {
			continue
		}
		inArg := false
		for _, path := range inArgs {
			if path == ref.Path {
				inArg = true
				break
			}
		}
		if !seen[ref.Binding] {
			seen[ref.Binding] = true
			ok[ref.Binding] = inArg
		} else if !inArg {
			ok[ref.Binding] = false
		}
	}
	return ok
}

// appendScalarPaths appends every path read directly by expr (not inside a
// nested subquery) to dst.
func appendScalarPaths(dst []*sqlast.PathExpr, expr *sqlast.ScalarExpr) []*sqlast.PathExpr {
	if expr == nil {
		return dst
	}
	if expr.Path != nil {
		dst = append(dst, expr.Path)
	}
	dst = appendScalarPaths(dst, expr.Left)
	dst = appendScalarPaths(dst, expr.Right)
	dst = appendScalarPaths(dst, expr.Else)
	for i := range expr.Whens {
		dst = appendScalarPaths(dst, expr.Whens[i].Match)
		dst = appendScalarPaths(dst, expr.Whens[i].Result)
	}
	return dst
}

// appendArrayQuantPaths appends the array operand path of every ANY/ALL(path)
// in expr's boolean tree.
func appendArrayQuantPaths(dst []*sqlast.PathExpr, expr *sqlast.Expr) []*sqlast.PathExpr {
	if expr == nil {
		return dst
	}
	if expr.Kind == sqlast.ExprArrayQuant && expr.ScalarRight == nil && expr.Path != nil {
		dst = append(dst, expr.Path)
	}
	for _, kid := range expr.Kids {
		dst = appendArrayQuantPaths(dst, kid)
	}
	return dst
}

// existsTruth lowers an EXISTS predicate to the truth of its boolean scalar
// subquery, so it evaluates per row wherever scalar predicates do.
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
