package query

import (
	"math"
	"strconv"

	ext "github.com/thesyncim/vibedb-ext"
	"github.com/thesyncim/vibedb-ext/qcell"
	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb-ext/sqlscalar"
	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/x/byteview"
	"github.com/thesyncim/vibemem/memlife"
)

// Error and type aliases re-exporting vibedb-ext/sqlscalar without changing
// query's public or package-internal contracts.
var (
	ErrScalarType        = sqlscalar.ErrScalarType
	ErrScalarInvalidText = sqlscalar.ErrScalarInvalidText
)

type (
	ScalarTypeError         = sqlscalar.ScalarTypeError
	ScalarInvalidTextError  = sqlscalar.ScalarInvalidTextError
	ScalarFloatRangeError   = sqlscalar.ScalarFloatRangeError
	ScalarIntegerRangeError = sqlscalar.ScalarIntegerRangeError
	OIDRangeError           = sqlscalar.OIDRangeError
	ParseIdentError         = sqlscalar.ParseIdentError
	compiledPGRegexp        = sqlscalar.CompiledPGRegexp

	statementScalarNodeKind  = sqlscalar.NodeKind
	statementScalarNode      = sqlscalar.Node
	statementScalarPredicate = sqlscalar.Predicate
	statementScalarRange     = sqlscalar.CaseRange
	statementScalarCaseArm   = sqlscalar.CaseArm
	statementScalarCase      = sqlscalar.Case
	statementScalarValue     = sqlscalar.ScalarValue
	scalarCaseDomain         = sqlscalar.CaseDomain
)

const (
	statementScalarDependency      = sqlscalar.NodeDependency
	statementScalarLiteral         = sqlscalar.NodeLiteral
	statementScalarNull            = sqlscalar.NodeNull
	statementScalarUnary           = sqlscalar.NodeUnary
	statementScalarBinary          = sqlscalar.NodeBinary
	statementScalarCast            = sqlscalar.NodeCast
	statementScalarCaseNode        = sqlscalar.NodeCase
	statementScalarConditionalNode = sqlscalar.NodeConditional
	statementScalarBooleanNode     = sqlscalar.NodeBoolean
	statementScalarScore           = sqlscalar.NodeScore
	statementScalarFunc            = sqlscalar.NodeFunc
	statementScalarPredicateNode   = sqlscalar.NodePredicate
	statementScalarSubqueryNode    = sqlscalar.NodeSubquery

	caseDomainDynamic = sqlscalar.CaseDomainAny
	caseDomainNull    = sqlscalar.CaseDomainNull
	caseDomainBoolean = sqlscalar.CaseDomainBool
	caseDomainNumeric = sqlscalar.CaseDomainNumber
	caseDomainText    = sqlscalar.CaseDomainString
	caseDomainJSON    = sqlscalar.CaseDomainJSON
)

// scalarEvalCtx matches the shape of sqlscalar.EvalCtx with query-local
// Result/budget/cancel types so existing callers stay concise.
type scalarEvalCtx struct {
	result       *Result
	row          int
	arena        *[]byte
	budget       *aggregateBudget
	intermediate *intermediateBudget
	charge       *int64
	cancel       *CancelFlag
}

type resultDepSource struct {
	r   *Result
	buf [64]byte // [0:63] inline formatted float64 arena; [63] = 0x80 usedFloat flag | used length (0..63)
}

func (d *resultDepSource) usedFloat() bool {
	return d.buf[63]&0x80 != 0
}

func (d *resultDepSource) reset() {
	d.buf[63] = 0
}

func (d *resultDepSource) Cell(dep, row int) qcell.Cell {
	c := d.r.Columns[dep].Cells[row]
	qc := toQCell(c)
	if qc.Kind == qcell.KindNumber && !qc.IsInt && len(qc.Raw) == 0 && c.flag&cellNumberRaw == 0 {
		var tmp [32]byte
		s := strconv.AppendFloat(tmp[:0], math.Float64frombits(qc.Word), 'g', -1, 64)
		used := int(d.buf[63] & 0x7f)
		if used+len(s) <= len(d.buf)-1 {
			copy(d.buf[used:], s)
			qc.Raw = d.buf[used : used+len(s)]
			d.buf[63] = 0x80 | byte(used+len(s))
		} else {
			cp := make([]byte, len(s))
			copy(cp, s)
			qc.Raw = cp
			d.buf[63] |= 0x80
		}
	}
	return qc
}

func bindQAggBudget(dst *qcell.AggregateBudget, src *aggregateBudget) *qcell.AggregateBudget {
	if src == nil {
		return nil
	}
	rem := src.limit
	if rem >= 0 {
		rem = max(rem-src.used.Load(), 0)
	}
	dst.Begin(rem)
	return dst
}

type qAggBuf struct{ b qcell.AggregateBudget }

func (q *qAggBuf) init(budget *aggregateBudget) *qcell.AggregateBudget {
	return bindQAggBudget(&q.b, budget)
}

// --- statementScalar wrappers delegating to r.state (*sqlscalar.State) ---

func (r *statementScalar) ensureState() *sqlscalar.State {
	if r.state == nil {
		r.state = &sqlscalar.State{Host: r}
	}
	return r.state
}

func (r *statementScalar) resetEvalArena() {
	r.state.ResetEvalArena()
	r.depSrc.reset()
}

func (r *statementScalar) clearValues() {
	r.state.ClearValues()
	r.resetEvalArena()
	if r.ordered != nil {
		clear(r.ordered.values)
		clear(r.ordered.cells)
	}
	if r.extState != nil {
		clear(r.extState.args[:])
		clear(r.extState.argsSlice)
		st := r.extState
		if int64(cap(st.staged))*scalarCellBytes > 1<<20 {
			st.staged = nil
		} else {
			clear(st.staged)
		}
		for i := range st.batchInputs[:cap(st.batchInputs)] {
			c := &st.batchInputs[:cap(st.batchInputs)][i]
			if cap(c.Bytes) > maxRetainedScalarEvalArenaBytes {
				c.Bytes = nil
			}
		}
		if cap(st.batchOutput.Bytes) > maxRetainedScalarEvalArenaBytes {
			st.batchOutput.Bytes = nil
		}
	}
}

func (r *statementScalar) resultDependencyColumns() int {
	if r.groupedCardinality {
		return 0
	}
	return len(r.deps)
}

func (r *statementScalar) validateResult(result *Result) error {
	if r.groupedCardinality {
		return nil
	}
	for dep := range r.deps {
		if dep >= len(result.Columns) {
			return &ScalarResultShapeError{Dependency: dep, Rows: result.RowCount, Cells: 0}
		}
		if got := len(result.Columns[dep].Cells); got != result.RowCount {
			return &ScalarResultShapeError{Dependency: dep, Rows: result.RowCount, Cells: got}
		}
	}
	return nil
}

func (r *statementScalar) keep() bool {
	for _, root := range r.state.PredRoots {
		if root < 0 {
			break
		}
		if r.state.EvalPredicate(root) != sqlscalar.TriTrue {
			return false
		}
	}
	return true
}

func (r *statementScalar) keepHaving() bool {
	having := false
	for _, root := range r.state.PredRoots {
		if root < 0 {
			having = true
			continue
		}
		if having && r.state.EvalPredicate(root) != sqlscalar.TriTrue {
			return false
		}
	}
	return true
}

func (r *statementScalar) resultCell(value statementScalarValue, arena *byteSlabArena) Cell {
	if value.Direct && !value.Exact {
		c := value.Cell
		if r.depSrc.usedFloat() && c.Kind == qcell.KindNumber && !c.IsInt && len(c.Raw) != 0 && len(c.Raw) <= 32 {
			c.Raw = arena.appendBytes(c.Raw)
		}
		return fromQCell(c)
	}
	if value.Exact {
		c := value.Cell
		if len(c.Text) != 0 {
			c.Text = arena.appendString(c.Text)
		}
		if len(c.Raw) != 0 && c.Kind != qcell.KindNull && c.Kind != qcell.KindBool {
			c.Raw = arena.appendBytes(c.Raw)
		}
		return fromQCell(c)
	}
	qc := r.state.ResultCell(value, nil)
	if len(qc.Raw) != 0 {
		qc.Raw = arena.appendBytes(qc.Raw)
	} else if qc.Kind == qcell.KindString {
		start := len(r.state.EvalArena)
		r.state.EvalArena = appendJSONString(r.state.EvalArena, qc.Text)
		qc.Raw = arena.appendBytes(r.state.EvalArena[start:])
		r.state.EvalArena = r.state.EvalArena[:start]
	} else if qc.Kind == qcell.KindNumber && qc.IsInt {
		var buf [24]byte
		qc.Raw = arena.appendBytes(strconv.AppendInt(buf[:0], qc.Int, 10))
	}
	if len(qc.Text) != 0 && qc.Kind == qcell.KindString {
		qc.Text = arena.appendString(qc.Text)
	}
	return fromQCell(qc)
}

type scalarEvalFrame struct {
	dep       *Result
	result    *Result
	agg       *aggregateBudget
	intBudget *intermediateBudget
	cancel    *CancelFlag
	qInt      qcell.IntermediateBudget
	subCharge int64
	qCharge   int64
	row       int
	isSub     bool
}

func (r *statementScalar) beginEvalFrame(
	result *Result,
	row int,
	budget *aggregateBudget,
	intermediate *intermediateBudget,
	charge *int64,
	cancel *CancelFlag,
) (scalarEvalFrame, sqlscalar.DependencySource, *qcell.AggregateBudget, *qcell.IntermediateBudget, *qcell.CancelFlag) {
	prev := scalarEvalFrame{
		dep:       r.depSrc.r,
		result:    r.curResult,
		row:       r.curRow,
		agg:       r.curAggBudget,
		intBudget: r.curIntBudget,
		cancel:    r.curCancel,
		subCharge: r.subCharge,
		qCharge:   r.qCharge,
		qInt:      r.qInt,
		isSub:     charge == &r.subCharge,
	}
	var qBudget *qcell.AggregateBudget
	if budget != nil {
		if budget != prev.agg {
			bindQAggBudget(&r.qAgg, budget)
		}
		qBudget = &r.qAgg
	}
	qInt := bindQIntBudget(&r.qInt, intermediate)
	var qCancel *qcell.CancelFlag
	if cancel != nil {
		if cancel != prev.cancel {
			bindQCancel(&r.qCancel, cancel)
		}
		qCancel = &r.qCancel
	}
	r.depSrc.r = result
	r.curResult = result
	r.curRow = row
	r.curAggBudget = budget
	r.curIntBudget = intermediate
	r.curCancel = cancel
	if !prev.isSub {
		r.subCharge = 0
	}
	r.qCharge = 0
	var deps sqlscalar.DependencySource
	if result != nil {
		deps = &r.depSrc
	}
	return prev, deps, qBudget, qInt, qCancel
}

func (r *statementScalar) restoreEvalFrame(prev scalarEvalFrame) {
	r.depSrc.r, r.curResult, r.curRow = prev.dep, prev.result, prev.row
	r.curAggBudget, r.curIntBudget, r.curCancel = prev.agg, prev.intBudget, prev.cancel
	if !prev.isSub {
		r.subCharge = prev.subCharge
	}
	r.qCharge, r.qInt = prev.qCharge, prev.qInt
}

func (r *statementScalar) evalNodes(
	result *Result,
	row, start, end int,
	arena *[]byte,
	budget *aggregateBudget,
	intermediate *intermediateBudget,
	intermediateCharge *int64,
	cancel *CancelFlag,
) error {
	prev, deps, qBudget, qInt, qCancel := r.beginEvalFrame(result, row, budget, intermediate, intermediateCharge, cancel)
	defer r.restoreEvalFrame(prev)

	err := r.state.EvalNodes(deps, row, start, end, arena, qBudget, qInt, &r.qCharge, qCancel)
	if r.qCharge != 0 && intermediate != nil {
		if rErr := intermediate.reserve("scalar expression workspace", r.qCharge); rErr != nil {
			return rErr
		}
		if intermediateCharge != nil {
			*intermediateCharge = saturatedBytes(*intermediateCharge, r.qCharge)
		}
	}
	if !prev.isSub && r.subCharge != 0 && intermediateCharge != nil {
		*intermediateCharge = saturatedBytes(*intermediateCharge, r.subCharge)
	}
	return mapScalarIntErr(err, intermediate)
}

func (r *statementScalar) evalCasePredicate(ctx *scalarEvalCtx, index int32) (tri, error) {
	prev, deps, qBudget, qInt, qCancel := r.beginEvalFrame(ctx.result, ctx.row, ctx.budget, ctx.intermediate, ctx.charge, ctx.cancel)
	defer r.restoreEvalFrame(prev)

	sctx := sqlscalar.EvalCtx{
		Deps:         deps,
		Row:          ctx.row,
		Arena:        ctx.arena,
		Budget:       qBudget,
		Intermediate: qInt,
		Charge:       ctx.charge,
		Cancel:       qCancel,
	}
	t, err := r.state.EvalCasePredicate(&sctx, index)
	if !prev.isSub && r.subCharge != 0 && ctx.charge != nil {
		*ctx.charge = saturatedBytes(*ctx.charge, r.subCharge)
	}
	return tri(t), mapWindowErr(err)
}

// --- sqlscalar.Host implementation on *statementScalar ---

func (r *statementScalar) IsExtOrCustomFunc(name string) bool {
	return r.isExtOrCustomFunc(name)
}

func (r *statementScalar) EvalExtOrCustomFunc(_ *sqlscalar.State, name string, argIdx []int32, arena *[]byte) (sqlscalar.ScalarValue, error) {
	return r.evalExtOrCustomFunc(name, argIdx, arena)
}

func (r *statementScalar) IsPGCryptoEnabled() bool {
	return r.extState != nil && r.extState.extensions != nil && r.extState.extensions.IsEnabled("pgcrypto")
}

func (r *statementScalar) EvalDateRangeBoundIfRange(input string, upper bool, arena *[]byte) (sqlscalar.ScalarValue, bool) {
	return evalDateRangeBoundIfRange(input, upper, arena)
}

func (r *statementScalar) EvalDateRangeOverlaps(left, right string) (bool, bool) {
	a, errA := ext.ParseDateRange(byteview.Bytes(left))
	if errA != nil {
		return false, false
	}
	b, errB := ext.ParseDateRange(byteview.Bytes(right))
	if errB != nil {
		return false, false
	}
	return a.Overlaps(b), true
}

func (r *statementScalar) ExtScalarFuncValueType(name string) (sqlscalar.ValueType, bool) {
	return extScalarFuncValueType(name)
}

func (r *statementScalar) IsBuiltinSQLStringFunc(name string) bool {
	return isBuiltinSQLStringFunc(name)
}

func (r *statementScalar) GraphValue(_ *sqlscalar.State, name string, argIdx []int32, arena *[]byte, _ *qcell.IntermediateBudget, charge *int64) (sqlscalar.ScalarValue, error) {
	return r.graphValue(name, argIdx, arena, r.curIntBudget, charge)
}

func (r *statementScalar) EvalScore(ctx *sqlscalar.EvalCtx, node *sqlscalar.Node) (sqlscalar.ScalarValue, error) {
	return r.evalScore(r.curResult, ctx.Row, node, ctx.Arena)
}

func (r *statementScalar) EvalSubquery(ctx *sqlscalar.EvalCtx, node *sqlscalar.Node) (sqlscalar.ScalarValue, error) {
	return r.evalScalarSubqueryNode(node, r.curResult, ctx.Row, ctx.Arena)
}

func (r *statementScalar) EvalConditional(ctx *sqlscalar.EvalCtx, node *sqlscalar.Node) (sqlscalar.ScalarValue, error) {
	qctx := scalarEvalCtx{
		result:       r.curResult,
		row:          ctx.Row,
		arena:        ctx.Arena,
		budget:       r.curAggBudget,
		intermediate: r.curIntBudget,
		charge:       &r.subCharge,
		cancel:       r.curCancel,
	}
	return r.evalConditional(qctx, node)
}

func (r *statementScalar) EvalArrayQuant(_ *sqlscalar.State, pred *sqlscalar.Predicate, left sqlscalar.Scalar) sqlscalar.Tri {
	return sqlscalar.Tri(r.evalArrayQuantNode(pred, fromSScalar(left)))
}

func (r *statementScalar) CompareSQLPathScalarsSemantic(sem sqlscalar.SemanticOrder, pos int, left sqlscalar.Scalar, op sqlscalar.Op, right sqlscalar.Scalar) (sqlscalar.Tri, error) {
	t, err := compareSQLPathScalarsSemantic(sem, pos, fromSScalar(left), op, fromSScalar(right))
	return sqlscalar.Tri(t), err
}

func (r *statementScalar) EvalBinaryExt(_ *sqlscalar.State, node *sqlscalar.Node, left, right sqlscalar.ScalarValue, arena *[]byte) (sqlscalar.ScalarValue, bool, error) {
	switch node.Op {
	case sqlast.ScalarConcat:
		if r.isTSVectorScalarNode(node.Left) || r.isTSVectorScalarNode(node.Right) {
			v, err := r.evalTSVectorConcat(left, right, arena)
			return v, true, err
		}
		return sqlscalar.ScalarValue{}, false, nil
	case sqlast.ScalarTSMatch:
		v, err := r.evalTSMatch(left, right)
		return v, true, err
	case sqlast.ScalarModulo:
		v, err := r.evalTrgmSimilarityOp(left, right)
		return v, true, err
	default:
		if node.Op.VectorDistance() {
			v, err := r.evalVectorBinaryOp(node.Op, left, right, arena)
			return v, true, err
		}
		return sqlscalar.ScalarValue{}, false, nil
	}
}

var scalarJSONIdxPool = memlife.NewPool(nil, func(b *[]vibejson.IndexEntry) bool {
	return b != nil && cap(*b) <= 4096
})

func (r *statementScalar) evalArrayQuantNode(node *statementScalarPredicate, left scalar) tri {
	rhsNode := &r.state.Nodes[node.Right]
	if rhsNode.ArrayParam {
		if rhsNode.BoundArrayIsNull {
			return triUnknown
		}
		arr := rhsNode.BoundArray
		hasNull := rhsNode.BoundArrayHasNull
		if len(arr) == 0 && !hasNull {
			return boolTri(node.Insensitive)
		}
		if left.kind == kindNull {
			return triUnknown
		}
		op := Op(node.Op)
		isAll := node.Insensitive
		sawNull := hasNull
		for _, elem := range arr {
			if elem.Kind == kindNull {
				sawNull = true
				continue
			}
			matched := acceptSign(sqlscalar.CompareSemantic(node.Sem, toSScalar(left), elem), op)
			if !isAll && matched {
				return triTrue
			}
			if isAll && !matched {
				return triFalse
			}
		}
		if sawNull {
			return triUnknown
		}
		return boolTri(isAll)
	}
	rightVal := r.state.Values[node.Right]
	if rightVal.Value.Kind == kindNull {
		return triUnknown
	}
	raw := rightVal.Value.Raw
	if rightVal.Value.Kind == kindString {
		raw = byteview.Bytes(rightVal.Value.SVal)
	}
	if len(raw) == 0 && rightVal.Direct {
		raw = rightVal.Cell.Raw
	}
	if len(raw) == 0 {
		return triFalse
	}
	buf := scalarJSONIdxPool.Get()
	defer scalarJSONIdxPool.Put(buf)
	idx, err := buildPooledJSONIndex(buf, raw)
	if err != nil {
		return triFalse
	}
	return evalArrayQuantTri(idx.Root(), left, Op(node.Op), node.Insensitive)
}
