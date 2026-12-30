package query

import (
	"bytes"
	"errors"
	"fmt"
	"math"
	"regexp"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/thesyncim/vibedb-ext/qcell"
	"github.com/thesyncim/vibedb-ext/scalardec"
	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb-ext/sqlscalar"
	"github.com/thesyncim/vibeexpr/pginput"
	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/document"
	"github.com/thesyncim/vibejson/x/byteview"
	"github.com/thesyncim/vibemem/memlife"

	ext "github.com/thesyncim/vibedb-ext"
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

	maxRetainedScalarEvalArenaBytes  = 64 << 10
	maxUnboundedScalarEvalArenaBytes = 256 << 20
)

var zeroNumberBytes = []byte("0")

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
	buf [64]byte
}

func (d *resultDepSource) Cell(dep, row int) qcell.Cell {
	c := d.r.Columns[dep].Cells[row]
	qc := toQCell(c)
	if qc.Kind == qcell.KindNumber && !qc.IsInt && len(qc.Raw) == 0 && qc.Word != 0 {
		qc.Raw = strconv.AppendFloat(d.buf[:0], math.Float64frombits(qc.Word), 'g', -1, 64)
	}
	return qc
}

type qAggBuf struct{ b qcell.AggregateBudget }

func (q *qAggBuf) init(budget *aggregateBudget) *qcell.AggregateBudget {
	if budget == nil {
		return nil
	}
	rem := budget.limit
	if rem >= 0 {
		rem = max(rem-budget.used.Load(), 0)
	}
	q.b.Begin(rem)
	return &q.b
}

func bindQIntBudget(dst *qcell.IntermediateBudget, src *intermediateBudget) *qcell.IntermediateBudget {
	if src == nil {
		return nil
	}
	rem := src.remaining()
	if rem < 0 || (src.limit >= NoByteLimit && rem > maxUnboundedScalarEvalArenaBytes) {
		rem = maxUnboundedScalarEvalArenaBytes
	}
	dst.Begin(rem)
	return dst
}

func mapScalarIntErr(err error, intermediate *intermediateBudget) error {
	if err == nil {
		return nil
	}
	var bErr *qcell.IntermediateBudgetError
	if errors.As(err, &bErr) {
		if intermediate != nil && intermediate.node.res != nil {
			if nErr := intermediate.node.charge(saturatedBytes(intermediate.used, bErr.Bytes)); nErr != nil {
				return nErr
			}
		}
		return &IntermediateBudgetError{
			Resource: bErr.Resource,
			Bytes:    bErr.Bytes,
			Limit:    bErr.Limit,
		}
	}
	return mapWindowErr(err)
}

func bindQCancel(dst *qcell.CancelFlag, src *CancelFlag) *qcell.CancelFlag {
	if src == nil {
		return nil
	}
	*dst = qcell.CancelFlag{}
	if src.Canceled() {
		dst.Cancel()
	}
	return dst
}

func toSScalar(s scalar) sqlscalar.Scalar {
	return sqlscalar.Scalar{
		Kind:  s.kind,
		BVal:  s.bval,
		Num:   s.num,
		IsInt: s.isInt,
		IVal:  s.ival,
		SVal:  s.sval,
		Raw:   s.raw,
	}
}

func fromSScalar(s sqlscalar.Scalar) scalar {
	return scalar{
		kind:  s.Kind,
		bval:  s.BVal,
		num:   s.Num,
		isInt: s.IsInt,
		ival:  s.IVal,
		sval:  s.SVal,
		raw:   s.Raw,
	}
}

func toScalarRep(r OutputRepresentation) sqlscalar.OutputRepresentation {
	switch r {
	case OutputSQLBool:
		return sqlscalar.OutputSQLBool
	case OutputSQLNumber, OutputSQLInt2, OutputSQLInt4, OutputSQLNumeric:
		return sqlscalar.OutputSQLNumber
	case OutputSQLText:
		return sqlscalar.OutputSQLText
	case OutputSQLInt8:
		return sqlscalar.OutputSQLInt8
	case OutputSQLFloat8:
		return sqlscalar.OutputSQLFloat8
	case OutputSQLVarchar:
		return sqlscalar.OutputSQLVarchar
	case OutputSQLBPChar:
		return sqlscalar.OutputSQLBPChar
	case OutputSQLName:
		return sqlscalar.OutputSQLName
	default:
		return sqlscalar.OutputJSON
	}
}

func fromScalarRep(r sqlscalar.OutputRepresentation) OutputRepresentation {
	switch r {
	case sqlscalar.OutputSQLBool:
		return OutputSQLBool
	case sqlscalar.OutputSQLNumber:
		return OutputSQLNumber
	case sqlscalar.OutputSQLText:
		return OutputSQLText
	case sqlscalar.OutputSQLInt8:
		return OutputSQLInt8
	case sqlscalar.OutputSQLFloat8:
		return OutputSQLFloat8
	case sqlscalar.OutputSQLVarchar:
		return OutputSQLVarchar
	case sqlscalar.OutputSQLBPChar:
		return OutputSQLBPChar
	case sqlscalar.OutputSQLName:
		return OutputSQLName
	default:
		return OutputJSON
	}
}

func toSClock(c Clock) sqlscalar.Clock {
	return sqlscalar.Clock{
		Transaction: c.Transaction,
		Statement:   c.Statement,
		Submitted:   c.Submitted,
	}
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
		clear(r.extState.staged)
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
		if len(c.Raw) != 0 && &c.Raw[0] == &r.depSrc.buf[0] {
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

func (r *statementScalar) evalNodes(
	result *Result,
	row, start, end int,
	arena *[]byte,
	budget *aggregateBudget,
	intermediate *intermediateBudget,
	intermediateCharge *int64,
	cancel *CancelFlag,
) error {
	prevDep, prevResult, prevRow := r.depSrc.r, r.curResult, r.curRow
	prevAgg, prevInt, prevCancel := r.curAggBudget, r.curIntBudget, r.curCancel
	prevSub, prevQCharge, prevQInt := r.subCharge, r.qCharge, r.qInt
	isSub := intermediateCharge == &r.subCharge
	defer func() {
		r.depSrc.r, r.curResult, r.curRow = prevDep, prevResult, prevRow
		r.curAggBudget, r.curIntBudget, r.curCancel = prevAgg, prevInt, prevCancel
		if !isSub {
			r.subCharge = prevSub
		}
		r.qCharge, r.qInt = prevQCharge, prevQInt
	}()

	var qBudget *qcell.AggregateBudget
	if budget != nil {
		if budget != prevAgg {
			rem := budget.limit
			if rem >= 0 {
				rem = max(rem-budget.used.Load(), 0)
			}
			r.qAgg.Begin(rem)
		}
		qBudget = &r.qAgg
	}
	qInt := bindQIntBudget(&r.qInt, intermediate)
	var qCancel *qcell.CancelFlag
	if cancel != nil {
		if cancel != prevCancel {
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
	if !isSub {
		r.subCharge = 0
	}
	r.qCharge = 0

	var deps sqlscalar.DependencySource
	if result != nil {
		deps = &r.depSrc
	}
	err := r.state.EvalNodes(deps, row, start, end, arena, qBudget, qInt, &r.qCharge, qCancel)
	if r.qCharge != 0 && intermediate != nil {
		if rErr := intermediate.reserve("scalar expression workspace", r.qCharge); rErr != nil {
			return rErr
		}
		if intermediateCharge != nil {
			*intermediateCharge = saturatedBytes(*intermediateCharge, r.qCharge)
		}
	}
	if !isSub && r.subCharge != 0 && intermediateCharge != nil {
		*intermediateCharge = saturatedBytes(*intermediateCharge, r.subCharge)
	}
	return mapScalarIntErr(err, intermediate)
}

func (r *statementScalar) evalCasePredicate(ctx *scalarEvalCtx, index int32) (tri, error) {
	prevDep, prevResult, prevRow := r.depSrc.r, r.curResult, r.curRow
	prevAgg, prevInt, prevCancel := r.curAggBudget, r.curIntBudget, r.curCancel
	prevSubCharge, prevQCharge, prevQInt := r.subCharge, r.qCharge, r.qInt
	isSub := ctx.charge == &r.subCharge
	defer func() {
		r.depSrc.r, r.curResult, r.curRow = prevDep, prevResult, prevRow
		r.curAggBudget, r.curIntBudget, r.curCancel = prevAgg, prevInt, prevCancel
		if !isSub {
			r.subCharge = prevSubCharge
		}
		r.qCharge, r.qInt = prevQCharge, prevQInt
	}()

	var qBudget *qcell.AggregateBudget
	if ctx.budget != nil {
		if ctx.budget != prevAgg {
			rem := ctx.budget.limit
			if rem >= 0 {
				rem = max(rem-ctx.budget.used.Load(), 0)
			}
			r.qAgg.Begin(rem)
		}
		qBudget = &r.qAgg
	}
	var deps sqlscalar.DependencySource
	if ctx.result != nil {
		r.depSrc.r = ctx.result
		deps = &r.depSrc
	}
	r.curResult = ctx.result
	r.curRow = ctx.row
	r.curAggBudget = ctx.budget
	r.curIntBudget = ctx.intermediate
	r.curCancel = ctx.cancel
	if !isSub {
		r.subCharge = 0
	}
	var qCancel *qcell.CancelFlag
	if ctx.cancel != nil {
		if ctx.cancel != prevCancel {
			bindQCancel(&r.qCancel, ctx.cancel)
		}
		qCancel = &r.qCancel
	}
	sctx := sqlscalar.EvalCtx{
		Deps:         deps,
		Row:          ctx.row,
		Arena:        ctx.arena,
		Budget:       qBudget,
		Intermediate: bindQIntBudget(&r.qInt, ctx.intermediate),
		Charge:       ctx.charge,
		Cancel:       qCancel,
	}
	t, err := r.state.EvalCasePredicate(&sctx, index)
	if !isSub && r.subCharge != 0 && ctx.charge != nil {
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

// --- Thin package-internal helper shims ---

func builtinScalarFuncValueType(name string) ValueType {
	vt := sqlscalar.BuiltinScalarFuncValueType(name)
	if vt != TypeAny {
		return vt
	}
	if evt, ok := extScalarFuncValueType(name); ok {
		return evt
	}
	if isBuiltinSQLStringFunc(name) {
		return TypeString
	}
	return TypeAny
}

func builtinScalarFuncRepresentation(name string) OutputRepresentation {
	switch builtinScalarFuncValueType(name) {
	case TypeNumber:
		return OutputSQLNumber
	case TypeBool:
		return OutputSQLBool
	case TypeString:
		return OutputSQLText
	default:
		return OutputJSON
	}
}

func isJSONReturningFunc(name string) bool {
	switch name {
	case "json_build_object", "jsonb_build_object",
		"json_build_array", "jsonb_build_array",
		"to_json", "to_jsonb",
		"json_extract_path", "jsonb_extract_path",
		"json_strip_nulls", "jsonb_strip_nulls",
		"json_set", "jsonb_set":
		return true
	default:
		return false
	}
}

func timestampReturningFuncKind(name string) sqlast.TimestampTypeKind {
	switch name {
	case "now", "current_timestamp", "transaction_timestamp",
		"clock_timestamp", "statement_timestamp",
		"to_timestamp", "make_timestamptz":
		return sqlast.TimestampTypeWithTZ
	case "make_timestamp", "localtimestamp":
		return sqlast.TimestampTypeNoTZ
	default:
		return sqlast.TimestampTypeNone
	}
}

func decimalOperation(op sqlast.ScalarOp) (sqlScalarArithmeticOp, bool) {
	switch op {
	case sqlast.ScalarAdd:
		return sqlScalarAdd, true
	case sqlast.ScalarSubtract:
		return sqlScalarSubtract, true
	case sqlast.ScalarMultiply:
		return sqlScalarMultiply, true
	case sqlast.ScalarDivide:
		return sqlScalarDivide, true
	case sqlast.ScalarModulo:
		return sqlScalarModulo, true
	default:
		return 0, false
	}
}

func resizeSlice[T any](s []T, n int) []T {
	if cap(s) >= n {
		return s[:n]
	}
	return make([]T, n)
}

func nullScalarValue() statementScalarValue {
	return statementScalarValue{Value: sqlscalar.Scalar{Kind: kindNull}}
}

func arenaStringValue(arena *[]byte, start int) statementScalarValue {
	s := byteview.String((*arena)[start:])
	return statementScalarValue{Value: sqlscalar.Scalar{Kind: kindString, SVal: s}}
}

func arenaJSONValue(arena *[]byte, start int) statementScalarValue {
	raw := (*arena)[start:]
	return statementScalarValue{
		Value: sqlscalar.Scalar{Kind: kindContainer, Raw: raw},
		Cell:  qcell.RawCell(qcell.KindContainer, raw),
		Exact: true,
	}
}

func arenaIntScalar(arena *[]byte, v int64) sqlscalar.Scalar {
	start := len(*arena)
	*arena = strconv.AppendInt(*arena, v, 10)
	return sqlscalar.Scalar{Kind: kindNumber, IsInt: true, IVal: v, Num: (*arena)[start:], Raw: (*arena)[start:]}
}

func arenaFloatScalar(arena *[]byte, f float64) sqlscalar.Scalar {
	start := len(*arena)
	switch {
	case math.IsNaN(f):
		*arena = append(*arena, "NaN"...)
	case math.IsInf(f, 1):
		*arena = append(*arena, "Infinity"...)
	case math.IsInf(f, -1):
		*arena = append(*arena, "-Infinity"...)
	default:
		*arena = strconv.AppendFloat(*arena, f, 'g', -1, 64)
	}
	b := (*arena)[start:]
	return sqlscalar.Scalar{Kind: kindNumber, Num: b, Raw: b}
}

func requireStringArg(name string, v statementScalarValue) (string, error) {
	switch v.Value.Kind {
	case kindString:
		return v.Value.SVal, nil
	case kindBool:
		if v.Value.BVal {
			return "true", nil
		}
		return "false", nil
	case kindNumber:
		if v.Value.IsInt {
			return strconv.FormatInt(v.Value.IVal, 10), nil
		}
		return byteview.String(v.Value.Num), nil
	default:
		return "", &ScalarTypeError{Operation: name, Left: valueTypeOfScalar(fromSScalar(v.Value)), Right: TypeString}
	}
}

func requireInt64Arg(name string, v statementScalarValue) (int64, error) {
	if v.Direct || v.Exact {
		if n, ok := v.Cell.Int64(); ok {
			return n, nil
		}
	}
	if v.Value.Kind != kindNumber {
		return 0, &ScalarTypeError{Operation: name, Left: valueTypeOfScalar(fromSScalar(v.Value)), Right: TypeNumber}
	}
	if v.Value.IsInt {
		return v.Value.IVal, nil
	}
	if n, ok := sqlscalar.RoundNumberToInt64(v.Value.Num); ok {
		return n, nil
	}
	return 0, &ScalarTypeError{Operation: name, Left: TypeNumber, Right: TypeNumber}
}

func requireNumberArg(name string, v statementScalarValue) (float64, error) {
	if v.Direct || v.Exact {
		if n, ok := v.Cell.Int64(); ok {
			return float64(n), nil
		}
	}
	if v.Value.Kind != kindNumber {
		return 0, &ScalarTypeError{Operation: name, Left: valueTypeOfScalar(fromSScalar(v.Value)), Right: TypeNumber}
	}
	if v.Value.IsInt {
		return float64(v.Value.IVal), nil
	}
	f, err := strconv.ParseFloat(byteview.String(v.Value.Num), 64)
	if err != nil || math.IsNaN(f) || math.IsInf(f, 0) {
		return 0, sqlscalar.ErrScalarNumericRange
	}
	return f, nil
}

func growScalarArena(arena *[]byte, additional int) {
	if additional <= 0 || cap(*arena)-len(*arena) >= additional {
		return
	}
	need := len(*arena) + additional
	newCap := need
	if need <= maxRetainedScalarEvalArenaBytes {
		if doubled := cap(*arena) * 2; doubled > newCap {
			newCap = min(doubled, maxRetainedScalarEvalArenaBytes)
		}
	}
	buf := make([]byte, len(*arena), newCap)
	copy(buf, *arena)
	*arena = buf
}

func (b *intermediateBudget) reserveScalarArena(charge *int64, arena *[]byte, need int64, resource string) error {
	if need <= 0 || int64(cap(*arena)-len(*arena)) >= need {
		return nil
	}
	if b == nil {
		return nil
	}
	if err := b.reserve(resource, need); err != nil {
		return err
	}
	if charge != nil {
		*charge = saturatedBytes(*charge, need)
	}
	return nil
}

func classifyComputedNumber(raw []byte) scalar {
	if len(raw) == 0 {
		return scalar{kind: kindNull}
	}
	if raw[0] != '+' && bytes.IndexAny(raw, ".eE") < 0 {
		if i, err := strconv.ParseInt(byteview.String(raw), 10, 64); err == nil {
			return scalar{kind: kindNumber, isInt: true, ival: i, num: raw, raw: raw}
		}
	}
	return scalar{kind: kindNumber, num: raw, raw: raw}
}

func scalarFromResultCell(cell Cell, scratch *[]byte) scalar {
	return fromSScalar(sqlscalar.ScalarFromResultCell(toQCell(cell), scratch))
}

func valueTypeOfScalar(value scalar) ValueType {
	return sqlscalar.ValueTypeOfScalar(toSScalar(value))
}

func scalarValueTypeName(value ValueType) string {
	return sqlscalar.ScalarValueTypeName(value)
}

func castScalarBoolean(pos int, left statementScalarValue) (statementScalarValue, error) {
	return sqlscalar.CastScalarBoolean(pos, left)
}

func castScalarText(left statementScalarValue) statementScalarValue {
	return sqlscalar.CastScalarText(left)
}

func castScalarArray(pos int, value statementScalarValue, arena *[]byte, intermediate *intermediateBudget, charge *int64) (statementScalarValue, error) {
	var st sqlscalar.State
	var qi qcell.IntermediateBudget
	var qCharge int64
	node := sqlscalar.Node{Kind: sqlscalar.NodeCast, Cast: sqlast.ScalarCastArray, Pos: pos}
	out, err := st.EvalCast(&node, value, arena, nil, bindQIntBudget(&qi, intermediate), &qCharge)
	if qCharge != 0 && intermediate != nil {
		if rErr := intermediate.reserve("scalar cast workspace", qCharge); rErr != nil {
			return statementScalarValue{}, rErr
		}
		*charge = saturatedBytes(*charge, qCharge)
	}
	return out, mapWindowErr(err)
}

func evalJSONBConcat(left, right statementScalarValue, arena *[]byte, intermediate *intermediateBudget, charge *int64) (statementScalarValue, error) {
	var qi qcell.IntermediateBudget
	var qCharge int64
	out, err := sqlscalar.EvalJSONBConcat(left, right, arena, bindQIntBudget(&qi, intermediate), &qCharge)
	if qCharge != 0 && intermediate != nil {
		if rErr := intermediate.reserve("scalar jsonb concat", qCharge); rErr != nil {
			return statementScalarValue{}, rErr
		}
		*charge = saturatedBytes(*charge, qCharge)
	}
	return out, mapWindowErr(err)
}

func evalJSONBDelete(pos int, left, right statementScalarValue, arena *[]byte, intermediate *intermediateBudget, charge *int64) (statementScalarValue, error) {
	var qi qcell.IntermediateBudget
	var qCharge int64
	out, err := sqlscalar.EvalJSONBDelete(pos, left, right, arena, bindQIntBudget(&qi, intermediate), &qCharge)
	if qCharge != 0 && intermediate != nil {
		if rErr := intermediate.reserve("scalar jsonb delete", qCharge); rErr != nil {
			return statementScalarValue{}, rErr
		}
		*charge = saturatedBytes(*charge, qCharge)
	}
	return out, mapWindowErr(err)
}

func regexFlags(insensitive bool) string {
	if insensitive {
		return "i"
	}
	return ""
}

func cachedCompiledPGRegexp(pat, flags string) (*compiledPGRegexp, error) {
	return sqlscalar.CachedCompiledPGRegexp(pat, flags)
}

func cachedPGRegexp(pat, flags string) (*regexp.Regexp, error) {
	cr, err := sqlscalar.CachedCompiledPGRegexp(pat, flags)
	if err != nil {
		return nil, err
	}
	return cr.Regexp(), nil
}

func appendRegexpReplace(arena *[]byte, cr *compiledPGRegexp, src, repl string, global bool, intermediate *intermediateBudget, charge *int64, cancel *CancelFlag) (string, error) {
	var qi qcell.IntermediateBudget
	var qc qcell.CancelFlag
	var qCharge int64
	out, err := sqlscalar.AppendRegexpReplace(arena, cr, src, repl, global, bindQIntBudget(&qi, intermediate), &qCharge, bindQCancel(&qc, cancel))
	if qCharge != 0 && intermediate != nil {
		if rErr := intermediate.reserve("scalar regexp_replace", qCharge); rErr != nil {
			return "", rErr
		}
		*charge = saturatedBytes(*charge, qCharge)
	}
	return out, mapWindowErr(err)
}

func appendLower(arena *[]byte, s string, intermediate *intermediateBudget, charge *int64) (string, error) {
	var qi qcell.IntermediateBudget
	var qCharge int64
	out, err := sqlscalar.AppendLower(arena, s, bindQIntBudget(&qi, intermediate), &qCharge)
	if qCharge != 0 && intermediate != nil {
		if rErr := intermediate.reserve("scalar lower", qCharge); rErr != nil {
			return "", rErr
		}
		*charge = saturatedBytes(*charge, qCharge)
	}
	return out, mapWindowErr(err)
}

func appendUpper(arena *[]byte, s string, intermediate *intermediateBudget, charge *int64) (string, error) {
	var qi qcell.IntermediateBudget
	var qCharge int64
	out, err := sqlscalar.AppendUpper(arena, s, bindQIntBudget(&qi, intermediate), &qCharge)
	if qCharge != 0 && intermediate != nil {
		if rErr := intermediate.reserve("scalar upper", qCharge); rErr != nil {
			return "", rErr
		}
		*charge = saturatedBytes(*charge, qCharge)
	}
	return out, mapWindowErr(err)
}

func isASCII(s string) bool                     { return sqlscalar.IsASCII(s) }
func runeCountFast(s string) int                { return sqlscalar.RuneCountFast(s) }
func trimLeftSpaceFast(s string) string         { return sqlscalar.TrimLeftSpaceFast(s) }
func trimRightSpaceFast(s string) string        { return sqlscalar.TrimRightSpaceFast(s) }
func trimSQLSpace(s string) string              { return sqlscalar.TrimSQLSpace(s) }
func appendPGQChar(dst []byte, s string) []byte { return sqlscalar.AppendPGQChar(dst, s) }
func equalFoldASCII(a, lower string) bool       { return sqlscalar.EqualFoldASCII(a, lower) }
func formatPGType(oid, typmod int64) string     { return sqlscalar.FormatPGType(oid, typmod) }
func pgInputIsValid(text, target string, cancel *CancelFlag) (bool, error) {
	var qc qcell.CancelFlag
	ok, err := sqlscalar.PGInputIsValid(text, target, bindQCancel(&qc, cancel))
	return ok, mapWindowErr(err)
}
func timestampFromEpochSeconds(secs float64) (time.Time, error) {
	return sqlscalar.TimestampFromEpochSeconds(secs)
}
func parsePGInterval(s string) (years, months, days int, dur time.Duration, ok bool) {
	return sqlscalar.ParsePGInterval(s)
}
func evalIntervalBinary(arena *[]byte, leftStr, rightStr string, subtract bool) (scalar, bool, error) {
	v, ok, err := sqlscalar.EvalIntervalBinary(arena, leftStr, rightStr, subtract)
	return fromSScalar(v), ok, err
}
func evalIntervalUnary(arena *[]byte, s string, negate bool) (scalar, bool, error) {
	v, ok, err := sqlscalar.EvalIntervalUnary(arena, s, negate)
	return fromSScalar(v), ok, err
}

func truncateRunes(s string, maxRunes int) string {
	if maxRunes <= 0 {
		return ""
	}
	if len(s) <= maxRunes {
		return s
	}
	n := 0
	for i := range s {
		if n == maxRunes {
			return s[:i]
		}
		n++
	}
	return s
}

func trimRightASCIISpace(s string) string {
	end := len(s)
	for end > 0 && s[end-1] == ' ' {
		end--
	}
	return s[:end]
}

func buildPooledJSONIndex(buf *[]vibejson.IndexEntry, src []byte) (vibejson.Index, error) {
	need := max(len(src)/8+8, 1)
	limit := len(src) + 2
	for {
		if cap(*buf) < need {
			*buf = make([]vibejson.IndexEntry, need)
		}
		idx, err := vibejson.BuildIndex(src, (*buf)[:cap(*buf)])
		if err != document.ErrIndexFull || cap(*buf) >= limit {
			return idx, err
		}
		next := cap(*buf) * 2
		if next < need || next > limit {
			next = limit
		}
		need = next
	}
}

func upperTypeName(t sqlast.SQLType) string {
	return strings.ToUpper(t.String())
}

func inferParameterOperand(r *statementScalar, param, other int32) {
	node := &r.state.Nodes[param]
	if node.Kind != statementScalarLiteral || node.Operand.Kind != sqlast.OperandParam ||
		node.SQLType != sqlast.SQLTypeUnknown {
		return
	}
	if t := r.state.Nodes[other].SQLType; t.IsInteger() {
		node.SQLType = t
	}
}

func coerceIntegerParameter(node *statementScalarNode) error {
	value := node.Bound
	switch value.Kind {
	case kindString:
		bits := 64
		switch node.SQLType {
		case sqlast.SQLTypeInt2:
			bits = 16
		case sqlast.SQLTypeInt4:
			bits = 32
		}
		n, err := pginput.Integer(value.SVal, bits, nil)
		switch err {
		case nil:
		case pginput.ErrIntegerRange:
			return &ScalarIntegerRangeError{Pos: node.Pos, Type: node.SQLType}
		default:
			return &ScalarInvalidTextError{Pos: node.Pos, Target: upperTypeName(node.SQLType)}
		}
		node.Bound = sqlscalar.Scalar{Kind: kindNumber, IsInt: true, IVal: n}
	case kindNumber:
		var n int64
		ok := false
		if value.IsInt {
			n, ok = value.IVal, true
		} else {
			n, ok = sqlscalar.RoundNumberToInt64(value.Num)
		}
		if !ok {
			return &ScalarIntegerRangeError{Pos: node.Pos, Type: node.SQLType}
		}
		if (node.SQLType == sqlast.SQLTypeInt2 && (n < math.MinInt16 || n > math.MaxInt16)) ||
			(node.SQLType == sqlast.SQLTypeInt4 && (n < math.MinInt32 || n > math.MaxInt32)) {
			return &ScalarIntegerRangeError{Pos: node.Pos, Type: node.SQLType}
		}
		node.Bound = sqlscalar.Scalar{Kind: kindNumber, IsInt: true, IVal: n}
	}
	return nil
}

func literalType(s *Statement, v sqlast.Operand) sqlast.SQLType {
	if v.Kind == sqlast.OperandParam {
		if s == nil {
			return sqlast.SQLTypeUnknown
		}
		return s.ParameterType(v.Ordinal).SQLType()
	}
	return sqlast.OperandType(v)
}

func appendSQLNumeric(dst []byte, text string) ([]byte, []byte, bool) {
	return sqlscalar.AppendSQLNumeric(dst, text)
}

func appendCanonicalJSONB(dst, raw []byte) []byte {
	return sqlscalar.AppendCanonicalJSONB(dst, raw)
}

func appendJSONArrayAsPGArray(dst, raw []byte) ([]byte, bool) {
	return sqlscalar.AppendJSONArrayAsPGArray(dst, raw)
}

func appendISODate(dst []byte, t time.Time) []byte {
	return sqlscalar.AppendISODate(dst, t)
}

func appendCanonicalTimestampUTC(dst []byte, tm time.Time) []byte {
	return sqlscalar.AppendCanonicalTimestampUTC(dst, tm)
}

func appendPGTimeOfDay(dst []byte, t time.Time, withTZ bool) []byte {
	return sqlscalar.AppendPGTimeOfDay(dst, t, withTZ)
}

func parseFlexibleTimestamp(s string) (time.Time, error) {
	return sqlscalar.ParseFlexibleTimestamp(s)
}

func evalInt64Binary(op sqlast.ScalarOp, a, b int64) (int64, bool) {
	return sqlscalar.EvalInt64Binary(op, a, b)
}

func truncateJSONStringArrayNames(dst, raw []byte) ([]byte, bool) {
	return sqlscalar.TruncateJSONStringArrayNames(dst, raw)
}

func parsePGIdent(str string, strict bool) ([]string, error) {
	return sqlscalar.ParsePGIdent(str, strict)
}

func RoundNumberToInt64(raw []byte) (int64, bool) {
	return sqlscalar.RoundNumberToInt64(raw)
}

func scalarValueIsNull(v statementScalarValue) bool {
	return v.Value.Kind == kindNull
}

var (
	_ scalardec.Op
	_ = utf8.RuneSelf
	_ = bytes.Equal
	_ = fmt.Sprintf
)
