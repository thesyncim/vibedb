package query

import (
	"math"
	"strconv"
	"strings"
	"sync"

	"github.com/thesyncim/vibedb/internal/exprjit"
	sqlast "github.com/thesyncim/vibedb/sql"
)

var (
	defaultVecJITOnce sync.Once
	defaultVecJITExec *TieredExprExecutor
)

func getDefaultVecJITExec() *TieredExprExecutor {
	defaultVecJITOnce.Do(func() {
		defaultVecJITExec = NewTieredExprExecutor(exprjit.DefaultCodeCacheBytes)
	})
	return defaultVecJITExec
}

// VecPipelineJITCols supplies full contiguous int64 columns and optional
// LSB-first null bitmaps (1 = NULL) indexed by VecPipelinePlan.JITCols slots.
type VecPipelineJITCols struct {
	Rows  int
	Cols  [exprjit.MaxCols][]int64
	Nulls [exprjit.MaxCols][]uint64
}

// VecPipelineJITResult reports the output of ExecuteJITColumnsInto.
type VecPipelineJITResult struct {
	RowsScanned   uint64
	Eval          exprjit.EvalResult
	OutIndices    []uint32
	GroupSums     []int64
	GroupCounts   []uint64
	GroupMins     []int64
	GroupMaxs     []int64
	UsedNativeJIT bool
}

type vecJITLowerer struct {
	schema   VecPipelineSchema
	nodes    []exprjit.Node
	colMap   [exprjit.MaxCols]int   // jitSlot -> UVecBatch colIdx
	colNodes [exprjit.MaxCols]int32 // jitSlot -> cached OpColRef node index (-1 if none)
	colSlot  map[int]uint8          // UVecBatch colIdx -> jitSlot
	numCols  int
}

func newVecJITLowerer(schema VecPipelineSchema) *vecJITLowerer {
	l := &vecJITLowerer{
		schema:  schema,
		colSlot: make(map[int]uint8, exprjit.MaxCols),
	}
	for i := range l.colNodes {
		l.colNodes[i] = -1
	}
	return l
}

func (l *vecJITLowerer) addNode(n exprjit.Node) (int32, bool) {
	if len(l.nodes) >= exprjit.MaxOps {
		return 0, false
	}
	idx := int32(len(l.nodes))
	l.nodes = append(l.nodes, n)
	return idx, true
}

func (l *vecJITLowerer) colRef(name string) (int32, uint8, bool) {
	col, ok := l.schema.lookup(name)
	if !ok {
		return 0, 0, false
	}
	switch col.Type {
	case UVecTypeInt64, UVecTypeDate, UVecTypeTimestamp, UVecTypeBool:
	default:
		return 0, 0, false
	}
	slot, exists := l.colSlot[col.ColIdx]
	if !exists {
		if l.numCols >= exprjit.MaxCols {
			return 0, 0, false
		}
		slot = uint8(l.numCols)
		l.colMap[slot] = col.ColIdx
		l.colSlot[col.ColIdx] = slot
		l.numCols++
	}
	// Reuse existing OpColRef node so DAGs stay compact for ARM64 NEON (<= 6 nodes).
	if l.colNodes[slot] >= 0 {
		return l.colNodes[slot], slot, true
	}
	idx, ok := l.addNode(exprjit.ColRef(slot))
	if ok {
		l.colNodes[slot] = idx
	}
	return idx, slot, ok
}

func (l *vecJITLowerer) pathRef(p *sqlast.PathExpr) (int32, uint8, bool) {
	if p == nil || len(p.Segments) == 0 {
		return 0, 0, false
	}
	return l.colRef(p.Segments[len(p.Segments)-1].Key)
}

func (l *vecJITLowerer) loadOperand(op sqlast.Operand) (int32, bool) {
	switch op.Kind {
	case sqlast.OperandNumber:
		v, err := strconv.ParseInt(op.Text, 10, 64)
		if err != nil {
			return 0, false
		}
		return l.addNode(exprjit.ConstI64(v))
	case sqlast.OperandBool:
		var v int64
		if op.Bool {
			v = 1
		}
		return l.addNode(exprjit.ConstI64(v))
	default:
		return 0, false
	}
}

func sqlCmpToJITOp(op sqlast.CmpOp) (exprjit.Op, bool) {
	switch op {
	case sqlast.OpEq:
		return exprjit.OpEq, true
	case sqlast.OpNe:
		return exprjit.OpNe, true
	case sqlast.OpLt:
		return exprjit.OpLt, true
	case sqlast.OpLe:
		return exprjit.OpLe, true
	case sqlast.OpGt:
		return exprjit.OpGt, true
	case sqlast.OpGe:
		return exprjit.OpGe, true
	default:
		return exprjit.OpInvalid, false
	}
}

func (l *vecJITLowerer) lowerExpr(e *sqlast.Expr) (int32, bool) {
	if e == nil {
		return 0, false
	}
	switch e.Kind {
	case sqlast.ExprConstant:
		if e.Value.Kind != sqlast.OperandBool {
			return 0, false
		}
		var v int64
		if e.Value.Bool {
			v = 1
		}
		c0, ok := l.addNode(exprjit.ConstI64(v))
		if !ok {
			return 0, false
		}
		c1, ok := l.addNode(exprjit.ConstI64(1))
		if !ok {
			return 0, false
		}
		return l.addNode(exprjit.Binary(exprjit.OpEq, c0, c1))

	case sqlast.ExprNot:
		if len(e.Kids) != 1 {
			return 0, false
		}
		a, ok := l.lowerExpr(e.Kids[0])
		if !ok {
			return 0, false
		}
		return l.addNode(exprjit.Unary(exprjit.OpNot, a))

	case sqlast.ExprAnd, sqlast.ExprOr:
		if len(e.Kids) == 0 {
			return 0, false
		}
		acc, ok := l.lowerExpr(e.Kids[0])
		if !ok {
			return 0, false
		}
		jOp := exprjit.OpAnd
		if e.Kind == sqlast.ExprOr {
			jOp = exprjit.OpOr
		}
		for i := 1; i < len(e.Kids); i++ {
			b, ok := l.lowerExpr(e.Kids[i])
			if !ok {
				return 0, false
			}
			acc, ok = l.addNode(exprjit.Binary(jOp, acc, b))
			if !ok {
				return 0, false
			}
		}
		return acc, true

	case sqlast.ExprIsNull:
		a, _, ok := l.pathRef(e.Path)
		if !ok {
			return 0, false
		}
		jop := exprjit.OpIsNull
		if e.Negated {
			jop = exprjit.OpIsNotNull
		}
		return l.addNode(exprjit.Unary(jop, a))

	case sqlast.ExprScalarIsNull:
		a, ok := l.lowerScalar(e.ScalarLeft)
		if !ok {
			return 0, false
		}
		jop := exprjit.OpIsNull
		if e.Negated {
			jop = exprjit.OpIsNotNull
		}
		return l.addNode(exprjit.Unary(jop, a))

	case sqlast.ExprCompare:
		jop, ok := sqlCmpToJITOp(e.Op)
		if !ok {
			return 0, false
		}
		var a int32
		if e.Path != nil {
			a, _, ok = l.pathRef(e.Path)
		} else if e.ScalarLeft != nil {
			a, ok = l.lowerScalar(e.ScalarLeft)
		} else {
			return 0, false
		}
		if !ok {
			return 0, false
		}
		var b int32
		if e.RightPath != nil {
			b, _, ok = l.pathRef(e.RightPath)
		} else {
			b, ok = l.loadOperand(e.Value)
		}
		if !ok {
			return 0, false
		}
		// Normalize (a < b) to (b > a) so eligible DAGs hit the ARM64 NEON CMGT.2D loop.
		if jop == exprjit.OpLt {
			return l.addNode(exprjit.Binary(exprjit.OpGt, b, a))
		}
		return l.addNode(exprjit.Binary(jop, a, b))

	case sqlast.ExprScalarCompare:
		jop, ok := sqlCmpToJITOp(e.Op)
		if !ok {
			return 0, false
		}
		a, ok := l.lowerScalar(e.ScalarLeft)
		if !ok {
			return 0, false
		}
		b, ok := l.lowerScalar(e.ScalarRight)
		if !ok {
			return 0, false
		}
		if jop == exprjit.OpLt {
			return l.addNode(exprjit.Binary(exprjit.OpGt, b, a))
		}
		return l.addNode(exprjit.Binary(jop, a, b))

	case sqlast.ExprBetween:
		if len(e.List) != 2 {
			return 0, false
		}
		var a int32
		var ok bool
		if e.Path != nil {
			a, _, ok = l.pathRef(e.Path)
		} else if e.ScalarLeft != nil {
			a, ok = l.lowerScalar(e.ScalarLeft)
		} else {
			return 0, false
		}
		if !ok {
			return 0, false
		}
		lo, ok := l.loadOperand(e.List[0])
		if !ok {
			return 0, false
		}
		hi, ok := l.loadOperand(e.List[1])
		if !ok {
			return 0, false
		}
		r, ok := l.addNode(exprjit.Ternary(exprjit.OpBetween, a, lo, hi))
		if !ok {
			return 0, false
		}
		if e.Negated {
			return l.addNode(exprjit.Unary(exprjit.OpNot, r))
		}
		return r, true

	case sqlast.ExprIn:
		// Lower integer IN (...) lists fitting in a 64-value window directly to
		// branchless exprjit.OpInBitset64.
		if e.Subquery != nil || len(e.List) == 0 || len(e.List) > 64 {
			return 0, false
		}
		var a int32
		var ok bool
		if e.Path != nil {
			a, _, ok = l.pathRef(e.Path)
		} else if e.ScalarLeft != nil {
			a, ok = l.lowerScalar(e.ScalarLeft)
		} else {
			return 0, false
		}
		if !ok {
			return 0, false
		}
		vals := make([]int64, len(e.List))
		minV, maxV := int64(math.MaxInt64), int64(math.MinInt64)
		for i, op := range e.List {
			if op.Kind != sqlast.OperandNumber {
				return 0, false
			}
			v, err := strconv.ParseInt(op.Text, 10, 64)
			if err != nil {
				return 0, false
			}
			vals[i] = v
			if v < minV {
				minV = v
			}
			if v > maxV {
				maxV = v
			}
		}
		if uint64(maxV)-uint64(minV) >= 64 || minV > math.MaxInt64-63 {
			return 0, false
		}
		var mask uint64
		for _, v := range vals {
			mask |= uint64(1) << uint(v-minV)
		}
		r, ok := l.addNode(exprjit.InBitset64(a, minV, mask))
		if !ok {
			return 0, false
		}
		if e.Negated {
			return l.addNode(exprjit.Unary(exprjit.OpNot, r))
		}
		return r, true

	default:
		return 0, false
	}
}

func (l *vecJITLowerer) lowerScalar(s *sqlast.ScalarExpr) (int32, bool) {
	if s == nil {
		return 0, false
	}
	switch s.Kind {
	case sqlast.ScalarPath:
		idx, _, ok := l.pathRef(s.Path)
		return idx, ok
	case sqlast.ScalarLiteral:
		return l.loadOperand(s.Value)
	case sqlast.ScalarUnary:
		if s.Op != sqlast.ScalarNegative {
			return 0, false
		}
		a, ok := l.lowerScalar(s.Left)
		if !ok {
			return 0, false
		}
		return l.addNode(exprjit.Unary(exprjit.OpNeg, a))
	case sqlast.ScalarBinary:
		// Lower constant integer DIV/MOD to Granlund-Montgomery signed magic multiply-high.
		if (s.Op == sqlast.ScalarDivide || s.Op == sqlast.ScalarModulo) &&
			s.Right != nil && s.Right.Kind == sqlast.ScalarLiteral && s.Right.Value.Kind == sqlast.OperandNumber {
			d, err := strconv.ParseInt(s.Right.Value.Text, 10, 64)
			if err != nil || d == 0 {
				return 0, false
			}
			a, ok := l.lowerScalar(s.Left)
			if !ok {
				return 0, false
			}
			jop := exprjit.OpDivConst
			if s.Op == sqlast.ScalarModulo {
				jop = exprjit.OpModConst
			}
			n := exprjit.Unary(jop, a)
			n.Imm = d
			return l.addNode(n)
		}
		a, ok := l.lowerScalar(s.Left)
		if !ok {
			return 0, false
		}
		b, ok := l.lowerScalar(s.Right)
		if !ok {
			return 0, false
		}
		var jop exprjit.Op
		switch s.Op {
		case sqlast.ScalarAdd:
			jop = exprjit.OpAdd
		case sqlast.ScalarSubtract:
			jop = exprjit.OpSub
		case sqlast.ScalarMultiply:
			jop = exprjit.OpMul
		case sqlast.ScalarCoalesce:
			jop = exprjit.OpCoalesce
		case sqlast.ScalarLeast:
			jop = exprjit.OpMin2
		case sqlast.ScalarGreatest:
			jop = exprjit.OpMax2
		default:
			return 0, false
		}
		return l.addNode(exprjit.Binary(jop, a, b))
	case sqlast.ScalarCase:
		if s.Left != nil || s.Else == nil || len(s.Whens) == 0 {
			return 0, false
		}
		cur, ok := l.lowerScalar(s.Else)
		if !ok {
			return 0, false
		}
		for i := len(s.Whens) - 1; i >= 0; i-- {
			w := s.Whens[i]
			if w.Predicate == nil || w.Result == nil {
				return 0, false
			}
			cond, ok := l.lowerExpr(w.Predicate)
			if !ok {
				return 0, false
			}
			res, ok := l.lowerScalar(w.Result)
			if !ok {
				return 0, false
			}
			cur, ok = l.addNode(exprjit.Ternary(exprjit.OpSelect, cond, res, cur))
			if !ok {
				return 0, false
			}
		}
		return cur, true
	default:
		return 0, false
	}
}

func attachVecPipelineJIT(plan *VecPipelinePlan, schema VecPipelineSchema, opts VecPipelineOptions) {
	if plan == nil || plan.Rewritten == nil {
		return
	}
	if opts.DisableJIT {
		plan.JITReason = "disabled"
		return
	}
	stmt := plan.Rewritten
	if stmt.Having != nil || len(stmt.Windows) > 0 || stmt.Distinct {
		plan.JITReason = "unsupported-clause"
		return
	}
	if plan.TopK > 0 {
		plan.JITReason = "topk"
		return
	}
	if stmt.Where == nil && len(stmt.GroupBy) == 0 && len(stmt.Columns) == 0 {
		plan.JITReason = "empty"
		return
	}

	l := newVecJITLowerer(schema)
	filterNode := -1
	if stmt.Where != nil {
		fn, ok := l.lowerExpr(stmt.Where)
		if !ok {
			plan.JITReason = "predicate-unsupported"
			return
		}
		filterNode = int(fn)
	}

	// Inspect SELECT aggregate expressions for a fused SUM/MIN/MAX/COUNT value node.
	valueNode := -1
	hasCount := false
	hasAgg := false
	hasMinMax := false
	hasValueExpr := false
	var aggTargetKey string
	for _, rc := range stmt.Columns {
		if rc.AggDistinct || rc.AggFilter != nil || rc.Window != nil {
			plan.JITReason = "agg-unsupported"
			return
		}
		switch {
		case rc.Agg == sqlast.AggCount && rc.Path == nil && rc.Scalar == nil:
			hasCount = true
			hasAgg = true
		case rc.Agg == sqlast.AggSum || rc.Agg == sqlast.AggMin || rc.Agg == sqlast.AggMax:
			if rc.Agg == sqlast.AggMin || rc.Agg == sqlast.AggMax {
				hasMinMax = true
			}
			hasAgg = true
			if valueNode >= 0 {
				// Multiple distinct value aggregates require Tier-1 unless identical.
				if rc.Path != nil && len(rc.Path.Segments) > 0 && strings.EqualFold(aggTargetKey, rc.Path.Segments[len(rc.Path.Segments)-1].Key) {
					continue
				}
				plan.JITReason = "multi-agg"
				return
			}
			if rc.Path != nil && len(rc.Path.Segments) > 0 {
				vn, _, ok := l.pathRef(rc.Path)
				if !ok {
					plan.JITReason = "agg-type"
					return
				}
				valueNode = int(vn)
				aggTargetKey = rc.Path.Segments[len(rc.Path.Segments)-1].Key
			} else if rc.Scalar != nil {
				vn, ok := l.lowerScalar(rc.Scalar)
				if !ok {
					plan.JITReason = "agg-expr"
					return
				}
				valueNode = int(vn)
				hasValueExpr = rc.Scalar.Kind != sqlast.ScalarPath
			} else {
				plan.JITReason = "agg-shape"
				return
			}
		case rc.Scalar != nil && rc.Scalar.Kind == sqlast.ScalarAggregate:
			if rc.Scalar.Agg != sqlast.AggSum && rc.Scalar.Agg != sqlast.AggMin && rc.Scalar.Agg != sqlast.AggMax && rc.Scalar.Agg != sqlast.AggCount {
				plan.JITReason = "agg-unsupported"
				return
			}
			hasAgg = true
			if rc.Scalar.Agg == sqlast.AggCount && rc.Scalar.Left == nil && rc.Scalar.Path == nil {
				hasCount = true
				continue
			}
			if rc.Scalar.Agg == sqlast.AggMin || rc.Scalar.Agg == sqlast.AggMax {
				hasMinMax = true
			}
			if valueNode >= 0 {
				plan.JITReason = "multi-agg"
				return
			}
			if rc.Scalar.Left != nil {
				vn, ok := l.lowerScalar(rc.Scalar.Left)
				if !ok {
					plan.JITReason = "agg-expr"
					return
				}
				valueNode = int(vn)
				hasValueExpr = rc.Scalar.Left.Kind != sqlast.ScalarPath
			} else if len(rc.Scalar.Whens) == 1 && rc.Scalar.Whens[0].Result != nil {
				vn, ok := l.lowerScalar(rc.Scalar.Whens[0].Result)
				if !ok {
					plan.JITReason = "agg-expr"
					return
				}
				valueNode = int(vn)
				hasValueExpr = rc.Scalar.Whens[0].Result.Kind != sqlast.ScalarPath
			} else if rc.Scalar.Path != nil {
				vn, _, ok := l.pathRef(rc.Scalar.Path)
				if !ok {
					plan.JITReason = "agg-type"
					return
				}
				valueNode = int(vn)
			} else {
				plan.JITReason = "agg-shape"
				return
			}
		}
	}

	var sink exprjit.SinkKind
	groupCol := -1
	maxGroups := 0
	if len(stmt.GroupBy) == 1 && opts.GroupDomainHint > 0 && opts.GroupDomainHint <= exprjit.MaxGroups {
		if valueNode < 0 {
			plan.JITReason = "group-no-value"
			return
		}
		// Register group column in colMap without emitting a redundant DAG node.
		gp := stmt.GroupBy[0]
		if gp == nil || len(gp.Segments) == 0 {
			plan.JITReason = "group-path"
			return
		}
		gcol, ok := schema.lookup(gp.Segments[len(gp.Segments)-1].Key)
		if !ok || gcol.Type != UVecTypeInt64 {
			plan.JITReason = "group-type"
			return
		}
		slot, exists := l.colSlot[gcol.ColIdx]
		if !exists {
			if l.numCols >= exprjit.MaxCols {
				plan.JITReason = "max-cols"
				return
			}
			slot = uint8(l.numCols)
			l.colMap[slot] = gcol.ColIdx
			l.colSlot[gcol.ColIdx] = slot
			l.numCols++
		}
		groupCol = int(slot)
		maxGroups = opts.GroupDomainHint
		if hasMinMax {
			sink = exprjit.SinkGroupMinMaxSumCount
		} else {
			sink = exprjit.SinkGroupCodeSum
		}
	} else if len(stmt.GroupBy) > 0 {
		plan.JITReason = "group-unsupported"
		return
	} else if hasAgg {
		if valueNode >= 0 {
			if hasMinMax {
				sink = exprjit.SinkMinMaxSumCount
			} else {
				sink = exprjit.SinkSumI64
			}
		} else if hasCount {
			sink = exprjit.SinkCount
		} else {
			plan.JITReason = "agg-shape"
			return
		}
	} else if filterNode >= 0 {
		sink = exprjit.SinkFilterIndices
	} else {
		plan.JITReason = "no-op"
		return
	}

	rawProg := &exprjit.Program{
		Nodes:      l.nodes,
		NumCols:    l.numCols,
		FilterNode: filterNode,
		ValueNode:  valueNode,
		GroupCol:   groupCol,
		MaxGroups:  maxGroups,
		Sink:       sink,
	}
	prog := rawProg
	if opt, oerr := exprjit.Optimize(rawProg); oerr == nil {
		prog = opt
	}
	if _, err := exprjit.VerifyIR(prog); err != nil {
		plan.JITReason = "ir-rejected"
		return
	}
	exec := opts.JITExec
	if exec == nil {
		exec = getDefaultVecJITExec()
	}
	plan.JITProg = prog
	plan.JITCols = l.colMap
	plan.JITNumCols = l.numCols
	plan.JITGroupCol = groupCol
	plan.JITHasValueExpr = hasValueExpr
	plan.JITExec = exec
	if exprjit.NativeJITSupported() {
		plan.JITReason = "tier2-ready"
	} else {
		plan.JITReason = "fallback-nojit"
	}
}

func jitSinkName(s exprjit.SinkKind) string {
	switch s {
	case exprjit.SinkCount:
		return "Count"
	case exprjit.SinkSumI64:
		return "SumI64"
	case exprjit.SinkMinMaxSumCount:
		return "MinMaxSumCount"
	case exprjit.SinkFilterIndices:
		return "FilterIndices"
	case exprjit.SinkGroupCodeSum:
		return "GroupCodeSum"
	case exprjit.SinkGroupMinMaxSumCount:
		return "GroupMinMaxSumCount"
	default:
		return "None"
	}
}

func uvecNullMaskEmpty(m *UVecNullMask) bool {
	var acc uint64
	for i := range m {
		acc |= m[i]
	}
	return acc == 0
}

// ExecuteJITColumnsInto runs p.JITProg directly over contiguous columnar slices
// (bypassing 1,024-row VecPipelineBatch chunking) via TieredExprExecutor.
// Reusing sc executes at 0 B/op and 0 allocs/op warm.
func (p *VecPipelinePlan) ExecuteJITColumnsInto(in *VecPipelineJITCols, sc *VecPipelineScratch) (VecPipelineJITResult, error) {
	var out VecPipelineJITResult
	if p == nil || p.JITProg == nil || p.JITExec == nil || in == nil {
		return out, ErrVecPipelineUnsupported
	}
	if sc == nil {
		sc = &VecPipelineScratch{}
	}
	prog := p.JITProg
	n := in.Rows
	sc.jitIn.RowCount = n
	sc.jitIn.RowBase = 0
	for s := range p.JITNumCols {
		sc.jitIn.Cols[s] = in.Cols[s][:n]
		if len(in.Nulls[s]) > 0 {
			sc.jitIn.ColNulls[s] = in.Nulls[s]
		} else {
			sc.jitIn.ColNulls[s] = nil
		}
	}
	if prog.Sink == exprjit.SinkFilterIndices {
		if cap(sc.jitOutIdx) < n {
			sc.jitOutIdx = make([]uint32, n)
		}
		sc.jitOutIdx = sc.jitOutIdx[:n]
		sc.jitIn.OutIndices = sc.jitOutIdx
		sc.jitIn.GroupSums = nil
		sc.jitIn.GroupCounts = nil
	} else if prog.Sink == exprjit.SinkGroupCodeSum || prog.Sink == exprjit.SinkGroupMinMaxSumCount {
		mg := prog.MaxGroups
		if cap(sc.jitGSum) < mg {
			sc.jitGSum = make([]int64, mg)
		}
		if cap(sc.jitGCnt) < mg {
			sc.jitGCnt = make([]uint64, mg)
		}
		sc.jitGSum = sc.jitGSum[:mg]
		sc.jitGCnt = sc.jitGCnt[:mg]
		clear(sc.jitGSum)
		clear(sc.jitGCnt)
		sc.jitIn.OutIndices = nil
		sc.jitIn.GroupSums = sc.jitGSum
		sc.jitIn.GroupCounts = sc.jitGCnt
		if prog.Sink == exprjit.SinkGroupMinMaxSumCount {
			if cap(sc.jitIn.GroupMins) < mg {
				sc.jitIn.GroupMins = make([]int64, mg)
			} else {
				sc.jitIn.GroupMins = sc.jitIn.GroupMins[:mg]
			}
			if cap(sc.jitIn.GroupMaxs) < mg {
				sc.jitIn.GroupMaxs = make([]int64, mg)
			} else {
				sc.jitIn.GroupMaxs = sc.jitIn.GroupMaxs[:mg]
			}
			clear(sc.jitIn.GroupMins)
			clear(sc.jitIn.GroupMaxs)
		} else {
			sc.jitIn.GroupMins = sc.jitIn.GroupMins[:0]
			sc.jitIn.GroupMaxs = sc.jitIn.GroupMaxs[:0]
		}
	} else {
		sc.jitIn.OutIndices = nil
		sc.jitIn.GroupSums = nil
		sc.jitIn.GroupCounts = nil
	}

	var ev exprjit.EvalResult
	if err := p.JITExec.Eval(prog, &sc.jitIn, &ev); err != nil {
		return out, err
	}
	out.RowsScanned = uint64(n)
	out.Eval = ev
	out.UsedNativeJIT = exprjit.NativeJITSupported() && p.JITExec.IsCompiled(prog)
	if prog.Sink == exprjit.SinkFilterIndices {
		out.OutIndices = sc.jitOutIdx[:ev.Count]
	}
	if prog.Sink == exprjit.SinkGroupCodeSum || prog.Sink == exprjit.SinkGroupMinMaxSumCount {
		out.GroupSums = sc.jitGSum
		out.GroupCounts = sc.jitGCnt
	}
	if prog.Sink == exprjit.SinkGroupMinMaxSumCount {
		out.GroupMins = sc.jitIn.GroupMins
		out.GroupMaxs = sc.jitIn.GroupMaxs
	}
	return out, nil
}

// tryExecuteBatchesJIT runs ExecuteBatchesInto on the verified native exprjit
// fast path when the plan and batch layout match with exact SQL 3VL parity.
// Returns handled=false to fall back transparently to UniversalVecVM.
func (p *VecPipelinePlan) tryExecuteBatchesJIT(batches []VecPipelineBatch, sc *VecPipelineScratch) (handled bool, res VecPipelineResult, err error) {
	if p == nil || p.JITProg == nil || p.JITExec == nil || p.TopK > 0 {
		return false, res, nil
	}
	prog := p.JITProg
	switch prog.Sink {
	case exprjit.SinkCount, exprjit.SinkSumI64, exprjit.SinkMinMaxSumCount:
		// Use direct JIT scalar agg when either the SELECT carries its own value
		// expression (e.g. SUM(val*3+7)) or MetricVals is absent/non-nullable.
		if !p.JITHasValueExpr && prog.Sink != exprjit.SinkCount {
			for bi := range batches {
				if batches[bi].MetricVals == nil || batches[bi].MetricValid != nil {
					return false, res, nil
				}
			}
		}
		var ev exprjit.EvalResult
		for bi := range batches {
			b := &batches[bi]
			n := b.Cols.Rows
			if n == 0 {
				continue
			}
			res.RowsScanned += uint64(n)
			sc.jitIn.RowCount = n
			sc.jitIn.RowBase = 0
			sc.jitIn.OutIndices = nil
			sc.jitIn.GroupSums = nil
			sc.jitIn.GroupCounts = nil
			for s := range p.JITNumCols {
				colIdx := p.JITCols[s]
				if colIdx < 0 || colIdx >= len(b.Cols.Cols) {
					return false, res, nil
				}
				col := &b.Cols.Cols[colIdx]
				sc.jitIn.Cols[s] = col.I64[:n]
				if uvecNullMaskEmpty(&col.Null) {
					sc.jitIn.ColNulls[s] = nil
				} else {
					if prog.Sink != exprjit.SinkCount {
						// Nullable value columns require separate COUNT(*) vs COUNT(val).
						return false, res, nil
					}
					sc.jitIn.ColNulls[s] = col.Null[:]
				}
			}
			if err := p.JITExec.Eval(prog, &sc.jitIn, &ev); err != nil {
				return false, res, nil
			}
		}
		res.RowsMatched = ev.Count
		res.Agg = DirectAggSlot{CountAll: ev.Count, CountVal: ev.Count, Sum: ev.Sum}
		if ev.HasMin {
			res.Agg.Min = ev.Min
			res.Agg.Max = ev.Max
		}
		if p.LEOTable != nil && p.EstRows > 0 {
			p.LEOTable.Record(p.LEOKey, p.MutEpoch, p.EstRows, res.RowsMatched)
		}
		return true, res, nil

	case exprjit.SinkGroupCodeSum, exprjit.SinkGroupMinMaxSumCount:
		// Exact fast path when batch group values live in the int64 schema column
		// (GroupCol) and there are no nullable MetricValid overrides.
		mg := prog.MaxGroups
		isMulti := prog.Sink == exprjit.SinkGroupMinMaxSumCount
		if cap(sc.jitGSum) < mg {
			sc.jitGSum = make([]int64, mg)
		}
		if cap(sc.jitGCnt) < mg {
			sc.jitGCnt = make([]uint64, mg)
		}
		sc.jitGSum = sc.jitGSum[:mg]
		sc.jitGCnt = sc.jitGCnt[:mg]
		clear(sc.jitGSum)
		clear(sc.jitGCnt)
		if isMulti {
			if cap(sc.jitIn.GroupMins) < mg {
				sc.jitIn.GroupMins = make([]int64, mg)
			} else {
				sc.jitIn.GroupMins = sc.jitIn.GroupMins[:mg]
			}
			if cap(sc.jitIn.GroupMaxs) < mg {
				sc.jitIn.GroupMaxs = make([]int64, mg)
			} else {
				sc.jitIn.GroupMaxs = sc.jitIn.GroupMaxs[:mg]
			}
			clear(sc.jitIn.GroupMins)
			clear(sc.jitIn.GroupMaxs)
		}
		var ev exprjit.EvalResult
		for bi := range batches {
			b := &batches[bi]
			n := b.Cols.Rows
			if n == 0 {
				continue
			}
			res.RowsScanned += uint64(n)
			sc.jitIn.RowCount = n
			sc.jitIn.RowBase = 0
			sc.jitIn.OutIndices = nil
			sc.jitIn.GroupSums = sc.jitGSum
			sc.jitIn.GroupCounts = sc.jitGCnt
			for s := range p.JITNumCols {
				colIdx := p.JITCols[s]
				if colIdx < 0 || colIdx >= len(b.Cols.Cols) {
					return false, res, nil
				}
				col := &b.Cols.Cols[colIdx]
				sc.jitIn.Cols[s] = col.I64[:n]
				if uvecNullMaskEmpty(&col.Null) {
					sc.jitIn.ColNulls[s] = nil
				} else {
					if prog.Sink != exprjit.SinkCount {
						// Nullable value columns require separate COUNT(*) vs COUNT(val).
						return false, res, nil
					}
					sc.jitIn.ColNulls[s] = col.Null[:]
				}
			}
			if err := p.JITExec.Eval(prog, &sc.jitIn, &ev); err != nil {
				return false, res, nil
			}
		}
		if cap(sc.groups) < mg {
			sc.groups = make([]DirectAggResult, 0, mg)
		} else {
			sc.groups = sc.groups[:0]
		}
		for g := range mg {
			if sc.jitGCnt[g] == 0 {
				continue
			}
			slot := DirectAggSlot{
				CountAll: sc.jitGCnt[g],
				CountVal: sc.jitGCnt[g],
				Sum:      sc.jitGSum[g],
			}
			if isMulti {
				slot.Min = sc.jitIn.GroupMins[g]
				slot.Max = sc.jitIn.GroupMaxs[g]
			}
			sc.groups = append(sc.groups, DirectAggResult{
				Code:  uint32(g),
				Stats: slot,
			})
		}
		res.RowsMatched = ev.Count
		res.Groups = sc.groups
		if p.LEOTable != nil && p.EstRows > 0 {
			p.LEOTable.Record(p.LEOKey, p.MutEpoch, p.EstRows, res.RowsMatched)
		}
		return true, res, nil

	default:
		return false, res, nil
	}
}

// EvalJITZoneStatus evaluates p.JITProg's filter predicate statically against
// block-level zone-map ranges via exprjit.PartialEvalInto (0 ns whole-block
// skip when status == exprjit.BlockSkip). Reusing dstNodes runs at 0 B/op,
// 0 allocs/op warm.
func (p *VecPipelinePlan) EvalJITZoneStatus(ranges []exprjit.ColRange, dstNodes []exprjit.Node) (exprjit.Program, exprjit.BlockStatus, error) {
	if p == nil || p.JITProg == nil {
		return exprjit.Program{}, exprjit.BlockPartial, ErrVecPipelineUnsupported
	}
	vp, err := exprjit.VerifyIR(p.JITProg)
	if err != nil {
		return exprjit.Program{}, exprjit.BlockPartial, err
	}
	opt, st := exprjit.PartialEvalInto(vp, ranges, dstNodes)
	return opt, st, nil
}

// EvalJITPackedInto compiles and executes a single-column predicate directly
// over compressed uint8/uint16 FOR or dictionary bytes without unpacking to
// int64. Warm calls with a compiled handle run at 0 B/op, 0 allocs/op.
func EvalJITPackedInto(q exprjit.PackedQuery, col exprjit.PackedCol, rowCount, rowBase int, outIndices []uint32, res *exprjit.EvalResult) (usedNative bool, err error) {
	cp, err := exprjit.CompilePacked(q)
	if err != nil {
		return false, err
	}
	defer cp.Release()
	if err := cp.Eval(col, rowCount, rowBase, outIndices, res); err != nil {
		return false, err
	}
	return cp.IsNative(), nil
}
