package driver

import (
	"bytes"
	"math"
	"slices"
	"strconv"

	"github.com/thesyncim/vibecodec/columnbatch"
	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/query"
	exprjit "github.com/thesyncim/vibeexpr"
	"github.com/thesyncim/vibekit/pgv3enc"
)

type durableBoundKind uint8

const (
	dBoundColI64 durableBoundKind = iota
	dBoundColF64
	dBoundConstI64
	dBoundConstF64
	dBoundParamI64
	dBoundParamF64
	dBoundI64ToF64
	dBoundNegI64
	dBoundNegF64
	dBoundBinI64
	dBoundBinF64
)

type durableBoundNode struct {
	kind   durableBoundKind
	op     sqlast.ScalarOp
	colPos int // physical col index during build, remapped to cc.cols index after sort
	pSlot  uint8
	a, b   int
	constI int64
	constF float64
}

type durableBoundInterval struct {
	loI, hiI int64
	loF, hiF float64
}

type durableExprVal struct {
	node    int32
	bound   int
	isFloat bool
	isConst bool
	constI  int64
	constF  float64
}

type durableProjPlan struct {
	outColIdx int
	isFloat   bool
	prog      *exprjit.CompiledProgram
	cols      []int // exprCol -> index in cc.cols
	floatCols []int // indices in cc.cols needing NaN/Inf check
	params    []durableParamBind
	bounds    []durableBoundNode
	checkRoot int
	out       directColumnarCol
}

type durableMultiAggCol struct {
	agg       sqlast.AggKind
	isStar    bool
	isFloat   bool
	isDecimal bool
	colPos    int // physical col index during build, remapped to cc.cols index after sort
}

type durableDecimalBind struct {
	slot    uint8
	colPos  int // physical col index during build, remapped to cc.cols index after sort
	argIdx  int // -1 for literal
	litText string
}

type durableStrTargetBind struct {
	argIdx       int // -1 for literal
	slot         uint8
	isLikePrefix bool
	lit          []byte
}

type durableMultiAggPlan struct {
	prog       *exprjit.CompiledProgram
	cols       []int // exprCol -> index in cc.cols
	floatCols  []int // indices in cc.cols needing NaN/Inf check
	params     []durableParamBind
	decs       []durableDecimalBind
	strCols    []int // strViewCol -> index in cc.cols
	strTgts    []durableStrTargetBind
	bounds     []durableBoundNode
	aggBounds  []int // bound index per agg (-1 for COUNT(*))
	aggSpecs   []durableMultiAggCol
	usesFilter bool
}

type durableWhereBuilder struct {
	s          *stmt
	cSchema    *query.ColumnarSchema
	scanCols   []int
	nodes      []exprjit.Node
	exprPhys   []int
	floatPhys  []int
	params     []durableParamBind
	decs       []durableDecimalBind
	strPhys    []int
	strTgts    []durableStrTargetBind
	bounds     []durableBoundNode
	nParam     uint8
	usesFloat  bool
	hasArith   bool
	maxI64Prec bool // require |col| <= 2^53 if promoting i64 col for mixed compare
}

func (b *durableWhereBuilder) bytesColPhys(path *sqlast.PathExpr) (int, bool) {
	name, ok := directColumn(path)
	if !ok {
		return -1, false
	}
	phys := b.cSchema.IndexOf(name)
	if phys < 0 || phys >= len(b.cSchema.Types) || b.cSchema.Types[phys] != columnbatch.TypeBytes {
		return -1, false
	}
	return phys, true
}

func (b *durableWhereBuilder) bindStrCol(phys int) (uint8, bool) {
	idx := slices.Index(b.strPhys, phys)
	if idx >= 0 {
		return uint8(idx), true
	}
	if len(b.strPhys) >= exprjit.MaxStrViewCols {
		return 0, false
	}
	idx = len(b.strPhys)
	b.strPhys = append(b.strPhys, phys)
	if !slices.Contains(b.scanCols, phys) {
		b.scanCols = append(b.scanCols, phys)
	}
	return uint8(idx), true
}

func (b *durableWhereBuilder) bindStrLit(lit []byte) (uint8, bool) {
	for _, tb := range b.strTgts {
		if tb.argIdx < 0 && bytes.Equal(tb.lit, lit) {
			return tb.slot, true
		}
	}
	if len(b.strTgts) >= exprjit.MaxStrViewCols {
		return 0, false
	}
	sl := uint8(len(b.strTgts))
	b.strTgts = append(b.strTgts, durableStrTargetBind{argIdx: -1, slot: sl, lit: append([]byte(nil), lit...)})
	return sl, true
}

func (b *durableWhereBuilder) bindStrParam(argIdx int, isLikePrefix bool) (uint8, bool) {
	for _, tb := range b.strTgts {
		if tb.argIdx == argIdx && tb.isLikePrefix == isLikePrefix {
			return tb.slot, true
		}
	}
	if len(b.strTgts) >= exprjit.MaxStrViewCols {
		return 0, false
	}
	sl := uint8(len(b.strTgts))
	b.strTgts = append(b.strTgts, durableStrTargetBind{argIdx: argIdx, slot: sl, isLikePrefix: isLikePrefix})
	return sl, true
}

func exprStrCompareOp(op sqlast.CmpOp) (exprjit.StrView16Op, bool) {
	switch op {
	case sqlast.OpEq:
		return exprjit.StrOpEq, true
	case sqlast.OpNe:
		return exprjit.StrOpNe, true
	case sqlast.OpLt:
		return exprjit.StrOpLt, true
	case sqlast.OpLe:
		return exprjit.StrOpLe, true
	case sqlast.OpGt:
		return exprjit.StrOpGt, true
	case sqlast.OpGe:
		return exprjit.StrOpGe, true
	default:
		return exprjit.StrOpNone, false
	}
}

func parsePurePrefixLikeBytes(pat []byte) (prefix []byte, isExact bool, ok bool) {
	firstPct := -1
	for i, ch := range pat {
		if ch == '\\' || ch == '_' {
			return nil, false, false
		}
		if ch == '%' {
			if firstPct < 0 {
				firstPct = i
			}
			continue
		}
		if firstPct >= 0 {
			return nil, false, false
		}
	}
	if firstPct < 0 {
		return pat, true, true
	}
	return pat[:firstPct], false, true
}

func (b *durableWhereBuilder) bindStrOperand(op *sqlast.Operand, isLike bool) (tgtSlot uint8, isExact bool, ok bool) {
	if op.Kind == sqlast.OperandString {
		if isLike {
			var pfx []byte
			pfx, isExact, ok = parsePurePrefixLikeBytes([]byte(op.Text))
			if !ok {
				return 0, false, false
			}
			tgtSlot, ok = b.bindStrLit(pfx)
			return tgtSlot, isExact, ok
		}
		tgtSlot, ok = b.bindStrLit([]byte(op.Text))
		return tgtSlot, true, ok
	}
	if op.Kind != sqlast.OperandParam {
		return 0, false, false
	}
	argIdx, ok := resolveDirectParamIdx(b.s, op.Ordinal)
	if !ok {
		return 0, false, false
	}
	tgtSlot, ok = b.bindStrParam(argIdx, isLike)
	return tgtSlot, false, ok
}

func (b *durableWhereBuilder) lowerStrCompare(ex *sqlast.Expr, phys int) (int32, bool) {
	if ex.RightPath != nil {
		return -1, false
	}
	sop, okOp := exprStrCompareOp(ex.Op)
	if !okOp {
		return -1, false
	}
	colSlot, ok := b.bindStrCol(phys)
	if !ok {
		return -1, false
	}
	tgtSlot, _, ok := b.bindStrOperand(&ex.Value, false)
	if !ok {
		return -1, false
	}
	idx, ok := b.push(exprjit.StrView16Cmp(colSlot, sop, int(tgtSlot)))
	return b.negateIf(idx, ok, ex.Negated)
}

func (b *durableWhereBuilder) lowerStrIsNull(phys int, negated bool) (int32, bool) {
	colSlot, ok := b.bindStrCol(phys)
	if !ok {
		return -1, false
	}
	sop := exprjit.StrOpIsNull
	if negated {
		sop = exprjit.StrOpIsNotNull
	}
	return b.push(exprjit.StrView16Cmp(colSlot, sop, 0))
}

func (b *durableWhereBuilder) lowerStrLike(ex *sqlast.Expr) (int32, bool) {
	if ex.Insensitive || ex.RightPath != nil {
		return -1, false
	}
	phys, ok := b.bytesColPhys(ex.Path)
	if !ok {
		return -1, false
	}
	colSlot, ok := b.bindStrCol(phys)
	if !ok {
		return -1, false
	}
	tgtSlot, isExact, ok := b.bindStrOperand(&ex.Value, true)
	if !ok {
		return -1, false
	}
	sop := exprjit.StrOpPrefix
	if ex.Value.Kind == sqlast.OperandString && isExact {
		sop = exprjit.StrOpEq
	}
	idx, ok := b.push(exprjit.StrView16Cmp(colSlot, sop, int(tgtSlot)))
	return b.negateIf(idx, ok, ex.Negated)
}

func coerceDurableStringArg(raw any, dst []byte) ([]byte, bool) {
	switch x := raw.(type) {
	case string:
		return append(dst[:0], x...), true
	case []byte:
		if x != nil {
			return append(dst[:0], x...), true
		}
	case *string:
		if x != nil {
			return append(dst[:0], *x...), true
		}
	case *[]byte:
		if x != nil && *x != nil {
			return append(dst[:0], *x...), true
		}
	}
	return dst[:0], false
}

func bindDurableStrViews(
	cc *directColumnarCache,
	strCols []int,
	strTgts []durableStrTargetBind,
	args []any,
	in *exprjit.EvalInput,
	buf *[exprjit.MaxStrViewCols][]byte,
) bool {
	if len(strCols) == 0 {
		return true
	}
	for i, pos := range strCols {
		col := &cc.cols[pos]
		if !col.ensureStrViews(cc.arena, cc.rows) {
			return false
		}
		in.StrViewCols[i] = col.strViews[:cc.rows]
		in.StrViewArenas[i] = col.strArena.Bytes()
		if col.hasNulls {
			in.StrViewNulls[i] = col.nulls
		}
	}
	for _, tb := range strTgts {
		if tb.argIdx < 0 {
			in.StrViewTargets[tb.slot] = tb.lit
			continue
		}
		if tb.argIdx >= len(args) {
			return false
		}
		val, ok := coerceDurableStringArg(args[tb.argIdx], buf[tb.slot])
		buf[tb.slot] = val
		if !ok {
			return false
		}
		if tb.isLikePrefix {
			pfx, isExact, okP := parsePurePrefixLikeBytes(val)
			if !okP || isExact {
				return false
			}
			val = pfx
		}
		in.StrViewTargets[tb.slot] = val
	}
	return true
}

func (b *durableWhereBuilder) push(n exprjit.Node) (int32, bool) {
	if len(b.nodes) >= exprjit.MaxOps {
		return -1, false
	}
	b.nodes = append(b.nodes, n)
	return int32(len(b.nodes) - 1), true
}

func (b *durableWhereBuilder) pushBound(bn durableBoundNode) (int, bool) {
	if len(b.bounds) >= exprjit.MaxOps {
		return -1, false
	}
	b.bounds = append(b.bounds, bn)
	return len(b.bounds) - 1, true
}

func (b *durableWhereBuilder) recordFloatPhys(phys int) {
	b.usesFloat = true
	if !slices.Contains(b.floatPhys, phys) {
		b.floatPhys = append(b.floatPhys, phys)
	}
}

func (b *durableWhereBuilder) colNodeWithBound(path *sqlast.PathExpr) (int32, int, columnbatch.ColType, bool) {
	return b.colNodeWithBoundKind(path, false)
}

func (b *durableWhereBuilder) groupColNode(path *sqlast.PathExpr) (int32, int, columnbatch.ColType, bool) {
	return b.colNodeWithBoundKind(path, true)
}

func (b *durableWhereBuilder) colNodeWithBoundKind(path *sqlast.PathExpr, allowBytes bool) (int32, int, columnbatch.ColType, bool) {
	name, ok := directColumn(path)
	if !ok {
		return -1, -1, 0, false
	}
	phys := b.cSchema.IndexOf(name)
	if phys < 0 || phys >= len(b.cSchema.Types) {
		return -1, -1, 0, false
	}
	typ := b.cSchema.Types[phys]
	switch typ {
	case columnbatch.TypeInt64, columnbatch.TypeFloat64, columnbatch.TypeBool, columnbatch.TypeDecimal:
	case columnbatch.TypeBytes:
		if !allowBytes {
			return -1, -1, 0, false
		}
	default:
		return -1, -1, 0, false
	}
	if typ == columnbatch.TypeFloat64 {
		b.recordFloatPhys(phys)
	}
	idx := slices.Index(b.exprPhys, phys)
	if idx < 0 {
		if len(b.exprPhys) >= exprjit.MaxCols {
			return -1, -1, 0, false
		}
		idx = len(b.exprPhys)
		b.exprPhys = append(b.exprPhys, phys)
		if !slices.Contains(b.scanCols, phys) {
			b.scanCols = append(b.scanCols, phys)
		}
	}
	node := exprjit.ColRef(uint8(idx))
	bk := dBoundColI64
	if typ == columnbatch.TypeFloat64 {
		node = exprjit.F64ColRef(uint8(idx))
		bk = dBoundColF64
	}
	ni, ok := b.push(node)
	if !ok {
		return -1, -1, 0, false
	}
	bi, ok := b.pushBound(durableBoundNode{kind: bk, colPos: phys})
	return ni, bi, typ, ok
}

func (b *durableWhereBuilder) colNodeWithPhys(path *sqlast.PathExpr) (int32, int, int, columnbatch.ColType, bool) {
	ni, bi, typ, ok := b.colNodeWithBoundKind(path, false)
	if !ok {
		return -1, -1, -1, 0, false
	}
	phys := b.bounds[bi].colPos
	return ni, bi, phys, typ, true
}

func (b *durableWhereBuilder) bindDecimalOperand(op *sqlast.Operand, colPhys int) (int32, bool) {
	if b.nParam >= exprjit.MaxParams {
		return -1, false
	}
	var db durableDecimalBind
	db.colPos = colPhys
	switch op.Kind {
	case sqlast.OperandNumber:
		db.argIdx = -1
		db.litText = op.Text
	case sqlast.OperandParam:
		argIdx, ok := resolveDirectParamIdx(b.s, op.Ordinal)
		if !ok {
			return -1, false
		}
		db.argIdx = argIdx
	default:
		return -1, false
	}
	sl := b.nParam
	b.nParam++
	db.slot = sl
	b.decs = append(b.decs, db)
	return b.push(exprjit.ParamI64(int(sl)))
}

func (b *durableWhereBuilder) lowerBoolCompare(ex *sqlast.Expr, lhs int32) (int32, bool) {
	if ex.Op != sqlast.OpEq && ex.Op != sqlast.OpNe {
		return -1, false
	}
	op, okOp := exprCompareOp(ex.Op)
	if !okOp {
		return -1, false
	}
	var rhs int32
	if ex.RightPath != nil {
		var rTyp columnbatch.ColType
		var ok bool
		if rhs, rTyp, ok = b.colNode(ex.RightPath); !ok || rTyp != columnbatch.TypeBool {
			return -1, false
		}
	} else if ex.Value.Kind == sqlast.OperandBool {
		var v int64
		if ex.Value.Bool {
			v = 1
		}
		var ok bool
		if rhs, ok = b.push(exprjit.ConstI64(v)); !ok {
			return -1, false
		}
	} else {
		return -1, false
	}
	idx, ok := b.push(exprjit.Binary(op, lhs, rhs))
	return b.negateIf(idx, ok, ex.Negated)
}

func (b *durableWhereBuilder) colNode(path *sqlast.PathExpr) (int32, columnbatch.ColType, bool) {
	ni, _, typ, ok := b.colNodeWithBound(path)
	return ni, typ, ok
}

func (b *durableWhereBuilder) bindParam(argIdx int, isFloat bool) (uint8, bool) {
	for _, pb := range b.params {
		if pb.argIdx == argIdx {
			if pb.isFloat != isFloat {
				return 0, false
			}
			return pb.slot, true
		}
	}
	if b.nParam >= exprjit.MaxParams {
		return 0, false
	}
	sl := b.nParam
	b.nParam++
	b.params = append(b.params, durableParamBind{argIdx: argIdx, slot: sl, isFloat: isFloat})
	return sl, true
}

func (b *durableWhereBuilder) operandNode(op *sqlast.Operand, isFloat bool) (int32, bool) {
	ev, ok := b.operandVal(op, isFloat)
	return ev.node, ok
}

func (b *durableWhereBuilder) operandVal(op *sqlast.Operand, isFloat bool) (durableExprVal, bool) {
	if op.Kind == sqlast.OperandNumber {
		if isFloat {
			f, err := strconv.ParseFloat(op.Text, 64)
			if err != nil || math.IsNaN(f) || math.IsInf(f, 0) {
				return durableExprVal{}, false
			}
			ni, ok := b.push(exprjit.F64Const(f))
			if !ok {
				return durableExprVal{}, false
			}
			bi, ok := b.pushBound(durableBoundNode{kind: dBoundConstF64, constF: f})
			return durableExprVal{node: ni, bound: bi, isFloat: true, isConst: true, constF: f}, ok
		}
		v, err := strconv.ParseInt(op.Text, 10, 64)
		if err != nil {
			return durableExprVal{}, false
		}
		ni, ok := b.push(exprjit.ConstI64(v))
		if !ok {
			return durableExprVal{}, false
		}
		bi, ok := b.pushBound(durableBoundNode{kind: dBoundConstI64, constI: v})
		return durableExprVal{node: ni, bound: bi, isConst: true, constI: v}, ok
	}
	if op.Kind != sqlast.OperandParam {
		return durableExprVal{}, false
	}
	argIdx, ok := resolveDirectParamIdx(b.s, op.Ordinal)
	if !ok {
		return durableExprVal{}, false
	}
	sl, ok := b.bindParam(argIdx, isFloat)
	if !ok {
		return durableExprVal{}, false
	}
	if isFloat {
		ni, ok := b.push(exprjit.ParamF64(int(sl)))
		if !ok {
			return durableExprVal{}, false
		}
		bi, ok := b.pushBound(durableBoundNode{kind: dBoundParamF64, pSlot: sl})
		return durableExprVal{node: ni, bound: bi, isFloat: true}, ok
	}
	ni, ok := b.push(exprjit.ParamI64(int(sl)))
	if !ok {
		return durableExprVal{}, false
	}
	bi, ok := b.pushBound(durableBoundNode{kind: dBoundParamI64, pSlot: sl})
	return durableExprVal{node: ni, bound: bi}, ok
}

func (b *durableWhereBuilder) promoteToFloat(ev durableExprVal) (durableExprVal, bool) {
	if ev.isFloat {
		return ev, true
	}
	if ev.isConst {
		f := float64(ev.constI)
		if math.IsNaN(f) || math.IsInf(f, 0) {
			return durableExprVal{}, false
		}
		ni, ok := b.push(exprjit.F64Const(f))
		if !ok {
			return durableExprVal{}, false
		}
		bi, ok := b.pushBound(durableBoundNode{kind: dBoundConstF64, constF: f})
		return durableExprVal{node: ni, bound: bi, isFloat: true, isConst: true, constF: f}, ok
	}
	ni, ok := b.push(exprjit.Unary(exprjit.OpI64ToF64, ev.node))
	if !ok {
		return durableExprVal{}, false
	}
	bi, ok := b.pushBound(durableBoundNode{kind: dBoundI64ToF64, a: ev.bound})
	return durableExprVal{node: ni, bound: bi, isFloat: true}, ok
}

func (b *durableWhereBuilder) lowerScalar(se *sqlast.ScalarExpr, hintFloat bool) (durableExprVal, bool) {
	if se == nil || se.TypedConstant {
		return durableExprVal{}, false
	}
	switch se.Kind {
	case sqlast.ScalarPath:
		ni, bi, typ, ok := b.colNodeWithBound(se.Path)
		if !ok || (typ != columnbatch.TypeInt64 && typ != columnbatch.TypeFloat64) {
			return durableExprVal{}, false
		}
		return durableExprVal{node: ni, bound: bi, isFloat: typ == columnbatch.TypeFloat64}, true
	case sqlast.ScalarLiteral:
		isF := hintFloat
		if se.Value.Kind == sqlast.OperandNumber && !isF {
			if _, err := strconv.ParseInt(se.Value.Text, 10, 64); err != nil {
				isF = true
			}
		}
		if se.Value.Kind == sqlast.OperandParam && hintFloat {
			isF = true
		}
		return b.operandVal(&se.Value, isF)
	case sqlast.ScalarUnary:
		sub, ok := b.lowerScalar(se.Left, hintFloat)
		if !ok {
			return durableExprVal{}, false
		}
		if se.Op == sqlast.ScalarPositive {
			return sub, true
		}
		if se.Op != sqlast.ScalarNegative {
			return durableExprVal{}, false
		}
		b.hasArith = true
		if sub.isFloat {
			if sub.isConst {
				f := -sub.constF
				ni, ok := b.push(exprjit.F64Const(f))
				if !ok {
					return durableExprVal{}, false
				}
				bi, ok := b.pushBound(durableBoundNode{kind: dBoundConstF64, constF: f})
				return durableExprVal{node: ni, bound: bi, isFloat: true, isConst: true, constF: f}, ok
			}
			ni, ok := b.push(exprjit.Unary(exprjit.OpF64Neg, sub.node))
			if !ok {
				return durableExprVal{}, false
			}
			bi, ok := b.pushBound(durableBoundNode{kind: dBoundNegF64, a: sub.bound})
			return durableExprVal{node: ni, bound: bi, isFloat: true}, ok
		}
		if sub.isConst {
			if sub.constI == math.MinInt64 {
				return durableExprVal{}, false
			}
			v := -sub.constI
			ni, ok := b.push(exprjit.ConstI64(v))
			if !ok {
				return durableExprVal{}, false
			}
			bi, ok := b.pushBound(durableBoundNode{kind: dBoundConstI64, constI: v})
			return durableExprVal{node: ni, bound: bi, isConst: true, constI: v}, ok
		}
		ni, ok := b.push(exprjit.Unary(exprjit.OpNeg, sub.node))
		if !ok {
			return durableExprVal{}, false
		}
		bi, ok := b.pushBound(durableBoundNode{kind: dBoundNegI64, a: sub.bound})
		return durableExprVal{node: ni, bound: bi}, ok
	case sqlast.ScalarBinary:
		return b.lowerScalarBinary(se, hintFloat)
	default:
		return durableExprVal{}, false
	}
}

func scalarIsFloatHint(se *sqlast.ScalarExpr, cSchema *query.ColumnarSchema) bool {
	if se == nil {
		return false
	}
	switch se.Kind {
	case sqlast.ScalarPath:
		if name, ok := directColumn(se.Path); ok {
			if idx := cSchema.IndexOf(name); idx >= 0 && idx < len(cSchema.Types) {
				return cSchema.Types[idx] == columnbatch.TypeFloat64
			}
		}
	case sqlast.ScalarLiteral:
		if se.Value.Kind == sqlast.OperandNumber {
			_, err := strconv.ParseInt(se.Value.Text, 10, 64)
			return err != nil
		}
	case sqlast.ScalarUnary:
		return scalarIsFloatHint(se.Left, cSchema)
	case sqlast.ScalarBinary:
		return scalarIsFloatHint(se.Left, cSchema) || scalarIsFloatHint(se.Right, cSchema)
	}
	return false
}

func scalarFloatOp(op sqlast.ScalarOp) (exprjit.Op, bool) {
	switch op {
	case sqlast.ScalarAdd:
		return exprjit.OpF64Add, true
	case sqlast.ScalarSubtract:
		return exprjit.OpF64Sub, true
	case sqlast.ScalarMultiply:
		return exprjit.OpF64Mul, true
	case sqlast.ScalarDivide:
		return exprjit.OpF64Div, true
	default:
		return 0, false
	}
}

func scalarIntOp(op sqlast.ScalarOp) (exprjit.Op, bool) {
	switch op {
	case sqlast.ScalarAdd:
		return exprjit.OpAdd, true
	case sqlast.ScalarSubtract:
		return exprjit.OpSub, true
	case sqlast.ScalarMultiply:
		return exprjit.OpMul, true
	default:
		return 0, false
	}
}

func aggOpForKind(agg sqlast.AggKind, isFloat bool) (exprjit.AggOp, bool) {
	switch agg {
	case sqlast.AggCount:
		return exprjit.AggCount, true
	case sqlast.AggSum, sqlast.AggAvg:
		if isFloat {
			return exprjit.AggSumF64, true
		}
		return exprjit.AggSumI64, true
	case sqlast.AggMin:
		if isFloat {
			return exprjit.AggMinF64, true
		}
		return exprjit.AggMinI64, true
	case sqlast.AggMax:
		if isFloat {
			return exprjit.AggMaxF64, true
		}
		return exprjit.AggMaxI64, true
	default:
		return 0, false
	}
}

func (b *durableWhereBuilder) lowerScalarBinary(se *sqlast.ScalarExpr, hintFloat bool) (durableExprVal, bool) {
	switch se.Op {
	case sqlast.ScalarAdd, sqlast.ScalarSubtract, sqlast.ScalarMultiply, sqlast.ScalarDivide:
	default:
		return durableExprVal{}, false
	}
	wantFloat := hintFloat || scalarIsFloatHint(se.Left, b.cSchema) || scalarIsFloatHint(se.Right, b.cSchema)
	lhs, ok1 := b.lowerScalar(se.Left, wantFloat)
	rhs, ok2 := b.lowerScalar(se.Right, wantFloat)
	if !ok1 || !ok2 {
		return durableExprVal{}, false
	}
	b.hasArith = true
	if lhs.isFloat || rhs.isFloat {
		var ok bool
		if lhs, ok = b.promoteToFloat(lhs); !ok {
			return durableExprVal{}, false
		}
		if rhs, ok = b.promoteToFloat(rhs); !ok {
			return durableExprVal{}, false
		}
		// Only allow finite non-zero constant divisor so x / 0.0 falls back
		// cleanly to SQL error 22012 instead of producing IEEE Inf.
		if se.Op == sqlast.ScalarDivide && (!rhs.isConst || rhs.constF == 0 || math.IsNaN(rhs.constF) || math.IsInf(rhs.constF, 0)) {
			return durableExprVal{}, false
		}
		op, okOp := scalarFloatOp(se.Op)
		if !okOp {
			return durableExprVal{}, false
		}
		ni, ok := b.push(exprjit.Binary(op, lhs.node, rhs.node))
		if !ok {
			return durableExprVal{}, false
		}
		bi, ok := b.pushBound(durableBoundNode{kind: dBoundBinF64, op: se.Op, a: lhs.bound, b: rhs.bound})
		return durableExprVal{node: ni, bound: bi, isFloat: true}, ok
	}
	if se.Op == sqlast.ScalarDivide {
		// Only allow non-zero constant integer divisor so x / 0 falls back
		// cleanly to SQL error 22012 and OpDivConst stays valid.
		if !rhs.isConst || rhs.constI == 0 {
			return durableExprVal{}, false
		}
		ni, ok := b.push(exprjit.Node{Op: exprjit.OpDivConst, A: lhs.node, B: -1, C: -1, Imm: rhs.constI})
		if !ok {
			return durableExprVal{}, false
		}
		bi, ok := b.pushBound(durableBoundNode{kind: dBoundBinI64, op: se.Op, a: lhs.bound, b: rhs.bound, constI: rhs.constI})
		return durableExprVal{node: ni, bound: bi}, ok
	}
	op, okOp := scalarIntOp(se.Op)
	if !okOp {
		return durableExprVal{}, false
	}
	ni, ok := b.push(exprjit.Binary(op, lhs.node, rhs.node))
	if !ok {
		return durableExprVal{}, false
	}
	bi, ok := b.pushBound(durableBoundNode{kind: dBoundBinI64, op: se.Op, a: lhs.bound, b: rhs.bound})
	return durableExprVal{node: ni, bound: bi}, ok
}

func (b *durableWhereBuilder) lowerScalarCompare(ex *sqlast.Expr) (int32, bool) {
	if ex.ScalarLeft == nil || ex.ScalarRight == nil {
		return -1, false
	}
	op, okOp := exprCompareOp(ex.Op)
	if !okOp {
		return -1, false
	}
	wantFloat := scalarIsFloatHint(ex.ScalarLeft, b.cSchema) || scalarIsFloatHint(ex.ScalarRight, b.cSchema)
	lhs, ok1 := b.lowerScalar(ex.ScalarLeft, wantFloat)
	rhs, ok2 := b.lowerScalar(ex.ScalarRight, wantFloat)
	if !ok1 || !ok2 {
		return -1, false
	}
	if lhs.isFloat || rhs.isFloat {
		var ok bool
		if !lhs.isFloat && !lhs.isConst {
			b.maxI64Prec = true
		}
		if !rhs.isFloat && !rhs.isConst {
			b.maxI64Prec = true
		}
		if lhs, ok = b.promoteToFloat(lhs); !ok {
			return -1, false
		}
		if rhs, ok = b.promoteToFloat(rhs); !ok {
			return -1, false
		}
		op = exprjit.OpF64Eq + (op - exprjit.OpEq)
	}
	idx, ok := b.push(exprjit.Binary(op, lhs.node, rhs.node))
	return b.negateIf(idx, ok, ex.Negated)
}

func remapIndices(src []int, scanCols []int) []int {
	if len(src) == 0 {
		return nil
	}
	out := make([]int, len(src))
	for i, phys := range src {
		out[i] = slices.Index(scanCols, phys)
	}
	return out
}

func remapBounds(bounds []durableBoundNode, scanCols []int) []durableBoundNode {
	for i := range bounds {
		if bounds[i].kind == dBoundColI64 || bounds[i].kind == dBoundColF64 {
			bounds[i].colPos = slices.Index(scanCols, bounds[i].colPos)
		}
	}
	return bounds
}

func remapDecBinds(decs []durableDecimalBind, scanCols []int) []durableDecimalBind {
	for i := range decs {
		decs[i].colPos = slices.Index(scanCols, decs[i].colPos)
	}
	return decs
}

func scaleDecimalLiteralToInt64Exact(num string, scale int) (int64, bool) {
	if scale < 0 || len(num) == 0 {
		return 0, false
	}
	neg := false
	i := 0
	switch num[0] {
	case '-':
		neg = true
		i = 1
	case '+':
		i = 1
	}
	if i >= len(num) {
		return 0, false
	}
	maxMag := uint64(math.MaxInt64)
	if neg {
		maxMag = uint64(1) << 63
	}
	var acc uint64
	seenDot := false
	fracUsed := 0
	seenDigit := false
	for ; i < len(num); i++ {
		c := num[i]
		if c == '.' {
			if seenDot {
				return 0, false
			}
			seenDot = true
			continue
		}
		if c < '0' || c > '9' {
			return 0, false
		}
		seenDigit = true
		d := uint64(c - '0')
		if seenDot {
			if fracUsed >= scale {
				if d != 0 {
					return 0, false
				}
				continue
			}
			fracUsed++
		}
		if acc > (maxMag-d)/10 {
			return 0, false
		}
		acc = acc*10 + d
	}
	if !seenDigit {
		return 0, false
	}
	for fracUsed < scale {
		if acc > maxMag/10 {
			return 0, false
		}
		acc *= 10
		fracUsed++
	}
	if neg {
		if acc == uint64(1)<<63 {
			return math.MinInt64, true
		}
		return -int64(acc), true
	}
	return int64(acc), true
}

func coerceDurableDecimalArg(raw any, scale int) (int64, bool) {
	switch x := raw.(type) {
	case string:
		return scaleDecimalLiteralToInt64Exact(x, scale)
	case []byte:
		return scaleDecimalLiteralToInt64Exact(string(x), scale)
	case *string:
		if x != nil {
			return scaleDecimalLiteralToInt64Exact(*x, scale)
		}
	case *[]byte:
		if x != nil {
			return scaleDecimalLiteralToInt64Exact(string(*x), scale)
		}
	default:
		v, ok := coerceDurableIntArg(raw)
		if !ok || scale < 0 {
			return 0, false
		}
		for range scale {
			if v > math.MaxInt64/10 || v < math.MinInt64/10 {
				return 0, false
			}
			v *= 10
		}
		return v, true
	}
	return 0, false
}

func bindDurableDecimals(decs []durableDecimalBind, cc *directColumnarCache, args []any, in *exprjit.EvalInput) bool {
	for _, db := range decs {
		scale := int(cc.cols[db.colPos].scale)
		var v int64
		var ok bool
		if db.argIdx < 0 {
			v, ok = scaleDecimalLiteralToInt64Exact(db.litText, scale)
		} else if db.argIdx < len(args) {
			v, ok = coerceDurableDecimalArg(args[db.argIdx], scale)
		}
		if !ok {
			return false
		}
		in.ParamsI64[db.slot] = v
	}
	return true
}

func evalBoundNodes(bounds []durableBoundNode, cc *directColumnarCache, in *exprjit.EvalInput, ivs []durableBoundInterval) bool {
	for i := range bounds {
		bn := &bounds[i]
		iv := &ivs[i]
		switch bn.kind {
		case dBoundColI64:
			col := &cc.cols[bn.colPos]
			if col.hasMinMax {
				iv.loI, iv.hiI = col.loI64, col.hiI64
			} else {
				iv.loI, iv.hiI = 0, 0
			}
		case dBoundColF64:
			col := &cc.cols[bn.colPos]
			if col.hasNaN || col.hasInf {
				return false
			}
			if col.hasMinMax {
				iv.loF, iv.hiF = col.loF64, col.hiF64
			} else {
				iv.loF, iv.hiF = 0, 0
			}
		case dBoundConstI64:
			iv.loI, iv.hiI = bn.constI, bn.constI
		case dBoundConstF64:
			iv.loF, iv.hiF = bn.constF, bn.constF
		case dBoundParamI64:
			v := in.ParamsI64[bn.pSlot]
			iv.loI, iv.hiI = v, v
		case dBoundParamF64:
			f := in.ParamsF64[bn.pSlot]
			if math.IsNaN(f) || math.IsInf(f, 0) {
				return false
			}
			iv.loF, iv.hiF = f, f
		case dBoundI64ToF64:
			a := &ivs[bn.a]
			iv.loF, iv.hiF = float64(a.loI), float64(a.hiI)
		case dBoundNegI64:
			a := &ivs[bn.a]
			if a.loI == math.MinInt64 {
				return false
			}
			iv.loI, iv.hiI = -a.hiI, -a.loI
		case dBoundNegF64:
			a := &ivs[bn.a]
			iv.loF, iv.hiF = -a.hiF, -a.loF
		case dBoundBinI64:
			a, b := &ivs[bn.a], &ivs[bn.b]
			switch bn.op {
			case sqlast.ScalarAdd:
				lo, ok1 := addI64Exact(a.loI, b.loI)
				hi, ok2 := addI64Exact(a.hiI, b.hiI)
				if !ok1 || !ok2 {
					return false
				}
				iv.loI, iv.hiI = lo, hi
			case sqlast.ScalarSubtract:
				lo, ok1 := subI64Exact(a.loI, b.hiI)
				hi, ok2 := subI64Exact(a.hiI, b.loI)
				if !ok1 || !ok2 {
					return false
				}
				iv.loI, iv.hiI = lo, hi
			case sqlast.ScalarMultiply:
				lo, hi, ok := mulIntervalExact(a.loI, a.hiI, b.loI, b.hiI)
				if !ok {
					return false
				}
				iv.loI, iv.hiI = lo, hi
			case sqlast.ScalarDivide:
				d := bn.constI
				if d == 0 || (d == -1 && a.loI == math.MinInt64) {
					return false
				}
				q0, q1 := a.loI/d, a.hiI/d
				iv.loI, iv.hiI = min(q0, q1), max(q0, q1)
			default:
				return false
			}
		case dBoundBinF64:
			a, b := &ivs[bn.a], &ivs[bn.b]
			var c0, c1, c2, c3 float64
			switch bn.op {
			case sqlast.ScalarAdd:
				c0, c1, c2, c3 = a.loF+b.loF, a.loF+b.hiF, a.hiF+b.loF, a.hiF+b.hiF
			case sqlast.ScalarSubtract:
				c0, c1, c2, c3 = a.loF-b.loF, a.loF-b.hiF, a.hiF-b.loF, a.hiF-b.hiF
			case sqlast.ScalarMultiply:
				c0, c1, c2, c3 = a.loF*b.loF, a.loF*b.hiF, a.hiF*b.loF, a.hiF*b.hiF
			case sqlast.ScalarDivide:
				c0, c1, c2, c3 = a.loF/b.loF, a.loF/b.hiF, a.hiF/b.loF, a.hiF/b.hiF
			default:
				return false
			}
			lo := min(min(c0, c1), min(c2, c3))
			hi := max(max(c0, c1), max(c2, c3))
			if math.IsNaN(lo) || math.IsNaN(hi) || math.IsInf(lo, 0) || math.IsInf(hi, 0) {
				return false
			}
			iv.loF, iv.hiF = lo, hi
		}
	}
	return true
}

func bindDurableParams(params []durableParamBind, args []any, in *exprjit.EvalInput) bool {
	for _, pb := range params {
		if pb.isFloat {
			f, ok := coerceDurableFloatArg(args[pb.argIdx])
			if !ok || math.IsInf(f, 0) {
				return false
			}
			in.ParamsF64[pb.slot] = f
		} else {
			v, ok := coerceDurableIntArg(args[pb.argIdx])
			if !ok {
				return false
			}
			in.ParamsI64[pb.slot] = v
		}
	}
	return true
}

func floatColsClean(cc *directColumnarCache, floatCols []int) bool {
	for _, pos := range floatCols {
		if cc.cols[pos].hasNaN || cc.cols[pos].hasInf {
			return false
		}
	}
	return true
}

func prepareDurableEvalInput(
	cc *directColumnarCache,
	cols, floatCols []int,
	usesFloat, maxPrec bool,
	params []durableParamBind,
	decs []durableDecimalBind,
	strCols []int,
	strTgts []durableStrTargetBind,
	bounds []durableBoundNode,
	boundBuf *[]durableBoundInterval,
	strTargetBuf *[exprjit.MaxStrViewCols][]byte,
	args []any,
	in *exprjit.EvalInput,
) bool {
	if usesFloat && !floatColsClean(cc, floatCols) {
		return false
	}
	if maxPrec {
		for _, pos := range cols {
			col := &cc.cols[pos]
			if col.typ == columnbatch.TypeInt64 && col.hasMinMax {
				if absU64(col.loI64) > 1<<53 || absU64(col.hiI64) > 1<<53 {
					return false
				}
			}
		}
	}
	if !bindDurableParams(params, args, in) || !bindDurableDecimals(decs, cc, args, in) {
		return false
	}
	if !bindDurableStrViews(cc, strCols, strTgts, args, in, strTargetBuf) {
		return false
	}
	if len(bounds) > 0 {
		if cap(*boundBuf) < len(bounds) {
			*boundBuf = make([]durableBoundInterval, len(bounds))
		}
		if !evalBoundNodes(bounds, cc, in, (*boundBuf)[:len(bounds)]) {
			return false
		}
	}
	in.RowCount = cc.rows
	_, ok := bindDurableInputCols(cc, cols, in)
	return ok
}

func validateMultiAggFloatResults(aggs []sqlast.AggKind, isFloat []bool, res *exprjit.EvalResult) bool {
	for ai, agg := range aggs {
		if !isFloat[ai] {
			continue
		}
		ar := &res.AggResults[ai]
		if ar.Count == 0 {
			continue
		}
		if agg == sqlast.AggSum || agg == sqlast.AggAvg {
			if math.IsInf(ar.SumF64, 0) || math.IsNaN(ar.SumF64) {
				return false
			}
			if agg == sqlast.AggAvg {
				avg := ar.SumF64 / float64(ar.Count)
				if math.IsInf(avg, 0) || math.IsNaN(avg) {
					return false
				}
			}
		}
	}
	return true
}

func appendPGDirectMultiAggCell(
	dst []byte, agg sqlast.AggKind, isFloat, isDecimal bool, scale int8,
	ar *exprjit.AggResult, oid int32, fmtCode int16,
) ([]byte, bool) {
	if agg == sqlast.AggCount {
		return appendPGDirectInt64(dst, int64(ar.Count), oid, fmtCode)
	}
	if ar.Count == 0 {
		return pgv3enc.AppendNull(dst), true
	}
	switch agg {
	case sqlast.AggSum:
		if isFloat {
			return appendPGDirectFloat64(dst, ar.SumF64, oid, fmtCode)
		}
		if isDecimal {
			return appendPGDirectDecimal(dst, ar.SumI64, scale, oid, fmtCode)
		}
		return appendPGDirectInt64(dst, ar.SumI64, oid, fmtCode)
	case sqlast.AggAvg:
		if isFloat {
			return appendPGDirectFloat64(dst, ar.SumF64/float64(ar.Count), oid, fmtCode)
		}
		return appendPGDirectFloat64(dst, float64(ar.SumI64)/float64(ar.Count), oid, fmtCode)
	case sqlast.AggMin:
		if isFloat {
			return appendPGDirectFloat64(dst, ar.MinF64, oid, fmtCode)
		}
		if isDecimal {
			return appendPGDirectDecimal(dst, ar.MinI64, scale, oid, fmtCode)
		}
		return appendPGDirectInt64(dst, ar.MinI64, oid, fmtCode)
	case sqlast.AggMax:
		if isFloat {
			return appendPGDirectFloat64(dst, ar.MaxF64, oid, fmtCode)
		}
		if isDecimal {
			return appendPGDirectDecimal(dst, ar.MaxI64, scale, oid, fmtCode)
		}
		return appendPGDirectInt64(dst, ar.MaxI64, oid, fmtCode)
	default:
		return dst, false
	}
}

func bindDurableInputCols(cc *directColumnarCache, exprCols []int, in *exprjit.EvalInput) (anyNulls bool, ok bool) {
	for i, pos := range exprCols {
		col := &cc.cols[pos]
		switch col.typ {
		case columnbatch.TypeFloat64:
			in.F64Cols[i] = col.floats[:cc.rows]
		case columnbatch.TypeBool:
			if !col.ensureBoolInts(cc.rows) {
				return false, false
			}
			in.Cols[i] = col.boolInts[:cc.rows]
		case columnbatch.TypeBytes:
			codes, _, dok := col.ensureGroupDict(cc.arena, cc.rows)
			if !dok {
				return false, false
			}
			in.Cols[i] = codes
		default:
			in.Cols[i] = col.ints[:cc.rows]
		}
		if col.hasNulls {
			in.ColNulls[i] = col.nulls
			anyNulls = true
		}
	}
	return anyNulls, true
}

func (sc *directColumnarScan) planProjections(s *stmt, cSchema *query.ColumnarSchema, sel *sqlast.SelectStmt, scanCols []int) ([]int, bool) {
	var projs []durableProjPlan
	for colIdx, c := range sel.Columns {
		if c.Scalar == nil {
			continue
		}
		if c.Agg != sqlast.AggNone || c.Window != nil || c.Scalar.Kind == sqlast.ScalarAggregate {
			return nil, false
		}
		wb := durableWhereBuilder{s: s, cSchema: cSchema, scanCols: scanCols}
		ev, ok := wb.lowerScalar(c.Scalar, false)
		if !ok {
			return nil, false
		}
		sink := exprjit.SinkProjectI64
		if ev.isFloat {
			sink = exprjit.SinkProjectF64
		}
		cp, err := durableWhereJITCache.Compile(&exprjit.Program{
			Nodes: wb.nodes, NumCols: len(wb.exprPhys),
			FilterNode: -1, ValueNode: int(ev.node), GroupCol: -1,
			Sink: sink, FloatMode: exprjit.FloatStrict,
		})
		if err != nil {
			return nil, false
		}
		scanCols = wb.scanCols
		outTyp := columnbatch.TypeInt64
		if ev.isFloat {
			outTyp = columnbatch.TypeFloat64
		}
		projs = append(projs, durableProjPlan{
			outColIdx: colIdx,
			isFloat:   ev.isFloat,
			prog:      cp,
			cols:      wb.exprPhys,  // remapped after final sort
			floatCols: wb.floatPhys, // remapped after final sort
			params:    wb.params,
			bounds:    wb.bounds, // remapped after final sort
			checkRoot: ev.bound,
			out:       directColumnarCol{typ: outTyp},
		})
	}
	sc.projs = projs
	return scanCols, true
}

func (sc *directColumnarScan) planMultiAgg(s *stmt, cSchema *query.ColumnarSchema, sel *sqlast.SelectStmt, headers []string) ([]int, bool) {
	width := len(sel.Columns)
	if width == 0 || width > exprjit.MaxAggs || width != len(headers) {
		return nil, false
	}
	wb := durableWhereBuilder{s: s, cSchema: cSchema}
	filtNode := -1
	if sel.Where != nil {
		fn, ok := wb.lower(sel.Where)
		if !ok {
			return nil, false
		}
		filtNode = int(fn)
	}
	jitAggs := make([]exprjit.AggSpec, width)
	aggSpecs := make([]durableMultiAggCol, width)
	aggBounds := make([]int, width)
	for i := range width {
		c := &sel.Columns[i]
		if c.AggDistinct || c.AggFilter != nil || c.Window != nil {
			return nil, false
		}
		agg, path, scalar, isAgg := colAggSpec(c)
		if !isAgg {
			return nil, false
		}
		if agg == sqlast.AggCount && path == nil && scalar == nil {
			jitAggs[i] = exprjit.AggSpec{Op: exprjit.AggCount, ValueNode: -1}
			aggSpecs[i] = durableMultiAggCol{agg: agg, isStar: true}
			aggBounds[i] = -1
			continue
		}
		var ev durableExprVal
		var ok bool
		var isDecimal bool
		var colPhys int
		if scalar != nil {
			ev, ok = wb.lowerScalar(scalar, false)
		} else {
			var typ columnbatch.ColType
			ev.node, ev.bound, colPhys, typ, ok = wb.colNodeWithPhys(path)
			if ok {
				switch typ {
				case columnbatch.TypeFloat64:
					ev.isFloat = true
				case columnbatch.TypeDecimal:
					if agg == sqlast.AggAvg {
						return nil, false
					}
					isDecimal = true
				case columnbatch.TypeInt64:
				case columnbatch.TypeBool:
					if agg != sqlast.AggCount {
						return nil, false
					}
				default:
					return nil, false
				}
			}
		}
		if !ok {
			return nil, false
		}
		aggSpecs[i] = durableMultiAggCol{agg: agg, isFloat: ev.isFloat, isDecimal: isDecimal, colPos: colPhys}
		aggBounds[i] = ev.bound
		op, okOp := aggOpForKind(agg, ev.isFloat)
		if !okOp {
			return nil, false
		}
		jitAggs[i] = exprjit.AggSpec{Op: op, ValueNode: ev.node}
	}
	// SinkMultiAgg requires at least one column in NumCols for valid IR.
	if len(wb.exprPhys) == 0 {
		dummy := -1
		for i, typ := range cSchema.Types {
			if typ == columnbatch.TypeInt64 || typ == columnbatch.TypeFloat64 {
				dummy = i
				break
			}
		}
		if dummy < 0 {
			return nil, false
		}
		wb.exprPhys = append(wb.exprPhys, dummy)
		if !slices.Contains(wb.scanCols, dummy) {
			wb.scanCols = append(wb.scanCols, dummy)
		}
	}
	cp, err := durableWhereJITCache.Compile(&exprjit.Program{
		Nodes: wb.nodes, NumCols: len(wb.exprPhys),
		FilterNode: filtNode, ValueNode: -1, GroupCol: -1,
		Sink: exprjit.SinkMultiAgg, FloatMode: exprjit.FloatStrict,
		Aggs: jitAggs,
	})
	if err != nil {
		return nil, false
	}
	scanCols := wb.scanCols
	slices.Sort(scanCols)
	for i := range aggSpecs {
		if aggSpecs[i].isDecimal {
			aggSpecs[i].colPos = slices.Index(scanCols, aggSpecs[i].colPos)
		}
	}
	sc.multiAgg = &durableMultiAggPlan{
		prog:       cp,
		cols:       remapIndices(wb.exprPhys, scanCols),
		floatCols:  remapIndices(wb.floatPhys, scanCols),
		params:     wb.params,
		decs:       remapDecBinds(wb.decs, scanCols),
		strCols:    remapIndices(wb.strPhys, scanCols),
		strTgts:    wb.strTgts,
		bounds:     remapBounds(wb.bounds, scanCols),
		aggBounds:  aggBounds,
		aggSpecs:   aggSpecs,
		usesFilter: sel.Where != nil,
	}
	return scanCols, true
}

func (sc *directColumnarScan) evalProjections(args []any, colOIDs []int32, nRows int) bool {
	cc := &sc.cache
	nWords := columnbatch.NullWords(nRows)
	for j := range sc.projs {
		pp := &sc.projs[j]
		oid := colOIDs[pp.outColIdx]
		if pp.isFloat {
			if oid != pgDirectOIDFloat8 {
				return false
			}
		} else if oid != pgDirectOIDInt8 && oid != pgDirectOIDInt4 && oid != pgDirectOIDInt2 && oid != pgDirectOIDFloat8 {
			return false
		}
		if !floatColsClean(cc, pp.floatCols) {
			return false
		}
		in := durableWhereInputPool.Get()
		ok := bindDurableParams(pp.params, args, in)
		if ok && len(pp.bounds) > 0 {
			if cap(sc.boundBuf) < len(pp.bounds) {
				sc.boundBuf = make([]durableBoundInterval, len(pp.bounds))
			}
			ok = evalBoundNodes(pp.bounds, cc, in, sc.boundBuf[:len(pp.bounds)])
		}
		if !ok {
			durableWhereInputPool.Put(in)
			return false
		}
		in.RowCount = nRows
		anyNulls, okCols := bindDurableInputCols(cc, pp.cols, in)
		if !okCols {
			durableWhereInputPool.Put(in)
			return false
		}
		out := &pp.out
		if pp.isFloat {
			if cap(out.floats) < nRows {
				out.floats = make([]float64, nRows)
			}
			out.floats = out.floats[:nRows]
			in.OutF64 = out.floats
		} else {
			if cap(out.ints) < nRows {
				out.ints = make([]int64, nRows)
			}
			out.ints = out.ints[:nRows]
			in.OutI64 = out.ints
		}
		if anyNulls {
			if cap(out.nulls) < nWords {
				out.nulls = make([]uint64, nWords)
			}
			out.nulls = out.nulls[:nWords]
			in.OutNulls = out.nulls
		}
		var res exprjit.EvalResult
		err := pp.prog.Eval(in, &res)
		durableWhereInputPool.Put(in)
		if err != nil {
			return false
		}
		out.hasNulls = anyNulls && res.Count < uint64(nRows)
	}
	return true
}

func (sc *directColumnarScan) execMultiAgg(dst []byte, colOIDs []int32, formats []int16, args []any) ([]byte, int64, bool) {
	mp := sc.multiAgg
	cc := &sc.cache
	var res exprjit.EvalResult
	if sc.table != nil {
		if !cc.ensureCols(sc.table, false) {
			return dst, 0, false
		}
	} else {
		cc.rows = 0
	}
	if cc.rows > 0 {
		in := durableWhereInputPool.Get()
		ok := prepareDurableEvalInput(
			cc, mp.cols, mp.floatCols, true, false,
			mp.params, mp.decs, mp.strCols, mp.strTgts, mp.bounds,
			&sc.boundBuf, &sc.strTargetBuf, args, in,
		)
		if ok {
			for ai, sp := range mp.aggSpecs {
				if (sp.agg == sqlast.AggSum || sp.agg == sqlast.AggAvg) && !sp.isFloat {
					iv := &sc.boundBuf[mp.aggBounds[ai]]
					if !sumFitsInt64(iv.loI, iv.hiI, cc.rows) {
						ok = false
						break
					}
				}
			}
		}
		if !ok {
			durableWhereInputPool.Put(in)
			return dst, 0, false
		}
		err := mp.prog.Eval(in, &res)
		durableWhereInputPool.Put(in)
		if err != nil {
			return dst, 0, false
		}
	}
	var aggKinds [exprjit.MaxAggs]sqlast.AggKind
	var aggFloats [exprjit.MaxAggs]bool
	for ai, sp := range mp.aggSpecs {
		aggKinds[ai], aggFloats[ai] = sp.agg, sp.isFloat
	}
	if !validateMultiAggFloatResults(aggKinds[:len(mp.aggSpecs)], aggFloats[:len(mp.aggSpecs)], &res) {
		return dst, 0, false
	}
	baseLen := len(dst)
	out, rowStart := pgv3enc.BeginDataRow(dst, uint16(len(colOIDs)))
	for i, sp := range mp.aggSpecs {
		var scale int8
		if sp.isDecimal {
			scale = cc.cols[sp.colPos].scale
		}
		var ok bool
		out, ok = appendPGDirectMultiAggCell(out, sp.agg, sp.isFloat, sp.isDecimal, scale, &res.AggResults[i], colOIDs[i], pgDirectFormatFor(formats, i))
		if !ok {
			return dst[:baseLen], 0, false
		}
	}
	return pgv3enc.FinishDataRow(out, rowStart), 1, true
}
