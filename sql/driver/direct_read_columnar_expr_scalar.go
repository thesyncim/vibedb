package driver

import (
	"math"
	"strconv"
	"strings"

	"github.com/thesyncim/vibecodec/columnbatch"
	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/query"
	exprjit "github.com/thesyncim/vibeexpr"
)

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

func (b *durableWhereBuilder) lowerCaseMatchCond(selExpr *sqlast.ScalarExpr, selVal durableExprVal, selStrPhys int, hasSelVal bool, match *sqlast.ScalarExpr) (int32, bool) {
	if match == nil {
		return -1, false
	}
	if selStrPhys >= 0 {
		if match.Kind == sqlast.ScalarNull {
			return b.push(exprjit.ConstI64(0))
		}
		if match.Kind != sqlast.ScalarLiteral || match.Value.Kind != sqlast.OperandString && match.Value.Kind != sqlast.OperandParam {
			return -1, false
		}
		return b.lowerStrEq(selStrPhys, &match.Value, false, false)
	}
	if !hasSelVal {
		return -1, false
	}
	mv, ok := b.lowerScalar(match, selVal.isFloat)
	if !ok {
		return -1, false
	}
	lhs := selVal
	if lhs.isFloat || mv.isFloat {
		if !lhs.isFloat && !lhs.isConst {
			b.maxI64Prec = true
		}
		if !mv.isFloat && !mv.isConst {
			b.maxI64Prec = true
		}
		if lhs, ok = b.promoteToFloat(lhs); !ok {
			return -1, false
		}
		if mv, ok = b.promoteToFloat(mv); !ok {
			return -1, false
		}
		return b.push(exprjit.Binary(exprjit.OpF64Eq, lhs.node, mv.node))
	}
	_ = selExpr
	return b.push(exprjit.Binary(exprjit.OpEq, lhs.node, mv.node))
}

func (b *durableWhereBuilder) lowerScalarCase(se *sqlast.ScalarExpr, hintFloat bool) (durableExprVal, bool) {
	if len(se.Whens) == 0 {
		return durableExprVal{}, false
	}
	wantFloat := hintFloat || scalarIsFloatHint(se.Else, b.cSchema)
	for i := range se.Whens {
		if scalarIsFloatHint(se.Whens[i].Result, b.cSchema) {
			wantFloat = true
			break
		}
	}
	var selVal durableExprVal
	selStrPhys := -1
	hasSelVal := false
	if se.Left != nil {
		if se.Left.Kind == sqlast.ScalarPath {
			if _, _, isTyped := b.typedColPhys(se.Left.Path); !isTyped {
				if phys, isBytes := b.bytesColPhys(se.Left.Path); isBytes {
					selStrPhys = phys
				}
			}
		}
		if selStrPhys < 0 {
			selHint := scalarIsFloatHint(se.Left, b.cSchema)
			for i := range se.Whens {
				if scalarIsFloatHint(se.Whens[i].Match, b.cSchema) {
					selHint = true
					break
				}
			}
			var ok bool
			if selVal, ok = b.lowerScalar(se.Left, selHint); !ok {
				return durableExprVal{}, false
			}
			hasSelVal = true
		}
	}
	var acc durableExprVal
	var ok bool
	if se.Else != nil {
		acc, ok = b.lowerScalar(se.Else, wantFloat)
	} else {
		acc, ok = b.nullVal(wantFloat)
	}
	if !ok {
		return durableExprVal{}, false
	}
	b.hasArith = true
	for i := len(se.Whens) - 1; i >= 0; i-- {
		arm := &se.Whens[i]
		var cond int32
		if se.Left == nil {
			cond, ok = b.lowerWithJSONB(arm.Predicate)
		} else {
			cond, ok = b.lowerCaseMatchCond(se.Left, selVal, selStrPhys, hasSelVal, arm.Match)
		}
		if !ok {
			return durableExprVal{}, false
		}
		res, okR := b.lowerScalar(arm.Result, wantFloat || acc.isFloat)
		if !okR {
			return durableExprVal{}, false
		}
		isF := res.isFloat || acc.isFloat
		if isF {
			if res, ok = b.promoteToFloat(res); !ok {
				return durableExprVal{}, false
			}
			if acc, ok = b.promoteToFloat(acc); !ok {
				return durableExprVal{}, false
			}
		}
		op, bk := exprjit.OpSelect, dBoundSelectI64
		if isF {
			op, bk = exprjit.OpF64Select, dBoundSelectF64
		}
		ni, okN := b.push(exprjit.Ternary(op, cond, res.node, acc.node))
		if !okN {
			return durableExprVal{}, false
		}
		bi, okB := b.pushBound(durableBoundNode{kind: bk, a: res.bound, b: acc.bound})
		if !okB {
			return durableExprVal{}, false
		}
		acc = durableExprVal{node: ni, bound: bi, isFloat: isF}
	}
	return acc, true
}

func (b *durableWhereBuilder) lowerScalarConditional(se *sqlast.ScalarExpr, hintFloat bool) (durableExprVal, bool) {
	wantFloat := hintFloat || scalarIsFloatHint(se.Left, b.cSchema) || scalarIsFloatHint(se.Right, b.cSchema)
	lhs, ok1 := b.lowerScalar(se.Left, wantFloat)
	rhs, ok2 := b.lowerScalar(se.Right, wantFloat)
	if !ok1 || !ok2 {
		return durableExprVal{}, false
	}
	b.hasArith = true
	if se.Op == sqlast.ScalarNullIf {
		if lhs.isFloat || rhs.isFloat {
			return durableExprVal{}, false
		}
		b.hasNullSynth = true
		ni, ok := b.push(exprjit.Binary(exprjit.OpNullIf, lhs.node, rhs.node))
		if !ok {
			return durableExprVal{}, false
		}
		bi, ok := b.pushBound(durableBoundNode{kind: dBoundNullIfI64, a: lhs.bound})
		return durableExprVal{node: ni, bound: bi}, ok
	}
	isF := lhs.isFloat || rhs.isFloat
	if isF {
		var ok bool
		if lhs, ok = b.promoteToFloat(lhs); !ok {
			return durableExprVal{}, false
		}
		if rhs, ok = b.promoteToFloat(rhs); !ok {
			return durableExprVal{}, false
		}
	}
	if se.Op == sqlast.ScalarCoalesce {
		op, bk := exprjit.OpCoalesce, dBoundCoalesceI64
		if isF {
			op, bk = exprjit.OpF64Coalesce, dBoundCoalesceF64
		}
		ni, ok := b.push(exprjit.Binary(op, lhs.node, rhs.node))
		if !ok {
			return durableExprVal{}, false
		}
		bi, ok := b.pushBound(durableBoundNode{kind: bk, a: lhs.bound, b: rhs.bound})
		return durableExprVal{node: ni, bound: bi, isFloat: isF}, ok
	}
	// PostgreSQL LEAST/GREATEST ignore NULLs unless all inputs are NULL.
	// Combine NullStrict Min2/Max2 with Coalesce(a, b) for exact parity.
	mmOp, cOp, bk := exprjit.OpMin2, exprjit.OpCoalesce, dBoundMinMaxI64
	if se.Op == sqlast.ScalarGreatest {
		mmOp = exprjit.OpMax2
	}
	if isF {
		mmOp, cOp, bk = exprjit.OpF64Min2, exprjit.OpF64Coalesce, dBoundMinMaxF64
		if se.Op == sqlast.ScalarGreatest {
			mmOp = exprjit.OpF64Max2
		}
	}
	mm, ok := b.push(exprjit.Binary(mmOp, lhs.node, rhs.node))
	if !ok {
		return durableExprVal{}, false
	}
	fb, ok := b.push(exprjit.Binary(cOp, lhs.node, rhs.node))
	if !ok {
		return durableExprVal{}, false
	}
	ni, ok := b.push(exprjit.Binary(cOp, mm, fb))
	if !ok {
		return durableExprVal{}, false
	}
	bi, ok := b.pushBound(durableBoundNode{kind: bk, a: lhs.bound, b: rhs.bound})
	return durableExprVal{node: ni, bound: bi, isFloat: isF}, ok
}

func (b *durableWhereBuilder) lowerDistinctPredicate(se *sqlast.ScalarExpr, negated bool) (int32, bool) {
	wantFloat := scalarIsFloatHint(se.Left, b.cSchema) || scalarIsFloatHint(se.Right, b.cSchema)
	lhs, ok1 := b.lowerScalar(se.Left, wantFloat)
	rhs, ok2 := b.lowerScalar(se.Right, wantFloat)
	if !ok1 || !ok2 {
		return -1, false
	}
	invert := (se.Op == sqlast.ScalarNotDistinct) != negated
	if !lhs.isFloat && !rhs.isFloat {
		idx, ok := b.push(exprjit.Binary(exprjit.OpIsDistinctFrom, lhs.node, rhs.node))
		return b.negateIf(idx, ok, invert)
	}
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
	aN, ok := b.push(exprjit.Unary(exprjit.OpF64IsNull, lhs.node))
	if !ok {
		return -1, false
	}
	bN, ok := b.push(exprjit.Unary(exprjit.OpF64IsNull, rhs.node))
	if !ok {
		return -1, false
	}
	anyN, ok := b.push(exprjit.Binary(exprjit.OpOr, aN, bN))
	if !ok {
		return -1, false
	}
	bothN, ok := b.push(exprjit.Binary(exprjit.OpAnd, aN, bN))
	if !ok {
		return -1, false
	}
	notBothN, ok := b.push(exprjit.Unary(exprjit.OpNot, bothN))
	if !ok {
		return -1, false
	}
	oneN, ok := b.push(exprjit.Binary(exprjit.OpAnd, anyN, notBothN))
	if !ok {
		return -1, false
	}
	notAnyN, ok := b.push(exprjit.Unary(exprjit.OpNot, anyN))
	if !ok {
		return -1, false
	}
	ne, ok := b.push(exprjit.Binary(exprjit.OpF64Ne, lhs.node, rhs.node))
	if !ok {
		return -1, false
	}
	neitherNe, ok := b.push(exprjit.Binary(exprjit.OpAnd, notAnyN, ne))
	if !ok {
		return -1, false
	}
	idx, ok := b.push(exprjit.Binary(exprjit.OpOr, oneN, neitherNe))
	return b.negateIf(idx, ok, invert)
}

func (b *durableWhereBuilder) lowerScalarTruth(ex *sqlast.Expr) (int32, bool) {
	se := ex.ScalarLeft
	if se == nil {
		return -1, false
	}
	if se.Kind == sqlast.ScalarBinary && (se.Op == sqlast.ScalarDistinct || se.Op == sqlast.ScalarNotDistinct) {
		return b.lowerDistinctPredicate(se, ex.Negated)
	}
	if se.Kind == sqlast.ScalarPath {
		node, typ, ok := b.colNode(se.Path)
		if ok && typ == columnbatch.TypeBool {
			return b.negateIf(node, true, ex.Negated)
		}
	}
	return -1, false
}

func (b *durableWhereBuilder) lowerScalarIsNull(ex *sqlast.Expr) (int32, bool) {
	if idx, ok := b.lowerJSONBScalarIsNull(ex); ok {
		return idx, true
	}
	if tKind := inferTemporalKindFromScalar(b, ex.ScalarLeft); tKind != typedNone {
		lhs, ok := b.lowerTemporalScalar(ex.ScalarLeft, tKind)
		if !ok {
			return -1, false
		}
		op := exprjit.OpIsNull
		if ex.Negated {
			op = exprjit.OpIsNotNull
		}
		return b.push(exprjit.Unary(op, lhs))
	}
	ev, ok := b.lowerScalar(ex.ScalarLeft, false)
	if !ok {
		return -1, false
	}
	op := exprjit.OpIsNull
	if ex.Negated {
		op = exprjit.OpIsNotNull
	}
	if ev.isFloat {
		op = exprjit.OpF64IsNull
		if ex.Negated {
			op = exprjit.OpF64IsNotNull
		}
	}
	return b.push(exprjit.Unary(op, ev.node))
}

func (b *durableWhereBuilder) lowerScalarUnary(se *sqlast.ScalarExpr, hintFloat bool) (durableExprVal, bool) {
	if se.Op == sqlast.ScalarBitNot {
		if scalarIsFloatHint(se.Left, b.cSchema) {
			return durableExprVal{}, false
		}
		sub, ok := b.lowerScalar(se.Left, false)
		if !ok || sub.isFloat {
			return durableExprVal{}, false
		}
		b.hasArith = true
		if sub.isConst {
			v := ^sub.constI
			ni, ok := b.push(exprjit.ConstI64(v))
			if !ok {
				return durableExprVal{}, false
			}
			bi, ok := b.pushBound(durableBoundNode{kind: dBoundConstI64, constI: v})
			return durableExprVal{node: ni, bound: bi, isConst: true, constI: v}, ok
		}
		kNeg1, ok := b.push(exprjit.ConstI64(-1))
		if !ok {
			return durableExprVal{}, false
		}
		ni, ok := b.push(exprjit.Binary(exprjit.OpBitXor, sub.node, kNeg1))
		if !ok {
			return durableExprVal{}, false
		}
		bi, ok := b.pushBound(durableBoundNode{kind: dBoundBitwiseI64, op: sqlast.ScalarBitNot, a: sub.bound, b: -1})
		return durableExprVal{node: ni, bound: bi}, ok
	}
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
}

func (b *durableWhereBuilder) lowerScalarAbs(se *sqlast.ScalarExpr) (durableExprVal, bool) {
	if len(se.Whens) != 1 || se.Whens[0].Result == nil {
		return durableExprVal{}, false
	}
	argFloat := scalarIsFloatHint(se.Whens[0].Result, b.cSchema)
	sub, ok := b.lowerScalar(se.Whens[0].Result, argFloat)
	if !ok {
		return durableExprVal{}, false
	}
	b.hasArith = true
	if sub.isFloat {
		if sub.isConst {
			f := math.Abs(sub.constF)
			ni, ok := b.push(exprjit.F64Const(f))
			if !ok {
				return durableExprVal{}, false
			}
			bi, ok := b.pushBound(durableBoundNode{kind: dBoundConstF64, constF: f})
			return durableExprVal{node: ni, bound: bi, isFloat: true, isConst: true, constF: f}, ok
		}
		ni, ok := b.push(exprjit.Unary(exprjit.OpF64Abs, sub.node))
		if !ok {
			return durableExprVal{}, false
		}
		bi, ok := b.pushBound(durableBoundNode{kind: dBoundAbsF64, a: sub.bound})
		return durableExprVal{node: ni, bound: bi, isFloat: true}, ok
	}
	if sub.isConst {
		if sub.constI == math.MinInt64 {
			return durableExprVal{}, false
		}
		v := sub.constI
		if v < 0 {
			v = -v
		}
		ni, ok := b.push(exprjit.ConstI64(v))
		if !ok {
			return durableExprVal{}, false
		}
		bi, ok := b.pushBound(durableBoundNode{kind: dBoundConstI64, constI: v})
		return durableExprVal{node: ni, bound: bi, isConst: true, constI: v}, ok
	}
	ni, ok := b.push(exprjit.Unary(exprjit.OpAbs, sub.node))
	if !ok {
		return durableExprVal{}, false
	}
	bi, ok := b.pushBound(durableBoundNode{kind: dBoundAbsI64, a: sub.bound})
	return durableExprVal{node: ni, bound: bi}, ok
}

func (b *durableWhereBuilder) lowerScalarSqrt(se *sqlast.ScalarExpr) (durableExprVal, bool) {
	if len(se.Whens) != 1 || se.Whens[0].Result == nil {
		return durableExprVal{}, false
	}
	argFloat := scalarIsFloatHint(se.Whens[0].Result, b.cSchema)
	sub, ok := b.lowerScalar(se.Whens[0].Result, argFloat)
	if !ok {
		return durableExprVal{}, false
	}
	b.hasArith = true
	if !sub.isFloat {
		if !sub.isConst {
			b.maxI64Prec = true
		}
		if sub, ok = b.promoteToFloat(sub); !ok {
			return durableExprVal{}, false
		}
	}
	if sub.isConst {
		if sub.constF < 0 || math.IsNaN(sub.constF) || math.IsInf(sub.constF, 0) {
			return durableExprVal{}, false
		}
		f := math.Sqrt(sub.constF)
		ni, ok := b.push(exprjit.F64Const(f))
		if !ok {
			return durableExprVal{}, false
		}
		bi, ok := b.pushBound(durableBoundNode{kind: dBoundConstF64, constF: f})
		return durableExprVal{node: ni, bound: bi, isFloat: true, isConst: true, constF: f}, ok
	}
	ni, ok := b.push(exprjit.Unary(exprjit.OpF64Sqrt, sub.node))
	if !ok {
		return durableExprVal{}, false
	}
	bi, ok := b.pushBound(durableBoundNode{kind: dBoundSqrtF64, a: sub.bound})
	return durableExprVal{node: ni, bound: bi, isFloat: true}, ok
}

func (b *durableWhereBuilder) lowerScalarMod(se *sqlast.ScalarExpr) (durableExprVal, bool) {
	if len(se.Whens) != 2 || se.Whens[0].Result == nil || se.Whens[1].Result == nil {
		return durableExprVal{}, false
	}
	if scalarIsFloatHint(se.Whens[0].Result, b.cSchema) || scalarIsFloatHint(se.Whens[1].Result, b.cSchema) {
		return durableExprVal{}, false
	}
	lhs, ok1 := b.lowerScalar(se.Whens[0].Result, false)
	rhs, ok2 := b.lowerScalar(se.Whens[1].Result, false)
	if !ok1 || !ok2 || lhs.isFloat || rhs.isFloat || !rhs.isConst || rhs.constI == 0 {
		return durableExprVal{}, false
	}
	b.hasArith = true
	ni, ok := b.push(exprjit.Node{Op: exprjit.OpModConst, A: lhs.node, B: -1, C: -1, Imm: rhs.constI})
	if !ok {
		return durableExprVal{}, false
	}
	bi, ok := b.pushBound(durableBoundNode{kind: dBoundModI64, a: lhs.bound, constI: rhs.constI})
	return durableExprVal{node: ni, bound: bi}, ok
}

func (b *durableWhereBuilder) lowerScalar(se *sqlast.ScalarExpr, hintFloat bool) (durableExprVal, bool) {
	if se == nil || se.TypedConstant {
		return durableExprVal{}, false
	}
	switch se.Kind {
	case sqlast.ScalarNull:
		return b.nullVal(hintFloat)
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
		return b.lowerScalarUnary(se, hintFloat)
	case sqlast.ScalarBinary:
		return b.lowerScalarBinary(se, hintFloat)
	case sqlast.ScalarCase:
		return b.lowerScalarCase(se, hintFloat)
	case sqlast.ScalarFunc:
		if se.Value.Kind != sqlast.OperandString {
			return durableExprVal{}, false
		}
		name := se.Value.Text
		switch {
		case strings.EqualFold(name, "abs"):
			return b.lowerScalarAbs(se)
		case strings.EqualFold(name, "sqrt"):
			return b.lowerScalarSqrt(se)
		case strings.EqualFold(name, "mod"):
			return b.lowerScalarMod(se)
		default:
			return durableExprVal{}, false
		}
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
	case sqlast.ScalarCase:
		if scalarIsFloatHint(se.Else, cSchema) {
			return true
		}
		for i := range se.Whens {
			if scalarIsFloatHint(se.Whens[i].Result, cSchema) {
				return true
			}
		}
	case sqlast.ScalarFunc:
		if se.Value.Kind != sqlast.OperandString {
			return false
		}
		if strings.EqualFold(se.Value.Text, "sqrt") {
			return true
		}
		if strings.EqualFold(se.Value.Text, "abs") && len(se.Whens) == 1 {
			return scalarIsFloatHint(se.Whens[0].Result, cSchema)
		}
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

func intSQLTypeWidthBits(t sqlast.SQLType) (uint8, bool) {
	switch t {
	case sqlast.SQLTypeInt2:
		return 16, true
	case sqlast.SQLTypeInt4:
		return 32, true
	case sqlast.SQLTypeInt8:
		return 64, true
	default:
		return 0, false
	}
}

func resolveScalarIntSQLType(se *sqlast.ScalarExpr, lookup func(segments []sqlast.Segment) sqlast.SQLType) (sqlast.SQLType, bool) {
	if se == nil {
		return sqlast.SQLTypeUnknown, false
	}
	switch se.Kind {
	case sqlast.ScalarPath:
		if se.Path == nil || lookup == nil {
			return sqlast.SQLTypeUnknown, false
		}
		t := lookup(se.Path.Segments)
		if !t.IsInteger() {
			return sqlast.SQLTypeUnknown, false
		}
		return t, true
	case sqlast.ScalarLiteral:
		t := sqlast.OperandType(se.Value)
		if !t.IsInteger() {
			return sqlast.SQLTypeUnknown, false
		}
		return t, true
	case sqlast.ScalarUnary:
		t, ok := resolveScalarIntSQLType(se.Left, lookup)
		if !ok {
			return sqlast.SQLTypeUnknown, false
		}
		if se.Op == sqlast.ScalarBitNot {
			return t, true
		}
		if se.Op == sqlast.ScalarPositive || se.Op == sqlast.ScalarNegative {
			nt := sqlast.NegateType(t)
			return nt, nt.IsInteger()
		}
		return sqlast.SQLTypeUnknown, false
	case sqlast.ScalarBinary:
		if se.Op.BitShift() {
			return resolveScalarIntSQLType(se.Left, lookup)
		}
		switch se.Op {
		case sqlast.ScalarAdd, sqlast.ScalarSubtract, sqlast.ScalarMultiply, sqlast.ScalarDivide,
			sqlast.ScalarModulo, sqlast.ScalarBitAnd, sqlast.ScalarBitOr, sqlast.ScalarBitXor:
			l, okL := resolveScalarIntSQLType(se.Left, lookup)
			r, okR := resolveScalarIntSQLType(se.Right, lookup)
			if !okL || !okR {
				return sqlast.SQLTypeUnknown, false
			}
			at := sqlast.ArithmeticType(l, r)
			return at, at.IsInteger()
		}
		return sqlast.SQLTypeUnknown, false
	case sqlast.ScalarFunc:
		if se.Value.Kind == sqlast.OperandString && strings.EqualFold(se.Value.Text, "abs") && len(se.Whens) == 1 {
			return resolveScalarIntSQLType(se.Whens[0].Result, lookup)
		}
		return sqlast.SQLTypeUnknown, false
	default:
		return sqlast.SQLTypeUnknown, false
	}
}

func (b *durableWhereBuilder) resolveShiftWidth(se *sqlast.ScalarExpr) (uint8, bool) {
	if b.s == nil || b.s.conn == nil || b.s.tree == nil || b.s.tree.Select == nil || len(b.s.tree.Select.From) != 1 {
		return 0, false
	}
	tableName := b.s.tree.Select.From[0].Name
	if tableName == "" {
		return 0, false
	}
	t, ok := resolveScalarIntSQLType(se, func(segments []sqlast.Segment) sqlast.SQLType {
		return b.s.conn.ResolveColumnType(tableName, segments)
	})
	if !ok {
		return 0, false
	}
	return intSQLTypeWidthBits(t)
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

func (b *durableWhereBuilder) lowerScalarShift(se *sqlast.ScalarExpr) (durableExprVal, bool) {
	if scalarIsFloatHint(se.Left, b.cSchema) || scalarIsFloatHint(se.Right, b.cSchema) {
		return durableExprVal{}, false
	}
	widthBits, okW := b.resolveShiftWidth(se.Left)
	if !okW {
		return durableExprVal{}, false
	}
	lhs, ok1 := b.lowerScalar(se.Left, false)
	rhs, ok2 := b.lowerScalar(se.Right, false)
	if !ok1 || !ok2 || lhs.isFloat || rhs.isFloat || !rhs.isConst {
		return durableExprVal{}, false
	}
	k := rhs.constI
	if k < 0 {
		return durableExprVal{}, false
	}
	var op exprjit.Op
	if se.Op == sqlast.ScalarShiftRight {
		if k >= int64(widthBits) {
			k = int64(widthBits - 1)
		}
		op = exprjit.OpShr
	} else {
		if k >= int64(widthBits) {
			return durableExprVal{}, false
		}
		op = exprjit.OpShl
	}
	kNode, okK := b.push(exprjit.ConstI64(k))
	if !okK {
		return durableExprVal{}, false
	}
	ni, ok := b.push(exprjit.Binary(op, lhs.node, kNode))
	if !ok {
		return durableExprVal{}, false
	}
	b.hasArith = true
	bi, ok := b.pushBound(durableBoundNode{kind: dBoundShiftI64, op: se.Op, a: lhs.bound, constI: k, widthBits: widthBits})
	return durableExprVal{node: ni, bound: bi}, ok
}

func (b *durableWhereBuilder) lowerScalarBitwiseOrMod(se *sqlast.ScalarExpr) (durableExprVal, bool) {
	if scalarIsFloatHint(se.Left, b.cSchema) || scalarIsFloatHint(se.Right, b.cSchema) {
		return durableExprVal{}, false
	}
	lhs, ok1 := b.lowerScalar(se.Left, false)
	rhs, ok2 := b.lowerScalar(se.Right, false)
	if !ok1 || !ok2 || lhs.isFloat || rhs.isFloat {
		return durableExprVal{}, false
	}
	b.hasArith = true
	if se.Op == sqlast.ScalarModulo {
		if !rhs.isConst || rhs.constI == 0 {
			return durableExprVal{}, false
		}
		ni, ok := b.push(exprjit.Node{Op: exprjit.OpModConst, A: lhs.node, B: -1, C: -1, Imm: rhs.constI})
		if !ok {
			return durableExprVal{}, false
		}
		bi, ok := b.pushBound(durableBoundNode{kind: dBoundModI64, a: lhs.bound, constI: rhs.constI})
		return durableExprVal{node: ni, bound: bi}, ok
	}
	var op exprjit.Op
	switch se.Op {
	case sqlast.ScalarBitAnd:
		op = exprjit.OpBitAnd
	case sqlast.ScalarBitOr:
		op = exprjit.OpBitOr
	case sqlast.ScalarBitXor:
		op = exprjit.OpBitXor
	}
	ni, ok := b.push(exprjit.Binary(op, lhs.node, rhs.node))
	if !ok {
		return durableExprVal{}, false
	}
	bi, ok := b.pushBound(durableBoundNode{kind: dBoundBitwiseI64, op: se.Op, a: lhs.bound, b: rhs.bound})
	return durableExprVal{node: ni, bound: bi}, ok
}

func (b *durableWhereBuilder) lowerScalarBinary(se *sqlast.ScalarExpr, hintFloat bool) (durableExprVal, bool) {
	switch se.Op {
	case sqlast.ScalarCoalesce, sqlast.ScalarLeast, sqlast.ScalarGreatest, sqlast.ScalarNullIf:
		return b.lowerScalarConditional(se, hintFloat)
	case sqlast.ScalarShiftLeft, sqlast.ScalarShiftRight:
		return b.lowerScalarShift(se)
	case sqlast.ScalarModulo, sqlast.ScalarBitAnd, sqlast.ScalarBitOr, sqlast.ScalarBitXor:
		return b.lowerScalarBitwiseOrMod(se)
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
		if lhs.isFloat != rhs.isFloat && (isUncastDecimalLit(se.Left) || isUncastDecimalLit(se.Right)) {
			return durableExprVal{}, false
		}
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
	if ex.ScalarLeft == nil && ex.ScalarRight == nil {
		return -1, false
	}
	if idx, ok := b.lowerJSONBScalarCompare(ex); ok {
		return idx, true
	}
	if idx, ok := b.lowerTemporalOrUUIDScalarCompare(ex); ok {
		return idx, true
	}
	if ex.ScalarLeft == nil || ex.ScalarRight == nil {
		return -1, false
	}
	if idx, ok := b.lowerLowerStrCompare(ex); ok {
		return idx, true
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
