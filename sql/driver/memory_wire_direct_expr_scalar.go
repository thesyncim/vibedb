package driver

import (
	"math"
	"strconv"
	"strings"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/store"
	exprjit "github.com/thesyncim/vibeexpr"
	"github.com/thesyncim/vibejson/x/byteview"
)

func parseInt64TextNoAlloc(s string) (int64, bool) {
	if len(s) == 0 || s == "-0" {
		return 0, false
	}
	neg := false
	i := 0
	if s[0] == '-' {
		neg = true
		i = 1
	} else if s[0] == '+' {
		i = 1
	}
	if i >= len(s) {
		return 0, false
	}
	maxMag := uint64(math.MaxInt64)
	if neg {
		maxMag = uint64(1) << 63
	}
	var acc uint64
	for ; i < len(s); i++ {
		c := s[i]
		if c < '0' || c > '9' {
			return 0, false
		}
		d := uint64(c - '0')
		if acc > (maxMag-d)/10 {
			return 0, false
		}
		acc = acc*10 + d
	}
	if neg {
		if acc == uint64(1)<<63 {
			return math.MinInt64, true
		}
		return -int64(acc), true
	}
	return int64(acc), true
}

func (b *memoryExprBuilder) memoryIntOperand(op *sqlast.Operand) (int64, bool) {
	if op.Kind == sqlast.OperandNumber {
		return parseInt64TextNoAlloc(op.Text)
	}
	return columnInt(op, b.args)
}

func (b *memoryExprBuilder) memoryScalarIsFloatHint(se *sqlast.ScalarExpr) bool {
	if se == nil {
		return false
	}
	switch se.Kind {
	case sqlast.ScalarLiteral:
		if se.Value.Kind == sqlast.OperandNumber {
			_, ok := parseInt64TextNoAlloc(se.Value.Text)
			return !ok
		}
	case sqlast.ScalarUnary:
		return b.memoryScalarIsFloatHint(se.Left)
	case sqlast.ScalarBinary:
		return b.memoryScalarIsFloatHint(se.Left) || b.memoryScalarIsFloatHint(se.Right)
	case sqlast.ScalarCase:
		if b.memoryScalarIsFloatHint(se.Else) {
			return true
		}
		for i := range se.Whens {
			if b.memoryScalarIsFloatHint(se.Whens[i].Result) {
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
			return b.memoryScalarIsFloatHint(se.Whens[0].Result)
		}
	}
	return false
}

func (b *memoryExprBuilder) operandFloat(op *sqlast.Operand) (float64, bool) {
	if op.Kind == sqlast.OperandNumber {
		return coerceMemoryFloatText(op.Text)
	}
	if op.Kind == sqlast.OperandParam && op.Ordinal >= 0 && op.Ordinal < len(b.args) {
		f, ok := coerceDurableFloatArg(b.args[op.Ordinal])
		return f, ok && !math.IsInf(f, 0)
	}
	return 0, false
}

func (b *memoryExprBuilder) promoteMemoryFloat(ev memoryExprVal) (memoryExprVal, bool) {
	if ev.isFloat {
		return ev, true
	}
	if ev.isNull {
		b.usesFloat = true
		ni, ok := b.nullNode(true)
		return memoryExprVal{node: ni, isFloat: true, isNull: true}, ok
	}
	if ev.isConst {
		f := float64(ev.constI)
		if math.IsNaN(f) || math.IsInf(f, 0) {
			return memoryExprVal{}, false
		}
		ni, ok := b.push(exprjit.F64Const(f))
		return memoryExprVal{node: ni, isFloat: true, isConst: true, constF: f}, ok
	}
	if ev.loI < -(1<<53) || ev.hiI > (1<<53) {
		return memoryExprVal{}, false
	}
	b.usesFloat = true
	ni, ok := b.push(exprjit.Unary(exprjit.OpI64ToF64, ev.node))
	return memoryExprVal{node: ni, isFloat: true}, ok
}

func (b *memoryExprBuilder) lowerScalarVal(se *sqlast.ScalarExpr, hintFloat bool) (memoryExprVal, bool) {
	if se == nil || se.TypedConstant {
		return memoryExprVal{}, false
	}
	switch se.Kind {
	case sqlast.ScalarPath:
		slot := b.d.colSlot(se.Path)
		lo, hi, ok := b.d.intColBounds(slot, b.first, b.count)
		if !ok {
			return memoryExprVal{}, false
		}
		ni, ok := b.colNode(slot, false)
		return memoryExprVal{node: ni, loI: lo, hiI: hi}, ok
	case sqlast.ScalarLiteral:
		if !hintFloat {
			if v, ok := b.memoryIntOperand(&se.Value); ok {
				ni, okN := b.paramOrConst(v)
				return memoryExprVal{node: ni, isConst: true, constI: v, loI: v, hiI: v}, okN
			}
		}
		if f, ok := b.operandFloat(&se.Value); ok {
			ni, okN := b.paramOrConstF64(f)
			return memoryExprVal{node: ni, isFloat: true, isConst: true, constF: f}, okN
		}
		return memoryExprVal{}, false
	case sqlast.ScalarUnary:
		return b.lowerScalarUnary(se, hintFloat)
	case sqlast.ScalarNull:
		ni, ok := b.nullNode(hintFloat)
		return memoryExprVal{node: ni, isFloat: hintFloat, isNull: true}, ok
	case sqlast.ScalarCase:
		return b.lowerScalarCase(se, hintFloat)
	case sqlast.ScalarBinary:
		return b.lowerScalarBinary(se, hintFloat)
	case sqlast.ScalarFunc:
		return b.lowerScalarFunc(se)
	default:
		return memoryExprVal{}, false
	}
}

func (b *memoryExprBuilder) lowerScalarUnary(se *sqlast.ScalarExpr, hintFloat bool) (memoryExprVal, bool) {
	if se.Op == sqlast.ScalarBitNot {
		if b.memoryScalarIsFloatHint(se.Left) {
			return memoryExprVal{}, false
		}
		sub, ok := b.lowerScalarVal(se.Left, false)
		if !ok || sub.isFloat {
			return memoryExprVal{}, false
		}
		if sub.isNull {
			ni, okN := b.nullNode(false)
			return memoryExprVal{node: ni, isNull: true}, okN
		}
		if sub.isConst {
			v := ^sub.constI
			ni, okN := b.push(exprjit.ConstI64(v))
			return memoryExprVal{node: ni, isConst: true, constI: v, loI: v, hiI: v}, okN
		}
		kNeg1, okK := b.push(exprjit.ConstI64(-1))
		if !okK {
			return memoryExprVal{}, false
		}
		ni, okN := b.push(exprjit.Binary(exprjit.OpBitXor, sub.node, kNeg1))
		return memoryExprVal{node: ni, loI: ^sub.hiI, hiI: ^sub.loI}, okN
	}
	sub, ok := b.lowerScalarVal(se.Left, hintFloat)
	if !ok {
		return memoryExprVal{}, false
	}
	if se.Op == sqlast.ScalarPositive {
		return sub, true
	}
	if se.Op != sqlast.ScalarNegative {
		return memoryExprVal{}, false
	}
	if sub.isFloat {
		if sub.isConst {
			f := -sub.constF
			ni, okN := b.push(exprjit.F64Const(f))
			return memoryExprVal{node: ni, isFloat: true, isConst: true, constF: f}, okN
		}
		ni, okN := b.push(exprjit.Unary(exprjit.OpF64Neg, sub.node))
		return memoryExprVal{node: ni, isFloat: true}, okN
	}
	if sub.loI == math.MinInt64 {
		return memoryExprVal{}, false
	}
	ni, okN := b.push(exprjit.Unary(exprjit.OpNeg, sub.node))
	return memoryExprVal{node: ni, isConst: sub.isConst, constI: -sub.constI, loI: -sub.hiI, hiI: -sub.loI}, okN
}

func (b *memoryExprBuilder) emitScalarModConst(lhs, rhs memoryExprVal) (memoryExprVal, bool) {
	if !rhs.isConst || rhs.constI == 0 {
		return memoryExprVal{}, false
	}
	lo, hi, okB := modIntervalBounds(lhs.loI, lhs.hiI, rhs.constI)
	if !okB {
		return memoryExprVal{}, false
	}
	ni, okN := b.push(exprjit.Node{Op: exprjit.OpModConst, A: lhs.node, B: -1, C: -1, Imm: rhs.constI})
	return memoryExprVal{node: ni, loI: lo, hiI: hi}, okN
}

func (b *memoryExprBuilder) lowerScalarShift(se *sqlast.ScalarExpr) (memoryExprVal, bool) {
	if b.memoryScalarIsFloatHint(se.Left) || b.memoryScalarIsFloatHint(se.Right) {
		return memoryExprVal{}, false
	}
	widthBits, okW := b.resolveShiftWidth(se.Left)
	if !okW {
		return memoryExprVal{}, false
	}
	lhs, ok1 := b.lowerScalarVal(se.Left, false)
	rhs, ok2 := b.lowerScalarVal(se.Right, false)
	if !ok1 || !ok2 || lhs.isFloat || rhs.isFloat {
		return memoryExprVal{}, false
	}
	if lhs.isNull || rhs.isNull {
		ni, okN := b.nullNode(false)
		return memoryExprVal{node: ni, isNull: true}, okN
	}
	if !rhs.isConst || rhs.constI < 0 {
		return memoryExprVal{}, false
	}
	k := rhs.constI
	var op exprjit.Op
	var lo, hi int64
	if se.Op == sqlast.ScalarShiftRight {
		if k >= int64(widthBits) {
			k = int64(widthBits - 1)
		}
		op = exprjit.OpShr
		lo, hi = lhs.loI>>uint(k), lhs.hiI>>uint(k)
	} else {
		if k >= int64(widthBits) {
			return memoryExprVal{}, false
		}
		var okB bool
		lo, hi, okB = shiftLeftIntervalBounds(lhs.loI, lhs.hiI, k, widthBits)
		if !okB {
			return memoryExprVal{}, false
		}
		op = exprjit.OpShl
	}
	kNode, okK := b.push(exprjit.ConstI64(k))
	if !okK {
		return memoryExprVal{}, false
	}
	ni, okN := b.push(exprjit.Binary(op, lhs.node, kNode))
	return memoryExprVal{node: ni, loI: lo, hiI: hi}, okN
}

func (b *memoryExprBuilder) lowerScalarBitOrMod(se *sqlast.ScalarExpr) (memoryExprVal, bool) {
	if b.memoryScalarIsFloatHint(se.Left) || b.memoryScalarIsFloatHint(se.Right) {
		return memoryExprVal{}, false
	}
	lhs, ok1 := b.lowerScalarVal(se.Left, false)
	rhs, ok2 := b.lowerScalarVal(se.Right, false)
	if !ok1 || !ok2 || lhs.isFloat || rhs.isFloat {
		return memoryExprVal{}, false
	}
	if lhs.isNull || rhs.isNull {
		ni, okN := b.nullNode(false)
		return memoryExprVal{node: ni, isNull: true}, okN
	}
	if se.Op == sqlast.ScalarModulo {
		return b.emitScalarModConst(lhs, rhs)
	}
	op, lo, hi, ok := scalarBinaryOpBounds(se.Op, lhs.loI, lhs.hiI, rhs.loI, rhs.hiI)
	if !ok {
		return memoryExprVal{}, false
	}
	ni, okN := b.push(exprjit.Binary(op, lhs.node, rhs.node))
	return memoryExprVal{node: ni, loI: lo, hiI: hi}, okN
}

func (b *memoryExprBuilder) lowerScalarBinary(se *sqlast.ScalarExpr, hintFloat bool) (memoryExprVal, bool) {
	switch se.Op {
	case sqlast.ScalarCoalesce:
		return b.lowerScalarCoalesce(se, hintFloat)
	case sqlast.ScalarNullIf:
		return b.lowerScalarNullIf(se, hintFloat)
	case sqlast.ScalarLeast, sqlast.ScalarGreatest:
		return b.lowerScalarMinMax(se, hintFloat, se.Op == sqlast.ScalarGreatest)
	case sqlast.ScalarDistinct, sqlast.ScalarNotDistinct:
		return b.lowerScalarDistinct(se, se.Op == sqlast.ScalarNotDistinct)
	case sqlast.ScalarShiftLeft, sqlast.ScalarShiftRight:
		return b.lowerScalarShift(se)
	case sqlast.ScalarModulo, sqlast.ScalarBitAnd, sqlast.ScalarBitOr, sqlast.ScalarBitXor:
		return b.lowerScalarBitOrMod(se)
	}
	wantFloat := hintFloat || b.memoryScalarIsFloatHint(se.Left) || b.memoryScalarIsFloatHint(se.Right)
	lhs, ok1 := b.lowerScalarVal(se.Left, wantFloat)
	rhs, ok2 := b.lowerScalarVal(se.Right, wantFloat)
	if !ok1 || !ok2 {
		return memoryExprVal{}, false
	}
	if lhs.isNull || rhs.isNull {
		isF := wantFloat || lhs.isFloat || rhs.isFloat
		ni, okN := b.nullNode(isF)
		return memoryExprVal{node: ni, isFloat: isF, isNull: true}, okN
	}
	if lhs.isFloat || rhs.isFloat {
		var isF, ok bool
		if lhs, rhs, isF, ok = b.pairFloatPromote(lhs, rhs); !ok || !isF {
			return memoryExprVal{}, false
		}
		if se.Op == sqlast.ScalarDivide && (!rhs.isConst || rhs.constF == 0 || math.IsNaN(rhs.constF) || math.IsInf(rhs.constF, 0)) {
			return memoryExprVal{}, false
		}
		op, okOp := scalarFloatOp(se.Op)
		if !okOp {
			return memoryExprVal{}, false
		}
		ni, okN := b.push(exprjit.Binary(op, lhs.node, rhs.node))
		return memoryExprVal{node: ni, isFloat: true}, okN
	}
	if se.Op == sqlast.ScalarDivide {
		if !rhs.isConst || rhs.constI == 0 || (rhs.constI == -1 && lhs.loI == math.MinInt64) {
			return memoryExprVal{}, false
		}
		q0, q1 := lhs.loI/rhs.constI, lhs.hiI/rhs.constI
		ni, okN := b.push(exprjit.Node{Op: exprjit.OpDivConst, A: lhs.node, B: -1, C: -1, Imm: rhs.constI})
		return memoryExprVal{node: ni, loI: min(q0, q1), hiI: max(q0, q1)}, okN
	}
	op, lo, hi, ok := scalarBinaryOpBounds(se.Op, lhs.loI, lhs.hiI, rhs.loI, rhs.hiI)
	if !ok {
		return memoryExprVal{}, false
	}
	ni, okN := b.push(exprjit.Binary(op, lhs.node, rhs.node))
	return memoryExprVal{node: ni, loI: lo, hiI: hi}, okN
}

func (b *memoryExprBuilder) lowerScalarAbs(se *sqlast.ScalarExpr) (memoryExprVal, bool) {
	if len(se.Whens) != 1 || se.Whens[0].Result == nil {
		return memoryExprVal{}, false
	}
	sub, ok := b.lowerScalarVal(se.Whens[0].Result, b.memoryScalarIsFloatHint(se.Whens[0].Result))
	if !ok {
		return memoryExprVal{}, false
	}
	if sub.isNull {
		return sub, true
	}
	if sub.isFloat {
		b.usesFloat = true
		if sub.isConst {
			f := math.Abs(sub.constF)
			ni, okN := b.push(exprjit.F64Const(f))
			return memoryExprVal{node: ni, isFloat: true, isConst: true, constF: f}, okN
		}
		ni, okN := b.push(exprjit.Unary(exprjit.OpF64Abs, sub.node))
		return memoryExprVal{node: ni, isFloat: true}, okN
	}
	if sub.loI == math.MinInt64 {
		return memoryExprVal{}, false
	}
	var lo, hi int64
	switch {
	case sub.loI >= 0:
		lo, hi = sub.loI, sub.hiI
	case sub.hiI <= 0:
		lo, hi = -sub.hiI, -sub.loI
	default:
		lo, hi = 0, max(-sub.loI, sub.hiI)
	}
	if sub.isConst {
		v := sub.constI
		if v < 0 {
			v = -v
		}
		ni, okN := b.paramOrConst(v)
		return memoryExprVal{node: ni, isConst: true, constI: v, loI: v, hiI: v}, okN
	}
	ni, okN := b.push(exprjit.Unary(exprjit.OpAbs, sub.node))
	return memoryExprVal{node: ni, loI: lo, hiI: hi}, okN
}

func (b *memoryExprBuilder) lowerScalarSqrt(se *sqlast.ScalarExpr) (memoryExprVal, bool) {
	if len(se.Whens) != 1 || se.Whens[0].Result == nil {
		return memoryExprVal{}, false
	}
	sub, ok := b.lowerScalarVal(se.Whens[0].Result, b.memoryScalarIsFloatHint(se.Whens[0].Result))
	if !ok {
		return memoryExprVal{}, false
	}
	if sub.isNull {
		ni, okN := b.nullNode(true)
		return memoryExprVal{node: ni, isFloat: true, isNull: true}, okN
	}
	if sub.isFloat {
		// memoryExprVal has no float interval tracking for non-const
		// float expressions; require non-negative const so negative
		// inputs fall back cleanly to PostgreSQL error 2201E.
		if !sub.isConst || sub.constF < 0 || math.IsNaN(sub.constF) || math.IsInf(sub.constF, 0) {
			return memoryExprVal{}, false
		}
		f := math.Sqrt(sub.constF)
		b.usesFloat = true
		ni, okN := b.push(exprjit.F64Const(f))
		return memoryExprVal{node: ni, isFloat: true, isConst: true, constF: f}, okN
	}
	if sub.loI < 0 {
		return memoryExprVal{}, false
	}
	if sub.isConst {
		f := math.Sqrt(float64(sub.constI))
		b.usesFloat = true
		ni, okN := b.push(exprjit.F64Const(f))
		return memoryExprVal{node: ni, isFloat: true, isConst: true, constF: f}, okN
	}
	if sub, ok = b.promoteMemoryFloat(sub); !ok {
		return memoryExprVal{}, false
	}
	ni, okN := b.push(exprjit.Unary(exprjit.OpF64Sqrt, sub.node))
	return memoryExprVal{node: ni, isFloat: true}, okN
}

func (b *memoryExprBuilder) lowerScalarMod(se *sqlast.ScalarExpr) (memoryExprVal, bool) {
	if len(se.Whens) != 2 || se.Whens[0].Result == nil || se.Whens[1].Result == nil {
		return memoryExprVal{}, false
	}
	if b.memoryScalarIsFloatHint(se.Whens[0].Result) || b.memoryScalarIsFloatHint(se.Whens[1].Result) {
		return memoryExprVal{}, false
	}
	lhs, ok1 := b.lowerScalarVal(se.Whens[0].Result, false)
	rhs, ok2 := b.lowerScalarVal(se.Whens[1].Result, false)
	if !ok1 || !ok2 || lhs.isFloat || rhs.isFloat {
		return memoryExprVal{}, false
	}
	if lhs.isNull || rhs.isNull {
		ni, okN := b.nullNode(false)
		return memoryExprVal{node: ni, isNull: true}, okN
	}
	return b.emitScalarModConst(lhs, rhs)
}

func (b *memoryExprBuilder) lowerScalarFunc(se *sqlast.ScalarExpr) (memoryExprVal, bool) {
	if se.Value.Kind != sqlast.OperandString {
		return memoryExprVal{}, false
	}
	switch name := se.Value.Text; {
	case strings.EqualFold(name, "abs"):
		return b.lowerScalarAbs(se)
	case strings.EqualFold(name, "sqrt"):
		return b.lowerScalarSqrt(se)
	case strings.EqualFold(name, "mod"):
		return b.lowerScalarMod(se)
	default:
		return memoryExprVal{}, false
	}
}

func (b *memoryExprBuilder) pairFloatPromote(lhs, rhs memoryExprVal) (memoryExprVal, memoryExprVal, bool, bool) {
	if !lhs.isFloat && !rhs.isFloat {
		return lhs, rhs, false, true
	}
	var ok bool
	if lhs, ok = b.promoteMemoryFloat(lhs); !ok {
		return memoryExprVal{}, memoryExprVal{}, false, false
	}
	if rhs, ok = b.promoteMemoryFloat(rhs); !ok {
		return memoryExprVal{}, memoryExprVal{}, false, false
	}
	return lhs, rhs, true, true
}

func (b *memoryExprBuilder) foldNullOperand(lhs, rhs memoryExprVal) (memoryExprVal, bool, bool) {
	if lhs.isNull {
		if rhs.isNull {
			return rhs, true, true
		}
		if lhs.isFloat || rhs.isFloat {
			v, ok := b.promoteMemoryFloat(rhs)
			return v, true, ok
		}
		return rhs, true, true
	}
	if rhs.isNull {
		if lhs.isFloat || rhs.isFloat {
			v, ok := b.promoteMemoryFloat(lhs)
			return v, true, ok
		}
		return lhs, true, true
	}
	return memoryExprVal{}, false, true
}

func (b *memoryExprBuilder) lowerScalarCoalesce(se *sqlast.ScalarExpr, hintFloat bool) (memoryExprVal, bool) {
	wantFloat := hintFloat || b.memoryScalarIsFloatHint(se.Left) || b.memoryScalarIsFloatHint(se.Right)
	lhs, ok1 := b.lowerScalarVal(se.Left, wantFloat)
	rhs, ok2 := b.lowerScalarVal(se.Right, wantFloat)
	if !ok1 || !ok2 {
		return memoryExprVal{}, false
	}
	if v, done, ok := b.foldNullOperand(lhs, rhs); done {
		return v, ok
	}
	lhs, rhs, isF, ok := b.pairFloatPromote(lhs, rhs)
	if !ok {
		return memoryExprVal{}, false
	}
	op := exprjit.OpCoalesce
	if isF {
		op = exprjit.OpF64Coalesce
	}
	ni, okN := b.push(exprjit.Binary(op, lhs.node, rhs.node))
	return memoryExprVal{node: ni, isFloat: isF, loI: min(lhs.loI, rhs.loI), hiI: max(lhs.hiI, rhs.hiI)}, okN
}

func (b *memoryExprBuilder) lowerScalarNullIf(se *sqlast.ScalarExpr, hintFloat bool) (memoryExprVal, bool) {
	wantFloat := hintFloat || b.memoryScalarIsFloatHint(se.Left) || b.memoryScalarIsFloatHint(se.Right)
	lhs, ok1 := b.lowerScalarVal(se.Left, wantFloat)
	rhs, ok2 := b.lowerScalarVal(se.Right, wantFloat)
	if !ok1 || !ok2 {
		return memoryExprVal{}, false
	}
	if lhs.isNull || rhs.isNull {
		if (lhs.isFloat || rhs.isFloat) && !lhs.isFloat {
			return b.promoteMemoryFloat(lhs)
		}
		return lhs, true
	}
	lhs, rhs, isF, ok := b.pairFloatPromote(lhs, rhs)
	if !ok {
		return memoryExprVal{}, false
	}
	if isF {
		eq, okE := b.push(exprjit.Binary(exprjit.OpF64Eq, lhs.node, rhs.node))
		nl, okL := b.nullNode(true)
		if !okE || !okL {
			return memoryExprVal{}, false
		}
		ni, okN := b.push(exprjit.Ternary(exprjit.OpF64Select, eq, nl, lhs.node))
		return memoryExprVal{node: ni, isFloat: true}, okN
	}
	ni, okN := b.push(exprjit.Binary(exprjit.OpNullIf, lhs.node, rhs.node))
	return memoryExprVal{node: ni, loI: lhs.loI, hiI: lhs.hiI}, okN
}

func (b *memoryExprBuilder) lowerScalarMinMax(se *sqlast.ScalarExpr, hintFloat, isMax bool) (memoryExprVal, bool) {
	wantFloat := hintFloat || b.memoryScalarIsFloatHint(se.Left) || b.memoryScalarIsFloatHint(se.Right)
	lhs, ok1 := b.lowerScalarVal(se.Left, wantFloat)
	rhs, ok2 := b.lowerScalarVal(se.Right, wantFloat)
	if !ok1 || !ok2 {
		return memoryExprVal{}, false
	}
	if v, done, ok := b.foldNullOperand(lhs, rhs); done {
		return v, ok
	}
	lhs, rhs, isF, ok := b.pairFloatPromote(lhs, rhs)
	if !ok {
		return memoryExprVal{}, false
	}
	// PostgreSQL LEAST/GREATEST ignore NULLs: LEAST(NULL, 5) = 5.
	// Coalesce(Coalesce(Min2/Max2(a, b), a), b) returns the non-NULL operand
	// when one is NULL, and NULL only when both are NULL.
	mmOp, coOp := exprjit.OpMin2, exprjit.OpCoalesce
	if isMax {
		mmOp = exprjit.OpMax2
	}
	if isF {
		mmOp, coOp = exprjit.OpF64Min2, exprjit.OpF64Coalesce
		if isMax {
			mmOp = exprjit.OpF64Max2
		}
	}
	m, okM := b.push(exprjit.Binary(mmOp, lhs.node, rhs.node))
	if !okM {
		return memoryExprVal{}, false
	}
	r1, okR1 := b.push(exprjit.Binary(coOp, m, lhs.node))
	if !okR1 {
		return memoryExprVal{}, false
	}
	r2, okR2 := b.push(exprjit.Binary(coOp, r1, rhs.node))
	return memoryExprVal{node: r2, isFloat: isF, loI: min(lhs.loI, rhs.loI), hiI: max(lhs.hiI, rhs.hiI)}, okR2
}

func (b *memoryExprBuilder) lowerScalarDistinct(se *sqlast.ScalarExpr, notDistinct bool) (memoryExprVal, bool) {
	wantFloat := b.memoryScalarIsFloatHint(se.Left) || b.memoryScalarIsFloatHint(se.Right)
	lhs, ok1 := b.lowerScalarVal(se.Left, wantFloat)
	rhs, ok2 := b.lowerScalarVal(se.Right, wantFloat)
	if !ok1 || !ok2 {
		return memoryExprVal{}, false
	}
	lhs, rhs, isF, ok := b.pairFloatPromote(lhs, rhs)
	if !ok {
		return memoryExprVal{}, false
	}
	var idx int32
	if isF {
		na, ok1 := b.push(exprjit.Unary(exprjit.OpF64IsNull, lhs.node))
		nb, ok2 := b.push(exprjit.Unary(exprjit.OpF64IsNull, rhs.node))
		if !ok1 || !ok2 {
			return memoryExprVal{}, false
		}
		bothNull, ok3 := b.push(exprjit.Binary(exprjit.OpAnd, na, nb))
		anyNull, ok4 := b.push(exprjit.Binary(exprjit.OpOr, na, nb))
		notBoth, ok5 := b.push(exprjit.Unary(exprjit.OpNot, bothNull))
		oneNull, ok6 := b.push(exprjit.Binary(exprjit.OpAnd, anyNull, notBoth))
		ne, ok7 := b.push(exprjit.Binary(exprjit.OpF64Ne, lhs.node, rhs.node))
		if !ok3 || !ok4 || !ok5 || !ok6 || !ok7 {
			return memoryExprVal{}, false
		}
		idx, ok = b.push(exprjit.Ternary(exprjit.OpSelect, anyNull, oneNull, ne))
	} else {
		idx, ok = b.push(exprjit.Binary(exprjit.OpIsDistinctFrom, lhs.node, rhs.node))
	}
	idx, ok = b.negateIf(idx, ok, notDistinct)
	return memoryExprVal{node: idx, loI: 0, hiI: 1}, ok
}

func (b *memoryExprBuilder) lowerScalarCase(se *sqlast.ScalarExpr, hintFloat bool) (memoryExprVal, bool) {
	if len(se.Whens) == 0 {
		return memoryExprVal{}, false
	}
	wantFloat := hintFloat || b.memoryScalarIsFloatHint(se.Else)
	for i := range se.Whens {
		if b.memoryScalarIsFloatHint(se.Whens[i].Result) {
			wantFloat = true
			break
		}
	}
	var selVal memoryExprVal
	if se.Left != nil {
		var ok bool
		selVal, ok = b.lowerScalarVal(se.Left, false)
		if !ok {
			return memoryExprVal{}, false
		}
	}
	var acc memoryExprVal
	var ok bool
	if se.Else != nil {
		acc, ok = b.lowerScalarVal(se.Else, wantFloat)
		if !ok {
			return memoryExprVal{}, false
		}
	} else {
		ni, okN := b.nullNode(wantFloat)
		if !okN {
			return memoryExprVal{}, false
		}
		acc = memoryExprVal{node: ni, isFloat: wantFloat, isNull: true}
	}
	haveBound := !acc.isNull && !acc.isFloat
	loI, hiI := acc.loI, acc.hiI
	for i := len(se.Whens) - 1; i >= 0; i-- {
		arm := &se.Whens[i]
		var condNode int32
		if se.Left == nil {
			condNode, ok = b.lowerPred(arm.Predicate)
		} else {
			mv, okM := b.lowerScalarVal(arm.Match, selVal.isFloat)
			if !okM {
				return memoryExprVal{}, false
			}
			lv, rv, isF, okP := b.pairFloatPromote(selVal, mv)
			if !okP {
				return memoryExprVal{}, false
			}
			cmpOp := exprjit.OpEq
			if isF {
				cmpOp = exprjit.OpF64Eq
			}
			condNode, ok = b.push(exprjit.Binary(cmpOp, lv.node, rv.node))
		}
		if !ok {
			return memoryExprVal{}, false
		}
		tv, okT := b.lowerScalarVal(arm.Result, wantFloat || acc.isFloat)
		if !okT {
			return memoryExprVal{}, false
		}
		var isF, okP bool
		tv, acc, isF, okP = b.pairFloatPromote(tv, acc)
		if !okP {
			return memoryExprVal{}, false
		}
		selOp := exprjit.OpSelect
		if isF {
			selOp = exprjit.OpF64Select
		}
		ni, okN := b.push(exprjit.Ternary(selOp, condNode, tv.node, acc.node))
		if !okN {
			return memoryExprVal{}, false
		}
		if !isF && !tv.isNull {
			if !haveBound {
				loI, hiI, haveBound = tv.loI, tv.hiI, true
			} else {
				loI, hiI = min(loI, tv.loI), max(hiI, tv.hiI)
			}
		}
		acc = memoryExprVal{node: ni, isFloat: isF, isNull: tv.isNull && acc.isNull, loI: loI, hiI: hiI}
	}
	return acc, true
}

func coerceMemoryFloatText(s string) (float64, bool) {
	f, err := strconv.ParseFloat(s, 64)
	if err != nil || math.IsNaN(f) || math.IsInf(f, 0) {
		return 0, false
	}
	return f, true
}

func (b *memoryExprBuilder) resolveShiftWidth(se *sqlast.ScalarExpr) (uint8, bool) {
	if b.d == nil || b.d.schema == nil {
		return 0, false
	}
	schema := b.d.schema
	t, ok := resolveScalarIntSQLType(se, func(segments []sqlast.Segment) sqlast.SQLType {
		var buf [128]byte
		path := sqlast.PathExpr{Segments: segments}
		ptr := byteview.String(path.AppendPointer(buf[:0]))
		for i := range schema.Fields {
			if f := &schema.Fields[i]; f.Path == ptr {
				return columnSQLType(f.SQLType, f.ExactNumeric, jsonTypeFromStore(store.SchemaType(f.Types)))
			}
		}
		return sqlast.SQLTypeUnknown
	})
	if !ok {
		return 0, false
	}
	return intSQLTypeWidthBits(t)
}

func scalarBinaryOpBounds(sop sqlast.ScalarOp, aLo, aHi, bLo, bHi int64) (exprjit.Op, int64, int64, bool) {
	switch sop {
	case sqlast.ScalarAdd:
		lo, ok := addI64Exact(aLo, bLo)
		hi, ok2 := addI64Exact(aHi, bHi)
		return exprjit.OpAdd, lo, hi, ok && ok2
	case sqlast.ScalarSubtract:
		lo, ok := subI64Exact(aLo, bHi)
		hi, ok2 := subI64Exact(aHi, bLo)
		return exprjit.OpSub, lo, hi, ok && ok2
	case sqlast.ScalarMultiply:
		lo, hi, ok := mulIntervalExact(aLo, aHi, bLo, bHi)
		return exprjit.OpMul, lo, hi, ok
	case sqlast.ScalarBitAnd:
		switch {
		case aLo >= 0 && bLo >= 0:
			return exprjit.OpBitAnd, 0, min(aHi, bHi), true
		case aLo >= 0:
			return exprjit.OpBitAnd, 0, aHi, true
		case bLo >= 0:
			return exprjit.OpBitAnd, 0, bHi, true
		default:
			return exprjit.OpBitAnd, math.MinInt64, math.MaxInt64, true
		}
	case sqlast.ScalarBitOr:
		return exprjit.OpBitOr, math.MinInt64, math.MaxInt64, true
	case sqlast.ScalarBitXor:
		return exprjit.OpBitXor, math.MinInt64, math.MaxInt64, true
	default:
		return 0, 0, 0, false
	}
}
