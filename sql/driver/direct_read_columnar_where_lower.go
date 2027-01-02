package driver

import (
	"strconv"

	"github.com/thesyncim/vibecodec/columnbatch"
	sqlast "github.com/thesyncim/vibedb-ext/sql"
	exprjit "github.com/thesyncim/vibeexpr"
)

func (b *durableWhereBuilder) negateIf(idx int32, ok, neg bool) (int32, bool) {
	if !ok || !neg {
		return idx, ok
	}
	return b.push(exprjit.Unary(exprjit.OpNot, idx))
}

func (b *durableWhereBuilder) lower(ex *sqlast.Expr) (int32, bool) {
	if ex == nil || ex.Subquery != nil || ex.Agg != sqlast.AggNone {
		return -1, false
	}
	if ex.Kind == sqlast.ExprScalarCompare || (ex.Kind == sqlast.ExprCompare && (ex.ScalarLeft != nil || ex.ScalarRight != nil)) {
		return b.lowerScalarCompare(ex)
	}
	switch ex.Kind {
	case sqlast.ExprConstant:
		if ex.Value.Kind != sqlast.OperandBool {
			return -1, false
		}
		var v int64
		if ex.Value.Bool {
			v = 1
		}
		idx, ok := b.push(exprjit.ConstI64(v))
		return b.negateIf(idx, ok, ex.Negated)
	case sqlast.ExprScalarTruth:
		return b.lowerScalarTruth(ex)
	case sqlast.ExprScalarIsNull:
		return b.lowerScalarIsNull(ex)
	case sqlast.ExprIn:
		return b.lowerIn(ex)
	case sqlast.ExprArrayQuant:
		return b.lowerArrayQuantParam(ex)
	case sqlast.ExprCompare:
		return b.lowerCompare(ex)
	case sqlast.ExprLike:
		return b.lowerStrLike(ex)
	case sqlast.ExprBetween:
		return b.lowerBetween(ex)
	case sqlast.ExprIsNull:
		return b.lowerIsNull(ex)
	case sqlast.ExprAnd, sqlast.ExprOr:
		return b.lowerLogical(ex)
	case sqlast.ExprNot:
		if len(ex.Kids) != 1 {
			return -1, false
		}
		sub, ok := b.lower(ex.Kids[0])
		return b.negateIf(sub, ok, true)
	}
	return -1, false
}

func (b *durableWhereBuilder) lowerCompare(ex *sqlast.Expr) (int32, bool) {
	if phys, k, isTyped := b.typedColPhys(ex.Path); isTyped {
		if isTemporalTypedKind(k) {
			return b.lowerTemporalCompare(ex, phys, k)
		}
		if k == typedUUID {
			return b.lowerUUIDCompare(ex, phys)
		}
	}
	if phys, isBytes := b.bytesColPhys(ex.Path); isBytes {
		return b.lowerStrCompare(ex, phys)
	}
	lhs, _, colPhys, typ, ok := b.colNodeWithPhys(ex.Path)
	if !ok {
		return -1, false
	}
	if typ == columnbatch.TypeBool {
		return b.lowerBoolCompare(ex, lhs)
	}
	isF64 := typ == columnbatch.TypeFloat64
	isDec := typ == columnbatch.TypeDecimal
	op, okOp := exprCompareOp(ex.Op)
	if !okOp {
		return -1, false
	}
	if isF64 {
		op = exprjit.OpF64Eq + (op - exprjit.OpEq)
	}
	var rhs int32
	if ex.RightPath != nil {
		if isDec {
			return -1, false
		}
		var rTyp columnbatch.ColType
		if rhs, rTyp, ok = b.colNode(ex.RightPath); !ok || rTyp != typ {
			return -1, false
		}
	} else if isDec {
		if rhs, ok = b.bindDecimalOperand(&ex.Value, colPhys); !ok {
			return -1, false
		}
	} else if !isF64 && ex.Value.Kind == sqlast.OperandNumber {
		if _, err := strconv.ParseInt(ex.Value.Text, 10, 64); err != nil {
			return b.lowerInt64VsDecimalLit(lhs, op, ex.Value.Text, ex.Negated)
		} else if rhs, ok = b.operandNode(&ex.Value, false); !ok {
			return -1, false
		}
	} else if rhs, ok = b.operandNode(&ex.Value, isF64); !ok {
		return -1, false
	}
	idx, ok := b.push(exprjit.Binary(op, lhs, rhs))
	return b.negateIf(idx, ok, ex.Negated)
}

func (b *durableWhereBuilder) lowerBetween(ex *sqlast.Expr) (int32, bool) {
	if len(ex.List) != 2 || ex.RightPath != nil {
		return -1, false
	}
	if phys, k, isTyped := b.typedColPhys(ex.Path); isTyped {
		if isTemporalTypedKind(k) {
			return b.lowerTemporalBetween(ex, phys, k)
		}
		if k == typedUUID {
			return b.lowerUUIDBetween(ex, phys)
		}
	}
	lhs, _, colPhys, typ, ok := b.colNodeWithPhys(ex.Path)
	if !ok || typ == columnbatch.TypeBool {
		return -1, false
	}
	isF64 := typ == columnbatch.TypeFloat64
	var lo, hi int32
	var ok1, ok2 bool
	if typ == columnbatch.TypeDecimal {
		lo, ok1 = b.bindDecimalOperand(&ex.List[0], colPhys)
		hi, ok2 = b.bindDecimalOperand(&ex.List[1], colPhys)
	} else {
		lo, ok1 = b.operandNode(&ex.List[0], isF64)
		hi, ok2 = b.operandNode(&ex.List[1], isF64)
	}
	if !ok1 || !ok2 {
		return -1, false
	}
	op := exprjit.OpBetween
	if isF64 {
		op = exprjit.OpF64Between
	}
	idx, ok := b.push(exprjit.Ternary(op, lhs, lo, hi))
	return b.negateIf(idx, ok, ex.Negated)
}

func (b *durableWhereBuilder) lowerIsNull(ex *sqlast.Expr) (int32, bool) {
	if phys, k, isTyped := b.typedColPhys(ex.Path); isTyped {
		if isTemporalTypedKind(k) {
			return b.lowerTemporalIsNull(phys, ex.Negated)
		}
		if k == typedUUID {
			return b.lowerUUIDIsNull(phys, ex.Negated)
		}
	}
	if phys, isBytes := b.bytesColPhys(ex.Path); isBytes {
		return b.lowerStrIsNull(phys, ex.Negated)
	}
	lhs, typ, ok := b.colNode(ex.Path)
	if !ok {
		return -1, false
	}
	op := exprjit.OpIsNull
	if ex.Negated {
		op = exprjit.OpIsNotNull
	}
	if typ == columnbatch.TypeFloat64 {
		if ex.Negated {
			op = exprjit.OpF64IsNotNull
		} else {
			op = exprjit.OpF64IsNull
		}
	}
	return b.push(exprjit.Unary(op, lhs))
}

func (b *durableWhereBuilder) lowerLogical(ex *sqlast.Expr) (int32, bool) {
	if len(ex.Kids) == 0 {
		return -1, false
	}
	comb := exprjit.OpAnd
	if ex.Kind == sqlast.ExprOr {
		comb = exprjit.OpOr
	}
	acc := int32(-1)
	for _, kid := range ex.Kids {
		sub, ok := b.lower(kid)
		if !ok {
			return -1, false
		}
		if acc < 0 {
			acc = sub
		} else if acc, ok = b.push(exprjit.Binary(comb, acc, sub)); !ok {
			return -1, false
		}
	}
	return acc, true
}
