package driver

import (
	"math"

	exprjit "github.com/thesyncim/vibeexpr"
)

func topKExprNodeHasNullOp(nodes []exprjit.Node) bool {
	for i := range nodes {
		switch nodes[i].Op {
		case exprjit.OpNullIf, exprjit.OpSelect, exprjit.OpF64Select, exprjit.OpCoalesce, exprjit.OpF64Coalesce:
			return true
		}
	}
	return false
}

func topKExprRowSupported(nodes []exprjit.Node, valIdx int) bool {
	if valIdx < 0 || valIdx >= len(nodes) || len(nodes) > exprjit.MaxOps {
		return false
	}
	for i := range nodes {
		switch nodes[i].Op {
		case exprjit.OpColRef, exprjit.OpF64ColRef, exprjit.OpConstI64, exprjit.OpF64Const,
			exprjit.OpParamI64, exprjit.OpParamF64, exprjit.OpI64ToF64,
			exprjit.OpAdd, exprjit.OpSub, exprjit.OpMul, exprjit.OpDivConst, exprjit.OpNeg,
			exprjit.OpF64Add, exprjit.OpF64Sub, exprjit.OpF64Mul, exprjit.OpF64Div, exprjit.OpF64Neg,
			exprjit.OpMin2, exprjit.OpMax2, exprjit.OpF64Min2, exprjit.OpF64Max2,
			exprjit.OpCoalesce, exprjit.OpF64Coalesce, exprjit.OpNullIf,
			exprjit.OpSelect, exprjit.OpF64Select,
			exprjit.OpEq, exprjit.OpNe, exprjit.OpLt, exprjit.OpLe, exprjit.OpGt, exprjit.OpGe,
			exprjit.OpF64Eq, exprjit.OpF64Ne, exprjit.OpF64Lt, exprjit.OpF64Le, exprjit.OpF64Gt, exprjit.OpF64Ge,
			exprjit.OpAnd, exprjit.OpOr, exprjit.OpNot,
			exprjit.OpIsNull, exprjit.OpIsNotNull, exprjit.OpF64IsNull, exprjit.OpF64IsNotNull,
			exprjit.OpIsDistinctFrom, exprjit.OpInBitset64, exprjit.OpBetween:
		default:
			return false
		}
	}
	return true
}

func evalTopKExprRow(nodes []exprjit.Node, valIdx, r int, in *exprjit.EvalInput, vals *[exprjit.MaxOps]int64, nulls *[exprjit.MaxOps]bool) (int64, bool) {
	w, bit := r>>6, uint64(1)<<uint(r&63)
	for i := range nodes {
		n := &nodes[i]
		switch n.Op {
		case exprjit.OpColRef:
			cNull := in.ColNulls[n.Col]
			if len(cNull) > w && (cNull[w]&bit) != 0 {
				vals[i], nulls[i] = 0, true
			} else {
				vals[i], nulls[i] = in.Cols[n.Col][r], false
			}
		case exprjit.OpF64ColRef:
			cNull := in.ColNulls[n.Col]
			if len(cNull) > w && (cNull[w]&bit) != 0 {
				vals[i], nulls[i] = 0, true
			} else {
				vals[i], nulls[i] = int64(math.Float64bits(in.F64Cols[n.Col][r])), false
			}
		case exprjit.OpConstI64, exprjit.OpF64Const:
			vals[i], nulls[i] = n.Imm, false
		case exprjit.OpParamI64:
			vals[i], nulls[i] = in.ParamsI64[n.Imm], false
		case exprjit.OpParamF64:
			vals[i], nulls[i] = int64(math.Float64bits(in.ParamsF64[n.Imm])), false
		case exprjit.OpI64ToF64:
			if nulls[n.A] {
				vals[i], nulls[i] = 0, true
			} else {
				vals[i], nulls[i] = int64(math.Float64bits(float64(vals[n.A]))), false
			}
		case exprjit.OpNeg:
			vals[i], nulls[i] = -vals[n.A], nulls[n.A]
		case exprjit.OpF64Neg:
			if nulls[n.A] {
				vals[i], nulls[i] = 0, true
			} else {
				vals[i], nulls[i] = int64(math.Float64bits(-math.Float64frombits(uint64(vals[n.A])))), false
			}
		case exprjit.OpDivConst:
			if nulls[n.A] || n.Imm == 0 {
				vals[i], nulls[i] = 0, true
			} else {
				vals[i], nulls[i] = vals[n.A]/n.Imm, false
			}
		case exprjit.OpNot, exprjit.OpIsNull, exprjit.OpIsNotNull, exprjit.OpF64IsNull, exprjit.OpF64IsNotNull,
			exprjit.OpCoalesce, exprjit.OpF64Coalesce, exprjit.OpNullIf,
			exprjit.OpSelect, exprjit.OpF64Select, exprjit.OpIsDistinctFrom,
			exprjit.OpInBitset64, exprjit.OpBetween, exprjit.OpAnd, exprjit.OpOr:
			evalTopKNullLogicOp(n, i, vals, nulls)
		default:
			evalTopKBinOp(n.Op, vals[n.A], nulls[n.A], vals[n.B], nulls[n.B], &vals[i], &nulls[i])
		}
	}
	return vals[valIdx], nulls[valIdx]
}

func evalTopKNullLogicOp(n *exprjit.Node, i int, vals *[exprjit.MaxOps]int64, nulls *[exprjit.MaxOps]bool) {
	switch n.Op {
	case exprjit.OpNot:
		if nulls[n.A] {
			vals[i], nulls[i] = 0, true
		} else {
			vals[i], nulls[i] = b2i(vals[n.A] == 0), false
		}
	case exprjit.OpIsNull, exprjit.OpF64IsNull:
		vals[i], nulls[i] = b2i(nulls[n.A]), false
	case exprjit.OpIsNotNull, exprjit.OpF64IsNotNull:
		vals[i], nulls[i] = b2i(!nulls[n.A]), false
	case exprjit.OpCoalesce, exprjit.OpF64Coalesce:
		if !nulls[n.A] {
			vals[i], nulls[i] = vals[n.A], false
		} else {
			vals[i], nulls[i] = vals[n.B], nulls[n.B]
		}
	case exprjit.OpNullIf:
		if nulls[n.A] || (!nulls[n.B] && vals[n.A] == vals[n.B]) {
			vals[i], nulls[i] = 0, true
		} else {
			vals[i], nulls[i] = vals[n.A], false
		}
	case exprjit.OpSelect, exprjit.OpF64Select:
		if !nulls[n.A] && vals[n.A] != 0 {
			vals[i], nulls[i] = vals[n.B], nulls[n.B]
		} else {
			vals[i], nulls[i] = vals[n.C], nulls[n.C]
		}
	case exprjit.OpIsDistinctFrom:
		vals[i], nulls[i] = b2i(nulls[n.A] != nulls[n.B] || (!nulls[n.A] && vals[n.A] != vals[n.B])), false
	case exprjit.OpInBitset64:
		if nulls[n.A] {
			vals[i], nulls[i] = 0, true
		} else {
			off := uint64(vals[n.A]) - uint64(n.Imm)
			vals[i], nulls[i] = b2i(off < 64 && (n.Mask&(uint64(1)<<off)) != 0), false
		}
	case exprjit.OpBetween:
		if nulls[n.A] || nulls[n.B] || nulls[n.C] {
			vals[i], nulls[i] = 0, true
		} else {
			vals[i], nulls[i] = b2i(vals[n.A] >= vals[n.B] && vals[n.A] <= vals[n.C]), false
		}
	case exprjit.OpAnd:
		if (!nulls[n.A] && vals[n.A] == 0) || (!nulls[n.B] && vals[n.B] == 0) {
			vals[i], nulls[i] = 0, false
		} else if nulls[n.A] || nulls[n.B] {
			vals[i], nulls[i] = 0, true
		} else {
			vals[i], nulls[i] = 1, false
		}
	case exprjit.OpOr:
		if (!nulls[n.A] && vals[n.A] != 0) || (!nulls[n.B] && vals[n.B] != 0) {
			vals[i], nulls[i] = 1, false
		} else if nulls[n.A] || nulls[n.B] {
			vals[i], nulls[i] = 0, true
		} else {
			vals[i], nulls[i] = 0, false
		}
	}
}

func evalTopKBinOp(op exprjit.Op, a int64, aNull bool, b int64, bNull bool, outV *int64, outN *bool) {
	if aNull || bNull {
		*outV, *outN = 0, true
		return
	}
	*outN = false
	switch op {
	case exprjit.OpAdd:
		*outV = a + b
	case exprjit.OpSub:
		*outV = a - b
	case exprjit.OpMul:
		*outV = a * b
	case exprjit.OpMin2:
		*outV = min(a, b)
	case exprjit.OpMax2:
		*outV = max(a, b)
	case exprjit.OpEq:
		*outV = b2i(a == b)
	case exprjit.OpNe:
		*outV = b2i(a != b)
	case exprjit.OpLt:
		*outV = b2i(a < b)
	case exprjit.OpLe:
		*outV = b2i(a <= b)
	case exprjit.OpGt:
		*outV = b2i(a > b)
	case exprjit.OpGe:
		*outV = b2i(a >= b)
	default:
		fa, fb := math.Float64frombits(uint64(a)), math.Float64frombits(uint64(b))
		switch op {
		case exprjit.OpF64Add:
			*outV = int64(math.Float64bits(fa + fb))
		case exprjit.OpF64Sub:
			*outV = int64(math.Float64bits(fa - fb))
		case exprjit.OpF64Mul:
			*outV = int64(math.Float64bits(fa * fb))
		case exprjit.OpF64Div:
			*outV = int64(math.Float64bits(fa / fb))
		case exprjit.OpF64Min2:
			*outV = int64(math.Float64bits(min(fa, fb)))
		case exprjit.OpF64Max2:
			*outV = int64(math.Float64bits(max(fa, fb)))
		case exprjit.OpF64Eq:
			*outV = b2i(fa == fb)
		case exprjit.OpF64Ne:
			*outV = b2i(fa != fb)
		case exprjit.OpF64Lt:
			*outV = b2i(fa < fb)
		case exprjit.OpF64Le:
			*outV = b2i(fa <= fb)
		case exprjit.OpF64Gt:
			*outV = b2i(fa > fb)
		case exprjit.OpF64Ge:
			*outV = b2i(fa >= fb)
		}
	}
}

func b2i(v bool) int64 {
	if v {
		return 1
	}
	return 0
}
