package driver

import (
	"slices"

	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson/x/byteview"
)

func isColNull(cb *vrs1ColBuf, row int) bool {
	return len(cb.nulls) != 0 && (cb.nulls[row>>3]&(1<<(uint(row)&7))) != 0
}

func matchColPreds(preds []vrs1BoundPred, cols []vrs1ColBuf, row int) bool {
	for i := range preds {
		if !evalColPred(&preds[i], &cols[i], row) {
			return false
		}
	}
	return true
}

func evalColPred(bp *vrs1BoundPred, cb *vrs1ColBuf, row int) bool {
	isNull := isColNull(cb, row)
	if bp.exprKind == sqlast.ExprIsNull {
		if bp.negated {
			return !isNull
		}
		return isNull
	}
	if isNull {
		return false
	}
	switch bp.kind {
	case durable.TypedColInt64, durable.TypedColTimestamp:
		v := cb.ints[row]
		switch bp.exprKind {
		case sqlast.ExprCompare:
			switch bp.op {
			case sqlast.OpEq:
				return v == bp.i1
			case sqlast.OpNe:
				return v != bp.i1
			case sqlast.OpLt:
				return v < bp.i1
			case sqlast.OpLe:
				return v <= bp.i1
			case sqlast.OpGt:
				return v > bp.i1
			case sqlast.OpGe:
				return v >= bp.i1
			}
		case sqlast.ExprBetween:
			in := v >= bp.i1 && v <= bp.i2
			if bp.negated {
				return !in
			}
			return in
		case sqlast.ExprIn:
			found := slices.Contains(bp.iList, v)
			if bp.negated {
				return !found
			}
			return found
		}
	case durable.TypedColFloat64:
		v := cb.floats[row]
		switch bp.exprKind {
		case sqlast.ExprCompare:
			switch bp.op {
			case sqlast.OpEq:
				return v == bp.f1
			case sqlast.OpNe:
				return v != bp.f1
			case sqlast.OpLt:
				return v < bp.f1
			case sqlast.OpLe:
				return v <= bp.f1
			case sqlast.OpGt:
				return v > bp.f1
			case sqlast.OpGe:
				return v >= bp.f1
			}
		case sqlast.ExprBetween:
			in := v >= bp.f1 && v <= bp.f2
			if bp.negated {
				return !in
			}
			return in
		case sqlast.ExprIn:
			found := slices.Contains(bp.fList, v)
			if bp.negated {
				return !found
			}
			return found
		}
	case durable.TypedColBool:
		v := cb.bools[row]
		switch bp.exprKind {
		case sqlast.ExprCompare:
			if bp.op == sqlast.OpEq {
				return v == bp.b1
			}
			return v != bp.b1
		case sqlast.ExprIn:
			found := slices.Contains(bp.bList, v)
			if bp.negated {
				return !found
			}
			return found
		}
	case durable.TypedColText:
		raw := byteview.String(cb.tSpans[row])
		switch bp.exprKind {
		case sqlast.ExprCompare:
			switch bp.op {
			case sqlast.OpEq:
				return raw == bp.s1
			case sqlast.OpNe:
				return raw != bp.s1
			case sqlast.OpLt:
				return raw < bp.s1
			case sqlast.OpLe:
				return raw <= bp.s1
			case sqlast.OpGt:
				return raw > bp.s1
			case sqlast.OpGe:
				return raw >= bp.s1
			}
		case sqlast.ExprBetween:
			in := raw >= bp.s1 && raw <= bp.s2
			if bp.negated {
				return !in
			}
			return in
		case sqlast.ExprIn:
			found := slices.Contains(bp.sList, raw)
			if bp.negated {
				return !found
			}
			return found
		}
	}
	return false
}

func bindStaticVRS1Pred(p vrs1Pred) (vrs1BoundPred, bool, bool) {
	return bindVRS1JoinPred(p, nil, nil)
}

func bindVRS1InList[T any](
	ops []sqlast.Operand,
	args []any,
	buf *[]T,
	extract func(sqlast.Operand, []any) (T, bool),
) (items []T, hasNull bool, ok bool) {
	var list []T
	start := 0
	if buf != nil {
		list = *buf
		start = len(list)
	}
	for _, op := range ops {
		if vrs1OperandIsNull(op, args) {
			hasNull = true
			continue
		}
		v, vok := extract(op, args)
		if !vok {
			return nil, false, false
		}
		list = append(list, v)
	}
	if buf != nil {
		*buf = list
	}
	return list[start:], hasNull, true
}

func bindVRS1JoinPred(p vrs1Pred, args []any, scratch *vrs1JoinRows) (vrs1BoundPred, bool, bool) {
	bp := vrs1BoundPred{
		col: p.col, kind: p.kind, exprKind: p.exprKind, op: p.op, negated: p.negated,
	}
	switch p.exprKind {
	case sqlast.ExprIsNull:
		return bp, true, false
	case sqlast.ExprCompare:
		if vrs1OperandIsNull(p.val1, args) {
			bp.alwaysNone = true
			return bp, true, true
		}
		var ok bool
		switch p.kind {
		case durable.TypedColInt64, durable.TypedColTimestamp:
			bp.i1, ok = extractVRS1Int64Operand(p.val1, args)
		case durable.TypedColFloat64:
			bp.f1, ok = extractVRS1Float64Operand(p.val1, args)
		case durable.TypedColBool:
			bp.b1, ok = extractVRS1BoolOperand(p.val1, args)
		case durable.TypedColText:
			bp.s1, ok = extractVRS1TextOperand(p.val1, args)
		}
		return bp, ok, false
	case sqlast.ExprBetween:
		if vrs1OperandIsNull(p.val1, args) || vrs1OperandIsNull(p.val2, args) {
			bp.alwaysNone = true
			return bp, true, true
		}
		var ok1, ok2 bool
		switch p.kind {
		case durable.TypedColInt64, durable.TypedColTimestamp:
			bp.i1, ok1 = extractVRS1Int64Operand(p.val1, args)
			bp.i2, ok2 = extractVRS1Int64Operand(p.val2, args)
		case durable.TypedColFloat64:
			bp.f1, ok1 = extractVRS1Float64Operand(p.val1, args)
			bp.f2, ok2 = extractVRS1Float64Operand(p.val2, args)
		case durable.TypedColText:
			bp.s1, ok1 = extractVRS1TextOperand(p.val1, args)
			bp.s2, ok2 = extractVRS1TextOperand(p.val2, args)
		}
		return bp, ok1 && ok2, false
	case sqlast.ExprIn:
		var hasNull, ok bool
		switch p.kind {
		case durable.TypedColInt64, durable.TypedColTimestamp:
			var dst *[]int64
			if scratch != nil {
				dst = &scratch.inI64
			}
			bp.iList, hasNull, ok = bindVRS1InList(p.list, args, dst, extractVRS1Int64Operand)
		case durable.TypedColFloat64:
			var dst *[]float64
			if scratch != nil {
				dst = &scratch.inF64
			}
			bp.fList, hasNull, ok = bindVRS1InList(p.list, args, dst, extractVRS1Float64Operand)
		case durable.TypedColBool:
			var dst *[]bool
			if scratch != nil {
				dst = &scratch.inBol
			}
			bp.bList, hasNull, ok = bindVRS1InList(p.list, args, dst, extractVRS1BoolOperand)
		case durable.TypedColText:
			var dst *[]string
			if scratch != nil {
				dst = &scratch.inStr
			}
			bp.sList, hasNull, ok = bindVRS1InList(p.list, args, dst, extractVRS1TextOperand)
		}
		if !ok {
			return bp, false, false
		}
		if p.negated && hasNull {
			bp.alwaysNone = true
			return bp, true, true
		}
		if !p.negated && len(bp.iList)+len(bp.fList)+len(bp.bList)+len(bp.sList) == 0 {
			bp.alwaysNone = true
			return bp, true, true
		}
		return bp, true, false
	}
	return bp, false, false
}

func vrs1PredHasParam(p vrs1Pred) bool {
	if p.val1.Kind == sqlast.OperandParam || p.val2.Kind == sqlast.OperandParam {
		return true
	}
	for _, op := range p.list {
		if op.Kind == sqlast.OperandParam {
			return true
		}
	}
	return false
}
