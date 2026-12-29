package driver

import (
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store/durable"
)

func (cb *vrs1ColBuf) isNull(row int) bool {
	return len(cb.nulls) != 0 && (cb.nulls[row>>3]&(1<<(uint(row)&7))) != 0
}

func matchColPreds(preds []vrs1BoundPred, cols []vrs1ColBuf, row int) bool {
	for i := range preds {
		if !preds[i].evalColPred(&cols[i], row) {
			return false
		}
	}
	return true
}

func (bp *vrs1BoundPred) evalColPred(cb *vrs1ColBuf, row int) bool {
	isNull := cb.isNull(row)
	if bp.exprKind == sqlast.ExprIsNull {
		if bp.negated {
			return !isNull
		}
		return isNull
	}
	if isNull {
		return false
	}
	return bp.evalColValue(cb, row, false)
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
