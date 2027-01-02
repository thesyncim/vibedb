package driver

import (
	"slices"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	exprjit "github.com/thesyncim/vibeexpr"
)

func (b *durableWhereBuilder) uuidColNodes(phys int) (hi, lo int32, ok bool) {
	sHi, ok1 := b.bindTypedCol(phys, dColUUIDHi)
	sLo, ok2 := b.bindTypedCol(phys, dColUUIDLo)
	if !ok1 || !ok2 {
		return -1, -1, false
	}
	hi, ok1 = b.push(exprjit.ColRef(sHi))
	lo, ok2 = b.push(exprjit.ColRef(sLo))
	return hi, lo, ok1 && ok2
}

func (b *durableWhereBuilder) bindUUIDParam(argIdx int) (hi, lo int32, ok bool) {
	for _, ub := range b.uuidBinds {
		if ub.argIdx == argIdx {
			hi, ok1 := b.push(exprjit.ParamI64(int(ub.slotHi)))
			lo, ok2 := b.push(exprjit.ParamI64(int(ub.slotLo)))
			return hi, lo, ok1 && ok2
		}
	}
	if b.nParam+2 > exprjit.MaxParams {
		return -1, -1, false
	}
	sHi := b.nParam
	sLo := b.nParam + 1
	b.nParam += 2
	b.uuidBinds = append(b.uuidBinds, durableUUIDBind{argIdx: argIdx, slotHi: sHi, slotLo: sLo})
	hi, ok1 := b.push(exprjit.ParamI64(int(sHi)))
	lo, ok2 := b.push(exprjit.ParamI64(int(sLo)))
	return hi, lo, ok1 && ok2
}

func (b *durableWhereBuilder) bindUUIDOperand(op *sqlast.Operand) (hi, lo int32, ok bool) {
	switch op.Kind {
	case sqlast.OperandString:
		h, l, okP := parseUUIDAnyBiased(op.Text)
		if !okP {
			return -1, -1, false
		}
		hi, ok1 := b.push(exprjit.ConstI64(h))
		lo, ok2 := b.push(exprjit.ConstI64(l))
		return hi, lo, ok1 && ok2
	case sqlast.OperandParam:
		argIdx, okP := resolveDirectParamIdx(b.s, op.Ordinal)
		if !okP {
			return -1, -1, false
		}
		return b.bindUUIDParam(argIdx)
	default:
		return -1, -1, false
	}
}

func (b *durableWhereBuilder) emitUUIDCmp(op sqlast.CmpOp, aHi, aLo, bHi, bLo int32) (int32, bool) {
	switch op {
	case sqlast.OpEq:
		hEq, ok1 := b.push(exprjit.Binary(exprjit.OpEq, aHi, bHi))
		lEq, ok2 := b.push(exprjit.Binary(exprjit.OpEq, aLo, bLo))
		if !ok1 || !ok2 {
			return -1, false
		}
		return b.push(exprjit.Binary(exprjit.OpAnd, hEq, lEq))
	case sqlast.OpNe:
		hNe, ok1 := b.push(exprjit.Binary(exprjit.OpNe, aHi, bHi))
		lNe, ok2 := b.push(exprjit.Binary(exprjit.OpNe, aLo, bLo))
		if !ok1 || !ok2 {
			return -1, false
		}
		return b.push(exprjit.Binary(exprjit.OpOr, hNe, lNe))
	case sqlast.OpLt, sqlast.OpLe, sqlast.OpGt, sqlast.OpGe:
		hiOp, loOp := exprjit.OpLt, exprjit.OpLt
		switch op {
		case sqlast.OpLe:
			hiOp, loOp = exprjit.OpLt, exprjit.OpLe
		case sqlast.OpGt:
			hiOp, loOp = exprjit.OpGt, exprjit.OpGt
		case sqlast.OpGe:
			hiOp, loOp = exprjit.OpGt, exprjit.OpGe
		}
		hStrict, ok1 := b.push(exprjit.Binary(hiOp, aHi, bHi))
		hEq, ok2 := b.push(exprjit.Binary(exprjit.OpEq, aHi, bHi))
		lCmp, ok3 := b.push(exprjit.Binary(loOp, aLo, bLo))
		if !ok1 || !ok2 || !ok3 {
			return -1, false
		}
		tie, ok4 := b.push(exprjit.Binary(exprjit.OpAnd, hEq, lCmp))
		if !ok4 {
			return -1, false
		}
		return b.push(exprjit.Binary(exprjit.OpOr, hStrict, tie))
	default:
		return -1, false
	}
}

func (b *durableWhereBuilder) lowerUUIDCompare(ex *sqlast.Expr, phys int) (int32, bool) {
	aHi, aLo, ok := b.uuidColNodes(phys)
	if !ok {
		return -1, false
	}
	var bHi, bLo int32
	if ex.RightPath != nil {
		rPhys, rKind, rOK := b.typedColPhys(ex.RightPath)
		if !rOK || rKind != typedUUID {
			return -1, false
		}
		if bHi, bLo, ok = b.uuidColNodes(rPhys); !ok {
			return -1, false
		}
	} else if bHi, bLo, ok = b.bindUUIDOperand(&ex.Value); !ok {
		return -1, false
	}
	idx, ok := b.emitUUIDCmp(ex.Op, aHi, aLo, bHi, bLo)
	return b.negateIf(idx, ok, ex.Negated)
}

func (b *durableWhereBuilder) lowerUUIDBetween(ex *sqlast.Expr, phys int) (int32, bool) {
	if len(ex.List) != 2 || ex.RightPath != nil {
		return -1, false
	}
	aHi, aLo, ok := b.uuidColNodes(phys)
	if !ok {
		return -1, false
	}
	loHi, loLo, ok1 := b.bindUUIDOperand(&ex.List[0])
	hiHi, hiLo, ok2 := b.bindUUIDOperand(&ex.List[1])
	if !ok1 || !ok2 {
		return -1, false
	}
	ge, ok1 := b.emitUUIDCmp(sqlast.OpGe, aHi, aLo, loHi, loLo)
	le, ok2 := b.emitUUIDCmp(sqlast.OpLe, aHi, aLo, hiHi, hiLo)
	if !ok1 || !ok2 {
		return -1, false
	}
	idx, ok := b.push(exprjit.Binary(exprjit.OpAnd, ge, le))
	return b.negateIf(idx, ok, ex.Negated)
}

func (b *durableWhereBuilder) lowerUUIDIn(phys int, list []sqlast.Operand, negated bool) (int32, bool) {
	if len(list) > 8 {
		// Keep exact (hi, lo) comparisons only; never risk hash-collision false positives.
		return -1, false
	}
	type uPair struct{ hi, lo int64 }
	pairs := make([]uPair, 0, len(list))
	for i := range list {
		if list[i].Kind != sqlast.OperandString {
			return -1, false
		}
		hi, lo, ok := parseUUIDAnyBiased(list[i].Text)
		if !ok {
			return -1, false
		}
		p := uPair{hi, lo}
		if !slices.Contains(pairs, p) {
			pairs = append(pairs, p)
		}
	}
	aHi, aLo, ok := b.uuidColNodes(phys)
	if !ok {
		return -1, false
	}
	acc := int32(-1)
	for _, p := range pairs {
		pHi, ok1 := b.push(exprjit.ConstI64(p.hi))
		pLo, ok2 := b.push(exprjit.ConstI64(p.lo))
		if !ok1 || !ok2 {
			return -1, false
		}
		eq, okE := b.emitUUIDCmp(sqlast.OpEq, aHi, aLo, pHi, pLo)
		if !okE {
			return -1, false
		}
		if acc < 0 {
			acc = eq
		} else if acc, ok = b.push(exprjit.Binary(exprjit.OpOr, acc, eq)); !ok {
			return -1, false
		}
	}
	return b.negateIf(acc, acc >= 0, negated)
}

func (b *durableWhereBuilder) lowerUUIDIsNull(phys int, negated bool) (int32, bool) {
	sHi, ok := b.bindTypedCol(phys, dColUUIDHi)
	if !ok {
		return -1, false
	}
	colNode, ok := b.push(exprjit.ColRef(sHi))
	if !ok {
		return -1, false
	}
	op := exprjit.OpIsNull
	if negated {
		op = exprjit.OpIsNotNull
	}
	return b.push(exprjit.Unary(op, colNode))
}

func (b *durableWhereBuilder) lowerUUIDScalarVal(se *sqlast.ScalarExpr) (hi, lo int32, ok bool) {
	if se == nil {
		return -1, -1, false
	}
	switch {
	case se.Kind == sqlast.ScalarPath:
		phys, k, okP := b.typedColPhys(se.Path)
		if !okP || k != typedUUID {
			return -1, -1, false
		}
		return b.uuidColNodes(phys)
	case se.Kind == sqlast.ScalarLiteral:
		return b.bindUUIDOperand(&se.Value)
	case se.Kind == sqlast.ScalarCast && se.Left != nil && se.Left.Kind == sqlast.ScalarLiteral &&
		se.Left.Value.Kind == sqlast.OperandString && se.Left.Value.Type == sqlast.SQLTypeUUID:
		return b.bindUUIDOperand(&se.Left.Value)
	default:
		return -1, -1, false
	}
}

func (b *durableWhereBuilder) lowerTemporalOrUUIDScalarCompare(ex *sqlast.Expr) (int32, bool) {
	left := ex.ScalarLeft
	right := ex.ScalarRight
	if left == nil && ex.Path != nil {
		left = &sqlast.ScalarExpr{Kind: sqlast.ScalarPath, Path: ex.Path}
	}
	if right == nil && ex.RightPath != nil {
		right = &sqlast.ScalarExpr{Kind: sqlast.ScalarPath, Path: ex.RightPath}
	} else if right == nil {
		right = &sqlast.ScalarExpr{Kind: sqlast.ScalarLiteral, Value: ex.Value}
	}
	if left == nil || right == nil {
		return -1, false
	}
	if tKind := inferTemporalKindFromScalar(b, left); tKind != typedNone {
		op, okOp := exprCompareOp(ex.Op)
		if !okOp {
			return -1, false
		}
		lhs, ok1 := b.lowerTemporalScalar(left, tKind)
		rhs, ok2 := b.lowerTemporalScalar(right, tKind)
		if !ok1 || !ok2 {
			return -1, false
		}
		idx, ok := b.push(exprjit.Binary(op, lhs, rhs))
		return b.negateIf(idx, ok, ex.Negated)
	}
	if tKind := inferTemporalKindFromScalar(b, right); tKind != typedNone {
		op, okOp := exprCompareOp(ex.Op)
		if !okOp {
			return -1, false
		}
		lhs, ok1 := b.lowerTemporalScalar(left, tKind)
		rhs, ok2 := b.lowerTemporalScalar(right, tKind)
		if !ok1 || !ok2 {
			return -1, false
		}
		idx, ok := b.push(exprjit.Binary(op, lhs, rhs))
		return b.negateIf(idx, ok, ex.Negated)
	}
	if left.Kind == sqlast.ScalarPath {
		if _, k, ok := b.typedColPhys(left.Path); ok && k == typedUUID {
			aHi, aLo, ok1 := b.lowerUUIDScalarVal(left)
			bHi, bLo, ok2 := b.lowerUUIDScalarVal(right)
			if !ok1 || !ok2 {
				return -1, false
			}
			idx, okC := b.emitUUIDCmp(ex.Op, aHi, aLo, bHi, bLo)
			return b.negateIf(idx, okC, ex.Negated)
		}
	}
	if right.Kind == sqlast.ScalarPath {
		if _, k, ok := b.typedColPhys(right.Path); ok && k == typedUUID {
			aHi, aLo, ok1 := b.lowerUUIDScalarVal(left)
			bHi, bLo, ok2 := b.lowerUUIDScalarVal(right)
			if !ok1 || !ok2 {
				return -1, false
			}
			idx, okC := b.emitUUIDCmp(ex.Op, aHi, aLo, bHi, bLo)
			return b.negateIf(idx, okC, ex.Negated)
		}
	}
	return -1, false
}

func coerceDurableUUIDArg(raw any) (hi, lo int64, ok bool) {
	switch x := raw.(type) {
	case string:
		return parseUUIDAnyBiased(x)
	case []byte:
		if len(x) == 16 {
			var u [16]byte
			copy(u[:], x)
			hi, lo = uuidBytesToBiased(&u)
			return hi, lo, true
		}
		return parseUUIDAnyBiased(string(x))
	case [16]byte:
		hi, lo = uuidBytesToBiased(&x)
		return hi, lo, true
	case *string:
		if x != nil {
			return parseUUIDAnyBiased(*x)
		}
	case *[]byte:
		if x != nil {
			return coerceDurableUUIDArg(*x)
		}
	}
	return 0, 0, false
}

func bindDurableUUIDParams(binds []durableUUIDBind, args []any, in *exprjit.EvalInput) bool {
	for _, ub := range binds {
		if ub.argIdx >= len(args) {
			return false
		}
		hi, lo, ok := coerceDurableUUIDArg(args[ub.argIdx])
		if !ok {
			return false
		}
		in.ParamsI64[ub.slotHi] = hi
		in.ParamsI64[ub.slotLo] = lo
	}
	return true
}
