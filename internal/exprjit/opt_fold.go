package exprjit

import "math"

func (o *optimizer) fold(n Node, ranges []ColRange) int32 {
	switch n.Op {
	case OpConstI64:
		return o.emitConst(n.Imm)
	case OpColRef:
		ns, iv := nsMaybe, fullRange()
		if int(n.Col) < len(ranges) {
			cr := ranges[n.Col]
			if cr.Min <= cr.Max {
				iv = ivRange{lo: cr.Min, hi: cr.Max}
				if cr.Min == cr.Max && !cr.HasNulls {
					return o.emitConst(cr.Min)
				}
			}
			if !cr.HasNulls {
				ns = nsNever
			}
		}
		return o.keep(n, TypeInt64, ns, iv, false)
	case OpNeg, OpAbs, OpDivConst, OpModConst:
		return o.foldUnary(n)
	case OpAdd, OpSub, OpMul, OpBitAnd, OpBitOr, OpBitXor, OpShl, OpShr, OpMin2, OpMax2:
		return o.foldBinary(n)
	case OpEq, OpNe, OpLt, OpLe, OpGt, OpGe:
		return o.foldCompare(n)
	case OpBetween, OpInBitset64, OpNot, OpIsNull, OpIsNotNull:
		return o.foldPredicate(n)
	case OpAnd:
		return o.foldAnd(n)
	case OpOr:
		return o.foldOr(n)
	case OpSelect, OpCoalesce:
		return o.foldChoice(n)
	default:
		return -1
	}
}

func (o *optimizer) foldUnary(n Node) int32 {
	ns, iv := o.nState[n.A], fullRange()
	switch n.Op {
	case OpNeg:
		iv = negRange(o.ivs[n.A])
		if o.isConst[n.A] && ns == nsNever {
			return o.emitConst(-o.constVal[n.A])
		}
		if o.work[n.A].Op == OpNeg {
			return o.work[n.A].A
		}

	case OpAbs:
		aIV := o.ivs[n.A]
		if o.isConst[n.A] && ns == nsNever {
			v := o.constVal[n.A]
			if v < 0 {
				v = -v
			}
			return o.emitConst(v)
		}
		if aIV.lo >= 0 {
			return n.A
		}
		if aIV.hi <= 0 && aIV.lo > math.MinInt64 {
			iv = ivRange{lo: -aIV.hi, hi: -aIV.lo}
		} else if aIV.lo > math.MinInt64 {
			hi := aIV.hi
			if -aIV.lo > hi {
				hi = -aIV.lo
			}
			iv = ivRange{lo: 0, hi: hi}
		}

	case OpDivConst:
		if o.isConst[n.A] && ns == nsNever {
			if n.Imm == -1 {
				return o.emitConst(-o.constVal[n.A])
			}
			return o.emitConst(o.constVal[n.A] / n.Imm)
		}
		if n.Imm == 1 {
			return n.A
		}
		if n.Imm == -1 {
			n = Unary(OpNeg, n.A)
			iv = negRange(o.ivs[n.A])
		} else if o.ivs[n.A].lo >= 0 && n.Imm > 0 && o.workLen+4 < MaxOps {
			if sh, ok := isPow2I64(n.Imm); ok {
				shC := o.emitConst(sh)
				n = Binary(OpShr, n.A, shC)
				iv = ivRange{lo: o.ivs[n.A].lo >> uint(sh), hi: o.ivs[n.A].hi >> uint(sh)}
			}
		}

	case OpModConst:
		if o.isConst[n.A] && ns == nsNever {
			if n.Imm == -1 {
				return o.emitConst(0)
			}
			return o.emitConst(o.constVal[n.A] % n.Imm)
		}
		if (n.Imm == 1 || n.Imm == -1) && ns == nsNever {
			return o.emitConst(0)
		}
		if o.ivs[n.A].lo >= 0 && n.Imm > 0 && o.workLen+4 < MaxOps {
			if _, ok := isPow2I64(n.Imm); ok {
				mask := n.Imm - 1
				maskC := o.emitConst(mask)
				n = Binary(OpBitAnd, n.A, maskC)
				iv = ivRange{lo: 0, hi: min(o.ivs[n.A].hi, mask)}
			}
		}
	}
	return o.keep(n, TypeInt64, ns, iv, false)
}

func (o *optimizer) foldBinary(n Node) int32 {
	ns, iv := nsMaybe, fullRange()
	nsA, nsB := o.nState[n.A], o.nState[n.B]
	if nsA == nsNever && nsB == nsNever {
		ns = nsNever
	}
	cA, vA := o.isConst[n.A] && nsA == nsNever, o.constVal[n.A]
	cB, vB := o.isConst[n.B] && nsB == nsNever, o.constVal[n.B]
	if cA && cB {
		if fv, ok := foldBinaryConst(n.Op, vA, vB); ok {
			return o.emitConst(fv)
		}
	}
	// A rewrite must also preserve the null state of both operands.
	switch n.Op {
	case OpAdd:
		iv = addRange(o.ivs[n.A], o.ivs[n.B])
		if cB && vB == 0 {
			return n.A
		}
		if cA && vA == 0 {
			return n.B
		}
	case OpSub:
		iv = subRange(o.ivs[n.A], o.ivs[n.B])
		if cB && vB == 0 {
			return n.A
		}
		if n.A == n.B && nsA == nsNever {
			return o.emitConst(0)
		}
	case OpMul:
		iv = mulRange(o.ivs[n.A], o.ivs[n.B])
		if cB && vB == 1 {
			return n.A
		}
		if cA && vA == 1 {
			return n.B
		}
		if (cB && vB == 0 && nsA == nsNever) || (cA && vA == 0 && nsB == nsNever) {
			return o.emitConst(0)
		}
		if cB && vB == -1 {
			return o.insertWork(Unary(OpNeg, n.A), TypeInt64, nsA, negRange(o.ivs[n.A]), false, 0, false)
		}
		if cA && vA == -1 {
			return o.insertWork(Unary(OpNeg, n.B), TypeInt64, nsB, negRange(o.ivs[n.B]), false, 0, false)
		}
		// Exact two's complement strength reduction: x * 2^k -> x << k.
		if cB {
			if sh, ok := isPow2I64(vB); ok {
				shC := o.emitConst(sh)
				n = Binary(OpShl, n.A, shC)
				iv = fullRange()
			}
		} else if cA {
			if sh, ok := isPow2I64(vA); ok {
				shC := o.emitConst(sh)
				n = Binary(OpShl, n.B, shC)
				iv = fullRange()
			}
		}
	case OpBitAnd:
		if n.A == n.B {
			return n.A
		}
		if (cB && vB == 0 && nsA == nsNever) || (cA && vA == 0 && nsB == nsNever) {
			return o.emitConst(0)
		}
		if cB && vB == -1 {
			return n.A
		}
		if cA && vA == -1 {
			return n.B
		}
	case OpBitOr:
		if n.A == n.B {
			return n.A
		}
		if cB && vB == 0 {
			return n.A
		}
		if cA && vA == 0 {
			return n.B
		}
		if (cB && vB == -1 && nsA == nsNever) || (cA && vA == -1 && nsB == nsNever) {
			return o.emitConst(-1)
		}
	case OpBitXor:
		if n.A == n.B && nsA == nsNever {
			return o.emitConst(0)
		}
		if cB && vB == 0 {
			return n.A
		}
		if cA && vA == 0 {
			return n.B
		}
	case OpShl, OpShr:
		if cB && (uint64(vB)&63) == 0 {
			return n.A
		}
	case OpMin2:
		if n.A == n.B {
			return n.A
		}
		if o.ivs[n.A].hi <= o.ivs[n.B].lo && nsB == nsNever {
			return n.A
		}
		if o.ivs[n.B].hi <= o.ivs[n.A].lo && nsA == nsNever {
			return n.B
		}
		iv = ivRange{lo: min(o.ivs[n.A].lo, o.ivs[n.B].lo), hi: min(o.ivs[n.A].hi, o.ivs[n.B].hi)}
	case OpMax2:
		if n.A == n.B {
			return n.A
		}
		if o.ivs[n.A].lo >= o.ivs[n.B].hi && nsB == nsNever {
			return n.A
		}
		if o.ivs[n.B].lo >= o.ivs[n.A].hi && nsA == nsNever {
			return n.B
		}
		iv = ivRange{lo: max(o.ivs[n.A].lo, o.ivs[n.B].lo), hi: max(o.ivs[n.A].hi, o.ivs[n.B].hi)}
	}
	return o.keep(n, TypeInt64, ns, iv, false)
}

func (o *optimizer) foldChoice(n Node) int32 {
	var tp ValueType
	ns, iv := nsMaybe, fullRange()
	switch n.Op {
	case OpSelect:
		tp = o.workTypes[n.B]
		if o.isConst[n.A] && o.nState[n.A] == nsNever {
			if o.constVal[n.A] != 0 {
				return n.B
			}
			return n.C
		}
		if n.B == n.C {
			return n.B
		}
		if o.nState[n.B] == nsNever && o.nState[n.C] == nsNever {
			ns = nsNever
		}
		iv = ivRange{lo: min(o.ivs[n.B].lo, o.ivs[n.C].lo), hi: max(o.ivs[n.B].hi, o.ivs[n.C].hi)}

	case OpCoalesce:
		tp = o.workTypes[n.A]
		if o.nState[n.A] == nsNever {
			return n.A
		}
		if n.A == n.B {
			return n.A
		}
		if o.nState[n.B] == nsNever {
			ns = nsNever
		}
		iv = ivRange{lo: min(o.ivs[n.A].lo, o.ivs[n.B].lo), hi: max(o.ivs[n.A].hi, o.ivs[n.B].hi)}
	}
	return o.keep(n, tp, ns, iv, false)
}
