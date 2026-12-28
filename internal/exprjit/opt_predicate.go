package exprjit

import (
	"math"
	"math/bits"
)

func (o *optimizer) matchCmpConst(idx int32) (target int32, op Op, c int64, ok bool) {
	n := o.work[idx]
	switch n.Op {
	case OpEq, OpNe, OpLt, OpLe, OpGt, OpGe:
		if o.isConst[n.B] && o.nState[n.B] == nsNever {
			return n.A, n.Op, o.constVal[n.B], true
		}
		if o.isConst[n.A] && o.nState[n.A] == nsNever {
			return n.B, swapCmpOp(n.Op), o.constVal[n.A], true
		}
	}
	return -1, OpInvalid, 0, false
}

func (o *optimizer) matchInSet(idx int32) (target int32, base int64, mask uint64, ok bool) {
	if t, op, c, ok := o.matchCmpConst(idx); ok && op == OpEq {
		return t, c, 1, true
	}
	n := o.work[idx]
	if n.Op == OpInBitset64 && n.Mask != 0 {
		return n.A, n.Imm, n.Mask, true
	}
	return -1, 0, 0, false
}

func mergeInSets(b1 int64, m1 uint64, b2 int64, m2 uint64) (base int64, mask uint64, ok bool) {
	if b1 > math.MaxInt64-63 || b2 > math.MaxInt64-63 {
		return 0, 0, false
	}
	min1 := b1 + int64(bits.TrailingZeros64(m1))
	max1 := b1 + int64(63-bits.LeadingZeros64(m1))
	min2 := b2 + int64(bits.TrailingZeros64(m2))
	max2 := b2 + int64(63-bits.LeadingZeros64(m2))
	lo := min(min1, min2)
	hi := max(max1, max2)
	// Ensure span fits in 64 bits with zero signed overflow/wraparound.
	if uint64(hi-lo) >= 64 || lo > math.MaxInt64-63 {
		return 0, 0, false
	}
	shift1 := uint(b1 + int64(bits.TrailingZeros64(m1)) - lo)
	norm1 := (m1 >> uint(bits.TrailingZeros64(m1))) << shift1
	shift2 := uint(b2 + int64(bits.TrailingZeros64(m2)) - lo)
	norm2 := (m2 >> uint(bits.TrailingZeros64(m2))) << shift2
	return lo, norm1 | norm2, true
}

func (o *optimizer) foldCompare(n Node) int32 {
	ns := nsMaybe
	nsA, nsB := o.nState[n.A], o.nState[n.B]
	if nsA == nsNever && nsB == nsNever {
		ns = nsNever
	}
	cA, vA := o.isConst[n.A] && nsA == nsNever, o.constVal[n.A]
	cB, vB := o.isConst[n.B] && nsB == nsNever, o.constVal[n.B]
	if cA && cB {
		fv, _ := foldBinaryConst(n.Op, vA, vB)
		return o.emitBoolConst(fv)
	}
	rA, rB := o.ivs[n.A], o.ivs[n.B]
	known := -1
	switch n.Op {
	case OpEq:
		if rA.hi < rB.lo || rB.hi < rA.lo {
			known = 0
		} else if rA.lo == rA.hi && rB.lo == rB.hi && rA.lo == rB.lo {
			known = 1
		}
	case OpNe:
		if rA.hi < rB.lo || rB.hi < rA.lo {
			known = 1
		} else if rA.lo == rA.hi && rB.lo == rB.hi && rA.lo == rB.lo {
			known = 0
		}
	case OpLt:
		if rA.hi < rB.lo {
			known = 1
		} else if rA.lo >= rB.hi {
			known = 0
		}
	case OpLe:
		if rA.hi <= rB.lo {
			known = 1
		} else if rA.lo > rB.hi {
			known = 0
		}
	case OpGt:
		if rA.lo > rB.hi {
			known = 1
		} else if rA.hi <= rB.lo {
			known = 0
		}
	case OpGe:
		if rA.lo >= rB.hi {
			known = 1
		} else if rA.hi < rB.lo {
			known = 0
		}
	}
	if known >= 0 && ns == nsNever {
		return o.emitBoolConst(int64(known))
	}
	return o.keep(n, TypeBool, ns, ivRange{hi: 1}, known == 0)
}

func (o *optimizer) foldPredicate(n Node) int32 {
	ns, afn := nsMaybe, false
	switch n.Op {
	case OpBetween:
		if o.nState[n.A] == nsNever && o.nState[n.B] == nsNever && o.nState[n.C] == nsNever {
			ns = nsNever
		}
		if o.isConst[n.A] && o.isConst[n.B] && o.isConst[n.C] && ns == nsNever {
			v := o.constVal[n.A]
			if v >= o.constVal[n.B] && v <= o.constVal[n.C] {
				return o.emitBoolConst(1)
			}
			return o.emitBoolConst(0)
		}
		rA, rB, rC := o.ivs[n.A], o.ivs[n.B], o.ivs[n.C]
		if rA.hi < rB.lo || rA.lo > rC.hi || rB.lo > rC.hi {
			if ns == nsNever {
				return o.emitBoolConst(0)
			}
			afn = true
		} else if rA.lo >= rB.hi && rA.hi <= rC.lo && ns == nsNever {
			return o.emitBoolConst(1)
		}

	case OpInBitset64:
		ns = o.nState[n.A]
		if o.isConst[n.A] && ns == nsNever {
			d := uint64(o.constVal[n.A]) - uint64(n.Imm)
			if d < 64 && ((n.Mask>>d)&1) != 0 {
				return o.emitBoolConst(1)
			}
			return o.emitBoolConst(0)
		}
		t, f := inSetRange(o.ivs[n.A], n.Imm, n.Mask)
		if f {
			if ns == nsNever {
				return o.emitBoolConst(0)
			}
			afn = true
		} else if t && ns == nsNever {
			return o.emitBoolConst(1)
		}

	case OpNot:
		ns = o.nState[n.A]
		if o.isConst[n.A] && ns == nsNever {
			return o.emitBoolConst(o.constVal[n.A] ^ 1)
		}
		if o.work[n.A].Op == OpNot {
			return o.work[n.A].A
		}
		if inv, ok := invertCmpOp(o.work[n.A].Op); ok {
			n = Binary(inv, o.work[n.A].A, o.work[n.A].B)
		}

	case OpIsNull, OpIsNotNull:
		ns = nsNever
		if o.nState[n.A] == nsNever {
			if n.Op == OpIsNull {
				return o.emitBoolConst(0)
			}
			return o.emitBoolConst(1)
		}
	}
	return o.keep(n, TypeBool, ns, ivRange{hi: 1}, afn)
}

func (o *optimizer) foldAnd(n Node) int32 {
	nsA, nsB := o.nState[n.A], o.nState[n.B]
	cA, vA := o.isConst[n.A] && nsA == nsNever, o.constVal[n.A]
	cB, vB := o.isConst[n.B] && nsB == nsNever, o.constVal[n.B]
	if (cA && vA == 0) || (cB && vB == 0) {
		return o.emitBoolConst(0)
	}
	if cA && vA != 0 {
		return n.B
	}
	if cB && vB != 0 {
		return n.A
	}
	if n.A == n.B {
		return n.A
	}
	ns := nsMaybe
	if nsA == nsNever && nsB == nsNever {
		ns = nsNever
	}
	afn := o.alwaysFN[n.A] || o.alwaysFN[n.B]
	tA, opA, kA, okA := o.matchCmpConst(n.A)
	tB, opB, kB, okB := o.matchCmpConst(n.B)
	if okA && okB && tA == tB && o.workLen+5 < MaxOps {
		return o.intersect(n, tA, opA, kA, opB, kB)
	}
	return o.keep(n, TypeBool, ns, ivRange{hi: 1}, afn)
}

// Normalize strict inequalities without wrapping at the signed endpoints.
func lowerBound(op Op, k int64) (int64, bool, bool) { // (lo, isLower, impossible)
	switch op {
	case OpGe:
		return k, true, false
	case OpGt:
		if k == math.MaxInt64 {
			return 0, true, true
		}
		return k + 1, true, false
	}
	return 0, false, false
}

func upperBound(op Op, k int64) (int64, bool, bool) { // (hi, isUpper, impossible)
	switch op {
	case OpLe:
		return k, true, false
	case OpLt:
		if k == math.MinInt64 {
			return 0, true, true
		}
		return k - 1, true, false
	}
	return 0, false, false
}

func (o *optimizer) intersect(n Node, target int32, opA Op, kA int64, opB Op, kB int64) int32 {
	ns := o.nState[target]
	afn := o.alwaysFN[n.A] || o.alwaysFN[n.B]
	if opA == OpEq || opB == OpEq {
		eq := n.A
		if opA != OpEq {
			eq, opB, kA, kB = n.B, opA, kB, kA
		}
		if v, _ := foldBinaryConst(opB, kA, kB); v != 0 {
			return eq
		}
		return o.contradiction(n, ns)
	}
	loA, isLoA, impLoA := lowerBound(opA, kA)
	loB, isLoB, impLoB := lowerBound(opB, kB)
	hiA, isHiA, impHiA := upperBound(opA, kA)
	hiB, isHiB, impHiB := upperBound(opB, kB)
	if !(isLoA || isHiA) || !(isLoB || isHiB) {
		return o.keep(n, TypeBool, ns, ivRange{hi: 1}, afn)
	}
	if impLoA || impLoB || impHiA || impHiB {
		return o.contradiction(n, ns)
	}
	if isLoA && isLoB {
		if loA >= loB {
			return n.A
		}
		return n.B
	}
	if isHiA && isHiB {
		if hiA <= hiB {
			return n.A
		}
		return n.B
	}
	lo, hi := loA, hiB
	if isHiA {
		lo, hi = loB, hiA
	}
	if lo > hi {
		return o.contradiction(n, ns)
	}
	cLo := o.emitConst(lo)
	if lo == hi {
		return o.insertWork(Binary(OpEq, target, cLo), TypeBool, ns, ivRange{hi: 1}, false, 0, false)
	}
	cHi := o.emitConst(hi)
	return o.insertWork(Ternary(OpBetween, target, cLo, cHi), TypeBool, ns, ivRange{hi: 1}, false, 0, false)
}

func (o *optimizer) contradiction(n Node, ns nullState) int32 {
	if ns == nsNever {
		return o.emitBoolConst(0)
	}
	// A nullable contradiction is false or NULL. Only the filter can discard both.
	return o.keep(n, TypeBool, ns, ivRange{hi: 1}, true)
}

func (o *optimizer) foldOr(n Node) int32 {
	nsA, nsB := o.nState[n.A], o.nState[n.B]
	cA, vA := o.isConst[n.A] && nsA == nsNever, o.constVal[n.A]
	cB, vB := o.isConst[n.B] && nsB == nsNever, o.constVal[n.B]
	if (cA && vA != 0) || (cB && vB != 0) {
		return o.emitBoolConst(1)
	}
	if cA && vA == 0 {
		return n.B
	}
	if cB && vB == 0 {
		return n.A
	}
	if n.A == n.B {
		return n.A
	}
	// Collapse equality chains on one target into a single membership test.
	tA, bA, mA, okA := o.matchInSet(n.A)
	tB, bB, mB, okB := o.matchInSet(n.B)
	if okA && okB && tA == tB && o.workLen+4 < MaxOps {
		if base, mask, ok := mergeInSets(bA, mA, bB, mB); ok {
			t, f := inSetRange(o.ivs[tA], base, mask)

			if f && o.nState[tA] == nsNever {
				return o.emitBoolConst(0)
			}
			if t && o.nState[tA] == nsNever {
				return o.emitBoolConst(1)
			}
			return o.insertWork(InBitset64(tA, base, mask), TypeBool, o.nState[tA], ivRange{lo: 0, hi: 1}, false, 0, f)
		}
	}
	ns := nsMaybe
	if nsA == nsNever && nsB == nsNever {
		ns = nsNever
	}
	return o.keep(n, TypeBool, ns, ivRange{hi: 1}, o.alwaysFN[n.A] && o.alwaysFN[n.B])
}
