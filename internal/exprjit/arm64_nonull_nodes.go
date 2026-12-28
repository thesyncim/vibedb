package exprjit

import "math"

func (a *a64NoNull) loadVal(nodeIdx int, dst uint32) uint32 {
	pl := &a.pl
	if pl.isConst[nodeIdx] {
		a.loadImm64(dst, pl.constVal[nodeIdx])
		return dst
	}
	return a.loadLocation(pl.loc[nodeIdx], pl.valBase, dst)
}

func (a *a64NoNull) loadColRow(c uint32, rowOff uint32, dst uint32, inUnroll bool) {
	pl := &a.pl
	if inUnroll && pl.rowPtrReg[c] >= 0 {
		a.ldrOff(dst, uint32(pl.rowPtrReg[c]), rowOff*8)
		return
	}
	var base uint32
	if pl.colReg[c] >= 0 {
		base = uint32(pl.colReg[c])
	} else {
		a.ldrOff(a64TmpB, a64Args, offCols+c*8)
		base = a64TmpB
	}
	if rowOff == 0 {
		a.ldrIdx8(dst, base, a64Row)
	} else {
		a.addImm(a64TmpC, a64Row, rowOff)
		a.ldrIdx8(dst, base, a64TmpC)
	}
}

func (a *a64NoNull) emitNode(i int, rowOff uint32, inUnroll bool) {
	pl := &a.pl
	n := pl.p.Nodes[i]
	dst := a64TmpA
	if pl.loc[i] >= 0 {
		dst = pl.valBase + uint32(pl.loc[i])
	}
	switch n.Op {
	case OpColRef:
		a.loadColRow(uint32(n.Col), rowOff, dst, inUnroll)
	case OpNeg:
		ra := a.loadVal(int(n.A), a64TmpA)
		a.sub(dst, a64XZR, ra)
	case OpAbs:
		ra := a.loadVal(int(n.A), a64TmpA)
		a.cmpImm(ra, 0)
		a.cneg(dst, ra, a64CondLT)
	case OpAdd, OpSub, OpMul, OpBitAnd, OpBitOr, OpBitXor, OpShl, OpShr:
		a.emitBinary(n, dst)
	case OpEq, OpNe, OpLt, OpLe, OpGt, OpGe:
		a.cset(dst, a.compare(n))
	case OpBetween:
		a.emitBetween(n, i, dst)
	case OpNot:
		ra := a.loadVal(int(n.A), a64TmpA)
		a.movZ(a64TmpB, 1, 0)
		a.eor(dst, ra, a64TmpB)
	case OpAnd:
		ra := a.loadVal(int(n.A), a64TmpA)
		rb := a.loadVal(int(n.B), a64TmpB)
		a.and(dst, ra, rb)
	case OpOr:
		ra := a.loadVal(int(n.A), a64TmpA)
		rb := a.loadVal(int(n.B), a64TmpB)
		a.orr(dst, ra, rb)
	case OpSelect:
		rc := a.loadVal(int(n.A), a64TmpA)
		a.cmpImm(rc, 0)
		rb := a.loadVal(int(n.B), a64TmpA)
		rc2 := a.loadVal(int(n.C), a64TmpB)
		a.csel(dst, rb, rc2, a64CondNE)
	case OpCoalesce:
		// In NOT-NULL mode COALESCE(A, B) is strictly A.
		ra := a.loadVal(int(n.A), a64TmpA)
		if dst != ra {
			a.orr(dst, a64XZR, ra)
		}
	case OpIsNull:
		a.movZ(dst, 0, 0)
	case OpIsNotNull:
		a.movZ(dst, 1, 0)
	case OpMin2, OpMax2:
		ra := a.loadVal(int(n.A), a64TmpA)
		rb := a.loadVal(int(n.B), a64TmpB)
		a.cmp(ra, rb)
		if n.Op == OpMin2 {
			a.csel(dst, ra, rb, a64CondLE)
		} else {
			a.csel(dst, ra, rb, a64CondGE)
		}
	case OpDivConst, OpModConst:
		a.emitDivision(n, dst)
	case OpInBitset64:
		ra := a.loadVal(int(n.A), a64TmpA)
		a.subConst(a64TmpA, ra, n.Imm, a64TmpB)
		a.loadImm64(a64TmpB, int64(n.Mask))
		a.lsrv(a64TmpB, a64TmpB, a64TmpA)
		a.ubfx1(a64TmpB, a64TmpB, 0)
		a.cmpImm(a64TmpA, 64)
		a.csel(dst, a64TmpB, a64XZR, a64CondCC)
	case OpBitsetLookup, OpBitsetSlot:

		a.emitProbe(n, dst)
	case OpPrefixEq, OpPrefixLt:
		ra := a.loadVal(int(n.A), a64TmpA)
		rb := a.loadVal(int(n.B), a64TmpB)
		a.cmp(ra, rb)
		cond := a64CondEQ
		if n.Op == OpPrefixLt {
			cond = a64CondCC
		}
		a.cset(dst, cond)
	case OpHashMix64:
		ra := a.loadVal(int(n.A), a64TmpA)
		a.emitSplitMix64Regs(dst, ra, a64TmpB, a64TmpC, pl.mixC1Reg, pl.mixC2Reg)
	case OpIsDistinctFrom:
		ra := a.loadVal(int(n.A), a64TmpA)
		rb := a.loadVal(int(n.B), a64TmpB)
		a.cmp(ra, rb)
		a.cset(dst, a64CondNE)

	default:
		return
	}
	a.spill(pl.loc[i], dst)
}

func (a *a64NoNull) emitBinary(n Node, dst uint32) {
	pl := &a.pl
	switch n.Op {
	case OpAdd:
		if pl.isConst[n.B] {
			ra := a.loadVal(int(n.A), a64TmpA)
			a.addConst(dst, ra, pl.constVal[n.B], a64TmpB)
		} else if pl.isConst[n.A] {
			rb := a.loadVal(int(n.B), a64TmpB)
			a.addConst(dst, rb, pl.constVal[n.A], a64TmpA)
		} else {
			ra := a.loadVal(int(n.A), a64TmpA)
			rb := a.loadVal(int(n.B), a64TmpB)
			a.add(dst, ra, rb)
		}
	case OpSub:
		if pl.isConst[n.B] {
			ra := a.loadVal(int(n.A), a64TmpA)
			a.subConst(dst, ra, pl.constVal[n.B], a64TmpB)
		} else {
			ra := a.loadVal(int(n.A), a64TmpA)
			rb := a.loadVal(int(n.B), a64TmpB)
			a.sub(dst, ra, rb)
		}
	case OpMul:
		if pl.isConst[n.B] {
			ra := a.loadVal(int(n.A), a64TmpA)
			a.mulConst(dst, ra, pl.constVal[n.B], a64TmpB)
		} else if pl.isConst[n.A] {
			rb := a.loadVal(int(n.B), a64TmpB)
			a.mulConst(dst, rb, pl.constVal[n.A], a64TmpA)
		} else {
			ra := a.loadVal(int(n.A), a64TmpA)
			rb := a.loadVal(int(n.B), a64TmpB)
			a.mul(dst, ra, rb)
		}
	case OpBitAnd, OpBitOr, OpBitXor, OpShl, OpShr:
		ra := a.loadVal(int(n.A), a64TmpA)
		rb := a.loadVal(int(n.B), a64TmpB)
		switch n.Op {
		case OpBitAnd:
			a.and(dst, ra, rb)
		case OpBitOr:
			a.orr(dst, ra, rb)
		case OpBitXor:
			a.eor(dst, ra, rb)
		case OpShl:
			a.lslv(dst, ra, rb)
		case OpShr:
			a.asrv(dst, ra, rb)
		}

	}
}

func (a *a64NoNull) compare(n Node) uint32 {
	pl := &a.pl
	condOp := n.Op
	if pl.isConst[n.B] {
		ra := a.loadVal(int(n.A), a64TmpA)
		a.cmpConst(ra, pl.constVal[n.B], a64TmpB)
	} else if pl.isConst[n.A] {
		rb := a.loadVal(int(n.B), a64TmpA)
		a.cmpConst(rb, pl.constVal[n.A], a64TmpB)
		condOp = swapCmpOp(condOp)
	} else {
		ra := a.loadVal(int(n.A), a64TmpA)
		rb := a.loadVal(int(n.B), a64TmpB)
		a.cmp(ra, rb)
	}
	return a.condForCmp(condOp)
}

func (a *a64NoNull) compareSpan(n Node, lo, hi int64) {
	// Strength-reduce x BETWEEN lo AND hi to unsigned (x-lo) <= (hi-lo)
	// for ANY constant lo <= hi (exact in two's complement even across 0).
	if lo == 0 {
		ra := a.loadVal(int(n.A), a64TmpA)
		a.cmpConst(ra, hi, a64TmpB)
		return
	}
	span := uint64(hi) - uint64(lo)
	ra := a.loadVal(int(n.A), a64TmpA)
	a.subConst(a64TmpA, ra, lo, a64TmpB)
	if span <= 0xFFF {
		a.cmpImm(a64TmpA, uint32(span))
	} else {
		a.loadImm64(a64TmpB, int64(span))
		a.cmp(a64TmpA, a64TmpB)
	}
}

func (a *a64NoNull) emitBetween(n Node, i int, dst uint32) {
	pl := &a.pl
	if pl.isConst[n.B] && pl.isConst[n.C] {
		lo, hi := pl.constVal[n.B], pl.constVal[n.C]
		if lo <= hi {
			a.compareSpan(n, lo, hi)
			a.cset(dst, a64CondLS)
		} else {
			a.movZ(dst, 0, 0)
		}
		return
	}
	ra := a.loadVal(int(n.A), a64TmpA)
	rb := a.loadVal(int(n.B), a64TmpB)
	a.cmp(ra, rb)
	a.cset(dst, a64CondGE)
	a.spill(pl.loc[i], dst)
	ra2 := a.loadVal(int(n.A), a64TmpA)
	rc := a.loadVal(int(n.C), a64TmpB)
	a.cmp(ra2, rc)
	a.cset(a64TmpA, a64CondLE)
	prevGE := dst
	if pl.loc[i] < 0 {
		prevGE = a.loadVal(i, a64TmpB)
	}
	a.and(dst, prevGE, a64TmpA)
}

func (a *a64NoNull) emitDivision(n Node, dst uint32) {
	pl := &a.pl
	isMod := n.Op == OpModConst
	ra := a.loadVal(int(n.A), a64TmpC)
	if pl.divMagicReg >= 0 && n.Imm != 1 && n.Imm != -1 && n.Imm != math.MinInt64 {
		md := ComputeMagicDiv64(n.Imm)
		if md.Magic == pl.divMagicVal {
			src := ra
			if isMod {
				if ra != a64TmpC {
					a.orr(a64TmpC, a64XZR, ra)
				}
				src = a64TmpC
			}
			a.smulh(a64TmpA, src, uint32(pl.divMagicReg))
			if md.AddSub == 1 {
				a.add(a64TmpA, a64TmpA, src)
			}
			if md.Shift > 0 {
				a.asrImm(a64TmpA, a64TmpA, uint32(md.Shift))
			}
			a.lsrImm(a64TmpB, a64TmpA, 63)
			a.add(a64TmpA, a64TmpA, a64TmpB)
			if md.Negate {
				a.sub(a64TmpA, a64XZR, a64TmpA)
			}
			if isMod {
				a.loadImm64(a64TmpB, n.Imm)
				a.mul(a64TmpA, a64TmpA, a64TmpB)
				a.sub(dst, src, a64TmpA)
			} else if dst != a64TmpA {
				a.orr(dst, a64XZR, a64TmpA)
			}
			return
		}
	}
	a.emitMagicDivMod(dst, ra, n.Imm, isMod)
}

func (a *a64NoNull) emitProbe(n Node, dst uint32) {
	ptrOff, bitsOff := uint32(offBitsetPtr), uint32(offBitsetBits)
	if n.Op == OpBitsetSlot {
		slot := int(n.Imm)
		if slot < 0 || slot >= MaxBitsets {
			a.setErr(ErrInvalidIR)
			return
		}
		ptrOff = uint32(offBitsetSlotsPtr + slot*8)
		bitsOff = uint32(offBitsetSlotsBits + slot*8)
	}
	ra := a.loadVal(int(n.A), a64TmpA)
	if ra != a64TmpA {
		a.orr(a64TmpA, a64XZR, ra)
	}
	a.ldrOff(a64TmpB, a64Args, bitsOff)
	a.cmp(a64TmpA, a64TmpB)
	oob := a.pos()
	a.bCond(a64CondHS, 0)
	a.ldrOff(a64TmpB, a64Args, ptrOff)
	a.lsrImm(a64TmpC, a64TmpA, 6)
	a.ldrIdx8(a64TmpB, a64TmpB, a64TmpC)
	a.lsrv(a64TmpB, a64TmpB, a64TmpA)
	a.ubfx1(dst, a64TmpB, 0)
	doneProbe := a.pos()
	a.b(0)
	a.patchBCond(oob, a64CondHS, a.pos())
	a.movZ(dst, 0, 0)
	a.patchB(doneProbe, a.pos())
}
