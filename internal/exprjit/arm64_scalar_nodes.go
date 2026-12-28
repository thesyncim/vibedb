package exprjit

func (a *a64Scalar) emitNode(i int, n Node) error {
	dst := a64TmpA
	if a.loc[i] >= 0 {
		dst = a64ValBase + uint32(a.loc[i])
	}

	switch n.Op {
	case OpColRef:
		a.emitColumn(i, n, dst)
	case OpConstI64:
		a.loadImm64(dst, n.Imm)
		a.spill(a.loc[i], dst)

	case OpNeg, OpAbs, OpNot, OpDivConst, OpModConst, OpInBitset64, OpHashMix64:
		a.emitUnary(i, n, dst)
	case OpAdd, OpSub, OpMul, OpBitAnd, OpBitOr, OpBitXor, OpShl, OpShr,
		OpEq, OpNe, OpLt, OpLe, OpGt, OpGe, OpMin2, OpMax2, OpPrefixEq, OpPrefixLt:
		a.emitBinary(i, n, dst)
	case OpBetween:
		a.emitBetween(i, n, dst)
	case OpAnd:
		a.emitAnd(i, n, dst)
	case OpOr:
		a.emitOr(i, n, dst)
	case OpSelect, OpCoalesce, OpIsNull, OpIsNotNull, OpNullIf, OpIsDistinctFrom:
		a.emitNullOp(i, n, dst)
	case OpBitsetLookup, OpBitsetSlot:
		return a.emitProbe(i, n, dst)
	}
	return nil
}

func (a *a64Scalar) emitColumn(i int, n Node, dst uint32) {
	c := uint32(n.Col)
	a.ldrOff(a64TmpB, a64Args, offCols+c*8)
	a.ldrIdx8(dst, a64TmpB, a64Row)
	a.spill(a.loc[i], dst)
	// Test optional column null bitmap word (bit c of ColHasNull == 1).
	a.ldrOff(a64TmpB, a64Args, offColNulls+c*8)
	skipNull := a.pos()
	a.cbz(a64TmpB, 0)
	a.lsrImm(a64TmpC, a64Row, 6)
	a.ldrIdx8(a64TmpB, a64TmpB, a64TmpC)
	a.lsrv(a64TmpB, a64TmpB, a64Row)
	a.movZ(a64TmpC, 1, 0)
	a.and(a64TmpB, a64TmpB, a64TmpC)
	a.setNull(i, a64TmpB)
	a.patchCBZ(skipNull, a64TmpB, a.pos())
}

func (a *a64Scalar) emitUnary(i int, n Node, dst uint32) {
	switch n.Op {
	case OpNeg:
		ra := a.loadVal(int(n.A), a64TmpA)
		a.sub(dst, a64XZR, ra)
	case OpAbs:
		ra := a.loadVal(int(n.A), a64TmpA)
		a.cmpImm(ra, 0)
		a.cneg(dst, ra, a64CondLT)
	case OpNot:
		ra := a.loadVal(int(n.A), a64TmpA)
		a.movZ(a64TmpB, 1, 0)
		a.eor(dst, ra, a64TmpB)
	case OpDivConst, OpModConst:
		ra := a.loadVal(int(n.A), a64TmpC)
		a.emitMagicDivMod(dst, ra, n.Imm, n.Op == OpModConst)
	case OpInBitset64:
		ra := a.loadVal(int(n.A), a64TmpA)
		a.loadImm64(a64TmpB, n.Imm)
		a.sub(a64TmpA, ra, a64TmpB)
		a.loadImm64(a64TmpB, int64(n.Mask))
		a.lsrv(a64TmpB, a64TmpB, a64TmpA)
		a.movZ(a64TmpC, 1, 0)
		a.and(a64TmpB, a64TmpB, a64TmpC)
		a.cmpImm(a64TmpA, 64)
		a.csel(dst, a64TmpB, a64XZR, a64CondCC)
	case OpHashMix64:
		ra := a.loadVal(int(n.A), a64TmpA)
		a.emitSplitMix64Regs(dst, ra, a64TmpB, a64TmpC, -1, -1)
	}
	a.spill(a.loc[i], dst)
	a.getNull(a64TmpA, int(n.A))
	a.setNull(i, a64TmpA)
}

func (a *a64Scalar) emitBinary(i int, n Node, dst uint32) {
	ra := a.loadVal(int(n.A), a64TmpA)
	rb := a.loadVal(int(n.B), a64TmpB)
	switch n.Op {
	case OpAdd:
		a.add(dst, ra, rb)
	case OpSub:
		a.sub(dst, ra, rb)
	case OpMul:
		a.mul(dst, ra, rb)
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
	case OpEq, OpNe, OpLt, OpLe, OpGt, OpGe:
		a.cmp(ra, rb)
		a.cset(dst, a.condForCmp(n.Op))
	case OpMin2, OpMax2:
		a.cmp(ra, rb)
		if n.Op == OpMin2 {
			a.csel(dst, ra, rb, a64CondLE)
		} else {
			a.csel(dst, ra, rb, a64CondGE)
		}
	case OpPrefixEq, OpPrefixLt:
		a.cmp(ra, rb)
		cond := a64CondEQ
		if n.Op == OpPrefixLt {
			cond = a64CondCC // unsigned <
		}
		a.cset(dst, cond)
	}
	a.spill(a.loc[i], dst)
	a.getNull(a64TmpA, int(n.A))
	a.getNull(a64TmpB, int(n.B))
	a.orr(a64TmpA, a64TmpA, a64TmpB)
	a.setNull(i, a64TmpA)
}

func (a *a64Scalar) emitBetween(i int, n Node, dst uint32) {
	ra := a.loadVal(int(n.A), a64TmpA)
	rb := a.loadVal(int(n.B), a64TmpB)
	a.cmp(ra, rb)
	a.cset(dst, a64CondGE)
	a.spill(a.loc[i], dst) // preserve GE bit across reload if spilled
	ra2 := a.loadVal(int(n.A), a64TmpA)
	rc := a.loadVal(int(n.C), a64TmpB)
	a.cmp(ra2, rc)
	a.cset(a64TmpA, a64CondLE)
	prevGE := dst
	if a.loc[i] < 0 {
		prevGE = a.loadVal(i, a64TmpB)
	}
	a.and(dst, prevGE, a64TmpA)
	a.spill(a.loc[i], dst)
	a.getNull(a64TmpA, int(n.A))
	a.getNull(a64TmpB, int(n.B))
	a.orr(a64TmpA, a64TmpA, a64TmpB)
	a.getNull(a64TmpB, int(n.C))
	a.orr(a64TmpA, a64TmpA, a64TmpB)
	a.setNull(i, a64TmpA)
}

func (a *a64Scalar) emitAnd(i int, n Node, dst uint32) {
	ra := a.loadVal(int(n.A), a64TmpA)
	rb := a.loadVal(int(n.B), a64TmpB)
	a.and(dst, ra, rb)
	a.spill(a.loc[i], dst)
	// 3VL: outVal = (a & b) & !(aN|bN); outNull = (aN|bN) & !(aF|bF)
	a.getNull(a64TmpA, int(n.A))
	a.getNull(a64TmpB, int(n.B))
	a.orr(a64TmpC, a64TmpA, a64TmpB) // anyNull
	if a.loc[i] < 0 {
		// Spill loads clobber tmpC. Preserve anyNull in tmpB.
		a.orr(a64TmpB, a64XZR, a64TmpC)
		cur := a.loadVal(i, a64TmpA)
		a.bic(cur, cur, a64TmpB)
		a.spill(a.loc[i], cur)
		a.getNull(a64TmpA, int(n.A))
		a.getNull(a64TmpB, int(n.B))
	} else {
		a.bic(dst, dst, a64TmpC)
	}
	// Compute aF into tmpA: (aV | aN) == 0
	ra2 := a.loadVal(int(n.A), a64TmpC)
	a.orr(a64TmpA, a64TmpA, ra2)
	a.cmpImm(a64TmpA, 0)
	a.cset(a64TmpA, a64CondEQ)
	// Compute bF into tmpB: (bV | bN) == 0
	rb2 := a.loadVal(int(n.B), a64TmpC)
	a.orr(a64TmpB, a64TmpB, rb2)
	a.cmpImm(a64TmpB, 0)
	a.cset(a64TmpB, a64CondEQ)
	a.orr(a64TmpA, a64TmpA, a64TmpB) // anyFalse
	a.getNull(a64TmpB, int(n.A))
	a.getNull(a64TmpC, int(n.B))
	a.orr(a64TmpB, a64TmpB, a64TmpC) // anyNull
	a.bic(a64TmpA, a64TmpB, a64TmpA)
	a.setNull(i, a64TmpA)
}

func (a *a64Scalar) emitOr(i int, n Node, dst uint32) {
	// aT = (!aN)&aV, bT = (!bN)&bV
	// outVal = aT | bT
	// outNull = (aN|bN) & !outVal
	ra := a.loadVal(int(n.A), a64TmpA)
	a.getNull(a64TmpB, int(n.A))
	a.bic(a64TmpA, ra, a64TmpB) // aT
	rb := a.loadVal(int(n.B), a64TmpB)
	a.getNull(a64TmpC, int(n.B))
	a.bic(a64TmpB, rb, a64TmpC) // bT
	a.orr(dst, a64TmpA, a64TmpB)
	a.spill(a.loc[i], dst)
	a.getNull(a64TmpA, int(n.A))
	a.getNull(a64TmpB, int(n.B))
	a.orr(a64TmpA, a64TmpA, a64TmpB) // anyNull
	a.bic(a64TmpA, a64TmpA, a.loadVal(i, a64TmpC))
	a.setNull(i, a64TmpA)
}

func (a *a64Scalar) emitNullOp(i int, n Node, dst uint32) {
	switch n.Op {
	case OpSelect:
		// condTrue = (!condNull) & condVal
		rc := a.loadVal(int(n.A), a64TmpA)
		a.getNull(a64TmpB, int(n.A))
		a.bic(a64TmpA, rc, a64TmpB)
		a.cmpImm(a64TmpA, 0)
		rb := a.loadVal(int(n.B), a64TmpA)
		rc2 := a.loadVal(int(n.C), a64TmpB)
		a.csel(dst, rb, rc2, a64CondNE)
		a.spill(a.loc[i], dst)
		// Spilling preserves the condition flags used to select the null bit.
		a.getNull(a64TmpA, int(n.B))
		a.getNull(a64TmpB, int(n.C))
		a.csel(a64TmpA, a64TmpA, a64TmpB, a64CondNE)
		a.setNull(i, a64TmpA)

	case OpCoalesce:
		a.getNull(a64TmpC, int(n.A))
		a.cmpImm(a64TmpC, 0)
		ra := a.loadVal(int(n.A), a64TmpA)
		rb := a.loadVal(int(n.B), a64TmpB)
		a.csel(dst, ra, rb, a64CondEQ)
		a.spill(a.loc[i], dst)
		a.getNull(a64TmpA, int(n.A))
		a.getNull(a64TmpB, int(n.B))
		a.csel(a64TmpA, a64TmpA, a64TmpB, a64CondEQ)
		a.setNull(i, a64TmpA)

	case OpIsNull:
		a.getNull(dst, int(n.A))
		a.spill(a.loc[i], dst)

	case OpIsNotNull:
		a.getNull(dst, int(n.A))
		a.movZ(a64TmpB, 1, 0)
		a.eor(dst, dst, a64TmpB)
		a.spill(a.loc[i], dst)

	case OpNullIf:
		a.getNull(a64TmpA, int(n.A))
		a.getNull(a64TmpB, int(n.B))
		a.orr(a64TmpC, a64TmpA, a64TmpB)
		ra := a.loadVal(int(n.A), a64TmpA)
		rb := a.loadVal(int(n.B), a64TmpB)
		a.cmp(ra, rb)
		a.cset(a64TmpB, a64CondEQ)
		a.bic(a64TmpB, a64TmpB, a64TmpC)
		a.cmp(a64TmpB, a64XZR)
		a.csel(dst, a64XZR, ra, a64CondNE)
		a.spill(a.loc[i], dst)
		a.getNull(a64TmpA, int(n.A))
		a.orr(a64TmpA, a64TmpA, a64TmpB)
		a.setNull(i, a64TmpA)
	case OpIsDistinctFrom:
		a.getNull(a64TmpA, int(n.A))
		a.getNull(a64TmpB, int(n.B))
		a.cmp(a64TmpA, a64TmpB)
		diffN := a.pos()
		a.bCond(a64CondNE, 0)
		bothN := a.pos()
		a.cbnz(a64TmpA, 0)
		ra := a.loadVal(int(n.A), a64TmpA)
		rb := a.loadVal(int(n.B), a64TmpB)
		a.cmp(ra, rb)
		a.cset(dst, a64CondNE)
		doneDF1 := a.pos()
		a.b(0)
		a.patchCBNZ(bothN, a64TmpA, a.pos())
		a.movZ(dst, 0, 0)
		doneDF2 := a.pos()
		a.b(0)
		a.patchBCond(diffN, a64CondNE, a.pos())
		a.movZ(dst, 1, 0)
		doneDF := a.pos()
		a.patchB(doneDF1, doneDF)
		a.patchB(doneDF2, doneDF)
		a.spill(a.loc[i], dst)
		a.movZ(a64TmpA, 0, 0)
		a.setNull(i, a64TmpA)
	}
}

func (a *a64Scalar) emitProbe(i int, n Node, dst uint32) error {
	ptrOff, bitsOff := uint32(offBitsetPtr), uint32(offBitsetBits)
	if n.Op == OpBitsetSlot {
		slot := int(n.Imm)
		if slot < 0 || slot >= MaxBitsets {
			return ErrInvalidIR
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
	a.movZ(a64TmpC, 1, 0)
	a.and(dst, a64TmpB, a64TmpC)
	doneProbe := a.pos()
	a.b(0)
	a.patchBCond(oob, a64CondHS, a.pos())
	a.movZ(dst, 0, 0)
	a.patchB(doneProbe, a.pos())
	a.spill(a.loc[i], dst)
	a.getNull(a64TmpA, int(n.A))
	a.setNull(i, a64TmpA)
	return nil
}
