package exprjit

// ARM64 scalar FP and NEON 2-wide float64 encodings (strictly V0..V7 / D0..D7).

func (a *a64Asm) fmovDtoX(rd, vn uint32) {
	a.emit(0x9E660000 | ((vn & 31) << 5) | (rd & 31))
}
func (a *a64Asm) fmovXtoD(vd, rn uint32) {
	a.emit(0x9E670000 | ((rn & 31) << 5) | (vd & 31))
}
func (a *a64Asm) scvtfD(vd, rn uint32) {
	a.emit(0x9E620000 | ((rn & 31) << 5) | (vd & 31))
}
func (a *a64Asm) faddD(vd, vn, vm uint32) {
	a.emit(0x1E602800 | ((vm & 31) << 16) | ((vn & 31) << 5) | (vd & 31))
}
func (a *a64Asm) fsubD(vd, vn, vm uint32) {
	a.emit(0x1E603800 | ((vm & 31) << 16) | ((vn & 31) << 5) | (vd & 31))
}
func (a *a64Asm) fmulD(vd, vn, vm uint32) {
	a.emit(0x1E600800 | ((vm & 31) << 16) | ((vn & 31) << 5) | (vd & 31))
}
func (a *a64Asm) fdivD(vd, vn, vm uint32) {
	a.emit(0x1E601800 | ((vm & 31) << 16) | ((vn & 31) << 5) | (vd & 31))
}
func (a *a64Asm) fsqrtD(vd, vn uint32) {
	a.emit(0x1E61C000 | ((vn & 31) << 5) | (vd & 31))
}
func (a *a64Asm) fcvtzsXD(rd, vn uint32) {
	a.emit(0x9E780000 | ((vn & 31) << 5) | (rd & 31))
}
func (a *a64Asm) fcmpD(vn, vm uint32) {
	a.emit(0x1E602000 | ((vm & 31) << 16) | ((vn & 31) << 5))
}
func (a *a64Asm) neonFadd2D(vd, vn, vm uint32) {
	a.emit(0x4E60D400 | ((vm & 31) << 16) | ((vn & 31) << 5) | (vd & 31))
}
func (a *a64Asm) neonFsub2D(vd, vn, vm uint32) {
	a.emit(0x4EE0D400 | ((vm & 31) << 16) | ((vn & 31) << 5) | (vd & 31))
}
func (a *a64Asm) neonFmul2D(vd, vn, vm uint32) {
	a.emit(0x6E60DC00 | ((vm & 31) << 16) | ((vn & 31) << 5) | (vd & 31))
}
func (a *a64Asm) neonFdiv2D(vd, vn, vm uint32) {
	a.emit(0x6E60FC00 | ((vm & 31) << 16) | ((vn & 31) << 5) | (vd & 31))
}
func (a *a64Asm) neonFneg2D(vd, vn uint32) {
	a.emit(0x6EE0F800 | ((vn & 31) << 5) | (vd & 31))
}
func (a *a64Asm) neonFabs2D(vd, vn uint32) {
	a.emit(0x4EE0F800 | ((vn & 31) << 5) | (vd & 31))
}
func (a *a64Asm) neonFsqrt2D(vd, vn uint32) {
	a.emit(0x6EE1F800 | ((vn & 31) << 5) | (vd & 31))
}
func (a *a64Asm) neonFcmeq2D(vd, vn, vm uint32) {
	a.emit(0x4E60E400 | ((vm & 31) << 16) | ((vn & 31) << 5) | (vd & 31))
}
func (a *a64Asm) neonFcmgt2D(vd, vn, vm uint32) {
	a.emit(0x6EE0E400 | ((vm & 31) << 16) | ((vn & 31) << 5) | (vd & 31))
}
func (a *a64Asm) neonFcmge2D(vd, vn, vm uint32) {
	a.emit(0x6E60E400 | ((vm & 31) << 16) | ((vn & 31) << 5) | (vd & 31))
}

func (a *a64Asm) spillLoadNode(dst uint32, idx int) {
	a.ldrOff(a64TmpC, a64Args, offSpill)
	a.ldrOff(dst, a64TmpC, uint32(idx*8))
}

func (a *a64Asm) spillStoreNode(idx int, src uint32) {
	a.ldrOff(a64TmpC, a64Args, offSpill)
	a.strOff(src, a64TmpC, uint32(idx*8))
}

func (a *a64Asm) spillEmitColNull(nodeIdx int, c uint32) {
	a.ldrOff(a64TmpA, a64Args, offColNulls+c*8)
	skip := a.pos()
	a.cbz(a64TmpA, 0)
	a.lsrImm(a64TmpB, a64Row, 6)
	a.ldrIdx8(a64TmpA, a64TmpA, a64TmpB)
	a.lsrv(a64TmpA, a64TmpA, a64Row)
	a.setNull(nodeIdx, a64TmpA)
	a.patchCBZ(skip, a64TmpA, a.pos())
}

func (a *a64Asm) spillEmitGroupNullCheck(gc uint32) int {
	a.ldrOff(a64TmpA, a64Args, offColNulls+gc*8)
	noGN := a.pos()
	a.cbz(a64TmpA, 0)
	a.lsrImm(a64TmpB, a64Row, 6)
	a.ldrIdx8(a64TmpA, a64TmpA, a64TmpB)
	a.lsrv(a64TmpA, a64TmpA, a64Row)
	a.movZ(a64TmpB, 1, 0)
	a.and(a64TmpA, a64TmpA, a64TmpB)
	skipGrpN := a.pos()
	a.cbnz(a64TmpA, 0)
	a.patchCBZ(noGN, a64TmpA, a.pos())
	return skipGrpN
}

func (a *a64Asm) spillEmitIncOutCount() {
	a.ldrOff(a64TmpA, a64Args, offOutCount)
	a.addImm(a64TmpA, a64TmpA, 1)
	a.strOff(a64TmpA, a64Args, offOutCount)
}

func (a *a64Asm) spillEmitSelect3VL(i int, n Node) {
	a.getNull(a64TmpA, int(n.A))
	takeC1 := a.pos()
	a.cbnz(a64TmpA, 0)
	a.spillLoadNode(a64TmpA, int(n.A))
	takeC2 := a.pos()
	a.cbz(a64TmpA, 0)
	a.spillLoadNode(a64TmpA, int(n.B))
	a.spillStoreNode(i, a64TmpA)
	a.getNull(a64TmpA, int(n.B))
	a.setNull(i, a64TmpA)
	doneSel := a.pos()
	a.b(0)
	a.patchCBNZ(takeC1, a64TmpA, a.pos())
	a.patchCBZ(takeC2, a64TmpA, a.pos())
	a.spillLoadNode(a64TmpA, int(n.C))
	a.spillStoreNode(i, a64TmpA)
	a.getNull(a64TmpA, int(n.C))
	a.setNull(i, a64TmpA)
	a.patchB(doneSel, a.pos())
}

func (a *a64Asm) spillEmitCoalesce(i int, n Node) {
	a.getNull(a64TmpA, int(n.A))
	pickB := a.pos()
	a.cbnz(a64TmpA, 0)
	a.spillLoadNode(a64TmpA, int(n.A))
	a.spillStoreNode(i, a64TmpA)
	doneCoal := a.pos()
	a.b(0)
	a.patchCBNZ(pickB, a64TmpA, a.pos())
	a.spillLoadNode(a64TmpA, int(n.B))
	a.spillStoreNode(i, a64TmpA)
	a.getNull(a64TmpA, int(n.B))
	a.setNull(i, a64TmpA)
	a.patchB(doneCoal, a.pos())
}

// spillEmitIntNode emits any int64/3VL/bitset/hash SSA node reading/writing
// args.Spill and using strictly {a64TmpA..a64TmpC} as scratch.
func (a *a64Asm) spillEmitIntNode(i int, n Node) (bool, error) {
	switch n.Op {
	case OpColRef:
		c := uint32(n.Col)
		a.ldrOff(a64TmpA, a64Args, offCols+c*8)
		a.ldrIdx8(a64TmpB, a64TmpA, a64Row)
		a.spillStoreNode(i, a64TmpB)
		a.spillEmitColNull(i, c)
	case OpConstI64:
		a.loadImm64(a64TmpA, n.Imm)
		a.spillStoreNode(i, a64TmpA)
	case OpNeg:
		a.spillLoadNode(a64TmpA, int(n.A))
		a.sub(a64TmpA, a64XZR, a64TmpA)
		a.spillStoreNode(i, a64TmpA)
		a.getNull(a64TmpA, int(n.A))
		a.setNull(i, a64TmpA)
	case OpAbs:
		a.spillLoadNode(a64TmpA, int(n.A))
		a.cmp(a64TmpA, a64XZR)
		a.cneg(a64TmpA, a64TmpA, a64CondLT)
		a.spillStoreNode(i, a64TmpA)
		a.getNull(a64TmpA, int(n.A))
		a.setNull(i, a64TmpA)
	case OpAdd, OpSub, OpMul, OpBitAnd, OpBitOr, OpBitXor, OpShl, OpShr:
		a.spillLoadNode(a64TmpA, int(n.A))
		a.spillLoadNode(a64TmpB, int(n.B))
		switch n.Op {
		case OpAdd:
			a.add(a64TmpA, a64TmpA, a64TmpB)
		case OpSub:
			a.sub(a64TmpA, a64TmpA, a64TmpB)
		case OpMul:
			a.mul(a64TmpA, a64TmpA, a64TmpB)
		case OpBitAnd:
			a.and(a64TmpA, a64TmpA, a64TmpB)
		case OpBitOr:
			a.orr(a64TmpA, a64TmpA, a64TmpB)
		case OpBitXor:
			a.eor(a64TmpA, a64TmpA, a64TmpB)
		case OpShl:
			a.lslv(a64TmpA, a64TmpA, a64TmpB)
		case OpShr:
			a.asrv(a64TmpA, a64TmpA, a64TmpB)
		}
		a.spillStoreNode(i, a64TmpA)
		a.getNull(a64TmpA, int(n.A))
		a.getNull(a64TmpB, int(n.B))
		a.orr(a64TmpA, a64TmpA, a64TmpB)
		a.setNull(i, a64TmpA)
	case OpEq, OpNe, OpLt, OpLe, OpGt, OpGe, OpPrefixEq, OpPrefixLt:
		a.spillLoadNode(a64TmpA, int(n.A))
		a.spillLoadNode(a64TmpB, int(n.B))
		a.cmp(a64TmpA, a64TmpB)
		cond := a64CondEQ
		switch n.Op {
		case OpNe:
			cond = a64CondNE
		case OpLt:
			cond = a64CondLT
		case OpLe:
			cond = a64CondLE
		case OpGt:
			cond = a64CondGT
		case OpGe:
			cond = a64CondGE
		case OpPrefixLt:
			cond = a64CondCC
		}
		a.cset(a64TmpA, cond)
		a.spillStoreNode(i, a64TmpA)
		a.getNull(a64TmpA, int(n.A))
		a.getNull(a64TmpB, int(n.B))
		a.orr(a64TmpA, a64TmpA, a64TmpB)
		a.setNull(i, a64TmpA)
	case OpNot:
		a.spillLoadNode(a64TmpA, int(n.A))
		a.movZ(a64TmpB, 1, 0)
		a.eor(a64TmpA, a64TmpA, a64TmpB)
		a.spillStoreNode(i, a64TmpA)
		a.getNull(a64TmpA, int(n.A))
		a.setNull(i, a64TmpA)
	case OpAnd:
		a.getNull(a64TmpA, int(n.A))
		a.spillLoadNode(a64TmpB, int(n.A))
		a.orr(a64TmpB, a64TmpB, a64TmpA)
		aF := a.pos()
		a.cbz(a64TmpB, 0)
		a.getNull(a64TmpA, int(n.B))
		a.spillLoadNode(a64TmpB, int(n.B))
		a.orr(a64TmpB, a64TmpB, a64TmpA)
		bF := a.pos()
		a.cbz(a64TmpB, 0)
		a.getNull(a64TmpA, int(n.A))
		a.getNull(a64TmpB, int(n.B))
		a.orr(a64TmpA, a64TmpA, a64TmpB)
		a.setNull(i, a64TmpA)
		a.movZ(a64TmpB, 1, 0)
		a.bic(a64TmpB, a64TmpB, a64TmpA)
		a.spillStoreNode(i, a64TmpB)
		doneAnd := a.pos()
		a.b(0)
		a.patchCBZ(aF, a64TmpB, a.pos())
		a.patchCBZ(bF, a64TmpB, a.pos())
		a.spillStoreNode(i, a64XZR)
		a.patchB(doneAnd, a.pos())
	case OpOr:
		a.getNull(a64TmpA, int(n.A))
		a.spillLoadNode(a64TmpB, int(n.A))
		a.bic(a64TmpB, a64TmpB, a64TmpA)
		aT := a.pos()
		a.cbnz(a64TmpB, 0)
		a.getNull(a64TmpA, int(n.B))
		a.spillLoadNode(a64TmpB, int(n.B))
		a.bic(a64TmpB, a64TmpB, a64TmpA)
		bT := a.pos()
		a.cbnz(a64TmpB, 0)
		a.getNull(a64TmpA, int(n.A))
		a.getNull(a64TmpB, int(n.B))
		a.orr(a64TmpA, a64TmpA, a64TmpB)
		a.setNull(i, a64TmpA)
		a.spillStoreNode(i, a64XZR)
		doneOr := a.pos()
		a.b(0)
		a.patchCBNZ(aT, a64TmpB, a.pos())
		a.patchCBNZ(bT, a64TmpB, a.pos())
		a.movZ(a64TmpB, 1, 0)
		a.spillStoreNode(i, a64TmpB)
		a.patchB(doneOr, a.pos())
	case OpIsNull:
		a.getNull(a64TmpA, int(n.A))
		a.spillStoreNode(i, a64TmpA)
	case OpIsNotNull:
		a.getNull(a64TmpA, int(n.A))
		a.movZ(a64TmpB, 1, 0)
		a.eor(a64TmpA, a64TmpA, a64TmpB)
		a.spillStoreNode(i, a64TmpA)
	case OpMin2, OpMax2:
		a.spillLoadNode(a64TmpA, int(n.A))
		a.spillLoadNode(a64TmpB, int(n.B))
		a.cmp(a64TmpA, a64TmpB)
		cond := a64CondLE
		if n.Op == OpMax2 {
			cond = a64CondGE
		}
		a.csel(a64TmpA, a64TmpA, a64TmpB, cond)
		a.spillStoreNode(i, a64TmpA)
		a.getNull(a64TmpA, int(n.A))
		a.getNull(a64TmpB, int(n.B))
		a.orr(a64TmpA, a64TmpA, a64TmpB)
		a.setNull(i, a64TmpA)
	case OpDivConst, OpModConst:
		a.spillLoadNode(a64TmpA, int(n.A))
		a.emitMagicDivMod(a64TmpA, a64TmpA, n.Imm, n.Op == OpModConst)
		a.spillStoreNode(i, a64TmpA)
		a.getNull(a64TmpA, int(n.A))
		a.setNull(i, a64TmpA)
	case OpInBitset64:
		a.spillLoadNode(a64TmpA, int(n.A))
		a.loadImm64(a64TmpB, n.Imm)
		a.sub(a64TmpA, a64TmpA, a64TmpB)
		a.loadImm64(a64TmpB, int64(n.Mask))
		a.lsrv(a64TmpB, a64TmpB, a64TmpA)
		a.movZ(a64TmpC, 1, 0)
		a.and(a64TmpB, a64TmpB, a64TmpC)
		a.cmpImm(a64TmpA, 64)
		a.csel(a64TmpA, a64TmpB, a64XZR, a64CondCC)
		a.spillStoreNode(i, a64TmpA)
		a.getNull(a64TmpA, int(n.A))
		a.setNull(i, a64TmpA)
	case OpBitsetLookup, OpBitsetSlot:
		ptrOff, bitsOff := uint32(offBitsetPtr), uint32(offBitsetBits)
		if n.Op == OpBitsetSlot {
			slot := int(n.Imm)
			if slot < 0 || slot >= MaxBitsets {
				return false, ErrInvalidIR
			}
			ptrOff = uint32(offBitsetSlotsPtr + slot*8)
			bitsOff = uint32(offBitsetSlotsBits + slot*8)
		}
		a.spillLoadNode(a64TmpA, int(n.A))
		a.ldrOff(a64TmpB, a64Args, bitsOff)
		a.cmp(a64TmpA, a64TmpB)
		oob := a.pos()
		a.bCond(a64CondHS, 0)
		a.ldrOff(a64TmpB, a64Args, ptrOff)
		a.lsrImm(a64TmpC, a64TmpA, 6)
		a.ldrIdx8(a64TmpB, a64TmpB, a64TmpC)
		a.lsrv(a64TmpB, a64TmpB, a64TmpA)
		a.movZ(a64TmpC, 1, 0)
		a.and(a64TmpA, a64TmpB, a64TmpC)
		doneP := a.pos()
		a.b(0)
		a.patchBCond(oob, a64CondHS, a.pos())
		a.movZ(a64TmpA, 0, 0)
		a.patchB(doneP, a.pos())
		a.spillStoreNode(i, a64TmpA)
		a.getNull(a64TmpA, int(n.A))
		a.setNull(i, a64TmpA)
	case OpHashMix64:
		a.spillLoadNode(a64TmpA, int(n.A))
		a.emitSplitMix64(a64TmpA, a64TmpA, a64TmpB, a64TmpC)
		a.spillStoreNode(i, a64TmpA)
		a.getNull(a64TmpA, int(n.A))
		a.setNull(i, a64TmpA)
	case OpSelect:
		a.spillEmitSelect3VL(i, n)
	case OpCoalesce:
		a.spillEmitCoalesce(i, n)
	case OpNullIf:
		a.getNull(a64TmpA, int(n.A))
		a.getNull(a64TmpB, int(n.B))
		a.orr(a64TmpC, a64TmpA, a64TmpB)
		a.spillLoadNode(a64TmpA, int(n.A))
		a.spillLoadNode(a64TmpB, int(n.B))
		a.cmp(a64TmpA, a64TmpB)
		a.cset(a64TmpB, a64CondEQ)
		a.bic(a64TmpB, a64TmpB, a64TmpC)
		a.cmp(a64TmpB, a64XZR)
		a.csel(a64TmpA, a64XZR, a64TmpA, a64CondNE)
		a.spillStoreNode(i, a64TmpA)
		a.getNull(a64TmpA, int(n.A))
		a.orr(a64TmpA, a64TmpA, a64TmpB)
		a.setNull(i, a64TmpA)
	case OpIsDistinctFrom:
		a.getNull(a64TmpA, int(n.A))
		a.getNull(a64TmpB, int(n.B))
		a.cmp(a64TmpA, a64TmpB)
		diffNull := a.pos()
		a.bCond(a64CondNE, 0)
		bothNull := a.pos()
		a.cbnz(a64TmpA, 0)
		a.spillLoadNode(a64TmpA, int(n.A))
		a.spillLoadNode(a64TmpB, int(n.B))
		a.cmp(a64TmpA, a64TmpB)
		a.cset(a64TmpA, a64CondNE)
		doneDF1 := a.pos()
		a.b(0)
		a.patchCBNZ(bothNull, a64TmpA, a.pos())
		a.movZ(a64TmpA, 0, 0)
		doneDF2 := a.pos()
		a.b(0)
		a.patchBCond(diffNull, a64CondNE, a.pos())
		a.movZ(a64TmpA, 1, 0)
		doneDF := a.pos()
		a.patchB(doneDF1, doneDF)
		a.patchB(doneDF2, doneDF)
		a.spillStoreNode(i, a64TmpA)
		a.movZ(a64TmpA, 0, 0)
		a.setNull(i, a64TmpA)
	case OpBetween:
		a.spillLoadNode(a64TmpA, int(n.A))
		a.spillLoadNode(a64TmpB, int(n.B))
		a.cmp(a64TmpA, a64TmpB)
		a.cset(a64TmpA, a64CondGE)
		a.spillStoreNode(i, a64TmpA)
		a.spillLoadNode(a64TmpA, int(n.A))
		a.spillLoadNode(a64TmpB, int(n.C))
		a.cmp(a64TmpA, a64TmpB)
		a.cset(a64TmpB, a64CondLE)
		a.spillLoadNode(a64TmpA, i)
		a.and(a64TmpA, a64TmpA, a64TmpB)
		a.spillStoreNode(i, a64TmpA)
		a.getNull(a64TmpA, int(n.A))
		a.getNull(a64TmpB, int(n.B))
		a.orr(a64TmpA, a64TmpA, a64TmpB)
		a.getNull(a64TmpB, int(n.C))
		a.orr(a64TmpA, a64TmpA, a64TmpB)
		a.setNull(i, a64TmpA)
	default:
		return false, nil
	}
	return true, nil
}

// EmitARM64F64 compiles any verified int64 + float64 + OpBitsetLookup program
// using ARM64 scalar FP (D0..D2) and spill slots in args.Spill with exact
// IEEE-754 (NaN, -0.0, ±Inf, subnormals) and SQL 3VL NULL semantics.
func (vp *VerifiedProgram) EmitARM64F64() ([]uint32, []byte, error) {
	if vp == nil {
		return nil, nil, ErrInvalidIR
	}
	if vp.Program.Sink == SinkTopKF64 {
		return nil, nil, ErrUnsupported
	}
	p := &vp.Program
	var a a64Asm

	a.ldrOff(a64Count, a64Args, offRowCount)
	earlyRet := a.pos()
	a.cbz(a64Count, 0)
	a.movZ(a64Row, 0, 0)

	loopHead := a.pos()
	a.movZ(a64NullLo, 0, 0)
	a.movZ(a64NullHi, 0, 0)

	for i, n := range p.Nodes {
		ok, err := a.spillEmitIntNode(i, n)
		if err != nil {
			return nil, nil, err
		}
		if ok {
			continue
		}
		switch n.Op {
		case OpF64ColRef:
			c := uint32(n.Col)
			a.ldrOff(a64TmpA, a64Args, offF64Cols+c*8)
			a.ldrIdx8(a64TmpB, a64TmpA, a64Row)
			a.spillStoreNode(i, a64TmpB)
			a.spillEmitColNull(i, c)
		case OpF64Const:
			a.loadImm64(a64TmpA, n.Imm)
			a.spillStoreNode(i, a64TmpA)
		case OpF64Neg:
			a.spillLoadNode(a64TmpA, int(n.A))
			a.loadImm64(a64TmpB, -1<<63)
			a.eor(a64TmpA, a64TmpA, a64TmpB)
			a.spillStoreNode(i, a64TmpA)
			a.getNull(a64TmpA, int(n.A))
			a.setNull(i, a64TmpA)
		case OpF64Abs:
			a.spillLoadNode(a64TmpA, int(n.A))
			a.loadImm64(a64TmpB, 0x7FFFFFFFFFFFFFFF)
			a.and(a64TmpA, a64TmpA, a64TmpB)
			a.spillStoreNode(i, a64TmpA)
			a.getNull(a64TmpA, int(n.A))
			a.setNull(i, a64TmpA)
		case OpF64Add, OpF64Sub, OpF64Mul, OpF64Div:
			a.spillLoadNode(a64TmpA, int(n.A))
			a.spillLoadNode(a64TmpB, int(n.B))
			a.fmovXtoD(0, a64TmpA)
			a.fmovXtoD(1, a64TmpB)
			switch n.Op {
			case OpF64Add:
				a.faddD(0, 0, 1)
			case OpF64Sub:
				a.fsubD(0, 0, 1)
			case OpF64Mul:
				a.fmulD(0, 0, 1)
			case OpF64Div:
				a.fdivD(0, 0, 1)
			}
			a.fmovDtoX(a64TmpA, 0)
			a.spillStoreNode(i, a64TmpA)
			a.getNull(a64TmpA, int(n.A))
			a.getNull(a64TmpB, int(n.B))
			a.orr(a64TmpA, a64TmpA, a64TmpB)
			a.setNull(i, a64TmpA)
		case OpF64Eq, OpF64Ne, OpF64Lt, OpF64Le, OpF64Gt, OpF64Ge:
			a.spillLoadNode(a64TmpA, int(n.A))
			a.spillLoadNode(a64TmpB, int(n.B))
			a.fmovXtoD(0, a64TmpA)
			a.fmovXtoD(1, a64TmpB)
			a.fcmpD(0, 1)
			cond := a64CondEQ
			switch n.Op {
			case OpF64Ne:
				cond = a64CondNE
			case OpF64Lt:
				cond = a64CondMI
			case OpF64Le:
				cond = a64CondLS
			case OpF64Gt:
				cond = a64CondGT
			case OpF64Ge:
				cond = a64CondGE
			}
			a.cset(a64TmpA, cond)
			a.spillStoreNode(i, a64TmpA)
			a.getNull(a64TmpA, int(n.A))
			a.getNull(a64TmpB, int(n.B))
			a.orr(a64TmpA, a64TmpA, a64TmpB)
			a.setNull(i, a64TmpA)
		case OpI64ToF64:
			a.spillLoadNode(a64TmpA, int(n.A))
			a.scvtfD(0, a64TmpA)
			a.fmovDtoX(a64TmpA, 0)
			a.spillStoreNode(i, a64TmpA)
			a.getNull(a64TmpA, int(n.A))
			a.setNull(i, a64TmpA)
		case OpF64Between:
			a.spillLoadNode(a64TmpA, int(n.A))
			a.spillLoadNode(a64TmpB, int(n.B))
			a.fmovXtoD(0, a64TmpA)
			a.fmovXtoD(1, a64TmpB)
			a.fcmpD(0, 1)
			a.cset(a64TmpA, a64CondGE)
			a.spillLoadNode(a64TmpB, int(n.C))
			a.fmovXtoD(1, a64TmpB)
			a.fcmpD(0, 1)
			a.cset(a64TmpB, a64CondLS)
			a.and(a64TmpA, a64TmpA, a64TmpB)
			a.spillStoreNode(i, a64TmpA)
			a.getNull(a64TmpA, int(n.A))
			a.getNull(a64TmpB, int(n.B))
			a.orr(a64TmpA, a64TmpA, a64TmpB)
			a.getNull(a64TmpB, int(n.C))
			a.orr(a64TmpA, a64TmpA, a64TmpB)
			a.setNull(i, a64TmpA)
		case OpF64Min2, OpF64Max2:
			a.spillLoadNode(a64TmpA, int(n.A))
			a.spillLoadNode(a64TmpB, int(n.B))
			a.fmovXtoD(0, a64TmpA)
			a.fmovXtoD(1, a64TmpB)
			a.fcmpD(0, 1)
			cond := a64CondLS
			if n.Op == OpF64Max2 {
				cond = a64CondGE
			}
			a.csel(a64TmpA, a64TmpA, a64TmpB, cond)
			a.spillStoreNode(i, a64TmpA)
			a.getNull(a64TmpA, int(n.A))
			a.getNull(a64TmpB, int(n.B))
			a.orr(a64TmpA, a64TmpA, a64TmpB)
			a.setNull(i, a64TmpA)
		case OpF64Sqrt:
			a.spillLoadNode(a64TmpA, int(n.A))
			a.fmovXtoD(0, a64TmpA)
			a.fsqrtD(0, 0)
			a.fmovDtoX(a64TmpA, 0)
			a.spillStoreNode(i, a64TmpA)
			a.getNull(a64TmpA, int(n.A))
			a.setNull(i, a64TmpA)
		case OpF64Select:
			a.spillEmitSelect3VL(i, n)
		case OpF64Coalesce:
			a.spillEmitCoalesce(i, n)
		case OpF64IsNull:
			a.getNull(a64TmpA, int(n.A))
			a.spillStoreNode(i, a64TmpA)
		case OpF64IsNotNull:
			a.getNull(a64TmpA, int(n.A))
			a.movZ(a64TmpB, 1, 0)
			a.eor(a64TmpA, a64TmpA, a64TmpB)
			a.spillStoreNode(i, a64TmpA)
		case OpF64ToI64Trunc:
			a.spillLoadNode(a64TmpA, int(n.A))
			a.fmovXtoD(0, a64TmpA)
			a.fcvtzsXD(a64TmpA, 0)
			a.spillStoreNode(i, a64TmpA)
			a.getNull(a64TmpA, int(n.A))
			a.setNull(i, a64TmpA)
		default:
			return nil, nil, ErrUnsupported
		}
	}

	skipA, skipB, skipVal, skipGrpN, skipGrpR := -1, -1, -1, -1, -1
	if p.Sink == SinkProjectI64 || p.Sink == SinkProjectF64 {
		outOff := uint32(offOutF64Ptr)
		if p.Sink == SinkProjectI64 {
			outOff = uint32(offOutI64Ptr)
		}
		a.spillLoadNode(a64TmpA, p.ValueNode)
		a.ldrOff(a64TmpB, a64Args, outOff)
		a.strIdx8(a64TmpA, a64TmpB, a64Row)
		a.getNull(a64TmpA, p.ValueNode)
		isNull := a.pos()
		a.cbnz(a64TmpA, 0)
		a.spillEmitIncOutCount()
		doneProj := a.pos()
		a.b(0)
		a.patchCBNZ(isNull, a64TmpA, a.pos())
		a.ldrOff(a64TmpA, a64Args, offOutNullsPtr)
		noNulls := a.pos()
		a.cbz(a64TmpA, 0)
		a.lsrImm(a64TmpB, a64Row, 6)
		a.ldrIdx8(a64TmpC, a64TmpA, a64TmpB)
		a.movZ(a64TmpB, 1, 0)
		a.lslv(a64TmpB, a64TmpB, a64Row)
		a.orr(a64TmpC, a64TmpC, a64TmpB)
		a.lsrImm(a64TmpB, a64Row, 6)
		a.strIdx8(a64TmpC, a64TmpA, a64TmpB)
		a.patchCBZ(noNulls, a64TmpA, a.pos())
		a.patchB(doneProj, a.pos())
	} else {
		if p.FilterNode >= 0 {
			a.getNull(a64TmpA, p.FilterNode)
			skipA = a.pos()
			a.cbnz(a64TmpA, 0)
			a.spillLoadNode(a64TmpA, p.FilterNode)
			skipB = a.pos()
			a.cbz(a64TmpA, 0)
		}

		switch p.Sink {
		case SinkCount:
			a.spillEmitIncOutCount()
		case SinkSumI64:
			a.getNull(a64TmpA, p.ValueNode)
			skipVal = a.pos()
			a.cbnz(a64TmpA, 0)
			a.spillLoadNode(a64TmpA, p.ValueNode)
			a.ldrOff(a64TmpB, a64Args, offOutSum)
			a.add(a64TmpB, a64TmpB, a64TmpA)
			a.strOff(a64TmpB, a64Args, offOutSum)
			a.spillEmitIncOutCount()
		case SinkFilterIndices:
			a.ldrOff(a64TmpA, a64Args, offOutCount)
			a.ldrOff(a64TmpB, a64Args, offOutIndices)
			a.ldrOff(a64TmpC, a64Args, offRowBase)
			a.add(a64TmpC, a64TmpC, a64Row)
			a.strWIdx4(a64TmpC, a64TmpB, a64TmpA)
			a.addImm(a64TmpA, a64TmpA, 1)
			a.strOff(a64TmpA, a64Args, offOutCount)
		case SinkFilterBitmask:
			a.ldrOff(a64TmpA, a64Args, offOutBitmaskPtr)
			a.lsrImm(a64TmpB, a64Row, 6)
			a.ldrIdx8(a64TmpC, a64TmpA, a64TmpB)
			a.movZ(a64TmpB, 1, 0)
			a.lslv(a64TmpB, a64TmpB, a64Row)
			a.orr(a64TmpC, a64TmpC, a64TmpB)
			a.lsrImm(a64TmpB, a64Row, 6)
			a.strIdx8(a64TmpC, a64TmpA, a64TmpB)
			a.spillEmitIncOutCount()
		case SinkSumF64, SinkMinMaxSumCountF64:
			a.getNull(a64TmpA, p.ValueNode)
			skipVal = a.pos()
			a.cbnz(a64TmpA, 0)
			a.spillLoadNode(a64TmpA, p.ValueNode)
			a.ldrOff(a64TmpB, a64Args, offOutSum)
			a.fmovXtoD(0, a64TmpB)
			a.fmovXtoD(1, a64TmpA)
			a.faddD(0, 0, 1)
			a.fmovDtoX(a64TmpB, 0)
			a.strOff(a64TmpB, a64Args, offOutSum)
			if p.Sink == SinkMinMaxSumCountF64 {
				a.ldrOff(a64TmpB, a64Args, offHasMin)
				hasM := a.pos()
				a.cbnz(a64TmpB, 0)
				a.strOff(a64TmpA, a64Args, offOutMin)
				a.strOff(a64TmpA, a64Args, offOutMax)
				a.movZ(a64TmpB, 1, 0)
				a.strOff(a64TmpB, a64Args, offHasMin)
				doneM := a.pos()
				a.b(0)
				a.patchCBNZ(hasM, a64TmpB, a.pos())
				a.ldrOff(a64TmpB, a64Args, offOutMin)
				a.fmovXtoD(0, a64TmpB)
				a.fcmpD(1, 0)
				a.csel(a64TmpB, a64TmpA, a64TmpB, a64CondMI)
				a.strOff(a64TmpB, a64Args, offOutMin)
				a.ldrOff(a64TmpB, a64Args, offOutMax)
				a.fmovXtoD(0, a64TmpB)
				a.fcmpD(1, 0)
				a.csel(a64TmpB, a64TmpA, a64TmpB, a64CondGT)
				a.strOff(a64TmpB, a64Args, offOutMax)
				a.patchB(doneM, a.pos())
			}
			a.spillEmitIncOutCount()
		case SinkGroupCodeSumF64:
			a.getNull(a64TmpA, p.ValueNode)
			skipVal = a.pos()
			a.cbnz(a64TmpA, 0)
			gc := uint32(p.GroupCol)
			skipGrpN = a.spillEmitGroupNullCheck(gc)
			a.ldrOff(a64TmpA, a64Args, offCols+gc*8)
			a.ldrIdx8(a64TmpB, a64TmpA, a64Row)
			a.ldrOff(a64TmpA, a64Args, offMaxGroups)
			a.cmp(a64TmpB, a64TmpA)
			skipGrpR = a.pos()
			a.bCond(a64CondHS, 0)
			a.spillLoadNode(a64TmpA, p.ValueNode)
			a.ldrOff(a64TmpC, a64Args, offGroupSums)
			a.ldrIdx8(a64TmpC, a64TmpC, a64TmpB)
			a.fmovXtoD(0, a64TmpC)
			a.fmovXtoD(1, a64TmpA)
			a.faddD(0, 0, 1)
			a.fmovDtoX(a64TmpA, 0)
			a.ldrOff(a64TmpC, a64Args, offGroupSums)
			a.strIdx8(a64TmpA, a64TmpC, a64TmpB)
			a.ldrOff(a64TmpC, a64Args, offGroupCounts)
			a.ldrIdx8(a64TmpA, a64TmpC, a64TmpB)
			a.addImm(a64TmpA, a64TmpA, 1)
			a.strIdx8(a64TmpA, a64TmpC, a64TmpB)
			a.spillEmitIncOutCount()
		default:
			return nil, nil, ErrUnsupported
		}
	}

	next := a.pos()
	if skipA >= 0 {
		a.patchCBNZ(skipA, a64TmpA, next)
	}
	if skipB >= 0 {
		a.patchCBZ(skipB, a64TmpA, next)
	}
	if skipVal >= 0 {
		a.patchCBNZ(skipVal, a64TmpA, next)
	}
	if skipGrpN >= 0 {
		a.patchCBNZ(skipGrpN, a64TmpA, next)
	}
	if skipGrpR >= 0 {
		a.patchBCond(skipGrpR, a64CondHS, next)
	}

	a.addImm(a64Row, a64Row, 1)
	a.cmp(a64Row, a64Count)
	a.bCond(a64CondLT, loopHead-a.pos())

	a.patchCBZ(earlyRet, a64Count, a.pos())
	a.emit(a64RET)

	return a.finalize(VerifyARM64Code, "arm64-f64")
}
