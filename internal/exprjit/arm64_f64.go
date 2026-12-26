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
func (a *a64Asm) fnegD(vd, vn uint32) {
	a.emit(0x1E614000 | ((vn & 31) << 5) | (vd & 31))
}
func (a *a64Asm) fabsD(vd, vn uint32) {
	a.emit(0x1E60C000 | ((vn & 31) << 5) | (vd & 31))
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

// EmitARM64F64 compiles any verified int64 + float64 + OpBitsetLookup program
// using ARM64 scalar FP (D0..D2) and spill slots in args.Spill with exact
// IEEE-754 (NaN, -0.0, ±Inf, subnormals) and SQL 3VL NULL semantics.
func EmitARM64F64(vp *VerifiedProgram) ([]uint32, []byte, error) {
	if vp == nil {
		return nil, nil, ErrInvalidIR
	}
	if vp.Program.Sink == SinkTopKF64 {
		return nil, nil, ErrUnsupported
	}
	p := &vp.Program
	nodes := p.Nodes
	var a a64Asm

	loadN := func(dst uint32, idx int) {
		a.ldrOff(a64TmpC, a64Args, offSpill)
		a.ldrOff(dst, a64TmpC, uint32(idx*8))
	}
	storeN := func(idx int, src uint32) {
		a.ldrOff(a64TmpC, a64Args, offSpill)
		a.strOff(src, a64TmpC, uint32(idx*8))
	}
	emitColNull := func(nodeIdx int, c uint32) {
		a.ldrOff(a64TmpA, a64Args, offColNulls+c*8)
		skip := a.pos()
		a.cbz(a64TmpA, 0)
		a.lsrImm(a64TmpB, a64Row, 6)
		a.ldrIdx8(a64TmpA, a64TmpA, a64TmpB)
		a.lsrv(a64TmpA, a64TmpA, a64Row)
		a.setNull(nodeIdx, a64TmpA)
		a.patchCBZ(skip, a64TmpA, a.pos())
	}

	a.ldrOff(a64Count, a64Args, offRowCount)
	earlyRet := a.pos()
	a.cbz(a64Count, 0)
	a.movZ(a64Row, 0, 0)

	loopHead := a.pos()
	a.movZ(a64NullLo, 0, 0)
	a.movZ(a64NullHi, 0, 0)

	for i, n := range nodes {
		switch n.Op {
		case OpColRef:
			c := uint32(n.Col)
			a.ldrOff(a64TmpA, a64Args, offCols+c*8)
			a.ldrIdx8(a64TmpB, a64TmpA, a64Row)
			storeN(i, a64TmpB)
			emitColNull(i, c)
		case OpF64ColRef:
			c := uint32(n.Col)
			a.ldrOff(a64TmpA, a64Args, offF64Cols+c*8)
			a.ldrIdx8(a64TmpB, a64TmpA, a64Row)
			storeN(i, a64TmpB)
			emitColNull(i, c)
		case OpConstI64, OpF64Const:
			a.loadImm64(a64TmpA, n.Imm)
			storeN(i, a64TmpA)
		case OpNeg:
			loadN(a64TmpA, int(n.A))
			a.sub(a64TmpA, a64XZR, a64TmpA)
			storeN(i, a64TmpA)
			a.getNull(a64TmpA, int(n.A))
			a.setNull(i, a64TmpA)
		case OpAdd, OpSub, OpMul, OpBitAnd, OpBitOr, OpBitXor, OpShl, OpShr:
			loadN(a64TmpA, int(n.A))
			loadN(a64TmpB, int(n.B))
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
			storeN(i, a64TmpA)
			a.getNull(a64TmpA, int(n.A))
			a.getNull(a64TmpB, int(n.B))
			a.orr(a64TmpA, a64TmpA, a64TmpB)
			a.setNull(i, a64TmpA)
		case OpEq, OpNe, OpLt, OpLe, OpGt, OpGe:
			loadN(a64TmpA, int(n.A))
			loadN(a64TmpB, int(n.B))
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
			}
			a.cset(a64TmpA, cond)
			storeN(i, a64TmpA)
			a.getNull(a64TmpA, int(n.A))
			a.getNull(a64TmpB, int(n.B))
			a.orr(a64TmpA, a64TmpA, a64TmpB)
			a.setNull(i, a64TmpA)
		case OpF64Neg:
			loadN(a64TmpA, int(n.A))
			a.loadImm64(a64TmpB, -1<<63) // 0x8000_0000_0000_0000
			a.eor(a64TmpA, a64TmpA, a64TmpB)
			storeN(i, a64TmpA)
			a.getNull(a64TmpA, int(n.A))
			a.setNull(i, a64TmpA)
		case OpF64Abs:
			loadN(a64TmpA, int(n.A))
			a.loadImm64(a64TmpB, 0x7FFFFFFFFFFFFFFF)
			a.and(a64TmpA, a64TmpA, a64TmpB)
			storeN(i, a64TmpA)
			a.getNull(a64TmpA, int(n.A))
			a.setNull(i, a64TmpA)
		case OpF64Add, OpF64Sub, OpF64Mul, OpF64Div:
			loadN(a64TmpA, int(n.A))
			loadN(a64TmpB, int(n.B))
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
			storeN(i, a64TmpA)
			a.getNull(a64TmpA, int(n.A))
			a.getNull(a64TmpB, int(n.B))
			a.orr(a64TmpA, a64TmpA, a64TmpB)
			a.setNull(i, a64TmpA)
		case OpF64Eq, OpF64Ne, OpF64Lt, OpF64Le, OpF64Gt, OpF64Ge:
			loadN(a64TmpA, int(n.A))
			loadN(a64TmpB, int(n.B))
			a.fmovXtoD(0, a64TmpA)
			a.fmovXtoD(1, a64TmpB)
			a.fcmpD(0, 1)
			// Use MI for < and LS for <= so NaN comparisons evaluate to FALSE (matching IEEE-754).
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
			storeN(i, a64TmpA)
			a.getNull(a64TmpA, int(n.A))
			a.getNull(a64TmpB, int(n.B))
			a.orr(a64TmpA, a64TmpA, a64TmpB)
			a.setNull(i, a64TmpA)
		case OpI64ToF64:
			loadN(a64TmpA, int(n.A))
			a.scvtfD(0, a64TmpA)
			a.fmovDtoX(a64TmpA, 0)
			storeN(i, a64TmpA)
			a.getNull(a64TmpA, int(n.A))
			a.setNull(i, a64TmpA)
		case OpNot:
			loadN(a64TmpA, int(n.A))
			a.movZ(a64TmpB, 1, 0)
			a.eor(a64TmpA, a64TmpA, a64TmpB)
			storeN(i, a64TmpA)
			a.getNull(a64TmpA, int(n.A))
			a.setNull(i, a64TmpA)
		case OpAnd:
			a.getNull(a64TmpA, int(n.A))
			loadN(a64TmpB, int(n.A))
			a.orr(a64TmpB, a64TmpB, a64TmpA)
			aF := a.pos()
			a.cbz(a64TmpB, 0)
			a.getNull(a64TmpA, int(n.B))
			loadN(a64TmpB, int(n.B))
			a.orr(a64TmpB, a64TmpB, a64TmpA)
			bF := a.pos()
			a.cbz(a64TmpB, 0)
			a.getNull(a64TmpA, int(n.A))
			a.getNull(a64TmpB, int(n.B))
			a.orr(a64TmpA, a64TmpA, a64TmpB)
			a.setNull(i, a64TmpA)
			a.movZ(a64TmpB, 1, 0)
			a.bic(a64TmpB, a64TmpB, a64TmpA)
			storeN(i, a64TmpB)
			doneAnd := a.pos()
			a.b(0)
			a.patchCBZ(aF, a64TmpB, a.pos())
			a.patchCBZ(bF, a64TmpB, a.pos())
			storeN(i, a64XZR)
			a.patchB(doneAnd, a.pos())
		case OpOr:
			a.getNull(a64TmpA, int(n.A))
			loadN(a64TmpB, int(n.A))
			a.bic(a64TmpB, a64TmpB, a64TmpA)
			aT := a.pos()
			a.cbnz(a64TmpB, 0)
			a.getNull(a64TmpA, int(n.B))
			loadN(a64TmpB, int(n.B))
			a.bic(a64TmpB, a64TmpB, a64TmpA)
			bT := a.pos()
			a.cbnz(a64TmpB, 0)
			a.getNull(a64TmpA, int(n.A))
			a.getNull(a64TmpB, int(n.B))
			a.orr(a64TmpA, a64TmpA, a64TmpB)
			a.setNull(i, a64TmpA)
			storeN(i, a64XZR)
			doneOr := a.pos()
			a.b(0)
			a.patchCBNZ(aT, a64TmpB, a.pos())
			a.patchCBNZ(bT, a64TmpB, a.pos())
			a.movZ(a64TmpB, 1, 0)
			storeN(i, a64TmpB)
			a.patchB(doneOr, a.pos())
		case OpIsNull:
			a.getNull(a64TmpA, int(n.A))
			storeN(i, a64TmpA)
		case OpIsNotNull:
			a.getNull(a64TmpA, int(n.A))
			a.movZ(a64TmpB, 1, 0)
			a.eor(a64TmpA, a64TmpA, a64TmpB)
			storeN(i, a64TmpA)
		case OpInBitset64:
			loadN(a64TmpA, int(n.A))
			a.loadImm64(a64TmpB, n.Imm)
			a.sub(a64TmpA, a64TmpA, a64TmpB)
			a.loadImm64(a64TmpB, int64(n.Mask))
			a.lsrv(a64TmpB, a64TmpB, a64TmpA)
			a.movZ(a64TmpC, 1, 0)
			a.and(a64TmpB, a64TmpB, a64TmpC)
			a.cmpImm(a64TmpA, 64)
			a.csel(a64TmpA, a64TmpB, a64XZR, a64CondCC)
			storeN(i, a64TmpA)
			a.getNull(a64TmpA, int(n.A))
			a.setNull(i, a64TmpA)
		case OpBitsetLookup, OpBitsetSlot:
			ptrOff, bitsOff := uint32(offBitsetPtr), uint32(offBitsetBits)
			if n.Op == OpBitsetSlot {
				slot := int(n.Imm)
				if slot < 0 || slot >= MaxBitsets {
					return nil, nil, ErrInvalidIR
				}
				ptrOff = uint32(offBitsetSlotsPtr + slot*8)
				bitsOff = uint32(offBitsetSlotsBits + slot*8)
			}
			loadN(a64TmpA, int(n.A))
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
			storeN(i, a64TmpA)
			a.getNull(a64TmpA, int(n.A))
			a.setNull(i, a64TmpA)
		case OpPrefixEq, OpPrefixLt:
			loadN(a64TmpA, int(n.A))
			loadN(a64TmpB, int(n.B))
			a.cmp(a64TmpA, a64TmpB)
			cond := a64CondEQ
			if n.Op == OpPrefixLt {
				cond = a64CondCC
			}
			a.cset(a64TmpA, cond)
			storeN(i, a64TmpA)
			a.getNull(a64TmpA, int(n.A))
			a.getNull(a64TmpB, int(n.B))
			a.orr(a64TmpA, a64TmpA, a64TmpB)
			a.setNull(i, a64TmpA)
		case OpSelect:
			a.getNull(a64TmpA, int(n.A))
			loadN(a64TmpB, int(n.A))
			a.bic(a64TmpB, a64TmpB, a64TmpA)
			pickC := a.pos()
			a.cbz(a64TmpB, 0)
			loadN(a64TmpA, int(n.B))
			storeN(i, a64TmpA)
			a.getNull(a64TmpA, int(n.B))
			a.setNull(i, a64TmpA)
			doneSel := a.pos()
			a.b(0)
			a.patchCBZ(pickC, a64TmpB, a.pos())
			loadN(a64TmpA, int(n.C))
			storeN(i, a64TmpA)
			a.getNull(a64TmpA, int(n.C))
			a.setNull(i, a64TmpA)
			a.patchB(doneSel, a.pos())
		case OpCoalesce:
			a.getNull(a64TmpA, int(n.A))
			pickB := a.pos()
			a.cbnz(a64TmpA, 0)
			loadN(a64TmpA, int(n.A))
			storeN(i, a64TmpA)
			doneCoal := a.pos()
			a.b(0)
			a.patchCBNZ(pickB, a64TmpA, a.pos())
			loadN(a64TmpA, int(n.B))
			storeN(i, a64TmpA)
			a.getNull(a64TmpA, int(n.B))
			a.setNull(i, a64TmpA)
			a.patchB(doneCoal, a.pos())
		case OpNullIf:
			a.getNull(a64TmpA, int(n.A))
			a.getNull(a64TmpB, int(n.B))
			a.orr(a64TmpC, a64TmpA, a64TmpB) // eitherNull
			loadN(a64TmpA, int(n.A))
			loadN(a64TmpB, int(n.B))
			a.cmp(a64TmpA, a64TmpB)
			a.cset(a64TmpB, a64CondEQ)
			a.bic(a64TmpB, a64TmpB, a64TmpC) // eq = !eitherNull && a==b
			a.cmp(a64TmpB, a64XZR)
			a.csel(a64TmpA, a64XZR, a64TmpA, a64CondNE)
			storeN(i, a64TmpA)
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
			loadN(a64TmpA, int(n.A))
			loadN(a64TmpB, int(n.B))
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
			storeN(i, a64TmpA)
			a.movZ(a64TmpA, 0, 0)
			a.setNull(i, a64TmpA)
		case OpBetween:
			loadN(a64TmpA, int(n.A))
			loadN(a64TmpB, int(n.B))
			a.cmp(a64TmpA, a64TmpB)
			a.cset(a64TmpA, a64CondGE)
			storeN(i, a64TmpA)
			loadN(a64TmpA, int(n.A))
			loadN(a64TmpB, int(n.C))
			a.cmp(a64TmpA, a64TmpB)
			a.cset(a64TmpB, a64CondLE)
			loadN(a64TmpA, i)
			a.and(a64TmpA, a64TmpA, a64TmpB)
			storeN(i, a64TmpA)
			a.getNull(a64TmpA, int(n.A))
			a.getNull(a64TmpB, int(n.B))
			a.orr(a64TmpA, a64TmpA, a64TmpB)
			a.getNull(a64TmpB, int(n.C))
			a.orr(a64TmpA, a64TmpA, a64TmpB)
			a.setNull(i, a64TmpA)
		case OpF64Between:
			loadN(a64TmpA, int(n.A))
			loadN(a64TmpB, int(n.B))
			a.fmovXtoD(0, a64TmpA)
			a.fmovXtoD(1, a64TmpB)
			a.fcmpD(0, 1)
			a.cset(a64TmpA, a64CondGE)
			loadN(a64TmpB, int(n.C))
			a.fmovXtoD(1, a64TmpB)
			a.fcmpD(0, 1)
			a.cset(a64TmpB, a64CondLS)
			a.and(a64TmpA, a64TmpA, a64TmpB)
			storeN(i, a64TmpA)
			a.getNull(a64TmpA, int(n.A))
			a.getNull(a64TmpB, int(n.B))
			a.orr(a64TmpA, a64TmpA, a64TmpB)
			a.getNull(a64TmpB, int(n.C))
			a.orr(a64TmpA, a64TmpA, a64TmpB)
			a.setNull(i, a64TmpA)
		case OpF64Min2, OpF64Max2:
			loadN(a64TmpA, int(n.A))
			loadN(a64TmpB, int(n.B))
			a.fmovXtoD(0, a64TmpA)
			a.fmovXtoD(1, a64TmpB)
			a.fcmpD(0, 1)
			cond := a64CondLS
			if n.Op == OpF64Max2 {
				cond = a64CondGE
			}
			a.csel(a64TmpA, a64TmpA, a64TmpB, cond)
			storeN(i, a64TmpA)
			a.getNull(a64TmpA, int(n.A))
			a.getNull(a64TmpB, int(n.B))
			a.orr(a64TmpA, a64TmpA, a64TmpB)
			a.setNull(i, a64TmpA)
		case OpF64Sqrt:
			loadN(a64TmpA, int(n.A))
			a.fmovXtoD(0, a64TmpA)
			a.fsqrtD(0, 0)
			a.fmovDtoX(a64TmpA, 0)
			storeN(i, a64TmpA)
			a.getNull(a64TmpA, int(n.A))
			a.setNull(i, a64TmpA)
		case OpF64Select:
			a.getNull(a64TmpA, int(n.A))
			takeC1 := a.pos()
			a.cbnz(a64TmpA, 0)
			loadN(a64TmpA, int(n.A))
			takeC2 := a.pos()
			a.cbz(a64TmpA, 0)
			loadN(a64TmpA, int(n.B))
			storeN(i, a64TmpA)
			a.getNull(a64TmpA, int(n.B))
			a.setNull(i, a64TmpA)
			doneSel := a.pos()
			a.b(0)
			a.patchCBNZ(takeC1, a64TmpA, a.pos())
			a.patchCBZ(takeC2, a64TmpA, a.pos())
			loadN(a64TmpA, int(n.C))
			storeN(i, a64TmpA)
			a.getNull(a64TmpA, int(n.C))
			a.setNull(i, a64TmpA)
			a.patchB(doneSel, a.pos())
		case OpF64Coalesce:
			a.getNull(a64TmpA, int(n.A))
			pickB := a.pos()
			a.cbnz(a64TmpA, 0)
			loadN(a64TmpA, int(n.A))
			storeN(i, a64TmpA)
			doneCoal := a.pos()
			a.b(0)
			a.patchCBNZ(pickB, a64TmpA, a.pos())
			loadN(a64TmpA, int(n.B))
			storeN(i, a64TmpA)
			a.getNull(a64TmpA, int(n.B))
			a.setNull(i, a64TmpA)
			a.patchB(doneCoal, a.pos())
		case OpF64IsNull:
			a.getNull(a64TmpA, int(n.A))
			storeN(i, a64TmpA)
			a.movZ(a64TmpA, 0, 0)
			a.setNull(i, a64TmpA)
		case OpF64IsNotNull:
			a.getNull(a64TmpA, int(n.A))
			a.movZ(a64TmpB, 1, 0)
			a.eor(a64TmpA, a64TmpA, a64TmpB)
			storeN(i, a64TmpA)
			a.movZ(a64TmpA, 0, 0)
			a.setNull(i, a64TmpA)
		case OpF64ToI64Trunc:
			loadN(a64TmpA, int(n.A))
			a.fmovXtoD(0, a64TmpA)
			a.fcvtzsXD(a64TmpA, 0)
			storeN(i, a64TmpA)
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
		loadN(a64TmpA, p.ValueNode)
		a.ldrOff(a64TmpB, a64Args, outOff)
		a.strIdx8(a64TmpA, a64TmpB, a64Row)
		a.getNull(a64TmpA, p.ValueNode)
		isNull := a.pos()
		a.cbnz(a64TmpA, 0)
		a.ldrOff(a64TmpA, a64Args, offOutCount)
		a.addImm(a64TmpA, a64TmpA, 1)
		a.strOff(a64TmpA, a64Args, offOutCount)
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
			loadN(a64TmpA, p.FilterNode)
			skipB = a.pos()
			a.cbz(a64TmpA, 0)
		}

		switch p.Sink {
		case SinkCount:
			a.ldrOff(a64TmpA, a64Args, offOutCount)
			a.addImm(a64TmpA, a64TmpA, 1)
			a.strOff(a64TmpA, a64Args, offOutCount)
		case SinkSumI64:
			a.getNull(a64TmpA, p.ValueNode)
			skipVal = a.pos()
			a.cbnz(a64TmpA, 0)
			loadN(a64TmpA, p.ValueNode)
			a.ldrOff(a64TmpB, a64Args, offOutSum)
			a.add(a64TmpB, a64TmpB, a64TmpA)
			a.strOff(a64TmpB, a64Args, offOutSum)
			a.ldrOff(a64TmpA, a64Args, offOutCount)
			a.addImm(a64TmpA, a64TmpA, 1)
			a.strOff(a64TmpA, a64Args, offOutCount)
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
			a.ldrOff(a64TmpA, a64Args, offOutCount)
			a.addImm(a64TmpA, a64TmpA, 1)
			a.strOff(a64TmpA, a64Args, offOutCount)
		case SinkSumF64:
			a.getNull(a64TmpA, p.ValueNode)
			skipVal = a.pos()
			a.cbnz(a64TmpA, 0)
			loadN(a64TmpA, p.ValueNode)
			a.ldrOff(a64TmpB, a64Args, offOutSum)
			a.fmovXtoD(0, a64TmpB)
			a.fmovXtoD(1, a64TmpA)
			a.faddD(0, 0, 1)
			a.fmovDtoX(a64TmpB, 0)
			a.strOff(a64TmpB, a64Args, offOutSum)
			a.ldrOff(a64TmpA, a64Args, offOutCount)
			a.addImm(a64TmpA, a64TmpA, 1)
			a.strOff(a64TmpA, a64Args, offOutCount)
		case SinkMinMaxSumCountF64:
			a.getNull(a64TmpA, p.ValueNode)
			skipVal = a.pos()
			a.cbnz(a64TmpA, 0)
			loadN(a64TmpA, p.ValueNode)
			a.ldrOff(a64TmpB, a64Args, offOutSum)
			a.fmovXtoD(0, a64TmpB)
			a.fmovXtoD(1, a64TmpA)
			a.faddD(0, 0, 1)
			a.fmovDtoX(a64TmpB, 0)
			a.strOff(a64TmpB, a64Args, offOutSum)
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
			a.ldrOff(a64TmpA, a64Args, offOutCount)
			a.addImm(a64TmpA, a64TmpA, 1)
			a.strOff(a64TmpA, a64Args, offOutCount)
		case SinkGroupCodeSumF64:
			a.getNull(a64TmpA, p.ValueNode)
			skipVal = a.pos()
			a.cbnz(a64TmpA, 0)
			gc := uint32(p.GroupCol)
			a.ldrOff(a64TmpA, a64Args, offColNulls+gc*8)
			noGN := a.pos()
			a.cbz(a64TmpA, 0)
			a.lsrImm(a64TmpB, a64Row, 6)
			a.ldrIdx8(a64TmpA, a64TmpA, a64TmpB)
			a.lsrv(a64TmpA, a64TmpA, a64Row)
			a.movZ(a64TmpB, 1, 0)
			a.and(a64TmpA, a64TmpA, a64TmpB)
			skipGrpN = a.pos()
			a.cbnz(a64TmpA, 0)
			a.patchCBZ(noGN, a64TmpA, a.pos())
			a.ldrOff(a64TmpA, a64Args, offCols+gc*8)
			a.ldrIdx8(a64TmpB, a64TmpA, a64Row)
			a.ldrOff(a64TmpA, a64Args, offMaxGroups)
			a.cmp(a64TmpB, a64TmpA)
			skipGrpR = a.pos()
			a.bCond(a64CondHS, 0)
			loadN(a64TmpA, p.ValueNode)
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
			a.ldrOff(a64TmpA, a64Args, offOutCount)
			a.addImm(a64TmpA, a64TmpA, 1)
			a.strOff(a64TmpA, a64Args, offOutCount)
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

// EligibleForARM64F64NEON reports whether vp can execute on the 2-wide float64
// NEON fast path (V0..V7 only, zero spills).
func EligibleForARM64F64NEON(vp *VerifiedProgram) bool {
	if vp == nil {
		return false
	}
	p := &vp.Program
	switch p.Sink {
	case SinkSumF64, SinkCount:
		if len(p.Nodes) > 6 {
			return false
		}
	case SinkProjectF64:
		if p.FilterNode >= 0 || len(p.Nodes) > 8 {
			return false
		}
	default:
		return false
	}
	for _, n := range p.Nodes {
		switch n.Op {
		case OpF64ColRef, OpF64Const, OpF64Add, OpF64Sub, OpF64Mul, OpF64Div,
			OpF64Neg, OpF64Abs, OpF64Sqrt, OpF64Eq, OpF64Ne, OpF64Lt, OpF64Le, OpF64Gt, OpF64Ge,
			OpAnd, OpOr, OpNot:
		default:
			return false
		}
	}
	return true
}

// EmitARM64F64NEON compiles an eligible NOT-NULL float64 program to a 4-row
// unrolled (2 x 2-wide) ARM64 NEON loop (V0..V7 only, zero spills) with a
// scalar tail for trailing 0..3 rows.
func EmitARM64F64NEON(vp *VerifiedProgram) ([]uint32, []byte, error) {
	if !EligibleForARM64F64NEON(vp) {
		return nil, nil, ErrUnsupported
	}
	p := &vp.Program
	nodes := p.Nodes
	var a a64Asm

	const (
		regCnt    uint32 = 6
		regSum    uint32 = 7
		regOutPtr uint32 = 7
		vScr      uint32 = 5
		vSum      uint32 = 6
		vCnt      uint32 = 7
	)

	a.ldrOff(a64Count, a64Args, offRowCount)
	earlyRet := a.pos()
	a.cbz(a64Count, 0)
	a.ldrOff(regCnt, a64Args, offOutCount)
	if p.Sink == SinkSumF64 {
		a.ldrOff(regSum, a64Args, offOutSum)
	} else if p.Sink == SinkProjectF64 {
		a.ldrOff(regOutPtr, a64Args, offOutF64Ptr)
	}
	a.movZ(a64Row, 0, 0)

	if p.Sink != SinkProjectF64 {
		a.neonEor16B(vCnt, vCnt, vCnt)
		a.neonEor16B(vSum, vSum, vSum) // +0.0, +0.0
	}

	a.cmpImm(a64Count, 4)
	skipVec4 := a.pos()
	a.bCond(a64CondLT, 0)

	for c := range p.NumCols {
		a.ldrOff(uint32(8+c), a64Args, offF64Cols+uint32(c)*8)
	}
	for i, n := range nodes {
		if n.Op == OpF64Const {
			a.loadImm64(a64TmpA, n.Imm)
			a.dup2D(uint32(i), a64TmpA)
		}
	}

	emitF64Pair := func(rowOff uint32) {
		for i, n := range nodes {
			vd := uint32(i)
			switch n.Op {
			case OpF64ColRef:
				a.addLSL(a64TmpA, uint32(8+int(n.Col)), a64Row, 3)
				a.ldrQOff(vd, a64TmpA, rowOff*8)
			case OpF64Const:
			case OpF64Add:
				a.neonFadd2D(vd, uint32(n.A), uint32(n.B))
			case OpF64Sub:
				a.neonFsub2D(vd, uint32(n.A), uint32(n.B))
			case OpF64Mul:
				a.neonFmul2D(vd, uint32(n.A), uint32(n.B))
			case OpF64Div:
				a.neonFdiv2D(vd, uint32(n.A), uint32(n.B))
			case OpF64Neg:
				a.neonFneg2D(vd, uint32(n.A))
			case OpF64Abs:
				a.neonFabs2D(vd, uint32(n.A))
			case OpF64Sqrt:
				a.neonFsqrt2D(vd, uint32(n.A))
			case OpF64Eq:
				a.neonFcmeq2D(vd, uint32(n.A), uint32(n.B))
			case OpF64Ne:
				a.neonFcmeq2D(vd, uint32(n.A), uint32(n.B))
				a.neonNot16B(vd, vd)
			case OpF64Gt:
				a.neonFcmgt2D(vd, uint32(n.A), uint32(n.B))
			case OpF64Lt:
				a.neonFcmgt2D(vd, uint32(n.B), uint32(n.A))
			case OpF64Ge:
				a.neonFcmge2D(vd, uint32(n.A), uint32(n.B))
			case OpF64Le:
				a.neonFcmge2D(vd, uint32(n.B), uint32(n.A))
			case OpAnd:
				a.neonAnd16B(vd, uint32(n.A), uint32(n.B))
			case OpOr:
				a.neonOrr16B(vd, uint32(n.A), uint32(n.B))
			case OpNot:
				a.neonNot16B(vd, uint32(n.A))
			}
		}

		if p.Sink == SinkProjectF64 {
			a.addLSL(a64TmpA, regOutPtr, a64Row, 3)
			a.strQOff(uint32(p.ValueNode), a64TmpA, rowOff*8)
			return
		}
		if p.FilterNode >= 0 {
			vf := uint32(p.FilterNode)
			a.neonSub2D(vCnt, vCnt, vf)
			if p.Sink == SinkSumF64 {
				// Masked accumulate: only add lanes passing filter (avoids Inf/NaN from filtered-out rows).
				scr := vScr
				if len(nodes) > 5 {
					scr = vf
				}
				a.neonAnd16B(scr, vf, uint32(p.ValueNode))
				a.neonFadd2D(vSum, vSum, scr)
			}
		} else {
			a.addImm(regCnt, regCnt, 2)
			if p.Sink == SinkSumF64 {
				a.neonFadd2D(vSum, vSum, uint32(p.ValueNode))
			}
		}
	}

	// 4-row unrolled NEON loop preserves exact lane-0 / lane-1 IEEE-754 summation order.
	vec4Head := a.pos()
	emitF64Pair(0)
	emitF64Pair(2)
	a.addImm(a64Row, a64Row, 4)
	a.addImm(a64TmpA, a64Row, 3)
	a.cmp(a64TmpA, a64Count)
	a.bCond(a64CondLT, vec4Head-a.pos())

	if p.Sink != SinkProjectF64 {
		a.umovD(a64TmpA, vCnt, 0)
		a.add(regCnt, regCnt, a64TmpA)
		a.umovD(a64TmpA, vCnt, 1)
		a.add(regCnt, regCnt, a64TmpA)
		if p.Sink == SinkSumF64 {
			a.fmovXtoD(0, regSum)
			a.umovD(a64TmpA, vSum, 0)
			a.fmovXtoD(1, a64TmpA)
			a.faddD(0, 0, 1)
			a.umovD(a64TmpA, vSum, 1)
			a.fmovXtoD(1, a64TmpA)
			a.faddD(0, 0, 1)
			a.fmovDtoX(regSum, 0)
		}
	}
	a.patchBCond(skipVec4, a64CondLT, a.pos())

	// Scalar tail loop for remaining 0..3 rows.
	a.cmp(a64Row, a64Count)
	skipTail := a.pos()
	a.bCond(a64CondGE, 0)
	tailHead := a.pos()
	for i, n := range nodes {
		rd := uint32(8 + i)
		switch n.Op {
		case OpF64ColRef:
			a.ldrOff(a64TmpA, a64Args, offF64Cols+uint32(n.Col)*8)
			a.ldrIdx8(rd, a64TmpA, a64Row)
		case OpF64Const:
			a.loadImm64(rd, n.Imm)
		case OpF64Neg:
			a.loadImm64(a64TmpA, -1<<63)
			a.eor(rd, uint32(8+n.A), a64TmpA)
		case OpF64Abs:
			a.loadImm64(a64TmpA, 0x7FFFFFFFFFFFFFFF)
			a.and(rd, uint32(8+n.A), a64TmpA)
		case OpF64Sqrt:
			a.fmovXtoD(0, uint32(8+n.A))
			a.fsqrtD(0, 0)
			a.fmovDtoX(rd, 0)
		case OpF64Add, OpF64Sub, OpF64Mul, OpF64Div:
			a.fmovXtoD(0, uint32(8+n.A))
			a.fmovXtoD(1, uint32(8+n.B))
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
			a.fmovDtoX(rd, 0)
		case OpF64Eq, OpF64Ne, OpF64Lt, OpF64Le, OpF64Gt, OpF64Ge:
			a.fmovXtoD(0, uint32(8+n.A))
			a.fmovXtoD(1, uint32(8+n.B))
			a.fcmpD(0, 1)
			// Use MI for < and LS for <= so NaN comparisons evaluate to FALSE (matching IEEE-754).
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
			a.cset(rd, cond)
			a.sub(rd, a64XZR, rd)
		case OpAnd:
			a.and(rd, uint32(8+n.A), uint32(8+n.B))
		case OpOr:
			a.orr(rd, uint32(8+n.A), uint32(8+n.B))
		case OpNot:
			a.movN(a64TmpA, 0, 0)
			a.eor(rd, uint32(8+n.A), a64TmpA)
		}
	}
	if p.Sink == SinkProjectF64 {
		a.strIdx8(uint32(8+p.ValueNode), regOutPtr, a64Row)
	} else if p.FilterNode >= 0 {
		rf := uint32(8 + p.FilterNode)
		a.sub(regCnt, regCnt, rf)
		if p.Sink == SinkSumF64 {
			a.and(a64TmpA, rf, uint32(8+p.ValueNode))
			a.fmovXtoD(0, regSum)
			a.fmovXtoD(1, a64TmpA)
			a.faddD(0, 0, 1)
			a.fmovDtoX(regSum, 0)
		}
	} else {
		a.addImm(regCnt, regCnt, 1)
		if p.Sink == SinkSumF64 {
			a.fmovXtoD(0, regSum)
			a.fmovXtoD(1, uint32(8+p.ValueNode))
			a.faddD(0, 0, 1)
			a.fmovDtoX(regSum, 0)
		}
	}
	a.addImm(a64Row, a64Row, 1)
	a.cmp(a64Row, a64Count)
	a.bCond(a64CondLT, tailHead-a.pos())
	a.patchBCond(skipTail, a64CondGE, a.pos())

	if p.Sink == SinkProjectF64 {
		a.add(regCnt, regCnt, a64Count)
	}
	a.strOff(regCnt, a64Args, offOutCount)
	if p.Sink == SinkSumF64 {
		a.strOff(regSum, a64Args, offOutSum)
	}
	a.patchCBZ(earlyRet, a64Count, a.pos())
	a.emit(a64RET)

	return a.finalize(VerifyARM64Code, "arm64-f64-neon")
}
