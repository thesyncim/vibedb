package exprjit

// RV64D scalar floating-point opcodes (strictly caller-saved F0..F7 only).
const (
	rvOpFP uint32 = 0x53
)

func (a *rvAsm) fmvDX(fd, rs1 uint32)      { a.emit(rvR(rvOpFP, 0, 0x79, fd, rs1, 0)) }
func (a *rvAsm) fmvXD(rd, fs1 uint32)      { a.emit(rvR(rvOpFP, 0, 0x71, rd, fs1, 0)) }
func (a *rvAsm) fcvtDL(fd, rs1 uint32)     { a.emit(rvR(rvOpFP, 7, 0x69, fd, rs1, 2)) }
func (a *rvAsm) faddD(fd, fs1, fs2 uint32) { a.emit(rvR(rvOpFP, 7, 0x01, fd, fs1, fs2)) }
func (a *rvAsm) fsubD(fd, fs1, fs2 uint32) { a.emit(rvR(rvOpFP, 7, 0x05, fd, fs1, fs2)) }
func (a *rvAsm) fmulD(fd, fs1, fs2 uint32) { a.emit(rvR(rvOpFP, 7, 0x09, fd, fs1, fs2)) }
func (a *rvAsm) fdivD(fd, fs1, fs2 uint32) { a.emit(rvR(rvOpFP, 7, 0x0D, fd, fs1, fs2)) }
func (a *rvAsm) fsqrtD(fd, fs1 uint32)     { a.emit(rvR(rvOpFP, 7, 0x2D, fd, fs1, 0)) }
func (a *rvAsm) fcvtLD(rd, fs1 uint32)     { a.emit(rvR(rvOpFP, 1, 0x61, rd, fs1, 2)) }
func (a *rvAsm) feqD(rd, fs1, fs2 uint32)  { a.emit(rvR(rvOpFP, 2, 0x51, rd, fs1, fs2)) }
func (a *rvAsm) fltD(rd, fs1, fs2 uint32)  { a.emit(rvR(rvOpFP, 1, 0x51, rd, fs1, fs2)) }
func (a *rvAsm) fleD(rd, fs1, fs2 uint32)  { a.emit(rvR(rvOpFP, 0, 0x51, rd, fs1, fs2)) }

// EmitRISCV64F64 compiles any verified int64 + float64 + OpBitsetLookup program
// using RV64D caller-saved FP registers (F0..F2 only) and caller-saved GPRs
// ({T0..T6, A1..A7}, never X27/Go g) with exact IEEE-754 and 3VL semantics.
func (vp *VerifiedProgram) EmitRISCV64F64() ([]uint32, []byte, error) {
	if vp == nil {
		return nil, nil, ErrInvalidIR
	}
	if vp.Program.Sink == SinkTopKF64 {
		return nil, nil, ErrUnsupported
	}
	p := &vp.Program
	var a rvAsm

	a.ld(rvA2, rvA0, offRowCount)
	earlyRet := a.beq(rvA2, rvZero)
	a.ld(rvA5, rvA0, offSpill)
	a.addi(rvA1, rvZero, 0)

	loopHead := len(a.w)
	a.addi(rvA3, rvZero, 0)
	a.addi(rvA4, rvZero, 0)

	for i, n := range p.Nodes {
		ok, err := a.emitSpillIntNode(i, n)
		if err != nil {
			return nil, nil, err
		}
		if ok {
			continue
		}
		switch n.Op {
		case OpF64ColRef:
			c := int32(n.Col)
			a.ld(rvA6, rvA0, offF64Cols+c*8)
			a.slli(rvT0, rvA1, 3)
			a.add(rvA6, rvA6, rvT0)
			a.ld(rvT0, rvA6, 0)
			a.storeNode(i, rvT0)
			a.emitColNull(i, c)
		case OpF64Const:
			a.loadImm64(rvT0, n.Imm)
			a.storeNode(i, rvT0)
		case OpF64Neg:
			a.loadNode(rvT0, int(n.A))
			a.loadImm64(rvT1, -1<<63)
			a.xor(rvT0, rvT0, rvT1)
			a.storeNode(i, rvT0)
			a.getNull(rvT0, int(n.A))
			a.setNullBit(i, rvT0)
		case OpF64Abs:
			a.loadNode(rvT0, int(n.A))
			a.loadImm64(rvT1, 0x7FFFFFFFFFFFFFFF)
			a.and(rvT0, rvT0, rvT1)
			a.storeNode(i, rvT0)
			a.getNull(rvT0, int(n.A))
			a.setNullBit(i, rvT0)
		case OpF64Add, OpF64Sub, OpF64Mul, OpF64Div:
			a.loadNode(rvT0, int(n.A))
			a.loadNode(rvT1, int(n.B))
			a.fmvDX(0, rvT0)
			a.fmvDX(1, rvT1)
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
			a.fmvXD(rvT0, 0)
			a.storeNode(i, rvT0)
			a.getNull(rvT0, int(n.A))
			a.getNull(rvT1, int(n.B))
			a.or(rvT0, rvT0, rvT1)
			a.setNullBit(i, rvT0)
		case OpF64Eq, OpF64Ne, OpF64Lt, OpF64Le, OpF64Gt, OpF64Ge:
			a.loadNode(rvT0, int(n.A))
			a.loadNode(rvT1, int(n.B))
			a.fmvDX(0, rvT0)
			a.fmvDX(1, rvT1)
			switch n.Op {
			case OpF64Eq:
				a.feqD(rvT0, 0, 1)
			case OpF64Ne:
				a.feqD(rvT0, 0, 1)
				a.xori(rvT0, rvT0, 1)
			case OpF64Lt:
				a.fltD(rvT0, 0, 1)
			case OpF64Le:
				a.fleD(rvT0, 0, 1)
			case OpF64Gt:
				a.fltD(rvT0, 1, 0)
			case OpF64Ge:
				a.fleD(rvT0, 1, 0)
			}
			a.storeNode(i, rvT0)
			a.getNull(rvT0, int(n.A))
			a.getNull(rvT1, int(n.B))
			a.or(rvT0, rvT0, rvT1)
			a.setNullBit(i, rvT0)
		case OpI64ToF64:
			a.loadNode(rvT0, int(n.A))
			a.fcvtDL(0, rvT0)
			a.fmvXD(rvT0, 0)
			a.storeNode(i, rvT0)
			a.getNull(rvT0, int(n.A))
			a.setNullBit(i, rvT0)
		case OpF64Between:
			a.loadNode(rvT0, int(n.A))
			a.loadNode(rvT1, int(n.B))
			a.fmvDX(0, rvT0)
			a.fmvDX(1, rvT1)
			a.fleD(rvT2, 1, 0) // b <= a
			a.loadNode(rvT1, int(n.C))
			a.fmvDX(1, rvT1)
			a.fleD(rvT3, 0, 1) // a <= c
			a.and(rvT0, rvT2, rvT3)
			a.storeNode(i, rvT0)
			a.getNull(rvT0, int(n.A))
			a.getNull(rvT1, int(n.B))
			a.or(rvT0, rvT0, rvT1)
			a.getNull(rvT1, int(n.C))
			a.or(rvT0, rvT0, rvT1)
			a.setNullBit(i, rvT0)
		case OpF64Min2, OpF64Max2:
			a.loadNode(rvT0, int(n.A))
			a.loadNode(rvT1, int(n.B))
			a.fmvDX(0, rvT0)
			a.fmvDX(1, rvT1)
			if n.Op == OpF64Min2 {
				a.fleD(rvT2, 0, 1)
			} else {
				a.fleD(rvT2, 1, 0)
			}
			a.sub(rvT2, rvZero, rvT2)
			a.xor(rvT3, rvT0, rvT1)
			a.and(rvT3, rvT3, rvT2)
			a.xor(rvT0, rvT1, rvT3)
			a.storeNode(i, rvT0)
			a.getNull(rvT0, int(n.A))
			a.getNull(rvT1, int(n.B))
			a.or(rvT0, rvT0, rvT1)
			a.setNullBit(i, rvT0)
		case OpF64Sqrt:
			a.loadNode(rvT0, int(n.A))
			a.fmvDX(0, rvT0)
			a.fsqrtD(0, 0)
			a.fmvXD(rvT0, 0)
			a.storeNode(i, rvT0)
			a.getNull(rvT0, int(n.A))
			a.setNullBit(i, rvT0)
		case OpF64Select:
			a.getNull(rvT0, int(n.A))
			takeC1 := a.bne(rvT0, rvZero)
			a.loadNode(rvT0, int(n.A))
			takeC2 := a.beq(rvT0, rvZero)
			a.loadNode(rvT0, int(n.B))
			a.storeNode(i, rvT0)
			a.getNull(rvT0, int(n.B))
			a.setNullBit(i, rvT0)
			doneSel := a.beq(rvZero, rvZero)
			a.patchBSafe(takeC1, len(a.w))
			a.patchBSafe(takeC2, len(a.w))
			a.loadNode(rvT0, int(n.C))
			a.storeNode(i, rvT0)
			a.getNull(rvT0, int(n.C))
			a.setNullBit(i, rvT0)
			a.patchBSafe(doneSel, len(a.w))
		case OpF64Coalesce:
			a.getNull(rvT0, int(n.A))
			pickB := a.bne(rvT0, rvZero)
			a.loadNode(rvT0, int(n.A))
			a.storeNode(i, rvT0)
			doneCoal := a.beq(rvZero, rvZero)
			a.patchBSafe(pickB, len(a.w))
			a.loadNode(rvT0, int(n.B))
			a.storeNode(i, rvT0)
			a.getNull(rvT0, int(n.B))
			a.setNullBit(i, rvT0)
			a.patchBSafe(doneCoal, len(a.w))
		case OpF64IsNull:
			a.getNull(rvT0, int(n.A))
			a.storeNode(i, rvT0)
		case OpF64IsNotNull:
			a.getNull(rvT0, int(n.A))
			a.xori(rvT0, rvT0, 1)
			a.storeNode(i, rvT0)
		case OpF64ToI64Trunc:
			a.loadNode(rvT0, int(n.A))
			a.fmvDX(0, rvT0)
			a.feqD(rvT1, 0, 0)
			isNaN := a.beq(rvT1, rvZero)
			a.loadImm64(rvT1, 0x43E0000000000000)
			a.fmvDX(1, rvT1)
			a.fleD(rvT1, 1, 0)
			isHi := a.bne(rvT1, rvZero)
			a.loadImm64(rvT1, -0x3C20000000000000) // 0xC3E0000000000000
			a.fmvDX(1, rvT1)
			a.fleD(rvT1, 0, 1)
			isLo := a.bne(rvT1, rvZero)
			a.fcvtLD(rvT0, 0)
			doneT1 := a.beq(rvZero, rvZero)
			a.patchBSafe(isNaN, len(a.w))
			a.addi(rvT0, rvZero, 0)
			doneT2 := a.beq(rvZero, rvZero)
			a.patchBSafe(isHi, len(a.w))
			a.loadImm64(rvT0, 0x7FFFFFFFFFFFFFFF)
			doneT3 := a.beq(rvZero, rvZero)
			a.patchBSafe(isLo, len(a.w))
			a.loadImm64(rvT0, -1<<63)
			a.patchBSafe(doneT1, len(a.w))
			a.patchBSafe(doneT2, len(a.w))
			a.patchBSafe(doneT3, len(a.w))
			a.storeNode(i, rvT0)
			a.getNull(rvT0, int(n.A))
			a.setNullBit(i, rvT0)
		default:
			return nil, nil, ErrUnsupported
		}
	}

	skipA, skipB, skipVal, skipGrpN, skipGrpR := -1, -1, -1, -1, -1
	if p.Sink == SinkProjectI64 || p.Sink == SinkProjectF64 {
		a.emitProjectionSink(p)
	} else {
		if p.FilterNode >= 0 {
			a.getNull(rvT0, p.FilterNode)
			skipA = a.bne(rvT0, rvZero)
			a.loadNode(rvT0, p.FilterNode)
			skipB = a.beq(rvT0, rvZero)
		}

		switch p.Sink {
		case SinkCount:
			a.emitIncOutCount()
		case SinkSumI64:
			a.getNull(rvT0, p.ValueNode)
			skipVal = a.bne(rvT0, rvZero)
			a.loadNode(rvT0, p.ValueNode)
			a.ld(rvT1, rvA0, offOutSum)
			a.add(rvT1, rvT1, rvT0)
			a.sd(rvA0, rvT1, offOutSum)
			a.emitIncOutCount()
		case SinkFilterIndices:
			a.emitFilterIndicesSink()
		case SinkFilterBitmask:
			a.emitFilterBitmaskSink()
		case SinkSumF64, SinkMinMaxSumCountF64:
			a.getNull(rvT0, p.ValueNode)
			skipVal = a.bne(rvT0, rvZero)
			a.loadNode(rvT0, p.ValueNode)
			a.ld(rvT1, rvA0, offOutSum)
			a.fmvDX(0, rvT1)
			a.fmvDX(1, rvT0)
			a.faddD(0, 0, 1)
			a.fmvXD(rvT1, 0)
			a.sd(rvA0, rvT1, offOutSum)
			if p.Sink == SinkMinMaxSumCountF64 {
				a.ld(rvT2, rvA0, offHasMin)
				hasM := a.bne(rvT2, rvZero)
				a.sd(rvA0, rvT0, offOutMin)
				a.sd(rvA0, rvT0, offOutMax)
				a.addi(rvT2, rvZero, 1)
				a.sd(rvA0, rvT2, offHasMin)
				doneM := a.beq(rvZero, rvZero)
				a.patchBSafe(hasM, len(a.w))
				a.ld(rvT2, rvA0, offOutMin)
				a.fmvDX(0, rvT2)
				a.fltD(rvT3, 1, 0)
				noMn := a.beq(rvT3, rvZero)
				a.sd(rvA0, rvT0, offOutMin)
				a.patchBSafe(noMn, len(a.w))
				a.ld(rvT2, rvA0, offOutMax)
				a.fmvDX(0, rvT2)
				a.fltD(rvT3, 0, 1)
				noMx := a.beq(rvT3, rvZero)
				a.sd(rvA0, rvT0, offOutMax)
				a.patchBSafe(noMx, len(a.w))
				a.patchBSafe(doneM, len(a.w))
			}
			a.emitIncOutCount()
		case SinkGroupCodeSumF64:
			a.getNull(rvT0, p.ValueNode)
			skipVal = a.bne(rvT0, rvZero)
			gc := int32(p.GroupCol) * 8
			skipGrpN = a.emitGroupNullCheck(gc)
			a.ld(rvA6, rvA0, offCols+gc)
			a.slli(rvT0, rvA1, 3)
			a.add(rvA6, rvA6, rvT0)
			a.ld(rvT1, rvA6, 0)
			a.ld(rvT2, rvA0, offMaxGroups)
			skipGrpR = a.bgeu(rvT1, rvT2)
			a.slli(rvT3, rvT1, 3)
			a.loadNode(rvT4, p.ValueNode)
			a.ld(rvA6, rvA0, offGroupSums)
			a.add(rvA6, rvA6, rvT3)
			a.ld(rvT5, rvA6, 0)
			a.fmvDX(0, rvT5)
			a.fmvDX(1, rvT4)
			a.faddD(0, 0, 1)
			a.fmvXD(rvT5, 0)
			a.sd(rvA6, rvT5, 0)
			a.ld(rvA6, rvA0, offGroupCounts)
			a.add(rvA6, rvA6, rvT3)
			a.ld(rvT5, rvA6, 0)
			a.addi(rvT5, rvT5, 1)
			a.sd(rvA6, rvT5, 0)
			a.emitIncOutCount()
		default:
			return nil, nil, ErrUnsupported
		}
	}

	next := len(a.w)
	for _, j := range []int{skipA, skipB, skipVal, skipGrpN, skipGrpR} {
		if j >= 0 {
			a.patchBSafe(j, next)
		}
	}

	a.addi(rvA1, rvA1, 1)
	back := a.blt(rvA1, rvA2)
	a.patchBSafe(back, loopHead)

	a.patchBSafe(earlyRet, len(a.w))
	a.emit(rvRET)

	if a.branchOverflow {
		return nil, nil, ErrUnsupported
	}
	return finalizeWords(a.w, VerifyRISCV64Code, "rv64d-f64")
}
