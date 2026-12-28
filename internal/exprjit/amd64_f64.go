package exprjit

const vexPPF2 uint8 = 3

// VEX3 FP helpers (strictly XMM0..XMM7 / YMM0..YMM7).
func (a *x64Asm) vaddsd(xd, xn, xm uint8) {
	a.vex3(vexMap0F, 0, xn, 0, vexPPF2, xd, 0, xm)
	a.emit(0x58, modrm(3, xd, xm))
}
func (a *x64Asm) vsubsd(xd, xn, xm uint8) {
	a.vex3(vexMap0F, 0, xn, 0, vexPPF2, xd, 0, xm)
	a.emit(0x5C, modrm(3, xd, xm))
}
func (a *x64Asm) vmulsd(xd, xn, xm uint8) {
	a.vex3(vexMap0F, 0, xn, 0, vexPPF2, xd, 0, xm)
	a.emit(0x59, modrm(3, xd, xm))
}
func (a *x64Asm) vdivsd(xd, xn, xm uint8) {
	a.vex3(vexMap0F, 0, xn, 0, vexPPF2, xd, 0, xm)
	a.emit(0x5E, modrm(3, xd, xm))
}
func (a *x64Asm) vsqrtsd(xd, xn, xm uint8) {
	a.vex3(vexMap0F, 0, xn, 0, vexPPF2, xd, 0, xm)
	a.emit(0x51, modrm(3, xd, xm))
}
func (a *x64Asm) vcvttsd2si(rd, xm uint8) {
	a.vex3(vexMap0F, 1, 0, 0, vexPPF2, rd, 0, xm)
	a.emit(0x2C, modrm(3, rd, xm))
}
func (a *x64Asm) vcmpsd(xd, xn, xm, pred uint8) {
	a.vex3(vexMap0F, 0, xn, 0, vexPPF2, xd, 0, xm)
	a.emit(0xC2, modrm(3, xd, xm), pred)
}
func (a *x64Asm) vcvtsi2sd(xd, xn, rm uint8) {
	a.vex3(vexMap0F, 1, xn, 0, vexPPF2, xd, 0, rm)
	a.emit(0x2A, modrm(3, xd, rm))
}
func (a *x64Asm) vmovupdLoadSIB(yd, rBase, rIdx uint8) {
	a.vex3(vexMap0F, 0, 0, 1, vexPP66, yd, rIdx, rBase)
	a.emit(0x10, modrm(0, yd, 4), (3<<6)|((rIdx&7)<<3)|(rBase&7))
}
func (a *x64Asm) vbroadcastsd(yd, xm uint8) {
	a.vex3(vexMap0F38, 0, 0, 1, vexPP66, yd, 0, xm)
	a.emit(0x19, modrm(3, yd, xm))
}
func (a *x64Asm) vaddpd(yd, yn, ym uint8) {
	a.vex3(vexMap0F, 0, yn, 1, vexPP66, yd, 0, ym)
	a.emit(0x58, modrm(3, yd, ym))
}
func (a *x64Asm) vsubpd(yd, yn, ym uint8) {
	a.vex3(vexMap0F, 0, yn, 1, vexPP66, yd, 0, ym)
	a.emit(0x5C, modrm(3, yd, ym))
}
func (a *x64Asm) vmulpd(yd, yn, ym uint8) {
	a.vex3(vexMap0F, 0, yn, 1, vexPP66, yd, 0, ym)
	a.emit(0x59, modrm(3, yd, ym))
}
func (a *x64Asm) vdivpd(yd, yn, ym uint8) {
	a.vex3(vexMap0F, 0, yn, 1, vexPP66, yd, 0, ym)
	a.emit(0x5E, modrm(3, yd, ym))
}
func (a *x64Asm) vcmppd(yd, yn, ym, pred uint8) {
	a.vex3(vexMap0F, 0, yn, 1, vexPP66, yd, 0, ym)
	a.emit(0xC2, modrm(3, yd, ym), pred)
}
func (a *x64Asm) vxorpd(yd, yn, ym uint8) {
	a.vex3(vexMap0F, 0, yn, 1, vexPP66, yd, 0, ym)
	a.emit(0x57, modrm(3, yd, ym))
}
func (a *x64Asm) vandpd(yd, yn, ym uint8) {
	a.vex3(vexMap0F, 0, yn, 1, vexPP66, yd, 0, ym)
	a.emit(0x54, modrm(3, yd, ym))
}
func (a *x64Asm) vextractf128(xd, ys, imm uint8) {
	a.vex3(vexMap0F3A, 0, 0, 1, vexPP66, ys, 0, xd)
	a.emit(0x19, modrm(3, ys, xd), imm&1)
}

func x64F64CmpPred(op Op) uint8 {
	switch op {
	case OpF64Eq:
		return 0 // _CMP_EQ_OQ
	case OpF64Lt:
		return 1 // _CMP_LT_OQ
	case OpF64Le:
		return 2 // _CMP_LE_OQ
	case OpF64Ne:
		return 4 // _CMP_NEQ_UQ (true on NaN)
	case OpF64Ge:
		return 13 // _CMP_GE_OQ
	case OpF64Gt:
		return 14 // _CMP_GT_OQ
	}
	return 0
}

// EmitAMD64F64 compiles any verified int64 + float64 + OpBitsetLookup program
// using scalar VEX3 FP (XMM0..XMM1) and mandatory VZEROUPPER before RET.
func (vp *VerifiedProgram) EmitAMD64F64() ([]byte, error) {
	if vp == nil {
		return nil, ErrInvalidIR
	}
	if vp.Program.Sink == SinkTopKF64 {
		return nil, ErrUnsupported
	}
	p := &vp.Program
	nodes := p.Nodes
	var a x64Asm

	a.loadDisp32(x64R8, x64RDI, offRowCount)
	a.testRR(x64R8, x64R8)
	earlyRet := a.jccRel32(x64CondE)
	a.xorRR(x64RSI, x64RSI)

	loopHead := len(a.b)
	a.xorRR(x64R10, x64R10)
	a.xorRR(x64R11, x64R11)

	for i, n := range nodes {
		if err := a.emitF64Node(i, n); err != nil {
			return nil, err
		}
	}
	if err := a.emitF64Sink(p); err != nil {
		return nil, err
	}

	a.addImm1(x64RSI)
	a.cmpRR(x64RSI, x64R8)
	back := a.jccRel32(x64CondL)
	a.patchRel32(back, loopHead)

	a.patchRel32(earlyRet, len(a.b))
	a.vzeroupper()
	a.emit(0xC3)

	return a.finalize(VerifyAMD64Code, "amd64-f64")
}

func (a *x64Asm) emitF64Projection(p *Program) {
	outOff := uint32(offOutF64Ptr)
	if p.Sink == SinkProjectI64 {
		outOff = uint32(offOutI64Ptr)
	}
	a.loadNode(x64RAX, p.ValueNode)
	a.loadDisp32(x64R9, x64RDI, outOff)
	a.storeIdx8(x64R9, x64RSI, x64RAX)
	a.getNull(x64RAX, p.ValueNode)
	a.testRR(x64RAX, x64RAX)
	isNull := a.jccRel32(x64CondNE)
	a.loadDisp32(x64RAX, x64RDI, offOutCount)
	a.addImm1(x64RAX)
	a.storeDisp32(x64RDI, x64RAX, offOutCount)
	doneProj := a.jmpRel32()
	a.patchRel32(isNull, len(a.b))
	a.loadDisp32(x64R9, x64RDI, offOutNullsPtr)
	a.testRR(x64R9, x64R9)
	noNulls := a.jccRel32(x64CondE)
	a.movRR(x64RCX, x64RSI)
	a.shrImm(x64RCX, 6)
	a.loadIdx8(x64RAX, x64R9, x64RCX)
	a.movImm64(x64RDX, 1)
	a.movRR(x64RCX, x64RSI)
	a.shlCL(x64RDX)
	a.orRR(x64RAX, x64RDX)
	a.movRR(x64RCX, x64RSI)
	a.shrImm(x64RCX, 6)
	a.storeIdx8(x64R9, x64RCX, x64RAX)
	a.patchRel32(noNulls, len(a.b))
	a.patchRel32(doneProj, len(a.b))
}

func (a *x64Asm) emitF64Sink(p *Program) error {
	if p.Sink == SinkProjectI64 || p.Sink == SinkProjectF64 {
		a.emitF64Projection(p)
		return nil
	}
	skipA, skipB, skipVal, skipGrpN, skipGrpR := -1, -1, -1, -1, -1
	if p.FilterNode >= 0 {
		a.getNull(x64RAX, p.FilterNode)
		a.testRR(x64RAX, x64RAX)
		skipA = a.jccRel32(x64CondNE)
		a.loadNode(x64RAX, p.FilterNode)
		a.testRR(x64RAX, x64RAX)
		skipB = a.jccRel32(x64CondE)
	}

	switch p.Sink {
	case SinkCount:
		a.loadDisp32(x64RAX, x64RDI, offOutCount)
		a.addImm1(x64RAX)
		a.storeDisp32(x64RDI, x64RAX, offOutCount)
	case SinkSumI64:
		a.getNull(x64RAX, p.ValueNode)
		a.testRR(x64RAX, x64RAX)
		skipVal = a.jccRel32(x64CondNE)
		a.loadNode(x64RAX, p.ValueNode)
		a.loadDisp32(x64RCX, x64RDI, offOutSum)
		a.addRR(x64RCX, x64RAX)
		a.storeDisp32(x64RDI, x64RCX, offOutSum)
		a.loadDisp32(x64RAX, x64RDI, offOutCount)
		a.addImm1(x64RAX)
		a.storeDisp32(x64RDI, x64RAX, offOutCount)
	case SinkFilterIndices:
		a.loadDisp32(x64RAX, x64RDI, offOutCount)
		a.loadDisp32(x64R9, x64RDI, offOutIndices)
		a.loadDisp32(x64RCX, x64RDI, offRowBase)
		a.addRR(x64RCX, x64RSI)
		a.storeWIdx4(x64R9, x64RAX, x64RCX)
		a.addImm1(x64RAX)
		a.storeDisp32(x64RDI, x64RAX, offOutCount)
	case SinkFilterBitmask:
		a.loadDisp32(x64R9, x64RDI, offOutBitmaskPtr)
		a.movRR(x64RCX, x64RSI)
		a.shrImm(x64RCX, 6)
		a.loadIdx8(x64RAX, x64R9, x64RCX)
		a.movImm64(x64RDX, 1)
		a.movRR(x64RCX, x64RSI)
		a.shlCL(x64RDX)
		a.orRR(x64RAX, x64RDX)
		a.movRR(x64RCX, x64RSI)
		a.shrImm(x64RCX, 6)
		a.storeIdx8(x64R9, x64RCX, x64RAX)
		a.loadDisp32(x64RAX, x64RDI, offOutCount)
		a.addImm1(x64RAX)
		a.storeDisp32(x64RDI, x64RAX, offOutCount)
	case SinkSumF64, SinkMinMaxSumCountF64:
		a.getNull(x64RAX, p.ValueNode)
		a.testRR(x64RAX, x64RAX)
		skipVal = a.jccRel32(x64CondNE)
		a.loadNode(x64RAX, p.ValueNode)
		a.loadDisp32(x64RCX, x64RDI, offOutSum)
		a.vmovqFromGPR(0, x64RCX)
		a.vmovqFromGPR(1, x64RAX)
		a.vaddsd(0, 0, 1)
		a.vmovqToGPR(x64RCX, 0)
		a.storeDisp32(x64RDI, x64RCX, offOutSum)
		if p.Sink == SinkMinMaxSumCountF64 {
			a.emitF64Extremes()
		}
		a.loadDisp32(x64RAX, x64RDI, offOutCount)
		a.addImm1(x64RAX)
		a.storeDisp32(x64RDI, x64RAX, offOutCount)
	case SinkGroupCodeSumF64:
		skipVal, skipGrpN, skipGrpR = a.emitF64Group(p)
	default:
		return ErrUnsupported
	}
	next := len(a.b)
	for _, j := range []int{skipA, skipB, skipVal, skipGrpN, skipGrpR} {
		if j >= 0 {
			a.patchRel32(j, next)
		}
	}
	return nil
}

func (a *x64Asm) emitF64Extremes() {
	a.loadDisp32(x64RCX, x64RDI, offHasMin)
	a.testRR(x64RCX, x64RCX)
	hasM := a.jccRel32(x64CondNE)
	a.storeDisp32(x64RDI, x64RAX, offOutMin)
	a.storeDisp32(x64RDI, x64RAX, offOutMax)
	a.movImm64(x64RCX, 1)
	a.storeDisp32(x64RDI, x64RCX, offHasMin)
	doneM := a.jmpRel32()
	a.patchRel32(hasM, len(a.b))
	a.loadDisp32(x64RCX, x64RDI, offOutMin)
	a.vmovqFromGPR(0, x64RCX)
	a.vcmpsd(0, 1, 0, 1) // 1 < min
	a.vmovqToGPR(x64RDX, 0)
	a.testRR(x64RDX, x64RDX)
	a.cmovCC(x64CondNE, x64RCX, x64RAX)
	a.storeDisp32(x64RDI, x64RCX, offOutMin)
	a.loadDisp32(x64RCX, x64RDI, offOutMax)
	a.vmovqFromGPR(0, x64RCX)
	a.vcmpsd(0, 1, 0, 14) // 1 > max
	a.vmovqToGPR(x64RDX, 0)
	a.testRR(x64RDX, x64RDX)
	a.cmovCC(x64CondNE, x64RCX, x64RAX)
	a.storeDisp32(x64RDI, x64RCX, offOutMax)
	a.patchRel32(doneM, len(a.b))
}

func (a *x64Asm) emitF64Group(p *Program) (skipVal, skipGrpN, skipGrpR int) {
	a.getNull(x64RAX, p.ValueNode)
	a.testRR(x64RAX, x64RAX)
	skipVal = a.jccRel32(x64CondNE)
	gc := uint32(p.GroupCol)
	a.loadDisp32(x64R9, x64RDI, offColNulls+gc*8)
	a.testRR(x64R9, x64R9)
	noGN := a.jccRel32(x64CondE)
	a.movRR(x64RCX, x64RSI)
	a.shrImm(x64RCX, 6)
	a.loadIdx8(x64RAX, x64R9, x64RCX)
	a.movRR(x64RCX, x64RSI)
	a.shrCL(x64RAX)
	a.movImm64(x64RCX, 1)
	a.andRR(x64RAX, x64RCX)
	a.testRR(x64RAX, x64RAX)
	skipGrpN = a.jccRel32(x64CondNE)
	a.patchRel32(noGN, len(a.b))
	a.loadDisp32(x64R9, x64RDI, offCols+gc*8)
	a.loadIdx8(x64RCX, x64R9, x64RSI)
	a.loadDisp32(x64RDX, x64RDI, offMaxGroups)
	a.cmpRR(x64RCX, x64RDX)
	skipGrpR = a.jccRel32(x64CondAE)
	a.loadNode(x64RAX, p.ValueNode)
	a.loadDisp32(x64R9, x64RDI, offGroupSums)
	a.loadIdx8(x64RDX, x64R9, x64RCX)
	a.vmovqFromGPR(0, x64RDX)
	a.vmovqFromGPR(1, x64RAX)
	a.vaddsd(0, 0, 1)
	a.vmovqToGPR(x64RDX, 0)
	a.storeIdx8(x64R9, x64RCX, x64RDX)
	a.loadDisp32(x64R9, x64RDI, offGroupCounts)
	a.loadIdx8(x64RDX, x64R9, x64RCX)
	a.addImm1(x64RDX)
	a.storeIdx8(x64R9, x64RCX, x64RDX)
	a.loadDisp32(x64RAX, x64RDI, offOutCount)
	a.addImm1(x64RAX)
	a.storeDisp32(x64RDI, x64RAX, offOutCount)
	return skipVal, skipGrpN, skipGrpR
}

// EligibleForAMD64F64AVX2 reports whether vp can execute on the 4-wide float64
// AVX2 fast path (YMM0..YMM7 only, zero spills).
func (vp *VerifiedProgram) EligibleForAMD64F64AVX2() bool {
	if vp == nil {
		return false
	}
	p := &vp.Program
	if p.Sink != SinkSumF64 && p.Sink != SinkCount {
		return false
	}
	if len(p.Nodes) > 5 {
		return false
	}
	for _, n := range p.Nodes {
		switch n.Op {
		case OpF64ColRef, OpF64Const, OpF64Add, OpF64Sub, OpF64Mul, OpF64Div,
			OpF64Eq, OpF64Ne, OpF64Lt, OpF64Le, OpF64Gt, OpF64Ge, OpAnd, OpOr:
		default:
			return false
		}
	}
	return true
}

// EmitAMD64F64AVX2 compiles an eligible NOT-NULL float64 program to 4-wide
// AVX2 (YMM0..YMM4 = nodes, YMM5 = scratch, YMM6 = vSum, YMM7 = vCnt) with
// a 1-row scalar tail and mandatory VZEROUPPER before RET.
func (vp *VerifiedProgram) EmitAMD64F64AVX2() ([]byte, error) {
	if !vp.EligibleForAMD64F64AVX2() {
		return nil, ErrUnsupported
	}
	p := &vp.Program
	nodes := p.Nodes
	var a x64Asm

	const (
		rCnt uint8 = x64RAX
		rSum uint8 = x64R10
		yScr uint8 = 5
		ySum uint8 = 6
		yCnt uint8 = 7
	)

	a.loadDisp32(x64R8, x64RDI, offRowCount)
	a.testRR(x64R8, x64R8)
	earlyRet := a.jccRel32(x64CondE)

	a.loadDisp32(rCnt, x64RDI, offOutCount)
	if p.Sink == SinkSumF64 {
		a.loadDisp32(rSum, x64RDI, offOutSum)
	}
	a.xorRR(x64RSI, x64RSI)
	a.vpxor(yCnt, yCnt, yCnt)
	a.vxorpd(ySum, ySum, ySum)

	a.movImm64(x64R9, 4)
	a.cmpRR(x64R8, x64R9)
	skipVec := a.jccRel32(x64CondL)

	for i, n := range nodes {
		if n.Op == OpF64Const {
			a.movImm64(x64RCX, n.Imm)
			a.vmovqFromGPR(uint8(i), x64RCX)
			a.vbroadcastsd(uint8(i), uint8(i))
		}
	}

	vecHead := len(a.b)
	for i, n := range nodes {
		yd := uint8(i)
		switch n.Op {
		case OpF64ColRef:
			a.loadDisp32(x64R9, x64RDI, offF64Cols+uint32(n.Col)*8)
			a.vmovupdLoadSIB(yd, x64R9, x64RSI)
		case OpF64Const:
		case OpF64Add:
			a.vaddpd(yd, uint8(n.A), uint8(n.B))
		case OpF64Sub:
			a.vsubpd(yd, uint8(n.A), uint8(n.B))
		case OpF64Mul:
			a.vmulpd(yd, uint8(n.A), uint8(n.B))
		case OpF64Div:
			a.vdivpd(yd, uint8(n.A), uint8(n.B))
		case OpF64Eq, OpF64Ne, OpF64Lt, OpF64Le, OpF64Gt, OpF64Ge:
			a.vcmppd(yd, uint8(n.A), uint8(n.B), x64F64CmpPred(n.Op))
		case OpAnd:
			a.vpand(yd, uint8(n.A), uint8(n.B))
		case OpOr:
			a.vpor(yd, uint8(n.A), uint8(n.B))
		}
	}

	if p.FilterNode >= 0 {
		yf := uint8(p.FilterNode)
		a.vpsubq(yCnt, yCnt, yf)
		if p.Sink == SinkSumF64 {
			a.vandpd(yScr, yf, uint8(p.ValueNode))
			a.vaddpd(ySum, ySum, yScr)
		}
	} else {
		a.movImm64(x64RCX, 4)
		a.addRR(rCnt, x64RCX)
		if p.Sink == SinkSumF64 {
			a.vaddpd(ySum, ySum, uint8(p.ValueNode))
		}
	}

	a.addImm8(x64RSI, 4)
	a.movRR(x64R9, x64RSI)
	a.addImm8(x64R9, 3)
	a.cmpRR(x64R9, x64R8)
	backVec := a.jccRel32(x64CondL)
	a.patchRel32(backVec, vecHead)

	// Reduce count lanes.
	a.vextracti128(yScr, yCnt, 1)
	a.vpaddq(yCnt, yCnt, yScr)
	a.vpunpckhqdq128(yScr, yCnt, yCnt)
	a.vpaddq(yCnt, yCnt, yScr)
	a.vmovqToGPR(x64RCX, yCnt)
	a.addRR(rCnt, x64RCX)

	if p.Sink == SinkSumF64 {
		a.vextractf128(yScr, ySum, 1)
		a.vaddpd(ySum, ySum, yScr)
		a.vpunpckhqdq128(yScr, ySum, ySum)
		a.vaddsd(ySum, ySum, yScr)
		a.vmovqFromGPR(yScr, rSum)
		a.vaddsd(yScr, yScr, ySum)
		a.vmovqToGPR(rSum, yScr)
	}
	a.patchRel32(skipVec, len(a.b))

	// 1-row scalar tail loop.
	a.cmpRR(x64RSI, x64R8)
	skipTail := a.jccRel32(x64CondGE)
	a.loadDisp32(x64R9, x64RDI, offSpill)
	tailHead := len(a.b)
	for i, n := range nodes {
		off := uint32(i) * 8
		switch n.Op {
		case OpF64ColRef:
			a.loadDisp32(x64RDX, x64RDI, offF64Cols+uint32(n.Col)*8)
			a.movRR(x64R11, x64R9)
			a.movRR(x64R9, x64RDX)
			a.loadIdx8(x64RCX, x64R9, x64RSI)
			a.movRR(x64R9, x64R11)
			a.storeDisp32(x64R9, x64RCX, off)
		case OpF64Const:
			a.movImm64(x64RCX, n.Imm)
			a.storeDisp32(x64R9, x64RCX, off)
		case OpF64Add, OpF64Sub, OpF64Mul, OpF64Div:
			a.loadDisp32(x64RCX, x64R9, uint32(n.A)*8)
			a.loadDisp32(x64RDX, x64R9, uint32(n.B)*8)
			a.vmovqFromGPR(0, x64RCX)
			a.vmovqFromGPR(1, x64RDX)
			switch n.Op {
			case OpF64Add:
				a.vaddsd(0, 0, 1)
			case OpF64Sub:
				a.vsubsd(0, 0, 1)
			case OpF64Mul:
				a.vmulsd(0, 0, 1)
			case OpF64Div:
				a.vdivsd(0, 0, 1)
			}
			a.vmovqToGPR(x64RCX, 0)
			a.storeDisp32(x64R9, x64RCX, off)
		case OpF64Eq, OpF64Ne, OpF64Lt, OpF64Le, OpF64Gt, OpF64Ge:
			a.loadDisp32(x64RCX, x64R9, uint32(n.A)*8)
			a.loadDisp32(x64RDX, x64R9, uint32(n.B)*8)
			a.vmovqFromGPR(0, x64RCX)
			a.vmovqFromGPR(1, x64RDX)
			a.vcmpsd(0, 0, 1, x64F64CmpPred(n.Op))
			a.vmovqToGPR(x64RCX, 0)
			a.storeDisp32(x64R9, x64RCX, off)
		case OpAnd:
			a.loadDisp32(x64RCX, x64R9, uint32(n.A)*8)
			a.loadDisp32(x64RDX, x64R9, uint32(n.B)*8)
			a.andRR(x64RCX, x64RDX)
			a.storeDisp32(x64R9, x64RCX, off)
		case OpOr:
			a.loadDisp32(x64RCX, x64R9, uint32(n.A)*8)
			a.loadDisp32(x64RDX, x64R9, uint32(n.B)*8)
			a.orRR(x64RCX, x64RDX)
			a.storeDisp32(x64R9, x64RCX, off)
		}
	}
	if p.FilterNode >= 0 {
		a.loadDisp32(x64RCX, x64R9, uint32(p.FilterNode)*8)
		a.subRR(rCnt, x64RCX)
		if p.Sink == SinkSumF64 {
			a.loadDisp32(x64RDX, x64R9, uint32(p.ValueNode)*8)
			a.andRR(x64RDX, x64RCX)
			a.vmovqFromGPR(0, rSum)
			a.vmovqFromGPR(1, x64RDX)
			a.vaddsd(0, 0, 1)
			a.vmovqToGPR(rSum, 0)
		}
	} else {
		a.addImm8(rCnt, 1)
		if p.Sink == SinkSumF64 {
			a.loadDisp32(x64RDX, x64R9, uint32(p.ValueNode)*8)
			a.vmovqFromGPR(0, rSum)
			a.vmovqFromGPR(1, x64RDX)
			a.vaddsd(0, 0, 1)
			a.vmovqToGPR(rSum, 0)
		}
	}
	a.addImm8(x64RSI, 1)
	a.cmpRR(x64RSI, x64R8)
	backTail := a.jccRel32(x64CondL)
	a.patchRel32(backTail, tailHead)
	a.patchRel32(skipTail, len(a.b))

	a.storeDisp32(x64RDI, rCnt, offOutCount)
	if p.Sink == SinkSumF64 {
		a.storeDisp32(x64RDI, rSum, offOutSum)
	}
	a.patchRel32(earlyRet, len(a.b))
	a.vzeroupper()
	a.emit(0xC3)

	return a.finalize(VerifyAMD64Code, "amd64-f64-avx2")
}
