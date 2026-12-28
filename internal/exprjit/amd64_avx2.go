package exprjit

import (
	"golang.org/x/sys/cpu"
)

// hostHasAVX2 reports runtime AVX2 availability on amd64 (always false elsewhere).
func hostHasAVX2() bool { return cpu.X86.HasAVX2 }

func (a *x64Asm) addImm8(rd, imm uint8) {
	a.emit(rex(1, 0, 0, rd), 0x83, modrm(3, 0, rd), imm)
}

// Statically verified 4-wide 64-bit AVX2 fast-path emitter for amd64.
// Strictly uses caller-saved vector registers YMM0..YMM7 (never YMM8..YMM15)
// and emits VZEROUPPER (0xC5 0xF8 0x77) before every RET to prevent AVX-SSE
// transition penalties inside the Go runtime.
const (
	x64VZeroUpperB0 byte = 0xC5
	x64VZeroUpperB1 byte = 0xF8
	x64VZeroUpperB2 byte = 0x77

	vexMap0F   uint8 = 1
	vexMap0F38 uint8 = 2
	vexMap0F3A uint8 = 3

	vexPPNone uint8 = 0
	vexPP66   uint8 = 1
	vexPPF3   uint8 = 2
)

// vex3 emits a 3-byte VEX prefix (0xC4) for YMM0..YMM7 and GPRs R0..R15.
func (a *x64Asm) vex3(mmmmm, w, vvvv, l, pp, reg, idx, rm uint8) {
	b1 := (((^(reg >> 3)) & 1) << 7) | (((^(idx >> 3)) & 1) << 6) | (((^(rm >> 3)) & 1) << 5) | (mmmmm & 0x1F)
	b2 := ((w & 1) << 7) | (((^vvvv) & 0x0F) << 3) | ((l & 1) << 2) | (pp & 3)
	a.emit(0xC4, b1, b2)
}

func (a *x64Asm) vzeroupper() {
	a.emit(x64VZeroUpperB0, x64VZeroUpperB1, x64VZeroUpperB2)
}

// vmovdquLoadSIB emits VMOVDQU ymm, [rBase + rIdx*8].
func (a *x64Asm) vmovdquLoadSIB(yd, rBase, rIdx uint8) {
	a.vex3(vexMap0F, 0, 0, 1, vexPPF3, yd, rIdx, rBase)
	a.emit(0x6F, modrm(0, yd, 4), (3<<6)|((rIdx&7)<<3)|(rBase&7))
}

// vmovqFromGPR emits VMOVQ xmm, r64.
func (a *x64Asm) vmovqFromGPR(xd, rs uint8) {
	a.vex3(vexMap0F, 1, 0, 0, vexPP66, xd, 0, rs)
	a.emit(0x6E, modrm(3, xd, rs))
}

// vmovqToGPR emits VMOVQ r64, xmm (note: xmm in modrm.reg, gpr in modrm.rm).
func (a *x64Asm) vmovqToGPR(rd, xs uint8) {
	a.vex3(vexMap0F, 1, 0, 0, vexPP66, xs, 0, rd)
	a.emit(0x7E, modrm(3, xs, rd))
}

// vpbroadcastq emits VPBROADCASTQ ymm, xmm.
func (a *x64Asm) vpbroadcastq(yd, xm uint8) {
	a.vex3(vexMap0F38, 0, 0, 1, vexPP66, yd, 0, xm)
	a.emit(0x59, modrm(3, yd, xm))
}

func (a *x64Asm) vpaddq(yd, yn, ym uint8) {
	a.vex3(vexMap0F, 0, yn, 1, vexPP66, yd, 0, ym)
	a.emit(0xD4, modrm(3, yd, ym))
}
func (a *x64Asm) vpsubq(yd, yn, ym uint8) {
	a.vex3(vexMap0F, 0, yn, 1, vexPP66, yd, 0, ym)
	a.emit(0xFB, modrm(3, yd, ym))
}
func (a *x64Asm) vpand(yd, yn, ym uint8) {
	a.vex3(vexMap0F, 0, yn, 1, vexPP66, yd, 0, ym)
	a.emit(0xDB, modrm(3, yd, ym))
}
func (a *x64Asm) vpor(yd, yn, ym uint8) {
	a.vex3(vexMap0F, 0, yn, 1, vexPP66, yd, 0, ym)
	a.emit(0xEB, modrm(3, yd, ym))
}
func (a *x64Asm) vpxor(yd, yn, ym uint8) {
	a.vex3(vexMap0F, 0, yn, 1, vexPP66, yd, 0, ym)
	a.emit(0xEF, modrm(3, yd, ym))
}
func (a *x64Asm) vpcmpeqq(yd, yn, ym uint8) {
	a.vex3(vexMap0F38, 0, yn, 1, vexPP66, yd, 0, ym)
	a.emit(0x29, modrm(3, yd, ym))
}
func (a *x64Asm) vpcmpgtq(yd, yn, ym uint8) {
	a.vex3(vexMap0F38, 0, yn, 1, vexPP66, yd, 0, ym)
	a.emit(0x37, modrm(3, yd, ym))
}

// vpblendvb emits VPBLENDVB yd, yn(false), ym(true), mask.
func (a *x64Asm) vpblendvb(yd, yn, ym, mask uint8) {
	a.vex3(vexMap0F3A, 0, yn, 1, vexPP66, yd, 0, ym)
	a.emit(0x4C, modrm(3, yd, ym), (mask&0xF)<<4)
}

// vextracti128 emits VEXTRACTI128 xd, ys, imm8 (note: ys in modrm.reg, xd in modrm.rm).
func (a *x64Asm) vextracti128(xd, ys, imm uint8) {
	a.vex3(vexMap0F3A, 0, 0, 1, vexPP66, ys, 0, xd)
	a.emit(0x39, modrm(3, ys, xd), imm&1)
}

// vpunpckhqdq128 emits VPUNPCKHQDQ xd, xn, xm (128-bit lane copy when xn == xm).
func (a *x64Asm) vpunpckhqdq128(xd, xn, xm uint8) {
	a.vex3(vexMap0F, 0, xn, 0, vexPP66, xd, 0, xm)
	a.emit(0x6D, modrm(3, xd, xm))
}

// EligibleForAMD64AVX2 reports whether vp can execute on the 4-wide AVX2
// YMM0..YMM7 zero-spill fast path.
func (vp *VerifiedProgram) EligibleForAMD64AVX2() bool {
	if vp == nil {
		return false
	}
	p := &vp.Program
	if p.Sink != SinkCount && p.Sink != SinkSumI64 {
		return false
	}
	if len(p.Nodes) > 5 {
		return false
	}
	for _, n := range p.Nodes {
		switch n.Op {
		case OpColRef, OpConstI64, OpNeg, OpAdd, OpSub, OpBitAnd, OpBitOr, OpBitXor,
			OpEq, OpNe, OpLt, OpLe, OpGt, OpGe, OpAnd, OpOr, OpNot, OpSelect,
			OpIsDistinctFrom, OpCoalesce:
		default:
			return false
		}
	}
	return true
}

// EmitAMD64AVX2 compiles an eligible NOT-NULL VerifiedProgram into a verified
// 4-wide 64-bit AVX2 loop using strictly YMM0..YMM7 (YMM0..YMM4 = nodes,
// YMM5 = scratch, YMM6 = vSum, YMM7 = vCnt) with a 1-row scalar tail and
// mandatory VZEROUPPER before RET.
func (vp *VerifiedProgram) EmitAMD64AVX2() ([]byte, error) {
	if !vp.EligibleForAMD64AVX2() {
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
	if p.Sink == SinkSumI64 {
		a.loadDisp32(rSum, x64RDI, offOutSum)
	}
	a.xorRR(x64RSI, x64RSI) // rowIdx = 0
	a.vpxor(yCnt, yCnt, yCnt)
	if p.Sink == SinkSumI64 {
		a.vpxor(ySum, ySum, ySum)
	}

	// Skip 4-wide vector loop when RowCount < 4.
	a.movImm64(x64R9, 4)
	a.cmpRR(x64R8, x64R9)
	skipVec := a.jccRel32(x64CondL)

	// Pre-broadcast OpConstI64 nodes into their permanent YMM0..YMM4 slots.
	for i, n := range nodes {
		if n.Op == OpConstI64 {
			a.movImm64(x64RCX, n.Imm)
			a.vmovqFromGPR(uint8(i), x64RCX)
			a.vpbroadcastq(uint8(i), uint8(i))
		}
	}

	vecHead := len(a.b)
	for i, n := range nodes {
		yd := uint8(i)
		switch n.Op {
		case OpColRef:
			a.loadDisp32(x64R9, x64RDI, offCols+uint32(n.Col)*8)
			a.vmovdquLoadSIB(yd, x64R9, x64RSI)
		case OpConstI64:
			// Already broadcast before loop entry.
		case OpNeg:
			a.vpxor(yScr, yScr, yScr)
			a.vpsubq(yd, yScr, uint8(n.A))
		case OpCoalesce:
			if yd != uint8(n.A) {
				a.vpor(yd, uint8(n.A), uint8(n.A))
			}
		case OpAdd:
			a.vpaddq(yd, uint8(n.A), uint8(n.B))
		case OpSub:
			a.vpsubq(yd, uint8(n.A), uint8(n.B))
		case OpBitAnd, OpAnd:
			a.vpand(yd, uint8(n.A), uint8(n.B))
		case OpBitOr, OpOr:
			a.vpor(yd, uint8(n.A), uint8(n.B))
		case OpBitXor:
			a.vpxor(yd, uint8(n.A), uint8(n.B))
		case OpNot:
			a.vpcmpeqq(yScr, yScr, yScr)
			a.vpxor(yd, uint8(n.A), yScr)
		case OpEq:
			a.vpcmpeqq(yd, uint8(n.A), uint8(n.B))
		case OpNe, OpIsDistinctFrom:
			a.vpcmpeqq(yd, uint8(n.A), uint8(n.B))
			a.vpcmpeqq(yScr, yScr, yScr)
			a.vpxor(yd, yd, yScr)
		case OpGt:
			a.vpcmpgtq(yd, uint8(n.A), uint8(n.B))
		case OpLt:
			a.vpcmpgtq(yd, uint8(n.B), uint8(n.A))
		case OpLe:
			a.vpcmpgtq(yd, uint8(n.A), uint8(n.B))
			a.vpcmpeqq(yScr, yScr, yScr)
			a.vpxor(yd, yd, yScr)
		case OpGe:
			a.vpcmpgtq(yd, uint8(n.B), uint8(n.A))
			a.vpcmpeqq(yScr, yScr, yScr)
			a.vpxor(yd, yd, yScr)
		case OpSelect:
			// VPBLENDVB yd, yn(C=false), ym(B=true), mask(A)
			a.vpblendvb(yd, uint8(n.C), uint8(n.B), uint8(n.A))
		}
	}

	if p.FilterNode >= 0 {
		yf := uint8(p.FilterNode)
		// True lanes hold -1, so subtracting adds +1 per matching row.
		a.vpsubq(yCnt, yCnt, yf)
		if p.Sink == SinkSumI64 {
			a.vpand(yScr, yf, uint8(p.ValueNode))
			a.vpaddq(ySum, ySum, yScr)
		}
	} else {
		a.movImm64(x64RCX, 4)
		a.addRR(rCnt, x64RCX)
		if p.Sink == SinkSumI64 {
			a.vpaddq(ySum, ySum, uint8(p.ValueNode))
		}
	}

	// Verified 4-row loop advance: ADD RSI, 4; MOV R9, RSI; ADD R9, 3; CMP R9, R8; JL vecHead
	a.addImm8(x64RSI, 4)
	a.movRR(x64R9, x64RSI)
	a.addImm8(x64R9, 3)
	a.cmpRR(x64R9, x64R8)
	backVec := a.jccRel32(x64CondL)
	a.patchRel32(backVec, vecHead)

	// Horizontal reduce 4x64-bit lanes of yCnt (and ySum) using yScr.
	reduceYMM := func(srcY, dstGPR uint8) {
		a.vextracti128(yScr, srcY, 1) // yScr.lo128 = srcY.hi128
		a.vpaddq(srcY, srcY, yScr)    // low 2 lanes hold pair sums
		a.vpunpckhqdq128(yScr, srcY, srcY)
		a.vpaddq(srcY, srcY, yScr)
		a.vmovqToGPR(x64RCX, srcY)
		a.addRR(dstGPR, x64RCX)
	}
	reduceYMM(yCnt, rCnt)
	if p.Sink == SinkSumI64 {
		reduceYMM(ySum, rSum)
	}
	a.patchRel32(skipVec, len(a.b))

	// 1-row scalar tail loop for RowCount % 4 != 0.
	a.cmpRR(x64RSI, x64R8)
	skipTail := a.jccRel32(x64CondGE)
	// Hoist spill base into R9 for node temps (<= 5 nodes -> 40 bytes).
	a.loadDisp32(x64R9, x64RDI, offSpill)
	tailHead := len(a.b)
	for i, n := range nodes {
		off := uint32(i) * 8
		switch n.Op {
		case OpColRef:
			a.loadDisp32(x64RDX, x64RDI, offCols+uint32(n.Col)*8)
			a.movRR(x64R11, x64R9)
			a.movRR(x64R9, x64RDX)
			a.loadIdx8(x64RCX, x64R9, x64RSI)
			a.movRR(x64R9, x64R11)
			a.storeDisp32(x64R9, x64RCX, off)
		case OpConstI64:
			a.movImm64(x64RCX, n.Imm)
			a.storeDisp32(x64R9, x64RCX, off)
		case OpNeg:
			a.loadDisp32(x64RCX, x64R9, uint32(n.A)*8)
			a.negR(x64RCX)
			a.storeDisp32(x64R9, x64RCX, off)
		case OpCoalesce:
			a.loadDisp32(x64RCX, x64R9, uint32(n.A)*8)
			a.storeDisp32(x64R9, x64RCX, off)
		case OpAdd:
			a.loadDisp32(x64RCX, x64R9, uint32(n.A)*8)
			a.loadDisp32(x64RDX, x64R9, uint32(n.B)*8)
			a.addRR(x64RCX, x64RDX)
			a.storeDisp32(x64R9, x64RCX, off)
		case OpSub:
			a.loadDisp32(x64RCX, x64R9, uint32(n.A)*8)
			a.loadDisp32(x64RDX, x64R9, uint32(n.B)*8)
			a.subRR(x64RCX, x64RDX)
			a.storeDisp32(x64R9, x64RCX, off)
		case OpBitAnd, OpAnd:
			a.loadDisp32(x64RCX, x64R9, uint32(n.A)*8)
			a.loadDisp32(x64RDX, x64R9, uint32(n.B)*8)
			a.andRR(x64RCX, x64RDX)
			a.storeDisp32(x64R9, x64RCX, off)
		case OpBitOr, OpOr:
			a.loadDisp32(x64RCX, x64R9, uint32(n.A)*8)
			a.loadDisp32(x64RDX, x64R9, uint32(n.B)*8)
			a.orRR(x64RCX, x64RDX)
			a.storeDisp32(x64R9, x64RCX, off)
		case OpBitXor:
			a.loadDisp32(x64RCX, x64R9, uint32(n.A)*8)
			a.loadDisp32(x64RDX, x64R9, uint32(n.B)*8)
			a.xorRR(x64RCX, x64RDX)
			a.storeDisp32(x64R9, x64RCX, off)
		case OpNot:
			a.loadDisp32(x64RCX, x64R9, uint32(n.A)*8)
			a.movImm64(x64RDX, -1)
			a.xorRR(x64RCX, x64RDX)
			a.storeDisp32(x64R9, x64RCX, off)
		case OpEq, OpNe, OpLt, OpLe, OpGt, OpGe, OpIsDistinctFrom:
			a.loadDisp32(x64RCX, x64R9, uint32(n.A)*8)
			a.loadDisp32(x64RDX, x64R9, uint32(n.B)*8)
			a.cmpRR(x64RCX, x64RDX)
			cond := x64CondE
			switch n.Op {
			case OpNe, OpIsDistinctFrom:
				cond = x64CondNE
			case OpLt:
				cond = x64CondL
			case OpLe:
				cond = x64CondLE
			case OpGt:
				cond = x64CondG
			case OpGe:
				cond = x64CondGE
			}
			a.setCC(cond, x64RCX)
			a.negR(x64RCX) // -1 / 0 mask convention
			a.storeDisp32(x64R9, x64RCX, off)
		case OpSelect:
			a.loadDisp32(x64RCX, x64R9, uint32(n.A)*8)
			a.loadDisp32(x64RDX, x64R9, uint32(n.B)*8)
			a.loadDisp32(x64R11, x64R9, uint32(n.C)*8)
			a.testRR(x64RCX, x64RCX)
			a.cmovCC(x64CondNE, x64R11, x64RDX)
			a.storeDisp32(x64R9, x64R11, off)
		}
	}
	if p.FilterNode >= 0 {
		a.loadDisp32(x64RCX, x64R9, uint32(p.FilterNode)*8)
		a.subRR(rCnt, x64RCX)
		if p.Sink == SinkSumI64 {
			a.loadDisp32(x64RDX, x64R9, uint32(p.ValueNode)*8)
			a.andRR(x64RDX, x64RCX)
			a.addRR(rSum, x64RDX)
		}
	} else {
		a.addImm8(rCnt, 1)
		if p.Sink == SinkSumI64 {
			a.loadDisp32(x64RDX, x64R9, uint32(p.ValueNode)*8)
			a.addRR(rSum, x64RDX)
		}
	}
	a.addImm8(x64RSI, 1)
	a.cmpRR(x64RSI, x64R8)
	backTail := a.jccRel32(x64CondL)
	a.patchRel32(backTail, tailHead)
	a.patchRel32(skipTail, len(a.b))

	// Epilogue: store accumulators, mandatory VZEROUPPER, RET.
	a.storeDisp32(x64RDI, rCnt, offOutCount)
	if p.Sink == SinkSumI64 {
		a.storeDisp32(x64RDI, rSum, offOutSum)
	}
	a.patchRel32(earlyRet, len(a.b))
	a.vzeroupper()
	a.emit(0xC3)

	return a.finalize(VerifyAMD64Code, "avx2")
}
