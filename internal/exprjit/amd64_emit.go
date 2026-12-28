package exprjit

import (
	"encoding/binary"
	"fmt"
	"math"
)

// AMD64 register discipline (only caller-saved {RAX, RCX, RDX, RSI, RDI, R8..R11}):
//
//	RDI = argsPtr (*batchArgs, immutable)
//	RSI = rowIdx (loop counter, strictly incremented by 1)
//	R8  = rowCount (loop bound)
//	RAX, RCX, RDX, R9, R10, R11 = scratch / ALU
//
// Forbidden: RSP(4), RBP(5), RBX(3), R12, R13, R14(g), R15(zero).
const (
	x64RAX uint8 = 0
	x64RCX uint8 = 1
	x64RDX uint8 = 2
	x64RSI uint8 = 6
	x64RDI uint8 = 7
	x64R8  uint8 = 8
	x64R9  uint8 = 9
	x64R10 uint8 = 10
	x64R11 uint8 = 11

	x64CondBE uint8 = 0x6
	x64CondE  uint8 = 0x4
	x64CondNE uint8 = 0x5
	x64CondB  uint8 = 0x2
	x64CondAE uint8 = 0x3
	x64CondL  uint8 = 0xC
	x64CondGE uint8 = 0xD
	x64CondLE uint8 = 0xE
	x64CondG  uint8 = 0xF
)

type x64Asm struct {
	b []byte
}

func rex(w, r, x, b uint8) byte {
	return 0x40 | (w << 3) | ((r >> 3) << 2) | ((x >> 3) << 1) | (b >> 3)
}
func modrm(mod, reg, rm uint8) byte {
	return (mod << 6) | ((reg & 7) << 3) | (rm & 7)
}

func (a *x64Asm) finalize(verify func([]byte) error, label string) ([]byte, error) {
	if err := verify(a.b); err != nil {
		if label == "" {
			return nil, err
		}
		return nil, fmt.Errorf("%w (%s, bytes=%d)", err, label, len(a.b))
	}
	return a.b, nil
}

func (a *x64Asm) emit(xs ...byte)  { a.b = append(a.b, xs...) }
func (a *x64Asm) emitU32(v uint32) { a.b = binary.LittleEndian.AppendUint32(a.b, v) }
func (a *x64Asm) emitU64(v uint64) { a.b = binary.LittleEndian.AppendUint64(a.b, v) }

func (a *x64Asm) movImm64(rd uint8, v int64) {
	a.emit(rex(1, 0, 0, rd), 0xB8+(rd&7))
	a.emitU64(uint64(v))
}
func (a *x64Asm) movRR(rd, rs uint8) {
	a.emit(rex(1, rs, 0, rd), 0x89, modrm(3, rs, rd))
}
func (a *x64Asm) addRR(rd, rs uint8) { a.emit(rex(1, rs, 0, rd), 0x01, modrm(3, rs, rd)) }
func (a *x64Asm) subRR(rd, rs uint8) { a.emit(rex(1, rs, 0, rd), 0x29, modrm(3, rs, rd)) }
func (a *x64Asm) imulRR(rd, rs uint8) {
	a.emit(rex(1, rd, 0, rs), 0x0F, 0xAF, modrm(3, rd, rs))
}
func (a *x64Asm) andRR(rd, rs uint8)  { a.emit(rex(1, rs, 0, rd), 0x21, modrm(3, rs, rd)) }
func (a *x64Asm) orRR(rd, rs uint8)   { a.emit(rex(1, rs, 0, rd), 0x09, modrm(3, rs, rd)) }
func (a *x64Asm) xorRR(rd, rs uint8)  { a.emit(rex(1, rs, 0, rd), 0x31, modrm(3, rs, rd)) }
func (a *x64Asm) cmpRR(rn, rm uint8)  { a.emit(rex(1, rm, 0, rn), 0x39, modrm(3, rm, rn)) }
func (a *x64Asm) negR(rd uint8)       { a.emit(rex(1, 0, 0, rd), 0xF7, modrm(3, 3, rd)) }
func (a *x64Asm) imul1R(rm uint8)     { a.emit(rex(1, 0, 0, rm), 0xF7, modrm(3, 5, rm)) } // RDX:RAX = signed(RAX*rm)
func (a *x64Asm) sraiImm(rd, s uint8) { a.emit(rex(1, 0, 0, rd), 0xC1, modrm(3, 7, rd), s&63) }
func (a *x64Asm) emitMagicDivMod(rd uint8, d int64, isMod bool) {
	// Input x in RAX; preserves x in R9? No, use RCX? Wait: x in R9!
	// Caller loads x into RAX before calling. Output in rd (RAX or caller dst).
	if d == 1 {
		if isMod {
			a.xorRR(rd, rd)
		} else if rd != x64RAX {
			a.movRR(rd, x64RAX)
		}
		return
	}
	if d == -1 {
		if isMod {
			a.xorRR(rd, rd)
		} else {
			a.negR(x64RAX)
			if rd != x64RAX {
				a.movRR(rd, x64RAX)
			}
		}
		return
	}
	if d == math.MinInt64 {
		a.movImm64(x64RCX, math.MinInt64)
		a.cmpRR(x64RAX, x64RCX)
		if isMod {
			a.movImm64(x64RDX, 0)
			a.cmovCC(x64CondE, x64RAX, x64RDX)
			if rd != x64RAX {
				a.movRR(rd, x64RAX)
			}
		} else {
			a.setCC(x64CondE, rd)
		}
		return
	}
	md := ComputeMagicDiv64(d)
	a.movRR(x64R9, x64RAX) // stash x in R9
	a.movImm64(x64RCX, md.Magic)
	a.imul1R(x64RCX) // RDX = mulhi_signed(x, magic)
	if md.AddSub == 1 {
		a.addRR(x64RDX, x64R9)
	}
	if md.Shift > 0 {
		a.sraiImm(x64RDX, md.Shift)
	}
	a.movRR(x64RAX, x64RDX)
	a.shrImm(x64RAX, 63)
	a.addRR(x64RDX, x64RAX) // q in RDX
	if md.Negate {
		a.negR(x64RDX)
	}
	if isMod {
		a.movImm64(x64RCX, d)
		a.imulRR(x64RDX, x64RCX)
		a.movRR(x64RAX, x64R9)
		a.subRR(x64RAX, x64RDX)
		if rd != x64RAX {
			a.movRR(rd, x64RAX)
		}
	} else if rd != x64RDX {
		a.movRR(rd, x64RDX)
	}
}
func (a *x64Asm) shlCL(rd uint8)     { a.emit(rex(1, 0, 0, rd), 0xD3, modrm(3, 4, rd)) }
func (a *x64Asm) sarCL(rd uint8)     { a.emit(rex(1, 0, 0, rd), 0xD3, modrm(3, 7, rd)) }
func (a *x64Asm) shrCL(rd uint8)     { a.emit(rex(1, 0, 0, rd), 0xD3, modrm(3, 5, rd)) }
func (a *x64Asm) shlImm(rd, s uint8) { a.emit(rex(1, 0, 0, rd), 0xC1, modrm(3, 4, rd), s&63) }
func (a *x64Asm) sarImm(rd, s uint8) { a.emit(rex(1, 0, 0, rd), 0xC1, modrm(3, 7, rd), s&63) }
func (a *x64Asm) shrImm(rd, s uint8) { a.emit(rex(1, 0, 0, rd), 0xC1, modrm(3, 5, rd), s&63) }
func (a *x64Asm) addImm1(rd uint8)   { a.emit(rex(1, 0, 0, rd), 0x83, modrm(3, 0, rd), 1) }
func (a *x64Asm) testRR(rn, rm uint8) {
	a.emit(rex(1, rm, 0, rn), 0x85, modrm(3, rm, rn))
}
func (a *x64Asm) setCC(cond, rd uint8) {
	a.emit(rex(0, 0, 0, rd), 0x0F, 0x90|cond, modrm(3, 0, rd))
	a.emit(rex(0, rd, 0, rd), 0x0F, 0xB6, modrm(3, rd, rd)) // movzx rd32, rd8
}
func (a *x64Asm) cmovCC(cond, rd, rs uint8) {
	a.emit(rex(1, rd, 0, rs), 0x0F, 0x40|cond, modrm(3, rd, rs))
}
func (a *x64Asm) loadDisp32(rd, base uint8, disp uint32) {
	a.emit(rex(1, rd, 0, base), 0x8B, modrm(2, rd, base))
	a.emitU32(disp)
}
func (a *x64Asm) storeDisp32(base, rs uint8, disp uint32) {
	a.emit(rex(1, rs, 0, base), 0x89, modrm(2, rs, base))
	a.emitU32(disp)
}
func (a *x64Asm) loadIdx8(rd, base, idx uint8) {
	a.emit(rex(1, rd, idx, base), 0x8B, modrm(0, rd, 4), (3<<6)|((idx&7)<<3)|(base&7))
}
func (a *x64Asm) storeIdx8(base, idx, rs uint8) {
	a.emit(rex(1, rs, idx, base), 0x89, modrm(0, rs, 4), (3<<6)|((idx&7)<<3)|(base&7))
}
func (a *x64Asm) storeWIdx4(base, idx, rs uint8) {
	a.emit(rex(0, rs, idx, base), 0x89, modrm(0, rs, 4), (2<<6)|((idx&7)<<3)|(base&7))
}
func (a *x64Asm) jccRel32(cond uint8) int {
	a.emit(0x0F, 0x80|cond)
	pos := len(a.b)
	a.emitU32(0)
	return pos
}
func (a *x64Asm) jmpRel32() int {
	a.emit(0xE9)
	pos := len(a.b)
	a.emitU32(0)
	return pos
}
func (a *x64Asm) patchRel32(dispPos, target int) {
	binary.LittleEndian.PutUint32(a.b[dispPos:dispPos+4], uint32(int32(target-(dispPos+4))))
}

// EmitAMD64 compiles a statically verified Program into verified AMD64 machine code.
// Uses spill slots inside args.Spill for node values and R10/R11 for 3VL null masks
// so every verified DAG up to MaxOps=128 executes cleanly within caller-saved regs.
func (vp *VerifiedProgram) EmitAMD64() ([]byte, error) {
	if vp == nil {
		return nil, ErrInvalidIR
	}
	p := &vp.Program
	nodes := p.Nodes
	var a x64Asm

	getNull := func(dst uint8, nodeIdx int) {
		if dst == x64RDX {
			panic("exprjit: getNull dst must not be RDX")
		}
		if nodeIdx < 64 {
			a.movRR(dst, x64R10)
			a.shrImm(dst, uint8(nodeIdx))
		} else {
			a.movRR(dst, x64R11)
			a.shrImm(dst, uint8(nodeIdx-64))
		}
		a.movImm64(x64RDX, 1)
		a.andRR(dst, x64RDX)
	}
	setNullBit := func(nodeIdx int, src uint8) {
		bit := uint8(nodeIdx & 63)
		// Clear old bit using RCX/RDX, then set bit if src != 0.
		a.movRR(x64RCX, src)
		a.movImm64(x64RDX, 1)
		a.andRR(x64RCX, x64RDX)
		a.movRR(x64RDX, x64RCX)
		a.movImm64(x64RCX, int64(bit))
		a.shlCL(x64RDX)
		if nodeIdx < 64 {
			a.orRR(x64R10, x64RDX)
		} else {
			a.orRR(x64R11, x64RDX)
		}
	}
	loadNode := func(dst uint8, nodeIdx int) {
		a.loadDisp32(x64R9, x64RDI, offSpill)
		a.loadDisp32(dst, x64R9, uint32(nodeIdx*8))
	}
	storeNode := func(nodeIdx int, src uint8) {
		a.loadDisp32(x64R9, x64RDI, offSpill)
		a.storeDisp32(x64R9, src, uint32(nodeIdx*8))
	}

	// Prologue: load rowCount into R8; exit if 0.
	a.loadDisp32(x64R8, x64RDI, offRowCount)
	a.testRR(x64R8, x64R8)
	earlyRet := a.jccRel32(x64CondE)
	a.xorRR(x64RSI, x64RSI)

	loopHead := len(a.b)
	a.xorRR(x64R10, x64R10)
	a.xorRR(x64R11, x64R11)

	for i, n := range nodes {
		switch n.Op {
		case OpColRef:
			c := uint32(n.Col)
			a.loadDisp32(x64R9, x64RDI, offCols+c*8)
			a.loadIdx8(x64RAX, x64R9, x64RSI)
			storeNode(i, x64RAX)
			a.loadDisp32(x64R9, x64RDI, offColNulls+c*8)
			a.testRR(x64R9, x64R9)
			skipNull := a.jccRel32(x64CondE)
			a.movRR(x64RCX, x64RSI)
			a.shrImm(x64RCX, 6)
			a.loadIdx8(x64RAX, x64R9, x64RCX)
			a.movRR(x64RCX, x64RSI)
			a.shrCL(x64RAX)
			setNullBit(i, x64RAX)
			a.patchRel32(skipNull, len(a.b))
		case OpConstI64:
			a.movImm64(x64RAX, n.Imm)
			storeNode(i, x64RAX)
		case OpNeg:
			loadNode(x64RAX, int(n.A))
			a.negR(x64RAX)
			storeNode(i, x64RAX)
			getNull(x64RAX, int(n.A))
			setNullBit(i, x64RAX)
		case OpAbs:
			loadNode(x64RAX, int(n.A))
			a.movRR(x64RDX, x64RAX)
			a.negR(x64RDX)
			a.testRR(x64RAX, x64RAX)
			a.cmovCC(x64CondL, x64RAX, x64RDX)
			storeNode(i, x64RAX)
			getNull(x64RAX, int(n.A))
			setNullBit(i, x64RAX)
		case OpAdd, OpSub, OpMul, OpBitAnd, OpBitOr, OpBitXor, OpShl, OpShr:
			loadNode(x64RAX, int(n.A))
			loadNode(x64RCX, int(n.B))
			switch n.Op {
			case OpAdd:
				a.addRR(x64RAX, x64RCX)
			case OpSub:
				a.subRR(x64RAX, x64RCX)
			case OpMul:
				a.imulRR(x64RAX, x64RCX)
			case OpBitAnd:
				a.andRR(x64RAX, x64RCX)
			case OpBitOr:
				a.orRR(x64RAX, x64RCX)
			case OpBitXor:
				a.xorRR(x64RAX, x64RCX)
			case OpShl:
				a.shlCL(x64RAX)
			case OpShr:
				a.sarCL(x64RAX)
			}
			storeNode(i, x64RAX)
			getNull(x64RAX, int(n.A))
			getNull(x64RCX, int(n.B))
			a.orRR(x64RAX, x64RCX)
			setNullBit(i, x64RAX)
		case OpEq, OpNe, OpLt, OpLe, OpGt, OpGe:
			loadNode(x64RAX, int(n.A))
			loadNode(x64RCX, int(n.B))
			a.cmpRR(x64RAX, x64RCX)
			cond := map[Op]uint8{OpEq: x64CondE, OpNe: x64CondNE, OpLt: x64CondL, OpLe: x64CondLE, OpGt: x64CondG, OpGe: x64CondGE}[n.Op]
			a.setCC(cond, x64RAX)
			storeNode(i, x64RAX)
			getNull(x64RAX, int(n.A))
			getNull(x64RCX, int(n.B))
			a.orRR(x64RAX, x64RCX)
			setNullBit(i, x64RAX)
		case OpBetween:
			loadNode(x64RAX, int(n.A))
			loadNode(x64RCX, int(n.B))
			a.cmpRR(x64RAX, x64RCX)
			a.setCC(x64CondGE, x64RDX)
			loadNode(x64RCX, int(n.C))
			a.cmpRR(x64RAX, x64RCX)
			a.setCC(x64CondLE, x64RAX)
			a.andRR(x64RAX, x64RDX)
			storeNode(i, x64RAX)
			getNull(x64RAX, int(n.A))
			getNull(x64RCX, int(n.B))
			a.orRR(x64RAX, x64RCX)
			getNull(x64RCX, int(n.C))
			a.orRR(x64RAX, x64RCX)
			setNullBit(i, x64RAX)
		case OpNot:
			loadNode(x64RAX, int(n.A))
			a.movImm64(x64RDX, 1)
			a.xorRR(x64RAX, x64RDX)
			storeNode(i, x64RAX)
			getNull(x64RAX, int(n.A))
			setNullBit(i, x64RAX)
		case OpAnd:
			loadNode(x64RAX, int(n.A))
			loadNode(x64RCX, int(n.B))
			a.andRR(x64RAX, x64RCX)
			storeNode(i, x64RAX)
			getNull(x64RAX, int(n.A))
			getNull(x64RCX, int(n.B))
			a.orRR(x64RAX, x64RCX)
			a.testRR(x64RAX, x64RAX)
			noNull := a.jccRel32(x64CondE)
			// Either operand is NULL: check if either is non-null FALSE.
			loadNode(x64RAX, int(n.A))
			getNull(x64RCX, int(n.A))
			a.orRR(x64RAX, x64RCX)
			a.testRR(x64RAX, x64RAX)
			isFalseA := a.jccRel32(x64CondE)
			loadNode(x64RAX, int(n.B))
			getNull(x64RCX, int(n.B))
			a.orRR(x64RAX, x64RCX)
			a.testRR(x64RAX, x64RAX)
			isFalseB := a.jccRel32(x64CondE)
			a.xorRR(x64RAX, x64RAX)
			storeNode(i, x64RAX)
			a.movImm64(x64RAX, 1)
			setNullBit(i, x64RAX)
			endAnd := a.jmpRel32()
			a.patchRel32(isFalseA, len(a.b))
			a.patchRel32(isFalseB, len(a.b))
			a.xorRR(x64RAX, x64RAX)
			storeNode(i, x64RAX)
			a.patchRel32(noNull, len(a.b))
			a.patchRel32(endAnd, len(a.b))
		case OpOr:
			loadNode(x64RAX, int(n.A))
			getNull(x64RCX, int(n.A))
			a.testRR(x64RCX, x64RCX)
			a.movImm64(x64RDX, 0)
			a.cmovCC(x64CondNE, x64RAX, x64RDX)
			storeNode(i, x64RAX)
			loadNode(x64RAX, int(n.B))
			getNull(x64RCX, int(n.B))
			a.testRR(x64RCX, x64RCX)
			// Restore RDX = 0 because getNull overwrote RDX with 1.
			a.movImm64(x64RDX, 0)
			a.cmovCC(x64CondNE, x64RAX, x64RDX)
			loadNode(x64RCX, i)
			a.orRR(x64RAX, x64RCX)
			storeNode(i, x64RAX)
			a.testRR(x64RAX, x64RAX)
			isTrue := a.jccRel32(x64CondNE)
			getNull(x64RAX, int(n.A))
			getNull(x64RCX, int(n.B))
			a.orRR(x64RAX, x64RCX)
			setNullBit(i, x64RAX)
			a.patchRel32(isTrue, len(a.b))
		case OpSelect:
			loadNode(x64RAX, int(n.A))
			getNull(x64RCX, int(n.A))
			a.testRR(x64RCX, x64RCX)
			a.movImm64(x64RDX, 0)
			a.cmovCC(x64CondNE, x64RAX, x64RDX)
			a.testRR(x64RAX, x64RAX)
			loadNode(x64RAX, int(n.B))
			loadNode(x64RCX, int(n.C))
			a.cmovCC(x64CondE, x64RAX, x64RCX)
			storeNode(i, x64RAX)
			// Stash effective condition (!nullA && valA!=0) in R9 because
			// getNull clobbers RDX and ZF.
			loadNode(x64RAX, int(n.A))
			getNull(x64RCX, int(n.A))
			a.testRR(x64RCX, x64RCX)
			a.movImm64(x64RDX, 0)
			a.cmovCC(x64CondNE, x64RAX, x64RDX)
			a.movRR(x64R9, x64RAX)
			getNull(x64RAX, int(n.B))
			getNull(x64RCX, int(n.C))
			a.testRR(x64R9, x64R9)
			a.cmovCC(x64CondE, x64RAX, x64RCX)
			setNullBit(i, x64RAX)
		case OpCoalesce:
			getNull(x64RAX, int(n.A))
			a.testRR(x64RAX, x64RAX)
			loadNode(x64RAX, int(n.A))
			loadNode(x64RCX, int(n.B))
			a.cmovCC(x64CondNE, x64RAX, x64RCX)
			storeNode(i, x64RAX)
			// COALESCE(A, B) is NULL iff both A and B are NULL.
			getNull(x64RAX, int(n.A))
			getNull(x64RCX, int(n.B))
			a.andRR(x64RAX, x64RCX)
			setNullBit(i, x64RAX)
		case OpIsNull:
			getNull(x64RAX, int(n.A))
			storeNode(i, x64RAX)
		case OpIsNotNull:
			getNull(x64RAX, int(n.A))
			a.movImm64(x64RDX, 1)
			a.xorRR(x64RAX, x64RDX)
			storeNode(i, x64RAX)
		case OpMin2, OpMax2:
			loadNode(x64RAX, int(n.A))
			loadNode(x64RCX, int(n.B))
			a.cmpRR(x64RAX, x64RCX)
			if n.Op == OpMin2 {
				a.cmovCC(x64CondG, x64RAX, x64RCX)
			} else {
				a.cmovCC(x64CondL, x64RAX, x64RCX)
			}
			storeNode(i, x64RAX)
			getNull(x64RAX, int(n.A))
			getNull(x64RCX, int(n.B))
			a.orRR(x64RAX, x64RCX)
			setNullBit(i, x64RAX)
		case OpDivConst, OpModConst:
			loadNode(x64RAX, int(n.A))
			a.emitMagicDivMod(x64RAX, n.Imm, n.Op == OpModConst)
			storeNode(i, x64RAX)
			getNull(x64RAX, int(n.A))
			setNullBit(i, x64RAX)
		case OpInBitset64:
			loadNode(x64RAX, int(n.A))
			a.movImm64(x64RCX, n.Imm)
			a.subRR(x64RAX, x64RCX)
			a.movRR(x64RCX, x64RAX)
			a.movImm64(x64RDX, int64(n.Mask))
			a.shrCL(x64RDX)
			a.movImm64(x64R9, 1)
			a.andRR(x64RDX, x64R9)
			a.movImm64(x64RCX, 64)
			a.cmpRR(x64RAX, x64RCX)
			a.movImm64(x64RCX, 0)
			a.cmovCC(x64CondAE, x64RDX, x64RCX)
			storeNode(i, x64RDX)
			getNull(x64RAX, int(n.A))
			setNullBit(i, x64RAX)
		case OpBitsetLookup, OpBitsetSlot:
			ptrOff, bitsOff := uint32(offBitsetPtr), uint32(offBitsetBits)
			if n.Op == OpBitsetSlot {
				slot := int(n.Imm)
				if slot < 0 || slot >= MaxBitsets {
					return nil, ErrInvalidIR
				}
				ptrOff = uint32(offBitsetSlotsPtr + slot*8)
				bitsOff = uint32(offBitsetSlotsBits + slot*8)
			}
			loadNode(x64RAX, int(n.A))
			a.loadDisp32(x64RDX, x64RDI, bitsOff)
			a.cmpRR(x64RAX, x64RDX)
			oob := a.jccRel32(x64CondAE)
			a.movRR(x64RCX, x64RAX)
			a.shrImm(x64RCX, 6)
			a.loadDisp32(x64R9, x64RDI, ptrOff)
			a.loadIdx8(x64RDX, x64R9, x64RCX)
			a.movRR(x64RCX, x64RAX)
			a.shrCL(x64RDX)
			a.movImm64(x64RCX, 1)
			a.andRR(x64RDX, x64RCX)
			doneP := a.jmpRel32()
			a.patchRel32(oob, len(a.b))
			a.xorRR(x64RDX, x64RDX)
			a.patchRel32(doneP, len(a.b))
			storeNode(i, x64RDX)
			getNull(x64RAX, int(n.A))
			setNullBit(i, x64RAX)
		case OpPrefixEq, OpPrefixLt:
			loadNode(x64RAX, int(n.A))
			loadNode(x64RCX, int(n.B))
			a.cmpRR(x64RAX, x64RCX)
			cond := x64CondE
			if n.Op == OpPrefixLt {
				cond = x64CondB
			}
			a.setCC(cond, x64RAX)
			storeNode(i, x64RAX)
			getNull(x64RAX, int(n.A))
			getNull(x64RCX, int(n.B))
			a.orRR(x64RAX, x64RCX)
			setNullBit(i, x64RAX)
		case OpHashMix64:
			loadNode(x64RAX, int(n.A))
			a.movRR(x64RCX, x64RAX)
			a.shrImm(x64RCX, 30)
			a.xorRR(x64RAX, x64RCX)
			a.movImm64(x64RCX, -4658895280553007687) // 0xbf58476d1ce4e5b9
			a.imulRR(x64RAX, x64RCX)
			a.movRR(x64RCX, x64RAX)
			a.shrImm(x64RCX, 27)
			a.xorRR(x64RAX, x64RCX)
			a.movImm64(x64RCX, -7723592293110705685) // 0x94d049bb133111eb
			a.imulRR(x64RAX, x64RCX)
			a.movRR(x64RCX, x64RAX)
			a.shrImm(x64RCX, 31)
			a.xorRR(x64RAX, x64RCX)
			storeNode(i, x64RAX)
			getNull(x64RAX, int(n.A))
			setNullBit(i, x64RAX)
		case OpNullIf:
			getNull(x64RAX, int(n.A))
			getNull(x64RCX, int(n.B))
			a.orRR(x64RAX, x64RCX)
			a.testRR(x64RAX, x64RAX)
			eitherN := a.jccRel32(x64CondNE)
			loadNode(x64RAX, int(n.A))
			loadNode(x64RCX, int(n.B))
			a.cmpRR(x64RAX, x64RCX)
			notEq := a.jccRel32(x64CondNE)
			a.xorRR(x64RAX, x64RAX)
			storeNode(i, x64RAX)
			a.movImm64(x64RAX, 1)
			setNullBit(i, x64RAX)
			doneNI := a.jmpRel32()
			a.patchRel32(eitherN, len(a.b))
			a.patchRel32(notEq, len(a.b))
			loadNode(x64RAX, int(n.A))
			storeNode(i, x64RAX)
			getNull(x64RAX, int(n.A))
			setNullBit(i, x64RAX)
			a.patchRel32(doneNI, len(a.b))
		case OpIsDistinctFrom:
			getNull(x64RAX, int(n.A))
			getNull(x64RCX, int(n.B))
			a.cmpRR(x64RAX, x64RCX)
			diffN := a.jccRel32(x64CondNE)
			a.testRR(x64RAX, x64RAX)
			bothN := a.jccRel32(x64CondNE)
			loadNode(x64RAX, int(n.A))
			loadNode(x64RCX, int(n.B))
			a.cmpRR(x64RAX, x64RCX)
			a.setCC(x64CondNE, x64RAX)
			doneDF1 := a.jmpRel32()
			a.patchRel32(bothN, len(a.b))
			a.xorRR(x64RAX, x64RAX)
			doneDF2 := a.jmpRel32()
			a.patchRel32(diffN, len(a.b))
			a.movImm64(x64RAX, 1)
			a.patchRel32(doneDF1, len(a.b))
			a.patchRel32(doneDF2, len(a.b))
			storeNode(i, x64RAX)
		}
	}

	skipA, skipB, skipVal, skipGrpN, skipGrpR := -1, -1, -1, -1, -1
	if p.Sink == SinkProjectI64 {
		loadNode(x64RAX, p.ValueNode)
		a.loadDisp32(x64R9, x64RDI, offOutI64Ptr)
		a.storeIdx8(x64R9, x64RSI, x64RAX)
		getNull(x64RAX, p.ValueNode)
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
	} else {
		if p.FilterNode >= 0 {
			getNull(x64RAX, p.FilterNode)
			a.testRR(x64RAX, x64RAX)
			skipA = a.jccRel32(x64CondNE)
			loadNode(x64RAX, p.FilterNode)
			a.testRR(x64RAX, x64RAX)
			skipB = a.jccRel32(x64CondE)
		}

		switch p.Sink {
		case SinkCount:
			a.loadDisp32(x64RAX, x64RDI, offOutCount)
			a.addImm1(x64RAX)
			a.storeDisp32(x64RDI, x64RAX, offOutCount)
		case SinkSumI64:
			getNull(x64RAX, p.ValueNode)
			a.testRR(x64RAX, x64RAX)
			skipVal = a.jccRel32(x64CondNE)
			loadNode(x64RAX, p.ValueNode)
			a.loadDisp32(x64RCX, x64RDI, offOutSum)
			a.addRR(x64RCX, x64RAX)
			a.storeDisp32(x64RDI, x64RCX, offOutSum)
			a.loadDisp32(x64RAX, x64RDI, offOutCount)
			a.addImm1(x64RAX)
			a.storeDisp32(x64RDI, x64RAX, offOutCount)
		case SinkMinMaxSumCount:
			getNull(x64RAX, p.ValueNode)
			a.testRR(x64RAX, x64RAX)
			skipVal = a.jccRel32(x64CondNE)
			loadNode(x64RAX, p.ValueNode)
			a.loadDisp32(x64RCX, x64RDI, offOutSum)
			a.addRR(x64RCX, x64RAX)
			a.storeDisp32(x64RDI, x64RCX, offOutSum)
			a.loadDisp32(x64RCX, x64RDI, offHasMin)
			a.testRR(x64RCX, x64RCX)
			hasInit := a.jccRel32(x64CondNE)
			a.storeDisp32(x64RDI, x64RAX, offOutMin)
			a.storeDisp32(x64RDI, x64RAX, offOutMax)
			a.movImm64(x64RCX, 1)
			a.storeDisp32(x64RDI, x64RCX, offHasMin)
			doneMM := a.jmpRel32()
			a.patchRel32(hasInit, len(a.b))
			a.loadDisp32(x64RCX, x64RDI, offOutMin)
			a.cmpRR(x64RAX, x64RCX)
			a.cmovCC(x64CondL, x64RCX, x64RAX)
			a.storeDisp32(x64RDI, x64RCX, offOutMin)
			a.loadDisp32(x64RCX, x64RDI, offOutMax)
			a.cmpRR(x64RAX, x64RCX)
			a.cmovCC(x64CondG, x64RCX, x64RAX)
			a.storeDisp32(x64RDI, x64RCX, offOutMax)
			a.patchRel32(doneMM, len(a.b))
			a.loadDisp32(x64RAX, x64RDI, offOutCount)
			a.addImm1(x64RAX)
			a.storeDisp32(x64RDI, x64RAX, offOutCount)
		case SinkFilterIndices:
			a.loadDisp32(x64RAX, x64RDI, offOutCount)
			a.loadDisp32(x64RCX, x64RDI, offRowBase)
			a.addRR(x64RCX, x64RSI)
			a.loadDisp32(x64R9, x64RDI, offOutIndices)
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
		case SinkGroupCodeSum:
			getNull(x64RAX, p.ValueNode)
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
			a.movImm64(x64RDX, 1)
			a.andRR(x64RAX, x64RDX)
			a.testRR(x64RAX, x64RAX)
			skipGrpN = a.jccRel32(x64CondNE)
			a.patchRel32(noGN, len(a.b))
			a.loadDisp32(x64R9, x64RDI, offCols+gc*8)
			a.loadIdx8(x64RCX, x64R9, x64RSI)
			a.loadDisp32(x64RDX, x64RDI, offMaxGroups)
			a.cmpRR(x64RCX, x64RDX)
			skipGrpR = a.jccRel32(x64CondAE)
			loadNode(x64RAX, p.ValueNode)
			a.loadDisp32(x64R9, x64RDI, offGroupSums)
			a.loadIdx8(x64RDX, x64R9, x64RCX)
			a.addRR(x64RDX, x64RAX)
			a.storeIdx8(x64R9, x64RCX, x64RDX)
			a.loadDisp32(x64R9, x64RDI, offGroupCounts)
			a.loadIdx8(x64RDX, x64R9, x64RCX)
			a.addImm1(x64RDX)
			a.storeIdx8(x64R9, x64RCX, x64RDX)
			a.loadDisp32(x64RAX, x64RDI, offOutCount)
			a.addImm1(x64RAX)
			a.storeDisp32(x64RDI, x64RAX, offOutCount)
		case SinkGroupMinMaxSumCount:
			getNull(x64RAX, p.ValueNode)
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
			a.movImm64(x64RDX, 1)
			a.andRR(x64RAX, x64RDX)
			a.testRR(x64RAX, x64RAX)
			skipGrpN = a.jccRel32(x64CondNE)
			a.patchRel32(noGN, len(a.b))
			a.loadDisp32(x64R9, x64RDI, offCols+gc*8)
			a.loadIdx8(x64RCX, x64R9, x64RSI)
			a.loadDisp32(x64RDX, x64RDI, offMaxGroups)
			a.cmpRR(x64RCX, x64RDX)
			skipGrpR = a.jccRel32(x64CondAE)
			loadNode(x64RAX, p.ValueNode)
			a.loadDisp32(x64R9, x64RDI, offGroupSums)
			a.loadIdx8(x64RDX, x64R9, x64RCX)
			a.addRR(x64RDX, x64RAX)
			a.storeIdx8(x64R9, x64RCX, x64RDX)
			a.loadDisp32(x64R9, x64RDI, offGroupCounts)
			a.loadIdx8(x64RDX, x64R9, x64RCX)
			a.testRR(x64RDX, x64RDX)
			hasGI := a.jccRel32(x64CondNE)
			a.loadDisp32(x64R9, x64RDI, offGroupMins)
			a.storeIdx8(x64R9, x64RCX, x64RAX)
			a.loadDisp32(x64R9, x64RDI, offGroupMaxs)
			a.storeIdx8(x64R9, x64RCX, x64RAX)
			doneGM := a.jmpRel32()
			a.patchRel32(hasGI, len(a.b))
			a.loadDisp32(x64R9, x64RDI, offGroupMins)
			a.loadIdx8(x64RDX, x64R9, x64RCX)
			a.cmpRR(x64RAX, x64RDX)
			a.cmovCC(x64CondL, x64RDX, x64RAX)
			a.storeIdx8(x64R9, x64RCX, x64RDX)
			a.loadDisp32(x64R9, x64RDI, offGroupMaxs)
			a.loadIdx8(x64RDX, x64R9, x64RCX)
			a.cmpRR(x64RAX, x64RDX)
			a.cmovCC(x64CondG, x64RDX, x64RAX)
			a.storeIdx8(x64R9, x64RCX, x64RDX)
			a.patchRel32(doneGM, len(a.b))
			a.loadDisp32(x64R9, x64RDI, offGroupCounts)
			a.loadIdx8(x64RDX, x64R9, x64RCX)
			a.addImm1(x64RDX)
			a.storeIdx8(x64R9, x64RCX, x64RDX)
			a.loadDisp32(x64RAX, x64RDI, offOutCount)
			a.addImm1(x64RAX)
			a.storeDisp32(x64RDI, x64RAX, offOutCount)
		}
	}

	nextRow := len(a.b)
	for _, j := range []int{skipA, skipB, skipVal, skipGrpN, skipGrpR} {
		if j >= 0 {
			a.patchRel32(j, nextRow)
		}
	}

	// Loop tail: strict advance ADD RSI, 1; CMP RSI, R8; JL loopHead.
	a.addImm1(x64RSI)
	a.cmpRR(x64RSI, x64R8)
	back := a.jccRel32(x64CondL)
	a.patchRel32(back, loopHead)

	a.patchRel32(earlyRet, len(a.b))
	a.emit(0xC3) // RET

	return a.finalize(VerifyAMD64Code, "amd64")
}
