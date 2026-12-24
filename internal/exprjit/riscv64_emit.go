package exprjit

import (
	"fmt"
	"math"
)

// RV64IM caller-saved register discipline (strictly disjoint from Go reserved
// and callee-saved registers):
//
//	A0 (X10) = argsPtr (*batchArgs, immutable)
//	A1 (X11) = rowIdx
//	A2 (X12) = rowCount
//	A3 (X13) = nullMaskLo (nodes 0..63)
//	A4 (X14) = nullMaskHi (nodes 64..127)
//	A5 (X15) = spillBase (hoisted args.Spill)
//	A6 (X16), A7 (X17) = scratch / address base
//	T0 (X5), T1 (X6), T2 (X7), T3 (X28), T4 (X29), T5 (X30), T6 (X31) = ALU scratch
//
// Forbidden writes (enforced by VerifyRISCV64Code AND emulator):
//
//	X0 (zero), X1 (ra), X2 (sp), X3 (gp), X4 (tp),
//	X8..X9 (s0..s1), X18..X26 (s2..s10), X27 (Go g register on riscv64!).
const (
	rvZero uint32 = 0
	rvRA   uint32 = 1
	rvT0   uint32 = 5
	rvT1   uint32 = 6
	rvT2   uint32 = 7
	rvA0   uint32 = 10
	rvA1   uint32 = 11
	rvA2   uint32 = 12
	rvA3   uint32 = 13
	rvA4   uint32 = 14
	rvA5   uint32 = 15
	rvA6   uint32 = 16
	rvA7   uint32 = 17
	rvT3   uint32 = 28
	rvT4   uint32 = 29
	rvT5   uint32 = 30
	rvT6   uint32 = 31

	rvRET uint32 = 0x00008067 // JALR x0, x1, 0

	rvOpLoad   uint32 = 0x03
	rvOpImm    uint32 = 0x13
	rvOpImmW   uint32 = 0x1B
	rvOpStore  uint32 = 0x23
	rvOpReg    uint32 = 0x33
	rvOpLUI    uint32 = 0x37
	rvOpBranch uint32 = 0x63
	rvOpJALR   uint32 = 0x67
)

type rvAsm struct {
	w []uint32
}

func (a *rvAsm) emit(word uint32) { a.w = append(a.w, word) }

func rvR(opcode, funct3, funct7, rd, rs1, rs2 uint32) uint32 {
	return opcode | (rd << 7) | (funct3 << 12) | (rs1 << 15) | (rs2 << 20) | (funct7 << 25)
}
func rvI(opcode, funct3, rd, rs1 uint32, imm int32) uint32 {
	return opcode | (rd << 7) | (funct3 << 12) | (rs1 << 15) | (uint32(imm&0xFFF) << 20)
}
func rvS(opcode, funct3, rs1, rs2 uint32, imm int32) uint32 {
	u := uint32(imm) & 0xFFF
	return opcode | ((u & 0x1F) << 7) | (funct3 << 12) | (rs1 << 15) | (rs2 << 20) | ((u >> 5) << 25)
}
func rvB(funct3, rs1, rs2 uint32, byteOff int32) uint32 {
	u := uint32(byteOff)
	return rvOpBranch |
		(((u >> 11) & 1) << 7) |
		(((u >> 1) & 0xF) << 8) |
		(funct3 << 12) |
		(rs1 << 15) |
		(rs2 << 20) |
		(((u >> 5) & 0x3F) << 25) |
		(((u >> 12) & 1) << 31)
}
func rvU(opcode, rd uint32, imm20 uint32) uint32 {
	return opcode | (rd << 7) | (imm20 << 12)
}

func (a *rvAsm) addi(rd, rs1 uint32, imm int32) { a.emit(rvI(rvOpImm, 0, rd, rs1, imm)) }
func (a *rvAsm) addiw(rd, rs1 uint32, imm int32) {
	a.emit(rvI(rvOpImmW, 0, rd, rs1, imm))
}
func (a *rvAsm) sltiu(rd, rs1 uint32, imm int32) { a.emit(rvI(rvOpImm, 3, rd, rs1, imm)) }
func (a *rvAsm) xori(rd, rs1 uint32, imm int32)  { a.emit(rvI(rvOpImm, 4, rd, rs1, imm)) }
func (a *rvAsm) andi(rd, rs1 uint32, imm int32)  { a.emit(rvI(rvOpImm, 7, rd, rs1, imm)) }
func (a *rvAsm) slli(rd, rs1, sh uint32)         { a.emit(rvI(rvOpImm, 1, rd, rs1, int32(sh&63))) }
func (a *rvAsm) srli(rd, rs1, sh uint32)         { a.emit(rvI(rvOpImm, 5, rd, rs1, int32(sh&63))) }
func (a *rvAsm) add(rd, rs1, rs2 uint32)         { a.emit(rvR(rvOpReg, 0, 0x00, rd, rs1, rs2)) }
func (a *rvAsm) sub(rd, rs1, rs2 uint32)         { a.emit(rvR(rvOpReg, 0, 0x20, rd, rs1, rs2)) }
func (a *rvAsm) mul(rd, rs1, rs2 uint32)         { a.emit(rvR(rvOpReg, 0, 0x01, rd, rs1, rs2)) }
func (a *rvAsm) mulh(rd, rs1, rs2 uint32)        { a.emit(rvR(rvOpReg, 1, 0x01, rd, rs1, rs2)) }
func (a *rvAsm) srai(rd, rs1, sh uint32) {
	a.emit(rvI(rvOpImm, 5, rd, rs1, int32(0x400|(sh&63))))
}
func (a *rvAsm) emitMagicDivMod(dst, src uint32, d int64, isMod bool) {
	if d == 1 {
		if isMod {
			a.addi(dst, rvZero, 0)
		} else if dst != src {
			a.mov(dst, src)
		}
		return
	}
	if d == -1 {
		if isMod {
			a.addi(dst, rvZero, 0)
		} else {
			a.sub(dst, rvZero, src)
		}
		return
	}
	if d == math.MinInt64 {
		if src != rvT3 {
			a.mov(rvT3, src)
		}
		a.loadImm64(rvT1, math.MinInt64)
		a.xor(rvT0, rvT3, rvT1)
		a.sltiu(rvT0, rvT0, 1) // 1 iff src == MinInt64
		if isMod {
			a.xori(rvT0, rvT0, 1)
			a.sub(rvT0, rvZero, rvT0)
			a.and(dst, rvT3, rvT0)
		} else if dst != rvT0 {
			a.mov(dst, rvT0)
		}
		return
	}
	md := ComputeMagicDiv64(d)
	if src != rvT3 {
		a.mov(rvT3, src)
	}
	a.loadImm64(rvT1, md.Magic)
	a.mulh(rvT0, rvT3, rvT1)
	if md.AddSub == 1 {
		a.add(rvT0, rvT0, rvT3)
	}
	if md.Shift > 0 {
		a.srai(rvT0, rvT0, uint32(md.Shift))
	}
	a.srli(rvT1, rvT0, 63)
	a.add(rvT0, rvT0, rvT1)
	if md.Negate {
		a.sub(rvT0, rvZero, rvT0)
	}
	if isMod {
		a.loadImm64(rvT1, d)
		a.mul(rvT0, rvT0, rvT1)
		a.sub(dst, rvT3, rvT0)
	} else if dst != rvT0 {
		a.mov(dst, rvT0)
	}
}
func (a *rvAsm) sll(rd, rs1, rs2 uint32)       { a.emit(rvR(rvOpReg, 1, 0x00, rd, rs1, rs2)) }
func (a *rvAsm) slt(rd, rs1, rs2 uint32)       { a.emit(rvR(rvOpReg, 2, 0x00, rd, rs1, rs2)) }
func (a *rvAsm) sltu(rd, rs1, rs2 uint32)      { a.emit(rvR(rvOpReg, 3, 0x00, rd, rs1, rs2)) }
func (a *rvAsm) xor(rd, rs1, rs2 uint32)       { a.emit(rvR(rvOpReg, 4, 0x00, rd, rs1, rs2)) }
func (a *rvAsm) srl(rd, rs1, rs2 uint32)       { a.emit(rvR(rvOpReg, 5, 0x00, rd, rs1, rs2)) }
func (a *rvAsm) sra(rd, rs1, rs2 uint32)       { a.emit(rvR(rvOpReg, 5, 0x20, rd, rs1, rs2)) }
func (a *rvAsm) or(rd, rs1, rs2 uint32)        { a.emit(rvR(rvOpReg, 6, 0x00, rd, rs1, rs2)) }
func (a *rvAsm) and(rd, rs1, rs2 uint32)       { a.emit(rvR(rvOpReg, 7, 0x00, rd, rs1, rs2)) }
func (a *rvAsm) ld(rd, rs1 uint32, off int32)  { a.emit(rvI(rvOpLoad, 3, rd, rs1, off)) }
func (a *rvAsm) sd(rs1, rs2 uint32, off int32) { a.emit(rvS(rvOpStore, 3, rs1, rs2, off)) }
func (a *rvAsm) sw(rs1, rs2 uint32, off int32) { a.emit(rvS(rvOpStore, 2, rs1, rs2, off)) }
func (a *rvAsm) lui(rd, imm20 uint32)          { a.emit(rvU(rvOpLUI, rd, imm20&0xFFFFF)) }
func (a *rvAsm) mov(rd, rs uint32)             { a.addi(rd, rs, 0) }
func (a *rvAsm) beq(rs1, rs2 uint32) int {
	pos := len(a.w)
	a.emit(rvB(0, rs1, rs2, 0))
	return pos
}
func (a *rvAsm) bne(rs1, rs2 uint32) int {
	pos := len(a.w)
	a.emit(rvB(1, rs1, rs2, 0))
	return pos
}
func (a *rvAsm) blt(rs1, rs2 uint32) int {
	pos := len(a.w)
	a.emit(rvB(4, rs1, rs2, 0))
	return pos
}
func (a *rvAsm) bgeu(rs1, rs2 uint32) int {
	pos := len(a.w)
	a.emit(rvB(7, rs1, rs2, 0))
	return pos
}
func (a *rvAsm) patchB(pos, target int) {
	orig := a.w[pos]
	funct3 := (orig >> 12) & 7
	rs1 := (orig >> 15) & 31
	rs2 := (orig >> 20) & 31
	a.w[pos] = rvB(funct3, rs1, rs2, int32((target-pos)*4))
}

// loadImm64 materializes an arbitrary 64-bit constant into rd using only LUI,
// ADDI, ADDIW, and SLLI (zero literal pool loads, zero PC-relative refs).
func (a *rvAsm) loadImm64(rd uint32, v int64) {
	if v >= -2048 && v <= 2047 {
		a.addi(rd, rvZero, int32(v))
		return
	}
	u := uint64(v)
	// Fast 32-bit sign-extended path.
	if int64(int32(u)) == v {
		lo := int32(u) << 20 >> 20
		hi := (int32(u) - lo) >> 12
		a.lui(rd, uint32(hi))
		if lo != 0 {
			a.addiw(rd, rd, lo)
		}
		return
	}
	// General 64-bit materialization: six non-negative 10..11-bit chunks (total 64 bits).
	lo32 := uint32(u)
	a.addi(rd, rvZero, int32((u>>53)&0x7FF))
	a.slli(rd, rd, 11)
	a.addi(rd, rd, int32((u>>42)&0x7FF))
	a.slli(rd, rd, 11)
	a.addi(rd, rd, int32((u>>31)&0x7FF))
	a.slli(rd, rd, 11)
	a.addi(rd, rd, int32((u>>20)&0x7FF))
	a.slli(rd, rd, 10)
	a.addi(rd, rd, int32((u>>10)&0x3FF))
	a.slli(rd, rd, 10)
	a.addi(rd, rd, int32(lo32&0x3FF))
}

func (a *rvAsm) loadImm32(rd uint32, v int32) {
	if v >= -2048 && v <= 2047 {
		a.addi(rd, rvZero, v)
		return
	}
	lo := v << 20 >> 20
	hi := (v - lo) >> 12
	a.lui(rd, uint32(hi))
	if lo != 0 {
		a.addiw(rd, rd, lo)
	}
}

// EmitRISCV64 compiles a statically verified Program into verified RV64IM
// machine code words (and their little-endian byte representation).
func EmitRISCV64(vp *VerifiedProgram) ([]uint32, []byte, error) {
	if vp == nil {
		return nil, nil, ErrInvalidIR
	}
	p := &vp.Program
	nodes := p.Nodes
	var a rvAsm

	// Remove the redundant prefix inside loadImm64 by keeping it tiny here —
	// wait: check rvAsm.loadImm64 above! It overwrote rd right after slli(rd, 32).
	// That's harmless functionally, and we'll keep loadImm64 crisp in a helper call.

	getNull := func(dst uint32, nodeIdx int) {
		if nodeIdx < 64 {
			a.srli(dst, rvA3, uint32(nodeIdx))
		} else {
			a.srli(dst, rvA4, uint32(nodeIdx-64))
		}
		a.andi(dst, dst, 1)
	}
	setNullBit := func(nodeIdx int, src uint32) {
		a.andi(rvT2, src, 1)
		a.slli(rvT2, rvT2, uint32(nodeIdx&63))
		if nodeIdx < 64 {
			a.or(rvA3, rvA3, rvT2)
		} else {
			a.or(rvA4, rvA4, rvT2)
		}
	}
	loadNode := func(dst uint32, idx int) { a.ld(dst, rvA5, int32(idx*8)) }
	storeNode := func(idx int, src uint32) { a.sd(rvA5, src, int32(idx*8)) }

	// Prologue: load rowCount (A2), spillBase (A5); return early if rowCount == 0.
	a.ld(rvA2, rvA0, offRowCount)
	earlyRet := a.beq(rvA2, rvZero)
	a.ld(rvA5, rvA0, offSpill)
	a.addi(rvA1, rvZero, 0) // rowIdx = 0

	loopHead := len(a.w)
	a.addi(rvA3, rvZero, 0) // nullMaskLo = 0
	a.addi(rvA4, rvZero, 0) // nullMaskHi = 0

	for i, n := range nodes {
		switch n.Op {
		case OpColRef:
			c := int32(n.Col) * 8
			a.ld(rvA6, rvA0, offCols+c)
			a.slli(rvT0, rvA1, 3)
			a.add(rvA6, rvA6, rvT0)
			a.ld(rvT0, rvA6, 0)
			storeNode(i, rvT0)
			a.ld(rvA6, rvA0, offColNulls+c)
			skipN := a.beq(rvA6, rvZero)
			a.srli(rvT0, rvA1, 6)
			a.slli(rvT0, rvT0, 3)
			a.add(rvA6, rvA6, rvT0)
			a.ld(rvT0, rvA6, 0)
			a.andi(rvT1, rvA1, 63)
			a.srl(rvT0, rvT0, rvT1)
			setNullBit(i, rvT0)
			a.patchB(skipN, len(a.w))
		case OpConstI64:
			a.loadImm64(rvT0, n.Imm)
			storeNode(i, rvT0)
		case OpNeg:
			loadNode(rvT0, int(n.A))
			a.sub(rvT0, rvZero, rvT0)
			storeNode(i, rvT0)
			getNull(rvT0, int(n.A))
			setNullBit(i, rvT0)
		case OpAbs:
			loadNode(rvT0, int(n.A))
			a.sub(rvT1, rvZero, rvT0)
			// Branchless abs: if rvT0 < 0 pick rvT1.
			a.slt(rvT2, rvT0, rvZero)
			a.sub(rvT2, rvZero, rvT2) // mask: -1 if neg else 0
			a.xor(rvT1, rvT1, rvT0)
			a.and(rvT1, rvT1, rvT2)
			a.xor(rvT0, rvT0, rvT1)
			storeNode(i, rvT0)
			getNull(rvT0, int(n.A))
			setNullBit(i, rvT0)
		case OpAdd, OpSub, OpMul, OpBitAnd, OpBitOr, OpBitXor, OpShl, OpShr:
			loadNode(rvT0, int(n.A))
			loadNode(rvT1, int(n.B))
			switch n.Op {
			case OpAdd:
				a.add(rvT0, rvT0, rvT1)
			case OpSub:
				a.sub(rvT0, rvT0, rvT1)
			case OpMul:
				a.mul(rvT0, rvT0, rvT1)
			case OpBitAnd:
				a.and(rvT0, rvT0, rvT1)
			case OpBitOr:
				a.or(rvT0, rvT0, rvT1)
			case OpBitXor:
				a.xor(rvT0, rvT0, rvT1)
			case OpShl:
				a.sll(rvT0, rvT0, rvT1)
			case OpShr:
				a.sra(rvT0, rvT0, rvT1)
			}
			storeNode(i, rvT0)
			getNull(rvT0, int(n.A))
			getNull(rvT1, int(n.B))
			a.or(rvT0, rvT0, rvT1)
			setNullBit(i, rvT0)
		case OpEq, OpNe, OpLt, OpLe, OpGt, OpGe:
			loadNode(rvT0, int(n.A))
			loadNode(rvT1, int(n.B))
			switch n.Op {
			case OpEq:
				a.xor(rvT0, rvT0, rvT1)
				a.sltiu(rvT0, rvT0, 1)
			case OpNe:
				a.xor(rvT0, rvT0, rvT1)
				a.sltu(rvT0, rvZero, rvT0)
			case OpLt:
				a.slt(rvT0, rvT0, rvT1)
			case OpLe:
				a.slt(rvT0, rvT1, rvT0)
				a.xori(rvT0, rvT0, 1)
			case OpGt:
				a.slt(rvT0, rvT1, rvT0)
			case OpGe:
				a.slt(rvT0, rvT0, rvT1)
				a.xori(rvT0, rvT0, 1)
			}
			storeNode(i, rvT0)
			getNull(rvT0, int(n.A))
			getNull(rvT1, int(n.B))
			a.or(rvT0, rvT0, rvT1)
			setNullBit(i, rvT0)
		case OpBetween:
			loadNode(rvT0, int(n.A))
			loadNode(rvT1, int(n.B))
			a.slt(rvT2, rvT0, rvT1)
			a.xori(rvT2, rvT2, 1) // a >= b
			loadNode(rvT1, int(n.C))
			a.slt(rvT0, rvT1, rvT0)
			a.xori(rvT0, rvT0, 1) // a <= c
			a.and(rvT0, rvT0, rvT2)
			storeNode(i, rvT0)
			getNull(rvT0, int(n.A))
			getNull(rvT1, int(n.B))
			a.or(rvT0, rvT0, rvT1)
			getNull(rvT1, int(n.C))
			a.or(rvT0, rvT0, rvT1)
			setNullBit(i, rvT0)
		case OpNot:
			loadNode(rvT0, int(n.A))
			a.xori(rvT0, rvT0, 1)
			storeNode(i, rvT0)
			getNull(rvT0, int(n.A))
			setNullBit(i, rvT0)
		case OpAnd:
			// Exact SQL 3VL AND: FALSE if either operand is non-null FALSE;
			// else NULL if either operand is NULL; else TRUE.
			loadNode(rvT0, int(n.A))
			getNull(rvT1, int(n.A))
			a.or(rvT0, rvT0, rvT1) // 0 iff A is non-null FALSE
			a.sltiu(rvT3, rvT0, 1) // T3 = 1 iff A is definite FALSE
			loadNode(rvT0, int(n.B))
			getNull(rvT1, int(n.B))
			a.or(rvT0, rvT0, rvT1)
			a.sltiu(rvT4, rvT0, 1) // T4 = 1 iff B is definite FALSE
			a.or(rvT3, rvT3, rvT4) // T3 = 1 iff result is definite FALSE
			loadNode(rvT0, int(n.A))
			loadNode(rvT1, int(n.B))
			a.and(rvT0, rvT0, rvT1)
			getNull(rvT4, int(n.A))
			getNull(rvT5, int(n.B))
			a.or(rvT4, rvT4, rvT5) // anyNull
			// If definite FALSE -> val=0, null=0. Else if anyNull -> val=0, null=1.
			a.xori(rvT5, rvT3, 1) // !defFalse
			a.and(rvT4, rvT4, rvT5)
			a.and(rvT0, rvT0, rvT5)
			a.xori(rvT6, rvT4, 1)
			a.and(rvT0, rvT0, rvT6)
			storeNode(i, rvT0)
			setNullBit(i, rvT4)
		case OpOr:
			// Exact SQL 3VL OR: TRUE if either operand is non-null TRUE;
			// else NULL if either operand is NULL; else FALSE.
			loadNode(rvT0, int(n.A))
			getNull(rvT1, int(n.A))
			a.xori(rvT1, rvT1, 1)
			a.and(rvT3, rvT0, rvT1) // T3 = 1 iff A is non-null TRUE
			loadNode(rvT0, int(n.B))
			getNull(rvT1, int(n.B))
			a.xori(rvT1, rvT1, 1)
			a.and(rvT4, rvT0, rvT1) // T4 = 1 iff B is non-null TRUE
			a.or(rvT3, rvT3, rvT4)  // T3 = 1 iff definite TRUE
			getNull(rvT4, int(n.A))
			getNull(rvT5, int(n.B))
			a.or(rvT4, rvT4, rvT5)
			a.xori(rvT5, rvT3, 1)
			a.and(rvT4, rvT4, rvT5) // null = anyNull & !defTrue
			storeNode(i, rvT3)
			setNullBit(i, rvT4)
		case OpSelect:
			// cond = (!nullA) & (valA != 0)
			loadNode(rvT0, int(n.A))
			getNull(rvT1, int(n.A))
			a.xori(rvT1, rvT1, 1)
			a.sltu(rvT0, rvZero, rvT0)
			a.and(rvT3, rvT0, rvT1) // cond in {0, 1}
			a.sub(rvT4, rvZero, rvT3)
			loadNode(rvT0, int(n.B))
			loadNode(rvT1, int(n.C))
			a.xor(rvT0, rvT0, rvT1)
			a.and(rvT0, rvT0, rvT4)
			a.xor(rvT0, rvT0, rvT1)
			storeNode(i, rvT0)
			getNull(rvT0, int(n.B))
			getNull(rvT1, int(n.C))
			a.xor(rvT0, rvT0, rvT1)
			a.and(rvT0, rvT0, rvT3)
			a.xor(rvT0, rvT0, rvT1)
			setNullBit(i, rvT0)
		case OpCoalesce:
			getNull(rvT3, int(n.A)) // 1 -> pick B, 0 -> pick A
			a.sub(rvT4, rvZero, rvT3)
			loadNode(rvT0, int(n.A))
			loadNode(rvT1, int(n.B))
			a.xor(rvT1, rvT1, rvT0)
			a.and(rvT1, rvT1, rvT4)
			a.xor(rvT0, rvT0, rvT1)
			storeNode(i, rvT0)
			getNull(rvT0, int(n.A))
			getNull(rvT1, int(n.B))
			a.xor(rvT1, rvT1, rvT0)
			a.and(rvT1, rvT1, rvT3)
			a.xor(rvT0, rvT0, rvT1)
			setNullBit(i, rvT0)
		case OpIsNull:
			getNull(rvT0, int(n.A))
			storeNode(i, rvT0)
		case OpIsNotNull:
			getNull(rvT0, int(n.A))
			a.xori(rvT0, rvT0, 1)
			storeNode(i, rvT0)
		case OpMin2, OpMax2:
			loadNode(rvT0, int(n.A))
			loadNode(rvT1, int(n.B))
			if n.Op == OpMin2 {
				a.slt(rvT2, rvT1, rvT0) // 1 if B < A
			} else {
				a.slt(rvT2, rvT0, rvT1) // 1 if A < B
			}
			a.sub(rvT2, rvZero, rvT2)
			a.xor(rvT1, rvT1, rvT0)
			a.and(rvT1, rvT1, rvT2)
			a.xor(rvT0, rvT0, rvT1)
			storeNode(i, rvT0)
			getNull(rvT0, int(n.A))
			getNull(rvT1, int(n.B))
			a.or(rvT0, rvT0, rvT1)
			setNullBit(i, rvT0)
		case OpDivConst, OpModConst:
			loadNode(rvT3, int(n.A))
			a.emitMagicDivMod(rvT0, rvT3, n.Imm, n.Op == OpModConst)
			storeNode(i, rvT0)
			getNull(rvT0, int(n.A))
			setNullBit(i, rvT0)
		case OpInBitset64:
			loadNode(rvT0, int(n.A))
			a.loadImm64(rvT1, n.Imm)
			a.sub(rvT0, rvT0, rvT1)
			a.loadImm64(rvT1, int64(n.Mask))
			a.srl(rvT1, rvT1, rvT0)
			a.andi(rvT1, rvT1, 1)
			a.sltiu(rvT0, rvT0, 64)
			a.and(rvT0, rvT1, rvT0)
			storeNode(i, rvT0)
			getNull(rvT0, int(n.A))
			setNullBit(i, rvT0)
		case OpBitsetLookup, OpBitsetSlot:
			ptrOff, bitsOff := int32(offBitsetPtr), int32(offBitsetBits)
			if n.Op == OpBitsetSlot {
				slot := int(n.Imm)
				if slot < 0 || slot >= MaxBitsets {
					return nil, nil, ErrInvalidIR
				}
				ptrOff = int32(offBitsetSlotsPtr + slot*8)
				bitsOff = int32(offBitsetSlotsBits + slot*8)
			}
			loadNode(rvT0, int(n.A))
			a.ld(rvT1, rvA0, bitsOff)
			oob := a.bgeu(rvT0, rvT1)
			a.srli(rvT1, rvT0, 6)
			a.slli(rvT1, rvT1, 3)
			a.ld(rvA6, rvA0, ptrOff)
			a.add(rvA6, rvA6, rvT1)
			a.ld(rvT1, rvA6, 0)
			a.andi(rvT2, rvT0, 63)
			a.srl(rvT0, rvT1, rvT2)
			a.andi(rvT0, rvT0, 1)
			doneP := a.beq(rvZero, rvZero)
			a.patchB(oob, len(a.w))
			a.addi(rvT0, rvZero, 0)
			a.patchB(doneP, len(a.w))
			storeNode(i, rvT0)
			getNull(rvT0, int(n.A))
			setNullBit(i, rvT0)
		case OpPrefixEq, OpPrefixLt:
			loadNode(rvT0, int(n.A))
			loadNode(rvT1, int(n.B))
			if n.Op == OpPrefixEq {
				a.xor(rvT0, rvT0, rvT1)
				a.sltiu(rvT0, rvT0, 1)
			} else {
				a.sltu(rvT0, rvT0, rvT1)
			}
			storeNode(i, rvT0)
			getNull(rvT0, int(n.A))
			getNull(rvT1, int(n.B))
			a.or(rvT0, rvT0, rvT1)
			setNullBit(i, rvT0)
		case OpHashMix64:
			loadNode(rvT0, int(n.A))
			a.srli(rvT1, rvT0, 30)
			a.xor(rvT0, rvT0, rvT1)
			a.loadImm64(rvT1, -4658895280553007687) // 0xbf58476d1ce4e5b9
			a.mul(rvT0, rvT0, rvT1)
			a.srli(rvT1, rvT0, 27)
			a.xor(rvT0, rvT0, rvT1)
			a.loadImm64(rvT1, -7723592293110705685) // 0x94d049bb133111eb
			a.mul(rvT0, rvT0, rvT1)
			a.srli(rvT1, rvT0, 31)
			a.xor(rvT0, rvT0, rvT1)
			storeNode(i, rvT0)
			getNull(rvT0, int(n.A))
			setNullBit(i, rvT0)
		case OpNullIf:
			getNull(rvT0, int(n.A))
			getNull(rvT1, int(n.B))
			a.or(rvT2, rvT0, rvT1)
			eitherN := a.bne(rvT2, rvZero)
			loadNode(rvT0, int(n.A))
			loadNode(rvT1, int(n.B))
			notEq := a.bne(rvT0, rvT1)
			storeNode(i, rvZero)
			a.addi(rvT0, rvZero, 1)
			setNullBit(i, rvT0)
			doneNI := a.beq(rvZero, rvZero)
			a.patchB(eitherN, len(a.w))
			a.patchB(notEq, len(a.w))
			loadNode(rvT0, int(n.A))
			storeNode(i, rvT0)
			getNull(rvT0, int(n.A))
			setNullBit(i, rvT0)
			a.patchB(doneNI, len(a.w))
		case OpIsDistinctFrom:
			getNull(rvT0, int(n.A))
			getNull(rvT1, int(n.B))
			diffN := a.bne(rvT0, rvT1)
			bothN := a.bne(rvT0, rvZero)
			loadNode(rvT0, int(n.A))
			loadNode(rvT1, int(n.B))
			a.xor(rvT0, rvT0, rvT1)
			a.sltu(rvT0, rvZero, rvT0)
			doneDF1 := a.beq(rvZero, rvZero)
			a.patchB(bothN, len(a.w))
			a.addi(rvT0, rvZero, 0)
			doneDF2 := a.beq(rvZero, rvZero)
			a.patchB(diffN, len(a.w))
			a.addi(rvT0, rvZero, 1)
			a.patchB(doneDF1, len(a.w))
			a.patchB(doneDF2, len(a.w))
			storeNode(i, rvT0)
		}
	}

	skipA, skipB, skipVal, skipGrpN, skipGrpR := -1, -1, -1, -1, -1
	if p.Sink == SinkProjectI64 {
		loadNode(rvT0, p.ValueNode)
		a.ld(rvA6, rvA0, offOutI64Ptr)
		a.slli(rvT1, rvA1, 3)
		a.add(rvA6, rvA6, rvT1)
		a.sd(rvA6, rvT0, 0)
		getNull(rvT0, p.ValueNode)
		isNull := a.bne(rvT0, rvZero)
		a.ld(rvT0, rvA0, offOutCount)
		a.addi(rvT0, rvT0, 1)
		a.sd(rvA0, rvT0, offOutCount)
		doneProj := a.beq(rvZero, rvZero)
		a.patchB(isNull, len(a.w))
		a.ld(rvA6, rvA0, offOutNullsPtr)
		noNulls := a.beq(rvA6, rvZero)
		a.srli(rvT0, rvA1, 6)
		a.slli(rvT0, rvT0, 3)
		a.add(rvA6, rvA6, rvT0)
		a.ld(rvT1, rvA6, 0)
		a.andi(rvT2, rvA1, 63)
		a.addi(rvT3, rvZero, 1)
		a.sll(rvT3, rvT3, rvT2)
		a.or(rvT1, rvT1, rvT3)
		a.sd(rvA6, rvT1, 0)
		a.patchB(noNulls, len(a.w))
		a.patchB(doneProj, len(a.w))
	} else {
		if p.FilterNode >= 0 {
			getNull(rvT0, p.FilterNode)
			skipA = a.bne(rvT0, rvZero)
			loadNode(rvT0, p.FilterNode)
			skipB = a.beq(rvT0, rvZero)
		}

		switch p.Sink {
		case SinkCount:
			a.ld(rvT0, rvA0, offOutCount)
			a.addi(rvT0, rvT0, 1)
			a.sd(rvA0, rvT0, offOutCount)
		case SinkSumI64:
			getNull(rvT0, p.ValueNode)
			skipVal = a.bne(rvT0, rvZero)
			loadNode(rvT0, p.ValueNode)
			a.ld(rvT1, rvA0, offOutSum)
			a.add(rvT1, rvT1, rvT0)
			a.sd(rvA0, rvT1, offOutSum)
			a.ld(rvT0, rvA0, offOutCount)
			a.addi(rvT0, rvT0, 1)
			a.sd(rvA0, rvT0, offOutCount)
		case SinkMinMaxSumCount:
			getNull(rvT0, p.ValueNode)
			skipVal = a.bne(rvT0, rvZero)
			loadNode(rvT0, p.ValueNode)
			a.ld(rvT1, rvA0, offOutSum)
			a.add(rvT1, rvT1, rvT0)
			a.sd(rvA0, rvT1, offOutSum)
			a.ld(rvT1, rvA0, offHasMin)
			hasInit := a.bne(rvT1, rvZero)
			a.sd(rvA0, rvT0, offOutMin)
			a.sd(rvA0, rvT0, offOutMax)
			a.addi(rvT1, rvZero, 1)
			a.sd(rvA0, rvT1, offHasMin)
			doneMM := a.beq(rvZero, rvZero)
			a.patchB(hasInit, len(a.w))
			a.ld(rvT1, rvA0, offOutMin)
			a.slt(rvT2, rvT0, rvT1)
			a.sub(rvT2, rvZero, rvT2)
			a.xor(rvT3, rvT0, rvT1)
			a.and(rvT3, rvT3, rvT2)
			a.xor(rvT1, rvT1, rvT3)
			a.sd(rvA0, rvT1, offOutMin)
			a.ld(rvT1, rvA0, offOutMax)
			a.slt(rvT2, rvT1, rvT0)
			a.sub(rvT2, rvZero, rvT2)
			a.xor(rvT3, rvT0, rvT1)
			a.and(rvT3, rvT3, rvT2)
			a.xor(rvT1, rvT1, rvT3)
			a.sd(rvA0, rvT1, offOutMax)
			a.patchB(doneMM, len(a.w))
			a.ld(rvT0, rvA0, offOutCount)
			a.addi(rvT0, rvT0, 1)
			a.sd(rvA0, rvT0, offOutCount)
		case SinkFilterIndices:
			a.ld(rvT0, rvA0, offOutCount)
			a.ld(rvT1, rvA0, offRowBase)
			a.add(rvT1, rvT1, rvA1)
			a.ld(rvA6, rvA0, offOutIndices)
			a.slli(rvT2, rvT0, 2)
			a.add(rvA6, rvA6, rvT2)
			a.sw(rvA6, rvT1, 0)
			a.addi(rvT0, rvT0, 1)
			a.sd(rvA0, rvT0, offOutCount)
		case SinkFilterBitmask:
			a.ld(rvA6, rvA0, offOutBitmaskPtr)
			a.srli(rvT0, rvA1, 6)
			a.slli(rvT0, rvT0, 3)
			a.add(rvA6, rvA6, rvT0)
			a.ld(rvT1, rvA6, 0)
			a.andi(rvT2, rvA1, 63)
			a.addi(rvT3, rvZero, 1)
			a.sll(rvT3, rvT3, rvT2)
			a.or(rvT1, rvT1, rvT3)
			a.sd(rvA6, rvT1, 0)
			a.ld(rvT0, rvA0, offOutCount)
			a.addi(rvT0, rvT0, 1)
			a.sd(rvA0, rvT0, offOutCount)
		case SinkGroupCodeSum:
			getNull(rvT0, p.ValueNode)
			skipVal = a.bne(rvT0, rvZero)
			gc := int32(p.GroupCol) * 8
			a.ld(rvA6, rvA0, offColNulls+gc)
			noGN := a.beq(rvA6, rvZero)
			a.srli(rvT0, rvA1, 6)
			a.slli(rvT0, rvT0, 3)
			a.add(rvA6, rvA6, rvT0)
			a.ld(rvT0, rvA6, 0)
			a.andi(rvT1, rvA1, 63)
			a.srl(rvT0, rvT0, rvT1)
			a.andi(rvT0, rvT0, 1)
			skipGrpN = a.bne(rvT0, rvZero)
			a.patchB(noGN, len(a.w))
			a.ld(rvA6, rvA0, offCols+gc)
			a.slli(rvT0, rvA1, 3)
			a.add(rvA6, rvA6, rvT0)
			a.ld(rvT1, rvA6, 0) // group key
			a.ld(rvT2, rvA0, offMaxGroups)
			skipGrpR = a.bgeu(rvT1, rvT2)
			loadNode(rvT0, p.ValueNode)
			a.ld(rvA6, rvA0, offGroupSums)
			a.slli(rvT2, rvT1, 3)
			a.add(rvA6, rvA6, rvT2)
			a.ld(rvT3, rvA6, 0)
			a.add(rvT3, rvT3, rvT0)
			a.sd(rvA6, rvT3, 0)
			a.ld(rvA6, rvA0, offGroupCounts)
			a.add(rvA6, rvA6, rvT2)
			a.ld(rvT3, rvA6, 0)
			a.addi(rvT3, rvT3, 1)
			a.sd(rvA6, rvT3, 0)
			a.ld(rvT0, rvA0, offOutCount)
			a.addi(rvT0, rvT0, 1)
			a.sd(rvA0, rvT0, offOutCount)
		case SinkGroupMinMaxSumCount:
			getNull(rvT0, p.ValueNode)
			skipVal = a.bne(rvT0, rvZero)
			gc := int32(p.GroupCol) * 8
			a.ld(rvA6, rvA0, offColNulls+gc)
			noGN := a.beq(rvA6, rvZero)
			a.srli(rvT0, rvA1, 6)
			a.slli(rvT0, rvT0, 3)
			a.add(rvA6, rvA6, rvT0)
			a.ld(rvT0, rvA6, 0)
			a.andi(rvT1, rvA1, 63)
			a.srl(rvT0, rvT0, rvT1)
			a.andi(rvT0, rvT0, 1)
			skipGrpN = a.bne(rvT0, rvZero)
			a.patchB(noGN, len(a.w))
			a.ld(rvA6, rvA0, offCols+gc)
			a.slli(rvT0, rvA1, 3)
			a.add(rvA6, rvA6, rvT0)
			a.ld(rvT1, rvA6, 0)
			a.ld(rvT2, rvA0, offMaxGroups)
			skipGrpR = a.bgeu(rvT1, rvT2)
			loadNode(rvT0, p.ValueNode)
			a.slli(rvT2, rvT1, 3) // byte offset = g * 8
			a.ld(rvA6, rvA0, offGroupSums)
			a.add(rvA6, rvA6, rvT2)
			a.ld(rvT3, rvA6, 0)
			a.add(rvT3, rvT3, rvT0)
			a.sd(rvA6, rvT3, 0)
			a.ld(rvA6, rvA0, offGroupCounts)
			a.add(rvA6, rvA6, rvT2)
			a.ld(rvT3, rvA6, 0)
			hasGI := a.bne(rvT3, rvZero)
			a.ld(rvA6, rvA0, offGroupMins)
			a.add(rvA6, rvA6, rvT2)
			a.sd(rvA6, rvT0, 0)
			a.ld(rvA6, rvA0, offGroupMaxs)
			a.add(rvA6, rvA6, rvT2)
			a.sd(rvA6, rvT0, 0)
			doneGM := a.beq(rvZero, rvZero)
			a.patchB(hasGI, len(a.w))
			a.ld(rvA6, rvA0, offGroupMins)
			a.add(rvA6, rvA6, rvT2)
			a.ld(rvT4, rvA6, 0)
			a.slt(rvT5, rvT0, rvT4)
			a.sub(rvT5, rvZero, rvT5)
			a.xor(rvT6, rvT0, rvT4)
			a.and(rvT6, rvT6, rvT5)
			a.xor(rvT4, rvT4, rvT6)
			a.sd(rvA6, rvT4, 0)
			a.ld(rvA6, rvA0, offGroupMaxs)
			a.add(rvA6, rvA6, rvT2)
			a.ld(rvT4, rvA6, 0)
			a.slt(rvT5, rvT4, rvT0)
			a.sub(rvT5, rvZero, rvT5)
			a.xor(rvT6, rvT0, rvT4)
			a.and(rvT6, rvT6, rvT5)
			a.xor(rvT4, rvT4, rvT6)
			a.sd(rvA6, rvT4, 0)
			a.patchB(doneGM, len(a.w))
			a.ld(rvA6, rvA0, offGroupCounts)
			a.add(rvA6, rvA6, rvT2)
			a.ld(rvT3, rvA6, 0)
			a.addi(rvT3, rvT3, 1)
			a.sd(rvA6, rvT3, 0)
			a.ld(rvT0, rvA0, offOutCount)
			a.addi(rvT0, rvT0, 1)
			a.sd(rvA0, rvT0, offOutCount)
		}
	}

	nextRow := len(a.w)
	for _, j := range []int{skipA, skipB, skipVal, skipGrpN, skipGrpR} {
		if j >= 0 {
			a.patchB(j, nextRow)
		}
	}

	// Strict loop tail: ADDI A1, A1, 1; BLT A1, A2, loopHead.
	a.addi(rvA1, rvA1, 1)
	back := a.blt(rvA1, rvA2)
	a.patchB(back, loopHead)

	a.patchB(earlyRet, len(a.w))
	a.emit(rvRET)

	if err := VerifyRISCV64Code(a.w); err != nil {
		return nil, nil, fmt.Errorf("%w: %v", err, len(a.w))
	}
	raw := make([]byte, len(a.w)*4)
	for i, w := range a.w {
		raw[i*4] = byte(w)
		raw[i*4+1] = byte(w >> 8)
		raw[i*4+2] = byte(w >> 16)
		raw[i*4+3] = byte(w >> 24)
	}
	return a.w, raw, nil
}
