package exprjit

import (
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
	w              []uint32
	branchOverflow bool
}

func (a *rvAsm) emit(word uint32) { a.w = append(a.w, word) }

func (a *rvAsm) patchBSafe(pos, target int) {
	byteOff := int32((target - pos) * 4)
	if byteOff < -4096 || byteOff > 4094 {
		a.branchOverflow = true
		return
	}
	a.patchB(pos, target)
}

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

func (a *rvAsm) getNull(dst uint32, nodeIdx int) {
	if nodeIdx < 64 {
		a.srli(dst, rvA3, uint32(nodeIdx))
	} else {
		a.srli(dst, rvA4, uint32(nodeIdx-64))
	}
	a.andi(dst, dst, 1)
}

func (a *rvAsm) setNullBit(nodeIdx int, src uint32) {
	a.andi(rvT2, src, 1)
	a.slli(rvT2, rvT2, uint32(nodeIdx&63))
	if nodeIdx < 64 {
		a.or(rvA3, rvA3, rvT2)
	} else {
		a.or(rvA4, rvA4, rvT2)
	}
}

func (a *rvAsm) loadNode(dst uint32, idx int)  { a.ld(dst, rvA5, int32(idx*8)) }
func (a *rvAsm) storeNode(idx int, src uint32) { a.sd(rvA5, src, int32(idx*8)) }

func (a *rvAsm) emitColNull(nodeIdx int, c int32) {
	a.ld(rvA6, rvA0, offColNulls+c*8)
	skipN := a.beq(rvA6, rvZero)
	a.srli(rvT0, rvA1, 6)
	a.slli(rvT0, rvT0, 3)
	a.add(rvA6, rvA6, rvT0)
	a.ld(rvT0, rvA6, 0)
	a.andi(rvT1, rvA1, 63)
	a.srl(rvT0, rvT0, rvT1)
	a.setNullBit(nodeIdx, rvT0)
	a.patchBSafe(skipN, len(a.w))
}

func (a *rvAsm) emitSplitMix64(dst, src, tmpA, tmpB uint32) {
	a.srli(tmpA, src, 30)
	a.xor(dst, src, tmpA)
	a.loadImm64(tmpB, splitMix64C1)
	a.mul(dst, dst, tmpB)
	a.srli(tmpA, dst, 27)
	a.xor(dst, dst, tmpA)
	a.loadImm64(tmpB, splitMix64C2)
	a.mul(dst, dst, tmpB)
	a.srli(tmpA, dst, 31)
	a.xor(dst, dst, tmpA)
}

func (a *rvAsm) emitIntBinary(op Op, dst, ra, rb uint32) {
	switch op {
	case OpAdd:
		a.add(dst, ra, rb)
	case OpSub:
		a.sub(dst, ra, rb)
	case OpMul:
		a.mul(dst, ra, rb)
	case OpBitAnd, OpAnd:
		a.and(dst, ra, rb)
	case OpBitOr, OpOr:
		a.or(dst, ra, rb)
	case OpBitXor:
		a.xor(dst, ra, rb)
	case OpShl:
		a.sll(dst, ra, rb)
	case OpShr:
		a.sra(dst, ra, rb)
	}
}

func (a *rvAsm) emitIntCmp(op Op, dst, ra, rb uint32) {
	switch op {
	case OpEq, OpPrefixEq:
		a.xor(dst, ra, rb)
		a.sltiu(dst, dst, 1)
	case OpNe:
		a.xor(dst, ra, rb)
		a.sltu(dst, rvZero, dst)
	case OpLt:
		a.slt(dst, ra, rb)
	case OpPrefixLt:
		a.sltu(dst, ra, rb)
	case OpLe:
		a.slt(dst, rb, ra)
		a.xori(dst, dst, 1)
	case OpGt:
		a.slt(dst, rb, ra)
	case OpGe:
		a.slt(dst, ra, rb)
		a.xori(dst, dst, 1)
	}
}

func (a *rvAsm) emitMinMaxSelect(dst, cand, cur, tmpA, tmpB uint32, isMax bool) {
	if isMax {
		a.slt(tmpA, cur, cand)
	} else {
		a.slt(tmpA, cand, cur)
	}
	a.sub(tmpA, rvZero, tmpA)
	a.xor(tmpB, cand, cur)
	a.and(tmpB, tmpB, tmpA)
	a.xor(dst, cur, tmpB)
}

func (a *rvAsm) emitBitsetProbe(n Node, checkSlot bool) error {
	ptrOff, bitsOff := int32(offBitsetPtr), int32(offBitsetBits)
	if n.Op == OpBitsetSlot {
		slot := int(n.Imm)
		if checkSlot && (slot < 0 || slot >= MaxBitsets) {
			return ErrInvalidIR
		}
		slot &= MaxBitsets - 1
		ptrOff = int32(offBitsetSlotsPtr + slot*8)
		bitsOff = int32(offBitsetSlotsBits + slot*8)
	}
	a.loadNode(rvT0, int(n.A))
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
	a.patchBSafe(oob, len(a.w))
	a.addi(rvT0, rvZero, 0)
	a.patchBSafe(doneP, len(a.w))
	return nil
}

// emitSpillIntNode emits any int64/3VL/bitset/hash SSA node reading/writing
// args.Spill (A5) and null masks (A3/A4), using only {T0..T6, A6} as scratch.
func (a *rvAsm) emitSpillIntNode(i int, n Node) (bool, error) {
	switch n.Op {
	case OpColRef:
		c := int32(n.Col)
		a.ld(rvA6, rvA0, offCols+c*8)
		a.slli(rvT0, rvA1, 3)
		a.add(rvA6, rvA6, rvT0)
		a.ld(rvT0, rvA6, 0)
		a.storeNode(i, rvT0)
		a.emitColNull(i, c)
	case OpConstI64:
		a.loadImm64(rvT0, n.Imm)
		a.storeNode(i, rvT0)
	case OpNeg:
		a.loadNode(rvT0, int(n.A))
		a.sub(rvT0, rvZero, rvT0)
		a.storeNode(i, rvT0)
		a.getNull(rvT0, int(n.A))
		a.setNullBit(i, rvT0)
	case OpAbs:
		a.loadNode(rvT0, int(n.A))
		a.srai(rvT1, rvT0, 63)
		a.xor(rvT0, rvT0, rvT1)
		a.sub(rvT0, rvT0, rvT1)
		a.storeNode(i, rvT0)
		a.getNull(rvT0, int(n.A))
		a.setNullBit(i, rvT0)
	case OpAdd, OpSub, OpMul, OpBitAnd, OpBitOr, OpBitXor, OpShl, OpShr:
		a.loadNode(rvT0, int(n.A))
		a.loadNode(rvT1, int(n.B))
		a.emitIntBinary(n.Op, rvT0, rvT0, rvT1)
		a.storeNode(i, rvT0)
		a.getNull(rvT0, int(n.A))
		a.getNull(rvT1, int(n.B))
		a.or(rvT0, rvT0, rvT1)
		a.setNullBit(i, rvT0)
	case OpEq, OpNe, OpLt, OpLe, OpGt, OpGe, OpPrefixEq, OpPrefixLt:
		a.loadNode(rvT0, int(n.A))
		a.loadNode(rvT1, int(n.B))
		a.emitIntCmp(n.Op, rvT0, rvT0, rvT1)
		a.storeNode(i, rvT0)
		a.getNull(rvT0, int(n.A))
		a.getNull(rvT1, int(n.B))
		a.or(rvT0, rvT0, rvT1)
		a.setNullBit(i, rvT0)
	case OpBetween:
		a.loadNode(rvT0, int(n.A))
		a.loadNode(rvT1, int(n.B))
		a.slt(rvT2, rvT0, rvT1)
		a.xori(rvT2, rvT2, 1)
		a.loadNode(rvT1, int(n.C))
		a.slt(rvT3, rvT1, rvT0)
		a.xori(rvT3, rvT3, 1)
		a.and(rvT0, rvT2, rvT3)
		a.storeNode(i, rvT0)
		a.getNull(rvT0, int(n.A))
		a.getNull(rvT1, int(n.B))
		a.or(rvT0, rvT0, rvT1)
		a.getNull(rvT1, int(n.C))
		a.or(rvT0, rvT0, rvT1)
		a.setNullBit(i, rvT0)
	case OpNot:
		a.loadNode(rvT0, int(n.A))
		a.xori(rvT0, rvT0, 1)
		a.storeNode(i, rvT0)
		a.getNull(rvT0, int(n.A))
		a.setNullBit(i, rvT0)
	case OpAnd:
		// Branchless SQL 3VL AND.
		a.getNull(rvT0, int(n.A))
		a.loadNode(rvT1, int(n.A))
		a.xori(rvT3, rvT0, 1)
		a.xori(rvT4, rvT1, 1)
		a.and(rvT3, rvT3, rvT4)
		a.getNull(rvT5, int(n.B))
		a.loadNode(rvT6, int(n.B))
		a.xori(rvT4, rvT5, 1)
		a.xori(rvT2, rvT6, 1)
		a.and(rvT4, rvT4, rvT2)
		a.or(rvT3, rvT3, rvT4) // eitherFalse
		a.and(rvT1, rvT1, rvT6)
		a.xori(rvT4, rvT3, 1)
		a.and(rvT1, rvT1, rvT4)
		a.storeNode(i, rvT1)
		a.or(rvT0, rvT0, rvT5)
		a.and(rvT0, rvT0, rvT4)
		a.setNullBit(i, rvT0)
	case OpOr:
		// Branchless SQL 3VL OR.
		a.getNull(rvT0, int(n.A))
		a.loadNode(rvT1, int(n.A))
		a.xori(rvT3, rvT0, 1)
		a.and(rvT3, rvT3, rvT1)
		a.getNull(rvT5, int(n.B))
		a.loadNode(rvT6, int(n.B))
		a.xori(rvT4, rvT5, 1)
		a.and(rvT4, rvT4, rvT6)
		a.or(rvT3, rvT3, rvT4) // eitherTrue
		a.storeNode(i, rvT3)
		a.or(rvT0, rvT0, rvT5)
		a.xori(rvT4, rvT3, 1)
		a.and(rvT0, rvT0, rvT4)
		a.setNullBit(i, rvT0)
	case OpSelect:
		a.getNull(rvT0, int(n.A))
		a.loadNode(rvT1, int(n.A))
		a.xori(rvT0, rvT0, 1)
		a.and(rvT0, rvT0, rvT1)
		a.sltu(rvT0, rvZero, rvT0)
		a.sub(rvT3, rvZero, rvT0)
		a.loadNode(rvT1, int(n.B))
		a.loadNode(rvT2, int(n.C))
		a.xor(rvT1, rvT1, rvT2)
		a.and(rvT1, rvT1, rvT3)
		a.xor(rvT1, rvT2, rvT1)
		a.storeNode(i, rvT1)
		a.getNull(rvT1, int(n.B))
		a.getNull(rvT2, int(n.C))
		a.xor(rvT1, rvT1, rvT2)
		a.and(rvT1, rvT1, rvT0)
		a.xor(rvT1, rvT2, rvT1)
		a.setNullBit(i, rvT1)
	case OpCoalesce:
		a.getNull(rvT0, int(n.A))
		a.xori(rvT0, rvT0, 1)
		a.sub(rvT3, rvZero, rvT0)
		a.loadNode(rvT1, int(n.A))
		a.loadNode(rvT2, int(n.B))
		a.xor(rvT1, rvT1, rvT2)
		a.and(rvT1, rvT1, rvT3)
		a.xor(rvT1, rvT2, rvT1)
		a.storeNode(i, rvT1)
		a.getNull(rvT2, int(n.B))
		a.xori(rvT0, rvT0, 1)
		a.and(rvT2, rvT2, rvT0)
		a.setNullBit(i, rvT2)
	case OpIsNull:
		a.getNull(rvT0, int(n.A))
		a.storeNode(i, rvT0)
	case OpIsNotNull:
		a.getNull(rvT0, int(n.A))
		a.xori(rvT0, rvT0, 1)
		a.storeNode(i, rvT0)
	case OpMin2, OpMax2:
		a.loadNode(rvT0, int(n.A))
		a.loadNode(rvT1, int(n.B))
		a.emitMinMaxSelect(rvT0, rvT0, rvT1, rvT2, rvT3, n.Op == OpMax2)
		a.storeNode(i, rvT0)
		a.getNull(rvT0, int(n.A))
		a.getNull(rvT1, int(n.B))
		a.or(rvT0, rvT0, rvT1)
		a.setNullBit(i, rvT0)
	case OpDivConst, OpModConst:
		a.loadNode(rvT3, int(n.A))
		a.emitMagicDivMod(rvT0, rvT3, n.Imm, n.Op == OpModConst)
		a.storeNode(i, rvT0)
		a.getNull(rvT0, int(n.A))
		a.setNullBit(i, rvT0)
	case OpInBitset64:
		a.loadNode(rvT0, int(n.A))
		a.loadImm64(rvT1, n.Imm)
		a.sub(rvT0, rvT0, rvT1)
		a.sltiu(rvT2, rvT0, 64)
		a.loadImm64(rvT1, int64(n.Mask))
		a.srl(rvT1, rvT1, rvT0)
		a.andi(rvT1, rvT1, 1)
		a.and(rvT0, rvT1, rvT2)
		a.storeNode(i, rvT0)
		a.getNull(rvT0, int(n.A))
		a.setNullBit(i, rvT0)
	case OpBitsetLookup, OpBitsetSlot:
		if err := a.emitBitsetProbe(n, true); err != nil {
			return false, err
		}
		a.storeNode(i, rvT0)
		a.getNull(rvT0, int(n.A))
		a.setNullBit(i, rvT0)
	case OpHashMix64:
		a.loadNode(rvT0, int(n.A))
		a.emitSplitMix64(rvT0, rvT0, rvT1, rvT2)
		a.storeNode(i, rvT0)
		a.getNull(rvT0, int(n.A))
		a.setNullBit(i, rvT0)
	case OpNullIf:
		a.getNull(rvT0, int(n.A))
		a.getNull(rvT1, int(n.B))
		a.or(rvT2, rvT0, rvT1)
		eitherN := a.bne(rvT2, rvZero)
		a.loadNode(rvT0, int(n.A))
		a.loadNode(rvT1, int(n.B))
		notEq := a.bne(rvT0, rvT1)
		a.storeNode(i, rvZero)
		a.addi(rvT0, rvZero, 1)
		a.setNullBit(i, rvT0)
		doneNI := a.beq(rvZero, rvZero)
		a.patchBSafe(eitherN, len(a.w))
		a.patchBSafe(notEq, len(a.w))
		a.loadNode(rvT0, int(n.A))
		a.storeNode(i, rvT0)
		a.getNull(rvT0, int(n.A))
		a.setNullBit(i, rvT0)
		a.patchBSafe(doneNI, len(a.w))
	case OpIsDistinctFrom:
		a.getNull(rvT0, int(n.A))
		a.getNull(rvT1, int(n.B))
		diffN := a.bne(rvT0, rvT1)
		bothN := a.bne(rvT0, rvZero)
		a.loadNode(rvT0, int(n.A))
		a.loadNode(rvT1, int(n.B))
		a.xor(rvT0, rvT0, rvT1)
		a.sltu(rvT0, rvZero, rvT0)
		doneDF1 := a.beq(rvZero, rvZero)
		a.patchBSafe(bothN, len(a.w))
		a.addi(rvT0, rvZero, 0)
		doneDF2 := a.beq(rvZero, rvZero)
		a.patchBSafe(diffN, len(a.w))
		a.addi(rvT0, rvZero, 1)
		a.patchBSafe(doneDF1, len(a.w))
		a.patchBSafe(doneDF2, len(a.w))
		a.storeNode(i, rvT0)
	default:
		return false, nil
	}
	return true, nil
}

func (a *rvAsm) emitGroupNullCheck(gc int32) int {
	a.ld(rvA6, rvA0, offColNulls+gc)
	noGN := a.beq(rvA6, rvZero)
	a.srli(rvT0, rvA1, 6)
	a.slli(rvT0, rvT0, 3)
	a.add(rvA6, rvA6, rvT0)
	a.ld(rvT0, rvA6, 0)
	a.andi(rvT1, rvA1, 63)
	a.srl(rvT0, rvT0, rvT1)
	a.andi(rvT0, rvT0, 1)
	skipGrpN := a.bne(rvT0, rvZero)
	a.patchBSafe(noGN, len(a.w))
	return skipGrpN
}

func (a *rvAsm) emitIncOutCount() {
	a.ld(rvT0, rvA0, offOutCount)
	a.addi(rvT0, rvT0, 1)
	a.sd(rvA0, rvT0, offOutCount)
}

func (a *rvAsm) emitProjectionSink(p *Program) {
	outOff := int32(offOutI64Ptr)
	if p.Sink == SinkProjectF64 {
		outOff = int32(offOutF64Ptr)
	}
	a.loadNode(rvT0, p.ValueNode)
	a.ld(rvA6, rvA0, outOff)
	a.slli(rvT1, rvA1, 3)
	a.add(rvA6, rvA6, rvT1)
	a.sd(rvA6, rvT0, 0)
	a.getNull(rvT0, p.ValueNode)
	isNull := a.bne(rvT0, rvZero)
	a.emitIncOutCount()
	doneProj := a.beq(rvZero, rvZero)
	a.patchBSafe(isNull, len(a.w))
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
	a.patchBSafe(noNulls, len(a.w))
	a.patchBSafe(doneProj, len(a.w))
}

func (a *rvAsm) emitFilterIndicesSink() {
	a.ld(rvT0, rvA0, offOutCount)
	a.ld(rvT1, rvA0, offRowBase)
	a.add(rvT1, rvT1, rvA1)
	a.ld(rvA6, rvA0, offOutIndices)
	a.slli(rvT2, rvT0, 2)
	a.add(rvA6, rvA6, rvT2)
	a.sw(rvA6, rvT1, 0)
	a.addi(rvT0, rvT0, 1)
	a.sd(rvA0, rvT0, offOutCount)
}

func (a *rvAsm) emitFilterBitmaskSink() {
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
	a.emitIncOutCount()
}

// EmitRISCV64 compiles a statically verified Program into verified RV64IM
// machine code words (and their little-endian byte representation).
func (vp *VerifiedProgram) EmitRISCV64() ([]uint32, []byte, error) {
	if vp == nil {
		return nil, nil, ErrInvalidIR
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
		if !ok {
			return nil, nil, ErrUnsupported
		}
	}

	skipA, skipB, skipVal, skipGrpN, skipGrpR := -1, -1, -1, -1, -1
	if p.Sink == SinkProjectI64 {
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
		case SinkMinMaxSumCount:
			a.getNull(rvT0, p.ValueNode)
			skipVal = a.bne(rvT0, rvZero)
			a.loadNode(rvT0, p.ValueNode)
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
			a.patchBSafe(hasInit, len(a.w))
			a.ld(rvT1, rvA0, offOutMin)
			a.emitMinMaxSelect(rvT1, rvT0, rvT1, rvT2, rvT3, false)
			a.sd(rvA0, rvT1, offOutMin)
			a.ld(rvT1, rvA0, offOutMax)
			a.emitMinMaxSelect(rvT1, rvT0, rvT1, rvT2, rvT3, true)
			a.sd(rvA0, rvT1, offOutMax)
			a.patchBSafe(doneMM, len(a.w))
			a.emitIncOutCount()
		case SinkFilterIndices:
			a.emitFilterIndicesSink()
		case SinkFilterBitmask:
			a.emitFilterBitmaskSink()
		case SinkGroupCodeSum, SinkGroupMinMaxSumCount:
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
			a.loadNode(rvT0, p.ValueNode)
			a.slli(rvT2, rvT1, 3)
			a.ld(rvA6, rvA0, offGroupSums)
			a.add(rvA6, rvA6, rvT2)
			a.ld(rvT3, rvA6, 0)
			a.add(rvT3, rvT3, rvT0)
			a.sd(rvA6, rvT3, 0)
			if p.Sink == SinkGroupMinMaxSumCount {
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
				a.patchBSafe(hasGI, len(a.w))
				a.ld(rvA6, rvA0, offGroupMins)
				a.add(rvA6, rvA6, rvT2)
				a.ld(rvT4, rvA6, 0)
				a.emitMinMaxSelect(rvT4, rvT0, rvT4, rvT5, rvT6, false)
				a.sd(rvA6, rvT4, 0)
				a.ld(rvA6, rvA0, offGroupMaxs)
				a.add(rvA6, rvA6, rvT2)
				a.ld(rvT4, rvA6, 0)
				a.emitMinMaxSelect(rvT4, rvT0, rvT4, rvT5, rvT6, true)
				a.sd(rvA6, rvT4, 0)
				a.patchBSafe(doneGM, len(a.w))
			}
			a.ld(rvA6, rvA0, offGroupCounts)
			a.add(rvA6, rvA6, rvT2)
			a.ld(rvT3, rvA6, 0)
			a.addi(rvT3, rvT3, 1)
			a.sd(rvA6, rvT3, 0)
			a.emitIncOutCount()
		}
	}

	nextRow := len(a.w)
	for _, j := range []int{skipA, skipB, skipVal, skipGrpN, skipGrpR} {
		if j >= 0 {
			a.patchBSafe(j, nextRow)
		}
	}

	// Strict loop tail: ADDI A1, A1, 1; BLT A1, A2, loopHead.
	a.addi(rvA1, rvA1, 1)
	back := a.blt(rvA1, rvA2)
	a.patchBSafe(back, loopHead)

	a.patchBSafe(earlyRet, len(a.w))
	a.emit(rvRET)

	if a.branchOverflow {
		return nil, nil, ErrUnsupported
	}
	return finalizeWords(a.w, VerifyRISCV64Code, "rv64")
}
