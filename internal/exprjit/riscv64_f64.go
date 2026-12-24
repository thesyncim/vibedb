package exprjit

import (
	"encoding/binary"
	"fmt"
)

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
func EmitRISCV64F64(vp *VerifiedProgram) ([]uint32, []byte, error) {
	if vp == nil {
		return nil, nil, ErrInvalidIR
	}
	if vp.Program.Sink == SinkTopKF64 {
		return nil, nil, ErrUnsupported
	}
	p := &vp.Program
	nodes := p.Nodes
	var a rvAsm

	branchOverflow := false
	patchBSafe := func(pos, target int) {
		byteOff := int32((target - pos) * 4)
		if byteOff < -4096 || byteOff > 4094 {
			branchOverflow = true
			return
		}
		a.patchB(pos, target)
	}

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
	loadN := func(dst uint32, idx int) { a.ld(dst, rvA5, int32(idx*8)) }
	storeN := func(idx int, src uint32) { a.sd(rvA5, src, int32(idx*8)) }

	emitColNull := func(nodeIdx int, c int32) {
		a.ld(rvA6, rvA0, offColNulls+c*8)
		skipN := a.beq(rvA6, rvZero)
		a.srli(rvT0, rvA1, 6)
		a.slli(rvT0, rvT0, 3)
		a.add(rvA6, rvA6, rvT0)
		a.ld(rvT0, rvA6, 0)
		a.andi(rvT1, rvA1, 63)
		a.srl(rvT0, rvT0, rvT1)
		setNullBit(nodeIdx, rvT0)
		patchBSafe(skipN, len(a.w))
	}

	a.ld(rvA2, rvA0, offRowCount)
	earlyRet := a.beq(rvA2, rvZero)
	a.ld(rvA5, rvA0, offSpill)
	a.addi(rvA1, rvZero, 0)

	loopHead := len(a.w)
	a.addi(rvA3, rvZero, 0)
	a.addi(rvA4, rvZero, 0)

	for i, n := range nodes {
		switch n.Op {
		case OpColRef, OpF64ColRef:
			c := int32(n.Col)
			baseOff := int32(offCols)
			if n.Op == OpF64ColRef {
				baseOff = int32(offF64Cols)
			}
			a.ld(rvA6, rvA0, baseOff+c*8)
			a.slli(rvT0, rvA1, 3)
			a.add(rvA6, rvA6, rvT0)
			a.ld(rvT0, rvA6, 0)
			storeN(i, rvT0)
			emitColNull(i, c)
		case OpConstI64, OpF64Const:
			a.loadImm64(rvT0, n.Imm)
			storeN(i, rvT0)
		case OpNeg:
			loadN(rvT0, int(n.A))
			a.sub(rvT0, rvZero, rvT0)
			storeN(i, rvT0)
			getNull(rvT0, int(n.A))
			setNullBit(i, rvT0)
		case OpAdd, OpSub, OpMul, OpBitAnd, OpBitOr, OpBitXor, OpShl, OpShr:
			loadN(rvT0, int(n.A))
			loadN(rvT1, int(n.B))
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
			storeN(i, rvT0)
			getNull(rvT0, int(n.A))
			getNull(rvT1, int(n.B))
			a.or(rvT0, rvT0, rvT1)
			setNullBit(i, rvT0)
		case OpEq, OpNe, OpLt, OpLe, OpGt, OpGe:
			loadN(rvT0, int(n.A))
			loadN(rvT1, int(n.B))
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
			storeN(i, rvT0)
			getNull(rvT0, int(n.A))
			getNull(rvT1, int(n.B))
			a.or(rvT0, rvT0, rvT1)
			setNullBit(i, rvT0)
		case OpF64Neg:
			loadN(rvT0, int(n.A))
			a.loadImm64(rvT1, -1<<63)
			a.xor(rvT0, rvT0, rvT1)
			storeN(i, rvT0)
			getNull(rvT0, int(n.A))
			setNullBit(i, rvT0)
		case OpF64Abs:
			loadN(rvT0, int(n.A))
			a.loadImm64(rvT1, 0x7FFFFFFFFFFFFFFF)
			a.and(rvT0, rvT0, rvT1)
			storeN(i, rvT0)
			getNull(rvT0, int(n.A))
			setNullBit(i, rvT0)
		case OpF64Add, OpF64Sub, OpF64Mul, OpF64Div:
			loadN(rvT0, int(n.A))
			loadN(rvT1, int(n.B))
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
			storeN(i, rvT0)
			getNull(rvT0, int(n.A))
			getNull(rvT1, int(n.B))
			a.or(rvT0, rvT0, rvT1)
			setNullBit(i, rvT0)
		case OpF64Eq, OpF64Ne, OpF64Lt, OpF64Le, OpF64Gt, OpF64Ge:
			loadN(rvT0, int(n.A))
			loadN(rvT1, int(n.B))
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
			storeN(i, rvT0)
			getNull(rvT0, int(n.A))
			getNull(rvT1, int(n.B))
			a.or(rvT0, rvT0, rvT1)
			setNullBit(i, rvT0)
		case OpI64ToF64:
			loadN(rvT0, int(n.A))
			a.fcvtDL(0, rvT0)
			a.fmvXD(rvT0, 0)
			storeN(i, rvT0)
			getNull(rvT0, int(n.A))
			setNullBit(i, rvT0)
		case OpNot:
			loadN(rvT0, int(n.A))
			a.xori(rvT0, rvT0, 1)
			storeN(i, rvT0)
			getNull(rvT0, int(n.A))
			setNullBit(i, rvT0)
		case OpAnd:
			getNull(rvT0, int(n.A))
			loadN(rvT1, int(n.A))
			a.or(rvT1, rvT1, rvT0)
			aF := a.beq(rvT1, rvZero)
			getNull(rvT0, int(n.B))
			loadN(rvT1, int(n.B))
			a.or(rvT1, rvT1, rvT0)
			bF := a.beq(rvT1, rvZero)
			getNull(rvT0, int(n.A))
			getNull(rvT1, int(n.B))
			a.or(rvT0, rvT0, rvT1)
			setNullBit(i, rvT0)
			a.xori(rvT0, rvT0, 1)
			storeN(i, rvT0)
			doneAnd := a.beq(rvZero, rvZero)
			patchBSafe(aF, len(a.w))
			patchBSafe(bF, len(a.w))
			storeN(i, rvZero)
			patchBSafe(doneAnd, len(a.w))
		case OpOr:
			getNull(rvT0, int(n.A))
			loadN(rvT1, int(n.A))
			a.xori(rvT0, rvT0, 1)
			a.and(rvT1, rvT1, rvT0)
			aT := a.bne(rvT1, rvZero)
			getNull(rvT0, int(n.B))
			loadN(rvT1, int(n.B))
			a.xori(rvT0, rvT0, 1)
			a.and(rvT1, rvT1, rvT0)
			bT := a.bne(rvT1, rvZero)
			getNull(rvT0, int(n.A))
			getNull(rvT1, int(n.B))
			a.or(rvT0, rvT0, rvT1)
			setNullBit(i, rvT0)
			storeN(i, rvZero)
			doneOr := a.beq(rvZero, rvZero)
			patchBSafe(aT, len(a.w))
			patchBSafe(bT, len(a.w))
			a.addi(rvT0, rvZero, 1)
			storeN(i, rvT0)
			patchBSafe(doneOr, len(a.w))
		case OpIsNull:
			getNull(rvT0, int(n.A))
			storeN(i, rvT0)
		case OpIsNotNull:
			getNull(rvT0, int(n.A))
			a.xori(rvT0, rvT0, 1)
			storeN(i, rvT0)
		case OpInBitset64:
			loadN(rvT0, int(n.A))
			a.loadImm64(rvT1, n.Imm)
			a.sub(rvT0, rvT0, rvT1)
			a.loadImm64(rvT1, int64(n.Mask))
			a.srl(rvT1, rvT1, rvT0)
			a.andi(rvT1, rvT1, 1)
			a.sltiu(rvT0, rvT0, 64)
			a.and(rvT0, rvT1, rvT0)
			storeN(i, rvT0)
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
			loadN(rvT0, int(n.A))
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
			patchBSafe(oob, len(a.w))
			a.addi(rvT0, rvZero, 0)
			patchBSafe(doneP, len(a.w))
			storeN(i, rvT0)
			getNull(rvT0, int(n.A))
			setNullBit(i, rvT0)
		case OpPrefixEq, OpPrefixLt:
			loadN(rvT0, int(n.A))
			loadN(rvT1, int(n.B))
			if n.Op == OpPrefixEq {
				a.xor(rvT0, rvT0, rvT1)
				a.sltiu(rvT0, rvT0, 1)
			} else {
				a.sltu(rvT0, rvT0, rvT1)
			}
			storeN(i, rvT0)
			getNull(rvT0, int(n.A))
			getNull(rvT1, int(n.B))
			a.or(rvT0, rvT0, rvT1)
			setNullBit(i, rvT0)
		case OpSelect:
			getNull(rvT0, int(n.A))
			loadN(rvT1, int(n.A))
			a.xori(rvT0, rvT0, 1)
			a.and(rvT1, rvT1, rvT0)
			pickC := a.beq(rvT1, rvZero)
			loadN(rvT0, int(n.B))
			storeN(i, rvT0)
			getNull(rvT0, int(n.B))
			setNullBit(i, rvT0)
			doneSel := a.beq(rvZero, rvZero)
			patchBSafe(pickC, len(a.w))
			loadN(rvT0, int(n.C))
			storeN(i, rvT0)
			getNull(rvT0, int(n.C))
			setNullBit(i, rvT0)
			patchBSafe(doneSel, len(a.w))
		case OpCoalesce:
			getNull(rvT0, int(n.A))
			pickB := a.bne(rvT0, rvZero)
			loadN(rvT0, int(n.A))
			storeN(i, rvT0)
			doneCoal := a.beq(rvZero, rvZero)
			patchBSafe(pickB, len(a.w))
			loadN(rvT0, int(n.B))
			storeN(i, rvT0)
			getNull(rvT0, int(n.B))
			setNullBit(i, rvT0)
			patchBSafe(doneCoal, len(a.w))
		case OpNullIf:
			getNull(rvT0, int(n.A))
			getNull(rvT1, int(n.B))
			a.or(rvT2, rvT0, rvT1)
			eitherN := a.bne(rvT2, rvZero)
			loadN(rvT0, int(n.A))
			loadN(rvT1, int(n.B))
			notEq := a.bne(rvT0, rvT1)
			storeN(i, rvZero)
			a.addi(rvT0, rvZero, 1)
			setNullBit(i, rvT0)
			doneNI := a.beq(rvZero, rvZero)
			patchBSafe(eitherN, len(a.w))
			patchBSafe(notEq, len(a.w))
			loadN(rvT0, int(n.A))
			storeN(i, rvT0)
			getNull(rvT0, int(n.A))
			setNullBit(i, rvT0)
			patchBSafe(doneNI, len(a.w))
		case OpIsDistinctFrom:
			getNull(rvT0, int(n.A))
			getNull(rvT1, int(n.B))
			diffN := a.bne(rvT0, rvT1)
			bothN := a.bne(rvT0, rvZero)
			loadN(rvT0, int(n.A))
			loadN(rvT1, int(n.B))
			a.xor(rvT0, rvT0, rvT1)
			a.sltu(rvT0, rvZero, rvT0)
			doneDF1 := a.beq(rvZero, rvZero)
			patchBSafe(bothN, len(a.w))
			a.addi(rvT0, rvZero, 0)
			doneDF2 := a.beq(rvZero, rvZero)
			patchBSafe(diffN, len(a.w))
			a.addi(rvT0, rvZero, 1)
			patchBSafe(doneDF1, len(a.w))
			patchBSafe(doneDF2, len(a.w))
			storeN(i, rvT0)
		case OpBetween:
			loadN(rvT0, int(n.A))
			loadN(rvT1, int(n.B))
			a.slt(rvT2, rvT0, rvT1)
			a.xori(rvT2, rvT2, 1)
			loadN(rvT1, int(n.C))
			a.slt(rvT3, rvT1, rvT0)
			a.xori(rvT3, rvT3, 1)
			a.and(rvT0, rvT2, rvT3)
			storeN(i, rvT0)
			getNull(rvT0, int(n.A))
			getNull(rvT1, int(n.B))
			a.or(rvT0, rvT0, rvT1)
			getNull(rvT1, int(n.C))
			a.or(rvT0, rvT0, rvT1)
			setNullBit(i, rvT0)
		case OpF64Between:
			loadN(rvT0, int(n.A))
			loadN(rvT1, int(n.B))
			a.fmvDX(0, rvT0)
			a.fmvDX(1, rvT1)
			a.fleD(rvT2, 1, 0) // b <= a
			loadN(rvT1, int(n.C))
			a.fmvDX(1, rvT1)
			a.fleD(rvT3, 0, 1) // a <= c
			a.and(rvT0, rvT2, rvT3)
			storeN(i, rvT0)
			getNull(rvT0, int(n.A))
			getNull(rvT1, int(n.B))
			a.or(rvT0, rvT0, rvT1)
			getNull(rvT1, int(n.C))
			a.or(rvT0, rvT0, rvT1)
			setNullBit(i, rvT0)
		case OpF64Min2, OpF64Max2:
			loadN(rvT0, int(n.A))
			loadN(rvT1, int(n.B))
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
			storeN(i, rvT0)
			getNull(rvT0, int(n.A))
			getNull(rvT1, int(n.B))
			a.or(rvT0, rvT0, rvT1)
			setNullBit(i, rvT0)
		case OpF64Sqrt:
			loadN(rvT0, int(n.A))
			a.fmvDX(0, rvT0)
			a.fsqrtD(0, 0)
			a.fmvXD(rvT0, 0)
			storeN(i, rvT0)
			getNull(rvT0, int(n.A))
			setNullBit(i, rvT0)
		case OpF64Select:
			getNull(rvT0, int(n.A))
			takeC1 := a.bne(rvT0, rvZero)
			loadN(rvT0, int(n.A))
			takeC2 := a.beq(rvT0, rvZero)
			loadN(rvT0, int(n.B))
			storeN(i, rvT0)
			getNull(rvT0, int(n.B))
			setNullBit(i, rvT0)
			doneSel := a.beq(rvZero, rvZero)
			patchBSafe(takeC1, len(a.w))
			patchBSafe(takeC2, len(a.w))
			loadN(rvT0, int(n.C))
			storeN(i, rvT0)
			getNull(rvT0, int(n.C))
			setNullBit(i, rvT0)
			patchBSafe(doneSel, len(a.w))
		case OpF64Coalesce:
			getNull(rvT0, int(n.A))
			pickB := a.bne(rvT0, rvZero)
			loadN(rvT0, int(n.A))
			storeN(i, rvT0)
			doneCoal := a.beq(rvZero, rvZero)
			patchBSafe(pickB, len(a.w))
			loadN(rvT0, int(n.B))
			storeN(i, rvT0)
			getNull(rvT0, int(n.B))
			setNullBit(i, rvT0)
			patchBSafe(doneCoal, len(a.w))
		case OpF64IsNull:
			getNull(rvT0, int(n.A))
			storeN(i, rvT0)
		case OpF64IsNotNull:
			getNull(rvT0, int(n.A))
			a.xori(rvT0, rvT0, 1)
			storeN(i, rvT0)
		case OpF64ToI64Trunc:
			loadN(rvT0, int(n.A))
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
			patchBSafe(isNaN, len(a.w))
			a.addi(rvT0, rvZero, 0)
			doneT2 := a.beq(rvZero, rvZero)
			patchBSafe(isHi, len(a.w))
			a.loadImm64(rvT0, 0x7FFFFFFFFFFFFFFF)
			doneT3 := a.beq(rvZero, rvZero)
			patchBSafe(isLo, len(a.w))
			a.loadImm64(rvT0, -1<<63)
			patchBSafe(doneT1, len(a.w))
			patchBSafe(doneT2, len(a.w))
			patchBSafe(doneT3, len(a.w))
			storeN(i, rvT0)
			getNull(rvT0, int(n.A))
			setNullBit(i, rvT0)
		default:
			return nil, nil, ErrUnsupported
		}
	}

	skipA, skipB, skipVal, skipGrpN, skipGrpR := -1, -1, -1, -1, -1
	if p.Sink == SinkProjectI64 || p.Sink == SinkProjectF64 {
		outOff := int32(offOutF64Ptr)
		if p.Sink == SinkProjectI64 {
			outOff = int32(offOutI64Ptr)
		}
		loadN(rvT0, p.ValueNode)
		a.ld(rvA6, rvA0, outOff)
		a.slli(rvT1, rvA1, 3)
		a.add(rvA6, rvA6, rvT1)
		a.sd(rvA6, rvT0, 0)
		getNull(rvT0, p.ValueNode)
		isNull := a.bne(rvT0, rvZero)
		a.ld(rvT0, rvA0, offOutCount)
		a.addi(rvT0, rvT0, 1)
		a.sd(rvA0, rvT0, offOutCount)
		doneProj := a.beq(rvZero, rvZero)
		patchBSafe(isNull, len(a.w))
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
		patchBSafe(noNulls, len(a.w))
		patchBSafe(doneProj, len(a.w))
	} else {
		if p.FilterNode >= 0 {
			getNull(rvT0, p.FilterNode)
			skipA = a.bne(rvT0, rvZero)
			loadN(rvT0, p.FilterNode)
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
			loadN(rvT0, p.ValueNode)
			a.ld(rvT1, rvA0, offOutSum)
			a.add(rvT1, rvT1, rvT0)
			a.sd(rvA0, rvT1, offOutSum)
			a.ld(rvT0, rvA0, offOutCount)
			a.addi(rvT0, rvT0, 1)
			a.sd(rvA0, rvT0, offOutCount)
		case SinkFilterIndices:
			a.ld(rvT0, rvA0, offOutCount)
			a.ld(rvA6, rvA0, offOutIndices)
			a.slli(rvT1, rvT0, 2)
			a.add(rvA6, rvA6, rvT1)
			a.ld(rvT2, rvA0, offRowBase)
			a.add(rvT2, rvT2, rvA1)
			a.sw(rvA6, rvT2, 0)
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
		case SinkSumF64:
			getNull(rvT0, p.ValueNode)
			skipVal = a.bne(rvT0, rvZero)
			loadN(rvT0, p.ValueNode)
			a.ld(rvT1, rvA0, offOutSum)
			a.fmvDX(0, rvT1)
			a.fmvDX(1, rvT0)
			a.faddD(0, 0, 1)
			a.fmvXD(rvT1, 0)
			a.sd(rvA0, rvT1, offOutSum)
			a.ld(rvT0, rvA0, offOutCount)
			a.addi(rvT0, rvT0, 1)
			a.sd(rvA0, rvT0, offOutCount)
		case SinkMinMaxSumCountF64:
			getNull(rvT0, p.ValueNode)
			skipVal = a.bne(rvT0, rvZero)
			loadN(rvT0, p.ValueNode)
			a.ld(rvT1, rvA0, offOutSum)
			a.fmvDX(0, rvT1)
			a.fmvDX(1, rvT0)
			a.faddD(0, 0, 1)
			a.fmvXD(rvT1, 0)
			a.sd(rvA0, rvT1, offOutSum)
			a.ld(rvT2, rvA0, offHasMin)
			hasM := a.bne(rvT2, rvZero)
			a.sd(rvA0, rvT0, offOutMin)
			a.sd(rvA0, rvT0, offOutMax)
			a.addi(rvT2, rvZero, 1)
			a.sd(rvA0, rvT2, offHasMin)
			doneM := a.beq(rvZero, rvZero)
			patchBSafe(hasM, len(a.w))
			a.ld(rvT2, rvA0, offOutMin)
			a.fmvDX(0, rvT2)
			a.fltD(rvT3, 1, 0)
			noMn := a.beq(rvT3, rvZero)
			a.sd(rvA0, rvT0, offOutMin)
			patchBSafe(noMn, len(a.w))
			a.ld(rvT2, rvA0, offOutMax)
			a.fmvDX(0, rvT2)
			a.fltD(rvT3, 0, 1)
			noMx := a.beq(rvT3, rvZero)
			a.sd(rvA0, rvT0, offOutMax)
			patchBSafe(noMx, len(a.w))
			patchBSafe(doneM, len(a.w))
			a.ld(rvT0, rvA0, offOutCount)
			a.addi(rvT0, rvT0, 1)
			a.sd(rvA0, rvT0, offOutCount)
		case SinkGroupCodeSumF64:
			getNull(rvT0, p.ValueNode)
			skipVal = a.bne(rvT0, rvZero)
			gc := int32(p.GroupCol)
			a.ld(rvA6, rvA0, offColNulls+gc*8)
			noGN := a.beq(rvA6, rvZero)
			a.srli(rvT0, rvA1, 6)
			a.slli(rvT0, rvT0, 3)
			a.add(rvA6, rvA6, rvT0)
			a.ld(rvT0, rvA6, 0)
			a.andi(rvT1, rvA1, 63)
			a.srl(rvT0, rvT0, rvT1)
			a.andi(rvT0, rvT0, 1)
			skipGrpN = a.bne(rvT0, rvZero)
			patchBSafe(noGN, len(a.w))
			a.ld(rvA6, rvA0, offCols+gc*8)
			a.slli(rvT0, rvA1, 3)
			a.add(rvA6, rvA6, rvT0)
			a.ld(rvT1, rvA6, 0)
			a.ld(rvT2, rvA0, offMaxGroups)
			skipGrpR = a.bgeu(rvT1, rvT2)
			a.slli(rvT3, rvT1, 3)
			loadN(rvT4, p.ValueNode)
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
			a.ld(rvT6, rvA0, offOutCount)
			a.addi(rvT6, rvT6, 1)
			a.sd(rvA0, rvT6, offOutCount)
		default:
			return nil, nil, ErrUnsupported
		}
	}

	next := len(a.w)
	for _, j := range []int{skipA, skipB, skipVal, skipGrpN, skipGrpR} {
		if j >= 0 {
			patchBSafe(j, next)
		}
	}

	a.addi(rvA1, rvA1, 1)
	back := a.blt(rvA1, rvA2)
	patchBSafe(back, loopHead)

	patchBSafe(earlyRet, len(a.w))
	a.emit(rvRET)

	if branchOverflow {
		return nil, nil, ErrUnsupported
	}
	if err := VerifyRISCV64Code(a.w); err != nil {
		return nil, nil, fmt.Errorf("%w (rv64d-f64, words=%d)", err, len(a.w))
	}
	raw := make([]byte, len(a.w)*4)
	for i, w := range a.w {
		binary.LittleEndian.PutUint32(raw[i*4:], w)
	}
	return a.w, raw, nil
}
