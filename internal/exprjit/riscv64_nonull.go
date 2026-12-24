package exprjit

import (
	"encoding/binary"
	"fmt"
)

// EmitRISCV64NoNull compiles a verified Program assuming zero SQL NULLs across
// all input columns using a 4x-unrolled main loop plus a 1x scalar tail loop.
// Strictly uses caller-saved registers {T0..T6, A1..A7} with A0 immutable and
// never touches callee-saved registers or Go's g register (X27).
func EmitRISCV64NoNull(vp *VerifiedProgram) ([]uint32, []byte, error) {
	if vp == nil {
		return nil, nil, ErrInvalidIR
	}
	if vp.Program.Sink == SinkProjectI64 || vp.Program.Sink == SinkProjectF64 || vp.Program.Sink == SinkFilterBitmask || vp.Program.Sink == SinkHashGroupSum {
		return nil, nil, ErrUnsupported
	}
	for i := range vp.Program.Nodes {
		if vp.Program.Nodes[i].Op == OpNullIf {
			return nil, nil, ErrUnsupported
		}
	}
	if w, raw, err := emitRISCV64NoNullMode(vp, len(vp.Program.Nodes) <= 16); err == nil {
		return w, raw, nil
	} else if len(vp.Program.Nodes) <= 16 {
		// Retry without 4x unroll if the B-type branch offset (±1023 insns) overflowed.
		return emitRISCV64NoNullMode(vp, false)
	} else {
		return nil, nil, err
	}
}

func emitRISCV64NoNullMode(vp *VerifiedProgram, unroll bool) ([]uint32, []byte, error) {
	p := &vp.Program
	nodes := p.Nodes
	var a rvAsm

	// Guard RV64 B-type signed 13-bit byte offset ([-4096, +4094]).
	branchOverflow := false
	patchBSafe := func(pos, target int) {
		byteOff := int32((target - pos) * 4)
		if byteOff < -4096 || byteOff > 4094 {
			branchOverflow = true
			return
		}
		a.patchB(pos, target)
	}

	a.ld(rvA2, rvA0, offRowCount)
	earlyRet := a.beq(rvA2, rvZero)
	a.ld(rvA5, rvA0, offSpill)
	a.addi(rvA1, rvZero, 0) // rowIdx = 0

	emitEvalRow := func(rowReg uint32) {
		for i, n := range nodes {
			off := int32(i) * 8
			switch n.Op {
			case OpColRef:
				a.ld(rvA6, rvA0, offCols+int32(n.Col)*8)
				a.slli(rvT0, rowReg, 3)
				a.add(rvA6, rvA6, rvT0)
				a.ld(rvT0, rvA6, 0)
				a.sd(rvA5, rvT0, off)
			case OpConstI64:
				a.loadImm64(rvT0, n.Imm)
				a.sd(rvA5, rvT0, off)
			case OpNeg:
				a.ld(rvT0, rvA5, int32(n.A)*8)
				a.sub(rvT0, rvZero, rvT0)
				a.sd(rvA5, rvT0, off)
			case OpAbs:
				a.ld(rvT0, rvA5, int32(n.A)*8)
				a.srai(rvT1, rvT0, 63)
				a.xor(rvT0, rvT0, rvT1)
				a.sub(rvT0, rvT0, rvT1)
				a.sd(rvA5, rvT0, off)
			case OpAdd, OpSub, OpMul, OpBitAnd, OpBitOr, OpBitXor, OpShl, OpShr, OpAnd, OpOr:
				a.ld(rvT0, rvA5, int32(n.A)*8)
				a.ld(rvT1, rvA5, int32(n.B)*8)
				switch n.Op {
				case OpAdd:
					a.add(rvT0, rvT0, rvT1)
				case OpSub:
					a.sub(rvT0, rvT0, rvT1)
				case OpMul:
					a.mul(rvT0, rvT0, rvT1)
				case OpBitAnd, OpAnd:
					a.and(rvT0, rvT0, rvT1)
				case OpBitOr, OpOr:
					a.or(rvT0, rvT0, rvT1)
				case OpBitXor:
					a.xor(rvT0, rvT0, rvT1)
				case OpShl:
					a.sll(rvT0, rvT0, rvT1)
				case OpShr:
					a.sra(rvT0, rvT0, rvT1)
				}
				a.sd(rvA5, rvT0, off)
			case OpNot:
				a.ld(rvT0, rvA5, int32(n.A)*8)
				a.xori(rvT0, rvT0, 1)
				a.sd(rvA5, rvT0, off)
			case OpEq, OpNe, OpLt, OpLe, OpGt, OpGe:
				a.ld(rvT0, rvA5, int32(n.A)*8)
				a.ld(rvT1, rvA5, int32(n.B)*8)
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
				a.sd(rvA5, rvT0, off)
			case OpBetween:
				a.ld(rvT0, rvA5, int32(n.A)*8)
				a.ld(rvT1, rvA5, int32(n.B)*8)
				a.ld(rvT2, rvA5, int32(n.C)*8)
				a.slt(rvT3, rvT0, rvT1)
				a.xori(rvT3, rvT3, 1)
				a.slt(rvT4, rvT2, rvT0)
				a.xori(rvT4, rvT4, 1)
				a.and(rvT0, rvT3, rvT4)
				a.sd(rvA5, rvT0, off)
			case OpSelect:
				a.ld(rvT0, rvA5, int32(n.A)*8)
				a.ld(rvT1, rvA5, int32(n.B)*8)
				a.ld(rvT2, rvA5, int32(n.C)*8)
				a.sltu(rvT0, rvZero, rvT0)
				a.sub(rvT0, rvZero, rvT0) // -1 if true, 0 if false
				a.xor(rvT1, rvT1, rvT2)
				a.and(rvT1, rvT1, rvT0)
				a.xor(rvT0, rvT2, rvT1)
				a.sd(rvA5, rvT0, off)
			case OpCoalesce:
				// No-null fast path: A is guaranteed non-null.
				a.ld(rvT0, rvA5, int32(n.A)*8)
				a.sd(rvA5, rvT0, off)
			case OpIsNull:
				a.addi(rvT0, rvZero, 0)
				a.sd(rvA5, rvT0, off)
			case OpIsNotNull:
				a.addi(rvT0, rvZero, 1)
				a.sd(rvA5, rvT0, off)
			case OpMin2, OpMax2:
				a.ld(rvT0, rvA5, int32(n.A)*8)
				a.ld(rvT1, rvA5, int32(n.B)*8)
				if n.Op == OpMin2 {
					a.slt(rvT2, rvT1, rvT0)
				} else {
					a.slt(rvT2, rvT0, rvT1)
				}
				a.sub(rvT2, rvZero, rvT2)
				a.xor(rvT1, rvT1, rvT0)
				a.and(rvT1, rvT1, rvT2)
				a.xor(rvT0, rvT0, rvT1)
				a.sd(rvA5, rvT0, off)
			case OpDivConst:
				a.ld(rvT0, rvA5, int32(n.A)*8)
				a.emitMagicDivMod(rvT0, rvT0, n.Imm, false)
				a.sd(rvA5, rvT0, off)
			case OpModConst:
				a.ld(rvT0, rvA5, int32(n.A)*8)
				a.emitMagicDivMod(rvT0, rvT0, n.Imm, true)
				a.sd(rvA5, rvT0, off)
			case OpInBitset64:
				a.ld(rvT0, rvA5, int32(n.A)*8)
				a.loadImm64(rvT1, n.Imm)
				a.sub(rvT0, rvT0, rvT1)
				a.loadImm64(rvT1, int64(n.Mask))
				a.srl(rvT1, rvT1, rvT0)
				a.andi(rvT1, rvT1, 1)
				a.sltiu(rvT0, rvT0, 64)
				a.and(rvT0, rvT1, rvT0)
				a.sd(rvA5, rvT0, off)
			case OpBitsetLookup, OpBitsetSlot:
				ptrOff, bitsOff := int32(offBitsetPtr), int32(offBitsetBits)
				if n.Op == OpBitsetSlot {
					slot := int(n.Imm) & (MaxBitsets - 1)
					ptrOff = int32(offBitsetSlotsPtr + slot*8)
					bitsOff = int32(offBitsetSlotsBits + slot*8)
				}
				a.ld(rvT0, rvA5, int32(n.A)*8)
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
				a.sd(rvA5, rvT0, off)
			case OpPrefixEq, OpPrefixLt:
				a.ld(rvT0, rvA5, int32(n.A)*8)
				a.ld(rvT1, rvA5, int32(n.B)*8)
				if n.Op == OpPrefixEq {
					a.xor(rvT0, rvT0, rvT1)
					a.sltiu(rvT0, rvT0, 1)
				} else {
					a.sltu(rvT0, rvT0, rvT1)
				}
				a.sd(rvA5, rvT0, off)
			case OpHashMix64:
				a.ld(rvT0, rvA5, int32(n.A)*8)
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
				a.sd(rvA5, rvT0, off)
			case OpIsDistinctFrom:
				a.ld(rvT0, rvA5, int32(n.A)*8)
				a.ld(rvT1, rvA5, int32(n.B)*8)
				a.xor(rvT0, rvT0, rvT1)
				a.sltu(rvT0, rvZero, rvT0)
				a.sd(rvA5, rvT0, off)
			}
		}

		skipSink := -1
		if p.FilterNode >= 0 {
			a.ld(rvT0, rvA5, int32(p.FilterNode)*8)
			skipSink = a.beq(rvT0, rvZero)
		}
		switch p.Sink {
		case SinkCount:
			a.ld(rvT0, rvA0, offOutCount)
			a.addi(rvT0, rvT0, 1)
			a.sd(rvA0, rvT0, offOutCount)
		case SinkSumI64:
			a.ld(rvT0, rvA5, int32(p.ValueNode)*8)
			a.ld(rvT1, rvA0, offOutSum)
			a.add(rvT1, rvT1, rvT0)
			a.sd(rvA0, rvT1, offOutSum)
			a.ld(rvT2, rvA0, offOutCount)
			a.addi(rvT2, rvT2, 1)
			a.sd(rvA0, rvT2, offOutCount)
		case SinkMinMaxSumCount:
			a.ld(rvT0, rvA5, int32(p.ValueNode)*8)
			a.ld(rvT1, rvA0, offOutSum)
			a.add(rvT1, rvT1, rvT0)
			a.sd(rvA0, rvT1, offOutSum)
			a.ld(rvT2, rvA0, offOutCount)
			a.addi(rvT2, rvT2, 1)
			a.sd(rvA0, rvT2, offOutCount)
			a.ld(rvT3, rvA0, offHasMin)
			notFirst := a.bne(rvT3, rvZero)
			a.sd(rvA0, rvT0, offOutMin)
			a.sd(rvA0, rvT0, offOutMax)
			a.addi(rvT3, rvZero, 1)
			a.sd(rvA0, rvT3, offHasMin)
			doneMM := a.beq(rvZero, rvZero)
			a.patchB(notFirst, len(a.w))
			a.ld(rvT3, rvA0, offOutMin)
			a.slt(rvT4, rvT0, rvT3)
			a.sub(rvT4, rvZero, rvT4)
			a.xor(rvT5, rvT0, rvT3)
			a.and(rvT5, rvT5, rvT4)
			a.xor(rvT3, rvT3, rvT5)
			a.sd(rvA0, rvT3, offOutMin)
			a.ld(rvT3, rvA0, offOutMax)
			a.slt(rvT4, rvT3, rvT0)
			a.sub(rvT4, rvZero, rvT4)
			a.xor(rvT5, rvT0, rvT3)
			a.and(rvT5, rvT5, rvT4)
			a.xor(rvT3, rvT3, rvT5)
			a.sd(rvA0, rvT3, offOutMax)
			a.patchB(doneMM, len(a.w))
		case SinkFilterIndices:
			a.ld(rvT0, rvA0, offOutCount)
			a.ld(rvA6, rvA0, offOutIndices)
			a.slli(rvT1, rvT0, 2)
			a.add(rvA6, rvA6, rvT1)
			a.ld(rvT2, rvA0, offRowBase)
			a.add(rvT2, rvT2, rowReg)
			a.sw(rvA6, rvT2, 0)
			a.addi(rvT0, rvT0, 1)
			a.sd(rvA0, rvT0, offOutCount)
		case SinkGroupCodeSum:
			a.ld(rvA6, rvA0, offCols+int32(p.GroupCol)*8)
			a.slli(rvT0, rowReg, 3)
			a.add(rvA6, rvA6, rvT0)
			a.ld(rvT1, rvA6, 0) // g
			a.ld(rvT2, rvA0, offMaxGroups)
			oob := a.bgeu(rvT1, rvT2)
			a.slli(rvT3, rvT1, 3)
			a.ld(rvT4, rvA5, int32(p.ValueNode)*8)
			a.ld(rvA6, rvA0, offGroupSums)
			a.add(rvA6, rvA6, rvT3)
			a.ld(rvT5, rvA6, 0)
			a.add(rvT5, rvT5, rvT4)
			a.sd(rvA6, rvT5, 0)
			a.ld(rvA6, rvA0, offGroupCounts)
			a.add(rvA6, rvA6, rvT3)
			a.ld(rvT5, rvA6, 0)
			a.addi(rvT5, rvT5, 1)
			a.sd(rvA6, rvT5, 0)
			a.ld(rvT6, rvA0, offOutCount)
			a.addi(rvT6, rvT6, 1)
			a.sd(rvA0, rvT6, offOutCount)
			a.patchB(oob, len(a.w))
		case SinkGroupMinMaxSumCount:
			a.ld(rvA6, rvA0, offCols+int32(p.GroupCol)*8)
			a.slli(rvT0, rowReg, 3)
			a.add(rvA6, rvA6, rvT0)
			a.ld(rvT1, rvA6, 0) // g
			a.ld(rvT2, rvA0, offMaxGroups)
			oob := a.bgeu(rvT1, rvT2)
			a.slli(rvT3, rvT1, 3)
			a.ld(rvT4, rvA5, int32(p.ValueNode)*8)
			a.ld(rvA6, rvA0, offGroupSums)
			a.add(rvA6, rvA6, rvT3)
			a.ld(rvT5, rvA6, 0)
			a.add(rvT5, rvT5, rvT4)
			a.sd(rvA6, rvT5, 0)
			a.ld(rvA6, rvA0, offGroupCounts)
			a.add(rvA6, rvA6, rvT3)
			a.ld(rvT6, rvA6, 0)
			notFirst := a.bne(rvT6, rvZero)
			a.ld(rvA6, rvA0, offGroupMins)
			a.add(rvA6, rvA6, rvT3)
			a.sd(rvA6, rvT4, 0)
			a.ld(rvA6, rvA0, offGroupMaxs)
			a.add(rvA6, rvA6, rvT3)
			a.sd(rvA6, rvT4, 0)
			doneMM := a.beq(rvZero, rvZero)
			a.patchB(notFirst, len(a.w))
			a.ld(rvA6, rvA0, offGroupMins)
			a.add(rvA6, rvA6, rvT3)
			a.ld(rvT5, rvA6, 0)
			a.slt(rvT0, rvT4, rvT5)
			a.sub(rvT0, rvZero, rvT0)
			a.xor(rvT1, rvT4, rvT5)
			a.and(rvT1, rvT1, rvT0)
			a.xor(rvT5, rvT5, rvT1)
			a.sd(rvA6, rvT5, 0)
			a.ld(rvA6, rvA0, offGroupMaxs)
			a.add(rvA6, rvA6, rvT3)
			a.ld(rvT5, rvA6, 0)
			a.slt(rvT0, rvT5, rvT4)
			a.sub(rvT0, rvZero, rvT0)
			a.xor(rvT1, rvT4, rvT5)
			a.and(rvT1, rvT1, rvT0)
			a.xor(rvT5, rvT5, rvT1)
			a.sd(rvA6, rvT5, 0)
			a.patchB(doneMM, len(a.w))
			a.ld(rvA6, rvA0, offGroupCounts)
			a.add(rvA6, rvA6, rvT3)
			a.ld(rvT6, rvA6, 0)
			a.addi(rvT6, rvT6, 1)
			a.sd(rvA6, rvT6, 0)
			a.ld(rvT6, rvA0, offOutCount)
			a.addi(rvT6, rvT6, 1)
			a.sd(rvA0, rvT6, offOutCount)
			a.patchB(oob, len(a.w))
		}
		if skipSink >= 0 {
			a.patchB(skipSink, len(a.w))
		}
	}

	// 4x-unrolled main loop (skipped when RowCount < 4 or DAG too large for RV64 B-type range).
	if unroll {
		a.addi(rvT0, rvZero, 4)
		skipUnroll := a.blt(rvA2, rvT0)
		unrollHead := len(a.w)
		emitEvalRow(rvA1)
		a.addi(rvA7, rvA1, 1)
		emitEvalRow(rvA7)
		a.addi(rvA7, rvA1, 2)
		emitEvalRow(rvA7)
		a.addi(rvA7, rvA1, 3)
		emitEvalRow(rvA7)
		// Verified 4-row advance: ADDI A1, A1, 4; ADDI T0, A1, 3; BLT T0, A2, unrollHead
		a.addi(rvA1, rvA1, 4)
		a.addi(rvT0, rvA1, 3)
		backUnroll := a.blt(rvT0, rvA2)
		patchBSafe(backUnroll, unrollHead)
		patchBSafe(skipUnroll, len(a.w))
	}

	// 1x scalar tail loop for RowCount % 4 != 0 (skip if A1 >= A2, i.e., BGE = funct3 5).
	skipTail := len(a.w)
	a.emit(rvB(5, rvA1, rvA2, 0))
	tailHead := len(a.w)
	emitEvalRow(rvA1)
	a.addi(rvA1, rvA1, 1)
	backTail := a.blt(rvA1, rvA2)
	patchBSafe(backTail, tailHead)
	patchBSafe(skipTail, len(a.w))

	patchBSafe(earlyRet, len(a.w))
	a.emit(rvRET)

	if branchOverflow {
		return nil, nil, ErrUnsupported
	}
	if err := VerifyRISCV64Code(a.w); err != nil {
		return nil, nil, fmt.Errorf("%w (rv64-nonull, words=%d)", err, len(a.w))
	}
	raw := make([]byte, len(a.w)*4)
	for i, w := range a.w {
		binary.LittleEndian.PutUint32(raw[i*4:], w)
	}
	return a.w, raw, nil
}
