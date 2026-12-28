package exprjit

// EmitRISCV64NoNull compiles a verified Program assuming zero SQL NULLs across
// all input columns using a 4x-unrolled main loop plus a 1x scalar tail loop.
// Strictly uses caller-saved registers {T0..T6, A1..A7} with A0 immutable and
// never touches callee-saved registers or Go's g register (X27).
func (vp *VerifiedProgram) EmitRISCV64NoNull() ([]uint32, []byte, error) {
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
	if w, raw, err := vp.emitRISCV64NoNullMode(len(vp.Program.Nodes) <= 16); err == nil {
		return w, raw, nil
	} else if len(vp.Program.Nodes) <= 16 {
		// Retry without 4x unroll if the B-type branch offset (±1023 insns) overflowed.
		return vp.emitRISCV64NoNullMode(false)
	} else {
		return nil, nil, err
	}
}

func (vp *VerifiedProgram) emitRISCV64NoNullMode(unroll bool) ([]uint32, []byte, error) {
	p := &vp.Program
	nodes := p.Nodes
	var a rvAsm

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
				a.storeNode(i, rvT0)
			case OpConstI64:
				a.loadImm64(rvT0, n.Imm)
				a.storeNode(i, rvT0)
			case OpNeg:
				a.loadNode(rvT0, int(n.A))
				a.sub(rvT0, rvZero, rvT0)
				a.storeNode(i, rvT0)
			case OpAbs:
				a.loadNode(rvT0, int(n.A))
				a.srai(rvT1, rvT0, 63)
				a.xor(rvT0, rvT0, rvT1)
				a.sub(rvT0, rvT0, rvT1)
				a.storeNode(i, rvT0)
			case OpAdd, OpSub, OpMul, OpBitAnd, OpBitOr, OpBitXor, OpShl, OpShr, OpAnd, OpOr:
				a.loadNode(rvT0, int(n.A))
				a.loadNode(rvT1, int(n.B))
				a.emitIntBinary(n.Op, rvT0, rvT0, rvT1)
				a.storeNode(i, rvT0)
			case OpNot:
				a.loadNode(rvT0, int(n.A))
				a.xori(rvT0, rvT0, 1)
				a.storeNode(i, rvT0)
			case OpEq, OpNe, OpLt, OpLe, OpGt, OpGe, OpPrefixEq, OpPrefixLt:
				a.loadNode(rvT0, int(n.A))
				a.loadNode(rvT1, int(n.B))
				a.emitIntCmp(n.Op, rvT0, rvT0, rvT1)
				a.storeNode(i, rvT0)
			case OpBetween:
				a.loadNode(rvT0, int(n.A))
				a.loadNode(rvT1, int(n.B))
				a.slt(rvT3, rvT0, rvT1)
				a.xori(rvT3, rvT3, 1)
				a.loadNode(rvT2, int(n.C))
				a.slt(rvT4, rvT2, rvT0)
				a.xori(rvT4, rvT4, 1)
				a.and(rvT0, rvT3, rvT4)
				a.storeNode(i, rvT0)
			case OpSelect:
				a.loadNode(rvT0, int(n.A))
				a.loadNode(rvT1, int(n.B))
				a.loadNode(rvT2, int(n.C))
				a.sltu(rvT0, rvZero, rvT0)
				a.sub(rvT0, rvZero, rvT0)
				a.xor(rvT1, rvT1, rvT2)
				a.and(rvT1, rvT1, rvT0)
				a.xor(rvT0, rvT2, rvT1)
				a.storeNode(i, rvT0)
			case OpCoalesce:
				a.loadNode(rvT0, int(n.A))
				a.storeNode(i, rvT0)
			case OpIsNull:
				a.storeNode(i, rvZero)
			case OpIsNotNull:
				a.addi(rvT0, rvZero, 1)
				a.storeNode(i, rvT0)
			case OpMin2, OpMax2:
				a.loadNode(rvT0, int(n.A))
				a.loadNode(rvT1, int(n.B))
				a.emitMinMaxSelect(rvT0, rvT0, rvT1, rvT2, rvT3, n.Op == OpMax2)
				a.storeNode(i, rvT0)
			case OpDivConst, OpModConst:
				a.loadNode(rvT0, int(n.A))
				a.emitMagicDivMod(rvT0, rvT0, n.Imm, n.Op == OpModConst)
				a.storeNode(i, rvT0)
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
			case OpBitsetLookup, OpBitsetSlot:
				_ = a.emitBitsetProbe(n, false)
				a.sd(rvA5, rvT0, off)
			case OpHashMix64:
				a.loadNode(rvT0, int(n.A))
				a.emitSplitMix64(rvT0, rvT0, rvT1, rvT2)
				a.storeNode(i, rvT0)
			case OpIsDistinctFrom:
				a.loadNode(rvT0, int(n.A))
				a.loadNode(rvT1, int(n.B))
				a.xor(rvT0, rvT0, rvT1)
				a.sltu(rvT0, rvZero, rvT0)
				a.storeNode(i, rvT0)
			}
		}

		skipSink := -1
		if p.FilterNode >= 0 {
			a.loadNode(rvT0, p.FilterNode)
			skipSink = a.beq(rvT0, rvZero)
		}
		switch p.Sink {
		case SinkCount:
			a.emitIncOutCount()
		case SinkSumI64, SinkMinMaxSumCount:
			a.loadNode(rvT0, p.ValueNode)
			a.ld(rvT1, rvA0, offOutSum)
			a.add(rvT1, rvT1, rvT0)
			a.sd(rvA0, rvT1, offOutSum)
			if p.Sink == SinkMinMaxSumCount {
				a.ld(rvT3, rvA0, offHasMin)
				notFirst := a.bne(rvT3, rvZero)
				a.sd(rvA0, rvT0, offOutMin)
				a.sd(rvA0, rvT0, offOutMax)
				a.addi(rvT3, rvZero, 1)
				a.sd(rvA0, rvT3, offHasMin)
				doneMM := a.beq(rvZero, rvZero)
				a.patchBSafe(notFirst, len(a.w))
				a.ld(rvT3, rvA0, offOutMin)
				a.emitMinMaxSelect(rvT3, rvT0, rvT3, rvT4, rvT5, false)
				a.sd(rvA0, rvT3, offOutMin)
				a.ld(rvT3, rvA0, offOutMax)
				a.emitMinMaxSelect(rvT3, rvT0, rvT3, rvT4, rvT5, true)
				a.sd(rvA0, rvT3, offOutMax)
				a.patchBSafe(doneMM, len(a.w))
			}
			a.emitIncOutCount()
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
		case SinkGroupCodeSum, SinkGroupMinMaxSumCount:
			a.ld(rvA6, rvA0, offCols+int32(p.GroupCol)*8)
			a.slli(rvT0, rowReg, 3)
			a.add(rvA6, rvA6, rvT0)
			a.ld(rvT1, rvA6, 0)
			a.ld(rvT2, rvA0, offMaxGroups)
			oob := a.bgeu(rvT1, rvT2)
			a.slli(rvT3, rvT1, 3)
			a.loadNode(rvT4, p.ValueNode)
			a.ld(rvA6, rvA0, offGroupSums)
			a.add(rvA6, rvA6, rvT3)
			a.ld(rvT5, rvA6, 0)
			a.add(rvT5, rvT5, rvT4)
			a.sd(rvA6, rvT5, 0)
			if p.Sink == SinkGroupMinMaxSumCount {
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
				a.patchBSafe(notFirst, len(a.w))
				a.ld(rvA6, rvA0, offGroupMins)
				a.add(rvA6, rvA6, rvT3)
				a.ld(rvT5, rvA6, 0)
				a.emitMinMaxSelect(rvT5, rvT4, rvT5, rvT0, rvT1, false)
				a.sd(rvA6, rvT5, 0)
				a.ld(rvA6, rvA0, offGroupMaxs)
				a.add(rvA6, rvA6, rvT3)
				a.ld(rvT5, rvA6, 0)
				a.emitMinMaxSelect(rvT5, rvT4, rvT5, rvT0, rvT1, true)
				a.sd(rvA6, rvT5, 0)
				a.patchBSafe(doneMM, len(a.w))
			}
			a.ld(rvA6, rvA0, offGroupCounts)
			a.add(rvA6, rvA6, rvT3)
			a.ld(rvT5, rvA6, 0)
			a.addi(rvT5, rvT5, 1)
			a.sd(rvA6, rvT5, 0)
			a.emitIncOutCount()
			a.patchBSafe(oob, len(a.w))
		}
		if skipSink >= 0 {
			a.patchBSafe(skipSink, len(a.w))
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
		a.patchBSafe(backUnroll, unrollHead)
		a.patchBSafe(skipUnroll, len(a.w))
	}

	// 1x scalar tail loop for RowCount % 4 != 0 (skip if A1 >= A2, i.e., BGE = funct3 5).
	skipTail := len(a.w)
	a.emit(rvB(5, rvA1, rvA2, 0))
	tailHead := len(a.w)
	emitEvalRow(rvA1)
	a.addi(rvA1, rvA1, 1)
	backTail := a.blt(rvA1, rvA2)
	a.patchBSafe(backTail, tailHead)
	a.patchBSafe(skipTail, len(a.w))

	a.patchBSafe(earlyRet, len(a.w))
	a.emit(rvRET)

	if a.branchOverflow {
		return nil, nil, ErrUnsupported
	}
	return finalizeWords(a.w, VerifyRISCV64Code, "rv64-nonull")
}
