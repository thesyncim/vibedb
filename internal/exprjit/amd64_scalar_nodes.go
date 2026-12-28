package exprjit

// Both scalar emitters use R10/R11 for the two null words and args.Spill
// for the 64-bit payload of each node. Reading a null bit clobbers RDX.

func (a *x64Asm) getNull(dst uint8, nodeIdx int) {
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

func (a *x64Asm) setNullBit(nodeIdx int, src uint8) {
	bit := uint8(nodeIdx & 63)
	// Each node is written once after clearing both masks at row entry.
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

func (a *x64Asm) loadNode(dst uint8, nodeIdx int) {
	a.loadDisp32(x64R9, x64RDI, offSpill)
	a.loadDisp32(dst, x64R9, uint32(nodeIdx*8))
}

func (a *x64Asm) storeNode(nodeIdx int, src uint8) {
	a.loadDisp32(x64R9, x64RDI, offSpill)
	a.storeDisp32(x64R9, src, uint32(nodeIdx*8))
}

func (a *x64Asm) storeBinary(i int, n Node) {
	a.storeNode(i, x64RAX)
	a.getNull(x64RAX, int(n.A))
	a.getNull(x64RCX, int(n.B))
	a.orRR(x64RAX, x64RCX)
	a.setNullBit(i, x64RAX)
}

func (a *x64Asm) storeUnary(i int, n Node) {
	a.storeNode(i, x64RAX)
	a.getNull(x64RAX, int(n.A))
	a.setNullBit(i, x64RAX)
}

func (a *x64Asm) emitColumn(i int, n Node) {
	c := uint32(n.Col)
	off := uint32(offCols)
	if n.Op == OpF64ColRef {
		off = uint32(offF64Cols)
	}
	a.loadDisp32(x64R9, x64RDI, off+c*8)
	a.loadIdx8(x64RAX, x64R9, x64RSI)
	a.storeNode(i, x64RAX)
	a.loadDisp32(x64R9, x64RDI, offColNulls+c*8)
	a.testRR(x64R9, x64R9)
	skipN := a.jccRel32(x64CondE)
	a.movRR(x64RCX, x64RSI)
	a.shrImm(x64RCX, 6)
	a.loadIdx8(x64RAX, x64R9, x64RCX)
	a.movRR(x64RCX, x64RSI)
	a.shrCL(x64RAX)
	a.setNullBit(i, x64RAX)
	a.patchRel32(skipN, len(a.b))
}

func (a *x64Asm) emitNeg(i int, n Node) {
	a.loadNode(x64RAX, int(n.A))
	a.negR(x64RAX)
	a.storeUnary(i, n)
}

func (a *x64Asm) emitIntBinary(i int, n Node) {
	a.loadNode(x64RAX, int(n.A))
	a.loadNode(x64RCX, int(n.B))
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
	a.storeBinary(i, n)
}

func (a *x64Asm) emitIntCompare(i int, n Node) {
	a.loadNode(x64RAX, int(n.A))
	a.loadNode(x64RCX, int(n.B))
	a.cmpRR(x64RAX, x64RCX)
	cond := x64CondE
	switch n.Op {
	case OpNe:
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
	a.setCC(cond, x64RAX)
	a.storeBinary(i, n)
}

func (a *x64Asm) emitInBitset(i int, n Node) {
	a.loadNode(x64RAX, int(n.A))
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
	a.storeNode(i, x64RDX)
	a.getNull(x64RAX, int(n.A))
	a.setNullBit(i, x64RAX)
}

func (a *x64Asm) emitLookup(i int, n Node) error {
	ptrOff, bitsOff := uint32(offBitsetPtr), uint32(offBitsetBits)
	if n.Op == OpBitsetSlot {
		slot := int(n.Imm)
		if slot < 0 || slot >= MaxBitsets {
			return ErrInvalidIR
		}
		ptrOff = uint32(offBitsetSlotsPtr + slot*8)
		bitsOff = uint32(offBitsetSlotsBits + slot*8)
	}
	a.loadNode(x64RAX, int(n.A))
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
	a.storeNode(i, x64RDX)
	a.getNull(x64RAX, int(n.A))
	a.setNullBit(i, x64RAX)
	return nil
}

func (a *x64Asm) emitPrefix(i int, n Node) {
	a.loadNode(x64RAX, int(n.A))
	a.loadNode(x64RCX, int(n.B))
	a.cmpRR(x64RAX, x64RCX)
	cond := x64CondE
	if n.Op == OpPrefixLt {
		cond = x64CondB
	}
	a.setCC(cond, x64RAX)
	a.storeBinary(i, n)
}

func (a *x64Asm) emitBetween(i int, n Node) {
	a.loadNode(x64RAX, int(n.A))
	a.loadNode(x64RCX, int(n.B))
	a.cmpRR(x64RAX, x64RCX)
	a.setCC(x64CondGE, x64RDX)
	a.loadNode(x64RCX, int(n.C))
	a.cmpRR(x64RAX, x64RCX)
	a.setCC(x64CondLE, x64RAX)
	a.andRR(x64RAX, x64RDX)
	a.storeNode(i, x64RAX)
	a.getNull(x64RAX, int(n.A))
	a.getNull(x64RCX, int(n.B))
	a.orRR(x64RAX, x64RCX)
	a.getNull(x64RCX, int(n.C))
	a.orRR(x64RAX, x64RCX)
	a.setNullBit(i, x64RAX)
}

func x64CondForCmp(op Op) uint8 {
	switch op {
	case OpEq, OpPrefixEq:
		return x64CondE
	case OpNe:
		return x64CondNE
	case OpLt:
		return x64CondL
	case OpPrefixLt:
		return x64CondB
	case OpLe:
		return x64CondLE
	case OpGt:
		return x64CondG
	default:
		return x64CondGE
	}
}

func (a *x64Asm) emitSplitMix64(dst, tmp uint8) {
	a.movRR(tmp, dst)
	a.shrImm(tmp, 30)
	a.xorRR(dst, tmp)
	a.movImm64(tmp, splitMix64C1)
	a.imulRR(dst, tmp)
	a.movRR(tmp, dst)
	a.shrImm(tmp, 27)
	a.xorRR(dst, tmp)
	a.movImm64(tmp, splitMix64C2)
	a.imulRR(dst, tmp)
	a.movRR(tmp, dst)
	a.shrImm(tmp, 31)
	a.xorRR(dst, tmp)
}

func (a *x64Asm) emitAnd3VL(i int, n Node) {
	a.getNull(x64RCX, int(n.A))
	a.loadNode(x64RAX, int(n.A))
	a.orRR(x64RAX, x64RCX)
	a.testRR(x64RAX, x64RAX)
	aF := a.jccRel32(x64CondE)
	a.getNull(x64RCX, int(n.B))
	a.loadNode(x64RAX, int(n.B))
	a.orRR(x64RAX, x64RCX)
	a.testRR(x64RAX, x64RAX)
	bF := a.jccRel32(x64CondE)
	a.getNull(x64RAX, int(n.A))
	a.getNull(x64RCX, int(n.B))
	a.orRR(x64RAX, x64RCX)
	a.setNullBit(i, x64RAX)
	a.movImm64(x64RCX, 1)
	a.xorRR(x64RAX, x64RCX)
	a.storeNode(i, x64RAX)
	doneAnd := a.jmpRel32()
	a.patchRel32(aF, len(a.b))
	a.patchRel32(bF, len(a.b))
	a.xorRR(x64RAX, x64RAX)
	a.storeNode(i, x64RAX)
	a.patchRel32(doneAnd, len(a.b))
}

func (a *x64Asm) emitOr3VL(i int, n Node) {
	a.loadNode(x64RAX, int(n.A))
	a.getNull(x64RCX, int(n.A))
	a.testRR(x64RCX, x64RCX)
	a.movImm64(x64RDX, 0)
	a.cmovCC(x64CondNE, x64RAX, x64RDX)
	a.testRR(x64RAX, x64RAX)
	aT := a.jccRel32(x64CondNE)
	a.loadNode(x64RAX, int(n.B))
	a.getNull(x64RCX, int(n.B))
	a.testRR(x64RCX, x64RCX)
	a.movImm64(x64RDX, 0)
	a.cmovCC(x64CondNE, x64RAX, x64RDX)
	a.testRR(x64RAX, x64RAX)
	bT := a.jccRel32(x64CondNE)
	a.getNull(x64RAX, int(n.A))
	a.getNull(x64RCX, int(n.B))
	a.orRR(x64RAX, x64RCX)
	a.setNullBit(i, x64RAX)
	a.xorRR(x64RAX, x64RAX)
	a.storeNode(i, x64RAX)
	doneOr := a.jmpRel32()
	a.patchRel32(aT, len(a.b))
	a.patchRel32(bT, len(a.b))
	a.movImm64(x64RAX, 1)
	a.storeNode(i, x64RAX)
	a.patchRel32(doneOr, len(a.b))
}

func (a *x64Asm) emitSelect3VL(i int, n Node) {
	a.getNull(x64RAX, int(n.A))
	a.testRR(x64RAX, x64RAX)
	takeC1 := a.jccRel32(x64CondNE)
	a.loadNode(x64RAX, int(n.A))
	a.testRR(x64RAX, x64RAX)
	takeC2 := a.jccRel32(x64CondE)
	a.loadNode(x64RAX, int(n.B))
	a.storeNode(i, x64RAX)
	a.getNull(x64RAX, int(n.B))
	a.setNullBit(i, x64RAX)
	doneSel := a.jmpRel32()
	a.patchRel32(takeC1, len(a.b))
	a.patchRel32(takeC2, len(a.b))
	a.loadNode(x64RAX, int(n.C))
	a.storeNode(i, x64RAX)
	a.getNull(x64RAX, int(n.C))
	a.setNullBit(i, x64RAX)
	a.patchRel32(doneSel, len(a.b))
}

func (a *x64Asm) emitCoalesce(i int, n Node) {
	a.getNull(x64RAX, int(n.A))
	a.testRR(x64RAX, x64RAX)
	pickB := a.jccRel32(x64CondNE)
	a.loadNode(x64RAX, int(n.A))
	a.storeNode(i, x64RAX)
	doneCoal := a.jmpRel32()
	a.patchRel32(pickB, len(a.b))
	a.loadNode(x64RAX, int(n.B))
	a.storeNode(i, x64RAX)
	a.getNull(x64RAX, int(n.B))
	a.setNullBit(i, x64RAX)
	a.patchRel32(doneCoal, len(a.b))
}

func (a *x64Asm) emitNullIf(i int, n Node) {
	a.getNull(x64RAX, int(n.A))
	a.getNull(x64RCX, int(n.B))
	a.orRR(x64RAX, x64RCX)
	a.testRR(x64RAX, x64RAX)
	eitherNull := a.jccRel32(x64CondNE)
	a.loadNode(x64RAX, int(n.A))
	a.loadNode(x64RCX, int(n.B))
	a.cmpRR(x64RAX, x64RCX)
	notEq := a.jccRel32(x64CondNE)
	a.xorRR(x64RAX, x64RAX)
	a.storeNode(i, x64RAX)
	a.movImm64(x64RAX, 1)
	a.setNullBit(i, x64RAX)
	doneNI := a.jmpRel32()
	a.patchRel32(eitherNull, len(a.b))
	a.patchRel32(notEq, len(a.b))
	a.loadNode(x64RAX, int(n.A))
	a.storeUnary(i, n)
	a.patchRel32(doneNI, len(a.b))
}

func (a *x64Asm) emitDistinct(i int, n Node) {
	a.getNull(x64RAX, int(n.A))
	a.getNull(x64RCX, int(n.B))
	a.cmpRR(x64RAX, x64RCX)
	diffN := a.jccRel32(x64CondNE)
	a.testRR(x64RAX, x64RAX)
	bothN := a.jccRel32(x64CondNE)
	a.loadNode(x64RAX, int(n.A))
	a.loadNode(x64RCX, int(n.B))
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
	a.storeNode(i, x64RAX)
}

// emitIntScalarNode emits any int64/3VL/bitset/hash SSA node using args.Spill
// and R10/R11 null masks. Returns (false, nil) for float64 or unknown ops.
func (a *x64Asm) emitIntScalarNode(i int, n Node) (bool, error) {
	switch n.Op {
	case OpColRef:
		a.emitColumn(i, n)
	case OpConstI64:
		a.movImm64(x64RAX, n.Imm)
		a.storeNode(i, x64RAX)
	case OpNeg:
		a.emitNeg(i, n)
	case OpAbs:
		a.loadNode(x64RAX, int(n.A))
		a.movRR(x64RDX, x64RAX)
		a.negR(x64RDX)
		a.testRR(x64RAX, x64RAX)
		a.cmovCC(x64CondL, x64RAX, x64RDX)
		a.storeUnary(i, n)
	case OpAdd, OpSub, OpMul, OpBitAnd, OpBitOr, OpBitXor, OpShl, OpShr:
		a.emitIntBinary(i, n)
	case OpEq, OpNe, OpLt, OpLe, OpGt, OpGe:
		a.emitIntCompare(i, n)
	case OpBetween:
		a.emitBetween(i, n)
	case OpNot:
		a.loadNode(x64RAX, int(n.A))
		a.movImm64(x64RCX, 1)
		a.xorRR(x64RAX, x64RCX)
		a.storeUnary(i, n)
	case OpAnd:
		a.emitAnd3VL(i, n)
	case OpOr:
		a.emitOr3VL(i, n)
	case OpSelect:
		a.emitSelect3VL(i, n)
	case OpCoalesce:
		a.emitCoalesce(i, n)
	case OpIsNull:
		a.getNull(x64RAX, int(n.A))
		a.storeNode(i, x64RAX)
	case OpIsNotNull:
		a.getNull(x64RAX, int(n.A))
		a.movImm64(x64RCX, 1)
		a.xorRR(x64RAX, x64RCX)
		a.storeNode(i, x64RAX)
	case OpMin2, OpMax2:
		a.loadNode(x64RAX, int(n.A))
		a.loadNode(x64RCX, int(n.B))
		a.cmpRR(x64RAX, x64RCX)
		cond := x64CondG
		if n.Op == OpMax2 {
			cond = x64CondL
		}
		a.cmovCC(cond, x64RAX, x64RCX)
		a.storeBinary(i, n)
	case OpDivConst, OpModConst:
		a.loadNode(x64RAX, int(n.A))
		a.emitMagicDivMod(x64RAX, n.Imm, n.Op == OpModConst)
		a.storeUnary(i, n)
	case OpInBitset64:
		a.emitInBitset(i, n)
	case OpBitsetLookup, OpBitsetSlot:
		if err := a.emitLookup(i, n); err != nil {
			return false, err
		}
	case OpPrefixEq, OpPrefixLt:
		a.emitPrefix(i, n)
	case OpHashMix64:
		a.loadNode(x64RAX, int(n.A))
		a.emitSplitMix64(x64RAX, x64RCX)
		a.storeUnary(i, n)
	case OpNullIf:
		a.emitNullIf(i, n)
	case OpIsDistinctFrom:
		a.emitDistinct(i, n)
	default:
		return false, nil
	}
	return true, nil
}

func (a *x64Asm) emitIncOutCount() {
	a.loadDisp32(x64RAX, x64RDI, offOutCount)
	a.addImm1(x64RAX)
	a.storeDisp32(x64RDI, x64RAX, offOutCount)
}

func (a *x64Asm) emitGroupNullCheck(gc uint32) int {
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
	skipGrpN := a.jccRel32(x64CondNE)
	a.patchRel32(noGN, len(a.b))
	return skipGrpN
}

func (a *x64Asm) emitProjectionSink(p *Program) {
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
	a.emitIncOutCount()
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

func (a *x64Asm) emitFilterIndicesSink() {
	a.loadDisp32(x64RAX, x64RDI, offOutCount)
	a.loadDisp32(x64R9, x64RDI, offOutIndices)
	a.loadDisp32(x64RCX, x64RDI, offRowBase)
	a.addRR(x64RCX, x64RSI)
	a.storeWIdx4(x64R9, x64RAX, x64RCX)
	a.addImm1(x64RAX)
	a.storeDisp32(x64RDI, x64RAX, offOutCount)
}

func (a *x64Asm) emitFilterBitmaskSink() {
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
	a.emitIncOutCount()
}
