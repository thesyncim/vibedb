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
