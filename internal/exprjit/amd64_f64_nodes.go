package exprjit

func (a *x64Asm) emitF64Node(i int, n Node) error {
	switch n.Op {
	case OpColRef, OpF64ColRef:
		a.emitColumn(i, n)
	case OpConstI64, OpF64Const:
		a.movImm64(x64RAX, n.Imm)
		a.storeNode(i, x64RAX)
	case OpNeg:
		a.emitNeg(i, n)
	case OpAdd, OpSub, OpMul, OpBitAnd, OpBitOr, OpBitXor, OpShl, OpShr:
		a.emitIntBinary(i, n)
	case OpEq, OpNe, OpLt, OpLe, OpGt, OpGe:
		a.emitIntCompare(i, n)
	case OpF64Neg:
		a.loadNode(x64RAX, int(n.A))
		a.movImm64(x64RCX, -1<<63)
		a.xorRR(x64RAX, x64RCX)
		a.storeUnary(i, n)
	case OpF64Abs:
		a.loadNode(x64RAX, int(n.A))
		a.movImm64(x64RCX, 0x7FFFFFFFFFFFFFFF)
		a.andRR(x64RAX, x64RCX)
		a.storeUnary(i, n)
	case OpF64Add, OpF64Sub, OpF64Mul, OpF64Div:
		a.emitF64Binary(i, n)
	case OpF64Eq, OpF64Ne, OpF64Lt, OpF64Le, OpF64Gt, OpF64Ge:
		a.emitF64Compare(i, n)
	case OpI64ToF64:
		a.loadNode(x64RAX, int(n.A))
		a.vpxor(0, 0, 0)
		a.vcvtsi2sd(0, 0, x64RAX)
		a.vmovqToGPR(x64RAX, 0)
		a.storeUnary(i, n)
	case OpNot:
		a.loadNode(x64RAX, int(n.A))
		a.movImm64(x64RCX, 1)
		a.xorRR(x64RAX, x64RCX)
		a.storeUnary(i, n)
	case OpAnd:
		a.emitF64And(i, n)
	case OpOr:
		a.emitF64Or(i, n)
	case OpIsNull, OpF64IsNull:
		a.getNull(x64RAX, int(n.A))
		a.storeNode(i, x64RAX)
	case OpIsNotNull, OpF64IsNotNull:
		a.getNull(x64RAX, int(n.A))
		a.movImm64(x64RCX, 1)
		a.xorRR(x64RAX, x64RCX)
		a.storeNode(i, x64RAX)
	case OpInBitset64:
		a.emitInBitset(i, n)
	case OpBitsetLookup, OpBitsetSlot:
		return a.emitLookup(i, n)
	case OpPrefixEq, OpPrefixLt:
		a.emitPrefix(i, n)
	case OpSelect:
		a.emitIntSelect(i, n)
	case OpCoalesce, OpF64Coalesce:
		a.emitCoalesce(i, n)
	case OpNullIf:
		a.emitNullIf(i, n)
	case OpIsDistinctFrom:
		a.emitDistinct(i, n)
	case OpBetween:
		a.emitBetween(i, n)
	case OpF64Between:
		a.emitF64Between(i, n)
	case OpF64Min2, OpF64Max2:
		a.emitF64MinMax(i, n)
	case OpF64Sqrt:
		a.loadNode(x64RAX, int(n.A))
		a.vmovqFromGPR(0, x64RAX)
		a.vsqrtsd(0, 0, 0)
		a.vmovqToGPR(x64RAX, 0)
		a.storeUnary(i, n)
	case OpF64Select:
		a.emitF64Select(i, n)
	case OpF64ToI64Trunc:
		a.emitTrunc(i, n)
	default:
		return ErrUnsupported
	}
	return nil
}

func (a *x64Asm) emitF64Binary(i int, n Node) {
	a.loadNode(x64RAX, int(n.A))
	a.loadNode(x64RCX, int(n.B))
	a.vmovqFromGPR(0, x64RAX)
	a.vmovqFromGPR(1, x64RCX)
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
	a.vmovqToGPR(x64RAX, 0)
	a.storeBinary(i, n)
}

func (a *x64Asm) emitF64Compare(i int, n Node) {
	a.loadNode(x64RAX, int(n.A))
	a.loadNode(x64RCX, int(n.B))
	a.vmovqFromGPR(0, x64RAX)
	a.vmovqFromGPR(1, x64RCX)
	a.vcmpsd(0, 0, 1, x64F64CmpPred(n.Op))
	a.vmovqToGPR(x64RAX, 0)
	a.movImm64(x64RCX, 1)
	a.andRR(x64RAX, x64RCX)
	a.storeBinary(i, n)
}

func (a *x64Asm) emitF64And(i int, n Node) {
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

func (a *x64Asm) emitF64Or(i int, n Node) {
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

func (a *x64Asm) emitIntSelect(i int, n Node) {
	a.loadNode(x64RAX, int(n.A))
	a.getNull(x64RCX, int(n.A))
	a.testRR(x64RCX, x64RCX)
	a.movImm64(x64RDX, 0)
	a.cmovCC(x64CondNE, x64RAX, x64RDX)
	a.testRR(x64RAX, x64RAX)
	pickC := a.jccRel32(x64CondE)
	a.loadNode(x64RAX, int(n.B))
	a.storeNode(i, x64RAX)
	a.getNull(x64RAX, int(n.B))
	a.setNullBit(i, x64RAX)
	doneSel := a.jmpRel32()
	a.patchRel32(pickC, len(a.b))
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
	doneNI1 := a.jmpRel32()
	a.patchRel32(eitherNull, len(a.b))
	a.patchRel32(notEq, len(a.b))
	a.loadNode(x64RAX, int(n.A))
	a.storeUnary(i, n)
	a.patchRel32(doneNI1, len(a.b))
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

func (a *x64Asm) emitF64Between(i int, n Node) {
	a.loadNode(x64RAX, int(n.A))
	a.loadNode(x64RCX, int(n.B))
	a.vmovqFromGPR(0, x64RAX)
	a.vmovqFromGPR(1, x64RCX)
	a.vcmpsd(1, 0, 1, 13) // a >= b
	a.vmovqToGPR(x64RDX, 1)
	a.loadNode(x64RCX, int(n.C))
	a.vmovqFromGPR(1, x64RCX)
	a.vcmpsd(1, 0, 1, 2) // a <= c
	a.vmovqToGPR(x64RAX, 1)
	a.andRR(x64RAX, x64RDX)
	a.movImm64(x64RDX, 1)
	a.andRR(x64RAX, x64RDX)
	a.storeNode(i, x64RAX)
	a.getNull(x64RAX, int(n.A))
	a.getNull(x64RCX, int(n.B))
	a.orRR(x64RAX, x64RCX)
	a.getNull(x64RCX, int(n.C))
	a.orRR(x64RAX, x64RCX)
	a.setNullBit(i, x64RAX)
}

func (a *x64Asm) emitF64MinMax(i int, n Node) {
	a.loadNode(x64RAX, int(n.A))
	a.loadNode(x64RCX, int(n.B))
	a.vmovqFromGPR(0, x64RAX)
	a.vmovqFromGPR(1, x64RCX)
	pred := uint8(2) // a <= b
	if n.Op == OpF64Max2 {
		pred = 13 // a >= b
	}
	a.vcmpsd(0, 0, 1, pred)
	a.vmovqToGPR(x64RDX, 0)
	a.testRR(x64RDX, x64RDX)
	a.cmovCC(x64CondE, x64RAX, x64RCX)
	a.storeBinary(i, n)
}

func (a *x64Asm) emitF64Select(i int, n Node) {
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

func (a *x64Asm) emitTrunc(i int, n Node) {
	a.loadNode(x64RAX, int(n.A))
	a.vmovqFromGPR(0, x64RAX)
	// NaN check: eq(x, x) == 0 -> 0
	a.vcmpsd(1, 0, 0, 0)
	a.vmovqToGPR(x64RDX, 1)
	a.testRR(x64RDX, x64RDX)
	isNaN := a.jccRel32(x64CondE)
	// x >= 2^63 -> MaxInt64
	a.movImm64(x64RCX, 0x43E0000000000000)
	a.vmovqFromGPR(1, x64RCX)
	a.vcmpsd(1, 0, 1, 13)
	a.vmovqToGPR(x64RDX, 1)
	a.testRR(x64RDX, x64RDX)
	isHi := a.jccRel32(x64CondNE)
	// x <= -2^63 -> MinInt64
	a.movImm64(x64RCX, -0x3C20000000000000) // 0xC3E0000000000000
	a.vmovqFromGPR(1, x64RCX)
	a.vcmpsd(1, 0, 1, 2)
	a.vmovqToGPR(x64RDX, 1)
	a.testRR(x64RDX, x64RDX)
	isLo := a.jccRel32(x64CondNE)
	a.vcvttsd2si(x64RAX, 0)
	doneT1 := a.jmpRel32()
	a.patchRel32(isNaN, len(a.b))
	a.xorRR(x64RAX, x64RAX)
	doneT2 := a.jmpRel32()
	a.patchRel32(isHi, len(a.b))
	a.movImm64(x64RAX, 0x7FFFFFFFFFFFFFFF)
	doneT3 := a.jmpRel32()
	a.patchRel32(isLo, len(a.b))
	a.movImm64(x64RAX, -1<<63)
	a.patchRel32(doneT1, len(a.b))
	a.patchRel32(doneT2, len(a.b))
	a.patchRel32(doneT3, len(a.b))
	a.storeUnary(i, n)
}
