package exprjit

func (a *x64Asm) emitF64Node(i int, n Node) error {
	if ok, err := a.emitIntScalarNode(i, n); err != nil {
		return err
	} else if ok {
		return nil
	}
	switch n.Op {
	case OpF64ColRef:
		a.emitColumn(i, n)
	case OpF64Const:
		a.movImm64(x64RAX, n.Imm)
		a.storeNode(i, x64RAX)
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
	case OpF64IsNull:
		a.getNull(x64RAX, int(n.A))
		a.storeNode(i, x64RAX)
	case OpF64IsNotNull:
		a.getNull(x64RAX, int(n.A))
		a.movImm64(x64RCX, 1)
		a.xorRR(x64RAX, x64RCX)
		a.storeNode(i, x64RAX)
	case OpF64Coalesce:
		a.emitCoalesce(i, n)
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
		a.emitSelect3VL(i, n)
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
