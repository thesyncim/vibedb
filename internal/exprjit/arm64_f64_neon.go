package exprjit

// EligibleForARM64F64NEON reports whether vp can execute on the 2-wide float64
// NEON fast path (V0..V7 only, zero spills).
func (vp *VerifiedProgram) EligibleForARM64F64NEON() bool {
	if vp == nil {
		return false
	}
	p := &vp.Program
	switch p.Sink {
	case SinkSumF64, SinkCount:
		if len(p.Nodes) > 6 {
			return false
		}
	case SinkProjectF64:
		if p.FilterNode >= 0 || len(p.Nodes) > 8 {
			return false
		}
	default:
		return false
	}
	for _, n := range p.Nodes {
		switch n.Op {
		case OpF64ColRef, OpF64Const, OpF64Add, OpF64Sub, OpF64Mul, OpF64Div,
			OpF64Neg, OpF64Abs, OpF64Sqrt, OpF64Eq, OpF64Ne, OpF64Lt, OpF64Le, OpF64Gt, OpF64Ge,
			OpAnd, OpOr, OpNot:
		default:
			return false
		}
	}
	return true
}

// EmitARM64F64NEON compiles an eligible NOT-NULL float64 program to a 4-row
// unrolled (2 x 2-wide) ARM64 NEON loop (V0..V7 only, zero spills) with a
// scalar tail for trailing 0..3 rows.
func (vp *VerifiedProgram) EmitARM64F64NEON() ([]uint32, []byte, error) {
	if !vp.EligibleForARM64F64NEON() {
		return nil, nil, ErrUnsupported
	}
	p := &vp.Program
	nodes := p.Nodes
	var a a64Asm

	const (
		regCnt    uint32 = 6
		regSum    uint32 = 7
		regOutPtr uint32 = 7
		vScr      uint32 = 5
		vSum      uint32 = 6
		vCnt      uint32 = 7
	)

	a.ldrOff(a64Count, a64Args, offRowCount)
	earlyRet := a.pos()
	a.cbz(a64Count, 0)
	a.ldrOff(regCnt, a64Args, offOutCount)
	if p.Sink == SinkSumF64 {
		a.ldrOff(regSum, a64Args, offOutSum)
	} else if p.Sink == SinkProjectF64 {
		a.ldrOff(regOutPtr, a64Args, offOutF64Ptr)
	}
	a.movZ(a64Row, 0, 0)

	if p.Sink != SinkProjectF64 {
		a.neonEor16B(vCnt, vCnt, vCnt)
		a.neonEor16B(vSum, vSum, vSum) // +0.0, +0.0
	}

	a.cmpImm(a64Count, 4)
	skipVec4 := a.pos()
	a.bCond(a64CondLT, 0)

	for c := range p.NumCols {
		a.ldrOff(uint32(8+c), a64Args, offF64Cols+uint32(c)*8)
	}
	for i, n := range nodes {
		if n.Op == OpF64Const {
			a.loadImm64(a64TmpA, n.Imm)
			a.dup2D(uint32(i), a64TmpA)
		}
	}

	emitF64Pair := func(rowOff uint32) {
		for i, n := range nodes {
			vd := uint32(i)
			switch n.Op {
			case OpF64ColRef:
				a.addLSL(a64TmpA, uint32(8+int(n.Col)), a64Row, 3)
				a.ldrQOff(vd, a64TmpA, rowOff*8)
			case OpF64Const:
			case OpF64Add:
				a.neonFadd2D(vd, uint32(n.A), uint32(n.B))
			case OpF64Sub:
				a.neonFsub2D(vd, uint32(n.A), uint32(n.B))
			case OpF64Mul:
				a.neonFmul2D(vd, uint32(n.A), uint32(n.B))
			case OpF64Div:
				a.neonFdiv2D(vd, uint32(n.A), uint32(n.B))
			case OpF64Neg:
				a.neonFneg2D(vd, uint32(n.A))
			case OpF64Abs:
				a.neonFabs2D(vd, uint32(n.A))
			case OpF64Sqrt:
				a.neonFsqrt2D(vd, uint32(n.A))
			case OpF64Eq:
				a.neonFcmeq2D(vd, uint32(n.A), uint32(n.B))
			case OpF64Ne:
				a.neonFcmeq2D(vd, uint32(n.A), uint32(n.B))
				a.neonNot16B(vd, vd)
			case OpF64Gt:
				a.neonFcmgt2D(vd, uint32(n.A), uint32(n.B))
			case OpF64Lt:
				a.neonFcmgt2D(vd, uint32(n.B), uint32(n.A))
			case OpF64Ge:
				a.neonFcmge2D(vd, uint32(n.A), uint32(n.B))
			case OpF64Le:
				a.neonFcmge2D(vd, uint32(n.B), uint32(n.A))
			case OpAnd:
				a.neonAnd16B(vd, uint32(n.A), uint32(n.B))
			case OpOr:
				a.neonOrr16B(vd, uint32(n.A), uint32(n.B))
			case OpNot:
				a.neonNot16B(vd, uint32(n.A))
			}
		}

		if p.Sink == SinkProjectF64 {
			a.addLSL(a64TmpA, regOutPtr, a64Row, 3)
			a.strQOff(uint32(p.ValueNode), a64TmpA, rowOff*8)
			return
		}
		if p.FilterNode >= 0 {
			vf := uint32(p.FilterNode)
			a.neonSub2D(vCnt, vCnt, vf)
			if p.Sink == SinkSumF64 {
				// Masked accumulate: only add lanes passing filter (avoids Inf/NaN from filtered-out rows).
				scr := vScr
				if len(nodes) > 5 {
					scr = vf
				}
				a.neonAnd16B(scr, vf, uint32(p.ValueNode))
				a.neonFadd2D(vSum, vSum, scr)
			}
		} else {
			a.addImm(regCnt, regCnt, 2)
			if p.Sink == SinkSumF64 {
				a.neonFadd2D(vSum, vSum, uint32(p.ValueNode))
			}
		}
	}

	// 4-row unrolled NEON loop preserves exact lane-0 / lane-1 IEEE-754 summation order.
	vec4Head := a.pos()
	emitF64Pair(0)
	emitF64Pair(2)
	a.addImm(a64Row, a64Row, 4)
	a.addImm(a64TmpA, a64Row, 3)
	a.cmp(a64TmpA, a64Count)
	a.bCond(a64CondLT, vec4Head-a.pos())

	if p.Sink != SinkProjectF64 {
		a.umovD(a64TmpA, vCnt, 0)
		a.add(regCnt, regCnt, a64TmpA)
		a.umovD(a64TmpA, vCnt, 1)
		a.add(regCnt, regCnt, a64TmpA)
		if p.Sink == SinkSumF64 {
			a.fmovXtoD(0, regSum)
			a.umovD(a64TmpA, vSum, 0)
			a.fmovXtoD(1, a64TmpA)
			a.faddD(0, 0, 1)
			a.umovD(a64TmpA, vSum, 1)
			a.fmovXtoD(1, a64TmpA)
			a.faddD(0, 0, 1)
			a.fmovDtoX(regSum, 0)
		}
	}
	a.patchBCond(skipVec4, a64CondLT, a.pos())

	// Scalar tail loop for remaining 0..3 rows.
	a.cmp(a64Row, a64Count)
	skipTail := a.pos()
	a.bCond(a64CondGE, 0)
	tailHead := a.pos()
	for i, n := range nodes {
		rd := uint32(8 + i)
		switch n.Op {
		case OpF64ColRef:
			a.ldrOff(a64TmpA, a64Args, offF64Cols+uint32(n.Col)*8)
			a.ldrIdx8(rd, a64TmpA, a64Row)
		case OpF64Const:
			a.loadImm64(rd, n.Imm)
		case OpF64Neg:
			a.loadImm64(a64TmpA, -1<<63)
			a.eor(rd, uint32(8+n.A), a64TmpA)
		case OpF64Abs:
			a.loadImm64(a64TmpA, 0x7FFFFFFFFFFFFFFF)
			a.and(rd, uint32(8+n.A), a64TmpA)
		case OpF64Sqrt:
			a.fmovXtoD(0, uint32(8+n.A))
			a.fsqrtD(0, 0)
			a.fmovDtoX(rd, 0)
		case OpF64Add, OpF64Sub, OpF64Mul, OpF64Div:
			a.fmovXtoD(0, uint32(8+n.A))
			a.fmovXtoD(1, uint32(8+n.B))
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
			a.fmovDtoX(rd, 0)
		case OpF64Eq, OpF64Ne, OpF64Lt, OpF64Le, OpF64Gt, OpF64Ge:
			a.fmovXtoD(0, uint32(8+n.A))
			a.fmovXtoD(1, uint32(8+n.B))
			a.fcmpD(0, 1)
			// Use MI for < and LS for <= so NaN comparisons evaluate to FALSE (matching IEEE-754).
			cond := a64CondEQ
			switch n.Op {
			case OpF64Ne:
				cond = a64CondNE
			case OpF64Lt:
				cond = a64CondMI
			case OpF64Le:
				cond = a64CondLS
			case OpF64Gt:
				cond = a64CondGT
			case OpF64Ge:
				cond = a64CondGE
			}
			a.cset(rd, cond)
			a.sub(rd, a64XZR, rd)
		case OpAnd:
			a.and(rd, uint32(8+n.A), uint32(8+n.B))
		case OpOr:
			a.orr(rd, uint32(8+n.A), uint32(8+n.B))
		case OpNot:
			a.movN(a64TmpA, 0, 0)
			a.eor(rd, uint32(8+n.A), a64TmpA)
		}
	}
	if p.Sink == SinkProjectF64 {
		a.strIdx8(uint32(8+p.ValueNode), regOutPtr, a64Row)
	} else if p.FilterNode >= 0 {
		rf := uint32(8 + p.FilterNode)
		a.sub(regCnt, regCnt, rf)
		if p.Sink == SinkSumF64 {
			a.and(a64TmpA, rf, uint32(8+p.ValueNode))
			a.fmovXtoD(0, regSum)
			a.fmovXtoD(1, a64TmpA)
			a.faddD(0, 0, 1)
			a.fmovDtoX(regSum, 0)
		}
	} else {
		a.addImm(regCnt, regCnt, 1)
		if p.Sink == SinkSumF64 {
			a.fmovXtoD(0, regSum)
			a.fmovXtoD(1, uint32(8+p.ValueNode))
			a.faddD(0, 0, 1)
			a.fmovDtoX(regSum, 0)
		}
	}
	a.addImm(a64Row, a64Row, 1)
	a.cmp(a64Row, a64Count)
	a.bCond(a64CondLT, tailHead-a.pos())
	a.patchBCond(skipTail, a64CondGE, a.pos())

	if p.Sink == SinkProjectF64 {
		a.add(regCnt, regCnt, a64Count)
	}
	a.strOff(regCnt, a64Args, offOutCount)
	if p.Sink == SinkSumF64 {
		a.strOff(regSum, a64Args, offOutSum)
	}
	a.patchCBZ(earlyRet, a64Count, a.pos())
	a.emit(a64RET)

	return a.finalize(VerifyARM64Code, "arm64-f64-neon")
}
