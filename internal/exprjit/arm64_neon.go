package exprjit

// Statically verified ARM64 NEON 2-wide 64-bit SIMD fast-path emitter.
// Strictly uses caller-saved vector registers V0..V7 (never V8..V31).
// Processes 4 rows per iteration (2 x 2-wide pairs) using LDR Q, STR Q,
// ADD.2D, SUB.2D, CMEQ.2D, CMGT.2D, CMGE.2D, CMHS.2D, AND.16B, ORR.16B,
// EOR.16B, BSL.16B, and finishes any trailing 0..3 rows with a scalar tail.
const (
	a64VRegLimit = 8 // V0..V7 only!
)

func (a *a64Asm) ldrQOff(vd, rn, byteOff uint32) {
	imm := a.checkScaledOff("ldrQOff", byteOff, 4)
	a.emit(0x3DC00000 | (imm << 10) | ((rn & 31) << 5) | (vd & 31))
}
func (a *a64Asm) strQOff(vd, rn, byteOff uint32) {
	imm := a.checkScaledOff("strQOff", byteOff, 4)
	a.emit(0x3D800000 | (imm << 10) | ((rn & 31) << 5) | (vd & 31))
}
func (a *a64Asm) dup2D(vd, rn uint32) {
	a.emit(0x4E080C00 | ((rn & 31) << 5) | (vd & 31))
}
func (a *a64Asm) umovD(rd, vn, lane uint32) {
	op := uint32(0x4E083C00)
	if lane == 1 {
		op = 0x4E183C00
	}
	a.emit(op | ((vn & 31) << 5) | (rd & 31))
}
func (a *a64Asm) neonAdd2D(vd, vn, vm uint32) {
	a.emit(0x4EE08400 | ((vm & 31) << 16) | ((vn & 31) << 5) | (vd & 31))
}
func (a *a64Asm) neonSub2D(vd, vn, vm uint32) {
	a.emit(0x6EE08400 | ((vm & 31) << 16) | ((vn & 31) << 5) | (vd & 31))
}
func (a *a64Asm) neonCmeq2D(vd, vn, vm uint32) {
	a.emit(0x6EE08C00 | ((vm & 31) << 16) | ((vn & 31) << 5) | (vd & 31))
}
func (a *a64Asm) neonCmgt2D(vd, vn, vm uint32) {
	a.emit(0x4EE03400 | ((vm & 31) << 16) | ((vn & 31) << 5) | (vd & 31))
}
func (a *a64Asm) neonCmge2D(vd, vn, vm uint32) {
	a.emit(0x4EE03C00 | ((vm & 31) << 16) | ((vn & 31) << 5) | (vd & 31))
}
func (a *a64Asm) neonCmhs2D(vd, vn, vm uint32) {
	a.emit(0x6EE03C00 | ((vm & 31) << 16) | ((vn & 31) << 5) | (vd & 31))
}
func (a *a64Asm) neonNot16B(vd, vn uint32) {
	a.emit(0x6E205800 | ((vn & 31) << 5) | (vd & 31))
}
func (a *a64Asm) neonNeg2D(vd, vn uint32) {
	a.emit(0x6EE0B800 | ((vn & 31) << 5) | (vd & 31))
}
func (a *a64Asm) neonAbs2D(vd, vn uint32) {
	a.emit(0x4EE0B800 | ((vn & 31) << 5) | (vd & 31))
}
func (a *a64Asm) neonAnd16B(vd, vn, vm uint32) {
	a.emit(0x4E201C00 | ((vm & 31) << 16) | ((vn & 31) << 5) | (vd & 31))
}
func (a *a64Asm) neonOrr16B(vd, vn, vm uint32) {
	a.emit(0x4EA01C00 | ((vm & 31) << 16) | ((vn & 31) << 5) | (vd & 31))
}
func (a *a64Asm) neonEor16B(vd, vn, vm uint32) {
	a.emit(0x6E201C00 | ((vm & 31) << 16) | ((vn & 31) << 5) | (vd & 31))
}
func (a *a64Asm) neonBsl16B(vd, vn, vm uint32) {
	a.emit(0x6E601C00 | ((vm & 31) << 16) | ((vn & 31) << 5) | (vd & 31))
}

type neonPlan struct {
	live        []bool
	loc         []int8 // assigned vector reg in [0..poolSize-1], or -1 if dead
	betweenScr  []int8 // scratch vector reg for general OpBetween, or -1 if strength-reduced/unused
	betweenSpan []bool // true when OpBetween uses unsigned (x - lo) <= span via const slot C
	constInit   []int64
	usedCols    [MaxCols]bool
	sinkScrReg  int8 // scratch reg for masked SinkSumI64 accumulation
	poolSize    int
}

func planARM64NEON(vp *VerifiedProgram) (*neonPlan, bool) {
	if vp == nil {
		return nil, false
	}
	p := &vp.Program
	nodes := p.Nodes
	poolSize := 0
	switch p.Sink {
	case SinkCount:
		poolSize = 7 // V0..V6; V7=vCnt
	case SinkSumI64:
		poolSize = 6 // V0..V5; V6=vSum, V7=vCnt
	case SinkProjectI64:
		if p.FilterNode >= 0 {
			return nil, false
		}
		poolSize = 8 // V0..V7; no vector accumulators needed
	default:
		return nil, false
	}

	// Mark live nodes and reference counts so dead nodes consume zero regs and
	// single-use OpBetween upper-bound constants can hold (hi - lo) in place.
	live := make([]bool, len(nodes))
	refCount := make([]int, len(nodes))
	var usedCols [MaxCols]bool
	var mark func(idx int)
	mark = func(idx int) {
		if idx < 0 || idx >= len(nodes) {
			return
		}
		refCount[idx]++
		if live[idx] {
			return
		}
		live[idx] = true
		n := nodes[idx]
		if n.Op == OpColRef {
			usedCols[n.Col] = true
		}
		arity := opMeta[n.Op].Arity
		if arity >= 1 {
			mark(int(n.A))
		}
		if arity >= 2 {
			mark(int(n.B))
		}
		if arity >= 3 {
			mark(int(n.C))
		}
	}
	if p.FilterNode >= 0 {
		mark(p.FilterNode)
	}
	if p.ValueNode >= 0 && (p.Sink == SinkSumI64 || p.Sink == SinkProjectI64) {
		mark(p.ValueNode)
	}

	for i, n := range nodes {
		if !live[i] {
			continue
		}
		switch n.Op {
		case OpColRef, OpConstI64, OpNeg, OpAbs, OpAdd, OpSub, OpBitAnd, OpBitOr, OpBitXor,
			OpEq, OpNe, OpLt, OpLe, OpGt, OpGe, OpAnd, OpOr, OpNot, OpSelect, OpBetween:
		default:
			return nil, false
		}
	}

	constInit := make([]int64, len(nodes))
	betweenSpan := make([]bool, len(nodes))
	for i, n := range nodes {
		if !live[i] {
			continue
		}
		if n.Op == OpConstI64 {
			constInit[i] = n.Imm
		}
	}
	for i, n := range nodes {
		if !live[i] || n.Op != OpBetween {
			continue
		}
		if nodes[n.B].Op == OpConstI64 && nodes[n.C].Op == OpConstI64 &&
			nodes[n.B].Imm <= nodes[n.C].Imm && refCount[n.C] == 1 {
			betweenSpan[i] = true
			constInit[n.C] = int64(uint64(nodes[n.C].Imm) - uint64(nodes[n.B].Imm))
		}
	}

	// Compute last-use positions; pre-broadcast OpConstI64 nodes stay pinned
	// for the entire loop body so we emit zero per-row DUP instructions.
	lastUse := make([]int, len(nodes))
	for i := range lastUse {
		lastUse[i] = -1
	}
	for i, n := range nodes {
		if !live[i] {
			continue
		}
		if n.Op == OpConstI64 {
			lastUse[i] = len(nodes) + 1
			continue
		}
		lastUse[i] = i
		arity := opMeta[n.Op].Arity
		if arity >= 1 && lastUse[n.A] < i {
			lastUse[n.A] = i
		}
		if arity >= 2 && lastUse[n.B] < i {
			lastUse[n.B] = i
		}
		if arity >= 3 && lastUse[n.C] < i {
			lastUse[n.C] = i
		}
	}
	if p.FilterNode >= 0 && lastUse[p.FilterNode] < len(nodes) {
		lastUse[p.FilterNode] = len(nodes)
	}
	if p.ValueNode >= 0 && (p.Sink == SinkSumI64 || p.Sink == SinkProjectI64) && lastUse[p.ValueNode] < len(nodes) {
		lastUse[p.ValueNode] = len(nodes)
	}

	loc := make([]int8, len(nodes))
	betweenScr := make([]int8, len(nodes))
	for i := range loc {
		loc[i] = -1
		betweenScr[i] = -1
	}
	var owner [8]int
	for r := range owner {
		owner[r] = -1
	}
	freeMask := uint8((1 << poolSize) - 1)

	// Assign pinned registers to all live OpConstI64 nodes FIRST so no earlier
	// non-const node can reuse and clobber a pre-broadcast constant register.
	for i, n := range nodes {
		if !live[i] || n.Op != OpConstI64 {
			continue
		}
		picked := -1
		for r := range poolSize {
			if freeMask&(1<<r) != 0 {
				picked = r
				break
			}
		}
		if picked < 0 {
			return nil, false
		}
		freeMask &^= 1 << picked
		owner[picked] = i
		loc[i] = int8(picked)
	}

	for i, n := range nodes {
		if !live[i] || n.Op == OpConstI64 {
			continue
		}
		// OpBetween and OpSelect read operands across multiple instructions,
		// so only recycle operands whose lastUse is strictly before i for them.
		canReuseAtI := n.Op != OpBetween && n.Op != OpSelect
		for r := range poolSize {
			o := owner[r]
			if o < 0 {
				continue
			}
			isOp := false
			if canReuseAtI {
				arity := opMeta[n.Op].Arity
				isOp = (arity >= 1 && int32(o) == n.A) ||
					(arity >= 2 && int32(o) == n.B) ||
					(arity >= 3 && int32(o) == n.C)
			}
			if lastUse[o] < i || (lastUse[o] == i && isOp) {
				owner[r] = -1
				freeMask |= 1 << r
			}
		}
		picked := -1
		for r := range poolSize {
			if freeMask&(1<<r) != 0 {
				picked = r
				break
			}
		}
		if picked < 0 {
			return nil, false
		}
		freeMask &^= 1 << picked
		owner[picked] = i
		loc[i] = int8(picked)

		// General OpBetween needs one free scratch vector != vd, n.A, n.B, n.C.
		if n.Op == OpBetween && !betweenSpan[i] && !(nodes[n.B].Op == OpConstI64 && nodes[n.C].Op == OpConstI64 && nodes[n.B].Imm > nodes[n.C].Imm) {
			scr := -1
			for r := range poolSize {
				if freeMask&(1<<r) != 0 {
					scr = r
					break
				}
			}
			if scr < 0 {
				return nil, false
			}
			betweenScr[i] = int8(scr)
		}
	}

	// Pick scratch register for masked SinkSumI64 accumulation (vf & vv).
	// If no register is free, reusing vf is safe because VerifyIR guarantees
	// FilterNode is TypeBool (so never a pinned OpConstI64) and vf is dead
	// after vCnt -= vf.
	sinkScrReg := int8(-1)
	if p.Sink == SinkSumI64 && p.FilterNode >= 0 {
		for r := range poolSize {
			o := owner[r]
			if o < 0 || (lastUse[o] < len(nodes) && nodes[o].Op != OpConstI64) {
				sinkScrReg = int8(r)
				break
			}
		}
		if sinkScrReg < 0 {
			sinkScrReg = loc[p.FilterNode]
		}
	}

	return &neonPlan{
		live:        live,
		loc:         loc,
		betweenScr:  betweenScr,
		betweenSpan: betweenSpan,
		constInit:   constInit,
		usedCols:    usedCols,
		sinkScrReg:  sinkScrReg,
		poolSize:    poolSize,
	}, true
}

// EligibleForARM64NEON reports whether vp can be compiled to the pure-register
// 2-wide ARM64 NEON fast loop (V0..V7 only, zero spills).
func EligibleForARM64NEON(vp *VerifiedProgram) bool {
	_, ok := planARM64NEON(vp)
	return ok
}

// EmitARM64NEON compiles an eligible NOT-NULL VerifiedProgram into a verified
// 4-row unrolled (2 x 2-wide) 64-bit ARM64 NEON loop (V0..V7 only, zero spills)
// with a scalar tail for trailing 0..3 rows.
func EmitARM64NEON(vp *VerifiedProgram) ([]uint32, []byte, error) {
	pl, ok := planARM64NEON(vp)
	if !ok {
		return nil, nil, ErrUnsupported
	}
	p := &vp.Program
	nodes := p.Nodes
	var a a64Asm

	// Register plan:
	//   X0 = argsPtr (immutable)
	//   X1 = rowIdx
	//   X2 = rowCount
	//   X3, X4, X5 = scratch
	//   X6 = outCount (scalar accumulator)
	//   X7 = outSum (SinkSumI64) / outI64Ptr (SinkProjectI64)
	//   X8..X15 = hoisted column base pointers (NEON loop) / scalar node values (tail)
	//   V0..V7 = allocated SSA node vectors + vSum (V6 for SinkSumI64) + vCnt (V7 for Count/Sum)
	const (
		regCnt    uint32 = 6
		regSum    uint32 = 7
		regOutPtr uint32 = 7
		vSum      uint32 = 6
		vCnt      uint32 = 7
	)

	a.ldrOff(a64Count, a64Args, offRowCount)
	earlyRet := a.pos()
	a.cbz(a64Count, 0)
	a.ldrOff(regCnt, a64Args, offOutCount)
	if p.Sink == SinkSumI64 {
		a.ldrOff(regSum, a64Args, offOutSum)
	} else if p.Sink == SinkProjectI64 {
		a.ldrOff(regOutPtr, a64Args, offOutI64Ptr)
	}
	a.movZ(a64Row, 0, 0)

	if p.Sink != SinkProjectI64 {
		// Zero NEON accumulators (EOR Vd.16B, Vd.16B, Vd.16B; avoids DUP Rn=31 which reads SP).
		a.neonEor16B(vCnt, vCnt, vCnt)
		if p.Sink == SinkSumI64 {
			a.neonEor16B(vSum, vSum, vSum)
		}
	}

	// Skip 4-row unrolled NEON loop if RowCount < 4 (scalar tail handles 0..3).
	a.cmpImm(a64Count, 4)
	skipVec4 := a.pos()
	a.bCond(a64CondLT, 0)

	// Hoist used column base pointers into X8..X15 and pre-broadcast OpConstI64 nodes.
	for c := range p.NumCols {
		if pl.usedCols[c] {
			a.ldrOff(uint32(8+c), a64Args, offCols+uint32(c)*8)
		}
	}
	for i, n := range nodes {
		if pl.live[i] && n.Op == OpConstI64 {
			a.loadImm64(a64TmpA, pl.constInit[i])
			a.dup2D(uint32(pl.loc[i]), a64TmpA)
		}
	}

	emitNEONPair := func(rowOff uint32) {
		for i, n := range nodes {
			if !pl.live[i] || n.Op == OpConstI64 {
				continue
			}
			vd := uint32(pl.loc[i])
			switch n.Op {
			case OpColRef:
				a.addLSL(a64TmpA, uint32(8+int(n.Col)), a64Row, 3)
				a.ldrQOff(vd, a64TmpA, rowOff*8)
			case OpNeg:
				a.neonNeg2D(vd, uint32(pl.loc[n.A]))
			case OpAbs:
				a.neonAbs2D(vd, uint32(pl.loc[n.A]))
			case OpAdd:
				a.neonAdd2D(vd, uint32(pl.loc[n.A]), uint32(pl.loc[n.B]))
			case OpSub:
				a.neonSub2D(vd, uint32(pl.loc[n.A]), uint32(pl.loc[n.B]))
			case OpBitAnd, OpAnd:
				a.neonAnd16B(vd, uint32(pl.loc[n.A]), uint32(pl.loc[n.B]))
			case OpBitOr, OpOr:
				a.neonOrr16B(vd, uint32(pl.loc[n.A]), uint32(pl.loc[n.B]))
			case OpBitXor:
				a.neonEor16B(vd, uint32(pl.loc[n.A]), uint32(pl.loc[n.B]))
			case OpNot:
				a.neonNot16B(vd, uint32(pl.loc[n.A]))
			case OpEq:
				a.neonCmeq2D(vd, uint32(pl.loc[n.A]), uint32(pl.loc[n.B]))
			case OpNe:
				a.neonCmeq2D(vd, uint32(pl.loc[n.A]), uint32(pl.loc[n.B]))
				a.neonNot16B(vd, vd)
			case OpGt:
				a.neonCmgt2D(vd, uint32(pl.loc[n.A]), uint32(pl.loc[n.B]))
			case OpLt:
				a.neonCmgt2D(vd, uint32(pl.loc[n.B]), uint32(pl.loc[n.A]))
			case OpGe:
				a.neonCmge2D(vd, uint32(pl.loc[n.A]), uint32(pl.loc[n.B]))
			case OpLe:
				a.neonCmge2D(vd, uint32(pl.loc[n.B]), uint32(pl.loc[n.A]))
			case OpBetween:
				if pl.betweenSpan[i] {
					va := uint32(pl.loc[n.A])
					if nodes[n.B].Imm == 0 {
						a.neonCmhs2D(vd, uint32(pl.loc[n.C]), va)
					} else {
						a.neonSub2D(vd, va, uint32(pl.loc[n.B]))
						a.neonCmhs2D(vd, uint32(pl.loc[n.C]), vd)
					}
				} else if nodes[n.B].Op == OpConstI64 && nodes[n.C].Op == OpConstI64 && nodes[n.B].Imm > nodes[n.C].Imm {
					a.neonEor16B(vd, vd, vd)
				} else {
					vScr := uint32(pl.betweenScr[i])
					a.neonCmge2D(vScr, uint32(pl.loc[n.C]), uint32(pl.loc[n.A]))
					a.neonCmge2D(vd, uint32(pl.loc[n.A]), uint32(pl.loc[n.B]))
					a.neonAnd16B(vd, vd, vScr)
				}
			case OpSelect:
				a.neonOrr16B(vd, uint32(pl.loc[n.A]), uint32(pl.loc[n.A]))
				a.neonBsl16B(vd, uint32(pl.loc[n.B]), uint32(pl.loc[n.C]))
			}
		}

		if p.Sink == SinkProjectI64 {
			a.addLSL(a64TmpA, regOutPtr, a64Row, 3)
			a.strQOff(uint32(pl.loc[p.ValueNode]), a64TmpA, rowOff*8)
			return
		}
		// Accumulate 2 lanes directly into vCnt / vSum (mask is -1 for true, 0 for false).
		if p.FilterNode >= 0 {
			vf := uint32(pl.loc[p.FilterNode])
			a.neonSub2D(vCnt, vCnt, vf)
			if p.Sink == SinkSumI64 {
				vv := uint32(pl.loc[p.ValueNode])
				vScr := uint32(pl.sinkScrReg)
				a.neonAnd16B(vScr, vf, vv)
				a.neonAdd2D(vSum, vSum, vScr)
			}
		} else {
			a.addImm(regCnt, regCnt, 2)
			if p.Sink == SinkSumI64 {
				a.neonAdd2D(vSum, vSum, uint32(pl.loc[p.ValueNode]))
			}
		}
	}

	// 4-row unrolled NEON loop (2 x 2-wide pairs).
	vec4Head := a.pos()
	emitNEONPair(0)
	emitNEONPair(2)
	// Verified 4-row advance tail: ADD X1, X1, #4; ADD X3, X1, #3; CMP X3, X2; B.LT
	a.addImm(a64Row, a64Row, 4)
	a.addImm(a64TmpA, a64Row, 3)
	a.cmp(a64TmpA, a64Count)
	a.bCond(a64CondLT, vec4Head-a.pos())

	if p.Sink != SinkProjectI64 {
		a.umovD(a64TmpA, vCnt, 0)
		a.add(regCnt, regCnt, a64TmpA)
		a.umovD(a64TmpA, vCnt, 1)
		a.add(regCnt, regCnt, a64TmpA)
		if p.Sink == SinkSumI64 {
			a.umovD(a64TmpA, vSum, 0)
			a.add(regSum, regSum, a64TmpA)
			a.umovD(a64TmpA, vSum, 1)
			a.add(regSum, regSum, a64TmpA)
		}
	}
	a.patchBCond(skipVec4, a64CondLT, a.pos())

	// Scalar tail loop for remaining 0..3 rows using identical pl.loc slot indices in X8..X15.
	a.cmp(a64Row, a64Count)
	skipTail := a.pos()
	a.bCond(a64CondGE, 0)
	for i, n := range nodes {
		if pl.live[i] && n.Op == OpConstI64 {
			a.loadImm64(uint32(8+pl.loc[i]), pl.constInit[i])
		}
	}
	tailHead := a.pos()
	for i, n := range nodes {
		if !pl.live[i] || n.Op == OpConstI64 {
			continue
		}
		rd := uint32(8 + pl.loc[i])
		switch n.Op {
		case OpColRef:
			a.ldrOff(a64TmpA, a64Args, offCols+uint32(n.Col)*8)
			a.ldrIdx8(rd, a64TmpA, a64Row)
		case OpNeg:
			a.sub(rd, a64XZR, uint32(8+pl.loc[n.A]))
		case OpAbs:
			ra := uint32(8 + pl.loc[n.A])
			a.cmpImm(ra, 0)
			a.cneg(rd, ra, a64CondLT)
		case OpAdd:
			a.add(rd, uint32(8+pl.loc[n.A]), uint32(8+pl.loc[n.B]))
		case OpSub:
			a.sub(rd, uint32(8+pl.loc[n.A]), uint32(8+pl.loc[n.B]))
		case OpBitAnd, OpAnd:
			a.and(rd, uint32(8+pl.loc[n.A]), uint32(8+pl.loc[n.B]))
		case OpBitOr, OpOr:
			a.orr(rd, uint32(8+pl.loc[n.A]), uint32(8+pl.loc[n.B]))
		case OpBitXor:
			a.eor(rd, uint32(8+pl.loc[n.A]), uint32(8+pl.loc[n.B]))
		case OpNot:
			a.movN(a64TmpA, 0, 0)
			a.eor(rd, uint32(8+pl.loc[n.A]), a64TmpA)
		case OpEq, OpNe, OpLt, OpLe, OpGt, OpGe:
			a.cmp(uint32(8+pl.loc[n.A]), uint32(8+pl.loc[n.B]))
			a.cset(rd, a.a64CondForCmp(n.Op))
			a.sub(rd, a64XZR, rd) // match -1/0 mask convention
		case OpBetween:
			if pl.betweenSpan[i] {
				ra := uint32(8 + pl.loc[n.A])
				a.sub(a64TmpA, ra, uint32(8+pl.loc[n.B]))
				a.cmp(a64TmpA, uint32(8+pl.loc[n.C]))
				a.cset(rd, a64CondLS)
				a.sub(rd, a64XZR, rd)
			} else if nodes[n.B].Op == OpConstI64 && nodes[n.C].Op == OpConstI64 && nodes[n.B].Imm > nodes[n.C].Imm {
				a.movZ(rd, 0, 0)
			} else {
				a.cmp(uint32(8+pl.loc[n.A]), uint32(8+pl.loc[n.B]))
				a.cset(a64TmpA, a64CondGE)
				a.cmp(uint32(8+pl.loc[n.A]), uint32(8+pl.loc[n.C]))
				a.cset(a64TmpB, a64CondLE)
				a.and(rd, a64TmpA, a64TmpB)
				a.sub(rd, a64XZR, rd)
			}
		case OpSelect:
			a.cmpImm(uint32(8+pl.loc[n.A]), 0)
			a.csel(rd, uint32(8+pl.loc[n.B]), uint32(8+pl.loc[n.C]), a64CondNE)
		}
	}
	if p.Sink == SinkProjectI64 {
		a.strIdx8(uint32(8+pl.loc[p.ValueNode]), regOutPtr, a64Row)
	} else if p.FilterNode >= 0 {
		rf := uint32(8 + pl.loc[p.FilterNode])
		a.sub(regCnt, regCnt, rf)
		if p.Sink == SinkSumI64 {
			a.and(a64TmpA, rf, uint32(8+pl.loc[p.ValueNode]))
			a.add(regSum, regSum, a64TmpA)
		}
	} else {
		a.addImm(regCnt, regCnt, 1)
		if p.Sink == SinkSumI64 {
			a.add(regSum, regSum, uint32(8+pl.loc[p.ValueNode]))
		}
	}
	a.addImm(a64Row, a64Row, 1)
	a.cmp(a64Row, a64Count)
	a.bCond(a64CondLT, tailHead-a.pos())
	a.patchBCond(skipTail, a64CondGE, a.pos())

	// Epilogue.
	if p.Sink == SinkProjectI64 {
		a.add(regCnt, regCnt, a64Count)
	}
	a.strOff(regCnt, a64Args, offOutCount)
	if p.Sink == SinkSumI64 {
		a.strOff(regSum, a64Args, offOutSum)
	}
	a.patchCBZ(earlyRet, a64Count, a.pos())
	a.emit(a64RET)

	return a.finalize(VerifyARM64Code, "neon")
}
