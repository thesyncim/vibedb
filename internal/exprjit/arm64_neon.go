package exprjit

// Statically verified ARM64 NEON 2-wide 64-bit SIMD fast-path emitter.
// Strictly uses caller-saved vector registers V0..V7 (never V8..V31).
// Processes 4 rows per iteration (2 x 2-wide pairs) using LDR Q, STR Q,
// ADD.2D, SUB.2D, CMEQ.2D, CMGT.2D, CMGE.2D, CMHS.2D, AND.16B, ORR.16B,
// EOR.16B, BSL.16B, and finishes any trailing 0..3 rows with a scalar tail.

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

type betweenKind uint8

const (
	betweenGeneral  betweenKind = iota
	betweenSpan                 // unsigned (x - lo) <= (hi - lo), hi in C
	betweenSpanZero             // unsigned x <= hi, lo == 0 (B unused)
	betweenEq                   // x == lo, lo == hi (C unused)
	betweenFalse                // lo > hi (A, B, C unused)
)

func classifyBetween(nodes []Node, refCount []int, i int) betweenKind {
	n := nodes[i]
	if n.Op != OpBetween || nodes[n.B].Op != OpConstI64 || nodes[n.C].Op != OpConstI64 {
		return betweenGeneral
	}
	lo, hi := nodes[n.B].Imm, nodes[n.C].Imm
	if lo > hi {
		return betweenFalse
	}
	if lo == hi {
		return betweenEq
	}
	if lo == 0 {
		return betweenSpanZero
	}
	if refCount[n.C] == 1 {
		return betweenSpan
	}
	return betweenGeneral
}

type neonPlan struct {
	live            []bool
	loc             []int8        // assigned vector reg in [0..poolSize-1], or -1 if dead/scalar-hoisted
	constScalarReg  []int8        // hoisted scalar reg X(8+r) for unpinned OpConstI64, or -1
	betweenScr      []int8        // scratch vector reg for general OpBetween, or -1
	betweenMode     []betweenKind // strength-reduction classification for OpBetween
	constScrA       []int8        // scratch vector reg for first scalar-hoisted operand
	constScrB       []int8        // scratch vector reg for second scalar-hoisted operand
	constInit       []int64
	usedCols        [MaxCols]bool
	sinkScrReg      int8 // scratch reg for masked SinkSumI64 accumulation
	vCnt2           int8 // optional dual accumulator for pair 2 (-1 if unavailable)
	vSum2           int8 // optional dual accumulator for pair 2 (-1 if unavailable)
	invertRootCount bool // SinkCount over OpNe/OpIsDistinctFrom counts eq and subtracts from vecRows
	poolSize        int
}

func (vp *VerifiedProgram) planARM64NEON() (*neonPlan, bool) {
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

	// Compute refCounts over reachable nodes first so classifyBetween can
	// identify single-use upper-bound constants before final liveness pruning.
	reach := make([]bool, len(nodes))
	refCount := make([]int, len(nodes))
	var markReach func(idx int)
	markReach = func(idx int) {
		if idx < 0 || idx >= len(nodes) {
			return
		}
		refCount[idx]++
		if reach[idx] {
			return
		}
		reach[idx] = true
		n := nodes[idx]
		arity := opMeta[n.Op].Arity
		if arity >= 1 {
			markReach(int(n.A))
		}
		if arity >= 2 {
			markReach(int(n.B))
		}
		if arity >= 3 {
			markReach(int(n.C))
		}
	}
	if p.FilterNode >= 0 {
		markReach(p.FilterNode)
	}
	usesVal := p.ValueNode >= 0 && (p.Sink == SinkSumI64 || p.Sink == SinkProjectI64)
	if usesVal {
		markReach(p.ValueNode)
	}

	betweenMode := make([]betweenKind, len(nodes))
	for i, n := range nodes {
		if reach[i] && n.Op == OpBetween {
			betweenMode[i] = classifyBetween(nodes, refCount, i)
		}
	}

	// Final live pass skips dead operands of strength-reduced OpBetween nodes
	// (e.g. lo==0 in betweenSpanZero, hi in betweenEq, all inputs in betweenFalse)
	// so they never consume vector or scalar registers.
	live := make([]bool, len(nodes))
	liveRef := make([]int, len(nodes))
	var usedCols [MaxCols]bool
	var markLive func(idx int)
	markLive = func(idx int) {
		if idx < 0 || idx >= len(nodes) {
			return
		}
		liveRef[idx]++
		if live[idx] {
			return
		}
		live[idx] = true
		n := nodes[idx]
		if n.Op == OpColRef {
			usedCols[n.Col] = true
		}
		if n.Op == OpBetween {
			switch betweenMode[idx] {
			case betweenFalse:
				return
			case betweenEq:
				markLive(int(n.A))
				markLive(int(n.B))
				return
			case betweenSpanZero:
				markLive(int(n.A))
				markLive(int(n.C))
				return
			}
		}
		arity := opMeta[n.Op].Arity
		if arity >= 1 {
			markLive(int(n.A))
		}
		if arity >= 2 {
			markLive(int(n.B))
		}
		if arity >= 3 {
			markLive(int(n.C))
		}
	}
	if p.FilterNode >= 0 {
		markLive(p.FilterNode)
	}
	if usesVal {
		markLive(p.ValueNode)
	}

	constInit := make([]int64, len(nodes))
	var liveConsts []int
	for i, n := range nodes {
		if !live[i] {
			continue
		}
		switch n.Op {
		case OpColRef, OpConstI64, OpNeg, OpAbs, OpAdd, OpSub, OpBitAnd, OpBitOr, OpBitXor,
			OpEq, OpNe, OpLt, OpLe, OpGt, OpGe, OpAnd, OpOr, OpNot, OpSelect, OpBetween,
			OpIsDistinctFrom, OpCoalesce, OpIsNull, OpIsNotNull, OpPrefixEq, OpPrefixLt:
		default:
			return nil, false
		}
		if n.Op == OpConstI64 {
			constInit[i] = n.Imm
			liveConsts = append(liveConsts, i)
		}
	}
	for i, n := range nodes {
		if live[i] && n.Op == OpBetween && betweenMode[i] == betweenSpan {
			constInit[n.C] = int64(uint64(nodes[n.C].Imm) - uint64(nodes[n.B].Imm))
		}
	}

	// Collect free scalar registers in X8..X15 (those not holding a column base pointer).
	var freeScalarRegs []int8
	for r := range 8 {
		if !usedCols[r] {
			freeScalarRegs = append(freeScalarRegs, int8(r))
		}
	}

	// Order constants so sink roots and higher-refCount constants get pinned in
	// vector registers first when vector register pressure forces scalar hoisting.
	constPrio := make([]int, len(liveConsts))
	copy(constPrio, liveConsts)
	isSinkConst := func(idx int) bool {
		return (p.FilterNode >= 0 && idx == p.FilterNode) || (usesVal && idx == p.ValueNode)
	}
	for i := 1; i < len(constPrio); i++ {
		key := constPrio[i]
		keySink := isSinkConst(key)
		keyRef := liveRef[key]
		j := i - 1
		for j >= 0 {
			cur := constPrio[j]
			curSink := isSinkConst(cur)
			if curSink && !keySink {
				break
			}
			if curSink == keySink && liveRef[cur] >= keyRef {
				break
			}
			constPrio[j+1] = cur
			j--
		}
		constPrio[j+1] = key
	}

	minPin := 0
	for _, ci := range liveConsts {
		if isSinkConst(ci) {
			minPin++
		}
	}

	tryAlloc := func(pinLimit int) (*neonPlan, bool) {
		if pinLimit > len(constPrio) {
			pinLimit = len(constPrio)
		}
		if len(constPrio)-pinLimit > len(freeScalarRegs) {
			return nil, false
		}
		constPinned := make([]bool, len(nodes))
		constScalarReg := make([]int8, len(nodes))
		for i := range constScalarReg {
			constScalarReg[i] = -1
		}
		for k, ci := range constPrio {
			if k < pinLimit {
				constPinned[ci] = true
			} else {
				constScalarReg[ci] = freeScalarRegs[k-pinLimit]
			}
		}

		// Compute last-use positions over active operands only.
		lastUse := make([]int, len(nodes))
		for i := range lastUse {
			lastUse[i] = -1
		}
		touch := func(opIdx, cur int) {
			if opIdx >= 0 && lastUse[opIdx] < cur {
				lastUse[opIdx] = cur
			}
		}
		for i, n := range nodes {
			if !live[i] {
				continue
			}
			if n.Op == OpConstI64 {
				if constPinned[i] {
					lastUse[i] = len(nodes) + 1
				}
				continue
			}
			lastUse[i] = i
			if n.Op == OpBetween {
				switch betweenMode[i] {
				case betweenFalse:
					continue
				case betweenEq:
					touch(int(n.A), i)
					touch(int(n.B), i)
					continue
				case betweenSpanZero:
					touch(int(n.A), i)
					touch(int(n.C), i)
					continue
				}
			}
			arity := opMeta[n.Op].Arity
			if arity >= 1 {
				touch(int(n.A), i)
			}
			if arity >= 2 {
				touch(int(n.B), i)
			}
			if arity >= 3 {
				touch(int(n.C), i)
			}
		}
		if p.FilterNode >= 0 && lastUse[p.FilterNode] < len(nodes) {
			lastUse[p.FilterNode] = len(nodes)
		}
		if usesVal && lastUse[p.ValueNode] < len(nodes) {
			lastUse[p.ValueNode] = len(nodes)
		}

		loc := make([]int8, len(nodes))
		betweenScr := make([]int8, len(nodes))
		constScrA := make([]int8, len(nodes))
		constScrB := make([]int8, len(nodes))
		for i := range loc {
			loc[i] = -1
			betweenScr[i] = -1
			constScrA[i] = -1
			constScrB[i] = -1
		}
		var owner [8]int
		for r := range owner {
			owner[r] = -1
		}
		freeMask := uint8((1 << poolSize) - 1)
		takeFree := func() int {
			for r := range poolSize {
				if freeMask&(1<<r) != 0 {
					return r
				}
			}
			return -1
		}

		// Pin vector constants first so non-const nodes never clobber them.
		for _, ci := range constPrio[:pinLimit] {
			picked := takeFree()
			if picked < 0 {
				return nil, false
			}
			freeMask &^= 1 << picked
			owner[picked] = ci
			loc[ci] = int8(picked)
		}

		for i, n := range nodes {
			if !live[i] || n.Op == OpConstI64 {
				continue
			}
			// OpSelect and general OpBetween read operands across multiple instructions,
			// so only recycle operands whose lastUse is strictly before i for them.
			// Strength-reduced OpBetween modes (span/spanZero/eq) consume n.A in their
			// first instruction, so n.A can safely be reused as vd when it dies at i.
			canReuseAtI := n.Op != OpBetween && n.Op != OpSelect
			canReuseBetweenA := n.Op == OpBetween && (betweenMode[i] == betweenSpan || betweenMode[i] == betweenSpanZero || betweenMode[i] == betweenEq)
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
				} else if canReuseBetweenA && int32(o) == n.A {
					isOp = true
				}
				if lastUse[o] < i || (lastUse[o] == i && isOp) {
					owner[r] = -1
					freeMask |= 1 << r
				}
			}
			picked := takeFree()
			if picked < 0 {
				return nil, false
			}
			freeMask &^= 1 << picked
			owner[picked] = i
			loc[i] = int8(picked)

			isScalarConst := func(idx int32) bool {
				return idx >= 0 && constScalarReg[idx] >= 0
			}
			needScr := func(exclude int8) (int8, bool) {
				for r := range poolSize {
					if freeMask&(1<<r) != 0 && int8(r) != exclude {
						return int8(r), true
					}
				}
				return -1, false
			}

			switch n.Op {
			case OpNeg, OpAbs, OpNot, OpCoalesce:
				if isScalarConst(n.A) {
					return nil, false
				}
			case OpIsNull, OpIsNotNull:
			case OpBetween:
				bm := betweenMode[i]
				if bm != betweenFalse && isScalarConst(n.A) {
					return nil, false
				}
				if bm == betweenGeneral {
					scr := takeFree()
					if scr < 0 {
						return nil, false
					}
					betweenScr[i] = int8(scr)
					// If B or C is scalar-hoisted, emitter reuses vd (if != va) / vScr.
					if isScalarConst(n.B) && loc[i] == loc[n.A] {
						s, ok := needScr(betweenScr[i])
						if !ok {
							return nil, false
						}
						constScrA[i] = s
					}
				} else if bm == betweenSpanZero || bm == betweenEq {
					constIdx := n.C
					if bm == betweenEq {
						constIdx = n.B
					}
					if isScalarConst(constIdx) {
						if loc[i] != loc[n.A] {
							constScrA[i] = loc[i]
						} else {
							s, ok := needScr(-1)
							if !ok {
								return nil, false
							}
							constScrA[i] = s
						}
					}
				} else if bm == betweenSpan {
					// sub(vd, va, vB); cmhs(vd, vC, vd) — vd cannot alias vB when va==vd,
					// and vC can reuse the same scratch after sub finishes.
					if isScalarConst(n.B) || isScalarConst(n.C) {
						s, ok := needScr(-1)
						if !ok {
							if isScalarConst(n.B) && !isScalarConst(n.C) && loc[i] != loc[n.A] {
								constScrA[i] = loc[i]
							} else {
								return nil, false
							}
						} else {
							constScrA[i] = s
						}
					}
				}
			case OpSelect:
				if isScalarConst(n.A) {
					return nil, false
				}
				if isScalarConst(n.B) {
					s, ok := needScr(-1)
					if !ok {
						return nil, false
					}
					constScrA[i] = s
				}
				if isScalarConst(n.C) {
					s, ok := needScr(constScrA[i])
					if !ok {
						return nil, false
					}
					constScrB[i] = s
				}
			default:
				arity := opMeta[n.Op].Arity
				if arity == 2 {
					sA := isScalarConst(n.A)
					sB := isScalarConst(n.B)
					if sA && sB {
						s, ok := needScr(-1)
						if !ok {
							return nil, false
						}
						constScrA[i] = loc[i]
						constScrB[i] = s
					} else if sA || sB {
						other := n.B
						if sB {
							other = n.A
						}
						if loc[i] != loc[other] {
							constScrA[i] = loc[i]
						} else {
							s, ok := needScr(-1)
							if !ok {
								return nil, false
							}
							constScrA[i] = s
						}
					}
				}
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

		// Pick spare vector registers for dual pair-2 accumulators (breaking
		// loop-carried dependency chains on vCnt/vSum when register pressure allows).
		var usedVecMask uint8
		for i, lv := range live {
			if !lv {
				continue
			}
			if loc[i] >= 0 {
				usedVecMask |= 1 << uint8(loc[i])
			}
			if betweenScr[i] >= 0 {
				usedVecMask |= 1 << uint8(betweenScr[i])
			}
			if constScrA[i] >= 0 {
				usedVecMask |= 1 << uint8(constScrA[i])
			}
			if constScrB[i] >= 0 {
				usedVecMask |= 1 << uint8(constScrB[i])
			}
		}
		if sinkScrReg >= 0 {
			usedVecMask |= 1 << uint8(sinkScrReg)
		}
		vCnt2, vSum2 := int8(-1), int8(-1)
		if p.Sink == SinkCount || p.Sink == SinkSumI64 {
			for r := range poolSize {
				if usedVecMask&(1<<uint8(r)) != 0 {
					continue
				}
				if p.FilterNode >= 0 && vCnt2 < 0 {
					vCnt2 = int8(r)
				} else if p.Sink == SinkSumI64 && vSum2 < 0 {
					vSum2 = int8(r)
				}
			}
		}
		invertRootCount := false
		if p.Sink == SinkCount && p.FilterNode >= 0 {
			rop := nodes[p.FilterNode].Op
			if rop == OpNe || rop == OpIsDistinctFrom {
				invertRootCount = true
			}
		}

		return &neonPlan{
			live:            live,
			loc:             loc,
			constScalarReg:  constScalarReg,
			betweenScr:      betweenScr,
			betweenMode:     betweenMode,
			constScrA:       constScrA,
			constScrB:       constScrB,
			constInit:       constInit,
			usedCols:        usedCols,
			sinkScrReg:      sinkScrReg,
			vCnt2:           vCnt2,
			vSum2:           vSum2,
			invertRootCount: invertRootCount,
			poolSize:        poolSize,
		}, true
	}

	// Prefer full vector-pinning first (0 per-row DUPs), then gracefully hoist
	// excess constants into unused X8..X15 scalar registers so multi-predicate
	// filters stay on the 4-row unrolled NEON path instead of falling back.
	startPin := poolSize
	if startPin > len(constPrio) {
		startPin = len(constPrio)
	}
	for pin := startPin; pin >= minPin; pin-- {
		if pl, ok := tryAlloc(pin); ok {
			return pl, true
		}
	}
	return nil, false
}

// EligibleForARM64NEON reports whether vp can be compiled to the pure-register
// 2-wide ARM64 NEON fast loop (V0..V7 only, zero spills).
func EligibleForARM64NEON(vp *VerifiedProgram) bool {
	_, ok := vp.planARM64NEON()
	return ok
}

// EmitARM64NEON compiles an eligible NOT-NULL VerifiedProgram into a verified
// 4-row unrolled (2 x 2-wide) 64-bit ARM64 NEON loop (V0..V7 only, zero spills)
// with a scalar tail for trailing 0..3 rows.
func (vp *VerifiedProgram) EmitARM64NEON() ([]uint32, []byte, error) {
	pl, ok := vp.planARM64NEON()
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
		if pl.vCnt2 >= 0 {
			a.neonEor16B(uint32(pl.vCnt2), uint32(pl.vCnt2), uint32(pl.vCnt2))
		}
		if p.Sink == SinkSumI64 {
			a.neonEor16B(vSum, vSum, vSum)
			if pl.vSum2 >= 0 {
				a.neonEor16B(uint32(pl.vSum2), uint32(pl.vSum2), uint32(pl.vSum2))
			}
		}
	}

	// Skip 4-row unrolled NEON loop if RowCount < 4 (scalar tail handles 0..3).
	a.cmpImm(a64Count, 4)
	skipVec4 := a.pos()
	a.bCond(a64CondLT, 0)

	// Hoist used column base pointers and unpinned OpConstI64 constants into X8..X15,
	// and pre-broadcast pinned OpConstI64 nodes into V0..V(poolSize-1).
	for c := range p.NumCols {
		if pl.usedCols[c] {
			a.ldrOff(uint32(8+c), a64Args, offCols+uint32(c)*8)
		}
	}
	for i, n := range nodes {
		if !pl.live[i] || n.Op != OpConstI64 {
			continue
		}
		if pl.loc[i] >= 0 {
			a.loadImm64(a64TmpA, pl.constInit[i])
			a.dup2D(uint32(pl.loc[i]), a64TmpA)
		} else if pl.constScalarReg[i] >= 0 {
			a.loadImm64(uint32(8+pl.constScalarReg[i]), pl.constInit[i])
		}
	}

	matVec := func(opIdx int32, scr int8) uint32 {
		if pl.loc[opIdx] >= 0 {
			return uint32(pl.loc[opIdx])
		}
		v := uint32(scr)
		a.dup2D(v, uint32(8+pl.constScalarReg[opIdx]))
		return v
	}

	binOps := func(n Node, scrA, scrB int8) (uint32, uint32) {
		va := matVec(n.A, scrA)
		bScr := scrA
		if pl.loc[n.A] < 0 {
			bScr = scrB
		}
		return va, matVec(n.B, bScr)
	}

	// Assign X3..X5 to cache colBase + row*8 (and outPtr + row*8 for SinkProjectI64)
	// once per 4-row iteration so pair 0 and pair 2 reuse the same base pointers.
	var colRowPtr [MaxCols]int8
	for c := range colRowPtr {
		colRowPtr[c] = -1
	}
	outRowPtr := int8(-1)
	numUsedCols := 0
	for c := range p.NumCols {
		if pl.usedCols[c] {
			numUsedCols++
		}
	}
	totalPtrs := numUsedCols
	if p.Sink == SinkProjectI64 {
		totalPtrs++
	}
	nextPtrReg := uint32(a64TmpA)
	if totalPtrs > 3 {
		// Reserve a64TmpA (X3) as scratch for uncached columns.
		nextPtrReg = a64TmpB
	}
	for c := range p.NumCols {
		if pl.usedCols[c] && nextPtrReg <= a64TmpC {
			colRowPtr[c] = int8(nextPtrReg)
			nextPtrReg++
		}
	}
	if p.Sink == SinkProjectI64 && nextPtrReg <= a64TmpC {
		outRowPtr = int8(nextPtrReg)
	}

	emitNEONPair := func(rowOff uint32) {
		for i, n := range nodes {
			if !pl.live[i] || n.Op == OpConstI64 {
				continue
			}
			vd := uint32(pl.loc[i])
			scrA := pl.constScrA[i]
			scrB := pl.constScrB[i]
			switch n.Op {
			case OpColRef:
				if colRowPtr[n.Col] >= 0 {
					a.ldrQOff(vd, uint32(colRowPtr[n.Col]), rowOff*8)
				} else {
					a.addLSL(a64TmpA, uint32(8+int(n.Col)), a64Row, 3)
					a.ldrQOff(vd, a64TmpA, rowOff*8)
				}
			case OpNeg:
				a.neonNeg2D(vd, uint32(pl.loc[n.A]))
			case OpAbs:
				a.neonAbs2D(vd, uint32(pl.loc[n.A]))
			case OpCoalesce:
				va := uint32(pl.loc[n.A])
				if vd != va {
					a.neonOrr16B(vd, va, va)
				}
			case OpIsNull:
				a.neonEor16B(vd, vd, vd)
			case OpIsNotNull:
				a.neonCmeq2D(vd, vd, vd)
			case OpAdd:
				va, vb := binOps(n, scrA, scrB)
				a.neonAdd2D(vd, va, vb)
			case OpSub:
				va, vb := binOps(n, scrA, scrB)
				a.neonSub2D(vd, va, vb)
			case OpBitAnd, OpAnd:
				va, vb := binOps(n, scrA, scrB)
				a.neonAnd16B(vd, va, vb)
			case OpBitOr, OpOr:
				va, vb := binOps(n, scrA, scrB)
				a.neonOrr16B(vd, va, vb)
			case OpBitXor:
				va, vb := binOps(n, scrA, scrB)
				a.neonEor16B(vd, va, vb)
			case OpNot:
				a.neonNot16B(vd, uint32(pl.loc[n.A]))
			case OpEq, OpPrefixEq:
				va, vb := binOps(n, scrA, scrB)
				a.neonCmeq2D(vd, va, vb)
			case OpNe, OpIsDistinctFrom:
				va, vb := binOps(n, scrA, scrB)
				a.neonCmeq2D(vd, va, vb)
				if !(pl.invertRootCount && i == p.FilterNode) {
					a.neonNot16B(vd, vd)
				}
			case OpGt:
				va, vb := binOps(n, scrA, scrB)
				a.neonCmgt2D(vd, va, vb)
			case OpLt:
				va, vb := binOps(n, scrA, scrB)
				a.neonCmgt2D(vd, vb, va)
			case OpGe:
				va, vb := binOps(n, scrA, scrB)
				a.neonCmge2D(vd, va, vb)
			case OpLe:
				va, vb := binOps(n, scrA, scrB)
				a.neonCmge2D(vd, vb, va)
			case OpPrefixLt:
				va, vb := binOps(n, scrA, scrB)
				// Unsigned va < vb is NOT (va >= vb).
				a.neonCmhs2D(vd, va, vb)
				a.neonNot16B(vd, vd)
			case OpBetween:
				switch pl.betweenMode[i] {
				case betweenFalse:
					a.neonEor16B(vd, vd, vd)
				case betweenEq:
					va := uint32(pl.loc[n.A])
					vb := matVec(n.B, scrA)
					a.neonCmeq2D(vd, va, vb)
				case betweenSpanZero:
					va := uint32(pl.loc[n.A])
					vc := matVec(n.C, scrA)
					a.neonCmhs2D(vd, vc, va)
				case betweenSpan:
					va := uint32(pl.loc[n.A])
					vb := matVec(n.B, scrA)
					a.neonSub2D(vd, va, vb)
					vc := matVec(n.C, scrA)
					a.neonCmhs2D(vd, vc, vd)
				default:
					vScr := uint32(pl.betweenScr[i])
					va := uint32(pl.loc[n.A])
					vc := matVec(n.C, pl.betweenScr[i])
					a.neonCmge2D(vScr, vc, va)
					bScr := int8(vd)
					if vd == va {
						bScr = scrA
					}
					vb := matVec(n.B, bScr)
					a.neonCmge2D(vd, va, vb)
					a.neonAnd16B(vd, vd, vScr)
				}
			case OpSelect:
				va := uint32(pl.loc[n.A])
				vb := matVec(n.B, scrA)
				vc := matVec(n.C, scrB)
				a.neonOrr16B(vd, va, va)
				a.neonBsl16B(vd, vb, vc)
			}
		}

		if p.Sink == SinkProjectI64 {
			if outRowPtr >= 0 {
				a.strQOff(uint32(pl.loc[p.ValueNode]), uint32(outRowPtr), rowOff*8)
			} else {
				a.addLSL(a64TmpA, regOutPtr, a64Row, 3)
				a.strQOff(uint32(pl.loc[p.ValueNode]), a64TmpA, rowOff*8)
			}
			return
		}
		curCnt := vCnt
		curSum := vSum
		if rowOff == 2 {
			if pl.vCnt2 >= 0 {
				curCnt = uint32(pl.vCnt2)
			}
			if pl.vSum2 >= 0 {
				curSum = uint32(pl.vSum2)
			}
		}
		// Accumulate 2 lanes directly into curCnt / curSum (mask is -1 for true, 0 for false).
		if p.FilterNode >= 0 {
			vf := uint32(pl.loc[p.FilterNode])
			a.neonSub2D(curCnt, curCnt, vf)
			if p.Sink == SinkSumI64 {
				vv := uint32(pl.loc[p.ValueNode])
				vScr := uint32(pl.sinkScrReg)
				a.neonAnd16B(vScr, vf, vv)
				a.neonAdd2D(curSum, curSum, vScr)
			}
		} else {
			if rowOff == 0 {
				a.addImm(regCnt, regCnt, 4)
			}
			if p.Sink == SinkSumI64 {
				a.neonAdd2D(curSum, curSum, uint32(pl.loc[p.ValueNode]))
			}
		}
	}

	// 4-row unrolled NEON loop (2 x 2-wide pairs).
	vec4Head := a.pos()
	for c := range p.NumCols {
		if colRowPtr[c] >= 0 {
			a.addLSL(uint32(colRowPtr[c]), uint32(8+c), a64Row, 3)
		}
	}
	if outRowPtr >= 0 {
		a.addLSL(uint32(outRowPtr), regOutPtr, a64Row, 3)
	}
	emitNEONPair(0)
	emitNEONPair(2)
	// Verified 4-row advance tail: ADD X1, X1, #4; ADD X3, X1, #3; CMP X3, X2; B.LT
	a.addImm(a64Row, a64Row, 4)
	a.addImm(a64TmpA, a64Row, 3)
	a.cmp(a64TmpA, a64Count)
	a.bCond(a64CondLT, vec4Head-a.pos())

	if p.Sink != SinkProjectI64 {
		if pl.vCnt2 >= 0 {
			a.neonAdd2D(vCnt, vCnt, uint32(pl.vCnt2))
		}
		a.umovD(a64TmpA, vCnt, 0)
		a.umovD(a64TmpB, vCnt, 1)
		a.add(a64TmpA, a64TmpA, a64TmpB)
		if pl.invertRootCount {
			a.sub(a64TmpA, a64Row, a64TmpA)
		}
		a.add(regCnt, regCnt, a64TmpA)
		if p.Sink == SinkSumI64 {
			if pl.vSum2 >= 0 {
				a.neonAdd2D(vSum, vSum, uint32(pl.vSum2))
			}
			a.umovD(a64TmpA, vSum, 0)
			a.add(regSum, regSum, a64TmpA)
			a.umovD(a64TmpA, vSum, 1)
			a.add(regSum, regSum, a64TmpA)
		}
	}
	a.patchBCond(skipVec4, a64CondLT, a.pos())

	a.emitNEONScalarTail(p, pl, regCnt, regSum, regOutPtr)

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

// emitNEONScalarTail emits the trailing 0..3 row loop using the same slot
// indices in X8..X15 as the NEON vector plan; scalar-hoisted constants are
// materialized on demand into scratch registers so tail code never clobbers
// live value slots.
func (a *a64Asm) emitNEONScalarTail(p *Program, pl *neonPlan, regCnt, regSum, regOutPtr uint32) {
	nodes := p.Nodes
	a.cmp(a64Row, a64Count)
	skipTail := a.pos()
	a.bCond(a64CondGE, 0)
	for i, n := range nodes {
		if pl.live[i] && n.Op == OpConstI64 && pl.loc[i] >= 0 {
			a.loadImm64(uint32(8+pl.loc[i]), pl.constInit[i])
		}
	}
	loadOp := func(opIdx int32, tmp uint32) uint32 {
		if pl.loc[opIdx] >= 0 {
			return uint32(8 + pl.loc[opIdx])
		}
		a.loadImm64(tmp, pl.constInit[opIdx])
		return tmp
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
		case OpCoalesce:
			ra := uint32(8 + pl.loc[n.A])
			if rd != ra {
				a.orr(rd, a64XZR, ra)
			}
		case OpIsNull:
			a.movZ(rd, 0, 0)
		case OpIsNotNull:
			a.movN(rd, 0, 0)
		case OpAdd:
			a.add(rd, loadOp(n.A, a64TmpA), loadOp(n.B, a64TmpB))
		case OpSub:
			a.sub(rd, loadOp(n.A, a64TmpA), loadOp(n.B, a64TmpB))
		case OpBitAnd, OpAnd:
			a.and(rd, loadOp(n.A, a64TmpA), loadOp(n.B, a64TmpB))
		case OpBitOr, OpOr:
			a.orr(rd, loadOp(n.A, a64TmpA), loadOp(n.B, a64TmpB))
		case OpBitXor:
			a.eor(rd, loadOp(n.A, a64TmpA), loadOp(n.B, a64TmpB))
		case OpNot:
			a.movN(a64TmpA, 0, 0)
			a.eor(rd, uint32(8+pl.loc[n.A]), a64TmpA)
		case OpEq, OpNe, OpLt, OpLe, OpGt, OpGe, OpIsDistinctFrom, OpPrefixEq, OpPrefixLt:
			a.cmp(loadOp(n.A, a64TmpA), loadOp(n.B, a64TmpB))
			var cond uint32
			switch n.Op {
			case OpIsDistinctFrom:
				cond = a64CondNE
			case OpPrefixEq:
				cond = a64CondEQ
			case OpPrefixLt:
				cond = a64CondCC
			default:
				cond = a.condForCmp(n.Op)
			}
			a.cset(rd, cond)
			a.sub(rd, a64XZR, rd) // match -1/0 mask convention
		case OpBetween:
			switch pl.betweenMode[i] {
			case betweenFalse:
				a.movZ(rd, 0, 0)
			case betweenEq:
				a.cmp(uint32(8+pl.loc[n.A]), loadOp(n.B, a64TmpA))
				a.cset(rd, a64CondEQ)
				a.sub(rd, a64XZR, rd)
			case betweenSpanZero:
				a.cmp(uint32(8+pl.loc[n.A]), loadOp(n.C, a64TmpA))
				a.cset(rd, a64CondLS)
				a.sub(rd, a64XZR, rd)
			case betweenSpan:
				ra := uint32(8 + pl.loc[n.A])
				a.sub(a64TmpA, ra, loadOp(n.B, a64TmpB))
				a.cmp(a64TmpA, loadOp(n.C, a64TmpC))
				a.cset(rd, a64CondLS)
				a.sub(rd, a64XZR, rd)
			default:
				ra := uint32(8 + pl.loc[n.A])
				a.cmp(ra, loadOp(n.B, a64TmpA))
				a.cset(a64TmpA, a64CondGE)
				a.cmp(ra, loadOp(n.C, a64TmpB))
				a.cset(a64TmpB, a64CondLE)
				a.and(rd, a64TmpA, a64TmpB)
				a.sub(rd, a64XZR, rd)
			}
		case OpSelect:
			a.cmpImm(uint32(8+pl.loc[n.A]), 0)
			a.csel(rd, loadOp(n.B, a64TmpA), loadOp(n.C, a64TmpB), a64CondNE)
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
}
