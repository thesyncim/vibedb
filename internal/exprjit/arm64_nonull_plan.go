package exprjit

import "math"

// noNullPlan holds dead-node analysis, constant folding, and register assignments
// for the NOT-NULL specialized ARM64 emitter.
type noNullPlan struct {
	p      *Program
	live   []bool
	colReg [MaxCols]int8 // >= 0: hoisted base ptr register (X6..X15); -1: reload from args

	// Promoted sink registers (0 means unused).
	regOutCount uint32
	regOutSum   uint32
	regOutMin   uint32
	regOutMax   uint32
	regOutIdx   uint32
	regBitAcc   uint32 // 64-bit word accumulator for unrolled SinkFilterBitmask
	regRowBase  uint32
	regGSum     uint32
	regGCnt     uint32
	regMaxGrp   uint32

	// Optional hoisted bitset slot (ptr, bits) registers for short-circuit probing.
	cp            *conjunctPlan
	fusedKind     []uint8 // 0=none, 1=cmp, 2=between, 3=inBitset64 (single-use conjunct leaf)
	fusedSkip     []bool  // true for fused conjunct leaf nodes (no GPR allocated, skipped in emitNode)
	slotPtrReg    [MaxBitsets]int8
	slotBitsReg   [MaxBitsets]int8
	singlePtrReg  int8
	singleBitsReg int8
	mixC1Reg      int8 // hoisted splitMix64C1 when OpHashMix64 is present
	mixC2Reg      int8 // hoisted splitMix64C2 when OpHashMix64 is present
	divMagicReg   int8 // hoisted magic multiplier for single OpDivConst/OpModConst
	divMagicVal   int64
	groupMinsReg  int8          // hoisted args.GroupMins for SinkGroupMinMaxSumCount
	groupMaxsReg  int8          // hoisted args.GroupMaxs for SinkGroupMinMaxSumCount
	rowPtrReg     [MaxCols]int8 // optional per-unroll-iter colBase + row*8 pointer
	valBase       uint32
	loc           []int8 // >= 0: valBase+loc; -1..-128: spill slot -(loc+1)
	isConst       []bool
	constVal      []int64
	liveBuf       [MaxOps]bool
	locBuf        [MaxOps]int8
	isConstBuf    [MaxOps]bool
	constValBuf   [MaxOps]int64
	fusedKindBuf  [MaxOps]uint8
	fusedSkipBuf  [MaxOps]bool
}

// Only the register assignment survives planning. Both straight-line and
// short-circuit loops use the same scan over the actual emission order.
type noNullSchedule struct {
	order   [MaxOps]int
	count   int
	lastUse [MaxOps]int
}

func (s *noNullSchedule) useOperands(n Node) {
	for _, operand := range [...]int32{n.A, n.B, n.C} {
		if operand >= 0 {
			s.lastUse[operand] = s.count
		}
	}
}

func (s *noNullSchedule) add(i int, n Node) {
	s.order[s.count] = i
	s.lastUse[i] = s.count
	s.useOperands(n)
	s.count++
}

func (pl *noNullPlan) schedule(s *noNullSchedule) {
	p := pl.p
	if pl.cp == nil {
		for i, n := range p.Nodes {
			if !pl.live[i] || pl.isConst[i] {
				pl.loc[i] = -1
				continue
			}
			s.add(i, n)
		}
		if p.FilterNode >= 0 {
			s.lastUse[p.FilterNode] = s.count
		}
	} else {
		// Only assign scheduled nodes. A collapsed AND used by the value
		// expression retains the emitter's default location (valBase).
		// Each guard executes after its phase, before the next node. Fused
		// guards consume their operands directly, without a result register.
		for phase, list := range pl.cp.sched {
			for _, i := range list {
				if !pl.isConst[i] && !pl.fusedSkip[i] {
					s.add(i, p.Nodes[i])
				}
			}
			if phase == len(pl.cp.conjuncts) {
				break // The final phase computes the sink value.
			}
			ct := pl.cp.conjuncts[phase]
			switch {
			case ct.bitset:
				s.lastUse[p.Nodes[ct.node].A] = s.count
			case pl.fusedKind[phase] != 0:
				s.useOperands(p.Nodes[ct.node])
			default:
				s.lastUse[ct.node] = s.count
			}
		}
	}
	if p.ValueNode >= 0 && pl.live[p.ValueNode] {
		s.lastUse[p.ValueNode] = s.count
	}
}

// tryAlloc assigns the lowest available register in [nextReg, 16) and
// returns the number of spill slots. A register that expires at this
// instruction can be reused unless BETWEEN still needs its first operand.
func (pl *noNullPlan) tryAlloc(s *noNullSchedule, nextReg uint32) int {
	pl.valBase = nextReg
	var owner [10]int // X6..X15
	regs := owner[:16-nextReg]
	for r := range regs {
		regs[r] = -1
	}
	spills := 0
nodes:
	for pos, i := range s.order[:s.count] {
		n := pl.p.Nodes[i]
		for r, prev := range regs {
			if prev >= 0 {
				last := s.lastUse[prev]
				if last > pos {
					continue
				}
				if last == pos {
					operand := int32(prev) == n.A || int32(prev) == n.B || int32(prev) == n.C
					if !operand || n.Op == OpBetween {
						continue
					}
				}
			}
			regs[r] = i
			pl.loc[i] = int8(r)
			continue nodes
		}
		spills++
		pl.loc[i] = -int8(spills)
	}
	return spills
}

func (pl *noNullPlan) markLive() [MaxCols]bool {
	p := pl.p
	nodes := p.Nodes
	// Mark nodes reachable from FilterNode / ValueNode.
	var usedCols [MaxCols]bool
	if pl.cp != nil {
		pl.live = pl.cp.live
		return pl.cp.usedCols
	}
	pl.live = pl.liveBuf[:len(nodes)]
	var mark func(idx int)
	mark = func(idx int) {
		if idx < 0 || idx >= len(nodes) || pl.live[idx] {
			return
		}
		pl.live[idx] = true
		n := nodes[idx]
		if n.Op == OpColRef {
			usedCols[n.Col] = true
		}
		mark(int(n.A))
		mark(int(n.B))
		mark(int(n.C))
	}
	mark(p.FilterNode)
	switch p.Sink {
	case SinkGroupCodeSum, SinkGroupMinMaxSumCount:
		if p.GroupCol >= 0 {
			usedCols[p.GroupCol] = true
		}
		fallthrough
	case SinkSumI64, SinkMinMaxSumCount, SinkProjectI64:
		mark(p.ValueNode)
	}
	return usedCols
}

func (pl *noNullPlan) allocateSink() uint32 {
	// Allocate X6..X15: sink state first (always register-promoted).
	sinkEnd := uint32(6)
	take := func() uint32 {
		r := sinkEnd
		sinkEnd++
		return r
	}
	switch pl.p.Sink {
	case SinkCount:
		pl.regOutCount = take()
	case SinkSumI64:
		pl.regOutSum = take()
		pl.regOutCount = take()
	case SinkMinMaxSumCount:
		pl.regOutSum = take()
		pl.regOutCount = take()
		pl.regOutMin = take()
		pl.regOutMax = take()
	case SinkFilterIndices:
		pl.regOutCount = take()
		pl.regOutIdx = take()
		pl.regRowBase = take()
	case SinkProjectI64, SinkFilterBitmask:
		pl.regOutCount = take()
		pl.regOutIdx = take()
	case SinkGroupCodeSum, SinkGroupMinMaxSumCount:
		pl.regGSum = take()
		pl.regGCnt = take()
		pl.regMaxGrp = take()
		pl.regOutCount = take()
	}

	return sinkEnd
}

func (p *Program) buildNoNullPlan() (noNullPlan, int) {
	nodes := p.Nodes
	var pl noNullPlan
	pl.p = p
	pl.loc = pl.locBuf[:len(nodes)]
	pl.isConst = pl.isConstBuf[:len(nodes)]
	pl.constVal = pl.constValBuf[:len(nodes)]
	pl.singlePtrReg = -1
	pl.singleBitsReg = -1
	pl.mixC1Reg = -1
	pl.mixC2Reg = -1
	pl.divMagicReg = -1
	pl.groupMinsReg = -1
	pl.groupMaxsReg = -1
	pl.cp = p.buildConjunctPlan()
	for s := range MaxBitsets {
		pl.slotPtrReg[s] = -1
		pl.slotBitsReg[s] = -1
	}
	for c := range MaxCols {
		pl.colReg[c] = -1
		pl.rowPtrReg[c] = -1
	}
	for i := range nodes {
		if nodes[i].Op == OpConstI64 {
			pl.isConst[i] = true
			pl.constVal[i] = nodes[i].Imm
		}
	}

	usedCols := pl.markLive()
	sinkEnd := pl.allocateSink()

	if pl.cp != nil {
		// Identify single-use comparison, OpBetween, and OpInBitset64 conjunct leaves
		// so we fuse them directly into CMP/SUB+B.invCond without allocating a GPR or
		// emitting CSET/CBZ.
		pl.fusedKind = pl.fusedKindBuf[:len(pl.cp.conjuncts)]
		pl.fusedSkip = pl.fusedSkipBuf[:len(nodes)]
		for k, ct := range pl.cp.conjuncts {
			if ct.bitset || ct.node < 0 || ct.node >= len(nodes) || pl.cp.refCount[ct.node] != 1 {
				continue
			}
			op := nodes[ct.node].Op
			switch op {
			case OpEq, OpNe, OpLt, OpLe, OpGt, OpGe:
				pl.fusedKind[k] = 1
				pl.fusedSkip[ct.node] = true
			case OpBetween:
				pl.fusedKind[k] = 2
				pl.fusedSkip[ct.node] = true
			case OpInBitset64:
				pl.fusedKind[k] = 3
				pl.fusedSkip[ct.node] = true
			}
		}
	}

	var schedule noNullSchedule
	pl.schedule(&schedule)

	// Hoist as many used column base pointers as possible while avoiding spills
	// (eliminating spills + unlocking 4x unroll beats hoisting an extra pointer).
	var columns [MaxCols]int
	usedList := columns[:0]
	for c := range p.NumCols {
		if usedCols[c] {
			usedList = append(usedList, c)
		}
	}
	// The scan needs only the number of hoisted pointers. Assign their
	// registers once, after choosing the highest hoist count with fewest spills.
	maxHoist := min(len(usedList), 16-int(sinkEnd)-3)
	bestSpills, bestHoist := len(nodes)+1, 0
	for hoist := maxHoist; hoist >= 0; hoist-- {
		spills := pl.tryAlloc(&schedule, sinkEnd+uint32(hoist))
		if spills < bestSpills {
			bestSpills, bestHoist = spills, hoist
		}
		if spills == 0 {
			break
		}
	}
	// If all attempts spilled, the final scan may have passed the best one.
	if bestBase := sinkEnd + uint32(bestHoist); pl.valBase != bestBase {
		pl.tryAlloc(&schedule, bestBase)
	}
	for i, c := range usedList[:bestHoist] {
		pl.colReg[c] = int8(sinkEnd) + int8(i)
	}
	if bestSpills == 0 {
		pl.hoistBitsetRegs(schedule.order[:schedule.count])
	}
	return pl, bestSpills
}

// hoistBitsetRegs uses the caller-saved registers left after sink, column
// and value allocation for bitset pointers and loop constants.
func (pl *noNullPlan) hoistBitsetRegs(order []int) {
	nextFree := pl.valBase
	for _, i := range order {
		nextFree = max(nextFree, pl.valBase+uint32(pl.loc[i])+1)
	}
	if pl.cp != nil {
		for _, ct := range pl.cp.conjuncts {
			if !ct.bitset || nextFree+2 > 16 {
				continue
			}
			n := pl.p.Nodes[ct.node]
			if n.Op == OpBitsetLookup {
				if pl.singlePtrReg < 0 {
					pl.singlePtrReg = int8(nextFree)
					pl.singleBitsReg = int8(nextFree + 1)
					nextFree += 2
				}
				continue
			}
			slot := int(n.Imm) & (MaxBitsets - 1)
			if pl.slotPtrReg[slot] < 0 {
				pl.slotPtrReg[slot] = int8(nextFree)
				pl.slotBitsReg[slot] = int8(nextFree + 1)
				nextFree += 2
			}
		}
	}

	// Hoist SplitMix64 constants if OpHashMix64 is present and 2 regs are free.
	for i, n := range pl.p.Nodes {
		if !pl.live[i] {
			continue
		}
		if n.Op == OpHashMix64 && pl.mixC1Reg < 0 && nextFree+2 <= 16 {
			pl.mixC1Reg = int8(nextFree)
			pl.mixC2Reg = int8(nextFree + 1)
			nextFree += 2
		}
		if (n.Op == OpDivConst || n.Op == OpModConst) && pl.divMagicReg < 0 && nextFree+1 <= 16 {
			d := n.Imm
			if d != 1 && d != -1 && d != math.MinInt64 {
				md := ComputeMagicDiv64(d)
				pl.divMagicReg = int8(nextFree)
				pl.divMagicVal = md.Magic

				nextFree++
			}
		}
	}
	if pl.p.Sink == SinkGroupMinMaxSumCount && nextFree+2 <= 16 {
		pl.groupMinsReg = int8(nextFree)
		pl.groupMaxsReg = int8(nextFree + 1)
		nextFree += 2
	}
	if pl.p.Sink == SinkFilterBitmask && pl.cp == nil && nextFree < 16 {
		pl.regBitAcc = nextFree
		nextFree++
	}
	// Reserve any remaining caller-saved registers for per-unroll-iteration
	// row pointers (colBase + row*8), eliminating ADD X5, X1, #k on rows 1..3.
	for c := range pl.p.NumCols {
		if nextFree >= 16 {
			break
		}
		if pl.colReg[c] >= 0 {
			pl.rowPtrReg[c] = int8(nextFree)
			nextFree++
		}
	}
}
