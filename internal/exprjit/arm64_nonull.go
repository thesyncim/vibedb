package exprjit

import (
	"encoding/binary"
	"fmt"
	"math"
)

// Extra ARM64 condition codes and encodings used by the NOT-NULL fast emitter.
const (
	a64CondHS uint32 = 2 // unsigned >= (CS)
	a64CondHI uint32 = 8 // unsigned >
	a64CondLS uint32 = 9 // unsigned <=

	// NZCV values that force a follow-up condition FALSE when CCMP's guard fails.
	a64NZCVFalseLT uint32 = 4 // Z=1, N=0, C=0, V=0 -> LT/GT/NE all false
	a64NZCVFalseLS uint32 = 2 // C=1, Z=0, N=0, V=0 -> LS/LE false
)

func (a *a64Asm) subImm(rd, rn, imm12 uint32) {
	a.emit(0xD1000000 | ((imm12 & 0xFFF) << 10) | ((rn & 31) << 5) | (rd & 31))
}

func (a *a64Asm) addLSL(rd, rn, rm, shift uint32) {
	a.emit(0x8B000000 | ((rm & 31) << 16) | ((shift & 63) << 10) | ((rn & 31) << 5) | (rd & 31))
}

func (a *a64Asm) lslImm(rd, rn, s uint32) {
	s &= 63
	immr := (64 - s) & 63
	imms := 63 - s
	a.emit(0xD3400000 | (immr << 16) | (imms << 10) | ((rn & 31) << 5) | (rd & 31))
}

func (a *a64Asm) ccmpReg(rn, rm, nzcv, cond uint32) {
	a.emit(0xFA400000 | ((rm & 31) << 16) | ((cond & 15) << 12) | ((rn & 31) << 5) | (nzcv & 15))
}

func (a *a64Asm) ccmpImm(rn, imm5, nzcv, cond uint32) {
	a.emit(0xFA400800 | ((imm5 & 31) << 16) | ((cond & 15) << 12) | ((rn & 31) << 5) | (nzcv & 15))
}

func (a *a64Asm) ldpOff(rt1, rt2, rn uint32, byteOff int32) {
	imm7 := uint32(byteOff>>3) & 0x7F
	a.emit(0xA9400000 | (imm7 << 15) | ((rt2 & 31) << 10) | ((rn & 31) << 5) | (rt1 & 31))
}

func (a *a64Asm) a64CondForCmp(op Op) uint32 {
	switch op {
	case OpEq:
		return a64CondEQ
	case OpNe:
		return a64CondNE
	case OpLt:
		return a64CondLT
	case OpLe:
		return a64CondLE
	case OpGt:
		return a64CondGT
	default:
		return a64CondGE
	}
}

func (a *a64Asm) cmpConst(rn uint32, v int64, tmp uint32) {
	if v >= 0 && v <= 0xFFF {
		a.cmpImm(rn, uint32(v))
		return
	}
	a.loadImm64(tmp, v)
	a.cmp(rn, tmp)
}

func (a *a64Asm) addConst(rd, rn uint32, v int64, tmp uint32) {
	if v >= 0 && v <= 0xFFF {
		a.addImm(rd, rn, uint32(v))
		return
	}
	if v > -0x1000 && v < 0 {
		a.subImm(rd, rn, uint32(-v))
		return
	}
	a.loadImm64(tmp, v)
	a.add(rd, rn, tmp)
}

func (a *a64Asm) subConst(rd, rn uint32, v int64, tmp uint32) {
	if v >= 0 && v <= 0xFFF {
		a.subImm(rd, rn, uint32(v))
		return
	}
	if v > -0x1000 && v < 0 {
		a.addImm(rd, rn, uint32(-v))
		return
	}
	a.loadImm64(tmp, v)
	a.sub(rd, rn, tmp)
}

func (a *a64Asm) mulConst(rd, rn uint32, v int64, tmp uint32) {
	switch v {
	case 0:
		a.movZ(rd, 0, 0)
	case 1:
		if rd != rn {
			a.orr(rd, a64XZR, rn)
		}
	case -1:
		a.sub(rd, a64XZR, rn)
	case 3:
		a.addLSL(rd, rn, rn, 1)
	case 5:
		a.addLSL(rd, rn, rn, 2)
	case 9:
		a.addLSL(rd, rn, rn, 3)
	default:
		if v > 0 && (v&(v-1)) == 0 {
			var sh uint32
			for (int64(1) << sh) != v {
				sh++
			}
			a.lslImm(rd, rn, sh)
			return
		}
		a.loadImm64(tmp, v)
		a.mul(rd, rn, tmp)
	}
}

// noNullPlan holds dead-node analysis, constant folding, and register assignments
// for the NOT-NULL specialized ARM64 emitter.
type noNullPlan struct {
	p          *Program
	live       []bool
	usedCols   [MaxCols]bool
	hasSinkReg [MaxCols]bool
	colReg     [MaxCols]int8 // >= 0: hoisted base ptr register (X6..X15); -1: reload from args

	// Promoted sink registers (0 means unused).
	regOutCount uint32
	regOutSum   uint32
	regOutMin   uint32
	regOutMax   uint32
	regOutIdx   uint32
	regRowBase  uint32
	regGSum     uint32
	regGCnt     uint32
	regMaxGrp   uint32

	valBase  uint32
	valCount int
	loc      []int8 // >= 0: valBase+loc; -1..-128: spill slot -(loc+1); -127 unused
	isConst  []bool
	constVal []int64
	lastUse  []int
	canSkip  bool // true if dead-node + no-const evaluation fits cleanly with zero spills
}

// tryAllocNoNull attempts linear-scan allocation of pl.loc using regs
// [nextReg..15], reusing dying operand registers on single-pass ops.
// Returns the spill count.
func (pl *noNullPlan) tryAlloc(nextReg uint32) int {
	pl.valBase = nextReg
	pl.valCount = int(16 - nextReg)
	if pl.valCount <= 0 || pl.valCount > 10 {
		return len(pl.p.Nodes) + 1
	}
	nodes := pl.p.Nodes
	freeMask := uint16((1 << pl.valCount) - 1)
	var owner [10]int
	for r := range owner {
		owner[r] = -1
	}
	spillCount := 0
	for i, n := range nodes {
		pl.loc[i] = -1
		if !pl.live[i] || pl.isConst[i] {
			continue
		}
		// OpBetween fallback reads n.A twice, so only recycle operands whose
		// lastUse is strictly before i for OpBetween; all other ops can recycle
		// operands whose lastUse == i because dst is written after all reads.
		canReuseAtI := n.Op != OpBetween
		for r := range pl.valCount {
			o := owner[r]
			if o < 0 {
				continue
			}
			if pl.lastUse[o] < i || (canReuseAtI && pl.lastUse[o] == i && (int32(o) == n.A || int32(o) == n.B || int32(o) == n.C)) {
				owner[r] = -1
				freeMask |= 1 << r
			}
		}
		assigned := false
		for r := range pl.valCount {
			if freeMask&(1<<r) != 0 {
				freeMask &^= 1 << r
				owner[r] = i
				pl.loc[i] = int8(r)
				assigned = true
				break
			}
		}
		if !assigned {
			spillCount++
			pl.loc[i] = -int8(spillCount)
		}
	}
	return spillCount
}

func buildNoNullPlan(p *Program) (noNullPlan, int) {
	nodes := p.Nodes
	pl := noNullPlan{
		p:        p,
		live:     make([]bool, len(nodes)),
		loc:      make([]int8, len(nodes)),
		isConst:  make([]bool, len(nodes)),
		constVal: make([]int64, len(nodes)),
		lastUse:  make([]int, len(nodes)),
	}
	for c := range MaxCols {
		pl.colReg[c] = -1
	}
	for i := range nodes {
		if nodes[i].Op == OpConstI64 {
			pl.isConst[i] = true
			pl.constVal[i] = nodes[i].Imm
		}
	}

	// Mark nodes reachable from FilterNode / ValueNode.
	var mark func(idx int)
	mark = func(idx int) {
		if idx < 0 || idx >= len(nodes) || pl.live[idx] {
			return
		}
		pl.live[idx] = true
		n := nodes[idx]
		if n.Op == OpColRef {
			pl.usedCols[n.Col] = true
		}
		mark(int(n.A))
		mark(int(n.B))
		mark(int(n.C))
	}
	if p.FilterNode >= 0 {
		mark(p.FilterNode)
	}
	if p.ValueNode >= 0 && (p.Sink == SinkSumI64 || p.Sink == SinkMinMaxSumCount || p.Sink == SinkGroupCodeSum || p.Sink == SinkGroupMinMaxSumCount) {
		mark(p.ValueNode)
	}
	if (p.Sink == SinkGroupCodeSum || p.Sink == SinkGroupMinMaxSumCount) && p.GroupCol >= 0 {
		pl.usedCols[p.GroupCol] = true
	}

	// Allocate X6..X15: sink state first (always register-promoted).
	sinkEnd := uint32(6)
	take := func() uint32 {
		r := sinkEnd
		sinkEnd++
		return r
	}
	switch p.Sink {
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
	case SinkGroupCodeSum, SinkGroupMinMaxSumCount:
		pl.regGSum = take()
		pl.regGCnt = take()
		pl.regMaxGrp = take()
		pl.regOutCount = take()
	}

	for i := range pl.lastUse {
		pl.lastUse[i] = -1
	}
	for i, n := range nodes {
		if !pl.live[i] || pl.isConst[i] {
			continue
		}
		pl.lastUse[i] = i
		for _, op := range []int32{n.A, n.B, n.C} {
			if op >= 0 && !pl.isConst[op] && pl.lastUse[op] < i {
				pl.lastUse[op] = i
			}
		}
	}
	if p.FilterNode >= 0 && !pl.isConst[p.FilterNode] {
		pl.lastUse[p.FilterNode] = len(nodes)
	}
	if p.ValueNode >= 0 && !pl.isConst[p.ValueNode] {
		pl.lastUse[p.ValueNode] = len(nodes)
	}

	// Hoist as many used column base pointers as possible while avoiding spills
	// (eliminating spills + unlocking 4x unroll beats hoisting an extra pointer).
	var usedList []int
	for c := range p.NumCols {
		if pl.usedCols[c] {
			usedList = append(usedList, c)
		}
	}
	maxHoist := min(len(usedList), int(16-sinkEnd-3))
	if maxHoist < 0 {
		maxHoist = 0
	}
	bestSpills := len(nodes) + 1
	bestHoist := 0
	for hoist := maxHoist; hoist >= 0; hoist-- {
		for c := range MaxCols {
			pl.colReg[c] = -1
			pl.hasSinkReg[c] = false
		}
		nextReg := sinkEnd
		for j := range hoist {
			c := usedList[j]
			pl.colReg[c] = int8(nextReg)
			pl.hasSinkReg[c] = true
			nextReg++
		}
		spills := pl.tryAlloc(nextReg)
		if spills == 0 {
			return pl, 0
		}
		if spills < bestSpills {
			bestSpills = spills
			bestHoist = hoist
		}
	}
	// Fall back to the lowest-spill hoisting count.
	for c := range MaxCols {
		pl.colReg[c] = -1
		pl.hasSinkReg[c] = false
	}
	nextReg := sinkEnd
	for j := range bestHoist {
		c := usedList[j]
		pl.colReg[c] = int8(nextReg)
		pl.hasSinkReg[c] = true
		nextReg++
	}
	spills := pl.tryAlloc(nextReg)
	return pl, spills
}

// EmitARM64NoNull compiles a verified Program into a specialized NOT-NULL
// ARM64 loop with zero null-mask checks, hoisted column pointers, constant
// folding, strength reduction, register-promoted sinks, branchless updates,
// and an optional 4x unrolled main loop. Verified by VerifyARM64Code.
func EmitARM64NoNull(vp *VerifiedProgram) ([]uint32, []byte, error) {
	if vp == nil {
		return nil, nil, ErrInvalidIR
	}
	p := &vp.Program
	if p.Sink == SinkProjectI64 || p.Sink == SinkProjectF64 || p.Sink == SinkFilterBitmask || p.Sink == SinkHashGroupSum {
		return nil, nil, ErrUnsupported
	}
	for i := range p.Nodes {
		if p.Nodes[i].Op == OpNullIf {
			return nil, nil, ErrUnsupported
		}
	}
	pl, spillCount := buildNoNullPlan(p)
	nodes := p.Nodes

	var a a64Asm

	// Emit prologue: check rowCount == 0 before anything else; init X1 = 0 at pc <= 4.
	a.ldrOff(a64Count, a64Args, offRowCount)
	earlyRet := a.pos()
	a.cbz(a64Count, 0)
	a.movZ(a64Row, 0, 0)

	// Load hoisted column base pointers.
	for c := range p.NumCols {
		if pl.colReg[c] >= 0 {
			a.ldrOff(uint32(pl.colReg[c]), a64Args, offCols+uint32(c)*8)
		}
	}
	// Load promoted sink registers.
	switch p.Sink {
	case SinkCount:
		a.ldrOff(pl.regOutCount, a64Args, offOutCount)
	case SinkSumI64:
		a.ldrOff(pl.regOutSum, a64Args, offOutSum)
		a.ldrOff(pl.regOutCount, a64Args, offOutCount)
	case SinkMinMaxSumCount:
		a.ldrOff(pl.regOutSum, a64Args, offOutSum)
		a.ldrOff(pl.regOutCount, a64Args, offOutCount)
		a.ldrOff(a64TmpA, a64Args, offHasMin)
		hasMinSet := a.pos()
		a.cbnz(a64TmpA, 0)
		a.loadImm64(pl.regOutMin, math.MaxInt64)
		a.loadImm64(pl.regOutMax, math.MinInt64)
		skipLoadMM := a.pos()
		a.b(0)
		a.patchCBNZ(hasMinSet, a64TmpA, a.pos())
		a.ldrOff(pl.regOutMin, a64Args, offOutMin)
		a.ldrOff(pl.regOutMax, a64Args, offOutMax)
		a.patch(skipLoadMM, 0x14000000|(uint32(a.pos()-skipLoadMM)&0x03FFFFFF))
	case SinkFilterIndices:
		a.ldrOff(pl.regOutCount, a64Args, offOutCount)
		a.ldrOff(pl.regOutIdx, a64Args, offOutIndices)
		a.ldrOff(pl.regRowBase, a64Args, offRowBase)
	case SinkGroupCodeSum, SinkGroupMinMaxSumCount:
		a.ldrOff(pl.regGSum, a64Args, offGroupSums)
		a.ldrOff(pl.regGCnt, a64Args, offGroupCounts)
		a.ldrOff(pl.regMaxGrp, a64Args, offMaxGroups)
		a.ldrOff(pl.regOutCount, a64Args, offOutCount)
	}

	// Helpers for reading/writing SSA values inside one row body (rowOff in 0..3).
	loadVal := func(nodeIdx int, dst uint32) uint32 {
		if pl.isConst[nodeIdx] {
			a.loadImm64(dst, pl.constVal[nodeIdx])
			return dst
		}
		l := pl.loc[nodeIdx]
		if l >= 0 {
			return pl.valBase + uint32(l)
		}
		slot := uint32(-(int(l) + 1))
		a.ldrOff(a64TmpC, a64Args, offSpill)
		a.ldrOff(dst, a64TmpC, slot*8)
		return dst
	}
	storeVal := func(nodeIdx int, src uint32) {
		l := pl.loc[nodeIdx]
		if l >= 0 {
			reg := pl.valBase + uint32(l)
			if reg != src {
				a.orr(reg, a64XZR, src)
			}
			return
		}
		slot := uint32(-(int(l) + 1))
		a.ldrOff(a64TmpC, a64Args, offSpill)
		a.strOff(src, a64TmpC, slot*8)
	}
	loadColRow := func(c uint32, rowOff uint32, dst uint32) {
		var base uint32
		if pl.colReg[c] >= 0 {
			base = uint32(pl.colReg[c])
		} else {
			a.ldrOff(a64TmpB, a64Args, offCols+c*8)
			base = a64TmpB
		}
		if rowOff == 0 {
			a.ldrIdx8(dst, base, a64Row)
		} else {
			a.addImm(a64TmpC, a64Row, rowOff)
			a.ldrIdx8(dst, base, a64TmpC)
		}
	}

	emitRowBody := func(rowOff uint32) {
		for i, n := range nodes {
			if !pl.live[i] || pl.isConst[i] {
				continue
			}
			dst := a64TmpA
			if pl.loc[i] >= 0 {
				dst = pl.valBase + uint32(pl.loc[i])
			}
			switch n.Op {
			case OpColRef:
				loadColRow(uint32(n.Col), rowOff, dst)
				if pl.loc[i] < 0 {
					storeVal(i, dst)
				}
			case OpNeg:
				ra := loadVal(int(n.A), a64TmpA)
				a.sub(dst, a64XZR, ra)
				if pl.loc[i] < 0 {
					storeVal(i, dst)
				}
			case OpAbs:
				ra := loadVal(int(n.A), a64TmpA)
				a.cmpImm(ra, 0)
				a.cneg(dst, ra, a64CondLT)
				if pl.loc[i] < 0 {
					storeVal(i, dst)
				}
			case OpAdd:
				if pl.isConst[n.B] {
					ra := loadVal(int(n.A), a64TmpA)
					a.addConst(dst, ra, pl.constVal[n.B], a64TmpB)
				} else if pl.isConst[n.A] {
					rb := loadVal(int(n.B), a64TmpB)
					a.addConst(dst, rb, pl.constVal[n.A], a64TmpA)
				} else {
					ra := loadVal(int(n.A), a64TmpA)
					rb := loadVal(int(n.B), a64TmpB)
					a.add(dst, ra, rb)
				}
				if pl.loc[i] < 0 {
					storeVal(i, dst)
				}
			case OpSub:
				if pl.isConst[n.B] {
					ra := loadVal(int(n.A), a64TmpA)
					a.subConst(dst, ra, pl.constVal[n.B], a64TmpB)
				} else {
					ra := loadVal(int(n.A), a64TmpA)
					rb := loadVal(int(n.B), a64TmpB)
					a.sub(dst, ra, rb)
				}
				if pl.loc[i] < 0 {
					storeVal(i, dst)
				}
			case OpMul:
				if pl.isConst[n.B] {
					ra := loadVal(int(n.A), a64TmpA)
					a.mulConst(dst, ra, pl.constVal[n.B], a64TmpB)
				} else if pl.isConst[n.A] {
					rb := loadVal(int(n.B), a64TmpB)
					a.mulConst(dst, rb, pl.constVal[n.A], a64TmpA)
				} else {
					ra := loadVal(int(n.A), a64TmpA)
					rb := loadVal(int(n.B), a64TmpB)
					a.mul(dst, ra, rb)
				}
				if pl.loc[i] < 0 {
					storeVal(i, dst)
				}
			case OpBitAnd, OpBitOr, OpBitXor, OpShl, OpShr:
				ra := loadVal(int(n.A), a64TmpA)
				rb := loadVal(int(n.B), a64TmpB)
				switch n.Op {
				case OpBitAnd:
					a.and(dst, ra, rb)
				case OpBitOr:
					a.orr(dst, ra, rb)
				case OpBitXor:
					a.eor(dst, ra, rb)
				case OpShl:
					a.lslv(dst, ra, rb)
				case OpShr:
					a.asrv(dst, ra, rb)
				}
				if pl.loc[i] < 0 {
					storeVal(i, dst)
				}
			case OpEq, OpNe, OpLt, OpLe, OpGt, OpGe:
				if pl.isConst[n.B] {
					ra := loadVal(int(n.A), a64TmpA)
					a.cmpConst(ra, pl.constVal[n.B], a64TmpB)
				} else {
					ra := loadVal(int(n.A), a64TmpA)
					rb := loadVal(int(n.B), a64TmpB)
					a.cmp(ra, rb)
				}
				a.cset(dst, a.a64CondForCmp(n.Op))
				if pl.loc[i] < 0 {
					storeVal(i, dst)
				}
			case OpBetween:
				// Strength-reduce x BETWEEN lo AND hi to unsigned (x-lo) <= (hi-lo)
				// when lo <= hi are constants and (hi-lo) fits in uint64 safely.
				if pl.isConst[n.B] && pl.isConst[n.C] {
					lo, hi := pl.constVal[n.B], pl.constVal[n.C]
					if lo <= hi {
						span := uint64(hi) - uint64(lo)
						if span <= 0xFFF {
							ra := loadVal(int(n.A), a64TmpA)
							a.subConst(a64TmpA, ra, lo, a64TmpB)
							a.cmpImm(a64TmpA, uint32(span))
							a.cset(dst, a64CondLS)
							if pl.loc[i] < 0 {
								storeVal(i, dst)
							}
							break
						}
					} else {
						a.movZ(dst, 0, 0)
						if pl.loc[i] < 0 {
							storeVal(i, dst)
						}
						break
					}
				}
				ra := loadVal(int(n.A), a64TmpA)
				rb := loadVal(int(n.B), a64TmpB)
				a.cmp(ra, rb)
				a.cset(dst, a64CondGE)
				if pl.loc[i] < 0 {
					storeVal(i, dst)
				}
				ra2 := loadVal(int(n.A), a64TmpA)
				rc := loadVal(int(n.C), a64TmpB)
				a.cmp(ra2, rc)
				a.cset(a64TmpA, a64CondLE)
				prevGE := dst
				if pl.loc[i] < 0 {
					prevGE = loadVal(i, a64TmpB)
				}
				a.and(dst, prevGE, a64TmpA)
				if pl.loc[i] < 0 {
					storeVal(i, dst)
				}
			case OpNot:
				ra := loadVal(int(n.A), a64TmpA)
				a.movZ(a64TmpB, 1, 0)
				a.eor(dst, ra, a64TmpB)
				if pl.loc[i] < 0 {
					storeVal(i, dst)
				}
			case OpAnd:
				ra := loadVal(int(n.A), a64TmpA)
				rb := loadVal(int(n.B), a64TmpB)
				a.and(dst, ra, rb)
				if pl.loc[i] < 0 {
					storeVal(i, dst)
				}
			case OpOr:
				ra := loadVal(int(n.A), a64TmpA)
				rb := loadVal(int(n.B), a64TmpB)
				a.orr(dst, ra, rb)
				if pl.loc[i] < 0 {
					storeVal(i, dst)
				}
			case OpSelect:
				rc := loadVal(int(n.A), a64TmpA)
				a.cmpImm(rc, 0)
				rb := loadVal(int(n.B), a64TmpA)
				rc2 := loadVal(int(n.C), a64TmpB)
				a.csel(dst, rb, rc2, a64CondNE)
				if pl.loc[i] < 0 {
					storeVal(i, dst)
				}
			case OpCoalesce:
				// In NOT-NULL mode COALESCE(A, B) is strictly A.
				ra := loadVal(int(n.A), a64TmpA)
				if dst != ra {
					a.orr(dst, a64XZR, ra)
				}
				if pl.loc[i] < 0 {
					storeVal(i, dst)
				}
			case OpIsNull:
				a.movZ(dst, 0, 0)
				if pl.loc[i] < 0 {
					storeVal(i, dst)
				}
			case OpIsNotNull:
				a.movZ(dst, 1, 0)
				if pl.loc[i] < 0 {
					storeVal(i, dst)
				}
			case OpMin2, OpMax2:
				ra := loadVal(int(n.A), a64TmpA)
				rb := loadVal(int(n.B), a64TmpB)
				a.cmp(ra, rb)
				if n.Op == OpMin2 {
					a.csel(dst, ra, rb, a64CondLE)
				} else {
					a.csel(dst, ra, rb, a64CondGE)
				}
				if pl.loc[i] < 0 {
					storeVal(i, dst)
				}
			case OpDivConst, OpModConst:
				ra := loadVal(int(n.A), a64TmpC)
				a.emitMagicDivMod(dst, ra, n.Imm, n.Op == OpModConst)
				if pl.loc[i] < 0 {
					storeVal(i, dst)
				}
			case OpInBitset64:
				ra := loadVal(int(n.A), a64TmpA)
				a.loadImm64(a64TmpB, n.Imm)
				a.sub(a64TmpA, ra, a64TmpB)
				a.loadImm64(a64TmpB, int64(n.Mask))
				a.lsrv(a64TmpB, a64TmpB, a64TmpA)
				a.movZ(a64TmpC, 1, 0)
				a.and(a64TmpB, a64TmpB, a64TmpC)
				a.cmpImm(a64TmpA, 64)
				a.csel(dst, a64TmpB, a64XZR, a64CondCC)
				if pl.loc[i] < 0 {
					storeVal(i, dst)
				}
			case OpBitsetLookup, OpBitsetSlot:
				ptrOff, bitsOff := uint32(offBitsetPtr), uint32(offBitsetBits)
				if n.Op == OpBitsetSlot {
					slot := int(n.Imm) & (MaxBitsets - 1)
					ptrOff = uint32(offBitsetSlotsPtr + slot*8)
					bitsOff = uint32(offBitsetSlotsBits + slot*8)
				}
				ra := loadVal(int(n.A), a64TmpA)
				if ra != a64TmpA {
					a.orr(a64TmpA, a64XZR, ra)
				}
				a.ldrOff(a64TmpB, a64Args, bitsOff)
				a.cmp(a64TmpA, a64TmpB)
				oob := a.pos()
				a.bCond(a64CondHS, 0)
				a.ldrOff(a64TmpB, a64Args, ptrOff)
				a.lsrImm(a64TmpC, a64TmpA, 6)
				a.ldrIdx8(a64TmpB, a64TmpB, a64TmpC)
				a.lsrv(a64TmpB, a64TmpB, a64TmpA)
				a.movZ(a64TmpC, 1, 0)
				a.and(dst, a64TmpB, a64TmpC)
				doneProbe := a.pos()
				a.b(0)
				a.patchBCond(oob, a64CondHS, a.pos())
				a.movZ(dst, 0, 0)
				a.patch(doneProbe, 0x14000000|(uint32(a.pos()-doneProbe)&0x03FFFFFF))
				if pl.loc[i] < 0 {
					storeVal(i, dst)
				}
			case OpPrefixEq, OpPrefixLt:
				ra := loadVal(int(n.A), a64TmpA)
				rb := loadVal(int(n.B), a64TmpB)
				a.cmp(ra, rb)
				cond := a64CondEQ
				if n.Op == OpPrefixLt {
					cond = a64CondCC
				}
				a.cset(dst, cond)
				if pl.loc[i] < 0 {
					storeVal(i, dst)
				}
			case OpHashMix64:
				ra := loadVal(int(n.A), a64TmpA)
				a.lsrImm(a64TmpB, ra, 30)
				a.eor(a64TmpA, ra, a64TmpB)
				a.loadImm64(a64TmpB, -4658895280553007687) // 0xbf58476d1ce4e5b9
				a.mul(a64TmpA, a64TmpA, a64TmpB)
				a.lsrImm(a64TmpB, a64TmpA, 27)
				a.eor(a64TmpA, a64TmpA, a64TmpB)
				a.loadImm64(a64TmpB, -7723592293110705685) // 0x94d049bb133111eb
				a.mul(a64TmpA, a64TmpA, a64TmpB)
				a.lsrImm(a64TmpB, a64TmpA, 31)
				a.eor(dst, a64TmpA, a64TmpB)
				if pl.loc[i] < 0 {
					storeVal(i, dst)
				}
			case OpIsDistinctFrom:
				ra := loadVal(int(n.A), a64TmpA)
				rb := loadVal(int(n.B), a64TmpB)
				a.cmp(ra, rb)
				a.cset(dst, a64CondNE)
				if pl.loc[i] < 0 {
					storeVal(i, dst)
				}
			}
		}

		// Branchless sink emission (GroupCodeSum keeps fast predicted skip branches).
		switch p.Sink {
		case SinkCount:
			if p.FilterNode >= 0 {
				rf := loadVal(p.FilterNode, a64TmpA)
				a.add(pl.regOutCount, pl.regOutCount, rf)
			} else {
				a.addImm(pl.regOutCount, pl.regOutCount, 1)
			}
		case SinkSumI64:
			rv := loadVal(p.ValueNode, a64TmpA)
			if p.FilterNode >= 0 {
				rf := loadVal(p.FilterNode, a64TmpB)
				a.cmpImm(rf, 0)
				a.csel(a64TmpA, rv, a64XZR, a64CondNE)
				a.add(pl.regOutSum, pl.regOutSum, a64TmpA)
				a.add(pl.regOutCount, pl.regOutCount, rf)
			} else {
				a.add(pl.regOutSum, pl.regOutSum, rv)
				a.addImm(pl.regOutCount, pl.regOutCount, 1)
			}
		case SinkMinMaxSumCount:
			rv := loadVal(p.ValueNode, a64TmpA)
			if p.FilterNode >= 0 {
				rf := loadVal(p.FilterNode, a64TmpB)
				// Skip sink on false predicate; keeps min/max off any serial CCMP/NZCV chain.
				skipMM := a.pos()
				a.cbz(rf, 0)
				a.add(pl.regOutSum, pl.regOutSum, rv)
				a.addImm(pl.regOutCount, pl.regOutCount, 1)
				a.cmp(rv, pl.regOutMin)
				a.csel(pl.regOutMin, rv, pl.regOutMin, a64CondLT)
				a.cmp(rv, pl.regOutMax)
				a.csel(pl.regOutMax, rv, pl.regOutMax, a64CondGT)
				a.patchCBZ(skipMM, rf, a.pos())
			} else {
				a.add(pl.regOutSum, pl.regOutSum, rv)
				a.addImm(pl.regOutCount, pl.regOutCount, 1)
				a.cmp(rv, pl.regOutMin)
				a.csel(pl.regOutMin, rv, pl.regOutMin, a64CondLT)
				a.cmp(rv, pl.regOutMax)
				a.csel(pl.regOutMax, rv, pl.regOutMax, a64CondGT)
			}
		case SinkFilterIndices:
			// Branchless write: outIndices[outCount] = uint32(rowBase + row + rowOff); outCount += pred.
			// Caller guarantees res.Count + RowCount <= len(OutIndices) when dispatching noNullPtr.
			a.add(a64TmpA, pl.regRowBase, a64Row)
			if rowOff != 0 {
				a.addImm(a64TmpA, a64TmpA, rowOff)
			}
			a.strWIdx4(a64TmpA, pl.regOutIdx, pl.regOutCount)
			if p.FilterNode >= 0 {
				rf := loadVal(p.FilterNode, a64TmpB)
				a.add(pl.regOutCount, pl.regOutCount, rf)
			} else {
				a.addImm(pl.regOutCount, pl.regOutCount, 1)
			}
		case SinkGroupCodeSum:
			skipF := -1
			var rf uint32
			if p.FilterNode >= 0 {
				rf = loadVal(p.FilterNode, a64TmpA)
				skipF = a.pos()
				a.cbz(rf, 0)
			}
			loadColRow(uint32(p.GroupCol), rowOff, a64TmpB)
			a.cmp(a64TmpB, pl.regMaxGrp)
			skipG := a.pos()
			a.bCond(a64CondHS, 0)
			rv := loadVal(p.ValueNode, a64TmpA)
			// GroupSums[g] += rv
			a.ldrIdx8(a64TmpC, pl.regGSum, a64TmpB)
			a.add(a64TmpC, a64TmpC, rv)
			a.strIdx8(a64TmpC, pl.regGSum, a64TmpB)
			// GroupCounts[g]++
			a.ldrIdx8(a64TmpC, pl.regGCnt, a64TmpB)
			a.addImm(a64TmpC, a64TmpC, 1)
			a.strIdx8(a64TmpC, pl.regGCnt, a64TmpB)
			a.addImm(pl.regOutCount, pl.regOutCount, 1)
			endG := a.pos()
			if skipF >= 0 {
				a.patchCBZ(skipF, rf, endG)
			}
			a.patchBCond(skipG, a64CondHS, endG)
		case SinkGroupMinMaxSumCount:
			skipF := -1
			var rf uint32
			if p.FilterNode >= 0 {
				rf = loadVal(p.FilterNode, a64TmpA)
				skipF = a.pos()
				a.cbz(rf, 0)
			}
			loadColRow(uint32(p.GroupCol), rowOff, a64TmpB)
			a.cmp(a64TmpB, pl.regMaxGrp)
			skipG := a.pos()
			a.bCond(a64CondHS, 0)
			rv := loadVal(p.ValueNode, a64TmpA)
			a.ldrIdx8(a64TmpC, pl.regGSum, a64TmpB)
			a.add(a64TmpC, a64TmpC, rv)
			a.strIdx8(a64TmpC, pl.regGSum, a64TmpB)
			a.ldrIdx8(a64TmpC, pl.regGCnt, a64TmpB)
			hasGI := a.pos()
			a.cbnz(a64TmpC, 0)
			a.ldrOff(a64TmpC, a64Args, offGroupMins)
			a.strIdx8(rv, a64TmpC, a64TmpB)
			a.ldrOff(a64TmpC, a64Args, offGroupMaxs)
			a.strIdx8(rv, a64TmpC, a64TmpB)
			doneGM := a.pos()
			a.b(0)
			a.patchCBNZ(hasGI, a64TmpC, a.pos())
			a.ldrOff(a64TmpC, a64Args, offGroupMins)
			a.ldrIdx8(a64TmpC, a64TmpC, a64TmpB)
			a.cmp(rv, a64TmpC)
			a.csel(a64TmpC, rv, a64TmpC, a64CondLT)
			a.ldrOff(a64TmpA, a64Args, offGroupMins)
			a.strIdx8(a64TmpC, a64TmpA, a64TmpB)
			rv = loadVal(p.ValueNode, a64TmpA)
			a.ldrOff(a64TmpC, a64Args, offGroupMaxs)
			a.ldrIdx8(a64TmpC, a64TmpC, a64TmpB)
			a.cmp(rv, a64TmpC)
			a.csel(a64TmpC, rv, a64TmpC, a64CondGT)
			a.ldrOff(a64TmpA, a64Args, offGroupMaxs)
			a.strIdx8(a64TmpC, a64TmpA, a64TmpB)
			a.patch(doneGM, 0x14000000|(uint32(a.pos()-doneGM)&0x03FFFFFF))
			a.ldrIdx8(a64TmpC, pl.regGCnt, a64TmpB)
			a.addImm(a64TmpC, a64TmpC, 1)
			a.strIdx8(a64TmpC, pl.regGCnt, a64TmpB)
			a.addImm(pl.regOutCount, pl.regOutCount, 1)
			endG := a.pos()
			if skipF >= 0 {
				a.patchCBZ(skipF, rf, endG)
			}
			a.patchBCond(skipG, a64CondHS, endG)
		}
	}

	// Emit 4x unrolled main loop when spill-free and compact.
	liveNodes := 0
	for _, lv := range pl.live {
		if lv {
			liveNodes++
		}
	}
	if spillCount == 0 && liveNodes <= 24 {
		a.cmpImm(a64Count, 4)
		skipUnroll := a.pos()
		a.bCond(a64CondLT, 0)
		unrollHead := a.pos()
		for k := range uint32(4) {
			emitRowBody(k)
		}
		// Verified 4-row advance tail: ADD X1, X1, #4; ADD X3, X1, #3; CMP X3, X2; B.LT
		a.addImm(a64Row, a64Row, 4)
		a.addImm(a64TmpA, a64Row, 3)
		a.cmp(a64TmpA, a64Count)
		a.bCond(a64CondLT, unrollHead-a.pos())
		a.patchBCond(skipUnroll, a64CondLT, a.pos())
	}

	// Scalar tail loop handles remaining 0..3 rows (or all rows if not unrolled).
	a.cmp(a64Row, a64Count)
	skipScalar := a.pos()
	a.bCond(a64CondGE, 0)
	scalarHead := a.pos()
	emitRowBody(0)
	a.addImm(a64Row, a64Row, 1)
	a.cmp(a64Row, a64Count)
	a.bCond(a64CondLT, scalarHead-a.pos())
	a.patchBCond(skipScalar, a64CondGE, a.pos())

	// Epilogue: flush promoted sink registers back to batchArgs once per morsel.
	switch p.Sink {
	case SinkCount, SinkFilterIndices:
		a.strOff(pl.regOutCount, a64Args, offOutCount)
	case SinkSumI64, SinkGroupCodeSum, SinkGroupMinMaxSumCount:
		if p.Sink == SinkSumI64 {
			a.strOff(pl.regOutSum, a64Args, offOutSum)
		}
		a.strOff(pl.regOutCount, a64Args, offOutCount)
	case SinkMinMaxSumCount:
		a.strOff(pl.regOutSum, a64Args, offOutSum)
		a.strOff(pl.regOutCount, a64Args, offOutCount)
		noRows := a.pos()
		a.cbz(pl.regOutCount, 0)
		a.strOff(pl.regOutMin, a64Args, offOutMin)
		a.strOff(pl.regOutMax, a64Args, offOutMax)
		a.movZ(a64TmpA, 1, 0)
		a.strOff(a64TmpA, a64Args, offHasMin)
		a.patchCBZ(noRows, pl.regOutCount, a.pos())
	}

	retPos := a.pos()
	a.patchCBZ(earlyRet, a64Count, retPos)
	a.emit(a64RET)

	if err := VerifyARM64Code(a.words); err != nil {
		return nil, nil, fmt.Errorf("%w (nonull, words=%d)", err, len(a.words))
	}
	raw := make([]byte, len(a.words)*4)
	for i, w := range a.words {
		binary.LittleEndian.PutUint32(raw[i*4:], w)
	}
	return a.words, raw, nil
}
