package exprjit

import (
	"fmt"
	"math"
)

func (a *a64Asm) subImm(rd, rn, imm12 uint32) {
	imm := a.checkImm12("subImm", imm12)
	a.emit(0xD1000000 | (imm << 10) | ((rn & 31) << 5) | (rd & 31))
}

func (a *a64Asm) addLSL(rd, rn, rm, shift uint32) {
	if shift > 63 {
		a.setErr(fmt.Errorf("%w: addLSL shift %d out of range", ErrVerifyRejected, shift))
		return
	}
	a.emit(0x8B000000 | ((rm & 31) << 16) | (shift << 10) | ((rn & 31) << 5) | (rd & 31))
}

func (a *a64Asm) lslImm(rd, rn, s uint32) {
	s &= 63
	immr := (64 - s) & 63
	imms := 63 - s
	a.emit(0xD3400000 | (immr << 16) | (imms << 10) | ((rn & 31) << 5) | (rd & 31))
}

func (a *a64Asm) ldpOff(rt1, rt2, rn uint32, byteOff int32) {
	if (byteOff&7) != 0 || byteOff < -512 || byteOff > 504 {
		a.setErr(fmt.Errorf("%w: ldpOff byte offset %d out of range", ErrVerifyRejected, byteOff))
		return
	}
	imm7 := uint32(byteOff>>3) & 0x7F
	a.emit(0xA9400000 | (imm7 << 15) | ((rt2 & 31) << 10) | ((rn & 31) << 5) | (rt1 & 31))
}

func (a *a64Asm) condForCmp(op Op) uint32 {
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

// EmitARM64NoNull compiles a verified Program into a specialized NOT-NULL
// ARM64 loop with zero null-mask checks, hoisted column pointers, constant
// folding, strength reduction, register-promoted sinks, branchless updates,
// and an optional 4x unrolled main loop. Verified by VerifyARM64Code.
func (vp *VerifiedProgram) EmitARM64NoNull() ([]uint32, []byte, error) {
	if vp == nil {
		return nil, nil, ErrInvalidIR
	}
	p := &vp.Program
	if p.Sink == SinkProjectF64 || p.Sink == SinkHashGroupSum {
		return nil, nil, ErrUnsupported
	}
	for i := range p.Nodes {
		if p.Nodes[i].Op == OpNullIf {
			return nil, nil, ErrUnsupported
		}
	}
	plan, spills := p.buildNoNullPlan()
	a := a64NoNull{pl: plan}
	earlyRet := a.prologue()
	a.loops(spills)
	a.epilogue(earlyRet)
	return a.finalize(VerifyARM64Code, "nonull")
}

// The same register plan covers the unrolled loop and scalar tail.
type a64NoNull struct {
	a64Asm
	pl noNullPlan
}

func (a *a64NoNull) prologue() int {
	p, pl := a.pl.p, &a.pl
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
	// Load hoisted bitset (ptr, bits) pairs for short-circuit probing.
	if pl.singlePtrReg >= 0 {
		a.ldrOff(uint32(pl.singlePtrReg), a64Args, offBitsetPtr)
		a.ldrOff(uint32(pl.singleBitsReg), a64Args, offBitsetBits)
	}
	for s := range MaxBitsets {
		if pl.slotPtrReg[s] >= 0 {
			a.ldrOff(uint32(pl.slotPtrReg[s]), a64Args, uint32(offBitsetSlotsPtr+s*8))
			a.ldrOff(uint32(pl.slotBitsReg[s]), a64Args, uint32(offBitsetSlotsBits+s*8))
		}
	}
	// Load hoisted SplitMix64 / magic-div constants once outside the loop.
	if pl.mixC1Reg >= 0 {
		a.loadImm64(uint32(pl.mixC1Reg), splitMix64C1)
		a.loadImm64(uint32(pl.mixC2Reg), splitMix64C2)
	}
	if pl.divMagicReg >= 0 {
		a.loadImm64(uint32(pl.divMagicReg), pl.divMagicVal)
	}
	// Load promoted sink registers.
	switch p.Sink {
	case SinkCount:
		a.ldrOff(pl.regOutCount, a64Args, offOutCount)
	case SinkProjectI64:
		a.ldrOff(pl.regOutCount, a64Args, offOutCount)
		a.ldrOff(pl.regOutIdx, a64Args, offOutI64Ptr)
	case SinkFilterBitmask:
		a.ldrOff(pl.regOutCount, a64Args, offOutCount)
		a.ldrOff(pl.regOutIdx, a64Args, offOutBitmaskPtr)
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
		a.patchB(skipLoadMM, a.pos())
	case SinkFilterIndices:
		a.ldrOff(pl.regOutCount, a64Args, offOutCount)
		a.ldrOff(pl.regOutIdx, a64Args, offOutIndices)
		a.ldrOff(pl.regRowBase, a64Args, offRowBase)
	case SinkGroupCodeSum, SinkGroupMinMaxSumCount:
		a.ldrOff(pl.regGSum, a64Args, offGroupSums)
		a.ldrOff(pl.regGCnt, a64Args, offGroupCounts)
		a.ldrOff(pl.regMaxGrp, a64Args, offMaxGroups)
		a.ldrOff(pl.regOutCount, a64Args, offOutCount)
		if pl.groupMinsReg >= 0 {
			a.ldrOff(uint32(pl.groupMinsReg), a64Args, offGroupMins)
			a.ldrOff(uint32(pl.groupMaxsReg), a64Args, offGroupMaxs)
		}
	}
	return earlyRet
}

func (a *a64NoNull) loops(spillCount int) {
	pl := &a.pl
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
		if pl.regBitAcc != 0 {
			a.movZ(pl.regBitAcc, 0, 0)
		}
		unrollHead := a.pos()
		for c := range pl.p.NumCols {
			if pl.rowPtrReg[c] >= 0 {
				a.addLSL(uint32(pl.rowPtrReg[c]), uint32(pl.colReg[c]), a64Row, 3)
			}
		}
		for k := range uint32(4) {
			a.emitRowBody(k, true)
		}
		// Verified 4-row advance tail: ADD X1, X1, #4; ADD X3, X1, #3; CMP X3, X2; B.LT
		a.addImm(a64Row, a64Row, 4)
		a.addImm(a64TmpA, a64Row, 3)
		a.cmp(a64TmpA, a64Count)
		a.bCond(a64CondLT, unrollHead-a.pos())
		if pl.regBitAcc != 0 {
			skipFinal := a.pos()
			a.cbz(pl.regBitAcc, 0)
			a.lsrImm(a64TmpB, a64Row, 6)
			a.ldrIdx8(a64TmpC, pl.regOutIdx, a64TmpB)
			a.orr(a64TmpC, a64TmpC, pl.regBitAcc)
			a.strIdx8(a64TmpC, pl.regOutIdx, a64TmpB)
			a.patchCBZ(skipFinal, pl.regBitAcc, a.pos())
		}
		a.patchBCond(skipUnroll, a64CondLT, a.pos())
	}

	// Scalar tail loop handles remaining 0..3 rows (or all rows if not unrolled).
	a.cmp(a64Row, a64Count)
	skipScalar := a.pos()
	a.bCond(a64CondGE, 0)
	scalarHead := a.pos()
	a.emitRowBody(0, false)
	a.addImm(a64Row, a64Row, 1)
	a.cmp(a64Row, a64Count)
	a.bCond(a64CondLT, scalarHead-a.pos())
	a.patchBCond(skipScalar, a64CondGE, a.pos())
}

func (a *a64NoNull) epilogue(earlyRet int) {
	p, pl := a.pl.p, &a.pl
	// Epilogue: flush promoted sink registers back to batchArgs once per morsel.
	switch p.Sink {
	case SinkCount, SinkFilterIndices, SinkFilterBitmask:
		a.strOff(pl.regOutCount, a64Args, offOutCount)
	case SinkProjectI64:
		a.add(pl.regOutCount, pl.regOutCount, a64Count)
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
}

func (a *a64NoNull) emitRowBody(rowOff uint32, inUnroll bool) {
	pl := &a.pl
	if pl.cp != nil {
		a.emitConjuncts(rowOff, inUnroll)
		return
	}
	for i := range a.pl.p.Nodes {
		if !pl.live[i] || pl.isConst[i] {
			continue
		}
		a.emitNode(i, rowOff, inUnroll)
	}
	a.emitSink(rowOff, inUnroll, pl.p.FilterNode)
}

// A row can branch around the sink on any failed conjunct. The operand
// denotes the condition code for B.cond or the source register for CBZ/CBNZ.
type a64SkipFixup struct {
	idx     int
	operand uint32
	kind    uint8
}

const (
	skipZero uint8 = iota
	skipNonzero
	skipCond
)

func (a *a64NoNull) emitConjuncts(rowOff uint32, inUnroll bool) {
	pl := &a.pl
	var local [16]a64SkipFixup
	fixups := local[:0]
	for k, ct := range pl.cp.conjuncts {
		for _, i := range pl.cp.sched[k] {
			if !pl.isConst[i] && !pl.fusedSkip[i] {
				a.emitNode(i, rowOff, inUnroll)
			}
		}
		n := pl.p.Nodes[ct.node]
		if ct.bitset {
			fixups = a.emitProbeGuard(fixups, n, ct.negate)
			continue
		}
		switch pl.fusedKind[k] {
		case 1:
			cond := a.compare(n)
			if !ct.negate {
				cond ^= 1
			}
			fixups = append(fixups, a64SkipFixup{a.pos(), cond, skipCond})
			a.bCond(cond, 0)
		case 2:
			fixups = a.emitBetweenGuard(fixups, n, ct.negate)
		case 3:
			ra := a.loadVal(int(n.A), a64TmpA)
			a.subConst(a64TmpA, ra, n.Imm, a64TmpB)
			a.cmpImm(a64TmpA, 64)
			oob := a.pos()
			a.bCond(a64CondHS, 0)
			a.loadImm64(a64TmpB, int64(n.Mask))
			a.lsrv(a64TmpB, a64TmpB, a64TmpA)
			a.ubfx1(a64TmpB, a64TmpB, 0)
			fixups = a.finishProbe(fixups, oob, ct.negate)
		default:
			rc := a.loadVal(ct.node, a64TmpA)
			if ct.negate {
				fixups = append(fixups, a64SkipFixup{a.pos(), rc, skipNonzero})
				a.cbnz(rc, 0)
			} else {
				fixups = append(fixups, a64SkipFixup{a.pos(), rc, skipZero})
				a.cbz(rc, 0)
			}

		}
	}
	// All conjuncts passed: emit ValueNode-only computation and sink unconditionally.
	for _, i := range pl.cp.sched[len(pl.cp.conjuncts)] {
		if !pl.isConst[i] {
			a.emitNode(i, rowOff, inUnroll)
		}
	}
	a.emitSink(rowOff, inUnroll, -1)
	skipTarget := a.pos()
	for _, fx := range fixups {
		switch fx.kind {
		case skipZero:
			a.patchCBZ(fx.idx, fx.operand, skipTarget)
		case skipNonzero:
			a.patchCBNZ(fx.idx, fx.operand, skipTarget)
		case skipCond:
			a.patchBCond(fx.idx, fx.operand, skipTarget)
		}
	}
}

func (a *a64NoNull) finishProbe(fixups []a64SkipFixup, oob int, negate bool) []a64SkipFixup {
	if negate {
		fixups = append(fixups, a64SkipFixup{a.pos(), a64TmpB, skipNonzero})
		a.cbnz(a64TmpB, 0)
		a.patchBCond(oob, a64CondHS, a.pos())
	} else {
		fixups = append(fixups, a64SkipFixup{oob, a64CondHS, skipCond})
		fixups = append(fixups, a64SkipFixup{a.pos(), a64TmpB, skipZero})
		a.cbz(a64TmpB, 0)
	}
	return fixups
}

func (a *a64NoNull) emitProbeGuard(fixups []a64SkipFixup, n Node, negate bool) []a64SkipFixup {
	pl := &a.pl
	ra := a.loadVal(int(n.A), a64TmpA)
	ptrReg, bitsReg := int8(-1), int8(-1)
	ptrOff, bitsOff := uint32(offBitsetPtr), uint32(offBitsetBits)
	if n.Op == OpBitsetLookup {
		ptrReg, bitsReg = pl.singlePtrReg, pl.singleBitsReg
	} else {
		slot := int(n.Imm) & (MaxBitsets - 1)
		ptrReg, bitsReg = pl.slotPtrReg[slot], pl.slotBitsReg[slot]
		ptrOff = uint32(offBitsetSlotsPtr + slot*8)
		bitsOff = uint32(offBitsetSlotsBits + slot*8)
	}
	var br uint32
	if bitsReg >= 0 {
		br = uint32(bitsReg)
	} else {
		a.ldrOff(a64TmpB, a64Args, bitsOff)
		br = a64TmpB
	}
	a.cmp(ra, br)
	oob := a.pos()
	a.bCond(a64CondHS, 0)
	var pr uint32
	if ptrReg >= 0 {
		pr = uint32(ptrReg)
	} else {
		a.ldrOff(a64TmpB, a64Args, ptrOff)
		pr = a64TmpB
	}
	a.lsrImm(a64TmpC, ra, 6)
	a.ldrIdx8(a64TmpB, pr, a64TmpC)
	a.lsrv(a64TmpB, a64TmpB, ra)
	a.ubfx1(a64TmpB, a64TmpB, 0)
	return a.finishProbe(fixups, oob, negate)
}

func (a *a64NoNull) emitBetweenGuard(fixups []a64SkipFixup, n Node, negate bool) []a64SkipFixup {
	pl := &a.pl
	if pl.isConst[n.B] && pl.isConst[n.C] {
		lo, hi := pl.constVal[n.B], pl.constVal[n.C]
		if lo == hi {
			ra := a.loadVal(int(n.A), a64TmpA)
			a.cmpConst(ra, lo, a64TmpB)
			cond := a64CondNE
			if negate {
				cond = a64CondEQ
			}
			fixups = append(fixups, a64SkipFixup{a.pos(), cond, skipCond})
			a.bCond(cond, 0)
			return fixups
		}
		if lo < hi {
			a.compareSpan(n, lo, hi)
			cond := a64CondHI // skip when > span
			if negate {
				cond = a64CondLS // skip when <= span
			}
			fixups = append(fixups, a64SkipFixup{a.pos(), cond, skipCond})
			a.bCond(cond, 0)
			return fixups
		}
		if !negate {
			// lo > hi is always false -> unconditional skip
			fixups = append(fixups, a64SkipFixup{a.pos(), a64XZR, skipZero})
			a.cbz(a64XZR, 0)
		}
		return fixups
	}
	ra := a.loadVal(int(n.A), a64TmpA)
	rb := a.loadVal(int(n.B), a64TmpB)
	if !negate {
		a.cmp(ra, rb)
		fixups = append(fixups, a64SkipFixup{a.pos(), a64CondLT, skipCond})
		a.bCond(a64CondLT, 0)
		ra2 := a.loadVal(int(n.A), a64TmpA)
		rc := a.loadVal(int(n.C), a64TmpB)
		a.cmp(ra2, rc)
		fixups = append(fixups, a64SkipFixup{a.pos(), a64CondGT, skipCond})
		a.bCond(a64CondGT, 0)
	} else {
		// Negated general BETWEEN: skip if (ra >= rb && ra <= rc).
		a.cmp(ra, rb)
		pass1 := a.pos()
		a.bCond(a64CondLT, 0)
		ra2 := a.loadVal(int(n.A), a64TmpA)
		rc := a.loadVal(int(n.C), a64TmpB)
		a.cmp(ra2, rc)
		fixups = append(fixups, a64SkipFixup{a.pos(), a64CondLE, skipCond})
		a.bCond(a64CondLE, 0)
		a.patchBCond(pass1, a64CondLT, a.pos())
	}
	return fixups
}

// A negative filter means every row reaching the sink already passed.

func (a *a64NoNull) emitSink(rowOff uint32, inUnroll bool, filter int) {
	p, pl := a.pl.p, &a.pl
	switch p.Sink {
	case SinkCount:
		if filter >= 0 {
			rf := a.loadVal(filter, a64TmpA)
			a.add(pl.regOutCount, pl.regOutCount, rf)
		} else {
			a.addImm(pl.regOutCount, pl.regOutCount, 1)
		}
	case SinkSumI64:
		rv := a.loadVal(p.ValueNode, a64TmpA)
		if filter >= 0 {
			rf := a.loadVal(filter, a64TmpB)
			a.cmpImm(rf, 0)
			a.csel(a64TmpA, rv, a64XZR, a64CondNE)
			a.add(pl.regOutSum, pl.regOutSum, a64TmpA)
			a.add(pl.regOutCount, pl.regOutCount, rf)
		} else {
			a.add(pl.regOutSum, pl.regOutSum, rv)
			a.addImm(pl.regOutCount, pl.regOutCount, 1)
		}
	case SinkMinMaxSumCount:
		rv := a.loadVal(p.ValueNode, a64TmpA)
		skipMM := -1
		var rf uint32
		if filter >= 0 {
			rf = a.loadVal(filter, a64TmpB)
			skipMM = a.pos()
			a.cbz(rf, 0)
		}
		a.add(pl.regOutSum, pl.regOutSum, rv)
		a.addImm(pl.regOutCount, pl.regOutCount, 1)
		a.cmp(rv, pl.regOutMin)
		a.csel(pl.regOutMin, rv, pl.regOutMin, a64CondLT)
		a.cmp(rv, pl.regOutMax)
		a.csel(pl.regOutMax, rv, pl.regOutMax, a64CondGT)
		if skipMM >= 0 {
			a.patchCBZ(skipMM, rf, a.pos())
		}
	case SinkProjectI64:
		rv := a.loadVal(p.ValueNode, a64TmpA)
		if rowOff == 0 {
			a.strIdx8(rv, pl.regOutIdx, a64Row)
		} else {
			a.addImm(a64TmpC, a64Row, rowOff)
			a.strIdx8(rv, pl.regOutIdx, a64TmpC)
		}
	case SinkFilterBitmask:
		a.emitBitmask(rowOff, inUnroll, filter)
	case SinkFilterIndices:
		// Branchless write: outIndices[outCount] = uint32(rowBase + row + rowOff); outCount += pred.
		// Caller guarantees res.Count + RowCount <= len(OutIndices) when dispatching noNullPtr.
		a.add(a64TmpA, pl.regRowBase, a64Row)
		if rowOff != 0 {
			a.addImm(a64TmpA, a64TmpA, rowOff)
		}
		a.strWIdx4(a64TmpA, pl.regOutIdx, pl.regOutCount)
		if filter >= 0 {
			rf := a.loadVal(filter, a64TmpB)
			a.add(pl.regOutCount, pl.regOutCount, rf)
		} else {
			a.addImm(pl.regOutCount, pl.regOutCount, 1)
		}
	case SinkGroupCodeSum, SinkGroupMinMaxSumCount:
		a.emitGroup(rowOff, inUnroll, filter)
	}
}

func (a *a64NoNull) emitBitmask(rowOff uint32, inUnroll bool, filter int) {
	pl := &a.pl
	var rf uint32
	if filter >= 0 {
		rf = a.loadVal(filter, a64TmpA)
		a.add(pl.regOutCount, pl.regOutCount, rf)
	} else {
		a.movZ(a64TmpA, 1, 0)
		rf = a64TmpA
		a.addImm(pl.regOutCount, pl.regOutCount, 1)
	}
	if inUnroll && pl.regBitAcc != 0 {
		// Batch 64 rows in regBitAcc and flush once per uint64 word to eliminate
		// back-to-back store-to-load forwarding stalls on the same cache line.
		if rowOff == 0 {
			a.lslv(a64TmpB, rf, a64Row)
		} else {
			a.addImm(a64TmpC, a64Row, rowOff)
			a.lslv(a64TmpB, rf, a64TmpC)
		}
		a.orr(pl.regBitAcc, pl.regBitAcc, a64TmpB)
		if rowOff == 3 {
			a.addImm(a64TmpA, a64Row, 4)
			a.lslImm(a64TmpB, a64TmpA, 58)
			skipFlush := a.pos()
			a.cbnz(a64TmpB, 0)
			a.lsrImm(a64TmpB, a64Row, 6)
			a.ldrIdx8(a64TmpC, pl.regOutIdx, a64TmpB)
			a.orr(a64TmpC, a64TmpC, pl.regBitAcc)
			a.strIdx8(a64TmpC, pl.regOutIdx, a64TmpB)
			a.movZ(pl.regBitAcc, 0, 0)
			a.patchCBNZ(skipFlush, a64TmpB, a.pos())
		}
	} else {
		a.lsrImm(a64TmpB, a64Row, 6)
		a.ldrIdx8(a64TmpC, pl.regOutIdx, a64TmpB)
		if rowOff == 0 {
			a.lslv(a64TmpB, rf, a64Row)
		} else {
			a.addImm(a64TmpB, a64Row, rowOff)
			a.lslv(a64TmpB, rf, a64TmpB)
		}
		a.orr(a64TmpC, a64TmpC, a64TmpB)
		a.lsrImm(a64TmpB, a64Row, 6)
		a.strIdx8(a64TmpC, pl.regOutIdx, a64TmpB)
	}
}

func (a *a64NoNull) emitGroup(rowOff uint32, inUnroll bool, filter int) {
	p, pl := a.pl.p, &a.pl
	skipF := -1
	var rf uint32
	if filter >= 0 {
		rf = a.loadVal(filter, a64TmpA)
		skipF = a.pos()
		a.cbz(rf, 0)
	}
	a.loadColRow(uint32(p.GroupCol), rowOff, a64TmpB, inUnroll)
	a.cmp(a64TmpB, pl.regMaxGrp)
	skipG := a.pos()
	a.bCond(a64CondHS, 0)
	rv := a.loadVal(p.ValueNode, a64TmpA)
	a.ldrIdx8(a64TmpC, pl.regGSum, a64TmpB)
	a.add(a64TmpC, a64TmpC, rv)
	a.strIdx8(a64TmpC, pl.regGSum, a64TmpB)
	a.ldrIdx8(a64TmpC, pl.regGCnt, a64TmpB)
	if p.Sink == SinkGroupMinMaxSumCount && pl.groupMinsReg >= 0 {
		gMins := uint32(pl.groupMinsReg)
		gMaxs := uint32(pl.groupMaxsReg)
		initMM := a.pos()
		a.cbz(a64TmpC, 0)
		a.addImm(a64TmpC, a64TmpC, 1)
		a.strIdx8(a64TmpC, pl.regGCnt, a64TmpB)
		a.ldrIdx8(a64TmpC, gMins, a64TmpB)
		a.cmp(rv, a64TmpC)
		skipMin := a.pos()
		a.bCond(a64CondGE, 0)
		a.strIdx8(rv, gMins, a64TmpB)
		a.patchBCond(skipMin, a64CondGE, a.pos())
		a.ldrIdx8(a64TmpC, gMaxs, a64TmpB)
		a.cmp(rv, a64TmpC)
		skipMax := a.pos()
		a.bCond(a64CondLE, 0)
		a.strIdx8(rv, gMaxs, a64TmpB)
		a.patchBCond(skipMax, a64CondLE, a.pos())
		doneGM := a.pos()
		a.b(0)
		a.patchCBZ(initMM, a64TmpC, a.pos())
		a.strIdx8(rv, gMins, a64TmpB)
		a.strIdx8(rv, gMaxs, a64TmpB)
		a.movZ(a64TmpC, 1, 0)
		a.strIdx8(a64TmpC, pl.regGCnt, a64TmpB)
		a.patchB(doneGM, a.pos())
	} else {
		if p.Sink == SinkGroupMinMaxSumCount {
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
			rv = a.loadVal(p.ValueNode, a64TmpA)
			a.ldrOff(a64TmpC, a64Args, offGroupMaxs)
			a.ldrIdx8(a64TmpC, a64TmpC, a64TmpB)
			a.cmp(rv, a64TmpC)
			a.csel(a64TmpC, rv, a64TmpC, a64CondGT)
			a.ldrOff(a64TmpA, a64Args, offGroupMaxs)
			a.strIdx8(a64TmpC, a64TmpA, a64TmpB)
			a.patchB(doneGM, a.pos())
			a.ldrIdx8(a64TmpC, pl.regGCnt, a64TmpB)
		}
		a.addImm(a64TmpC, a64TmpC, 1)
		a.strIdx8(a64TmpC, pl.regGCnt, a64TmpB)
	}
	a.addImm(pl.regOutCount, pl.regOutCount, 1)
	endG := a.pos()
	if skipF >= 0 {
		a.patchCBZ(skipF, rf, endG)
	}
	a.patchBCond(skipG, a64CondHS, endG)
}
