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

	emitNode := func(i int, rowOff uint32) {
		n := nodes[i]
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
			condOp := n.Op
			if pl.isConst[n.B] {
				ra := loadVal(int(n.A), a64TmpA)
				a.cmpConst(ra, pl.constVal[n.B], a64TmpB)
			} else if pl.isConst[n.A] {
				rb := loadVal(int(n.B), a64TmpA)
				a.cmpConst(rb, pl.constVal[n.A], a64TmpB)
				condOp = swapCmpOp(condOp)
			} else {
				ra := loadVal(int(n.A), a64TmpA)
				rb := loadVal(int(n.B), a64TmpB)
				a.cmp(ra, rb)
			}
			a.cset(dst, a.a64CondForCmp(condOp))
			if pl.loc[i] < 0 {
				storeVal(i, dst)
			}
		case OpBetween:
			// Strength-reduce x BETWEEN lo AND hi to unsigned (x-lo) <= (hi-lo)
			// for ANY constant lo <= hi (exact in two's complement even across 0).
			if pl.isConst[n.B] && pl.isConst[n.C] {
				lo, hi := pl.constVal[n.B], pl.constVal[n.C]
				if lo <= hi {
					span := uint64(hi) - uint64(lo)
					ra := loadVal(int(n.A), a64TmpA)
					a.subConst(a64TmpA, ra, lo, a64TmpB)
					if span <= 0xFFF {
						a.cmpImm(a64TmpA, uint32(span))
					} else {
						a.loadImm64(a64TmpB, int64(span))
						a.cmp(a64TmpA, a64TmpB)
					}
					a.cset(dst, a64CondLS)
					if pl.loc[i] < 0 {
						storeVal(i, dst)
					}
					break
				}
				a.movZ(dst, 0, 0)
				if pl.loc[i] < 0 {
					storeVal(i, dst)
				}
				break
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
			isMod := n.Op == OpModConst
			ra := loadVal(int(n.A), a64TmpC)
			if pl.divMagicReg >= 0 && n.Imm != 1 && n.Imm != -1 && n.Imm != math.MinInt64 {
				md := ComputeMagicDiv64(n.Imm)
				if md.Magic == pl.divMagicVal {
					src := ra
					if isMod {
						if ra != a64TmpC {
							a.orr(a64TmpC, a64XZR, ra)
						}
						src = a64TmpC
					}
					a.smulh(a64TmpA, src, uint32(pl.divMagicReg))
					if md.AddSub == 1 {
						a.add(a64TmpA, a64TmpA, src)
					}
					if md.Shift > 0 {
						a.asrImm(a64TmpA, a64TmpA, uint32(md.Shift))
					}
					a.lsrImm(a64TmpB, a64TmpA, 63)
					a.add(a64TmpA, a64TmpA, a64TmpB)
					if md.Negate {
						a.sub(a64TmpA, a64XZR, a64TmpA)
					}
					if isMod {
						a.loadImm64(a64TmpB, n.Imm)
						a.mul(a64TmpA, a64TmpA, a64TmpB)
						a.sub(dst, src, a64TmpA)
					} else if dst != a64TmpA {
						a.orr(dst, a64XZR, a64TmpA)
					}
					if pl.loc[i] < 0 {
						storeVal(i, dst)
					}
					break
				}
			}
			a.emitMagicDivMod(dst, ra, n.Imm, isMod)
			if pl.loc[i] < 0 {
				storeVal(i, dst)
			}
		case OpInBitset64:
			ra := loadVal(int(n.A), a64TmpA)
			a.subConst(a64TmpA, ra, n.Imm, a64TmpB)
			a.loadImm64(a64TmpB, int64(n.Mask))
			a.lsrv(a64TmpB, a64TmpB, a64TmpA)
			a.ubfx1(a64TmpB, a64TmpB, 0)
			a.cmpImm(a64TmpA, 64)
			a.csel(dst, a64TmpB, a64XZR, a64CondCC)
			if pl.loc[i] < 0 {
				storeVal(i, dst)
			}
		case OpBitsetLookup, OpBitsetSlot:
			ptrOff, bitsOff := uint32(offBitsetPtr), uint32(offBitsetBits)
			if n.Op == OpBitsetSlot {
				slot := int(n.Imm)
				if slot < 0 || slot >= MaxBitsets {
					a.setErr(ErrInvalidIR)
					return
				}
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
			a.ubfx1(dst, a64TmpB, 0)
			doneProbe := a.pos()
			a.b(0)
			a.patchBCond(oob, a64CondHS, a.pos())
			a.movZ(dst, 0, 0)
			a.patchB(doneProbe, a.pos())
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
			a.emitSplitMix64Regs(dst, ra, a64TmpB, a64TmpC, pl.mixC1Reg, pl.mixC2Reg)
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

	type a64SkipFixup struct {
		idx  int
		kind uint8 // 0=cbz, 1=cbnz, 2=b.cond
		reg  uint32
		cond uint32
	}
	emitRowBody := func(rowOff uint32, inUnroll bool) {
		if pl.cp != nil {
			var fixups []a64SkipFixup
			for k, ct := range pl.cp.conjuncts {
				for _, i := range pl.cp.sched[k] {
					if !pl.isConst[i] && !pl.fusedSkip[i] {
						emitNode(i, rowOff)
					}
				}
				if ct.bitset {
					n := nodes[ct.node]
					ra := loadVal(int(n.A), a64TmpA)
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
					if ct.negate {
						fixups = append(fixups, a64SkipFixup{idx: a.pos(), kind: 1, reg: a64TmpB})
						a.cbnz(a64TmpB, 0)
						a.patchBCond(oob, a64CondHS, a.pos())
					} else {
						fixups = append(fixups, a64SkipFixup{idx: oob, kind: 2, cond: a64CondHS})
						fixups = append(fixups, a64SkipFixup{idx: a.pos(), kind: 0, reg: a64TmpB})
						a.cbz(a64TmpB, 0)
					}
					continue
				}
				switch pl.fusedKind[k] {
				case 1: // Fused comparison: CMP + B.invCond (zero CSET, zero GPR!)
					n := nodes[ct.node]
					condOp := n.Op
					if pl.isConst[n.B] {
						ra := loadVal(int(n.A), a64TmpA)
						a.cmpConst(ra, pl.constVal[n.B], a64TmpB)
					} else if pl.isConst[n.A] {
						rb := loadVal(int(n.B), a64TmpA)
						a.cmpConst(rb, pl.constVal[n.A], a64TmpB)
						condOp = swapCmpOp(condOp)
					} else {
						ra := loadVal(int(n.A), a64TmpA)
						rb := loadVal(int(n.B), a64TmpB)
						a.cmp(ra, rb)
					}
					cond := a.a64CondForCmp(condOp)
					if !ct.negate {
						cond ^= 1 // skip when predicate is FALSE
					}
					fixups = append(fixups, a64SkipFixup{idx: a.pos(), kind: 2, cond: cond})
					a.bCond(cond, 0)
					continue
				case 2: // Fused OpBetween: unsigned (x-lo) > span -> B.HI (3 insns, zero CSET!)
					n := nodes[ct.node]
					if pl.isConst[n.B] && pl.isConst[n.C] {
						lo, hi := pl.constVal[n.B], pl.constVal[n.C]
						if lo <= hi {
							span := uint64(hi) - uint64(lo)
							ra := loadVal(int(n.A), a64TmpA)
							a.subConst(a64TmpA, ra, lo, a64TmpB)
							if span <= 0xFFF {
								a.cmpImm(a64TmpA, uint32(span))
							} else {
								a.loadImm64(a64TmpB, int64(span))
								a.cmp(a64TmpA, a64TmpB)
							}
							cond := a64CondHI // skip when > span
							if ct.negate {
								cond = a64CondLS // skip when <= span
							}
							fixups = append(fixups, a64SkipFixup{idx: a.pos(), kind: 2, cond: cond})
							a.bCond(cond, 0)
							continue
						}
						if !ct.negate {
							// lo > hi is always false -> unconditional skip
							fixups = append(fixups, a64SkipFixup{idx: a.pos(), kind: 0, reg: a64XZR})
							a.cbz(a64XZR, 0)
						}
						continue
					}
					ra := loadVal(int(n.A), a64TmpA)
					rb := loadVal(int(n.B), a64TmpB)
					if !ct.negate {
						a.cmp(ra, rb)
						fixups = append(fixups, a64SkipFixup{idx: a.pos(), kind: 2, cond: a64CondLT})
						a.bCond(a64CondLT, 0)
						ra2 := loadVal(int(n.A), a64TmpA)
						rc := loadVal(int(n.C), a64TmpB)
						a.cmp(ra2, rc)
						fixups = append(fixups, a64SkipFixup{idx: a.pos(), kind: 2, cond: a64CondGT})
						a.bCond(a64CondGT, 0)
					} else {
						// Negated general BETWEEN: skip if (ra >= rb && ra <= rc).
						a.cmp(ra, rb)
						pass1 := a.pos()
						a.bCond(a64CondLT, 0)
						ra2 := loadVal(int(n.A), a64TmpA)
						rc := loadVal(int(n.C), a64TmpB)
						a.cmp(ra2, rc)
						fixups = append(fixups, a64SkipFixup{idx: a.pos(), kind: 2, cond: a64CondLE})
						a.bCond(a64CondLE, 0)
						a.patchBCond(pass1, a64CondLT, a.pos())
					}
					continue
				case 3: // Fused OpInBitset64: shift+test+branch (zero CSEL, zero GPR!)
					n := nodes[ct.node]
					ra := loadVal(int(n.A), a64TmpA)
					a.subConst(a64TmpA, ra, n.Imm, a64TmpB)
					a.cmpImm(a64TmpA, 64)
					oob := a.pos()
					a.bCond(a64CondHS, 0)
					a.loadImm64(a64TmpB, int64(n.Mask))
					a.lsrv(a64TmpB, a64TmpB, a64TmpA)
					a.ubfx1(a64TmpB, a64TmpB, 0)
					if ct.negate {
						fixups = append(fixups, a64SkipFixup{idx: a.pos(), kind: 1, reg: a64TmpB})
						a.cbnz(a64TmpB, 0)
						a.patchBCond(oob, a64CondHS, a.pos())
					} else {
						fixups = append(fixups, a64SkipFixup{idx: oob, kind: 2, cond: a64CondHS})
						fixups = append(fixups, a64SkipFixup{idx: a.pos(), kind: 0, reg: a64TmpB})
						a.cbz(a64TmpB, 0)
					}
					continue
				}
				rc := loadVal(ct.node, a64TmpA)
				if ct.negate {
					fixups = append(fixups, a64SkipFixup{idx: a.pos(), kind: 1, reg: rc})
					a.cbnz(rc, 0)
				} else {
					fixups = append(fixups, a64SkipFixup{idx: a.pos(), kind: 0, reg: rc})
					a.cbz(rc, 0)
				}
			}
			// All conjuncts passed: emit ValueNode-only computation and sink unconditionally.
			for _, i := range pl.cp.sched[len(pl.cp.conjuncts)] {
				if !pl.isConst[i] {
					emitNode(i, rowOff)
				}
			}
			switch p.Sink {
			case SinkCount:
				a.addImm(pl.regOutCount, pl.regOutCount, 1)
			case SinkSumI64:
				rv := loadVal(p.ValueNode, a64TmpA)
				a.add(pl.regOutSum, pl.regOutSum, rv)
				a.addImm(pl.regOutCount, pl.regOutCount, 1)
			case SinkMinMaxSumCount:
				rv := loadVal(p.ValueNode, a64TmpA)
				a.add(pl.regOutSum, pl.regOutSum, rv)
				a.addImm(pl.regOutCount, pl.regOutCount, 1)
				a.cmp(rv, pl.regOutMin)
				a.csel(pl.regOutMin, rv, pl.regOutMin, a64CondLT)
				a.cmp(rv, pl.regOutMax)
				a.csel(pl.regOutMax, rv, pl.regOutMax, a64CondGT)
			case SinkFilterIndices:
				a.add(a64TmpA, pl.regRowBase, a64Row)
				if rowOff != 0 {
					a.addImm(a64TmpA, a64TmpA, rowOff)
				}
				a.strWIdx4(a64TmpA, pl.regOutIdx, pl.regOutCount)
				a.addImm(pl.regOutCount, pl.regOutCount, 1)
			case SinkGroupCodeSum:
				loadColRow(uint32(p.GroupCol), rowOff, a64TmpB)
				a.cmp(a64TmpB, pl.regMaxGrp)
				skipG := a.pos()
				a.bCond(a64CondHS, 0)
				rv := loadVal(p.ValueNode, a64TmpA)
				a.ldrIdx8(a64TmpC, pl.regGSum, a64TmpB)
				a.add(a64TmpC, a64TmpC, rv)
				a.strIdx8(a64TmpC, pl.regGSum, a64TmpB)
				a.ldrIdx8(a64TmpC, pl.regGCnt, a64TmpB)
				a.addImm(a64TmpC, a64TmpC, 1)
				a.strIdx8(a64TmpC, pl.regGCnt, a64TmpB)
				a.addImm(pl.regOutCount, pl.regOutCount, 1)
				a.patchBCond(skipG, a64CondHS, a.pos())
			case SinkGroupMinMaxSumCount:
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
				a.patchB(doneGM, a.pos())
				a.ldrIdx8(a64TmpC, pl.regGCnt, a64TmpB)
				a.addImm(a64TmpC, a64TmpC, 1)
				a.strIdx8(a64TmpC, pl.regGCnt, a64TmpB)
				a.addImm(pl.regOutCount, pl.regOutCount, 1)
				a.patchBCond(skipG, a64CondHS, a.pos())
			}
			skipTarget := a.pos()
			for _, fx := range fixups {
				switch fx.kind {
				case 0:
					a.patchCBZ(fx.idx, fx.reg, skipTarget)
				case 1:
					a.patchCBNZ(fx.idx, fx.reg, skipTarget)
				case 2:
					a.patchBCond(fx.idx, fx.cond, skipTarget)
				}
			}
			return
		}
		for i := range nodes {
			if !pl.live[i] || pl.isConst[i] {
				continue
			}
			emitNode(i, rowOff)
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
		case SinkProjectI64:
			rv := loadVal(p.ValueNode, a64TmpA)
			if rowOff == 0 {
				a.strIdx8(rv, pl.regOutIdx, a64Row)
			} else {
				a.addImm(a64TmpC, a64Row, rowOff)
				a.strIdx8(rv, pl.regOutIdx, a64TmpC)
			}
		case SinkFilterBitmask:
			var rf uint32
			if p.FilterNode >= 0 {
				rf = loadVal(p.FilterNode, a64TmpA)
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
			a.patchB(doneGM, a.pos())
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
		if pl.regBitAcc != 0 {
			a.movZ(pl.regBitAcc, 0, 0)
		}
		unrollHead := a.pos()
		for k := range uint32(4) {
			emitRowBody(k, true)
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
	emitRowBody(0, false)
	a.addImm(a64Row, a64Row, 1)
	a.cmp(a64Row, a64Count)
	a.bCond(a64CondLT, scalarHead-a.pos())
	a.patchBCond(skipScalar, a64CondGE, a.pos())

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

	return a.finalize(VerifyARM64Code, "nonull")
}
