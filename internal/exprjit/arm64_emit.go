package exprjit

import (
	"encoding/binary"
	"fmt"
	"math"
)

// ARM64 register discipline (only caller-saved X0..X15 may be written):
//
//	X0  = argsPtr (*batchArgs, immutable)
//	X1  = rowIdx (loop counter, strictly incremented by 1 per iteration)
//	X2  = rowCount (loop bound)
//	X3..X5 = scratch (ALU / base pointers / null bit temps)
//	X6  = nullLo (3VL null bitmask for SSA nodes 0..63)
//	X7  = nullHi (3VL null bitmask for SSA nodes 64..127)
//	X8..X15 = 8 live value registers (linear-scan; excess spill to args.Spill)
const (
	a64Args     uint32 = 0
	a64Row      uint32 = 1
	a64Count    uint32 = 2
	a64TmpA     uint32 = 3
	a64TmpB     uint32 = 4
	a64TmpC     uint32 = 5
	a64NullLo   uint32 = 6
	a64NullHi   uint32 = 7
	a64ValBase  uint32 = 8
	a64ValCount        = 8
	a64XZR      uint32 = 31

	a64CondEQ uint32 = 0
	a64CondNE uint32 = 1
	a64CondHS uint32 = 2 // unsigned >= (CS)
	a64CondCC uint32 = 3 // unsigned < (LO)
	a64CondMI uint32 = 4 // strictly < (N==1), FALSE on NaN
	a64CondHI uint32 = 8 // unsigned >
	a64CondLS uint32 = 9 // unsigned <=
	a64CondGE uint32 = 10
	a64CondLT uint32 = 11
	a64CondGT uint32 = 12
	a64CondLE uint32 = 13

	// NZCV values that force a follow-up condition FALSE when CCMP's guard fails.
	a64NZCVFalseLT uint32 = 4 // Z=1, N=0, C=0, V=0 -> LT/GT/NE all false
	a64NZCVFalseLS uint32 = 2 // C=1, Z=0, N=0, V=0 -> LS/LE false

	a64RET uint32 = 0xD65F03C0
)

type a64Asm struct {
	words []uint32
	err   error
}

func (a *a64Asm) pos() int      { return len(a.words) }
func (a *a64Asm) emit(w uint32) { a.words = append(a.words, w) }

func (a *a64Asm) setErr(err error) {
	if a.err == nil {
		a.err = err
	}
}

func (a *a64Asm) patch(idx int, w uint32) {
	if idx < 0 || idx >= len(a.words) {
		a.setErr(fmt.Errorf("%w: patch index %d out of range [0,%d)", ErrVerifyRejected, idx, len(a.words)))
		return
	}
	a.words[idx] = w
}

func (a *a64Asm) checkImm12(op string, imm uint32) uint32 {
	if imm > 0xFFF {
		a.setErr(fmt.Errorf("%w: %s imm12 %d out of range", ErrVerifyRejected, op, imm))
		return 0
	}
	return imm
}

func (a *a64Asm) checkScaledOff(op string, byteOff, shift uint32) uint32 {
	mask := (uint32(1) << shift) - 1
	if (byteOff&mask) != 0 || (byteOff>>shift) > 0xFFF {
		a.setErr(fmt.Errorf("%w: %s byte offset %d invalid for scale %d", ErrVerifyRejected, op, byteOff, 1<<shift))
		return 0
	}
	return byteOff >> shift
}

func (a *a64Asm) checkBranch26(op string, off int) uint32 {
	if off < -(1<<25) || off >= (1<<25) {
		a.setErr(fmt.Errorf("%w: %s branch offset %d out of int26 range", ErrVerifyRejected, op, off))
		return 0
	}
	return uint32(off) & 0x03FFFFFF
}

func (a *a64Asm) checkBranch19(op string, off int) uint32 {
	if off < -(1<<18) || off >= (1<<18) {
		a.setErr(fmt.Errorf("%w: %s branch offset %d out of int19 range", ErrVerifyRejected, op, off))
		return 0
	}
	return uint32(off) & 0x7FFFF
}

func (a *a64Asm) finalize(verify func([]uint32) error, label string) ([]uint32, []byte, error) {
	if a.err != nil {
		return nil, nil, fmt.Errorf("%w (%s)", a.err, label)
	}
	if err := verify(a.words); err != nil {
		return nil, nil, fmt.Errorf("%w (%s, words=%d)", err, label, len(a.words))
	}
	raw := make([]byte, len(a.words)*4)
	for i, w := range a.words {
		binary.LittleEndian.PutUint32(raw[i*4:], w)
	}
	return a.words, raw, nil
}

func (a *a64Asm) movZ(rd, imm16, hw uint32) {
	if hw > 3 {
		a.setErr(fmt.Errorf("%w: movZ hw %d out of range", ErrVerifyRejected, hw))
		return
	}
	a.emit(0xD2800000 | (hw << 21) | ((imm16 & 0xFFFF) << 5) | (rd & 31))
}
func (a *a64Asm) movK(rd, imm16, hw uint32) {
	if hw > 3 {
		a.setErr(fmt.Errorf("%w: movK hw %d out of range", ErrVerifyRejected, hw))
		return
	}
	a.emit(0xF2800000 | (hw << 21) | ((imm16 & 0xFFFF) << 5) | (rd & 31))
}
func (a *a64Asm) movN(rd, imm16, hw uint32) {
	if hw > 3 {
		a.setErr(fmt.Errorf("%w: movN hw %d out of range", ErrVerifyRejected, hw))
		return
	}
	a.emit(0x92800000 | (hw << 21) | ((imm16 & 0xFFFF) << 5) | (rd & 31))
}
func (a *a64Asm) loadImm64(rd uint32, v int64) {
	u := uint64(v)
	if u == 0 {
		a.movZ(rd, 0, 0)
		return
	}
	if ^u <= 0xFFFF {
		a.movN(rd, uint32(^u), 0)
		return
	}
	first := true
	for hw := uint32(0); hw < 4; hw++ {
		chunk := uint32((u >> (hw * 16)) & 0xFFFF)
		if chunk == 0 {
			continue
		}
		if first {
			a.movZ(rd, chunk, hw)
			first = false
		} else {
			a.movK(rd, chunk, hw)
		}
	}
}

func (a *a64Asm) addImm(rd, rn, imm12 uint32) {
	imm := a.checkImm12("addImm", imm12)
	a.emit(0x91000000 | (imm << 10) | ((rn & 31) << 5) | (rd & 31))
}
func (a *a64Asm) cmpImm(rn, imm12 uint32) {
	imm := a.checkImm12("cmpImm", imm12)
	a.emit(0xF1000000 | (imm << 10) | ((rn & 31) << 5) | a64XZR)
}
func (a *a64Asm) add(rd, rn, rm uint32) {
	a.emit(0x8B000000 | ((rm & 31) << 16) | ((rn & 31) << 5) | (rd & 31))
}
func (a *a64Asm) sub(rd, rn, rm uint32) {
	a.emit(0xCB000000 | ((rm & 31) << 16) | ((rn & 31) << 5) | (rd & 31))
}
func (a *a64Asm) cmp(rn, rm uint32) {
	a.emit(0xEB000000 | ((rm & 31) << 16) | ((rn & 31) << 5) | a64XZR)
}
func (a *a64Asm) smulh(rd, rn, rm uint32) {
	a.emit(0x9B407C00 | ((rm & 31) << 16) | ((rn & 31) << 5) | (rd & 31))
}
func (a *a64Asm) asrImm(rd, rn, s uint32) {
	s &= 63
	a.emit(0x9340FC00 | (s << 16) | ((rn & 31) << 5) | (rd & 31))
}
func (a *a64Asm) emitMagicDivMod(dst, ra uint32, d int64, isMod bool) {
	if d == 1 {
		if isMod {
			a.movZ(dst, 0, 0)
		} else if dst != ra {
			a.orr(dst, a64XZR, ra)
		}
		return
	}
	if d == -1 {
		if isMod {
			a.movZ(dst, 0, 0)
		} else {
			a.sub(dst, a64XZR, ra)
		}
		return
	}
	if d == math.MinInt64 {
		a.loadImm64(a64TmpB, math.MinInt64)
		a.cmp(ra, a64TmpB)
		if isMod {
			a.csel(dst, a64XZR, ra, a64CondEQ)
		} else {
			a.cset(dst, a64CondEQ)
		}
		return
	}
	md := ComputeMagicDiv64(d)
	src := ra
	if isMod {
		if ra != a64TmpC {
			a.orr(a64TmpC, a64XZR, ra)
		}
		src = a64TmpC
	}
	a.loadImm64(a64TmpB, md.Magic)
	a.smulh(a64TmpA, src, a64TmpB)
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
		a.loadImm64(a64TmpB, d)
		a.mul(a64TmpA, a64TmpA, a64TmpB)
		a.sub(dst, src, a64TmpA)
	} else if dst != a64TmpA {
		a.orr(dst, a64XZR, a64TmpA)
	}
}

func (a *a64Asm) emitSplitMix64Regs(dst, src, tmpA, tmpB uint32, c1Reg, c2Reg int8) {
	a.lsrImm(tmpA, src, 30)
	a.eor(dst, src, tmpA)
	if c1Reg >= 0 {
		a.mul(dst, dst, uint32(c1Reg))
	} else {
		a.loadImm64(tmpB, splitMix64C1)
		a.mul(dst, dst, tmpB)
	}
	a.lsrImm(tmpA, dst, 27)
	a.eor(dst, dst, tmpA)
	if c2Reg >= 0 {
		a.mul(dst, dst, uint32(c2Reg))
	} else {
		a.loadImm64(tmpB, splitMix64C2)
		a.mul(dst, dst, tmpB)
	}
	a.lsrImm(tmpA, dst, 31)
	a.eor(dst, dst, tmpA)
}

func (a *a64Asm) mul(rd, rn, rm uint32) {
	a.emit(0x9B007C00 | ((rm & 31) << 16) | ((rn & 31) << 5) | (rd & 31))
}
func (a *a64Asm) and(rd, rn, rm uint32) {
	a.emit(0x8A000000 | ((rm & 31) << 16) | ((rn & 31) << 5) | (rd & 31))
}
func (a *a64Asm) orr(rd, rn, rm uint32) {
	a.emit(0xAA000000 | ((rm & 31) << 16) | ((rn & 31) << 5) | (rd & 31))
}
func (a *a64Asm) eor(rd, rn, rm uint32) {
	a.emit(0xCA000000 | ((rm & 31) << 16) | ((rn & 31) << 5) | (rd & 31))
}
func (a *a64Asm) bic(rd, rn, rm uint32) {
	a.emit(0x8A200000 | ((rm & 31) << 16) | ((rn & 31) << 5) | (rd & 31))
}
func (a *a64Asm) lslv(rd, rn, rm uint32) {
	a.emit(0x9AC02000 | ((rm & 31) << 16) | ((rn & 31) << 5) | (rd & 31))
}
func (a *a64Asm) lsrv(rd, rn, rm uint32) {
	a.emit(0x9AC02400 | ((rm & 31) << 16) | ((rn & 31) << 5) | (rd & 31))
}
func (a *a64Asm) asrv(rd, rn, rm uint32) {
	a.emit(0x9AC02800 | ((rm & 31) << 16) | ((rn & 31) << 5) | (rd & 31))
}
func (a *a64Asm) lsrImm(rd, rn, s uint32) {
	a.emit(0xD3400000 | ((s & 63) << 16) | (63 << 10) | ((rn & 31) << 5) | (rd & 31))
}
func (a *a64Asm) ubfx1(rd, rn, lsb uint32) {
	a.emit(0xD3400000 | ((lsb & 63) << 16) | ((lsb & 63) << 10) | ((rn & 31) << 5) | (rd & 31))
}
func (a *a64Asm) bfi1(rd, rn, lsb uint32) {
	immr := (64 - (lsb & 63)) & 63
	a.emit(0xB3400000 | (immr << 16) | (0 << 10) | ((rn & 31) << 5) | (rd & 31))
}
func (a *a64Asm) csel(rd, rn, rm, cond uint32) {
	a.emit(0x9A800000 | ((rm & 31) << 16) | ((cond & 15) << 12) | ((rn & 31) << 5) | (rd & 31))
}
func (a *a64Asm) cset(rd, cond uint32) {
	a.emit(0x9A800400 | (a64XZR << 16) | (((cond ^ 1) & 15) << 12) | (a64XZR << 5) | (rd & 31))
}
func (a *a64Asm) cneg(rd, rn, cond uint32) {
	a.emit(0xDA800400 | ((rn & 31) << 16) | (((cond ^ 1) & 15) << 12) | ((rn & 31) << 5) | (rd & 31))
}
func (a *a64Asm) ldrOff(rt, rn, byteOff uint32) {
	imm := a.checkScaledOff("ldrOff", byteOff, 3)
	a.emit(0xF9400000 | (imm << 10) | ((rn & 31) << 5) | (rt & 31))
}
func (a *a64Asm) strOff(rt, rn, byteOff uint32) {
	imm := a.checkScaledOff("strOff", byteOff, 3)
	a.emit(0xF9000000 | (imm << 10) | ((rn & 31) << 5) | (rt & 31))
}
func (a *a64Asm) ldrIdx8(rt, rn, rm uint32) {
	a.emit(0xF8607800 | ((rm & 31) << 16) | ((rn & 31) << 5) | (rt & 31))
}
func (a *a64Asm) strIdx8(rt, rn, rm uint32) {
	a.emit(0xF8207800 | ((rm & 31) << 16) | ((rn & 31) << 5) | (rt & 31))
}
func (a *a64Asm) strWIdx4(rt, rn, rm uint32) {
	a.emit(0xB8207800 | ((rm & 31) << 16) | ((rn & 31) << 5) | (rt & 31))
}
func (a *a64Asm) b(off int) {
	a.emit(0x14000000 | a.checkBranch26("b", off))
}
func (a *a64Asm) bCond(cond uint32, off int) {
	a.emit(0x54000000 | (a.checkBranch19("bCond", off) << 5) | (cond & 15))
}
func (a *a64Asm) cbz(rt uint32, off int) {
	a.emit(0xB4000000 | (a.checkBranch19("cbz", off) << 5) | (rt & 31))
}
func (a *a64Asm) cbnz(rt uint32, off int) {
	a.emit(0xB5000000 | (a.checkBranch19("cbnz", off) << 5) | (rt & 31))
}

func (a *a64Asm) patchB(idx, target int) {
	a.patch(idx, 0x14000000|a.checkBranch26("patchB", target-idx))
}
func (a *a64Asm) patchBCond(idx int, cond uint32, target int) {
	a.patch(idx, 0x54000000|(a.checkBranch19("patchBCond", target-idx)<<5)|(cond&15))
}
func (a *a64Asm) patchCBZ(idx int, rt uint32, target int) {
	a.patch(idx, 0xB4000000|(a.checkBranch19("patchCBZ", target-idx)<<5)|(rt&31))
}
func (a *a64Asm) patchCBNZ(idx int, rt uint32, target int) {
	a.patch(idx, 0xB5000000|(a.checkBranch19("patchCBNZ", target-idx)<<5)|(rt&31))
}

func (a *a64Asm) getNull(dst uint32, nodeIdx int) {
	if nodeIdx < 64 {
		a.ubfx1(dst, a64NullLo, uint32(nodeIdx))
	} else {
		a.ubfx1(dst, a64NullHi, uint32(nodeIdx-64))
	}
}
func (a *a64Asm) setNull(nodeIdx int, src uint32) {
	if nodeIdx < 64 {
		a.bfi1(a64NullLo, src, uint32(nodeIdx))
	} else {
		a.bfi1(a64NullHi, src, uint32(nodeIdx-64))
	}
}

// EmitARM64 compiles a statically verified Program into ARM64 machine code
// words and verifies the emitted stream with VerifyARM64Code before returning.
func EmitARM64(vp *VerifiedProgram) ([]uint32, []byte, error) {
	if vp == nil {
		return nil, nil, ErrInvalidIR
	}
	p := &vp.Program
	nodes := p.Nodes

	// Assign register slots X8..X15 to nodes via simple linear scan; excess spill.
	loc := make([]int8, len(nodes)) // >= 0: X(valBase+loc); < 0: spill slot = -(loc+1)
	lastUse := make([]int, len(nodes))
	for i := range lastUse {
		lastUse[i] = i
	}
	for i, n := range nodes {
		if n.A >= 0 && lastUse[n.A] < i {
			lastUse[n.A] = i
		}
		if n.B >= 0 && lastUse[n.B] < i {
			lastUse[n.B] = i
		}
		if n.C >= 0 && lastUse[n.C] < i {
			lastUse[n.C] = i
		}
	}
	if p.FilterNode >= 0 {
		lastUse[p.FilterNode] = len(nodes)
	}
	if p.ValueNode >= 0 {
		lastUse[p.ValueNode] = len(nodes)
	}
	var freeMask uint8 = 0xFF
	regOwner := [a64ValCount]int{-1, -1, -1, -1, -1, -1, -1, -1}
	spillSlot := 0

	var a a64Asm
	loadVal := func(nodeIdx int, dst uint32) uint32 {
		l := loc[nodeIdx]
		if l >= 0 {
			return a64ValBase + uint32(l)
		}
		slot := uint32(-(int(l) + 1))
		a.ldrOff(a64TmpC, a64Args, offSpill)
		a.ldrOff(dst, a64TmpC, slot*8)
		return dst
	}
	storeVal := func(nodeIdx int, src uint32) {
		l := loc[nodeIdx]
		if l >= 0 {
			reg := a64ValBase + uint32(l)
			if reg != src {
				a.orr(reg, a64XZR, src)
			}
			return
		}
		slot := uint32(-(int(l) + 1))
		a.ldrOff(a64TmpC, a64Args, offSpill)
		a.strOff(src, a64TmpC, slot*8)
	}

	// Prologue: load rowCount; if rowCount == 0 return immediately.
	a.ldrOff(a64Count, a64Args, offRowCount)
	earlyRet := a.pos()
	a.cbz(a64Count, 0)
	a.movZ(a64Row, 0, 0)

	loopHead := a.pos()
	a.movZ(a64NullLo, 0, 0)
	a.movZ(a64NullHi, 0, 0)

	for i, n := range nodes {
		// Free regs whose last use was strictly before i (and allocate for i).
		for r := range a64ValCount {
			if owner := regOwner[r]; owner >= 0 && lastUse[owner] < i {
				regOwner[r] = -1
				freeMask |= 1 << r
			}
		}
		loc[i] = -1
		for r := range a64ValCount {
			if freeMask&(1<<r) != 0 {
				freeMask &^= 1 << r
				regOwner[r] = i
				loc[i] = int8(r)
				break
			}
		}
		if loc[i] < 0 {
			spillSlot++
			loc[i] = -int8(spillSlot)
		}

		dst := a64TmpA
		if loc[i] >= 0 {
			dst = a64ValBase + uint32(loc[i])
		}

		switch n.Op {
		case OpColRef:
			c := uint32(n.Col)
			a.ldrOff(a64TmpB, a64Args, offCols+c*8)
			a.ldrIdx8(dst, a64TmpB, a64Row)
			if loc[i] < 0 {
				storeVal(i, dst)
			}
			// Test optional column null bitmap word (bit c of ColHasNull == 1).
			a.ldrOff(a64TmpB, a64Args, offColNulls+c*8)
			skipNull := a.pos()
			a.cbz(a64TmpB, 0)
			a.lsrImm(a64TmpC, a64Row, 6)
			a.ldrIdx8(a64TmpB, a64TmpB, a64TmpC)
			a.lsrv(a64TmpB, a64TmpB, a64Row)
			a.movZ(a64TmpC, 1, 0)
			a.and(a64TmpB, a64TmpB, a64TmpC)
			a.setNull(i, a64TmpB)
			a.patchCBZ(skipNull, a64TmpB, a.pos())

		case OpConstI64:
			a.loadImm64(dst, n.Imm)
			if loc[i] < 0 {
				storeVal(i, dst)
			}

		case OpNeg:
			ra := loadVal(int(n.A), a64TmpA)
			a.sub(dst, a64XZR, ra)
			if loc[i] < 0 {
				storeVal(i, dst)
			}
			a.getNull(a64TmpA, int(n.A))
			a.setNull(i, a64TmpA)

		case OpAbs:
			ra := loadVal(int(n.A), a64TmpA)
			a.cmpImm(ra, 0)
			a.cneg(dst, ra, a64CondLT)
			if loc[i] < 0 {
				storeVal(i, dst)
			}
			a.getNull(a64TmpA, int(n.A))
			a.setNull(i, a64TmpA)

		case OpAdd, OpSub, OpMul, OpBitAnd, OpBitOr, OpBitXor, OpShl, OpShr:
			ra := loadVal(int(n.A), a64TmpA)
			rb := loadVal(int(n.B), a64TmpB)
			switch n.Op {
			case OpAdd:
				a.add(dst, ra, rb)
			case OpSub:
				a.sub(dst, ra, rb)
			case OpMul:
				a.mul(dst, ra, rb)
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
			if loc[i] < 0 {
				storeVal(i, dst)
			}
			a.getNull(a64TmpA, int(n.A))
			a.getNull(a64TmpB, int(n.B))
			a.orr(a64TmpA, a64TmpA, a64TmpB)
			a.setNull(i, a64TmpA)

		case OpEq, OpNe, OpLt, OpLe, OpGt, OpGe:
			ra := loadVal(int(n.A), a64TmpA)
			rb := loadVal(int(n.B), a64TmpB)
			a.cmp(ra, rb)
			a.cset(dst, a.a64CondForCmp(n.Op))
			if loc[i] < 0 {
				storeVal(i, dst)
			}
			a.getNull(a64TmpA, int(n.A))
			a.getNull(a64TmpB, int(n.B))
			a.orr(a64TmpA, a64TmpA, a64TmpB)
			a.setNull(i, a64TmpA)

		case OpBetween:
			ra := loadVal(int(n.A), a64TmpA)
			rb := loadVal(int(n.B), a64TmpB)
			a.cmp(ra, rb)
			a.cset(dst, a64CondGE)
			if loc[i] < 0 {
				storeVal(i, dst) // preserve GE bit across reload if spilled
			}
			ra2 := loadVal(int(n.A), a64TmpA)
			rc := loadVal(int(n.C), a64TmpB)
			a.cmp(ra2, rc)
			a.cset(a64TmpA, a64CondLE)
			prevGE := dst
			if loc[i] < 0 {
				prevGE = loadVal(i, a64TmpB)
			}
			a.and(dst, prevGE, a64TmpA)
			if loc[i] < 0 {
				storeVal(i, dst)
			}
			a.getNull(a64TmpA, int(n.A))
			a.getNull(a64TmpB, int(n.B))
			a.orr(a64TmpA, a64TmpA, a64TmpB)
			a.getNull(a64TmpB, int(n.C))
			a.orr(a64TmpA, a64TmpA, a64TmpB)
			a.setNull(i, a64TmpA)

		case OpNot:
			ra := loadVal(int(n.A), a64TmpA)
			a.movZ(a64TmpB, 1, 0)
			a.eor(dst, ra, a64TmpB)
			if loc[i] < 0 {
				storeVal(i, dst)
			}
			a.getNull(a64TmpA, int(n.A))
			a.setNull(i, a64TmpA)

		case OpAnd:
			ra := loadVal(int(n.A), a64TmpA)
			rb := loadVal(int(n.B), a64TmpB)
			a.and(dst, ra, rb)
			if loc[i] < 0 {
				storeVal(i, dst)
			}
			// 3VL: outVal = (a & b) & !(aN|bN); outNull = (aN|bN) & !(aF|bF)
			a.getNull(a64TmpA, int(n.A))
			a.getNull(a64TmpB, int(n.B))
			a.orr(a64TmpC, a64TmpA, a64TmpB) // anyNull
			if loc[i] < 0 {
				// Save anyNull in nullLo/nullHi? Just recompute into tmpA after bic via tmpB.
				a.orr(a64TmpB, a64XZR, a64TmpC)
				cur := loadVal(i, a64TmpA)
				a.bic(cur, cur, a64TmpB)
				storeVal(i, cur)
				a.getNull(a64TmpA, int(n.A))
				a.getNull(a64TmpB, int(n.B))
			} else {
				a.bic(dst, dst, a64TmpC)
			}
			// Compute aF into tmpA: (aV | aN) == 0
			ra2 := loadVal(int(n.A), a64TmpC)
			a.orr(a64TmpA, a64TmpA, ra2)
			a.cmpImm(a64TmpA, 0)
			a.cset(a64TmpA, a64CondEQ)
			// Compute bF into tmpB: (bV | bN) == 0
			rb2 := loadVal(int(n.B), a64TmpC)
			a.orr(a64TmpB, a64TmpB, rb2)
			a.cmpImm(a64TmpB, 0)
			a.cset(a64TmpB, a64CondEQ)
			a.orr(a64TmpA, a64TmpA, a64TmpB) // anyFalse
			a.getNull(a64TmpB, int(n.A))
			a.getNull(a64TmpC, int(n.B))
			a.orr(a64TmpB, a64TmpB, a64TmpC) // anyNull
			a.bic(a64TmpA, a64TmpB, a64TmpA)
			a.setNull(i, a64TmpA)

		case OpOr:
			// aT = (!aN)&aV, bT = (!bN)&bV
			// outVal = aT | bT
			// outNull = (aN|bN) & !outVal
			ra := loadVal(int(n.A), a64TmpA)
			a.getNull(a64TmpB, int(n.A))
			a.bic(a64TmpA, ra, a64TmpB) // aT
			rb := loadVal(int(n.B), a64TmpB)
			a.getNull(a64TmpC, int(n.B))
			a.bic(a64TmpB, rb, a64TmpC) // bT
			a.orr(dst, a64TmpA, a64TmpB)
			if loc[i] < 0 {
				storeVal(i, dst)
			}
			a.getNull(a64TmpA, int(n.A))
			a.getNull(a64TmpB, int(n.B))
			a.orr(a64TmpA, a64TmpA, a64TmpB) // anyNull
			a.bic(a64TmpA, a64TmpA, loadVal(i, a64TmpC))
			a.setNull(i, a64TmpA)

		case OpSelect:
			// condTrue = (!condNull) & condVal
			rc := loadVal(int(n.A), a64TmpA)
			a.getNull(a64TmpB, int(n.A))
			a.bic(a64TmpA, rc, a64TmpB)
			a.cmpImm(a64TmpA, 0)
			rb := loadVal(int(n.B), a64TmpA)
			rc2 := loadVal(int(n.C), a64TmpB)
			a.csel(dst, rb, rc2, a64CondNE)
			if loc[i] < 0 {
				storeVal(i, dst)
			}
			// Re-evaluate condTrue for null bit (avoid clobbering flags from storeVal).
			a.getNull(a64TmpA, int(n.B))
			a.getNull(a64TmpB, int(n.C))
			a.csel(a64TmpA, a64TmpA, a64TmpB, a64CondNE)
			a.setNull(i, a64TmpA)

		case OpCoalesce:
			a.getNull(a64TmpC, int(n.A))
			a.cmpImm(a64TmpC, 0)
			ra := loadVal(int(n.A), a64TmpA)
			rb := loadVal(int(n.B), a64TmpB)
			a.csel(dst, ra, rb, a64CondEQ)
			if loc[i] < 0 {
				storeVal(i, dst)
			}
			a.getNull(a64TmpA, int(n.A))
			a.getNull(a64TmpB, int(n.B))
			a.csel(a64TmpA, a64TmpA, a64TmpB, a64CondEQ)
			a.setNull(i, a64TmpA)

		case OpIsNull:
			a.getNull(dst, int(n.A))
			if loc[i] < 0 {
				storeVal(i, dst)
			}

		case OpIsNotNull:
			a.getNull(dst, int(n.A))
			a.movZ(a64TmpB, 1, 0)
			a.eor(dst, dst, a64TmpB)
			if loc[i] < 0 {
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
			if loc[i] < 0 {
				storeVal(i, dst)
			}
			a.getNull(a64TmpA, int(n.A))
			a.getNull(a64TmpB, int(n.B))
			a.orr(a64TmpA, a64TmpA, a64TmpB)
			a.setNull(i, a64TmpA)

		case OpDivConst, OpModConst:
			ra := loadVal(int(n.A), a64TmpC)
			a.emitMagicDivMod(dst, ra, n.Imm, n.Op == OpModConst)
			if loc[i] < 0 {
				storeVal(i, dst)
			}
			a.getNull(a64TmpA, int(n.A))
			a.setNull(i, a64TmpA)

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
			if loc[i] < 0 {
				storeVal(i, dst)
			}
			a.getNull(a64TmpA, int(n.A))
			a.setNull(i, a64TmpA)

		case OpBitsetLookup, OpBitsetSlot:
			ptrOff, bitsOff := uint32(offBitsetPtr), uint32(offBitsetBits)
			if n.Op == OpBitsetSlot {
				slot := int(n.Imm)
				if slot < 0 || slot >= MaxBitsets {
					return nil, nil, ErrInvalidIR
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
			a.movZ(a64TmpC, 1, 0)
			a.and(dst, a64TmpB, a64TmpC)
			doneProbe := a.pos()
			a.b(0)
			a.patchBCond(oob, a64CondHS, a.pos())
			a.movZ(dst, 0, 0)
			a.patchB(doneProbe, a.pos())
			if loc[i] < 0 {
				storeVal(i, dst)
			}
			a.getNull(a64TmpA, int(n.A))
			a.setNull(i, a64TmpA)

		case OpPrefixEq, OpPrefixLt:
			ra := loadVal(int(n.A), a64TmpA)
			rb := loadVal(int(n.B), a64TmpB)
			a.cmp(ra, rb)
			cond := a64CondEQ
			if n.Op == OpPrefixLt {
				cond = a64CondCC // unsigned <
			}
			a.cset(dst, cond)
			if loc[i] < 0 {
				storeVal(i, dst)
			}
			a.getNull(a64TmpA, int(n.A))
			a.getNull(a64TmpB, int(n.B))
			a.orr(a64TmpA, a64TmpA, a64TmpB)
			a.setNull(i, a64TmpA)

		case OpHashMix64:
			ra := loadVal(int(n.A), a64TmpA)
			a.emitSplitMix64Regs(dst, ra, a64TmpB, a64TmpC, -1, -1)
			if loc[i] < 0 {
				storeVal(i, dst)
			}
			a.getNull(a64TmpA, int(n.A))
			a.setNull(i, a64TmpA)
		case OpNullIf:
			a.getNull(a64TmpA, int(n.A))
			a.getNull(a64TmpB, int(n.B))
			a.orr(a64TmpC, a64TmpA, a64TmpB)
			ra := loadVal(int(n.A), a64TmpA)
			rb := loadVal(int(n.B), a64TmpB)
			a.cmp(ra, rb)
			a.cset(a64TmpB, a64CondEQ)
			a.bic(a64TmpB, a64TmpB, a64TmpC)
			a.cmp(a64TmpB, a64XZR)
			a.csel(dst, a64XZR, ra, a64CondNE)
			if loc[i] < 0 {
				storeVal(i, dst)
			}
			a.getNull(a64TmpA, int(n.A))
			a.orr(a64TmpA, a64TmpA, a64TmpB)
			a.setNull(i, a64TmpA)
		case OpIsDistinctFrom:
			a.getNull(a64TmpA, int(n.A))
			a.getNull(a64TmpB, int(n.B))
			a.cmp(a64TmpA, a64TmpB)
			diffN := a.pos()
			a.bCond(a64CondNE, 0)
			bothN := a.pos()
			a.cbnz(a64TmpA, 0)
			ra := loadVal(int(n.A), a64TmpA)
			rb := loadVal(int(n.B), a64TmpB)
			a.cmp(ra, rb)
			a.cset(dst, a64CondNE)
			doneDF1 := a.pos()
			a.b(0)
			a.patchCBNZ(bothN, a64TmpA, a.pos())
			a.movZ(dst, 0, 0)
			doneDF2 := a.pos()
			a.b(0)
			a.patchBCond(diffN, a64CondNE, a.pos())
			a.movZ(dst, 1, 0)
			doneDF := a.pos()
			a.patchB(doneDF1, doneDF)
			a.patchB(doneDF2, doneDF)
			if loc[i] < 0 {
				storeVal(i, dst)
			}
			a.movZ(a64TmpA, 0, 0)
			a.setNull(i, a64TmpA)
		}
	}

	// Filter check: skip sink if filter is NULL or 0 (skipped for projection sinks).
	var skipSinkA, skipSinkB int = -1, -1
	skipValNull := -1
	skipGrpNull := -1
	skipGrpRange := -1
	if p.Sink == SinkProjectI64 {
		rv := loadVal(p.ValueNode, a64TmpA)
		a.ldrOff(a64TmpB, a64Args, offOutI64Ptr)
		a.strIdx8(rv, a64TmpB, a64Row)
		a.getNull(a64TmpA, p.ValueNode)
		isNull := a.pos()
		a.cbnz(a64TmpA, 0)
		a.ldrOff(a64TmpA, a64Args, offOutCount)
		a.addImm(a64TmpA, a64TmpA, 1)
		a.strOff(a64TmpA, a64Args, offOutCount)
		doneProj := a.pos()
		a.b(0)
		a.patchCBNZ(isNull, a64TmpA, a.pos())
		a.ldrOff(a64TmpA, a64Args, offOutNullsPtr)
		noNulls := a.pos()
		a.cbz(a64TmpA, 0)
		a.lsrImm(a64TmpB, a64Row, 6)
		a.ldrIdx8(a64TmpC, a64TmpA, a64TmpB)
		a.movZ(a64TmpB, 1, 0)
		a.lslv(a64TmpB, a64TmpB, a64Row)
		a.orr(a64TmpC, a64TmpC, a64TmpB)
		a.lsrImm(a64TmpB, a64Row, 6)
		a.strIdx8(a64TmpC, a64TmpA, a64TmpB)
		a.patchCBZ(noNulls, a64TmpA, a.pos())
		a.patchB(doneProj, a.pos())
	} else {
		if p.FilterNode >= 0 {
			a.getNull(a64TmpA, p.FilterNode)
			skipSinkA = a.pos()
			a.cbnz(a64TmpA, 0)
			rf := loadVal(p.FilterNode, a64TmpA)
			skipSinkB = a.pos()
			a.cbz(rf, 0)
		}
		switch p.Sink {
		case SinkCount:
			a.ldrOff(a64TmpA, a64Args, offOutCount)
			a.addImm(a64TmpA, a64TmpA, 1)
			a.strOff(a64TmpA, a64Args, offOutCount)
		case SinkSumI64:
			a.getNull(a64TmpA, p.ValueNode)
			skipValNull = a.pos()
			a.cbnz(a64TmpA, 0)
			rv := loadVal(p.ValueNode, a64TmpA)
			a.ldrOff(a64TmpB, a64Args, offOutSum)
			a.add(a64TmpB, a64TmpB, rv)
			a.strOff(a64TmpB, a64Args, offOutSum)
			a.ldrOff(a64TmpA, a64Args, offOutCount)
			a.addImm(a64TmpA, a64TmpA, 1)
			a.strOff(a64TmpA, a64Args, offOutCount)
		case SinkMinMaxSumCount:
			a.getNull(a64TmpA, p.ValueNode)
			skipValNull = a.pos()
			a.cbnz(a64TmpA, 0)
			rv := loadVal(p.ValueNode, a64TmpA)
			a.ldrOff(a64TmpB, a64Args, offOutSum)
			a.add(a64TmpB, a64TmpB, rv)
			a.strOff(a64TmpB, a64Args, offOutSum)
			// Init or update min/max branchlessly.
			a.ldrOff(a64TmpB, a64Args, offHasMin)
			hasInit := a.pos()
			a.cbnz(a64TmpB, 0)
			a.strOff(rv, a64Args, offOutMin)
			a.strOff(rv, a64Args, offOutMax)
			a.movZ(a64TmpB, 1, 0)
			a.strOff(a64TmpB, a64Args, offHasMin)
			doneMM := a.pos()
			a.b(0)
			a.patchCBNZ(hasInit, a64TmpB, a.pos())
			a.ldrOff(a64TmpB, a64Args, offOutMin)
			a.cmp(rv, a64TmpB)
			a.csel(a64TmpB, rv, a64TmpB, a64CondLT)
			a.strOff(a64TmpB, a64Args, offOutMin)
			a.ldrOff(a64TmpB, a64Args, offOutMax)
			a.cmp(rv, a64TmpB)
			a.csel(a64TmpB, rv, a64TmpB, a64CondGT)
			a.strOff(a64TmpB, a64Args, offOutMax)
			a.patchB(doneMM, a.pos())
			a.ldrOff(a64TmpA, a64Args, offOutCount)
			a.addImm(a64TmpA, a64TmpA, 1)
			a.strOff(a64TmpA, a64Args, offOutCount)
		case SinkFilterIndices:
			a.ldrOff(a64TmpA, a64Args, offOutCount)
			a.ldrOff(a64TmpB, a64Args, offRowBase)
			a.add(a64TmpB, a64TmpB, a64Row)
			a.ldrOff(a64TmpC, a64Args, offOutIndices)
			a.strWIdx4(a64TmpB, a64TmpC, a64TmpA)
			a.addImm(a64TmpA, a64TmpA, 1)
			a.strOff(a64TmpA, a64Args, offOutCount)
		case SinkFilterBitmask:
			a.ldrOff(a64TmpA, a64Args, offOutBitmaskPtr)
			a.lsrImm(a64TmpB, a64Row, 6)
			a.ldrIdx8(a64TmpC, a64TmpA, a64TmpB)
			a.movZ(a64TmpB, 1, 0)
			a.lslv(a64TmpB, a64TmpB, a64Row)
			a.orr(a64TmpC, a64TmpC, a64TmpB)
			a.lsrImm(a64TmpB, a64Row, 6)
			a.strIdx8(a64TmpC, a64TmpA, a64TmpB)
			a.ldrOff(a64TmpA, a64Args, offOutCount)
			a.addImm(a64TmpA, a64TmpA, 1)
			a.strOff(a64TmpA, a64Args, offOutCount)
		case SinkGroupCodeSum:
			a.getNull(a64TmpA, p.ValueNode)
			skipValNull = a.pos()
			a.cbnz(a64TmpA, 0)
			gc := uint32(p.GroupCol)
			a.ldrOff(a64TmpB, a64Args, offColNulls+gc*8)
			noGNull := a.pos()
			a.cbz(a64TmpB, 0)
			a.lsrImm(a64TmpC, a64Row, 6)
			a.ldrIdx8(a64TmpB, a64TmpB, a64TmpC)
			a.lsrv(a64TmpB, a64TmpB, a64Row)
			a.movZ(a64TmpC, 1, 0)
			a.and(a64TmpB, a64TmpB, a64TmpC)
			skipGrpNull = a.pos()
			a.cbnz(a64TmpB, 0)
			a.patchCBZ(noGNull, a64TmpB, a.pos())
			a.ldrOff(a64TmpB, a64Args, offCols+gc*8)
			a.ldrIdx8(a64TmpB, a64TmpB, a64Row)
			a.ldrOff(a64TmpC, a64Args, offMaxGroups)
			a.cmp(a64TmpB, a64TmpC)
			skipGrpRange = a.pos()
			a.bCond(a64CondHS, 0)
			// GroupSums[g] += val (stash g in X6; null masks are dead after null check)
			a.orr(a64NullLo, a64XZR, a64TmpB)
			rv := loadVal(p.ValueNode, a64NullHi)
			a.ldrOff(a64TmpC, a64Args, offGroupSums)
			a.ldrIdx8(a64TmpA, a64TmpC, a64NullLo)
			a.add(a64TmpA, a64TmpA, rv)
			a.strIdx8(a64TmpA, a64TmpC, a64NullLo)
			// GroupCounts[g]++
			a.ldrOff(a64TmpC, a64Args, offGroupCounts)
			a.ldrIdx8(a64TmpA, a64TmpC, a64NullLo)
			a.addImm(a64TmpA, a64TmpA, 1)
			a.strIdx8(a64TmpA, a64TmpC, a64NullLo)
			a.ldrOff(a64TmpA, a64Args, offOutCount)
			a.addImm(a64TmpA, a64TmpA, 1)
			a.strOff(a64TmpA, a64Args, offOutCount)
		case SinkGroupMinMaxSumCount:
			a.getNull(a64TmpA, p.ValueNode)
			skipValNull = a.pos()
			a.cbnz(a64TmpA, 0)
			gc := uint32(p.GroupCol)
			a.ldrOff(a64TmpB, a64Args, offColNulls+gc*8)
			noGNull := a.pos()
			a.cbz(a64TmpB, 0)
			a.lsrImm(a64TmpC, a64Row, 6)
			a.ldrIdx8(a64TmpB, a64TmpB, a64TmpC)
			a.lsrv(a64TmpB, a64TmpB, a64Row)
			a.movZ(a64TmpC, 1, 0)
			a.and(a64TmpB, a64TmpB, a64TmpC)
			skipGrpNull = a.pos()
			a.cbnz(a64TmpB, 0)
			a.patchCBZ(noGNull, a64TmpB, a.pos())
			a.ldrOff(a64TmpB, a64Args, offCols+gc*8)
			a.ldrIdx8(a64TmpB, a64TmpB, a64Row)
			a.ldrOff(a64TmpC, a64Args, offMaxGroups)
			a.cmp(a64TmpB, a64TmpC)
			skipGrpRange = a.pos()
			a.bCond(a64CondHS, 0)
			a.orr(a64NullLo, a64XZR, a64TmpB)
			rv := loadVal(p.ValueNode, a64NullHi)
			if rv != a64NullHi {
				a.orr(a64NullHi, a64XZR, rv)
				rv = a64NullHi
			}
			a.ldrOff(a64TmpC, a64Args, offGroupSums)
			a.ldrIdx8(a64TmpA, a64TmpC, a64NullLo)
			a.add(a64TmpA, a64TmpA, rv)
			a.strIdx8(a64TmpA, a64TmpC, a64NullLo)
			a.ldrOff(a64TmpC, a64Args, offGroupCounts)
			a.ldrIdx8(a64TmpB, a64TmpC, a64NullLo)
			hasGInit := a.pos()
			a.cbnz(a64TmpB, 0)
			a.ldrOff(a64TmpC, a64Args, offGroupMins)
			a.strIdx8(rv, a64TmpC, a64NullLo)
			a.ldrOff(a64TmpC, a64Args, offGroupMaxs)
			a.strIdx8(rv, a64TmpC, a64NullLo)
			doneGMM := a.pos()
			a.b(0)
			a.patchCBNZ(hasGInit, a64TmpB, a.pos())
			a.ldrOff(a64TmpC, a64Args, offGroupMins)
			a.ldrIdx8(a64TmpA, a64TmpC, a64NullLo)
			a.cmp(rv, a64TmpA)
			a.csel(a64TmpA, rv, a64TmpA, a64CondLT)
			a.strIdx8(a64TmpA, a64TmpC, a64NullLo)
			a.ldrOff(a64TmpC, a64Args, offGroupMaxs)
			a.ldrIdx8(a64TmpA, a64TmpC, a64NullLo)
			a.cmp(rv, a64TmpA)
			a.csel(a64TmpA, rv, a64TmpA, a64CondGT)
			a.strIdx8(a64TmpA, a64TmpC, a64NullLo)
			a.patchB(doneGMM, a.pos())
			a.ldrOff(a64TmpC, a64Args, offGroupCounts)
			a.ldrIdx8(a64TmpA, a64TmpC, a64NullLo)
			a.addImm(a64TmpA, a64TmpA, 1)
			a.strIdx8(a64TmpA, a64TmpC, a64NullLo)
			a.ldrOff(a64TmpA, a64Args, offOutCount)
			a.addImm(a64TmpA, a64TmpA, 1)
			a.strOff(a64TmpA, a64Args, offOutCount)
		}
	}

	nextRow := a.pos()
	if skipSinkA >= 0 {
		a.patchCBNZ(skipSinkA, a64TmpA, nextRow)
	}
	if skipSinkB >= 0 {
		rf := a64TmpA
		if loc[p.FilterNode] >= 0 {
			rf = a64ValBase + uint32(loc[p.FilterNode])
		}
		a.patchCBZ(skipSinkB, rf, nextRow)
	}
	if skipValNull >= 0 {
		a.patchCBNZ(skipValNull, a64TmpA, nextRow)
	}
	if skipGrpNull >= 0 {
		a.patchCBNZ(skipGrpNull, a64TmpB, nextRow)
	}
	if skipGrpRange >= 0 {
		a.patchBCond(skipGrpRange, a64CondHS, nextRow)
	}

	// Loop tail: strict advance ADD X1, X1, #1; CMP X1, X2; B.LT loopHead.
	a.addImm(a64Row, a64Row, 1)
	a.cmp(a64Row, a64Count)
	a.bCond(a64CondLT, loopHead-a.pos())

	retPos := a.pos()
	a.patchCBZ(earlyRet, a64Count, retPos)
	a.emit(a64RET)

	return a.finalize(VerifyARM64Code, "scalar")
}
