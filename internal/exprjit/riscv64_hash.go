package exprjit

import "fmt"

func (a *rvAsm) bltu(rs1, rs2 uint32) int {
	pos := len(a.w)
	a.emit(rvB(6, rs1, rs2, 0))
	return pos
}

// EmitRISCV64Hash compiles a verified SinkHashGroupSum program into RV64IM
// machine code with a bounded linear-probing loop (step < hashCap), verified
// by VerifyRISCV64HashCode. Caller-saved registers only; never touches X27/g.
func (vp *VerifiedProgram) EmitRISCV64Hash() ([]uint32, []byte, error) {
	if vp == nil || vp.Program.Sink != SinkHashGroupSum {
		return nil, nil, ErrInvalidIR
	}
	if vp.UsesF64 {
		return nil, nil, ErrUnsupported
	}
	p := &vp.Program
	var a rvAsm

	a.ld(rvA2, rvA0, offRowCount)
	earlyRet := a.beq(rvA2, rvZero)
	a.ld(rvA5, rvA0, offSpill)
	a.ld(rvA7, rvA0, offHashCap)
	a.addi(rvA1, rvZero, 0)

	loopHead := len(a.w)
	a.addi(rvA3, rvZero, 0)
	a.addi(rvA4, rvZero, 0)

	for i, n := range p.Nodes {
		ok, err := a.emitSpillIntNode(i, n)
		if err != nil {
			return nil, nil, err
		}
		if !ok {
			return nil, nil, ErrUnsupported
		}
	}

	skipFiltN, skipFiltF, skipVal, skipGrpN := -1, -1, -1, -1
	if p.FilterNode >= 0 {
		a.getNull(rvT0, p.FilterNode)
		skipFiltN = a.bne(rvT0, rvZero)
		a.loadNode(rvT0, p.FilterNode)
		skipFiltF = a.beq(rvT0, rvZero)
	}
	a.getNull(rvT0, p.ValueNode)
	skipVal = a.bne(rvT0, rvZero)

	gc := int32(p.GroupCol) * 8
	skipGrpN = a.emitGroupNullCheck(gc)

	// Load key (T2), val (T3), mask (T4), slot (T1), step (T0).
	a.ld(rvA6, rvA0, offCols+gc)
	a.slli(rvT0, rvA1, 3)
	a.add(rvA6, rvA6, rvT0)
	a.ld(rvT2, rvA6, 0)
	a.loadNode(rvT3, p.ValueNode)
	a.addi(rvT4, rvA7, -1)
	a.emitSplitMix64(rvT1, rvT2, rvT5, rvT6)
	a.and(rvT1, rvT1, rvT4)
	a.addi(rvT0, rvZero, 0)

	probeHead := len(a.w)
	a.slli(rvT5, rvT1, 3) // byte offset = slot * 8
	a.ld(rvA6, rvA0, offHashCountsPtr)
	a.add(rvA6, rvA6, rvT5)
	a.ld(rvT6, rvA6, 0)
	emptyBr := a.beq(rvT6, rvZero)
	a.ld(rvA6, rvA0, offHashKeysPtr)
	a.add(rvA6, rvA6, rvT5)
	a.ld(rvA3, rvA6, 0)
	matchBr := a.beq(rvA3, rvT2)

	a.addi(rvT1, rvT1, 1)
	a.and(rvT1, rvT1, rvT4)
	a.addi(rvT0, rvT0, 1)
	probeBack := a.bltu(rvT0, rvA7)
	a.patchBSafe(probeBack, probeHead)

	// Table full -> HashOverflow = 1.
	a.addi(rvT5, rvZero, 1)
	a.sd(rvA0, rvT5, offHashOverflow)
	jmpDone1 := a.beq(rvZero, rvZero)

	// Empty slot: insert (key, val, count=1).
	a.patchBSafe(emptyBr, len(a.w))
	a.ld(rvA6, rvA0, offHashKeysPtr)
	a.add(rvA6, rvA6, rvT5)
	a.sd(rvA6, rvT2, 0)
	a.ld(rvA6, rvA0, offHashSumsPtr)
	a.add(rvA6, rvA6, rvT5)
	a.sd(rvA6, rvT3, 0)
	a.addi(rvT6, rvZero, 1)
	a.ld(rvA6, rvA0, offHashCountsPtr)
	a.add(rvA6, rvA6, rvT5)
	a.sd(rvA6, rvT6, 0)
	a.emitIncOutCount()
	jmpDone2 := a.beq(rvZero, rvZero)

	// Match: HashSums[slot] += val; HashCounts[slot]++; OutCount++.
	a.patchBSafe(matchBr, len(a.w))
	a.ld(rvA6, rvA0, offHashSumsPtr)
	a.add(rvA6, rvA6, rvT5)
	a.ld(rvA3, rvA6, 0)
	a.add(rvA3, rvA3, rvT3)
	a.sd(rvA6, rvA3, 0)
	a.addi(rvT6, rvT6, 1)
	a.ld(rvA6, rvA0, offHashCountsPtr)
	a.add(rvA6, rvA6, rvT5)
	a.sd(rvA6, rvT6, 0)
	a.emitIncOutCount()

	nextRow := len(a.w)
	for _, j := range []int{skipFiltN, skipFiltF, skipVal, skipGrpN, jmpDone1, jmpDone2} {
		if j >= 0 {
			a.patchBSafe(j, nextRow)
		}
	}

	a.addi(rvA1, rvA1, 1)
	back := a.blt(rvA1, rvA2)
	a.patchBSafe(back, loopHead)
	a.patchBSafe(earlyRet, len(a.w))
	a.emit(rvRET)

	if a.branchOverflow {
		return nil, nil, ErrUnsupported
	}
	return finalizeWords(a.w, VerifyRISCV64HashCode, "rv64-hash")
}

// VerifyRISCV64HashCode validates an emitted RV64IM SinkHashGroupSum stream.
// Enforces strict caller-saved writes (never X2/sp, X1/ra, X18..X26, X27/g),
// immutable A0, in-bounds targets, pointer-provenance taint proof, and
// strictly bounded outer row loop + inner linear-probe loop (step < hashCap).
func VerifyRISCV64HashCode(words []uint32) error {
	if len(words) == 0 {
		return fmt.Errorf("%w: empty RV64IM hash stream", ErrVerifyRejected)
	}
	if words[len(words)-1] != rvRET {
		return fmt.Errorf("%w: RV64IM hash stream must end with RET", ErrVerifyRejected)
	}
	type rvEf struct {
		rd, rs1, rs2 uint32
		isPtrLoad    bool
		isAddPtr     bool
		isMovPtr     bool
		derefBase    uint32
		hasDeref     bool
		isBranch     bool
		isUncond     bool
		target       int
		clobMask     uint32
	}
	effects := make([]rvEf, len(words)-1)
	wantOuterInc := rvI(rvOpImm, 0, rvA1, rvA1, 1)
	wantProbeInc := rvI(rvOpImm, 0, rvT0, rvT0, 1)
	wantCapLoad := rvI(rvOpLoad, 3, rvA7, rvA0, offHashCap)
	seenCap := false
	outerBacks, probeBacks := 0, 0

	for i := range len(words) - 1 {
		w := words[i]
		opcode := w & 0x7F
		rd, funct3, rs1, rs2, funct7 := (w>>7)&0x1F, (w>>12)&7, (w>>15)&0x1F, (w>>20)&0x1F, (w>>25)&0x7F
		var e rvEf
		switch opcode {
		case rvOpLUI:
			if !rvAllowedWriteReg(rd) {
				return fmt.Errorf("%w: pc=%d LUI forbidden rd=X%d", ErrVerifyRejected, i, rd)
			}
			e.clobMask = 1 << rd
		case rvOpImm:
			if !rvAllowedWriteReg(rd) || !rvAllowedReadReg(rs1) {
				return fmt.Errorf("%w: pc=%d OP-IMM forbidden reg", ErrVerifyRejected, i)
			}
			switch funct3 {
			case 0, 3, 4, 7:
				if funct3 == 0 && (int32(w)>>20) == 0 {
					e.isMovPtr, e.rd, e.rs1 = true, rd, rs1
				} else {
					e.clobMask = 1 << rd
				}
			case 1, 5:
				top := (w >> 26) & 0x3F
				if top != 0 && !(funct3 == 5 && top == 0x10) {
					return fmt.Errorf("%w: pc=%d OP-IMM shift invalid", ErrVerifyRejected, i)
				}
				e.clobMask = 1 << rd
			default:
				return fmt.Errorf("%w: pc=%d OP-IMM forbidden funct3", ErrVerifyRejected, i)
			}
		case rvOpImmW:
			if funct3 != 0 || !rvAllowedWriteReg(rd) || !rvAllowedReadReg(rs1) {
				return fmt.Errorf("%w: pc=%d ADDIW invalid", ErrVerifyRejected, i)
			}
			e.clobMask = 1 << rd
		case rvOpReg:
			if !rvAllowedWriteReg(rd) || !rvAllowedReadReg(rs1) || !rvAllowedReadReg(rs2) {
				return fmt.Errorf("%w: pc=%d OP forbidden reg", ErrVerifyRejected, i)
			}
			ok := (funct7 == 0x00 && funct3 <= 7) || (funct7 == 0x20 && (funct3 == 0 || funct3 == 5)) || (funct7 == 0x01 && (funct3 == 0 || funct3 == 1))
			if !ok {
				return fmt.Errorf("%w: pc=%d OP forbidden funct7/funct3", ErrVerifyRejected, i)
			}
			if funct7 == 0x00 && funct3 == 0 {
				e.isAddPtr, e.rd, e.rs1, e.rs2 = true, rd, rs1, rs2
			} else {
				e.clobMask = 1 << rd
			}
		case rvOpLoad:
			if funct3 != 3 || !rvAllowedWriteReg(rd) || (rs1 != rvA0 && rs1 != rvA5 && rs1 != rvA6) {
				return fmt.Errorf("%w: pc=%d LD invalid", ErrVerifyRejected, i)
			}
			if rs1 == rvA0 {
				imm := int32(w) >> 20
				if imm < 0 || imm >= batchArgsSize || imm%8 != 0 {
					return fmt.Errorf("%w: pc=%d bad args LD off=%d", ErrVerifyRejected, i, imm)
				}
				if isArgsPtrOffset(uint32(imm)) {
					e.isPtrLoad, e.rd = true, rd
				} else {
					e.clobMask = 1 << rd
				}
				if w == wantCapLoad {
					seenCap = true
				}
			} else {
				e.hasDeref, e.derefBase, e.clobMask = true, rs1, 1<<rd
			}
		case rvOpStore:
			if (funct3 != 2 && funct3 != 3) || !rvAllowedReadReg(rs2) || (rs1 != rvA0 && rs1 != rvA5 && rs1 != rvA6) {
				return fmt.Errorf("%w: pc=%d SD/SW invalid", ErrVerifyRejected, i)
			}
			if rs1 == rvA0 {
				imm := ((w >> 7) & 0x1F) | (((w >> 25) & 0x7F) << 5)
				if imm < offOutCount || imm >= batchArgsSize {
					return fmt.Errorf("%w: pc=%d forbidden args store off=%d", ErrVerifyRejected, i, imm)
				}
			} else {
				e.hasDeref, e.derefBase = true, rs1
			}
		case rvOpBranch:
			if !rvAllowedReadReg(rs1) || !rvAllowedReadReg(rs2) {
				return fmt.Errorf("%w: pc=%d branch forbidden reg", ErrVerifyRejected, i)
			}
			imm := int32((((w >> 31) & 1) << 12) | (((w >> 7) & 1) << 11) | (((w >> 25) & 0x3F) << 5) | (((w >> 8) & 0xF) << 1))
			if (imm & (1 << 12)) != 0 {
				imm |= ^int32(0x1FFF)
			}
			target := i + int(imm/4)
			if target < 0 || target >= len(words) {
				return fmt.Errorf("%w: pc=%d branch out of bounds %d", ErrVerifyRejected, i, target)
			}
			if imm <= 0 {
				if funct3 == 4 && rs1 == rvA1 && rs2 == rvA2 && i >= 1 && words[i-1] == wantOuterInc {
					outerBacks++
				} else if funct3 == 6 && seenCap && rs1 == rvT0 && rs2 == rvA7 && i >= 1 && words[i-1] == wantProbeInc {
					probeBacks++
				} else {
					return fmt.Errorf("%w: pc=%d unguarded backward branch", ErrVerifyRejected, i)
				}
				if outerBacks > 1 || probeBacks > 1 {
					return fmt.Errorf("%w: pc=%d excessive backward branches", ErrVerifyRejected, i)
				}
			}
			e.isBranch, e.isUncond, e.target = true, (funct3 == 0 && rs1 == 0 && rs2 == 0), target
		default:
			return fmt.Errorf("%w: pc=%d forbidden RV64IM hash op %#08x", ErrVerifyRejected, i, w)
		}
		if rd == rvA7 && w != wantCapLoad && (e.clobMask&(1<<rvA7) != 0 || e.isMovPtr || e.isAddPtr || e.isPtrLoad) {
			seenCap = false
		}
		effects[i] = e
	}

	n := len(effects)
	if n > 0 {
		inMask := make([]uint32, n)
		visited := make([]bool, n)
		visited[0] = true
		changed := true
		for iter := 0; changed && iter < 64; iter++ {
			changed = false
			for pc, e := range effects {
				if !visited[pc] {
					continue
				}
				m := inMask[pc]
				if e.isPtrLoad {
					m |= 1 << e.rd
				} else if e.isMovPtr {
					if (m & (1 << e.rs1)) != 0 {
						m |= 1 << e.rd
					} else {
						m &^= 1 << e.rd
					}
				} else if e.isAddPtr {
					if ((m & (1 << e.rs1)) != 0) != ((m & (1 << e.rs2)) != 0) {
						m |= 1 << e.rd
					} else {
						m &^= 1 << e.rd
					}
				} else {
					m &^= e.clobMask
				}
				prop := func(t int) {
					if t >= n {
						return
					}
					if !visited[t] {
						visited[t], inMask[t], changed = true, m, true
					} else if nm := inMask[t] & m; nm != inMask[t] {
						inMask[t], changed = nm, true
					}
				}
				if e.isUncond {
					prop(e.target)
				} else if e.isBranch {
					prop(pc + 1)
					prop(e.target)
				} else {
					prop(pc + 1)
				}
			}
		}
		for pc, e := range effects {
			if visited[pc] && e.hasDeref && (inMask[pc]&(1<<e.derefBase)) == 0 {
				return fmt.Errorf("%w: pc=%d dereferences untrusted base X%d", ErrVerifyRejected, pc, e.derefBase)
			}
		}
	}
	return nil
}
