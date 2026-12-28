package exprjit

import (
	"encoding/binary"
	"fmt"
)

// EmitAMD64Hash compiles a verified SinkHashGroupSum program into AMD64 machine
// code with a bounded linear-probing loop (step < hashCap), verified by
// VerifyAMD64HashCode. Uses caller-saved registers {RAX, RCX, RDX, RSI, RDI, R8..R11}.
func (vp *VerifiedProgram) EmitAMD64Hash() ([]byte, error) {
	if vp == nil || vp.Program.Sink != SinkHashGroupSum {
		return nil, ErrInvalidIR
	}
	if vp.UsesF64 {
		return nil, ErrUnsupported
	}
	p := &vp.Program
	var a x64Asm

	a.loadDisp32(x64R8, x64RDI, offRowCount)
	a.testRR(x64R8, x64R8)
	earlyRet := a.jccRel32(x64CondE)
	a.xorRR(x64RSI, x64RSI)

	loopHead := len(a.b)
	a.xorRR(x64R10, x64R10)
	a.xorRR(x64R11, x64R11)

	for i, n := range p.Nodes {
		ok, err := a.emitIntScalarNode(i, n)
		if err != nil {
			return nil, err
		}
		if !ok {
			return nil, ErrUnsupported
		}
	}

	skipFiltN, skipFiltF, skipVal, skipGrpN := -1, -1, -1, -1
	if p.FilterNode >= 0 {
		a.getNull(x64RAX, p.FilterNode)
		a.testRR(x64RAX, x64RAX)
		skipFiltN = a.jccRel32(x64CondNE)
		a.loadNode(x64RAX, p.FilterNode)
		a.testRR(x64RAX, x64RAX)
		skipFiltF = a.jccRel32(x64CondE)
	}
	a.getNull(x64RAX, p.ValueNode)
	a.testRR(x64RAX, x64RAX)
	skipVal = a.jccRel32(x64CondNE)

	gc := uint32(p.GroupCol)
	skipGrpN = a.emitGroupNullCheck(gc)

	// Both null checks passed: R10 (step) and R11 (slot) are free.
	// Load key into RCX, compute SplitMix64(key) & (hashCap-1) into R11.
	a.loadDisp32(x64R9, x64RDI, offCols+gc*8)
	a.loadIdx8(x64RCX, x64R9, x64RSI)
	a.movRR(x64RAX, x64RCX)
	a.emitSplitMix64(x64RAX, x64RDX)
	a.loadDisp32(x64RDX, x64RDI, offHashCap)
	a.movImm64(x64R10, -1)
	a.addRR(x64RDX, x64R10)
	a.andRR(x64RAX, x64RDX)
	a.movRR(x64R11, x64RAX) // slot
	a.xorRR(x64R10, x64R10) // step = 0

	probeHead := len(a.b)
	a.loadDisp32(x64R9, x64RDI, offHashCountsPtr)
	a.loadIdx8(x64RAX, x64R9, x64R11)
	a.testRR(x64RAX, x64RAX)
	emptyJmp := a.jccRel32(x64CondE)

	a.loadDisp32(x64R9, x64RDI, offHashKeysPtr)
	a.loadIdx8(x64RAX, x64R9, x64R11)
	a.cmpRR(x64RAX, x64RCX)
	matchJmp := a.jccRel32(x64CondE)

	// slot = (slot + 1) & (hashCap - 1)
	a.addImm1(x64R11)
	a.loadDisp32(x64RDX, x64RDI, offHashCap)
	a.movImm64(x64RAX, -1)
	a.addRR(x64RAX, x64RDX)
	a.andRR(x64R11, x64RAX)
	// step++; if step < hashCap goto probeHead (exact verifier-recognized pattern)
	a.addImm1(x64R10)
	a.cmpRR(x64R10, x64RDX)
	probeBack := a.jccRel32(x64CondB)
	a.patchRel32(probeBack, probeHead)

	// Table full -> fail-closed HashOverflow = 1.
	a.movImm64(x64RAX, 1)
	a.storeDisp32(x64RDI, x64RAX, offHashOverflow)
	jmpDone1 := a.jmpRel32()

	// Empty slot: insert (key, val, count=1).
	a.patchRel32(emptyJmp, len(a.b))
	a.loadDisp32(x64R9, x64RDI, offHashKeysPtr)
	a.storeIdx8(x64R9, x64R11, x64RCX)
	a.loadNode(x64RAX, p.ValueNode)
	a.loadDisp32(x64R9, x64RDI, offHashSumsPtr)
	a.storeIdx8(x64R9, x64R11, x64RAX)
	a.movImm64(x64RAX, 1)
	a.loadDisp32(x64R9, x64RDI, offHashCountsPtr)
	a.storeIdx8(x64R9, x64R11, x64RAX)
	a.emitIncOutCount()
	jmpDone2 := a.jmpRel32()

	// Match: HashSums[slot] += val; HashCounts[slot]++; OutCount++.
	a.patchRel32(matchJmp, len(a.b))
	a.loadNode(x64RAX, p.ValueNode)
	a.loadDisp32(x64R9, x64RDI, offHashSumsPtr)
	a.loadIdx8(x64RDX, x64R9, x64R11)
	a.addRR(x64RDX, x64RAX)
	a.storeIdx8(x64R9, x64R11, x64RDX)
	a.loadDisp32(x64R9, x64RDI, offHashCountsPtr)
	a.loadIdx8(x64RAX, x64R9, x64R11)
	a.addImm1(x64RAX)
	a.storeIdx8(x64R9, x64R11, x64RAX)
	a.emitIncOutCount()

	nextRow := len(a.b)
	for _, j := range []int{skipFiltN, skipFiltF, skipVal, skipGrpN, jmpDone1, jmpDone2} {
		if j >= 0 {
			a.patchRel32(j, nextRow)
		}
	}

	a.addImm1(x64RSI)
	a.cmpRR(x64RSI, x64R8)
	back := a.jccRel32(x64CondL)
	a.patchRel32(back, loopHead)

	a.patchRel32(earlyRet, len(a.b))
	a.emit(0xC3)

	return a.finalize(VerifyAMD64HashCode, "amd64-hash")
}

// VerifyAMD64HashCode statically validates an AMD64 SinkHashGroupSum stream.
// Enforces caller-saved GPR allowlist, immutable RDI (argsPtr), instruction-
// boundary targets, sound pointer-provenance taint proof, and strictly two
// bounded backward branches: outer row loop (ADD RSI,1; CMP RSI,R8; JL) and
// inner probe loop (MOV RDX,[RDI+offHashCap]; ...; ADD R10,1; CMP R10,RDX; JB).
func VerifyAMD64HashCode(code []byte) error {
	if len(code) == 0 {
		return fmt.Errorf("%w: empty AMD64 hash stream", ErrVerifyRejected)
	}
	if code[len(code)-1] != 0xC3 {
		return fmt.Errorf("%w: AMD64 hash stream must end with RET", ErrVerifyRejected)
	}
	validTarget := make([]bool, len(code))
	offsetToIdx := make([]int, len(code))
	for i := range offsetToIdx {
		offsetToIdx[i] = -1
	}
	var insts []x64Inst
	prevIncRSI, prevCmpRSI := -1, -1
	prevIncR10, prevCmpR10 := -1, -1
	rdxIsCap := false
	outerBacks, probeBacks := 0, 0

	pos := 0
	for pos < len(code)-1 {
		start := pos
		validTarget[start] = true
		offsetToIdx[start] = len(insts)
		b0 := code[pos]
		if b0 == 0xE9 {
			if pos+5 > len(code) {
				return fmt.Errorf("%w: pc=%d truncated JMP", ErrVerifyRejected, start)
			}
			rel := int32(binary.LittleEndian.Uint32(code[pos+1 : pos+5]))
			t := pos + 5 + int(rel)
			if t <= start || t >= len(code) {
				return fmt.Errorf("%w: pc=%d invalid JMP target %d", ErrVerifyRejected, start, t)
			}
			insts = append(insts, x64Inst{pc: start, next: pos + 5, target: t, kind: x64KindJMP})
			pos += 5
			continue
		}
		if b0 == 0x0F && pos+6 <= len(code) && code[pos+1] >= 0x80 && code[pos+1] <= 0x8F {
			rel := int32(binary.LittleEndian.Uint32(code[pos+2 : pos+6]))
			t := pos + 6 + int(rel)
			if t < 0 || t >= len(code) {
				return fmt.Errorf("%w: pc=%d Jcc out of bounds %d", ErrVerifyRejected, start, t)
			}
			cond := code[pos+1] & 0x0F
			isBack := t <= start
			if isBack {
				if cond == x64CondL && prevCmpRSI == start-3 && prevIncRSI == start-7 {
					outerBacks++
				} else if cond == x64CondB && rdxIsCap && prevCmpR10 == start-3 && prevIncR10 == start-7 {
					probeBacks++
				} else {
					return fmt.Errorf("%w: pc=%d unguarded backward branch", ErrVerifyRejected, start)
				}
				if outerBacks > 1 || probeBacks > 1 {
					return fmt.Errorf("%w: pc=%d excessive backward branches", ErrVerifyRejected, start)
				}
			}
			insts = append(insts, x64Inst{pc: start, next: pos + 6, target: t, kind: x64KindJcc, isBack: isBack})
			pos += 6
			continue
		}
		if b0 < 0x40 || b0 > 0x4F {
			return fmt.Errorf("%w: pc=%d forbidden AMD64 hash byte %#02x", ErrVerifyRejected, start, b0)
		}
		rexR, rexX, rexB := (b0>>2)&1, (b0>>1)&1, b0&1
		pos++
		if pos >= len(code)-1 {
			return fmt.Errorf("%w: pc=%d truncated REX", ErrVerifyRejected, start)
		}
		op := code[pos]
		pos++
		if op >= 0xB8 && op <= 0xBF {
			rd := (rexB << 3) | (op - 0xB8)
			if !x64AllowedReg(rd) || rd == x64RDI || pos+8 > len(code)-1 {
				return fmt.Errorf("%w: pc=%d bad mov imm64 dst R%d", ErrVerifyRejected, start, rd)
			}
			if rd == x64RDX {
				rdxIsCap = false
			}
			insts = append(insts, x64Inst{pc: start, next: pos + 8, kind: x64KindClobberReg, dst: rd, clobMask: 1 << rd})
			pos += 8
			continue
		}
		if op == 0x0F {
			if pos+2 > len(code)-1 {
				return fmt.Errorf("%w: pc=%d truncated 0F", ErrVerifyRejected, start)
			}
			op2 := code[pos]
			mod := code[pos+1] >> 6
			reg := (rexR << 3) | ((code[pos+1] >> 3) & 7)
			rm := (rexB << 3) | (code[pos+1] & 7)
			pos += 2
			if mod != 3 || !x64AllowedReg(reg) || !x64AllowedReg(rm) {
				return fmt.Errorf("%w: pc=%d invalid 0F modrm", ErrVerifyRejected, start)
			}
			var clob uint16
			switch {
			case op2 == 0xAF || (op2 >= 0x40 && op2 <= 0x4F) || op2 == 0xB6:
				if reg == x64RDI {
					return fmt.Errorf("%w: pc=%d writes RDI", ErrVerifyRejected, start)
				}
				clob = 1 << reg
			case op2 >= 0x90 && op2 <= 0x9F:
				if rm == x64RDI {
					return fmt.Errorf("%w: pc=%d SETcc writes RDI", ErrVerifyRejected, start)
				}
				clob = 1 << rm
			default:
				return fmt.Errorf("%w: pc=%d forbidden 0F op %#02x", ErrVerifyRejected, start, op2)
			}
			if (clob & (1 << x64RDX)) != 0 {
				rdxIsCap = false
			}
			insts = append(insts, x64Inst{pc: start, next: pos, kind: x64KindClobberReg, clobMask: clob})
			continue
		}
		if pos >= len(code)-1 {
			return fmt.Errorf("%w: pc=%d missing ModRM", ErrVerifyRejected, start)
		}
		m := code[pos]
		pos++
		mod := m >> 6
		reg := (rexR << 3) | ((m >> 3) & 7)
		rm := (rexB << 3) | (m & 7)
		inst := x64Inst{pc: start, kind: x64KindOther}
		switch op {
		case 0x01, 0x09, 0x21, 0x29, 0x31, 0x39, 0x85:
			if mod != 3 || !x64AllowedReg(reg) || !x64AllowedReg(rm) {
				return fmt.Errorf("%w: pc=%d invalid ALU reg", ErrVerifyRejected, start)
			}
			if op != 0x39 && op != 0x85 && rm == x64RDI {
				return fmt.Errorf("%w: pc=%d ALU writes RDI", ErrVerifyRejected, start)
			}
			if op == 0x01 {
				inst.kind, inst.dst, inst.src = x64KindAddRR, rm, reg
			} else if op != 0x39 && op != 0x85 {
				inst.kind, inst.clobMask = x64KindClobberReg, 1<<rm
			}
			if op != 0x39 && op != 0x85 && rm == x64RDX {
				rdxIsCap = false
			}
			if op == 0x39 && rm == x64RSI && reg == x64R8 {
				prevCmpRSI = start
			}
			if op == 0x39 && rm == x64R10 && reg == x64RDX {
				prevCmpR10 = start
			}
		case 0x83:
			if mod != 3 || ((m>>3)&7) != 0 || !x64AllowedReg(rm) || rm == x64RDI || pos >= len(code)-1 {
				return fmt.Errorf("%w: pc=%d invalid 0x83", ErrVerifyRejected, start)
			}
			imm := code[pos]
			pos++
			if rm == x64RSI && imm == 1 {
				prevIncRSI = start
			}
			if rm == x64R10 && imm == 1 {
				prevIncR10 = start
			}
			if rm == x64RDX {
				rdxIsCap = false
			}
			inst.kind, inst.clobMask = x64KindClobberReg, 1<<rm
		case 0xC1:
			sub := (m >> 3) & 7
			if mod != 3 || (sub != 4 && sub != 5 && sub != 7) || !x64AllowedReg(rm) || rm == x64RDI || pos >= len(code)-1 {
				return fmt.Errorf("%w: pc=%d invalid 0xC1", ErrVerifyRejected, start)
			}
			pos++
			if rm == x64RDX {
				rdxIsCap = false
			}
			inst.kind, inst.clobMask = x64KindClobberReg, 1<<rm
		case 0xD3:
			sub := (m >> 3) & 7
			if mod != 3 || (sub != 4 && sub != 5 && sub != 7) || !x64AllowedReg(rm) || rm == x64RDI {
				return fmt.Errorf("%w: pc=%d invalid 0xD3", ErrVerifyRejected, start)
			}
			if rm == x64RDX {
				rdxIsCap = false
			}
			inst.kind, inst.clobMask = x64KindClobberReg, 1<<rm
		case 0xF7:
			sub := (m >> 3) & 7
			if mod != 3 || (sub != 3 && sub != 5) || !x64AllowedReg(rm) || rm == x64RDI {
				return fmt.Errorf("%w: pc=%d invalid 0xF7", ErrVerifyRejected, start)
			}
			inst.kind = x64KindClobberReg
			if sub == 3 {
				inst.clobMask = 1 << rm
				if rm == x64RDX {
					rdxIsCap = false
				}
			} else {
				inst.clobMask = (1 << x64RAX) | (1 << x64RDX)
				rdxIsCap = false
			}
		case 0x8B, 0x89:
			if !x64AllowedReg(reg) {
				return fmt.Errorf("%w: pc=%d forbidden MOV reg R%d", ErrVerifyRejected, start, reg)
			}
			if mod == 3 {
				if !x64AllowedReg(rm) || (op == 0x89 && rm == x64RDI) || (op == 0x8B && reg == x64RDI) {
					return fmt.Errorf("%w: pc=%d forbidden MOV rm", ErrVerifyRejected, start)
				}
				inst.kind = x64KindMovRR
				if op == 0x8B {
					inst.dst, inst.src = reg, rm
				} else {
					inst.dst, inst.src = rm, reg
				}
				if inst.dst == x64RDX {
					rdxIsCap = false
				}
			} else if mod == 2 {
				if !x64AllowedReg(rm) || pos+4 > len(code)-1 {
					return fmt.Errorf("%w: pc=%d invalid MOV disp32", ErrVerifyRejected, start)
				}
				disp := binary.LittleEndian.Uint32(code[pos : pos+4])
				pos += 4
				if rm == x64RDI {
					if disp >= batchArgsSize || (op == 0x89 && disp < offOutCount) {
						return fmt.Errorf("%w: pc=%d forbidden args disp %d", ErrVerifyRejected, start, disp)
					}
					if op == 0x8B {
						if reg == x64RDI {
							return fmt.Errorf("%w: pc=%d load into RDI", ErrVerifyRejected, start)
						}
						inst.kind, inst.dst, inst.isPtrLoad = x64KindLoadArgs, reg, isArgsPtrOffset(disp)
						if reg == x64RDX {
							rdxIsCap = disp == offHashCap
						}
					}
				} else if rm == x64R9 {
					inst.kind, inst.src = x64KindDerefR9, x64R9
					if op == 0x8B {
						if reg == x64RDI {
							return fmt.Errorf("%w: pc=%d load into RDI", ErrVerifyRejected, start)
						}
						inst.dst, inst.clobMask = reg, 1<<reg
						if reg == x64RDX {
							rdxIsCap = false
						}
					}
				} else {
					return fmt.Errorf("%w: pc=%d forbidden disp base R%d", ErrVerifyRejected, start, rm)
				}
			} else if mod == 0 && (m&7) == 4 {
				if pos >= len(code)-1 {
					return fmt.Errorf("%w: pc=%d missing SIB", ErrVerifyRejected, start)
				}
				sib := code[pos]
				pos++
				base, idx, scale := (rexB<<3)|(sib&7), (rexX<<3)|((sib>>3)&7), sib>>6
				if base != x64R9 || !x64AllowedReg(idx) || scale != 3 {
					return fmt.Errorf("%w: pc=%d forbidden SIB", ErrVerifyRejected, start)
				}
				inst.kind, inst.src = x64KindDerefSIB, base
				if op == 0x8B {
					if reg == x64RDI {
						return fmt.Errorf("%w: pc=%d SIB load into RDI", ErrVerifyRejected, start)
					}
					inst.dst, inst.clobMask = reg, 1<<reg
					if reg == x64RDX {
						rdxIsCap = false
					}
				}
			} else {
				return fmt.Errorf("%w: pc=%d unsupported MOV mod=%d", ErrVerifyRejected, start, mod)
			}
		default:
			return fmt.Errorf("%w: pc=%d forbidden AMD64 hash op %#02x", ErrVerifyRejected, start, op)
		}
		inst.next = pos
		insts = append(insts, inst)
	}

	retPC := len(code) - 1
	for _, ins := range insts {
		if (ins.kind == x64KindJMP || ins.kind == x64KindJcc) &&
			ins.target != retPC && (ins.target >= len(validTarget) || !validTarget[ins.target]) {
			return fmt.Errorf("%w: pc=%d target %d not on instruction boundary", ErrVerifyRejected, ins.pc, ins.target)
		}
	}
	if len(insts) > 0 {
		inMask := make([]uint16, len(insts))
		visited := make([]bool, len(insts))
		visited[0] = true
		changed := true
		for iter := 0; changed && iter < 64; iter++ {
			changed = false
			for i, ins := range insts {
				if !visited[i] {
					continue
				}
				m := inMask[i]
				switch ins.kind {
				case x64KindMovRR:
					if (m & (1 << ins.src)) != 0 {
						m |= 1 << ins.dst
					} else {
						m &^= 1 << ins.dst
					}
				case x64KindLoadArgs:
					if ins.isPtrLoad {
						m |= 1 << ins.dst
					} else {
						m &^= 1 << ins.dst
					}
				case x64KindAddRR:
					if ((m & (1 << ins.dst)) != 0) != ((m & (1 << ins.src)) != 0) {
						m |= 1 << ins.dst
					} else {
						m &^= 1 << ins.dst
					}
				case x64KindClobberReg, x64KindDerefR9, x64KindDerefSIB:
					m &^= ins.clobMask
				}
				prop := func(off int) {
					if off == retPC {
						return
					}
					ti := offsetToIdx[off]
					if ti < 0 {
						return
					}
					if !visited[ti] {
						visited[ti], inMask[ti], changed = true, m, true
					} else if nm := inMask[ti] & m; nm != inMask[ti] {
						inMask[ti], changed = nm, true
					}
				}
				switch ins.kind {
				case x64KindJMP:
					prop(ins.target)
				case x64KindJcc:
					prop(ins.next)
					prop(ins.target)
				default:
					prop(ins.next)
				}
			}
		}
		for i, ins := range insts {
			if visited[i] && (ins.kind == x64KindDerefR9 || ins.kind == x64KindDerefSIB) && (inMask[i]&(1<<ins.src)) == 0 {
				return fmt.Errorf("%w: pc=%d dereferences untrusted base R%d", ErrVerifyRejected, ins.pc, ins.src)
			}
		}
	}
	return nil
}
