package exprjit

import (
	"encoding/binary"
	"fmt"
)

// AMD64 AVX2 32-wide uint8 / 16-wide uint16 packed SIMD encodings (strictly YMM0..YMM7).
func (a *x64Asm) vmovdquLoadByteSIB(yd, rBase, rIdx uint8) {
	a.vex3(vexMap0F, 0, 0, 1, vexPPF3, yd, rIdx, rBase)
	a.emit(0x6F, modrm(0, yd, 4), (0<<6)|((rIdx&7)<<3)|(rBase&7))
}
func (a *x64Asm) vpbroadcastb(yd, xm uint8) {
	a.vex3(vexMap0F38, 0, 0, 1, vexPP66, yd, 0, xm)
	a.emit(0x78, modrm(3, yd, xm))
}
func (a *x64Asm) vpbroadcastw(yd, xm uint8) {
	a.vex3(vexMap0F38, 0, 0, 1, vexPP66, yd, 0, xm)
	a.emit(0x79, modrm(3, yd, xm))
}
func (a *x64Asm) vpsubb(yd, yn, ym uint8) {
	a.vex3(vexMap0F, 0, yn, 1, vexPP66, yd, 0, ym)
	a.emit(0xF8, modrm(3, yd, ym))
}
func (a *x64Asm) vpsubw(yd, yn, ym uint8) {
	a.vex3(vexMap0F, 0, yn, 1, vexPP66, yd, 0, ym)
	a.emit(0xF9, modrm(3, yd, ym))
}
func (a *x64Asm) vpminub(yd, yn, ym uint8) {
	a.vex3(vexMap0F, 0, yn, 1, vexPP66, yd, 0, ym)
	a.emit(0xDA, modrm(3, yd, ym))
}
func (a *x64Asm) vpminuw(yd, yn, ym uint8) {
	a.vex3(vexMap0F38, 0, yn, 1, vexPP66, yd, 0, ym)
	a.emit(0x3A, modrm(3, yd, ym))
}
func (a *x64Asm) vpcmpeqb(yd, yn, ym uint8) {
	a.vex3(vexMap0F, 0, yn, 1, vexPP66, yd, 0, ym)
	a.emit(0x74, modrm(3, yd, ym))
}
func (a *x64Asm) vpcmpeqw(yd, yn, ym uint8) {
	a.vex3(vexMap0F, 0, yn, 1, vexPP66, yd, 0, ym)
	a.emit(0x75, modrm(3, yd, ym))
}
func (a *x64Asm) vpmovmskb(rd, ym uint8) {
	a.vex3(vexMap0F, 0, 0, 1, vexPP66, rd, 0, ym)
	a.emit(0xD7, modrm(3, rd, ym))
}
func (a *x64Asm) popcnt64(rd, rs uint8) {
	a.emit(0xF3, rex(1, rd, 0, rs), 0x0F, 0xB8, modrm(3, rd, rs))
}
func (a *x64Asm) loadZXByteSIB(rd, rBase, rIdx uint8) {
	a.emit(rex(1, rd, rIdx, rBase), 0x0F, 0xB6, modrm(0, rd, 4), (0<<6)|((rIdx&7)<<3)|(rBase&7))
}
func (a *x64Asm) loadZXWordSIB(rd, rBase, rIdx uint8) {
	a.emit(rex(1, rd, rIdx, rBase), 0x0F, 0xB7, modrm(0, rd, 4), (1<<6)|((rIdx&7)<<3)|(rBase&7))
}

// EmitAMD64Packed compiles a zero-decompression uint8 (32-wide AVX2) or uint16
// (16-wide AVX2) predicate with VPMOVMSKB+POPCNT and mandatory VZEROUPPER.
// Verified by VerifyAMD64PackedCode.
func EmitAMD64Packed(pl packedPlan) ([]byte, error) {
	if pl.width != 8 && pl.width != 16 {
		return nil, ErrInvalidIR
	}
	var a x64Asm

	const (
		rCnt uint8 = x64R10
		rSum uint8 = x64R11
	)

	a.loadDisp32(x64R8, x64RDI, offPRowCnt)
	a.testRR(x64R8, x64R8)
	earlyRet := a.jccRel32(x64CondE)

	a.loadDisp32(x64R9, x64RDI, offPData)
	a.loadDisp32(rCnt, x64RDI, offPOutCnt)
	a.loadDisp32(rSum, x64RDI, offPOutSum)
	a.xorRR(x64RSI, x64RSI)

	if pl.kind == packedAlwaysTrue && pl.sink == SinkCount {
		a.addRR(rCnt, x64R8)
		a.storeDisp32(x64RDI, rCnt, offPOutCnt)
		a.patchRel32(earlyRet, len(a.b))
		a.emit(0xC3)
		if err := VerifyAMD64PackedCode(a.b); err != nil {
			return nil, err
		}
		return a.b, nil
	}

	useAVX2 := pl.sink == SinkCount && (pl.kind == packedEq || pl.kind == packedRange)
	if useAVX2 {
		laneW := uint8(32)
		if pl.width == 16 {
			laneW = 16
		}
		a.movImm64(x64RAX, int64(laneW))
		a.cmpRR(x64R8, x64RAX)
		skipVec := a.jccRel32(x64CondL)

		a.movImm64(x64RAX, int64(pl.lo))
		a.vmovqFromGPR(1, x64RAX)
		if pl.width == 8 {
			a.vpbroadcastb(1, 1)
		} else {
			a.vpbroadcastw(1, 1)
		}
		if pl.kind == packedRange {
			a.movImm64(x64RAX, int64(pl.hi-pl.lo))
			a.vmovqFromGPR(2, x64RAX)
			if pl.width == 8 {
				a.vpbroadcastb(2, 2)
			} else {
				a.vpbroadcastw(2, 2)
			}
		}

		vecHead := len(a.b)
		if pl.width == 8 {
			a.movRR(x64RCX, x64RSI)
			a.vmovdquLoadByteSIB(0, x64R9, x64RCX)
			if pl.kind == packedEq {
				a.vpcmpeqb(3, 0, 1)
			} else {
				a.vpsubb(0, 0, 1)
				a.vpminub(3, 0, 2)
				a.vpcmpeqb(3, 3, 0)
			}
			a.vpmovmskb(x64RAX, 3)
			a.popcnt64(x64RAX, x64RAX)
		} else {
			a.movRR(x64RCX, x64RSI)
			a.shlImm(x64RCX, 1)
			a.vmovdquLoadByteSIB(0, x64R9, x64RCX)
			if pl.kind == packedEq {
				a.vpcmpeqw(3, 0, 1)
			} else {
				a.vpsubw(0, 0, 1)
				a.vpminuw(3, 0, 2)
				a.vpcmpeqw(3, 3, 0)
			}
			a.vpmovmskb(x64RAX, 3)
			a.popcnt64(x64RAX, x64RAX)
			a.shrImm(x64RAX, 1) // 2 matching bytes per matching uint16 lane
		}
		a.addRR(rCnt, x64RAX)

		a.addImm8(x64RSI, laneW)
		a.movRR(x64RDX, x64RSI)
		a.addImm8(x64RDX, laneW-1)
		a.cmpRR(x64RDX, x64R8)
		backVec := a.jccRel32(x64CondL)
		a.patchRel32(backVec, vecHead)
		a.patchRel32(skipVec, len(a.b))
	}

	// Scalar tail (or full path for SinkSumI64 / SinkFilterIndices / Ne / InBitset64).
	a.cmpRR(x64RSI, x64R8)
	skipTail := a.jccRel32(x64CondGE)
	tailHead := len(a.b)
	if pl.width == 8 {
		a.loadZXByteSIB(x64RAX, x64R9, x64RSI)
	} else {
		a.loadZXWordSIB(x64RAX, x64R9, x64RSI)
	}
	skipRow := -1
	switch pl.kind {
	case packedAlwaysTrue:
	case packedEq:
		a.movImm64(x64RCX, int64(pl.lo))
		a.cmpRR(x64RAX, x64RCX)
		skipRow = a.jccRel32(x64CondNE)
	case packedNe:
		a.movImm64(x64RCX, int64(pl.lo))
		a.cmpRR(x64RAX, x64RCX)
		skipRow = a.jccRel32(x64CondE)
	case packedRange:
		a.movImm64(x64RCX, int64(pl.lo))
		a.movRR(x64RDX, x64RAX)
		a.subRR(x64RDX, x64RCX)
		if pl.width == 8 {
			a.movImm64(x64RCX, 0xFF)
		} else {
			a.movImm64(x64RCX, 0xFFFF)
		}
		a.andRR(x64RDX, x64RCX)
		a.movImm64(x64RCX, int64(pl.hi-pl.lo))
		a.cmpRR(x64RDX, x64RCX)
		skipRow = a.jccRel32(x64CondG)
	case packedInBitset:
		a.movRR(x64RDX, x64RAX)
		a.movImm64(x64RCX, pl.forBase-pl.inBase)
		a.addRR(x64RDX, x64RCX)
		a.movImm64(x64RCX, 64)
		a.cmpRR(x64RDX, x64RCX)
		oob := a.jccRel32(x64CondAE)
		a.movRR(x64RCX, x64RDX)
		a.movImm64(x64RDX, int64(pl.inMask))
		a.shrCL(x64RDX)
		a.movImm64(x64RCX, 1)
		a.andRR(x64RDX, x64RCX)
		a.testRR(x64RDX, x64RDX)
		skipRow = a.jccRel32(x64CondE)
		doneIn := a.jmpRel32()
		a.patchRel32(oob, len(a.b))
		// Jump directly to skipRow destination via a second patch slot? Emit clean inline test:
		skipIn := a.jmpRel32()
		a.patchRel32(doneIn, len(a.b))
		// fallthrough matched
		if pl.sink == SinkFilterIndices {
			a.loadDisp32(x64RDX, x64RDI, offPRowBase)
			a.addRR(x64RDX, x64RSI)
			a.loadDisp32(x64RCX, x64RDI, offPOutIdx)
			a.storeWIdx4(x64RCX, rCnt, x64RDX)
		}
		a.addImm1(rCnt)
		if pl.sink == SinkSumI64 {
			a.addRR(rSum, x64RAX)
		}
		a.patchRel32(skipRow, len(a.b))
		a.patchRel32(skipIn, len(a.b))
		skipRow = -2 // already handled inline
	}
	if skipRow != -2 {
		if pl.sink == SinkFilterIndices {
			a.loadDisp32(x64RDX, x64RDI, offPRowBase)
			a.addRR(x64RDX, x64RSI)
			a.loadDisp32(x64RCX, x64RDI, offPOutIdx)
			a.storeWIdx4(x64RCX, rCnt, x64RDX)
		}
		a.addImm1(rCnt)
		if pl.sink == SinkSumI64 {
			a.addRR(rSum, x64RAX)
		}
		if skipRow >= 0 {
			a.patchRel32(skipRow, len(a.b))
		}
	}
	a.addImm8(x64RSI, 1)
	a.cmpRR(x64RSI, x64R8)
	backTail := a.jccRel32(x64CondL)
	a.patchRel32(backTail, tailHead)
	a.patchRel32(skipTail, len(a.b))

	a.storeDisp32(x64RDI, rCnt, offPOutCnt)
	if pl.sink == SinkSumI64 {
		a.storeDisp32(x64RDI, rSum, offPOutSum)
	}
	a.patchRel32(earlyRet, len(a.b))
	if useAVX2 {
		a.vzeroupper()
	}
	a.emit(0xC3)

	if err := VerifyAMD64PackedCode(a.b); err != nil {
		return nil, err
	}
	return a.b, nil
}

// VerifyAMD64PackedCode statically validates packed AVX2 code streams before W^X mapping.
func VerifyAMD64PackedCode(code []byte) error {
	if len(code) == 0 || code[len(code)-1] != 0xC3 {
		return fmt.Errorf("%w: packed AMD64 stream must end with RET", ErrVerifyRejected)
	}
	usesAVX2 := false
	backCount := 0
	pos := 0
	for pos < len(code)-1 {
		start := pos
		b0 := code[pos]
		// VEX2 VZEROUPPER
		if b0 == 0xC5 {
			if pos+3 > len(code)-1 || code[pos+1] != x64VZeroUpperB1 || code[pos+2] != x64VZeroUpperB2 {
				return fmt.Errorf("%w: pc=%d forbidden VEX2 in packed AMD64", ErrVerifyRejected, start)
			}
			pos += 3
			continue
		}
		// POPCNT r64, r64 (F3 REX 0F B8 ModRM)
		if b0 == 0xF3 {
			if pos+5 > len(code)-1 || code[pos+1] < 0x40 || code[pos+1] > 0x4F || code[pos+2] != 0x0F || code[pos+3] != 0xB8 {
				return fmt.Errorf("%w: pc=%d forbidden F3 op in packed AMD64", ErrVerifyRejected, start)
			}
			m := code[pos+4]
			rd := (((code[pos+1] >> 2) & 1) << 3) | ((m >> 3) & 7)
			rm := ((code[pos+1] & 1) << 3) | (m & 7)
			if (m>>6) != 3 || !x64AllowedReg(rd) || rd == x64RDI || !x64AllowedReg(rm) {
				return fmt.Errorf("%w: pc=%d invalid POPCNT regs", ErrVerifyRejected, start)
			}
			pos += 5
			continue
		}
		// VEX3 AVX2 packed ops (strictly YMM0..YMM7)
		if b0 == 0xC4 {
			if pos+5 > len(code)-1 {
				return fmt.Errorf("%w: pc=%d truncated VEX3 in packed AMD64", ErrVerifyRejected, start)
			}
			b1, b2, op, m := code[pos+1], code[pos+2], code[pos+3], code[pos+4]
			rexR := ((^b1) >> 7) & 1
			rexX := ((^b1) >> 6) & 1
			rexB := ((^b1) >> 5) & 1
			mmmmm := b1 & 0x1F
			w := (b2 >> 7) & 1
			vvvv := ((^b2) >> 3) & 0x0F
			l := (b2 >> 2) & 1
			pp := b2 & 3
			mod := m >> 6
			reg := (rexR << 3) | ((m >> 3) & 7)
			rm := (rexB << 3) | (m & 7)
			usesAVX2 = true
			switch {
			case mmmmm == vexMap0F && w == 0 && vvvv == 0 && l == 1 && pp == vexPPF3 && op == 0x6F:
				if pos+6 > len(code)-1 {
					return fmt.Errorf("%w: pc=%d truncated packed VMOVDQU", ErrVerifyRejected, start)
				}
				sib := code[pos+5]
				base := (rexB << 3) | (sib & 7)
				idx := (rexX << 3) | ((sib >> 3) & 7)
				if mod != 0 || (m&7) != 4 || reg > 7 || base != x64R9 || !x64AllowedReg(idx) || (sib>>6) != 0 {
					return fmt.Errorf("%w: pc=%d invalid packed VMOVDQU", ErrVerifyRejected, start)
				}
				pos += 6
			case mmmmm == vexMap0F && w == 1 && vvvv == 0 && l == 0 && pp == vexPP66 && op == 0x6E:
				if mod != 3 || reg > 7 || !x64AllowedReg(rm) {
					return fmt.Errorf("%w: pc=%d invalid packed VMOVQ", ErrVerifyRejected, start)
				}
				pos += 5
			case mmmmm == vexMap0F38 && w == 0 && vvvv == 0 && l == 1 && pp == vexPP66 && (op == 0x78 || op == 0x79):
				if mod != 3 || reg > 7 || rm > 7 {
					return fmt.Errorf("%w: pc=%d invalid packed VPBROADCAST", ErrVerifyRejected, start)
				}
				pos += 5
			case mmmmm == vexMap0F && w == 0 && l == 1 && pp == vexPP66 && (op == 0xF8 || op == 0xF9 || op == 0xDA || op == 0x74 || op == 0x75):
				if mod != 3 || reg > 7 || vvvv > 7 || rm > 7 {
					return fmt.Errorf("%w: pc=%d invalid packed AVX2 ALU", ErrVerifyRejected, start)
				}
				pos += 5
			case mmmmm == vexMap0F38 && w == 0 && l == 1 && pp == vexPP66 && op == 0x3A:
				if mod != 3 || reg > 7 || vvvv > 7 || rm > 7 {
					return fmt.Errorf("%w: pc=%d invalid packed VPMINUW", ErrVerifyRejected, start)
				}
				pos += 5
			case mmmmm == vexMap0F && w == 0 && vvvv == 0 && l == 1 && pp == vexPP66 && op == 0xD7:
				if mod != 3 || !x64AllowedReg(reg) || reg == x64RDI || rm > 7 {
					return fmt.Errorf("%w: pc=%d invalid packed VPMOVMSKB", ErrVerifyRejected, start)
				}
				pos += 5
			default:
				return fmt.Errorf("%w: pc=%d forbidden packed VEX3 op=%#x", ErrVerifyRejected, start, op)
			}
			continue
		}
		if b0 == 0xE9 {
			rel := int32(binary.LittleEndian.Uint32(code[pos+1 : pos+5]))
			t := pos + 5 + int(rel)
			if t <= start || t >= len(code) {
				return fmt.Errorf("%w: pc=%d invalid packed JMP", ErrVerifyRejected, start)
			}
			pos += 5
			continue
		}
		if b0 == 0x0F && pos+6 <= len(code) && code[pos+1] >= 0x80 && code[pos+1] <= 0x8F {
			rel := int32(binary.LittleEndian.Uint32(code[pos+2 : pos+6]))
			t := pos + 6 + int(rel)
			if t < 0 || t >= len(code) {
				return fmt.Errorf("%w: pc=%d invalid packed Jcc", ErrVerifyRejected, start)
			}
			if t <= start {
				backCount++
				if backCount > 2 || code[pos+1] != (0x80|x64CondL) {
					return fmt.Errorf("%w: pc=%d packed unguarded/excessive back branch", ErrVerifyRejected, start)
				}
			}
			pos += 6
			continue
		}
		if b0 < 0x40 || b0 > 0x4F {
			return fmt.Errorf("%w: pc=%d forbidden packed byte %#02x", ErrVerifyRejected, start, b0)
		}
		rexR := (b0 >> 2) & 1
		rexX := (b0 >> 1) & 1
		rexB := b0 & 1
		op := code[pos+1]
		pos += 2
		if op >= 0xB8 && op <= 0xBF {
			rd := (rexB << 3) | (op - 0xB8)
			if !x64AllowedReg(rd) || rd == x64RDI {
				return fmt.Errorf("%w: pc=%d forbidden packed mov imm64", ErrVerifyRejected, start)
			}
			pos += 8
			continue
		}
		if op == 0x0F {
			op2 := code[pos]
			m := code[pos+1]
			pos += 2
			if op2 == 0xB6 || op2 == 0xB7 { // MOVZX byte/word [R9 + idx*scale]
				sib := code[pos]
				pos++
				rd := (rexR << 3) | ((m >> 3) & 7)
				base := (rexB << 3) | (sib & 7)
				idx := (rexX << 3) | ((sib >> 3) & 7)
				if !x64AllowedReg(rd) || rd == x64RDI || base != x64R9 || !x64AllowedReg(idx) {
					return fmt.Errorf("%w: pc=%d invalid packed MOVZX SIB", ErrVerifyRejected, start)
				}
				continue
			}
			return fmt.Errorf("%w: pc=%d forbidden packed 0F op %#x", ErrVerifyRejected, start, op2)
		}
		m := code[pos]
		pos++
		mod := m >> 6
		reg := (rexR << 3) | ((m >> 3) & 7)
		rm := (rexB << 3) | (m & 7)
		switch op {
		case 0x01, 0x21, 0x29, 0x31, 0x39, 0x85:
			if mod != 3 || !x64AllowedReg(reg) || !x64AllowedReg(rm) || (op != 0x39 && op != 0x85 && rm == x64RDI) {
				return fmt.Errorf("%w: pc=%d invalid packed ALU", ErrVerifyRejected, start)
			}
		case 0x83, 0xC1:
			if mod != 3 || !x64AllowedReg(rm) || rm == x64RDI {
				return fmt.Errorf("%w: pc=%d invalid packed imm ALU", ErrVerifyRejected, start)
			}
			pos++
		case 0xD3:
			if mod != 3 || !x64AllowedReg(rm) || rm == x64RDI {
				return fmt.Errorf("%w: pc=%d invalid packed shift", ErrVerifyRejected, start)
			}
		case 0x8B, 0x89:
			if mod == 3 {
				if !x64AllowedReg(reg) || !x64AllowedReg(rm) || (op == 0x89 && rm == x64RDI) || (op == 0x8B && reg == x64RDI) {
					return fmt.Errorf("%w: pc=%d invalid packed MOV rr", ErrVerifyRejected, start)
				}
			} else if mod == 2 {
				disp := binary.LittleEndian.Uint32(code[pos : pos+4])
				pos += 4
				if rm != x64RDI || disp >= packedArgsSize || (op == 0x89 && disp < offPOutCnt) {
					return fmt.Errorf("%w: pc=%d invalid packed args disp=%d", ErrVerifyRejected, start, disp)
				}
			} else if mod == 0 && (m&7) == 4 && op == 0x89 {
				sib := code[pos]
				pos++
				base := (rexB << 3) | (sib & 7)
				idx := (rexX << 3) | ((sib >> 3) & 7)
				if base != x64RCX || !x64AllowedReg(idx) || (sib>>6) != 2 {
					return fmt.Errorf("%w: pc=%d invalid packed OutIndices store", ErrVerifyRejected, start)
				}
			} else {
				return fmt.Errorf("%w: pc=%d invalid packed MOV mod=%d", ErrVerifyRejected, start, mod)
			}
		default:
			return fmt.Errorf("%w: pc=%d forbidden packed op %#x", ErrVerifyRejected, start, op)
		}
	}
	if usesAVX2 && (len(code) < 4 || code[len(code)-4] != x64VZeroUpperB0 || code[len(code)-3] != x64VZeroUpperB1 || code[len(code)-2] != x64VZeroUpperB2) {
		return fmt.Errorf("%w: packed AVX2 stream missing mandatory VZEROUPPER before RET", ErrVerifyRejected)
	}
	return nil
}
