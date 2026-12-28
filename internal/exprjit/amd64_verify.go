package exprjit

import (
	"encoding/binary"
	"fmt"
)

// x64AllowedReg reports whether r is in the caller-saved set
// {RAX(0), RCX(1), RDX(2), RSI(6), RDI(7), R8(8), R9(9), R10(10), R11(11)}.
// Excludes RBX(3), RSP(4), RBP(5), R12, R13, R14(g), R15(zero).
func x64AllowedReg(r uint8) bool {
	return r == 0 || r == 1 || r == 2 || r == 6 || r == 7 || (r >= 8 && r <= 11)
}

func isArgsPtrOffset(off uint32) bool {
	return (off >= offCols && off < offOutCount && off%8 == 0) ||
		off == offOutIndices || off == offGroupSums || off == offGroupCounts ||
		off == offSpill || off == offGroupMins || off == offGroupMaxs ||
		off == offBitsetPtr || (off >= offF64Cols && off < offHashKeysPtr && off%8 == 0) ||
		off == offHashKeysPtr || off == offHashSumsPtr || off == offHashCountsPtr ||
		off == offOutI64Ptr || off == offOutF64Ptr || off == offOutNullsPtr || off == offOutBitmaskPtr ||
		(off >= offBitsetSlotsPtr && off < offBitsetSlotsBits && off%8 == 0)
}

type x64InstKind uint8

const (
	x64KindOther x64InstKind = iota
	x64KindJMP
	x64KindJcc
	x64KindVZeroUpper
	x64KindRET
	x64KindMovRR
	x64KindLoadArgs
	x64KindAddRR
	x64KindClobberReg
	x64KindDerefR9
	x64KindDerefSIB
)

type x64Inst struct {
	pc        int
	next      int
	target    int
	kind      x64InstKind
	dst       uint8
	src       uint8
	isPtrLoad bool
	isJL      bool
	isBack    bool
	isAVX2    bool
	clobMask  uint16
}

// VerifyAMD64Code statically decodes and validates every x86-64 / AVX2
// instruction emitted by EmitAMD64, EmitAMD64NoNull, and EmitAMD64AVX2 before
// mapping executable pages.
//
// Enforces:
//   - Strict caller-saved GPR allowlist (no RBX, RSP, RBP, R12, R13, R14/g, R15).
//   - Strict YMM0..YMM7 vector register allowlist (rejects YMM8..YMM15 / XMM8..XMM15).
//   - Mandatory VZEROUPPER (0xC5 0xF8 0x77) immediately before final RET whenever AVX2 is used.
//   - Exact instruction-boundary CFG target validation for every branch.
//   - At most two strictly guarded backward branches (1x or 4x monotone loop advance).
//   - Immutable argsPtr (RDI) and sound abstract pointer-provenance taint proof
//     ensuring every dereferenced base register derives strictly from a batchArgs pointer field.
func VerifyAMD64Code(code []byte) error {
	if len(code) == 0 {
		return fmt.Errorf("%w: empty AMD64 stream", ErrVerifyRejected)
	}
	if code[len(code)-1] != 0xC3 {
		return fmt.Errorf("%w: AMD64 stream must end with RET", ErrVerifyRejected)
	}

	validTarget := make([]bool, len(code))
	offsetToIdx := make([]int, len(code))
	for i := range offsetToIdx {
		offsetToIdx[i] = -1
	}

	var insts []x64Inst
	usesAVX2 := false

	// Track exact monotone loop-advance sequences immediately preceding JL.
	prevLoopInc1 := -1
	prevLoopInc4 := -1
	prevLoopCopy := -1
	prevLoopAdd3 := -1
	var loopCmpsInline [4]int
	validLoopCmps := loopCmpsInline[:0]

	pos := 0
	for pos < len(code)-1 {
		start := pos
		validTarget[start] = true
		offsetToIdx[start] = len(insts)
		b0 := code[pos]

		// VEX2: ONLY VZEROUPPER (0xC5 0xF8 0x77) is permitted.
		if b0 == 0xC5 {
			if pos+3 > len(code)-1 || code[pos+1] != x64VZeroUpperB1 || code[pos+2] != x64VZeroUpperB2 {
				return fmt.Errorf("%w: pc=%d forbidden VEX2 instruction", ErrVerifyRejected, start)
			}
			insts = append(insts, x64Inst{pc: start, next: pos + 3, kind: x64KindVZeroUpper})
			pos += 3
			continue
		}

		// VEX3 (0xC4): strictly whitelisted AVX2 YMM0..YMM7 ops.
		if b0 == 0xC4 {
			if pos+5 > len(code)-1 {
				return fmt.Errorf("%w: pc=%d truncated VEX3 instruction", ErrVerifyRejected, start)
			}
			b1 := code[pos+1]
			b2 := code[pos+2]
			op := code[pos+3]
			m := code[pos+4]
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

			end := pos + 5
			inst := x64Inst{pc: start, kind: x64KindOther, isAVX2: true}

			switch {
			// VMOVDQU ymm, [R9 + idx*8] or VMOVUPD ymm, [R9 + idx*8]
			case (mmmmm == vexMap0F && w == 0 && vvvv == 0 && l == 1 && pp == vexPPF3 && op == 0x6F) ||
				(mmmmm == vexMap0F && w == 0 && vvvv == 0 && l == 1 && pp == vexPP66 && op == 0x10):
				if pos+6 > len(code)-1 {
					return fmt.Errorf("%w: pc=%d truncated VMOVDQU/VMOVUPD", ErrVerifyRejected, start)
				}
				sib := code[pos+5]
				end = pos + 6
				scale := sib >> 6
				idx := (rexX << 3) | ((sib >> 3) & 7)
				base := (rexB << 3) | (sib & 7)
				if mod != 0 || (m&7) != 4 || reg > 7 || base != x64R9 || !x64AllowedReg(idx) || scale != 3 {
					return fmt.Errorf("%w: pc=%d invalid VMOVDQU/VMOVUPD ymm=%d base=R%d idx=R%d scale=%d", ErrVerifyRejected, start, reg, base, idx, scale)
				}
				inst.kind = x64KindDerefSIB
				inst.src = base

			// VBROADCASTSD ymm, xmm
			case mmmmm == vexMap0F38 && w == 0 && vvvv == 0 && l == 1 && pp == vexPP66 && op == 0x19:
				if mod != 3 || reg > 7 || rm > 7 {
					return fmt.Errorf("%w: pc=%d invalid VBROADCASTSD dst=%d src=%d", ErrVerifyRejected, start, reg, rm)
				}

			// VADDPD, VSUBPD, VMULPD, VDIVPD, VXORPD, VANDPD
			case mmmmm == vexMap0F && w == 0 && l == 1 && pp == vexPP66 &&
				(op == 0x58 || op == 0x5C || op == 0x59 || op == 0x5E || op == 0x57 || op == 0x54):
				if mod != 3 || reg > 7 || vvvv > 7 || rm > 7 {
					return fmt.Errorf("%w: pc=%d AVX2 FP uses forbidden YMM (d=%d v=%d m=%d)", ErrVerifyRejected, start, reg, vvvv, rm)
				}

			// VADDSD, VSUBSD, VMULSD, VDIVSD, VSQRTSD
			case mmmmm == vexMap0F && w == 0 && l == 0 && pp == vexPPF2 &&
				(op == 0x58 || op == 0x5C || op == 0x59 || op == 0x5E || op == 0x51):
				if mod != 3 || reg > 7 || vvvv > 7 || rm > 7 {
					return fmt.Errorf("%w: pc=%d scalar FP uses forbidden XMM (d=%d v=%d m=%d)", ErrVerifyRejected, start, reg, vvvv, rm)
				}

			// VCVTTSD2SI r64, xmm
			case mmmmm == vexMap0F && w == 1 && vvvv == 0 && l == 0 && pp == vexPPF2 && op == 0x2C:
				if mod != 3 || !x64AllowedReg(reg) || reg == x64RDI || rm > 7 {
					return fmt.Errorf("%w: pc=%d invalid VCVTTSD2SI (r=R%d xmm=%d)", ErrVerifyRejected, start, reg, rm)
				}
				inst.kind = x64KindClobberReg
				inst.dst = reg
				inst.clobMask = 1 << reg

			// VCMPPD ymm, ymm, ymm, imm8 / VCMPSD xmm, xmm, xmm, imm8
			case mmmmm == vexMap0F && w == 0 && op == 0xC2 && ((l == 1 && pp == vexPP66) || (l == 0 && pp == vexPPF2)):
				if pos+6 > len(code)-1 {
					return fmt.Errorf("%w: pc=%d truncated VCMPPD/VCMPSD", ErrVerifyRejected, start)
				}
				pred := code[pos+5]
				end = pos + 6
				okPred := pred == 0 || pred == 1 || pred == 2 || pred == 4 || pred == 13 || pred == 14
				if mod != 3 || reg > 7 || vvvv > 7 || rm > 7 || !okPred {
					return fmt.Errorf("%w: pc=%d invalid VCMPPD/VCMPSD (d=%d v=%d m=%d pred=%d)", ErrVerifyRejected, start, reg, vvvv, rm, pred)
				}

			// VCVTSI2SD xmm, xmm, r64
			case mmmmm == vexMap0F && w == 1 && l == 0 && pp == vexPPF2 && op == 0x2A:
				if mod != 3 || reg > 7 || vvvv > 7 || !x64AllowedReg(rm) {
					return fmt.Errorf("%w: pc=%d invalid VCVTSI2SD (d=%d v=%d r=R%d)", ErrVerifyRejected, start, reg, vvvv, rm)
				}

			// VEXTRACTF128 xd, ys, imm8
			case mmmmm == vexMap0F3A && w == 0 && vvvv == 0 && l == 1 && pp == vexPP66 && op == 0x19:
				if pos+6 > len(code)-1 {
					return fmt.Errorf("%w: pc=%d truncated VEXTRACTF128", ErrVerifyRejected, start)
				}
				imm := code[pos+5]
				end = pos + 6
				if mod != 3 || reg > 7 || rm > 7 || imm > 1 {
					return fmt.Errorf("%w: pc=%d invalid VEXTRACTF128 (s=%d d=%d imm=%d)", ErrVerifyRejected, start, reg, rm, imm)
				}

			// VMOVQ xmm, r64
			case mmmmm == vexMap0F && w == 1 && vvvv == 0 && l == 0 && pp == vexPP66 && op == 0x6E:
				if mod != 3 || reg > 7 || !x64AllowedReg(rm) {
					return fmt.Errorf("%w: pc=%d invalid VMOVQ xmm=%d r64=R%d", ErrVerifyRejected, start, reg, rm)
				}

			// VMOVQ r64, xmm
			case mmmmm == vexMap0F && w == 1 && vvvv == 0 && l == 0 && pp == vexPP66 && op == 0x7E:
				if mod != 3 || reg > 7 || !x64AllowedReg(rm) || rm == x64RDI {
					return fmt.Errorf("%w: pc=%d invalid VMOVQ r64=R%d xmm=%d", ErrVerifyRejected, start, rm, reg)
				}
				inst.kind = x64KindClobberReg
				inst.dst = rm
				inst.clobMask = 1 << rm

			// VPBROADCASTQ ymm, xmm
			case mmmmm == vexMap0F38 && w == 0 && vvvv == 0 && l == 1 && pp == vexPP66 && op == 0x59:
				if mod != 3 || reg > 7 || rm > 7 {
					return fmt.Errorf("%w: pc=%d invalid VPBROADCASTQ dst=%d src=%d", ErrVerifyRejected, start, reg, rm)
				}

			// VPADDQ, VPSUBQ, VPAND, VPOR, VPXOR
			case mmmmm == vexMap0F && w == 0 && l == 1 && pp == vexPP66 &&
				(op == 0xD4 || op == 0xFB || op == 0xDB || op == 0xEB || op == 0xEF):
				if mod != 3 || reg > 7 || vvvv > 7 || rm > 7 {
					return fmt.Errorf("%w: pc=%d AVX2 ALU uses forbidden YMM (d=%d v=%d m=%d)", ErrVerifyRejected, start, reg, vvvv, rm)
				}

			// VPCMPEQQ, VPCMPGTQ
			case mmmmm == vexMap0F38 && w == 0 && l == 1 && pp == vexPP66 && (op == 0x29 || op == 0x37):
				if mod != 3 || reg > 7 || vvvv > 7 || rm > 7 {
					return fmt.Errorf("%w: pc=%d AVX2 CMP uses forbidden YMM (d=%d v=%d m=%d)", ErrVerifyRejected, start, reg, vvvv, rm)
				}

			// VPBLENDVB yd, yn, ym, imm8[7:4]
			case mmmmm == vexMap0F3A && w == 0 && l == 1 && pp == vexPP66 && op == 0x4C:
				if pos+6 > len(code)-1 {
					return fmt.Errorf("%w: pc=%d truncated VPBLENDVB", ErrVerifyRejected, start)
				}
				imm := code[pos+5]
				end = pos + 6
				mask := imm >> 4
				if mod != 3 || reg > 7 || vvvv > 7 || rm > 7 || mask > 7 || (imm&0x0F) != 0 {
					return fmt.Errorf("%w: pc=%d invalid VPBLENDVB (d=%d v=%d m=%d mask=%d)", ErrVerifyRejected, start, reg, vvvv, rm, mask)
				}

			// VEXTRACTI128 xd, ys, imm8
			case mmmmm == vexMap0F3A && w == 0 && vvvv == 0 && l == 1 && pp == vexPP66 && op == 0x39:
				if pos+6 > len(code)-1 {
					return fmt.Errorf("%w: pc=%d truncated VEXTRACTI128", ErrVerifyRejected, start)
				}
				imm := code[pos+5]
				end = pos + 6
				if mod != 3 || reg > 7 || rm > 7 || imm > 1 {
					return fmt.Errorf("%w: pc=%d invalid VEXTRACTI128 (s=%d d=%d imm=%d)", ErrVerifyRejected, start, reg, rm, imm)
				}

			// VPUNPCKHQDQ xd, xn, xm
			case mmmmm == vexMap0F && w == 0 && l == 0 && pp == vexPP66 && op == 0x6D:
				if mod != 3 || reg > 7 || vvvv > 7 || rm > 7 {
					return fmt.Errorf("%w: pc=%d invalid VPUNPCKHQDQ (d=%d v=%d m=%d)", ErrVerifyRejected, start, reg, vvvv, rm)
				}

			default:
				return fmt.Errorf("%w: pc=%d forbidden VEX3 opcode map=%d L=%d W=%d pp=%d op=%#02x", ErrVerifyRejected, start, mmmmm, l, w, pp, op)
			}

			inst.next = end
			insts = append(insts, inst)
			pos = end
			continue
		}

		// Unconditional rel32 JMP (E9)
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

		// Conditional rel32 Jcc (0F 80..8F)
		if b0 == 0x0F && pos+6 <= len(code) && code[pos+1] >= 0x80 && code[pos+1] <= 0x8F {
			rel := int32(binary.LittleEndian.Uint32(code[pos+2 : pos+6]))
			t := pos + 6 + int(rel)
			if t < 0 || t >= len(code) {
				return fmt.Errorf("%w: pc=%d out-of-bounds Jcc target %d", ErrVerifyRejected, start, t)
			}
			isJL := code[pos+1] == 0x80|x64CondL
			insts = append(insts, x64Inst{
				pc:     start,
				next:   pos + 6,
				target: t,
				kind:   x64KindJcc,
				isJL:   isJL,
				isBack: t <= start,
			})
			pos += 6
			continue
		}

		// Reject any embedded RET before end of stream (and any non-REX forbidden op).
		if b0 < 0x40 || b0 > 0x4F {
			return fmt.Errorf("%w: pc=%d forbidden/unexpected AMD64 byte %#02x", ErrVerifyRejected, start, b0)
		}
		rexR := (b0 >> 2) & 1
		rexX := (b0 >> 1) & 1
		rexB := b0 & 1
		pos++
		if pos >= len(code)-1 {
			return fmt.Errorf("%w: pc=%d truncated REX instruction", ErrVerifyRejected, start)
		}
		op := code[pos]
		pos++

		// mov rd, imm64 (REX.W + B8..BF + imm64)
		if op >= 0xB8 && op <= 0xBF {
			rd := (rexB << 3) | (op - 0xB8)
			if !x64AllowedReg(rd) || rd == x64RDI {
				return fmt.Errorf("%w: pc=%d forbidden mov imm64 dst R%d", ErrVerifyRejected, start, rd)
			}
			if pos+8 > len(code)-1 {
				return fmt.Errorf("%w: pc=%d truncated mov imm64", ErrVerifyRejected, start)
			}
			insts = append(insts, x64Inst{pc: start, next: pos + 8, kind: x64KindClobberReg, dst: rd, clobMask: 1 << rd})
			pos += 8
			continue
		}

		// Two-byte opcode (0F xx)
		if op == 0x0F {
			if pos+2 > len(code)-1 {
				return fmt.Errorf("%w: pc=%d truncated 0F opcode", ErrVerifyRejected, start)
			}
			op2 := code[pos]
			mod := code[pos+1] >> 6
			reg := (rexR << 3) | ((code[pos+1] >> 3) & 7)
			rm := (rexB << 3) | (code[pos+1] & 7)
			pos += 2
			if mod != 3 || !x64AllowedReg(reg) || !x64AllowedReg(rm) {
				return fmt.Errorf("%w: pc=%d invalid 0F modrm reg=R%d rm=R%d mod=%d", ErrVerifyRejected, start, reg, rm, mod)
			}
			var clob uint16
			switch {
			case op2 == 0xAF || (op2 >= 0x40 && op2 <= 0x4F) || op2 == 0xB6:
				if reg == x64RDI {
					return fmt.Errorf("%w: pc=%d writes immutable argsPtr RDI", ErrVerifyRejected, start)
				}
				clob = 1 << reg
			case op2 >= 0x90 && op2 <= 0x9F:
				if rm == x64RDI {
					return fmt.Errorf("%w: pc=%d SETcc writes immutable argsPtr RDI", ErrVerifyRejected, start)
				}
				clob = 1 << rm
			default:
				return fmt.Errorf("%w: pc=%d forbidden 0F opcode %#02x", ErrVerifyRejected, start, op2)
			}
			insts = append(insts, x64Inst{pc: start, next: pos, kind: x64KindClobberReg, clobMask: clob})
			continue
		}

		// Single-byte ModRM opcodes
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
		case 0x01, 0x09, 0x21, 0x29, 0x31, 0x39, 0x85: // ADD/OR/AND/SUB/XOR/CMP/TEST r,r
			if mod != 3 || !x64AllowedReg(reg) || !x64AllowedReg(rm) {
				return fmt.Errorf("%w: pc=%d invalid ALU reg/mod", ErrVerifyRejected, start)
			}
			if op != 0x39 && op != 0x85 && rm == x64RDI {
				return fmt.Errorf("%w: pc=%d ALU writes immutable argsPtr RDI", ErrVerifyRejected, start)
			}
			if op == 0x01 {
				inst.kind = x64KindAddRR
				inst.dst, inst.src = rm, reg
			} else if op != 0x39 && op != 0x85 {
				inst.kind = x64KindClobberReg
				inst.clobMask = 1 << rm
			}
			if op == 0x39 && rm == x64RSI && reg == x64R8 && prevLoopInc1 == start-4 {
				validLoopCmps = append(validLoopCmps, start)
			}
			if op == 0x39 && rm == x64R9 && reg == x64R8 && prevLoopAdd3 == start-4 && prevLoopCopy == start-7 && prevLoopInc4 == start-11 {
				validLoopCmps = append(validLoopCmps, start)
			}
		case 0x83: // ADD rm, imm8 (1x or 4x loop step, or +3 bound check)
			if mod != 3 || ((m>>3)&7) != 0 || !x64AllowedReg(rm) || rm == x64RDI || pos >= len(code)-1 {
				return fmt.Errorf("%w: pc=%d invalid 0x83 op", ErrVerifyRejected, start)
			}
			imm := code[pos]
			pos++
			if rm == x64RSI && imm == 1 {
				prevLoopInc1 = start
			} else if rm == x64RSI && imm == 4 {
				prevLoopInc4 = start
			} else if rm == x64R9 && imm == 3 {
				prevLoopAdd3 = start
			}
			// Adding a small constant preserves pointer safety only if not forging a ptr.
			// For scalar counters it is harmless; mark clobber for safety.
			inst.kind = x64KindClobberReg
			inst.clobMask = 1 << rm
		case 0xC1: // SHL/SHR/SAR rm, imm8
			sub := (m >> 3) & 7
			if mod != 3 || (sub != 4 && sub != 5 && sub != 7) || !x64AllowedReg(rm) || rm == x64RDI || pos >= len(code)-1 {
				return fmt.Errorf("%w: pc=%d invalid 0xC1 shift", ErrVerifyRejected, start)
			}
			pos++
			inst.kind = x64KindClobberReg
			inst.clobMask = 1 << rm
		case 0xD3: // SHL/SHR/SAR rm, CL
			sub := (m >> 3) & 7
			if mod != 3 || (sub != 4 && sub != 5 && sub != 7) || !x64AllowedReg(rm) || rm == x64RDI {
				return fmt.Errorf("%w: pc=%d invalid 0xD3 shift", ErrVerifyRejected, start)
			}
			inst.kind = x64KindClobberReg
			inst.clobMask = 1 << rm
		case 0xF7: // NEG rm (/3) or signed IMUL rm (/5 -> RDX:RAX)
			sub := (m >> 3) & 7
			if mod != 3 || (sub != 3 && sub != 5) || !x64AllowedReg(rm) || rm == x64RDI {
				return fmt.Errorf("%w: pc=%d invalid 0xF7 op", ErrVerifyRejected, start)
			}
			inst.kind = x64KindClobberReg
			if sub == 3 {
				inst.clobMask = 1 << rm
			} else {
				inst.clobMask = (1 << x64RAX) | (1 << x64RDX)
			}
		case 0x8B, 0x89: // MOV load / store
			if !x64AllowedReg(reg) {
				return fmt.Errorf("%w: pc=%d forbidden MOV reg R%d", ErrVerifyRejected, start, reg)
			}
			if mod == 3 {
				if !x64AllowedReg(rm) || (op == 0x89 && rm == x64RDI) {
					return fmt.Errorf("%w: pc=%d forbidden MOV rm R%d", ErrVerifyRejected, start, rm)
				}
				if op == 0x8B && reg == x64RDI {
					return fmt.Errorf("%w: pc=%d MOV writes immutable argsPtr RDI", ErrVerifyRejected, start)
				}
				inst.kind = x64KindMovRR
				if op == 0x8B {
					inst.dst, inst.src = reg, rm
				} else {
					inst.dst, inst.src = rm, reg
					if rm == x64R9 && reg == x64RSI {
						prevLoopCopy = start
					}
				}
			} else if mod == 2 {
				if !x64AllowedReg(rm) || pos+4 > len(code)-1 {
					return fmt.Errorf("%w: pc=%d invalid MOV disp32", ErrVerifyRejected, start)
				}
				disp := binary.LittleEndian.Uint32(code[pos : pos+4])
				pos += 4
				if rm == x64RDI {
					if disp >= batchArgsSize || (op == 0x89 && disp < offOutCount) {
						return fmt.Errorf("%w: pc=%d forbidden argsPtr disp %d", ErrVerifyRejected, start, disp)
					}
					if op == 0x8B {
						inst.kind = x64KindLoadArgs
						inst.dst = reg
						inst.isPtrLoad = isArgsPtrOffset(disp)
					}
				} else if rm == x64R9 {
					inst.kind = x64KindDerefR9
					inst.src = x64R9
					if op == 0x8B {
						inst.dst = reg
						inst.clobMask = 1 << reg
					}
				} else {
					return fmt.Errorf("%w: pc=%d forbidden disp base R%d", ErrVerifyRejected, start, rm)
				}
				if op == 0x8B && reg == x64RDI {
					return fmt.Errorf("%w: pc=%d load into immutable argsPtr RDI", ErrVerifyRejected, start)
				}
			} else if mod == 0 && (m&7) == 4 {
				if pos >= len(code)-1 {
					return fmt.Errorf("%w: pc=%d missing SIB byte", ErrVerifyRejected, start)
				}
				sib := code[pos]
				pos++
				base := (rexB << 3) | (sib & 7)
				idx := (rexX << 3) | ((sib >> 3) & 7)
				scale := sib >> 6
				if base != x64R9 || !x64AllowedReg(idx) || (scale != 2 && scale != 3) {
					return fmt.Errorf("%w: pc=%d forbidden SIB base=R%d idx=R%d scale=%d", ErrVerifyRejected, start, base, idx, scale)
				}
				if op == 0x8B && reg == x64RDI {
					return fmt.Errorf("%w: pc=%d SIB load into RDI", ErrVerifyRejected, start)
				}
				inst.kind = x64KindDerefSIB
				inst.src = base
				if op == 0x8B {
					inst.dst = reg
					inst.clobMask = 1 << reg
				}
			} else {
				return fmt.Errorf("%w: pc=%d unsupported MOV mod=%d", ErrVerifyRejected, start, mod)
			}
		default:
			return fmt.Errorf("%w: pc=%d forbidden AMD64 opcode %#02x", ErrVerifyRejected, start, op)
		}
		inst.next = pos
		insts = append(insts, inst)
	}

	// Mandatory VZEROUPPER immediately before the single final RET whenever AVX2 is used.
	if usesAVX2 {
		if len(code) < 4 ||
			code[len(code)-4] != x64VZeroUpperB0 ||
			code[len(code)-3] != x64VZeroUpperB1 ||
			code[len(code)-2] != x64VZeroUpperB2 {
			return fmt.Errorf("%w: AVX2 stream missing mandatory VZEROUPPER before RET", ErrVerifyRejected)
		}
	}

	// Verify exact instruction-boundary CFG targets and bounded guarded loops.
	retPC := len(code) - 1
	backCount := 0
	for _, ins := range insts {
		if ins.kind != x64KindJMP && ins.kind != x64KindJcc {
			continue
		}
		if ins.target != retPC && (ins.target >= len(validTarget) || !validTarget[ins.target]) {
			return fmt.Errorf("%w: pc=%d branch target %d not on instruction boundary", ErrVerifyRejected, ins.pc, ins.target)
		}
		if ins.isBack {
			backCount++
			isValidCmp := false
			for _, pc := range validLoopCmps {
				if pc == ins.pc-3 {
					isValidCmp = true
					break
				}
			}
			if backCount > 2 || !ins.isJL || !isValidCmp {
				return fmt.Errorf("%w: pc=%d unguarded or excessive backward branch", ErrVerifyRejected, ins.pc)
			}
		}
	}

	// Sound forward abstract pointer-provenance fixpoint across all reachable paths.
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
					pDst := (m & (1 << ins.dst)) != 0
					pSrc := (m & (1 << ins.src)) != 0
					if pDst != pSrc {
						m |= 1 << ins.dst
					} else {
						m &^= 1 << ins.dst
					}
				case x64KindClobberReg:
					m &^= ins.clobMask
				case x64KindDerefR9, x64KindDerefSIB:
					m &^= ins.clobMask
				}
				propagate := func(off int) {
					if off == retPC {
						return
					}
					ti := offsetToIdx[off]
					if ti < 0 {
						return
					}
					if !visited[ti] {
						visited[ti] = true
						inMask[ti] = m
						changed = true
					} else if nm := inMask[ti] & m; nm != inMask[ti] {
						inMask[ti] = nm
						changed = true
					}
				}
				switch ins.kind {
				case x64KindJMP:
					propagate(ins.target)
				case x64KindJcc:
					propagate(ins.next)
					propagate(ins.target)
				default:
					propagate(ins.next)
				}
			}
		}
		for i, ins := range insts {
			if !visited[i] {
				continue
			}
			if (ins.kind == x64KindDerefR9 || ins.kind == x64KindDerefSIB) && (inMask[i]&(1<<ins.src)) == 0 {
				return fmt.Errorf("%w: pc=%d dereferences untrusted/non-pointer base R%d", ErrVerifyRejected, ins.pc, ins.src)
			}
		}
	}
	return nil
}
