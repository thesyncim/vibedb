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

// VerifyAMD64Code statically decodes and validates every x86-64 instruction
// emitted by EmitAMD64 before mprotect(PROT_READ|PROT_EXEC).
// Rejects SYSCALL/INT/CALL/indirect JMP, forbidden register writes, out-of-bounds
// branches, multiple or unguarded backward branches, and missing final RET (0xC3).
func VerifyAMD64Code(code []byte) error {
	if len(code) == 0 {
		return fmt.Errorf("%w: empty AMD64 stream", ErrVerifyRejected)
	}
	if code[len(code)-1] != 0xC3 {
		return fmt.Errorf("%w: AMD64 stream must end with RET", ErrVerifyRejected)
	}

	// Collect all instruction start offsets so branch targets must land on valid boundaries.
	validTarget := make([]bool, len(code))
	type branchCheck struct {
		pc     int
		target int
		isJL   bool
		isBack bool
	}
	var branches []branchCheck
	prevLoopInc := -1
	validLoopCmps := make(map[int]bool, 4)

	pos := 0
	for pos < len(code)-1 {
		start := pos
		validTarget[start] = true
		b0 := code[pos]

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
			branches = append(branches, branchCheck{pc: start, target: t})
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
			branches = append(branches, branchCheck{pc: start, target: t, isJL: isJL, isBack: t <= start})
			pos += 6
			continue
		}

		// All other emitted instructions carry a REX prefix (0x40..0x4F).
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
			switch {
			case op2 == 0xAF || (op2 >= 0x40 && op2 <= 0x4F) || op2 == 0xB6:
				if reg == x64RDI {
					return fmt.Errorf("%w: pc=%d writes immutable argsPtr RDI", ErrVerifyRejected, start)
				}
			case op2 >= 0x90 && op2 <= 0x9F:
				if rm == x64RDI {
					return fmt.Errorf("%w: pc=%d SETcc writes immutable argsPtr RDI", ErrVerifyRejected, start)
				}
			default:
				return fmt.Errorf("%w: pc=%d forbidden 0F opcode %#02x", ErrVerifyRejected, start, op2)
			}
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

		switch op {
		case 0x01, 0x09, 0x21, 0x29, 0x31, 0x39, 0x85: // ADD/OR/AND/SUB/XOR/CMP/TEST r,r
			if mod != 3 || !x64AllowedReg(reg) || !x64AllowedReg(rm) {
				return fmt.Errorf("%w: pc=%d invalid ALU reg/mod", ErrVerifyRejected, start)
			}
			if op != 0x39 && op != 0x85 && rm == x64RDI {
				return fmt.Errorf("%w: pc=%d ALU writes immutable argsPtr RDI", ErrVerifyRejected, start)
			}
			if op == 0x39 && rm == x64RSI && reg == x64R8 && prevLoopInc == start-4 {
				validLoopCmps[start] = true
			}
		case 0x83: // ADD rm, imm8 (only used for +1)
			if mod != 3 || ((m>>3)&7) != 0 || !x64AllowedReg(rm) || rm == x64RDI || pos >= len(code)-1 {
				return fmt.Errorf("%w: pc=%d invalid 0x83 op", ErrVerifyRejected, start)
			}
			imm := code[pos]
			pos++
			if rm == x64RSI && imm == 1 {
				prevLoopInc = start
			}
		case 0xC1: // SHL/SHR/SAR rm, imm8
			sub := (m >> 3) & 7
			if mod != 3 || (sub != 4 && sub != 5 && sub != 7) || !x64AllowedReg(rm) || rm == x64RDI || pos >= len(code)-1 {
				return fmt.Errorf("%w: pc=%d invalid 0xC1 shift", ErrVerifyRejected, start)
			}
			pos++
		case 0xD3: // SHL/SHR/SAR rm, CL
			sub := (m >> 3) & 7
			if mod != 3 || (sub != 4 && sub != 5 && sub != 7) || !x64AllowedReg(rm) || rm == x64RDI {
				return fmt.Errorf("%w: pc=%d invalid 0xD3 shift", ErrVerifyRejected, start)
			}
		case 0xF7: // NEG rm (/3) or signed IMUL rm (/5 -> RDX:RAX)
			sub := (m >> 3) & 7
			if mod != 3 || (sub != 3 && sub != 5) || !x64AllowedReg(rm) || rm == x64RDI {
				return fmt.Errorf("%w: pc=%d invalid 0xF7 op", ErrVerifyRejected, start)
			}
		case 0x8B, 0x89: // MOV load / store
			if !x64AllowedReg(reg) {
				return fmt.Errorf("%w: pc=%d forbidden MOV reg R%d", ErrVerifyRejected, start, reg)
			}
			if mod == 3 {
				if !x64AllowedReg(rm) || (op == 0x89 && rm == x64RDI) {
					return fmt.Errorf("%w: pc=%d forbidden MOV rm R%d", ErrVerifyRejected, start, rm)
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
				} else if rm != x64R9 {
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
			} else {
				return fmt.Errorf("%w: pc=%d unsupported MOV mod=%d", ErrVerifyRejected, start, mod)
			}
		default:
			return fmt.Errorf("%w: pc=%d forbidden AMD64 opcode %#02x", ErrVerifyRejected, start, op)
		}
	}

	backCount := 0
	for _, br := range branches {
		if br.target < len(validTarget) && !validTarget[br.target] && br.target != len(code)-1 {
			return fmt.Errorf("%w: pc=%d branch target %d not on instruction boundary", ErrVerifyRejected, br.pc, br.target)
		}
		if br.isBack {
			backCount++
			if backCount > 2 || !br.isJL || !validLoopCmps[br.pc-3] {
				return fmt.Errorf("%w: pc=%d unguarded or excessive backward branch", ErrVerifyRejected, br.pc)
			}
		}
	}
	return nil
}
