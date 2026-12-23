package exprjit

import "fmt"

// rvAllowedWriteReg reports whether r is strictly in the caller-saved writable
// register set {T0..T2 (X5..X7), A1..A7 (X11..X17), T3..T6 (X28..X31)}.
// Rejects X0(zero), X1(ra), X2(sp), X3(gp), X4(tp), X8..X9(s0..s1),
// X10(a0 immutable argsPtr), X18..X26(s2..s10), and X27(Go g register).
func rvAllowedWriteReg(r uint32) bool {
	return (r >= 5 && r <= 7) || (r >= 11 && r <= 17) || (r >= 28 && r <= 31)
}

func rvAllowedReadReg(r uint32) bool {
	return r == 0 || r == 10 || rvAllowedWriteReg(r)
}

// VerifyRISCV64Code statically validates every 32-bit RV64IM instruction word
// emitted by EmitRISCV64 and EmitRISCV64NoNull before mapping executable pages.
//
// Enforces:
//   - Strict caller-saved allowlist (rejects X2/sp, X1/ra, X8..X9, X18..X26, X27/Go g).
//   - Immutable argsPtr (A0 / X10).
//   - Zero ECALL, EBREAK, CSRR*, JAL, indirect JALR, or non-final RET.
//   - At most TWO strictly guarded backward branches (4x-unrolled main loop
//     ADDI A1,A1,4; ADDI T0,A1,3; BLT T0,A2 plus 1x scalar tail loop
//     ADDI A1,A1,1; BLT A1,A2).
//   - Sound abstract pointer-provenance taint proof ensuring every dereference
//     base register derives strictly from a batchArgs pointer field.
func VerifyRISCV64Code(words []uint32) error {
	if len(words) == 0 {
		return fmt.Errorf("%w: empty RV64IM stream", ErrVerifyRejected)
	}
	if words[len(words)-1] != rvRET {
		return fmt.Errorf("%w: RV64IM stream must end with JALR x0, x1, 0 (RET)", ErrVerifyRejected)
	}

	type rvEffect struct {
		rd        uint32
		rs1, rs2  uint32
		isPtrLoad bool
		isAddPtr  bool
		isMovPtr  bool
		derefBase uint32
		hasDeref  bool
		isBranch  bool
		isUncond  bool
		target    int
		clobMask  uint32
	}
	effects := make([]rvEffect, len(words)-1)

	wantInc1 := rvI(rvOpImm, 0, rvA1, rvA1, 1)
	wantInc4 := rvI(rvOpImm, 0, rvA1, rvA1, 4)
	wantAdd3 := rvI(rvOpImm, 0, rvT0, rvA1, 3)

	backCount := 0
	for i := range len(words) - 1 {
		w := words[i]
		opcode := w & 0x7F
		rd := (w >> 7) & 0x1F
		funct3 := (w >> 12) & 0x7
		rs1 := (w >> 15) & 0x1F
		rs2 := (w >> 20) & 0x1F
		funct7 := (w >> 25) & 0x7F
		var ef rvEffect

		switch opcode {
		case rvOpLUI:
			if !rvAllowedWriteReg(rd) {
				return fmt.Errorf("%w: pc=%d LUI forbidden rd=X%d", ErrVerifyRejected, i, rd)
			}
			ef.clobMask = 1 << rd
		case rvOpImm:
			if !rvAllowedWriteReg(rd) || !rvAllowedReadReg(rs1) {
				return fmt.Errorf("%w: pc=%d OP-IMM forbidden reg rd=X%d rs1=X%d", ErrVerifyRejected, i, rd, rs1)
			}
			switch funct3 {
			case 0, 3, 4, 7:
				if funct3 == 0 && (int32(w)>>20) == 0 {
					ef.isMovPtr = true
					ef.rd, ef.rs1 = rd, rs1
				} else {
					ef.clobMask = 1 << rd
				}
			case 1, 5:
				top := (w >> 26) & 0x3F
				if top != 0 && !(funct3 == 5 && top == 0x10) {
					return fmt.Errorf("%w: pc=%d OP-IMM shift invalid upper bits", ErrVerifyRejected, i)
				}
				ef.clobMask = 1 << rd
			default:
				return fmt.Errorf("%w: pc=%d OP-IMM forbidden funct3=%d", ErrVerifyRejected, i, funct3)
			}
		case rvOpImmW:
			if funct3 != 0 || !rvAllowedWriteReg(rd) || !rvAllowedReadReg(rs1) {
				return fmt.Errorf("%w: pc=%d ADDIW invalid", ErrVerifyRejected, i)
			}
			ef.clobMask = 1 << rd
		case rvOpReg:
			if !rvAllowedWriteReg(rd) || !rvAllowedReadReg(rs1) || !rvAllowedReadReg(rs2) {
				return fmt.Errorf("%w: pc=%d OP forbidden reg rd=X%d rs1=X%d rs2=X%d", ErrVerifyRejected, i, rd, rs1, rs2)
			}
			ok := (funct7 == 0x00 && funct3 <= 7) ||
				(funct7 == 0x20 && (funct3 == 0 || funct3 == 5)) ||
				(funct7 == 0x01 && (funct3 == 0 || funct3 == 1))
			if !ok {
				return fmt.Errorf("%w: pc=%d OP forbidden funct7=%#x funct3=%d", ErrVerifyRejected, i, funct7, funct3)
			}
			if funct7 == 0x00 && funct3 == 0 {
				ef.isAddPtr = true
				ef.rd, ef.rs1, ef.rs2 = rd, rs1, rs2
			} else {
				ef.clobMask = 1 << rd
			}
		case rvOpLoad:
			if funct3 != 3 || !rvAllowedWriteReg(rd) || (rs1 != rvA0 && rs1 != rvA5 && rs1 != rvA6) {
				return fmt.Errorf("%w: pc=%d LD invalid rd=X%d rs1=X%d funct3=%d", ErrVerifyRejected, i, rd, rs1, funct3)
			}
			if rs1 == rvA0 {
				imm := int32(w) >> 20
				if imm < 0 || imm >= batchArgsSize {
					return fmt.Errorf("%w: pc=%d LD argsPtr out of bounds %d", ErrVerifyRejected, i, imm)
				}
				if isArgsPtrOffset(uint32(imm)) {
					ef.isPtrLoad = true
					ef.rd = rd
				} else {
					ef.clobMask = 1 << rd
				}
			} else {
				ef.hasDeref = true
				ef.derefBase = rs1
				ef.clobMask = 1 << rd
			}
		case rvOpStore:
			if (funct3 != 2 && funct3 != 3) || (rs1 != rvA0 && rs1 != rvA5 && rs1 != rvA6) || !rvAllowedReadReg(rs2) {
				return fmt.Errorf("%w: pc=%d ST invalid rs1=X%d rs2=X%d funct3=%d", ErrVerifyRejected, i, rs1, rs2, funct3)
			}
			if rs1 == rvA0 {
				imm := int32(((w>>25)&0x7F)<<5 | ((w >> 7) & 0x1F))
				if imm >= 2048 {
					imm -= 4096
				}
				if imm < offOutCount || imm >= batchArgsSize {
					return fmt.Errorf("%w: pc=%d ST argsPtr immutable/oob %d", ErrVerifyRejected, i, imm)
				}
			} else {
				ef.hasDeref = true
				ef.derefBase = rs1
			}
		case rvOpBranch:
			// Allow BEQ(0), BNE(1), BLT(4), BGE(5), BGEU(7).
			if funct3 != 0 && funct3 != 1 && funct3 != 4 && funct3 != 5 && funct3 != 7 {
				return fmt.Errorf("%w: pc=%d branch forbidden funct3=%d", ErrVerifyRejected, i, funct3)
			}
			if !rvAllowedReadReg(rs1) || !rvAllowedReadReg(rs2) {
				return fmt.Errorf("%w: pc=%d branch forbidden reg rs1=X%d rs2=X%d", ErrVerifyRejected, i, rs1, rs2)
			}
			imm := int32(((w>>31)&1)<<12 | ((w>>7)&1)<<11 | ((w>>25)&0x3F)<<5 | ((w>>8)&0xF)<<1)
			if imm&0x1000 != 0 {
				imm |= ^int32(0x1FFF)
			}
			target := i + int(imm)/4
			if target < 0 || target >= len(words) {
				return fmt.Errorf("%w: pc=%d branch out of bounds target=%d", ErrVerifyRejected, i, target)
			}
			if target <= i {
				backCount++
				isScalarLoop := funct3 == 4 && rs1 == rvA1 && rs2 == rvA2 && i >= 1 && words[i-1] == wantInc1
				isUnrollLoop := funct3 == 4 && rs1 == rvT0 && rs2 == rvA2 && i >= 2 && words[i-1] == wantAdd3 && words[i-2] == wantInc4
				if backCount > 2 || (!isScalarLoop && !isUnrollLoop) {
					return fmt.Errorf("%w: pc=%d unguarded or excessive backward branch", ErrVerifyRejected, i)
				}
			}
			ef.isBranch = true
			ef.isUncond = funct3 == 0 && rs1 == rvZero && rs2 == rvZero
			ef.target = target
		case rvOpFP:
			// Strictly whitelisted RV64D caller-saved FP ops (F0..F7 only).
			switch funct7 {
			case 0x01, 0x05, 0x09, 0x0D: // FADD/FSUB/FMUL/FDIV.D
				if funct3 != 7 || rd > 7 || rs1 > 7 || rs2 > 7 {
					return fmt.Errorf("%w: pc=%d RV64D ALU forbidden reg/rm", ErrVerifyRejected, i)
				}
			case 0x2D: // FSQRT.D (rs2 == 0, F0..F7)
				if funct3 != 7 || rs2 != 0 || rd > 7 || rs1 > 7 {
					return fmt.Errorf("%w: pc=%d RV64D FSQRT.D invalid", ErrVerifyRejected, i)
				}
			case 0x61: // FCVT.L.D RTZ (reads F0..F7, writes GPR rd)
				if funct3 != 1 || rs2 != 2 || !rvAllowedWriteReg(rd) || rs1 > 7 {
					return fmt.Errorf("%w: pc=%d RV64D FCVT.L.D invalid", ErrVerifyRejected, i)
				}
				ef.clobMask = 1 << rd
			case 0x51: // FEQ/FLT/FLE.D (writes GPR rd)
				if funct3 > 2 || !rvAllowedWriteReg(rd) || rs1 > 7 || rs2 > 7 {
					return fmt.Errorf("%w: pc=%d RV64D CMP forbidden reg/rm", ErrVerifyRejected, i)
				}
				ef.clobMask = 1 << rd
			case 0x69: // FCVT.D.L (reads GPR rs1, writes F0..F7)
				if funct3 != 7 || rs2 != 2 || rd > 7 || !rvAllowedReadReg(rs1) {
					return fmt.Errorf("%w: pc=%d RV64D FCVT.D.L invalid", ErrVerifyRejected, i)
				}
			case 0x79: // FMV.D.X (reads GPR rs1, writes F0..F7)
				if funct3 != 0 || rs2 != 0 || rd > 7 || !rvAllowedReadReg(rs1) {
					return fmt.Errorf("%w: pc=%d RV64D FMV.D.X invalid", ErrVerifyRejected, i)
				}
			case 0x71: // FMV.X.D (reads F0..F7, writes GPR rd)
				if funct3 != 0 || rs2 != 0 || !rvAllowedWriteReg(rd) || rs1 > 7 {
					return fmt.Errorf("%w: pc=%d RV64D FMV.X.D invalid", ErrVerifyRejected, i)
				}
				ef.clobMask = 1 << rd
			default:
				return fmt.Errorf("%w: pc=%d forbidden RV64D funct7=%#x", ErrVerifyRejected, i, funct7)
			}
		default:
			return fmt.Errorf("%w: pc=%d forbidden RV64IM opcode %#02x word=%#08x", ErrVerifyRejected, i, opcode, w)
		}
		effects[i] = ef
	}

	// Sound forward abstract pointer-provenance fixpoint across all reachable paths.
	if len(effects) > 0 {
		retPC := len(words) - 1
		inMask := make([]uint32, len(effects))
		visited := make([]bool, len(effects))
		visited[0] = true
		changed := true
		for iter := 0; changed && iter < 64; iter++ {
			changed = false
			for pc, ef := range effects {
				if !visited[pc] {
					continue
				}
				m := inMask[pc]
				switch {
				case ef.isPtrLoad:
					m |= 1 << ef.rd
				case ef.isMovPtr:
					if (m & (1 << ef.rs1)) != 0 {
						m |= 1 << ef.rd
					} else {
						m &^= 1 << ef.rd
					}
				case ef.isAddPtr:
					p1 := (m & (1 << ef.rs1)) != 0
					p2 := (m & (1 << ef.rs2)) != 0
					if p1 != p2 {
						m |= 1 << ef.rd
					} else {
						m &^= 1 << ef.rd
					}
				case ef.clobMask != 0:
					m &^= ef.clobMask
				}
				propagate := func(t int) {
					if t == retPC || t >= len(effects) {
						return
					}
					if !visited[t] {
						visited[t] = true
						inMask[t] = m
						changed = true
					} else if nm := inMask[t] & m; nm != inMask[t] {
						inMask[t] = nm
						changed = true
					}
				}
				if ef.isUncond {
					propagate(ef.target)
				} else if ef.isBranch {
					propagate(pc + 1)
					propagate(ef.target)
				} else {
					propagate(pc + 1)
				}
			}
		}
		for pc, ef := range effects {
			if !visited[pc] {
				continue
			}
			if ef.hasDeref && (inMask[pc]&(1<<ef.derefBase)) == 0 {
				return fmt.Errorf("%w: pc=%d dereferences untrusted/non-pointer base X%d", ErrVerifyRejected, pc, ef.derefBase)
			}
		}
	}
	return nil
}
