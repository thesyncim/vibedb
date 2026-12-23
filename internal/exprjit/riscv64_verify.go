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
// emitted by EmitRISCV64 before mprotect(PROT_READ|PROT_EXEC).
// Rejects ECALL, EBREAK, CSRR*, JAL, indirect JALR, non-final RET, writes to
// callee-saved/reserved registers (incl. Go g register X27), out-of-bounds
// branches, and unguarded or multiple backward branches.
func VerifyRISCV64Code(words []uint32) error {
	if len(words) == 0 {
		return fmt.Errorf("%w: empty RV64IM stream", ErrVerifyRejected)
	}
	if words[len(words)-1] != rvRET {
		return fmt.Errorf("%w: RV64IM stream must end with JALR x0, x1, 0 (RET)", ErrVerifyRejected)
	}

	backCount := 0
	for i := range len(words) - 1 {
		w := words[i]
		opcode := w & 0x7F
		rd := (w >> 7) & 0x1F
		funct3 := (w >> 12) & 0x7
		rs1 := (w >> 15) & 0x1F
		rs2 := (w >> 20) & 0x1F
		funct7 := (w >> 25) & 0x7F

		switch opcode {
		case rvOpLUI:
			if !rvAllowedWriteReg(rd) {
				return fmt.Errorf("%w: pc=%d LUI forbidden rd=X%d", ErrVerifyRejected, i, rd)
			}
		case rvOpImm:
			if !rvAllowedWriteReg(rd) || !rvAllowedReadReg(rs1) {
				return fmt.Errorf("%w: pc=%d OP-IMM forbidden reg rd=X%d rs1=X%d", ErrVerifyRejected, i, rd, rs1)
			}
			// Allow ADDI(0), SLTIU(3), XORI(4), ANDI(7), SLLI(1), SRLI(5).
			switch funct3 {
			case 0, 3, 4, 7:
			case 1, 5:
				top := (w >> 26) & 0x3F
				if top != 0 && !(funct3 == 5 && top == 0x10) { // allow SRAI (funct7/6 = 0x10)
					return fmt.Errorf("%w: pc=%d OP-IMM shift invalid upper bits", ErrVerifyRejected, i)
				}
			default:
				return fmt.Errorf("%w: pc=%d OP-IMM forbidden funct3=%d", ErrVerifyRejected, i, funct3)
			}
		case rvOpImmW:
			if funct3 != 0 || !rvAllowedWriteReg(rd) || !rvAllowedReadReg(rs1) {
				return fmt.Errorf("%w: pc=%d ADDIW invalid", ErrVerifyRejected, i)
			}
		case rvOpReg:
			if !rvAllowedWriteReg(rd) || !rvAllowedReadReg(rs1) || !rvAllowedReadReg(rs2) {
				return fmt.Errorf("%w: pc=%d OP forbidden reg rd=X%d rs1=X%d rs2=X%d", ErrVerifyRejected, i, rd, rs1, rs2)
			}
			ok := (funct7 == 0x00 && funct3 <= 7) ||
				(funct7 == 0x20 && (funct3 == 0 || funct3 == 5)) ||
				(funct7 == 0x01 && (funct3 == 0 || funct3 == 1)) // MUL, MULH only
			if !ok {
				return fmt.Errorf("%w: pc=%d OP forbidden funct7=%#x funct3=%d", ErrVerifyRejected, i, funct7, funct3)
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
			}
		case rvOpBranch:
			if funct3 != 0 && funct3 != 1 && funct3 != 4 && funct3 != 7 {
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
				// Require strict single guarded backward BLT A1, A2 immediately after ADDI A1, A1, 1.
				wantInc := rvI(rvOpImm, 0, rvA1, rvA1, 1)
				if backCount > 1 || funct3 != 4 || rs1 != rvA1 || rs2 != rvA2 || i == 0 || words[i-1] != wantInc {
					return fmt.Errorf("%w: pc=%d unguarded or multiple backward branch", ErrVerifyRejected, i)
				}
			}
		default:
			// Rejects ECALL/EBREAK/CSR (0x73), JAL (0x6F), JALR (0x67), FENCE, FP, etc.
			return fmt.Errorf("%w: pc=%d forbidden RV64IM opcode %#02x word=%#08x", ErrVerifyRejected, i, opcode, w)
		}
	}
	return nil
}
