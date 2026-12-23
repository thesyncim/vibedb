package exprjit

import "fmt"

// VerifyARM64Code statically decodes and validates every 32-bit ARM64 instruction
// word BEFORE mprotect(PROT_READ|PROT_EXEC). Enforces:
//   - Only whitelisted pure ALU, branchless select, validated-base load/store,
//     in-bounds forward branches, and final RET (0xD65F03C0).
//   - At most ONE backward conditional branch (the loop edge), and the loop
//     counter X1 must strictly advance via ADD X1, X1, #1 immediately before it.
//   - Zero writes to Rd >= 16 (protects X16..X28, X29/FP, X30/LR, SP), and X0
//     (argsPtr) is never written.
//   - Zero SVC/HVC/SMC/BRK/HLT/BL/BLR/BR/MSR/MRS or unknown opcodes.
func VerifyARM64Code(words []uint32) error {
	if len(words) == 0 {
		return fmt.Errorf("%w: empty ARM64 stream", ErrVerifyRejected)
	}
	if words[len(words)-1] != a64RET {
		return fmt.Errorf("%w: ARM64 stream must end with RET", ErrVerifyRejected)
	}

	backBranches := 0
	checkDst := func(pc int, rd uint32, allowXZRFlags bool) error {
		if allowXZRFlags && rd == 31 {
			return nil
		}
		if rd >= 16 {
			return fmt.Errorf("%w: pc=%d writes forbidden register X%d", ErrVerifyRejected, pc, rd)
		}
		if rd == a64Args {
			return fmt.Errorf("%w: pc=%d modifies immutable argsPtr X0", ErrVerifyRejected, pc)
		}
		return nil
	}
	checkRowWrite := func(pc int, rd uint32, isLoopInc bool) error {
		if rd == a64Row && !isLoopInc {
			// Allowed once in prologue (MOVZ X1, #0) or at the verified loop increment.
			if pc <= 4 {
				return nil
			}
			return fmt.Errorf("%w: pc=%d unexpected write to loop counter X1", ErrVerifyRejected, pc)
		}
		return nil
	}

	for pc, w := range words {
		if pc == len(words)-1 && w == a64RET {
			continue
		}
		// Reject privileged/trap/indirect-branch/system instructions immediately.
		if (w&0xFFE0001F) == 0xD4000001 || // SVC/HVC/SMC
			(w&0xFFE00000) == 0xD4200000 || // BRK/HLT
			(w&0xFF000000) == 0xD5000000 || // MSR/MRS/SYS
			(w&0xFC000000) == 0x94000000 || // BL
			(w&0xFFFFFC1F) == 0xD61F0000 || // BR
			(w&0xFFFFFC1F) == 0xD63F0000 || // BLR
			w == a64RET { // early RET disallowed; must exit through final RET
			return fmt.Errorf("%w: pc=%d forbidden ARM64 opcode %#08x", ErrVerifyRejected, pc, w)
		}

		rd := w & 31
		rn := (w >> 5) & 31
		rm := (w >> 16) & 31

		switch {
		// MOVZ / MOVK / MOVN (64-bit)
		case (w&0xFF800000) == 0xD2800000 || (w&0xFF800000) == 0xF2800000 || (w&0xFF800000) == 0x92800000:
			if err := checkDst(pc, rd, false); err != nil {
				return err
			}
			isZeroInit := w == 0xD2800001 // MOVZ X1, #0
			if err := checkRowWrite(pc, rd, isZeroInit && pc <= 4); err != nil {
				return err
			}

		// ADD Xd, Xn, #imm12
		case (w & 0xFFC00000) == 0x91000000:
			if err := checkDst(pc, rd, false); err != nil {
				return err
			}
			isLoopInc := w == 0x91000421 // ADD X1, X1, #1
			if err := checkRowWrite(pc, rd, isLoopInc); err != nil {
				return err
			}

		// SUBS XZR, Xn, #imm12 (CMP imm)
		case (w & 0xFFC00000) == 0xF1000000:
			if err := checkDst(pc, rd, true); err != nil {
				return err
			}
			if rd != 31 {
				return fmt.Errorf("%w: pc=%d SUBS imm must target XZR", ErrVerifyRejected, pc)
			}

		// Pure 64-bit ALU reg-reg: ADD, SUB, AND, BIC, ORR, EOR, MUL
		case (w&0xFFE0FC00) == 0x8B000000 ||
			(w&0xFFE0FC00) == 0xCB000000 ||
			(w&0xFFE0FC00) == 0x8A000000 ||
			(w&0xFFE0FC00) == 0x8A200000 ||
			(w&0xFFE0FC00) == 0xAA000000 ||
			(w&0xFFE0FC00) == 0xCA000000 ||
			(w&0xFFE0FC00) == 0x9B007C00:
			if err := checkDst(pc, rd, false); err != nil {
				return err
			}
			if err := checkRowWrite(pc, rd, false); err != nil {
				return err
			}

		// SUBS XZR, Xn, Xm (CMP reg)
		case (w & 0xFFE0FC00) == 0xEB000000:
			if rd != 31 {
				return fmt.Errorf("%w: pc=%d SUBS reg must target XZR", ErrVerifyRejected, pc)
			}

		// Variable shifts: LSLV, LSRV, ASRV
		case (w&0xFFE0FC00) == 0x9AC02000 ||
			(w&0xFFE0FC00) == 0x9AC02400 ||
			(w&0xFFE0FC00) == 0x9AC02800:
			if err := checkDst(pc, rd, false); err != nil {
				return err
			}
			if err := checkRowWrite(pc, rd, false); err != nil {
				return err
			}

		// UBFM (LSR/UBFX) and BFM (BFI 1-bit)
		case (w&0xFFC00000) == 0xD3400000 || (w&0xFFC00000) == 0xB3400000:
			if err := checkDst(pc, rd, false); err != nil {
				return err
			}
			if err := checkRowWrite(pc, rd, false); err != nil {
				return err
			}

		// CSEL, CSINC (CSET), CSNEG (CNEG)
		case (w&0xFFE00C00) == 0x9A800000 ||
			(w&0xFFE00C00) == 0x9A800400 ||
			(w&0xFFE00C00) == 0xDA800400:
			if err := checkDst(pc, rd, false); err != nil {
				return err
			}
			if err := checkRowWrite(pc, rd, false); err != nil {
				return err
			}

		// LDR Xt, [Xn, #uimm*8] (only from argsPtr X0 or scratch X3..X5)
		case (w & 0xFFC00000) == 0xF9400000:
			if err := checkDst(pc, rd, false); err != nil {
				return err
			}
			if err := checkRowWrite(pc, rd, false); err != nil {
				return err
			}
			if rn != a64Args && (rn < a64TmpA || rn > a64TmpC) {
				return fmt.Errorf("%w: pc=%d LDR base X%d not permitted", ErrVerifyRejected, pc, rn)
			}
			off := ((w >> 10) & 0xFFF) << 3
			if rn == a64Args && off >= batchArgsSize {
				return fmt.Errorf("%w: pc=%d LDR args offset %d out of bounds", ErrVerifyRejected, pc, off)
			}

		// STR Xt, [Xn, #uimm*8] (only to argsPtr output fields or validated spill base X5)
		case (w & 0xFFC00000) == 0xF9000000:
			off := ((w >> 10) & 0xFFF) << 3
			if rn == a64Args {
				if off < offOutCount || off >= batchArgsSize {
					return fmt.Errorf("%w: pc=%d STR args offset %d forbidden", ErrVerifyRejected, pc, off)
				}
			} else if rn != a64TmpC {
				return fmt.Errorf("%w: pc=%d STR base X%d forbidden", ErrVerifyRejected, pc, rn)
			}

		// LDR Xt, [Xn, Xm, LSL #3] (only scratch base X3..X5)
		case (w & 0xFFE0FC00) == 0xF8607800:
			if err := checkDst(pc, rd, false); err != nil {
				return err
			}
			if err := checkRowWrite(pc, rd, false); err != nil {
				return err
			}
			if rn < a64TmpA || rn > a64TmpC {
				return fmt.Errorf("%w: pc=%d indexed LDR base X%d forbidden", ErrVerifyRejected, pc, rn)
			}
			_ = rm

		// STR Xt, [Xn, Xm, LSL #3] or STR Wt, [Xn, Xm, LSL #2] (only scratch base X3..X5)
		case (w&0xFFE0FC00) == 0xF8207800 || (w&0xFFE0FC00) == 0xB8207800:
			if rn < a64TmpA || rn > a64TmpC {
				return fmt.Errorf("%w: pc=%d indexed STR base X%d forbidden", ErrVerifyRejected, pc, rn)
			}

		// B #imm26 (forward only)
		case (w & 0xFC000000) == 0x14000000:
			imm := int32(w<<6) >> 6
			target := pc + int(imm)
			if target <= pc || target >= len(words) {
				return fmt.Errorf("%w: pc=%d invalid B target %d", ErrVerifyRejected, pc, target)
			}

		// B.cond #imm19
		case (w & 0xFF000010) == 0x54000000:
			imm := int32(w<<8) >> 13
			target := pc + int(imm)
			if target < 0 || target >= len(words) {
				return fmt.Errorf("%w: pc=%d out-of-bounds B.cond target %d", ErrVerifyRejected, pc, target)
			}
			if target <= pc {
				backBranches++
				if backBranches > 1 {
					return fmt.Errorf("%w: pc=%d multiple backward branches forbidden", ErrVerifyRejected, pc)
				}
				// Require strict loop advance: ADD X1, X1, #1; CMP X1, X2; B.LT
				if pc < 2 || words[pc-2] != 0x91000421 || words[pc-1] != 0xEB02003F || (w&15) != a64CondLT {
					return fmt.Errorf("%w: pc=%d unguarded backward branch", ErrVerifyRejected, pc)
				}
			}

		// CBZ / CBNZ (forward only)
		case (w&0xFF000000) == 0xB4000000 || (w&0xFF000000) == 0xB5000000:
			imm := int32(w<<8) >> 13
			target := pc + int(imm)
			if target <= pc || target >= len(words) {
				return fmt.Errorf("%w: pc=%d invalid CBZ/CBNZ target %d", ErrVerifyRejected, pc, target)
			}

		default:
			return fmt.Errorf("%w: pc=%d unrecognized ARM64 instruction %#08x", ErrVerifyRejected, pc, w)
		}
	}
	return nil
}
