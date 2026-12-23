package exprjit

import "fmt"

// VerifyARM64Code statically decodes and validates every 32-bit ARM64 instruction
// word BEFORE mprotect(PROT_READ|PROT_EXEC). Enforces:
//   - Only whitelisted pure ALU, branchless select, validated-base load/store,
//     in-bounds forward branches, and final RET (0xD65F03C0).
//   - At most TWO backward conditional branches (optional 4x unrolled main
//     loop plus scalar tail loop), each requiring strict loop-counter advance
//     immediately before the branch.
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
	checkRowWrite := func(pc int, rd uint32, isAllowed bool) error {
		if rd == a64Row && !isAllowed {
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
			isScalarInc := w == 0x91000421  // ADD X1, X1, #1
			isNeonInc := w == 0x91000821 && // ADD X1, X1, #2
				pc+3 < len(words) &&
				words[pc+1] == 0x91000423 && // ADD X3, X1, #1
				words[pc+2] == 0xEB02007F && // CMP X3, X2
				(words[pc+3]&0xFF00001F) == (0x54000000|a64CondLT)
			isUnrollInc := w == 0x91001021 && // ADD X1, X1, #4
				pc+3 < len(words) &&
				words[pc+1] == 0x91000C23 && // ADD X3, X1, #3
				words[pc+2] == 0xEB02007F && // CMP X3, X2
				(words[pc+3]&0xFF00001F) == (0x54000000|a64CondLT)
			if err := checkRowWrite(pc, rd, isScalarInc || isNeonInc || isUnrollInc); err != nil {
				return err
			}

		// SUB Xd, Xn, #imm12
		case (w & 0xFFC00000) == 0xD1000000:
			if err := checkDst(pc, rd, false); err != nil {
				return err
			}
			if err := checkRowWrite(pc, rd, false); err != nil {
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

		// ADD Xd, Xn, Xm, LSL #imm6 (includes plain ADD Xd, Xn, Xm when imm6 == 0)
		case (w & 0xFFE00000) == 0x8B000000:
			if err := checkDst(pc, rd, false); err != nil {
				return err
			}
			if err := checkRowWrite(pc, rd, false); err != nil {
				return err
			}

		// Pure 64-bit ALU reg-reg: SUB, AND, BIC, ORR, EOR, MUL, SMULH
		case (w&0xFFE0FC00) == 0xCB000000 ||
			(w&0xFFE0FC00) == 0x8A000000 ||
			(w&0xFFE0FC00) == 0x8A200000 ||
			(w&0xFFE0FC00) == 0xAA000000 ||
			(w&0xFFE0FC00) == 0xCA000000 ||
			(w&0xFFE0FC00) == 0x9B007C00 ||
			(w&0xFFE0FC00) == 0x9B407C00:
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

		// CCMP Xn, Xm/#imm5, #nzcv, cond (flags only, never writes a GPR)
		case (w&0xFFE00C10) == 0xFA400000 || (w&0xFFE00C10) == 0xFA400800:
			if rn >= 16 && rn != a64XZR {
				return fmt.Errorf("%w: pc=%d CCMP reads forbidden register X%d", ErrVerifyRejected, pc, rn)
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

		// UBFM (LSR/UBFX), SBFM (ASR imm), and BFM (BFI 1-bit)
		case (w&0xFFC00000) == 0xD3400000 || (w&0xFFC00000) == 0x93400000 || (w&0xFFC00000) == 0xB3400000:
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

		// LDR Xt, [Xn, #uimm*8] (from argsPtr X0 or hoisted base X3..X15)
		case (w & 0xFFC00000) == 0xF9400000:
			if err := checkDst(pc, rd, false); err != nil {
				return err
			}
			if err := checkRowWrite(pc, rd, false); err != nil {
				return err
			}
			if rn != a64Args && (rn < a64TmpA || rn >= 16) {
				return fmt.Errorf("%w: pc=%d LDR base X%d not permitted", ErrVerifyRejected, pc, rn)
			}
			off := ((w >> 10) & 0xFFF) << 3
			if rn == a64Args && off >= batchArgsSize {
				return fmt.Errorf("%w: pc=%d LDR args offset %d out of bounds", ErrVerifyRejected, pc, off)
			}

		// LDP Xt1, Xt2, [Xn, #imm7*8] (signed offset, non-indexing, base X3..X15)
		case (w & 0xFFC00000) == 0xA9400000:
			rt2 := (w >> 10) & 31
			if err := checkDst(pc, rd, false); err != nil {
				return err
			}
			if err := checkDst(pc, rt2, false); err != nil {
				return err
			}
			if err := checkRowWrite(pc, rd, false); err != nil {
				return err
			}
			if err := checkRowWrite(pc, rt2, false); err != nil {
				return err
			}
			if rn < a64TmpA || rn >= 16 {
				return fmt.Errorf("%w: pc=%d LDP base X%d not permitted", ErrVerifyRejected, pc, rn)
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

		// LDR Xt, [Xn, Xm, LSL #3] (hoisted/scratch base X3..X15)
		case (w & 0xFFE0FC00) == 0xF8607800:
			if err := checkDst(pc, rd, false); err != nil {
				return err
			}
			if err := checkRowWrite(pc, rd, false); err != nil {
				return err
			}
			if rn < a64TmpA || rn >= 16 {
				return fmt.Errorf("%w: pc=%d indexed LDR base X%d forbidden", ErrVerifyRejected, pc, rn)
			}
			_ = rm

		// STR Xt, [Xn, Xm, LSL #3] or STR Wt, [Xn, Xm, LSL #2] (hoisted/scratch base X3..X15)
		case (w&0xFFE0FC00) == 0xF8207800 || (w&0xFFE0FC00) == 0xB8207800:
			if rn < a64TmpA || rn >= 16 {
				return fmt.Errorf("%w: pc=%d indexed STR base X%d forbidden", ErrVerifyRejected, pc, rn)
			}

		// LDR Qd, [Xn, #uimm*16] (strictly V0..V7, validated base X3..X15)
		case (w & 0xFFC00000) == 0x3DC00000:
			if rd > 7 {
				return fmt.Errorf("%w: pc=%d NEON LDR writes forbidden V%d (only V0..V7 allowed)", ErrVerifyRejected, pc, rd)
			}
			if rn < a64TmpA || rn >= 16 {
				return fmt.Errorf("%w: pc=%d NEON LDR base X%d forbidden", ErrVerifyRejected, pc, rn)
			}

		// NEON 2D/16B vector ALU strictly on caller-saved V0..V7:
		//   ADD.2D (0x4EE08400), SUB.2D (0x6EE08400),
		//   CMEQ.2D (0x6EE08C00), CMGT.2D (0x4EE03400),
		//   AND.16B (0x4E201C00), ORR.16B (0x4EA01C00),
		//   EOR.16B (0x6E201C00), BSL.16B (0x6E601C00).
		case (w&0xFFE0FC00) == 0x4EE08400 ||
			(w&0xFFE0FC00) == 0x6EE08400 ||
			(w&0xFFE0FC00) == 0x6EE08C00 ||
			(w&0xFFE0FC00) == 0x4EE03400 ||
			(w&0xFFE0FC00) == 0x4E201C00 ||
			(w&0xFFE0FC00) == 0x4EA01C00 ||
			(w&0xFFE0FC00) == 0x6E201C00 ||
			(w&0xFFE0FC00) == 0x6E601C00:
			if rd > 7 || rn > 7 || rm > 7 {
				return fmt.Errorf("%w: pc=%d NEON op touches forbidden reg V%d/V%d/V%d (only V0..V7 allowed)", ErrVerifyRejected, pc, rd, rn, rm)
			}

		// NEON DUP Vd.2D, Xn (0x4E080C00) — reject Rn>=16 (note Rn=31 is SP in DUP!)
		case (w & 0xFFFFFC00) == 0x4E080C00:
			if rd > 7 || rn >= 16 {
				return fmt.Errorf("%w: pc=%d NEON DUP invalid V%d, X%d", ErrVerifyRejected, pc, rd, rn)
			}

		// NEON UMOV Xd, Vn.D[0/1] (0x4E083C00 / 0x4E183C00)
		case (w&0xFFFFFC00) == 0x4E083C00 || (w&0xFFFFFC00) == 0x4E183C00:
			if err := checkDst(pc, rd, false); err != nil {
				return err
			}
			if err := checkRowWrite(pc, rd, false); err != nil {
				return err
			}
			if rn > 7 {
				return fmt.Errorf("%w: pc=%d NEON UMOV reads forbidden V%d (only V0..V7 allowed)", ErrVerifyRejected, pc, rn)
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
				if backBranches > 2 {
					return fmt.Errorf("%w: pc=%d too many backward branches", ErrVerifyRejected, pc)
				}
				isScalarLoop := pc >= 2 && words[pc-2] == 0x91000421 && words[pc-1] == 0xEB02003F && (w&15) == a64CondLT
				isNeonLoop := pc >= 3 && words[pc-3] == 0x91000821 && words[pc-2] == 0x91000423 && words[pc-1] == 0xEB02007F && (w&15) == a64CondLT
				isUnrollLoop := pc >= 3 && words[pc-3] == 0x91001021 && words[pc-2] == 0x91000C23 && words[pc-1] == 0xEB02007F && (w&15) == a64CondLT
				if !isScalarLoop && !isNeonLoop && !isUnrollLoop {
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
