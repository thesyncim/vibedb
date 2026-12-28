package exprjit

import "fmt"

// VerifyARM64Code statically decodes and validates every 32-bit ARM64 instruction
// word BEFORE mapping executable pages. Enforces:
//   - Only whitelisted pure ALU, branchless select, validated-base load/store,
//     in-bounds forward branches, and final RET (0xD65F03C0).
//   - At most TWO backward conditional branches (2x NEON / 4x unrolled main
//     loop plus scalar tail loop), each requiring strict loop-counter advance
//     immediately before the branch.
//   - Zero writes to Rd >= 16 (protects X16..X28, X29/FP, X30/LR, SP), and X0
//     (argsPtr) is never written.
//   - Strict V0..V7 NEON vector register allowlist (protects V8..V31).
//   - Sound abstract pointer-provenance taint proof ensuring every memory
//     dereference base register derives strictly from a batchArgs pointer field.
//   - Zero SVC/HVC/SMC/BRK/HLT/BL/BLR/BR/MSR/MRS or unknown opcodes.
func VerifyARM64Code(words []uint32) error {
	if len(words) == 0 {
		return fmt.Errorf("%w: empty ARM64 stream", ErrVerifyRejected)
	}
	if words[len(words)-1] != a64RET {
		return fmt.Errorf("%w: ARM64 stream must end with RET", ErrVerifyRejected)
	}

	type a64Effect struct {
		target    int
		dst       uint32
		rn, rm    uint32
		derefBase uint32
		clobMask  uint16
		isPtrLoad bool
		isAddPtr  bool
		isMovPtr  bool
		hasDeref  bool
		isUncond  bool
		isCond    bool
	}
	nEff := len(words) - 1
	var effBuf [256]a64Effect
	var effects []a64Effect
	if nEff <= len(effBuf) {
		effects = effBuf[:nEff]
	} else {
		effects = make([]a64Effect, nEff)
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

	for pc := range len(words) - 1 {
		w := words[pc]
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
		var ef a64Effect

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
			ef.clobMask = 1 << rd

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
			if rn < 16 {
				ef.isMovPtr = true
				ef.dst, ef.rn = rd, rn
			} else {
				ef.clobMask = 1 << rd
			}

		// SUB Xd, Xn, #imm12
		case (w & 0xFFC00000) == 0xD1000000:
			if err := checkDst(pc, rd, false); err != nil {
				return err
			}
			if err := checkRowWrite(pc, rd, false); err != nil {
				return err
			}
			ef.clobMask = 1 << rd

		// SUBS XZR, Xn, #imm12 (CMP imm)
		case (w & 0xFFC00000) == 0xF1000000:
			if err := checkDst(pc, rd, true); err != nil {
				return err
			}
			if rd != 31 {
				return fmt.Errorf("%w: pc=%d SUBS imm must target XZR", ErrVerifyRejected, pc)
			}

		// ADD Xd, Xn, Xm, LSL #imm6
		case (w & 0xFFE00000) == 0x8B000000:
			if err := checkDst(pc, rd, false); err != nil {
				return err
			}
			if err := checkRowWrite(pc, rd, false); err != nil {
				return err
			}
			ef.isAddPtr = true
			ef.dst, ef.rn, ef.rm = rd, rn, rm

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
			if (w&0xFFE0FC00) == 0xAA000000 && rn == a64XZR && rm < 16 {
				ef.isMovPtr = true
				ef.dst, ef.rn = rd, rm
			} else {
				ef.clobMask = 1 << rd
			}

		// SUBS XZR, Xn, Xm (CMP reg)
		case (w & 0xFFE0FC00) == 0xEB000000:
			if rd != 31 {
				return fmt.Errorf("%w: pc=%d SUBS reg must target XZR", ErrVerifyRejected, pc)
			}

		// CCMP Xn, Xm/#imm5, #nzcv, cond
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
			ef.clobMask = 1 << rd

		// UBFM, SBFM, BFM
		case (w&0xFFC00000) == 0xD3400000 || (w&0xFFC00000) == 0x93400000 || (w&0xFFC00000) == 0xB3400000:
			if err := checkDst(pc, rd, false); err != nil {
				return err
			}
			if err := checkRowWrite(pc, rd, false); err != nil {
				return err
			}
			ef.clobMask = 1 << rd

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
			ef.clobMask = 1 << rd

		// LDR Xt, [Xn, #uimm*8]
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
			if rn == a64Args {
				if off >= batchArgsSize {
					return fmt.Errorf("%w: pc=%d LDR args offset %d out of bounds", ErrVerifyRejected, pc, off)
				}
				if isArgsPtrOffset(off) {
					ef.isPtrLoad = true
					ef.dst = rd
				} else {
					ef.clobMask = 1 << rd
				}
			} else {
				ef.hasDeref = true
				ef.derefBase = rn
				ef.clobMask = 1 << rd
			}

		// LDP Xt1, Xt2, [Xn, #imm7*8]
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
			ef.hasDeref = true
			ef.derefBase = rn
			ef.clobMask = (1 << rd) | (1 << rt2)

		// STR Xt, [Xn, #uimm*8]
		case (w & 0xFFC00000) == 0xF9000000:
			off := ((w >> 10) & 0xFFF) << 3
			if rn == a64Args {
				if off < offOutCount || off >= batchArgsSize {
					return fmt.Errorf("%w: pc=%d STR args offset %d forbidden", ErrVerifyRejected, pc, off)
				}
			} else if rn != a64TmpC {
				return fmt.Errorf("%w: pc=%d STR base X%d forbidden", ErrVerifyRejected, pc, rn)
			} else {
				ef.hasDeref = true
				ef.derefBase = rn
			}

		// LDR Xt, [Xn, Xm, LSL #3]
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
			ef.hasDeref = true
			ef.derefBase = rn
			ef.clobMask = 1 << rd

		// STR Xt, [Xn, Xm, LSL #3] or STR Wt, [Xn, Xm, LSL #2]
		case (w&0xFFE0FC00) == 0xF8207800 || (w&0xFFE0FC00) == 0xB8207800:
			if rn < a64TmpA || rn >= 16 {
				return fmt.Errorf("%w: pc=%d indexed STR base X%d forbidden", ErrVerifyRejected, pc, rn)
			}
			ef.hasDeref = true
			ef.derefBase = rn

		// LDR Qd, [Xn, #uimm*16] / STR Qd, [Xn, #uimm*16] (strictly V0..V7)
		case (w&0xFFC00000) == 0x3DC00000 || (w&0xFFC00000) == 0x3D800000:
			if rd > 7 {
				return fmt.Errorf("%w: pc=%d NEON LDR/STR Q touches forbidden V%d (only V0..V7 allowed)", ErrVerifyRejected, pc, rd)
			}
			if rn < a64TmpA || rn >= 16 {
				return fmt.Errorf("%w: pc=%d NEON LDR/STR Q base X%d forbidden", ErrVerifyRejected, pc, rn)
			}
			ef.hasDeref = true
			ef.derefBase = rn

		// Scalar FP (strictly D0..D7): FMOV Xd,Dn / FMOV Dd,Xn / SCVTF Dd,Xn / FCVTZS Xd,Dn
		case (w&0xFFFFFC00) == 0x9E660000 || (w&0xFFFFFC00) == 0x9E670000 || (w&0xFFFFFC00) == 0x9E620000 || (w&0xFFFFFC00) == 0x9E780000:
			if (w&0xFFFFFC00) == 0x9E660000 || (w&0xFFFFFC00) == 0x9E780000 {
				if err := checkDst(pc, rd, false); err != nil {
					return err
				}
				if err := checkRowWrite(pc, rd, false); err != nil {
					return err
				}
				if rn > 7 {
					return fmt.Errorf("%w: pc=%d FMOV/FCVTZS reads forbidden D%d", ErrVerifyRejected, pc, rn)
				}
				ef.clobMask = 1 << rd
			} else {
				if rd > 7 || rn >= 16 {
					return fmt.Errorf("%w: pc=%d FP convert invalid D%d, X%d", ErrVerifyRejected, pc, rd, rn)
				}
			}

		// Scalar FP ALU & FCMP (strictly D0..D7): FADD/FSUB/FMUL/FDIV/FNEG/FABS/FSQRT/FCMP
		case (w&0xFFE0FC00) == 0x1E602800 ||
			(w&0xFFE0FC00) == 0x1E603800 ||
			(w&0xFFE0FC00) == 0x1E600800 ||
			(w&0xFFE0FC00) == 0x1E601800 ||
			(w&0xFFFFFC00) == 0x1E614000 ||
			(w&0xFFFFFC00) == 0x1E60C000 ||
			(w&0xFFFFFC00) == 0x1E61C000 ||
			(w&0xFFE0FC1F) == 0x1E602000:
			if rd > 7 && (w&0xFFE0FC1F) != 0x1E602000 {
				return fmt.Errorf("%w: pc=%d scalar FP writes forbidden D%d", ErrVerifyRejected, pc, rd)
			}
			if rn > 7 {
				return fmt.Errorf("%w: pc=%d scalar FP reads forbidden D%d", ErrVerifyRejected, pc, rn)
			}
			if (w&0xFFFFFC00) != 0x1E614000 && (w&0xFFFFFC00) != 0x1E60C000 && rm > 7 {
				return fmt.Errorf("%w: pc=%d scalar FP reads forbidden D%d", ErrVerifyRejected, pc, rm)
			}

		// NEON 2D FP ALU/CMP (strictly V0..V7): FADD/FSUB/FMUL/FDIV/FNEG/FABS/FSQRT/FCMEQ/FCMGT/FCMGE
		case (w&0xFFE0FC00) == 0x4E60D400 ||
			(w&0xFFE0FC00) == 0x4EE0D400 ||
			(w&0xFFE0FC00) == 0x6E60DC00 ||
			(w&0xFFE0FC00) == 0x6E60FC00 ||
			(w&0xFFFFFC00) == 0x6EE0F800 ||
			(w&0xFFFFFC00) == 0x4EE0F800 ||
			(w&0xFFFFFC00) == 0x6EE1F800 ||
			(w&0xFFE0FC00) == 0x4E60E400 ||
			(w&0xFFE0FC00) == 0x6EE0E400 ||
			(w&0xFFE0FC00) == 0x6E60E400:
			if rd > 7 || rn > 7 {
				return fmt.Errorf("%w: pc=%d NEON FP touches forbidden V%d/V%d", ErrVerifyRejected, pc, rd, rn)
			}
			if (w&0xFFFFFC00) != 0x6EE0F800 && (w&0xFFFFFC00) != 0x4EE0F800 && (w&0xFFFFFC00) != 0x6EE1F800 && rm > 7 {
				return fmt.Errorf("%w: pc=%d NEON FP touches forbidden V%d", ErrVerifyRejected, pc, rm)
			}

		// NEON 2D/16B vector ALU strictly on caller-saved V0..V7
		case (w&0xFFE0FC00) == 0x4EE08400 ||
			(w&0xFFE0FC00) == 0x6EE08400 ||
			(w&0xFFE0FC00) == 0x6EE08C00 ||
			(w&0xFFE0FC00) == 0x4EE03400 ||
			(w&0xFFE0FC00) == 0x4EE03C00 || // CMGE.2D
			(w&0xFFE0FC00) == 0x6EE03C00 || // CMHS.2D
			(w&0xFFE0FC00) == 0x4E201C00 ||
			(w&0xFFE0FC00) == 0x4EA01C00 ||
			(w&0xFFE0FC00) == 0x6E201C00 ||
			(w&0xFFE0FC00) == 0x6E601C00:
			if rd > 7 || rn > 7 || rm > 7 {
				return fmt.Errorf("%w: pc=%d NEON op touches forbidden reg V%d/V%d/V%d (only V0..V7 allowed)", ErrVerifyRejected, pc, rd, rn, rm)
			}

		// NEON 2D/16B unary vector ops strictly on caller-saved V0..V7: NOT.16B, NEG.2D, ABS.2D
		case (w&0xFFFFFC00) == 0x6E205800 ||
			(w&0xFFFFFC00) == 0x6EE0B800 ||
			(w&0xFFFFFC00) == 0x4EE0B800:
			if rd > 7 || rn > 7 {
				return fmt.Errorf("%w: pc=%d NEON unary op touches forbidden reg V%d/V%d (only V0..V7 allowed)", ErrVerifyRejected, pc, rd, rn)
			}

		// NEON DUP Vd.2D, Xn (note Rn=31 is SP in DUP!)
		case (w & 0xFFFFFC00) == 0x4E080C00:
			if rd > 7 || rn >= 16 {
				return fmt.Errorf("%w: pc=%d NEON DUP invalid V%d, X%d", ErrVerifyRejected, pc, rd, rn)
			}

		// NEON UMOV Xd, Vn.D[0/1]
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
			ef.clobMask = 1 << rd

		// B #imm26 (forward only)
		case (w & 0xFC000000) == 0x14000000:
			imm := int32(w<<6) >> 6
			target := pc + int(imm)
			if target <= pc || target >= len(words) {
				return fmt.Errorf("%w: pc=%d invalid B target %d", ErrVerifyRejected, pc, target)
			}
			ef.isUncond = true
			ef.target = target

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
			ef.isCond = true
			ef.target = target

		// CBZ / CBNZ (forward only)
		case (w&0xFF000000) == 0xB4000000 || (w&0xFF000000) == 0xB5000000:
			imm := int32(w<<8) >> 13
			target := pc + int(imm)
			if target <= pc || target >= len(words) {
				return fmt.Errorf("%w: pc=%d invalid CBZ/CBNZ target %d", ErrVerifyRejected, pc, target)
			}
			ef.isCond = true
			ef.target = target

		default:
			return fmt.Errorf("%w: pc=%d unrecognized ARM64 instruction %#08x", ErrVerifyRejected, pc, w)
		}
		effects[pc] = ef
	}

	// Sound forward abstract pointer-provenance fixpoint across all reachable paths.
	if len(effects) > 0 {
		retPC := len(words) - 1
		var maskBuf [256]uint16
		var visBuf [256]bool
		var inMask []uint16
		var visited []bool
		if len(effects) <= len(maskBuf) {
			inMask = maskBuf[:len(effects)]
			visited = visBuf[:len(effects)]
		} else {
			inMask = make([]uint16, len(effects))
			visited = make([]bool, len(effects))
		}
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
					m |= 1 << ef.dst
				case ef.isMovPtr:
					if (m & (1 << ef.rn)) != 0 {
						m |= 1 << ef.dst
					} else {
						m &^= 1 << ef.dst
					}
				case ef.isAddPtr:
					pN := ef.rn < 16 && (m&(1<<ef.rn)) != 0
					pM := ef.rm < 16 && (m&(1<<ef.rm)) != 0
					if pN != pM {
						m |= 1 << ef.dst
					} else {
						m &^= 1 << ef.dst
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
				} else if ef.isCond {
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
