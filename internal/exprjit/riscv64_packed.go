package exprjit

import (
	"encoding/binary"
	"fmt"
)

// EmitRISCV64Packed compiles a zero-decompression uint8/uint16 predicate on
// RV64IM using LBU/LHU and strictly caller-saved registers ({T0..T6, A1..A7},
// never X27/Go g). Verified by VerifyRISCV64PackedCode.
func EmitRISCV64Packed(pl packedPlan) ([]uint32, []byte, error) {
	if pl.width != 8 && pl.width != 16 {
		return nil, nil, ErrInvalidIR
	}
	var a rvAsm

	a.ld(rvA2, rvA0, offPRowCnt)
	earlyRet := a.beq(rvA2, rvZero)
	a.ld(rvA5, rvA0, offPData) // read-only DataPtr
	a.ld(rvA3, rvA0, offPOutCnt)
	a.ld(rvA4, rvA0, offPOutSum)
	a.addi(rvA1, rvZero, 0)

	if pl.kind == packedAlwaysTrue && pl.sink == SinkCount {
		a.add(rvA3, rvA3, rvA2)
		a.sd(rvA0, rvA3, offPOutCnt)
		a.patchB(earlyRet, len(a.w))
		a.emit(rvRET)
		return finalizeRISCV64Packed(a.w)
	}

	loopHead := len(a.w)
	if pl.width == 8 {
		a.add(rvA6, rvA5, rvA1)
		a.emit(rvI(rvOpLoad, 4, rvT0, rvA6, 0)) // LBU T0, 0(A6)
	} else {
		a.slli(rvT1, rvA1, 1)
		a.add(rvA6, rvA5, rvT1)
		a.emit(rvI(rvOpLoad, 5, rvT0, rvA6, 0)) // LHU T0, 0(A6)
	}

	skipRow := -1
	switch pl.kind {
	case packedAlwaysTrue:
	case packedEq:
		a.loadImm64(rvT1, int64(pl.lo))
		skipRow = a.bne(rvT0, rvT1)
	case packedNe:
		a.loadImm64(rvT1, int64(pl.lo))
		skipRow = a.beq(rvT0, rvT1)
	case packedRange:
		a.loadImm64(rvT1, int64(pl.lo))
		a.sub(rvT1, rvT0, rvT1)
		if pl.width == 8 {
			a.andi(rvT1, rvT1, 0xFF)
		} else {
			a.loadImm64(rvT2, 0xFFFF)
			a.and(rvT1, rvT1, rvT2)
		}
		a.loadImm64(rvT2, int64(pl.hi-pl.lo))
		a.addi(rvT2, rvT2, 1) // unsigned delta < span+1
		skipRow = a.bgeu(rvT1, rvT2)
	case packedInBitset:
		a.loadImm64(rvT1, pl.forBase-pl.inBase)
		a.add(rvT1, rvT0, rvT1)
		a.addi(rvT2, rvZero, 64)
		oob := a.bgeu(rvT1, rvT2)
		a.loadImm64(rvT2, int64(pl.inMask))
		a.srl(rvT2, rvT2, rvT1)
		a.andi(rvT2, rvT2, 1)
		skipBit := a.beq(rvT2, rvZero)
		if pl.sink == SinkFilterIndices {
			a.ld(rvA6, rvA0, offPOutIdx)
			a.slli(rvT1, rvA3, 2)
			a.add(rvA6, rvA6, rvT1)
			a.ld(rvT2, rvA0, offPRowBase)
			a.add(rvT2, rvT2, rvA1)
			a.sw(rvA6, rvT2, 0)
		}
		a.addi(rvA3, rvA3, 1)
		if pl.sink == SinkSumI64 {
			a.add(rvA4, rvA4, rvT0)
		}
		a.patchB(oob, len(a.w))
		a.patchB(skipBit, len(a.w))
		skipRow = -2
	}
	if skipRow != -2 {
		if pl.sink == SinkFilterIndices {
			a.ld(rvA6, rvA0, offPOutIdx)
			a.slli(rvT1, rvA3, 2)
			a.add(rvA6, rvA6, rvT1)
			a.ld(rvT2, rvA0, offPRowBase)
			a.add(rvT2, rvT2, rvA1)
			a.sw(rvA6, rvT2, 0)
		}
		a.addi(rvA3, rvA3, 1)
		if pl.sink == SinkSumI64 {
			a.add(rvA4, rvA4, rvT0)
		}
		if skipRow >= 0 {
			a.patchB(skipRow, len(a.w))
		}
	}

	a.addi(rvA1, rvA1, 1)
	back := a.blt(rvA1, rvA2)
	a.patchB(back, loopHead)

	a.sd(rvA0, rvA3, offPOutCnt)
	if pl.sink == SinkSumI64 {
		a.sd(rvA0, rvA4, offPOutSum)
	}
	a.patchB(earlyRet, len(a.w))
	a.emit(rvRET)
	return finalizeRISCV64Packed(a.w)
}

func finalizeRISCV64Packed(words []uint32) ([]uint32, []byte, error) {
	if err := VerifyRISCV64PackedCode(words); err != nil {
		return nil, nil, err
	}
	raw := make([]byte, len(words)*4)
	for i, w := range words {
		binary.LittleEndian.PutUint32(raw[i*4:], w)
	}
	return words, raw, nil
}

// VerifyRISCV64PackedCode statically validates packed RV64IM machine code.
func VerifyRISCV64PackedCode(words []uint32) error {
	if len(words) == 0 || words[len(words)-1] != rvRET {
		return fmt.Errorf("%w: packed RV64IM stream must end with RET", ErrVerifyRejected)
	}
	backCount := 0
	wantInc := rvI(rvOpImm, 0, rvA1, rvA1, 1)
	for i := range len(words) - 1 {
		w := words[i]
		op := w & 0x7F
		rd := (w >> 7) & 0x1F
		funct3 := (w >> 12) & 0x7
		rs1 := (w >> 15) & 0x1F
		rs2 := (w >> 20) & 0x1F
		switch op {
		case rvOpLUI:
			if !rvAllowedWriteReg(rd) {
				return fmt.Errorf("%w: pc=%d packed RV64 LUI forbidden rd=X%d", ErrVerifyRejected, i, rd)
			}
		case rvOpImm, rvOpImmW:
			if !rvAllowedWriteReg(rd) || !rvAllowedReadReg(rs1) {
				return fmt.Errorf("%w: pc=%d packed RV64 OP-IMM forbidden reg", ErrVerifyRejected, i)
			}
		case rvOpReg:
			if !rvAllowedWriteReg(rd) || !rvAllowedReadReg(rs1) || !rvAllowedReadReg(rs2) {
				return fmt.Errorf("%w: pc=%d packed RV64 OP forbidden reg", ErrVerifyRejected, i)
			}
		case rvOpLoad:
			if (funct3 != 3 && funct3 != 4 && funct3 != 5) || !rvAllowedWriteReg(rd) {
				return fmt.Errorf("%w: pc=%d packed RV64 load invalid", ErrVerifyRejected, i)
			}
			if rs1 == rvA0 {
				imm := int32(w) >> 20
				if imm < 0 || imm >= packedArgsSize {
					return fmt.Errorf("%w: pc=%d packed RV64 load args oob %d", ErrVerifyRejected, i, imm)
				}
			} else if rs1 != rvA6 {
				return fmt.Errorf("%w: pc=%d packed RV64 load base must be A0 or A6", ErrVerifyRejected, i)
			}
		case rvOpStore:
			if (funct3 != 2 && funct3 != 3) || !rvAllowedReadReg(rs2) {
				return fmt.Errorf("%w: pc=%d packed RV64 store invalid", ErrVerifyRejected, i)
			}
			if rs1 == rvA0 {
				imm := int32(((w>>25)&0x7F)<<5 | ((w >> 7) & 0x1F))
				if imm >= 2048 {
					imm -= 4096
				}
				if imm < offPOutCnt || imm >= packedArgsSize {
					return fmt.Errorf("%w: pc=%d packed RV64 store args immutable/oob %d", ErrVerifyRejected, i, imm)
				}
			} else if rs1 != rvA6 {
				return fmt.Errorf("%w: pc=%d packed RV64 store base must be A0 or A6", ErrVerifyRejected, i)
			}
		case rvOpBranch:
			imm := int32(((w>>31)&1)<<12 | ((w>>7)&1)<<11 | ((w>>25)&0x3F)<<5 | ((w>>8)&0xF)<<1)
			if imm&0x1000 != 0 {
				imm |= ^int32(0x1FFF)
			}
			target := i + int(imm)/4
			if target < 0 || target >= len(words) {
				return fmt.Errorf("%w: pc=%d packed RV64 branch oob", ErrVerifyRejected, i)
			}
			if target <= i {
				backCount++
				if backCount > 1 || funct3 != 4 || rs1 != rvA1 || rs2 != rvA2 || i == 0 || words[i-1] != wantInc {
					return fmt.Errorf("%w: pc=%d packed RV64 unguarded/excessive back branch", ErrVerifyRejected, i)
				}
			}
		default:
			return fmt.Errorf("%w: pc=%d forbidden packed RV64 opcode %#x", ErrVerifyRejected, i, op)
		}
	}
	return nil
}
