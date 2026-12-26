package exprjit

import (
	"encoding/binary"
	"fmt"
)

// ARM64 packed byte/halfword NEON encodings (strictly V0..V7).
func (a *a64Asm) dup16B(vd, rn uint32) {
	a.emit(0x4E010C00 | ((rn & 31) << 5) | (vd & 31))
}
func (a *a64Asm) dup8H(vd, rn uint32) {
	a.emit(0x4E020C00 | ((rn & 31) << 5) | (vd & 31))
}
func (a *a64Asm) ldrQOff(vd, rn, byteOff uint32) {
	imm12 := (byteOff >> 4) & 0xFFF
	a.emit(0x3DC00000 | (imm12 << 10) | ((rn & 31) << 5) | (vd & 31))
}
func (a *a64Asm) neonAdd16B(vd, vn, vm uint32) {
	a.emit(0x4E208400 | ((vm & 31) << 16) | ((vn & 31) << 5) | (vd & 31))
}
func (a *a64Asm) neonAdd8H(vd, vn, vm uint32) {
	a.emit(0x4E608400 | ((vm & 31) << 16) | ((vn & 31) << 5) | (vd & 31))
}
func (a *a64Asm) neonSub16B(vd, vn, vm uint32) {
	a.emit(0x6E208400 | ((vm & 31) << 16) | ((vn & 31) << 5) | (vd & 31))
}
func (a *a64Asm) neonSub8H(vd, vn, vm uint32) {
	a.emit(0x6E608400 | ((vm & 31) << 16) | ((vn & 31) << 5) | (vd & 31))
}
func (a *a64Asm) neonCmeq16B(vd, vn, vm uint32) {
	a.emit(0x6E208C00 | ((vm & 31) << 16) | ((vn & 31) << 5) | (vd & 31))
}
func (a *a64Asm) neonCmeq8H(vd, vn, vm uint32) {
	a.emit(0x6E608C00 | ((vm & 31) << 16) | ((vn & 31) << 5) | (vd & 31))
}
func (a *a64Asm) neonCmhs16B(vd, vn, vm uint32) {
	a.emit(0x6E203C00 | ((vm & 31) << 16) | ((vn & 31) << 5) | (vd & 31))
}
func (a *a64Asm) neonCmhs8H(vd, vn, vm uint32) {
	a.emit(0x6E603C00 | ((vm & 31) << 16) | ((vn & 31) << 5) | (vd & 31))
}
func (a *a64Asm) neonUaddlp8H(vd, vn uint32) {
	a.emit(0x6E202800 | ((vn & 31) << 5) | (vd & 31))
}
func (a *a64Asm) neonUaddlp4S(vd, vn uint32) {
	a.emit(0x6E602800 | ((vn & 31) << 5) | (vd & 31))
}
func (a *a64Asm) neonUaddlp2D(vd, vn uint32) {
	a.emit(0x6EA02800 | ((vn & 31) << 5) | (vd & 31))
}
func (a *a64Asm) ldrBIdx(rt, rn, rm uint32) {
	a.emit(0x38606800 | ((rm & 31) << 16) | ((rn & 31) << 5) | (rt & 31))
}
func (a *a64Asm) ldrHIdx(rt, rn, rm uint32) {
	a.emit(0x78607800 | ((rm & 31) << 16) | ((rn & 31) << 5) | (rt & 31))
}

// EmitARM64Packed compiles a zero-decompression uint8 (16-wide NEON) or uint16
// (8-wide NEON) predicate directly over packed bytes without unpacking to int64.
// Strictly uses caller-saved X0..X15 and V0..V7; verified by VerifyARM64PackedCode.
func EmitARM64Packed(pl packedPlan) ([]uint32, []byte, error) {
	if pl.width != 8 && pl.width != 16 {
		return nil, nil, ErrInvalidIR
	}
	var a a64Asm

	// Register layout:
	//   X0 = *packedArgs (immutable)
	//   X1 = rowIdx
	//   X2 = rowCount
	//   X3, X4, X5 = scratch
	//   X6 = outCount
	//   X7 = outSum (raw sum of codes)
	//   X8 = dataPtr (read-only)
	//   X9 = outIndices (SinkFilterIndices)
	//   X10 = rowBase
	//   X11 = chunkEnd / scratch
	//   V0 = loaded packed codes
	//   V1 = lo / eq constant vector
	//   V2 = span constant vector
	//   V3 = match mask
	//   V4 = byte/halfword lane count accumulator (flushed every <= 255 iters -> zero overflow!)
	//   V5 = temp for horizontal reduction
	const (
		rCnt   uint32 = 6
		rSum   uint32 = 7
		rData  uint32 = 8
		rIdx   uint32 = 9
		rBase  uint32 = 10
		rEnd   uint32 = 11
		rStart uint32 = 12
	)

	a.ldrOff(a64Count, a64Args, offPRowCnt)
	earlyRet := a.pos()
	a.cbz(a64Count, 0)
	a.ldrOff(rData, a64Args, offPData)
	a.ldrOff(rCnt, a64Args, offPOutCnt)
	a.ldrOff(rSum, a64Args, offPOutSum)
	if pl.sink == SinkFilterIndices {
		a.ldrOff(rIdx, a64Args, offPOutIdx)
		a.ldrOff(rBase, a64Args, offPRowBase)
	}
	a.movZ(a64Row, 0, 0)

	// Fast path: 64-byte cache-line unrolled (4x16B) dual-accumulator NEON SinkCount
	// for Eq/Ne/Range/AlwaysTrue. Strictly uses V0..V7.
	useNEONCount := pl.sink == SinkCount && (pl.kind == packedEq || pl.kind == packedNe || pl.kind == packedRange || pl.kind == packedAlwaysTrue)
	if useNEONCount {
		laneW := uint32(16)
		if pl.width == 16 {
			laneW = 8
		}
		stepW := laneW * 4 // 64 bytes per cache-line iteration
		if pl.kind == packedAlwaysTrue {
			a.add(rCnt, rCnt, a64Count)
			a.strOff(rCnt, a64Args, offPOutCnt)
			a.patchCBZ(earlyRet, a64Count, a.pos())
			a.emit(a64RET)
			return finalizeARM64Packed(a.words)
		}

		// Broadcast predicate constants into V1 (lo/eq) and V2 (span).
		a.loadImm64(a64TmpA, int64(pl.lo))
		if pl.width == 8 {
			a.dup16B(1, a64TmpA)
		} else {
			a.dup8H(1, a64TmpA)
		}
		if pl.kind == packedRange {
			span := uint64(pl.hi-pl.lo) & 0xFFFF
			a.loadImm64(a64TmpA, int64(span))
			if pl.width == 8 {
				a.dup16B(2, a64TmpA)
			} else {
				a.dup8H(2, a64TmpA)
			}
		}

		a.cmpImm(a64Count, stepW)
		skipVec := a.pos()
		a.bCond(a64CondLT, 0)

		// Outer chunk loop: flushes V4+V3 every <= 240 vector steps (60 cache-line iters)
		// so byte lanes never overflow 255!
		outerHead := a.pos()
		if pl.kind == packedNe {
			a.orr(rStart, a64XZR, a64Row)
		}
		a.addImm(rEnd, a64Row, 240*laneW)
		a.cmp(rEnd, a64Count)
		a.csel(rEnd, rEnd, a64Count, a64CondLT)
		a.neonEor16B(4, 4, 4)
		a.neonEor16B(3, 3, 3)

		innerHead := a.pos()
		if pl.width == 8 {
			a.add(a64TmpA, rData, a64Row)
			a.ldrQOff(0, a64TmpA, 0)
			a.ldrQOff(5, a64TmpA, 16)
			a.ldrQOff(6, a64TmpA, 32)
			a.ldrQOff(7, a64TmpA, 48)
			switch pl.kind {
			case packedEq, packedNe:
				a.neonCmeq16B(0, 0, 1)
				a.neonCmeq16B(5, 5, 1)
				a.neonCmeq16B(6, 6, 1)
				a.neonCmeq16B(7, 7, 1)
			case packedRange:
				if pl.lo != 0 {
					a.neonSub16B(0, 0, 1)
					a.neonSub16B(5, 5, 1)
					a.neonSub16B(6, 6, 1)
					a.neonSub16B(7, 7, 1)
				}
				a.neonCmhs16B(0, 2, 0) // span >= (code - lo)
				a.neonCmhs16B(5, 2, 5)
				a.neonCmhs16B(6, 2, 6)
				a.neonCmhs16B(7, 2, 7)
			}
			// True lane is -1 -> subtracting into dual accumulators V4/V3 adds +1.
			a.neonSub16B(4, 4, 0)
			a.neonSub16B(3, 3, 5)
			a.neonSub16B(4, 4, 6)
			a.neonSub16B(3, 3, 7)
		} else {
			a.addLSL(a64TmpA, rData, a64Row, 1)
			a.ldrQOff(0, a64TmpA, 0)
			a.ldrQOff(5, a64TmpA, 16)
			a.ldrQOff(6, a64TmpA, 32)
			a.ldrQOff(7, a64TmpA, 48)
			switch pl.kind {
			case packedEq, packedNe:
				a.neonCmeq8H(0, 0, 1)
				a.neonCmeq8H(5, 5, 1)
				a.neonCmeq8H(6, 6, 1)
				a.neonCmeq8H(7, 7, 1)
			case packedRange:
				if pl.lo != 0 {
					a.neonSub8H(0, 0, 1)
					a.neonSub8H(5, 5, 1)
					a.neonSub8H(6, 6, 1)
					a.neonSub8H(7, 7, 1)
				}
				a.neonCmhs8H(0, 2, 0)
				a.neonCmhs8H(5, 2, 5)
				a.neonCmhs8H(6, 2, 6)
				a.neonCmhs8H(7, 2, 7)
			}
			a.neonSub8H(4, 4, 0)
			a.neonSub8H(3, 3, 5)
			a.neonSub8H(4, 4, 6)
			a.neonSub8H(3, 3, 7)
		}
		a.addImm(a64Row, a64Row, stepW)
		a.addImm(a64TmpA, a64Row, stepW-1)
		a.cmp(a64TmpA, rEnd)
		a.bCond(a64CondLT, innerHead-a.pos())

		// Merge dual accumulators and horizontally widen+sum into X3.
		if pl.width == 8 {
			a.neonAdd16B(4, 4, 3)
			a.neonUaddlp8H(5, 4)
			a.neonUaddlp4S(5, 5)
			a.neonUaddlp2D(5, 5)
		} else {
			a.neonAdd8H(4, 4, 3)
			a.neonUaddlp4S(5, 4)
			a.neonUaddlp2D(5, 5)
		}
		a.umovD(a64TmpA, 5, 0)
		a.umovD(a64TmpB, 5, 1)
		a.add(a64TmpA, a64TmpA, a64TmpB)
		if pl.kind == packedNe {
			a.sub(a64TmpB, a64Row, rStart)
			a.sub(a64TmpA, a64TmpB, a64TmpA)
		}
		a.add(rCnt, rCnt, a64TmpA)

		// If enough rows remain for another cache-line step, continue outer chunk.
		a.addImm(a64TmpA, a64Row, stepW-1)
		a.cmp(a64TmpA, a64Count)
		a.bCond(a64CondLT, outerHead-a.pos())
		a.patchBCond(skipVec, a64CondLT, a.pos())
	}

	// Tight scalar tail (and full path for SinkSumI64 / SinkFilterIndices / OpInBitset64).
	a.cmp(a64Row, a64Count)
	skipTail := a.pos()
	a.bCond(a64CondGE, 0)
	tailHead := a.pos()
	if pl.width == 8 {
		a.ldrBIdx(a64TmpA, rData, a64Row)
	} else {
		a.ldrHIdx(a64TmpA, rData, a64Row)
	}
	skipRow := emitARM64PackedPred(&a, pl, a64TmpA)
	if pl.sink == SinkFilterIndices {
		a.add(a64TmpB, rBase, a64Row)
		a.strWIdx4(a64TmpB, rIdx, rCnt)
	}
	a.addImm(rCnt, rCnt, 1)
	if pl.sink == SinkSumI64 {
		a.add(rSum, rSum, a64TmpA)
	}
	if skipRow >= 0 {
		a.patchCBZ(skipRow, a64TmpB, a.pos())
	}
	a.addImm(a64Row, a64Row, 1)
	a.cmp(a64Row, a64Count)
	a.bCond(a64CondLT, tailHead-a.pos())
	a.patchBCond(skipTail, a64CondGE, a.pos())

	a.strOff(rCnt, a64Args, offPOutCnt)
	if pl.sink == SinkSumI64 {
		a.strOff(rSum, a64Args, offPOutSum)
	}
	a.patchCBZ(earlyRet, a64Count, a.pos())
	a.emit(a64RET)
	return finalizeARM64Packed(a.words)
}

func emitARM64PackedScalar(pl packedPlan) ([]uint32, []byte, error) {
	var a a64Asm
	const (
		rCnt  uint32 = 6
		rSum  uint32 = 7
		rData uint32 = 8
		rIdx  uint32 = 9
		rBase uint32 = 10
	)
	a.ldrOff(a64Count, a64Args, offPRowCnt)
	earlyRet := a.pos()
	a.cbz(a64Count, 0)
	a.ldrOff(rData, a64Args, offPData)
	a.ldrOff(rCnt, a64Args, offPOutCnt)
	a.ldrOff(rSum, a64Args, offPOutSum)
	if pl.sink == SinkFilterIndices {
		a.ldrOff(rIdx, a64Args, offPOutIdx)
		a.ldrOff(rBase, a64Args, offPRowBase)
	}
	a.movZ(a64Row, 0, 0)
	loopHead := a.pos()
	if pl.width == 8 {
		a.ldrBIdx(a64TmpA, rData, a64Row)
	} else {
		a.ldrHIdx(a64TmpA, rData, a64Row)
	}
	skipRow := emitARM64PackedPred(&a, pl, a64TmpA)
	if pl.sink == SinkFilterIndices {
		a.add(a64TmpB, rBase, a64Row)
		a.strWIdx4(a64TmpB, rIdx, rCnt)
	}
	a.addImm(rCnt, rCnt, 1)
	if pl.sink == SinkSumI64 {
		a.add(rSum, rSum, a64TmpA)
	}
	if skipRow >= 0 {
		a.patchCBZ(skipRow, a64TmpB, a.pos())
	}
	a.addImm(a64Row, a64Row, 1)
	a.cmp(a64Row, a64Count)
	a.bCond(a64CondLT, loopHead-a.pos())
	a.strOff(rCnt, a64Args, offPOutCnt)
	if pl.sink == SinkSumI64 {
		a.strOff(rSum, a64Args, offPOutSum)
	}
	a.patchCBZ(earlyRet, a64Count, a.pos())
	a.emit(a64RET)
	return finalizeARM64Packed(a.words)
}

func emitARM64PackedPred(a *a64Asm, pl packedPlan, rCode uint32) int {
	switch pl.kind {
	case packedAlwaysTrue:
		return -1
	case packedEq:
		a.cmpConst(rCode, int64(pl.lo), a64TmpC)
		a.cset(a64TmpB, a64CondEQ)
	case packedNe:
		a.cmpConst(rCode, int64(pl.lo), a64TmpC)
		a.cset(a64TmpB, a64CondNE)
	case packedRange:
		span := int64(pl.hi - pl.lo)
		a.subConst(a64TmpB, rCode, int64(pl.lo), a64TmpC)
		if pl.width == 8 {
			a.movZ(a64TmpC, 0xFF, 0)
		} else {
			a.movZ(a64TmpC, 0xFFFF, 0)
		}
		a.and(a64TmpB, a64TmpB, a64TmpC)
		a.cmpConst(a64TmpB, span, a64TmpC)
		a.cset(a64TmpB, a64CondLS)
	case packedInBitset:
		a.loadImm64(a64TmpB, pl.forBase-pl.inBase)
		a.add(a64TmpB, rCode, a64TmpB)
		a.loadImm64(a64TmpC, int64(pl.inMask))
		a.lsrv(a64TmpC, a64TmpC, a64TmpB)
		a.movZ(a64TmpB, 1, 0)
		a.and(a64TmpC, a64TmpC, a64TmpB)
		a.loadImm64(a64TmpB, pl.forBase-pl.inBase)
		a.add(a64TmpB, rCode, a64TmpB)
		a.cmpImm(a64TmpB, 64)
		a.csel(a64TmpB, a64TmpC, a64XZR, a64CondCC)
	}
	skip := a.pos()
	a.cbz(a64TmpB, 0)
	return skip
}

func finalizeARM64Packed(words []uint32) ([]uint32, []byte, error) {
	if err := VerifyARM64PackedCode(words); err != nil {
		return nil, nil, err
	}
	raw := make([]byte, len(words)*4)
	for i, w := range words {
		binary.LittleEndian.PutUint32(raw[i*4:], w)
	}
	return words, raw, nil
}

// VerifyARM64PackedCode enforces strict register, SIMD V0..V7, read-only DataPtr,
// bounded-loop, and packedArgs offset safety before mapping executable pages.
func VerifyARM64PackedCode(words []uint32) error {
	if len(words) == 0 || words[len(words)-1] != a64RET {
		return fmt.Errorf("%w: packed ARM64 stream must end with RET", ErrVerifyRejected)
	}
	backBranches := 0
	for pc := range len(words) - 1 {
		w := words[pc]
		if (w&0xFFE0001F) == 0xD4000001 || (w&0xFFE00000) == 0xD4200000 ||
			(w&0xFF000000) == 0xD5000000 || (w&0xFC000000) == 0x94000000 ||
			(w&0xFFFFFC1F) == 0xD61F0000 || (w&0xFFFFFC1F) == 0xD63F0000 ||
			w == a64RET {
			return fmt.Errorf("%w: pc=%d forbidden ARM64 packed opcode %#08x", ErrVerifyRejected, pc, w)
		}
		rd := w & 31
		rn := (w >> 5) & 31
		rm := (w >> 16) & 31
		checkW := func(r uint32) error {
			if r >= 16 || r == a64Args {
				return fmt.Errorf("%w: pc=%d packed ARM64 writes forbidden X%d", ErrVerifyRejected, pc, r)
			}
			return nil
		}
		switch {
		case (w&0xFF800000) == 0xD2800000 || (w&0xFF800000) == 0xF2800000 || (w&0xFF800000) == 0x92800000:
			if err := checkW(rd); err != nil {
				return err
			}
		case (w&0xFFC00000) == 0x91000000 || (w&0xFFC00000) == 0xD1000000:
			if err := checkW(rd); err != nil {
				return err
			}
		case (w & 0xFFC00000) == 0xF1000000:
			if rd != 31 {
				return fmt.Errorf("%w: pc=%d SUBS imm must target XZR", ErrVerifyRejected, pc)
			}
		case (w & 0xFFE00000) == 0x8B000000:
			if err := checkW(rd); err != nil {
				return err
			}
		case (w&0xFFE0FC00) == 0xCB000000 || (w&0xFFE0FC00) == 0x8A000000 ||
			(w&0xFFE0FC00) == 0xAA000000 || (w&0xFFE0FC00) == 0x9AC02400:
			if err := checkW(rd); err != nil {
				return err
			}
		case (w & 0xFFE0FC00) == 0xEB000000:
			if rd != 31 {
				return fmt.Errorf("%w: pc=%d SUBS reg must target XZR", ErrVerifyRejected, pc)
			}
		case (w&0xFFE00C00) == 0x9A800000 || (w&0xFFE00C00) == 0x9A800400:
			if err := checkW(rd); err != nil {
				return err
			}
		case (w & 0xFFC00000) == 0xF9400000:
			if err := checkW(rd); err != nil {
				return err
			}
			off := ((w >> 10) & 0xFFF) << 3
			if rn != a64Args || off >= packedArgsSize {
				return fmt.Errorf("%w: pc=%d packed LDR invalid base=X%d off=%d", ErrVerifyRejected, pc, rn, off)
			}
		case (w & 0xFFC00000) == 0xF9000000:
			off := ((w >> 10) & 0xFFF) << 3
			if rn != a64Args || off < offPOutCnt || off >= packedArgsSize {
				return fmt.Errorf("%w: pc=%d packed STR forbidden base=X%d off=%d", ErrVerifyRejected, pc, rn, off)
			}
		case (w&0xFFE0FC00) == 0x38606800 || (w&0xFFE0FC00) == 0x78607800: // LDRB / LDRH
			if err := checkW(rd); err != nil {
				return err
			}
			if rn != 8 {
				return fmt.Errorf("%w: pc=%d packed LDRB/LDRH must use read-only DataPtr X8", ErrVerifyRejected, pc)
			}
		case (w & 0xFFE0FC00) == 0xB8207800: // STR Wt, [X9, X6, LSL #2]
			if rn != 9 {
				return fmt.Errorf("%w: pc=%d packed STR Wt must target OutIndices X9", ErrVerifyRejected, pc)
			}
		case (w & 0xFFC00000) == 0x3DC00000: // LDR Qd
			if rd > 7 || rn != a64TmpA {
				return fmt.Errorf("%w: pc=%d packed LDR Q invalid V%d [X%d]", ErrVerifyRejected, pc, rd, rn)
			}
		case (w&0xFFFFFC00) == 0x4E010C00 || (w&0xFFFFFC00) == 0x4E020C00: // DUP.16B / DUP.8H
			if rd > 7 || rn >= 16 {
				return fmt.Errorf("%w: pc=%d packed DUP invalid V%d, X%d", ErrVerifyRejected, pc, rd, rn)
			}
		case (w&0xFFE0FC00) == 0x6E201C00 || // EOR.16B
			(w&0xFFE0FC00) == 0x4E208400 || (w&0xFFE0FC00) == 0x4E608400 || // ADD.16B / ADD.8H
			(w&0xFFE0FC00) == 0x6E208400 || (w&0xFFE0FC00) == 0x6E608400 || // SUB.16B / SUB.8H
			(w&0xFFE0FC00) == 0x6E208C00 || (w&0xFFE0FC00) == 0x6E608C00 || // CMEQ.16B / CMEQ.8H
			(w&0xFFE0FC00) == 0x6E203C00 || (w&0xFFE0FC00) == 0x6E603C00: // CMHS.16B / CMHS.8H
			if rd > 7 || rn > 7 || rm > 7 {
				return fmt.Errorf("%w: pc=%d packed NEON op touches forbidden V%d/V%d/V%d", ErrVerifyRejected, pc, rd, rn, rm)
			}
		case (w&0xFFFFFC00) == 0x6E202800 || (w&0xFFFFFC00) == 0x6E602800 || (w&0xFFFFFC00) == 0x6EA02800: // UADDLP
			if rd > 7 || rn > 7 {
				return fmt.Errorf("%w: pc=%d packed UADDLP touches forbidden V%d/V%d", ErrVerifyRejected, pc, rd, rn)
			}
		case (w&0xFFFFFC00) == 0x4E083C00 || (w&0xFFFFFC00) == 0x4E183C00: // UMOV
			if err := checkW(rd); err != nil {
				return err
			}
			if rn > 7 {
				return fmt.Errorf("%w: pc=%d packed UMOV reads forbidden V%d", ErrVerifyRejected, pc, rn)
			}
		case (w & 0xFF000010) == 0x54000000: // B.cond
			imm := int32(w<<8) >> 13
			target := pc + int(imm)
			if target < 0 || target >= len(words) {
				return fmt.Errorf("%w: pc=%d packed B.cond oob", ErrVerifyRejected, pc)
			}
			if target <= pc {
				backBranches++
				if backBranches > 3 || (w&15) != a64CondLT {
					return fmt.Errorf("%w: pc=%d packed unguarded/excessive back branch", ErrVerifyRejected, pc)
				}
			}
		case (w&0xFF000000) == 0xB4000000 || (w&0xFF000000) == 0xB5000000: // CBZ/CBNZ forward
			imm := int32(w<<8) >> 13
			target := pc + int(imm)
			if target <= pc || target >= len(words) {
				return fmt.Errorf("%w: pc=%d packed CBZ/CBNZ invalid target", ErrVerifyRejected, pc)
			}
		default:
			return fmt.Errorf("%w: pc=%d unrecognized packed ARM64 word %#08x", ErrVerifyRejected, pc, w)
		}
	}
	return nil
}
