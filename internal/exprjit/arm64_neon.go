package exprjit

import (
	"encoding/binary"
	"fmt"
)

// Statically verified ARM64 NEON 2-wide 64-bit SIMD fast-path emitter.
// Strictly uses caller-saved vector registers V0..V7 (never V8..V31).
// Processes 2 rows per iteration using LDR Q, ADD.2D, SUB.2D, CMEQ.2D,
// CMGT.2D, AND.16B, ORR.16B, EOR.16B, BSL.16B, and finishes any odd trailing
// row with a 1-row scalar tail.
const (
	a64VRegLimit = 8 // V0..V7 only!
)

func (a *a64Asm) ldrQ(vd, rn uint32) {
	a.emit(0x3DC00000 | ((rn & 31) << 5) | (vd & 31))
}
func (a *a64Asm) dup2D(vd, rn uint32) {
	a.emit(0x4E080C00 | ((rn & 31) << 5) | (vd & 31))
}
func (a *a64Asm) umovD(rd, vn, lane uint32) {
	op := uint32(0x4E083C00)
	if lane == 1 {
		op = 0x4E183C00
	}
	a.emit(op | ((vn & 31) << 5) | (rd & 31))
}
func (a *a64Asm) neonAdd2D(vd, vn, vm uint32) {
	a.emit(0x4EE08400 | ((vm & 31) << 16) | ((vn & 31) << 5) | (vd & 31))
}
func (a *a64Asm) neonSub2D(vd, vn, vm uint32) {
	a.emit(0x6EE08400 | ((vm & 31) << 16) | ((vn & 31) << 5) | (vd & 31))
}
func (a *a64Asm) neonCmeq2D(vd, vn, vm uint32) {
	a.emit(0x6EE08C00 | ((vm & 31) << 16) | ((vn & 31) << 5) | (vd & 31))
}
func (a *a64Asm) neonCmgt2D(vd, vn, vm uint32) {
	a.emit(0x4EE03400 | ((vm & 31) << 16) | ((vn & 31) << 5) | (vd & 31))
}
func (a *a64Asm) neonCmge2D(vd, vn, vm uint32) {
	a.emit(0x4EE03C00 | ((vm & 31) << 16) | ((vn & 31) << 5) | (vd & 31))
}
func (a *a64Asm) neonCmhs2D(vd, vn, vm uint32) {
	a.emit(0x6EE03C00 | ((vm & 31) << 16) | ((vn & 31) << 5) | (vd & 31))
}
func (a *a64Asm) neonNot16B(vd, vn uint32) {
	a.emit(0x6E205800 | ((vn & 31) << 5) | (vd & 31))
}
func (a *a64Asm) neonNeg2D(vd, vn uint32) {
	a.emit(0x6EE0B800 | ((vn & 31) << 5) | (vd & 31))
}
func (a *a64Asm) neonAbs2D(vd, vn uint32) {
	a.emit(0x4EE0B800 | ((vn & 31) << 5) | (vd & 31))
}
func (a *a64Asm) neonAnd16B(vd, vn, vm uint32) {
	a.emit(0x4E201C00 | ((vm & 31) << 16) | ((vn & 31) << 5) | (vd & 31))
}
func (a *a64Asm) neonOrr16B(vd, vn, vm uint32) {
	a.emit(0x4EA01C00 | ((vm & 31) << 16) | ((vn & 31) << 5) | (vd & 31))
}
func (a *a64Asm) neonEor16B(vd, vn, vm uint32) {
	a.emit(0x6E201C00 | ((vm & 31) << 16) | ((vn & 31) << 5) | (vd & 31))
}
func (a *a64Asm) neonBsl16B(vd, vn, vm uint32) {
	a.emit(0x6E601C00 | ((vm & 31) << 16) | ((vn & 31) << 5) | (vd & 31))
}

// EligibleForARM64NEON reports whether vp can be compiled to the pure-register
// 2-wide ARM64 NEON fast loop (V0..V7 only, zero spills).
func EligibleForARM64NEON(vp *VerifiedProgram) bool {
	if vp == nil {
		return false
	}
	p := &vp.Program
	if p.Sink != SinkCount && p.Sink != SinkSumI64 {
		return false
	}
	if len(p.Nodes) > 6 {
		return false
	}
	hasBetween := false
	for _, n := range p.Nodes {
		switch n.Op {
		case OpColRef, OpConstI64, OpNeg, OpAbs, OpAdd, OpSub, OpBitAnd, OpBitOr, OpBitXor,
			OpEq, OpNe, OpLt, OpLe, OpGt, OpGe, OpAnd, OpOr, OpNot, OpSelect:
		case OpBetween:
			hasBetween = true
		default:
			return false
		}
	}
	if hasBetween && len(p.Nodes) > 5 && p.Sink != SinkCount {
		return false
	}
	return true
}

// EmitARM64NEON compiles an eligible NOT-NULL VerifiedProgram into a verified
// 2-wide 64-bit ARM64 NEON loop (V0..V5 hold live node vectors, V6=accumSum,
// V7=accumCount/scratch) with a 1-row scalar tail for odd RowCount.
func EmitARM64NEON(vp *VerifiedProgram) ([]uint32, []byte, error) {
	if !EligibleForARM64NEON(vp) {
		return nil, nil, ErrUnsupported
	}
	p := &vp.Program
	nodes := p.Nodes
	var a a64Asm

	// Register plan:
	//   X0 = argsPtr (immutable)
	//   X1 = rowIdx
	//   X2 = rowCount
	//   X3, X4, X5 = scratch
	//   X6 = outCount (scalar accumulator)
	//   X7 = outSum   (scalar accumulator)
	//   V0..V5 = SSA node vectors (max 6 nodes -> zero spills!)
	//   V6 = sum vector accumulator (for SinkSumI64)
	//   V7 = count vector accumulator (for SinkCount/SinkSumI64) / temp for BSL
	// Note: For SinkSumI64 we track all-1s mask (-1) per lane; negating count
	// sum gives exact matching row count!
	const (
		regCnt uint32 = 6
		regSum uint32 = 7
		vSum   uint32 = 6
		vCnt   uint32 = 7
	)

	a.ldrOff(a64Count, a64Args, offRowCount)
	earlyRet := a.pos()
	a.cbz(a64Count, 0)
	a.ldrOff(regCnt, a64Args, offOutCount)
	if p.Sink == SinkSumI64 {
		a.ldrOff(regSum, a64Args, offOutSum)
	}
	a.movZ(a64Row, 0, 0)

	// Zero NEON accumulators (EOR Vd.16B, Vd.16B, Vd.16B; avoids DUP Rn=31 which reads SP).
	a.neonEor16B(vCnt, vCnt, vCnt)
	if p.Sink == SinkSumI64 {
		a.neonEor16B(vSum, vSum, vSum)
	}

	// Skip 4-row unrolled NEON loop if RowCount < 4 (scalar tail handles 0..3).
	a.cmpImm(a64Count, 4)
	skipVec4 := a.pos()
	a.bCond(a64CondLT, 0)

	// Hoist column base pointers into X8..X15 (strictly < 16, untouched inside vec4Head)
	// and pre-broadcast OpConstI64 nodes into their permanent V0..V5 lanes.
	for c := range p.NumCols {
		a.ldrOff(uint32(8+c), a64Args, offCols+uint32(c)*8)
	}
	for i, n := range nodes {
		if n.Op == OpConstI64 {
			a.loadImm64(a64TmpA, n.Imm)
			a.dup2D(uint32(i), a64TmpA)
		}
	}

	emitNEONPair := func(rowOff uint32) {
		// Preload node values into V0..Vlen(nodes)-1.
		// Bool nodes in NEON use full-lane mask (0 or -1) for zero-overhead
		// AND/OR/NOT/BSL/SUB accumulation.
		vScr := uint32(5)
		if p.Sink == SinkCount {
			vScr = vSum
		}
		for i, n := range nodes {
			vd := uint32(i)
			switch n.Op {
			case OpColRef:
				a.addLSL(a64TmpA, uint32(8+int(n.Col)), a64Row, 3)
				a.ldrQOff(vd, a64TmpA, rowOff*8)
			case OpConstI64:
				// Already broadcast into vd before loop entry.
			case OpNeg:
				a.neonNeg2D(vd, uint32(n.A))
			case OpAbs:
				a.neonAbs2D(vd, uint32(n.A))
			case OpAdd:
				a.neonAdd2D(vd, uint32(n.A), uint32(n.B))
			case OpSub:
				a.neonSub2D(vd, uint32(n.A), uint32(n.B))
			case OpBitAnd, OpAnd:
				a.neonAnd16B(vd, uint32(n.A), uint32(n.B))
			case OpBitOr, OpOr:
				a.neonOrr16B(vd, uint32(n.A), uint32(n.B))
			case OpBitXor:
				a.neonEor16B(vd, uint32(n.A), uint32(n.B))
			case OpNot:
				a.neonNot16B(vd, uint32(n.A))
			case OpEq:
				a.neonCmeq2D(vd, uint32(n.A), uint32(n.B))
			case OpNe:
				a.neonCmeq2D(vd, uint32(n.A), uint32(n.B))
				a.neonNot16B(vd, vd)
			case OpGt:
				a.neonCmgt2D(vd, uint32(n.A), uint32(n.B))
			case OpLt:
				a.neonCmgt2D(vd, uint32(n.B), uint32(n.A))
			case OpGe:
				a.neonCmge2D(vd, uint32(n.A), uint32(n.B))
			case OpLe:
				a.neonCmge2D(vd, uint32(n.B), uint32(n.A))
			case OpBetween:
				// Exact for all signed int64 values including lo > hi, MinInt64, MaxInt64.
				// Use vd=vScr? No, write C>=A to vScr first so n.A==vd stays safe.
				a.neonCmge2D(vScr, uint32(n.C), uint32(n.A))
				a.neonCmge2D(vd, uint32(n.A), uint32(n.B))
				a.neonAnd16B(vd, vd, vScr)
			case OpSelect:
				// BSL Vd, Vn, Vm replaces Vd with (Vd & Vn) | (~Vd & Vm).
				// Copy condition mask into vd, then emit BSL.
				a.neonOrr16B(vd, uint32(n.A), uint32(n.A))
				a.neonBsl16B(vd, uint32(n.B), uint32(n.C))
			}
		}

		// Accumulate 2 lanes directly into vCnt / vSum (note: mask is -1 for true, 0 for false).
		if p.FilterNode >= 0 {
			vf := uint32(p.FilterNode)
			// vCnt -= mask  (since true lane == -1, subtracting -1 adds +1!)
			a.neonSub2D(vCnt, vCnt, vf)
			if p.Sink == SinkSumI64 {
				vv := uint32(p.ValueNode)
				// vf is dead after vCnt -= vf; even if vf == vv, vf & vf == vf is exact.
				vScratch := uint32(5)
				if len(nodes) > 5 {
					vScratch = vf
				}
				a.neonAnd16B(vScratch, vf, vv)
				a.neonAdd2D(vSum, vSum, vScratch)
			}
		} else {
			a.addImm(regCnt, regCnt, 2)
			if p.Sink == SinkSumI64 {
				a.neonAdd2D(vSum, vSum, uint32(p.ValueNode))
			}
		}
	}

	// 4-row unrolled NEON loop (2 x 2-wide pairs) cuts loop branch overhead in half.
	vec4Head := a.pos()
	emitNEONPair(0)
	emitNEONPair(2)
	// Verified 4-row advance tail: ADD X1, X1, #4; ADD X3, X1, #3; CMP X3, X2; B.LT
	a.addImm(a64Row, a64Row, 4)
	a.addImm(a64TmpA, a64Row, 3)
	a.cmp(a64TmpA, a64Count)
	a.bCond(a64CondLT, vec4Head-a.pos())

	// Reduce vector accumulators into scalar X6/X7.
	a.umovD(a64TmpA, vCnt, 0)
	a.add(regCnt, regCnt, a64TmpA)
	a.umovD(a64TmpA, vCnt, 1)
	a.add(regCnt, regCnt, a64TmpA)
	if p.Sink == SinkSumI64 {
		a.umovD(a64TmpA, vSum, 0)
		a.add(regSum, regSum, a64TmpA)
		a.umovD(a64TmpA, vSum, 1)
		a.add(regSum, regSum, a64TmpA)
	}
	a.patchBCond(skipVec4, a64CondLT, a.pos())

	// Scalar tail loop for remaining 0..3 rows.
	a.cmp(a64Row, a64Count)
	skipTail := a.pos()
	a.bCond(a64CondGE, 0)
	tailHead := a.pos()
	// Evaluate remaining single row in scalar X8..X13 (zero spill since <= 6 nodes).
	for i, n := range nodes {
		rd := uint32(8 + i)
		switch n.Op {
		case OpColRef:
			a.ldrOff(a64TmpA, a64Args, offCols+uint32(n.Col)*8)
			a.ldrIdx8(rd, a64TmpA, a64Row)
		case OpConstI64:
			a.loadImm64(rd, n.Imm)
		case OpNeg:
			a.sub(rd, a64XZR, uint32(8+n.A))
		case OpAbs:
			a.cmpImm(uint32(8+n.A), 0)
			a.cneg(rd, uint32(8+n.A), a64CondLT)
		case OpAdd:
			a.add(rd, uint32(8+n.A), uint32(8+n.B))
		case OpSub:
			a.sub(rd, uint32(8+n.A), uint32(8+n.B))
		case OpBitAnd, OpAnd:
			a.and(rd, uint32(8+n.A), uint32(8+n.B))
		case OpBitOr, OpOr:
			a.orr(rd, uint32(8+n.A), uint32(8+n.B))
		case OpBitXor:
			a.eor(rd, uint32(8+n.A), uint32(8+n.B))
		case OpNot:
			a.movN(a64TmpA, 0, 0)
			a.eor(rd, uint32(8+n.A), a64TmpA)
		case OpEq, OpNe, OpLt, OpLe, OpGt, OpGe:
			a.cmp(uint32(8+n.A), uint32(8+n.B))
			a.cset(rd, a.a64CondForCmp(n.Op))
			a.sub(rd, a64XZR, rd) // match -1/0 mask convention
		case OpBetween:
			a.cmp(uint32(8+n.A), uint32(8+n.B))
			a.cset(a64TmpA, a64CondGE)
			a.cmp(uint32(8+n.A), uint32(8+n.C))
			a.cset(a64TmpB, a64CondLE)
			a.and(rd, a64TmpA, a64TmpB)
			a.sub(rd, a64XZR, rd)
		case OpSelect:
			a.cmpImm(uint32(8+n.A), 0)
			a.csel(rd, uint32(8+n.B), uint32(8+n.C), a64CondNE)
		}
	}
	if p.FilterNode >= 0 {
		rf := uint32(8 + p.FilterNode)
		a.sub(regCnt, regCnt, rf)
		if p.Sink == SinkSumI64 {
			a.and(a64TmpA, rf, uint32(8+p.ValueNode))
			a.add(regSum, regSum, a64TmpA)
		}
	} else {
		a.addImm(regCnt, regCnt, 1)
		if p.Sink == SinkSumI64 {
			a.add(regSum, regSum, uint32(8+p.ValueNode))
		}
	}
	a.addImm(a64Row, a64Row, 1)
	a.cmp(a64Row, a64Count)
	a.bCond(a64CondLT, tailHead-a.pos())
	a.patchBCond(skipTail, a64CondGE, a.pos())

	// Epilogue.
	a.strOff(regCnt, a64Args, offOutCount)
	if p.Sink == SinkSumI64 {
		a.strOff(regSum, a64Args, offOutSum)
	}
	a.patchCBZ(earlyRet, a64Count, a.pos())
	a.emit(a64RET)

	if err := VerifyARM64Code(a.words); err != nil {
		return nil, nil, fmt.Errorf("%w (neon, words=%d)", err, len(a.words))
	}
	raw := make([]byte, len(a.words)*4)
	for i, w := range a.words {
		binary.LittleEndian.PutUint32(raw[i*4:], w)
	}
	return a.words, raw, nil
}
