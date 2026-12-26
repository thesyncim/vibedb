package exprjit

import (
	"encoding/binary"
	"fmt"
)

const (
	splitMix64C1 int64 = -4658895280553007687 // 0xbf58476d1ce4e5b9
	splitMix64C2 int64 = -7723592293110705685 // 0x94d049bb133111eb
)

// EmitARM64Hash compiles a verified SinkHashGroupSum program into ARM64
// machine code with a dedicated bounded linear-probing loop (step < hashCap),
// verified by VerifyARM64HashCode. Returns (words, bytes, fastNoNullBytes, err).
// Uses HashCounts[slot] == 0 as the empty sentinel so every int64 key (including
// 0, -1, MinInt64, MaxInt64) is supported with zero reserved key values.
func EmitARM64Hash(vp *VerifiedProgram) ([]uint32, []byte, []byte, error) {
	if vp == nil || vp.Program.Sink != SinkHashGroupSum {
		return nil, nil, nil, ErrInvalidIR
	}
	if vp.UsesF64 {
		return nil, nil, nil, ErrUnsupported
	}
	words, raw, err := emitARM64HashGeneral(vp)
	if err != nil {
		return nil, nil, nil, err
	}
	var noNullRaw []byte
	if eligibleARM64HashFast(vp) {
		if _, fastRaw, ferr := emitARM64HashFast(vp); ferr == nil {
			noNullRaw = fastRaw
		}
	}
	return words, raw, noNullRaw, nil
}

// eligibleARM64HashFast reports whether vp is a direct un-filtered
// SinkHashGroupSum over a single value column (no nulls fast path).
func eligibleARM64HashFast(vp *VerifiedProgram) bool {
	p := &vp.Program
	return p.FilterNode < 0 && p.ValueNode >= 0 && p.Nodes[p.ValueNode].Op == OpColRef && !vp.UsesBitset && vp.BitsetSlotMask == 0
}

func emitARM64SplitMix64(a *a64Asm, dst, src, tmpA, tmpB uint32) {
	a.lsrImm(tmpA, src, 30)
	a.eor(dst, src, tmpA)
	a.loadImm64(tmpB, splitMix64C1)
	a.mul(dst, dst, tmpB)
	a.lsrImm(tmpA, dst, 27)
	a.eor(dst, dst, tmpA)
	a.loadImm64(tmpB, splitMix64C2)
	a.mul(dst, dst, tmpB)
	a.lsrImm(tmpA, dst, 31)
	a.eor(dst, dst, tmpA)
}

func emitARM64HashProbe(a *a64Asm, rKey, rVal, rCap, rMask, rKeys, rSums, rCnts, rSlot, rStep, rOutCnt uint32) int {
	emitARM64SplitMix64(a, rSlot, rKey, a64TmpA, a64TmpB)
	a.and(rSlot, rSlot, rMask)
	a.movZ(rStep, 0, 0)

	probeHead := a.pos()
	a.ldrIdx8(a64TmpA, rCnts, rSlot)
	emptyBranch := a.pos()
	a.cbz(a64TmpA, 0)
	a.ldrIdx8(a64TmpB, rKeys, rSlot)
	a.cmp(a64TmpB, rKey)
	matchBranch := a.pos()
	a.bCond(a64CondEQ, 0)
	a.addImm(rSlot, rSlot, 1)
	a.and(rSlot, rSlot, rMask)
	a.addImm(rStep, rStep, 1)
	a.cmp(rStep, rCap)
	a.bCond(a64CondCC, probeHead-a.pos())

	// Overflow: table is completely full.
	a.movZ(a64TmpA, 1, 0)
	a.strOff(a64TmpA, a64Args, offHashOverflow)
	jmpDone1 := a.pos()
	a.b(0)

	// Empty slot: insert (key, val, count=1).
	a.patchCBZ(emptyBranch, a64TmpA, a.pos())
	a.strIdx8(rKey, rKeys, rSlot)
	a.strIdx8(rVal, rSums, rSlot)
	a.movZ(a64TmpA, 1, 0)
	a.strIdx8(a64TmpA, rCnts, rSlot)
	a.addImm(rOutCnt, rOutCnt, 1)
	jmpDone2 := a.pos()
	a.b(0)

	// Matching key: accumulate sum and count.
	a.patchBCond(matchBranch, a64CondEQ, a.pos())
	a.ldrIdx8(a64TmpB, rSums, rSlot)
	a.add(a64TmpB, a64TmpB, rVal)
	a.strIdx8(a64TmpB, rSums, rSlot)
	a.addImm(a64TmpA, a64TmpA, 1)
	a.strIdx8(a64TmpA, rCnts, rSlot)
	a.addImm(rOutCnt, rOutCnt, 1)

	done := a.pos()
	a.patch(jmpDone1, 0x14000000|(uint32(done-jmpDone1)&0x03FFFFFF))
	a.patch(jmpDone2, 0x14000000|(uint32(done-jmpDone2)&0x03FFFFFF))
	return done
}

// emitARM64HashFast hoists all column and hash-table pointers into X8..X13 for
// zero-null unfiltered GROUP BY key SUM(val) with zero spills and zero args
// reloads inside the outer loop.
func emitARM64HashFast(vp *VerifiedProgram) ([]uint32, []byte, error) {
	p := &vp.Program
	gc := uint32(p.GroupCol)
	vc := uint32(p.Nodes[p.ValueNode].Col)

	const (
		rKey    uint32 = 6
		rVal    uint32 = 7
		rGrpCol uint32 = 8
		rCap    uint32 = 9
		rOutCnt uint32 = 10
		rKeys   uint32 = 11
		rSums   uint32 = 12
		rCnts   uint32 = 13
		rSlot   uint32 = 14
		rStep   uint32 = 15
	)

	var a a64Asm
	a.ldrOff(a64Count, a64Args, offRowCount)
	earlyRet := a.pos()
	a.cbz(a64Count, 0)
	a.ldrOff(rCap, a64Args, offHashCap)
	a.ldrOff(rOutCnt, a64Args, offOutCount)
	a.ldrOff(rKeys, a64Args, offHashKeysPtr)
	a.ldrOff(rSums, a64Args, offHashSumsPtr)
	a.ldrOff(rCnts, a64Args, offHashCountsPtr)
	a.ldrOff(rGrpCol, a64Args, offCols+gc*8)
	a.movZ(a64Row, 0, 0)

	loopHead := a.pos()
	a.ldrIdx8(rKey, rGrpCol, a64Row)
	if vc == gc {
		a.orr(rVal, a64XZR, rKey)
	} else {
		a.ldrOff(a64TmpC, a64Args, offCols+vc*8)
		a.ldrIdx8(rVal, a64TmpC, a64Row)
	}

	emitARM64SplitMix64(&a, rSlot, rKey, a64TmpA, a64TmpB)
	a.subImm(a64TmpC, rCap, 1) // rMask = rCap - 1 in parallel; frees X10 for rOutCnt!
	a.and(rSlot, rSlot, a64TmpC)
	a.movZ(rStep, 0, 0)

	probeHead := a.pos()
	a.ldrIdx8(a64TmpA, rCnts, rSlot)
	emptyBranch := a.pos()
	a.cbz(a64TmpA, 0)
	a.ldrIdx8(a64TmpB, rKeys, rSlot)
	a.cmp(a64TmpB, rKey)
	matchBranch := a.pos()
	a.bCond(a64CondEQ, 0)
	a.addImm(rSlot, rSlot, 1)
	a.and(rSlot, rSlot, a64TmpC)
	a.addImm(rStep, rStep, 1)
	a.cmp(rStep, rCap)
	a.bCond(a64CondCC, probeHead-a.pos())

	a.movZ(a64TmpA, 1, 0)
	a.strOff(a64TmpA, a64Args, offHashOverflow)
	jmpDone1 := a.pos()
	a.b(0)

	a.patchCBZ(emptyBranch, a64TmpA, a.pos())
	a.strIdx8(rKey, rKeys, rSlot)
	a.strIdx8(rVal, rSums, rSlot)
	a.movZ(a64TmpA, 1, 0)
	a.strIdx8(a64TmpA, rCnts, rSlot)
	a.addImm(rOutCnt, rOutCnt, 1)
	jmpDone2 := a.pos()
	a.b(0)

	a.patchBCond(matchBranch, a64CondEQ, a.pos())
	a.ldrIdx8(a64TmpB, rSums, rSlot)
	a.add(a64TmpB, a64TmpB, rVal)
	a.strIdx8(a64TmpB, rSums, rSlot)
	a.addImm(a64TmpA, a64TmpA, 1)
	a.strIdx8(a64TmpA, rCnts, rSlot)
	a.addImm(rOutCnt, rOutCnt, 1)

	done := a.pos()
	a.patch(jmpDone1, 0x14000000|(uint32(done-jmpDone1)&0x03FFFFFF))
	a.patch(jmpDone2, 0x14000000|(uint32(done-jmpDone2)&0x03FFFFFF))

	a.addImm(a64Row, a64Row, 1)
	a.cmp(a64Row, a64Count)
	a.bCond(a64CondLT, loopHead-a.pos())

	a.strOff(rOutCnt, a64Args, offOutCount)
	a.patchCBZ(earlyRet, a64Count, a.pos())
	a.emit(a64RET)
	return finalizeARM64Hash(a.words)
}

func emitARM64HashGeneral(vp *VerifiedProgram) ([]uint32, []byte, error) {
	p := &vp.Program
	nodes := p.Nodes
	var a a64Asm

	// All node values live in args.Spill so X8..X15 remain available for the
	// hoisted hash-table probe loop without spilling live pointers per row.
	loadNode := func(dst uint32, idx int) {
		a.ldrOff(a64TmpC, a64Args, offSpill)
		a.ldrOff(dst, a64TmpC, uint32(idx*8))
	}
	storeNode := func(idx int, src uint32) {
		a.ldrOff(a64TmpC, a64Args, offSpill)
		a.strOff(src, a64TmpC, uint32(idx*8))
	}

	const (
		rOutCnt uint32 = 8
		rCap    uint32 = 9
		rMask   uint32 = 10
		rKeys   uint32 = 11
		rSums   uint32 = 12
		rCnts   uint32 = 13
		rSlot   uint32 = 14
		rStep   uint32 = 15
	)

	a.ldrOff(a64Count, a64Args, offRowCount)
	earlyRet := a.pos()
	a.cbz(a64Count, 0)
	a.ldrOff(rCap, a64Args, offHashCap)
	a.movZ(a64TmpA, 1, 0)
	a.sub(rMask, rCap, a64TmpA)
	a.ldrOff(rKeys, a64Args, offHashKeysPtr)
	a.ldrOff(rSums, a64Args, offHashSumsPtr)
	a.ldrOff(rCnts, a64Args, offHashCountsPtr)
	a.ldrOff(rOutCnt, a64Args, offOutCount)
	a.movZ(a64Row, 0, 0)

	loopHead := a.pos()
	a.movZ(a64NullLo, 0, 0)
	a.movZ(a64NullHi, 0, 0)

	for i, n := range nodes {
		switch n.Op {
		case OpColRef:
			c := uint32(n.Col)
			a.ldrOff(a64TmpA, a64Args, offCols+c*8)
			a.ldrIdx8(a64TmpA, a64TmpA, a64Row)
			storeNode(i, a64TmpA)
			a.ldrOff(a64TmpA, a64Args, offColNulls+c*8)
			skipN := a.pos()
			a.cbz(a64TmpA, 0)
			a.lsrImm(a64TmpB, a64Row, 6)
			a.ldrIdx8(a64TmpA, a64TmpA, a64TmpB)
			a.lsrv(a64TmpA, a64TmpA, a64Row)
			a.setNull(i, a64TmpA)
			a.patchCBZ(skipN, a64TmpA, a.pos())
		case OpConstI64:
			a.loadImm64(a64TmpA, n.Imm)
			storeNode(i, a64TmpA)
		case OpNeg:
			loadNode(a64TmpA, int(n.A))
			a.sub(a64TmpA, a64XZR, a64TmpA)
			storeNode(i, a64TmpA)
			a.getNull(a64TmpA, int(n.A))
			a.setNull(i, a64TmpA)
		case OpAbs:
			loadNode(a64TmpA, int(n.A))
			a.cmp(a64TmpA, a64XZR)
			a.cneg(a64TmpA, a64TmpA, a64CondLT)
			storeNode(i, a64TmpA)
			a.getNull(a64TmpA, int(n.A))
			a.setNull(i, a64TmpA)
		case OpAdd, OpSub, OpMul, OpBitAnd, OpBitOr, OpBitXor, OpShl, OpShr:
			loadNode(a64TmpA, int(n.A))
			loadNode(a64TmpB, int(n.B))
			switch n.Op {
			case OpAdd:
				a.add(a64TmpA, a64TmpA, a64TmpB)
			case OpSub:
				a.sub(a64TmpA, a64TmpA, a64TmpB)
			case OpMul:
				a.mul(a64TmpA, a64TmpA, a64TmpB)
			case OpBitAnd:
				a.and(a64TmpA, a64TmpA, a64TmpB)
			case OpBitOr:
				a.orr(a64TmpA, a64TmpA, a64TmpB)
			case OpBitXor:
				a.eor(a64TmpA, a64TmpA, a64TmpB)
			case OpShl:
				a.lslv(a64TmpA, a64TmpA, a64TmpB)
			case OpShr:
				a.asrv(a64TmpA, a64TmpA, a64TmpB)
			}
			storeNode(i, a64TmpA)
			a.getNull(a64TmpA, int(n.A))
			a.getNull(a64TmpB, int(n.B))
			a.orr(a64TmpA, a64TmpA, a64TmpB)
			a.setNull(i, a64TmpA)
		case OpEq, OpNe, OpLt, OpLe, OpGt, OpGe, OpPrefixEq, OpPrefixLt:
			loadNode(a64TmpA, int(n.A))
			loadNode(a64TmpB, int(n.B))
			a.cmp(a64TmpA, a64TmpB)
			cond := a64CondEQ
			switch n.Op {
			case OpEq, OpPrefixEq:
				cond = a64CondEQ
			case OpNe:
				cond = a64CondNE
			case OpLt:
				cond = a64CondLT
			case OpPrefixLt:
				cond = a64CondCC
			case OpLe:
				cond = a64CondLE
			case OpGt:
				cond = a64CondGT
			case OpGe:
				cond = a64CondGE
			}
			a.cset(a64TmpA, cond)
			storeNode(i, a64TmpA)
			a.getNull(a64TmpA, int(n.A))
			a.getNull(a64TmpB, int(n.B))
			a.orr(a64TmpA, a64TmpA, a64TmpB)
			a.setNull(i, a64TmpA)
		case OpHashMix64:
			loadNode(a64TmpA, int(n.A))
			emitARM64SplitMix64(&a, a64TmpA, a64TmpA, a64TmpB, a64TmpC)
			storeNode(i, a64TmpA)
			a.getNull(a64TmpA, int(n.A))
			a.setNull(i, a64TmpA)
		case OpNullIf:
			a.getNull(a64TmpA, int(n.A))
			a.getNull(a64TmpB, int(n.B))
			a.orr(a64TmpC, a64TmpA, a64TmpB)
			loadNode(a64TmpA, int(n.A))
			loadNode(a64TmpB, int(n.B))
			a.cmp(a64TmpA, a64TmpB)
			a.cset(a64TmpB, a64CondEQ)
			a.bic(a64TmpB, a64TmpB, a64TmpC)
			a.cmp(a64TmpB, a64XZR)
			a.csel(a64TmpA, a64XZR, a64TmpA, a64CondNE)
			storeNode(i, a64TmpA)
			a.getNull(a64TmpA, int(n.A))
			a.orr(a64TmpA, a64TmpA, a64TmpB)
			a.setNull(i, a64TmpA)
		case OpIsDistinctFrom:
			a.getNull(a64TmpA, int(n.A))
			a.getNull(a64TmpB, int(n.B))
			a.cmp(a64TmpA, a64TmpB)
			diffN := a.pos()
			a.bCond(a64CondNE, 0)
			bothN := a.pos()
			a.cbnz(a64TmpA, 0)
			loadNode(a64TmpA, int(n.A))
			loadNode(a64TmpB, int(n.B))
			a.cmp(a64TmpA, a64TmpB)
			a.cset(a64TmpA, a64CondNE)
			doneDF1 := a.pos()
			a.b(0)
			a.patchCBNZ(bothN, a64TmpA, a.pos())
			a.movZ(a64TmpA, 0, 0)
			doneDF2 := a.pos()
			a.b(0)
			a.patchBCond(diffN, a64CondNE, a.pos())
			a.movZ(a64TmpA, 1, 0)
			doneDF := a.pos()
			a.patch(doneDF1, 0x14000000|(uint32(doneDF-doneDF1)&0x03FFFFFF))
			a.patch(doneDF2, 0x14000000|(uint32(doneDF-doneDF2)&0x03FFFFFF))
			storeNode(i, a64TmpA)
			a.movZ(a64TmpA, 0, 0)
			a.setNull(i, a64TmpA)
		case OpBetween:
			loadNode(a64TmpA, int(n.A))
			loadNode(a64TmpB, int(n.B))
			a.cmp(a64TmpA, a64TmpB)
			a.cset(rSlot, a64CondGE)
			loadNode(a64TmpB, int(n.C))
			a.cmp(a64TmpA, a64TmpB)
			a.cset(rStep, a64CondLE)
			a.and(a64TmpA, rSlot, rStep)
			storeNode(i, a64TmpA)
			a.getNull(a64TmpA, int(n.A))
			a.getNull(a64TmpB, int(n.B))
			a.orr(a64TmpA, a64TmpA, a64TmpB)
			a.getNull(a64TmpB, int(n.C))
			a.orr(a64TmpA, a64TmpA, a64TmpB)
			a.setNull(i, a64TmpA)
		case OpNot:
			loadNode(a64TmpA, int(n.A))
			a.movZ(a64TmpB, 1, 0)
			a.eor(a64TmpA, a64TmpA, a64TmpB)
			storeNode(i, a64TmpA)
			a.getNull(a64TmpA, int(n.A))
			a.setNull(i, a64TmpA)
		case OpAnd:
			a.getNull(a64TmpA, int(n.A))
			loadNode(rSlot, int(n.A))
			a.movZ(a64TmpB, 1, 0)
			a.eor(rStep, rSlot, a64TmpB)
			a.bic(rStep, rStep, a64TmpA)
			loadNode(a64TmpB, int(n.B))
			a.getNull(a64TmpC, int(n.B))
			a.movZ(a64TmpA, 1, 0)
			a.eor(a64TmpA, a64TmpB, a64TmpA)
			a.bic(a64TmpA, a64TmpA, a64TmpC)
			a.orr(rStep, rStep, a64TmpA)
			// result val = A & B & !eitherFalse
			a.and(rSlot, rSlot, a64TmpB)
			a.bic(rSlot, rSlot, rStep)
			storeNode(i, rSlot)
			// result null = (nullA | nullB) & !eitherFalse
			a.getNull(a64TmpA, int(n.A))
			a.getNull(a64TmpB, int(n.B))
			a.orr(a64TmpA, a64TmpA, a64TmpB)
			a.bic(a64TmpA, a64TmpA, rStep)
			a.setNull(i, a64TmpA)
		case OpOr:
			a.getNull(a64TmpA, int(n.A))
			loadNode(rSlot, int(n.A))
			a.bic(rStep, rSlot, a64TmpA)
			loadNode(a64TmpB, int(n.B))
			a.getNull(a64TmpC, int(n.B))
			a.bic(a64TmpA, a64TmpB, a64TmpC)
			a.orr(rStep, rStep, a64TmpA)
			a.orr(a64TmpA, a64XZR, rStep)
			storeNode(i, a64TmpA)
			a.getNull(a64TmpA, int(n.A))
			a.getNull(a64TmpB, int(n.B))
			a.orr(a64TmpA, a64TmpA, a64TmpB)
			a.bic(a64TmpA, a64TmpA, rStep)
			a.setNull(i, a64TmpA)
		case OpIsNull:
			a.getNull(a64TmpA, int(n.A))
			storeNode(i, a64TmpA)
			a.movZ(a64TmpA, 0, 0)
			a.setNull(i, a64TmpA)
		case OpIsNotNull:
			a.getNull(a64TmpA, int(n.A))
			a.movZ(a64TmpB, 1, 0)
			a.eor(a64TmpA, a64TmpA, a64TmpB)
			storeNode(i, a64TmpA)
			a.movZ(a64TmpA, 0, 0)
			a.setNull(i, a64TmpA)
		case OpSelect:
			a.getNull(a64TmpA, int(n.A))
			loadNode(a64TmpB, int(n.A))
			a.bic(rSlot, a64TmpB, a64TmpA) // cond = !nullA && valA!=0
			a.cmp(rSlot, a64XZR)
			loadNode(a64TmpA, int(n.B))
			loadNode(a64TmpB, int(n.C))
			a.csel(a64TmpA, a64TmpA, a64TmpB, a64CondNE)
			storeNode(i, a64TmpA)
			a.getNull(a64TmpA, int(n.B))
			a.getNull(a64TmpB, int(n.C))
			a.cmp(rSlot, a64XZR)
			a.csel(a64TmpA, a64TmpA, a64TmpB, a64CondNE)
			a.setNull(i, a64TmpA)
		case OpCoalesce:
			a.getNull(rSlot, int(n.A))
			a.cmp(rSlot, a64XZR)
			loadNode(a64TmpA, int(n.A))
			loadNode(a64TmpB, int(n.B))
			a.csel(a64TmpA, a64TmpA, a64TmpB, a64CondEQ)
			storeNode(i, a64TmpA)
			a.getNull(a64TmpB, int(n.B))
			a.cmp(rSlot, a64XZR)
			a.csel(a64TmpA, a64XZR, a64TmpB, a64CondEQ)
			a.setNull(i, a64TmpA)
		case OpMin2, OpMax2:
			loadNode(a64TmpA, int(n.A))
			loadNode(a64TmpB, int(n.B))
			a.cmp(a64TmpA, a64TmpB)
			cond := a64CondLE
			if n.Op == OpMax2 {
				cond = a64CondGE
			}
			a.csel(a64TmpA, a64TmpA, a64TmpB, cond)
			storeNode(i, a64TmpA)
			a.getNull(a64TmpA, int(n.A))
			a.getNull(a64TmpB, int(n.B))
			a.orr(a64TmpA, a64TmpA, a64TmpB)
			a.setNull(i, a64TmpA)
		case OpDivConst, OpModConst:
			loadNode(a64TmpA, int(n.A))
			a.emitMagicDivMod(a64TmpA, a64TmpA, n.Imm, n.Op == OpModConst)
			storeNode(i, a64TmpA)
			a.getNull(a64TmpA, int(n.A))
			a.setNull(i, a64TmpA)
		case OpInBitset64:
			loadNode(a64TmpA, int(n.A))
			a.loadImm64(a64TmpB, n.Imm)
			a.sub(a64TmpA, a64TmpA, a64TmpB)
			a.cmpImm(a64TmpA, 64)
			a.loadImm64(a64TmpB, int64(n.Mask))
			a.lsrv(a64TmpB, a64TmpB, a64TmpA)
			a.movZ(a64TmpC, 1, 0)
			a.and(a64TmpB, a64TmpB, a64TmpC)
			a.csel(a64TmpA, a64TmpB, a64XZR, a64CondCC)
			storeNode(i, a64TmpA)
			a.getNull(a64TmpA, int(n.A))
			a.setNull(i, a64TmpA)
		case OpBitsetLookup, OpBitsetSlot:
			ptrOff, bitsOff := uint32(offBitsetPtr), uint32(offBitsetBits)
			if n.Op == OpBitsetSlot {
				slot := int(n.Imm)
				if slot < 0 || slot >= MaxBitsets {
					return nil, nil, ErrInvalidIR
				}
				ptrOff = uint32(offBitsetSlotsPtr + slot*8)
				bitsOff = uint32(offBitsetSlotsBits + slot*8)
			}
			loadNode(a64TmpA, int(n.A))
			a.ldrOff(a64TmpB, a64Args, bitsOff)
			a.cmp(a64TmpA, a64TmpB)
			oob := a.pos()
			a.bCond(2, 0) // HS (unsigned >=)
			a.lsrImm(a64TmpB, a64TmpA, 6)
			a.ldrOff(a64TmpC, a64Args, ptrOff)
			a.ldrIdx8(a64TmpB, a64TmpC, a64TmpB)
			a.lsrv(a64TmpB, a64TmpB, a64TmpA)
			a.movZ(a64TmpC, 1, 0)
			a.and(a64TmpA, a64TmpB, a64TmpC)
			doneBL := a.pos()
			a.b(0)
			a.patchBCond(oob, 2, a.pos())
			a.movZ(a64TmpA, 0, 0)
			a.patch(doneBL, 0x14000000|(uint32(a.pos()-doneBL)&0x03FFFFFF))
			storeNode(i, a64TmpA)
			a.getNull(a64TmpA, int(n.A))
			a.setNull(i, a64TmpA)
		default:
			return nil, nil, ErrUnsupported
		}
	}

	skipFiltNull, skipFiltFalse, skipValNull, skipGrpNull := -1, -1, -1, -1
	if p.FilterNode >= 0 {
		a.getNull(a64TmpA, p.FilterNode)
		skipFiltNull = a.pos()
		a.cbnz(a64TmpA, 0)
		loadNode(a64TmpA, p.FilterNode)
		skipFiltFalse = a.pos()
		a.cbz(a64TmpA, 0)
	}
	a.getNull(a64TmpA, p.ValueNode)
	skipValNull = a.pos()
	a.cbnz(a64TmpA, 0)

	gc := uint32(p.GroupCol)
	a.ldrOff(a64TmpB, a64Args, offColNulls+gc*8)
	noGNull := a.pos()
	a.cbz(a64TmpB, 0)
	a.lsrImm(a64TmpC, a64Row, 6)
	a.ldrIdx8(a64TmpB, a64TmpB, a64TmpC)
	a.lsrv(a64TmpB, a64TmpB, a64Row)
	a.movZ(a64TmpC, 1, 0)
	a.and(a64TmpB, a64TmpB, a64TmpC)
	skipGrpNull = a.pos()
	a.cbnz(a64TmpB, 0)
	a.patchCBZ(noGNull, a64TmpB, a.pos())

	// Both null checks passed: X6 (rKey) and X7 (rVal) are free.
	a.ldrOff(a64TmpB, a64Args, offCols+gc*8)
	a.ldrIdx8(a64NullLo, a64TmpB, a64Row)
	loadNode(a64NullHi, p.ValueNode)
	emitARM64HashProbe(&a, a64NullLo, a64NullHi, rCap, rMask, rKeys, rSums, rCnts, rSlot, rStep, rOutCnt)

	nextRow := a.pos()
	if skipFiltNull >= 0 {
		a.patchCBNZ(skipFiltNull, a64TmpA, nextRow)
	}
	if skipFiltFalse >= 0 {
		a.patchCBZ(skipFiltFalse, a64TmpA, nextRow)
	}
	if skipValNull >= 0 {
		a.patchCBNZ(skipValNull, a64TmpA, nextRow)
	}
	if skipGrpNull >= 0 {
		a.patchCBNZ(skipGrpNull, a64TmpB, nextRow)
	}

	a.addImm(a64Row, a64Row, 1)
	a.cmp(a64Row, a64Count)
	a.bCond(a64CondLT, loopHead-a.pos())

	a.strOff(rOutCnt, a64Args, offOutCount)
	a.patchCBZ(earlyRet, a64Count, a.pos())
	a.emit(a64RET)

	return finalizeARM64Hash(a.words)
}

func finalizeARM64Hash(words []uint32) ([]uint32, []byte, error) {
	if err := VerifyARM64HashCode(words); err != nil {
		return nil, nil, fmt.Errorf("%w: %v", err, len(words))
	}
	raw := make([]byte, len(words)*4)
	for i, w := range words {
		binary.LittleEndian.PutUint32(raw[i*4:], w)
	}
	return words, raw, nil
}

// VerifyARM64HashCode validates an emitted ARM64 SinkHashGroupSum stream.
// Enforces strict caller-saved X0..X15 writes, immutable X0 (argsPtr),
// in-bounds instruction targets, sound pointer-provenance taint proof, and
// strictly bounded outer row loop (ADD X1,#1; CMP X1,X2; B.LT) plus inner
// linear-probe loop (ADD X15,#1; CMP X15,X9; B.CC) where X9 derives from
// offHashCap.
func VerifyARM64HashCode(words []uint32) error {
	if len(words) == 0 {
		return fmt.Errorf("%w: empty ARM64 hash stream", ErrVerifyRejected)
	}
	if words[len(words)-1] != a64RET {
		return fmt.Errorf("%w: ARM64 hash stream must end with RET", ErrVerifyRejected)
	}

	type ef struct {
		dst       uint32
		isPtrLoad bool
		isAddPtr  bool
		isMovPtr  bool
		rn, rm    uint32
		derefBase uint32
		hasDeref  bool
		isUncond  bool
		isCond    bool
		target    int
		clobMask  uint16
		isCapLoad bool
	}
	effects := make([]ef, len(words)-1)

	wantOuterInc := uint32(0x91000421) // ADD X1, X1, #1
	wantOuterCmp := uint32(0xEB02003F) // CMP X1, X2
	wantProbeInc := uint32(0x910005EF) // ADD X15, X15, #1
	wantProbeCmp := uint32(0xEB0901FF) // CMP X15, X9
	wantCapLoad := uint32(0xF9400000 | ((offHashCap >> 3) << 10) | (a64Args << 5) | 9)

	outerBacks, probeBacks := 0, 0
	seenCapLoad := false
	checkDst := func(pc int, rd uint32, allowXZR bool) error {
		if allowXZR && rd == 31 {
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

	for pc := range len(words) - 1 {
		w := words[pc]
		if (w&0xFFE0001F) == 0xD4000001 || (w&0xFFE00000) == 0xD4200000 ||
			(w&0xFF000000) == 0xD5000000 || (w&0xFC000000) == 0x94000000 ||
			(w&0xFFFFFC1F) == 0xD61F0000 || (w&0xFFFFFC1F) == 0xD63F0000 || w == a64RET {
			return fmt.Errorf("%w: pc=%d forbidden ARM64 hash opcode %#08x", ErrVerifyRejected, pc, w)
		}
		rd, rn, rm := w&31, (w>>5)&31, (w>>16)&31
		var e ef
		switch {
		case (w&0xFF800000) == 0xD2800000 || (w&0xFF800000) == 0xF2800000 || (w&0xFF800000) == 0x92800000:
			if err := checkDst(pc, rd, false); err != nil {
				return err
			}
			e.clobMask = 1 << rd
		case (w & 0xFFC00000) == 0x91000000:
			if err := checkDst(pc, rd, false); err != nil {
				return err
			}
			if rn < 16 {
				e.isMovPtr = true
				e.dst, e.rn = rd, rn
			} else {
				e.clobMask = 1 << rd
			}
		case (w & 0xFFC00000) == 0xD1000000: // SUB Xd, Xn, #imm12
			if err := checkDst(pc, rd, false); err != nil {
				return err
			}
			e.clobMask = 1 << rd
		case (w & 0xFFE0FC00) == 0x8B000000:
			if err := checkDst(pc, rd, false); err != nil {
				return err
			}
			e.isAddPtr, e.dst, e.rn, e.rm = true, rd, rn, rm
		case (w&0xFFE0FC00) == 0xCB000000 || (w&0xFFE0FC00) == 0xEB000000 ||
			(w&0xFFE0FC00) == 0x9B007C00 || (w&0xFFE0FC00) == 0x9B407C00 ||
			(w&0xFFE0FC00) == 0x8A000000 || (w&0xFFE0FC00) == 0xAA000000 ||
			(w&0xFFE0FC00) == 0xCA000000 || (w&0xFFE0FC00) == 0x8A200000 ||
			(w&0xFFE0FC00) == 0x9AC02000 || (w&0xFFE0FC00) == 0x9AC02400 ||
			(w&0xFFE0FC00) == 0x9AC02800:
			if err := checkDst(pc, rd, (w&0xFFE0FC00) == 0xEB000000); err != nil {
				return err
			}
			if rd < 16 {
				e.clobMask = 1 << rd
			}
		case (w & 0xFFC00000) == 0xF1000000: // CMP imm12
			if rd != a64XZR {
				return fmt.Errorf("%w: pc=%d non-XZR SUBS", ErrVerifyRejected, pc)
			}
		case (w&0xFFC00000) == 0xD3400000 || (w&0xFFC00000) == 0xB3400000 || (w&0xFFC00000) == 0x93400000:
			if err := checkDst(pc, rd, false); err != nil {
				return err
			}
			e.clobMask = 1 << rd
		case (w&0xFFE00C00) == 0x9A800000 || (w&0xFFE00C00) == 0x9A800400 ||
			(w&0xFFE00C00) == 0xDA800000 || (w&0xFFE00C00) == 0xDA800400:
			if err := checkDst(pc, rd, false); err != nil {
				return err
			}
			e.clobMask = 1 << rd
		case (w&0xFFC00000) == 0xF9400000 || (w&0xFFC00000) == 0xF9000000:
			isLoad := (w & 0xFFC00000) == 0xF9400000
			byteOff := ((w >> 10) & 0xFFF) * 8
			if isLoad {
				if err := checkDst(pc, rd, false); err != nil {
					return err
				}
				e.clobMask = 1 << rd
			}
			if rn == a64Args {
				if byteOff >= batchArgsSize || (!isLoad && byteOff < offOutCount) {
					return fmt.Errorf("%w: pc=%d bad args offset %d", ErrVerifyRejected, pc, byteOff)
				}
				if isLoad && isArgsPtrOffset(byteOff) {
					e.isPtrLoad = true
					e.dst = rd
				}
				if isLoad && w == wantCapLoad {
					e.isCapLoad = true
					seenCapLoad = true
				}
			} else {
				e.hasDeref = true
				e.derefBase = rn
			}
		case (w&0xFFE0FC00) == 0xF8607800 || (w&0xFFE0FC00) == 0xF8207800:
			isLoad := (w & 0xFFE0FC00) == 0xF8607800
			if isLoad {
				if err := checkDst(pc, rd, false); err != nil {
					return err
				}
				e.clobMask = 1 << rd
			}
			e.hasDeref = true
			e.derefBase = rn
		case (w & 0xFC000000) == 0x14000000:
			off := int(int32(w<<6) >> 6)
			target := pc + off
			if off <= 0 || target >= len(words) {
				return fmt.Errorf("%w: pc=%d invalid unconditional B target=%d", ErrVerifyRejected, pc, target)
			}
			e.isUncond, e.target = true, target
		case (w & 0xFF000010) == 0x54000000:
			off := int(int32(w<<8) >> 13)
			target := pc + off
			if target < 0 || target >= len(words) {
				return fmt.Errorf("%w: pc=%d B.cond out of bounds %d", ErrVerifyRejected, pc, target)
			}
			cond := w & 15
			if off <= 0 {
				if cond == a64CondLT && pc >= 2 && words[pc-2] == wantOuterInc && words[pc-1] == wantOuterCmp {
					outerBacks++
				} else if cond == a64CondCC && seenCapLoad && pc >= 2 && words[pc-2] == wantProbeInc && words[pc-1] == wantProbeCmp {
					probeBacks++
				} else {
					return fmt.Errorf("%w: pc=%d unguarded backward branch", ErrVerifyRejected, pc)
				}
				if outerBacks > 1 || probeBacks > 1 {
					return fmt.Errorf("%w: pc=%d excessive backward branches", ErrVerifyRejected, pc)
				}
			}
			e.isCond, e.target = true, target
		case (w&0xFF000000) == 0xB4000000 || (w&0xFF000000) == 0xB5000000:
			off := int(int32(w<<8) >> 13)
			target := pc + off
			if off <= 0 || target >= len(words) {
				return fmt.Errorf("%w: pc=%d invalid CBZ/CBNZ target=%d", ErrVerifyRejected, pc, target)
			}
			e.isCond, e.target = true, target
		default:
			return fmt.Errorf("%w: pc=%d unknown ARM64 hash word %#08x", ErrVerifyRejected, pc, w)
		}
		if rd == 9 && !e.isCapLoad && (e.isMovPtr || e.isAddPtr || e.isPtrLoad || (e.clobMask&(1<<9)) != 0) && !e.hasDeref && (w&0xFFC00000) != 0xF9000000 {
			seenCapLoad = false
		}
		if e.hasDeref && (w&0xFFE0FC00) == 0xF8607800 && rd == 9 {
			seenCapLoad = false
		}
		effects[pc] = e
	}

	// Sound forward abstract pointer-provenance taint proof.
	n := len(effects)
	if n > 0 {
		inMask := make([]uint16, n)
		visited := make([]bool, n)
		visited[0] = true
		changed := true
		for iter := 0; changed && iter < 64; iter++ {
			changed = false
			for pc, e := range effects {
				if !visited[pc] {
					continue
				}
				m := inMask[pc]
				if e.isPtrLoad {
					m |= 1 << e.dst
				} else if e.isMovPtr {
					if e.rn < 16 && (m&(1<<e.rn)) != 0 {
						m |= 1 << e.dst
					} else {
						m &^= 1 << e.dst
					}
				} else if e.isAddPtr {
					p1 := e.rn < 16 && (m&(1<<e.rn)) != 0
					p2 := e.rm < 16 && (m&(1<<e.rm)) != 0
					if p1 != p2 {
						m |= 1 << e.dst
					} else {
						m &^= 1 << e.dst
					}
				} else {
					m &^= e.clobMask
				}
				prop := func(t int) {
					if t >= n {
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
				if e.isUncond {
					prop(e.target)
				} else if e.isCond {
					prop(pc + 1)
					prop(e.target)
				} else {
					prop(pc + 1)
				}
			}
		}
		for pc, e := range effects {
			if visited[pc] && e.hasDeref && (e.derefBase >= 16 || (inMask[pc]&(1<<e.derefBase)) == 0) {
				return fmt.Errorf("%w: pc=%d dereferences untrusted base X%d", ErrVerifyRejected, pc, e.derefBase)
			}
		}
	}
	return nil
}
