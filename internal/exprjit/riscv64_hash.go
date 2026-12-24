package exprjit

import "fmt"

func (a *rvAsm) bltu(rs1, rs2 uint32) int {
	pos := len(a.w)
	a.emit(rvB(6, rs1, rs2, 0))
	return pos
}

func emitRVSplitMix64(a *rvAsm, dst, src, tmpA, tmpB uint32) {
	a.srli(tmpA, src, 30)
	a.xor(dst, src, tmpA)
	a.loadImm64(tmpB, splitMix64C1)
	a.mul(dst, dst, tmpB)
	a.srli(tmpA, dst, 27)
	a.xor(dst, dst, tmpA)
	a.loadImm64(tmpB, splitMix64C2)
	a.mul(dst, dst, tmpB)
	a.srli(tmpA, dst, 31)
	a.xor(dst, dst, tmpA)
}

// EmitRISCV64Hash compiles a verified SinkHashGroupSum program into RV64IM
// machine code with a bounded linear-probing loop (step < hashCap), verified
// by VerifyRISCV64HashCode. Caller-saved registers only; never touches X27/g.
func EmitRISCV64Hash(vp *VerifiedProgram) ([]uint32, []byte, error) {
	if vp == nil || vp.Program.Sink != SinkHashGroupSum {
		return nil, nil, ErrInvalidIR
	}
	if vp.UsesF64 {
		return nil, nil, ErrUnsupported
	}
	p := &vp.Program
	nodes := p.Nodes
	var a rvAsm

	patchBSafe := func(pos, target int) bool {
		off := (target - pos) * 4
		if off < -4096 || off > 4094 {
			return false
		}
		a.patchB(pos, target)
		return true
	}

	getNull := func(dst uint32, nodeIdx int) {
		if nodeIdx < 64 {
			a.srli(dst, rvA3, uint32(nodeIdx))
		} else {
			a.srli(dst, rvA4, uint32(nodeIdx-64))
		}
		a.andi(dst, dst, 1)
	}
	setNullBit := func(nodeIdx int, src uint32) {
		a.andi(rvT2, src, 1)
		a.slli(rvT2, rvT2, uint32(nodeIdx&63))
		if nodeIdx < 64 {
			a.or(rvA3, rvA3, rvT2)
		} else {
			a.or(rvA4, rvA4, rvT2)
		}
	}
	loadNode := func(dst uint32, idx int) { a.ld(dst, rvA5, int32(idx*8)) }
	storeNode := func(idx int, src uint32) { a.sd(rvA5, src, int32(idx*8)) }

	a.ld(rvA2, rvA0, offRowCount)
	earlyRet := a.beq(rvA2, rvZero)
	a.ld(rvA5, rvA0, offSpill)
	a.ld(rvA7, rvA0, offHashCap)
	a.addi(rvA1, rvZero, 0)

	loopHead := len(a.w)
	a.addi(rvA3, rvZero, 0)
	a.addi(rvA4, rvZero, 0)

	for i, n := range nodes {
		switch n.Op {
		case OpColRef:
			c := int32(n.Col) * 8
			a.ld(rvA6, rvA0, offCols+c)
			a.slli(rvT0, rvA1, 3)
			a.add(rvA6, rvA6, rvT0)
			a.ld(rvT0, rvA6, 0)
			storeNode(i, rvT0)
			a.ld(rvA6, rvA0, offColNulls+c)
			skipN := a.beq(rvA6, rvZero)
			a.srli(rvT0, rvA1, 6)
			a.slli(rvT0, rvT0, 3)
			a.add(rvA6, rvA6, rvT0)
			a.ld(rvT0, rvA6, 0)
			a.andi(rvT1, rvA1, 63)
			a.srl(rvT0, rvT0, rvT1)
			setNullBit(i, rvT0)
			a.patchB(skipN, len(a.w))
		case OpConstI64:
			a.loadImm64(rvT0, n.Imm)
			storeNode(i, rvT0)
		case OpNeg:
			loadNode(rvT0, int(n.A))
			a.sub(rvT0, rvZero, rvT0)
			storeNode(i, rvT0)
			getNull(rvT0, int(n.A))
			setNullBit(i, rvT0)
		case OpAbs:
			loadNode(rvT0, int(n.A))
			a.srai(rvT1, rvT0, 63)
			a.xor(rvT0, rvT0, rvT1)
			a.sub(rvT0, rvT0, rvT1)
			storeNode(i, rvT0)
			getNull(rvT0, int(n.A))
			setNullBit(i, rvT0)
		case OpAdd, OpSub, OpMul, OpBitAnd, OpBitOr, OpBitXor, OpShl, OpShr:
			loadNode(rvT0, int(n.A))
			loadNode(rvT1, int(n.B))
			switch n.Op {
			case OpAdd:
				a.add(rvT0, rvT0, rvT1)
			case OpSub:
				a.sub(rvT0, rvT0, rvT1)
			case OpMul:
				a.mul(rvT0, rvT0, rvT1)
			case OpBitAnd:
				a.and(rvT0, rvT0, rvT1)
			case OpBitOr:
				a.or(rvT0, rvT0, rvT1)
			case OpBitXor:
				a.xor(rvT0, rvT0, rvT1)
			case OpShl:
				a.sll(rvT0, rvT0, rvT1)
			case OpShr:
				a.sra(rvT0, rvT0, rvT1)
			}
			storeNode(i, rvT0)
			getNull(rvT0, int(n.A))
			getNull(rvT1, int(n.B))
			a.or(rvT0, rvT0, rvT1)
			setNullBit(i, rvT0)
		case OpEq, OpNe, OpLt, OpLe, OpGt, OpGe, OpPrefixEq, OpPrefixLt:
			loadNode(rvT0, int(n.A))
			loadNode(rvT1, int(n.B))
			switch n.Op {
			case OpEq, OpPrefixEq:
				a.xor(rvT0, rvT0, rvT1)
				a.sltiu(rvT0, rvT0, 1)
			case OpNe:
				a.xor(rvT0, rvT0, rvT1)
				a.sltu(rvT0, rvZero, rvT0)
			case OpLt:
				a.slt(rvT0, rvT0, rvT1)
			case OpPrefixLt:
				a.sltu(rvT0, rvT0, rvT1)
			case OpLe:
				a.slt(rvT0, rvT1, rvT0)
				a.xori(rvT0, rvT0, 1)
			case OpGt:
				a.slt(rvT0, rvT1, rvT0)
			case OpGe:
				a.slt(rvT0, rvT0, rvT1)
				a.xori(rvT0, rvT0, 1)
			}
			storeNode(i, rvT0)
			getNull(rvT0, int(n.A))
			getNull(rvT1, int(n.B))
			a.or(rvT0, rvT0, rvT1)
			setNullBit(i, rvT0)
		case OpHashMix64:
			loadNode(rvT0, int(n.A))
			emitRVSplitMix64(&a, rvT0, rvT0, rvT1, rvT2)
			storeNode(i, rvT0)
			getNull(rvT0, int(n.A))
			setNullBit(i, rvT0)
		case OpNullIf:
			getNull(rvT0, int(n.A))
			getNull(rvT1, int(n.B))
			a.or(rvT2, rvT0, rvT1)
			eitherN := a.bne(rvT2, rvZero)
			loadNode(rvT0, int(n.A))
			loadNode(rvT1, int(n.B))
			notEq := a.bne(rvT0, rvT1)
			storeNode(i, rvZero)
			a.addi(rvT0, rvZero, 1)
			setNullBit(i, rvT0)
			doneNI := a.beq(rvZero, rvZero)
			a.patchB(eitherN, len(a.w))
			a.patchB(notEq, len(a.w))
			loadNode(rvT0, int(n.A))
			storeNode(i, rvT0)
			getNull(rvT0, int(n.A))
			setNullBit(i, rvT0)
			a.patchB(doneNI, len(a.w))
		case OpIsDistinctFrom:
			getNull(rvT0, int(n.A))
			getNull(rvT1, int(n.B))
			diffN := a.bne(rvT0, rvT1)
			bothN := a.bne(rvT0, rvZero)
			loadNode(rvT0, int(n.A))
			loadNode(rvT1, int(n.B))
			a.xor(rvT0, rvT0, rvT1)
			a.sltu(rvT0, rvZero, rvT0)
			doneDF1 := a.beq(rvZero, rvZero)
			a.patchB(bothN, len(a.w))
			a.addi(rvT0, rvZero, 0)
			doneDF2 := a.beq(rvZero, rvZero)
			a.patchB(diffN, len(a.w))
			a.addi(rvT0, rvZero, 1)
			a.patchB(doneDF1, len(a.w))
			a.patchB(doneDF2, len(a.w))
			storeNode(i, rvT0)
		case OpBetween:
			loadNode(rvT0, int(n.A))
			loadNode(rvT1, int(n.B))
			a.slt(rvT2, rvT0, rvT1)
			a.xori(rvT2, rvT2, 1)
			loadNode(rvT1, int(n.C))
			a.slt(rvT3, rvT1, rvT0)
			a.xori(rvT3, rvT3, 1)
			a.and(rvT0, rvT2, rvT3)
			storeNode(i, rvT0)
			getNull(rvT0, int(n.A))
			getNull(rvT1, int(n.B))
			a.or(rvT0, rvT0, rvT1)
			getNull(rvT1, int(n.C))
			a.or(rvT0, rvT0, rvT1)
			setNullBit(i, rvT0)
		case OpNot:
			loadNode(rvT0, int(n.A))
			a.xori(rvT0, rvT0, 1)
			storeNode(i, rvT0)
			getNull(rvT0, int(n.A))
			setNullBit(i, rvT0)
		case OpAnd:
			getNull(rvT0, int(n.A))
			loadNode(rvT1, int(n.A))
			a.xori(rvT3, rvT0, 1)
			a.xori(rvT4, rvT1, 1)
			a.and(rvT3, rvT3, rvT4)
			getNull(rvT5, int(n.B))
			loadNode(rvT6, int(n.B))
			a.xori(rvT4, rvT5, 1)
			a.xori(rvT2, rvT6, 1)
			a.and(rvT4, rvT4, rvT2)
			a.or(rvT3, rvT3, rvT4) // eitherFalse
			a.and(rvT1, rvT1, rvT6)
			a.xori(rvT4, rvT3, 1)
			a.and(rvT1, rvT1, rvT4)
			storeNode(i, rvT1)
			a.or(rvT0, rvT0, rvT5)
			a.and(rvT0, rvT0, rvT4)
			setNullBit(i, rvT0)
		case OpOr:
			getNull(rvT0, int(n.A))
			loadNode(rvT1, int(n.A))
			a.xori(rvT3, rvT0, 1)
			a.and(rvT3, rvT3, rvT1)
			getNull(rvT5, int(n.B))
			loadNode(rvT6, int(n.B))
			a.xori(rvT4, rvT5, 1)
			a.and(rvT4, rvT4, rvT6)
			a.or(rvT3, rvT3, rvT4) // eitherTrue
			storeNode(i, rvT3)
			a.or(rvT0, rvT0, rvT5)
			a.xori(rvT4, rvT3, 1)
			a.and(rvT0, rvT0, rvT4)
			setNullBit(i, rvT0)
		case OpIsNull:
			getNull(rvT0, int(n.A))
			storeNode(i, rvT0)
		case OpIsNotNull:
			getNull(rvT0, int(n.A))
			a.xori(rvT0, rvT0, 1)
			storeNode(i, rvT0)
		case OpSelect:
			getNull(rvT0, int(n.A))
			loadNode(rvT1, int(n.A))
			a.xori(rvT0, rvT0, 1)
			a.and(rvT0, rvT0, rvT1)
			a.sltu(rvT0, rvZero, rvT0)
			a.sub(rvT3, rvZero, rvT0) // mask: all 1s if cond
			loadNode(rvT1, int(n.B))
			loadNode(rvT2, int(n.C))
			a.xor(rvT1, rvT1, rvT2)
			a.and(rvT1, rvT1, rvT3)
			a.xor(rvT1, rvT2, rvT1)
			storeNode(i, rvT1)
			getNull(rvT1, int(n.B))
			getNull(rvT2, int(n.C))
			a.xor(rvT1, rvT1, rvT2)
			a.and(rvT1, rvT1, rvT0)
			a.xor(rvT1, rvT2, rvT1)
			setNullBit(i, rvT1)
		case OpCoalesce:
			getNull(rvT0, int(n.A))
			a.xori(rvT0, rvT0, 1) // 1 if A non-null
			a.sub(rvT3, rvZero, rvT0)
			loadNode(rvT1, int(n.A))
			loadNode(rvT2, int(n.B))
			a.xor(rvT1, rvT1, rvT2)
			a.and(rvT1, rvT1, rvT3)
			a.xor(rvT1, rvT2, rvT1)
			storeNode(i, rvT1)
			getNull(rvT2, int(n.B))
			a.xori(rvT0, rvT0, 1)
			a.and(rvT2, rvT2, rvT0)
			setNullBit(i, rvT2)
		case OpMin2, OpMax2:
			loadNode(rvT0, int(n.A))
			loadNode(rvT1, int(n.B))
			if n.Op == OpMin2 {
				a.slt(rvT2, rvT0, rvT1)
			} else {
				a.slt(rvT2, rvT1, rvT0)
			}
			a.sub(rvT2, rvZero, rvT2)
			a.xor(rvT3, rvT0, rvT1)
			a.and(rvT3, rvT3, rvT2)
			a.xor(rvT0, rvT1, rvT3)
			storeNode(i, rvT0)
			getNull(rvT0, int(n.A))
			getNull(rvT1, int(n.B))
			a.or(rvT0, rvT0, rvT1)
			setNullBit(i, rvT0)
		case OpDivConst, OpModConst:
			loadNode(rvT0, int(n.A))
			a.emitMagicDivMod(rvT0, rvT0, n.Imm, n.Op == OpModConst)
			storeNode(i, rvT0)
			getNull(rvT0, int(n.A))
			setNullBit(i, rvT0)
		case OpInBitset64:
			loadNode(rvT0, int(n.A))
			a.loadImm64(rvT1, n.Imm)
			a.sub(rvT0, rvT0, rvT1)
			a.sltiu(rvT2, rvT0, 64)
			a.loadImm64(rvT1, int64(n.Mask))
			a.srl(rvT1, rvT1, rvT0)
			a.andi(rvT1, rvT1, 1)
			a.and(rvT0, rvT1, rvT2)
			storeNode(i, rvT0)
			getNull(rvT0, int(n.A))
			setNullBit(i, rvT0)
		case OpBitsetLookup, OpBitsetSlot:
			ptrOff, bitsOff := int32(offBitsetPtr), int32(offBitsetBits)
			if n.Op == OpBitsetSlot {
				slot := int(n.Imm)
				if slot < 0 || slot >= MaxBitsets {
					return nil, nil, ErrInvalidIR
				}
				ptrOff = int32(offBitsetSlotsPtr + slot*8)
				bitsOff = int32(offBitsetSlotsBits + slot*8)
			}
			loadNode(rvT0, int(n.A))
			a.ld(rvT1, rvA0, bitsOff)
			oob := a.bgeu(rvT0, rvT1)
			a.srli(rvT1, rvT0, 6)
			a.slli(rvT1, rvT1, 3)
			a.ld(rvA6, rvA0, ptrOff)
			a.add(rvA6, rvA6, rvT1)
			a.ld(rvT1, rvA6, 0)
			a.andi(rvT2, rvT0, 63)
			a.srl(rvT1, rvT1, rvT2)
			a.andi(rvT0, rvT1, 1)
			doneBL := a.beq(rvZero, rvZero)
			a.patchB(oob, len(a.w))
			a.addi(rvT0, rvZero, 0)
			a.patchB(doneBL, len(a.w))
			storeNode(i, rvT0)
			getNull(rvT0, int(n.A))
			setNullBit(i, rvT0)
		default:
			return nil, nil, ErrUnsupported
		}
	}

	skipFiltN, skipFiltF, skipVal, skipGrpN := -1, -1, -1, -1
	if p.FilterNode >= 0 {
		getNull(rvT0, p.FilterNode)
		skipFiltN = a.bne(rvT0, rvZero)
		loadNode(rvT0, p.FilterNode)
		skipFiltF = a.beq(rvT0, rvZero)
	}
	getNull(rvT0, p.ValueNode)
	skipVal = a.bne(rvT0, rvZero)

	gc := int32(p.GroupCol) * 8
	a.ld(rvA6, rvA0, offColNulls+gc)
	noGN := a.beq(rvA6, rvZero)
	a.srli(rvT0, rvA1, 6)
	a.slli(rvT0, rvT0, 3)
	a.add(rvA6, rvA6, rvT0)
	a.ld(rvT0, rvA6, 0)
	a.andi(rvT1, rvA1, 63)
	a.srl(rvT0, rvT0, rvT1)
	a.andi(rvT0, rvT0, 1)
	skipGrpN = a.bne(rvT0, rvZero)
	a.patchB(noGN, len(a.w))

	// Load key (T2), val (T3), mask (T4), slot (T1), step (T0).
	a.ld(rvA6, rvA0, offCols+gc)
	a.slli(rvT0, rvA1, 3)
	a.add(rvA6, rvA6, rvT0)
	a.ld(rvT2, rvA6, 0)
	loadNode(rvT3, p.ValueNode)
	a.addi(rvT4, rvA7, -1)
	emitRVSplitMix64(&a, rvT1, rvT2, rvT5, rvT6)
	a.and(rvT1, rvT1, rvT4)
	a.addi(rvT0, rvZero, 0)

	probeHead := len(a.w)
	a.slli(rvT5, rvT1, 3) // byte offset = slot * 8
	a.ld(rvA6, rvA0, offHashCountsPtr)
	a.add(rvA6, rvA6, rvT5)
	a.ld(rvT6, rvA6, 0)
	emptyBr := a.beq(rvT6, rvZero)
	a.ld(rvA6, rvA0, offHashKeysPtr)
	a.add(rvA6, rvA6, rvT5)
	a.ld(rvA3, rvA6, 0)
	matchBr := a.beq(rvA3, rvT2)

	a.addi(rvT1, rvT1, 1)
	a.and(rvT1, rvT1, rvT4)
	a.addi(rvT0, rvT0, 1)
	probeBack := a.bltu(rvT0, rvA7)
	if !patchBSafe(probeBack, probeHead) {
		return nil, nil, ErrUnsupported
	}

	// Table full -> HashOverflow = 1.
	a.addi(rvT5, rvZero, 1)
	a.sd(rvA0, rvT5, offHashOverflow)
	jmpDone1 := a.beq(rvZero, rvZero)

	// Empty slot: insert (key, val, count=1).
	if !patchBSafe(emptyBr, len(a.w)) {
		return nil, nil, ErrUnsupported
	}
	a.ld(rvA6, rvA0, offHashKeysPtr)
	a.add(rvA6, rvA6, rvT5)
	a.sd(rvA6, rvT2, 0)
	a.ld(rvA6, rvA0, offHashSumsPtr)
	a.add(rvA6, rvA6, rvT5)
	a.sd(rvA6, rvT3, 0)
	a.addi(rvT6, rvZero, 1)
	a.ld(rvA6, rvA0, offHashCountsPtr)
	a.add(rvA6, rvA6, rvT5)
	a.sd(rvA6, rvT6, 0)
	a.ld(rvT6, rvA0, offOutCount)
	a.addi(rvT6, rvT6, 1)
	a.sd(rvA0, rvT6, offOutCount)
	jmpDone2 := a.beq(rvZero, rvZero)

	// Match: HashSums[slot] += val; HashCounts[slot]++; OutCount++.
	if !patchBSafe(matchBr, len(a.w)) {
		return nil, nil, ErrUnsupported
	}
	a.ld(rvA6, rvA0, offHashSumsPtr)
	a.add(rvA6, rvA6, rvT5)
	a.ld(rvA3, rvA6, 0)
	a.add(rvA3, rvA3, rvT3)
	a.sd(rvA6, rvA3, 0)
	a.addi(rvT6, rvT6, 1)
	a.ld(rvA6, rvA0, offHashCountsPtr)
	a.add(rvA6, rvA6, rvT5)
	a.sd(rvA6, rvT6, 0)
	a.ld(rvT6, rvA0, offOutCount)
	a.addi(rvT6, rvT6, 1)
	a.sd(rvA0, rvT6, offOutCount)

	nextRow := len(a.w)
	for _, j := range []int{skipFiltN, skipFiltF, skipVal, skipGrpN, jmpDone1, jmpDone2} {
		if j >= 0 && !patchBSafe(j, nextRow) {
			return nil, nil, ErrUnsupported
		}
	}

	a.addi(rvA1, rvA1, 1)
	back := a.blt(rvA1, rvA2)
	if !patchBSafe(back, loopHead) {
		return nil, nil, ErrUnsupported
	}
	if !patchBSafe(earlyRet, len(a.w)) {
		return nil, nil, ErrUnsupported
	}
	a.emit(rvRET)

	if err := VerifyRISCV64HashCode(a.w); err != nil {
		return nil, nil, fmt.Errorf("%w: %v", err, len(a.w))
	}
	raw := make([]byte, len(a.w)*4)
	for i, w := range a.w {
		raw[i*4] = byte(w)
		raw[i*4+1] = byte(w >> 8)
		raw[i*4+2] = byte(w >> 16)
		raw[i*4+3] = byte(w >> 24)
	}
	return a.w, raw, nil
}

// VerifyRISCV64HashCode validates an emitted RV64IM SinkHashGroupSum stream.
// Enforces strict caller-saved writes (never X2/sp, X1/ra, X18..X26, X27/g),
// immutable A0, in-bounds targets, pointer-provenance taint proof, and
// strictly bounded outer row loop + inner linear-probe loop (step < hashCap).
func VerifyRISCV64HashCode(words []uint32) error {
	if len(words) == 0 {
		return fmt.Errorf("%w: empty RV64IM hash stream", ErrVerifyRejected)
	}
	if words[len(words)-1] != rvRET {
		return fmt.Errorf("%w: RV64IM hash stream must end with RET", ErrVerifyRejected)
	}
	type rvEf struct {
		rd, rs1, rs2 uint32
		isPtrLoad    bool
		isAddPtr     bool
		isMovPtr     bool
		derefBase    uint32
		hasDeref     bool
		isBranch     bool
		isUncond     bool
		target       int
		clobMask     uint32
	}
	effects := make([]rvEf, len(words)-1)
	wantOuterInc := rvI(rvOpImm, 0, rvA1, rvA1, 1)
	wantProbeInc := rvI(rvOpImm, 0, rvT0, rvT0, 1)
	wantCapLoad := rvI(rvOpLoad, 3, rvA7, rvA0, offHashCap)
	seenCap := false
	outerBacks, probeBacks := 0, 0

	for i := range len(words) - 1 {
		w := words[i]
		opcode := w & 0x7F
		rd, funct3, rs1, rs2, funct7 := (w>>7)&0x1F, (w>>12)&7, (w>>15)&0x1F, (w>>20)&0x1F, (w>>25)&0x7F
		var e rvEf
		switch opcode {
		case rvOpLUI:
			if !rvAllowedWriteReg(rd) {
				return fmt.Errorf("%w: pc=%d LUI forbidden rd=X%d", ErrVerifyRejected, i, rd)
			}
			e.clobMask = 1 << rd
		case rvOpImm:
			if !rvAllowedWriteReg(rd) || !rvAllowedReadReg(rs1) {
				return fmt.Errorf("%w: pc=%d OP-IMM forbidden reg", ErrVerifyRejected, i)
			}
			switch funct3 {
			case 0, 3, 4, 7:
				if funct3 == 0 && (int32(w)>>20) == 0 {
					e.isMovPtr, e.rd, e.rs1 = true, rd, rs1
				} else {
					e.clobMask = 1 << rd
				}
			case 1, 5:
				top := (w >> 26) & 0x3F
				if top != 0 && !(funct3 == 5 && top == 0x10) {
					return fmt.Errorf("%w: pc=%d OP-IMM shift invalid", ErrVerifyRejected, i)
				}
				e.clobMask = 1 << rd
			default:
				return fmt.Errorf("%w: pc=%d OP-IMM forbidden funct3", ErrVerifyRejected, i)
			}
		case rvOpImmW:
			if funct3 != 0 || !rvAllowedWriteReg(rd) || !rvAllowedReadReg(rs1) {
				return fmt.Errorf("%w: pc=%d ADDIW invalid", ErrVerifyRejected, i)
			}
			e.clobMask = 1 << rd
		case rvOpReg:
			if !rvAllowedWriteReg(rd) || !rvAllowedReadReg(rs1) || !rvAllowedReadReg(rs2) {
				return fmt.Errorf("%w: pc=%d OP forbidden reg", ErrVerifyRejected, i)
			}
			ok := (funct7 == 0x00 && funct3 <= 7) || (funct7 == 0x20 && (funct3 == 0 || funct3 == 5)) || (funct7 == 0x01 && (funct3 == 0 || funct3 == 1))
			if !ok {
				return fmt.Errorf("%w: pc=%d OP forbidden funct7/funct3", ErrVerifyRejected, i)
			}
			if funct7 == 0x00 && funct3 == 0 {
				e.isAddPtr, e.rd, e.rs1, e.rs2 = true, rd, rs1, rs2
			} else {
				e.clobMask = 1 << rd
			}
		case rvOpLoad:
			if funct3 != 3 || !rvAllowedWriteReg(rd) || (rs1 != rvA0 && rs1 != rvA5 && rs1 != rvA6) {
				return fmt.Errorf("%w: pc=%d LD invalid", ErrVerifyRejected, i)
			}
			if rs1 == rvA0 {
				imm := int32(w) >> 20
				if imm < 0 || imm >= batchArgsSize || imm%8 != 0 {
					return fmt.Errorf("%w: pc=%d bad args LD off=%d", ErrVerifyRejected, i, imm)
				}
				if isArgsPtrOffset(uint32(imm)) {
					e.isPtrLoad, e.rd = true, rd
				} else {
					e.clobMask = 1 << rd
				}
				if w == wantCapLoad {
					seenCap = true
				}
			} else {
				e.hasDeref, e.derefBase, e.clobMask = true, rs1, 1<<rd
			}
		case rvOpStore:
			if (funct3 != 2 && funct3 != 3) || !rvAllowedReadReg(rs2) || (rs1 != rvA0 && rs1 != rvA5 && rs1 != rvA6) {
				return fmt.Errorf("%w: pc=%d SD/SW invalid", ErrVerifyRejected, i)
			}
			if rs1 == rvA0 {
				imm := ((w >> 7) & 0x1F) | (((w >> 25) & 0x7F) << 5)
				if imm < offOutCount || imm >= batchArgsSize {
					return fmt.Errorf("%w: pc=%d forbidden args store off=%d", ErrVerifyRejected, i, imm)
				}
			} else {
				e.hasDeref, e.derefBase = true, rs1
			}
		case rvOpBranch:
			if !rvAllowedReadReg(rs1) || !rvAllowedReadReg(rs2) {
				return fmt.Errorf("%w: pc=%d branch forbidden reg", ErrVerifyRejected, i)
			}
			imm := int32((((w >> 31) & 1) << 12) | (((w >> 7) & 1) << 11) | (((w >> 25) & 0x3F) << 5) | (((w >> 8) & 0xF) << 1))
			if (imm & (1 << 12)) != 0 {
				imm |= ^int32(0x1FFF)
			}
			target := i + int(imm/4)
			if target < 0 || target >= len(words) {
				return fmt.Errorf("%w: pc=%d branch out of bounds %d", ErrVerifyRejected, i, target)
			}
			if imm <= 0 {
				if funct3 == 4 && rs1 == rvA1 && rs2 == rvA2 && i >= 1 && words[i-1] == wantOuterInc {
					outerBacks++
				} else if funct3 == 6 && seenCap && rs1 == rvT0 && rs2 == rvA7 && i >= 1 && words[i-1] == wantProbeInc {
					probeBacks++
				} else {
					return fmt.Errorf("%w: pc=%d unguarded backward branch", ErrVerifyRejected, i)
				}
				if outerBacks > 1 || probeBacks > 1 {
					return fmt.Errorf("%w: pc=%d excessive backward branches", ErrVerifyRejected, i)
				}
			}
			e.isBranch, e.isUncond, e.target = true, (funct3 == 0 && rs1 == 0 && rs2 == 0), target
		default:
			return fmt.Errorf("%w: pc=%d forbidden RV64IM hash op %#08x", ErrVerifyRejected, i, w)
		}
		if rd == rvA7 && w != wantCapLoad && (e.clobMask&(1<<rvA7) != 0 || e.isMovPtr || e.isAddPtr || e.isPtrLoad) {
			seenCap = false
		}
		effects[i] = e
	}

	n := len(effects)
	if n > 0 {
		inMask := make([]uint32, n)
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
					m |= 1 << e.rd
				} else if e.isMovPtr {
					if (m & (1 << e.rs1)) != 0 {
						m |= 1 << e.rd
					} else {
						m &^= 1 << e.rd
					}
				} else if e.isAddPtr {
					if ((m & (1 << e.rs1)) != 0) != ((m & (1 << e.rs2)) != 0) {
						m |= 1 << e.rd
					} else {
						m &^= 1 << e.rd
					}
				} else {
					m &^= e.clobMask
				}
				prop := func(t int) {
					if t >= n {
						return
					}
					if !visited[t] {
						visited[t], inMask[t], changed = true, m, true
					} else if nm := inMask[t] & m; nm != inMask[t] {
						inMask[t], changed = nm, true
					}
				}
				if e.isUncond {
					prop(e.target)
				} else if e.isBranch {
					prop(pc + 1)
					prop(e.target)
				} else {
					prop(pc + 1)
				}
			}
		}
		for pc, e := range effects {
			if visited[pc] && e.hasDeref && (inMask[pc]&(1<<e.derefBase)) == 0 {
				return fmt.Errorf("%w: pc=%d dereferences untrusted base X%d", ErrVerifyRejected, pc, e.derefBase)
			}
		}
	}
	return nil
}
