package exprjit

import (
	"math"
)

// EmitAMD64NoNull compiles a verified Program assuming zero SQL NULLs across
// all input columns. Uses strength reduction, hoisted spill/count/sum pointers,
// branchless SETcc/CMOVcc and branchless SinkFilterIndices, and a 4x-unrolled
// main loop + 1x tail loop while staying strictly inside caller-saved registers
// {RAX, RCX, RDX, RSI, RDI, R8..R11}.
//
// Forbidden (never read or written): RBX, RSP, RBP, R12, R13, R14(g), R15(zero).
func (vp *VerifiedProgram) EmitAMD64NoNull() ([]byte, error) {
	if vp == nil {
		return nil, ErrInvalidIR
	}
	p := &vp.Program
	if p.Sink == SinkProjectI64 || p.Sink == SinkProjectF64 || p.Sink == SinkFilterBitmask || p.Sink == SinkHashGroupSum {
		return nil, ErrUnsupported
	}
	for i := range p.Nodes {
		if p.Nodes[i].Op == OpNullIf {
			return nil, ErrUnsupported
		}
	}
	nodes := p.Nodes
	var a x64Asm

	// Constant propagation over the pure DAG for zero-overhead strength reduction.
	isConst := make([]bool, len(nodes))
	constVal := make([]int64, len(nodes))
	for i, n := range nodes {
		switch n.Op {
		case OpConstI64:
			isConst[i], constVal[i] = true, n.Imm
		case OpNeg:
			if isConst[n.A] {
				isConst[i], constVal[i] = true, -constVal[n.A]
			}
		case OpAbs:
			if isConst[n.A] {
				v := constVal[n.A]
				if v < 0 {
					v = -v
				}
				isConst[i], constVal[i] = true, v
			}
		case OpAdd:
			if isConst[n.A] && isConst[n.B] {
				isConst[i], constVal[i] = true, constVal[n.A]+constVal[n.B]
			}
		case OpSub:
			if isConst[n.A] && isConst[n.B] {
				isConst[i], constVal[i] = true, constVal[n.A]-constVal[n.B]
			}
		case OpMul:
			if isConst[n.A] && isConst[n.B] {
				isConst[i], constVal[i] = true, constVal[n.A]*constVal[n.B]
			}
		case OpBitAnd:
			if isConst[n.A] && isConst[n.B] {
				isConst[i], constVal[i] = true, constVal[n.A]&constVal[n.B]
			}
		case OpBitOr:
			if isConst[n.A] && isConst[n.B] {
				isConst[i], constVal[i] = true, constVal[n.A]|constVal[n.B]
			}
		case OpBitXor:
			if isConst[n.A] && isConst[n.B] {
				isConst[i], constVal[i] = true, constVal[n.A]^constVal[n.B]
			}
		case OpShl:
			if isConst[n.A] && isConst[n.B] {
				isConst[i], constVal[i] = true, constVal[n.A]<<uint(constVal[n.B]&63)
			}
		case OpShr:
			if isConst[n.A] && isConst[n.B] {
				isConst[i], constVal[i] = true, constVal[n.A]>>uint(constVal[n.B]&63)
			}
		case OpEq, OpNe, OpLt, OpLe, OpGt, OpGe:
			if isConst[n.A] && isConst[n.B] {
				va, vb := constVal[n.A], constVal[n.B]
				var r bool
				switch n.Op {
				case OpEq:
					r = va == vb
				case OpNe:
					r = va != vb
				case OpLt:
					r = va < vb
				case OpLe:
					r = va <= vb
				case OpGt:
					r = va > vb
				case OpGe:
					r = va >= vb
				}
				isConst[i] = true
				if r {
					constVal[i] = 1
				}
			}
		case OpBetween:
			if isConst[n.A] && isConst[n.B] && isConst[n.C] {
				isConst[i] = true
				if constVal[n.A] >= constVal[n.B] && constVal[n.A] <= constVal[n.C] {
					constVal[i] = 1
				}
			}
		case OpNot:
			if isConst[n.A] {
				isConst[i] = true
				if constVal[n.A] == 0 {
					constVal[i] = 1
				}
			}
		case OpAnd:
			if isConst[n.A] && isConst[n.B] {
				isConst[i] = true
				if constVal[n.A] != 0 && constVal[n.B] != 0 {
					constVal[i] = 1
				}
			}
		case OpOr:
			if isConst[n.A] && isConst[n.B] {
				isConst[i] = true
				if constVal[n.A] != 0 || constVal[n.B] != 0 {
					constVal[i] = 1
				}
			}
		case OpSelect:
			if isConst[n.A] {
				if constVal[n.A] != 0 && isConst[n.B] {
					isConst[i], constVal[i] = true, constVal[n.B]
				} else if constVal[n.A] == 0 && isConst[n.C] {
					isConst[i], constVal[i] = true, constVal[n.C]
				}
			}
		case OpCoalesce:
			if isConst[n.A] {
				isConst[i], constVal[i] = true, constVal[n.A]
			}
		case OpIsNull:
			isConst[i], constVal[i] = true, 0
		case OpIsNotNull:
			isConst[i], constVal[i] = true, 1
		case OpMin2:
			if isConst[n.A] && isConst[n.B] {
				isConst[i], constVal[i] = true, min(constVal[n.A], constVal[n.B])
			}
		case OpMax2:
			if isConst[n.A] && isConst[n.B] {
				isConst[i], constVal[i] = true, max(constVal[n.A], constVal[n.B])
			}
		case OpDivConst:
			if isConst[n.A] {
				isConst[i] = true
				if n.Imm == -1 {
					constVal[i] = -constVal[n.A]
				} else {
					constVal[i] = constVal[n.A] / n.Imm
				}
			}
		case OpModConst:
			if isConst[n.A] {
				isConst[i] = true
				if n.Imm == -1 {
					constVal[i] = 0
				} else {
					constVal[i] = constVal[n.A] % n.Imm
				}
			}
		}
	}

	// Register plan:
	//   RDI = argsPtr (immutable)
	//   RSI = rowIdx
	//   R8  = rowCount (temporarily rowCount-3 during 4x unrolled main loop)
	//   R9  = scratch base pointer (reused for col/out/spill)
	//   R10 = hoisted outCount accumulator
	//   R11 = hoisted outSum accumulator (when SinkSumI64 / SinkMinMaxSumCount)
	//   RAX, RCX, RDX = ALU scratch
	loadNode := func(dst uint8, idx int) {
		if isConst[idx] {
			a.movImm64(dst, constVal[idx])
			return
		}
		a.loadDisp32(x64R9, x64RDI, offSpill)
		a.loadDisp32(dst, x64R9, uint32(idx*8))
	}
	storeNode := func(idx int, src uint8) {
		a.loadDisp32(x64R9, x64RDI, offSpill)
		a.storeDisp32(x64R9, src, uint32(idx*8))
	}

	cp := p.buildConjunctPlan()
	emitNode := func(i int) {
		n := nodes[i]
		if isConst[i] {
			return
		}
		switch n.Op {
		case OpColRef:
			a.loadDisp32(x64R9, x64RDI, offCols+uint32(n.Col)*8)
			a.loadIdx8(x64RAX, x64R9, x64RSI)
			storeNode(i, x64RAX)
		case OpNeg:
			loadNode(x64RAX, int(n.A))
			a.negR(x64RAX)
			storeNode(i, x64RAX)
		case OpAbs:
			loadNode(x64RAX, int(n.A))
			a.movRR(x64RDX, x64RAX)
			a.negR(x64RDX)
			a.testRR(x64RAX, x64RAX)
			a.cmovCC(x64CondL, x64RAX, x64RDX)
			storeNode(i, x64RAX)
		case OpMul:
			// Strength reduction for constant power-of-2 multipliers.
			if isConst[n.B] {
				cv := constVal[n.B]
				if cv == 0 {
					a.xorRR(x64RAX, x64RAX)
					storeNode(i, x64RAX)
					return
				}
				if cv == 1 {
					loadNode(x64RAX, int(n.A))
					storeNode(i, x64RAX)
					return
				}
				if cv == -1 {
					loadNode(x64RAX, int(n.A))
					a.negR(x64RAX)
					storeNode(i, x64RAX)
					return
				}
				if cv > 0 && (cv&(cv-1)) == 0 {
					var sh uint8
					for (int64(1) << sh) != cv {
						sh++
					}
					loadNode(x64RAX, int(n.A))
					a.shlImm(x64RAX, sh)
					storeNode(i, x64RAX)
					return
				}
			}
			loadNode(x64RAX, int(n.A))
			loadNode(x64RCX, int(n.B))
			a.imulRR(x64RAX, x64RCX)
			storeNode(i, x64RAX)
		case OpShl, OpShr:
			loadNode(x64RAX, int(n.A))
			if isConst[n.B] {
				sh := uint8(constVal[n.B] & 63)
				if n.Op == OpShl {
					a.shlImm(x64RAX, sh)
				} else {
					a.sarImm(x64RAX, sh)
				}
			} else {
				loadNode(x64RCX, int(n.B))
				if n.Op == OpShl {
					a.shlCL(x64RAX)
				} else {
					a.sarCL(x64RAX)
				}
			}
			storeNode(i, x64RAX)
		case OpAdd, OpSub, OpBitAnd, OpBitOr, OpBitXor:
			loadNode(x64RAX, int(n.A))
			loadNode(x64RCX, int(n.B))
			switch n.Op {
			case OpAdd:
				a.addRR(x64RAX, x64RCX)
			case OpSub:
				a.subRR(x64RAX, x64RCX)
			case OpBitAnd:
				a.andRR(x64RAX, x64RCX)
			case OpBitOr:
				a.orRR(x64RAX, x64RCX)
			case OpBitXor:
				a.xorRR(x64RAX, x64RCX)
			}
			storeNode(i, x64RAX)
		case OpEq, OpNe, OpLt, OpLe, OpGt, OpGe:
			loadNode(x64RAX, int(n.A))
			loadNode(x64RCX, int(n.B))
			a.cmpRR(x64RAX, x64RCX)
			var cond uint8
			switch n.Op {
			case OpEq:
				cond = x64CondE
			case OpNe:
				cond = x64CondNE
			case OpLt:
				cond = x64CondL
			case OpLe:
				cond = x64CondLE
			case OpGt:
				cond = x64CondG
			case OpGe:
				cond = x64CondGE
			}
			a.setCC(cond, x64RAX)
			storeNode(i, x64RAX)
		case OpBetween:
			// Strength-reduce BETWEEN lo AND hi with constant bounds to single
			// unsigned range check: uint64(x - lo) <= uint64(hi - lo).
			if isConst[n.B] && isConst[n.C] {
				lo, hi := constVal[n.B], constVal[n.C]
				if hi < lo {
					a.xorRR(x64RAX, x64RAX)
					storeNode(i, x64RAX)
					return
				}
				span := uint64(hi) - uint64(lo)
				if span < math.MaxUint64 {
					loadNode(x64RAX, int(n.A))
					a.movImm64(x64RCX, lo)
					a.subRR(x64RAX, x64RCX)
					a.movImm64(x64RCX, int64(span))
					a.cmpRR(x64RAX, x64RCX)
					a.setCC(x64CondBE, x64RAX)
					storeNode(i, x64RAX)
					return
				}
			}
			loadNode(x64RAX, int(n.A))
			loadNode(x64RCX, int(n.B))
			a.cmpRR(x64RAX, x64RCX)
			a.setCC(x64CondGE, x64RDX)
			loadNode(x64RCX, int(n.C))
			a.cmpRR(x64RAX, x64RCX)
			a.setCC(x64CondLE, x64RAX)
			a.andRR(x64RAX, x64RDX)
			storeNode(i, x64RAX)
		case OpNot:
			loadNode(x64RAX, int(n.A))
			a.movImm64(x64RDX, 1)
			a.xorRR(x64RAX, x64RDX)
			storeNode(i, x64RAX)
		case OpAnd:
			loadNode(x64RAX, int(n.A))
			loadNode(x64RCX, int(n.B))
			a.andRR(x64RAX, x64RCX)
			storeNode(i, x64RAX)
		case OpOr:
			loadNode(x64RAX, int(n.A))
			loadNode(x64RCX, int(n.B))
			a.orRR(x64RAX, x64RCX)
			storeNode(i, x64RAX)
		case OpSelect:
			loadNode(x64RDX, int(n.A))
			a.testRR(x64RDX, x64RDX)
			loadNode(x64RAX, int(n.B))
			loadNode(x64RCX, int(n.C))
			a.cmovCC(x64CondE, x64RAX, x64RCX)
			storeNode(i, x64RAX)
		case OpCoalesce:
			// Under NOT-NULL guarantee, COALESCE(a, b) is identically a.
			loadNode(x64RAX, int(n.A))
			storeNode(i, x64RAX)
		case OpMin2, OpMax2:
			loadNode(x64RAX, int(n.A))
			loadNode(x64RCX, int(n.B))
			a.cmpRR(x64RAX, x64RCX)
			if n.Op == OpMin2 {
				a.cmovCC(x64CondG, x64RAX, x64RCX)
			} else {
				a.cmovCC(x64CondL, x64RAX, x64RCX)
			}
			storeNode(i, x64RAX)
		case OpDivConst, OpModConst:
			loadNode(x64RAX, int(n.A))
			a.emitMagicDivMod(x64RAX, n.Imm, n.Op == OpModConst)
			storeNode(i, x64RAX)
		case OpInBitset64:
			loadNode(x64RAX, int(n.A))
			a.movImm64(x64RCX, n.Imm)
			a.subRR(x64RAX, x64RCX)
			a.movRR(x64RCX, x64RAX)
			a.movImm64(x64RDX, int64(n.Mask))
			a.shrCL(x64RDX)
			a.movImm64(x64R9, 1)
			a.andRR(x64RDX, x64R9)
			a.movImm64(x64RCX, 64)
			a.cmpRR(x64RAX, x64RCX)
			a.movImm64(x64RCX, 0)
			a.cmovCC(x64CondAE, x64RDX, x64RCX)
			storeNode(i, x64RDX)
		case OpBitsetLookup, OpBitsetSlot:
			ptrOff, bitsOff := uint32(offBitsetPtr), uint32(offBitsetBits)
			if n.Op == OpBitsetSlot {
				slot := int(n.Imm) & (MaxBitsets - 1)
				ptrOff = uint32(offBitsetSlotsPtr + slot*8)
				bitsOff = uint32(offBitsetSlotsBits + slot*8)
			}
			loadNode(x64RAX, int(n.A))
			a.loadDisp32(x64RDX, x64RDI, bitsOff)
			a.cmpRR(x64RAX, x64RDX)
			oob := a.jccRel32(x64CondAE)
			a.movRR(x64RCX, x64RAX)
			a.shrImm(x64RCX, 6)
			a.loadDisp32(x64R9, x64RDI, ptrOff)
			a.loadIdx8(x64RDX, x64R9, x64RCX)
			a.movRR(x64RCX, x64RAX)
			a.shrCL(x64RDX)
			a.movImm64(x64RCX, 1)
			a.andRR(x64RDX, x64RCX)
			doneP := a.jmpRel32()
			a.patchRel32(oob, len(a.b))
			a.xorRR(x64RDX, x64RDX)
			a.patchRel32(doneP, len(a.b))
			storeNode(i, x64RDX)
		case OpPrefixEq, OpPrefixLt:
			loadNode(x64RAX, int(n.A))
			loadNode(x64RCX, int(n.B))
			a.cmpRR(x64RAX, x64RCX)
			cond := x64CondE
			if n.Op == OpPrefixLt {
				cond = x64CondB
			}
			a.setCC(cond, x64RAX)
			storeNode(i, x64RAX)
		case OpHashMix64:
			loadNode(x64RAX, int(n.A))
			a.movRR(x64RCX, x64RAX)
			a.shrImm(x64RCX, 30)
			a.xorRR(x64RAX, x64RCX)
			a.movImm64(x64RCX, -4658895280553007687) // 0xbf58476d1ce4e5b9
			a.imulRR(x64RAX, x64RCX)
			a.movRR(x64RCX, x64RAX)
			a.shrImm(x64RCX, 27)
			a.xorRR(x64RAX, x64RCX)
			a.movImm64(x64RCX, -7723592293110705685) // 0x94d049bb133111eb
			a.imulRR(x64RAX, x64RCX)
			a.movRR(x64RCX, x64RAX)
			a.shrImm(x64RCX, 31)
			a.xorRR(x64RAX, x64RCX)
			storeNode(i, x64RAX)
		case OpIsDistinctFrom:
			loadNode(x64RAX, int(n.A))
			loadNode(x64RCX, int(n.B))
			a.cmpRR(x64RAX, x64RCX)
			a.setCC(x64CondNE, x64RAX)
			storeNode(i, x64RAX)
		}
	}

	emitRowBody := func() {
		var skipFixups []int
		if cp != nil {
			for k, ct := range cp.conjuncts {
				for _, i := range cp.sched[k] {
					emitNode(i)
				}
				if ct.bitset {
					n := nodes[ct.node]
					ptrOff, bitsOff := uint32(offBitsetPtr), uint32(offBitsetBits)
					if n.Op == OpBitsetSlot {
						slot := int(n.Imm) & (MaxBitsets - 1)
						ptrOff = uint32(offBitsetSlotsPtr + slot*8)
						bitsOff = uint32(offBitsetSlotsBits + slot*8)
					}
					loadNode(x64RAX, int(n.A))
					a.loadDisp32(x64RDX, x64RDI, bitsOff)
					a.cmpRR(x64RAX, x64RDX)
					oob := a.jccRel32(x64CondAE)
					a.movRR(x64RCX, x64RAX)
					a.shrImm(x64RCX, 6)
					a.loadDisp32(x64R9, x64RDI, ptrOff)
					a.loadIdx8(x64RDX, x64R9, x64RCX)
					a.movRR(x64RCX, x64RAX)
					a.shrCL(x64RDX)
					a.movImm64(x64RCX, 1)
					a.andRR(x64RDX, x64RCX)
					a.testRR(x64RDX, x64RDX)
					if ct.negate {
						skipFixups = append(skipFixups, a.jccRel32(x64CondNE))
						a.patchRel32(oob, len(a.b))
					} else {
						skipFixups = append(skipFixups, oob)
						skipFixups = append(skipFixups, a.jccRel32(x64CondE))
					}
					continue
				}
				loadNode(x64RDX, ct.node)
				a.testRR(x64RDX, x64RDX)
				if ct.negate {
					skipFixups = append(skipFixups, a.jccRel32(x64CondNE))
				} else {
					skipFixups = append(skipFixups, a.jccRel32(x64CondE))
				}
			}
			for _, i := range cp.sched[len(cp.conjuncts)] {
				emitNode(i)
			}
			// All conjuncts passed: load predicate = 1 for sink reuse.
			a.movImm64(x64RDX, 1)
		} else {
			for i := range nodes {
				emitNode(i)
			}
			// Load predicate bit into RDX (1 if row passes filter, else 0).
			if p.FilterNode >= 0 {
				loadNode(x64RDX, p.FilterNode)
			} else {
				a.movImm64(x64RDX, 1)
			}
		}

		switch p.Sink {
		case SinkCount:
			// Branchless accumulate: R10 += pred.
			a.addRR(x64R10, x64RDX)
		case SinkSumI64:
			// Branchless accumulate: R10 += pred; R11 += pred ? val : 0.
			// Note: xor RCX, RCX modifies ZF, so it must precede test RDX, RDX.
			a.addRR(x64R10, x64RDX)
			loadNode(x64RAX, p.ValueNode)
			a.xorRR(x64RCX, x64RCX)
			a.testRR(x64RDX, x64RDX)
			a.cmovCC(x64CondE, x64RAX, x64RCX)
			a.addRR(x64R11, x64RAX)
		case SinkMinMaxSumCount:
			a.testRR(x64RDX, x64RDX)
			skipMM := a.jccRel32(x64CondE)
			loadNode(x64RAX, p.ValueNode)
			a.addRR(x64R11, x64RAX)
			a.loadDisp32(x64RCX, x64RDI, offHasMin)
			a.testRR(x64RCX, x64RCX)
			hasInit := a.jccRel32(x64CondNE)
			a.storeDisp32(x64RDI, x64RAX, offOutMin)
			a.storeDisp32(x64RDI, x64RAX, offOutMax)
			a.movImm64(x64RCX, 1)
			a.storeDisp32(x64RDI, x64RCX, offHasMin)
			doneMM := a.jmpRel32()
			a.patchRel32(hasInit, len(a.b))
			a.loadDisp32(x64RCX, x64RDI, offOutMin)
			a.cmpRR(x64RAX, x64RCX)
			a.cmovCC(x64CondL, x64RCX, x64RAX)
			a.storeDisp32(x64RDI, x64RCX, offOutMin)
			a.loadDisp32(x64RCX, x64RDI, offOutMax)
			a.cmpRR(x64RAX, x64RCX)
			a.cmovCC(x64CondG, x64RCX, x64RAX)
			a.storeDisp32(x64RDI, x64RCX, offOutMax)
			a.patchRel32(doneMM, len(a.b))
			a.addImm1(x64R10)
			a.patchRel32(skipMM, len(a.b))
		case SinkFilterIndices:
			// Branchless write: outIndices[outCount] = rowBase + rowIdx; outCount += pred.
			// Safe because exec_unix.go verifies res.Count + RowCount <= len(OutIndices).
			a.loadDisp32(x64RCX, x64RDI, offRowBase)
			a.addRR(x64RCX, x64RSI)
			a.loadDisp32(x64R9, x64RDI, offOutIndices)
			a.storeWIdx4(x64R9, x64R10, x64RCX)
			a.addRR(x64R10, x64RDX)
		case SinkGroupCodeSum:
			a.testRR(x64RDX, x64RDX)
			skipG := a.jccRel32(x64CondE)
			gc := uint32(p.GroupCol)
			a.loadDisp32(x64R9, x64RDI, offCols+gc*8)
			a.loadIdx8(x64RCX, x64R9, x64RSI)
			a.loadDisp32(x64RDX, x64RDI, offMaxGroups)
			a.cmpRR(x64RCX, x64RDX)
			skipR := a.jccRel32(x64CondAE)
			loadNode(x64RAX, p.ValueNode)
			a.loadDisp32(x64R9, x64RDI, offGroupSums)
			a.loadIdx8(x64RDX, x64R9, x64RCX)
			a.addRR(x64RDX, x64RAX)
			a.storeIdx8(x64R9, x64RCX, x64RDX)
			a.loadDisp32(x64R9, x64RDI, offGroupCounts)
			a.loadIdx8(x64RDX, x64R9, x64RCX)
			a.addImm1(x64RDX)
			a.storeIdx8(x64R9, x64RCX, x64RDX)
			a.addImm1(x64R10)
			a.patchRel32(skipG, len(a.b))
			a.patchRel32(skipR, len(a.b))
		case SinkGroupMinMaxSumCount:
			a.testRR(x64RDX, x64RDX)
			skipG := a.jccRel32(x64CondE)
			gc := uint32(p.GroupCol)
			a.loadDisp32(x64R9, x64RDI, offCols+gc*8)
			a.loadIdx8(x64RCX, x64R9, x64RSI)
			a.loadDisp32(x64RDX, x64RDI, offMaxGroups)
			a.cmpRR(x64RCX, x64RDX)
			skipR := a.jccRel32(x64CondAE)
			loadNode(x64RAX, p.ValueNode)
			a.loadDisp32(x64R9, x64RDI, offGroupSums)
			a.loadIdx8(x64RDX, x64R9, x64RCX)
			a.addRR(x64RDX, x64RAX)
			a.storeIdx8(x64R9, x64RCX, x64RDX)
			a.loadDisp32(x64R9, x64RDI, offGroupCounts)
			a.loadIdx8(x64RDX, x64R9, x64RCX)
			a.testRR(x64RDX, x64RDX)
			hasGI := a.jccRel32(x64CondNE)
			a.loadDisp32(x64R9, x64RDI, offGroupMins)
			a.storeIdx8(x64R9, x64RCX, x64RAX)
			a.loadDisp32(x64R9, x64RDI, offGroupMaxs)
			a.storeIdx8(x64R9, x64RCX, x64RAX)
			doneGM := a.jmpRel32()
			a.patchRel32(hasGI, len(a.b))
			a.loadDisp32(x64R9, x64RDI, offGroupMins)
			a.loadIdx8(x64RDX, x64R9, x64RCX)
			a.cmpRR(x64RAX, x64RDX)
			a.cmovCC(x64CondL, x64RDX, x64RAX)
			a.storeIdx8(x64R9, x64RCX, x64RDX)
			a.loadDisp32(x64R9, x64RDI, offGroupMaxs)
			a.loadIdx8(x64RDX, x64R9, x64RCX)
			a.cmpRR(x64RAX, x64RDX)
			a.cmovCC(x64CondG, x64RDX, x64RAX)
			a.storeIdx8(x64R9, x64RCX, x64RDX)
			a.patchRel32(doneGM, len(a.b))
			a.loadDisp32(x64R9, x64RDI, offGroupCounts)
			a.loadIdx8(x64RDX, x64R9, x64RCX)
			a.addImm1(x64RDX)
			a.storeIdx8(x64R9, x64RCX, x64RDX)
			a.addImm1(x64R10)
			a.patchRel32(skipG, len(a.b))
			a.patchRel32(skipR, len(a.b))
		}
		for _, fx := range skipFixups {
			a.patchRel32(fx, len(a.b))
		}
	}

	// Prologue: load rowCount (R8), outCount (R10), outSum (R11).
	a.loadDisp32(x64R8, x64RDI, offRowCount)
	a.testRR(x64R8, x64R8)
	earlyRet := a.jccRel32(x64CondE)
	a.loadDisp32(x64R10, x64RDI, offOutCount)
	a.loadDisp32(x64R11, x64RDI, offOutSum)
	a.xorRR(x64RSI, x64RSI)

	// 4x-unrolled main loop when rowCount >= 4 (guarded via R8 = rowCount - 3).
	a.movImm64(x64RAX, 4)
	a.cmpRR(x64R8, x64RAX)
	skipUnroll := a.jccRel32(x64CondL)
	a.movImm64(x64RAX, 3)
	a.subRR(x64R8, x64RAX)
	unrollHead := len(a.b)
	emitRowBody()
	a.addImm1(x64RSI)
	emitRowBody()
	a.addImm1(x64RSI)
	emitRowBody()
	a.addImm1(x64RSI)
	emitRowBody()
	a.addImm1(x64RSI)
	a.cmpRR(x64RSI, x64R8)
	backUnroll := a.jccRel32(x64CondL)
	a.patchRel32(backUnroll, unrollHead)
	a.movImm64(x64RAX, 3)
	a.addRR(x64R8, x64RAX)
	a.patchRel32(skipUnroll, len(a.b))

	// 1x tail loop for remainder rows (0..3).
	a.cmpRR(x64RSI, x64R8)
	skipTail := a.jccRel32(x64CondGE)
	tailHead := len(a.b)
	emitRowBody()
	a.addImm1(x64RSI)
	a.cmpRR(x64RSI, x64R8)
	backTail := a.jccRel32(x64CondL)
	a.patchRel32(backTail, tailHead)
	a.patchRel32(skipTail, len(a.b))

	// Epilogue: store hoisted accumulators back to batchArgs.
	a.storeDisp32(x64RDI, x64R10, offOutCount)
	if p.Sink == SinkSumI64 || p.Sink == SinkMinMaxSumCount {
		a.storeDisp32(x64RDI, x64R11, offOutSum)
	}
	a.patchRel32(earlyRet, len(a.b))
	a.emit(0xC3) // RET

	return a.finalize(VerifyAMD64Code, "amd64-nonull")
}
