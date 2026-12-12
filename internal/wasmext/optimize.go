package wasmext

import "math"

// optimizeFlatIR runs a target-preserving peephole superinstruction fusion pass
// over validated flat IR. It NEVER fuses across any instruction marked as a
// branch target, and accurately remaps every jump target and br_table entry.
func optimizeFlatIR(code []instr, brTables []brTarget, targets []bool) ([]instr, []brTarget) {
	n := len(code)
	if n < 2 {
		return code, brTables
	}

	out := make([]instr, 0, n)
	oldToNew := make([]int, n+1)

	// canFuse reports whether instructions [i .. i+length-1] stay within bounds
	// and have no interior branch targets.
	canFuse := func(i, length int) bool {
		if i+length > n {
			return false
		}
		for k := 1; k < length; k++ {
			if targets[i+k] {
				return false
			}
		}
		return true
	}

	packFuel16 := func(cost uint64) uint64 {
		if cost > math.MaxUint16 {
			return math.MaxUint16
		}
		return cost
	}

	i := 0
	for i < n {
		newPC := len(out)
		oldToNew[i] = newPC

		// --- 8-instruction loop tail:
		// local.get i; const step; i32.add; local.set i; local.get i; local.get n; (lt_s|ne); br_if/br_if_back
		if canFuse(i, 8) &&
			code[i].op == opLocalGet &&
			code[i+1].op == opConst &&
			code[i+2].op == opI32Add &&
			code[i+3].op == opLocalSet && code[i+3].a == code[i].a &&
			code[i+4].op == opLocalGet && code[i+4].a == code[i].a &&
			code[i+5].op == opLocalGet &&
			(code[i+6].op == opI32LtS || code[i+6].op == opI32Ne) &&
			(code[i+7].op == opBrIf || code[i+7].op == opBrIfBack) {
			var fusedOp opcode
			if code[i+6].op == opI32LtS {
				fusedOp = opLoopI32AddSetLtSBr
			} else {
				fusedOp = opLoopI32AddSetNeBr
			}
			fuel := uint64(0)
			if code[i+7].op == opBrIfBack {
				fuel = packFuel16(code[i+7].imm)
			}
			step := uint64(uint32(code[i+1].imm))
			limLocal := uint64(code[i+5].a)
			out = append(out, instr{
				op:  fusedOp,
				a:   code[i].a,
				b:   code[i+7].b, // remapped below
				imm: step | (limLocal << 32) | (fuel << 48),
			})
			for k := 1; k < 8; k++ {
				oldToNew[i+k] = newPC
			}
			i += 8
			continue
		}

		// --- 7-instruction loop tail (LLVM's canonical counted loop!):
		// local.get i; const step; i32.add; local.tee i; local.get n; (lt_s|lt_u|ne); br_if/br_if_back
		if canFuse(i, 7) &&
			code[i].op == opLocalGet &&
			code[i+1].op == opConst &&
			code[i+2].op == opI32Add &&
			code[i+3].op == opLocalTee && code[i+3].a == code[i].a &&
			code[i+4].op == opLocalGet &&
			(code[i+5].op == opI32LtS || code[i+5].op == opI32LtU || code[i+5].op == opI32Ne) &&
			(code[i+6].op == opBrIf || code[i+6].op == opBrIfBack) {
			var fusedOp opcode
			switch code[i+5].op {
			case opI32LtS:
				fusedOp = opLoopI32AddTeeLtSBr
			case opI32LtU:
				fusedOp = opLoopI32AddTeeLtUBr
			default:
				fusedOp = opLoopI32AddTeeNeBr
			}
			fuel := uint64(0)
			if code[i+6].op == opBrIfBack {
				fuel = packFuel16(code[i+6].imm)
			}
			step := uint64(uint32(code[i+1].imm))
			limLocal := uint64(code[i+4].a)
			out = append(out, instr{
				op:  fusedOp,
				a:   code[i].a,
				b:   code[i+6].b,
				imm: step | (limLocal << 32) | (fuel << 48),
			})
			for k := 1; k < 7; k++ {
				oldToNew[i+k] = newPC
			}
			i += 7
			continue
		}

		// --- 7-instruction TinyGo slice bounds check:
		// local.get A; const C (0..65535); i32.add; local.tee T; local.get B; i32.ge_u; br_if/br_if_back
		if canFuse(i, 7) &&
			code[i].op == opLocalGet &&
			code[i+1].op == opConst && code[i+1].imm <= math.MaxUint16 &&
			code[i+2].op == opI32Add &&
			code[i+3].op == opLocalTee &&
			code[i+4].op == opLocalGet &&
			code[i+5].op == opI32GeU &&
			(code[i+6].op == opBrIf || code[i+6].op == opBrIfBack) {
			fuel := uint64(0)
			if code[i+6].op == opBrIfBack {
				fuel = packFuel16(code[i+6].imm)
			}
			out = append(out, instr{
				op:  opLocalAddConstTeeGeUBrIf,
				a:   code[i].a,
				b:   code[i+6].b,
				imm: code[i+1].imm | (uint64(code[i+3].a) << 16) | (uint64(code[i+4].a) << 32) | (fuel << 48),
			})
			for k := 1; k < 7; k++ {
				oldToNew[i+k] = newPC
			}
			i += 7
			continue
		}

		// --- 6-instruction range check (ASCII/UTF-8 classification):
		// local.get L; const lo; i32.sub; const width; i32.le_u; br_if_not
		if canFuse(i, 6) &&
			code[i].op == opLocalGet &&
			code[i+1].op == opConst &&
			code[i+2].op == opI32Sub &&
			code[i+3].op == opConst &&
			code[i+4].op == opI32LeU &&
			code[i+5].op == opBrIfNot {
			out = append(out, instr{
				op:  opLocalRangeCheckBrIfNot,
				a:   code[i].a,
				b:   code[i+5].b,
				imm: uint64(uint32(code[i+1].imm)) | (uint64(uint32(code[i+3].imm)) << 32),
			})
			for k := 1; k < 6; k++ {
				oldToNew[i+k] = newPC
			}
			i += 6
			continue
		}

		// --- 5-instruction fusions ---
		if canFuse(i, 5) {
			// LLVM countdown loop tail:
			// local.get L; const step; i32.add; local.tee L; br_if/br_if_back
			if code[i].op == opLocalGet &&
				code[i+1].op == opConst &&
				code[i+2].op == opI32Add &&
				code[i+3].op == opLocalTee && code[i+3].a == code[i].a &&
				(code[i+4].op == opBrIf || code[i+4].op == opBrIfBack) {
				fuel := uint64(0)
				if code[i+4].op == opBrIfBack {
					fuel = code[i+4].imm
				}
				out = append(out, instr{
					op:  opLoopI32AddTeeBrIf,
					a:   code[i].a,
					b:   code[i+4].b,
					imm: uint64(uint32(code[i+1].imm)) | (fuel << 32),
				})
				for k := 1; k < 5; k++ {
					oldToNew[i+k] = newPC
				}
				i += 5
				continue
			}

			// Indexed byte store: local.get base; local.get idx; i32.add; local.get val; store8
			if code[i].op == opLocalGet &&
				code[i+1].op == opLocalGet &&
				code[i+2].op == opI32Add &&
				code[i+3].op == opLocalGet &&
				code[i+4].op == opStore8 {
				out = append(out, instr{
					op:  opLocalAddrStore8,
					a:   code[i].a,
					b:   code[i+4].b,
					imm: uint64(code[i+1].a) | (uint64(code[i+3].a) << 16),
				})
				for k := 1; k < 5; k++ {
					oldToNew[i+k] = newPC
				}
				i += 5
				continue
			}
		}

		// --- 4-instruction fusions ---
		if canFuse(i, 4) {
			// local.get A; const C; i32.add; local.set/tee B
			if code[i].op == opLocalGet && code[i+1].op == opConst && code[i+2].op == opI32Add &&
				(code[i+3].op == opLocalSet || code[i+3].op == opLocalTee) {
				fusedOp := opLocalAddConstSetI32
				if code[i+3].op == opLocalTee {
					fusedOp = opLocalAddConstTeeI32
				}
				out = append(out, instr{
					op:  fusedOp,
					a:   code[i].a,
					b:   uint32(code[i+3].a),
					imm: uint64(uint32(code[i+1].imm)),
				})
				for k := 1; k < 4; k++ {
					oldToNew[i+k] = newPC
				}
				i += 4
				continue
			}

			// local.get A; const C; i64.add; local.set B
			if code[i].op == opLocalGet && code[i+1].op == opConst && code[i+2].op == opI64Add &&
				code[i+3].op == opLocalSet {
				out = append(out, instr{
					op:  opLocalAddConstSetI64,
					a:   code[i].a,
					b:   uint32(code[i+3].a),
					imm: code[i+1].imm,
				})
				for k := 1; k < 4; k++ {
					oldToNew[i+k] = newPC
				}
				i += 4
				continue
			}

			// local.get base; local.get idx; i32.add; load64/load8_u
			if code[i].op == opLocalGet && code[i+1].op == opLocalGet && code[i+2].op == opI32Add &&
				(code[i+3].op == opLoad64 || code[i+3].op == opI32Load8U) {
				fusedOp := opLocalAddrLoad64
				if code[i+3].op == opI32Load8U {
					fusedOp = opLocalAddrLoad8U
				}
				out = append(out, instr{
					op:  fusedOp,
					a:   code[i].a,
					b:   code[i+3].b, // mem offset
					imm: uint64(code[i+1].a),
				})
				for k := 1; k < 4; k++ {
					oldToNew[i+k] = newPC
				}
				i += 4
				continue
			}

			// TinyGo slice bounds check: local.get L; const C; (ge_u|gt_u); br_if
			// Also: local.get L; const C; lt_u; br_if_not -> identical to ge_u + br_if!
			if code[i].op == opLocalGet && code[i+1].op == opConst {
				if (code[i+2].op == opI32GeU || code[i+2].op == opI32GtU) &&
					(code[i+3].op == opBrIf || code[i+3].op == opBrIfBack) {
					fusedOp := opLocalI32ConstGeUBrIf
					if code[i+2].op == opI32GtU {
						fusedOp = opLocalI32ConstGtUBrIf
					}
					fuel := uint64(0)
					if code[i+3].op == opBrIfBack {
						fuel = code[i+3].imm
					}
					out = append(out, instr{
						op:  fusedOp,
						a:   code[i].a,
						b:   code[i+3].b,
						imm: uint64(uint32(code[i+1].imm)) | (fuel << 32),
					})
					for k := 1; k < 4; k++ {
						oldToNew[i+k] = newPC
					}
					i += 4
					continue
				}
				if code[i+2].op == opI32LtU && code[i+3].op == opBrIfNot {
					out = append(out, instr{
						op:  opLocalI32ConstGeUBrIf,
						a:   code[i].a,
						b:   code[i+3].b,
						imm: uint64(uint32(code[i+1].imm)),
					})
					for k := 1; k < 4; k++ {
						oldToNew[i+k] = newPC
					}
					i += 4
					continue
				}
			}

			// local.get A; local.get B; (lt_s|ne|ge_u); br_if/br_if_back
			if code[i].op == opLocalGet && code[i+1].op == opLocalGet &&
				(code[i+2].op == opI32LtS || code[i+2].op == opI32Ne || code[i+2].op == opI32GeU) &&
				(code[i+3].op == opBrIf || code[i+3].op == opBrIfBack) {
				var fusedOp opcode
				switch code[i+2].op {
				case opI32LtS:
					fusedOp = opLocalI32LtSBrIf
				case opI32Ne:
					fusedOp = opLocalI32NeBrIf
				default:
					fusedOp = opLocalI32GeUBrIf
				}
				fuel := uint64(0)
				if code[i+3].op == opBrIfBack {
					fuel = code[i+3].imm
				}
				out = append(out, instr{
					op:  fusedOp,
					a:   code[i].a,
					b:   code[i+3].b,
					imm: uint64(code[i+1].a) | (fuel << 32),
				})
				for k := 1; k < 4; k++ {
					oldToNew[i+k] = newPC
				}
				i += 4
				continue
			}
		}

		// --- 3-instruction fusions ---
		if canFuse(i, 3) {
			// local.get addr; local.get val; store64/store32/store8
			if code[i].op == opLocalGet && code[i+1].op == opLocalGet {
				switch code[i+2].op {
				case opStore64:
					out = append(out, instr{op: opLocalStore64, a: code[i].a, b: code[i+2].b, imm: uint64(code[i+1].a)})
					oldToNew[i+1], oldToNew[i+2] = newPC, newPC
					i += 3
					continue
				case opStore32:
					out = append(out, instr{op: opLocalStore32, a: code[i].a, b: code[i+2].b, imm: uint64(code[i+1].a)})
					oldToNew[i+1], oldToNew[i+2] = newPC, newPC
					i += 3
					continue
				case opStore8:
					out = append(out, instr{op: opLocalStore8, a: code[i].a, b: code[i+2].b, imm: uint64(code[i+1].a)})
					oldToNew[i+1], oldToNew[i+2] = newPC, newPC
					i += 3
					continue
				case opI32Add:
					out = append(out, instr{op: opLocalAddI32, a: code[i].a, b: uint32(code[i+1].a)})
					oldToNew[i+1], oldToNew[i+2] = newPC, newPC
					i += 3
					continue
				case opI64Add:
					out = append(out, instr{op: opLocalAddI64, a: code[i].a, b: uint32(code[i+1].a)})
					oldToNew[i+1], oldToNew[i+2] = newPC, newPC
					i += 3
					continue
				case opI64Mul:
					out = append(out, instr{op: opLocalMulI64, a: code[i].a, b: uint32(code[i+1].a)})
					oldToNew[i+1], oldToNew[i+2] = newPC, newPC
					i += 3
					continue
				case opF64Add:
					out = append(out, instr{op: opLocalAddF64, a: code[i].a, b: uint32(code[i+1].a)})
					oldToNew[i+1], oldToNew[i+2] = newPC, newPC
					i += 3
					continue
				case opF64Mul:
					out = append(out, instr{op: opLocalMulF64, a: code[i].a, b: uint32(code[i+1].a)})
					oldToNew[i+1], oldToNew[i+2] = newPC, newPC
					i += 3
					continue
				}
			}

			// local.get L; const C; ALU
			if code[i].op == opLocalGet && code[i+1].op == opConst {
				switch code[i+2].op {
				case opI64Add:
					out = append(out, instr{op: opLocalGetI64ConstAdd, a: code[i].a, imm: code[i+1].imm})
					oldToNew[i+1], oldToNew[i+2] = newPC, newPC
					i += 3
					continue
				case opI64Mul:
					out = append(out, instr{op: opLocalGetI64ConstMul, a: code[i].a, imm: code[i+1].imm})
					oldToNew[i+1], oldToNew[i+2] = newPC, newPC
					i += 3
					continue
				case opI32Add:
					out = append(out, instr{op: opLocalGetI32ConstAdd, a: code[i].a, imm: uint64(uint32(code[i+1].imm))})
					oldToNew[i+1], oldToNew[i+2] = newPC, newPC
					i += 3
					continue
				case opI32Shl:
					out = append(out, instr{op: opLocalGetI32ConstShl, a: code[i].a, imm: code[i+1].imm & 31})
					oldToNew[i+1], oldToNew[i+2] = newPC, newPC
					i += 3
					continue
				}
			}
		}

		// --- 2-instruction fusions ---
		if canFuse(i, 2) {
			// local.get addr; load64/load32/load8_u
			if code[i].op == opLocalGet {
				switch code[i+1].op {
				case opLoad64:
					out = append(out, instr{op: opLocalLoad64, a: code[i].a, b: code[i+1].b})
					oldToNew[i+1] = newPC
					i += 2
					continue
				case opLoad32:
					out = append(out, instr{op: opLocalLoad32, a: code[i].a, b: code[i+1].b})
					oldToNew[i+1] = newPC
					i += 2
					continue
				case opI32Load8U:
					out = append(out, instr{op: opLocalLoad8U, a: code[i].a, b: code[i+1].b})
					oldToNew[i+1] = newPC
					i += 2
					continue
				case opLocalSet:
					out = append(out, instr{op: opLocalCopy, a: code[i].a, b: uint32(code[i+1].a)})
					oldToNew[i+1] = newPC
					i += 2
					continue
				}
			}

			// const C; (local.set | ALU)
			if code[i].op == opConst {
				switch code[i+1].op {
				case opLocalSet:
					out = append(out, instr{op: opLocalSetConst, a: code[i+1].a, imm: code[i].imm})
					oldToNew[i+1] = newPC
					i += 2
					continue
				case opI64Add:
					out = append(out, instr{op: opI64AddConst, imm: code[i].imm})
					oldToNew[i+1] = newPC
					i += 2
					continue
				case opI64Mul:
					out = append(out, instr{op: opI64MulConst, imm: code[i].imm})
					oldToNew[i+1] = newPC
					i += 2
					continue
				case opI64Xor:
					out = append(out, instr{op: opI64XorConst, imm: code[i].imm})
					oldToNew[i+1] = newPC
					i += 2
					continue
				case opI64Shl:
					out = append(out, instr{op: opI64ShlConst, imm: code[i].imm & 63})
					oldToNew[i+1] = newPC
					i += 2
					continue
				case opI64ShrU:
					out = append(out, instr{op: opI64ShrUConst, imm: code[i].imm & 63})
					oldToNew[i+1] = newPC
					i += 2
					continue
				case opI32Add:
					out = append(out, instr{op: opI32AddConst, imm: uint64(uint32(code[i].imm))})
					oldToNew[i+1] = newPC
					i += 2
					continue
				case opI32Sub:
					out = append(out, instr{op: opI32SubConst, imm: uint64(uint32(code[i].imm))})
					oldToNew[i+1] = newPC
					i += 2
					continue
				case opI32Mul:
					out = append(out, instr{op: opI32MulConst, imm: uint64(uint32(code[i].imm))})
					oldToNew[i+1] = newPC
					i += 2
					continue
				case opI32And:
					out = append(out, instr{op: opI32AndConst, imm: uint64(uint32(code[i].imm))})
					oldToNew[i+1] = newPC
					i += 2
					continue
				case opI32Shl:
					out = append(out, instr{op: opI32ShlConst, imm: code[i].imm & 31})
					oldToNew[i+1] = newPC
					i += 2
					continue
				case opF64Add:
					out = append(out, instr{op: opF64AddConst, imm: code[i].imm})
					oldToNew[i+1] = newPC
					i += 2
					continue
				case opF64Mul:
					out = append(out, instr{op: opF64MulConst, imm: code[i].imm})
					oldToNew[i+1] = newPC
					i += 2
					continue
				}
			}

			// compare + br_if / br_if_back
			if code[i+1].op == opBrIf || code[i+1].op == opBrIfBack {
				fuel := uint64(0)
				if code[i+1].op == opBrIfBack {
					fuel = code[i+1].imm
				}
				var fusedOp opcode
				switch code[i].op {
				case opI32LtS:
					fusedOp = opI32LtSBrIf
				case opI32LtU:
					fusedOp = opI32LtUBrIf
				case opI32Ne:
					fusedOp = opI32NeBrIf
				case opI32Eq:
					fusedOp = opI32EqBrIf
				case opI32GeS:
					fusedOp = opI32GeSBrIf
				case opI32GeU:
					fusedOp = opI32GeUBrIf
				case opI32GtS:
					fusedOp = opI32GtSBrIf
				case opI32LeS:
					fusedOp = opI32LeSBrIf
				case opI32Eqz:
					fusedOp = opI32EqzBrIf
				}
				if fusedOp != opNop {
					out = append(out, instr{op: fusedOp, b: code[i+1].b, imm: fuel})
					oldToNew[i+1] = newPC
					i += 2
					continue
				}
			}

			// compare + br_if_not (`if (a < b)` etc.)
			if code[i+1].op == opBrIfNot {
				var fusedOp opcode
				switch code[i].op {
				case opI32LtS:
					fusedOp = opI32LtSBrIfNot
				case opI32GeS:
					fusedOp = opI32GeSBrIfNot
				case opI32Ne:
					fusedOp = opI32NeBrIfNot
				case opI32Eq:
					fusedOp = opI32EqBrIfNot
				}
				if fusedOp != opNop {
					out = append(out, instr{op: fusedOp, b: code[i+1].b})
					oldToNew[i+1] = newPC
					i += 2
					continue
				}
			}
		}

		// Default: emit instruction unchanged.
		out = append(out, code[i])
		i++
	}
	oldToNew[n] = len(out)

	// Remap all branch target PCs in the compacted instruction stream.
	for idx := range out {
		switch out[idx].op {
		case opBr, opBrBack, opBrUnwind, opBrIf, opBrIfBack, opBrIfNot, opBrIfUnwind,
			opLoopI32AddTeeLtSBr, opLoopI32AddTeeLtUBr, opLoopI32AddTeeNeBr,
			opLoopI32AddSetLtSBr, opLoopI32AddSetNeBr, opLoopI32AddTeeBrIf,
			opI32LtSBrIf, opI32LtUBrIf, opI32NeBrIf, opI32EqBrIf,
			opI32GeSBrIf, opI32GeUBrIf, opI32GtSBrIf, opI32LeSBrIf, opI32EqzBrIf,
			opI32LtSBrIfNot, opI32GeSBrIfNot, opI32NeBrIfNot, opI32EqBrIfNot,
			opLocalI32LtSBrIf, opLocalI32NeBrIf, opLocalI32GeUBrIf,
			opLocalI32ConstGeUBrIf, opLocalI32ConstGtUBrIf,
			opLocalAddConstTeeGeUBrIf, opLocalRangeCheckBrIfNot:
			out[idx].b = uint32(oldToNew[out[idx].b])
		}
	}
	for idx := range brTables {
		brTables[idx].pc = uint32(oldToNew[brTables[idx].pc])
	}

	return out, brTables
}
