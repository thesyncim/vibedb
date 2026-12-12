package wasmext

import (
	"encoding/binary"
	"math"
	"math/bits"
)

// vmRegs holds interpreter state across cold out-of-line opcode dispatch.
// Stored directly on the Instance (zero heap allocations!).
type vmRegs struct {
	funcIdx uint32
	pc      int
	base    int
	sp      int
	fp      int
	fuel    uint64
}

// execColdOp handles infrequent / cold WebAssembly opcodes out-of-line so
// callRaw stays compact, keeps its hot jump table L1-resident, and avoids
// spilling hot interpreter registers in Go's register allocator.
//
//go:noinline
func (inst *Instance) execColdOp(ins instr, startFuel uint64) error {
	m := inst.mod
	funcs := m.funcs
	hostFuncs := m.hostFuncs
	stack := inst.stack
	frames := inst.frames
	globals := inst.globals
	table := inst.table
	mem := inst.mem
	maxMemPages := m.cfg.MaxMemoryPages

	r := &inst.regs
	funcIdx := r.funcIdx
	pc := r.pc
	base := r.base
	sp := r.sp
	fp := r.fp
	fuel := r.fuel
	fn := &funcs[funcIdx]

	switch ins.op {
	case opFuelCheck:
		if fuel < ins.imm {
			return inst.failTrap(TrapOutOfFuel, funcIdx, pc, fuel, startFuel)
		}
		fuel -= ins.imm

	case opUnreachable:
		return inst.failTrap(TrapUnreachable, funcIdx, pc, fuel, startFuel)

	case opGlobalGet:
		stack[sp] = globals[ins.b]
		sp++

	case opGlobalSet:
		sp--
		globals[ins.b] = stack[sp]

	case opBrUnwind:
		if cost := ins.imm >> 32; cost != 0 {
			if fuel < cost {
				return inst.failTrap(TrapOutOfFuel, funcIdx, pc, fuel, startFuel)
			}
			fuel -= cost
		}
		drop := int(uint32(ins.imm))
		keep := int(ins.a)
		if keep == 1 {
			v := stack[sp-1]
			sp -= drop
			stack[sp-1] = v
		} else if keep > 1 {
			dst := sp - drop - keep
			copy(stack[dst:dst+keep], stack[sp-keep:sp])
			sp -= drop
		} else {
			sp -= drop
		}
		pc = int(ins.b)

	case opBrIfUnwind:
		sp--
		if uint32(stack[sp]) != 0 {
			if cost := ins.imm >> 32; cost != 0 {
				if fuel < cost {
					return inst.failTrap(TrapOutOfFuel, funcIdx, pc, fuel, startFuel)
				}
				fuel -= cost
			}
			drop := int(uint32(ins.imm))
			keep := int(ins.a)
			if keep == 1 {
				v := stack[sp-1]
				sp -= drop
				stack[sp-1] = v
			} else if keep > 1 {
				dst := sp - drop - keep
				copy(stack[dst:dst+keep], stack[sp-keep:sp])
				sp -= drop
			} else {
				sp -= drop
			}
			pc = int(ins.b)
		}

	case opBrTable:
		sp--
		idx := uint32(stack[sp])
		tLen := uint32(ins.a)
		if idx > tLen {
			idx = tLen
		}
		tgt := fn.brTables[ins.b+idx]
		if int(tgt.pc) <= pc-1 {
			cost := uint64((pc - 1) - int(tgt.pc) + 1)
			if fuel < cost {
				return inst.failTrap(TrapOutOfFuel, funcIdx, pc, fuel, startFuel)
			}
			fuel -= cost
		}
		if tgt.drop > 0 {
			drop := int(tgt.drop)
			keep := int(tgt.keep)
			if keep == 1 {
				v := stack[sp-1]
				sp -= drop
				stack[sp-1] = v
			} else if keep > 1 {
				dst := sp - drop - keep
				copy(stack[dst:dst+keep], stack[sp-keep:sp])
				sp -= drop
			} else {
				sp -= drop
			}
		}
		pc = int(tgt.pc)

	case opCallHost:
		if fuel == 0 {
			return inst.failTrap(TrapOutOfFuel, funcIdx, pc, fuel, startFuel)
		}
		fuel--
		nParams := int(ins.a)
		nRes := int(ins.imm)
		sp -= nParams
		hArgs := inst.hostArgs[:nParams]
		copy(hArgs, stack[sp:sp+nParams])
		hRes := inst.hostResults[:nRes]
		inst.mem = mem
		inst.fuelLeft = fuel
		if err := hostFuncs[ins.b](inst, hArgs, hRes); err != nil {
			inst.poisoned = true
			inst.lastFuel = startFuel - fuel
			return err
		}
		mem = inst.mem
		copy(stack[sp:sp+nRes], hRes)
		sp += nRes

	case opCallIndirect:
		sp--
		elemIdx := uint32(stack[sp])
		if uint64(elemIdx) >= uint64(len(table)) {
			return inst.failTrap(TrapUndefinedElement, funcIdx, pc, fuel, startFuel)
		}
		calleeIdx := table[elemIdx]
		if calleeIdx == invalidFuncIdx {
			return inst.failTrap(TrapUninitializedElement, funcIdx, pc, fuel, startFuel)
		}
		callee := &funcs[calleeIdx]
		if !m.types[callee.typeIdx].Equal(m.types[ins.b]) {
			return inst.failTrap(TrapIndirectCallTypeMismatch, funcIdx, pc, fuel, startFuel)
		}
		if callee.isHost {
			if fuel == 0 {
				return inst.failTrap(TrapOutOfFuel, funcIdx, pc, fuel, startFuel)
			}
			fuel--
			nParams := int(callee.numParams)
			nRes := int(callee.numResults)
			sp -= nParams
			hArgs := inst.hostArgs[:nParams]
			copy(hArgs, stack[sp:sp+nParams])
			hRes := inst.hostResults[:nRes]
			inst.mem = mem
			inst.fuelLeft = fuel
			if err := hostFuncs[callee.hostIdx](inst, hArgs, hRes); err != nil {
				inst.poisoned = true
				inst.lastFuel = startFuel - fuel
				return err
			}
			mem = inst.mem
			copy(stack[sp:sp+nRes], hRes)
			sp += nRes
		} else {
			if fuel < callee.entryFuel {
				return inst.failTrap(TrapOutOfFuel, funcIdx, pc, fuel, startFuel)
			}
			fuel -= callee.entryFuel
			if fp+1 >= len(frames) {
				return inst.failTrap(TrapCallStackOverflow, funcIdx, pc, fuel, startFuel)
			}
			nParams := int(callee.numParams)
			newBase := sp - nParams
			cLocals := int(callee.numLocals)
			if newBase+cLocals+int(callee.maxStack) > len(stack) {
				return inst.failTrap(TrapCallStackOverflow, funcIdx, pc, fuel, startFuel)
			}
			frames[fp] = callFrame{funcIdx: funcIdx, base: base, retPC: pc}
			fp++
			for i := newBase + nParams; i < newBase+cLocals; i++ {
				stack[i] = 0
			}
			funcIdx = calleeIdx
			pc = 0
			base = newBase
			sp = newBase + cLocals
		}

	case opI32Load8S:
		ea := uint64(uint32(stack[sp-1])) + uint64(ins.b)
		if ea >= uint64(len(mem)) {
			return inst.failTrap(TrapOutOfBoundsMemory, funcIdx, pc, fuel, startFuel)
		}
		stack[sp-1] = uint64(uint32(int32(int8(mem[ea]))))

	case opI32Load16S:
		ea := uint64(uint32(stack[sp-1])) + uint64(ins.b)
		if ea+2 > uint64(len(mem)) {
			return inst.failTrap(TrapOutOfBoundsMemory, funcIdx, pc, fuel, startFuel)
		}
		stack[sp-1] = uint64(uint32(int32(int16(binary.LittleEndian.Uint16(mem[ea : ea+2])))))

	case opI32Load16U:
		ea := uint64(uint32(stack[sp-1])) + uint64(ins.b)
		if ea+2 > uint64(len(mem)) {
			return inst.failTrap(TrapOutOfBoundsMemory, funcIdx, pc, fuel, startFuel)
		}
		stack[sp-1] = uint64(binary.LittleEndian.Uint16(mem[ea : ea+2]))

	case opI64Load8S:
		ea := uint64(uint32(stack[sp-1])) + uint64(ins.b)
		if ea >= uint64(len(mem)) {
			return inst.failTrap(TrapOutOfBoundsMemory, funcIdx, pc, fuel, startFuel)
		}
		stack[sp-1] = uint64(int64(int8(mem[ea])))

	case opI64Load8U:
		ea := uint64(uint32(stack[sp-1])) + uint64(ins.b)
		if ea >= uint64(len(mem)) {
			return inst.failTrap(TrapOutOfBoundsMemory, funcIdx, pc, fuel, startFuel)
		}
		stack[sp-1] = uint64(mem[ea])

	case opI64Load16S:
		ea := uint64(uint32(stack[sp-1])) + uint64(ins.b)
		if ea+2 > uint64(len(mem)) {
			return inst.failTrap(TrapOutOfBoundsMemory, funcIdx, pc, fuel, startFuel)
		}
		stack[sp-1] = uint64(int64(int16(binary.LittleEndian.Uint16(mem[ea : ea+2]))))

	case opI64Load16U:
		ea := uint64(uint32(stack[sp-1])) + uint64(ins.b)
		if ea+2 > uint64(len(mem)) {
			return inst.failTrap(TrapOutOfBoundsMemory, funcIdx, pc, fuel, startFuel)
		}
		stack[sp-1] = uint64(binary.LittleEndian.Uint16(mem[ea : ea+2]))

	case opI64Load32S:
		ea := uint64(uint32(stack[sp-1])) + uint64(ins.b)
		if ea+4 > uint64(len(mem)) {
			return inst.failTrap(TrapOutOfBoundsMemory, funcIdx, pc, fuel, startFuel)
		}
		stack[sp-1] = uint64(int64(int32(binary.LittleEndian.Uint32(mem[ea : ea+4]))))

	case opI64Load32U:
		ea := uint64(uint32(stack[sp-1])) + uint64(ins.b)
		if ea+4 > uint64(len(mem)) {
			return inst.failTrap(TrapOutOfBoundsMemory, funcIdx, pc, fuel, startFuel)
		}
		stack[sp-1] = uint64(binary.LittleEndian.Uint32(mem[ea : ea+4]))

	case opStore16:
		sp -= 2
		ea := uint64(uint32(stack[sp])) + uint64(ins.b)
		if ea+2 > uint64(len(mem)) {
			return inst.failTrap(TrapOutOfBoundsMemory, funcIdx, pc, fuel, startFuel)
		}
		binary.LittleEndian.PutUint16(mem[ea:ea+2], uint16(stack[sp+1]))

	case opMemorySize:
		stack[sp] = uint64(uint32(len(mem) / PageSize))
		sp++

	case opMemoryGrow:
		delta := uint32(stack[sp-1])
		curPages := uint32(len(mem) / PageSize)
		limit := maxMemPages
		if m.memLimits.HasMax && m.memLimits.Max < limit {
			limit = m.memLimits.Max
		}
		if uint64(curPages)+uint64(delta) > uint64(limit) {
			stack[sp-1] = uint64(uint32(0xFFFFFFFF))
		} else {
			newPages := curPages + delta
			newBytes := int(newPages) * PageSize
			if cap(mem) >= newBytes {
				oldLen := len(mem)
				mem = mem[:newBytes]
				clear(mem[oldLen:])
			} else {
				grown := make([]byte, newBytes)
				copy(grown, mem)
				mem = grown
			}
			inst.mem = mem
			stack[sp-1] = uint64(curPages)
		}

	case opMemoryCopy:
		sp -= 3
		dst := uint64(uint32(stack[sp]))
		src := uint64(uint32(stack[sp+1]))
		n := uint64(uint32(stack[sp+2]))
		if dst+n > uint64(len(mem)) || src+n > uint64(len(mem)) {
			return inst.failTrap(TrapOutOfBoundsMemory, funcIdx, pc, fuel, startFuel)
		}
		cost := (n >> 6) + 1
		if fuel < cost {
			return inst.failTrap(TrapOutOfFuel, funcIdx, pc, fuel, startFuel)
		}
		fuel -= cost
		copy(mem[dst:dst+n], mem[src:src+n])

	case opMemoryFill:
		sp -= 3
		dst := uint64(uint32(stack[sp]))
		val := byte(stack[sp+1])
		n := uint64(uint32(stack[sp+2]))
		if dst+n > uint64(len(mem)) {
			return inst.failTrap(TrapOutOfBoundsMemory, funcIdx, pc, fuel, startFuel)
		}
		cost := (n >> 6) + 1
		if fuel < cost {
			return inst.failTrap(TrapOutOfFuel, funcIdx, pc, fuel, startFuel)
		}
		fuel -= cost
		if val == 0 {
			clear(mem[dst : dst+n])
		} else {
			region := mem[dst : dst+n]
			for i := range region {
				region[i] = val
			}
		}

	case opMemoryInit:
		sp -= 3
		dst := uint64(uint32(stack[sp]))
		src := uint64(uint32(stack[sp+1]))
		n := uint64(uint32(stack[sp+2]))
		seg := m.data[ins.b].data
		if inst.dataDropped[ins.b] {
			seg = nil
		}
		if dst+n > uint64(len(mem)) || src+n > uint64(len(seg)) {
			return inst.failTrap(TrapOutOfBoundsMemory, funcIdx, pc, fuel, startFuel)
		}
		copy(mem[dst:dst+n], seg[src:src+n])

	case opDataDrop:
		inst.dataDropped[ins.b] = true

	case opI32Clz:
		stack[sp-1] = uint64(bits.LeadingZeros32(uint32(stack[sp-1])))
	case opI32Ctz:
		stack[sp-1] = uint64(bits.TrailingZeros32(uint32(stack[sp-1])))
	case opI32Popcnt:
		stack[sp-1] = uint64(bits.OnesCount32(uint32(stack[sp-1])))
	case opI32DivS:
		sp--
		a, b := int32(stack[sp-1]), int32(stack[sp])
		if b == 0 {
			return inst.failTrap(TrapIntegerDivideByZero, funcIdx, pc, fuel, startFuel)
		}
		if a == math.MinInt32 && b == -1 {
			return inst.failTrap(TrapIntegerOverflow, funcIdx, pc, fuel, startFuel)
		}
		stack[sp-1] = uint64(uint32(a / b))
	case opI32DivU:
		sp--
		a, b := uint32(stack[sp-1]), uint32(stack[sp])
		if b == 0 {
			return inst.failTrap(TrapIntegerDivideByZero, funcIdx, pc, fuel, startFuel)
		}
		stack[sp-1] = uint64(a / b)
	case opI32RemS:
		sp--
		a, b := int32(stack[sp-1]), int32(stack[sp])
		if b == 0 {
			return inst.failTrap(TrapIntegerDivideByZero, funcIdx, pc, fuel, startFuel)
		}
		if a == math.MinInt32 && b == -1 {
			stack[sp-1] = 0
		} else {
			stack[sp-1] = uint64(uint32(a % b))
		}
	case opI32RemU:
		sp--
		a, b := uint32(stack[sp-1]), uint32(stack[sp])
		if b == 0 {
			return inst.failTrap(TrapIntegerDivideByZero, funcIdx, pc, fuel, startFuel)
		}
		stack[sp-1] = uint64(a % b)
	case opI32Rotl:
		sp--
		stack[sp-1] = uint64(bits.RotateLeft32(uint32(stack[sp-1]), int(uint32(stack[sp])&31)))
	case opI32Rotr:
		sp--
		stack[sp-1] = uint64(bits.RotateLeft32(uint32(stack[sp-1]), -int(uint32(stack[sp])&31)))
	case opI32Extend8S:
		stack[sp-1] = uint64(uint32(int32(int8(stack[sp-1]))))
	case opI32Extend16S:
		stack[sp-1] = uint64(uint32(int32(int16(stack[sp-1]))))

	case opI64Eqz:
		stack[sp-1] = boolU64(stack[sp-1] == 0)
	case opI64Eq:
		sp--
		stack[sp-1] = boolU64(stack[sp-1] == stack[sp])
	case opI64Ne:
		sp--
		stack[sp-1] = boolU64(stack[sp-1] != stack[sp])
	case opI64LtS:
		sp--
		stack[sp-1] = boolU64(int64(stack[sp-1]) < int64(stack[sp]))
	case opI64LtU:
		sp--
		stack[sp-1] = boolU64(stack[sp-1] < stack[sp])
	case opI64GtS:
		sp--
		stack[sp-1] = boolU64(int64(stack[sp-1]) > int64(stack[sp]))
	case opI64GtU:
		sp--
		stack[sp-1] = boolU64(stack[sp-1] > stack[sp])
	case opI64LeS:
		sp--
		stack[sp-1] = boolU64(int64(stack[sp-1]) <= int64(stack[sp]))
	case opI64LeU:
		sp--
		stack[sp-1] = boolU64(stack[sp-1] <= stack[sp])
	case opI64GeS:
		sp--
		stack[sp-1] = boolU64(int64(stack[sp-1]) >= int64(stack[sp]))
	case opI64GeU:
		sp--
		stack[sp-1] = boolU64(stack[sp-1] >= stack[sp])
	case opI64Clz:
		stack[sp-1] = uint64(bits.LeadingZeros64(stack[sp-1]))
	case opI64Ctz:
		stack[sp-1] = uint64(bits.TrailingZeros64(stack[sp-1]))
	case opI64Popcnt:
		stack[sp-1] = uint64(bits.OnesCount64(stack[sp-1]))
	case opI64DivS:
		sp--
		a, b := int64(stack[sp-1]), int64(stack[sp])
		if b == 0 {
			return inst.failTrap(TrapIntegerDivideByZero, funcIdx, pc, fuel, startFuel)
		}
		if a == math.MinInt64 && b == -1 {
			return inst.failTrap(TrapIntegerOverflow, funcIdx, pc, fuel, startFuel)
		}
		stack[sp-1] = uint64(a / b)
	case opI64DivU:
		sp--
		a, b := stack[sp-1], stack[sp]
		if b == 0 {
			return inst.failTrap(TrapIntegerDivideByZero, funcIdx, pc, fuel, startFuel)
		}
		stack[sp-1] = a / b
	case opI64RemS:
		sp--
		a, b := int64(stack[sp-1]), int64(stack[sp])
		if b == 0 {
			return inst.failTrap(TrapIntegerDivideByZero, funcIdx, pc, fuel, startFuel)
		}
		if a == math.MinInt64 && b == -1 {
			stack[sp-1] = 0
		} else {
			stack[sp-1] = uint64(a % b)
		}
	case opI64RemU:
		sp--
		a, b := stack[sp-1], stack[sp]
		if b == 0 {
			return inst.failTrap(TrapIntegerDivideByZero, funcIdx, pc, fuel, startFuel)
		}
		stack[sp-1] = a % b
	case opI64And:
		sp--
		stack[sp-1] &= stack[sp]
	case opI64Or:
		sp--
		stack[sp-1] |= stack[sp]
	case opI64Xor:
		sp--
		stack[sp-1] ^= stack[sp]
	case opI64Shl:
		sp--
		stack[sp-1] <<= stack[sp] & 63
	case opI64ShrS:
		sp--
		stack[sp-1] = uint64(int64(stack[sp-1]) >> (stack[sp] & 63))
	case opI64ShrU:
		sp--
		stack[sp-1] >>= stack[sp] & 63
	case opI64Rotl:
		sp--
		stack[sp-1] = bits.RotateLeft64(stack[sp-1], int(stack[sp]&63))
	case opI64Rotr:
		sp--
		stack[sp-1] = bits.RotateLeft64(stack[sp-1], -int(stack[sp]&63))
	case opI64Extend8S:
		stack[sp-1] = uint64(int64(int8(stack[sp-1])))
	case opI64Extend16S:
		stack[sp-1] = uint64(int64(int16(stack[sp-1])))
	case opI64Extend32S:
		stack[sp-1] = uint64(int64(int32(stack[sp-1])))

	case opF32Eq:
		sp--
		stack[sp-1] = boolU64(math.Float32frombits(uint32(stack[sp-1])) == math.Float32frombits(uint32(stack[sp])))
	case opF32Ne:
		sp--
		stack[sp-1] = boolU64(math.Float32frombits(uint32(stack[sp-1])) != math.Float32frombits(uint32(stack[sp])))
	case opF32Lt:
		sp--
		stack[sp-1] = boolU64(math.Float32frombits(uint32(stack[sp-1])) < math.Float32frombits(uint32(stack[sp])))
	case opF32Gt:
		sp--
		stack[sp-1] = boolU64(math.Float32frombits(uint32(stack[sp-1])) > math.Float32frombits(uint32(stack[sp])))
	case opF32Le:
		sp--
		stack[sp-1] = boolU64(math.Float32frombits(uint32(stack[sp-1])) <= math.Float32frombits(uint32(stack[sp])))
	case opF32Ge:
		sp--
		stack[sp-1] = boolU64(math.Float32frombits(uint32(stack[sp-1])) >= math.Float32frombits(uint32(stack[sp])))
	case opF32Abs:
		stack[sp-1] = uint64(uint32(stack[sp-1]) &^ (1 << 31))
	case opF32Neg:
		stack[sp-1] = uint64(uint32(stack[sp-1]) ^ (1 << 31))
	case opF32Ceil:
		stack[sp-1] = uint64(math.Float32bits(float32(math.Ceil(float64(math.Float32frombits(uint32(stack[sp-1])))))))
	case opF32Floor:
		stack[sp-1] = uint64(math.Float32bits(float32(math.Floor(float64(math.Float32frombits(uint32(stack[sp-1])))))))
	case opF32Trunc:
		stack[sp-1] = uint64(math.Float32bits(float32(math.Trunc(float64(math.Float32frombits(uint32(stack[sp-1])))))))
	case opF32Nearest:
		stack[sp-1] = uint64(math.Float32bits(float32(math.RoundToEven(float64(math.Float32frombits(uint32(stack[sp-1])))))))
	case opF32Sqrt:
		stack[sp-1] = uint64(math.Float32bits(float32(math.Sqrt(float64(math.Float32frombits(uint32(stack[sp-1])))))))
	case opF32Add:
		sp--
		stack[sp-1] = uint64(math.Float32bits(math.Float32frombits(uint32(stack[sp-1])) + math.Float32frombits(uint32(stack[sp]))))
	case opF32Sub:
		sp--
		stack[sp-1] = uint64(math.Float32bits(math.Float32frombits(uint32(stack[sp-1])) - math.Float32frombits(uint32(stack[sp]))))
	case opF32Mul:
		sp--
		stack[sp-1] = uint64(math.Float32bits(math.Float32frombits(uint32(stack[sp-1])) * math.Float32frombits(uint32(stack[sp]))))
	case opF32Div:
		sp--
		stack[sp-1] = uint64(math.Float32bits(math.Float32frombits(uint32(stack[sp-1])) / math.Float32frombits(uint32(stack[sp]))))
	case opF32Min:
		sp--
		stack[sp-1] = uint64(math.Float32bits(wasmMinF32(math.Float32frombits(uint32(stack[sp-1])), math.Float32frombits(uint32(stack[sp])))))
	case opF32Max:
		sp--
		stack[sp-1] = uint64(math.Float32bits(wasmMaxF32(math.Float32frombits(uint32(stack[sp-1])), math.Float32frombits(uint32(stack[sp])))))
	case opF32Copysign:
		sp--
		stack[sp-1] = uint64((uint32(stack[sp-1]) &^ (1 << 31)) | (uint32(stack[sp]) & (1 << 31)))

	case opF64Eq:
		sp--
		stack[sp-1] = boolU64(math.Float64frombits(stack[sp-1]) == math.Float64frombits(stack[sp]))
	case opF64Ne:
		sp--
		stack[sp-1] = boolU64(math.Float64frombits(stack[sp-1]) != math.Float64frombits(stack[sp]))
	case opF64Lt:
		sp--
		stack[sp-1] = boolU64(math.Float64frombits(stack[sp-1]) < math.Float64frombits(stack[sp]))
	case opF64Gt:
		sp--
		stack[sp-1] = boolU64(math.Float64frombits(stack[sp-1]) > math.Float64frombits(stack[sp]))
	case opF64Le:
		sp--
		stack[sp-1] = boolU64(math.Float64frombits(stack[sp-1]) <= math.Float64frombits(stack[sp]))
	case opF64Ge:
		sp--
		stack[sp-1] = boolU64(math.Float64frombits(stack[sp-1]) >= math.Float64frombits(stack[sp]))
	case opF64Abs:
		stack[sp-1] &^= 1 << 63
	case opF64Neg:
		stack[sp-1] ^= 1 << 63
	case opF64Ceil:
		stack[sp-1] = math.Float64bits(math.Ceil(math.Float64frombits(stack[sp-1])))
	case opF64Floor:
		stack[sp-1] = math.Float64bits(math.Floor(math.Float64frombits(stack[sp-1])))
	case opF64Trunc:
		stack[sp-1] = math.Float64bits(math.Trunc(math.Float64frombits(stack[sp-1])))
	case opF64Nearest:
		stack[sp-1] = math.Float64bits(math.RoundToEven(math.Float64frombits(stack[sp-1])))
	case opF64Sqrt:
		stack[sp-1] = math.Float64bits(math.Sqrt(math.Float64frombits(stack[sp-1])))
	case opF64Min:
		sp--
		stack[sp-1] = math.Float64bits(wasmMinF64(math.Float64frombits(stack[sp-1]), math.Float64frombits(stack[sp])))
	case opF64Max:
		sp--
		stack[sp-1] = math.Float64bits(wasmMaxF64(math.Float64frombits(stack[sp-1]), math.Float64frombits(stack[sp])))
	case opF64Copysign:
		sp--
		stack[sp-1] = (stack[sp-1] &^ (1 << 63)) | (stack[sp] & (1 << 63))

	case opI32WrapI64:
		stack[sp-1] = uint64(uint32(stack[sp-1]))
	case opI32TruncF32S:
		f := float64(math.Float32frombits(uint32(stack[sp-1])))
		if math.IsNaN(f) {
			return inst.failTrap(TrapInvalidConversionToInt, funcIdx, pc, fuel, startFuel)
		}
		t := math.Trunc(f)
		if t < -2147483648.0 || t >= 2147483648.0 {
			return inst.failTrap(TrapIntegerOverflow, funcIdx, pc, fuel, startFuel)
		}
		stack[sp-1] = uint64(uint32(int32(t)))
	case opI32TruncF32U:
		f := float64(math.Float32frombits(uint32(stack[sp-1])))
		if math.IsNaN(f) {
			return inst.failTrap(TrapInvalidConversionToInt, funcIdx, pc, fuel, startFuel)
		}
		t := math.Trunc(f)
		if t < 0 || t >= 4294967296.0 {
			return inst.failTrap(TrapIntegerOverflow, funcIdx, pc, fuel, startFuel)
		}
		stack[sp-1] = uint64(uint32(t))
	case opI32TruncF64S:
		f := math.Float64frombits(stack[sp-1])
		if math.IsNaN(f) {
			return inst.failTrap(TrapInvalidConversionToInt, funcIdx, pc, fuel, startFuel)
		}
		t := math.Trunc(f)
		if t < -2147483648.0 || t >= 2147483648.0 {
			return inst.failTrap(TrapIntegerOverflow, funcIdx, pc, fuel, startFuel)
		}
		stack[sp-1] = uint64(uint32(int32(t)))
	case opI32TruncF64U:
		f := math.Float64frombits(stack[sp-1])
		if math.IsNaN(f) {
			return inst.failTrap(TrapInvalidConversionToInt, funcIdx, pc, fuel, startFuel)
		}
		t := math.Trunc(f)
		if t < 0 || t >= 4294967296.0 {
			return inst.failTrap(TrapIntegerOverflow, funcIdx, pc, fuel, startFuel)
		}
		stack[sp-1] = uint64(uint32(t))
	case opI64ExtendI32S:
		stack[sp-1] = uint64(int64(int32(stack[sp-1])))
	case opI64ExtendI32U:
		stack[sp-1] = uint64(uint32(stack[sp-1]))
	case opI64TruncF32S:
		f := float64(math.Float32frombits(uint32(stack[sp-1])))
		if math.IsNaN(f) {
			return inst.failTrap(TrapInvalidConversionToInt, funcIdx, pc, fuel, startFuel)
		}
		t := math.Trunc(f)
		if t < -9223372036854775808.0 || t >= 9223372036854775808.0 {
			return inst.failTrap(TrapIntegerOverflow, funcIdx, pc, fuel, startFuel)
		}
		stack[sp-1] = uint64(int64(t))
	case opI64TruncF32U:
		f := float64(math.Float32frombits(uint32(stack[sp-1])))
		if math.IsNaN(f) {
			return inst.failTrap(TrapInvalidConversionToInt, funcIdx, pc, fuel, startFuel)
		}
		t := math.Trunc(f)
		if t < 0 || t >= 18446744073709551616.0 {
			return inst.failTrap(TrapIntegerOverflow, funcIdx, pc, fuel, startFuel)
		}
		stack[sp-1] = uint64(t)
	case opI64TruncF64S:
		f := math.Float64frombits(stack[sp-1])
		if math.IsNaN(f) {
			return inst.failTrap(TrapInvalidConversionToInt, funcIdx, pc, fuel, startFuel)
		}
		t := math.Trunc(f)
		if t < -9223372036854775808.0 || t >= 9223372036854775808.0 {
			return inst.failTrap(TrapIntegerOverflow, funcIdx, pc, fuel, startFuel)
		}
		stack[sp-1] = uint64(int64(t))
	case opI64TruncF64U:
		f := math.Float64frombits(stack[sp-1])
		if math.IsNaN(f) {
			return inst.failTrap(TrapInvalidConversionToInt, funcIdx, pc, fuel, startFuel)
		}
		t := math.Trunc(f)
		if t < 0 || t >= 18446744073709551616.0 {
			return inst.failTrap(TrapIntegerOverflow, funcIdx, pc, fuel, startFuel)
		}
		stack[sp-1] = uint64(t)
	case opF32ConvertI32S:
		stack[sp-1] = uint64(math.Float32bits(float32(int32(stack[sp-1]))))
	case opF32ConvertI32U:
		stack[sp-1] = uint64(math.Float32bits(float32(uint32(stack[sp-1]))))
	case opF32ConvertI64S:
		stack[sp-1] = uint64(math.Float32bits(float32(int64(stack[sp-1]))))
	case opF32ConvertI64U:
		stack[sp-1] = uint64(math.Float32bits(float32(stack[sp-1])))
	case opF32DemoteF64:
		stack[sp-1] = uint64(math.Float32bits(float32(math.Float64frombits(stack[sp-1]))))
	case opF64ConvertI32S:
		stack[sp-1] = math.Float64bits(float64(int32(stack[sp-1])))
	case opF64ConvertI32U:
		stack[sp-1] = math.Float64bits(float64(uint32(stack[sp-1])))
	case opF64ConvertI64S:
		stack[sp-1] = math.Float64bits(float64(int64(stack[sp-1])))
	case opF64ConvertI64U:
		stack[sp-1] = math.Float64bits(float64(stack[sp-1]))
	case opF64PromoteF32:
		stack[sp-1] = math.Float64bits(float64(math.Float32frombits(uint32(stack[sp-1]))))

	case opI32TruncSatF32S:
		stack[sp-1] = uint64(uint32(truncSatI32S(float64(math.Float32frombits(uint32(stack[sp-1]))))))
	case opI32TruncSatF32U:
		stack[sp-1] = uint64(truncSatI32U(float64(math.Float32frombits(uint32(stack[sp-1])))))
	case opI32TruncSatF64S:
		stack[sp-1] = uint64(uint32(truncSatI32S(math.Float64frombits(stack[sp-1]))))
	case opI32TruncSatF64U:
		stack[sp-1] = uint64(truncSatI32U(math.Float64frombits(stack[sp-1])))
	case opI64TruncSatF32S:
		stack[sp-1] = uint64(truncSatI64S(float64(math.Float32frombits(uint32(stack[sp-1])))))
	case opI64TruncSatF32U:
		stack[sp-1] = truncSatI64U(float64(math.Float32frombits(uint32(stack[sp-1]))))
	case opI64TruncSatF64S:
		stack[sp-1] = uint64(truncSatI64S(math.Float64frombits(stack[sp-1])))
	case opI64TruncSatF64U:
		stack[sp-1] = truncSatI64U(math.Float64frombits(stack[sp-1]))
	}

	r.funcIdx = funcIdx
	r.pc = pc
	r.base = base
	r.sp = sp
	r.fp = fp
	r.fuel = fuel
	return nil
}
