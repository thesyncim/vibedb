package wasmext

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"time"
)

type callFrame struct {
	funcIdx uint32
	base    int // Frame base index in Instance.stack (locals live at stack[base : base+numLocals]).
	retPC   int // Return PC in caller.
}

// Instance is a single isolated, pre-allocated WebAssembly execution sandbox.
// An Instance is NOT safe for concurrent use by multiple goroutines; use
// InstancePool for concurrent multi-goroutine execution with 0 allocs/op.
type Instance struct {
	mod         *Module
	mem         []byte
	stack       []uint64
	frames      []callFrame
	globals     []uint64
	table       []uint32
	dataDropped []bool
	logBuf      []byte
	startTime   time.Time
	rngState    uint64
	fuelLimit   uint64
	fuelLeft    uint64
	lastFuel    uint64
	exitCode    int32
	poisoned    bool
	closed      bool
	regs        vmRegs

	// Pre-allocated scratch buffers for zero-alloc host calls and typed calls.
	hostArgs    [16]uint64
	hostResults [16]uint64
	callArgs    [8]uint64
	callResults [4]uint64

	// Cached Columnar Batch ABI handles (populated lazily once per instance).
	batchInit  bool
	scratchPtr uint32
	scratchCap uint32
}

// NewInstance allocates a fresh isolated execution instance with pre-allocated
// linear memory, operand/call stacks, globals, and WASI diagnostic buffer.
func (m *Module) NewInstance() (*Instance, error) {
	if m.closed.Load() {
		return nil, ErrModuleClosed
	}
	inst := &Instance{
		mod:       m,
		stack:     make([]uint64, m.cfg.StackSlots),
		frames:    make([]callFrame, m.cfg.MaxCallDepth),
		globals:   make([]uint64, len(m.globalInits)),
		logBuf:    make([]byte, 0, m.cfg.MaxLogBytes),
		fuelLimit: m.cfg.FuelLimit,
		startTime: time.Now(),
	}
	if m.hasMemory {
		initialBytes := int(m.memLimits.Min) * PageSize
		inst.mem = make([]byte, initialBytes)
	}
	if m.hasTable {
		inst.table = make([]uint32, m.tableLimits.Min)
	}
	if len(m.data) > 0 {
		inst.dataDropped = make([]bool, len(m.data))
	}
	if err := inst.initState(); err != nil {
		inst.Close()
		return nil, err
	}
	return inst, nil
}

// initState initializes/resets memory, globals, table, segments, and runs the
// module's start or WASI reactor _initialize function.
func (inst *Instance) initState() error {
	m := inst.mod
	inst.poisoned = false
	inst.exitCode = 0
	inst.logBuf = inst.logBuf[:0]
	inst.batchInit = false
	inst.rngState = m.cfg.DeterministicSeed
	if inst.rngState == 0 {
		inst.rngState = 0x243f6a8885a308d3
	}

	copy(inst.globals, m.globalInits)

	if m.hasTable {
		initTableLen := int(m.tableLimits.Min)
		if len(inst.table) != initTableLen {
			if cap(inst.table) >= initTableLen {
				inst.table = inst.table[:initTableLen]
			} else {
				inst.table = make([]uint32, initTableLen)
			}
		}
		for i := range inst.table {
			inst.table[i] = invalidFuncIdx
		}
		for i, seg := range m.elements {
			if seg.passive {
				continue
			}
			off, err := evalConstExpr(seg.offset, ValI32, m.globalTypes, inst.globals)
			if err != nil {
				return err
			}
			start := uint64(uint32(off))
			end := start + uint64(len(seg.funcIdxs))
			if end > uint64(len(inst.table)) {
				return &TrapError{Code: TrapUndefinedElement, Message: fmt.Sprintf("element segment %d out of table bounds", i)}
			}
			for j, fidx := range seg.funcIdxs {
				inst.table[start+uint64(j)] = fidx
			}
		}
	}

	if m.hasMemory {
		initBytes := int(m.memLimits.Min) * PageSize
		if len(inst.mem) != initBytes {
			if cap(inst.mem) >= initBytes {
				inst.mem = inst.mem[:initBytes]
			} else {
				inst.mem = make([]byte, initBytes)
			}
		}
		clear(inst.mem)
		clear(inst.dataDropped)
		for i, seg := range m.data {
			if seg.passive {
				continue
			}
			off, err := evalConstExpr(seg.offset, ValI32, m.globalTypes, inst.globals)
			if err != nil {
				return err
			}
			start := uint64(uint32(off))
			end := start + uint64(len(seg.data))
			if end > uint64(len(inst.mem)) {
				return &TrapError{Code: TrapOutOfBoundsMemory, Message: fmt.Sprintf("data segment %d out of memory bounds", i)}
			}
			copy(inst.mem[start:end], seg.data)
		}
	}

	if m.hasStart {
		h := FuncHandle{funcIdx: m.startFuncIdx, valid: true}
		if err := inst.callRaw(h, nil, nil); err != nil {
			return err
		}
	}

	if m.hasInitFunc {
		if err := inst.callRaw(m.initFunc, nil, nil); err != nil {
			return err
		}
	}

	return nil
}

// Reset restores the instance to a clean initial state (reusing backing memory
// when possible). Safe to call to recover a poisoned/trapped instance.
func (inst *Instance) Reset() error {
	if inst.closed {
		return ErrInstanceClosed
	}
	if inst.mod.closed.Load() {
		return ErrModuleClosed
	}
	return inst.initState()
}

// Close immediately releases all linear memory and execution stacks owned by
// this instance.
func (inst *Instance) Close() {
	if inst.closed {
		return
	}
	inst.closed = true
	inst.mem = nil
	inst.stack = nil
	inst.frames = nil
	inst.globals = nil
	inst.table = nil
	inst.dataDropped = nil
	inst.logBuf = nil
}

// SetFuelLimit overrides the per-call fuel budget on this instance.
func (inst *Instance) SetFuelLimit(limit uint64) {
	if limit == 0 {
		limit = inst.mod.cfg.FuelLimit
	}
	inst.fuelLimit = limit
}

// FuelLimit returns the active per-call fuel budget.
func (inst *Instance) FuelLimit() uint64 { return inst.fuelLimit }

// LastFuelUsed returns the fuel units consumed by the most recent invocation.
func (inst *Instance) LastFuelUsed() uint64 { return inst.lastFuel }

// Poisoned reports whether the instance trapped and must be Reset before reuse.
func (inst *Instance) Poisoned() bool { return inst.poisoned }

// Memory returns a live view of the instance's linear memory.
func (inst *Instance) Memory() []byte { return inst.mem }

// MemoryPages returns the current linear memory size in 64 KiB pages.
func (inst *Instance) MemoryPages() uint32 { return uint32(len(inst.mem) / PageSize) }

// Logs returns bytes written to WASI stdout/stderr since the last Reset or ClearLogs.
func (inst *Instance) Logs() []byte { return inst.logBuf }

// ClearLogs resets the diagnostic log buffer length to zero without reallocating.
func (inst *Instance) ClearLogs() { inst.logBuf = inst.logBuf[:0] }

// ResolveFunc resolves an exported function handle on the underlying module.
func (inst *Instance) ResolveFunc(name string) (FuncHandle, error) {
	if inst.closed {
		return FuncHandle{}, ErrInstanceClosed
	}
	return inst.mod.ResolveFunc(name)
}

// Call invokes a resolved function using caller-owned args/results slices (0 allocs/op).
func (inst *Instance) Call(fn FuncHandle, args []uint64, results []uint64) error {
	if inst.closed {
		return ErrInstanceClosed
	}
	if inst.mod.closed.Load() {
		return ErrModuleClosed
	}
	if inst.poisoned {
		return ErrInstancePoisoned
	}
	if !fn.valid || int(fn.funcIdx) >= len(inst.mod.funcs) {
		return ErrExportNotFound
	}
	if len(args) != int(fn.numParams) || len(results) != int(fn.numResult) {
		return ErrSignatureMismatch
	}
	return inst.callRaw(fn, args, results)
}

// CallByName resolves an exported function by name and invokes it (0 allocs/op).
func (inst *Instance) CallByName(name string, args []uint64, results []uint64) error {
	if inst.closed {
		return ErrInstanceClosed
	}
	if inst.mod.closed.Load() {
		return ErrModuleClosed
	}
	fn, ok := inst.mod.funcExports[name]
	if !ok {
		return ErrExportNotFound
	}
	return inst.Call(fn, args, results)
}

// Call0 invokes a () -> () function with 0 allocs/op.
func (inst *Instance) Call0(fn FuncHandle) error {
	return inst.Call(fn, nil, nil)
}

// CallRetI32 invokes a () -> i32 function with 0 allocs/op.
func (inst *Instance) CallRetI32(fn FuncHandle) (int32, error) {
	err := inst.Call(fn, nil, inst.callResults[:1])
	return int32(inst.callResults[0]), err
}

// CallI32 invokes an (i32) -> i32 function with 0 allocs/op.
func (inst *Instance) CallI32(fn FuncHandle, a0 int32) (int32, error) {
	inst.callArgs[0] = uint64(uint32(a0))
	err := inst.Call(fn, inst.callArgs[:1], inst.callResults[:1])
	return int32(inst.callResults[0]), err
}

// CallI32Void invokes an (i32) -> () function with 0 allocs/op.
func (inst *Instance) CallI32Void(fn FuncHandle, a0 int32) error {
	inst.callArgs[0] = uint64(uint32(a0))
	return inst.Call(fn, inst.callArgs[:1], nil)
}

// CallI64 invokes an (i64) -> i64 function with 0 allocs/op.
func (inst *Instance) CallI64(fn FuncHandle, a0 int64) (int64, error) {
	inst.callArgs[0] = uint64(a0)
	err := inst.Call(fn, inst.callArgs[:1], inst.callResults[:1])
	return int64(inst.callResults[0]), err
}

// CallF64 invokes an (f64) -> f64 function with 0 allocs/op.
func (inst *Instance) CallF64(fn FuncHandle, a0 float64) (float64, error) {
	inst.callArgs[0] = math.Float64bits(a0)
	err := inst.Call(fn, inst.callArgs[:1], inst.callResults[:1])
	return math.Float64frombits(inst.callResults[0]), err
}

// CallI32_3 invokes an (i32, i32, i32) -> i32 function with 0 allocs/op.
func (inst *Instance) CallI32_3(fn FuncHandle, a0, a1, a2 int32) (int32, error) {
	inst.callArgs[0] = uint64(uint32(a0))
	inst.callArgs[1] = uint64(uint32(a1))
	inst.callArgs[2] = uint64(uint32(a2))
	err := inst.Call(fn, inst.callArgs[:3], inst.callResults[:1])
	return int32(inst.callResults[0]), err
}

// CallI32_4 invokes an (i32, i32, i32, i32) -> i32 function with 0 allocs/op.
func (inst *Instance) CallI32_4(fn FuncHandle, a0, a1, a2, a3 int32) (int32, error) {
	inst.callArgs[0] = uint64(uint32(a0))
	inst.callArgs[1] = uint64(uint32(a1))
	inst.callArgs[2] = uint64(uint32(a2))
	inst.callArgs[3] = uint64(uint32(a3))
	err := inst.Call(fn, inst.callArgs[:4], inst.callResults[:1])
	return int32(inst.callResults[0]), err
}

// CallI32_6 invokes an (i32, i32, i32, i32, i32, i32) -> i32 function with 0 allocs/op.
func (inst *Instance) CallI32_6(fn FuncHandle, a0, a1, a2, a3, a4, a5 int32) (int32, error) {
	inst.callArgs[0] = uint64(uint32(a0))
	inst.callArgs[1] = uint64(uint32(a1))
	inst.callArgs[2] = uint64(uint32(a2))
	inst.callArgs[3] = uint64(uint32(a3))
	inst.callArgs[4] = uint64(uint32(a4))
	inst.callArgs[5] = uint64(uint32(a5))
	err := inst.Call(fn, inst.callArgs[:6], inst.callResults[:1])
	return int32(inst.callResults[0]), err
}

// CallStart runs a WASI command `_start` export, treating proc_exit(0) as nil.
func (inst *Instance) CallStart() error {
	fn, err := inst.ResolveFunc("_start")
	if err != nil {
		return err
	}
	err = inst.Call0(fn)
	if err != nil {
		var trap *TrapError
		if errors.As(err, &trap) && trap.Code == TrapProcExit && trap.ExitCode == 0 {
			inst.poisoned = false
			return nil
		}
	}
	return err
}

// callRaw is the compact, L1-jump-table hot execution loop.
// Infrequent opcodes (>= opHotSentinel) dispatch out-of-line to execColdOp.
func (inst *Instance) callRaw(entry FuncHandle, args []uint64, results []uint64) error {
	m := inst.mod
	funcs := m.funcs
	stack := inst.stack
	frames := inst.frames
	mem := inst.mem

	fuel := inst.fuelLimit
	startFuel := fuel

	fn := &funcs[entry.funcIdx]
	if fn.isHost {
		if fuel == 0 {
			inst.poisoned = true
			return &TrapError{Code: TrapOutOfFuel, FuncIdx: entry.funcIdx}
		}
		fuel--
		err := m.hostFuncs[fn.hostIdx](inst, args, results)
		inst.fuelLeft = fuel
		inst.lastFuel = startFuel - fuel
		if err != nil {
			inst.poisoned = true
		}
		return err
	}

	if fuel < fn.entryFuel {
		inst.poisoned = true
		inst.fuelLeft = 0
		inst.lastFuel = startFuel
		return &TrapError{Code: TrapOutOfFuel, FuncIdx: entry.funcIdx}
	}
	fuel -= fn.entryFuel

	numLocals := int(fn.numLocals)
	if numLocals+int(fn.maxStack) > len(stack) {
		inst.poisoned = true
		return &TrapError{Code: TrapCallStackOverflow, FuncIdx: entry.funcIdx, Message: "operand stack capacity exceeded"}
	}

	copy(stack[:len(args)], args)
	for i := len(args); i < numLocals; i++ {
		stack[i] = 0
	}

	funcIdx := entry.funcIdx
	code := fn.code
	pc := 0
	base := 0
	sp := numLocals
	fp := 0
	locals := stack[0:numLocals]

	for {
		ins := code[pc]
		pc++

		switch ins.op {
		// =====================================================================
		// CONTIGUOUS HOT JUMP TABLE (0 .. opHotSentinel-1)
		// =====================================================================
		case opNop:
			// No-op.

		case opLoopI32AddTeeNeBr:
			v := uint32(locals[ins.a]) + uint32(ins.imm)
			locals[ins.a] = uint64(v)
			if v != uint32(locals[(ins.imm>>32)&0xFFFF]) {
				if cost := ins.imm >> 48; cost != 0 {
					if fuel < cost {
						return inst.failTrap(TrapOutOfFuel, funcIdx, pc, fuel, startFuel)
					}
					fuel -= cost
				}
				pc = int(ins.b)
			}

		case opLoopI32AddTeeLtSBr:
			v := uint32(locals[ins.a]) + uint32(ins.imm)
			locals[ins.a] = uint64(v)
			if int32(v) < int32(locals[(ins.imm>>32)&0xFFFF]) {
				if cost := ins.imm >> 48; cost != 0 {
					if fuel < cost {
						return inst.failTrap(TrapOutOfFuel, funcIdx, pc, fuel, startFuel)
					}
					fuel -= cost
				}
				pc = int(ins.b)
			}

		case opLoopI32AddTeeLtUBr:
			v := uint32(locals[ins.a]) + uint32(ins.imm)
			locals[ins.a] = uint64(v)
			if v < uint32(locals[(ins.imm>>32)&0xFFFF]) {
				if cost := ins.imm >> 48; cost != 0 {
					if fuel < cost {
						return inst.failTrap(TrapOutOfFuel, funcIdx, pc, fuel, startFuel)
					}
					fuel -= cost
				}
				pc = int(ins.b)
			}

		case opLoopI32AddSetLtSBr:
			v := uint32(locals[ins.a]) + uint32(ins.imm)
			locals[ins.a] = uint64(v)
			if int32(v) < int32(locals[(ins.imm>>32)&0xFFFF]) {
				if cost := ins.imm >> 48; cost != 0 {
					if fuel < cost {
						return inst.failTrap(TrapOutOfFuel, funcIdx, pc, fuel, startFuel)
					}
					fuel -= cost
				}
				pc = int(ins.b)
			}

		case opLoopI32AddSetNeBr:
			v := uint32(locals[ins.a]) + uint32(ins.imm)
			locals[ins.a] = uint64(v)
			if v != uint32(locals[(ins.imm>>32)&0xFFFF]) {
				if cost := ins.imm >> 48; cost != 0 {
					if fuel < cost {
						return inst.failTrap(TrapOutOfFuel, funcIdx, pc, fuel, startFuel)
					}
					fuel -= cost
				}
				pc = int(ins.b)
			}

		case opLoopI32AddTeeBrIf:
			v := uint32(locals[ins.a]) + uint32(ins.imm)
			locals[ins.a] = uint64(v)
			if v != 0 {
				if cost := ins.imm >> 32; cost != 0 {
					if fuel < cost {
						return inst.failTrap(TrapOutOfFuel, funcIdx, pc, fuel, startFuel)
					}
					fuel -= cost
				}
				pc = int(ins.b)
			}

		case opLocalLoad64:
			ea := uint64(uint32(locals[ins.a])) + uint64(ins.b)
			if ea+8 > uint64(len(mem)) {
				return inst.failTrap(TrapOutOfBoundsMemory, funcIdx, pc, fuel, startFuel)
			}
			stack[sp] = binary.LittleEndian.Uint64(mem[ea : ea+8])
			sp++

		case opLocalLoad32:
			ea := uint64(uint32(locals[ins.a])) + uint64(ins.b)
			if ea+4 > uint64(len(mem)) {
				return inst.failTrap(TrapOutOfBoundsMemory, funcIdx, pc, fuel, startFuel)
			}
			stack[sp] = uint64(binary.LittleEndian.Uint32(mem[ea : ea+4]))
			sp++

		case opLocalLoad8U:
			ea := uint64(uint32(locals[ins.a])) + uint64(ins.b)
			if ea >= uint64(len(mem)) {
				return inst.failTrap(TrapOutOfBoundsMemory, funcIdx, pc, fuel, startFuel)
			}
			stack[sp] = uint64(mem[ea])
			sp++

		case opLocalStore64:
			ea := uint64(uint32(locals[ins.a])) + uint64(ins.b)
			if ea+8 > uint64(len(mem)) {
				return inst.failTrap(TrapOutOfBoundsMemory, funcIdx, pc, fuel, startFuel)
			}
			binary.LittleEndian.PutUint64(mem[ea:ea+8], locals[ins.imm])

		case opLocalStore32:
			ea := uint64(uint32(locals[ins.a])) + uint64(ins.b)
			if ea+4 > uint64(len(mem)) {
				return inst.failTrap(TrapOutOfBoundsMemory, funcIdx, pc, fuel, startFuel)
			}
			binary.LittleEndian.PutUint32(mem[ea:ea+4], uint32(locals[ins.imm]))

		case opLocalStore8:
			ea := uint64(uint32(locals[ins.a])) + uint64(ins.b)
			if ea >= uint64(len(mem)) {
				return inst.failTrap(TrapOutOfBoundsMemory, funcIdx, pc, fuel, startFuel)
			}
			mem[ea] = byte(locals[ins.imm])

		case opLocalAddrLoad64:
			addr := uint32(locals[ins.a]) + uint32(locals[ins.imm])
			ea := uint64(addr) + uint64(ins.b)
			if ea+8 > uint64(len(mem)) {
				return inst.failTrap(TrapOutOfBoundsMemory, funcIdx, pc, fuel, startFuel)
			}
			stack[sp] = binary.LittleEndian.Uint64(mem[ea : ea+8])
			sp++

		case opLocalAddrLoad8U:
			addr := uint32(locals[ins.a]) + uint32(locals[ins.imm])
			ea := uint64(addr) + uint64(ins.b)
			if ea >= uint64(len(mem)) {
				return inst.failTrap(TrapOutOfBoundsMemory, funcIdx, pc, fuel, startFuel)
			}
			stack[sp] = uint64(mem[ea])
			sp++

		case opLocalAddrStore8:
			addr := uint32(locals[ins.a]) + uint32(locals[ins.imm&0xFFFF])
			ea := uint64(addr) + uint64(ins.b)
			if ea >= uint64(len(mem)) {
				return inst.failTrap(TrapOutOfBoundsMemory, funcIdx, pc, fuel, startFuel)
			}
			mem[ea] = byte(locals[ins.imm>>16])

		case opLocalAddConstSetI32:
			locals[ins.b] = uint64(uint32(locals[ins.a]) + uint32(ins.imm))

		case opLocalAddConstTeeI32:
			v := uint64(uint32(locals[ins.a]) + uint32(ins.imm))
			locals[ins.b] = v
			stack[sp] = v
			sp++

		case opLocalAddConstSetI64:
			locals[ins.b] = locals[ins.a] + ins.imm

		case opLocalCopy:
			locals[ins.b] = locals[ins.a]

		case opLocalSetConst:
			locals[ins.a] = ins.imm

		case opLocalGetI64ConstAdd:
			stack[sp] = locals[ins.a] + ins.imm
			sp++

		case opLocalGetI64ConstMul:
			stack[sp] = locals[ins.a] * ins.imm
			sp++

		case opLocalGetI32ConstAdd:
			stack[sp] = uint64(uint32(locals[ins.a]) + uint32(ins.imm))
			sp++

		case opLocalGetI32ConstShl:
			stack[sp] = uint64(uint32(locals[ins.a]) << (ins.imm & 31))
			sp++

		case opLocalAddI32:
			stack[sp] = uint64(uint32(locals[ins.a]) + uint32(locals[ins.b]))
			sp++

		case opLocalAddI64:
			stack[sp] = locals[ins.a] + locals[ins.b]
			sp++

		case opLocalMulI64:
			stack[sp] = locals[ins.a] * locals[ins.b]
			sp++

		case opLocalAddF64:
			stack[sp] = math.Float64bits(math.Float64frombits(locals[ins.a]) + math.Float64frombits(locals[ins.b]))
			sp++

		case opLocalMulF64:
			stack[sp] = math.Float64bits(math.Float64frombits(locals[ins.a]) * math.Float64frombits(locals[ins.b]))
			sp++

		case opI64AddConst:
			stack[sp-1] += ins.imm

		case opI64MulConst:
			stack[sp-1] *= ins.imm

		case opI64XorConst:
			stack[sp-1] ^= ins.imm

		case opI64ShlConst:
			stack[sp-1] <<= ins.imm

		case opI64ShrUConst:
			stack[sp-1] >>= ins.imm

		case opI32AddConst:
			stack[sp-1] = uint64(uint32(stack[sp-1]) + uint32(ins.imm))

		case opI32SubConst:
			stack[sp-1] = uint64(uint32(stack[sp-1]) - uint32(ins.imm))

		case opI32MulConst:
			stack[sp-1] = uint64(uint32(stack[sp-1]) * uint32(ins.imm))

		case opI32AndConst:
			stack[sp-1] = uint64(uint32(stack[sp-1]) & uint32(ins.imm))

		case opI32ShlConst:
			stack[sp-1] = uint64(uint32(stack[sp-1]) << ins.imm)

		case opF64AddConst:
			stack[sp-1] = math.Float64bits(math.Float64frombits(stack[sp-1]) + math.Float64frombits(ins.imm))

		case opF64MulConst:
			stack[sp-1] = math.Float64bits(math.Float64frombits(stack[sp-1]) * math.Float64frombits(ins.imm))

		case opLocalI32ConstGeUBrIf:
			if uint32(locals[ins.a]) >= uint32(ins.imm) {
				if cost := ins.imm >> 32; cost != 0 {
					if fuel < cost {
						return inst.failTrap(TrapOutOfFuel, funcIdx, pc, fuel, startFuel)
					}
					fuel -= cost
				}
				pc = int(ins.b)
			}

		case opLocalI32ConstGtUBrIf:
			if uint32(locals[ins.a]) > uint32(ins.imm) {
				if cost := ins.imm >> 32; cost != 0 {
					if fuel < cost {
						return inst.failTrap(TrapOutOfFuel, funcIdx, pc, fuel, startFuel)
					}
					fuel -= cost
				}
				pc = int(ins.b)
			}

		case opLocalI32LtSBrIf:
			if int32(locals[ins.a]) < int32(locals[ins.imm&0xFFFF]) {
				if cost := ins.imm >> 32; cost != 0 {
					if fuel < cost {
						return inst.failTrap(TrapOutOfFuel, funcIdx, pc, fuel, startFuel)
					}
					fuel -= cost
				}
				pc = int(ins.b)
			}

		case opLocalI32NeBrIf:
			if uint32(locals[ins.a]) != uint32(locals[ins.imm&0xFFFF]) {
				if cost := ins.imm >> 32; cost != 0 {
					if fuel < cost {
						return inst.failTrap(TrapOutOfFuel, funcIdx, pc, fuel, startFuel)
					}
					fuel -= cost
				}
				pc = int(ins.b)
			}

		case opLocalI32GeUBrIf:
			if uint32(locals[ins.a]) >= uint32(locals[ins.imm&0xFFFF]) {
				if cost := ins.imm >> 32; cost != 0 {
					if fuel < cost {
						return inst.failTrap(TrapOutOfFuel, funcIdx, pc, fuel, startFuel)
					}
					fuel -= cost
				}
				pc = int(ins.b)
			}

		case opLocalAddConstTeeGeUBrIf:
			v := uint32(locals[ins.a]) + uint32(ins.imm&0xFFFF)
			locals[(ins.imm>>16)&0xFFFF] = uint64(v)
			if v >= uint32(locals[(ins.imm>>32)&0xFFFF]) {
				if cost := ins.imm >> 48; cost != 0 {
					if fuel < cost {
						return inst.failTrap(TrapOutOfFuel, funcIdx, pc, fuel, startFuel)
					}
					fuel -= cost
				}
				pc = int(ins.b)
			}

		case opLocalRangeCheckBrIfNot:
			if uint32(locals[ins.a])-uint32(ins.imm) > uint32(ins.imm>>32) {
				pc = int(ins.b)
			}

		case opI32LtSBrIf:
			sp -= 2
			if int32(stack[sp]) < int32(stack[sp+1]) {
				if ins.imm != 0 {
					if fuel < ins.imm {
						return inst.failTrap(TrapOutOfFuel, funcIdx, pc, fuel, startFuel)
					}
					fuel -= ins.imm
				}
				pc = int(ins.b)
			}

		case opI32LtUBrIf:
			sp -= 2
			if uint32(stack[sp]) < uint32(stack[sp+1]) {
				if ins.imm != 0 {
					if fuel < ins.imm {
						return inst.failTrap(TrapOutOfFuel, funcIdx, pc, fuel, startFuel)
					}
					fuel -= ins.imm
				}
				pc = int(ins.b)
			}

		case opI32NeBrIf:
			sp -= 2
			if uint32(stack[sp]) != uint32(stack[sp+1]) {
				if ins.imm != 0 {
					if fuel < ins.imm {
						return inst.failTrap(TrapOutOfFuel, funcIdx, pc, fuel, startFuel)
					}
					fuel -= ins.imm
				}
				pc = int(ins.b)
			}

		case opI32EqBrIf:
			sp -= 2
			if uint32(stack[sp]) == uint32(stack[sp+1]) {
				if ins.imm != 0 {
					if fuel < ins.imm {
						return inst.failTrap(TrapOutOfFuel, funcIdx, pc, fuel, startFuel)
					}
					fuel -= ins.imm
				}
				pc = int(ins.b)
			}

		case opI32GeSBrIf:
			sp -= 2
			if int32(stack[sp]) >= int32(stack[sp+1]) {
				if ins.imm != 0 {
					if fuel < ins.imm {
						return inst.failTrap(TrapOutOfFuel, funcIdx, pc, fuel, startFuel)
					}
					fuel -= ins.imm
				}
				pc = int(ins.b)
			}

		case opI32GeUBrIf:
			sp -= 2
			if uint32(stack[sp]) >= uint32(stack[sp+1]) {
				if ins.imm != 0 {
					if fuel < ins.imm {
						return inst.failTrap(TrapOutOfFuel, funcIdx, pc, fuel, startFuel)
					}
					fuel -= ins.imm
				}
				pc = int(ins.b)
			}

		case opI32GtSBrIf:
			sp -= 2
			if int32(stack[sp]) > int32(stack[sp+1]) {
				if ins.imm != 0 {
					if fuel < ins.imm {
						return inst.failTrap(TrapOutOfFuel, funcIdx, pc, fuel, startFuel)
					}
					fuel -= ins.imm
				}
				pc = int(ins.b)
			}

		case opI32LeSBrIf:
			sp -= 2
			if int32(stack[sp]) <= int32(stack[sp+1]) {
				if ins.imm != 0 {
					if fuel < ins.imm {
						return inst.failTrap(TrapOutOfFuel, funcIdx, pc, fuel, startFuel)
					}
					fuel -= ins.imm
				}
				pc = int(ins.b)
			}

		case opI32EqzBrIf:
			sp--
			if uint32(stack[sp]) == 0 {
				if ins.imm != 0 {
					if fuel < ins.imm {
						return inst.failTrap(TrapOutOfFuel, funcIdx, pc, fuel, startFuel)
					}
					fuel -= ins.imm
				}
				pc = int(ins.b)
			}

		case opI32LtSBrIfNot:
			sp -= 2
			if int32(stack[sp]) >= int32(stack[sp+1]) {
				pc = int(ins.b)
			}

		case opI32GeSBrIfNot:
			sp -= 2
			if int32(stack[sp]) < int32(stack[sp+1]) {
				pc = int(ins.b)
			}

		case opI32NeBrIfNot:
			sp -= 2
			if uint32(stack[sp]) == uint32(stack[sp+1]) {
				pc = int(ins.b)
			}

		case opI32EqBrIfNot:
			sp -= 2
			if uint32(stack[sp]) != uint32(stack[sp+1]) {
				pc = int(ins.b)
			}

		case opLocalGet:
			stack[sp] = locals[ins.a]
			sp++

		case opLocalSet:
			sp--
			locals[ins.a] = stack[sp]

		case opLocalTee:
			locals[ins.a] = stack[sp-1]

		case opConst:
			stack[sp] = ins.imm
			sp++

		case opDrop:
			sp--

		case opSelect:
			sp -= 3
			if uint32(stack[sp+2]) == 0 {
				stack[sp] = stack[sp+1]
			}
			sp++

		case opBr:
			pc = int(ins.b)

		case opBrBack:
			if fuel < ins.imm {
				return inst.failTrap(TrapOutOfFuel, funcIdx, pc, fuel, startFuel)
			}
			fuel -= ins.imm
			pc = int(ins.b)

		case opBrIf:
			sp--
			if uint32(stack[sp]) != 0 {
				pc = int(ins.b)
			}

		case opBrIfBack:
			sp--
			if uint32(stack[sp]) != 0 {
				if fuel < ins.imm {
					return inst.failTrap(TrapOutOfFuel, funcIdx, pc, fuel, startFuel)
				}
				fuel -= ins.imm
				pc = int(ins.b)
			}

		case opBrIfNot:
			sp--
			if uint32(stack[sp]) == 0 {
				pc = int(ins.b)
			}

		case opReturn:
			nRes := int(ins.a)
			if fp == 0 {
				if nRes == 1 {
					results[0] = stack[sp-1]
				} else if nRes > 1 {
					copy(results, stack[sp-nRes:sp])
				}
				inst.mem = mem
				inst.fuelLeft = fuel
				inst.lastFuel = startFuel - fuel
				return nil
			}
			if nRes == 1 {
				stack[base] = stack[sp-1]
			} else if nRes > 1 {
				copy(stack[base:base+nRes], stack[sp-nRes:sp])
			}
			sp = base + nRes
			fp--
			caller := frames[fp]
			funcIdx = caller.funcIdx
			fn = &funcs[funcIdx]
			code = fn.code
			pc = caller.retPC
			base = caller.base
			locals = stack[base : base+int(fn.numLocals)]

		case opCall:
			calleeIdx := ins.b
			callee := &funcs[calleeIdx]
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
			fn = callee
			code = callee.code
			pc = 0
			base = newBase
			sp = newBase + cLocals
			locals = stack[base : base+cLocals]

		case opLoad32:
			ea := uint64(uint32(stack[sp-1])) + uint64(ins.b)
			if ea+4 > uint64(len(mem)) {
				return inst.failTrap(TrapOutOfBoundsMemory, funcIdx, pc, fuel, startFuel)
			}
			stack[sp-1] = uint64(binary.LittleEndian.Uint32(mem[ea : ea+4]))

		case opLoad64:
			ea := uint64(uint32(stack[sp-1])) + uint64(ins.b)
			if ea+8 > uint64(len(mem)) {
				return inst.failTrap(TrapOutOfBoundsMemory, funcIdx, pc, fuel, startFuel)
			}
			stack[sp-1] = binary.LittleEndian.Uint64(mem[ea : ea+8])

		case opI32Load8U:
			ea := uint64(uint32(stack[sp-1])) + uint64(ins.b)
			if ea >= uint64(len(mem)) {
				return inst.failTrap(TrapOutOfBoundsMemory, funcIdx, pc, fuel, startFuel)
			}
			stack[sp-1] = uint64(mem[ea])

		case opStore32:
			sp -= 2
			ea := uint64(uint32(stack[sp])) + uint64(ins.b)
			if ea+4 > uint64(len(mem)) {
				return inst.failTrap(TrapOutOfBoundsMemory, funcIdx, pc, fuel, startFuel)
			}
			binary.LittleEndian.PutUint32(mem[ea:ea+4], uint32(stack[sp+1]))

		case opStore64:
			sp -= 2
			ea := uint64(uint32(stack[sp])) + uint64(ins.b)
			if ea+8 > uint64(len(mem)) {
				return inst.failTrap(TrapOutOfBoundsMemory, funcIdx, pc, fuel, startFuel)
			}
			binary.LittleEndian.PutUint64(mem[ea:ea+8], stack[sp+1])

		case opStore8:
			sp -= 2
			ea := uint64(uint32(stack[sp])) + uint64(ins.b)
			if ea >= uint64(len(mem)) {
				return inst.failTrap(TrapOutOfBoundsMemory, funcIdx, pc, fuel, startFuel)
			}
			mem[ea] = byte(stack[sp+1])

		case opI32Eqz:
			stack[sp-1] = boolU64(uint32(stack[sp-1]) == 0)
		case opI32Eq:
			sp--
			stack[sp-1] = boolU64(uint32(stack[sp-1]) == uint32(stack[sp]))
		case opI32Ne:
			sp--
			stack[sp-1] = boolU64(uint32(stack[sp-1]) != uint32(stack[sp]))
		case opI32LtS:
			sp--
			stack[sp-1] = boolU64(int32(stack[sp-1]) < int32(stack[sp]))
		case opI32LtU:
			sp--
			stack[sp-1] = boolU64(uint32(stack[sp-1]) < uint32(stack[sp]))
		case opI32GtS:
			sp--
			stack[sp-1] = boolU64(int32(stack[sp-1]) > int32(stack[sp]))
		case opI32GtU:
			sp--
			stack[sp-1] = boolU64(uint32(stack[sp-1]) > uint32(stack[sp]))
		case opI32LeS:
			sp--
			stack[sp-1] = boolU64(int32(stack[sp-1]) <= int32(stack[sp]))
		case opI32LeU:
			sp--
			stack[sp-1] = boolU64(uint32(stack[sp-1]) <= uint32(stack[sp]))
		case opI32GeS:
			sp--
			stack[sp-1] = boolU64(int32(stack[sp-1]) >= int32(stack[sp]))
		case opI32GeU:
			sp--
			stack[sp-1] = boolU64(uint32(stack[sp-1]) >= uint32(stack[sp]))
		case opI32Add:
			sp--
			stack[sp-1] = uint64(uint32(stack[sp-1]) + uint32(stack[sp]))
		case opI32Sub:
			sp--
			stack[sp-1] = uint64(uint32(stack[sp-1]) - uint32(stack[sp]))
		case opI32Mul:
			sp--
			stack[sp-1] = uint64(uint32(stack[sp-1]) * uint32(stack[sp]))
		case opI32And:
			sp--
			stack[sp-1] = uint64(uint32(stack[sp-1]) & uint32(stack[sp]))
		case opI32Or:
			sp--
			stack[sp-1] = uint64(uint32(stack[sp-1]) | uint32(stack[sp]))
		case opI32Xor:
			sp--
			stack[sp-1] = uint64(uint32(stack[sp-1]) ^ uint32(stack[sp]))
		case opI32Shl:
			sp--
			stack[sp-1] = uint64(uint32(stack[sp-1]) << (uint32(stack[sp]) & 31))
		case opI32ShrS:
			sp--
			stack[sp-1] = uint64(uint32(int32(stack[sp-1]) >> (uint32(stack[sp]) & 31)))
		case opI32ShrU:
			sp--
			stack[sp-1] = uint64(uint32(stack[sp-1]) >> (uint32(stack[sp]) & 31))
		case opI64Add:
			sp--
			stack[sp-1] += stack[sp]
		case opI64Sub:
			sp--
			stack[sp-1] -= stack[sp]
		case opI64Mul:
			sp--
			stack[sp-1] *= stack[sp]
		case opF64Add:
			sp--
			stack[sp-1] = math.Float64bits(math.Float64frombits(stack[sp-1]) + math.Float64frombits(stack[sp]))
		case opF64Sub:
			sp--
			stack[sp-1] = math.Float64bits(math.Float64frombits(stack[sp-1]) - math.Float64frombits(stack[sp]))
		case opF64Mul:
			sp--
			stack[sp-1] = math.Float64bits(math.Float64frombits(stack[sp-1]) * math.Float64frombits(stack[sp]))
		case opF64Div:
			sp--
			stack[sp-1] = math.Float64bits(math.Float64frombits(stack[sp-1]) / math.Float64frombits(stack[sp]))

		default:
			inst.regs = vmRegs{
				funcIdx: funcIdx,
				pc:      pc,
				base:    base,
				sp:      sp,
				fp:      fp,
				fuel:    fuel,
			}
			inst.mem = mem
			if err := inst.execColdOp(ins, startFuel); err != nil {
				return err
			}
			mem = inst.mem
			if inst.regs.base != base || inst.regs.funcIdx != funcIdx {
				funcIdx = inst.regs.funcIdx
				fn = &funcs[funcIdx]
				code = fn.code
				base = inst.regs.base
				locals = stack[base : base+int(fn.numLocals)]
			}
			pc = inst.regs.pc
			sp = inst.regs.sp
			fp = inst.regs.fp
			fuel = inst.regs.fuel
		}
	}
}

func (inst *Instance) failTrap(code TrapCode, funcIdx uint32, pc int, fuel, startFuel uint64) error {
	inst.poisoned = true
	inst.fuelLeft = fuel
	inst.lastFuel = startFuel - fuel
	return &TrapError{Code: code, FuncIdx: funcIdx, PC: uint32(pc)}
}

func boolU64(b bool) uint64 {
	if b {
		return 1
	}
	return 0
}

func wasmMinF32(a, b float32) float32 {
	if a != a || b != b {
		return float32(math.NaN())
	}
	if a == 0 && b == 0 {
		if math.Signbit(float64(a)) || math.Signbit(float64(b)) {
			return float32(math.Copysign(0, -1))
		}
		return 0
	}
	if a < b {
		return a
	}
	return b
}

func wasmMaxF32(a, b float32) float32 {
	if a != a || b != b {
		return float32(math.NaN())
	}
	if a == 0 && b == 0 {
		if !math.Signbit(float64(a)) || !math.Signbit(float64(b)) {
			return 0
		}
		return float32(math.Copysign(0, -1))
	}
	if a > b {
		return a
	}
	return b
}

func wasmMinF64(a, b float64) float64 {
	if math.IsNaN(a) || math.IsNaN(b) {
		return math.NaN()
	}
	if a == 0 && b == 0 {
		if math.Signbit(a) || math.Signbit(b) {
			return math.Copysign(0, -1)
		}
		return 0
	}
	if a < b {
		return a
	}
	return b
}

func wasmMaxF64(a, b float64) float64 {
	if math.IsNaN(a) || math.IsNaN(b) {
		return math.NaN()
	}
	if a == 0 && b == 0 {
		if !math.Signbit(a) || !math.Signbit(b) {
			return 0
		}
		return math.Copysign(0, -1)
	}
	if a > b {
		return a
	}
	return b
}

func truncSatI32S(f float64) int32 {
	if math.IsNaN(f) {
		return 0
	}
	if f <= -2147483648.0 {
		return math.MinInt32
	}
	if f >= 2147483647.0 {
		return math.MaxInt32
	}
	return int32(math.Trunc(f))
}

func truncSatI32U(f float64) uint32 {
	if math.IsNaN(f) || f <= 0 {
		return 0
	}
	if f >= 4294967295.0 {
		return math.MaxUint32
	}
	return uint32(math.Trunc(f))
}

func truncSatI64S(f float64) int64 {
	if math.IsNaN(f) {
		return 0
	}
	if f <= -9223372036854775808.0 {
		return math.MinInt64
	}
	if f >= 9223372036854775808.0 {
		return math.MaxInt64
	}
	return int64(math.Trunc(f))
}

func truncSatI64U(f float64) uint64 {
	if math.IsNaN(f) || f <= 0 {
		return 0
	}
	if f >= 18446744073709551616.0 {
		return math.MaxUint64
	}
	return uint64(math.Trunc(f))
}
