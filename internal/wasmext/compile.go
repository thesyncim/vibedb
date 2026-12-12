package wasmext

import (
	"fmt"
	"math"
)

type blockKind uint8

const (
	blockFunc blockKind = iota
	blockBlock
	blockLoop
	blockIf
)

type ctrlFrame struct {
	kind         blockKind
	params       []ValType
	results      []ValType
	stackHeight  int // Operand stack height after popping block params.
	unreachable  bool
	startPC      int // PC of loop header (target for br to a loop).
	ifJumpPC     int // PC of opBrIfNot emitted at `if`.
	elseJumpPC   int // PC of opBr emitted at `else` to skip false arm.
	hasElse      bool
	endPatches   []int // Instruction indices whose `b` targets endPC.
	tablePatches []int // Indices into brTables whose `pc` targets endPC.
}

func (f *ctrlFrame) labelTypes() []ValType {
	if f.kind == blockLoop {
		return f.params
	}
	return f.results
}

// valStack tracks operand types during single-pass validation.
// ValType(0) represents an unknown polymorphic type produced after unreachable/br/return.
const valUnknown ValType = 0

type funcCompiler struct {
	mod           *parsedModule
	allFuncTypes  []uint32 // typeIdx per funcIdx (imports + defined)
	allGlobalType []GlobalType
	hasMem        bool
	hasTable      bool
	funcIdx       uint32
	hostMap       map[uint32]uint32 // funcIdx -> hostIdx
	locals        []ValType
	valStack      []ValType
	maxStack      int
	ctrlStack     []ctrlFrame
	code          []instr
	brTables      []brTarget
	branchTargets []bool
	straightLine  int // Straight-line instruction count since last fuel checkpoint.
}

func (c *funcCompiler) errf(format string, args ...any) error {
	return &ValidationError{
		FuncIdx: c.funcIdx,
		Message: fmt.Sprintf(format, args...),
	}
}

func (c *funcCompiler) topCtrl() *ctrlFrame {
	return &c.ctrlStack[len(c.ctrlStack)-1]
}

func (c *funcCompiler) emit(ins instr) int {
	pc := len(c.code)
	c.code = append(c.code, ins)
	c.branchTargets = append(c.branchTargets, false)
	c.straightLine++
	return pc
}

func (c *funcCompiler) markBranchTarget(pc int) {
	if pc >= 0 && pc < len(c.branchTargets) {
		c.branchTargets[pc] = true
	}
}

func (c *funcCompiler) pushVal(t ValType) {
	c.valStack = append(c.valStack, t)
	if len(c.valStack) > c.maxStack {
		c.maxStack = len(c.valStack)
	}
}

func (c *funcCompiler) popVal() (ValType, error) {
	f := c.topCtrl()
	if len(c.valStack) == f.stackHeight {
		if f.unreachable {
			return valUnknown, nil
		}
		return 0, c.errf("operand stack underflow")
	}
	t := c.valStack[len(c.valStack)-1]
	c.valStack = c.valStack[:len(c.valStack)-1]
	return t, nil
}

func (c *funcCompiler) popExpect(want ValType) (ValType, error) {
	got, err := c.popVal()
	if err != nil {
		return 0, err
	}
	if got != valUnknown && want != valUnknown && got != want {
		return 0, c.errf("type mismatch: expected %s, got %s", want, got)
	}
	if got == valUnknown {
		return want, nil
	}
	return got, nil
}

func (c *funcCompiler) popVals(types []ValType) error {
	for i := len(types) - 1; i >= 0; i-- {
		if _, err := c.popExpect(types[i]); err != nil {
			return err
		}
	}
	return nil
}

func (c *funcCompiler) pushVals(types []ValType) {
	for _, t := range types {
		c.pushVal(t)
	}
}

func (c *funcCompiler) setUnreachable() {
	f := c.topCtrl()
	c.valStack = c.valStack[:f.stackHeight]
	f.unreachable = true
}

func (c *funcCompiler) resolveBlockType(bt int64) ([]ValType, []ValType, error) {
	if bt == -64 { // 0x40 empty block type
		return nil, nil, nil
	}
	if bt < 0 {
		// Single value type encoded as negative s7: 0x7F (-1), 0x7E (-2), 0x7D (-3), 0x7C (-4).
		vt := ValType(bt & 0x7F)
		if !vt.Valid() {
			return nil, nil, c.errf("invalid block value type %d", bt)
		}
		return nil, []ValType{vt}, nil
	}
	if uint64(bt) >= uint64(len(c.mod.types)) {
		return nil, nil, c.errf("block type index %d out of range", bt)
	}
	ft := c.mod.types[bt]
	return ft.Params, ft.Results, nil
}

func (c *funcCompiler) readMemArg(r *binReader, maxAlign uint32) (uint32, uint32, error) {
	if !c.hasMem {
		return 0, 0, c.errf("memory instruction in module without memory")
	}
	align, err := r.readVarU32()
	if err != nil {
		return 0, 0, err
	}
	if align > maxAlign {
		return 0, 0, c.errf("alignment %d exceeds natural alignment %d", align, maxAlign)
	}
	offset, err := r.readVarU32()
	if err != nil {
		return 0, 0, err
	}
	return align, offset, nil
}

func (c *funcCompiler) compile(body funcBody, ft FuncType, disableFusion bool) (compiledFunc, error) {
	// Build local type table: params first, then declared locals.
	totalLocals := len(ft.Params)
	for _, g := range body.locals {
		totalLocals += int(g.count)
	}
	if totalLocals > maxDecodeLocals || totalLocals > math.MaxUint16 {
		return compiledFunc{}, c.errf("total locals %d exceeds limit", totalLocals)
	}
	c.locals = make([]ValType, 0, totalLocals)
	c.locals = append(c.locals, ft.Params...)
	for _, g := range body.locals {
		for i := uint32(0); i < g.count; i++ {
			c.locals = append(c.locals, g.typ)
		}
	}

	// Push function root control frame.
	c.ctrlStack = append(c.ctrlStack, ctrlFrame{
		kind:    blockFunc,
		params:  ft.Params,
		results: ft.Results,
	})

	r := binReader{buf: body.code, section: SectionCode}
	for len(c.ctrlStack) > 0 {
		if c.straightLine >= 256 {
			// Ensure very long straight-line functions still charge bounded fuel.
			cost := uint64(c.straightLine)
			c.emit(instr{op: opFuelCheck, imm: cost})
			c.straightLine = 0
		}

		opByte, err := r.readByte()
		if err != nil {
			return compiledFunc{}, c.errf("unexpected EOF in function body: %v", err)
		}
		if err := c.compileOp(&r, opByte); err != nil {
			return compiledFunc{}, err
		}
	}

	if r.remaining() != 0 {
		return compiledFunc{}, c.errf("%d trailing bytes after function end", r.remaining())
	}

	// Ensure function ends with an explicit return.
	numRes := uint16(len(ft.Results))
	if len(c.code) == 0 || c.code[len(c.code)-1].op != opReturn {
		c.emit(instr{op: opReturn, a: numRes})
	}

	// Compute entry fuel cost (number of instructions before first branch/loop/call, min 1).
	entryFuel := uint64(1)
	for i := range c.code {
		entryFuel++
		switch c.code[i].op {
		case opBr, opBrBack, opBrUnwind, opBrIf, opBrIfBack, opBrIfNot, opBrIfUnwind, opBrTable, opCall, opCallHost, opCallIndirect, opReturn:
			goto doneEntryFuel
		}
		if entryFuel >= 256 {
			break
		}
	}
doneEntryFuel:

	// Mark branch targets from all branches and br_tables before optional fusion.
	for i := range c.code {
		switch c.code[i].op {
		case opBr, opBrBack, opBrUnwind, opBrIf, opBrIfBack, opBrIfNot, opBrIfUnwind:
			c.markBranchTarget(int(c.code[i].b))
		}
	}
	for i := range c.brTables {
		c.markBranchTarget(int(c.brTables[i].pc))
	}

	// Compute accurate fuel costs on backward branches BEFORE fusion so fuel
	// accounting remains proportional to original WASM instructions.
	for i := range c.code {
		ins := &c.code[i]
		switch ins.op {
		case opBrBack, opBrIfBack:
			cost := uint64(i - int(ins.b) + 1)
			if cost == 0 {
				cost = 1
			}
			ins.imm = cost
		case opBrUnwind, opBrIfUnwind:
			if int(ins.b) <= i {
				cost := uint64(i - int(ins.b) + 1)
				if cost > math.MaxUint32 {
					cost = math.MaxUint32
				}
				ins.imm = (ins.imm & 0xFFFFFFFF) | (cost << 32)
			}
		}
	}

	if !disableFusion {
		c.code, c.brTables = optimizeFlatIR(c.code, c.brTables, c.branchTargets)
	}

	if c.maxStack > math.MaxUint16 {
		return compiledFunc{}, c.errf("stack height %d exceeds limit", c.maxStack)
	}

	return compiledFunc{
		numParams:  uint16(len(ft.Params)),
		numLocals:  uint16(totalLocals),
		numResults: numRes,
		maxStack:   uint16(c.maxStack),
		entryFuel:  entryFuel,
		code:       c.code,
		brTables:   c.brTables,
	}, nil
}

func (c *funcCompiler) compileOp(r *binReader, opByte byte) error {
	switch opByte {
	// --- Control instructions ---
	case 0x00: // unreachable
		c.emit(instr{op: opUnreachable})
		c.setUnreachable()

	case 0x01: // nop
		// Validated no-op; no need to emit into flat IR.

	case 0x02: // block
		bt, err := r.readVarI33()
		if err != nil {
			return err
		}
		params, results, err := c.resolveBlockType(bt)
		if err != nil {
			return err
		}
		if err := c.popVals(params); err != nil {
			return err
		}
		height := len(c.valStack)
		c.pushVals(params)
		c.ctrlStack = append(c.ctrlStack, ctrlFrame{
			kind:        blockBlock,
			params:      params,
			results:     results,
			stackHeight: height,
		})

	case 0x03: // loop
		bt, err := r.readVarI33()
		if err != nil {
			return err
		}
		params, results, err := c.resolveBlockType(bt)
		if err != nil {
			return err
		}
		if err := c.popVals(params); err != nil {
			return err
		}
		height := len(c.valStack)
		c.pushVals(params)
		startPC := len(c.code)
		c.ctrlStack = append(c.ctrlStack, ctrlFrame{
			kind:        blockLoop,
			params:      params,
			results:     results,
			stackHeight: height,
			startPC:     startPC,
		})
		c.straightLine = 0

	case 0x04: // if
		bt, err := r.readVarI33()
		if err != nil {
			return err
		}
		params, results, err := c.resolveBlockType(bt)
		if err != nil {
			return err
		}
		if _, err := c.popExpect(ValI32); err != nil {
			return err
		}
		if err := c.popVals(params); err != nil {
			return err
		}
		height := len(c.valStack)
		c.pushVals(params)
		jumpPC := c.emit(instr{op: opBrIfNot})
		c.ctrlStack = append(c.ctrlStack, ctrlFrame{
			kind:        blockIf,
			params:      params,
			results:     results,
			stackHeight: height,
			ifJumpPC:    jumpPC,
			elseJumpPC:  -1,
		})

	case 0x05: // else
		f := c.topCtrl()
		if f.kind != blockIf || f.hasElse {
			return c.errf("unexpected else")
		}
		if err := c.popVals(f.results); err != nil {
			return err
		}
		if len(c.valStack) != f.stackHeight {
			return c.errf("if arm left %d extra values on stack", len(c.valStack)-f.stackHeight)
		}
		f.elseJumpPC = c.emit(instr{op: opBr})
		// Patch ifJumpPC to jump right after the else jump.
		c.code[f.ifJumpPC].b = uint32(len(c.code))
		f.hasElse = true
		f.unreachable = false
		c.pushVals(f.params)

	case 0x0B: // end
		f := c.topCtrl()
		if f.kind == blockIf && !f.hasElse {
			// An `if` without `else` must have params == results.
			if !valTypesEqual(f.params, f.results) {
				return c.errf("if without else requires identical param and result types")
			}
		}
		if err := c.popVals(f.results); err != nil {
			return err
		}
		if len(c.valStack) != f.stackHeight {
			return c.errf("block end left %d extra values on stack", len(c.valStack)-f.stackHeight)
		}
		endPC := uint32(len(c.code))
		if f.kind == blockIf {
			if !f.hasElse {
				c.code[f.ifJumpPC].b = endPC
			} else if f.elseJumpPC >= 0 {
				c.code[f.elseJumpPC].b = endPC
			}
		}
		for _, p := range f.endPatches {
			c.code[p].b = endPC
		}
		for _, tp := range f.tablePatches {
			c.brTables[tp].pc = endPC
		}
		if f.kind == blockFunc {
			c.emit(instr{op: opReturn, a: uint16(len(f.results))})
		}
		c.ctrlStack = c.ctrlStack[:len(c.ctrlStack)-1]
		if len(c.ctrlStack) > 0 {
			c.pushVals(f.results)
		}

	case 0x0C: // br
		depth, err := r.readVarU32()
		if err != nil {
			return err
		}
		if int(depth) >= len(c.ctrlStack) {
			return c.errf("br label depth %d out of range", depth)
		}
		targetIdx := len(c.ctrlStack) - 1 - int(depth)
		target := &c.ctrlStack[targetIdx]
		lt := target.labelTypes()
		if err := c.popVals(lt); err != nil {
			return err
		}
		if !c.topCtrl().unreachable {
			drop := len(c.valStack) - target.stackHeight
			keep := len(lt)
			c.emitBranch(target, false, keep, drop)
		}
		c.setUnreachable()

	case 0x0D: // br_if
		depth, err := r.readVarU32()
		if err != nil {
			return err
		}
		if int(depth) >= len(c.ctrlStack) {
			return c.errf("br_if label depth %d out of range", depth)
		}
		if _, err := c.popExpect(ValI32); err != nil {
			return err
		}
		targetIdx := len(c.ctrlStack) - 1 - int(depth)
		target := &c.ctrlStack[targetIdx]
		lt := target.labelTypes()
		if err := c.popVals(lt); err != nil {
			return err
		}
		if !c.topCtrl().unreachable {
			drop := len(c.valStack) - target.stackHeight
			keep := len(lt)
			c.emitBranch(target, true, keep, drop)
		}
		c.pushVals(lt)

	case 0x0E: // br_table
		nTargets, err := r.readVarU32()
		if err != nil {
			return err
		}
		if nTargets > 65535 {
			return c.errf("br_table length %d exceeds cap", nTargets)
		}
		depths := make([]uint32, nTargets+1)
		for i := uint32(0); i <= nTargets; i++ {
			d, err := r.readVarU32()
			if err != nil {
				return err
			}
			if int(d) >= len(c.ctrlStack) {
				return c.errf("br_table depth %d out of range", d)
			}
			depths[i] = d
		}
		if _, err := c.popExpect(ValI32); err != nil {
			return err
		}
		defTarget := &c.ctrlStack[len(c.ctrlStack)-1-int(depths[nTargets])]
		expectedLT := defTarget.labelTypes()
		for i := uint32(0); i < nTargets; i++ {
			t := &c.ctrlStack[len(c.ctrlStack)-1-int(depths[i])]
			if !valTypesEqual(t.labelTypes(), expectedLT) {
				return c.errf("br_table target %d label arity/type mismatch", i)
			}
		}
		if err := c.popVals(expectedLT); err != nil {
			return err
		}
		if !c.topCtrl().unreachable {
			tableOffset := uint32(len(c.brTables))
			keep := uint16(len(expectedLT))
			for _, d := range depths {
				t := &c.ctrlStack[len(c.ctrlStack)-1-int(d)]
				drop := len(c.valStack) - t.stackHeight
				if drop < 0 || drop > math.MaxUint16 {
					return c.errf("br_table unwind drop %d out of range", drop)
				}
				entryIdx := len(c.brTables)
				entry := brTarget{keep: keep, drop: uint16(drop)}
				if t.kind == blockLoop {
					entry.pc = uint32(t.startPC)
				} else {
					t.tablePatches = append(t.tablePatches, entryIdx)
				}
				c.brTables = append(c.brTables, entry)
			}
			c.emit(instr{
				op: opBrTable,
				a:  uint16(nTargets),
				b:  tableOffset,
			})
		}
		c.setUnreachable()

	case 0x0F: // return
		fnFrame := &c.ctrlStack[0]
		if err := c.popVals(fnFrame.results); err != nil {
			return err
		}
		if !c.topCtrl().unreachable {
			c.emit(instr{op: opReturn, a: uint16(len(fnFrame.results))})
		}
		c.setUnreachable()

	case 0x10: // call
		idx, err := r.readVarU32()
		if err != nil {
			return err
		}
		if int(idx) >= len(c.allFuncTypes) {
			return c.errf("call function index %d out of range", idx)
		}
		ft := c.mod.types[c.allFuncTypes[idx]]
		if err := c.popVals(ft.Params); err != nil {
			return err
		}
		if !c.topCtrl().unreachable {
			if hostIdx, isHost := c.hostMap[idx]; isHost {
				c.emit(instr{
					op:  opCallHost,
					a:   uint16(len(ft.Params)),
					b:   hostIdx,
					imm: uint64(len(ft.Results)),
				})
			} else {
				c.emit(instr{op: opCall, b: idx})
			}
		}
		c.pushVals(ft.Results)

	case 0x11: // call_indirect
		typeIdx, err := r.readVarU32()
		if err != nil {
			return err
		}
		tableIdx, err := r.readVarU32()
		if err != nil {
			return err
		}
		if !c.hasTable || tableIdx != 0 {
			return c.errf("call_indirect table index %d unavailable", tableIdx)
		}
		if int(typeIdx) >= len(c.mod.types) {
			return c.errf("call_indirect type index %d out of range", typeIdx)
		}
		if _, err := c.popExpect(ValI32); err != nil {
			return err
		}
		ft := c.mod.types[typeIdx]
		if err := c.popVals(ft.Params); err != nil {
			return err
		}
		if !c.topCtrl().unreachable {
			c.emit(instr{op: opCallIndirect, a: uint16(tableIdx), b: typeIdx})
		}
		c.pushVals(ft.Results)

	// --- Parametric instructions ---
	case 0x1A: // drop
		if _, err := c.popVal(); err != nil {
			return err
		}
		if !c.topCtrl().unreachable {
			c.emit(instr{op: opDrop})
		}

	case 0x1B: // select
		if _, err := c.popExpect(ValI32); err != nil {
			return err
		}
		t2, err := c.popVal()
		if err != nil {
			return err
		}
		t1, err := c.popExpect(t2)
		if err != nil {
			return err
		}
		if !c.topCtrl().unreachable {
			c.emit(instr{op: opSelect})
		}
		c.pushVal(t1)

	// --- Variable instructions ---
	case 0x20: // local.get
		idx, err := r.readVarU32()
		if err != nil {
			return err
		}
		if int(idx) >= len(c.locals) {
			return c.errf("local.get index %d out of range", idx)
		}
		if !c.topCtrl().unreachable {
			c.emit(instr{op: opLocalGet, a: uint16(idx)})
		}
		c.pushVal(c.locals[idx])

	case 0x21: // local.set
		idx, err := r.readVarU32()
		if err != nil {
			return err
		}
		if int(idx) >= len(c.locals) {
			return c.errf("local.set index %d out of range", idx)
		}
		if _, err := c.popExpect(c.locals[idx]); err != nil {
			return err
		}
		if !c.topCtrl().unreachable {
			c.emit(instr{op: opLocalSet, a: uint16(idx)})
		}

	case 0x22: // local.tee
		idx, err := r.readVarU32()
		if err != nil {
			return err
		}
		if int(idx) >= len(c.locals) {
			return c.errf("local.tee index %d out of range", idx)
		}
		if _, err := c.popExpect(c.locals[idx]); err != nil {
			return err
		}
		if !c.topCtrl().unreachable {
			c.emit(instr{op: opLocalTee, a: uint16(idx)})
		}
		c.pushVal(c.locals[idx])

	case 0x23: // global.get
		idx, err := r.readVarU32()
		if err != nil {
			return err
		}
		if int(idx) >= len(c.allGlobalType) {
			return c.errf("global.get index %d out of range", idx)
		}
		if !c.topCtrl().unreachable {
			c.emit(instr{op: opGlobalGet, b: idx})
		}
		c.pushVal(c.allGlobalType[idx].ValType)

	case 0x24: // global.set
		idx, err := r.readVarU32()
		if err != nil {
			return err
		}
		if int(idx) >= len(c.allGlobalType) {
			return c.errf("global.set index %d out of range", idx)
		}
		if !c.allGlobalType[idx].Mutable {
			return c.errf("global.set on immutable global %d", idx)
		}
		if _, err := c.popExpect(c.allGlobalType[idx].ValType); err != nil {
			return err
		}
		if !c.topCtrl().unreachable {
			c.emit(instr{op: opGlobalSet, b: idx})
		}

	// --- Memory instructions ---
	case 0x28: // i32.load
		return c.compileLoad(r, 2, ValI32, opLoad32)
	case 0x29: // i64.load
		return c.compileLoad(r, 3, ValI64, opLoad64)
	case 0x2A: // f32.load
		return c.compileLoad(r, 2, ValF32, opLoad32)
	case 0x2B: // f64.load
		return c.compileLoad(r, 3, ValF64, opLoad64)
	case 0x2C: // i32.load8_s
		return c.compileLoad(r, 0, ValI32, opI32Load8S)
	case 0x2D: // i32.load8_u
		return c.compileLoad(r, 0, ValI32, opI32Load8U)
	case 0x2E: // i32.load16_s
		return c.compileLoad(r, 1, ValI32, opI32Load16S)
	case 0x2F: // i32.load16_u
		return c.compileLoad(r, 1, ValI32, opI32Load16U)
	case 0x30: // i64.load8_s
		return c.compileLoad(r, 0, ValI64, opI64Load8S)
	case 0x31: // i64.load8_u
		return c.compileLoad(r, 0, ValI64, opI64Load8U)
	case 0x32: // i64.load16_s
		return c.compileLoad(r, 1, ValI64, opI64Load16S)
	case 0x33: // i64.load16_u
		return c.compileLoad(r, 1, ValI64, opI64Load16U)
	case 0x34: // i64.load32_s
		return c.compileLoad(r, 2, ValI64, opI64Load32S)
	case 0x35: // i64.load32_u
		return c.compileLoad(r, 2, ValI64, opI64Load32U)

	case 0x36: // i32.store
		return c.compileStore(r, 2, ValI32, opStore32)
	case 0x37: // i64.store
		return c.compileStore(r, 3, ValI64, opStore64)
	case 0x38: // f32.store
		return c.compileStore(r, 2, ValF32, opStore32)
	case 0x39: // f64.store
		return c.compileStore(r, 3, ValF64, opStore64)
	case 0x3A: // i32.store8
		return c.compileStore(r, 0, ValI32, opStore8)
	case 0x3B: // i32.store16
		return c.compileStore(r, 1, ValI32, opStore16)
	case 0x3C: // i64.store8
		return c.compileStore(r, 0, ValI64, opStore8)
	case 0x3D: // i64.store16
		return c.compileStore(r, 1, ValI64, opStore16)
	case 0x3E: // i64.store32
		return c.compileStore(r, 2, ValI64, opStore32)

	case 0x3F: // memory.size
		if !c.hasMem {
			return c.errf("memory.size without memory")
		}
		memIdx, err := r.readByte()
		if err != nil || memIdx != 0 {
			return c.errf("memory.size expects reserved byte 0x00")
		}
		if !c.topCtrl().unreachable {
			c.emit(instr{op: opMemorySize})
		}
		c.pushVal(ValI32)

	case 0x40: // memory.grow
		if !c.hasMem {
			return c.errf("memory.grow without memory")
		}
		memIdx, err := r.readByte()
		if err != nil || memIdx != 0 {
			return c.errf("memory.grow expects reserved byte 0x00")
		}
		if _, err := c.popExpect(ValI32); err != nil {
			return err
		}
		if !c.topCtrl().unreachable {
			c.emit(instr{op: opMemoryGrow})
		}
		c.pushVal(ValI32)

	// --- Constants ---
	case 0x41: // i32.const
		v, err := r.readVarI32()
		if err != nil {
			return err
		}
		if !c.topCtrl().unreachable {
			c.emit(instr{op: opConst, imm: uint64(uint32(v))})
		}
		c.pushVal(ValI32)

	case 0x42: // i64.const
		v, err := r.readVarI64()
		if err != nil {
			return err
		}
		if !c.topCtrl().unreachable {
			c.emit(instr{op: opConst, imm: uint64(v)})
		}
		c.pushVal(ValI64)

	case 0x43: // f32.const
		v, err := r.readU32LE()
		if err != nil {
			return err
		}
		if !c.topCtrl().unreachable {
			c.emit(instr{op: opConst, imm: uint64(v)})
		}
		c.pushVal(ValF32)

	case 0x44: // f64.const
		v, err := r.readU64LE()
		if err != nil {
			return err
		}
		if !c.topCtrl().unreachable {
			c.emit(instr{op: opConst, imm: v})
		}
		c.pushVal(ValF64)

	// --- Comparisons ---
	case 0x45:
		return c.compileUnary(ValI32, ValI32, opI32Eqz)
	case 0x46:
		return c.compileBinary(ValI32, ValI32, opI32Eq)
	case 0x47:
		return c.compileBinary(ValI32, ValI32, opI32Ne)
	case 0x48:
		return c.compileBinary(ValI32, ValI32, opI32LtS)
	case 0x49:
		return c.compileBinary(ValI32, ValI32, opI32LtU)
	case 0x4A:
		return c.compileBinary(ValI32, ValI32, opI32GtS)
	case 0x4B:
		return c.compileBinary(ValI32, ValI32, opI32GtU)
	case 0x4C:
		return c.compileBinary(ValI32, ValI32, opI32LeS)
	case 0x4D:
		return c.compileBinary(ValI32, ValI32, opI32LeU)
	case 0x4E:
		return c.compileBinary(ValI32, ValI32, opI32GeS)
	case 0x4F:
		return c.compileBinary(ValI32, ValI32, opI32GeU)

	case 0x50:
		return c.compileUnary(ValI64, ValI32, opI64Eqz)
	case 0x51:
		return c.compileBinary(ValI64, ValI32, opI64Eq)
	case 0x52:
		return c.compileBinary(ValI64, ValI32, opI64Ne)
	case 0x53:
		return c.compileBinary(ValI64, ValI32, opI64LtS)
	case 0x54:
		return c.compileBinary(ValI64, ValI32, opI64LtU)
	case 0x55:
		return c.compileBinary(ValI64, ValI32, opI64GtS)
	case 0x56:
		return c.compileBinary(ValI64, ValI32, opI64GtU)
	case 0x57:
		return c.compileBinary(ValI64, ValI32, opI64LeS)
	case 0x58:
		return c.compileBinary(ValI64, ValI32, opI64LeU)
	case 0x59:
		return c.compileBinary(ValI64, ValI32, opI64GeS)
	case 0x5A:
		return c.compileBinary(ValI64, ValI32, opI64GeU)

	case 0x5B:
		return c.compileBinary(ValF32, ValI32, opF32Eq)
	case 0x5C:
		return c.compileBinary(ValF32, ValI32, opF32Ne)
	case 0x5D:
		return c.compileBinary(ValF32, ValI32, opF32Lt)
	case 0x5E:
		return c.compileBinary(ValF32, ValI32, opF32Gt)
	case 0x5F:
		return c.compileBinary(ValF32, ValI32, opF32Le)
	case 0x60:
		return c.compileBinary(ValF32, ValI32, opF32Ge)

	case 0x61:
		return c.compileBinary(ValF64, ValI32, opF64Eq)
	case 0x62:
		return c.compileBinary(ValF64, ValI32, opF64Ne)
	case 0x63:
		return c.compileBinary(ValF64, ValI32, opF64Lt)
	case 0x64:
		return c.compileBinary(ValF64, ValI32, opF64Gt)
	case 0x65:
		return c.compileBinary(ValF64, ValI32, opF64Le)
	case 0x66:
		return c.compileBinary(ValF64, ValI32, opF64Ge)

	// --- i32 numeric ---
	case 0x67:
		return c.compileUnary(ValI32, ValI32, opI32Clz)
	case 0x68:
		return c.compileUnary(ValI32, ValI32, opI32Ctz)
	case 0x69:
		return c.compileUnary(ValI32, ValI32, opI32Popcnt)
	case 0x6A:
		return c.compileBinary(ValI32, ValI32, opI32Add)
	case 0x6B:
		return c.compileBinary(ValI32, ValI32, opI32Sub)
	case 0x6C:
		return c.compileBinary(ValI32, ValI32, opI32Mul)
	case 0x6D:
		return c.compileBinary(ValI32, ValI32, opI32DivS)
	case 0x6E:
		return c.compileBinary(ValI32, ValI32, opI32DivU)
	case 0x6F:
		return c.compileBinary(ValI32, ValI32, opI32RemS)
	case 0x70:
		return c.compileBinary(ValI32, ValI32, opI32RemU)
	case 0x71:
		return c.compileBinary(ValI32, ValI32, opI32And)
	case 0x72:
		return c.compileBinary(ValI32, ValI32, opI32Or)
	case 0x73:
		return c.compileBinary(ValI32, ValI32, opI32Xor)
	case 0x74:
		return c.compileBinary(ValI32, ValI32, opI32Shl)
	case 0x75:
		return c.compileBinary(ValI32, ValI32, opI32ShrS)
	case 0x76:
		return c.compileBinary(ValI32, ValI32, opI32ShrU)
	case 0x77:
		return c.compileBinary(ValI32, ValI32, opI32Rotl)
	case 0x78:
		return c.compileBinary(ValI32, ValI32, opI32Rotr)

	// --- i64 numeric ---
	case 0x79:
		return c.compileUnary(ValI64, ValI64, opI64Clz)
	case 0x7A:
		return c.compileUnary(ValI64, ValI64, opI64Ctz)
	case 0x7B:
		return c.compileUnary(ValI64, ValI64, opI64Popcnt)
	case 0x7C:
		return c.compileBinary(ValI64, ValI64, opI64Add)
	case 0x7D:
		return c.compileBinary(ValI64, ValI64, opI64Sub)
	case 0x7E:
		return c.compileBinary(ValI64, ValI64, opI64Mul)
	case 0x7F:
		return c.compileBinary(ValI64, ValI64, opI64DivS)
	case 0x80:
		return c.compileBinary(ValI64, ValI64, opI64DivU)
	case 0x81:
		return c.compileBinary(ValI64, ValI64, opI64RemS)
	case 0x82:
		return c.compileBinary(ValI64, ValI64, opI64RemU)
	case 0x83:
		return c.compileBinary(ValI64, ValI64, opI64And)
	case 0x84:
		return c.compileBinary(ValI64, ValI64, opI64Or)
	case 0x85:
		return c.compileBinary(ValI64, ValI64, opI64Xor)
	case 0x86:
		return c.compileBinary(ValI64, ValI64, opI64Shl)
	case 0x87:
		return c.compileBinary(ValI64, ValI64, opI64ShrS)
	case 0x88:
		return c.compileBinary(ValI64, ValI64, opI64ShrU)
	case 0x89:
		return c.compileBinary(ValI64, ValI64, opI64Rotl)
	case 0x8A:
		return c.compileBinary(ValI64, ValI64, opI64Rotr)

	// --- f32 numeric ---
	case 0x8B:
		return c.compileUnary(ValF32, ValF32, opF32Abs)
	case 0x8C:
		return c.compileUnary(ValF32, ValF32, opF32Neg)
	case 0x8D:
		return c.compileUnary(ValF32, ValF32, opF32Ceil)
	case 0x8E:
		return c.compileUnary(ValF32, ValF32, opF32Floor)
	case 0x8F:
		return c.compileUnary(ValF32, ValF32, opF32Trunc)
	case 0x90:
		return c.compileUnary(ValF32, ValF32, opF32Nearest)
	case 0x91:
		return c.compileUnary(ValF32, ValF32, opF32Sqrt)
	case 0x92:
		return c.compileBinary(ValF32, ValF32, opF32Add)
	case 0x93:
		return c.compileBinary(ValF32, ValF32, opF32Sub)
	case 0x94:
		return c.compileBinary(ValF32, ValF32, opF32Mul)
	case 0x95:
		return c.compileBinary(ValF32, ValF32, opF32Div)
	case 0x96:
		return c.compileBinary(ValF32, ValF32, opF32Min)
	case 0x97:
		return c.compileBinary(ValF32, ValF32, opF32Max)
	case 0x98:
		return c.compileBinary(ValF32, ValF32, opF32Copysign)

	// --- f64 numeric ---
	case 0x99:
		return c.compileUnary(ValF64, ValF64, opF64Abs)
	case 0x9A:
		return c.compileUnary(ValF64, ValF64, opF64Neg)
	case 0x9B:
		return c.compileUnary(ValF64, ValF64, opF64Ceil)
	case 0x9C:
		return c.compileUnary(ValF64, ValF64, opF64Floor)
	case 0x9D:
		return c.compileUnary(ValF64, ValF64, opF64Trunc)
	case 0x9E:
		return c.compileUnary(ValF64, ValF64, opF64Nearest)
	case 0x9F:
		return c.compileUnary(ValF64, ValF64, opF64Sqrt)
	case 0xA0:
		return c.compileBinary(ValF64, ValF64, opF64Add)
	case 0xA1:
		return c.compileBinary(ValF64, ValF64, opF64Sub)
	case 0xA2:
		return c.compileBinary(ValF64, ValF64, opF64Mul)
	case 0xA3:
		return c.compileBinary(ValF64, ValF64, opF64Div)
	case 0xA4:
		return c.compileBinary(ValF64, ValF64, opF64Min)
	case 0xA5:
		return c.compileBinary(ValF64, ValF64, opF64Max)
	case 0xA6:
		return c.compileBinary(ValF64, ValF64, opF64Copysign)

	// --- Conversions & reinterprets ---
	case 0xA7:
		return c.compileUnary(ValI64, ValI32, opI32WrapI64)
	case 0xA8:
		return c.compileUnary(ValF32, ValI32, opI32TruncF32S)
	case 0xA9:
		return c.compileUnary(ValF32, ValI32, opI32TruncF32U)
	case 0xAA:
		return c.compileUnary(ValF64, ValI32, opI32TruncF64S)
	case 0xAB:
		return c.compileUnary(ValF64, ValI32, opI32TruncF64U)
	case 0xAC:
		return c.compileUnary(ValI32, ValI64, opI64ExtendI32S)
	case 0xAD:
		return c.compileUnary(ValI32, ValI64, opI64ExtendI32U)
	case 0xAE:
		return c.compileUnary(ValF32, ValI64, opI64TruncF32S)
	case 0xAF:
		return c.compileUnary(ValF32, ValI64, opI64TruncF32U)
	case 0xB0:
		return c.compileUnary(ValF64, ValI64, opI64TruncF64S)
	case 0xB1:
		return c.compileUnary(ValF64, ValI64, opI64TruncF64U)
	case 0xB2:
		return c.compileUnary(ValI32, ValF32, opF32ConvertI32S)
	case 0xB3:
		return c.compileUnary(ValI32, ValF32, opF32ConvertI32U)
	case 0xB4:
		return c.compileUnary(ValI64, ValF32, opF32ConvertI64S)
	case 0xB5:
		return c.compileUnary(ValI64, ValF32, opF32ConvertI64U)
	case 0xB6:
		return c.compileUnary(ValF64, ValF32, opF32DemoteF64)
	case 0xB7:
		return c.compileUnary(ValI32, ValF64, opF64ConvertI32S)
	case 0xB8:
		return c.compileUnary(ValI32, ValF64, opF64ConvertI32U)
	case 0xB9:
		return c.compileUnary(ValI64, ValF64, opF64ConvertI64S)
	case 0xBA:
		return c.compileUnary(ValI64, ValF64, opF64ConvertI64U)
	case 0xBB:
		return c.compileUnary(ValF32, ValF64, opF64PromoteF32)

	// Reinterprets are bit-preserving zero-cost no-ops on our 64-bit register stack.
	case 0xBC: // i32.reinterpret_f32
		return c.compileReinterpret(ValF32, ValI32)
	case 0xBD: // i64.reinterpret_f64
		return c.compileReinterpret(ValF64, ValI64)
	case 0xBE: // f32.reinterpret_i32
		return c.compileReinterpret(ValI32, ValF32)
	case 0xBF: // f64.reinterpret_i64
		return c.compileReinterpret(ValI64, ValF64)

	// --- Sign-extension instructions (TinyGo +sign-ext) ---
	case 0xC0:
		return c.compileUnary(ValI32, ValI32, opI32Extend8S)
	case 0xC1:
		return c.compileUnary(ValI32, ValI32, opI32Extend16S)
	case 0xC2:
		return c.compileUnary(ValI64, ValI64, opI64Extend8S)
	case 0xC3:
		return c.compileUnary(ValI64, ValI64, opI64Extend16S)
	case 0xC4:
		return c.compileUnary(ValI64, ValI64, opI64Extend32S)

	// --- 0xFC prefix: saturating truncations & bulk-memory ---
	case 0xFC:
		sub, err := r.readVarU32()
		if err != nil {
			return err
		}
		return c.compilePrefixFC(r, sub)

	default:
		return c.errf("unsupported opcode 0x%02x", opByte)
	}
	return nil
}

func (c *funcCompiler) compilePrefixFC(r *binReader, sub uint32) error {
	switch sub {
	case 0: // i32.trunc_sat_f32_s
		return c.compileUnary(ValF32, ValI32, opI32TruncSatF32S)
	case 1: // i32.trunc_sat_f32_u
		return c.compileUnary(ValF32, ValI32, opI32TruncSatF32U)
	case 2: // i32.trunc_sat_f64_s
		return c.compileUnary(ValF64, ValI32, opI32TruncSatF64S)
	case 3: // i32.trunc_sat_f64_u
		return c.compileUnary(ValF64, ValI32, opI32TruncSatF64U)
	case 4: // i64.trunc_sat_f32_s
		return c.compileUnary(ValF32, ValI64, opI64TruncSatF32S)
	case 5: // i64.trunc_sat_f32_u
		return c.compileUnary(ValF32, ValI64, opI64TruncSatF32U)
	case 6: // i64.trunc_sat_f64_s
		return c.compileUnary(ValF64, ValI64, opI64TruncSatF64S)
	case 7: // i64.trunc_sat_f64_u
		return c.compileUnary(ValF64, ValI64, opI64TruncSatF64U)
	case 8: // memory.init
		if !c.hasMem {
			return c.errf("memory.init without memory")
		}
		if !c.mod.hasDataCount {
			return c.errf("memory.init requires data count section")
		}
		dataIdx, err := r.readVarU32()
		if err != nil {
			return err
		}
		if dataIdx >= c.mod.dataCount {
			return c.errf("memory.init data index %d out of range", dataIdx)
		}
		memIdx, err := r.readByte()
		if err != nil || memIdx != 0 {
			return c.errf("memory.init expects memidx 0x00")
		}
		// Pops n, src, dst (all i32).
		if _, err := c.popExpect(ValI32); err != nil {
			return err
		}
		if _, err := c.popExpect(ValI32); err != nil {
			return err
		}
		if _, err := c.popExpect(ValI32); err != nil {
			return err
		}
		if !c.topCtrl().unreachable {
			c.emit(instr{op: opMemoryInit, b: dataIdx})
		}
		return nil
	case 9: // data.drop
		if !c.mod.hasDataCount {
			return c.errf("data.drop requires data count section")
		}
		dataIdx, err := r.readVarU32()
		if err != nil {
			return err
		}
		if dataIdx >= c.mod.dataCount {
			return c.errf("data.drop data index %d out of range", dataIdx)
		}
		if !c.topCtrl().unreachable {
			c.emit(instr{op: opDataDrop, b: dataIdx})
		}
		return nil
	case 10: // memory.copy
		if !c.hasMem {
			return c.errf("memory.copy without memory")
		}
		dstMem, err := r.readByte()
		if err != nil || dstMem != 0 {
			return c.errf("memory.copy expects dst memidx 0x00")
		}
		srcMem, err := r.readByte()
		if err != nil || srcMem != 0 {
			return c.errf("memory.copy expects src memidx 0x00")
		}
		// Pops len, src, dst (all i32).
		if _, err := c.popExpect(ValI32); err != nil {
			return err
		}
		if _, err := c.popExpect(ValI32); err != nil {
			return err
		}
		if _, err := c.popExpect(ValI32); err != nil {
			return err
		}
		if !c.topCtrl().unreachable {
			c.emit(instr{op: opMemoryCopy})
		}
		return nil
	case 11: // memory.fill
		if !c.hasMem {
			return c.errf("memory.fill without memory")
		}
		memIdx, err := r.readByte()
		if err != nil || memIdx != 0 {
			return c.errf("memory.fill expects memidx 0x00")
		}
		// Pops len, val, dst (all i32).
		if _, err := c.popExpect(ValI32); err != nil {
			return err
		}
		if _, err := c.popExpect(ValI32); err != nil {
			return err
		}
		if _, err := c.popExpect(ValI32); err != nil {
			return err
		}
		if !c.topCtrl().unreachable {
			c.emit(instr{op: opMemoryFill})
		}
		return nil
	default:
		return c.errf("unsupported 0xFC sub-opcode %d", sub)
	}
}

func (c *funcCompiler) emitBranch(target *ctrlFrame, conditional bool, keep, drop int) {
	isBack := target.kind == blockLoop
	var pc int
	if drop == 0 {
		var op opcode
		switch {
		case conditional && isBack:
			op = opBrIfBack
		case conditional && !isBack:
			op = opBrIf
		case !conditional && isBack:
			op = opBrBack
		default:
			op = opBr
		}
		ins := instr{op: op}
		if isBack {
			ins.b = uint32(target.startPC)
		}
		pc = c.emit(ins)
	} else {
		op := opBrUnwind
		if conditional {
			op = opBrIfUnwind
		}
		ins := instr{
			op:  op,
			a:   uint16(keep),
			imm: uint64(uint32(drop)),
		}
		if isBack {
			ins.b = uint32(target.startPC)
		}
		pc = c.emit(ins)
	}
	if !isBack {
		target.endPatches = append(target.endPatches, pc)
	}
}

func (c *funcCompiler) compileLoad(r *binReader, maxAlign uint32, resType ValType, op opcode) error {
	_, offset, err := c.readMemArg(r, maxAlign)
	if err != nil {
		return err
	}
	if _, err := c.popExpect(ValI32); err != nil {
		return err
	}
	if !c.topCtrl().unreachable {
		c.emit(instr{op: op, b: offset})
	}
	c.pushVal(resType)
	return nil
}

func (c *funcCompiler) compileStore(r *binReader, maxAlign uint32, valType ValType, op opcode) error {
	_, offset, err := c.readMemArg(r, maxAlign)
	if err != nil {
		return err
	}
	if _, err := c.popExpect(valType); err != nil {
		return err
	}
	if _, err := c.popExpect(ValI32); err != nil {
		return err
	}
	if !c.topCtrl().unreachable {
		c.emit(instr{op: op, b: offset})
	}
	return nil
}

func (c *funcCompiler) compileUnary(in, out ValType, op opcode) error {
	if _, err := c.popExpect(in); err != nil {
		return err
	}
	if !c.topCtrl().unreachable {
		c.emit(instr{op: op})
	}
	c.pushVal(out)
	return nil
}

func (c *funcCompiler) compileBinary(in, out ValType, op opcode) error {
	if _, err := c.popExpect(in); err != nil {
		return err
	}
	if _, err := c.popExpect(in); err != nil {
		return err
	}
	if !c.topCtrl().unreachable {
		c.emit(instr{op: op})
	}
	c.pushVal(out)
	return nil
}

func (c *funcCompiler) compileReinterpret(in, out ValType) error {
	if _, err := c.popExpect(in); err != nil {
		return err
	}
	c.pushVal(out)
	return nil
}

func valTypesEqual(a, b []ValType) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}
