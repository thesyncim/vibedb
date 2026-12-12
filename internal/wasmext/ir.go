package wasmext

// opcode identifies a flat-IR VM instruction.
//
// IMPORTANT LAYOUT INVARIANT:
// All hot opcodes are packed contiguously at [0 .. opHotSentinel-1] so Go's
// compiler emits a single dense L1-resident jump table for the hot dispatch
// loop in callRaw and keeps all interpreter registers pinned in CPU registers.
// Cold / infrequent opcodes live at >= opHotSentinel and dispatch out-of-line
// in execColdOp.
type opcode uint16

const (
	// =========================================================================
	// CONTIGUOUS HOT OPCODES (0 .. opHotSentinel-1)
	// =========================================================================

	// Loop & branch superinstructions (opNop = 0 is the zero sentinel).
	opNop opcode = iota
	opLoopI32AddTeeNeBr
	opLoopI32AddTeeLtSBr
	opLoopI32AddTeeLtUBr
	opLoopI32AddSetLtSBr
	opLoopI32AddSetNeBr
	opLoopI32AddTeeBrIf

	// Local-addressed loads, stores & mutations.
	opLocalLoad64
	opLocalLoad32
	opLocalLoad8U
	opLocalStore64
	opLocalStore32
	opLocalStore8
	opLocalAddrLoad64
	opLocalAddrLoad8U
	opLocalAddrStore8
	opLocalAddConstSetI32
	opLocalAddConstTeeI32
	opLocalAddConstSetI64
	opLocalCopy
	opLocalSetConst

	// Local + const/local ALU superinstructions.
	opLocalGetI64ConstAdd
	opLocalGetI64ConstMul
	opLocalGetI32ConstAdd
	opLocalGetI32ConstShl
	opLocalAddI32
	opLocalAddI64
	opLocalMulI64
	opLocalAddF64
	opLocalMulF64

	// In-place top-of-stack + const ALU.
	opI64AddConst
	opI64MulConst
	opI64XorConst
	opI64ShlConst
	opI64ShrUConst
	opI32AddConst
	opI32SubConst
	opI32MulConst
	opI32AndConst
	opI32ShlConst
	opF64AddConst
	opF64MulConst

	// Fused compare + branch & TinyGo slice bounds checks.
	opLocalI32ConstGeUBrIf
	opLocalI32ConstGtUBrIf
	opLocalI32LtSBrIf
	opLocalI32NeBrIf
	opLocalI32GeUBrIf
	opLocalAddConstTeeGeUBrIf
	opLocalRangeCheckBrIfNot
	opI32LtSBrIf
	opI32LtUBrIf
	opI32NeBrIf
	opI32EqBrIf
	opI32GeSBrIf
	opI32GeUBrIf
	opI32GtSBrIf
	opI32LeSBrIf
	opI32EqzBrIf
	opI32LtSBrIfNot
	opI32GeSBrIfNot
	opI32NeBrIfNot
	opI32EqBrIfNot

	// Core variables, constants & control.
	opLocalGet
	opLocalSet
	opLocalTee
	opConst
	opDrop
	opSelect
	opBr
	opBrBack
	opBrIf
	opBrIfBack
	opBrIfNot
	opReturn
	opCall

	// Core hot memory loads/stores.
	opLoad32
	opLoad64
	opI32Load8U
	opStore32
	opStore64
	opStore8

	// Core hot scalar ALU.
	opI32Eqz
	opI32Eq
	opI32Ne
	opI32LtS
	opI32LtU
	opI32GtS
	opI32GtU
	opI32LeS
	opI32LeU
	opI32GeS
	opI32GeU
	opI32Add
	opI32Sub
	opI32Mul
	opI32And
	opI32Or
	opI32Xor
	opI32Shl
	opI32ShrS
	opI32ShrU
	opI64Add
	opI64Sub
	opI64Mul
	opF64Add
	opF64Sub
	opF64Mul
	opF64Div

	// Sentinel separating hot contiguous jump table from cold out-of-line ops.
	opHotSentinel

	// =========================================================================
	// COLD / INFREQUENT OPCODES (>= opHotSentinel, executed in execColdOp)
	// =========================================================================
	opUnreachable
	opBrUnwind
	opBrIfUnwind
	opBrTable
	opCallHost
	opCallIndirect
	opFuelCheck
	opGlobalGet
	opGlobalSet

	// Less-common memory & bulk memory ops.
	opI32Load8S
	opI32Load16S
	opI32Load16U
	opI64Load8S
	opI64Load8U
	opI64Load16S
	opI64Load16U
	opI64Load32S
	opI64Load32U
	opStore16
	opMemorySize
	opMemoryGrow
	opMemoryCopy
	opMemoryFill
	opMemoryInit
	opDataDrop

	// i64 comparisons & remaining i32/i64 arithmetic.
	opI64Eqz
	opI64Eq
	opI64Ne
	opI64LtS
	opI64LtU
	opI64GtS
	opI64GtU
	opI64LeS
	opI64LeU
	opI64GeS
	opI64GeU
	opI32Clz
	opI32Ctz
	opI32Popcnt
	opI32DivS
	opI32DivU
	opI32RemS
	opI32RemU
	opI32Rotl
	opI32Rotr
	opI32Extend8S
	opI32Extend16S
	opI64Clz
	opI64Ctz
	opI64Popcnt
	opI64DivS
	opI64DivU
	opI64RemS
	opI64RemU
	opI64And
	opI64Or
	opI64Xor
	opI64Shl
	opI64ShrS
	opI64ShrU
	opI64Rotl
	opI64Rotr
	opI64Extend8S
	opI64Extend16S
	opI64Extend32S

	// f32 comparisons & arithmetic.
	opF32Eq
	opF32Ne
	opF32Lt
	opF32Gt
	opF32Le
	opF32Ge
	opF32Abs
	opF32Neg
	opF32Ceil
	opF32Floor
	opF32Trunc
	opF32Nearest
	opF32Sqrt
	opF32Add
	opF32Sub
	opF32Mul
	opF32Div
	opF32Min
	opF32Max
	opF32Copysign

	// f64 comparisons & remaining f64 ops.
	opF64Eq
	opF64Ne
	opF64Lt
	opF64Gt
	opF64Le
	opF64Ge
	opF64Abs
	opF64Neg
	opF64Ceil
	opF64Floor
	opF64Trunc
	opF64Nearest
	opF64Sqrt
	opF64Min
	opF64Max
	opF64Copysign

	// Conversions & truncations.
	opI32WrapI64
	opI32TruncF32S
	opI32TruncF32U
	opI32TruncF64S
	opI32TruncF64U
	opI64ExtendI32S
	opI64ExtendI32U
	opI64TruncF32S
	opI64TruncF32U
	opI64TruncF64S
	opI64TruncF64U
	opF32ConvertI32S
	opF32ConvertI32U
	opF32ConvertI64S
	opF32ConvertI64U
	opF32DemoteF64
	opF64ConvertI32S
	opF64ConvertI32U
	opF64ConvertI64S
	opF64ConvertI64U
	opF64PromoteF32

	// Non-trapping saturating float-to-int truncations (0xFC 0x00..0x07).
	opI32TruncSatF32S
	opI32TruncSatF32U
	opI32TruncSatF64S
	opI32TruncSatF64U
	opI64TruncSatF32S
	opI64TruncSatF32U
	opI64TruncSatF64S
	opI64TruncSatF64U
)

// instr is a compact 16-byte pointer-free flat-IR instruction.
// Four instructions fit in one 64-byte cache line and require zero GC scanning.
type instr struct {
	op  opcode
	a   uint16
	b   uint32
	imm uint64
}

// brTarget is a pre-resolved br_table jump entry (8 bytes, zero pointers).
type brTarget struct {
	pc   uint32
	keep uint16
	drop uint16
}

// compiledFunc holds the validated, flat-IR compiled code for one WASM function.
type compiledFunc struct {
	typeIdx    uint32
	numParams  uint16
	numLocals  uint16 // Total locals INCLUDING params.
	numResults uint16
	maxStack   uint16 // Peak operand stack depth above locals.
	entryFuel  uint64 // Fuel charged once on function entry.
	isHost     bool
	hostIdx    uint32
	code       []instr
	brTables   []brTarget
}
