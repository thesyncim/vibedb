package wasmext

import "fmt"

// WebAssembly binary format constants.
const (
	PageSize = 65536 // 64 KiB per WebAssembly linear memory page.

	// Default survivability and resource limits.
	DefaultMaxMemoryPages uint32 = 64        // 4 MiB hard cap per instance.
	DefaultFuelLimit      uint64 = 1_000_000 // Default fuel units per invocation.
	DefaultMaxCallDepth   int    = 256       // Max nested WASM call frames.
	DefaultStackSlots     int    = 8192      // 64 KiB pre-allocated operand+local stack.
	DefaultMaxLogBytes    int    = 4096      // Bounded WASI stdout/stderr diagnostic buffer.
	DefaultMaxInstances   int    = 16        // Default instance pool capacity.

	// Absolute ceiling on linear memory pages so byte lengths fit safely in
	// signed 32-bit int on 32-bit architectures (16384 * 65536 = 1 GiB).
	HardMaxMemoryPages uint32 = 16384

	// Hard binary decoder caps to prevent OOM on hostile/corrupt .wasm files.
	maxDecodeTypes        = 16384
	maxDecodeImports      = 4096
	maxDecodeFuncs        = 32768
	maxDecodeParams       = 256
	maxDecodeResults      = 256
	maxDecodeLocals       = 32768
	maxDecodeGlobals      = 16384
	maxDecodeExports      = 16384
	maxDecodeElements     = 16384
	maxDecodeDataSegments = 16384
	maxDecodeTableElems   = 65536
	maxDecodeCodeBytes    = 32 * 1024 * 1024 // 32 MiB single function cap.
	maxDecodeDataBytes    = 64 * 1024 * 1024 // 64 MiB single data segment cap.
)

// ValType represents a WebAssembly 1.0 value type.
type ValType byte

const (
	ValI32 ValType = 0x7F
	ValI64 ValType = 0x7E
	ValF32 ValType = 0x7D
	ValF64 ValType = 0x7C
)

func (v ValType) Valid() bool {
	return v == ValI32 || v == ValI64 || v == ValF32 || v == ValF64
}

func (v ValType) String() string {
	switch v {
	case ValI32:
		return "i32"
	case ValI64:
		return "i64"
	case ValF32:
		return "f32"
	case ValF64:
		return "f64"
	default:
		return fmt.Sprintf("valtype(0x%02x)", byte(v))
	}
}

// SectionID identifies standard WebAssembly binary sections.
type SectionID byte

const (
	SectionCustom    SectionID = 0
	SectionType      SectionID = 1
	SectionImport    SectionID = 2
	SectionFunction  SectionID = 3
	SectionTable     SectionID = 4
	SectionMemory    SectionID = 5
	SectionGlobal    SectionID = 6
	SectionExport    SectionID = 7
	SectionStart     SectionID = 8
	SectionElement   SectionID = 9
	SectionCode      SectionID = 10
	SectionData      SectionID = 11
	SectionDataCount SectionID = 12
)

// ExternKind identifies the entity kind of an import or export.
type ExternKind byte

const (
	ExternFunc   ExternKind = 0x00
	ExternTable  ExternKind = 0x01
	ExternMemory ExternKind = 0x02
	ExternGlobal ExternKind = 0x03
)

// FuncType describes a WebAssembly function signature.
type FuncType struct {
	Params  []ValType
	Results []ValType
}

// Equal reports whether two function signatures have identical parameter and
// result types.
func (ft FuncType) Equal(other FuncType) bool {
	if len(ft.Params) != len(other.Params) || len(ft.Results) != len(other.Results) {
		return false
	}
	for i := range ft.Params {
		if ft.Params[i] != other.Params[i] {
			return false
		}
	}
	for i := range ft.Results {
		if ft.Results[i] != other.Results[i] {
			return false
		}
	}
	return true
}

// Limits describes WebAssembly table or memory bounds.
type Limits struct {
	Min    uint32
	Max    uint32
	HasMax bool
}

// TableType describes a funcref table.
type TableType struct {
	ElemType byte
	Limits   Limits
}

// MemoryType describes linear memory bounds in 64 KiB pages.
type MemoryType struct {
	Limits Limits
}

// GlobalType describes a global variable's type and mutability.
type GlobalType struct {
	ValType ValType
	Mutable bool
}

// ImportDesc describes a single module import entry.
type ImportDesc struct {
	Module     string
	Name       string
	Kind       ExternKind
	TypeIdx    uint32
	TableType  TableType
	MemoryType MemoryType
	GlobalType GlobalType
}

// ExportDesc describes a single module export entry.
type ExportDesc struct {
	Name  string
	Kind  ExternKind
	Index uint32
}

// constExpr represents a validated WebAssembly constant expression used in
// global initializers and active element/data segment offsets.
type constExpr struct {
	op       byte // 0x41 i32.const, 0x42 i64.const, 0x43 f32.const, 0x44 f64.const, 0x23 global.get
	val      uint64
	globalID uint32
}

type globalDef struct {
	typ  GlobalType
	init constExpr
}

type elemSegment struct {
	passive  bool
	tableIdx uint32
	offset   constExpr
	funcIdxs []uint32
}

type dataSegment struct {
	passive bool
	memIdx  uint32
	offset  constExpr
	data    []byte
}

type localGroup struct {
	count uint32
	typ   ValType
}

type funcBody struct {
	locals []localGroup
	code   []byte // Raw bytecode excluding local declarations, including trailing 0x0B end.
}

// parsedModule holds the decoded sections of a WebAssembly binary prior to
// flat-IR compilation.
type parsedModule struct {
	types         []FuncType
	imports       []ImportDesc
	funcTypeIdxs  []uint32
	tables        []TableType
	memories      []MemoryType
	globals       []globalDef
	exports       []ExportDesc
	hasStart      bool
	startFuncIdx  uint32
	elements      []elemSegment
	hasDataCount  bool
	dataCount     uint32
	codes         []funcBody
	data          []dataSegment
	importedFuncs int
}

// HostFunc is a zero-allocation host callback invoked from WASM guest code.
// args holds len(Params) raw 64-bit register slots and results holds
// len(Results) raw 64-bit slots to populate.
type HostFunc func(inst *Instance, args []uint64, results []uint64) error

// HostImport binds a typed host function to a (Module, Name) import pair.
type HostImport struct {
	Module string
	Name   string
	Type   FuncType
	Fn     HostFunc
}

// Config configures compilation, sandboxing, fuel metering, and WASI behavior.
type Config struct {
	// MaxMemoryPages enforces a hard ceiling on linear memory (in 64 KiB pages)
	// at both instantiation and memory.grow. Defaults to DefaultMaxMemoryPages (64 = 4 MiB).
	MaxMemoryPages uint32

	// FuelLimit is the default per-call execution fuel budget.
	// Zero uses DefaultFuelLimit (1,000,000).
	FuelLimit uint64

	// MaxCallDepth caps nested WASM function call frames.
	// Zero uses DefaultMaxCallDepth (256).
	MaxCallDepth int

	// StackSlots sets the pre-allocated operand+local uint64 slot count per instance.
	// Zero uses DefaultStackSlots (8192).
	StackSlots int

	// MaxLogBytes caps the per-instance WASI stdout/stderr diagnostic ring buffer.
	// Zero uses DefaultMaxLogBytes (4096).
	MaxLogBytes int

	// DisableWASI disables automatic registration of the sandboxed
	// wasi_snapshot_preview1 host stubs.
	DisableWASI bool

	// DeterministicSeed, when non-zero, makes WASI random_get deterministic
	// using a fast SplitMix64 PRNG seeded with this value (zero-alloc, reproducible).
	// When zero, random_get uses crypto/rand.
	DeterministicSeed uint64

	// ClockNowNanos optionally overrides WASI clock_time_get for deterministic tests.
	ClockNowNanos func(clockID uint32) uint64

	// HostImports registers custom host callbacks that override or extend WASI stubs.
	HostImports []HostImport

	// DisableFusion disables peephole superinstruction fusion (useful for
	// differential validation against unfused execution).
	DisableFusion bool
}

func (c Config) normalized() Config {
	out := c
	if out.MaxMemoryPages == 0 {
		out.MaxMemoryPages = DefaultMaxMemoryPages
	}
	if out.MaxMemoryPages > HardMaxMemoryPages {
		out.MaxMemoryPages = HardMaxMemoryPages
	}
	if out.FuelLimit == 0 {
		out.FuelLimit = DefaultFuelLimit
	}
	if out.MaxCallDepth <= 0 {
		out.MaxCallDepth = DefaultMaxCallDepth
	}
	if out.StackSlots <= 0 {
		out.StackSlots = DefaultStackSlots
	}
	if out.MaxLogBytes <= 0 {
		out.MaxLogBytes = DefaultMaxLogBytes
	}
	return out
}

// FuncHandle is an O(1), pointer-free handle to an exported WebAssembly function
// obtained via Module.ResolveFunc or Instance.ResolveFunc.
type FuncHandle struct {
	funcIdx   uint32
	numParams uint16
	numResult uint16
	valid     bool
}

// Valid reports whether the handle refers to a resolved function.
func (h FuncHandle) Valid() bool { return h.valid }

// NumParams returns the parameter count of the referenced function.
func (h FuncHandle) NumParams() int { return int(h.numParams) }

// NumResults returns the result count of the referenced function.
func (h FuncHandle) NumResults() int { return int(h.numResult) }
