package wasmext

import (
	"fmt"
	"sync/atomic"
)

const invalidFuncIdx = ^uint32(0)

// Module is an immutable, validated, flat-IR compiled WebAssembly module.
// Multiple Instances (or an InstancePool) may be instantiated concurrently
// from a single compiled Module.
type Module struct {
	cfg          Config
	closed       atomic.Bool
	types        []FuncType
	funcs        []compiledFunc
	hostFuncs    []HostFunc
	hasMemory    bool
	memLimits    Limits
	hasTable     bool
	tableLimits  Limits
	globalTypes  []GlobalType
	globalInits  []uint64
	elements     []elemSegment
	data         []dataSegment
	hasStart     bool
	startFuncIdx uint32
	exports      map[string]ExportDesc
	funcExports  map[string]FuncHandle
	initFunc     FuncHandle // Optional WASI reactor `_initialize`.
	hasInitFunc  bool
}

// Compile decodes, validates, links against WASI/custom host imports, and
// compiles raw WebAssembly binary bytes into an immutable flat-IR Module.
func Compile(wasmBytes []byte, cfg Config) (*Module, error) {
	cfg = cfg.normalized()

	pm, err := decodeModule(wasmBytes)
	if err != nil {
		return nil, err
	}

	// Build custom host import lookup map.
	customHost := make(map[string]HostImport, len(cfg.HostImports))
	for _, hi := range cfg.HostImports {
		customHost[hi.Module+"\x00"+hi.Name] = hi
	}

	m := &Module{
		cfg:         cfg,
		types:       pm.types,
		exports:     make(map[string]ExportDesc, len(pm.exports)),
		funcExports: make(map[string]FuncHandle, len(pm.exports)),
	}

	// Resolve imports.
	var allFuncTypes []uint32
	var hostFuncs []HostFunc
	hostMap := make(map[uint32]uint32)
	var allGlobalTypes []GlobalType

	for _, imp := range pm.imports {
		switch imp.Kind {
		case ExternFunc:
			if int(imp.TypeIdx) >= len(pm.types) {
				return nil, &ValidationError{Message: fmt.Sprintf("import %s.%s type index %d out of range", imp.Module, imp.Name, imp.TypeIdx)}
			}
			wantSig := pm.types[imp.TypeIdx]
			var hi HostImport
			var found bool
			if h, ok := customHost[imp.Module+"\x00"+imp.Name]; ok {
				hi, found = h, true
			} else if !cfg.DisableWASI && imp.Module == wasiModuleName {
				hi, found = lookupWASIImport(imp.Name)
			}
			if !found {
				return nil, &LinkError{Module: imp.Module, Name: imp.Name, Message: "unresolved function import"}
			}
			if !hi.Type.Equal(wantSig) {
				return nil, &LinkError{
					Module:  imp.Module,
					Name:    imp.Name,
					Message: fmt.Sprintf("signature mismatch: host %v != module %v", hi.Type, wantSig),
				}
			}
			funcIdx := uint32(len(allFuncTypes))
			hostIdx := uint32(len(hostFuncs))
			allFuncTypes = append(allFuncTypes, imp.TypeIdx)
			hostFuncs = append(hostFuncs, hi.Fn)
			hostMap[funcIdx] = hostIdx
		default:
			return nil, &LinkError{Module: imp.Module, Name: imp.Name, Message: fmt.Sprintf("unsupported import kind %d", imp.Kind)}
		}
	}

	// Validate defined function type indices.
	for i, tidx := range pm.funcTypeIdxs {
		if int(tidx) >= len(pm.types) {
			return nil, &ValidationError{FuncIdx: uint32(pm.importedFuncs + i), Message: fmt.Sprintf("function type index %d out of range", tidx)}
		}
		allFuncTypes = append(allFuncTypes, tidx)
	}

	// Validate memory limits against hard survivability cap.
	if len(pm.memories) > 0 {
		m.hasMemory = true
		m.memLimits = pm.memories[0].Limits
		if m.memLimits.Min > cfg.MaxMemoryPages {
			return nil, fmt.Errorf("%w: module requires %d pages, limit is %d", ErrMemoryLimitExceeded, m.memLimits.Min, cfg.MaxMemoryPages)
		}
	}

	// Validate table limits.
	if len(pm.tables) > 0 {
		m.hasTable = true
		m.tableLimits = pm.tables[0].Limits
	}

	// Validate & evaluate globals.
	m.globalInits = make([]uint64, len(pm.globals))
	for i, g := range pm.globals {
		val, err := evalConstExpr(g.init, g.typ.ValType, allGlobalTypes, m.globalInits)
		if err != nil {
			return nil, &ValidationError{Message: fmt.Sprintf("global %d init: %v", i, err)}
		}
		allGlobalTypes = append(allGlobalTypes, g.typ)
		m.globalInits[i] = val
	}
	m.globalTypes = allGlobalTypes

	// Validate element segments.
	totalFuncs := uint32(len(allFuncTypes))
	for i, seg := range pm.elements {
		if !seg.passive {
			if !m.hasTable || seg.tableIdx != 0 {
				return nil, &ValidationError{Message: fmt.Sprintf("element segment %d references missing table %d", i, seg.tableIdx)}
			}
			if _, err := evalConstExpr(seg.offset, ValI32, allGlobalTypes, m.globalInits); err != nil {
				return nil, &ValidationError{Message: fmt.Sprintf("element segment %d offset: %v", i, err)}
			}
		}
		for _, fidx := range seg.funcIdxs {
			if fidx >= totalFuncs {
				return nil, &ValidationError{Message: fmt.Sprintf("element segment %d function index %d out of range", i, fidx)}
			}
		}
	}
	m.elements = pm.elements

	// Validate data segments.
	for i, seg := range pm.data {
		if !seg.passive {
			if !m.hasMemory || seg.memIdx != 0 {
				return nil, &ValidationError{Message: fmt.Sprintf("data segment %d references missing memory %d", i, seg.memIdx)}
			}
			if _, err := evalConstExpr(seg.offset, ValI32, allGlobalTypes, m.globalInits); err != nil {
				return nil, &ValidationError{Message: fmt.Sprintf("data segment %d offset: %v", i, err)}
			}
		}
	}
	m.data = pm.data

	// Validate start function.
	if pm.hasStart {
		if pm.startFuncIdx >= totalFuncs {
			return nil, &ValidationError{Message: fmt.Sprintf("start function index %d out of range", pm.startFuncIdx)}
		}
		ft := pm.types[allFuncTypes[pm.startFuncIdx]]
		if len(ft.Params) != 0 || len(ft.Results) != 0 {
			return nil, &ValidationError{FuncIdx: pm.startFuncIdx, Message: "start function must have signature () -> ()"}
		}
		m.hasStart = true
		m.startFuncIdx = pm.startFuncIdx
	}

	// Build compiled functions table (imported stubs first, then defined functions).
	m.hostFuncs = hostFuncs
	m.funcs = make([]compiledFunc, len(allFuncTypes))
	for fidx := 0; fidx < pm.importedFuncs; fidx++ {
		tidx := allFuncTypes[fidx]
		ft := pm.types[tidx]
		m.funcs[fidx] = compiledFunc{
			typeIdx:    tidx,
			numParams:  uint16(len(ft.Params)),
			numResults: uint16(len(ft.Results)),
			isHost:     true,
			hostIdx:    hostMap[uint32(fidx)],
		}
	}

	for i, body := range pm.codes {
		fidx := uint32(pm.importedFuncs + i)
		tidx := allFuncTypes[fidx]
		ft := pm.types[tidx]
		fc := funcCompiler{
			mod:           pm,
			allFuncTypes:  allFuncTypes,
			allGlobalType: allGlobalTypes,
			hasMem:        m.hasMemory,
			hasTable:      m.hasTable,
			funcIdx:       fidx,
			hostMap:       hostMap,
		}
		compiled, err := fc.compile(body, ft, cfg.DisableFusion)
		if err != nil {
			return nil, err
		}
		compiled.typeIdx = tidx
		m.funcs[fidx] = compiled
	}

	// Validate exports and pre-resolve function handles.
	for _, exp := range pm.exports {
		switch exp.Kind {
		case ExternFunc:
			if exp.Index >= totalFuncs {
				return nil, &ValidationError{Message: fmt.Sprintf("export %q func index %d out of range", exp.Name, exp.Index)}
			}
			fn := m.funcs[exp.Index]
			h := FuncHandle{
				funcIdx:   exp.Index,
				numParams: fn.numParams,
				numResult: fn.numResults,
				valid:     true,
			}
			m.funcExports[exp.Name] = h
			if exp.Name == "_initialize" && fn.numParams == 0 && fn.numResults == 0 {
				m.initFunc = h
				m.hasInitFunc = true
			}
		case ExternTable:
			if !m.hasTable || exp.Index != 0 {
				return nil, &ValidationError{Message: fmt.Sprintf("export %q table index %d out of range", exp.Name, exp.Index)}
			}
		case ExternMemory:
			if !m.hasMemory || exp.Index != 0 {
				return nil, &ValidationError{Message: fmt.Sprintf("export %q memory index %d out of range", exp.Name, exp.Index)}
			}
		case ExternGlobal:
			if int(exp.Index) >= len(m.globalTypes) {
				return nil, &ValidationError{Message: fmt.Sprintf("export %q global index %d out of range", exp.Name, exp.Index)}
			}
		}
		m.exports[exp.Name] = exp
	}

	return m, nil
}

func evalConstExpr(ce constExpr, want ValType, globals []GlobalType, globalVals []uint64) (uint64, error) {
	switch ce.op {
	case 0x41:
		if want != ValI32 {
			return 0, fmt.Errorf("const expr type i32 != expected %s", want)
		}
		return ce.val, nil
	case 0x42:
		if want != ValI64 {
			return 0, fmt.Errorf("const expr type i64 != expected %s", want)
		}
		return ce.val, nil
	case 0x43:
		if want != ValF32 {
			return 0, fmt.Errorf("const expr type f32 != expected %s", want)
		}
		return ce.val, nil
	case 0x44:
		if want != ValF64 {
			return 0, fmt.Errorf("const expr type f64 != expected %s", want)
		}
		return ce.val, nil
	case 0x23:
		if int(ce.globalID) >= len(globals) {
			return 0, fmt.Errorf("global.get %d out of range", ce.globalID)
		}
		if globals[ce.globalID].Mutable {
			return 0, fmt.Errorf("constant expression cannot read mutable global %d", ce.globalID)
		}
		if globals[ce.globalID].ValType != want {
			return 0, fmt.Errorf("global.get type %s != expected %s", globals[ce.globalID].ValType, want)
		}
		return globalVals[ce.globalID], nil
	default:
		return 0, fmt.Errorf("invalid const expr opcode 0x%02x", ce.op)
	}
}

// ResolveFunc resolves an exported function name to an O(1) FuncHandle.
func (m *Module) ResolveFunc(name string) (FuncHandle, error) {
	if m.closed.Load() {
		return FuncHandle{}, ErrModuleClosed
	}
	h, ok := m.funcExports[name]
	if !ok {
		return FuncHandle{}, fmt.Errorf("%w: %s", ErrExportNotFound, name)
	}
	return h, nil
}

// FuncType returns the signature of a resolved function handle.
func (m *Module) FuncType(h FuncHandle) (FuncType, bool) {
	if !h.valid || m.closed.Load() || int(h.funcIdx) >= len(m.funcs) {
		return FuncType{}, false
	}
	return m.types[m.funcs[h.funcIdx].typeIdx], true
}

// Exports returns a snapshot slice of all module exports.
func (m *Module) Exports() []ExportDesc {
	if m.closed.Load() {
		return nil
	}
	out := make([]ExportDesc, 0, len(m.exports))
	for _, e := range m.exports {
		out = append(out, e)
	}
	return out
}

// Close marks the module closed and releases compiled bytecode and segment
// backing slices for immediate GC reclamation.
func (m *Module) Close() {
	if m.closed.Swap(true) {
		return
	}
	m.funcs = nil
	m.hostFuncs = nil
	m.data = nil
	m.elements = nil
	m.exports = nil
	m.funcExports = nil
}

// Closed reports whether Close has been called.
func (m *Module) Closed() bool {
	return m.closed.Load()
}
