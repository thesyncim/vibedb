//go:build !nowasm

package wasmext

import (
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"sort"
	"strings"
	"sync/atomic"
	"time"

	"github.com/tetratelabs/wazero"
	"github.com/tetratelabs/wazero/api"
	"github.com/tetratelabs/wazero/sys"
	"github.com/thesyncim/vibedb/internal/bytemap"
)

// Module is an immutable, JIT-compiled WebAssembly 2.0 (+128-bit SIMD) module
// backed by wazero's native machine-code compiler on amd64/arm64 (and automatic
// interpreter fallback on 386/unsupported architectures).
type Module struct {
	cfg         Config
	closed      atomic.Bool
	rt          wazero.Runtime
	compiled    wazero.CompiledModule
	wasi        *wasiRegistry
	exportNames []string
	funcHandles *bytemap.Table[FuncHandle]
	hasInit     bool
	initSlot    uint32
}

// Compile validates and JIT-compiles raw WebAssembly binary bytes into an
// immutable Module with sandboxed WASI, native archsimd host intrinsics, hard
// linear-memory page caps, and deterministic context cancellation support.
func Compile(ctx context.Context, wasmBytes []byte, cfg Config) (*Module, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	cfg = cfg.normalized()

	var rcfg wazero.RuntimeConfig
	if cfg.ForceInterpreter {
		rcfg = wazero.NewRuntimeConfigInterpreter()
	} else {
		rcfg = wazero.NewRuntimeConfig()
	}
	rcfg = rcfg.
		WithCoreFeatures(api.CoreFeaturesV2).
		WithMemoryLimitPages(cfg.MaxMemoryPages).
		WithCloseOnContextDone(cfg.EnableCancellation).
		WithDebugInfoEnabled(false)

	rt := wazero.NewRuntimeWithConfig(ctx, rcfg)
	ok := false
	defer func() {
		if !ok {
			_ = rt.Close(context.Background())
		}
	}()

	var wasiReg *wasiRegistry
	if !cfg.DisableWASI {
		wasiReg = newWASIRegistry(cfg)
		if err := wasiReg.register(ctx, rt); err != nil {
			return nil, fmt.Errorf("wasmext: register wasi sandbox: %w", err)
		}
	}

	if !cfg.DisableHostSIMD {
		if err := registerHostSIMDModule(ctx, rt); err != nil {
			return nil, fmt.Errorf("wasmext: register host simd: %w", err)
		}
	}

	// Register custom user host imports grouped by module name.
	if len(cfg.HostImports) > 0 {
		sorted := slices.Clone(cfg.HostImports)
		slices.SortStableFunc(sorted, func(a, b HostImport) int {
			return strings.Compare(a.Module, b.Module)
		})
		for i := 0; i < len(sorted); {
			modName := sorted[i].Module
			j := i + 1
			for j < len(sorted) && sorted[j].Module == modName {
				j++
			}
			hb := rt.NewHostModuleBuilder(modName)
			for _, hi := range sorted[i:j] {
				fn := hi.Fn
				hb.NewFunctionBuilder().
					WithGoModuleFunction(api.GoModuleFunc(fn), hi.Params, hi.Results).
					Export(hi.Name)
			}
			if _, err := hb.Instantiate(ctx); err != nil {
				return nil, fmt.Errorf("wasmext: register host module %q: %w", modName, err)
			}
			i = j
		}
	}

	compiled, err := rt.CompileModule(ctx, wasmBytes)
	if err != nil {
		if strings.Contains(err.Error(), "over limit of") {
			return nil, fmt.Errorf("%w: %v", ErrMemoryLimitExceeded, err)
		}
		return nil, fmt.Errorf("wasmext: compile module: %w", err)
	}

	// Enforce memory min-pages limit explicitly at compile time so oversized
	// modules fail fast with ErrMemoryLimitExceeded.
	for _, memDef := range compiled.ExportedMemories() {
		if memDef.Min() > cfg.MaxMemoryPages {
			return nil, fmt.Errorf("%w: module requires %d pages, limit is %d", ErrMemoryLimitExceeded, memDef.Min(), cfg.MaxMemoryPages)
		}
	}

	// Build deterministic O(1) slot table for all exported functions.
	expFuncs := compiled.ExportedFunctions()
	names := make([]string, 0, len(expFuncs))
	for name := range expFuncs {
		names = append(names, name)
	}
	sort.Strings(names)

	handles := bytemap.NewTable[FuncHandle](len(names))
	hasInit := false
	var initSlot uint32
	for i, name := range names {
		def := expFuncs[name]
		h := FuncHandle{
			slot:      uint32(i),
			numParams: uint16(len(def.ParamTypes())),
			numResult: uint16(len(def.ResultTypes())),
			valid:     true,
		}
		handles.PutString(name, h)
		if name == "_initialize" && h.numParams == 0 && h.numResult == 0 {
			hasInit = true
			initSlot = h.slot
		}
	}

	ok = true
	return &Module{
		cfg:         cfg,
		rt:          rt,
		compiled:    compiled,
		wasi:        wasiReg,
		exportNames: names,
		funcHandles: handles,
		hasInit:     hasInit,
		initSlot:    initSlot,
	}, nil
}

// ResolveFunc resolves an exported function name to an O(1) FuncHandle.
func (m *Module) ResolveFunc(name string) (FuncHandle, error) {
	if m.closed.Load() {
		return FuncHandle{}, ErrModuleClosed
	}
	h, ok := m.funcHandles.GetString(name)
	if !ok {
		return FuncHandle{}, fmt.Errorf("%w: %s", ErrExportNotFound, name)
	}
	return h, nil
}

// ExportNames returns a sorted copy of exported function names.
func (m *Module) ExportNames() []string {
	if m.closed.Load() {
		return nil
	}
	out := make([]string, len(m.exportNames))
	copy(out, m.exportNames)
	return out
}

// Close tears down the wazero runtime, immediately unloading compiled JIT code
// and releasing all associated linear memory.
func (m *Module) Close(ctx context.Context) error {
	if m.closed.Swap(true) {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	err := m.rt.Close(ctx)
	if m.wasi != nil {
		m.wasi.clear()
	}
	return err
}

// Closed reports whether Close has been called on m.
func (m *Module) Closed() bool {
	return m.closed.Load()
}

// Instance is a single isolated, pre-allocated WebAssembly execution sandbox.
// Instances are NOT safe for concurrent use by multiple goroutines; use
// InstancePool or BatchRunner for safe zero-alloc concurrent execution.
type Instance struct {
	mod       *Module
	wasmMod   api.Module
	mem       api.Memory
	funcs     []api.Function // Indexed directly by FuncHandle.slot (0-alloc O(1) dispatch).
	wasiState *wasiInstanceState
	callStack [16]uint64 // Embedded stack reused by CallWithStack (0 B/op, 0 allocs/op!).
	pool      *InstancePool
	poolSlot  int
	inPool    atomic.Bool
	poisoned  bool
	closed    bool

	// Cached Columnar Batch ABI scratch metadata (populated once per instance).
	batchInit  bool
	scratchPtr uint32
	scratchCap uint32
}

// NewInstance instantiates a fresh isolated WebAssembly Instance from m.
func (m *Module) NewInstance(ctx context.Context) (*Instance, error) {
	if m.closed.Load() {
		return nil, ErrModuleClosed
	}
	if ctx == nil {
		ctx = context.Background()
	}

	// Instantiate anonymously without auto-running _start so we attach per-instance
	// WASI state first and explicitly invoke WASI reactor _initialize if exported.
	modCfg := wazero.NewModuleConfig().
		WithName("").
		WithStartFunctions()

	wasmMod, err := m.rt.InstantiateModule(ctx, m.compiled, modCfg)
	if err != nil {
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			return nil, classifyWazeroError(ctx, err)
		}
		return nil, fmt.Errorf("wasmext: instantiate: %w", err)
	}

	inst := &Instance{
		mod:     m,
		wasmMod: wasmMod,
		mem:     wasmMod.Memory(),
		funcs:   make([]api.Function, len(m.exportNames)),
	}
	for i, name := range m.exportNames {
		inst.funcs[i] = wasmMod.ExportedFunction(name)
	}

	if m.wasi != nil {
		seed := m.cfg.DeterministicSeed
		if seed == 0 {
			seed = 0x243f6a8885a308d3
		}
		inst.wasiState = &wasiInstanceState{
			logBuf:    make([]byte, 0, m.cfg.MaxLogBytes),
			startTime: time.Now(),
			rngState:  seed,
		}
		m.wasi.attach(wasmMod, inst.wasiState)
	}

	// Run WASI reactor `_initialize` once if exported (e.g., TinyGo -buildmode=c-shared).
	if m.hasInit {
		fn := inst.funcs[m.initSlot]
		if fn != nil {
			if err := fn.CallWithStack(ctx, inst.callStack[:0]); err != nil {
				inst.Close(context.Background())
				return nil, classifyWazeroError(ctx, err)
			}
		}
	}

	return inst, nil
}

// Close immediately closes the underlying wazero module instance and releases
// 100% of its linear memory.
func (inst *Instance) Close(ctx context.Context) {
	if inst == nil || inst.closed {
		return
	}
	inst.closed = true
	if inst.mod.wasi != nil && inst.wasmMod != nil {
		inst.mod.wasi.detach(inst.wasmMod)
	}
	if inst.wasmMod != nil {
		if ctx == nil {
			ctx = context.Background()
		}
		_ = inst.wasmMod.Close(ctx)
		inst.wasmMod = nil
	}
	inst.mem = nil
	inst.funcs = nil
	inst.wasiState = nil
	inst.batchInit = false
	inst.scratchPtr = 0
	inst.scratchCap = 0
	inst.poisoned = true
}

// Poisoned reports whether the instance trapped or was canceled/closed.
func (inst *Instance) Poisoned() bool {
	return inst.poisoned || inst.closed || (inst.wasmMod != nil && inst.wasmMod.IsClosed())
}

// Memory returns the underlying wazero api.Memory for zero-copy reads/writes.
func (inst *Instance) Memory() api.Memory { return inst.mem }

// MemoryPages returns the current linear memory size in 64 KiB pages.
func (inst *Instance) MemoryPages() uint32 {
	if inst.mem == nil {
		return 0
	}
	pages, _ := inst.mem.Grow(0)
	return pages
}

// Logs returns diagnostic bytes written to WASI stdout/stderr on this instance.
func (inst *Instance) Logs() []byte {
	if inst.wasiState == nil {
		return nil
	}
	return inst.wasiState.logBuf
}

// ClearLogs resets the diagnostic log buffer length to zero without reallocating.
func (inst *Instance) ClearLogs() {
	if inst.wasiState != nil {
		inst.wasiState.logBuf = inst.wasiState.logBuf[:0]
	}
}

// ResolveFunc resolves an exported function handle on the underlying module.
func (inst *Instance) ResolveFunc(name string) (FuncHandle, error) {
	if inst.closed {
		return FuncHandle{}, ErrInstanceClosed
	}
	return inst.mod.ResolveFunc(name)
}

func (inst *Instance) resolveFast(fn FuncHandle) (api.Function, error) {
	if inst.closed {
		return nil, ErrInstanceClosed
	}
	if inst.mod.closed.Load() {
		return nil, ErrModuleClosed
	}
	if inst.poisoned || (inst.wasmMod != nil && inst.wasmMod.IsClosed()) {
		inst.poisoned = true
		return nil, ErrInstancePoisoned
	}
	if !fn.valid || int(fn.slot) >= len(inst.funcs) {
		return nil, ErrExportNotFound
	}
	f := inst.funcs[fn.slot]
	if f == nil {
		return nil, ErrExportNotFound
	}
	return f, nil
}

// CallWithStack invokes fn directly using caller-owned stack slice (0 B/op, 0 allocs/op).
func (inst *Instance) CallWithStack(ctx context.Context, fn FuncHandle, stack []uint64) error {
	f, err := inst.resolveFast(fn)
	if err != nil {
		return err
	}
	if ctx != nil && ctx.Err() != nil {
		return classifyWazeroError(ctx, ctx.Err())
	}
	if err := f.CallWithStack(ctx, stack); err != nil {
		inst.poisoned = true
		return classifyWazeroError(ctx, err)
	}
	return nil
}

// Call0 invokes a () -> () function with 0 B/op, 0 allocs/op.
func (inst *Instance) Call0(ctx context.Context, fn FuncHandle) error {
	return inst.CallWithStack(ctx, fn, inst.callStack[:0])
}

// CallRetI32 invokes a () -> i32 function with 0 B/op, 0 allocs/op.
func (inst *Instance) CallRetI32(ctx context.Context, fn FuncHandle) (int32, error) {
	if err := inst.CallWithStack(ctx, fn, inst.callStack[:1]); err != nil {
		return 0, err
	}
	return int32(inst.callStack[0]), nil
}

// CallI32 invokes an (i32) -> i32 function with 0 B/op, 0 allocs/op.
func (inst *Instance) CallI32(ctx context.Context, fn FuncHandle, a0 int32) (int32, error) {
	inst.callStack[0] = uint64(uint32(a0))
	if err := inst.CallWithStack(ctx, fn, inst.callStack[:1]); err != nil {
		return 0, err
	}
	return int32(inst.callStack[0]), nil
}

// CallI32Void invokes an (i32) -> () function with 0 B/op, 0 allocs/op.
func (inst *Instance) CallI32Void(ctx context.Context, fn FuncHandle, a0 int32) error {
	inst.callStack[0] = uint64(uint32(a0))
	return inst.CallWithStack(ctx, fn, inst.callStack[:1])
}

// CallI32_2 invokes an (i32, i32) -> i32 function with 0 B/op, 0 allocs/op.
func (inst *Instance) CallI32_2(ctx context.Context, fn FuncHandle, a0, a1 int32) (int32, error) {
	inst.callStack[0] = uint64(uint32(a0))
	inst.callStack[1] = uint64(uint32(a1))
	if err := inst.CallWithStack(ctx, fn, inst.callStack[:2]); err != nil {
		return 0, err
	}
	return int32(inst.callStack[0]), nil
}

// CallI64 invokes an (i64) -> i64 function with 0 B/op, 0 allocs/op.
func (inst *Instance) CallI64(ctx context.Context, fn FuncHandle, a0 int64) (int64, error) {
	inst.callStack[0] = uint64(a0)
	if err := inst.CallWithStack(ctx, fn, inst.callStack[:1]); err != nil {
		return 0, err
	}
	return int64(inst.callStack[0]), nil
}

// CallF64 invokes an (f64) -> f64 function with 0 B/op, 0 allocs/op.
func (inst *Instance) CallF64(ctx context.Context, fn FuncHandle, a0 float64) (float64, error) {
	inst.callStack[0] = math.Float64bits(a0)
	if err := inst.CallWithStack(ctx, fn, inst.callStack[:1]); err != nil {
		return 0, err
	}
	return math.Float64frombits(inst.callStack[0]), nil
}

// CallI32_3 invokes an (i32, i32, i32) -> i32 function with 0 B/op, 0 allocs/op.
func (inst *Instance) CallI32_3(ctx context.Context, fn FuncHandle, a0, a1, a2 int32) (int32, error) {
	inst.callStack[0] = uint64(uint32(a0))
	inst.callStack[1] = uint64(uint32(a1))
	inst.callStack[2] = uint64(uint32(a2))
	if err := inst.CallWithStack(ctx, fn, inst.callStack[:3]); err != nil {
		return 0, err
	}
	return int32(inst.callStack[0]), nil
}

// CallF32_3 invokes an (i32, i32, i32) -> f32 function with 0 B/op, 0 allocs/op.
func (inst *Instance) CallF32_3(ctx context.Context, fn FuncHandle, a0, a1, a2 int32) (float32, error) {
	inst.callStack[0] = uint64(uint32(a0))
	inst.callStack[1] = uint64(uint32(a1))
	inst.callStack[2] = uint64(uint32(a2))
	if err := inst.CallWithStack(ctx, fn, inst.callStack[:3]); err != nil {
		return 0, err
	}
	return math.Float32frombits(uint32(inst.callStack[0])), nil
}

// CallI32_4 invokes an (i32, i32, i32, i32) -> i32 function with 0 B/op, 0 allocs/op.
func (inst *Instance) CallI32_4(ctx context.Context, fn FuncHandle, a0, a1, a2, a3 int32) (int32, error) {
	inst.callStack[0] = uint64(uint32(a0))
	inst.callStack[1] = uint64(uint32(a1))
	inst.callStack[2] = uint64(uint32(a2))
	inst.callStack[3] = uint64(uint32(a3))
	if err := inst.CallWithStack(ctx, fn, inst.callStack[:4]); err != nil {
		return 0, err
	}
	return int32(inst.callStack[0]), nil
}

// CallI32_6 invokes an (i32, i32, i32, i32, i32, i32) -> i32 function with 0 B/op, 0 allocs/op.
func (inst *Instance) CallI32_6(ctx context.Context, fn FuncHandle, a0, a1, a2, a3, a4, a5 int32) (int32, error) {
	inst.callStack[0] = uint64(uint32(a0))
	inst.callStack[1] = uint64(uint32(a1))
	inst.callStack[2] = uint64(uint32(a2))
	inst.callStack[3] = uint64(uint32(a3))
	inst.callStack[4] = uint64(uint32(a4))
	inst.callStack[5] = uint64(uint32(a5))
	if err := inst.CallWithStack(ctx, fn, inst.callStack[:6]); err != nil {
		return 0, err
	}
	return int32(inst.callStack[0]), nil
}

// CallStart runs a WASI command `_start` export, treating proc_exit(0) as nil.
func (inst *Instance) CallStart(ctx context.Context) error {
	fn, err := inst.ResolveFunc("_start")
	if err != nil {
		return err
	}
	err = inst.Call0(ctx, fn)
	if err != nil {
		var exitErr *sys.ExitError
		if errors.As(err, &exitErr) && exitErr.ExitCode() == 0 {
			return nil
		}
	}
	return err
}
