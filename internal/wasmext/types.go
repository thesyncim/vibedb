//go:build !nowasm

package wasmext

import (
	"context"

	"github.com/tetratelabs/wazero/api"
)

// WebAssembly linear memory and runtime defaults.
const (
	PageSize = 65536 // 64 KiB per WebAssembly linear memory page.

	// Default survivability and resource limits.
	DefaultMaxMemoryPages uint32 = 64   // 4 MiB hard cap per instance.
	DefaultMaxLogBytes    int    = 4096 // Bounded WASI stdout/stderr diagnostic ring per instance.
	DefaultMaxInstances   int    = 16   // Default instance pool capacity.

	// Absolute ceiling on linear memory pages so byte lengths fit safely in
	// signed 32-bit int on 32-bit architectures (16384 * 65536 = 1 GiB).
	HardMaxMemoryPages uint32 = 16384
)

// ValType aliases wazero's WebAssembly 2.0 value types (including 128-bit SIMD v128).
type ValType = api.ValueType

const (
	ValI32  ValType = api.ValueTypeI32
	ValI64  ValType = api.ValueTypeI64
	ValF32  ValType = api.ValueTypeF32
	ValF64  ValType = api.ValueTypeF64
	ValV128 ValType = 0x7B
)

// HostFunc is a zero-allocation host callback invoked from guest WASM code via
// wazero's GoModuleFunction ABI. Parameters arrive in stack[0:len(Params)],
// and results are written back to stack[0:len(Results)].
type HostFunc func(ctx context.Context, mod api.Module, stack []uint64)

// HostImport registers a custom typed host function on (Module, Name).
type HostImport struct {
	Module  string
	Name    string
	Params  []ValType
	Results []ValType
	Fn      HostFunc
}

// Config configures compilation, sandboxing, memory limits, cancellation, and WASI.
type Config struct {
	// MaxMemoryPages enforces a hard ceiling on linear memory (in 64 KiB pages)
	// at both instantiation and memory.grow. Defaults to DefaultMaxMemoryPages (64 = 4 MiB).
	MaxMemoryPages uint32

	// MaxLogBytes caps the per-instance WASI stdout/stderr diagnostic buffer.
	// Zero uses DefaultMaxLogBytes (4096).
	MaxLogBytes int

	// EnableCancellation enables wazero's WithCloseOnContextDone loop-check
	// instrumentation so infinite loops terminate deterministically when a
	// caller's context is canceled or reaches its deadline.
	//
	// Disabled by default (matching wazero's default) so warm invocations run
	// at 0 B/op, 0 allocs/op with unthrottled native JIT SIMD loops; enable for
	// untrusted guest code requiring mid-loop deadline preemption.
	EnableCancellation bool

	// DisableWASI disables automatic registration of the sandboxed
	// wasi_snapshot_preview1 host module.
	DisableWASI bool

	// DisableHostSIMD disables automatic registration of VibeDB's native
	// simd/archsimd host intrinsics module ("vibedb").
	DisableHostSIMD bool

	// DeterministicSeed, when non-zero, makes WASI random_get deterministic
	// using a fast zero-alloc SplitMix64 PRNG seeded with this value.
	// When zero, random_get uses crypto/rand.
	DeterministicSeed uint64

	// ClockNowNanos optionally overrides WASI clock_time_get for deterministic tests.
	ClockNowNanos func(clockID uint32) uint64

	// HostImports registers additional custom host functions.
	HostImports []HostImport

	// ForceInterpreter forces wazero's portable interpreter even on amd64/arm64
	// (useful for testing/benchmarking interpreter vs native JIT).
	ForceInterpreter bool
}

func (c Config) normalized() Config {
	out := c
	if out.MaxMemoryPages == 0 {
		out.MaxMemoryPages = DefaultMaxMemoryPages
	}
	if out.MaxMemoryPages > HardMaxMemoryPages {
		out.MaxMemoryPages = HardMaxMemoryPages
	}
	if out.MaxLogBytes <= 0 {
		out.MaxLogBytes = DefaultMaxLogBytes
	}
	return out
}

// FuncHandle is an O(1), pointer-free handle to an exported WebAssembly function
// obtained via Module.ResolveFunc or Instance.ResolveFunc.
type FuncHandle struct {
	slot      uint32
	numParams uint16
	numResult uint16
	valid     bool
}

// Valid reports whether the handle refers to a resolved export.
func (h FuncHandle) Valid() bool { return h.valid }

// NumParams returns the parameter count of the referenced function.
func (h FuncHandle) NumParams() int { return int(h.numParams) }

// NumResults returns the result count of the referenced function.
func (h FuncHandle) NumResults() int { return int(h.numResult) }
