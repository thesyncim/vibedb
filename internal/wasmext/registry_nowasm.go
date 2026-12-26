//go:build nowasm

package wasmext

import (
	"context"
	"errors"
)

// WebAssembly linear memory and runtime defaults preserved for API compatibility.
const (
	PageSize = 65536

	DefaultMaxMemoryPages uint32 = 64
	DefaultMaxLogBytes    int    = 4096
	DefaultMaxInstances   int    = 16
	HardMaxMemoryPages    uint32 = 16384
)

// Canonical VibeDB Columnar Batch ABI export names and guest error codes.
const (
	ExportScratchPtr         = "vibedb_scratch_ptr"
	ExportScratchCap         = "vibedb_scratch_cap"
	ExportSetScratchBase     = "vibedb_set_scratch_base"
	ExportEvalI64Batch       = "vibedb_eval_i64_batch"
	ExportEvalF64Batch       = "vibedb_eval_f64_batch"
	ExportEvalF32Batch       = "vibedb_eval_f32_batch"
	ExportEvalI64BinaryBatch = "vibedb_eval_i64_binary_batch"
	ExportEvalBytesBatch     = "vibedb_eval_bytes_batch"
	ExportEvalF32Dot         = "vibedb_eval_f32_dot"
	ExportEvalF32Cosine      = "vibedb_eval_f32_cosine"
	ExportEvalF32L2          = "vibedb_eval_f32_l2"

	GuestErrInvalidArg     int32 = -1
	GuestErrOutputTooSmall int32 = -2
	GuestErrFault          int32 = -3
)

// ErrDisabled is returned when WebAssembly execution is invoked in a binary
// built with -tags nowasm.
var ErrDisabled = errors.New("wasmext: WebAssembly runtime disabled (built with -tags nowasm)")

// Sentinel errors matching the full runtime build.
var (
	ErrUnreachable            = errors.New("wasmext: unreachable")
	ErrCanceled               = errors.New("wasmext: execution canceled or timed out")
	ErrOutOfBoundsMemory      = errors.New("wasmext: out of bounds memory access")
	ErrIntegerDivideByZero    = errors.New("wasmext: integer divide by zero")
	ErrIntegerOverflow        = errors.New("wasmext: integer overflow")
	ErrInvalidConversionToInt = errors.New("wasmext: invalid conversion to integer")
	ErrCallStackOverflow      = errors.New("wasmext: call stack exhausted")
	ErrIndirectCall           = errors.New("wasmext: indirect call trap")
	ErrProcExit               = errors.New("wasmext: proc_exit")
	ErrModuleClosed           = errors.New("wasmext: module closed")
	ErrInstanceClosed         = errors.New("wasmext: instance closed")
	ErrInstancePoisoned       = errors.New("wasmext: instance poisoned after trap")
	ErrPoolClosed             = errors.New("wasmext: instance pool closed")
	ErrExportNotFound         = errors.New("wasmext: export not found")
	ErrSignatureMismatch      = errors.New("wasmext: function signature mismatch")
	ErrMemoryLimitExceeded    = errors.New("wasmext: linear memory limit exceeded")
	ErrInvalidBatchLayout     = errors.New("wasmext: invalid columnar batch layout")
	ErrOutputBufferTooSmall   = errors.New("wasmext: output buffer too small")
	ErrScratchUnavailable     = errors.New("wasmext: guest scratch buffer missing or invalid")
	ErrGuestBatchFailure      = errors.New("wasmext: guest batch kernel returned error")
)

// Config mirrors the full runtime configuration struct when built with nowasm.
type Config struct {
	MaxMemoryPages     uint32
	MaxLogBytes        int
	EnableCancellation bool
	DisableWASI        bool
	DisableHostSIMD    bool
	DeterministicSeed  uint64
	ClockNowNanos      func(clockID uint32) uint64
	ForceInterpreter   bool
}

// PoolConfig mirrors the full runtime pool configuration struct.
type PoolConfig struct {
	MaxInstances int
	Prewarm      int
}

// FuncHandle is an opaque handle to an exported WebAssembly function.
type FuncHandle struct {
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

// BatchHandles caches resolved export handles for the Columnar Batch ABI.
type BatchHandles struct {
	ScratchPtr     FuncHandle
	ScratchCap     FuncHandle
	SetScratchBase FuncHandle
	EvalI64        FuncHandle
	EvalF64        FuncHandle
	EvalF32        FuncHandle
	EvalI64Binary  FuncHandle
	EvalBytes      FuncHandle
	EvalF32Dot     FuncHandle
	EvalF32Cosine  FuncHandle
	EvalF32L2      FuncHandle
}

// Module is a stub compiled module returned when built with -tags nowasm.
type Module struct{}

// Compile always returns ErrDisabled when built with -tags nowasm.
func Compile(_ context.Context, _ []byte, _ Config) (*Module, error) {
	return nil, ErrDisabled
}

// ResolveFunc always returns ErrDisabled when built with -tags nowasm.
func (*Module) ResolveFunc(_ string) (FuncHandle, error) {
	return FuncHandle{}, ErrDisabled
}

// ResolveBatchHandles always returns ErrDisabled when built with -tags nowasm.
func (*Module) ResolveBatchHandles() (BatchHandles, error) {
	return BatchHandles{}, ErrDisabled
}

// ExportNames returns nil when built with -tags nowasm.
func (*Module) ExportNames() []string { return nil }

// Close is a no-op when built with -tags nowasm.
func (*Module) Close(_ context.Context) error { return nil }

// Closed reports true when built with -tags nowasm.
func (*Module) Closed() bool { return true }

// Instance is a stub execution instance when built with -tags nowasm.
type Instance struct{}

// CallWithStack always returns ErrDisabled when built with -tags nowasm.
func (*Instance) CallWithStack(_ context.Context, _ FuncHandle, _ []uint64) error {
	return ErrDisabled
}

// CallI64 always returns ErrDisabled when built with -tags nowasm.
func (*Instance) CallI64(_ context.Context, _ FuncHandle, _ int64) (int64, error) {
	return 0, ErrDisabled
}

// CallF64 always returns ErrDisabled when built with -tags nowasm.
func (*Instance) CallF64(_ context.Context, _ FuncHandle, _ float64) (float64, error) {
	return 0, ErrDisabled
}

// CallI32 always returns ErrDisabled when built with -tags nowasm.
func (*Instance) CallI32(_ context.Context, _ FuncHandle, _ int32) (int32, error) {
	return 0, ErrDisabled
}

// InstancePool is a stub instance pool when built with -tags nowasm.
type InstancePool struct{}

// NewInstancePool always returns ErrDisabled when built with -tags nowasm.
func NewInstancePool(_ context.Context, _ *Module, _ PoolConfig) (*InstancePool, error) {
	return nil, ErrDisabled
}

// Acquire always returns ErrDisabled when built with -tags nowasm.
func (*InstancePool) Acquire(_ context.Context) (*Instance, error) {
	return nil, ErrDisabled
}

// Release is a no-op when built with -tags nowasm.
func (*InstancePool) Release(_ *Instance) {}

// Close is a no-op when built with -tags nowasm.
func (*InstancePool) Close() {}

// Drain is a no-op when built with -tags nowasm.
func (*InstancePool) Drain(_ context.Context) error { return nil }

// BatchRunner is a stub columnar batch runner when built with -tags nowasm.
type BatchRunner struct{}

// NewBatchRunner always returns ErrDisabled when built with -tags nowasm.
func NewBatchRunner(_ context.Context, _ *Module, _ PoolConfig) (*BatchRunner, error) {
	return nil, ErrDisabled
}

// Close is a no-op when built with -tags nowasm.
func (*BatchRunner) Close() {}

// Drain is a no-op when built with -tags nowasm.
func (*BatchRunner) Drain(_ context.Context) error { return nil }

// Pool returns nil when built with -tags nowasm.
func (*BatchRunner) Pool() *InstancePool { return nil }

// Handles returns zero BatchHandles when built with -tags nowasm.
func (*BatchRunner) Handles() BatchHandles { return BatchHandles{} }

// EvalI64Batch always returns ErrDisabled when built with -tags nowasm.
func (*BatchRunner) EvalI64Batch(_ context.Context, _, _ []int64) error { return ErrDisabled }

// EvalF64Batch always returns ErrDisabled when built with -tags nowasm.
func (*BatchRunner) EvalF64Batch(_ context.Context, _, _ []float64) error { return ErrDisabled }

// EvalF32Batch always returns ErrDisabled when built with -tags nowasm.
func (*BatchRunner) EvalF32Batch(_ context.Context, _, _ []float32) error { return ErrDisabled }

// EvalI64BinaryBatch always returns ErrDisabled when built with -tags nowasm.
func (*BatchRunner) EvalI64BinaryBatch(_ context.Context, _, _, _ []int64) error {
	return ErrDisabled
}

// EvalBytesBatch always returns ErrDisabled when built with -tags nowasm.
func (*BatchRunner) EvalBytesBatch(_ context.Context, _ []byte, _ []uint32, dstData []byte, dstOffsets []uint32) ([]byte, []uint32, error) {
	return dstData, dstOffsets, ErrDisabled
}

// EvalF32Dot always returns ErrDisabled when built with -tags nowasm.
func (*BatchRunner) EvalF32Dot(_ context.Context, _, _ []float32) (float32, error) {
	return 0, ErrDisabled
}

// EvalF32Cosine always returns ErrDisabled when built with -tags nowasm.
func (*BatchRunner) EvalF32Cosine(_ context.Context, _, _ []float32) (float32, error) {
	return 0, ErrDisabled
}

// EvalF32L2 always returns ErrDisabled when built with -tags nowasm.
func (*BatchRunner) EvalF32L2(_ context.Context, _, _ []float32) (float32, error) {
	return 0, ErrDisabled
}
