package driver

import (
	"context"
	"fmt"
	"math"
	"sync"
	"sync/atomic"

	ext "github.com/thesyncim/vibedb-ext"
	"github.com/thesyncim/vibedb/internal/sqlfunc"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibekit/bytemap"
	"github.com/thesyncim/vibemem/memlife"
)

const (
	wasmFunctionsSidecarFilename = "wasm_functions.json"

	// DefaultWASMMaxMemoryPages caps linear memory per WebAssembly instance (4 MiB).
	DefaultWASMMaxMemoryPages uint32 = 64
	// DefaultWASMMaxInstances caps pooled instances per compiled WebAssembly UDF.
	DefaultWASMMaxInstances int = 16

	wasmExportEvalI64Batch       = "vibedb_eval_i64_batch"
	wasmExportEvalF64Batch       = "vibedb_eval_f64_batch"
	wasmExportEvalF32Batch       = "vibedb_eval_f32_batch"
	wasmExportEvalI64BinaryBatch = "vibedb_eval_i64_binary_batch"
	wasmExportEvalBytesBatch     = "vibedb_eval_bytes_batch"
	wasmExportEvalF32Dot         = "vibedb_eval_f32_dot"
	wasmExportEvalF32Cosine      = "vibedb_eval_f32_cosine"
	wasmExportEvalF32L2          = "vibedb_eval_f32_l2"
)

// ErrWASMRuntimeUnavailable is returned when CREATE FUNCTION ... LANGUAGE wasm
// is executed (or persisted WASM UDFs are restored) without a registered runtime.
var ErrWASMRuntimeUnavailable = &wasmFuncError{
	code: "0A000",
	msg:  "vibedb: WebAssembly runtime not registered; import github.com/thesyncim/vibedb-wasm or call driver.RegisterWASMRuntime",
}

// WASMRuntimeConfig configures WebAssembly module compilation and instance pooling.
type WASMRuntimeConfig struct {
	MaxMemoryPages uint32
	MaxInstances   int
	Prewarm        int
}

// WASMRuntime compiles WebAssembly UDF modules for CREATE FUNCTION ... LANGUAGE wasm.
// Register an implementation (such as an adapter over github.com/thesyncim/vibedb-wasm)
// via RegisterWASMRuntime.
type WASMRuntime interface {
	Compile(ctx context.Context, wasmBytes []byte, cfg WASMRuntimeConfig) (WASMModule, error)
}

// WASMModule is a compiled WebAssembly module returned by a WASMRuntime.
type WASMModule interface {
	ResolveFunc(name string) (numParams int, numResults int, ok bool)
	HasBatchExport(symbol string) bool
	NewBatchRunner(ctx context.Context, cfg WASMRuntimeConfig) (WASMBatchRunner, error)
	NewScalarRunner(ctx context.Context, symbol string, cfg WASMRuntimeConfig) (WASMScalarRunner, error)
	Close(ctx context.Context) error
}

// WASMOpSpec describes one operation declared in a self-describing VDBX
// Extension ABI v1 WebAssembly module.
type WASMOpSpec struct {
	Name       string
	Kind       string // "scalar", "aggregate", or "table"
	Strict     bool
	ParamTypes []string // canonical SQL types: BIGINT, DOUBLE, REAL, BOOLEAN, TEXT, BYTEA, JSONB, VECTOR
	ResultType string   // canonical SQL return type (empty when the op has no result)
}

// WASMExtensionModule is optionally implemented by a WASMModule backed by a
// self-describing VDBX Extension ABI v1 module. Existing classic/mock
// WASMModule implementations do not need to implement this interface.
type WASMExtensionModule interface {
	WASMModule
	HasExtensionOp(symbol string) bool
	ExtensionOp(symbol string) (WASMOpSpec, bool)
	NewOpRunner(ctx context.Context, symbol string, cfg WASMRuntimeConfig) (WASMOpRunner, error)
}

// WASMOpRunner executes one named operation from a self-describing VDBX
// Extension ABI v1 module.
type WASMOpRunner interface {
	// Call invokes the operation on a single row of SQL arguments and appends
	// its canonical ext.Kind payload into dst, returning (out, kind, isNull, err).
	Call(ctx context.Context, args []ext.Arg, dst []byte) (out []byte, kind ext.Kind, isNull bool, err error)
	Close()
}

// WASMOpBatchRunner is optionally implemented by a WASMOpRunner whose guest
// operation supports zero-allocation vectorized columnar batch execution.
type WASMOpBatchRunner interface {
	WASMOpRunner
	EvalI64(ctx context.Context, in, dst []int64) error
	EvalF64(ctx context.Context, in, dst []float64) error
	EvalF32(ctx context.Context, in, dst []float32) error
	EvalI64Binary(ctx context.Context, a, b, dst []int64) error
	EvalBytes(ctx context.Context, inData []byte, inOffsets []uint32, dstData []byte, dstOffsets []uint32) ([]byte, []uint32, error)
	EvalBytesToBool(ctx context.Context, inData []byte, inOffsets []uint32, dst []bool) error
}

// WASMBatchRunner executes VibeDB columnar batch ABI kernels.
type WASMBatchRunner interface {
	HasExport(symbol string) bool
	EvalI64Batch(ctx context.Context, in []int64, dst []int64) error
	EvalF64Batch(ctx context.Context, in []float64, dst []float64) error
	EvalF32Batch(ctx context.Context, in []float32, dst []float32) error
	EvalI64BinaryBatch(ctx context.Context, a, b, dst []int64) error
	EvalBytesBatch(ctx context.Context, inData []byte, inOffsets []uint32, dstData []byte, dstOffsets []uint32) ([]byte, []uint32, error)
	EvalF32Dot(ctx context.Context, a, b []float32) (float32, error)
	EvalF32Cosine(ctx context.Context, a, b []float32) (float32, error)
	EvalF32L2(ctx context.Context, a, b []float32) (float32, error)
	Close()
}

// WASMScalarRunner executes a resolved scalar WebAssembly export.
type WASMScalarRunner interface {
	CallI64(ctx context.Context, a0 int64) (int64, error)
	CallF64(ctx context.Context, a0 float64) (float64, error)
	CallI32(ctx context.Context, a0 int32) (int32, error)
	CallWithStack(ctx context.Context, stack []uint64) error
	Close()
}

type wasmRuntimeHolder struct {
	rt WASMRuntime
}

var registeredWASMRuntime atomic.Pointer[wasmRuntimeHolder]

// RegisterWASMRuntime installs the process-wide WebAssembly runtime used for
// CREATE FUNCTION ... LANGUAGE wasm. Passing nil unregisters any runtime.
func RegisterWASMRuntime(rt WASMRuntime) {
	if rt == nil {
		registeredWASMRuntime.Store(nil)
		return
	}
	registeredWASMRuntime.Store(&wasmRuntimeHolder{rt: rt})
}

// RegisteredWASMRuntime returns the currently registered WebAssembly runtime, or nil.
func RegisteredWASMRuntime() WASMRuntime {
	h := registeredWASMRuntime.Load()
	if h == nil {
		return nil
	}
	return h.rt
}

// wasmFuncError is a SQLSTATE-annotated error for CREATE/DROP FUNCTION DDL.
type wasmFuncError struct {
	code string
	msg  string
}

func (e *wasmFuncError) Error() string    { return e.msg }
func (e *wasmFuncError) SQLState() string { return e.code }

type preparedWASMFuncDDL struct {
	call    *procedureCall
	doBlock *preparedDo
	source  string
	create  *sqlast.CreateFunctionStmt
	drop    *sqlast.DropFunctionStmt
}

type persistedWASMFuncCatalog struct {
	Version   int                 `json:"version"`
	Functions []persistedWASMFunc `json:"functions"`
}

type persistedWASMFunc struct {
	Name       string                 `json:"name"`
	Params     []sqlast.FunctionParam `json:"params,omitempty"`
	ReturnType string                 `json:"return_type"`
	Symbol     string                 `json:"symbol,omitempty"`
	Strict     bool                   `json:"strict"`
	WasmBase64 string                 `json:"wasm_base64"`
}

const (
	wasmFuncKindWASM uint32 = 1 << 31
	wasmFuncIdxMask  uint32 = wasmFuncKindWASM - 1
)

type wasmFuncSnapshot struct {
	index *bytemap.Table[uint32] // lowercase name -> (wasmFuncKindWASM | slot) or sql slot
	wasm  []compiledWASMFunc
	sql   []compiledSQLFunc
}

var emptyWASMFuncSnapshot = &wasmFuncSnapshot{}

func buildWASMFuncSnapshot(wasm []compiledWASMFunc, sql []compiledSQLFunc) *wasmFuncSnapshot {
	total := len(wasm) + len(sql)
	if total == 0 {
		return emptyWASMFuncSnapshot
	}
	idx := bytemap.NewTable[uint32](total)
	for i := range sql {
		if sql[i].name != "" {
			idx.PutString(sql[i].name, uint32(i))
		}
	}
	// WASM functions take precedence over SQL functions on name collision.
	for i := range wasm {
		if wasm[i].meta.Name != "" {
			idx.PutString(wasm[i].meta.Name, wasmFuncKindWASM|uint32(i))
		}
	}
	return &wasmFuncSnapshot{
		index: idx,
		wasm:  wasm,
		sql:   sql,
	}
}

func (s *wasmFuncSnapshot) lookupEncoded(name string) (uint32, bool) {
	if s == nil || s.index == nil || len(name) == 0 {
		return 0, false
	}
	var fold foldBuffer
	return s.index.GetString(fold.lower(name))
}

func (s *wasmFuncSnapshot) findWASM(canon string) (int, *compiledWASMFunc) {
	if s == nil || s.index == nil {
		return -1, nil
	}
	enc, ok := s.index.GetString(canon)
	if !ok || enc&wasmFuncKindWASM == 0 {
		return -1, nil
	}
	slot := int(enc & wasmFuncIdxMask)
	return slot, &s.wasm[slot]
}

// wasmFuncRegistry manages per-database compiled runtime TinyGo/WASM UDFs and
// LANGUAGE sql / LANGUAGE plpgsql stored functions with lock-free 0-alloc
// lookups on query paths and instant teardown on DROP FUNCTION.
type wasmFuncRegistry struct {
	mu     sync.Mutex
	sqlReg *sqlfunc.Registry
	snap   atomic.Pointer[wasmFuncSnapshot]
}

func newWASMFuncRegistry() *wasmFuncRegistry {
	r := &wasmFuncRegistry{}
	r.snap.Store(emptyWASMFuncSnapshot)
	return r
}

func (r *wasmFuncRegistry) Count() int {
	if r == nil {
		return 0
	}
	s := r.snap.Load()
	return len(s.wasm) + len(s.sql)
}

func (r *wasmFuncRegistry) HasFunc(name string) bool {
	if r == nil {
		return false
	}
	_, ok := r.snap.Load().lookupEncoded(name)
	return ok
}

func (r *wasmFuncRegistry) LookupCustomFunc(name string) (query.CustomFunc, bool) {
	if r == nil {
		return nil, false
	}
	s := r.snap.Load()
	enc, ok := s.lookupEncoded(name)
	if !ok {
		return nil, false
	}
	slot := enc & wasmFuncIdxMask
	if enc&wasmFuncKindWASM != 0 {
		return &s.wasm[slot], true
	}
	return &s.sql[slot], true
}

func (r *wasmFuncRegistry) CloseAll() {
	if r == nil {
		return
	}
	r.mu.Lock()
	old := r.snap.Swap(emptyWASMFuncSnapshot)
	r.mu.Unlock()
	for i := range old.wasm {
		old.wasm[i].Close()
	}
}

type wasmScalarKind uint8

const (
	wasmScalarI64 wasmScalarKind = iota
	wasmScalarI32
	wasmScalarF64
	wasmScalarF32
	wasmScalarBool
)

// wasmScalarScratch avoids slice-to-heap escapes during 1-row scalar calls into
// BatchRunner or arbitrary-arity CallWithStack invocations (0 B/op, 0 allocs/op).
type wasmScalarScratch struct {
	i64InA     [1]int64
	i64InB     [1]int64
	i64Out     [1]int64
	f64In      [1]float64
	f64Out     [1]float64
	f32In      [1]float32
	f32Out     [1]float32
	stack      [8]uint64
	stackSlice []uint64
	inOff      [2]uint32
	outOff     [2]uint32
	outBuf     []byte
	vecA       []float32
	vecB       []float32
}

var wasmScalarScratchPool = memlife.NewPool[wasmScalarScratch](func() *wasmScalarScratch {
	return &wasmScalarScratch{
		outBuf: make([]byte, 256),
		vecA:   make([]float32, 0, 128),
		vecB:   make([]float32, 0, 128),
	}
}, func(sc *wasmScalarScratch) bool {
	sc.stackSlice = memlife.ReuseCap(sc.stackSlice, 256)
	sc.vecA = memlife.ReuseCap(sc.vecA, 16384)
	sc.vecB = memlife.ReuseCap(sc.vecB, 16384)
	return cap(sc.outBuf) <= 64<<10
})

type compiledWASMFunc struct {
	meta       persistedWASMFunc
	mod        WASMModule
	op         WASMOpRunner
	opBatch    WASMOpBatchRunner
	scalar     WASMScalarRunner
	runner     WASMBatchRunner
	batchKind  string // "i64", "f64", "f32", "i64_binary", "bytes", "f32_dot", "f32_cosine", "f32_l2", or ""
	paramKinds []wasmScalarKind
	retScalar  wasmScalarKind
	retExtKind ext.Kind
	strict     bool
}

var (
	_ query.CustomFunc      = (*compiledWASMFunc)(nil)
	_ query.BatchCustomFunc = (*compiledWASMFunc)(nil)
)

func (f *compiledWASMFunc) ReturnKind() ext.Kind { return f.retExtKind }
func (f *compiledWASMFunc) Strict() bool         { return f.strict }

func (f *compiledWASMFunc) BatchKind() string {
	switch f.batchKind {
	case "i64", "f64", "f32", "i64_binary", "bytes":
		return f.batchKind
	default:
		return ""
	}
}

func (f *compiledWASMFunc) Close() {
	if f == nil {
		return
	}
	if f.op != nil {
		f.op.Close()
	} else if f.runner != nil {
		f.runner.Close()
	} else if f.scalar != nil {
		f.scalar.Close()
	}
	if f.mod != nil {
		_ = f.mod.Close(context.Background())
	}
}

func (f *compiledWASMFunc) EvalI64Batch(in []int64, dst []int64) error {
	if f.opBatch != nil {
		return f.opBatch.EvalI64(backgroundContext, in, dst)
	}
	return f.runner.EvalI64Batch(backgroundContext, in, dst)
}

func (f *compiledWASMFunc) EvalF64Batch(in []float64, dst []float64) error {
	if f.opBatch != nil {
		return f.opBatch.EvalF64(backgroundContext, in, dst)
	}
	return f.runner.EvalF64Batch(backgroundContext, in, dst)
}

func (f *compiledWASMFunc) EvalF32Batch(in []float32, dst []float32) error {
	if f.opBatch != nil {
		return f.opBatch.EvalF32(backgroundContext, in, dst)
	}
	return f.runner.EvalF32Batch(backgroundContext, in, dst)
}

func (f *compiledWASMFunc) EvalI64BinaryBatch(a, b, dst []int64) error {
	if f.opBatch != nil {
		return f.opBatch.EvalI64Binary(backgroundContext, a, b, dst)
	}
	return f.runner.EvalI64BinaryBatch(backgroundContext, a, b, dst)
}

func (f *compiledWASMFunc) EvalBytesBatch(inData []byte, inOffsets []uint32, dstData []byte, dstOffsets []uint32) ([]byte, []uint32, error) {
	if f.opBatch != nil {
		return f.opBatch.EvalBytes(backgroundContext, inData, inOffsets, dstData, dstOffsets)
	}
	return f.runner.EvalBytesBatch(backgroundContext, inData, inOffsets, dstData, dstOffsets)
}

func (f *compiledWASMFunc) EvalScalarInto(dst []byte, args []ext.Arg) ([]byte, ext.Kind, bool, error) {
	if len(args) != len(f.meta.Params) {
		return dst, ext.KindNull, false, fmt.Errorf("vibedb: WASM function %s expects %d arguments, got %d", f.meta.Name, len(f.meta.Params), len(args))
	}
	if f.strict {
		for i := range args {
			if args[i].IsNull() {
				return dst, f.retExtKind, true, nil
			}
		}
	}

	// Self-describing VDBX Extension ABI v1 operation.
	if f.op != nil {
		if f.opBatch != nil && f.batchKind != "" && f.batchKind != "bytes" {
			sc := wasmScalarScratchPool.Get()
			defer wasmScalarScratchPool.Put(sc)

			switch f.batchKind {
			case "i64":
				v, err := wasmArgToI64(args[0])
				if err != nil {
					return dst, ext.KindNull, false, err
				}
				sc.i64InA[0] = v
				if err := f.opBatch.EvalI64(backgroundContext, sc.i64InA[:], sc.i64Out[:]); err != nil {
					return dst, ext.KindNull, false, err
				}
				return ext.AppendInt64(dst, sc.i64Out[0]), ext.KindInt64, false, nil

			case "i64_binary":
				a, err := wasmArgToI64(args[0])
				if err != nil {
					return dst, ext.KindNull, false, err
				}
				b, err := wasmArgToI64(args[1])
				if err != nil {
					return dst, ext.KindNull, false, err
				}
				sc.i64InA[0] = a
				sc.i64InB[0] = b
				if err := f.opBatch.EvalI64Binary(backgroundContext, sc.i64InA[:], sc.i64InB[:], sc.i64Out[:]); err != nil {
					return dst, ext.KindNull, false, err
				}
				return ext.AppendInt64(dst, sc.i64Out[0]), ext.KindInt64, false, nil

			case "f64":
				v, err := wasmArgToF64(args[0])
				if err != nil {
					return dst, ext.KindNull, false, err
				}
				sc.f64In[0] = v
				if err := f.opBatch.EvalF64(backgroundContext, sc.f64In[:], sc.f64Out[:]); err != nil {
					return dst, ext.KindNull, false, err
				}
				return ext.AppendFloat64(dst, sc.f64Out[0]), ext.KindFloat64, false, nil

			case "f32":
				v, err := wasmArgToF64(args[0])
				if err != nil {
					return dst, ext.KindNull, false, err
				}
				sc.f32In[0] = float32(v)
				if err := f.opBatch.EvalF32(backgroundContext, sc.f32In[:], sc.f32Out[:]); err != nil {
					return dst, ext.KindNull, false, err
				}
				return ext.AppendFloat64(dst, float64(sc.f32Out[0])), ext.KindFloat64, false, nil
			}
		}
		out, kind, isNull, err := f.op.Call(backgroundContext, args, dst)
		if err != nil {
			return dst, ext.KindNull, false, err
		}
		return out, kind, isNull, nil
	}

	// Batch-backed kernel executed in 1-element scalar mode (0 B/op, 0 allocs/op).
	if f.runner != nil && f.batchKind != "" {
		sc := wasmScalarScratchPool.Get()
		defer wasmScalarScratchPool.Put(sc)

		switch f.batchKind {
		case "i64":
			v, err := wasmArgToI64(args[0])
			if err != nil {
				return dst, ext.KindNull, false, err
			}
			sc.i64InA[0] = v
			if err := f.runner.EvalI64Batch(backgroundContext, sc.i64InA[:], sc.i64Out[:]); err != nil {
				return dst, ext.KindNull, false, err
			}
			return ext.AppendInt64(dst, sc.i64Out[0]), ext.KindInt64, false, nil

		case "i64_binary":
			a, err := wasmArgToI64(args[0])
			if err != nil {
				return dst, ext.KindNull, false, err
			}
			b, err := wasmArgToI64(args[1])
			if err != nil {
				return dst, ext.KindNull, false, err
			}
			sc.i64InA[0] = a
			sc.i64InB[0] = b
			if err := f.runner.EvalI64BinaryBatch(backgroundContext, sc.i64InA[:], sc.i64InB[:], sc.i64Out[:]); err != nil {
				return dst, ext.KindNull, false, err
			}
			return ext.AppendInt64(dst, sc.i64Out[0]), ext.KindInt64, false, nil

		case "f64":
			v, err := wasmArgToF64(args[0])
			if err != nil {
				return dst, ext.KindNull, false, err
			}
			sc.f64In[0] = v
			if err := f.runner.EvalF64Batch(backgroundContext, sc.f64In[:], sc.f64Out[:]); err != nil {
				return dst, ext.KindNull, false, err
			}
			return ext.AppendFloat64(dst, sc.f64Out[0]), ext.KindFloat64, false, nil

		case "f32":
			v, err := wasmArgToF64(args[0])
			if err != nil {
				return dst, ext.KindNull, false, err
			}
			sc.f32In[0] = float32(v)
			if err := f.runner.EvalF32Batch(backgroundContext, sc.f32In[:], sc.f32Out[:]); err != nil {
				return dst, ext.KindNull, false, err
			}
			return ext.AppendFloat64(dst, float64(sc.f32Out[0])), ext.KindFloat64, false, nil

		case "bytes":
			inBytes := args[0].Bytes
			sc.inOff[0] = 0
			sc.inOff[1] = uint32(len(inBytes))
			need := max(len(inBytes)*2, 64)
			if len(sc.outBuf) < need {
				sc.outBuf = make([]byte, need)
			}
			outData, outOffs, err := f.runner.EvalBytesBatch(backgroundContext, inBytes, sc.inOff[:], sc.outBuf, sc.outOff[:])
			if err != nil {
				return dst, ext.KindNull, false, err
			}
			res := outData[outOffs[0]:outOffs[1]]
			return append(dst, res...), f.retExtKind, false, nil

		case "f32_dot", "f32_cosine", "f32_l2":
			va, err := ext.ParseVectorTextF32(sc.vecA[:0], args[0].Bytes)
			if err != nil {
				return dst, ext.KindNull, false, err
			}
			sc.vecA = va
			vb, err := ext.ParseVectorTextF32(sc.vecB[:0], args[1].Bytes)
			if err != nil {
				return dst, ext.KindNull, false, err
			}
			sc.vecB = vb
			var res float32
			switch f.batchKind {
			case "f32_dot":
				res, err = f.runner.EvalF32Dot(backgroundContext, va, vb)
			case "f32_cosine":
				res, err = f.runner.EvalF32Cosine(backgroundContext, va, vb)
			default:
				res, err = f.runner.EvalF32L2(backgroundContext, va, vb)
			}
			if err != nil {
				return dst, ext.KindNull, false, err
			}
			return ext.AppendFloat64(dst, float64(res)), ext.KindFloat64, false, nil
		}
	}

	// Direct scalar WASM export execution via CallI64 / CallF64 / CallI32 / CallWithStack (0 allocs/op).
	if f.scalar == nil {
		return dst, ext.KindNull, false, ErrWASMRuntimeUnavailable
	}

	if len(f.paramKinds) == 1 {
		switch {
		case f.paramKinds[0] == wasmScalarI64 && f.retScalar == wasmScalarI64:
			a0, err := wasmArgToI64(args[0])
			if err != nil {
				return dst, ext.KindNull, false, err
			}
			res, err := f.scalar.CallI64(backgroundContext, a0)
			if err != nil {
				return dst, ext.KindNull, false, err
			}
			return ext.AppendInt64(dst, res), ext.KindInt64, false, nil
		case f.paramKinds[0] == wasmScalarF64 && f.retScalar == wasmScalarF64:
			a0, err := wasmArgToF64(args[0])
			if err != nil {
				return dst, ext.KindNull, false, err
			}
			res, err := f.scalar.CallF64(backgroundContext, a0)
			if err != nil {
				return dst, ext.KindNull, false, err
			}
			return ext.AppendFloat64(dst, res), ext.KindFloat64, false, nil
		case f.paramKinds[0] == wasmScalarI32 && f.retScalar == wasmScalarI32:
			a0, err := wasmArgToI64(args[0])
			if err != nil {
				return dst, ext.KindNull, false, err
			}
			res, err := f.scalar.CallI32(backgroundContext, int32(a0))
			if err != nil {
				return dst, ext.KindNull, false, err
			}
			return ext.AppendInt64(dst, int64(res)), ext.KindInt64, false, nil
		}
	}

	sc := wasmScalarScratchPool.Get()
	defer wasmScalarScratchPool.Put(sc)

	stackLen := max(len(f.paramKinds), 1)
	var stack []uint64
	if stackLen <= len(sc.stack) {
		stack = sc.stack[:stackLen]
	} else {
		if cap(sc.stackSlice) < stackLen {
			sc.stackSlice = make([]uint64, stackLen)
		}
		stack = sc.stackSlice[:stackLen]
	}
	for i, pk := range f.paramKinds {
		switch pk {
		case wasmScalarI64:
			v, err := wasmArgToI64(args[i])
			if err != nil {
				return dst, ext.KindNull, false, err
			}
			stack[i] = uint64(v)
		case wasmScalarI32:
			v, err := wasmArgToI64(args[i])
			if err != nil {
				return dst, ext.KindNull, false, err
			}
			stack[i] = uint64(uint32(int32(v)))
		case wasmScalarF64:
			v, err := wasmArgToF64(args[i])
			if err != nil {
				return dst, ext.KindNull, false, err
			}
			stack[i] = math.Float64bits(v)
		case wasmScalarF32:
			v, err := wasmArgToF64(args[i])
			if err != nil {
				return dst, ext.KindNull, false, err
			}
			stack[i] = uint64(math.Float32bits(float32(v)))
		case wasmScalarBool:
			if args[i].Kind == ext.KindBool && args[i].Bool {
				stack[i] = 1
			} else if args[i].Kind == ext.KindInt64 && args[i].Int64 != 0 {
				stack[i] = 1
			} else {
				stack[i] = 0
			}
		}
	}
	if err := f.scalar.CallWithStack(backgroundContext, stack); err != nil {
		return dst, ext.KindNull, false, err
	}
	switch f.retScalar {
	case wasmScalarI64:
		return ext.AppendInt64(dst, int64(stack[0])), ext.KindInt64, false, nil
	case wasmScalarI32:
		return ext.AppendInt64(dst, int64(int32(stack[0]))), ext.KindInt64, false, nil
	case wasmScalarF64:
		return ext.AppendFloat64(dst, math.Float64frombits(stack[0])), ext.KindFloat64, false, nil
	case wasmScalarF32:
		return ext.AppendFloat64(dst, float64(math.Float32frombits(uint32(stack[0])))), ext.KindFloat64, false, nil
	case wasmScalarBool:
		return ext.AppendBool(dst, uint32(stack[0]) != 0), ext.KindBool, false, nil
	default:
		return ext.AppendInt64(dst, int64(stack[0])), ext.KindInt64, false, nil
	}
}

func wasmArgToI64(a ext.Arg) (int64, error) {
	switch a.Kind {
	case ext.KindInt64:
		return a.Int64, nil
	case ext.KindFloat64:
		return int64(a.Float), nil
	case ext.KindBool:
		if a.Bool {
			return 1, nil
		}
		return 0, nil
	case ext.KindNull:
		return 0, nil
	default:
		return 0, fmt.Errorf("vibedb: WASM function expected integer argument, got %s", a.Kind)
	}
}

func wasmArgToF64(a ext.Arg) (float64, error) {
	switch a.Kind {
	case ext.KindFloat64:
		return a.Float, nil
	case ext.KindInt64:
		return float64(a.Int64), nil
	case ext.KindNull:
		return 0, nil
	default:
		return 0, fmt.Errorf("vibedb: WASM function expected numeric argument, got %s", a.Kind)
	}
}
