package driver

import (
	"context"
	sqldriver "database/sql/driver"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/thesyncim/vibedb/ext"
	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/sqlfunc"
	"github.com/thesyncim/vibedb/internal/wasmext"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
)

const wasmFunctionsSidecarFilename = "wasm_functions.json"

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
	wasm  []*compiledWASMFunc
	sql   []*compiledSQLFunc
}

var emptyWASMFuncSnapshot = &wasmFuncSnapshot{}

func buildWASMFuncSnapshot(wasm []*compiledWASMFunc, sql []*compiledSQLFunc) *wasmFuncSnapshot {
	total := len(wasm) + len(sql)
	if total == 0 {
		return emptyWASMFuncSnapshot
	}
	idx := bytemap.NewTable[uint32](total)
	for i, fn := range sql {
		if fn != nil {
			idx.PutString(fn.name, uint32(i))
		}
	}
	// WASM functions take precedence over SQL functions on name collision.
	for i, fn := range wasm {
		if fn != nil {
			idx.PutString(fn.meta.Name, wasmFuncKindWASM|uint32(i))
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
	hasUpper := false
	for i := 0; i < len(name); i++ {
		if name[i] >= 'A' && name[i] <= 'Z' {
			hasUpper = true
			break
		}
	}
	if !hasUpper {
		return s.index.GetString(name)
	}
	if len(name) <= 64 {
		var buf [64]byte
		for i := 0; i < len(name); i++ {
			c := name[i]
			if c >= 'A' && c <= 'Z' {
				c += 'a' - 'A'
			}
			buf[i] = c
		}
		return s.index.Get(buf[:len(name)])
	}
	return s.index.GetString(strings.ToLower(name))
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
	return slot, s.wasm[slot]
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
		return s.wasm[slot], true
	}
	return s.sql[slot], true
}

func (r *wasmFuncRegistry) CloseAll() {
	if r == nil {
		return
	}
	r.mu.Lock()
	old := r.snap.Swap(emptyWASMFuncSnapshot)
	r.mu.Unlock()
	for _, fn := range old.wasm {
		if fn != nil {
			fn.Close()
		}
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
	i64InA [1]int64
	i64InB [1]int64
	i64Out [1]int64
	f64In  [1]float64
	f64Out [1]float64
	f32In  [1]float32
	f32Out [1]float32
	stack  [8]uint64
	inOff  [2]uint32
	outOff [2]uint32
	outBuf []byte
	vecA   []float32
	vecB   []float32
}

var wasmScalarScratchPool = sync.Pool{
	New: func() any {
		return &wasmScalarScratch{
			outBuf: make([]byte, 256),
			vecA:   make([]float32, 0, 128),
			vecB:   make([]float32, 0, 128),
		}
	},
}

type compiledWASMFunc struct {
	meta       persistedWASMFunc
	mod        *wasmext.Module
	pool       *wasmext.InstancePool
	runner     *wasmext.BatchRunner
	batchKind  string // "i64", "f64", "f32", "i64_binary", "bytes", "f32_dot", "f32_cosine", "f32_l2", or ""
	fnHandle   wasmext.FuncHandle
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
	if f.runner != nil {
		f.runner.Close()
	} else if f.pool != nil {
		f.pool.Close()
	}
	if f.mod != nil {
		_ = f.mod.Close(context.Background())
	}
}

func (f *compiledWASMFunc) EvalI64Batch(in []int64, dst []int64) error {
	return f.runner.EvalI64Batch(backgroundContext, in, dst)
}

func (f *compiledWASMFunc) EvalF64Batch(in []float64, dst []float64) error {
	return f.runner.EvalF64Batch(backgroundContext, in, dst)
}

func (f *compiledWASMFunc) EvalF32Batch(in []float32, dst []float32) error {
	return f.runner.EvalF32Batch(backgroundContext, in, dst)
}

func (f *compiledWASMFunc) EvalI64BinaryBatch(a, b, dst []int64) error {
	return f.runner.EvalI64BinaryBatch(backgroundContext, a, b, dst)
}

func (f *compiledWASMFunc) EvalBytesBatch(inData []byte, inOffsets []uint32, dstData []byte, dstOffsets []uint32) ([]byte, []uint32, error) {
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

	// Batch-backed kernel executed in 1-element scalar mode (0 B/op, 0 allocs/op).
	if f.runner != nil && f.batchKind != "" {
		sc := wasmScalarScratchPool.Get().(*wasmScalarScratch)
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

	// Direct scalar WASM export execution via CallI64 / CallF64 / CallI32 / CallWithStack (0 allocs/op!).
	inst, err := f.pool.Acquire(backgroundContext)
	if err != nil {
		return dst, ext.KindNull, false, err
	}
	defer f.pool.Release(inst)

	if len(f.paramKinds) == 1 {
		switch {
		case f.paramKinds[0] == wasmScalarI64 && f.retScalar == wasmScalarI64:
			a0, err := wasmArgToI64(args[0])
			if err != nil {
				return dst, ext.KindNull, false, err
			}
			res, err := inst.CallI64(backgroundContext, f.fnHandle, a0)
			if err != nil {
				return dst, ext.KindNull, false, err
			}
			return ext.AppendInt64(dst, res), ext.KindInt64, false, nil
		case f.paramKinds[0] == wasmScalarF64 && f.retScalar == wasmScalarF64:
			a0, err := wasmArgToF64(args[0])
			if err != nil {
				return dst, ext.KindNull, false, err
			}
			res, err := inst.CallF64(backgroundContext, f.fnHandle, a0)
			if err != nil {
				return dst, ext.KindNull, false, err
			}
			return ext.AppendFloat64(dst, res), ext.KindFloat64, false, nil
		case f.paramKinds[0] == wasmScalarI32 && f.retScalar == wasmScalarI32:
			a0, err := wasmArgToI64(args[0])
			if err != nil {
				return dst, ext.KindNull, false, err
			}
			res, err := inst.CallI32(backgroundContext, f.fnHandle, int32(a0))
			if err != nil {
				return dst, ext.KindNull, false, err
			}
			return ext.AppendInt64(dst, int64(res)), ext.KindInt64, false, nil
		}
	}

	sc := wasmScalarScratchPool.Get().(*wasmScalarScratch)
	defer wasmScalarScratchPool.Put(sc)

	stackLen := max(len(f.paramKinds), 1)
	for i, pk := range f.paramKinds {
		switch pk {
		case wasmScalarI64:
			v, err := wasmArgToI64(args[i])
			if err != nil {
				return dst, ext.KindNull, false, err
			}
			sc.stack[i] = uint64(v)
		case wasmScalarI32:
			v, err := wasmArgToI64(args[i])
			if err != nil {
				return dst, ext.KindNull, false, err
			}
			sc.stack[i] = uint64(uint32(int32(v)))
		case wasmScalarF64:
			v, err := wasmArgToF64(args[i])
			if err != nil {
				return dst, ext.KindNull, false, err
			}
			sc.stack[i] = math.Float64bits(v)
		case wasmScalarF32:
			v, err := wasmArgToF64(args[i])
			if err != nil {
				return dst, ext.KindNull, false, err
			}
			sc.stack[i] = uint64(math.Float32bits(float32(v)))
		case wasmScalarBool:
			if args[i].Kind == ext.KindBool && args[i].Bool {
				sc.stack[i] = 1
			} else if args[i].Kind == ext.KindInt64 && args[i].Int64 != 0 {
				sc.stack[i] = 1
			} else {
				sc.stack[i] = 0
			}
		}
	}
	if err := inst.CallWithStack(backgroundContext, f.fnHandle, sc.stack[:stackLen]); err != nil {
		return dst, ext.KindNull, false, err
	}
	switch f.retScalar {
	case wasmScalarI64:
		return ext.AppendInt64(dst, int64(sc.stack[0])), ext.KindInt64, false, nil
	case wasmScalarI32:
		return ext.AppendInt64(dst, int64(int32(sc.stack[0]))), ext.KindInt64, false, nil
	case wasmScalarF64:
		return ext.AppendFloat64(dst, math.Float64frombits(sc.stack[0])), ext.KindFloat64, false, nil
	case wasmScalarF32:
		return ext.AppendFloat64(dst, float64(math.Float32frombits(uint32(sc.stack[0])))), ext.KindFloat64, false, nil
	case wasmScalarBool:
		return ext.AppendBool(dst, uint32(sc.stack[0]) != 0), ext.KindBool, false, nil
	default:
		return ext.AppendInt64(dst, int64(sc.stack[0])), ext.KindInt64, false, nil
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

func sqlTypeToExtKind(t string) ext.Kind {
	switch strings.ToUpper(t) {
	case "BIGINT", "INTEGER":
		return ext.KindInt64
	case "DOUBLE", "REAL":
		return ext.KindFloat64
	case "BOOLEAN":
		return ext.KindBool
	case "BYTEA":
		return ext.KindBytes
	default:
		return ext.KindText
	}
}

func sqlTypeToWASMScalar(t string) (wasmScalarKind, bool) {
	switch strings.ToUpper(t) {
	case "BIGINT":
		return wasmScalarI64, true
	case "INTEGER":
		return wasmScalarI32, true
	case "DOUBLE":
		return wasmScalarF64, true
	case "REAL":
		return wasmScalarF32, true
	case "BOOLEAN":
		return wasmScalarBool, true
	default:
		return 0, false
	}
}

func decodeWASMFunctionSource(src string) ([]byte, error) {
	trimmed := strings.TrimSpace(src)
	if trimmed == "" {
		return nil, fmt.Errorf("vibedb: empty WASM function source")
	}
	if strings.HasPrefix(trimmed, "file://") {
		path := strings.TrimPrefix(trimmed, "file://")
		raw, err := os.ReadFile(path)
		if err != nil {
			return nil, fmt.Errorf("vibedb: read WASM module %q: %w", path, err)
		}
		return raw, nil
	}
	b64 := strings.TrimPrefix(trimmed, "base64:")
	// Remove whitespace/newlines from multiline base64 literals.
	cleaned := strings.Map(func(r rune) rune {
		switch r {
		case ' ', '\t', '\r', '\n':
			return -1
		default:
			return r
		}
	}, b64)
	raw, err := base64.StdEncoding.DecodeString(cleaned)
	if err != nil {
		raw, err = base64.RawStdEncoding.DecodeString(cleaned)
		if err != nil {
			return nil, fmt.Errorf("vibedb: decode base64 WASM payload: %w", err)
		}
	}
	if len(raw) < 8 || raw[0] != 0x00 || raw[1] != 'a' || raw[2] != 's' || raw[3] != 'm' {
		return nil, fmt.Errorf("vibedb: invalid WebAssembly binary header")
	}
	return raw, nil
}

func classifyBatchSymbol(symbol string) string {
	switch symbol {
	case wasmext.ExportEvalI64Batch:
		return "i64"
	case wasmext.ExportEvalF64Batch:
		return "f64"
	case wasmext.ExportEvalF32Batch:
		return "f32"
	case wasmext.ExportEvalI64BinaryBatch:
		return "i64_binary"
	case wasmext.ExportEvalBytesBatch:
		return "bytes"
	case wasmext.ExportEvalF32Dot:
		return "f32_dot"
	case wasmext.ExportEvalF32Cosine:
		return "f32_cosine"
	case wasmext.ExportEvalF32L2:
		return "f32_l2"
	default:
		return ""
	}
}

func inferBatchSymbol(params []sqlast.FunctionParam, retType string, h wasmext.BatchHandles) string {
	switch len(params) {
	case 1:
		switch params[0].Type {
		case "BIGINT", "INTEGER":
			if h.EvalI64.Valid() {
				return wasmext.ExportEvalI64Batch
			}
		case "DOUBLE":
			if h.EvalF64.Valid() {
				return wasmext.ExportEvalF64Batch
			}
		case "REAL":
			if h.EvalF32.Valid() {
				return wasmext.ExportEvalF32Batch
			}
			if h.EvalF64.Valid() {
				return wasmext.ExportEvalF64Batch
			}
		case "TEXT", "BYTEA":
			if h.EvalBytes.Valid() {
				return wasmext.ExportEvalBytesBatch
			}
		}
	case 2:
		if (params[0].Type == "BIGINT" || params[0].Type == "INTEGER") &&
			(params[1].Type == "BIGINT" || params[1].Type == "INTEGER") &&
			h.EvalI64Binary.Valid() {
			return wasmext.ExportEvalI64BinaryBatch
		}
		if params[0].Type == "VECTOR" && params[1].Type == "VECTOR" {
			if h.EvalF32Cosine.Valid() {
				return wasmext.ExportEvalF32Cosine
			}
			if h.EvalF32Dot.Valid() {
				return wasmext.ExportEvalF32Dot
			}
			if h.EvalF32L2.Valid() {
				return wasmext.ExportEvalF32L2
			}
		}
	}
	_ = retType
	return ""
}

func compileWASMFunc(ctx context.Context, meta persistedWASMFunc, wasmBytes []byte) (*compiledWASMFunc, error) {
	mod, err := wasmext.Compile(ctx, wasmBytes, wasmext.Config{
		MaxMemoryPages: wasmext.DefaultMaxMemoryPages,
	})
	if err != nil {
		return nil, fmt.Errorf("vibedb: compile WASM function %q: %w", meta.Name, err)
	}
	ok := false
	defer func() {
		if !ok {
			_ = mod.Close(context.Background())
		}
	}()

	symbol := strings.TrimSpace(meta.Symbol)
	batchKind := classifyBatchSymbol(symbol)

	// Auto-detect export when SYMBOL was omitted.
	if symbol == "" {
		if _, err := mod.ResolveFunc(meta.Name); err == nil {
			symbol = meta.Name
		} else if bh, bErr := mod.ResolveBatchHandles(); bErr == nil {
			if inferred := inferBatchSymbol(meta.Params, meta.ReturnType, bh); inferred != "" {
				symbol = inferred
				batchKind = classifyBatchSymbol(symbol)
			}
		}
		if symbol == "" {
			symbol = meta.Name
		}
	}

	retExt := sqlTypeToExtKind(meta.ReturnType)
	fn := &compiledWASMFunc{
		meta:       meta,
		mod:        mod,
		batchKind:  batchKind,
		retExtKind: retExt,
		strict:     meta.Strict,
	}
	fn.meta.Symbol = symbol

	if batchKind != "" {
		runner, err := wasmext.NewBatchRunner(ctx, mod, wasmext.PoolConfig{
			MaxInstances: wasmext.DefaultMaxInstances,
			Prewarm:      2,
		})
		if err != nil {
			return nil, fmt.Errorf("vibedb: initialize WASM batch runner for %q (%s): %w", meta.Name, symbol, err)
		}
		h := runner.Handles()
		valid := false
		switch batchKind {
		case "i64":
			valid = h.EvalI64.Valid() && len(meta.Params) == 1
		case "f64":
			valid = h.EvalF64.Valid() && len(meta.Params) == 1
		case "f32":
			valid = h.EvalF32.Valid() && len(meta.Params) == 1
		case "i64_binary":
			valid = h.EvalI64Binary.Valid() && len(meta.Params) == 2
		case "bytes":
			valid = h.EvalBytes.Valid() && len(meta.Params) == 1
		case "f32_dot":
			valid = h.EvalF32Dot.Valid() && len(meta.Params) == 2
		case "f32_cosine":
			valid = h.EvalF32Cosine.Valid() && len(meta.Params) == 2
		case "f32_l2":
			valid = h.EvalF32L2.Valid() && len(meta.Params) == 2
		}
		if !valid {
			runner.Close()
			return nil, fmt.Errorf("vibedb: WASM batch export %q not found or arity mismatch for %q", symbol, meta.Name)
		}
		fn.runner = runner
		fn.pool = runner.Pool()
		ok = true
		return fn, nil
	}

	// Direct scalar WASM function export.
	handle, err := mod.ResolveFunc(symbol)
	if err != nil {
		return nil, fmt.Errorf("vibedb: WASM export %q not found for function %q: %w", symbol, meta.Name, err)
	}
	if handle.NumParams() != len(meta.Params) || handle.NumResults() != 1 {
		return nil, fmt.Errorf("vibedb: WASM export %q signature (%d)->(%d) does not match SQL declaration (%d)->(1)",
			symbol, handle.NumParams(), handle.NumResults(), len(meta.Params))
	}
	paramKinds := make([]wasmScalarKind, len(meta.Params))
	for i, p := range meta.Params {
		pk, validType := sqlTypeToWASMScalar(p.Type)
		if !validType {
			return nil, fmt.Errorf("vibedb: direct scalar WASM export %q does not accept %s parameter (use vibedb_eval_bytes_batch for TEXT/BYTEA)", symbol, p.Type)
		}
		paramKinds[i] = pk
	}
	retScalar, validRet := sqlTypeToWASMScalar(meta.ReturnType)
	if !validRet {
		return nil, fmt.Errorf("vibedb: direct scalar WASM export %q does not support %s return type (use vibedb_eval_bytes_batch for TEXT/BYTEA)", symbol, meta.ReturnType)
	}
	pool, err := wasmext.NewInstancePool(ctx, mod, wasmext.PoolConfig{
		MaxInstances: wasmext.DefaultMaxInstances,
		Prewarm:      2,
	})
	if err != nil {
		return nil, fmt.Errorf("vibedb: initialize WASM instance pool for %q: %w", meta.Name, err)
	}
	fn.pool = pool
	fn.fnHandle = handle
	fn.paramKinds = paramKinds
	fn.retScalar = retScalar
	ok = true
	return fn, nil
}

func (c *conn) prepareWASMFuncDDL(source string, tree *sqlast.Statement) (*preparedWASMFuncDDL, error) {
	out := &preparedWASMFuncDDL{source: source}
	switch tree.Kind {
	case sqlast.KindCreateFunction:
		if tree.CreateFunction == nil {
			return nil, fmt.Errorf("vibedb: invalid CREATE FUNCTION descriptor")
		}
		cp := *tree.CreateFunction
		cp.Params = slices.Clone(tree.CreateFunction.Params)
		out.create = &cp
	case sqlast.KindDropFunction:
		if tree.DropFunction == nil {
			return nil, fmt.Errorf("vibedb: invalid DROP FUNCTION descriptor")
		}
		cp := *tree.DropFunction
		out.drop = &cp
	default:
		return nil, fmt.Errorf("vibedb: statement is not function DDL")
	}
	return out, nil
}

func (c *conn) execWASMFuncDDL(ctx context.Context, prepared *preparedWASMFuncDDL) (sqldriver.Result, error) {
	if err := c.requireDirectWriteAllowed(); err != nil {
		return nil, err
	}
	ctx = withCooperativeCancellation(ctx, c.exec.Options.Cancel)
	if prepared == nil {
		return nil, fmt.Errorf("vibedb: missing prepared function DDL")
	}
	if c.inActiveTx() {
		return nil, ErrDDLInTransaction
	}
	if c.memory != nil {
		_, err := c.changeTriggerFunctionLocked(prepared)
		return result{}, err
	}
	if err := lockContext(ctx, &c.db.mu); err != nil {
		return nil, err
	}
	defer c.db.mu.Unlock()
	if c.db.closed {
		return nil, sqldriver.ErrBadConn
	}
	if err := c.db.settleCatalogLocked(); err != nil {
		return nil, err
	}
	reg, err := c.db.wasmFuncRegistryLocked()
	if err != nil {
		return nil, err
	}
	if handled, err := c.changeTriggerFunctionLocked(prepared); handled || err != nil {
		return result{}, err
	}

	reg.mu.Lock()
	defer reg.mu.Unlock()

	cur := reg.snap.Load()
	switch {
	case prepared.create != nil:
		stmt := prepared.create
		if stmt.Language == "sql" || stmt.Language == "plpgsql" {
			if err := c.db.execCreateSQLFuncLocked(reg, cur, stmt, prepared.source); err != nil {
				return nil, err
			}
			return result{}, nil
		}
		canon := strings.ToLower(strings.TrimSpace(stmt.Name))
		if canon == "" {
			return nil, fmt.Errorf("vibedb: function name may not be empty")
		}
		oldSlot, oldFn := cur.findWASM(canon)
		exists := oldSlot >= 0
		if exists && !stmt.OrReplace {
			return nil, &wasmFuncError{
				code: "42723",
				msg:  fmt.Sprintf("function %q already exists", canon),
			}
		}
		wasmBytes, err := decodeWASMFunctionSource(stmt.Source)
		if err != nil {
			return nil, err
		}
		meta := persistedWASMFunc{
			Name:       canon,
			Params:     slices.Clone(stmt.Params),
			ReturnType: stmt.ReturnType,
			Symbol:     stmt.Symbol,
			Strict:     stmt.Strict,
			WasmBase64: base64.StdEncoding.EncodeToString(wasmBytes),
		}
		compiled, err := compileWASMFunc(ctx, meta, wasmBytes)
		if err != nil {
			return nil, err
		}

		var nextWASM []*compiledWASMFunc
		if exists {
			nextWASM = slices.Clone(cur.wasm)
			nextWASM[oldSlot] = compiled
		} else {
			nextWASM = make([]*compiledWASMFunc, len(cur.wasm)+1)
			copy(nextWASM, cur.wasm)
			nextWASM[len(cur.wasm)] = compiled
		}
		if err := c.db.persistWASMFuncsLocked(nextWASM); err != nil {
			compiled.Close()
			return nil, err
		}
		reg.snap.Store(buildWASMFuncSnapshot(nextWASM, cur.sql))
		if oldFn != nil {
			oldFn.Close()
		}
		return result{}, nil

	case prepared.drop != nil:
		stmt := prepared.drop
		if dropped, err := c.db.tryDropSQLFuncLocked(reg, cur, stmt); err != nil {
			return nil, err
		} else if dropped {
			return result{}, nil
		}
		canon := strings.ToLower(strings.TrimSpace(stmt.Name))
		oldSlot, oldFn := cur.findWASM(canon)
		if oldSlot < 0 {
			if stmt.IfExists {
				return result{}, nil
			}
			return nil, &wasmFuncError{
				code: "42883",
				msg:  fmt.Sprintf("function %q does not exist", canon),
			}
		}
		nextWASM := make([]*compiledWASMFunc, 0, len(cur.wasm)-1)
		nextWASM = append(nextWASM, cur.wasm[:oldSlot]...)
		nextWASM = append(nextWASM, cur.wasm[oldSlot+1:]...)
		if err := c.db.persistWASMFuncsLocked(nextWASM); err != nil {
			return nil, err
		}
		reg.snap.Store(buildWASMFuncSnapshot(nextWASM, cur.sql))
		oldFn.Close()
		return result{}, nil

	default:
		return nil, fmt.Errorf("vibedb: invalid function DDL")
	}
}

func (d *database) wasmFuncsFilePath() string {
	if d == nil || d.dataDir == "" {
		return ""
	}
	return filepath.Join(d.dataDir, wasmFunctionsSidecarFilename)
}

func (d *database) wasmFuncRegistryLocked() (*wasmFuncRegistry, error) {
	if d.wasmFuncs != nil {
		return d.wasmFuncs, nil
	}
	reg := newWASMFuncRegistry()
	var loadedWASM []*compiledWASMFunc
	if path := d.wasmFuncsFilePath(); path != "" {
		raw, err := os.ReadFile(path)
		if err != nil {
			if !errors.Is(err, os.ErrNotExist) {
				return nil, fmt.Errorf("vibedb: read WASM functions catalog %s: %w", path, err)
			}
		} else if len(raw) > 0 {
			var doc persistedWASMFuncCatalog
			if err := json.Unmarshal(raw, &doc); err != nil {
				return nil, fmt.Errorf("vibedb: decode WASM functions catalog %s: %w", path, err)
			}
			loaded := make([]*compiledWASMFunc, 0, len(doc.Functions))
			var seen bytemap.Table[uint32]
			for _, rec := range doc.Functions {
				wasmBytes, decErr := decodeWASMFunctionSource(rec.WasmBase64)
				if decErr != nil {
					for _, fn := range loaded {
						fn.Close()
					}
					return nil, fmt.Errorf("vibedb: restore WASM function %q: %w", rec.Name, decErr)
				}
				rec.Name = strings.ToLower(rec.Name)
				compiled, compErr := compileWASMFunc(context.Background(), rec, wasmBytes)
				if compErr != nil {
					for _, fn := range loaded {
						fn.Close()
					}
					return nil, fmt.Errorf("vibedb: restore WASM function %q: %w", rec.Name, compErr)
				}
				if prevIdx, dup := seen.GetString(rec.Name); dup {
					loaded[prevIdx].Close()
					loaded[prevIdx] = compiled
				} else {
					seen.PutString(rec.Name, uint32(len(loaded)))
					loaded = append(loaded, compiled)
				}
			}
			loadedWASM = loaded
		}
	}
	if err := d.loadSQLFuncsIntoLocked(reg); err != nil {
		for _, fn := range loadedWASM {
			fn.Close()
		}
		return nil, err
	}
	if len(loadedWASM) > 0 || (reg.sqlReg != nil && reg.sqlReg.Count() > 0) {
		reg.snap.Store(buildWASMFuncSnapshot(loadedWASM, rebuildSQLFuncSlice(reg.sqlReg)))
	}
	d.wasmFuncs = reg
	return reg, nil
}

func (d *database) persistWASMFuncsLocked(funcs []*compiledWASMFunc) error {
	path := d.wasmFuncsFilePath()
	if path == "" {
		return nil
	}
	doc := persistedWASMFuncCatalog{
		Version:   1,
		Functions: make([]persistedWASMFunc, 0, len(funcs)),
	}
	for _, fn := range funcs {
		if fn != nil {
			doc.Functions = append(doc.Functions, fn.meta)
		}
	}
	slices.SortFunc(doc.Functions, func(a, b persistedWASMFunc) int {
		return strings.Compare(a.Name, b.Name)
	})
	data, err := json.Marshal(doc)
	if err != nil {
		return fmt.Errorf("vibedb: encode WASM functions catalog: %w", err)
	}
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return fmt.Errorf("vibedb: create WASM functions dir: %w", err)
	}
	tmp, err := os.CreateTemp(dir, ".wasm-funcs-*.tmp")
	if err != nil {
		return fmt.Errorf("vibedb: create temp WASM functions file: %w", err)
	}
	tmpPath := tmp.Name()
	success := false
	defer func() {
		if !success {
			_ = os.Remove(tmpPath)
		}
	}()
	if err := tmp.Chmod(0o600); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("vibedb: chmod temp WASM functions file: %w", err)
	}
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("vibedb: write temp WASM functions file: %w", err)
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("vibedb: fsync temp WASM functions file: %w", err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("vibedb: close temp WASM functions file: %w", err)
	}
	if err := os.Rename(tmpPath, path); err != nil {
		return fmt.Errorf("vibedb: publish WASM functions catalog: %w", err)
	}
	if d.syncDir != nil {
		if err := d.syncDir(dir); err != nil {
			return fmt.Errorf("vibedb: sync WASM functions dir: %w", err)
		}
	}
	success = true
	return nil
}

func (d *database) closeWASMFuncsLocked() {
	if d != nil && d.wasmFuncs != nil {
		d.wasmFuncs.CloseAll()
	}
}
