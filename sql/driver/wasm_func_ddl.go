package driver

import (
	"context"
	sqldriver "database/sql/driver"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"

	ext "github.com/thesyncim/vibedb-ext"
	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibekit/bytemap"
)

func sqlTypeToExtKind(t string) ext.Kind {
	var fold foldBuffer
	switch fold.upper(t) {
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
	var fold foldBuffer
	switch fold.upper(t) {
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
	case wasmExportEvalI64Batch:
		return "i64"
	case wasmExportEvalF64Batch:
		return "f64"
	case wasmExportEvalF32Batch:
		return "f32"
	case wasmExportEvalI64BinaryBatch:
		return "i64_binary"
	case wasmExportEvalBytesBatch:
		return "bytes"
	case wasmExportEvalF32Dot:
		return "f32_dot"
	case wasmExportEvalF32Cosine:
		return "f32_cosine"
	case wasmExportEvalF32L2:
		return "f32_l2"
	default:
		return ""
	}
}

func inferBatchSymbol(params []sqlast.FunctionParam, retType string, hasExport func(string) bool) string {
	if hasExport == nil {
		return ""
	}
	switch len(params) {
	case 1:
		switch params[0].Type {
		case "BIGINT", "INTEGER":
			if hasExport(wasmExportEvalI64Batch) {
				return wasmExportEvalI64Batch
			}
		case "DOUBLE":
			if hasExport(wasmExportEvalF64Batch) {
				return wasmExportEvalF64Batch
			}
		case "REAL":
			if hasExport(wasmExportEvalF32Batch) {
				return wasmExportEvalF32Batch
			}
			if hasExport(wasmExportEvalF64Batch) {
				return wasmExportEvalF64Batch
			}
		case "TEXT", "BYTEA":
			if hasExport(wasmExportEvalBytesBatch) {
				return wasmExportEvalBytesBatch
			}
		}
	case 2:
		if (params[0].Type == "BIGINT" || params[0].Type == "INTEGER") &&
			(params[1].Type == "BIGINT" || params[1].Type == "INTEGER") &&
			hasExport(wasmExportEvalI64BinaryBatch) {
			return wasmExportEvalI64BinaryBatch
		}
		if params[0].Type == "VECTOR" && params[1].Type == "VECTOR" {
			if hasExport(wasmExportEvalF32Cosine) {
				return wasmExportEvalF32Cosine
			}
			if hasExport(wasmExportEvalF32Dot) {
				return wasmExportEvalF32Dot
			}
			if hasExport(wasmExportEvalF32L2) {
				return wasmExportEvalF32L2
			}
		}
	}
	_ = retType
	return ""
}

func canonicalWASMOpSQLType(t string) string {
	var fold foldBuffer
	switch fold.upper(strings.TrimSpace(t)) {
	case "BIGINT", "INT8", "INTEGER", "INT", "INT4", "SMALLINT", "INT2":
		return "BIGINT"
	case "DOUBLE", "DOUBLE PRECISION", "FLOAT8":
		return "DOUBLE"
	case "REAL", "FLOAT4", "FLOAT":
		return "REAL"
	case "BOOLEAN", "BOOL":
		return "BOOLEAN"
	case "BYTEA":
		return "BYTEA"
	case "JSON", "JSONB":
		return "JSONB"
	case "VECTOR":
		return "VECTOR"
	case "TEXT", "VARCHAR", "CHARACTER VARYING", "CHAR", "CHARACTER":
		return "TEXT"
	default:
		return fold.upper(strings.TrimSpace(t))
	}
}

func wasmOpParamCompatible(sqlType, opType string) bool {
	return canonicalWASMOpSQLType(sqlType) == canonicalWASMOpSQLType(opType)
}

func wasmOpResultCompatible(sqlType, opType string) bool {
	st := canonicalWASMOpSQLType(sqlType)
	ot := canonicalWASMOpSQLType(opType)
	if st == ot {
		return true
	}
	// Allow SQL DOUBLE to receive float32 REAL results (widening without loss).
	return st == "DOUBLE" && ot == "REAL"
}

func inferWASMOpBatchKind(spec WASMOpSpec) string {
	if !spec.Strict || spec.Kind != "scalar" {
		return ""
	}
	rt := canonicalWASMOpSQLType(spec.ResultType)
	switch len(spec.ParamTypes) {
	case 1:
		pt := canonicalWASMOpSQLType(spec.ParamTypes[0])
		switch {
		case pt == "BIGINT" && rt == "BIGINT":
			return "i64"
		case pt == "DOUBLE" && rt == "DOUBLE":
			return "f64"
		case pt == "REAL" && (rt == "REAL" || rt == "DOUBLE"):
			return "f32"
		case (pt == "TEXT" || pt == "BYTEA" || pt == "JSONB") && (rt == "TEXT" || rt == "JSONB"):
			return "bytes"
		}
	case 2:
		if canonicalWASMOpSQLType(spec.ParamTypes[0]) == "BIGINT" &&
			canonicalWASMOpSQLType(spec.ParamTypes[1]) == "BIGINT" &&
			rt == "BIGINT" {
			return "i64_binary"
		}
	}
	return ""
}

func compileWASMFunc(ctx context.Context, meta persistedWASMFunc, wasmBytes []byte) (*compiledWASMFunc, error) {
	rt := RegisteredWASMRuntime()
	if rt == nil {
		return nil, ErrWASMRuntimeUnavailable
	}
	mod, err := rt.Compile(ctx, wasmBytes, WASMRuntimeConfig{
		MaxMemoryPages: DefaultWASMMaxMemoryPages,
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

	extMod, isExtMod := mod.(WASMExtensionModule)
	symbol := strings.TrimSpace(meta.Symbol)

	// Auto-detect export when SYMBOL was omitted.
	if symbol == "" {
		if isExtMod && extMod.HasExtensionOp(meta.Name) {
			symbol = meta.Name
		} else if _, _, found := mod.ResolveFunc(meta.Name); found {
			symbol = meta.Name
		} else if inferred := inferBatchSymbol(meta.Params, meta.ReturnType, mod.HasBatchExport); inferred != "" {
			symbol = inferred
		}
		if symbol == "" {
			symbol = meta.Name
		}
	}

	retExt := sqlTypeToExtKind(meta.ReturnType)
	fn := &compiledWASMFunc{
		meta:       meta,
		mod:        mod,
		retExtKind: retExt,
		strict:     meta.Strict,
	}
	fn.meta.Symbol = symbol

	// Self-describing VDBX Extension ABI v1 op path.
	if isExtMod && extMod.HasExtensionOp(symbol) {
		spec, found := extMod.ExtensionOp(symbol)
		if !found {
			return nil, fmt.Errorf("vibedb: WASM extension op %q not found for function %q", symbol, meta.Name)
		}
		if spec.Kind != "" && spec.Kind != "scalar" {
			return nil, fmt.Errorf("vibedb: WASM extension op %q has kind %q (only scalar ops are supported by CREATE FUNCTION)", symbol, spec.Kind)
		}
		if spec.ResultType == "" {
			return nil, fmt.Errorf("vibedb: WASM extension op %q declares no result type for function %q", symbol, meta.Name)
		}
		if len(spec.ParamTypes) != len(meta.Params) {
			return nil, fmt.Errorf("vibedb: WASM extension op %q expects %d parameters, SQL declaration has %d for %q",
				symbol, len(spec.ParamTypes), len(meta.Params), meta.Name)
		}
		for i, p := range meta.Params {
			if !wasmOpParamCompatible(p.Type, spec.ParamTypes[i]) {
				return nil, fmt.Errorf("vibedb: WASM extension op %q parameter %d has type %s, SQL declaration has %s for %q",
					symbol, i, spec.ParamTypes[i], p.Type, meta.Name)
			}
		}
		if !wasmOpResultCompatible(meta.ReturnType, spec.ResultType) {
			return nil, fmt.Errorf("vibedb: WASM extension op %q returns %s, SQL declaration returns %s for %q",
				symbol, spec.ResultType, meta.ReturnType, meta.Name)
		}
		opRunner, err := extMod.NewOpRunner(ctx, symbol, WASMRuntimeConfig{
			MaxMemoryPages: DefaultWASMMaxMemoryPages,
			MaxInstances:   DefaultWASMMaxInstances,
			Prewarm:        2,
		})
		if err != nil {
			return nil, fmt.Errorf("vibedb: initialize WASM extension op runner for %q (%s): %w", meta.Name, symbol, err)
		}
		fn.op = opRunner
		fn.strict = meta.Strict || spec.Strict
		if opBatch, hasBatch := opRunner.(WASMOpBatchRunner); hasBatch {
			effSpec := spec
			effSpec.Strict = fn.strict
			effSpec.ResultType = meta.ReturnType
			if bk := inferWASMOpBatchKind(effSpec); bk != "" {
				// Avoid query/ext_eval_batch.go formatting BYTEA as raw string instead of \x<hex>.
				if bk != "bytes" || retExt == ext.KindText {
					fn.opBatch = opBatch
					fn.batchKind = bk
				}
			}
		}
		ok = true
		return fn, nil
	}

	batchKind := classifyBatchSymbol(symbol)
	fn.batchKind = batchKind

	if batchKind != "" {
		runner, err := mod.NewBatchRunner(ctx, WASMRuntimeConfig{
			MaxMemoryPages: DefaultWASMMaxMemoryPages,
			MaxInstances:   DefaultWASMMaxInstances,
			Prewarm:        2,
		})
		if err != nil {
			return nil, fmt.Errorf("vibedb: initialize WASM batch runner for %q (%s): %w", meta.Name, symbol, err)
		}
		valid := false
		switch batchKind {
		case "i64", "f64", "f32", "bytes":
			valid = runner.HasExport(symbol) && len(meta.Params) == 1
		case "i64_binary", "f32_dot", "f32_cosine", "f32_l2":
			valid = runner.HasExport(symbol) && len(meta.Params) == 2
		}
		if !valid {
			runner.Close()
			return nil, fmt.Errorf("vibedb: WASM batch export %q not found or arity mismatch for %q", symbol, meta.Name)
		}
		fn.runner = runner
		ok = true
		return fn, nil
	}

	// Direct scalar WASM function export.
	numParams, numResults, found := mod.ResolveFunc(symbol)
	if !found {
		return nil, fmt.Errorf("vibedb: WASM export %q not found for function %q", symbol, meta.Name)
	}
	if numParams != len(meta.Params) || numResults != 1 {
		return nil, fmt.Errorf("vibedb: WASM export %q signature (%d)->(%d) does not match SQL declaration (%d)->(1)",
			symbol, numParams, numResults, len(meta.Params))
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
	scalar, err := mod.NewScalarRunner(ctx, symbol, WASMRuntimeConfig{
		MaxMemoryPages: DefaultWASMMaxMemoryPages,
		MaxInstances:   DefaultWASMMaxInstances,
		Prewarm:        2,
	})
	if err != nil {
		return nil, fmt.Errorf("vibedb: initialize WASM scalar runner for %q: %w", meta.Name, err)
	}
	fn.scalar = scalar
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
		handled, err := c.changeTriggerFunctionLocked(prepared)
		if err != nil {
			return nil, err
		}
		if !handled {
			return nil, &wasmFuncError{
				code: "0A000",
				msg:  "vibedb: non-trigger functions are not supported in memory mode",
			}
		}
		return result{}, nil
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
		canon := lowerASCIIOwned(strings.TrimSpace(stmt.Name))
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

		var nextWASM []compiledWASMFunc
		if exists {
			nextWASM = slices.Clone(cur.wasm)
			nextWASM[oldSlot] = *compiled
		} else {
			nextWASM = make([]compiledWASMFunc, len(cur.wasm)+1)
			copy(nextWASM, cur.wasm)
			nextWASM[len(cur.wasm)] = *compiled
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
		canon := lowerASCIIOwned(strings.TrimSpace(stmt.Name))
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
		nextWASM := make([]compiledWASMFunc, 0, len(cur.wasm)-1)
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
	var loadedWASM []compiledWASMFunc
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
			loaded := make([]compiledWASMFunc, 0, len(doc.Functions))
			var seen bytemap.Table[uint32]
			for _, rec := range doc.Functions {
				wasmBytes, decErr := decodeWASMFunctionSource(rec.WasmBase64)
				if decErr != nil {
					for i := range loaded {
						loaded[i].Close()
					}
					return nil, fmt.Errorf("vibedb: restore WASM function %q: %w", rec.Name, decErr)
				}
				rec.Name = lowerASCIIOwned(rec.Name)
				compiled, compErr := compileWASMFunc(context.Background(), rec, wasmBytes)
				if compErr != nil {
					for i := range loaded {
						loaded[i].Close()
					}
					return nil, fmt.Errorf("vibedb: restore WASM function %q: %w", rec.Name, compErr)
				}
				if prevIdx, dup := seen.GetString(rec.Name); dup {
					loaded[prevIdx].Close()
					loaded[prevIdx] = *compiled
				} else {
					seen.PutString(rec.Name, uint32(len(loaded)))
					loaded = append(loaded, *compiled)
				}
			}
			loadedWASM = loaded
		}
	}
	if err := d.loadSQLFuncsIntoLocked(reg); err != nil {
		for i := range loadedWASM {
			loadedWASM[i].Close()
		}
		return nil, err
	}
	if len(loadedWASM) > 0 || (reg.sqlReg != nil && reg.sqlReg.Count() > 0) {
		reg.snap.Store(buildWASMFuncSnapshot(loadedWASM, rebuildSQLFuncSlice(reg.sqlReg)))
	}
	d.wasmFuncs = reg
	return reg, nil
}

func (d *database) persistWASMFuncsLocked(funcs []compiledWASMFunc) error {
	path := d.wasmFuncsFilePath()
	if path == "" {
		return nil
	}
	doc := persistedWASMFuncCatalog{
		Version:   1,
		Functions: make([]persistedWASMFunc, 0, len(funcs)),
	}
	for i := range funcs {
		doc.Functions = append(doc.Functions, funcs[i].meta)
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
