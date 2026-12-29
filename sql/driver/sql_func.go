package driver

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"

	ext "github.com/thesyncim/vibedb-ext"
	"github.com/thesyncim/vibedb/internal/sqlfunc"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibemem/memlife"
)

const sqlFunctionsSidecarFilename = "sql_functions.json"

type sqlFuncScratch struct {
	eval    *sqlfunc.EvalScratch
	sfArgs  [8]sqlfunc.Value
	sfSlice []sqlfunc.Value
	extBuf  []byte
}

var sqlFuncScratchPool = memlife.NewPool[sqlFuncScratch](func() *sqlFuncScratch {
	return &sqlFuncScratch{
		eval:   sqlfunc.NewEvalScratch(),
		extBuf: make([]byte, 0, 128),
	}
}, (*sqlFuncScratch).resetForPool)

func (s *sqlFuncScratch) resetForPool() bool {
	clear(s.sfArgs[:])
	s.sfSlice = memlife.ResetSlice(s.sfSlice[:cap(s.sfSlice)], 256)
	s.extBuf = memlife.ReuseBytes(s.extBuf, 64<<10)
	s.eval.ReleaseFrame()
	s.eval.Reset()
	s.eval.SetExtLookup(nil)
	return true
}

// compiledSQLFunc adapts one or more overloads of a compiled LANGUAGE sql or
// LANGUAGE plpgsql stored function in sqlfunc.Registry to query.CustomFunc with
// 0 B/op, 0 allocs/op on warm evaluations.
type compiledSQLFunc struct {
	reg              *sqlfunc.Registry
	name             string
	single           *sqlfunc.CompiledFunc // non-nil when there is a single overload
	singleIsArr      [8]bool
	singleIsArrSlice []bool // heap fallback when len(params) > 8
	singleMin        int
	singleMax        int
	retKind          ext.Kind
}

var _ query.CustomFunc = (*compiledSQLFunc)(nil)

func (f *compiledSQLFunc) ReturnKind() ext.Kind { return f.retKind }

// Strict returns false so query/ext_eval forwards NULL arguments into the VM,
// where each overload's own STRICT / CALLED ON NULL INPUT attribute is enforced.
func (f *compiledSQLFunc) Strict() bool { return false }

func (f *compiledSQLFunc) EvalScalarInto(dst []byte, args []ext.Arg) ([]byte, ext.Kind, bool, error) {
	sc := sqlFuncScratchPool.Get()
	defer sqlFuncScratchPool.Put(sc)

	var fn *sqlfunc.CompiledFunc
	var paramIsArr []bool
	if f.single != nil && len(args) >= f.singleMin && len(args) <= f.singleMax {
		fn = f.single
		if f.singleIsArrSlice != nil {
			paramIsArr = f.singleIsArrSlice
		} else {
			paramIsArr = f.singleIsArr[:]
		}
	} else {
		var ok bool
		fn, ok = f.reg.Lookup(f.name, len(args))
		if !ok {
			return dst, ext.KindNull, false, fmt.Errorf("vibedb: function %s(%d args) does not exist", f.name, len(args))
		}
	}

	var sfArgs []sqlfunc.Value
	if len(args) <= len(sc.sfArgs) {
		sfArgs = sc.sfArgs[:len(args)]
	} else {
		if cap(sc.sfSlice) < len(args) {
			sc.sfSlice = make([]sqlfunc.Value, len(args))
		}
		sfArgs = sc.sfSlice[:len(args)]
	}
	for i := range args {
		isArr := i < len(paramIsArr) && paramIsArr[i]
		sfArgs[i] = extArgToSQLFuncValue(args[i], isArr)
	}

	val, err := fn.EvalInto(sfArgs, sc.eval)
	if err != nil {
		return dst, ext.KindNull, false, err
	}
	return sqlFuncValueToExtResult(dst, val)
}

func extArgToSQLFuncValue(a ext.Arg, expectArray bool) sqlfunc.Value {
	switch a.Kind {
	case ext.KindNull:
		return sqlfunc.NullValue()
	case ext.KindBool:
		return sqlfunc.BoolValue(a.Bool)
	case ext.KindInt64:
		return sqlfunc.Int64Value(a.Int64)
	case ext.KindFloat64:
		return sqlfunc.Float64Value(a.Float)
	case ext.KindBytes:
		return sqlfunc.BytesValue(a.Bytes)
	case ext.KindText, ext.KindUUID:
		if expectArray || (len(a.Bytes) >= 2 && (a.Bytes[0] == '[' || a.Bytes[0] == '{')) {
			if expectArray {
				return sqlfunc.ArrayValue(a.Bytes)
			}
		}
		return sqlfunc.TextValue(a.Bytes)
	default:
		return sqlfunc.TextValue(a.Bytes)
	}
}

func sqlFuncValueToExtResult(dst []byte, val sqlfunc.Value) ([]byte, ext.Kind, bool, error) {
	switch val.Kind {
	case sqlfunc.KindNull:
		return dst, ext.KindNull, true, nil
	case sqlfunc.KindBool:
		return ext.AppendBool(dst, val.Bool), ext.KindBool, false, nil
	case sqlfunc.KindInt64:
		return ext.AppendInt64(dst, val.Int64), ext.KindInt64, false, nil
	case sqlfunc.KindFloat64:
		return ext.AppendFloat64(dst, val.Float), ext.KindFloat64, false, nil
	case sqlfunc.KindBytes:
		return append(dst, val.Bytes...), ext.KindBytes, false, nil
	case sqlfunc.KindText, sqlfunc.KindArray:
		return append(dst, val.Bytes...), ext.KindText, false, nil
	default:
		return append(dst, val.Bytes...), ext.KindText, false, nil
	}
}

func sqlFuncReturnExtKind(retType string) ext.Kind {
	var fold foldBuffer
	t := fold.upper(strings.TrimSpace(retType))
	if strings.HasSuffix(t, "[]") {
		return ext.KindText
	}
	switch t {
	case "BIGINT", "INT8", "INT", "INTEGER", "INT4", "SMALLINT", "INT2":
		return ext.KindInt64
	case "DOUBLE", "DOUBLE PRECISION", "FLOAT8", "FLOAT", "REAL", "FLOAT4", "NUMERIC", "DECIMAL":
		return ext.KindFloat64
	case "BOOL", "BOOLEAN":
		return ext.KindBool
	case "BYTEA":
		return ext.KindBytes
	default:
		return ext.KindText
	}
}

// makeSQLFuncExtLookup bridges internal/sqlfunc external function invocations
// (such as public.unaccent('public.unaccent', input_text)) to VibeDB's live
// ext.Manager with 0 B/op, 0 allocs/op on warm calls.
func makeSQLFuncExtLookup(extMgr *ext.Manager) sqlfunc.ExtLookupFunc {
	return func(name string, args []sqlfunc.Value, scratch *sqlfunc.EvalScratch) (sqlfunc.Value, bool, error) {
		var fold foldBuffer
		bare := fold.lower(stripFunctionSchemaPrefix(name))
		var def *ext.ScalarFuncDef
		var ok bool
		if extMgr != nil {
			def, ok = extMgr.LookupScalar(bare)
		}
		if !ok && bare == "unaccent" {
			// Allow PostgreSQL's canonical immutable_unaccent wrapper to invoke
			// ext.AppendUnaccent directly even before CREATE EXTENSION unaccent.
			if len(args) == 0 || len(args) > 2 {
				return sqlfunc.NullValue(), true, fmt.Errorf("unaccent expects 1 or 2 arguments, got %d", len(args))
			}
			src := args[len(args)-1]
			if src.Kind == sqlfunc.KindNull {
				return sqlfunc.NullValue(), true, nil
			}
			arena := scratch.Arena()
			start := len(arena)
			arena = ext.AppendUnaccent(arena, src.Bytes)
			scratch.SetArena(arena)
			return sqlfunc.TextValue(arena[start:]), true, nil
		}
		if !ok {
			return sqlfunc.NullValue(), false, nil
		}
		if len(args) < def.MinArgs || (def.MaxArgs >= 0 && len(args) > def.MaxArgs) {
			return sqlfunc.NullValue(), true, fmt.Errorf("function %s expects %d..%d arguments, got %d", def.Name, def.MinArgs, def.MaxArgs, len(args))
		}
		if def.Strict {
			for i := range args {
				if args[i].Kind == sqlfunc.KindNull {
					return sqlfunc.NullValue(), true, nil
				}
			}
		}

		var argBuf [8]ext.Arg
		var extArgs []ext.Arg
		if len(args) <= len(argBuf) {
			extArgs = argBuf[:len(args)]
		} else {
			extArgs = make([]ext.Arg, len(args))
		}
		for i := range args {
			extArgs[i] = sqlFuncValueToExtArg(args[i])
		}

		arena := scratch.Arena()
		start := len(arena)
		out, kind, isNull, err := def.Func.EvalInto(arena, extArgs)
		if err != nil {
			scratch.SetArena(arena[:start])
			return sqlfunc.NullValue(), true, err
		}
		if isNull || kind == ext.KindNull {
			scratch.SetArena(arena[:start])
			return sqlfunc.NullValue(), true, nil
		}
		switch kind {
		case ext.KindBool:
			b := ext.DecodeBool(out[start:])
			scratch.SetArena(out[:start])
			return sqlfunc.BoolValue(b), true, nil
		case ext.KindInt64:
			v := ext.DecodeInt64(out[start:])
			scratch.SetArena(out[:start])
			return sqlfunc.Int64Value(v), true, nil
		case ext.KindFloat64:
			f := ext.DecodeFloat64(out[start:])
			scratch.SetArena(out[:start])
			return sqlfunc.Float64Value(f), true, nil
		case ext.KindBytes:
			scratch.SetArena(out)
			return sqlfunc.BytesValue(out[start:]), true, nil
		default:
			scratch.SetArena(out)
			return sqlfunc.TextValue(out[start:]), true, nil
		}
	}
}

func sqlFuncValueToExtArg(v sqlfunc.Value) ext.Arg {
	switch v.Kind {
	case sqlfunc.KindNull:
		return ext.NullArg()
	case sqlfunc.KindBool:
		return ext.BoolArg(v.Bool)
	case sqlfunc.KindInt64:
		return ext.Int64Arg(v.Int64)
	case sqlfunc.KindFloat64:
		return ext.Float64Arg(v.Float)
	case sqlfunc.KindBytes:
		return ext.BytesArg(v.Bytes)
	default:
		return ext.TextArg(v.Bytes)
	}
}

func stripFunctionSchemaPrefix(name string) string {
	dot := strings.LastIndexByte(name, '.')
	if dot >= 0 {
		name = name[dot+1:]
	}
	return strings.TrimSpace(name)
}

func (d *database) sqlFuncsFilePath() string {
	if d == nil || d.dataDir == "" {
		return ""
	}
	return filepath.Join(d.dataDir, sqlFunctionsSidecarFilename)
}

func rebuildSQLFuncSlice(sqlReg *sqlfunc.Registry) []compiledSQLFunc {
	if sqlReg == nil || sqlReg.Count() == 0 {
		return nil
	}
	specs := sqlReg.List()
	slices.SortFunc(specs, func(a, b sqlfunc.FuncSpec) int {
		return strings.Compare(a.Name, b.Name)
	})
	out := make([]compiledSQLFunc, 0, len(specs))
	for i := 0; i < len(specs); {
		sp := specs[i]
		j := i + 1
		for j < len(specs) && specs[j].Name == sp.Name {
			j++
		}
		entry := compiledSQLFunc{
			reg:     sqlReg,
			name:    sp.Name,
			retKind: sqlFuncReturnExtKind(sp.ReturnType),
		}
		if j-i == 1 {
			if fn, ok := sqlReg.Lookup(sp.QualifiedName(), len(sp.Params)); ok {
				entry.single = fn
				entry.singleMin = sp.MinArgs()
				entry.singleMax = len(sp.Params)
				if len(sp.Params) <= len(entry.singleIsArr) {
					for k, p := range sp.Params {
						if strings.HasSuffix(strings.TrimSpace(p.Type), "[]") {
							entry.singleIsArr[k] = true
						}
					}
				} else {
					entry.singleIsArrSlice = make([]bool, len(sp.Params))
					for k, p := range sp.Params {
						if strings.HasSuffix(strings.TrimSpace(p.Type), "[]") {
							entry.singleIsArrSlice[k] = true
						}
					}
				}
			}
		}
		out = append(out, entry)
		i = j
	}
	return out
}

func (d *database) execCreateSQLFuncLocked(reg *wasmFuncRegistry, cur *wasmFuncSnapshot, stmt *sqlast.CreateFunctionStmt, rawSource string) error {
	if reg.sqlReg == nil {
		reg.sqlReg = sqlfunc.NewRegistry()
		reg.sqlReg.SetExtLookup(makeSQLFuncExtLookup(d.extensions))
	}
	ddl := stmt.RawDDL
	if strings.TrimSpace(ddl) == "" {
		ddl = rawSource
	}
	if _, err := reg.sqlReg.RegisterDDL(ddl); err != nil {
		if errors.Is(err, sqlfunc.ErrFunctionExists) {
			return &wasmFuncError{
				code: "42723",
				msg:  err.Error(),
			}
		}
		return fmt.Errorf("vibedb: create %s function %q: %w", stmt.Language, stmt.Name, err)
	}
	if path := d.sqlFuncsFilePath(); path != "" {
		if err := reg.sqlReg.Save(path); err != nil {
			return fmt.Errorf("vibedb: persist SQL functions catalog: %w", err)
		}
	}
	reg.snap.Store(buildWASMFuncSnapshot(cur.wasm, rebuildSQLFuncSlice(reg.sqlReg)))
	return nil
}

func (d *database) tryDropSQLFuncLocked(reg *wasmFuncRegistry, cur *wasmFuncSnapshot, stmt *sqlast.DropFunctionStmt) (bool, error) {
	if reg.sqlReg == nil || reg.sqlReg.Count() == 0 {
		return false, nil
	}
	name := lowerASCIIOwned(strings.TrimSpace(stmt.Name))
	if stmt.Schema != "" {
		name = lowerASCIIOwned(strings.TrimSpace(stmt.Schema)) + "." + name
	}
	arity := -1
	if stmt.HasArity {
		arity = stmt.Arity
	}
	dropped := reg.sqlReg.DropIfExists(name, arity)
	if !dropped {
		return false, nil
	}
	if path := d.sqlFuncsFilePath(); path != "" {
		if err := reg.sqlReg.Save(path); err != nil {
			return true, fmt.Errorf("vibedb: persist SQL functions catalog: %w", err)
		}
	}
	reg.snap.Store(buildWASMFuncSnapshot(cur.wasm, rebuildSQLFuncSlice(reg.sqlReg)))
	return true, nil
}

func (d *database) loadSQLFuncsIntoLocked(reg *wasmFuncRegistry) error {
	reg.sqlReg = sqlfunc.NewRegistry()
	reg.sqlReg.SetExtLookup(makeSQLFuncExtLookup(d.extensions))
	path := d.sqlFuncsFilePath()
	if path == "" {
		return nil
	}
	if _, err := os.Stat(path); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return fmt.Errorf("vibedb: stat SQL functions catalog %s: %w", path, err)
	}
	if err := reg.sqlReg.Load(path); err != nil {
		return fmt.Errorf("vibedb: load SQL functions catalog %s: %w", path, err)
	}
	return nil
}
