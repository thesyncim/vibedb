package driver

import (
	"context"
	"database/sql"
	"fmt"
	"path/filepath"
	"strings"
	"testing"

	ext "github.com/thesyncim/vibedb-ext"
	sqlast "github.com/thesyncim/vibedb-ext/sql"
)

type sumStackWASMRunner struct{}

func (sumStackWASMRunner) CallI64(context.Context, int64) (int64, error)     { return 0, nil }
func (sumStackWASMRunner) CallF64(context.Context, float64) (float64, error) { return 0, nil }
func (sumStackWASMRunner) CallI32(context.Context, int32) (int32, error)     { return 0, nil }
func (sumStackWASMRunner) Close()                                            {}
func (sumStackWASMRunner) CallWithStack(_ context.Context, stack []uint64) error {
	var sum uint64
	for _, v := range stack {
		sum += v
	}
	stack[0] = sum
	return nil
}

func TestCreateFunction100ParamsAndWideArray(t *testing.T) {
	db, err := sql.Open("vibedb", filepath.Join(t.TempDir(), "funcs.vdb"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	// 20-param function with an array parameter past slot 8 (position 15).
	params := make([]string, 20)
	args := make([]string, 20)
	for i := range 20 {
		if i == 14 {
			params[i] = fmt.Sprintf("a%d INTEGER[]", i)
			args[i] = "'[10,20]'"
		} else {
			params[i] = fmt.Sprintf("a%d INTEGER", i)
			args[i] = fmt.Sprintf("%d", i+1)
		}
	}
	ddl := fmt.Sprintf("CREATE FUNCTION fn20(%s) RETURNS INTEGER LANGUAGE sql AS $$ SELECT $1 + $10 + $20 $$", strings.Join(params, ", "))
	if _, err := db.Exec(ddl); err != nil {
		t.Fatalf("CREATE FUNCTION 20 params: %v", err)
	}
	var got int64
	if err := db.QueryRow("SELECT fn20(" + strings.Join(args, ", ") + ")").Scan(&got); err != nil {
		t.Fatalf("SELECT fn20: %v", err)
	}
	if got != 1+10+20 {
		t.Fatalf("fn20 = %d, want 31", got)
	}

	// 100-param function.
	p100 := make([]string, 100)
	a100 := make([]string, 100)
	for i := range 100 {
		p100[i] = fmt.Sprintf("p%d INTEGER", i)
		a100[i] = fmt.Sprintf("%d", i+1)
	}
	ddl100 := fmt.Sprintf("CREATE FUNCTION fn100(%s) RETURNS INTEGER LANGUAGE sql AS $$ SELECT $1 + $50 + $100 $$", strings.Join(p100, ", "))
	if _, err := db.Exec(ddl100); err != nil {
		t.Fatalf("CREATE FUNCTION 100 params: %v", err)
	}
	if err := db.QueryRow("SELECT fn100(" + strings.Join(a100, ", ") + ")").Scan(&got); err != nil {
		t.Fatalf("SELECT fn100: %v", err)
	}
	if got != 1+50+100 {
		t.Fatalf("fn100 = %d, want 151", got)
	}
}

func TestWASMFuncEvalScalarStackFallback(t *testing.T) {
	kinds := make([]wasmScalarKind, 12)
	args := make([]ext.Arg, 12)
	var want int64
	for i := range 12 {
		kinds[i] = wasmScalarI64
		args[i] = ext.Int64Arg(int64(i + 1))
		want += int64(i + 1)
	}
	fn := &compiledWASMFunc{
		meta:       persistedWASMFunc{Name: "sum12", ReturnType: "BIGINT", Params: make([]sqlast.FunctionParam, 12)},
		scalar:     sumStackWASMRunner{},
		paramKinds: kinds,
		retScalar:  wasmScalarI64,
		retExtKind: ext.KindInt64,
	}
	out, kind, isNull, err := fn.EvalScalarInto(nil, args)
	if err != nil || isNull || kind != ext.KindInt64 {
		t.Fatalf("EvalScalarInto: kind=%v null=%v err=%v", kind, isNull, err)
	}
	if got := ext.DecodeInt64(out); got != want {
		t.Fatalf("got %d, want %d", got, want)
	}
}
