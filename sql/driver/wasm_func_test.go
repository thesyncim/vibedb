package driver

import (
	"bytes"
	"context"
	stdsql "database/sql"
	"encoding/base64"
	"errors"
	"fmt"
	"math"
	"path/filepath"
	"runtime/debug"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store"
)

func buildMinimalScalarWASM() []byte {
	return []byte{0x00, 0x61, 0x73, 0x6d, 0x01, 0x00, 0x00, 0x00}
}

type mockWASMRuntime struct {
	compiles atomic.Int64
	closes   atomic.Int64
	exports  map[string]mockWASMSig
}

type mockWASMSig struct {
	params  int
	results int
}

func (r *mockWASMRuntime) Compile(_ context.Context, wasmBytes []byte, _ WASMRuntimeConfig) (WASMModule, error) {
	if len(wasmBytes) < 8 || string(wasmBytes[:4]) != "\x00asm" {
		return nil, errors.New("invalid wasm header")
	}
	r.compiles.Add(1)
	return &mockWASMModule{rt: r}, nil
}

type mockWASMModule struct {
	rt     *mockWASMRuntime
	closed atomic.Bool
}

func (m *mockWASMModule) ResolveFunc(name string) (int, int, bool) {
	sig, ok := m.rt.exports[name]
	if !ok {
		return 0, 0, false
	}
	return sig.params, sig.results, true
}

func (m *mockWASMModule) HasBatchExport(symbol string) bool {
	_, ok := m.rt.exports[symbol]
	return ok
}

func (m *mockWASMModule) NewBatchRunner(_ context.Context, _ WASMRuntimeConfig) (WASMBatchRunner, error) {
	return &mockWASMBatchRunner{mod: m}, nil
}

func (m *mockWASMModule) NewScalarRunner(_ context.Context, symbol string, _ WASMRuntimeConfig) (WASMScalarRunner, error) {
	return &mockWASMScalarRunner{mod: m, symbol: symbol}, nil
}

func (m *mockWASMModule) Close(_ context.Context) error {
	if m.closed.CompareAndSwap(false, true) {
		m.rt.closes.Add(1)
	}
	return nil
}

type mockWASMBatchRunner struct {
	mod    *mockWASMModule
	closed atomic.Bool
}

func (b *mockWASMBatchRunner) HasExport(symbol string) bool {
	return b.mod.HasBatchExport(symbol)
}

func (b *mockWASMBatchRunner) EvalI64Batch(_ context.Context, in, dst []int64) error {
	for i, v := range in {
		dst[i] = v*3 + 7
	}
	return nil
}

func (b *mockWASMBatchRunner) EvalF64Batch(_ context.Context, in, dst []float64) error {
	for i, v := range in {
		dst[i] = v*1.5 + 2.25
	}
	return nil
}

func (b *mockWASMBatchRunner) EvalF32Batch(_ context.Context, in, dst []float32) error {
	for i, v := range in {
		dst[i] = v*1.5 + 2.25
	}
	return nil
}

func (b *mockWASMBatchRunner) EvalI64BinaryBatch(_ context.Context, a, bb, dst []int64) error {
	for i := range a {
		dst[i] = a[i]*bb[i] - 19
	}
	return nil
}

func (b *mockWASMBatchRunner) EvalBytesBatch(_ context.Context, inData []byte, inOffsets []uint32, dstData []byte, dstOffsets []uint32) ([]byte, []uint32, error) {
	count := len(inOffsets) - 1
	out := dstData[:0]
	dstOffsets[0] = 0
	for i := range count {
		s := inData[inOffsets[i]:inOffsets[i+1]]
		out = append(out, bytes.ToUpper(s)...)
		dstOffsets[i+1] = uint32(len(out))
	}
	return out, dstOffsets[:count+1], nil
}

func (b *mockWASMBatchRunner) EvalF32Dot(_ context.Context, a, bb []float32) (float32, error) {
	var sum float32
	for i := range a {
		sum += a[i] * bb[i]
	}
	return sum, nil
}

func (b *mockWASMBatchRunner) EvalF32Cosine(_ context.Context, a, bb []float32) (float32, error) {
	return 1, nil
}

func (b *mockWASMBatchRunner) EvalF32L2(_ context.Context, a, bb []float32) (float32, error) {
	return 0, nil
}

func (b *mockWASMBatchRunner) Close() { b.closed.Store(true) }

type mockWASMScalarRunner struct {
	mod    *mockWASMModule
	symbol string
	closed atomic.Bool
}

func (s *mockWASMScalarRunner) CallI64(_ context.Context, a0 int64) (int64, error) {
	return a0*2 + 1, nil
}

func (s *mockWASMScalarRunner) CallF64(_ context.Context, a0 float64) (float64, error) {
	return a0 * 0.5, nil
}

func (s *mockWASMScalarRunner) CallI32(_ context.Context, a0 int32) (int32, error) {
	return a0*2 + 1, nil
}

func (s *mockWASMScalarRunner) CallWithStack(_ context.Context, stack []uint64) error {
	stack[0] = stack[0]*2 + 1
	return nil
}

func (s *mockWASMScalarRunner) Close() { s.closed.Store(true) }

func newTestMockWASMRuntime() *mockWASMRuntime {
	return &mockWASMRuntime{
		exports: map[string]mockWASMSig{
			wasmExportEvalI64Batch:       {params: 3, results: 1},
			wasmExportEvalF64Batch:       {params: 3, results: 1},
			wasmExportEvalF32Batch:       {params: 3, results: 1},
			wasmExportEvalI64BinaryBatch: {params: 4, results: 1},
			wasmExportEvalBytesBatch:     {params: 6, results: 1},
			wasmExportEvalF32Dot:         {params: 3, results: 1},
			"double_i64":                 {params: 1, results: 1},
			"half_f64":                   {params: 1, results: 1},
		},
	}
}

func installTestWASMRuntime(t *testing.T, rt WASMRuntime) {
	t.Helper()
	prev := RegisteredWASMRuntime()
	RegisterWASMRuntime(rt)
	t.Cleanup(func() { RegisterWASMRuntime(prev) })
}

func isDriverRaceDetector() bool {
	if bi, ok := debug.ReadBuildInfo(); ok {
		for _, s := range bi.Settings {
			if s.Key == "-race" && s.Value == "true" {
				return true
			}
		}
	}
	return false
}

func TestWASMRuntimeUnregisteredReturnsActionableError(t *testing.T) {
	installTestWASMRuntime(t, nil)

	dir := t.TempDir()
	db, err := stdsql.Open("vibedb", filepath.Join(dir, "nowasm.db"))
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer db.Close()

	wasmB64 := base64.StdEncoding.EncodeToString(buildMinimalScalarWASM())
	_, err = db.Exec(fmt.Sprintf(`CREATE FUNCTION my_scale(x BIGINT) RETURNS BIGINT LANGUAGE wasm AS '%s'`, wasmB64))
	if err == nil {
		t.Fatal("expected error when no WASM runtime is registered")
	}
	if !errors.Is(err, ErrWASMRuntimeUnavailable) {
		t.Fatalf("err = %v, want ErrWASMRuntimeUnavailable", err)
	}
	var diag interface{ SQLState() string }
	if !errors.As(err, &diag) || diag.SQLState() != "0A000" {
		t.Fatalf("err = %v, want SQLSTATE 0A000", err)
	}
	if !strings.Contains(err.Error(), "github.com/thesyncim/vibedb-wasm") {
		t.Fatalf("error %q should mention github.com/thesyncim/vibedb-wasm", err.Error())
	}

	// LANGUAGE sql must still work without a registered WASM runtime.
	if _, err := db.Exec(`CREATE FUNCTION sql_add(a BIGINT, b BIGINT) RETURNS BIGINT LANGUAGE sql AS 'SELECT a + b'`); err != nil {
		t.Fatalf("CREATE FUNCTION LANGUAGE sql failed without WASM runtime: %v", err)
	}
	var got int64
	if err := db.QueryRow(`SELECT sql_add(19, 23)`).Scan(&got); err != nil {
		t.Fatalf("SELECT sql_add: %v", err)
	}
	if got != 42 {
		t.Fatalf("sql_add(19, 23) = %d, want 42", got)
	}
}

func TestWASMFuncHookEndToEndAndPersistence(t *testing.T) {
	mock := newTestMockWASMRuntime()
	installTestWASMRuntime(t, mock)

	dir := t.TempDir()
	dsn := filepath.Join(dir, "wasm.db")
	wasmB64 := base64.StdEncoding.EncodeToString(buildMinimalScalarWASM())

	db, err := stdsql.Open("vibedb", dsn)
	if err != nil {
		t.Fatalf("open: %v", err)
	}

	ddls := []string{
		fmt.Sprintf(`CREATE FUNCTION my_scale(x BIGINT) RETURNS BIGINT LANGUAGE wasm AS '%s' SYMBOL 'vibedb_eval_i64_batch'`, wasmB64),
		fmt.Sprintf(`CREATE FUNCTION my_scale_f64(x DOUBLE) RETURNS DOUBLE LANGUAGE wasm AS '%s' SYMBOL 'vibedb_eval_f64_batch'`, wasmB64),
		fmt.Sprintf(`CREATE FUNCTION my_scale_f32(x REAL) RETURNS DOUBLE LANGUAGE wasm AS '%s' SYMBOL 'vibedb_eval_f32_batch'`, wasmB64),
		fmt.Sprintf(`CREATE FUNCTION my_quad(a BIGINT, b BIGINT) RETURNS BIGINT LANGUAGE wasm AS '%s' SYMBOL 'vibedb_eval_i64_binary_batch'`, wasmB64),
		fmt.Sprintf(`CREATE FUNCTION my_upper(s TEXT) RETURNS TEXT LANGUAGE wasm AS '%s' SYMBOL 'vibedb_eval_bytes_batch'`, wasmB64),
		fmt.Sprintf(`CREATE FUNCTION my_dot(a VECTOR, b VECTOR) RETURNS DOUBLE LANGUAGE wasm AS '%s' SYMBOL 'vibedb_eval_f32_dot'`, wasmB64),
		fmt.Sprintf(`CREATE FUNCTION double_i64(x BIGINT) RETURNS BIGINT LANGUAGE wasm AS '%s'`, wasmB64),
		fmt.Sprintf(`CREATE FUNCTION half_f64(x DOUBLE) RETURNS DOUBLE LANGUAGE wasm AS '%s'`, wasmB64),
	}
	for _, ddl := range ddls {
		if _, err := db.Exec(ddl); err != nil {
			t.Fatalf("Exec(%s): %v", ddl[:min(len(ddl), 80)], err)
		}
	}

	// Duplicate without OR REPLACE -> SQLSTATE 42723.
	if _, err := db.Exec(fmt.Sprintf(`CREATE FUNCTION my_scale(x BIGINT) RETURNS BIGINT LANGUAGE wasm AS '%s'`, wasmB64)); err == nil {
		t.Fatal("duplicate CREATE FUNCTION unexpectedly succeeded")
	} else {
		var diag interface{ SQLState() string }
		if !errors.As(err, &diag) || diag.SQLState() != "42723" {
			t.Fatalf("duplicate err = %v, want SQLSTATE 42723", err)
		}
	}

	if _, err := db.Exec(`CREATE TABLE items (id INTEGER PRIMARY KEY, val BIGINT, weight DOUBLE, label TEXT)`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	for i := 1; i <= 20; i++ {
		if _, err := db.Exec(`INSERT INTO items (id, val, weight, label) VALUES (?, ?, ?, ?)`,
			i, int64(i*10), float64(i)*0.5, fmt.Sprintf("item-%d", i)); err != nil {
			t.Fatalf("INSERT %d: %v", i, err)
		}
	}
	if _, err := db.Exec(`INSERT INTO items (id, val, weight, label) VALUES (21, NULL, NULL, NULL)`); err != nil {
		t.Fatalf("INSERT null row: %v", err)
	}

	rows, err := db.Query(`SELECT id, my_scale(val), my_scale_f64(weight), my_upper(label) FROM items`)
	if err != nil {
		t.Fatalf("batch SELECT: %v", err)
	}
	gotCount := 0
	for rows.Next() {
		var id int64
		var scaled stdsql.NullInt64
		var f64 stdsql.NullFloat64
		var up stdsql.NullString
		if err := rows.Scan(&id, &scaled, &f64, &up); err != nil {
			rows.Close()
			t.Fatalf("Scan: %v", err)
		}
		gotCount++
		if id == 21 {
			if scaled.Valid || f64.Valid || up.Valid {
				rows.Close()
				t.Fatalf("NULL row returned non-null: %+v %+v %+v", scaled, f64, up)
			}
			continue
		}
		wantI64 := (id*10)*3 + 7
		if !scaled.Valid || scaled.Int64 != wantI64 {
			rows.Close()
			t.Fatalf("id=%d my_scale = %+v, want %d", id, scaled, wantI64)
		}
		wantF64 := (float64(id)*0.5)*1.5 + 2.25
		if !f64.Valid || math.Abs(f64.Float64-wantF64) > 1e-6 {
			rows.Close()
			t.Fatalf("id=%d my_scale_f64 = %+v, want %v", id, f64, wantF64)
		}
		wantStr := fmt.Sprintf("ITEM-%d", id)
		if !up.Valid || up.String != wantStr {
			rows.Close()
			t.Fatalf("id=%d my_upper = %+v, want %q", id, up, wantStr)
		}
	}
	rows.Close()
	if gotCount != 21 {
		t.Fatalf("gotCount = %d, want 21", gotCount)
	}

	var q1, q2 int64
	var f32Res, halfRes, dotRes float64
	if err := db.QueryRow(`SELECT my_quad(5, 11), double_i64(21), my_scale_f32(4.0), half_f64(9.0), my_dot('[1,2,3]', '[4,5,6]')`).
		Scan(&q1, &q2, &f32Res, &halfRes, &dotRes); err != nil {
		t.Fatalf("scalar WASM SELECT: %v", err)
	}
	if q1 != 36 || q2 != 43 || math.Abs(f32Res-8.25) > 1e-5 || math.Abs(halfRes-4.5) > 1e-6 || math.Abs(dotRes-32.0) > 1e-4 {
		t.Fatalf("scalar WASM results mismatch: quad=%d double=%d f32=%v half=%v dot=%v", q1, q2, f32Res, halfRes, dotRes)
	}

	var filteredCount int64
	if err := db.QueryRow(`SELECT COUNT(*) FROM items WHERE my_scale(val) > 300`).Scan(&filteredCount); err != nil {
		t.Fatalf("WHERE WASM SELECT: %v", err)
	}
	if filteredCount != 11 {
		t.Fatalf("WHERE my_scale(val) > 300 count = %d, want 11", filteredCount)
	}

	if err := db.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	db2, err := stdsql.Open("vibedb", dsn)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer db2.Close()

	var afterReopen int64
	if err := db2.QueryRow(`SELECT my_scale(100)`).Scan(&afterReopen); err != nil {
		t.Fatalf("post-reopen my_scale(100): %v", err)
	}
	if afterReopen != 307 {
		t.Fatalf("post-reopen my_scale(100) = %d, want 307", afterReopen)
	}

	if _, err := db2.Exec(fmt.Sprintf(`CREATE OR REPLACE FUNCTION my_scale(x BIGINT) RETURNS BIGINT LANGUAGE wasm AS '%s' SYMBOL 'double_i64'`, wasmB64)); err != nil {
		t.Fatalf("CREATE OR REPLACE FUNCTION: %v", err)
	}
	var replaced int64
	if err := db2.QueryRow(`SELECT my_scale(100)`).Scan(&replaced); err != nil {
		t.Fatalf("post-replace my_scale(100): %v", err)
	}
	if replaced != 201 {
		t.Fatalf("post-replace my_scale(100) = %d, want 201", replaced)
	}

	if _, err := db2.Exec(`DROP FUNCTION my_scale`); err != nil {
		t.Fatalf("DROP FUNCTION: %v", err)
	}
	if _, err := db2.Exec(`DROP FUNCTION IF EXISTS my_scale`); err != nil {
		t.Fatalf("DROP FUNCTION IF EXISTS: %v", err)
	}
	if _, err := db2.Exec(`DROP FUNCTION my_scale`); err == nil {
		t.Fatal("DROP missing function unexpectedly succeeded")
	} else {
		var diag interface{ SQLState() string }
		if !errors.As(err, &diag) || diag.SQLState() != "42883" {
			t.Fatalf("DROP missing err = %v, want SQLSTATE 42883", err)
		}
	}
	if err := db2.QueryRow(`SELECT my_scale(100)`).Scan(&replaced); err == nil {
		t.Fatal("SELECT my_scale after DROP FUNCTION unexpectedly succeeded")
	}
	if err := db2.Close(); err != nil {
		t.Fatalf("Close db2: %v", err)
	}
	if got, want := mock.closes.Load(), mock.compiles.Load(); got != want {
		t.Fatalf("mock closes = %d, compiles = %d (want equal)", got, want)
	}
}

func TestWASMFuncZeroAlloc(t *testing.T) {
	if isDriverRaceDetector() {
		t.Skip("zero-alloc assertion skipped under -race")
	}
	installTestWASMRuntime(t, newTestMockWASMRuntime())

	ctx := context.Background()
	reg := newWASMFuncRegistry()
	defer reg.CloseAll()

	batchFn, err := compileWASMFunc(ctx, persistedWASMFunc{
		Name:       "my_scale",
		Params:     []sqlast.FunctionParam{{Name: "x", Type: "BIGINT"}},
		ReturnType: "BIGINT",
		Symbol:     "vibedb_eval_i64_batch",
		Strict:     true,
	}, buildMinimalScalarWASM())
	if err != nil {
		t.Fatalf("compile batch WASM: %v", err)
	}
	scalarFn, err := compileWASMFunc(ctx, persistedWASMFunc{
		Name:       "double_i64",
		Params:     []sqlast.FunctionParam{{Name: "x", Type: "BIGINT"}},
		ReturnType: "BIGINT",
		Symbol:     "double_i64",
		Strict:     true,
	}, buildMinimalScalarWASM())
	if err != nil {
		t.Fatalf("compile scalar WASM: %v", err)
	}
	reg.snap.Store(buildWASMFuncSnapshot([]compiledWASMFunc{*batchFn, *scalarFn}, nil))

	var seg store.Segment
	for i := 0; i < 256; i++ {
		if _, err := seg.Append([]byte(fmt.Sprintf(`{"id":%d,"val":%d}`, i+1, i*10))); err != nil {
			t.Fatal(err)
		}
	}
	src := query.FromSegment(&seg)

	for _, tc := range []struct {
		name string
		sql  string
	}{
		{"batch_i64", `SELECT id, my_scale(val) FROM items`},
		{"scalar_i64", `SELECT id, double_i64(val) FROM items`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var p sqlast.Parser
			p.SetFuncResolver(reg.HasFunc)
			var tree sqlast.Statement
			if err := p.ParseStatement(&tree, tc.sql); err != nil {
				t.Fatalf("ParseStatement: %v", err)
			}
			stmt, err := query.PrepareParsedStatement(tc.sql, tree.Select)
			if err != nil {
				t.Fatalf("PrepareParsedStatement: %v", err)
			}
			defer stmt.Release()

			var exec query.Exec
			exec.Options.Workers = 1
			exec.Options.CustomFuncs = reg

			for i := 0; i < 5; i++ {
				if _, err := stmt.RunInto(&exec, src, nil); err != nil {
					t.Fatalf("warmup: %v", err)
				}
			}

			allocs := testing.AllocsPerRun(50, func() {
				if _, err := stmt.RunInto(&exec, src, nil); err != nil {
					panic(err)
				}
			})
			if allocs != 0 {
				t.Fatalf("%s warm execution allocated %.1f allocs/op, want 0", tc.name, allocs)
			}
		})
	}
}

func TestPGExtensionCatalogAndLiveExtSQL(t *testing.T) {
	dir := t.TempDir()
	dsn := filepath.Join(dir, "ext_live.db")
	db, err := stdsql.Open("vibedb", dsn)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer db.Close()

	// 1. Before CREATE EXTENSION: pg_extension is empty, pg_available_extensions lists all built-ins with NULL installed_version.
	var installedCount int64
	if err := db.QueryRow(`SELECT COUNT(*) FROM pg_catalog.pg_extension`).Scan(&installedCount); err != nil {
		t.Fatalf("COUNT pg_extension: %v", err)
	}
	if installedCount != 0 {
		t.Fatalf("initial pg_extension count = %d, want 0", installedCount)
	}

	rows, err := db.Query(`SELECT * FROM pg_catalog.pg_available_extensions ORDER BY name`)
	if err != nil {
		t.Fatalf("SELECT * FROM pg_available_extensions: %v", err)
	}
	avail := make(map[string]stdsql.NullString)
	for rows.Next() {
		var name, defVer, comment string
		var instVer stdsql.NullString
		if err := rows.Scan(&name, &defVer, &instVer, &comment); err != nil {
			rows.Close()
			t.Fatalf("Scan pg_available_extensions: %v", err)
		}
		avail[name] = instVer
	}
	rows.Close()
	for _, want := range []string{"citext", "pg_stat_statements", "pg_trgm", "pgcrypto", "uuid-ossp", "vector"} {
		iv, ok := avail[want]
		if !ok {
			t.Fatalf("pg_available_extensions missing %q (got %v)", want, avail)
		}
		if iv.Valid {
			t.Fatalf("pg_available_extensions[%q].installed_version = %q before CREATE EXTENSION, want NULL", want, iv.String)
		}
	}

	// 2. Calling extension function before CREATE EXTENSION fails with 42883.
	var dummy string
	if err := db.QueryRow(`SELECT uuid_generate_v4()`).Scan(&dummy); err == nil {
		t.Fatal("uuid_generate_v4() unexpectedly succeeded before CREATE EXTENSION")
	}

	// 3. Enable extensions and verify pg_catalog.pg_extension & pg_available_extensions reflect them live!
	for _, stmt := range []string{
		`CREATE EXTENSION "uuid-ossp"`,
		`CREATE EXTENSION pgcrypto`,
		`CREATE EXTENSION pg_trgm`,
		`CREATE EXTENSION citext`,
		`CREATE EXTENSION vector`,
	} {
		if _, err := db.Exec(stmt); err != nil {
			t.Fatalf("Exec(%q): %v", stmt, err)
		}
	}

	rows, err = db.Query(`SELECT * FROM pg_catalog.pg_extension ORDER BY extname`)
	if err != nil {
		t.Fatalf("SELECT * FROM pg_extension: %v", err)
	}
	var installedNames []string
	for rows.Next() {
		var oid, owner, ns int64
		var extname, version string
		var reloc bool
		if err := rows.Scan(&oid, &extname, &owner, &ns, &reloc, &version); err != nil {
			rows.Close()
			t.Fatalf("Scan pg_extension: %v", err)
		}
		if oid < 16384 || owner != 10 || ns != 2200 || version == "" {
			rows.Close()
			t.Fatalf("unexpected pg_extension row: oid=%d name=%q owner=%d ns=%d ver=%q", oid, extname, owner, ns, version)
		}
		installedNames = append(installedNames, extname)
	}
	rows.Close()
	if strings.Join(installedNames, ",") != "citext,pg_trgm,pgcrypto,uuid-ossp,vector" {
		t.Fatalf("pg_extension names = %v", installedNames)
	}

	var instVer stdsql.NullString
	if err := db.QueryRow(`SELECT installed_version FROM pg_catalog.pg_available_extensions WHERE name = 'vector'`).Scan(&instVer); err != nil {
		t.Fatalf("SELECT installed_version: %v", err)
	}
	if !instVer.Valid || instVer.String == "" {
		t.Fatalf("vector installed_version = %+v, want non-null", instVer)
	}

	// 4. Execute live ext/ scalar functions over database/sql!
	var u4, sha string
	var sim, cos float64
	var cmp int64
	if err := db.QueryRow(`SELECT uuid_generate_v4(), digest('hello', 'sha256'), similarity('vibedb', 'vibedb'), citext_cmp('Abc', 'abc'), '[1,0]' <=> '[0,1]'`).
		Scan(&u4, &sha, &sim, &cmp, &cos); err != nil {
		t.Fatalf("live ext SQL query: %v", err)
	}
	if len(u4) != 36 || !strings.HasPrefix(sha, `\x2cf24dba`) || math.Abs(sim-1.0) > 1e-6 || cmp != 0 || math.Abs(cos-1.0) > 1e-6 {
		t.Fatalf("unexpected live ext outputs: u4=%q sha=%q sim=%v cmp=%d cos=%v", u4, sha, sim, cmp, cos)
	}

	// 5. DROP EXTENSION disables function immediately and removes row from pg_extension.
	if _, err := db.Exec(`DROP EXTENSION "uuid-ossp"`); err != nil {
		t.Fatalf("DROP EXTENSION: %v", err)
	}
	if err := db.QueryRow(`SELECT uuid_generate_v4()`).Scan(&dummy); err == nil {
		t.Fatal("uuid_generate_v4() unexpectedly succeeded after DROP EXTENSION")
	}
	if err := db.QueryRow(`SELECT COUNT(*) FROM pg_catalog.pg_extension`).Scan(&installedCount); err != nil {
		t.Fatalf("COUNT pg_extension after drop: %v", err)
	}
	if installedCount != 4 {
		t.Fatalf("pg_extension count after drop = %d, want 4", installedCount)
	}
}
