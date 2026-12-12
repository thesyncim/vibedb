package driver

import (
	"context"
	stdsql "database/sql"
	"encoding/base64"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"runtime/debug"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store"
)

func loadTinyGoWASMFixture(t testing.TB) ([]byte, string) {
	t.Helper()
	path := filepath.Join("..", "..", "internal", "wasmext", "testdata", "tinygo_math_batch.wasm")
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read TinyGo WASM fixture %s: %v", path, err)
	}
	absPath, err := filepath.Abs(path)
	if err != nil {
		t.Fatalf("abs path: %v", err)
	}
	return raw, absPath
}

// buildMinimalScalarWASM builds a valid 49-byte WebAssembly binary exporting:
//   - double_i64(x i64) -> i64  (x * 2 + 1)
//   - half_f64(x f64) -> f64    (x * 0.5)
func buildMinimalScalarWASM() []byte {
	var out []byte
	out = append(out, 0x00, 0x61, 0x73, 0x6d, 0x01, 0x00, 0x00, 0x00) // magic + v1

	// Type section (id=1): 2 function types: (i64)->(i64) and (f64)->(f64)
	typeSec := []byte{
		0x02,
		0x60, 0x01, 0x7e, 0x01, 0x7e, // type 0: (i64)->(i64)
		0x60, 0x01, 0x7c, 0x01, 0x7c, // type 1: (f64)->(f64)
	}
	out = append(out, 0x01, byte(len(typeSec)))
	out = append(out, typeSec...)

	// Function section (id=3): func 0 -> type 0, func 1 -> type 1
	funcSec := []byte{0x02, 0x00, 0x01}
	out = append(out, 0x03, byte(len(funcSec)))
	out = append(out, funcSec...)

	// Export section (id=7): export "double_i64" -> func 0, "half_f64" -> func 1
	var expSec []byte
	expSec = append(expSec, 0x02)
	expSec = append(expSec, byte(len("double_i64")))
	expSec = append(expSec, "double_i64"...)
	expSec = append(expSec, 0x00, 0x00)
	expSec = append(expSec, byte(len("half_f64")))
	expSec = append(expSec, "half_f64"...)
	expSec = append(expSec, 0x00, 0x01)
	out = append(out, 0x07, byte(len(expSec)))
	out = append(out, expSec...)

	// Code section (id=10):
	// func 0: local.get 0; i64.const 2; i64.mul; i64.const 1; i64.add; end
	body0 := []byte{0x00, 0x20, 0x00, 0x42, 0x02, 0x7e, 0x42, 0x01, 0x7c, 0x0b}
	// func 1: local.get 0; f64.const 0.5; f64.mul; end
	body1 := []byte{0x00, 0x20, 0x00, 0x44, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0xe0, 0x3f, 0xa2, 0x0b}
	var codeSec []byte
	codeSec = append(codeSec, 0x02)
	codeSec = append(codeSec, byte(len(body0)))
	codeSec = append(codeSec, body0...)
	codeSec = append(codeSec, byte(len(body1)))
	codeSec = append(codeSec, body1...)
	out = append(out, 0x0a, byte(len(codeSec)))
	out = append(out, codeSec...)
	return out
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

func TestWASMFuncTinyGoEndToEndAndPersistence(t *testing.T) {
	dir := t.TempDir()
	dsn := filepath.Join(dir, "wasm.db")
	wasmBytes, absPath := loadTinyGoWASMFixture(t)
	wasmB64 := base64.StdEncoding.EncodeToString(wasmBytes)
	scalarB64 := base64.StdEncoding.EncodeToString(buildMinimalScalarWASM())

	db, err := stdsql.Open("vibedb", dsn)
	if err != nil {
		t.Fatalf("open: %v", err)
	}

	// 1. Register TinyGo batch functions (both base64 and file:// URI!) plus scalar WASM functions.
	ddls := []string{
		fmt.Sprintf(`CREATE FUNCTION my_scale(x BIGINT) RETURNS BIGINT LANGUAGE wasm AS '%s' SYMBOL 'vibedb_eval_i64_batch'`, wasmB64),
		fmt.Sprintf(`CREATE FUNCTION my_scale_f64(x DOUBLE) RETURNS DOUBLE LANGUAGE wasm AS 'file://%s' SYMBOL 'vibedb_eval_f64_batch'`, absPath),
		fmt.Sprintf(`CREATE FUNCTION my_scale_f32(x REAL) RETURNS DOUBLE LANGUAGE wasm AS '%s' SYMBOL 'vibedb_eval_f32_batch'`, wasmB64),
		fmt.Sprintf(`CREATE FUNCTION my_quad(a BIGINT, b BIGINT) RETURNS BIGINT LANGUAGE wasm AS '%s' SYMBOL 'vibedb_eval_i64_binary_batch'`, wasmB64),
		fmt.Sprintf(`CREATE FUNCTION my_upper(s TEXT) RETURNS TEXT LANGUAGE wasm AS '%s' SYMBOL 'vibedb_eval_bytes_batch'`, wasmB64),
		fmt.Sprintf(`CREATE FUNCTION my_dot(a VECTOR, b VECTOR) RETURNS DOUBLE LANGUAGE wasm AS '%s' SYMBOL 'vibedb_eval_f32_dot'`, wasmB64),
		fmt.Sprintf(`CREATE FUNCTION double_i64(x BIGINT) RETURNS BIGINT LANGUAGE wasm AS '%s'`, scalarB64),
		fmt.Sprintf(`CREATE FUNCTION half_f64(x DOUBLE) RETURNS DOUBLE LANGUAGE wasm AS '%s'`, scalarB64),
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

	// Create real table and insert rows (including a NULL row to verify strict NULL propagation).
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

	// 2. Vectorized batch query: SELECT id, my_scale(val), my_scale_f64(weight), my_upper(label) FROM items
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

	// 3. Binary batch kernel + f32 batch kernel + scalar WASM functions + WHERE filter + expressions!
	var q1, q2 int64
	var f32Res, halfRes, dotRes float64
	if err := db.QueryRow(`SELECT my_quad(5, 11), double_i64(21), my_scale_f32(4.0), half_f64(9.0), my_dot('[1,2,3]', '[4,5,6]')`).
		Scan(&q1, &q2, &f32Res, &halfRes, &dotRes); err != nil {
		t.Fatalf("scalar WASM SELECT: %v", err)
	}
	if q1 != 36 || q2 != 43 || math.Abs(f32Res-8.25) > 1e-5 || math.Abs(halfRes-4.5) > 1e-6 || math.Abs(dotRes-32.0) > 1e-4 {
		t.Fatalf("scalar WASM results mismatch: quad=%d double=%d f32=%v half=%v dot=%v", q1, q2, f32Res, halfRes, dotRes)
	}

	// Filter with WASM function in WHERE and expression in SELECT.
	var filteredCount int64
	if err := db.QueryRow(`SELECT COUNT(*) FROM items WHERE my_scale(val) > 300`).Scan(&filteredCount); err != nil {
		t.Fatalf("WHERE WASM SELECT: %v", err)
	}
	// val = id*10; my_scale(val) = id*30 + 7 > 300 => id >= 10 (ids 10..20 = 11 rows)
	if filteredCount != 11 {
		t.Fatalf("WHERE my_scale(val) > 300 count = %d, want 11", filteredCount)
	}

	// 4. Close and reopen database: persisted WASM functions must reload cleanly!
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

	// 5. CREATE OR REPLACE FUNCTION updates behavior cleanly.
	if _, err := db2.Exec(fmt.Sprintf(`CREATE OR REPLACE FUNCTION my_scale(x BIGINT) RETURNS BIGINT LANGUAGE wasm AS '%s' SYMBOL 'double_i64'`, scalarB64)); err != nil {
		t.Fatalf("CREATE OR REPLACE FUNCTION: %v", err)
	}
	var replaced int64
	if err := db2.QueryRow(`SELECT my_scale(100)`).Scan(&replaced); err != nil {
		t.Fatalf("post-replace my_scale(100): %v", err)
	}
	if replaced != 201 {
		t.Fatalf("post-replace my_scale(100) = %d, want 201", replaced)
	}

	// 6. DROP FUNCTION unloads cleanly; subsequent calls fail; IF EXISTS is idempotent.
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
}

func TestWASMFuncZeroAlloc(t *testing.T) {
	if isDriverRaceDetector() {
		t.Skip("zero-alloc assertion skipped under -race")
	}
	ctx := context.Background()
	wasmBytes, _ := loadTinyGoWASMFixture(t)
	reg := newWASMFuncRegistry()
	defer reg.CloseAll()

	batchFn, err := compileWASMFunc(ctx, persistedWASMFunc{
		Name:       "my_scale",
		Params:     []sqlast.FunctionParam{{Name: "x", Type: "BIGINT"}},
		ReturnType: "BIGINT",
		Symbol:     "vibedb_eval_i64_batch",
		Strict:     true,
	}, wasmBytes)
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
	reg.snap.Store(&wasmFuncSnapshot{
		byName: map[string]*compiledWASMFunc{
			"my_scale":   batchFn,
			"double_i64": scalarFn,
		},
	})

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
		{"tinygo_batch_i64", `SELECT id, my_scale(val) FROM items`},
		{"scalar_wasm_i64", `SELECT id, double_i64(val) FROM items`},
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

			// Warm up arenas, WASM pool, and result cells.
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

func BenchmarkSQLWASMTinyGoBatchI64(b *testing.B) {
	ctx := context.Background()
	wasmBytes, _ := loadTinyGoWASMFixture(b)
	reg := newWASMFuncRegistry()
	defer reg.CloseAll()

	fn, err := compileWASMFunc(ctx, persistedWASMFunc{
		Name:       "my_scale",
		Params:     []sqlast.FunctionParam{{Name: "x", Type: "BIGINT"}},
		ReturnType: "BIGINT",
		Symbol:     "vibedb_eval_i64_batch",
		Strict:     true,
	}, wasmBytes)
	if err != nil {
		b.Fatal(err)
	}
	reg.snap.Store(&wasmFuncSnapshot{byName: map[string]*compiledWASMFunc{"my_scale": fn}})

	const nRows = 1024
	var seg store.Segment
	for i := 0; i < nRows; i++ {
		if _, err := seg.Append([]byte(fmt.Sprintf(`{"id":%d,"val":%d}`, i+1, i))); err != nil {
			b.Fatal(err)
		}
	}
	src := query.FromSegment(&seg)

	const sqlText = `SELECT my_scale(val) FROM items`
	var p sqlast.Parser
	p.SetFuncResolver(reg.HasFunc)
	var tree sqlast.Statement
	if err := p.ParseStatement(&tree, sqlText); err != nil {
		b.Fatal(err)
	}
	stmt, err := query.PrepareParsedStatement(sqlText, tree.Select)
	if err != nil {
		b.Fatal(err)
	}
	defer stmt.Release()

	var exec query.Exec
	exec.Options.Workers = 1
	exec.Options.CustomFuncs = reg
	if _, err := stmt.RunInto(&exec, src, nil); err != nil {
		b.Fatal(err)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := stmt.RunInto(&exec, src, nil); err != nil {
			b.Fatal(err)
		}
	}
	b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*nRows), "ns/row")
}

func BenchmarkSQLWASMScalarI64(b *testing.B) {
	ctx := context.Background()
	reg := newWASMFuncRegistry()
	defer reg.CloseAll()

	fn, err := compileWASMFunc(ctx, persistedWASMFunc{
		Name:       "double_i64",
		Params:     []sqlast.FunctionParam{{Name: "x", Type: "BIGINT"}},
		ReturnType: "BIGINT",
		Symbol:     "double_i64",
		Strict:     true,
	}, buildMinimalScalarWASM())
	if err != nil {
		b.Fatal(err)
	}
	reg.snap.Store(&wasmFuncSnapshot{byName: map[string]*compiledWASMFunc{"double_i64": fn}})

	const nRows = 1024
	var seg store.Segment
	for i := 0; i < nRows; i++ {
		if _, err := seg.Append([]byte(fmt.Sprintf(`{"id":%d,"val":%d}`, i+1, i))); err != nil {
			b.Fatal(err)
		}
	}
	src := query.FromSegment(&seg)

	const sqlText = `SELECT double_i64(val) FROM items`
	var p sqlast.Parser
	p.SetFuncResolver(reg.HasFunc)
	var tree sqlast.Statement
	if err := p.ParseStatement(&tree, sqlText); err != nil {
		b.Fatal(err)
	}
	stmt, err := query.PrepareParsedStatement(sqlText, tree.Select)
	if err != nil {
		b.Fatal(err)
	}
	defer stmt.Release()

	var exec query.Exec
	exec.Options.Workers = 1
	exec.Options.CustomFuncs = reg
	if _, err := stmt.RunInto(&exec, src, nil); err != nil {
		b.Fatal(err)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := stmt.RunInto(&exec, src, nil); err != nil {
			b.Fatal(err)
		}
	}
	b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*nRows), "ns/row")
}
