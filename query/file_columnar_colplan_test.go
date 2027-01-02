package query

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"runtime"
	"testing"
	"time"

	"github.com/thesyncim/vibecodec/columnbatch"
	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/store/durable"
	exprjit "github.com/thesyncim/vibeexpr"
)

func TestColPlanParallelDifferentialAndZeroAlloc(t *testing.T) {
	const rows = 100_000
	fs, _, fSchema, _, cleanup := buildColPlanBenchTables(t, rows)
	defer cleanup()

	var exPar, exRef Exec
	defer exPar.Release()
	defer exRef.Release()
	exRef.Options.Workers = 1
	src := FromFileColumnar(fs, fSchema)

	// 1. Full ORDER BY url ASC, id ASC & DESC, id ASC: bit-for-bit parity.
	for _, sql := range []string{
		`SELECT id, url FROM fact ORDER BY url ASC, id ASC`,
		`SELECT id, url FROM fact ORDER BY url DESC, id ASC`,
		`SELECT id, url FROM fact WHERE amount >= 5000 ORDER BY url ASC, id ASC`,
		`SELECT MIN(url), MAX(url) FROM fact`,
		`SELECT MIN(url), MAX(url), COUNT(*) FROM fact`,
	} {
		stmt, err := PrepareStatement(sql)
		if err != nil {
			t.Fatalf("PrepareStatement(%q): %v", sql, err)
		}
		if _, err := stmt.RunInto(&exPar, src, nil); err != nil {
			stmt.Release()
			t.Fatalf("par RunInto(%q): %v", sql, err)
		}
		if _, err := stmt.RunInto(&exRef, src, nil); err != nil {
			stmt.Release()
			t.Fatalf("ref RunInto(%q): %v", sql, err)
		}
		if exPar.Result.RowCount != exRef.Result.RowCount {
			stmt.Release()
			t.Fatalf("%q rowCount par=%d ref=%d", sql, exPar.Result.RowCount, exRef.Result.RowCount)
		}
		for ci := range exPar.Result.Columns {
			cp := exPar.Result.Columns[ci].Cells
			cr := exRef.Result.Columns[ci].Cells
			for r := range exPar.Result.RowCount {
				if cp[r].IsNull() != cr[r].IsNull() {
					stmt.Release()
					t.Fatalf("%q col %d row %d null mismatch", sql, ci, r)
				}
				if cp[r].IsNull() {
					continue
				}
				if ip, ok := cp[r].Int64(); ok {
					ir, _ := cr[r].Int64()
					if ip != ir {
						stmt.Release()
						t.Fatalf("%q col %d row %d i64 par=%d ref=%d", sql, ci, r, ip, ir)
					}
				} else if string(cp[r].text) != string(cr[r].text) {
					stmt.Release()
					t.Fatalf("%q col %d row %d str par=%q ref=%q", sql, ci, r, cp[r].text, cr[r].text)
				}
			}
		}
		stmt.Release()
	}

	// 2. COUNT(DISTINCT) across url (high-card), host (dict), sku (dict).
	snaps := []*durable.Snapshot{fs}
	for _, col := range []int{1, 2, 3} {
		cntPar, okP, errP := ColumnarCountDistinctBytes(&exPar, snaps, col, nil)
		cntRef, okR, errR := ColumnarCountDistinctBytes(&exRef, snaps, col, nil)
		if errP != nil || errR != nil || !okP || !okR || cntPar != cntRef {
			t.Fatalf("col %d count distinct par=(%d,%v,%v) ref=(%d,%v,%v)", col, cntPar, okP, errP, cntRef, okR, errR)
		}
	}

	// 3. GROUP BY url COUNT(*) parity.
	stmtGrp, err := PrepareStatement(`SELECT url, COUNT(*) FROM fact GROUP BY url`)
	if err != nil {
		t.Fatal(err)
	}
	defer stmtGrp.Release()
	if _, err := stmtGrp.RunInto(&exPar, src, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := stmtGrp.RunInto(&exRef, src, nil); err != nil {
		t.Fatal(err)
	}
	if exPar.Result.RowCount != exRef.Result.RowCount {
		t.Fatalf("group_by_url rows par=%d ref=%d", exPar.Result.RowCount, exRef.Result.RowCount)
	}
	want := make(map[string]int64, exRef.Result.RowCount)
	for r := range exRef.Result.RowCount {
		k := "<NULL>"
		if !exRef.Result.Columns[0].Cells[r].IsNull() {
			k = string(exRef.Result.Columns[0].Cells[r].text)
		}
		c, _ := exRef.Result.Columns[1].Cells[r].Int64()
		want[k] = c
	}
	for r := range exPar.Result.RowCount {
		k := "<NULL>"
		if !exPar.Result.Columns[0].Cells[r].IsNull() {
			k = string(exPar.Result.Columns[0].Cells[r].text)
		}
		c, _ := exPar.Result.Columns[1].Cells[r].Int64()
		if w, ok := want[k]; !ok || w != c {
			t.Fatalf("group_by_url key %q par=%d want=(%d,%v)", k, c, w, ok)
		}
		delete(want, k)
	}
	if len(want) != 0 {
		t.Fatalf("group_by_url missing %d keys", len(want))
	}

	// 4. Warm zero-alloc check at parallel scale (100k rows).
	// Set explicit worker count because testing.AllocsPerRun sets GOMAXPROCS(1).
	parWorkers := runtime.GOMAXPROCS(0)
	if parWorkers < 2 {
		parWorkers = 2
	}
	exPar.Options.Workers = parWorkers
	if _, ok, err := ColumnarCountDistinctBytes(&exPar, snaps, 1, nil); err != nil || !ok {
		t.Fatalf("ok=%v err=%v", ok, err)
	}
	if allocs := testing.AllocsPerRun(10, func() {
		if _, ok, err := ColumnarCountDistinctBytes(&exPar, snaps, 1, nil); err != nil || !ok {
			t.Fatalf("ok=%v err=%v", ok, err)
		}
	}); allocs != 0 {
		t.Fatalf("parallel CountDistinctURL warm allocs=%v, want 0", allocs)
	}
	for range 2 {
		if _, err := stmtGrp.RunInto(&exPar, src, nil); err != nil {
			t.Fatal(err)
		}
	}
	if allocs := testing.AllocsPerRun(10, func() {
		if _, err := stmtGrp.RunInto(&exPar, src, nil); err != nil {
			t.Fatal(err)
		}
	}); allocs != 0 {
		t.Fatalf("parallel GroupByURL warm allocs=%v, want 0", allocs)
	}
	for _, sql := range []string{
		`SELECT id, url FROM fact ORDER BY url ASC, id ASC`,
	} {
		stmt, err := PrepareStatement(sql)
		if err != nil {
			t.Fatal(err)
		}
		for range 3 {
			if _, err := stmt.RunInto(&exPar, src, nil); err != nil {
				stmt.Release()
				t.Fatal(err)
			}
		}
		allocs := testing.AllocsPerRun(10, func() {
			if _, err := stmt.RunInto(&exPar, src, nil); err != nil {
				stmt.Release()
				t.Fatal(err)
			}
		})
		stmt.Release()
		if allocs != 0 {
			t.Errorf("parallel %q warm allocs=%v, want 0", sql, allocs)
		}
	}
}

func buildColPlanBenchTables(tb testing.TB, rows int) (factSnap *durable.Snapshot, dimSnap *durable.Snapshot, factSchema, dimSchema *ColumnarSchema, cleanup func()) {
	tb.Helper()
	dir := tb.TempDir()
	openTbl := func(name string) (*os.File, *durable.Table) {
		f, err := os.OpenFile(filepath.Join(dir, name), os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
		if err != nil {
			tb.Fatalf("open %s: %v", name, err)
		}
		tbl, err := durable.Create(f, durable.Options{})
		if err != nil {
			_ = f.Close()
			tb.Fatalf("create %s: %v", name, err)
		}
		return f, tbl
	}
	factFile, factTbl := openTbl("fact.vjc")
	dimFile, dimTbl := openTbl("dim.vjc")

	hosts := make([]string, 64)
	for i := range hosts {
		hosts[i] = fmt.Sprintf("svc-%02d.edge.example.net", i)
	}

	dimSpecs := []columnbatch.ColSpec{
		{Name: "id", Type: columnbatch.TypeInt64},
		{Name: "host", Type: columnbatch.TypeBytes},
	}
	dimBatch := columnbatch.GetBatch()
	defer columnbatch.PutBatch(dimBatch)
	dimBatch.ResetSchema(dimSpecs...)
	dimKeys := make([][]byte, len(hosts))
	for i, h := range hosts {
		k := make([]byte, 8)
		binary.BigEndian.PutUint64(k, uint64(i))
		dimKeys[i] = k
		dimBatch.Cols[0].AppendInt64(int64(i))
		dimBatch.Cols[1].AppendString(h)
	}
	dimBatch.Rows = len(hosts)
	if err := dimTbl.PutColumnarBatch(dimKeys, dimBatch); err != nil {
		_ = dimTbl.Close()
		_ = factTbl.Close()
		_ = dimFile.Close()
		_ = factFile.Close()
		tb.Fatalf("PutColumnarBatch dim: %v", err)
	}

	factSpecs := []columnbatch.ColSpec{
		{Name: "id", Type: columnbatch.TypeInt64},
		{Name: "url", Type: columnbatch.TypeBytes},
		{Name: "host", Type: columnbatch.TypeBytes},
		{Name: "sku", Type: columnbatch.TypeBytes},
		{Name: "amount", Type: columnbatch.TypeInt64},
	}
	b := columnbatch.GetBatch()
	defer columnbatch.PutBatch(b)
	rng := rand.New(rand.NewSource(42))
	const chunk = 4096
	for start := 0; start < rows; start += chunk {
		n := min(chunk, rows-start)
		b.ResetSchema(factSpecs...)
		keys := make([][]byte, n)
		for i := range n {
			id := start + i
			k := make([]byte, 8)
			binary.BigEndian.PutUint64(k, uint64(id))
			keys[i] = k
			b.Cols[0].AppendInt64(int64(id))
			if id%29 == 0 {
				b.Cols[1].AppendNull()
			} else {
				b.Cols[1].AppendString(fmt.Sprintf("https://api.example.com/v2/items/%06d/detail?tab=overview", id%50000))
			}
			if id%23 == 0 {
				b.Cols[2].AppendNull()
			} else {
				b.Cols[2].AppendString(hosts[rng.Intn(len(hosts))])
			}
			if id%19 == 0 {
				b.Cols[3].AppendNull()
			} else {
				b.Cols[3].AppendString(fmt.Sprintf("SKU-%06d", id%2500))
			}
			b.Cols[4].AppendInt64(int64(id%1000) * 10)
		}
		b.Rows = n
		if err := factTbl.PutColumnarBatch(keys, b); err != nil {
			_ = dimTbl.Close()
			_ = factTbl.Close()
			_ = dimFile.Close()
			_ = factFile.Close()
			tb.Fatalf("PutColumnarBatch fact %d: %v", start, err)
		}
	}

	fs, err := factTbl.Snapshot()
	if err != nil {
		_ = dimTbl.Close()
		_ = factTbl.Close()
		_ = dimFile.Close()
		_ = factFile.Close()
		tb.Fatalf("fact snapshot: %v", err)
	}
	ds, err := dimTbl.Snapshot()
	if err != nil {
		fs.Close()
		_ = dimTbl.Close()
		_ = factTbl.Close()
		_ = dimFile.Close()
		_ = factFile.Close()
		tb.Fatalf("dim snapshot: %v", err)
	}
	fSchema := &ColumnarSchema{
		Columns: []string{"id", "url", "host", "sku", "amount"},
		Types:   []columnbatch.ColType{columnbatch.TypeInt64, columnbatch.TypeBytes, columnbatch.TypeBytes, columnbatch.TypeBytes, columnbatch.TypeInt64},
	}
	dSchema := &ColumnarSchema{
		Columns: []string{"id", "host"},
		Types:   []columnbatch.ColType{columnbatch.TypeInt64, columnbatch.TypeBytes},
	}
	return fs, ds, fSchema, dSchema, func() {
		fs.Close()
		ds.Close()
		_ = dimTbl.Close()
		_ = factTbl.Close()
		_ = dimFile.Close()
		_ = factFile.Close()
	}
}

func TestColPlanAvoidsJSONFallback(t *testing.T) {
	fs, ds, fSchema, _, cleanup := buildColPlanBenchTables(t, 4096)
	defer cleanup()

	var ex Exec
	defer ex.Release()

	for _, sql := range []string{
		`SELECT id, url FROM fact ORDER BY url ASC, id ASC`,
		`SELECT id, url FROM fact ORDER BY url DESC, id ASC`,
		`SELECT MIN(url), MAX(url), COUNT(*) FROM fact`,
	} {
		stmt, err := PrepareStatement(sql)
		if err != nil {
			t.Fatalf("PrepareStatement(%q): %v", sql, err)
		}
		if _, err := stmt.RunInto(&ex, FromFileColumnar(fs, fSchema), nil); err != nil {
			stmt.Release()
			t.Fatalf("RunInto(%q): %v", sql, err)
		}
		stmt.Release()
		if sc := ex.file.columnar; sc != nil && sc.fallbackSeg.Len() != 0 {
			t.Fatalf("%q unexpectedly fell back to JSON segment (%d bytes)", sql, sc.fallbackSeg.Len())
		}
	}

	cnt, ok, err := ColumnarCountDistinctBytes(&ex, []*durable.Snapshot{fs}, 1, nil)
	if err != nil || !ok || cnt == 0 {
		t.Fatalf("ColumnarCountDistinctBytes: cnt=%d ok=%v err=%v", cnt, ok, err)
	}

	cur, handled, err := CompressedDictEquiJoinInto(&ex, CompressedJoinSpec{
		JoinMode:  columnbatch.JoinInner,
		FactSnaps: []*durable.Snapshot{fs},
		FactCol:   2,
		DimSnaps:  []*durable.Snapshot{ds},
		DimCol:    1,
		Outputs:   []CompressedJoinOutput{{Header: "cnt", Kind: JoinOutputCountStar}},
		Workers:   1,
	})
	if err != nil || !handled {
		t.Fatalf("CompressedDictEquiJoinInto: handled=%v err=%v", handled, err)
	}
	_ = cur
}

func TestColPlanWarmZeroAllocs(t *testing.T) {
	fs, _, fSchema, _, cleanup := buildColPlanBenchTables(t, 4096)
	defer cleanup()

	var ex Exec
	defer ex.Release()
	snaps := []*durable.Snapshot{fs}
	src := FromFileColumnar(fs, fSchema)

	allocs := testing.AllocsPerRun(20, func() {
		cnt, ok, err := ColumnarCountDistinctBytes(&ex, snaps, 1, nil)
		if err != nil || !ok || cnt == 0 {
			t.Fatalf("ColumnarCountDistinctBytes: cnt=%d ok=%v err=%v", cnt, ok, err)
		}
	})
	if allocs != 0 {
		t.Fatalf("ColumnarCountDistinctBytes warm allocs=%v, want 0", allocs)
	}

	allocs = testing.AllocsPerRun(20, func() {
		cur, ok, err := ColumnarCountDistinctBytesCursor(&ex, snaps, 1, nil, "n")
		if err != nil || !ok || !cur.Next() {
			t.Fatalf("ColumnarCountDistinctBytesCursor: ok=%v err=%v", ok, err)
		}
	})
	if allocs != 0 {
		t.Fatalf("ColumnarCountDistinctBytesCursor warm allocs=%v, want 0", allocs)
	}

	for _, tc := range []struct {
		name string
		sql  string
	}{
		{"FullOrderURL", `SELECT id, url FROM fact ORDER BY url ASC, id ASC`},
		{"MinMaxURL", `SELECT MIN(url), MAX(url) FROM fact`},
	} {
		stmt, err := PrepareStatement(tc.sql)
		if err != nil {
			t.Fatalf("PrepareStatement(%s): %v", tc.name, err)
		}
		if _, err := stmt.RunInto(&ex, src, nil); err != nil {
			stmt.Release()
			t.Fatalf("warmup %s: %v", tc.name, err)
		}
		allocs = testing.AllocsPerRun(20, func() {
			if _, err := stmt.RunInto(&ex, src, nil); err != nil {
				t.Fatalf("RunInto %s: %v", tc.name, err)
			}
		})
		stmt.Release()
		if allocs != 0 {
			t.Fatalf("%s warm allocs=%v, want 0", tc.name, allocs)
		}
	}
}

func BenchmarkColPlanVsFallback(b *testing.B) {
	const rows = 200000
	fs, ds, fSchema, _, cleanup := buildColPlanBenchTables(b, rows)
	defer cleanup()

	b.Run("FullOrderURL_ColPlan", func(b *testing.B) {
		stmt, err := PrepareStatement(`SELECT id, url FROM fact ORDER BY url ASC, id ASC`)
		if err != nil {
			b.Fatal(err)
		}
		defer stmt.Release()
		var ex Exec
		defer ex.Release()
		if _, err := stmt.RunInto(&ex, FromFileColumnar(fs, fSchema), nil); err != nil {
			b.Fatal(err)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			if _, err := stmt.RunInto(&ex, FromFileColumnar(fs, fSchema), nil); err != nil {
				b.Fatal(err)
			}
		}
	})

	b.Run("FullOrderURL_JSONFallback", func(b *testing.B) {
		stmt, err := PrepareStatement(`SELECT id, url FROM fact ORDER BY url ASC, id ASC`)
		if err != nil {
			b.Fatal(err)
		}
		defer stmt.Release()
		p, err := stmt.q.compiled()
		if err != nil {
			b.Fatal(err)
		}
		var ex Exec
		defer ex.Release()
		ex.Options.Workers = 1
		ex.Result.beginResultBudget(-1, -1)
		sc := ex.file.ensureColumnar()
		if err := p.runFileColumnarFallback(&ex, fs, sc, ExecStats{Workers: 1}); err != nil {
			b.Fatal(err)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			ex.Result.beginResultBudget(-1, -1)
			if err := p.runFileColumnarFallback(&ex, fs, sc, ExecStats{Workers: 1}); err != nil {
				b.Fatal(err)
			}
		}
	})

	b.Run("MinMaxURL_ColPlan", func(b *testing.B) {
		stmt, err := PrepareStatement(`SELECT MIN(url), MAX(url) FROM fact`)
		if err != nil {
			b.Fatal(err)
		}
		defer stmt.Release()
		var ex Exec
		defer ex.Release()
		if _, err := stmt.RunInto(&ex, FromFileColumnar(fs, fSchema), nil); err != nil {
			b.Fatal(err)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			if _, err := stmt.RunInto(&ex, FromFileColumnar(fs, fSchema), nil); err != nil {
				b.Fatal(err)
			}
		}
	})

	b.Run("MinMaxURL_JSONFallback", func(b *testing.B) {
		stmt, err := PrepareStatement(`SELECT MIN(url), MAX(url) FROM fact`)
		if err != nil {
			b.Fatal(err)
		}
		defer stmt.Release()
		p, err := stmt.q.compiled()
		if err != nil {
			b.Fatal(err)
		}
		var ex Exec
		defer ex.Release()
		ex.Options.Workers = 1
		ex.Result.beginResultBudget(-1, -1)
		sc := ex.file.ensureColumnar()
		if err := p.runFileColumnarFallback(&ex, fs, sc, ExecStats{Workers: 1}); err != nil {
			b.Fatal(err)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			ex.Result.beginResultBudget(-1, -1)
			if err := p.runFileColumnarFallback(&ex, fs, sc, ExecStats{Workers: 1}); err != nil {
				b.Fatal(err)
			}
		}
	})

	b.Run("CountDistinctURL_ColPlan", func(b *testing.B) {
		var ex Exec
		defer ex.Release()
		snaps := []*durable.Snapshot{fs}
		if _, ok, err := ColumnarCountDistinctBytes(&ex, snaps, 1, nil); err != nil || !ok {
			b.Fatalf("ok=%v err=%v", ok, err)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			if _, ok, err := ColumnarCountDistinctBytes(&ex, snaps, 1, nil); err != nil || !ok {
				b.Fatalf("ok=%v err=%v", ok, err)
			}
		}
	})

	b.Run("GroupByURL_ColPlan", func(b *testing.B) {
		stmt, err := PrepareStatement(`SELECT url, COUNT(*) FROM fact GROUP BY url`)
		if err != nil {
			b.Fatal(err)
		}
		defer stmt.Release()
		var ex Exec
		defer ex.Release()
		if _, err := stmt.RunInto(&ex, FromFileColumnar(fs, fSchema), nil); err != nil {
			b.Fatal(err)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			if _, err := stmt.RunInto(&ex, FromFileColumnar(fs, fSchema), nil); err != nil {
				b.Fatal(err)
			}
		}
	})

	b.Run("TextJoinHost_BytesHashJoin", func(b *testing.B) {
		var ex Exec
		defer ex.Release()
		spec := CompressedJoinSpec{
			JoinMode:  columnbatch.JoinInner,
			FactSnaps: []*durable.Snapshot{fs},
			FactCol:   2,
			DimSnaps:  []*durable.Snapshot{ds},
			DimCol:    1,
			Outputs:   []CompressedJoinOutput{{Header: "cnt", Kind: JoinOutputCountStar}},
			Workers:   1,
		}
		if _, ok, err := CompressedDictEquiJoinInto(&ex, spec); err != nil || !ok {
			b.Fatalf("ok=%v err=%v", ok, err)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			if _, ok, err := CompressedDictEquiJoinInto(&ex, spec); err != nil || !ok {
				b.Fatalf("ok=%v err=%v", ok, err)
			}
		}
	})
}

func buildVCSDNullAndInlineTable(t *testing.T, rows int) (*durable.Snapshot, *ColumnarSchema, func()) {
	t.Helper()
	dir := t.TempDir()
	f, err := os.OpenFile(filepath.Join(dir, "nulls.vjc"), os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	tbl, err := durable.Create(f, durable.Options{})
	if err != nil {
		_ = f.Close()
		t.Fatalf("create: %v", err)
	}
	specs := []columnbatch.ColSpec{
		{Name: "id", Type: columnbatch.TypeInt64},
		{Name: "url", Type: columnbatch.TypeBytes},
		{Name: "host", Type: columnbatch.TypeBytes},
		{Name: "amount", Type: columnbatch.TypeInt64},
	}
	b := columnbatch.GetBatch()
	defer columnbatch.PutBatch(b)
	rng := rand.New(rand.NewSource(99))
	const chunk = 4096
	hosts := []string{
		"a", "exact12bytes", "host-over-12-bytes-01.example.com", "z-short",
		"samepref/000", "samepref/001", "samepref/0000", "samepref/0001",
	}
	for start := 0; start < rows; start += chunk {
		n := min(chunk, rows-start)
		b.ResetSchema(specs...)
		keys := make([][]byte, n)
		for i := range n {
			id := int64(start + i)
			k := make([]byte, 8)
			binary.BigEndian.PutUint64(k, uint64(id))
			keys[i] = k
			b.Cols[0].AppendInt64(id)
			if i%17 == 0 {
				b.Cols[1].AppendNull()
			} else if i%7 == 0 {
				// Mix inline (<=12B) and exact boundary lengths.
				b.Cols[1].AppendString(fmt.Sprintf("k%07d", rng.Intn(rows/4)))
			} else if i%11 == 0 {
				b.Cols[1].AppendString(fmt.Sprintf("12345678%04d", rng.Intn(64)))
			} else {
				b.Cols[1].AppendString(fmt.Sprintf("https://example.org/p/%06d/detail?q=%d", rng.Intn(rows/2), i%5))
			}
			if i%13 == 0 {
				b.Cols[2].AppendNull()
			} else {
				b.Cols[2].AppendString(hosts[rng.Intn(len(hosts))])
			}
			if i%19 == 0 {
				b.Cols[3].AppendNull()
			} else {
				b.Cols[3].AppendInt64(int64(rng.Intn(1000)) - 200)
			}
		}
		b.Rows = n
		if err := tbl.PutColumnarBatch(keys, b); err != nil {
			_ = tbl.Close()
			_ = f.Close()
			t.Fatalf("PutColumnarBatch: %v", err)
		}
	}
	snap, err := tbl.Snapshot()
	if err != nil {
		_ = tbl.Close()
		_ = f.Close()
		t.Fatalf("Snapshot: %v", err)
	}
	schema := &ColumnarSchema{
		Columns: []string{"id", "url", "host", "amount"},
		Types: []columnbatch.ColType{
			columnbatch.TypeInt64,
			columnbatch.TypeBytes,
			columnbatch.TypeBytes,
			columnbatch.TypeInt64,
		},
	}
	return snap, schema, func() {
		_ = snap.Close()
		_ = tbl.Close()
		_ = f.Close()
	}
}

func prepareTypedColPlanStmt(t *testing.T, sql string) *Statement {
	t.Helper()
	tree, err := sqlast.Parse(sql)
	if err != nil {
		t.Fatalf("Parse(%q): %v", sql, err)
	}
	if err := sqlast.BindColumnTypes(tree, func(_, pointer string) sqlast.SQLType {
		switch pointer {
		case "/url", "/host", "/sku":
			return sqlast.SQLTypeText
		case "/id", "/amount":
			return sqlast.SQLTypeInt8
		}
		return sqlast.SQLTypeUnknown
	}); err != nil {
		t.Fatalf("BindColumnTypes(%q): %v", sql, err)
	}
	stmt, err := PrepareParsedStatement(sql, tree)
	if err != nil {
		t.Fatalf("PrepareParsedStatement(%q): %v", sql, err)
	}
	return stmt
}

func TestVCSDPinnedRefcountCleanup(t *testing.T) {
	const rows = 70_000
	fs, _, fSchema, _, cleanup := buildColPlanBenchTables(t, rows)
	defer cleanup()

	cURL, _, _, _, hit := lookupVCSDStrCols(fs, 1, -1)
	if !hit {
		t.Fatal("expected cache hit for url column")
	}
	defer cURL.release()
	cHost, _, _, _, hitH := lookupVCSDStrCols(fs, 2, -1)
	if !hitH {
		t.Fatal("expected cache hit for host column")
	}
	defer cHost.release()
	baseURLRef := cURL.ref.Load()
	baseHostRef := cHost.ref.Load()

	src := FromFileColumnar(fs, fSchema)
	queries := []string{
		`SELECT MIN(url), MAX(url) FROM fact`,
		`SELECT host, COUNT(*), SUM(amount) FROM fact GROUP BY host`,
		`SELECT url, COUNT(*) FROM fact GROUP BY url`,
		`SELECT id, url FROM fact ORDER BY url ASC, id ASC`,
	}
	var ex Exec
	defer ex.Release()
	for _, sql := range queries {
		stmt := prepareTypedColPlanStmt(t, sql)
		if _, err := stmt.RunInto(&ex, src, nil); err != nil {
			stmt.Release()
			t.Fatalf("RunInto(%q): %v", sql, err)
		}
		pinnedCol := ex.Result.pinnedVCSD[0]
		var pinnedBefore int64
		if sql == `SELECT host, COUNT(*), SUM(amount) FROM fact GROUP BY host` {
			var totalCnt, totalSum int64
			for r := range ex.Result.RowCount {
				if ex.Result.Columns[1].Cells[r].IsNull() || ex.Result.Columns[2].Cells[r].IsNull() {
					stmt.Release()
					t.Fatalf("%q row %d unexpectedly NULL", sql, r)
				}
				c, _ := ex.Result.Columns[1].Cells[r].Int64()
				s, _ := ex.Result.Columns[2].Cells[r].Int64()
				totalCnt += c
				totalSum += s
			}
			if totalCnt != rows || totalSum == 0 {
				stmt.Release()
				t.Fatalf("%q bad totals cnt=%d sum=%d", sql, totalCnt, totalSum)
			}
			if ex.Result.pinnedVCSDN == 0 {
				stmt.Release()
				t.Fatalf("%q did not pin any vcsdCachedCol", sql)
			}
			pinnedBefore = pinnedCol.ref.Load()
		} else {
			if ex.Result.pinnedVCSDN == 0 {
				stmt.Release()
				t.Fatalf("%q did not pin any vcsdCachedCol", sql)
			}
			pinnedBefore = pinnedCol.ref.Load()
		}
		ex.Result.ResetForReuse(0)
		if ex.Result.pinnedVCSDN != 0 {
			stmt.Release()
			t.Fatalf("%q ResetForReuse left %d pinned cols", sql, ex.Result.pinnedVCSDN)
		}
		if got := pinnedCol.ref.Load(); got != pinnedBefore-1 {
			stmt.Release()
			t.Fatalf("%q pinned ref after ResetForReuse=%d, want %d", sql, got, pinnedBefore-1)
		}
		if got := cURL.ref.Load(); got != baseURLRef {
			stmt.Release()
			t.Fatalf("%q url ref after ResetForReuse=%d, want %d", sql, got, baseURLRef)
		}
		if got := cHost.ref.Load(); got != baseHostRef {
			stmt.Release()
			t.Fatalf("%q host ref after ResetForReuse=%d, want %d", sql, got, baseHostRef)
		}
		stmt.Release()
	}
}

func TestVCSDNullableGroupDictAndBailout(t *testing.T) {
	fs, schema, cleanup := buildVCSDNullAndInlineTable(t, 4096)
	defer cleanup()

	cHost, _, _, _, hit := lookupVCSDStrCols(fs, 2, -1)
	if !hit {
		t.Fatal("expected cache hit for host")
	}
	defer cHost.release()
	codes, views, hasNulls, ok := cHost.ensureNullableGroupDict()
	if !ok || !hasNulls || len(codes) != 4096 || len(views) != 8 {
		t.Fatalf("ensureNullableGroupDict: ok=%v hasNulls=%v codes=%d views=%d", ok, hasNulls, len(codes), len(views))
	}
	// Verify second call returns cached dict.
	codes2, views2, hasNulls2, ok2 := cHost.ensureNullableGroupDict()
	if !ok2 || !hasNulls2 || len(codes2) != len(codes) || len(views2) != len(views) {
		t.Fatalf("cached ensureNullableGroupDict mismatch")
	}

	// Verify > vcsdGroupDictMaxDistinct bails out cleanly.
	const overCap = vcsdGroupDictMaxDistinct + 10
	big := &vcsdCachedCol{colType: columnbatch.TypeBytes}
	big.strViews = make([]exprjit.StringView16, overCap)
	big.strPrints = make([]uint32, overCap)
	var buf [12]byte
	for i := range overCap {
		binary.BigEndian.PutUint64(buf[0:8], uint64(i))
		big.strViews[i] = exprjit.MakeInlineStringView16(buf[:8])
		big.strPrints[i] = uint32(i)
	}
	big.ref.Store(1)
	defer big.release()
	if _, _, _, ok := big.ensureNullableGroupDict(); ok || !big.nullDictTooHigh {
		t.Fatalf("expected >65536 distinct bailout: ok=%v tooHigh=%v", ok, big.nullDictTooHigh)
	}

	// Force hash collisions on nullable group dict.
	cHostColl := &vcsdCachedCol{
		colType:   columnbatch.TypeBytes,
		strViews:  cHost.strViews,
		strArena:  cHost.strArena,
		strPrints: make([]uint32, len(cHost.strPrints)),
		nulls:     cHost.nulls,
		hasNulls:  cHost.hasNulls,
	}
	for i := range cHostColl.strPrints {
		cHostColl.strPrints[i] = 0x12345678
	}
	cHostColl.ref.Store(1)
	defer cHostColl.release()
	cc, cv, chn, cok := cHostColl.ensureNullableGroupDict()
	if !cok || !chn || len(cv) != len(views) || len(cc) != len(codes) {
		t.Fatalf("collision ensureNullableGroupDict: ok=%v hasNulls=%v views=%d want %d", cok, chn, len(cv), len(views))
	}

	// Verify NULLs + inline/OOL parity across all VCSD ops (parallel vs single worker vs reference).
	var exPar, exRef Exec
	defer exPar.Release()
	defer exRef.Release()
	exPar.Options.Workers = max(2, runtime.GOMAXPROCS(0))
	exRef.Options.Workers = 1
	src := FromFileColumnar(fs, schema)

	snaps := []*durable.Snapshot{fs}
	for _, col := range []int{1, 2} {
		cntPar, okP, errP := ColumnarCountDistinctBytes(&exPar, snaps, col, nil)
		cntRef, okR, errR := ColumnarCountDistinctBytes(&exRef, snaps, col, nil)
		if errP != nil || errR != nil || !okP || !okR || cntPar != cntRef {
			t.Fatalf("col %d count distinct par=(%d,%v,%v) ref=(%d,%v,%v)", col, cntPar, okP, errP, cntRef, okR, errR)
		}
	}

	for _, sql := range []string{
		`SELECT MIN(url), MAX(url), COUNT(*), COUNT(url) FROM fact`,
		`SELECT id, url, host FROM fact ORDER BY url ASC, id ASC`,
		`SELECT id, url, host FROM fact ORDER BY url DESC, id ASC`,
		`SELECT id, url FROM fact ORDER BY url ASC NULLS FIRST, id ASC`,
		`SELECT id, url FROM fact ORDER BY url DESC NULLS LAST, id ASC`,
		`SELECT id, url FROM fact ORDER BY url ASC, id ASC LIMIT 50`,
	} {
		stmt := prepareTypedColPlanStmt(t, sql)
		if _, err := stmt.RunInto(&exPar, src, nil); err != nil {
			stmt.Release()
			t.Fatalf("par RunInto(%q): %v", sql, err)
		}
		if _, err := stmt.RunInto(&exRef, src, nil); err != nil {
			stmt.Release()
			t.Fatalf("ref RunInto(%q): %v", sql, err)
		}
		if exPar.Result.RowCount != exRef.Result.RowCount {
			stmt.Release()
			t.Fatalf("%q rows par=%d ref=%d", sql, exPar.Result.RowCount, exRef.Result.RowCount)
		}
		for ci := range exPar.Result.Columns {
			for r := range exPar.Result.RowCount {
				cp, cr := exPar.Result.Columns[ci].Cells[r], exRef.Result.Columns[ci].Cells[r]
				if cp.IsNull() != cr.IsNull() {
					stmt.Release()
					t.Fatalf("%q col %d row %d null par=%v ref=%v", sql, ci, r, cp.IsNull(), cr.IsNull())
				}
				if cp.IsNull() {
					continue
				}
				if ip, ok := cp.Int64(); ok {
					ir, _ := cr.Int64()
					if ip != ir {
						stmt.Release()
						t.Fatalf("%q col %d row %d i64 par=%d ref=%d", sql, ci, r, ip, ir)
					}
				} else if cp.text != cr.text {
					stmt.Release()
					t.Fatalf("%q col %d row %d str par=%q ref=%q", sql, ci, r, cp.text, cr.text)
				}
			}
		}
		stmt.Release()
	}

	// GROUP BY host & url with NULLs and multi-agg parity.
	for _, sql := range []string{
		`SELECT host, COUNT(*), SUM(amount), MIN(amount), MAX(amount), COUNT(amount) FROM fact GROUP BY host`,
		`SELECT url, COUNT(*), SUM(amount) FROM fact GROUP BY url`,
		`SELECT url, COUNT(*) FROM fact GROUP BY url`,
	} {
		stmt, err := PrepareStatement(sql)
		if err != nil {
			t.Fatalf("PrepareStatement(%q): %v", sql, err)
		}
		if _, err := stmt.RunInto(&exPar, src, nil); err != nil {
			stmt.Release()
			t.Fatalf("par RunInto(%q): %v", sql, err)
		}
		if _, err := stmt.RunInto(&exRef, src, nil); err != nil {
			stmt.Release()
			t.Fatalf("ref RunInto(%q): %v", sql, err)
		}
		if exPar.Result.RowCount != exRef.Result.RowCount {
			stmt.Release()
			t.Fatalf("%q rows par=%d ref=%d", sql, exPar.Result.RowCount, exRef.Result.RowCount)
		}
		keyStr := func(c Cell) string {
			if c.IsNull() {
				return "<NULL>"
			}
			return "V:" + c.text
		}
		rowKey := func(res *Result, r int) string {
			s := ""
			for ci := 1; ci < len(res.Columns); ci++ {
				c := res.Columns[ci].Cells[r]
				if c.IsNull() {
					s += "|NULL"
				} else if iv, ok := c.Int64(); ok {
					s += fmt.Sprintf("|%d", iv)
				}
			}
			return s
		}
		want := make(map[string]string, exRef.Result.RowCount)
		for r := range exRef.Result.RowCount {
			want[keyStr(exRef.Result.Columns[0].Cells[r])] = rowKey(&exRef.Result, r)
		}
		for r := range exPar.Result.RowCount {
			k := keyStr(exPar.Result.Columns[0].Cells[r])
			got := rowKey(&exPar.Result, r)
			if w, ok := want[k]; !ok || w != got {
				stmt.Release()
				t.Fatalf("%q key %q par=%s want=(%s,%v)", sql, k, got, w, ok)
			}
			delete(want, k)
		}
		if len(want) != 0 {
			stmt.Release()
			t.Fatalf("%q missing %d groups", sql, len(want))
		}
		stmt.Release()
	}

	// Warm zero-alloc check for MIN/MAX, GROUP BY host, GROUP BY url, ORDER BY url.
	for _, sql := range []string{
		`SELECT MIN(url), MAX(url), COUNT(*) FROM fact`,
		`SELECT host, COUNT(*), SUM(amount) FROM fact GROUP BY host`,
		`SELECT url, COUNT(*) FROM fact GROUP BY url`,
		`SELECT id, url FROM fact ORDER BY url ASC, id ASC`,
	} {
		stmt := prepareTypedColPlanStmt(t, sql)
		for range 2 {
			if _, err := stmt.RunInto(&exPar, src, nil); err != nil {
				stmt.Release()
				t.Fatal(err)
			}
		}
		allocs := testing.AllocsPerRun(10, func() {
			if _, err := stmt.RunInto(&exPar, src, nil); err != nil {
				stmt.Release()
				t.Fatal(err)
			}
		})
		stmt.Release()
		if allocs != 0 {
			t.Errorf("%q warm allocs=%v, want 0", sql, allocs)
		}
	}
}

func TestVCSDAllNullTextMinMax(t *testing.T) {
	dir := t.TempDir()
	f, err := os.OpenFile(filepath.Join(dir, "allnull.vjc"), os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	tbl, err := durable.Create(f, durable.Options{})
	if err != nil {
		_ = f.Close()
		t.Fatal(err)
	}
	defer func() { _ = tbl.Close(); _ = f.Close() }()
	const rows = 2048
	b := columnbatch.GetBatch()
	defer columnbatch.PutBatch(b)
	b.ResetSchema(
		columnbatch.ColSpec{Name: "id", Type: columnbatch.TypeInt64},
		columnbatch.ColSpec{Name: "url", Type: columnbatch.TypeBytes},
	)
	keys := make([][]byte, rows)
	for i := range rows {
		k := make([]byte, 8)
		binary.BigEndian.PutUint64(k, uint64(i))
		keys[i] = k
		b.Cols[0].AppendInt64(int64(i))
		b.Cols[1].AppendNull()
	}
	b.Rows = rows
	if err := tbl.PutColumnarBatch(keys, b); err != nil {
		t.Fatal(err)
	}
	snap, err := tbl.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = snap.Close() }()
	schema := &ColumnarSchema{
		Columns: []string{"id", "url"},
		Types:   []columnbatch.ColType{columnbatch.TypeInt64, columnbatch.TypeBytes},
	}
	stmt := prepareTypedColPlanStmt(t, `SELECT MIN(url), MAX(url), COUNT(*), COUNT(url) FROM fact`)
	defer stmt.Release()
	var ex Exec
	defer ex.Release()
	if _, err := stmt.RunInto(&ex, FromFileColumnar(snap, schema), nil); err != nil {
		t.Fatal(err)
	}
	if !ex.Result.Columns[0].Cells[0].IsNull() || !ex.Result.Columns[1].Cells[0].IsNull() {
		t.Fatalf("expected SQL NULL for MIN/MAX over all-NULL column")
	}
	if cAll, _ := ex.Result.Columns[2].Cells[0].Int64(); cAll != rows {
		t.Fatalf("COUNT(*)=%d, want %d", cAll, rows)
	}
	if cCol, _ := ex.Result.Columns[3].Cells[0].Int64(); cCol != 0 {
		t.Fatalf("COUNT(url)=%d, want 0", cCol)
	}
}

func TestCH8PoolTextAggOrderEdgeCases(t *testing.T) {
	// 1. colPlanPool varying worker counts, spin-to-park transition, and clean stop.
	var cs colPlanScratch
	defer cs.release()
	var sum [colPlanMaxParts]int
	for round, nw := range []int{1, 16, 4, 16, 2, 8, 12, 16} {
		if round == 4 {
			time.Sleep(2 * time.Millisecond) // allow workers to park on wake channel
		}
		clear(sum[:])
		cs.runParallel(nw, func(_ *colPlanScratch, wi int) {
			sum[wi] = wi + 1 + round
		})
		for wi := range nw {
			if sum[wi] != wi+1+round {
				t.Fatalf("round %d nw=%d worker %d: got %d want %d", round, nw, wi, sum[wi], wi+1+round)
			}
		}
		for wi := nw; wi < colPlanMaxParts; wi++ {
			if sum[wi] != 0 {
				t.Fatalf("round %d nw=%d idle worker %d ran unexpectedly: %d", round, nw, wi, sum[wi])
			}
		}
	}

	// 2. Build a columnar table with long shared prefix (>16B), embedded NULs,
	// short strings, NULLs, and non-byte-aligned divergence bits.
	dir := t.TempDir()
	f, err := os.OpenFile(filepath.Join(dir, "edge.vjc"), os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	tbl, err := durable.Create(f, durable.Options{})
	if err != nil {
		_ = f.Close()
		t.Fatal(err)
	}
	defer func() { _ = tbl.Close(); _ = f.Close() }()

	const rows = 40_000
	const batchRows = 4096
	rng := rand.New(rand.NewSource(42))
	b := columnbatch.GetBatch()
	defer columnbatch.PutBatch(b)
	const sharedPfx = "https://shared-prefix-exceeding-16-bytes.example.com/"
	wantMin, wantMax := "", ""
	wantSet := false
	keys := make([][]byte, 0, batchRows)
	for base := 0; base < rows; base += batchRows {
		end := min(base+batchRows, rows)
		b.ResetSchema(
			columnbatch.ColSpec{Name: "id", Type: columnbatch.TypeInt64},
			columnbatch.ColSpec{Name: "url", Type: columnbatch.TypeBytes},
		)
		keys = keys[:0]
		for i := base; i < end; i++ {
			k := make([]byte, 8)
			binary.BigEndian.PutUint64(k, uint64(i))
			keys = append(keys, k)
			b.Cols[0].AppendInt64(int64(i))
			var v []byte
			switch i % 17 {
			case 0:
				b.Cols[1].AppendNull()
				continue
			case 1:
				v = []byte("ab")
			case 2:
				v = []byte("ab\x00")
			case 3:
				v = []byte("ab\x00\x00")
			case 4:
				v = []byte("ab\x00a")
			case 5:
				v = []byte("ac")
			case 6:
				v = []byte(sharedPfx + "00000000")
			case 7:
				v = []byte(sharedPfx + "00000000\x00")
			default:
				v = fmt.Appendf(nil, "%s%08d", sharedPfx, rng.Intn(1000))
			}
			b.Cols[1].AppendBytes(v)
			s := string(v)
			if !wantSet {
				wantMin, wantMax, wantSet = s, s, true
			} else {
				if s < wantMin {
					wantMin = s
				}
				if s > wantMax {
					wantMax = s
				}
			}
		}
		b.Rows = end - base
		if err := tbl.PutColumnarBatch(keys, b); err != nil {
			t.Fatal(err)
		}
	}
	snap, err := tbl.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = snap.Close() }()
	schema := &ColumnarSchema{
		Columns: []string{"id", "url"},
		Types:   []columnbatch.ColType{columnbatch.TypeInt64, columnbatch.TypeBytes},
	}
	src := FromFileColumnar(snap, schema)
	var exPar, exRef Exec
	defer exPar.Release()
	defer exRef.Release()
	exRef.Options.Workers = 1

	// Coalesced MIN/MAX/COUNT/COUNT(*) parity against exact ground truth.
	stmtAgg := prepareTypedColPlanStmt(t, `SELECT MIN(url), MAX(url), COUNT(url), COUNT(*) FROM fact`)
	defer stmtAgg.Release()
	if _, err := stmtAgg.RunInto(&exPar, src, nil); err != nil {
		t.Fatal(err)
	}
	gotMin, _ := exPar.Result.Columns[0].Cells[0].TextBytes()
	gotMax, _ := exPar.Result.Columns[1].Cells[0].TextBytes()
	if !bytes.Equal(gotMin, []byte(wantMin)) || !bytes.Equal(gotMax, []byte(wantMax)) {
		t.Fatalf("MIN/MAX got=(%q,%q) want=(%q,%q)", gotMin, gotMax, wantMin, wantMax)
	}

	// ORDER BY parity (ASC/DESC, single-key with NULLs, embedded NUL vs short string).
	for _, q := range []string{
		`SELECT id, url FROM fact ORDER BY url ASC`,
		`SELECT id, url FROM fact ORDER BY url DESC`,
		`SELECT id, url FROM fact ORDER BY url ASC NULLS FIRST`,
		`SELECT id, url FROM fact ORDER BY url DESC NULLS LAST`,
	} {
		stmt := prepareTypedColPlanStmt(t, q)
		if _, err := stmt.RunInto(&exPar, src, nil); err != nil {
			stmt.Release()
			t.Fatal(err)
		}
		if _, err := stmt.RunInto(&exRef, src, nil); err != nil {
			stmt.Release()
			t.Fatal(err)
		}
		stmt.Release()
		if exPar.Result.RowCount != exRef.Result.RowCount {
			t.Fatalf("%q rowCount par=%d ref=%d", q, exPar.Result.RowCount, exRef.Result.RowCount)
		}
		for r := range exPar.Result.RowCount {
			cp, cr := exPar.Result.Columns[1].Cells[r], exRef.Result.Columns[1].Cells[r]
			if cp.IsNull() != cr.IsNull() {
				t.Fatalf("%q row %d null mismatch", q, r)
			}
			if !cp.IsNull() && cp.text != cr.text {
				t.Fatalf("%q row %d par=%q ref=%q", q, r, cp.text, cr.text)
			}
			ip, _ := exPar.Result.Columns[0].Cells[r].Int64()
			ir, _ := exRef.Result.Columns[0].Cells[r].Int64()
			if ip != ir {
				t.Fatalf("%q row %d id par=%d ref=%d", q, r, ip, ir)
			}
		}
	}
}

func TestColPlanAppendFromBatchTrailingNonNullWords(t *testing.T) {
	colTypes := []columnbatch.ColType{
		columnbatch.TypeInt64,
		columnbatch.TypeFloat64,
		columnbatch.TypeBool,
		columnbatch.TypeBytes,
	}
	const batchRows = 130 // > 2 x 64-row bitmap words

	buildBatch := func(typ columnbatch.ColType, withNulls bool, tag int) (*columnbatch.Batch, []bool) {
		b := columnbatch.GetBatch()
		b.ResetSchema(columnbatch.ColSpec{Name: "c", Type: typ})
		wantNull := make([]bool, batchRows)
		for i := range batchRows {
			if withNulls && (i == 0 || i == 63 || i == 64 || i == batchRows-1) {
				b.Cols[0].AppendNull()
				wantNull[i] = true
				continue
			}
			switch typ {
			case columnbatch.TypeInt64:
				b.Cols[0].AppendInt64(int64(tag*1000 + i))
			case columnbatch.TypeFloat64:
				b.Cols[0].AppendFloat64(float64(tag*1000 + i))
			case columnbatch.TypeBool:
				// Tag 1 emits all-false to cover bool bitmap growth on non-null all-false batches.
				b.Cols[0].AppendBool(tag != 1 && i%3 == 0)
			case columnbatch.TypeBytes:
				b.Cols[0].AppendBytes(fmt.Appendf(nil, "t%d-%03d", tag, i))
			}
		}
		b.Rows = batchRows
		return b, wantNull
	}

	for _, typ := range colTypes {
		var dst colPlanCol
		dst.reset(typ, 0)
		// Null batch -> non-null batch -> non-null batch (past multiple 64-row word boundaries)
		// -> null batch to ensure trailing bitmap words are zeroed and indexed cleanly.
		var wantNull []bool
		baseRow := 0
		for tag, withNulls := range []bool{true, false, false, true} {
			b, bn := buildBatch(typ, withNulls, tag)
			if !dst.appendFromBatch(&b.Cols[0], nil, baseRow) {
				columnbatch.PutBatch(b)
				t.Fatalf("type %v tag %d: appendFromBatch returned false", typ, tag)
			}
			columnbatch.PutBatch(b)
			wantNull = append(wantNull, bn...)
			baseRow += batchRows
		}
		for r, wn := range wantNull {
			if got := dst.isNull(r); got != wn {
				t.Fatalf("type %v row %d: isNull=%v want=%v", typ, r, got, wn)
			}
		}
	}
}

func TestColPlanAppendOrderWorkerColsMixedNulls(t *testing.T) {
	colTypes := []columnbatch.ColType{
		columnbatch.TypeInt64,
		columnbatch.TypeFloat64,
		columnbatch.TypeBool,
		columnbatch.TypeBytes,
	}
	const workerRows = 130 // > 2 x 64-row bitmap words

	buildWorker := func(withNulls bool, tag int) (colPlanOrderWorker, [][]bool) {
		var ow colPlanOrderWorker
		ow.resetTable(len(colTypes))
		wantNull := make([][]bool, len(colTypes))
		b := columnbatch.GetBatch()
		defer columnbatch.PutBatch(b)
		specs := make([]columnbatch.ColSpec, len(colTypes))
		for ci, typ := range colTypes {
			specs[ci] = columnbatch.ColSpec{Name: fmt.Sprintf("c%d", ci), Type: typ}
			ow.cols[ci].reset(typ, 0)
			wantNull[ci] = make([]bool, workerRows)
		}
		b.ResetSchema(specs...)
		for i := range workerRows {
			isNullRow := withNulls && (i == 0 || i == 63 || i == 64 || i == workerRows-1)
			for ci, typ := range colTypes {
				if isNullRow {
					b.Cols[ci].AppendNull()
					wantNull[ci][i] = true
					continue
				}
				switch typ {
				case columnbatch.TypeInt64:
					b.Cols[ci].AppendInt64(int64(tag*1000 + i))
				case columnbatch.TypeFloat64:
					b.Cols[ci].AppendFloat64(float64(tag*1000 + i))
				case columnbatch.TypeBool:
					b.Cols[ci].AppendBool(tag != 1 && i%2 == 0)
				case columnbatch.TypeBytes:
					b.Cols[ci].AppendBytes(fmt.Appendf(nil, "w%d-%03d", tag, i))
				}
			}
		}
		b.Rows = workerRows
		for ci := range colTypes {
			if !ow.cols[ci].appendFromBatch(&b.Cols[ci], nil, 0) {
				t.Fatalf("worker tag %d col %d: appendFromBatch returned false", tag, ci)
			}
		}
		ow.rows = workerRows
		ow.initialized = true
		return ow, wantNull
	}

	cases := []struct {
		name     string
		patterns []bool
	}{
		{name: "null_then_nonnull", patterns: []bool{true, false}},
		{name: "nonnull_then_null", patterns: []bool{false, true}},
		{name: "nonnull_null_nonnull", patterns: []bool{false, true, false}},
		{name: "null_nonnull_nonnull", patterns: []bool{true, false, false}},
		// Reuse cp with all-non-null workers to verify reset clears stale null words.
		{name: "reuse_all_nonnull", patterns: []bool{false, false}},
	}

	var cp colPlanScratch
	for _, tc := range cases {
		cp.resetTable(len(colTypes))
		for ci, typ := range colTypes {
			cp.cols[ci].reset(typ, 0)
		}
		wantNull := make([][]bool, len(colTypes))
		for wi, withNulls := range tc.patterns {
			ow, wn := buildWorker(withNulls, wi)
			cp.appendOrderWorkerCols(&ow)
			for ci := range colTypes {
				wantNull[ci] = append(wantNull[ci], wn[ci]...)
			}
		}
		wantTotal := len(tc.patterns) * workerRows
		if cp.rows != wantTotal {
			t.Fatalf("%s: cp.rows=%d want=%d", tc.name, cp.rows, wantTotal)
		}
		for ci, typ := range colTypes {
			for r := range wantTotal {
				if got, want := cp.cols[ci].isNull(r), wantNull[ci][r]; got != want {
					t.Fatalf("%s col %v row %d: isNull=%v want=%v", tc.name, typ, r, got, want)
				}
			}
		}
	}
}

func TestColPlanHashBucketsAndMergePresizing(t *testing.T) {
	// 1. Verify colPlanHashBucketsFor keeps load factor <= 0.75 and power of 2.
	for _, n := range []int{0, 1, 48, 49, 64, 1000, 100_000, 10_000_000} {
		b := colPlanHashBucketsFor(n)
		if b < 64 || (b&(b-1)) != 0 {
			t.Fatalf("colPlanHashBucketsFor(%d)=%d is not power-of-two >= 64", n, b)
		}
		if n*4 > b*3 {
			t.Fatalf("colPlanHashBucketsFor(%d)=%d exceeds 0.75 load factor", n, b)
		}
	}

	// 2. Verify colPlanDistinctMergeSet sizes buckets once from summed shards
	// and handles forced hash collisions + duplicates across probe batches.
	var cp colPlanScratch
	defer cp.release()
	const nWorkers = 4
	dws := cp.ensureDistinctWorkers(nWorkers)
	for w := range nWorkers {
		dws[w].reset(1)
	}
	const perWorker = 40
	totalInput := nWorkers * perWorker
	for w := range nWorkers {
		for i := range perWorker {
			// Half shared across workers, half unique per worker; force identical
			// hash to exercise tag/hash collision & dirty-batch re-read path.
			id := i
			if i >= perWorker/2 {
				id = w*1000 + i
			}
			val := fmt.Appendf(nil, "k-%06d", id)
			h := uint64(0xdeadbeef12340000)
			if i%5 == 0 {
				h = uint64(i)
			}
			if !dws[w].shards[0].add(h, val, &dws[w].arena) {
				t.Fatalf("shard add failed")
			}
		}
	}
	cp.distinctN = nWorkers
	cp.distinctP = 1
	colPlanDistinctMergeFn(&cp, 0)
	if !cp.distinctOK[0] {
		t.Fatal("distinct merge failed")
	}
	wantDistinct := int64(perWorker/2 + nWorkers*(perWorker/2))
	if cp.distinctCnt[0] != wantDistinct {
		t.Fatalf("distinctCnt=%d want=%d", cp.distinctCnt[0], wantDistinct)
	}
	wantBuckets := colPlanHashBucketsFor(totalInput)
	if cap(cp.distinctMerge[0].buckets) != wantBuckets {
		t.Fatalf("distinctMerge buckets cap=%d want=%d (exact presize)", cap(cp.distinctMerge[0].buckets), wantBuckets)
	}

	// 3. Verify colPlanGroupMergeSet exact presizing & collision correctness.
	var ws [nWorkers]fileColumnarWorker
	for w := range nWorkers {
		g := &ws[w].groups
		g.entries = make([]columnarGroupEntry, 0, perWorker)
		g.keys = make([]columnarGroupKeyVal, 0, perWorker)
		g.keyStrs = make([]germanString, 0, perWorker)
		g.aggs = make([]columnarAggState, 0, perWorker)
		for i := range perWorker {
			id := i
			if i >= perWorker/2 {
				id = w*1000 + i
			}
			val := fmt.Appendf(nil, "g-%06d", id)
			gs, ok := makeGermanString(val, &g.arena, 0)
			if !ok {
				t.Fatalf("makeGermanString failed")
			}
			h := uint64(0xabcdef0123450000)
			g.entries = append(g.entries, columnarGroupEntry{
				hash:     h,
				keyStart: len(g.keys),
				aggStart: len(g.aggs),
			})
			g.keys = append(g.keys, columnarGroupKeyVal{typ: columnbatch.TypeBytes, strLen: len(val)})
			g.keyStrs = append(g.keyStrs, gs)
			g.aggs = append(g.aggs, columnarAggState{count: int64(w + 1)})
		}
	}
	st := &cp.grpMerge
	st.ws = ws[:]
	st.workers = nWorkers
	st.numParts = 1
	st.partShift = 64
	st.countAggCI = 0
	st.partIdx = make([][colPlanMaxParts][]uint32, nWorkers)
	st.partOK = make([]bool, nWorkers)
	for w := range nWorkers {
		colPlanGroupScatterFn(&cp, w)
		if !st.partOK[w] {
			t.Fatalf("group scatter worker %d failed", w)
		}
	}
	colPlanGroupMergePartFn(&cp, 0)
	if !st.sets[0].ok {
		t.Fatal("group merge failed")
	}
	if len(st.sets[0].hashes) != int(wantDistinct) {
		t.Fatalf("group merge distinct=%d want=%d", len(st.sets[0].hashes), wantDistinct)
	}
	if cap(st.sets[0].buckets) != wantBuckets {
		t.Fatalf("group merge buckets cap=%d want=%d (exact presize)", cap(st.sets[0].buckets), wantBuckets)
	}
	var sumCounts int64
	for _, c := range st.sets[0].counts {
		sumCounts += c
	}
	wantSum := int64(perWorker) * int64(nWorkers*(nWorkers+1)/2)
	if sumCounts != wantSum {
		t.Fatalf("group merge count sum=%d want=%d", sumCounts, wantSum)
	}
}

func TestColPlanNonBytesOrderPackedParityAndZeroAlloc(t *testing.T) {
	const rows = 40_000
	fs, _, fSchema, _, cleanup := buildColPlanBenchTables(t, rows)
	defer cleanup()

	var exPar, exRef Exec
	defer exPar.Release()
	defer exRef.Release()
	exPar.Options.Workers = max(2, runtime.GOMAXPROCS(0))
	exRef.Options.Workers = 1
	src := FromFileColumnar(fs, fSchema)

	queries := []string{
		`SELECT id, url FROM fact WHERE amount >= 5000 ORDER BY id ASC`,
		`SELECT id, url FROM fact WHERE amount >= 5000 ORDER BY id DESC`,
		`SELECT id, url FROM fact WHERE amount >= 5000 ORDER BY id ASC LIMIT 250`,
		`SELECT id, url, amount FROM fact ORDER BY amount DESC, id ASC`,
	}
	for _, sql := range queries {
		stmt, err := PrepareStatement(sql)
		if err != nil {
			t.Fatalf("PrepareStatement(%q): %v", sql, err)
		}
		if _, err := stmt.RunInto(&exPar, src, nil); err != nil {
			stmt.Release()
			t.Fatalf("par RunInto(%q): %v", sql, err)
		}
		if _, err := stmt.RunInto(&exRef, src, nil); err != nil {
			stmt.Release()
			t.Fatalf("ref RunInto(%q): %v", sql, err)
		}
		if exPar.Result.RowCount != exRef.Result.RowCount {
			stmt.Release()
			t.Fatalf("%q rowCount par=%d ref=%d", sql, exPar.Result.RowCount, exRef.Result.RowCount)
		}
		for r := range exPar.Result.RowCount {
			for ci := range exPar.Result.Columns {
				cp, cr := exPar.Result.Columns[ci].Cells[r], exRef.Result.Columns[ci].Cells[r]
				if cp.IsNull() != cr.IsNull() {
					stmt.Release()
					t.Fatalf("%q col %d row %d null mismatch", sql, ci, r)
				}
				if cp.IsNull() {
					continue
				}
				if ip, ok := cp.Int64(); ok {
					ir, _ := cr.Int64()
					if ip != ir {
						stmt.Release()
						t.Fatalf("%q col %d row %d i64 par=%d ref=%d", sql, ci, r, ip, ir)
					}
				} else if string(cp.text) != string(cr.text) {
					stmt.Release()
					t.Fatalf("%q col %d row %d str par=%q ref=%q", sql, ci, r, cp.text, cr.text)
				}
			}
		}
		if sc := exPar.file.columnar; sc != nil && sc.fallbackSeg.Len() != 0 {
			stmt.Release()
			t.Fatalf("%q unexpectedly fell back to JSON", sql)
		}
		stmt.Release()
	}

	// Verify warm 0-alloc on parallel filtered ORDER BY id.
	stmt, err := PrepareStatement(`SELECT id, url FROM fact WHERE amount >= 5000 ORDER BY id ASC`)
	if err != nil {
		t.Fatal(err)
	}
	defer stmt.Release()
	for range 3 {
		if _, err := stmt.RunInto(&exPar, src, nil); err != nil {
			t.Fatal(err)
		}
	}
	if allocs := testing.AllocsPerRun(10, func() {
		if _, err := stmt.RunInto(&exPar, src, nil); err != nil {
			t.Fatal(err)
		}
	}); allocs != 0 {
		t.Fatalf("parallel filtered ORDER BY id warm allocs=%v, want 0", allocs)
	}
}

func TestColPlanDistinctFastPathParityAndEdges(t *testing.T) {
	// 1. Edge-length inline bijection (0..17, 32 bytes), inlineGen wrap-around,
	// and saturation above colPlanDistinctInlineMax (16384).
	t.Run("inline_edges_and_saturation", func(t *testing.T) {
		var dw colPlanDistinctWorker
		defer dw.release()
		dw.reset(1)
		want := make(map[string]struct{})
		// Distinct values at every length 0..17 and 32, including pairs differing
		// only in the middle byte or last byte or length.
		for ln := 0; ln <= 18; ln++ {
			for variant := range 4 {
				buf := make([]byte, ln)
				for i := range ln {
					buf[i] = byte('a' + (i % 26))
				}
				if ln > 0 {
					switch variant {
					case 1:
						buf[0] ^= 1
					case 2:
						buf[ln/2] ^= 1
					case 3:
						buf[ln-1] ^= 1
					}
				}
				want[string(buf)] = struct{}{}
				// Insert twice to hit the inline fast path.
				if !dw.addBytes(buf, 0) || !dw.addBytes(buf, 0) {
					t.Fatalf("addBytes failed for len=%d variant=%d", ln, variant)
				}
			}
		}
		long := bytes.Repeat([]byte("z"), 32)
		want[string(long)] = struct{}{}
		if !dw.addBytes(long, 0) || !dw.addBytes(long, 0) {
			t.Fatal("addBytes failed for len=32")
		}
		if got := len(dw.shards[0].hashes); got != len(want) {
			t.Fatalf("edge lengths distinct=%d, want %d", got, len(want))
		}

		// Wrap inlineGen across colPlanDistinctInlineGenMax and confirm zero stale hits.
		dw.inlineGen = colPlanDistinctInlineGenMax
		dw.reset(1)
		if dw.inlineGen != 1 {
			t.Fatalf("inlineGen wrap=%d, want 1", dw.inlineGen)
		}
		if !dw.addBytes([]byte("SKU-000001"), 0) {
			t.Fatal("addBytes failed after wrap")
		}
		if got := len(dw.shards[0].hashes); got != 1 {
			t.Fatalf("after wrap distinct=%d, want 1", got)
		}

		// Saturate past colPlanDistinctInlineMax (16384) and verify exact count.
		dw.reset(1)
		const over = colPlanDistinctInlineMax + 2048
		for i := range over {
			v := fmt.Appendf(nil, "K-%08d", i)
			if !dw.addBytes(v, 0) {
				t.Fatalf("addBytes failed at %d", i)
			}
		}
		for i := 0; i < over; i += 7 {
			v := fmt.Appendf(nil, "K-%08d", i)
			if !dw.addBytes(v, 0) {
				t.Fatalf("duplicate addBytes failed at %d", i)
			}
		}
		if got := len(dw.shards[0].hashes); got != over {
			t.Fatalf("saturated inline distinct=%d, want %d", got, over)
		}
	})

	// 2. Mixed-encoding snapshot (EncDict + EncConst + EncRLE + EncLZ4 + all-NULL stripes)
	// exercising both per-worker hashKind consistency and cross-worker mixedHash merge.
	t.Run("mixed_encodings_and_nulls", func(t *testing.T) {
		dir := t.TempDir()
		f, err := os.OpenFile(filepath.Join(dir, "mixed.vjc"), os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
		if err != nil {
			t.Fatalf("open: %v", err)
		}
		tbl, err := durable.Create(f, durable.Options{})
		if err != nil {
			_ = f.Close()
			t.Fatalf("create: %v", err)
		}
		defer func() { _ = tbl.Close(); _ = f.Close() }()

		specs := []columnbatch.ColSpec{
			{Name: "id", Type: columnbatch.TypeInt64},
			{Name: "sku", Type: columnbatch.TypeBytes},
		}
		want := make(map[string]struct{})
		b := columnbatch.GetBatch()
		defer columnbatch.PutBatch(b)
		id := 0
		appendStripe := func(n int, fn func(i int) (string, bool)) {
			b.ResetSchema(specs...)
			keys := make([][]byte, n)
			for i := range n {
				k := make([]byte, 8)
				binary.BigEndian.PutUint64(k, uint64(id))
				keys[i] = k
				b.Cols[0].AppendInt64(int64(id))
				if s, isNull := fn(i); isNull {
					b.Cols[1].AppendNull()
				} else {
					b.Cols[1].AppendString(s)
					want[s] = struct{}{}
				}
				id++
			}
			b.Rows = n
			if err := tbl.PutColumnarBatch(keys, b); err != nil {
				t.Fatalf("PutColumnarBatch: %v", err)
			}
		}
		// Repeat blocks so total rows > 65536 and multiple workers run across mixed encodings.
		for rep := range 5 {
			_ = rep
			// EncDict (low cardinality, shared overlap with LZ4 and Const stripes).
			appendStripe(4096, func(i int) (string, bool) {
				if i%17 == 0 {
					return "", true
				}
				return fmt.Sprintf("SKU-%06d", i%50), false
			})
			// EncConst (all same value, overlapping SKU-000000).
			appendStripe(4096, func(i int) (string, bool) {
				return "SKU-000000", false
			})
			// EncRLE without NULLs (repeated runs, overlapping 0..249).
			appendStripe(4096, func(i int) (string, bool) {
				return fmt.Sprintf("SKU-%06d", (i/16)%250), false
			})
			// EncLZ4 (high cardinality in one stripe, overlapping 0..2499).
			appendStripe(4096, func(i int) (string, bool) {
				if i%19 == 0 {
					return "", true
				}
				return fmt.Sprintf("SKU-%06d", i%2500), false
			})
			// All-NULL stripe.
			appendStripe(2048, func(int) (string, bool) {
				return "", true
			})
		}
		snap, err := tbl.Snapshot()
		if err != nil {
			t.Fatalf("snapshot: %v", err)
		}
		defer snap.Close()
		snaps := []*durable.Snapshot{snap}

		var ex1, exPar Exec
		defer ex1.Release()
		defer exPar.Release()
		ex1.Options.Workers = 1
		exPar.Options.Workers = max(4, runtime.GOMAXPROCS(0))

		// Directly exercise the non-VCSD path across EncDict/EncConst/EncRLE/EncLZ4.
		got1, ok1, err1 := columnarCountDistinctBytesDirect(&ex1, snaps, 1, nil, 1)
		gotP, okP, errP := columnarCountDistinctBytesDirect(&exPar, snaps, 1, nil, exPar.Options.Workers)
		if err1 != nil || !ok1 || got1 != int64(len(want)) {
			t.Fatalf("workers=1 got=(%d,%v,%v) want=%d", got1, ok1, err1, len(want))
		}
		if errP != nil || !okP || gotP != int64(len(want)) {
			t.Fatalf("workers=%d got=(%d,%v,%v) want=%d", exPar.Options.Workers, gotP, okP, errP, len(want))
		}

		// Warm zero-alloc check on mixed-encoding parallel path (use 4 workers
		// so every worker deterministically warms across all ~25 stripes).
		const warmWorkers = 4
		for range 8 {
			if _, ok, err := columnarCountDistinctBytesDirect(&exPar, snaps, 1, nil, warmWorkers); err != nil || !ok {
				t.Fatalf("warmup mixed ok=%v err=%v", ok, err)
			}
		}
		if allocs := testing.AllocsPerRun(20, func() {
			g, ok, err := columnarCountDistinctBytesDirect(&exPar, snaps, 1, nil, warmWorkers)
			if err != nil || !ok || g != int64(len(want)) {
				t.Fatalf("warm mixed got=(%d,%v,%v) want=%d", g, ok, err, len(want))
			}
		}); allocs != 0 {
			t.Fatalf("mixed-encoding warm allocs=%v, want 0", allocs)
		}

		// Verify colPlanDistinctMergeMixed directly on synthetic workers with opposite hashKinds.
		var cp colPlanScratch
		defer cp.release()
		dws := cp.ensureDistinctWorkers(2)
		for w := range 2 {
			dws[w].reset(4)
		}
		dws[0].hashKind = distinctHashCanon
		dws[1].hashKind = distinctHashFast
		for i := range 200 {
			v := fmt.Appendf(nil, "SKU-%06d", i)
			hc := columnbatch.CanonicalHash64(v)
			if !dws[0].shards[(hc>>48)&3].add(hc, v, &dws[0].arena) {
				t.Fatal("dws[0].add failed")
			}
		}
		for i := 100; i < 300; i++ {
			v := fmt.Appendf(nil, "SKU-%06d", i)
			hf := colFastBytesHash64(v)
			if !dws[1].shards[(hf>>48)&3].add(hf, v, &dws[1].arena) {
				t.Fatal("dws[1].add failed")
			}
		}
		cp.distinctN = 2
		cp.distinctP = 4
		mixedCnt, ok := colPlanDistinctMergeMixed(&cp, 400)
		if !ok || mixedCnt != 300 {
			t.Fatalf("colPlanDistinctMergeMixed=(%d,%v), want (300,true)", mixedCnt, ok)
		}
	})

	// 3. Parity + warm zero-alloc for EncDict (card=1000, card=64), EncRLE (card=1500),
	// and EncLZ4 (card=2500) directly through the non-VCSD evalColumnarCountDistinctBlock path.
	t.Run("encodings_parity_and_zero_alloc", func(t *testing.T) {
		for _, tc := range []struct {
			name string
			card int
		}{
			{"dict_card64", 64},
			{"dict_card1000", 1000},
			{"rle_card1500", 1500},
			{"lz4_card2500", 2500},
		} {
			t.Run(tc.name, func(t *testing.T) {
				const rows = 80_000
				snap, cleanup := buildSKUOnlyTable(t, rows, 4096, tc.card)
				defer cleanup()
				snaps := []*durable.Snapshot{snap}
				var ex1, exPar Exec
				defer ex1.Release()
				defer exPar.Release()
				workers := max(4, runtime.GOMAXPROCS(0))

				got1, ok1, err1 := columnarCountDistinctBytesDirect(&ex1, snaps, 1, nil, 1)
				gotP, okP, errP := columnarCountDistinctBytesDirect(&exPar, snaps, 1, nil, workers)
				if err1 != nil || !ok1 || errP != nil || !okP || got1 != gotP {
					t.Fatalf("parity w1=(%d,%v,%v) wP=(%d,%v,%v)", got1, ok1, err1, gotP, okP, errP)
				}
				if got1 != int64(tc.card) {
					t.Fatalf("got=%d want=%d", got1, tc.card)
				}
				const warmWorkers = 4
				for range 8 {
					if _, ok, err := columnarCountDistinctBytesDirect(&exPar, snaps, 1, nil, warmWorkers); err != nil || !ok {
						t.Fatalf("warmup ok=%v err=%v", ok, err)
					}
				}
				if allocs := testing.AllocsPerRun(20, func() {
					g, ok, err := columnarCountDistinctBytesDirect(&exPar, snaps, 1, nil, warmWorkers)
					if err != nil || !ok || g != got1 {
						t.Fatalf("warm got=(%d,%v,%v) want=%d", g, ok, err, got1)
					}
				}); allocs != 0 {
					t.Fatalf("%s warm allocs=%v, want 0", tc.name, allocs)
				}
			})
		}
	})
}

func buildSKUOnlyTable(tb testing.TB, rows, chunk, card int) (*durable.Snapshot, func()) {
	tb.Helper()
	dir := tb.TempDir()
	f, err := os.OpenFile(filepath.Join(dir, "sku.vjc"), os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		tb.Fatalf("open: %v", err)
	}
	tbl, err := durable.Create(f, durable.Options{})
	if err != nil {
		_ = f.Close()
		tb.Fatalf("create: %v", err)
	}
	specs := []columnbatch.ColSpec{
		{Name: "id", Type: columnbatch.TypeInt64},
		{Name: "sku", Type: columnbatch.TypeBytes},
	}
	b := columnbatch.GetBatch()
	defer columnbatch.PutBatch(b)
	for start := 0; start < rows; start += chunk {
		n := min(chunk, rows-start)
		b.ResetSchema(specs...)
		keys := make([][]byte, n)
		for i := range n {
			id := start + i
			k := make([]byte, 8)
			binary.BigEndian.PutUint64(k, uint64(id))
			keys[i] = k
			b.Cols[0].AppendInt64(int64(id))
			if id%19 == 0 {
				b.Cols[1].AppendNull()
			} else {
				b.Cols[1].AppendString(fmt.Sprintf("SKU-%06d", id%card))
			}
		}
		b.Rows = n
		if err := tbl.PutColumnarBatch(keys, b); err != nil {
			_ = tbl.Close()
			_ = f.Close()
			tb.Fatalf("PutColumnarBatch %d: %v", start, err)
		}
	}
	snap, err := tbl.Snapshot()
	if err != nil {
		_ = tbl.Close()
		_ = f.Close()
		tb.Fatalf("snapshot: %v", err)
	}
	return snap, func() {
		snap.Close()
		_ = tbl.Close()
		_ = f.Close()
	}
}

func BenchmarkColPlanCountDistinctSKU(b *testing.B) {
	// > vcsdStrViewCacheMaxRows (2,097,152) to exercise evalColumnarCountDistinctBlock directly.
	const bigRows = 3_000_000
	cases := []struct {
		name  string
		rows  int
		chunk int
		card  int
	}{
		{"dict_3m_chunk4096_card1500", bigRows, 4096, 1500},
		{"dict_3m_chunk4096_card1000", bigRows, 4096, 1000},
		{"dict_3m_chunk4096_card64", bigRows, 4096, 64},
		{"lz4_3m_chunk4096_card2500", bigRows, 4096, 2500},
	}
	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			snap, cleanup := buildSKUOnlyTable(b, tc.rows, tc.chunk, tc.card)
			defer cleanup()
			var ex Exec
			defer ex.Release()
			snaps := []*durable.Snapshot{snap}
			cnt, ok, err := ColumnarCountDistinctBytes(&ex, snaps, 1, nil)
			if err != nil || !ok {
				b.Fatalf("ok=%v err=%v", ok, err)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				got, ok, err := ColumnarCountDistinctBytes(&ex, snaps, 1, nil)
				if err != nil || !ok || got != cnt {
					b.Fatalf("got=%d want=%d ok=%v err=%v", got, cnt, ok, err)
				}
			}
		})
	}
}
