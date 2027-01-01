package query

import (
	"encoding/binary"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"runtime"
	"testing"

	"github.com/thesyncim/vibecodec/columnbatch"
	"github.com/thesyncim/vibedb/store/durable"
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
