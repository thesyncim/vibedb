package query

import (
	"encoding/binary"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"testing"

	"github.com/thesyncim/vibecodec/columnbatch"
	"github.com/thesyncim/vibedb/store/durable"
)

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
