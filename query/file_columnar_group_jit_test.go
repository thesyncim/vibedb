package query

import (
	"encoding/binary"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"github.com/thesyncim/vibecodec/columnbatch"
	"github.com/thesyncim/vibedb/store/durable"
)

func buildGroupStrViewSnapshots(t testing.TB, rows int, withDocs bool) (*durable.Snapshot, *durable.Snapshot, *ColumnarSchema) {
	t.Helper()
	dir := t.TempDir()
	f, err := os.OpenFile(filepath.Join(dir, "gsv.vjc"), os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(func() { _ = f.Close() })
	tbl, err := durable.Create(f, durable.Options{})
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	t.Cleanup(func() { _ = tbl.Close() })

	var docTbl *durable.Table
	if withDocs {
		df, err := os.OpenFile(filepath.Join(dir, "gsv_doc.vjc"), os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
		if err != nil {
			t.Fatalf("open doc: %v", err)
		}
		t.Cleanup(func() { _ = df.Close() })
		docTbl, err = durable.Create(df, durable.Options{})
		if err != nil {
			t.Fatalf("create doc: %v", err)
		}
		t.Cleanup(func() { _ = docTbl.Close() })
	}

	specs := []columnbatch.ColSpec{
		{Name: "id", Type: columnbatch.TypeInt64},
		{Name: "status", Type: columnbatch.TypeBytes},
		{Name: "region", Type: columnbatch.TypeBytes},
		{Name: "tag", Type: columnbatch.TypeBytes},
		{Name: "k1", Type: columnbatch.TypeInt64},
		{Name: "k2", Type: columnbatch.TypeInt64},
		{Name: "v1", Type: columnbatch.TypeInt64},
		{Name: "f1", Type: columnbatch.TypeFloat64},
	}
	statuses := []string{"paid", "void", "pending", "paid_long_settlement_status"}
	regions := []string{"eu-west", "us-east", "ap-south-long-region", "eu-central-long"}
	tags := []string{"alpha", "beta", "gamma-long-tag", "delta"}

	chunk := 2048
	if withDocs {
		chunk = 64
	}
	b := columnbatch.GetBatch()
	defer columnbatch.PutBatch(b)
	keysBuf := make([]byte, chunk*8)
	keys := make([][]byte, chunk)
	for start := 0; start < rows; start += chunk {
		end := min(start+chunk, rows)
		n := end - start
		b.ResetSchema(specs...)
		keys = keys[:n]
		appendBatch := func(wb *durable.WriteBatch) error {
			for i := range n {
				idx := start + i
				kb := keysBuf[i*8 : i*8+8]
				binary.BigEndian.PutUint64(kb, uint64(idx))
				keys[i] = kb
				id := int64(idx + 1)
				b.Cols[0].AppendInt64(id)
				stJSON := "null"
				if idx%7 == 0 {
					b.Cols[1].AppendNull()
				} else {
					st := statuses[idx%len(statuses)]
					b.Cols[1].AppendBytes([]byte(st))
					stJSON = fmt.Sprintf("%q", st)
				}
				rgJSON := "null"
				if idx%11 == 0 {
					b.Cols[2].AppendNull()
				} else {
					rg := regions[idx%len(regions)]
					b.Cols[2].AppendBytes([]byte(rg))
					rgJSON = fmt.Sprintf("%q", rg)
				}
				tg := tags[idx%len(tags)]
				b.Cols[3].AppendBytes([]byte(tg))
				k1 := int64(idx % 8)
				k2 := int64((idx / 8) % 5)
				b.Cols[4].AppendInt64(k1)
				b.Cols[5].AppendInt64(k2)
				v1JSON := "null"
				if idx%13 == 0 {
					b.Cols[6].AppendNull()
				} else {
					v1 := int64((idx*37)%1000 - 200)
					b.Cols[6].AppendInt64(v1)
					v1JSON = fmt.Sprintf("%d", v1)
				}
				f1 := float64(idx%500) * 0.5
				b.Cols[7].AppendFloat64(f1)
				if wb != nil {
					doc := fmt.Sprintf(`{"id":%d,"status":%s,"region":%s,"tag":%q,"k1":%d,"k2":%d,"v1":%s,"f1":%.1f}`,
						id, stJSON, rgJSON, tg, k1, k2, v1JSON, f1)
					if err := wb.Put(kb, []byte(doc)); err != nil {
						return err
					}
				}
			}
			return nil
		}
		if docTbl != nil {
			if err := docTbl.Update(appendBatch); err != nil {
				t.Fatalf("doc update: %v", err)
			}
		} else {
			if err := appendBatch(nil); err != nil {
				t.Fatal(err)
			}
		}
		b.Rows = n
		if err := tbl.PutColumnarBatch(keys, b); err != nil {
			t.Fatalf("PutColumnarBatch: %v", err)
		}
	}
	snap, err := tbl.Snapshot()
	if err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	t.Cleanup(func() { _ = snap.Close() })
	var docSnap *durable.Snapshot
	if docTbl != nil {
		docSnap, err = docTbl.Snapshot()
		if err != nil {
			t.Fatalf("doc Snapshot: %v", err)
		}
		t.Cleanup(func() { _ = docSnap.Close() })
	}
	schema := &ColumnarSchema{
		Columns: []string{"id", "status", "region", "tag", "k1", "k2", "v1", "f1"},
	}
	return snap, docSnap, schema
}

func buildHashDictGroupAndDocSnapshots(t *testing.T, rows int) (*durable.Snapshot, *durable.Snapshot, *ColumnarSchema) {
	t.Helper()
	dir := t.TempDir()
	f, err := os.OpenFile(filepath.Join(dir, "hgd.vjc"), os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(func() { _ = f.Close() })
	tbl, err := durable.Create(f, durable.Options{})
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	t.Cleanup(func() { _ = tbl.Close() })
	df, err := os.OpenFile(filepath.Join(dir, "hgd_doc.vjc"), os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		t.Fatalf("open doc: %v", err)
	}
	t.Cleanup(func() { _ = df.Close() })
	docTbl, err := durable.Create(df, durable.Options{})
	if err != nil {
		t.Fatalf("create doc: %v", err)
	}
	t.Cleanup(func() { _ = docTbl.Close() })

	specs := []columnbatch.ColSpec{
		{Name: "id", Type: columnbatch.TypeInt64},
		{Name: "s1", Type: columnbatch.TypeBytes},
		{Name: "s2", Type: columnbatch.TypeBytes},
		{Name: "dept", Type: columnbatch.TypeInt64},
		{Name: "v1", Type: columnbatch.TypeInt64},
		{Name: "f1", Type: columnbatch.TypeFloat64},
		{Name: "f2", Type: columnbatch.TypeFloat64},
	}
	const chunk = 64
	b := columnbatch.GetBatch()
	defer columnbatch.PutBatch(b)
	keysBuf := make([]byte, chunk*8)
	keys := make([][]byte, chunk)
	for start := 0; start < rows; start += chunk {
		end := min(start+chunk, rows)
		n := end - start
		b.ResetSchema(specs...)
		keys = keys[:n]
		if err := docTbl.Update(func(wb *durable.WriteBatch) error {
			for i := range n {
				idx := start + i
				rw := genDictMixedRow(idx)
				rw.dept = int64((idx%1500)*7 - 3000) // forces hash 1-col path (negative & > dense cap)
				if idx%9 == 0 {
					rw.s1Null = true
				}
				if idx%13 == 0 {
					rw.s2Null = true
				}
				kb := keysBuf[i*8 : i*8+8]
				binary.BigEndian.PutUint64(kb, uint64(idx))
				keys[i] = kb
				b.Cols[0].AppendInt64(rw.id)
				s1JSON := "null"
				if rw.s1Null {
					b.Cols[1].AppendNull()
				} else {
					b.Cols[1].AppendBytes([]byte(rw.s1))
					s1JSON = fmt.Sprintf("%q", rw.s1)
				}
				s2JSON := "null"
				if rw.s2Null {
					b.Cols[2].AppendNull()
				} else {
					b.Cols[2].AppendBytes([]byte(rw.s2))
					s2JSON = fmt.Sprintf("%q", rw.s2)
				}
				b.Cols[3].AppendInt64(rw.dept)
				v1JSON := "null"
				if rw.v1Null {
					b.Cols[4].AppendNull()
				} else {
					b.Cols[4].AppendInt64(rw.v1)
					v1JSON = fmt.Sprintf("%d", rw.v1)
				}
				f1JSON := "null"
				if rw.f1Null {
					b.Cols[5].AppendNull()
				} else {
					b.Cols[5].AppendFloat64(rw.f1)
					f1JSON = fmt.Sprintf("%.4f", rw.f1)
				}
				b.Cols[6].AppendFloat64(rw.f2)
				doc := fmt.Sprintf(`{"id":%d,"s1":%s,"s2":%s,"dept":%d,"v1":%s,"f1":%s,"f2":%.4f}`,
					rw.id, s1JSON, s2JSON, rw.dept, v1JSON, f1JSON, rw.f2)
				if err := wb.Put(kb, []byte(doc)); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			t.Fatalf("doc update: %v", err)
		}
		b.Rows = n
		if err := tbl.PutColumnarBatch(keys, b); err != nil {
			t.Fatalf("PutColumnarBatch: %v", err)
		}
	}
	snap, err := tbl.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = snap.Close() })
	docSnap, err := docTbl.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = docSnap.Close() })
	schema := &ColumnarSchema{
		Columns: []string{"id", "s1", "s2", "dept", "v1", "f1", "f2"},
	}
	return snap, docSnap, schema
}

func formatResultNormalized(r *Result) string {
	var out string
	for row := range r.RowCount {
		if row > 0 {
			out += "|"
		}
		for ci := range r.Columns {
			if ci > 0 {
				out += ","
			}
			c := r.Columns[ci].Cells[row]
			if c.Type() == TypeNumber {
				if f, ok := c.Float64(); ok {
					out += fmt.Sprintf("%.4f", f)
					continue
				}
			}
			out += c.String()
		}
	}
	return out
}

func TestFileColumnarGroupMultiAggStrViewAnd3VLParity(t *testing.T) {
	snap, docSnap, schema := buildGroupStrViewSnapshots(t, 4096, true)
	hashSnap, hashDocSnap, hashSchema := buildHashDictGroupAndDocSnapshots(t, 4096)

	cases := []struct {
		name    string
		snap    *durable.Snapshot
		docSnap *durable.Snapshot
		schema  *ColumnarSchema
		sql     string
	}{
		{
			name:    "dense_1col_str_eq_like",
			snap:    snap,
			docSnap: docSnap,
			schema:  schema,
			sql:     `SELECT k1, COUNT(*), COUNT(v1), SUM(v1), SUM(f1) FROM t WHERE status = 'paid' AND region LIKE 'eu%' GROUP BY k1 ORDER BY k1 ASC`,
		},
		{
			name:    "dense_1col_str_isnull",
			snap:    snap,
			docSnap: docSnap,
			schema:  schema,
			sql:     `SELECT k1, COUNT(*), COUNT(v1), SUM(v1), SUM(f1) FROM t WHERE status IS NULL GROUP BY k1 ORDER BY k1 ASC`,
		},
		{
			name:    "dense_1col_str_isnotnull",
			snap:    snap,
			docSnap: docSnap,
			schema:  schema,
			sql:     `SELECT k1, COUNT(*), COUNT(v1), SUM(v1), SUM(f1) FROM t WHERE status IS NOT NULL AND region IS NOT NULL GROUP BY k1 ORDER BY k1 ASC`,
		},
		{
			name:    "dense_1col_3vl_not_eq_excludes_null",
			snap:    snap,
			docSnap: docSnap,
			schema:  schema,
			sql:     `SELECT k1, COUNT(*), SUM(v1), MIN(f1), MAX(f1) FROM t WHERE NOT (status = 'void') GROUP BY k1 ORDER BY k1 ASC`,
		},
		{
			name:    "dense_1col_3vl_isnull_or_not_eq",
			snap:    snap,
			docSnap: docSnap,
			schema:  schema,
			sql:     `SELECT k1, COUNT(*), SUM(v1) FROM t WHERE status IS NULL OR NOT (status = 'void') GROUP BY k1 ORDER BY k1 ASC`,
		},
		{
			name:    "dense_1col_str_long_and_empty_match",
			snap:    snap,
			docSnap: docSnap,
			schema:  schema,
			sql:     `SELECT k1, COUNT(*), SUM(v1) FROM t WHERE status = 'paid_long_settlement_status' AND region LIKE 'ap%' GROUP BY k1 ORDER BY k1 ASC`,
		},
		{
			name:    "dense_1col_str_no_match",
			snap:    snap,
			docSnap: docSnap,
			schema:  schema,
			sql:     `SELECT k1, COUNT(*), SUM(v1) FROM t WHERE status = 'nonexistent' GROUP BY k1 ORDER BY k1 ASC`,
		},
		{
			name:    "hash_1col_3vl_not_eq_and_isnotnull",
			snap:    hashSnap,
			docSnap: hashDocSnap,
			schema:  hashSchema,
			sql:     `SELECT dept, COUNT(*), SUM(v1), SUM(f1) FROM t WHERE NOT (s1 = 'void') AND s2 IS NOT NULL GROUP BY dept ORDER BY dept ASC LIMIT 30`,
		},
		{
			name:    "hash_1col_str_isnull",
			snap:    hashSnap,
			docSnap: hashDocSnap,
			schema:  hashSchema,
			sql:     `SELECT dept, COUNT(*), SUM(v1) FROM t WHERE s1 IS NULL GROUP BY dept ORDER BY dept ASC LIMIT 30`,
		},
		{
			name:    "hash_2col_str_isnotnull_eq",
			snap:    snap,
			docSnap: docSnap,
			schema:  schema,
			sql:     `SELECT k1, k2, COUNT(*), SUM(v1), SUM(f1) FROM t WHERE status IS NOT NULL AND region = 'eu-west' GROUP BY k1, k2 ORDER BY k1 ASC, k2 ASC`,
		},
		{
			name:    "hash_2col_str_isnull_and_region_null",
			snap:    snap,
			docSnap: docSnap,
			schema:  schema,
			sql:     `SELECT k1, k2, COUNT(*), SUM(v1) FROM t WHERE status IS NULL AND region IS NULL GROUP BY k1, k2 ORDER BY k1 ASC, k2 ASC`,
		},
		{
			name:    "hash_2col_3vl_not_eq_like",
			snap:    snap,
			docSnap: docSnap,
			schema:  schema,
			sql:     `SELECT k1, k2, COUNT(*), SUM(v1), SUM(f1) FROM t WHERE NOT (status = 'void') AND region LIKE 'eu%' GROUP BY k1, k2 ORDER BY k1 ASC, k2 ASC`,
		},
		{
			name:    "dict_1col_where_other_nullable_str",
			snap:    snap,
			docSnap: docSnap,
			schema:  schema,
			sql:     `SELECT tag, COUNT(*), SUM(v1), SUM(f1) FROM t WHERE status IS NOT NULL AND NOT (status = 'void') AND region LIKE 'eu%' GROUP BY tag ORDER BY tag ASC`,
		},
		{
			name:    "dict_1col_where_same_nonnull_eq",
			snap:    snap,
			docSnap: docSnap,
			schema:  schema,
			sql:     `SELECT tag, COUNT(*), SUM(v1) FROM t WHERE tag = 'alpha' OR status = 'paid' GROUP BY tag ORDER BY tag ASC`,
		},
		{
			name:    "dict_1col_where_same_nonnull_like",
			snap:    snap,
			docSnap: docSnap,
			schema:  schema,
			sql:     `SELECT tag, COUNT(*), SUM(v1) FROM t WHERE tag LIKE 'gamma%' GROUP BY tag ORDER BY tag ASC`,
		},
		{
			name:    "dict_1col_where_same_nonnull_isnotnull",
			snap:    snap,
			docSnap: docSnap,
			schema:  schema,
			sql:     `SELECT tag, COUNT(*), SUM(v1) FROM t WHERE tag IS NOT NULL GROUP BY tag ORDER BY tag ASC`,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			stmt, err := PrepareStatement(tc.sql)
			if err != nil {
				t.Fatalf("PrepareStatement: %v", err)
			}
			defer stmt.Release()

			var wantEx Exec
			defer wantEx.Release()
			wantEx.Options.Workers = 1
			if _, err := stmt.RunInto(&wantEx, FromFile(tc.docSnap), nil); err != nil {
				t.Fatalf("doc oracle: %v", err)
			}
			want := formatResultNormalized(&wantEx.Result)

			for run := range 2 {
				handled, gotEx := runGroupJITDirect(t, stmt, tc.snap, tc.schema)
				if !handled {
					t.Fatalf("run %d: expected tryRunFileColumnarGroupMultiAggJIT handled=true for %q", run, tc.sql)
				}
				got := formatResultNormalized(&gotEx.Result)
				gotEx.Release()
				if got != want {
					t.Fatalf("run %d mismatch:\n got=%s\nwant=%s", run, got, want)
				}
			}
		})
	}
}

func TestFileColumnarGroupMultiAggStrViewFallbacksAndZeroAllocs(t *testing.T) {
	snap, _, schema := buildGroupStrViewSnapshots(t, 4096, false)

	fallbacks := []struct {
		name string
		sql  string
	}{
		{"nullable_str_group_key_where_isnull", `SELECT status, COUNT(*), SUM(v1) FROM t WHERE status IS NULL GROUP BY status`},
		{"count_str_agg_col", `SELECT k1, COUNT(status) FROM t WHERE region IS NOT NULL GROUP BY k1`},
	}
	for _, tc := range fallbacks {
		t.Run(tc.name, func(t *testing.T) {
			stmt, err := PrepareStatement(tc.sql)
			if err != nil {
				t.Fatal(err)
			}
			defer stmt.Release()
			handled, ex := runGroupJITDirect(t, stmt, snap, schema)
			if ex != nil {
				ex.Release()
			}
			if handled {
				t.Fatalf("expected handled=false for %q", tc.sql)
			}
		})
	}

	t.Run("warm_zero_allocs", func(t *testing.T) {
		stmt, err := PrepareStatement(`SELECT k1, COUNT(*), SUM(v1), SUM(f1) FROM t WHERE status IS NOT NULL AND region LIKE 'eu%' GROUP BY k1 ORDER BY k1 ASC`)
		if err != nil {
			t.Fatal(err)
		}
		defer stmt.Release()
		p, err := stmt.q.compiled()
		if err != nil {
			t.Fatal(err)
		}
		var ex Exec
		defer ex.Release()
		ex.Options.Workers = 1
		ex.Result.beginResultBudget(-1, -1)
		ex.Workspace.aggregateBudget.begin(defaultAggregateBytes)
		sc := ex.file.ensureColumnar()
		projCols := p.buildColumnarProjection(schema.Columns, sc)
		if handled, err := p.tryRunFileColumnarGroupMultiAggJIT(&ex, snap, projCols, sc, ExecStats{}); !handled || err != nil {
			t.Fatalf("warmup: handled=%v err=%v", handled, err)
		}
		prev := runtime.GOMAXPROCS(1)
		allocs := testing.AllocsPerRun(50, func() {
			ex.Result.fileData.reset()
			if handled, err := p.tryRunFileColumnarGroupMultiAggJIT(&ex, snap, projCols, sc, ExecStats{}); !handled || err != nil {
				t.Fatalf("run: handled=%v err=%v", handled, err)
			}
		})
		runtime.GOMAXPROCS(prev)
		if !raceDetectorEnabled() && allocs != 0 {
			t.Fatalf("expected 0 allocs/op warm, got %.2f", allocs)
		}
	})
}

func BenchmarkFileColumnarGroupMultiAggStrViewJIT(b *testing.B) {
	snap, _, schema := buildGroupStrViewSnapshots(b, 65536, false)
	cases := []struct {
		name string
		sql  string
	}{
		{
			name: "dense_eq_like",
			sql:  `SELECT k1, COUNT(*), SUM(v1), SUM(f1) FROM t WHERE status = 'paid' AND region LIKE 'eu%' GROUP BY k1 ORDER BY k1 ASC`,
		},
		{
			name: "dense_isnull",
			sql:  `SELECT k1, COUNT(*), SUM(v1), SUM(f1) FROM t WHERE status IS NULL GROUP BY k1 ORDER BY k1 ASC`,
		},
		{
			name: "dense_isnotnull",
			sql:  `SELECT k1, COUNT(*), SUM(v1), SUM(f1) FROM t WHERE status IS NOT NULL AND region IS NOT NULL GROUP BY k1 ORDER BY k1 ASC`,
		},
		{
			name: "hash2_not_eq",
			sql:  `SELECT k1, k2, COUNT(*), SUM(v1), SUM(f1) FROM t WHERE NOT (status = 'void') AND region LIKE 'eu%' GROUP BY k1, k2 ORDER BY k1 ASC, k2 ASC`,
		},
		{
			name: "dict_same_col",
			sql:  `SELECT tag, COUNT(*), SUM(v1), SUM(f1) FROM t WHERE tag = 'alpha' OR status = 'paid' GROUP BY tag ORDER BY tag ASC`,
		},
	}
	for _, tc := range cases {
		stmt, err := PrepareStatement(tc.sql)
		if err != nil {
			b.Fatal(err)
		}
		defer stmt.Release()
		src := FromFileColumnar(snap, schema)
		var ex Exec
		defer ex.Release()
		ex.Options.Workers = 1
		if _, err := stmt.RunInto(&ex, src, nil); err != nil {
			b.Fatal(err)
		}
		b.Run(tc.name+"/RunInto", func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				if _, err := stmt.RunInto(&ex, src, nil); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func BenchmarkFileColumnarTopNStrViewJIT(b *testing.B) {
	snap, _, schema := buildGroupStrViewSnapshots(b, 65536, false)
	cases := []struct {
		name string
		sql  string
	}{
		{
			name: "isnull_f64",
			sql:  `SELECT id, status, region, k1, v1, f1 FROM t WHERE status IS NULL ORDER BY f1 DESC LIMIT 20`,
		},
		{
			name: "isnotnull_i64",
			sql:  `SELECT id, status, region, k1, v1, f1 FROM t WHERE status IS NOT NULL AND region LIKE 'eu%' ORDER BY id DESC LIMIT 20`,
		},
		{
			name: "not_eq_f64",
			sql:  `SELECT id, status, region, k1, v1, f1 FROM t WHERE NOT (status = 'void') AND region IS NOT NULL ORDER BY f1 ASC LIMIT 20`,
		},
	}
	for _, tc := range cases {
		stmt, err := PrepareStatement(tc.sql)
		if err != nil {
			b.Fatal(err)
		}
		defer stmt.Release()
		p, err := stmt.q.compiled()
		if err != nil {
			b.Fatal(err)
		}
		ex := &Exec{}
		ex.Result.beginResultBudget(-1, -1)
		ex.Workspace.aggregateBudget.begin(defaultAggregateBytes)
		sc := ex.file.ensureColumnar()
		projCols := p.buildColumnarProjection(schema.Columns, sc)
		if handled, err := p.tryRunFileColumnarTopNJIT(ex, snap, projCols, sc, ExecStats{}); !handled || err != nil {
			b.Fatalf("%s warmup: handled=%v err=%v", tc.name, handled, err)
		}
		b.Run(tc.name+"/JIT", func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				ex.Result.fileData.reset()
				if handled, err := p.tryRunFileColumnarTopNJIT(ex, snap, projCols, sc, ExecStats{}); !handled || err != nil {
					b.Fatalf("run: handled=%v err=%v", handled, err)
				}
			}
		})
	}
}

func buildWave13VCSDSnapshot(t testing.TB, rows int, nonASCII bool) (*durable.Snapshot, *ColumnarSchema) {
	t.Helper()
	dir := t.TempDir()
	f, err := os.OpenFile(filepath.Join(dir, "w13.vjc"), os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = f.Close() })
	tbl, err := durable.Create(f, durable.Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = tbl.Close() })

	specs := []columnbatch.ColSpec{
		{Name: "id", Type: columnbatch.TypeInt64},
		{Name: "tenant_id", Type: columnbatch.TypeInt64},
		{Name: "qty", Type: columnbatch.TypeInt64},
		{Name: "amount", Type: columnbatch.TypeInt64},
		{Name: "c0", Type: columnbatch.TypeBytes},
		{Name: "c1", Type: columnbatch.TypeBytes},
		{Name: "c2", Type: columnbatch.TypeBytes},
		{Name: "c3", Type: columnbatch.TypeBytes},
		{Name: "c4", Type: columnbatch.TypeBytes},
		{Name: "c5", Type: columnbatch.TypeBytes},
		{Name: "c6", Type: columnbatch.TypeBytes},
		{Name: "c7", Type: columnbatch.TypeBytes},
		{Name: "status", Type: columnbatch.TypeBytes},
	}
	statuses := make([]string, 64)
	for i := range statuses {
		statuses[i] = fmt.Sprintf("status_%02d", i)
	}
	b := columnbatch.GetBatch()
	defer columnbatch.PutBatch(b)
	const chunk = 2048
	keysBuf := make([]byte, chunk*8)
	keys := make([][]byte, chunk)
	for start := 0; start < rows; start += chunk {
		end := min(start+chunk, rows)
		n := end - start
		b.ResetSchema(specs...)
		keys = keys[:n]
		for i := range n {
			idx := start + i
			kb := keysBuf[i*8 : i*8+8]
			binary.BigEndian.PutUint64(kb, uint64(idx))
			keys[i] = kb
			b.Cols[0].AppendInt64(int64(idx + 1))
			if idx%19 == 0 {
				b.Cols[1].AppendNull()
			} else {
				b.Cols[1].AppendInt64(int64((idx % 512) * 100))
			}
			if idx%11 == 0 {
				b.Cols[2].AppendNull()
			} else {
				b.Cols[2].AppendInt64(int64((idx % 128) * 100))
			}
			b.Cols[3].AppendInt64(int64((idx % 97) + 1))
			for c := range 8 {
				val := fmt.Sprintf("k%d-Val-%d-long-item", c, idx%4)
				if nonASCII && c == 0 && idx == rows-1 {
					val = "café-long-utf8-marker"
				}
				b.Cols[4+c].AppendBytes([]byte(val))
			}
			b.Cols[12].AppendBytes([]byte(statuses[idx%len(statuses)]))
		}
		b.Rows = n
		if err := tbl.PutColumnarBatches(keys, []*columnbatch.Batch{b}); err != nil {
			t.Fatal(err)
		}
	}
	snap, err := tbl.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = snap.Close() })
	schema := &ColumnarSchema{Columns: []string{"id", "tenant_id", "qty", "amount", "c0", "c1", "c2", "c3", "c4", "c5", "c6", "c7", "status"}}
	return snap, schema
}

func TestVCSDWave13ASCII8ColsLargeInDistinctAndZeroAllocs(t *testing.T) {
	asciiSnap, schema := buildWave13VCSDSnapshot(t, 4096, false)
	utf8Snap, _ := buildWave13VCSDSnapshot(t, 4096, true)

	// 1. Verify allASCII tracking on vcsdCachedCol (including out-of-line UTF-8).
	colA, _, _, _, ok := lookupVCSDCachedCols(asciiSnap, 4, -1)
	if !ok {
		t.Fatal("lookup ascii c0 failed")
	}
	defer colA.release()
	if !colA.allASCII {
		t.Fatal("expected ascii c0 allASCII=true")
	}
	colU, _, _, _, ok := lookupVCSDCachedCols(utf8Snap, 4, -1)
	if !ok {
		t.Fatal("lookup utf8 c0 failed")
	}
	defer colU.release()
	if colU.allASCII {
		t.Fatal("expected utf8 c0 allASCII=false")
	}

	// 2. Verify parseSimpleStrViewLike classification.
	likeCases := []struct {
		pat string
		ci  bool
		op  string
		tgt string
		ok  bool
	}{
		{"exact", false, "Eq", "exact", true},
		{"exact", true, "IEq", "exact", true},
		{"pre%", false, "Prefix", "pre", true},
		{"pre%", true, "IPrefix", "pre", true},
		{"%sub%", false, "Contains", "sub", true},
		{"%sub%", true, "IContains", "sub", true},
		{"%", true, "Prefix", "", true},
		{"%%", true, "Prefix", "", true},
		{"%suf", false, "", "", false},
		{"a_b", false, "", "", false},
		{`a\%b`, false, "", "", false},
		{"a%b", false, "", "", false},
	}
	for _, tc := range likeCases {
		op, tgt, gotOK := parseSimpleStrViewLike(tc.pat, tc.ci)
		if gotOK != tc.ok || (gotOK && (op.String() != tc.op || tgt != tc.tgt)) {
			t.Fatalf("parseSimpleStrViewLike(%q, %v) = (%s, %q, %v), want (%s, %q, %v)",
				tc.pat, tc.ci, op, tgt, gotOK, tc.op, tc.tgt, tc.ok)
		}
	}

	// 3. Verify 8 distinct StrView columns (> old limit of 4) run via JIT.
	runFilterAgg := func(snap *durable.Snapshot, sql string, wantHandled bool, wantZeroAllocs bool) {
		t.Helper()
		stmt, err := PrepareStatement(sql)
		if err != nil {
			t.Fatalf("PrepareStatement(%q): %v", sql, err)
		}
		defer stmt.Release()
		p, err := stmt.q.compiled()
		if err != nil {
			t.Fatal(err)
		}
		var ex Exec
		defer ex.Release()
		ex.Result.beginResultBudget(-1, -1)
		ex.Workspace.aggregateBudget.begin(defaultAggregateBytes)
		sc := ex.file.ensureColumnar()
		sc.setSchemaSidecars(schema)
		projCols := p.buildColumnarProjection(schema.Columns, sc)
		handled, err := p.tryRunFileColumnarFilterAggJIT(&ex, snap, projCols, sc, ExecStats{})
		if err != nil {
			t.Fatalf("%s: err=%v", sql, err)
		}
		if handled != wantHandled {
			t.Fatalf("%s: handled=%v want=%v", sql, handled, wantHandled)
		}
		if handled && wantZeroAllocs {
			prev := runtime.GOMAXPROCS(1)
			allocs := testing.AllocsPerRun(50, func() {
				ex.Result.fileData.reset()
				if h, e := p.tryRunFileColumnarFilterAggJIT(&ex, snap, projCols, sc, ExecStats{}); !h || e != nil {
					t.Fatalf("%s warm: handled=%v err=%v", sql, h, e)
				}
			})
			runtime.GOMAXPROCS(prev)
			if allocs != 0 {
				t.Fatalf("%s: expected 0 allocs/op warm, got %.2f", sql, allocs)
			}
		}
	}

	runFilterAgg(asciiSnap,
		`SELECT COUNT(*), SUM(amount) FROM t WHERE c0 = 'k0-Val-0-long-item' AND c1 ILIKE 'k1-val-1%' AND c2 LIKE '%Val-2%' AND c3 ILIKE '%VAL-3%' AND c4 = 'k4-Val-0-long-item' AND c5 ILIKE 'k5-val-1%' AND c6 LIKE 'k6-Val-%' AND c7 ILIKE '%long-item%'`,
		true, true)
	// Case-insensitive standalone StrView16 kernels: ASCII runs, UTF-8 / non-ASCII target falls back.
	runFilterAgg(asciiSnap, `SELECT COUNT(*) FROM t WHERE c0 ILIKE 'k0-val-0-long-item'`, true, true)
	runFilterAgg(asciiSnap, `SELECT COUNT(*) FROM t WHERE c0 ILIKE 'k0-val%'`, true, true)
	runFilterAgg(asciiSnap, `SELECT COUNT(*) FROM t WHERE c0 LIKE '%long%'`, true, true)
	runFilterAgg(asciiSnap, `SELECT COUNT(*) FROM t WHERE c0 ILIKE '%LONG%'`, true, true)
	runFilterAgg(utf8Snap, `SELECT COUNT(*) FROM t WHERE c0 ILIKE '%LONG%'`, false, false)
	runFilterAgg(asciiSnap, `SELECT COUNT(*) FROM t WHERE c0 ILIKE '%café%'`, false, false)

	// 4. Verify large int64 IN (OpHashProbeSlotExists) & dict string IN (OpBitsetSlot) are 0 allocs warm.
	largeIntList := "0"
	for i := 1; i < 64; i++ {
		largeIntList += fmt.Sprintf(", %d", i*300)
	}
	largeStrList := "'status_00'"
	for i := 1; i < 32; i++ {
		largeStrList += fmt.Sprintf(", 'status_%02d'", i)
	}
	runFilterAgg(asciiSnap, fmt.Sprintf(`SELECT COUNT(*), SUM(amount) FROM t WHERE tenant_id IN (%s)`, largeIntList), true, true)
	runFilterAgg(asciiSnap, fmt.Sprintf(`SELECT COUNT(*), SUM(amount) FROM t WHERE status IN (%s)`, largeStrList), true, true)
	// 5. Verify SQL-expanded IS [NOT] DISTINCT FROM uses OpIsDistinctFrom and runs 0 allocs warm.
	runFilterAgg(asciiSnap, `SELECT COUNT(*), SUM(amount) FROM t WHERE (tenant_id != qty) OR (tenant_id IS NULL AND qty IS NOT NULL) OR (tenant_id IS NOT NULL AND qty IS NULL)`, true, true)
	runFilterAgg(asciiSnap, `SELECT COUNT(*), SUM(amount) FROM t WHERE (tenant_id = qty) OR (tenant_id IS NULL AND qty IS NULL)`, true, true)
	// 6. Verify 3VL NULL literal directly inside compiledPredicate predIn (SQL lowers
	// NOT (x IN (..., NULL)) to empty predOr before reaching VCSD JIT).
	t.Run("predIn_with_null_lit_3vl", func(t *testing.T) {
		intLits := make([]scalar, 0, 17)
		intLits = append(intLits, scalar{kind: kindNull})
		for i := range 16 {
			intLits = append(intLits, scalar{kind: kindNumber, isInt: true, ival: int64(i * 300)})
		}
		stmt, err := PrepareStatement(`SELECT COUNT(*) FROM t WHERE tenant_id = 0`)
		if err != nil {
			t.Fatal(err)
		}
		defer stmt.Release()
		basePlan, err := stmt.q.compiled()
		if err != nil {
			t.Fatal(err)
		}
		checkNullIn := func(w *compiledPredicate, wantCount int64, label string) {
			t.Helper()
			pl := *basePlan
			pl.where = w
			var ex Exec
			defer ex.Release()
			ex.Result.beginResultBudget(-1, -1)
			ex.Workspace.aggregateBudget.begin(defaultAggregateBytes)
			sc := ex.file.ensureColumnar()
			projCols := pl.buildColumnarProjection(schema.Columns, sc)
			handled, err := pl.tryRunFileColumnarFilterAggJIT(&ex, asciiSnap, projCols, sc, ExecStats{})
			if err != nil || !handled {
				t.Fatalf("%s: handled=%v err=%v", label, handled, err)
			}
			gotCnt, ok := ex.Result.Columns[0].Cells[0].Int64()
			if !ok || gotCnt != wantCount {
				t.Fatalf("%s: got count=%d ok=%v want=%d", label, gotCnt, ok, wantCount)
			}
		}
		inNode := &compiledPredicate{kind: predIn, col: basePlan.where.col, op: Eq, lits: intLits}
		notInNode := &compiledPredicate{kind: predNot, kids: []*compiledPredicate{inNode}}
		checkNullIn(notInNode, 0, "not_in_i64_with_null")

		// Positive match count must equal the same set without NULL.
		noNullIn := &compiledPredicate{kind: predIn, col: basePlan.where.col, op: Eq, lits: intLits[1:]}
		pl := *basePlan
		pl.where = noNullIn
		var ex Exec
		defer ex.Release()
		ex.Result.beginResultBudget(-1, -1)
		ex.Workspace.aggregateBudget.begin(defaultAggregateBytes)
		sc := ex.file.ensureColumnar()
		projCols := pl.buildColumnarProjection(schema.Columns, sc)
		if h, e := pl.tryRunFileColumnarFilterAggJIT(&ex, asciiSnap, projCols, sc, ExecStats{}); !h || e != nil {
			t.Fatalf("noNullIn: handled=%v err=%v", h, e)
		}
		wantPos, _ := ex.Result.Columns[0].Cells[0].Int64()
		checkNullIn(inNode, wantPos, "in_i64_with_null")
	})
}

func BenchmarkVCSDWave13Ops(b *testing.B) {
	snap, schema := buildWave13VCSDSnapshot(b, 65536, false)
	largeIntList := "0"
	for i := 1; i < 256; i++ {
		largeIntList += fmt.Sprintf(", %d", i*200)
	}
	largeStrList := "'status_00'"
	for i := 1; i < 32; i++ {
		largeStrList += fmt.Sprintf(", 'status_%02d'", i)
	}
	cases := []struct {
		name string
		sql  string
	}{
		{
			name: "filter_ilike_contains",
			sql:  `SELECT COUNT(*), SUM(amount) FROM t WHERE c0 ILIKE '%LONG-ITEM%'`,
		},
		{
			name: "filter_in_large_i64",
			sql:  fmt.Sprintf(`SELECT COUNT(*), SUM(amount) FROM t WHERE tenant_id IN (%s)`, largeIntList),
		},
		{
			name: "filter_in_large_str",
			sql:  fmt.Sprintf(`SELECT COUNT(*), SUM(amount) FROM t WHERE status IN (%s)`, largeStrList),
		},
		{
			name: "filter_distinct_or",
			sql:  `SELECT COUNT(*), SUM(amount) FROM t WHERE (tenant_id != qty) OR (tenant_id IS NULL AND qty IS NOT NULL) OR (tenant_id IS NOT NULL AND qty IS NULL)`,
		},
	}
	for _, tc := range cases {
		stmt, err := PrepareStatement(tc.sql)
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
		ex.Result.beginResultBudget(-1, -1)
		ex.Workspace.aggregateBudget.begin(defaultAggregateBytes)
		sc := ex.file.ensureColumnar()
		projCols := p.buildColumnarProjection(schema.Columns, sc)
		if handled, err := p.tryRunFileColumnarFilterAggJIT(&ex, snap, projCols, sc, ExecStats{}); !handled || err != nil {
			b.Fatalf("%s warmup: handled=%v err=%v", tc.name, handled, err)
		}
		b.Run(tc.name+"/JIT", func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				ex.Result.fileData.reset()
				if handled, err := p.tryRunFileColumnarFilterAggJIT(&ex, snap, projCols, sc, ExecStats{}); !handled || err != nil {
					b.Fatalf("run: handled=%v err=%v", handled, err)
				}
			}
		})
	}
}

func TestFileColumnarHighCardStrInHashProbeParityAndZeroAlloc(t *testing.T) {
	const rows = 1500
	dir := t.TempDir()
	f, err := os.OpenFile(filepath.Join(dir, "hc_str.vjc"), os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer func() { _ = f.Close() }()
	tbl, err := durable.Create(f, durable.Options{})
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	defer func() { _ = tbl.Close() }()

	specs := []columnbatch.ColSpec{
		{Name: "id", Type: columnbatch.TypeInt64},
		{Name: "uuid_col", Type: columnbatch.TypeBytes},
		{Name: "grp", Type: columnbatch.TypeInt64},
		{Name: "val", Type: columnbatch.TypeInt64},
	}
	makeUUID := func(i int) string {
		return fmt.Sprintf("550e8400-e29b-41d4-a716-%012x", i)
	}
	b := columnbatch.GetBatch()
	defer columnbatch.PutBatch(b)
	b.ResetSchema(specs...)
	keysBuf := make([]byte, rows*8)
	keys := make([][]byte, rows)
	for i := range rows {
		kb := keysBuf[i*8 : i*8+8]
		binary.BigEndian.PutUint64(kb, uint64(i))
		keys[i] = kb
		b.Cols[0].AppendInt64(int64(i + 1))
		if i%23 == 0 {
			b.Cols[1].AppendNull()
		} else {
			b.Cols[1].AppendBytes([]byte(makeUUID(i)))
		}
		b.Cols[2].AppendInt64(int64(i % 7))
		b.Cols[3].AppendInt64(int64(i * 3))
	}
	b.Rows = rows
	if err := tbl.PutColumnarBatches(keys, []*columnbatch.Batch{b}); err != nil {
		t.Fatalf("seed: %v", err)
	}
	snap, err := tbl.Snapshot()
	if err != nil {
		t.Fatalf("snapshot: %v", err)
	}
	defer func() { _ = snap.Close() }()
	schema := &ColumnarSchema{
		Columns: []string{"id", "uuid_col", "grp", "val"},
	}

	var inBuilder strings.Builder
	var wantCount int64
	var wantSum int64
	var wantNotCount int64
	var wantNotSum int64
	var wantGrpCnt, wantGrpSum, wantNotGrpCnt, wantNotGrpSum [7]int64
	inSet := make(map[string]bool, 24)
	for i := range 24 {
		u := makeUUID(i*37 + 1)
		if i == 23 {
			u = makeUUID(999999) // miss
		}
		inSet[u] = true
		if i > 0 {
			inBuilder.WriteString(", ")
		}
		inBuilder.WriteByte('\'')
		inBuilder.WriteString(u)
		inBuilder.WriteByte('\'')
	}
	for i := range rows {
		if i%23 == 0 {
			continue
		}
		g := i % 7
		v := int64(i * 3)
		if inSet[makeUUID(i)] {
			wantCount++
			wantSum += v
			wantGrpCnt[g]++
			wantGrpSum[g] += v
		} else {
			wantNotCount++
			wantNotSum += v
			wantNotGrpCnt[g]++
			wantNotGrpSum[g] += v
		}
	}
	inList := inBuilder.String()

	checkFilterAgg := func(name, sql string, expCnt, expSum int64) {
		t.Helper()
		t.Run(name, func(t *testing.T) {
			stmt, err := PrepareStatement(sql)
			if err != nil {
				t.Fatalf("prepare: %v", err)
			}
			defer stmt.Release()
			p, err := stmt.q.compiled()
			if err != nil {
				t.Fatalf("compile: %v", err)
			}
			var ex Exec
			defer ex.Release()
			ex.Result.beginResultBudget(-1, -1)
			ex.Workspace.aggregateBudget.begin(defaultAggregateBytes)
			sc := ex.file.ensureColumnar()
			projCols := p.buildColumnarProjection(schema.Columns, sc)
			handled, err := p.tryRunFileColumnarFilterAggJIT(&ex, snap, projCols, sc, ExecStats{})
			if err != nil || !handled {
				t.Fatalf("%s: handled=%v err=%v", name, handled, err)
			}
			gotCnt, ok1 := ex.Result.Columns[0].Cells[0].Int64()
			gotSum, ok2 := ex.Result.Columns[1].Cells[0].Int64()
			if !ok1 || !ok2 || gotCnt != expCnt || gotSum != expSum {
				t.Fatalf("%s mismatch: got=(%d,%d) want=(%d,%d)", name, gotCnt, gotSum, expCnt, expSum)
			}
			if !raceDetectorEnabled() {
				prev := runtime.GOMAXPROCS(1)
				allocs := testing.AllocsPerRun(50, func() {
					ex.Result.fileData.reset()
					if h, e := p.tryRunFileColumnarFilterAggJIT(&ex, snap, projCols, sc, ExecStats{}); !h || e != nil {
						t.Fatalf("%s warm: handled=%v err=%v", name, h, e)
					}
				})
				runtime.GOMAXPROCS(prev)
				if allocs != 0 {
					t.Fatalf("%s warm allocs = %.2f, want 0", name, allocs)
				}
			}
		})
	}

	checkGroupAgg := func(name, sql string, expCnt, expSum [7]int64) {
		t.Helper()
		t.Run(name, func(t *testing.T) {
			stmt, err := PrepareStatement(sql)
			if err != nil {
				t.Fatalf("prepare: %v", err)
			}
			defer stmt.Release()
			p, err := stmt.q.compiled()
			if err != nil {
				t.Fatalf("compile: %v", err)
			}
			var ex Exec
			defer ex.Release()
			ex.Result.beginResultBudget(-1, -1)
			ex.Workspace.aggregateBudget.begin(defaultAggregateBytes)
			sc := ex.file.ensureColumnar()
			projCols := p.buildColumnarProjection(schema.Columns, sc)
			handled, err := p.tryRunFileColumnarGroupMultiAggJIT(&ex, snap, projCols, sc, ExecStats{})
			if err != nil || !handled {
				t.Fatalf("%s: handled=%v err=%v", name, handled, err)
			}
			var gotCnt, gotSum [7]int64
			for r := range ex.Result.RowCount {
				g, okG := ex.Result.Columns[0].Cells[r].Int64()
				c, okC := ex.Result.Columns[1].Cells[r].Int64()
				s, okS := ex.Result.Columns[2].Cells[r].Int64()
				if !okG || !okC || !okS || g < 0 || g >= 7 {
					t.Fatalf("%s row %d bad values: g=%d(%v) c=%d(%v) s=%d(%v)", name, r, g, okG, c, okC, s, okS)
				}
				gotCnt[g], gotSum[g] = c, s
			}
			if gotCnt != expCnt || gotSum != expSum {
				t.Fatalf("%s mismatch:\n gotCnt=%v wantCnt=%v\n gotSum=%v wantSum=%v", name, gotCnt, expCnt, gotSum, expSum)
			}
			if !raceDetectorEnabled() {
				prev := runtime.GOMAXPROCS(1)
				allocs := testing.AllocsPerRun(50, func() {
					ex.Result.fileData.reset()
					if h, e := p.tryRunFileColumnarGroupMultiAggJIT(&ex, snap, projCols, sc, ExecStats{}); !h || e != nil {
						t.Fatalf("%s warm: handled=%v err=%v", name, h, e)
					}
				})
				runtime.GOMAXPROCS(prev)
				if allocs != 0 {
					t.Fatalf("%s warm allocs = %.2f, want 0", name, allocs)
				}
			}
		})
	}

	checkFilterAgg("high_card_uuid_in", fmt.Sprintf(`SELECT COUNT(*), SUM(val) FROM t WHERE uuid_col IN (%s)`, inList), wantCount, wantSum)
	checkFilterAgg("high_card_uuid_not_in", fmt.Sprintf(`SELECT COUNT(*), SUM(val) FROM t WHERE uuid_col NOT IN (%s)`, inList), wantNotCount, wantNotSum)
	checkFilterAgg("high_card_uuid_in_with_null", fmt.Sprintf(`SELECT COUNT(*), SUM(val) FROM t WHERE uuid_col IN (%s, NULL)`, inList), wantCount, wantSum)
	checkGroupAgg("high_card_uuid_in_groupby", fmt.Sprintf(`SELECT grp, COUNT(*), SUM(val) FROM t WHERE uuid_col IN (%s) GROUP BY grp`, inList), wantGrpCnt, wantGrpSum)
	checkGroupAgg("high_card_uuid_not_in_groupby", fmt.Sprintf(`SELECT grp, COUNT(*), SUM(val) FROM t WHERE uuid_col NOT IN (%s) GROUP BY grp`, inList), wantNotGrpCnt, wantNotGrpSum)
	checkGroupAgg("high_card_uuid_in_with_null_groupby", fmt.Sprintf(`SELECT grp, COUNT(*), SUM(val) FROM t WHERE uuid_col IN (%s, NULL) GROUP BY grp`, inList), wantGrpCnt, wantGrpSum)
}

func makeTestUUID(hi, lo uint64) string {
	var dst [36]byte
	formatVCSDUUID(&dst, int64(hi^vcsdUUIDBias), int64(lo^vcsdUUIDBias))
	return string(dst[:])
}

func buildWave14TemporalUUIDSnapshot(t testing.TB, rows int) (*durable.Snapshot, *ColumnarSchema) {
	t.Helper()
	dir := t.TempDir()
	f, err := os.OpenFile(filepath.Join(dir, "w14.vjc"), os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = f.Close() })
	tbl, err := durable.Create(f, durable.Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = tbl.Close() })

	specs := []columnbatch.ColSpec{
		{Name: "id", Type: columnbatch.TypeInt64},
		{Name: "created_at", Type: columnbatch.TypeBytes},
		{Name: "event_date", Type: columnbatch.TypeBytes},
		{Name: "deleted_at", Type: columnbatch.TypeBytes},
		{Name: "entity_id", Type: columnbatch.TypeBytes},
		{Name: "nullable_id", Type: columnbatch.TypeBytes},
		{Name: "raw_note", Type: columnbatch.TypeBytes},
		{Name: "score", Type: columnbatch.TypeInt64},
	}

	// Covers pre-1970 negative timestamps, TZ offsets, microsecond boundaries,
	// and extreme canonical years (0001..9999).
	tsVals := []string{
		"0001-01-01T00:00:00.000000Z",
		"1960-02-29T12:00:00.000000Z",
		"1969-12-31T23:59:59.500000Z",
		"1969-12-31T23:59:59.999999Z",
		"1970-01-01T00:00:00.000000Z",
		"1970-01-01T01:00:00.000000+01:00", // == 1970-01-01T00:00:00Z
		"1969-12-31T23:00:00.000000-01:00", // == 1970-01-01T00:00:00Z
		"1970-01-01T00:00:00.000001Z",
		"2025-01-01T00:00:00.000000Z",
		"2025-01-01T00:00:00.000001Z",
		"2025-01-01T02:00:00.000001+02:00", // == 2025-01-01T00:00:00.000001Z
		"2025-06-15T12:30:45.123456Z",
		"2025-06-15T12:30:45.123457Z",
		"2025-12-31T23:59:59.999999Z",
		"9999-12-31T23:59:59.999999Z",
		"2024-02-29T08:15:30.000000Z",
	}
	dateVals := []string{
		"0001-01-01",
		"1960-02-29",
		"1969-12-30",
		"1969-12-31",
		"1970-01-01",
		"1970-01-02",
		"2024-02-29",
		"2025-01-01",
		"2025-01-02",
		"2025-06-15",
		"9999-12-31",
	}
	// Spans signed int64 high-bit boundaries for both hi and lo halves.
	uuidVals := []string{
		makeTestUUID(0x0000000000000000, 0x0000000000000000),
		makeTestUUID(0x0000000000000000, 0x7fffffffffffffff),
		makeTestUUID(0x0000000000000000, 0x8000000000000000),
		makeTestUUID(0x0000000000000000, 0xffffffffffffffff),
		makeTestUUID(0x7fffffffffffffff, 0x0000000000000000),
		makeTestUUID(0x7fffffffffffffff, 0xffffffffffffffff),
		makeTestUUID(0x8000000000000000, 0x0000000000000000),
		makeTestUUID(0x8000000000000000, 0x7fffffffffffffff),
		makeTestUUID(0x8000000000000000, 0x8000000000000000),
		makeTestUUID(0xffffffffffffffff, 0x0000000000000000),
		makeTestUUID(0xffffffffffffffff, 0x7fffffffffffffff),
		makeTestUUID(0xffffffffffffffff, 0xffffffffffffffff),
	}

	b := columnbatch.GetBatch()
	defer columnbatch.PutBatch(b)
	const chunk = 2048
	keysBuf := make([]byte, chunk*8)
	keys := make([][]byte, chunk)
	for start := 0; start < rows; start += chunk {
		end := min(start+chunk, rows)
		n := end - start
		b.ResetSchema(specs...)
		keys = keys[:n]
		for i := range n {
			idx := start + i
			kb := keysBuf[i*8 : i*8+8]
			binary.BigEndian.PutUint64(kb, uint64(idx))
			keys[i] = kb
			b.Cols[0].AppendInt64(int64(idx + 1))
			b.Cols[1].AppendBytes([]byte(tsVals[idx%len(tsVals)]))
			b.Cols[2].AppendBytes([]byte(dateVals[idx%len(dateVals)]))
			if idx%3 == 0 {
				b.Cols[3].AppendNull()
			} else {
				b.Cols[3].AppendBytes([]byte(tsVals[idx%len(tsVals)]))
			}
			b.Cols[4].AppendBytes([]byte(uuidVals[idx%len(uuidVals)]))
			if idx%5 == 0 {
				b.Cols[5].AppendNull()
			} else {
				b.Cols[5].AppendBytes([]byte(uuidVals[idx%len(uuidVals)]))
			}
			if idx == rows-1 {
				b.Cols[6].AppendBytes([]byte("2025-not-a-timestamp"))
			} else {
				b.Cols[6].AppendBytes([]byte("2025-01-01T00:00:00.000000Z"))
			}
			b.Cols[7].AppendInt64(int64((idx % 100) + 1))
		}
		b.Rows = n
		if err := tbl.PutColumnarBatches(keys, []*columnbatch.Batch{b}); err != nil {
			t.Fatal(err)
		}
	}
	snap, err := tbl.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = snap.Close() })
	schema := &ColumnarSchema{
		Columns: []string{"id", "created_at", "event_date", "deleted_at", "entity_id", "nullable_id", "raw_note", "score"},
		Sidecars: []ColumnarSidecarKind{
			ColumnarSidecarNone,      // id
			ColumnarSidecarTimestamp, // created_at
			ColumnarSidecarDate,      // event_date
			ColumnarSidecarTimestamp, // deleted_at
			ColumnarSidecarUUID,      // entity_id
			ColumnarSidecarUUID,      // nullable_id
			ColumnarSidecarNone,      // raw_note
			ColumnarSidecarNone,      // score
		},
	}
	return snap, schema
}

func TestVCSDWave14TemporalUUIDSidecarsAndFallback(t *testing.T) {
	// 1. Strict parser unit checks (pre-1970, TZ offsets, microsecond boundaries, invalid inputs).
	t.Run("parsers", func(t *testing.T) {
		us, isDate, ok := parseVCSDTemporalBytes([]byte("1970-01-01T00:00:00.000000Z"))
		if !ok || isDate || us != 0 {
			t.Fatalf("epoch = (%d, %v, %v)", us, isDate, ok)
		}
		usNeg, isDate, ok := parseVCSDTemporalBytes([]byte("1969-12-31T23:59:59.999999Z"))
		if !ok || isDate || usNeg != -1 {
			t.Fatalf("epoch-1us = (%d, %v, %v)", usNeg, isDate, ok)
		}
		usTZPos, _, ok1 := parseVCSDTemporalBytes([]byte("1970-01-01T01:00:00+01:00"))
		usTZNeg, _, ok2 := parseVCSDTemporalBytes([]byte("1969-12-31T23:00:00-01:00"))
		if !ok1 || !ok2 || usTZPos != 0 || usTZNeg != 0 {
			t.Fatalf("TZ epoch mismatch: +01=%d(%v) -01=%d(%v)", usTZPos, ok1, usTZNeg, ok2)
		}
		dNeg, isDate, ok := parseVCSDTemporalBytes([]byte("1969-12-31"))
		if !ok || !isDate || dNeg != -1 {
			t.Fatalf("date 1969-12-31 = (%d, %v, %v)", dNeg, isDate, ok)
		}
		dMin, _, okMin := parseVCSDTemporalBytes([]byte("0001-01-01"))
		dMax, _, okMax := parseVCSDTemporalBytes([]byte("9999-12-31"))
		if !okMin || !okMax || dMin >= dNeg || dMax <= 0 {
			t.Fatalf("date bounds: min=%d(%v) max=%d(%v)", dMin, okMin, dMax, okMax)
		}
		invalidTS := []string{
			"infinity", "-infinity", "now", "today", "epoch",
			"2025-02-29", "2025-13-01", "2025-01-01T24:00:00Z",
			"2025-01-01T12:00:00.1234567Z", "2025-01-01T12:00:00.",
			"2025-01-01T12:00:00+16:00", "2025-01-01T12:00:00 UTC",
			" 2025-01-01", "2025-01-01 ", "2025-1-1", "2025/01/01",
			"0000-01-01", "2025-not-a-timestamp", "9999-12-31T23:59:59-01:00",
			"0001-01-01T00:00:00+01:00",
		}
		for _, s := range invalidTS {
			if _, _, ok := parseVCSDTemporalBytes([]byte(s)); ok {
				t.Fatalf("expected parseVCSDTemporalBytes(%q) to fail", s)
			}
		}

		// High-bit UUID ordering: 0000... < 7fff... < 8000... < ffff...
		ordered := []string{
			makeTestUUID(0x0000000000000000, 0x0000000000000000),
			makeTestUUID(0x0000000000000000, 0x7fffffffffffffff),
			makeTestUUID(0x0000000000000000, 0x8000000000000000),
			makeTestUUID(0x0000000000000000, 0xffffffffffffffff),
			makeTestUUID(0x7fffffffffffffff, 0xffffffffffffffff),
			makeTestUUID(0x8000000000000000, 0x0000000000000000),
			makeTestUUID(0xffffffffffffffff, 0xffffffffffffffff),
		}
		var prevHi, prevLo int64
		for i, s := range ordered {
			hi, lo, ok := parseVCSDCanonicalUUID([]byte(s))
			if !ok {
				t.Fatalf("parseVCSDCanonicalUUID(%q) failed", s)
			}
			if i > 0 && !(hi > prevHi || (hi == prevHi && lo > prevLo)) {
				t.Fatalf("UUID order broken at %d (%s): (%d,%d) <= (%d,%d)", i, s, hi, lo, prevHi, prevLo)
			}
			var buf [36]byte
			formatVCSDUUID(&buf, hi, lo)
			if string(buf[:]) != s {
				t.Fatalf("formatVCSDUUID roundtrip: got %q want %q", string(buf[:]), s)
			}
			prevHi, prevLo = hi, lo
		}
		for _, bad := range []string{
			"00000000000000000000000000000000",       // unhyphenated 32
			"{00000000-0000-0000-0000-000000000000}", // braced
			"00000000-0000-0000-0000-00000000000g",   // non-hex
			"00000000-0000-0000-00000-00000000000",   // misplaced hyphen
		} {
			if _, _, ok := parseVCSDCanonicalUUID([]byte(bad)); ok {
				t.Fatalf("expected parseVCSDCanonicalUUID(%q) to fail", bad)
			}
		}
	})

	snap, schema := buildWave14TemporalUUIDSnapshot(t, 4096)

	// 2. Sidecar build + release() cleanup verification (no leak, no panic).
	t.Run("sidecar_release_cleanup", func(t *testing.T) {
		tsCol, uuidCol, _, _, ok := lookupVCSDCachedCols(snap, 1, 4)
		if !ok {
			t.Fatal("lookup failed")
		}
		// Copy into standalone uncached vcsdCachedCol to test release() reaches ref==0.
		localTS := &vcsdCachedCol{colType: tsCol.colType, strViews: tsCol.strViews, strArena: tsCol.strArena, nulls: tsCol.nulls, hasNulls: tsCol.hasNulls}
		localTS.ref.Store(1)
		localUUID := &vcsdCachedCol{colType: uuidCol.colType, strViews: uuidCol.strViews, strArena: uuidCol.strArena, nulls: uuidCol.nulls, hasNulls: uuidCol.hasNulls}
		localUUID.ref.Store(1)
		tsCol.release()
		uuidCol.release()

		if vals, isDate, ok := localTS.ensureTSMicros(); !ok || isDate || len(vals) != 4096 {
			t.Fatalf("ensureTSMicros: ok=%v isDate=%v len=%d", ok, isDate, len(vals))
		}
		if hi, lo, ok := localUUID.ensureUUID(); !ok || len(hi) != 4096 || len(lo) != 4096 {
			t.Fatalf("ensureUUID: ok=%v lenHi=%d lenLo=%d", ok, len(hi), len(lo))
		}
		localTS.release()
		if localTS.tsMicrosOff != nil || localTS.tsMicros != nil || localTS.tsOK || localTS.tsIsDate {
			t.Fatal("ts sidecar not cleared on release()")
		}
		localUUID.release()
		if localUUID.uuidHiOff != nil || localUUID.uuidLoOff != nil || localUUID.uuidHi != nil || localUUID.uuidLo != nil || localUUID.uuidOK {
			t.Fatal("uuid sidecar not cleared on release()")
		}
	})

	// 3. Non-canonical column rejects tsMicros / uuid sidecars cleanly.
	t.Run("non_canonical_rejects_sidecars", func(t *testing.T) {
		noteCol, _, _, _, ok := lookupVCSDCachedCols(snap, 6, -1)
		if !ok {
			t.Fatal("lookup raw_note failed")
		}
		defer noteCol.release()
		if _, _, ok := noteCol.ensureTSMicros(); ok {
			t.Fatal("expected raw_note ensureTSMicros=false")
		}
		if _, _, ok := noteCol.ensureUUID(); ok {
			t.Fatal("expected raw_note ensureUUID=false")
		}
		// Date column must reject ensureUUID, UUID column must reject ensureTSMicros.
		dateCol, uuidCol, _, _, ok := lookupVCSDCachedCols(snap, 2, 4)
		if !ok {
			t.Fatal("lookup date/uuid failed")
		}
		defer dateCol.release()
		defer uuidCol.release()
		if vals, isDate, ok := dateCol.ensureTSMicros(); !ok || !isDate || len(vals) != 4096 {
			t.Fatalf("dateCol ensureTSMicros: ok=%v isDate=%v len=%d", ok, isDate, len(vals))
		}
		if _, _, ok := dateCol.ensureUUID(); ok {
			t.Fatal("expected dateCol ensureUUID=false")
		}
		if _, _, ok := uuidCol.ensureTSMicros(); ok {
			t.Fatal("expected uuidCol ensureTSMicros=false")
		}
	})

	// Helper to run filter-agg JIT directly and check exact counts + 0 allocs/op warm.
	runFilterAggCount := func(sql string, wantCount int64, wantZeroAllocs bool) {
		t.Helper()
		stmt, err := PrepareStatement(sql)
		if err != nil {
			t.Fatalf("PrepareStatement(%q): %v", sql, err)
		}
		defer stmt.Release()
		p, err := stmt.q.compiled()
		if err != nil {
			t.Fatal(err)
		}
		var ex Exec
		defer ex.Release()
		ex.Result.beginResultBudget(-1, -1)
		ex.Workspace.aggregateBudget.begin(defaultAggregateBytes)
		sc := ex.file.ensureColumnar()
		sc.setSchemaSidecars(schema)
		projCols := p.buildColumnarProjection(schema.Columns, sc)
		handled, err := p.tryRunFileColumnarFilterAggJIT(&ex, snap, projCols, sc, ExecStats{})
		if err != nil || !handled {
			t.Fatalf("%s: handled=%v err=%v", sql, handled, err)
		}
		got, ok := ex.Result.Columns[0].Cells[0].Int64()
		if !ok || got != wantCount {
			t.Fatalf("%s: got count=%d ok=%v want=%d", sql, got, ok, wantCount)
		}
		if wantZeroAllocs {
			prev := runtime.GOMAXPROCS(1)
			allocs := testing.AllocsPerRun(50, func() {
				ex.Result.fileData.reset()
				if h, e := p.tryRunFileColumnarFilterAggJIT(&ex, snap, projCols, sc, ExecStats{}); !h || e != nil {
					t.Fatalf("%s warm: handled=%v err=%v", sql, h, e)
				}
			})
			runtime.GOMAXPROCS(prev)
			if allocs != 0 {
				t.Fatalf("%s: expected 0 allocs/op warm, got %.2f", sql, allocs)
			}
		}
	}

	// 4. Temporal parity (4096 rows, 16 distinct tsVals => 256 rows per slot).
	// Slots equal to 1970-01-01T00:00:00Z: indices 4, 5 (+01:00), 6 (-01:00) => 3 * 256 = 768.
	// Slots < 1970-01-01T00:00:00Z: indices 0, 1, 2, 3 => 4 * 256 = 1024.
	// Slots == 2025-01-01T00:00:00.000001Z: indices 9, 10 (+02:00) => 2 * 256 = 512.
	runFilterAggCount(`SELECT COUNT(*), SUM(score) FROM t WHERE created_at = '1970-01-01T00:00:00Z'`, 768, true)
	runFilterAggCount(`SELECT COUNT(*), SUM(score) FROM t WHERE created_at != '1970-01-01T00:00:00Z'`, 4096-768, true)
	runFilterAggCount(`SELECT COUNT(*), SUM(score) FROM t WHERE created_at < '1970-01-01T00:00:00Z'`, 1024, true)
	runFilterAggCount(`SELECT COUNT(*), SUM(score) FROM t WHERE created_at <= '1970-01-01T00:00:00Z'`, 1024+768, true)
	runFilterAggCount(`SELECT COUNT(*), SUM(score) FROM t WHERE created_at > '2025-01-01T00:00:00.000000Z' AND created_at <= '2025-01-01T00:00:00.000001Z'`, 512, true)
	runFilterAggCount(`SELECT COUNT(*), SUM(score) FROM t WHERE created_at >= '1969-12-31T23:59:59.500000Z' AND created_at <= '1970-01-01T00:00:00.000001Z'`, 6*256, true)
	runFilterAggCount(`SELECT COUNT(*), SUM(score) FROM t WHERE created_at IN ('1969-12-31T23:59:59.999999Z', '1970-01-01T00:00:00Z', '2025-01-01T00:00:00.000001Z')`, 6*256, true)
	runFilterAggCount(`SELECT COUNT(*) FROM t WHERE deleted_at IS NULL`, 1366, true)
	runFilterAggCount(`SELECT COUNT(*) FROM t WHERE deleted_at IS NOT NULL`, 4096-1366, true)
	runFilterAggCount(`SELECT COUNT(*), SUM(score) FROM t WHERE deleted_at < '1970-01-01T00:00:00Z'`, 1024-342, true)
	// Date range + IN (4096 rows, 11 distinct dateVals).
	// Count exact expected for event_date IN ('1969-12-31', '1970-01-01', '1970-01-02').
	var wantDateIn, wantDateRange int64
	for i := range 4096 {
		m := i % 11
		if m >= 3 && m <= 5 {
			wantDateIn++
		}
		if m >= 2 && m <= 6 {
			wantDateRange++
		}
	}
	runFilterAggCount(`SELECT COUNT(*), SUM(score) FROM t WHERE event_date >= '1969-12-30' AND event_date <= '2024-02-29'`, wantDateRange, true)
	runFilterAggCount(`SELECT COUNT(*), SUM(score) FROM t WHERE event_date IN ('1969-12-31', '1970-01-01', '1970-01-02')`, wantDateIn, true)

	// Large temporal IN (hits HashProbeSlotExists path).
	var largeDates []string
	for d := 1; d <= 20; d++ {
		largeDates = append(largeDates, fmt.Sprintf("'2025-01-%02d'", d))
	}
	for d := 1; d <= 20; d++ {
		largeDates = append(largeDates, fmt.Sprintf("'2025-06-%02d'", d))
	}
	var wantLargeDate int64
	for i := range 4096 {
		m := i % 11
		if m == 7 || m == 8 || m == 9 {
			wantLargeDate++
		}
	}
	runFilterAggCount(`SELECT COUNT(*), SUM(score) FROM t WHERE event_date IN (`+strings.Join(largeDates, ",")+`)`, wantLargeDate, true)

	// 5. UUID parity across high-bit boundaries (4096 rows, 12 distinct uuidVals).
	// Indexes: 0..5 have hi < 0x8000..., 6..11 have hi >= 0x8000...
	var wantLoHalf, wantHiHalf, wantMidEq, wantNullUUIDNotNull int64
	for i := range 4096 {
		m := i % 12
		if m < 6 {
			wantLoHalf++
		} else {
			wantHiHalf++
		}
		if m == 6 {
			wantMidEq++
		}
		if i%5 != 0 && m >= 6 {
			wantNullUUIDNotNull++
		}
	}
	u80 := makeTestUUID(0x8000000000000000, 0x0000000000000000)
	u7f := makeTestUUID(0x7fffffffffffffff, 0xffffffffffffffff)
	u00hi := makeTestUUID(0x0000000000000000, 0x8000000000000000)
	runFilterAggCount(fmt.Sprintf(`SELECT COUNT(*), SUM(score) FROM t WHERE entity_id = '%s'`, u80), wantMidEq, true)
	runFilterAggCount(fmt.Sprintf(`SELECT COUNT(*), SUM(score) FROM t WHERE entity_id != '%s'`, u80), 4096-wantMidEq, true)
	runFilterAggCount(fmt.Sprintf(`SELECT COUNT(*), SUM(score) FROM t WHERE entity_id < '%s'`, u80), wantLoHalf, true)
	runFilterAggCount(fmt.Sprintf(`SELECT COUNT(*), SUM(score) FROM t WHERE entity_id <= '%s'`, u7f), wantLoHalf, true)
	runFilterAggCount(fmt.Sprintf(`SELECT COUNT(*), SUM(score) FROM t WHERE entity_id >= '%s'`, u80), wantHiHalf, true)
	runFilterAggCount(fmt.Sprintf(`SELECT COUNT(*), SUM(score) FROM t WHERE entity_id > '%s'`, u7f), wantHiHalf, true)
	// Same-hi tie-break on lo high bit (0x7fff... vs 0x8000...).
	var wantSameHiLT int64
	for i := range 4096 {
		if i%12 < 2 {
			wantSameHiLT++
		}
	}
	runFilterAggCount(fmt.Sprintf(`SELECT COUNT(*), SUM(score) FROM t WHERE entity_id < '%s'`, u00hi), wantSameHiLT, true)
	runFilterAggCount(fmt.Sprintf(`SELECT COUNT(*), SUM(score) FROM t WHERE nullable_id >= '%s'`, u80), wantNullUUIDNotNull, true)
	runFilterAggCount(`SELECT COUNT(*) FROM t WHERE nullable_id IS NULL`, 820, true)
	runFilterAggCount(`SELECT COUNT(*) FROM t WHERE nullable_id IS NOT NULL`, 4096-820, true)

	// 6. UUID GROUP BY via 2-col hash group (hi, lo) + ORDER BY RFC 4122 order + 0 allocs warm.
	t.Run("uuid_group_by_hash_2col", func(t *testing.T) {
		sql := `SELECT entity_id, COUNT(*), SUM(score) FROM t GROUP BY entity_id ORDER BY entity_id ASC`
		stmt, err := PrepareStatement(sql)
		if err != nil {
			t.Fatal(err)
		}
		defer stmt.Release()
		p, err := stmt.q.compiled()
		if err != nil {
			t.Fatal(err)
		}
		var ex Exec
		defer ex.Release()
		ex.Options.Workers = 1
		ex.Result.beginResultBudget(-1, -1)
		ex.Workspace.aggregateBudget.begin(defaultAggregateBytes)
		sc := ex.file.ensureColumnar()
		sc.setSchemaSidecars(schema)
		projCols := p.buildColumnarProjection(schema.Columns, sc)
		handled, err := p.tryRunFileColumnarGroupMultiAggJIT(&ex, snap, projCols, sc, ExecStats{})
		if err != nil || !handled {
			t.Fatalf("handled=%v err=%v", handled, err)
		}
		if ex.Result.RowCount != 12 {
			t.Fatalf("got %d groups, want 12", ex.Result.RowCount)
		}
		wantOrder := []string{
			makeTestUUID(0x0000000000000000, 0x0000000000000000),
			makeTestUUID(0x0000000000000000, 0x7fffffffffffffff),
			makeTestUUID(0x0000000000000000, 0x8000000000000000),
			makeTestUUID(0x0000000000000000, 0xffffffffffffffff),
			makeTestUUID(0x7fffffffffffffff, 0x0000000000000000),
			makeTestUUID(0x7fffffffffffffff, 0xffffffffffffffff),
			makeTestUUID(0x8000000000000000, 0x0000000000000000),
			makeTestUUID(0x8000000000000000, 0x7fffffffffffffff),
			makeTestUUID(0x8000000000000000, 0x8000000000000000),
			makeTestUUID(0xffffffffffffffff, 0x0000000000000000),
			makeTestUUID(0xffffffffffffffff, 0x7fffffffffffffff),
			makeTestUUID(0xffffffffffffffff, 0xffffffffffffffff),
		}
		for row := range 12 {
			got, ok := ex.Result.Columns[0].Cells[row].Text()
			if !ok || got != wantOrder[row] {
				t.Fatalf("row %d: got %q (ok=%v) want %q", row, got, ok, wantOrder[row])
			}
		}
		// Warm 0 allocs/op.
		prev := runtime.GOMAXPROCS(1)
		allocs := testing.AllocsPerRun(50, func() {
			ex.Result.fileData.reset()
			if h, e := p.tryRunFileColumnarGroupMultiAggJIT(&ex, snap, projCols, sc, ExecStats{}); !h || e != nil {
				t.Fatalf("warm: handled=%v err=%v", h, e)
			}
		})
		runtime.GOMAXPROCS(prev)
		if allocs != 0 {
			t.Fatalf("uuid GROUP BY expected 0 allocs/op warm, got %.2f", allocs)
		}
	})

	// 6b. UUID GROUP BY with WHERE predicate on the same UUID column + DESC order.
	t.Run("uuid_group_by_with_where_desc", func(t *testing.T) {
		sql := fmt.Sprintf(`SELECT entity_id, COUNT(*), SUM(score) FROM t WHERE entity_id >= '%s' GROUP BY entity_id ORDER BY entity_id DESC`, strings.ToUpper(u80))
		stmt, err := PrepareStatement(sql)
		if err != nil {
			t.Fatal(err)
		}
		defer stmt.Release()
		p, err := stmt.q.compiled()
		if err != nil {
			t.Fatal(err)
		}
		var ex Exec
		defer ex.Release()
		ex.Options.Workers = 1
		ex.Result.beginResultBudget(-1, -1)
		ex.Workspace.aggregateBudget.begin(defaultAggregateBytes)
		sc := ex.file.ensureColumnar()
		sc.setSchemaSidecars(schema)
		projCols := p.buildColumnarProjection(schema.Columns, sc)
		handled, err := p.tryRunFileColumnarGroupMultiAggJIT(&ex, snap, projCols, sc, ExecStats{})
		if err != nil || !handled {
			t.Fatalf("handled=%v err=%v", handled, err)
		}
		if ex.Result.RowCount != 6 {
			t.Fatalf("got %d groups, want 6", ex.Result.RowCount)
		}
		first, _ := ex.Result.Columns[0].Cells[0].Text()
		last, _ := ex.Result.Columns[0].Cells[5].Text()
		wantFirst := makeTestUUID(0xffffffffffffffff, 0xffffffffffffffff)
		if first != wantFirst || last != u80 {
			t.Fatalf("got first=%q last=%q want first=%q last=%q", first, last, wantFirst, u80)
		}
	})

	// 6c. Chunked LIMIT path (evalVCSDCachedWhereIndicesLimited) for tsMicros and UUID sidecars.
	t.Run("chunked_limit_indices_ts_and_uuid", func(t *testing.T) {
		for _, tc := range []struct {
			sql       string
			wantCount int
		}{
			{`SELECT COUNT(*) FROM t WHERE created_at >= '1969-12-31T23:59:59.500000Z' AND created_at <= '1970-01-01T00:00:00.000001Z'`, 1536},
			{fmt.Sprintf(`SELECT COUNT(*) FROM t WHERE entity_id >= '%s'`, u80), int(wantHiHalf)},
			{fmt.Sprintf(`SELECT COUNT(*) FROM t WHERE nullable_id >= '%s'`, u80), int(wantNullUUIDNotNull)},
		} {
			stmt, err := PrepareStatement(tc.sql)
			if err != nil {
				t.Fatal(err)
			}
			p, err := stmt.q.compiled()
			if err != nil {
				stmt.Release()
				t.Fatal(err)
			}
			var ex Exec
			sc := ex.file.ensureColumnar()
			sc.setSchemaSidecars(schema)
			projCols := p.buildColumnarProjection(schema.Columns, sc)
			got, ok := evalVCSDCachedWhereIndicesLimited(p, snap, projCols, sc, 4096, 100)
			if !ok || got != 100 {
				ex.Release()
				stmt.Release()
				t.Fatalf("%s limit=100: ok=%v got=%d want=100", tc.sql, ok, got)
			}
			gotAll, ok := evalVCSDCachedWhereIndicesLimited(p, snap, projCols, sc, 4096, 10000)
			ex.Release()
			stmt.Release()
			if !ok || gotAll != tc.wantCount {
				t.Fatalf("%s limit=10000: ok=%v got=%d want=%d", tc.sql, ok, gotAll, tc.wantCount)
			}
		}
	})

	// 7. Non-canonical column with timestamp-shaped literal stays exact string comparison.
	runFilterAggCount(`SELECT COUNT(*), SUM(score) FROM t WHERE raw_note = '2025-01-01T00:00:00.000000Z'`, 4095, true)
	// 8. Uppercase UUID literal matches canonical lowercase rows per RFC 4122.
	runFilterAggCount(fmt.Sprintf(`SELECT COUNT(*), SUM(score) FROM t WHERE entity_id = '%s'`, strings.ToUpper(u80)), wantMidEq, true)
}

func TestVCSDWave14PlainTextNoSpeculativeSidecars(t *testing.T) {
	dir := t.TempDir()
	f, err := os.OpenFile(filepath.Join(dir, "w14_text.vjc"), os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = f.Close() })
	tbl, err := durable.Create(f, durable.Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = tbl.Close() })

	specs := []columnbatch.ColSpec{
		{Name: "id", Type: columnbatch.TypeInt64},
		{Name: "ts_text", Type: columnbatch.TypeBytes},
		{Name: "uuid_text", Type: columnbatch.TypeBytes},
	}
	tsRows := []string{
		"1970-01-01T00:00:00.000000Z",
		"1970-01-01T01:00:00.000000+01:00",
		"1969-12-31T23:00:00.000000-01:00",
		"1970-01-01T00:00:00.000000Z",
	}
	uuidRows := []string{
		"550E8400-E29B-41D4-A716-446655440000",
		"550e8400-e29b-41d4-a716-446655440000",
		"550E8400-E29B-41D4-A716-446655440000",
		"550e8400-e29b-41d4-a716-446655440000",
	}
	b := columnbatch.GetBatch()
	defer columnbatch.PutBatch(b)
	b.ResetSchema(specs...)
	keys := make([][]byte, len(tsRows))
	for i := range tsRows {
		kb := make([]byte, 8)
		binary.BigEndian.PutUint64(kb, uint64(i))
		keys[i] = kb
		b.Cols[0].AppendInt64(int64(i + 1))
		b.Cols[1].AppendBytes([]byte(tsRows[i]))
		b.Cols[2].AppendBytes([]byte(uuidRows[i]))
	}
	b.Rows = len(tsRows)
	if err := tbl.PutColumnarBatches(keys, []*columnbatch.Batch{b}); err != nil {
		t.Fatal(err)
	}
	snap, err := tbl.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = snap.Close() })

	// Populate a reused Exec with typed sidecars first to prove no leak across executions.
	typedSchema := &ColumnarSchema{
		Columns:  []string{"id", "ts_text", "uuid_text"},
		Types:    []columnbatch.ColType{columnbatch.TypeInt64, columnbatch.TypeBytes, columnbatch.TypeBytes},
		Sidecars: []ColumnarSidecarKind{ColumnarSidecarNone, ColumnarSidecarTimestamp, ColumnarSidecarUUID},
	}
	plainSchema := &ColumnarSchema{
		Columns: []string{"id", "ts_text", "uuid_text"},
		Types:   []columnbatch.ColType{columnbatch.TypeInt64, columnbatch.TypeBytes, columnbatch.TypeBytes},
	}

	var ex Exec
	defer ex.Release()
	ex.Options.Workers = 1

	runSQL := func(schema *ColumnarSchema, sql string) *Result {
		t.Helper()
		stmt, err := PrepareStatement(sql)
		if err != nil {
			t.Fatalf("PrepareStatement(%q): %v", sql, err)
		}
		defer stmt.Release()
		if _, err := stmt.RunInto(&ex, FromFileColumnar(snap, schema), nil); err != nil {
			t.Fatalf("RunInto(%q): %v", sql, err)
		}
		return &ex.Result
	}

	// Warm Exec with typed schema: offsets fold (all 4 equal epoch) and UUIDs fold (all 4 equal).
	if r := runSQL(typedSchema, `SELECT COUNT(*) FROM t WHERE ts_text = '1970-01-01T00:00:00.000000Z'`); r.RowCount != 1 {
		t.Fatalf("typed ts rowcount = %d", r.RowCount)
	} else if got, _ := r.Columns[0].Cells[0].Int64(); got != 4 {
		t.Fatalf("typed ts count = %d, want 4", got)
	}
	if r := runSQL(typedSchema, `SELECT COUNT(*) FROM t WHERE uuid_text = '550e8400-e29b-41d4-a716-446655440000'`); r.RowCount != 1 {
		t.Fatalf("typed uuid rowcount = %d", r.RowCount)
	} else if got, _ := r.Columns[0].Cells[0].Int64(); got != 4 {
		t.Fatalf("typed uuid count = %d, want 4", got)
	}

	// Reuse the same Exec with plain TEXT schema (Sidecars == nil): raw byte equality only!
	if r := runSQL(plainSchema, `SELECT COUNT(*) FROM t WHERE ts_text = '1970-01-01T00:00:00.000000Z'`); r.RowCount != 1 {
		t.Fatalf("plain ts rowcount = %d", r.RowCount)
	} else if got, _ := r.Columns[0].Cells[0].Int64(); got != 2 {
		t.Fatalf("plain ts folded offsets: got %d, want 2", got)
	}
	if r := runSQL(plainSchema, `SELECT COUNT(*) FROM t WHERE uuid_text = '550e8400-e29b-41d4-a716-446655440000'`); r.RowCount != 1 {
		t.Fatalf("plain uuid rowcount = %d", r.RowCount)
	} else if got, _ := r.Columns[0].Cells[0].Int64(); got != 2 {
		t.Fatalf("plain uuid folded casing: got %d, want 2", got)
	}
	if r := runSQL(plainSchema, `SELECT uuid_text, COUNT(*) FROM t GROUP BY uuid_text ORDER BY uuid_text ASC`); r.RowCount != 2 {
		t.Fatalf("plain uuid GROUP BY collapsed casing: got %d groups, want 2", r.RowCount)
	} else {
		g0, _ := r.Columns[0].Cells[0].Text()
		g1, _ := r.Columns[0].Cells[1].Text()
		if g0 != "550E8400-E29B-41D4-A716-446655440000" || g1 != "550e8400-e29b-41d4-a716-446655440000" {
			t.Fatalf("plain uuid GROUP BY altered casing: got %q, %q", g0, g1)
		}
	}

	// Verify direct bindVCSDCachedGroupCols also refuses speculative UUID sidecar without schema permission.
	stmt, err := PrepareStatement(`SELECT uuid_text, COUNT(*) FROM t GROUP BY uuid_text ORDER BY uuid_text ASC`)
	if err != nil {
		t.Fatal(err)
	}
	defer stmt.Release()
	p, err := stmt.q.compiled()
	if err != nil {
		t.Fatal(err)
	}
	sc := ex.file.ensureColumnar()
	sc.setSchemaSidecars(plainSchema)
	projCols := p.buildColumnarProjection(plainSchema.Columns, sc)
	if handled, err := p.tryRunFileColumnarGroupMultiAggJIT(&ex, snap, projCols, sc, ExecStats{}); err != nil {
		t.Fatal(err)
	} else if handled {
		if ex.Result.RowCount != 2 {
			t.Fatalf("plain direct JIT uuid GROUP BY collapsed casing: got %d, want 2", ex.Result.RowCount)
		}
		g0, _ := ex.Result.Columns[0].Cells[0].Text()
		g1, _ := ex.Result.Columns[0].Cells[1].Text()
		if g0 != "550E8400-E29B-41D4-A716-446655440000" || g1 != "550e8400-e29b-41d4-a716-446655440000" {
			t.Fatalf("plain direct JIT uuid GROUP BY altered casing: got %q, %q", g0, g1)
		}
	}
}

func BenchmarkVCSDWave14TemporalUUID(b *testing.B) {
	snap, schema := buildWave14TemporalUUIDSnapshot(b, 65536)
	u7f := makeTestUUID(0x7fffffffffffffff, 0xffffffffffffffff)
	cases := []struct {
		name  string
		sql   string
		group bool
	}{
		{
			name: "ts_between",
			sql:  `SELECT COUNT(*), SUM(score) FROM t WHERE created_at >= '1969-12-31T23:59:59.500000Z' AND created_at <= '2025-01-01T00:00:00.000001Z'`,
		},
		{
			name: "date_range",
			sql:  `SELECT COUNT(*), SUM(score) FROM t WHERE event_date >= '1969-12-30' AND event_date <= '2024-02-29'`,
		},
		{
			name: "uuid_range_gt",
			sql:  fmt.Sprintf(`SELECT COUNT(*), SUM(score) FROM t WHERE entity_id > '%s'`, u7f),
		},
		{
			name:  "uuid_group_by",
			sql:   `SELECT entity_id, COUNT(*), SUM(score) FROM t GROUP BY entity_id ORDER BY entity_id ASC`,
			group: true,
		},
	}
	for _, tc := range cases {
		stmt, err := PrepareStatement(tc.sql)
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
		ex.Workspace.aggregateBudget.begin(defaultAggregateBytes)
		sc := ex.file.ensureColumnar()
		sc.setSchemaSidecars(schema)
		projCols := p.buildColumnarProjection(schema.Columns, sc)
		if tc.group {
			if handled, err := p.tryRunFileColumnarGroupMultiAggJIT(&ex, snap, projCols, sc, ExecStats{}); !handled || err != nil {
				b.Fatalf("%s warmup: handled=%v err=%v", tc.name, handled, err)
			}
			b.Run(tc.name+"/JIT", func(b *testing.B) {
				b.ReportAllocs()
				b.ResetTimer()
				for range b.N {
					ex.Result.fileData.reset()
					if handled, err := p.tryRunFileColumnarGroupMultiAggJIT(&ex, snap, projCols, sc, ExecStats{}); !handled || err != nil {
						b.Fatalf("run: handled=%v err=%v", handled, err)
					}
				}
			})
		} else {
			if handled, err := p.tryRunFileColumnarFilterAggJIT(&ex, snap, projCols, sc, ExecStats{}); !handled || err != nil {
				b.Fatalf("%s warmup: handled=%v err=%v", tc.name, handled, err)
			}
			b.Run(tc.name+"/JIT", func(b *testing.B) {
				b.ReportAllocs()
				b.ResetTimer()
				for range b.N {
					ex.Result.fileData.reset()
					if handled, err := p.tryRunFileColumnarFilterAggJIT(&ex, snap, projCols, sc, ExecStats{}); !handled || err != nil {
						b.Fatalf("run: handled=%v err=%v", handled, err)
					}
				}
			})
		}
		b.Run(tc.name+"/Fallback", func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				ex.Result.fileData.reset()
				if err := p.runFileColumnarFallback(&ex, snap, sc, ExecStats{Workers: 1}); err != nil {
					b.Fatalf("fallback: %v", err)
				}
			}
		})
	}
}
