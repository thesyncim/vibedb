package query

import (
	"encoding/binary"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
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
		if allocs != 0 {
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
