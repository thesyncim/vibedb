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

func buildWave13VCSBSnapshot(t testing.TB, rows int, nonASCII bool) (*durable.Snapshot, *ColumnarSchema) {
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

func TestVCSBWave13ASCII8ColsLargeInDistinctAndZeroAllocs(t *testing.T) {
	asciiSnap, schema := buildWave13VCSBSnapshot(t, 4096, false)
	utf8Snap, _ := buildWave13VCSBSnapshot(t, 4096, true)

	// 1. Verify allASCII tracking on vcsbCachedCol (including out-of-line UTF-8).
	colA, _, _, _, ok := lookupVCSBCachedCols(asciiSnap, 4, -1)
	if !ok {
		t.Fatal("lookup ascii c0 failed")
	}
	defer colA.release()
	if !colA.allASCII {
		t.Fatal("expected ascii c0 allASCII=true")
	}
	colU, _, _, _, ok := lookupVCSBCachedCols(utf8Snap, 4, -1)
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
	// NOT (x IN (..., NULL)) to empty predOr before reaching VCSB JIT).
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

func BenchmarkVCSBWave13Ops(b *testing.B) {
	snap, schema := buildWave13VCSBSnapshot(b, 65536, false)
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
