package query

import (
	"encoding/binary"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/thesyncim/vibecodec/columnbatch"
	"github.com/thesyncim/vibedb/store/durable"
)

type dictGroupTestRow struct {
	id     int64
	s1     string
	s1Null bool
	s2     string
	s2Null bool
	dept   int64
	v1     int64
	v1Null bool
	f1     float64
	f1Null bool
	f2     float64
}

func buildDictGroupSnapshot(t testing.TB, rows int, gen func(i int) dictGroupTestRow) (*durable.Snapshot, *ColumnarSchema) {
	t.Helper()
	dir := t.TempDir()
	f, err := os.OpenFile(filepath.Join(dir, "dg.vjc"), os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(func() { _ = f.Close() })
	tbl, err := durable.Create(f, durable.Options{})
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	t.Cleanup(func() { _ = tbl.Close() })

	specs := []columnbatch.ColSpec{
		{Name: "id", Type: columnbatch.TypeInt64},
		{Name: "s1", Type: columnbatch.TypeBytes},
		{Name: "s2", Type: columnbatch.TypeBytes},
		{Name: "dept", Type: columnbatch.TypeInt64},
		{Name: "v1", Type: columnbatch.TypeInt64},
		{Name: "f1", Type: columnbatch.TypeFloat64},
		{Name: "f2", Type: columnbatch.TypeFloat64},
	}
	const chunk = 2048
	b := columnbatch.GetBatch()
	defer columnbatch.PutBatch(b)
	keysBuf := make([]byte, chunk*8)
	keys := make([][]byte, chunk)
	for start := 0; start < rows; start += chunk {
		end := min(start+chunk, rows)
		n := end - start
		b.ResetSchema(specs...)
		keys = keys[:n]
		for i := range n {
			rw := gen(start + i)
			kb := keysBuf[i*8 : i*8+8]
			binary.BigEndian.PutUint64(kb, uint64(start+i))
			keys[i] = kb
			b.Cols[0].AppendInt64(rw.id)
			if rw.s1Null {
				b.Cols[1].AppendNull()
			} else {
				b.Cols[1].AppendBytes([]byte(rw.s1))
			}
			if rw.s2Null {
				b.Cols[2].AppendNull()
			} else {
				b.Cols[2].AppendBytes([]byte(rw.s2))
			}
			b.Cols[3].AppendInt64(rw.dept)
			if rw.v1Null {
				b.Cols[4].AppendNull()
			} else {
				b.Cols[4].AppendInt64(rw.v1)
			}
			if rw.f1Null {
				b.Cols[5].AppendNull()
			} else {
				b.Cols[5].AppendFloat64(rw.f1)
			}
			b.Cols[6].AppendFloat64(rw.f2)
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
	schema := &ColumnarSchema{
		Columns: []string{"id", "s1", "s2", "dept", "v1", "f1", "f2"},
	}
	return snap, schema
}

func runGroupJITDirect(t *testing.T, stmt *Statement, snap *durable.Snapshot, schema *ColumnarSchema) (bool, *Exec) {
	t.Helper()
	p, err := stmt.q.compiled()
	if err != nil {
		t.Fatal(err)
	}
	ex := &Exec{}
	ex.Options.Workers = 1
	ex.Result.beginResultBudget(-1, -1)
	ex.Workspace.aggregateBudget.begin(defaultAggregateBytes)
	var sc fileColumnarScratch
	projCols := p.buildColumnarProjection(schema.Columns, &sc)
	handled, err := p.tryRunFileColumnarGroupMultiAggJIT(ex, snap, projCols, &sc, ExecStats{})
	if err != nil {
		ex.Release()
		t.Fatalf("tryRunFileColumnarGroupMultiAggJIT: %v", err)
	}
	if !handled {
		ex.Release()
		return false, nil
	}
	return true, ex
}

func genDictMixedRow(i int) dictGroupTestRow {
	s1Vals := []string{
		"",
		"a",
		"ab",
		"open",
		"closed",
		"exactly12byt", // exactly StringView16MaxInline (12B)
		"pending_review_ool",
		"cancelled_by_customer_ool",
		"refund_in_progress_utf8_é",
		"shipped",
		"delivered_long_status_code",
		"archived",
	}
	s2Vals := []string{"US", "DE", "JP", "GB", "region_apac_ool", "region_emea_ool"}
	s1 := s1Vals[i%len(s1Vals)]
	s2 := s2Vals[(i/3)%len(s2Vals)]
	// Leave one group all-NULL for v1 and f1 to test NULLS FIRST / NULLS LAST.
	allNull := s1 == "archived"
	return dictGroupTestRow{
		id:     int64(i),
		s1:     s1,
		s2:     s2,
		dept:   int64(i%7 - 2),
		v1:     int64((i%97)-40) * 3,
		v1Null: allNull || i%13 == 0,
		f1:     float64((i%53)-20) * 0.25,
		f1Null: allNull || i%17 == 0,
		f2:     float64(i%100) - 50.0,
	}
}

func TestFileColumnarGroupDictStringJITParity(t *testing.T) {
	mainSnap, mainSchema := buildDictGroupSnapshot(t, 12_000, genDictMixedRow)
	highDictSnap, highDictSchema := buildDictGroupSnapshot(t, 4_000, func(i int) dictGroupTestRow {
		rw := genDictMixedRow(i)
		k := i % 1500
		if k%2 == 0 {
			rw.s1 = fmt.Sprintf("k_%04d", k) // inline
		} else {
			rw.s1 = fmt.Sprintf("long_key_ool_%04d", k) // out-of-line >12B
		}
		return rw
	})
	avgTieSnap, avgTieSchema := buildDictGroupSnapshot(t, 600, func(i int) dictGroupTestRow {
		// Groups with close int64 ratios to verify exact cross-multiplication.
		g := i % 6
		names := []string{"g0", "g1", "g2", "g3", "g4", "g5"}
		vals := []int64{10, 10, 10, 11, -10, -11}
		return dictGroupTestRow{
			id:     int64(i),
			s1:     names[g],
			s2:     "r",
			dept:   int64(g),
			v1:     vals[g] + int64(i%3-1),
			v1Null: g == 5,
			f1:     float64(vals[g]) * 0.5,
			f1Null: g == 5,
			f2:     1.0,
		}
	})

	cases := []struct {
		name   string
		snap   *durable.Snapshot
		schema *ColumnarSchema
		sql    string
	}{
		{
			name:   "dense_1col_str_all_aggs",
			snap:   mainSnap,
			schema: mainSchema,
			sql:    `SELECT s1, COUNT(*), COUNT(v1), SUM(v1), AVG(v1), MIN(v1), MAX(v1), SUM(f1), AVG(f1) FROM t GROUP BY s1 ORDER BY s1 ASC`,
		},
		{
			name:   "dense_1col_str_desc_filtered",
			snap:   mainSnap,
			schema: mainSchema,
			sql:    `SELECT s1, COUNT(*), SUM(v1), MIN(f1), MAX(f1) FROM t WHERE f2 > 0.0 GROUP BY s1 ORDER BY s1 DESC`,
		},
		{
			name:   "dense_1col_str_count_star_only",
			snap:   mainSnap,
			schema: mainSchema,
			sql:    `SELECT s1, COUNT(*) FROM t GROUP BY s1 ORDER BY s1 ASC`,
		},
		{
			name:   "hash_1col_str_over_1024",
			snap:   highDictSnap,
			schema: highDictSchema,
			sql:    `SELECT s1, COUNT(*), SUM(v1), AVG(f1) FROM t WHERE f2 >= -10.0 GROUP BY s1 ORDER BY s1 ASC`,
		},
		{
			name:   "hash_2col_str_str",
			snap:   mainSnap,
			schema: mainSchema,
			sql:    `SELECT s1, s2, COUNT(*), SUM(v1), MIN(v1), MAX(v1) FROM t WHERE f2 > -5.0 GROUP BY s1, s2 ORDER BY s1 ASC, s2 DESC`,
		},
		{
			name:   "hash_2col_str_int",
			snap:   mainSnap,
			schema: mainSchema,
			sql:    `SELECT s1, dept, COUNT(*), SUM(v1), AVG(v1) FROM t GROUP BY s1, dept ORDER BY s1 ASC, dept ASC`,
		},
		{
			name:   "hash_2col_int_str",
			snap:   mainSnap,
			schema: mainSchema,
			sql:    `SELECT dept, s2, COUNT(*), SUM(v1), SUM(f1) FROM t GROUP BY dept, s2 ORDER BY dept DESC, s2 ASC`,
		},
		{
			name:   "postorder_sum_desc_limit_offset",
			snap:   mainSnap,
			schema: mainSchema,
			sql:    `SELECT s1, SUM(v1) AS s, COUNT(*) AS c FROM t GROUP BY s1 ORDER BY SUM(v1) DESC, s1 ASC LIMIT 6 OFFSET 2`,
		},
		{
			name:   "postorder_avg_asc_exact_ratio",
			snap:   avgTieSnap,
			schema: avgTieSchema,
			sql:    `SELECT s1, AVG(v1) AS a, COUNT(*) AS c FROM t GROUP BY s1 ORDER BY AVG(v1) ASC, s1 ASC`,
		},
		{
			name:   "postorder_avg_f64_desc",
			snap:   mainSnap,
			schema: mainSchema,
			sql:    `SELECT s1, AVG(f1), COUNT(*) FROM t GROUP BY s1 ORDER BY AVG(f1) DESC, s1 ASC`,
		},
		{
			name:   "postorder_count_desc_key_asc",
			snap:   mainSnap,
			schema: mainSchema,
			sql:    `SELECT s1, s2, COUNT(*), SUM(v1) FROM t GROUP BY s1, s2 ORDER BY COUNT(*) DESC, s1 ASC, s2 ASC LIMIT 10`,
		},
		{
			name:   "postorder_nulls_first_desc",
			snap:   mainSnap,
			schema: mainSchema,
			sql:    `SELECT s1, SUM(v1), COUNT(*) FROM t GROUP BY s1 ORDER BY SUM(v1) DESC NULLS FIRST, s1 ASC`,
		},
		{
			name:   "postorder_nulls_last_desc",
			snap:   mainSnap,
			schema: mainSchema,
			sql:    `SELECT s1, SUM(v1), COUNT(*) FROM t GROUP BY s1 ORDER BY SUM(v1) DESC NULLS LAST, s1 ASC`,
		},
		{
			name:   "postorder_nulls_first_asc",
			snap:   mainSnap,
			schema: mainSchema,
			sql:    `SELECT s1, MIN(f1), MAX(f1) FROM t GROUP BY s1 ORDER BY MIN(f1) ASC NULLS FIRST, s1 ASC`,
		},
		{
			name:   "postorder_nulls_last_asc",
			snap:   mainSnap,
			schema: mainSchema,
			sql:    `SELECT s1, MAX(v1) FROM t GROUP BY s1 ORDER BY MAX(v1) ASC NULLS LAST, s1 ASC`,
		},
		{
			name:   "postorder_limit_0",
			snap:   mainSnap,
			schema: mainSchema,
			sql:    `SELECT s1, SUM(v1) AS s FROM t GROUP BY s1 ORDER BY SUM(v1) DESC LIMIT 0`,
		},
		{
			name:   "postorder_offset_ge_groups",
			snap:   mainSnap,
			schema: mainSchema,
			sql:    `SELECT s1, SUM(v1) AS s FROM t GROUP BY s1 ORDER BY SUM(v1) DESC LIMIT 5 OFFSET 100`,
		},
		{
			name:   "postorder_zero_match_where",
			snap:   mainSnap,
			schema: mainSchema,
			sql:    `SELECT s1, SUM(v1) AS s FROM t WHERE f2 > 999999.0 GROUP BY s1 ORDER BY SUM(v1) DESC LIMIT 5`,
		},
		{
			name:   "int64_key_postorder_sum_desc_limit",
			snap:   mainSnap,
			schema: mainSchema,
			sql:    `SELECT dept, SUM(v1), COUNT(*) FROM t WHERE f2 > 0.0 GROUP BY dept ORDER BY SUM(v1) DESC, dept ASC LIMIT 4 OFFSET 1`,
		},
		{
			name:   "hash_1col_str_postorder_sum_desc_limit10",
			snap:   highDictSnap,
			schema: highDictSchema,
			sql:    `SELECT s1, SUM(v1), COUNT(*) FROM t GROUP BY s1 ORDER BY SUM(v1) DESC, s1 ASC LIMIT 10 OFFSET 3`,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			stmt, err := PrepareStatement(tc.sql)
			if err != nil {
				t.Fatalf("PrepareStatement: %v", err)
			}
			defer stmt.Release()

			want := runScalarGroupAgg(t, tc.snap, tc.schema, tc.sql)
			defer want.Release()
			handled, got := runGroupJITDirect(t, stmt, tc.snap, tc.schema)
			if !handled {
				t.Fatalf("expected JIT to handle query %q", tc.sql)
			}
			defer got.Release()
			if len(got.Result.Columns) != len(want.Result.Columns) {
				t.Fatalf("col count mismatch: got=%d want=%d", len(got.Result.Columns), len(want.Result.Columns))
			}
			for i := range want.Result.Columns {
				if got.Result.Columns[i].Header != want.Result.Columns[i].Header {
					t.Fatalf("header[%d] mismatch: got=%q want=%q", i, got.Result.Columns[i].Header, want.Result.Columns[i].Header)
				}
			}
			assertResultsMatch(t, tc.sql+" (direct)", &got.Result, &want.Result)

			// Verify end-to-end Statement.RunInto matches fallback identically (including warm repeat).
			var ex Exec
			defer ex.Release()
			ex.Options.Workers = 1
			src := FromFileColumnar(tc.snap, tc.schema)
			for range 2 {
				if _, err := stmt.RunInto(&ex, src, nil); err != nil {
					t.Fatalf("RunInto: %v", err)
				}
				assertResultsMatch(t, tc.sql+" (e2e)", &ex.Result, &want.Result)
			}
		})
	}
}

func TestFileColumnarGroupDictStringJITFallbacks(t *testing.T) {
	// 1. High-cardinality string column exceeding vcsdGroupDictMaxDistinct (65536).
	highCardSnap, highCardSchema := buildDictGroupSnapshot(t, vcsdGroupDictMaxDistinct+1, func(i int) dictGroupTestRow {
		return dictGroupTestRow{
			id:   int64(i),
			s1:   fmt.Sprintf("u%06d", i),
			s2:   "x",
			dept: int64(i % 4),
			v1:   int64(i),
			f1:   1.0,
			f2:   1.0,
		}
	})
	// 2. NULL string group key.
	nullKeySnap, nullKeySchema := buildDictGroupSnapshot(t, 200, func(i int) dictGroupTestRow {
		rw := genDictMixedRow(i)
		if i == 17 {
			rw.s1Null = true
		}
		if i == 23 {
			rw.s2Null = true
		}
		return rw
	})
	// 3. Overflow / Inf / NaN.
	ovfSnap, ovfSchema := buildDictGroupSnapshot(t, 16, func(i int) dictGroupTestRow {
		return dictGroupTestRow{id: int64(i), s1: "ovf", s2: "a", v1: math.MaxInt64 / 2, f1: 1.0, f2: 1.0}
	})
	infSnap, infSchema := buildDictGroupSnapshot(t, 16, func(i int) dictGroupTestRow {
		return dictGroupTestRow{id: int64(i), s1: "inf", s2: "a", v1: 1, f1: math.MaxFloat64, f2: 1.0}
	})
	nanSnap, nanSchema := buildDictGroupSnapshot(t, 16, func(i int) dictGroupTestRow {
		f1 := 1.0
		if i == 3 {
			f1 = math.NaN()
		}
		return dictGroupTestRow{id: int64(i), s1: "nan", s2: "a", v1: 1, f1: f1, f2: 1.0}
	})
	// 4. Empty table.
	emptySnap, emptySchema := buildDictGroupSnapshot(t, 0, genDictMixedRow)

	cases := []struct {
		name   string
		snap   *durable.Snapshot
		schema *ColumnarSchema
		sql    string
	}{
		{"high_card_over_65536", highCardSnap, highCardSchema, `SELECT s1, COUNT(*), SUM(v1) FROM t GROUP BY s1`},
		{"null_s1_group_key", nullKeySnap, nullKeySchema, `SELECT s1, COUNT(*), SUM(v1) FROM t GROUP BY s1 ORDER BY s1`},
		{"null_s2_group_key", nullKeySnap, nullKeySchema, `SELECT s1, s2, COUNT(*), SUM(v1) FROM t GROUP BY s1, s2`},
		{"where_on_dict_group_col", nullKeySnap, nullKeySchema, `SELECT s2, COUNT(*), SUM(v1) FROM t WHERE s2 = 'US' GROUP BY s2`},
		{"i64_sum_overflow", ovfSnap, ovfSchema, `SELECT s1, SUM(v1) FROM t GROUP BY s1 ORDER BY SUM(v1) DESC`},
		{"f64_sum_inf_overflow", infSnap, infSchema, `SELECT s1, SUM(f1) FROM t GROUP BY s1 ORDER BY SUM(f1) DESC`},
		{"f64_nan_fallback", nanSnap, nanSchema, `SELECT s1, SUM(f1) FROM t GROUP BY s1 ORDER BY SUM(f1) DESC`},
		{"empty_table", emptySnap, emptySchema, `SELECT s1, SUM(v1) FROM t GROUP BY s1 ORDER BY SUM(v1) DESC LIMIT 5`},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			stmt, err := PrepareStatement(tc.sql)
			if err != nil {
				t.Fatalf("PrepareStatement: %v", err)
			}
			defer stmt.Release()

			handled, got := runGroupJITDirect(t, stmt, tc.snap, tc.schema)
			if got != nil {
				got.Release()
			}
			if handled {
				t.Fatalf("expected JIT fallback (handled=false) for %s", tc.name)
			}
			// End-to-end execution must succeed cleanly via fallback.
			var ex Exec
			defer ex.Release()
			src := FromFileColumnar(tc.snap, tc.schema)
			if _, err := stmt.RunInto(&ex, src, nil); err != nil {
				t.Fatalf("end-to-end RunInto: %v", err)
			}
		})
	}
}

func TestVCSDLazyDictBuildAndConcurrency(t *testing.T) {
	snap, _ := buildDictGroupSnapshot(t, 4_000, genDictMixedRow)
	// Lookup physical col 1 (s1). Dict must NOT be built yet.
	c, _, _, _, ok := lookupVCSDCachedCols(snap, 1, -1)
	if !ok {
		t.Fatal("lookupVCSDCachedCols failed")
	}
	defer c.release()
	if c.dictOK || c.dictTooHigh || c.dictCodes != nil || c.dictViews != nil {
		t.Fatalf("dictionary must be lazy and unbuilt before first GROUP BY")
	}

	var wg sync.WaitGroup
	errs := make(chan error, 8)
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			codes, views, dok := c.ensureGroupDict()
			if !dok || len(codes) != 4_000 || len(views) != 12 {
				errs <- fmt.Errorf("unexpected dict: ok=%v codes=%d views=%d", dok, len(codes), len(views))
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
}

func BenchmarkFileColumnarGroupDictStringJIT(b *testing.B) {
	snap, schema := buildDictGroupSnapshot(b, 100_000, genDictMixedRow)
	cases := []struct {
		name string
		sql  string
	}{
		{
			name: "dense_1col_str",
			sql:  `SELECT s1, COUNT(*), SUM(v1), MIN(v1), MAX(v1), SUM(f1), AVG(f1) FROM t WHERE f2 > 0.0 GROUP BY s1 ORDER BY s1 ASC`,
		},
		{
			name: "hash_2col_str_str",
			sql:  `SELECT s1, s2, COUNT(*), SUM(v1), MIN(v1), MAX(v1), SUM(f1), AVG(f1) FROM t WHERE f2 > 0.0 GROUP BY s1, s2 ORDER BY s1 ASC, s2 ASC`,
		},
		{
			name: "dense_1col_str_order_sum_desc_limit10",
			sql:  `SELECT s1, SUM(v1), COUNT(*) FROM t WHERE f2 > 0.0 GROUP BY s1 ORDER BY SUM(v1) DESC, s1 ASC LIMIT 10`,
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
		src := FromFileColumnar(snap, schema)
		var ex Exec
		defer ex.Release()
		ex.Options.Workers = 1
		if _, err := stmt.RunInto(&ex, src, nil); err != nil {
			b.Fatal(err)
		}
		b.Run(fmt.Sprintf("%s/JIT", tc.name), func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				if _, err := stmt.RunInto(&ex, src, nil); err != nil {
					b.Fatal(err)
				}
			}
		})
		b.Run(fmt.Sprintf("%s/ScalarGroup", tc.name), func(b *testing.B) {
			b.ReportAllocs()
			var sc fileColumnarScratch
			projCols := p.buildColumnarProjection(schema.Columns, &sc)
			b.ResetTimer()
			for range b.N {
				sc.groups.reset()
				err := snap.ScanColumnarInto(projCols, &sc.batch, func(bt *columnbatch.Batch) error {
					return p.processColumnarGroupBatch(&sc, bt, &sc.groups, p.where, &sc.pred, nil, &sc.hashes, &sc.aggOps)
				})
				if err != nil {
					b.Fatal(err)
				}
				if _, err := p.materializeColumnarGroups(&ex, &sc); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
