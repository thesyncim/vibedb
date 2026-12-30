package query

import (
	"encoding/binary"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"testing"

	"github.com/thesyncim/vibecodec/columnbatch"
	"github.com/thesyncim/vibedb/store/durable"
)

type multiAggTestRow struct {
	id     int64
	k1     int64
	k2     int64
	k1Null bool
	k2Null bool
	v1     int64
	v1Null bool
	v2     int64
	v2Null bool
	f1     float64
	f1Null bool
	f2     float64
	f2Null bool
	f3     float64
	f3Null bool
	k3     int64
	k4     int64
}

func buildMultiAggSnapshot(t testing.TB, rows int, gen func(i int) multiAggTestRow) (*durable.Snapshot, *ColumnarSchema) {
	t.Helper()
	dir := t.TempDir()
	f, err := os.OpenFile(filepath.Join(dir, "ma.vjc"), os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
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
		{Name: "k1", Type: columnbatch.TypeInt64},
		{Name: "k2", Type: columnbatch.TypeInt64},
		{Name: "v1", Type: columnbatch.TypeInt64},
		{Name: "v2", Type: columnbatch.TypeInt64},
		{Name: "f1", Type: columnbatch.TypeFloat64},
		{Name: "f2", Type: columnbatch.TypeFloat64},
		{Name: "f3", Type: columnbatch.TypeFloat64},
		{Name: "k3", Type: columnbatch.TypeInt64},
		{Name: "k4", Type: columnbatch.TypeInt64},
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
			if rw.k1Null {
				b.Cols[1].AppendNull()
			} else {
				b.Cols[1].AppendInt64(rw.k1)
			}
			if rw.k2Null {
				b.Cols[2].AppendNull()
			} else {
				b.Cols[2].AppendInt64(rw.k2)
			}
			if rw.v1Null {
				b.Cols[3].AppendNull()
			} else {
				b.Cols[3].AppendInt64(rw.v1)
			}
			if rw.v2Null {
				b.Cols[4].AppendNull()
			} else {
				b.Cols[4].AppendInt64(rw.v2)
			}
			if rw.f1Null {
				b.Cols[5].AppendNull()
			} else {
				b.Cols[5].AppendFloat64(rw.f1)
			}
			if rw.f2Null {
				b.Cols[6].AppendNull()
			} else {
				b.Cols[6].AppendFloat64(rw.f2)
			}
			if rw.f3Null {
				b.Cols[7].AppendNull()
			} else {
				b.Cols[7].AppendFloat64(rw.f3)
			}
			b.Cols[8].AppendInt64(rw.k3)
			b.Cols[9].AppendInt64(rw.k4)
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
		Columns: []string{"id", "k1", "k2", "v1", "v2", "f1", "f2", "f3", "k3", "k4"},
	}
	return snap, schema
}

func runScalarSingleRowAgg(t *testing.T, snap *durable.Snapshot, schema *ColumnarSchema, sql string) *Exec {
	t.Helper()
	stmt, err := PrepareStatement(sql)
	if err != nil {
		t.Fatalf("PrepareStatement(%q): %v", sql, err)
	}
	defer stmt.Release()
	p, err := stmt.q.compiled()
	if err != nil {
		t.Fatalf("compiled(%q): %v", sql, err)
	}
	ex := &Exec{}
	ex.Result.beginResultBudget(-1, -1)
	ex.Workspace.aggregateBudget.begin(defaultAggregateBytes)
	var sc fileColumnarScratch
	projCols := p.buildColumnarProjection(schema.Columns, &sc)
	sc.aggs = p.resetColumnarAggs(sc.aggs)
	err = snap.ScanColumnarInto(projCols, &sc.batch, func(b *columnbatch.Batch) error {
		sel, active, err := p.where.filterColumnar(b, sc.valToBatch, nil, &sc.pred)
		if err != nil || active == 0 {
			return err
		}
		for ci, pc := range p.columns {
			st := &sc.aggs[ci]
			switch pc.agg {
			case aggCount:
				if pc.value < 0 {
					st.count += int64(active)
				} else if slot := sc.valToBatch[pc.value]; slot >= 0 {
					st.count += columnbatch.CountNonNull(&b.Cols[slot], sel)
				}
			case aggSum, aggAvg, aggMin, aggMax:
				if slot := sc.numToBatch[pc.num]; slot >= 0 && !st.accumulateBatch(&b.Cols[slot], sel) {
					return errColumnarNeedFallback
				}
			}
		}
		return nil
	})
	if err != nil {
		t.Fatalf("scalar scan(%q): %v", sql, err)
	}
	if err := p.emitColumnarAggs(ex, sc.aggs); err != nil {
		t.Fatalf("emitColumnarAggs(%q): %v", sql, err)
	}
	return ex
}

func runScalarGroupAgg(t *testing.T, snap *durable.Snapshot, schema *ColumnarSchema, sql string) *Exec {
	t.Helper()
	stmt, err := PrepareStatement(sql)
	if err != nil {
		t.Fatalf("PrepareStatement(%q): %v", sql, err)
	}
	defer stmt.Release()
	p, err := stmt.q.compiled()
	if err != nil {
		t.Fatalf("compiled(%q): %v", sql, err)
	}
	ex := &Exec{}
	ex.Result.beginResultBudget(-1, -1)
	ex.Workspace.aggregateBudget.begin(defaultAggregateBytes)
	var sc fileColumnarScratch
	projCols := p.buildColumnarProjection(schema.Columns, &sc)
	sc.groups.reset()
	err = snap.ScanColumnarInto(projCols, &sc.batch, func(b *columnbatch.Batch) error {
		return p.processColumnarGroupBatch(&sc, b, &sc.groups, p.where, &sc.pred, nil, &sc.hashes, &sc.aggOps)
	})
	if err != nil {
		t.Fatalf("scalar group scan(%q): %v", sql, err)
	}
	if _, err := p.materializeColumnarGroups(ex, &sc); err != nil {
		t.Fatalf("materializeColumnarGroups(%q): %v", sql, err)
	}
	return ex
}

func cellsEqual(a, b Cell) bool {
	if a.kind != b.kind {
		return false
	}
	if a.kind == TypeNull {
		return true
	}
	if a.kind == TypeNumber {
		ia, oka := a.Int64()
		ib, okb := b.Int64()
		if oka && okb {
			return ia == ib
		}
		fa, foka := a.Float64()
		fb, fokb := b.Float64()
		if !foka || !fokb {
			return false
		}
		if math.IsNaN(fa) && math.IsNaN(fb) {
			return true
		}
		if math.IsInf(fa, 0) || math.IsInf(fb, 0) {
			return fa == fb
		}
		tol := 1e-6 * max(1.0, math.Abs(fb))
		return math.Abs(fa-fb) <= tol
	}
	return a.String() == b.String()
}

func assertResultsMatch(t *testing.T, sql string, got, want *Result) {
	t.Helper()
	if got.RowCount != want.RowCount {
		t.Fatalf("%s: RowCount got=%d want=%d", sql, got.RowCount, want.RowCount)
	}
	if len(got.Columns) != len(want.Columns) {
		t.Fatalf("%s: ColCount got=%d want=%d", sql, len(got.Columns), len(want.Columns))
	}
	for row := range got.RowCount {
		for ci := range got.Columns {
			gc := got.Columns[ci].Cells[row]
			wc := want.Columns[ci].Cells[row]
			if !cellsEqual(gc, wc) {
				t.Fatalf("%s: row=%d col=%d mismatch got=%v (kind=%v flag=%v) want=%v (kind=%v flag=%v)",
					sql, row, ci, gc.String(), gc.kind, gc.flag, wc.String(), wc.kind, wc.flag)
			}
		}
	}
}

func genMultiAggMixed(i int) multiAggTestRow {
	id := int64(i)
	return multiAggTestRow{
		id:     id,
		k1:     int64(i % 17),
		k2:     int64((i*3)%11 - 5),
		v1:     int64((i*7)%1000 - 300),
		v1Null: i%7 == 0,
		v2:     int64((i*13)%500 - 100),
		v2Null: i%5 == 0,
		f1:     float64((i*19)%2000-750) * 0.25,
		f1Null: i%9 == 0,
		f2:     float64((i*23)%1000-400) * 0.5,
		f2Null: i%11 == 0,
		f3:     float64((i%100)-50) * 1.25,
		f3Null: i%13 == 0,
		k3:     int64(i % 3),
		k4:     int64(i % 4),
	}
}

func TestFileColumnarMultiAggJITParity(t *testing.T) {
	snap, schema := buildMultiAggSnapshot(t, 20_000, genMultiAggMixed)
	src := FromFileColumnar(snap, schema)

	queries := []string{
		// Unfiltered mixed multi-col aggs with COUNT(*) and COUNT(nullable)
		`SELECT COUNT(*), COUNT(v1), SUM(v1), AVG(v1), MIN(v1), MAX(v1), COUNT(f1), SUM(f1), AVG(f1), MIN(f1), MAX(f1) FROM t`,
		// Filtered multi-col aggs (>4 columns referenced)
		`SELECT COUNT(*), COUNT(v1), SUM(v1), SUM(v2), MIN(v2), MAX(v2), SUM(f1), AVG(f2), MIN(f3), MAX(f3) FROM t WHERE k1 >= 3 AND k2 <= 2 AND f1 > -50.0`,
		// Zero-match filter (COUNT=0, SUM/AVG/MIN/MAX=NULL)
		`SELECT COUNT(*), COUNT(v1), SUM(v1), AVG(v1), MIN(v1), MAX(v1), SUM(f1), AVG(f1), MIN(f1), MAX(f1) FROM t WHERE id < 0`,
		// Exact 16 aggs (exprjit.MaxAggs)
		`SELECT COUNT(*), COUNT(v1), COUNT(v2), COUNT(f1), SUM(v1), AVG(v1), MIN(v1), MAX(v1), SUM(v2), AVG(v2), MIN(v2), MAX(v2), SUM(f1), AVG(f1), MIN(f1), MAX(f1) FROM t WHERE k3 >= 0`,
	}

	for _, sql := range queries {
		t.Run(sql, func(t *testing.T) {
			stmt, err := PrepareStatement(sql)
			if err != nil {
				t.Fatalf("PrepareStatement: %v", err)
			}
			defer stmt.Release()
			var ex Exec
			defer ex.Release()
			ex.Options.Workers = 1
			if _, err := stmt.RunInto(&ex, src, nil); err != nil {
				t.Fatalf("RunInto: %v", err)
			}
			want := runScalarSingleRowAgg(t, snap, schema, sql)
			defer want.Release()
			assertResultsMatch(t, sql, &ex.Result, &want.Result)

			// Verify warm call stays consistent.
			if _, err := stmt.RunInto(&ex, src, nil); err != nil {
				t.Fatalf("warm RunInto: %v", err)
			}
			assertResultsMatch(t, sql+" (warm)", &ex.Result, &want.Result)
		})
	}

	// Empty table.
	emptySnap, emptySchema := buildMultiAggSnapshot(t, 0, genMultiAggMixed)
	emptySrc := FromFileColumnar(emptySnap, emptySchema)
	sql := `SELECT COUNT(*), COUNT(v1), SUM(v1), AVG(v1), MIN(v1), MAX(v1), SUM(f1), AVG(f1), MIN(f1), MAX(f1) FROM t`
	stmt, err := PrepareStatement(sql)
	if err != nil {
		t.Fatal(err)
	}
	defer stmt.Release()
	var ex Exec
	defer ex.Release()
	if _, err := stmt.RunInto(&ex, emptySrc, nil); err != nil {
		t.Fatalf("empty RunInto: %v", err)
	}
	want := runScalarSingleRowAgg(t, emptySnap, emptySchema, sql)
	defer want.Release()
	assertResultsMatch(t, "empty", &ex.Result, &want.Result)

	// Guard: >16 aggs must still work via fallback.
	over16SQL := `SELECT COUNT(*), COUNT(v1), COUNT(v2), COUNT(f1), COUNT(f2), SUM(v1), AVG(v1), MIN(v1), MAX(v1), SUM(v2), AVG(v2), MIN(v2), MAX(v2), SUM(f1), AVG(f1), MIN(f1), MAX(f1) FROM t`
	overStmt, err := PrepareStatement(over16SQL)
	if err != nil {
		t.Fatal(err)
	}
	defer overStmt.Release()
	if _, err := overStmt.RunInto(&ex, src, nil); err != nil {
		t.Fatalf("over16 RunInto: %v", err)
	}
	overWant := runScalarSingleRowAgg(t, snap, schema, over16SQL)
	defer overWant.Release()
	assertResultsMatch(t, "over16", &ex.Result, &overWant.Result)
}

func TestFileColumnarMultiAggJITFallbacks(t *testing.T) {
	// int64 overflow fallback
	ovfSnap, ovfSchema := buildMultiAggSnapshot(t, 64, func(i int) multiAggTestRow {
		return multiAggTestRow{id: int64(i), k1: int64(i % 4), v1: math.MaxInt64 / 2, v2: 10, f1: 1.5}
	})
	// float64 Inf fallback
	infSnap, infSchema := buildMultiAggSnapshot(t, 64, func(i int) multiAggTestRow {
		f := 1.0
		if i == 10 {
			f = math.Inf(1)
		}
		return multiAggTestRow{id: int64(i), k1: int64(i % 4), v1: int64(i), v2: int64(i), f1: f}
	})
	// float64 NaN fallback
	nanSnap, nanSchema := buildMultiAggSnapshot(t, 64, func(i int) multiAggTestRow {
		f := 1.0
		if i == 10 {
			f = math.NaN()
		}
		return multiAggTestRow{id: int64(i), k1: int64(i % 4), v1: int64(i), v2: int64(i), f1: f}
	})
	// NULL group key fallback
	nullGrpSnap, nullGrpSchema := buildMultiAggSnapshot(t, 128, func(i int) multiAggTestRow {
		return multiAggTestRow{
			id: int64(i), k1: int64(i % 8), k1Null: i%10 == 0,
			k2: int64(i % 5), k2Null: i%13 == 0,
			v1: int64(i), f1: float64(i) * 0.5,
		}
	})

	cases := []struct {
		name   string
		snap   *durable.Snapshot
		schema *ColumnarSchema
		sql    string
		wantOK bool // false if expected to be rejected by JIT helper directly
	}{
		{"i64_overflow_single", ovfSnap, ovfSchema, `SELECT COUNT(*), SUM(v1), SUM(v2), SUM(f1) FROM t`, false},
		{"f64_inf_single", infSnap, infSchema, `SELECT COUNT(*), SUM(v1), SUM(f1), MIN(f1), MAX(f1) FROM t`, false},
		{"f64_nan_single", nanSnap, nanSchema, `SELECT COUNT(*), SUM(v1), SUM(f1), MIN(f1), MAX(f1) FROM t`, false},
		{"i64_overflow_group", ovfSnap, ovfSchema, `SELECT k1, COUNT(*), SUM(v1), SUM(f1) FROM t GROUP BY k1 ORDER BY k1`, false},
		{"f64_inf_group", infSnap, infSchema, `SELECT k1, COUNT(*), SUM(v1), SUM(f1) FROM t GROUP BY k1 ORDER BY k1`, false},
		{"f64_nan_group", nanSnap, nanSchema, `SELECT k1, COUNT(*), SUM(v1), SUM(f1) FROM t GROUP BY k1 ORDER BY k1`, false},
		{"null_k1_group", nullGrpSnap, nullGrpSchema, `SELECT k1, COUNT(*), SUM(v1), SUM(f1) FROM t GROUP BY k1 ORDER BY k1`, false},
		{"null_k2_group", nullGrpSnap, nullGrpSchema, `SELECT k1, k2, COUNT(*), SUM(v1), SUM(f1) FROM t GROUP BY k1, k2 ORDER BY k1, k2`, false},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			stmt, err := PrepareStatement(tc.sql)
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
			var sc fileColumnarScratch
			projCols := p.buildColumnarProjection(tc.schema.Columns, &sc)
			var handled bool
			if p.grouped {
				handled, err = p.tryRunFileColumnarGroupMultiAggJIT(&ex, tc.snap, projCols, &sc, ExecStats{})
			} else {
				handled, err = p.tryRunFileColumnarMultiAggJIT(&ex, tc.snap, projCols, &sc, ExecStats{})
			}
			if err != nil {
				t.Fatalf("JIT helper returned error: %v", err)
			}
			if handled != tc.wantOK {
				t.Fatalf("handled=%v want=%v", handled, tc.wantOK)
			}
			// End-to-end execution must still succeed cleanly.
			src := FromFileColumnar(tc.snap, tc.schema)
			if _, err := stmt.RunInto(&ex, src, nil); err != nil {
				t.Fatalf("end-to-end RunInto: %v", err)
			}
		})
	}
}

func TestFileColumnarGroupMultiAggJITParity(t *testing.T) {
	// 1. Dense 1-col keys (0..16), nullable agg cols (including group where v1 is ALWAYS NULL!).
	denseSnap, denseSchema := buildMultiAggSnapshot(t, 20_000, func(i int) multiAggTestRow {
		rw := genMultiAggMixed(i)
		if rw.k1 == 5 {
			rw.v1Null = true
			rw.f1Null = true
		}
		return rw
	})
	// 2. High-cardinality 1-col hash keys (> vcsbDenseGroupCap and > vcsbGroupInitHashCap, plus negatives).
	hashSnap, hashSchema := buildMultiAggSnapshot(t, 8_000, func(i int) multiAggTestRow {
		rw := genMultiAggMixed(i)
		rw.k1 = int64((i%2000)*3 - 2500)
		rw.k2 = int64(i%7 - 3)
		return rw
	})

	cases := []struct {
		name     string
		snap     *durable.Snapshot
		schema   *ColumnarSchema
		sql      string
		checkJIT bool
	}{
		{
			name:     "dense_1col_unfiltered_mixed",
			snap:     denseSnap,
			schema:   denseSchema,
			sql:      `SELECT k1, COUNT(*), COUNT(v1), SUM(v1), AVG(v1), MIN(v1), MAX(v1), SUM(f1), AVG(f1), MIN(f1), MAX(f1) FROM t GROUP BY k1 ORDER BY k1 ASC`,
			checkJIT: true,
		},
		{
			name:     "dense_1col_filtered_desc_limit",
			snap:     denseSnap,
			schema:   denseSchema,
			sql:      `SELECT k1, COUNT(*), SUM(v1), SUM(f1), MIN(f2), MAX(f2) FROM t WHERE v2 > 0 AND f2 >= -10.0 GROUP BY k1 ORDER BY k1 DESC LIMIT 8`,
			checkJIT: true,
		},
		{
			name:     "dense_1col_nullable_no_count_star",
			snap:     denseSnap,
			schema:   denseSchema,
			sql:      `SELECT k1, SUM(v1), AVG(v1), SUM(f1), MIN(f1), MAX(f1) FROM t GROUP BY k1 ORDER BY k1 ASC`,
			checkJIT: true,
		},
		{
			name:     "dense_1col_zero_match_filter",
			snap:     denseSnap,
			schema:   denseSchema,
			sql:      `SELECT k1, COUNT(*), SUM(v1), SUM(f1) FROM t WHERE id < 0 GROUP BY k1 ORDER BY k1 ASC`,
			checkJIT: true,
		},
		{
			name:     "dense_1col_limit_0",
			snap:     denseSnap,
			schema:   denseSchema,
			sql:      `SELECT k1, COUNT(*), SUM(v1) FROM t GROUP BY k1 ORDER BY k1 ASC LIMIT 0`,
			checkJIT: true,
		},
		{
			name:     "hash_1col_negative_grow_filtered",
			snap:     hashSnap,
			schema:   hashSchema,
			sql:      `SELECT k1, COUNT(*), COUNT(v1), SUM(v1), AVG(v1), MIN(v1), MAX(v1), SUM(f1), AVG(f1) FROM t WHERE f2 > -100.0 GROUP BY k1 ORDER BY k1 ASC`,
			checkJIT: true,
		},
		{
			name:     "hash_2col_unfiltered_mixed",
			snap:     denseSnap,
			schema:   denseSchema,
			sql:      `SELECT k1, k2, COUNT(*), COUNT(v1), SUM(v1), AVG(v1), MIN(v1), MAX(v1), SUM(f1), AVG(f1) FROM t GROUP BY k1, k2 ORDER BY k1 ASC, k2 DESC`,
			checkJIT: true,
		},
		{
			name:     "hash_2col_filtered_limit",
			snap:     hashSnap,
			schema:   hashSchema,
			sql:      `SELECT k1, k2, COUNT(*), SUM(v1), SUM(f1), MIN(f1), MAX(f1) FROM t WHERE k3 >= 1 AND v2 > -50 GROUP BY k1, k2 ORDER BY k1 DESC, k2 ASC LIMIT 25`,
			checkJIT: true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			stmt, err := PrepareStatement(tc.sql)
			if err != nil {
				t.Fatalf("PrepareStatement: %v", err)
			}
			defer stmt.Release()
			p, err := stmt.q.compiled()
			if err != nil {
				t.Fatalf("compiled: %v", err)
			}
			var ex Exec
			ex.Result.beginResultBudget(-1, -1)
			ex.Workspace.aggregateBudget.begin(defaultAggregateBytes)
			defer ex.Release()
			if tc.checkJIT {
				var sc fileColumnarScratch
				projCols := p.buildColumnarProjection(tc.schema.Columns, &sc)
				handled, err := p.tryRunFileColumnarGroupMultiAggJIT(&ex, tc.snap, projCols, &sc, ExecStats{})
				if err != nil {
					t.Fatalf("tryRunFileColumnarGroupMultiAggJIT: %v", err)
				}
				if !handled {
					t.Fatalf("expected JIT handler to accept %q", tc.sql)
				}
				want := runScalarGroupAgg(t, tc.snap, tc.schema, tc.sql)
				defer want.Release()
				assertResultsMatch(t, tc.sql+" (direct)", &ex.Result, &want.Result)

				// Repeat to verify pool reset leaves zero stale state.
				handled, err = p.tryRunFileColumnarGroupMultiAggJIT(&ex, tc.snap, projCols, &sc, ExecStats{})
				if err != nil || !handled {
					t.Fatalf("warm JIT handler failed: handled=%v err=%v", handled, err)
				}
				assertResultsMatch(t, tc.sql+" (warm)", &ex.Result, &want.Result)
			}
			// Also verify end-to-end RunInto.
			src := FromFileColumnar(tc.snap, tc.schema)
			ex.Options.Workers = 1
			if _, err := stmt.RunInto(&ex, src, nil); err != nil {
				t.Fatalf("RunInto: %v", err)
			}
			want := runScalarGroupAgg(t, tc.snap, tc.schema, tc.sql)
			defer want.Release()
			assertResultsMatch(t, tc.sql+" (e2e)", &ex.Result, &want.Result)
		})
	}
}

func genMultiAggBench(i int) multiAggTestRow {
	return multiAggTestRow{
		id: int64(i),
		k1: int64(i % 32),
		k2: int64(i % 8),
		v1: int64((i*7)%1000 - 250),
		v2: int64((i*13)%500 - 100),
		f1: float64((i*19)%2000-500) * 0.25,
		f2: float64((i*23)%1000-200) * 0.5,
		f3: float64((i%100)-50) * 1.25,
		k3: int64(i % 4),
		k4: int64(i % 5),
	}
}

func BenchmarkFileColumnarMultiAggJIT(b *testing.B) {
	snap, schema := buildMultiAggSnapshot(b, 100_000, genMultiAggBench)
	sql := `SELECT COUNT(*), COUNT(v1), SUM(v1), AVG(v1), MIN(v1), MAX(v1), SUM(f1), AVG(f1), MIN(f1), MAX(f1) FROM t WHERE k1 >= 4 AND k1 <= 24 AND f2 > 0.0`
	stmt, err := PrepareStatement(sql)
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
	// Warm cache and JIT.
	if _, err := stmt.RunInto(&ex, src, nil); err != nil {
		b.Fatal(err)
	}

	b.Run("SinkMultiAggJIT", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			if _, err := stmt.RunInto(&ex, src, nil); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("ScalarScan", func(b *testing.B) {
		b.ReportAllocs()
		var sc fileColumnarScratch
		projCols := p.buildColumnarProjection(schema.Columns, &sc)
		b.ResetTimer()
		for range b.N {
			sc.aggs = p.resetColumnarAggs(sc.aggs)
			err := snap.ScanColumnarInto(projCols, &sc.batch, func(bt *columnbatch.Batch) error {
				sel, active, err := p.where.filterColumnar(bt, sc.valToBatch, nil, &sc.pred)
				if err != nil || active == 0 {
					return err
				}
				for ci, pc := range p.columns {
					st := &sc.aggs[ci]
					if pc.agg == aggCount {
						if pc.value < 0 {
							st.count += int64(active)
						} else {
							st.count += columnbatch.CountNonNull(&bt.Cols[sc.valToBatch[pc.value]], sel)
						}
					} else {
						st.accumulateBatch(&bt.Cols[sc.numToBatch[pc.num]], sel)
					}
				}
				return nil
			})
			if err != nil {
				b.Fatal(err)
			}
		}
	})
}

func BenchmarkFileColumnarGroupMultiAggJIT(b *testing.B) {
	denseSnap, denseSchema := buildMultiAggSnapshot(b, 100_000, genMultiAggBench)
	hashSnap, hashSchema := buildMultiAggSnapshot(b, 100_000, func(i int) multiAggTestRow {
		rw := genMultiAggBench(i)
		rw.k1 = int64((i%2000)*7 - 5000)
		return rw
	})

	cases := []struct {
		name   string
		snap   *durable.Snapshot
		schema *ColumnarSchema
		sql    string
	}{
		{
			name:   "dense_1col",
			snap:   denseSnap,
			schema: denseSchema,
			sql:    `SELECT k1, COUNT(*), SUM(v1), MIN(v1), MAX(v1), SUM(f1), AVG(f1) FROM t WHERE f2 > 0.0 GROUP BY k1 ORDER BY k1 ASC`,
		},
		{
			name:   "hash_1col",
			snap:   hashSnap,
			schema: hashSchema,
			sql:    `SELECT k1, COUNT(*), SUM(v1), MIN(v1), MAX(v1), SUM(f1), AVG(f1) FROM t WHERE f2 > 0.0 GROUP BY k1 ORDER BY k1 ASC`,
		},
		{
			name:   "hash_2col",
			snap:   denseSnap,
			schema: denseSchema,
			sql:    `SELECT k1, k2, COUNT(*), SUM(v1), MIN(v1), MAX(v1), SUM(f1), AVG(f1) FROM t WHERE f2 > 0.0 GROUP BY k1, k2 ORDER BY k1 ASC, k2 ASC`,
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
		src := FromFileColumnar(tc.snap, tc.schema)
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
			projCols := p.buildColumnarProjection(tc.schema.Columns, &sc)
			b.ResetTimer()
			for range b.N {
				sc.groups.reset()
				err := tc.snap.ScanColumnarInto(projCols, &sc.batch, func(bt *columnbatch.Batch) error {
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
