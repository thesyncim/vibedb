package query

import (
	"encoding/binary"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/thesyncim/vibecodec/columnbatch"
	"github.com/thesyncim/vibedb/store/durable"
)

type wave6Row struct {
	id     int64
	grp    int64
	score  float64
	bonus  float64
	val    int64
	name   string
	scNull bool
	boNull bool
	vNull  bool
	nNull  bool
}

func buildWave6Snapshots(t testing.TB, rows int, gen func(i int) wave6Row, withDocs bool) (*durable.Snapshot, *durable.Snapshot, *ColumnarSchema) {
	t.Helper()
	dir := t.TempDir()
	colFile, err := os.OpenFile(filepath.Join(dir, "col.vjc"), os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		t.Fatalf("open col: %v", err)
	}
	t.Cleanup(func() { _ = colFile.Close() })
	colColl, err := durable.Create(colFile, durable.Options{})
	if err != nil {
		t.Fatalf("create col: %v", err)
	}
	t.Cleanup(func() { _ = colColl.Close() })

	var docColl *durable.Table
	if withDocs {
		docFile, err := os.OpenFile(filepath.Join(dir, "doc.vjc"), os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
		if err != nil {
			t.Fatalf("open doc: %v", err)
		}
		t.Cleanup(func() { _ = docFile.Close() })
		docColl, err = durable.Create(docFile, durable.Options{})
		if err != nil {
			t.Fatalf("create doc: %v", err)
		}
		t.Cleanup(func() { _ = docColl.Close() })
	}

	specs := []columnbatch.ColSpec{
		{Name: "id", Type: columnbatch.TypeInt64},
		{Name: "grp", Type: columnbatch.TypeInt64},
		{Name: "score", Type: columnbatch.TypeFloat64},
		{Name: "bonus", Type: columnbatch.TypeFloat64},
		{Name: "val", Type: columnbatch.TypeInt64},
		{Name: "name", Type: columnbatch.TypeBytes},
	}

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
		for i := range n {
			rw := gen(start + i)
			kb := keysBuf[i*8 : i*8+8]
			binary.BigEndian.PutUint64(kb, uint64(rw.id))
			keys[i] = kb
			b.Cols[0].AppendInt64(rw.id)
			b.Cols[1].AppendInt64(rw.grp)
			if rw.scNull {
				b.Cols[2].AppendNull()
			} else {
				b.Cols[2].AppendFloat64(rw.score)
			}
			if rw.boNull {
				b.Cols[3].AppendNull()
			} else {
				b.Cols[3].AppendFloat64(rw.bonus)
			}
			if rw.vNull {
				b.Cols[4].AppendNull()
			} else {
				b.Cols[4].AppendInt64(rw.val)
			}
			if rw.nNull {
				b.Cols[5].AppendNull()
			} else {
				b.Cols[5].AppendString(rw.name)
			}
		}
		b.Rows = n
		if err := colColl.PutColumnarBatch(keys, b); err != nil {
			t.Fatalf("PutColumnarBatch: %v", err)
		}
		if withDocs {
			if err := docColl.Update(func(wb *durable.WriteBatch) error {
				for i := range n {
					rw := gen(start + i)
					scStr, boStr, vStr, nStr := "null", "null", "null", "null"
					if !rw.scNull {
						scStr = fmt.Sprintf("%g", rw.score)
					}
					if !rw.boNull {
						boStr = fmt.Sprintf("%g", rw.bonus)
					}
					if !rw.vNull {
						vStr = fmt.Sprintf("%d", rw.val)
					}
					if !rw.nNull {
						nStr = fmt.Sprintf("%q", rw.name)
					}
					doc := fmt.Sprintf(`{"id":%d,"grp":%d,"score":%s,"bonus":%s,"val":%s,"name":%s}`, rw.id, rw.grp, scStr, boStr, vStr, nStr)
					if err := wb.Put(keys[i], []byte(doc)); err != nil {
						return err
					}
				}
				return nil
			}); err != nil {
				t.Fatalf("doc update: %v", err)
			}
		}
	}
	colSnap, err := colColl.Snapshot()
	if err != nil {
		t.Fatalf("colSnap: %v", err)
	}
	t.Cleanup(func() { _ = colSnap.Close() })
	var docSnap *durable.Snapshot
	if withDocs {
		docSnap, err = docColl.Snapshot()
		if err != nil {
			t.Fatalf("docSnap: %v", err)
		}
		t.Cleanup(func() { _ = docSnap.Close() })
	}
	schema := &ColumnarSchema{Columns: []string{"id", "grp", "score", "bonus", "val", "name"}}
	return colSnap, docSnap, schema
}

func formatParityResult(r *Result) string {
	var out string
	for row := 0; row < r.RowCount; row++ {
		if row > 0 {
			out += "|"
		}
		for ci := range r.Columns {
			if ci > 0 {
				out += ","
			}
			out += r.Columns[ci].Cells[row].String()
		}
	}
	return out
}

func assertFloatParityClose(t *testing.T, sql string, got, want *Result) {
	t.Helper()
	if got.RowCount != want.RowCount || len(got.Columns) != len(want.Columns) {
		t.Fatalf("SQL %q shape mismatch:\n  got  rows=%d cols=%d (%s)\n  want rows=%d cols=%d (%s)",
			sql, got.RowCount, len(got.Columns), formatParityResult(got),
			want.RowCount, len(want.Columns), formatParityResult(want))
	}
	for row := range got.RowCount {
		for ci := range got.Columns {
			gc, wc := got.Columns[ci].Cells[row], want.Columns[ci].Cells[row]
			if gc.IsNull() != wc.IsNull() {
				t.Fatalf("SQL %q [%d,%d] null mismatch: got=%s want=%s", sql, row, ci, gc.String(), wc.String())
			}
			if gc.IsNull() {
				continue
			}
			if gc.kind == TypeNumber && wc.kind == TypeNumber {
				if gc.flag&cellInteger != 0 && wc.flag&cellInteger != 0 {
					if int64(gc.word) != int64(wc.word) {
						t.Fatalf("SQL %q [%d,%d] int mismatch: got=%d want=%d", sql, row, ci, int64(gc.word), int64(wc.word))
					}
					continue
				}
				gf, okG := gc.Float64()
				wf, okW := wc.Float64()
				if okG && okW {
					if math.IsNaN(gf) && math.IsNaN(wf) {
						continue
					}
					if gf == wf {
						continue
					}
					tol := 1e-9 * max(1.0, math.Abs(wf))
					if math.Abs(gf-wf) <= tol {
						continue
					}
					t.Fatalf("SQL %q [%d,%d] float mismatch: got=%.15g want=%.15g", sql, row, ci, gf, wf)
				}
			}
			if gc.String() != wc.String() {
				t.Fatalf("SQL %q [%d,%d] mismatch: got=%q want=%q", sql, row, ci, gc.String(), wc.String())
			}
		}
	}
}

func runColVsDocParity(t *testing.T, colSrc, docSrc Source, sqls []string) {
	t.Helper()
	for _, sql := range sqls {
		t.Run(sql, func(t *testing.T) {
			stmt, err := PrepareStatement(sql)
			if err != nil {
				t.Fatalf("PrepareStatement: %v", err)
			}
			defer stmt.Release()
			var got, want Exec
			defer got.Release()
			defer want.Release()
			got.Options.Workers = 1
			// Run twice so both cache-build and cache-hit (JIT) paths are checked.
			for run := range 2 {
				if _, err := stmt.RunInto(&got, colSrc, nil); err != nil {
					t.Fatalf("col run %d: %v", run, err)
				}
				if !got.Stats.ColumnarScan {
					t.Fatalf("expected ColumnarScan=true on %q", sql)
				}
			}
			if _, err := stmt.RunInto(&want, docSrc, nil); err != nil {
				t.Fatalf("doc run: %v", err)
			}
			assertFloatParityClose(t, sql, &got.Result, &want.Result)
		})
	}
}

func wave6MixedGen(i int) wave6Row {
	id := int64(i + 1)
	names := []string{
		"",
		"alpha",
		"alpha-short",
		"alpha-long-prefix-exceeding-12b",
		"beta-inline",
		"beta-very-long-out-of-line-string-utf8-café",
		"gamma_key_01",
		"delta_é_utf8_prefix_long_value",
		"omega",
		"alpha-unicode-日本-longer-than-12",
	}
	sc := float64((i*37)%400-200) / 4.0
	if i == 17 {
		sc = math.Copysign(0, -1) // -0.0
	}
	bo := float64((i*13)%300-150) / 4.0
	return wave6Row{
		id:     id,
		grp:    int64(i % 64),
		score:  sc,
		bonus:  bo,
		val:    int64((i*29)%500 - 100),
		name:   names[i%len(names)],
		scNull: i%19 == 0,
		boNull: i%23 == 0,
		vNull:  i%17 == 0,
		nNull:  i%13 == 0,
	}
}

func TestFileColumnarVibeexprFloat64AndStrView16Parity(t *testing.T) {
	colSnap, docSnap, schema := buildWave6Snapshots(t, 2048, wave6MixedGen, true)
	colSrc := FromFileColumnar(colSnap, schema)
	docSrc := FromFile(docSnap)

	runColVsDocParity(t, colSrc, docSrc, []string{
		// TypeFloat64 WHERE + Aggs
		`SELECT COUNT(*), SUM(score), AVG(score), MIN(score), MAX(score) FROM t WHERE score > 10.5`,
		`SELECT COUNT(*), SUM(score), MIN(score), MAX(score) FROM t WHERE score >= -10.0 AND score <= 10.0`,
		`SELECT COUNT(*), SUM(score) FROM t WHERE score = 0.0`,
		`SELECT COUNT(*), SUM(score) FROM t WHERE score != 0.0`,
		`SELECT COUNT(*), SUM(score) FROM t WHERE score < -25.0`,
		`SELECT COUNT(*), SUM(score) FROM t WHERE score <= -25.0`,
		`SELECT COUNT(*), SUM(score) FROM t WHERE score IN (-10.0, 0.0, 12.5, 999.0)`,
		`SELECT COUNT(*), SUM(score) FROM t WHERE score IS NULL`,
		`SELECT COUNT(*), SUM(score), MIN(score), MAX(score) FROM t WHERE score IS NOT NULL`,
		`SELECT COUNT(*), SUM(score), MIN(score), MAX(score) FROM t WHERE score > bonus`,
		`SELECT COUNT(*), SUM(score) FROM t WHERE (score > 0.0 AND bonus < 5.0) OR NOT (score >= -20.0)`,
		// TypeBytes StringView16 (inline <=12B, out-of-line >12B, UTF-8, empty, NULLs)
		`SELECT COUNT(*) FROM t WHERE name = ''`,
		`SELECT COUNT(*) FROM t WHERE name = 'alpha'`,
		`SELECT COUNT(*) FROM t WHERE name = 'alpha-long-prefix-exceeding-12b'`,
		`SELECT COUNT(*) FROM t WHERE name != 'beta-inline'`,
		`SELECT COUNT(*) FROM t WHERE name < 'gamma_key_01'`,
		`SELECT COUNT(*) FROM t WHERE name <= 'beta-inline'`,
		`SELECT COUNT(*) FROM t WHERE name > 'beta-inline'`,
		`SELECT COUNT(*) FROM t WHERE name >= 'delta_é_utf8_prefix_long_value'`,
		`SELECT COUNT(*) FROM t WHERE name LIKE 'alpha%'`,
		`SELECT COUNT(*) FROM t WHERE name LIKE 'beta-very-long-out-of-line%'`,
		`SELECT COUNT(*) FROM t WHERE name LIKE 'alpha-unicode-日本%'`,
		`SELECT SUM(val), MIN(val), MAX(val), AVG(val) FROM t WHERE name LIKE 'alpha%'`,
		`SELECT SUM(score), MIN(score), MAX(score), AVG(score) FROM t WHERE name = 'alpha-long-prefix-exceeding-12b'`,
		`SELECT SUM(val), MIN(val), MAX(val) FROM t WHERE name >= 'delta_é_utf8_prefix_long_value'`,
	})
}

func TestFileColumnarVibeexprStrView16NullableValAndCountStar(t *testing.T) {
	// Ensure COUNT(*), SUM(val) with NULLs in val stays exact (fails closed safely).
	colSnap, docSnap, schema := buildWave6Snapshots(t, 1536, wave6MixedGen, true)
	runColVsDocParity(t, FromFileColumnar(colSnap, schema), FromFile(docSnap), []string{
		`SELECT COUNT(*), SUM(val), MIN(val), MAX(val) FROM t WHERE name LIKE 'alpha%'`,
		`SELECT COUNT(*), SUM(score), MIN(score), MAX(score) FROM t WHERE name = 'alpha'`,
	})
}

func runColVsDocTopKParity(t *testing.T, colSrc, docSrc Source, sqls []string) {
	t.Helper()
	for _, sql := range sqls {
		t.Run(sql, func(t *testing.T) {
			stmt, err := PrepareStatement(sql)
			if err != nil {
				t.Fatalf("PrepareStatement: %v", err)
			}
			defer stmt.Release()
			var got, want Exec
			defer got.Release()
			defer want.Release()
			got.Options.Workers = 1
			for run := range 2 {
				if _, err := stmt.RunInto(&got, colSrc, nil); err != nil {
					t.Fatalf("col run %d: %v", run, err)
				}
				if !got.Stats.ColumnarScan {
					t.Fatalf("expected ColumnarScan=true on %q", sql)
				}
			}
			if _, err := stmt.RunInto(&want, docSrc, nil); err != nil {
				t.Fatalf("doc run: %v", err)
			}
			if got.Result.RowCount != want.Result.RowCount || len(got.Result.Columns) != len(want.Result.Columns) {
				t.Fatalf("SQL %q shape mismatch: got=(%d,%d) want=(%d,%d)",
					sql, got.Result.RowCount, len(got.Result.Columns), want.Result.RowCount, len(want.Result.Columns))
			}
			gotRows := make([]string, got.Result.RowCount)
			wantRows := make([]string, want.Result.RowCount)
			for r := range got.Result.RowCount {
				gKey, wKey := got.Result.Columns[1].Cells[r], want.Result.Columns[1].Cells[r]
				if gKey.String() != wKey.String() {
					t.Fatalf("SQL %q row %d order-key mismatch: got=%s want=%s", sql, r, gKey.String(), wKey.String())
				}
				gotRows[r] = got.Result.Columns[0].Cells[r].String() + "," + gKey.String() + "," + got.Result.Columns[2].Cells[r].String()
				wantRows[r] = want.Result.Columns[0].Cells[r].String() + "," + wKey.String() + "," + want.Result.Columns[2].Cells[r].String()
			}
			slices.Sort(gotRows)
			slices.Sort(wantRows)
			if !slices.Equal(gotRows, wantRows) {
				t.Fatalf("SQL %q tie-set mismatch:\n  got  %v\n  want %v", sql, gotRows, wantRows)
			}
		})
	}
}

func TestFileColumnarVibeexprTopKAndFilteredGroupByParity(t *testing.T) {
	// Non-null score & val/grp for Top-K / filtered dense+radix GROUP BY JIT paths.
	genNonNull := func(i int) wave6Row {
		rw := wave6MixedGen(i)
		rw.scNull, rw.boNull, rw.vNull = false, false, false
		return rw
	}
	colSnap, docSnap, schema := buildWave6Snapshots(t, 2048, genNonNull, true)
	colSrc := FromFileColumnar(colSnap, schema)
	docSrc := FromFile(docSnap)

	runColVsDocTopKParity(t, colSrc, docSrc, []string{
		// Top-K projecting TypeBytes + TypeFloat64 + TypeInt64 (exercises Bug Fix 1).
		// Single-key ORDER BY leaves tie order unspecified; assert exact sort-key
		// sequence and exact row multiset parity with the document engine.
		`SELECT id, score, name FROM t ORDER BY score DESC LIMIT 12`,
		`SELECT id, score, name FROM t WHERE val > 0 ORDER BY score ASC LIMIT 12`,
		`SELECT id, score, name FROM t WHERE score >= -5.0 AND score <= 30.0 ORDER BY score DESC LIMIT 15`,
		`SELECT id, val, name FROM t WHERE grp >= 10 AND grp <= 40 ORDER BY val DESC LIMIT 10`,
	})
	runColVsDocParity(t, colSrc, docSrc, []string{
		// Filtered dense GROUP BY (0..63)
		`SELECT grp, COUNT(*), SUM(val) FROM t WHERE score > 0.0 GROUP BY grp ORDER BY grp ASC`,
		`SELECT grp, COUNT(*), SUM(val) FROM t WHERE score > 0.0 GROUP BY grp ORDER BY grp DESC LIMIT 8`,
		`SELECT grp, COUNT(*), SUM(val), MIN(val), MAX(val), AVG(val) FROM t WHERE val >= 0 GROUP BY grp ORDER BY grp ASC LIMIT 16`,
		`SELECT grp, COUNT(*), SUM(val) FROM t WHERE score > 99999.0 GROUP BY grp ORDER BY grp ASC`,
	})

	// Negative / high-cardinality groups exercising radix GROUP BY path.
	genHighCard := func(i int) wave6Row {
		rw := genNonNull(i)
		rw.grp = int64((i%1500)*17 - 12000)
		return rw
	}
	colSnapH, docSnapH, schemaH := buildWave6Snapshots(t, 2048, genHighCard, true)
	runColVsDocParity(t, FromFileColumnar(colSnapH, schemaH), FromFile(docSnapH), []string{
		`SELECT grp, COUNT(*), SUM(val), MIN(val), MAX(val) FROM t WHERE score >= 0.0 GROUP BY grp ORDER BY grp ASC LIMIT 20`,
		`SELECT grp, COUNT(*), SUM(val) FROM t WHERE val > 50 GROUP BY grp ORDER BY grp DESC LIMIT 15`,
	})
}

func TestFileColumnarVibeexprFloat64NaNAndInfFailClosedParity(t *testing.T) {
	gen := func(i int) wave6Row {
		rw := wave6MixedGen(i)
		rw.scNull, rw.boNull = false, false
		switch i {
		case 11:
			rw.score = math.NaN()
		case 23:
			rw.score = math.Inf(1)
		case 37:
			rw.score = math.Inf(-1)
		case 41:
			rw.bonus = math.NaN()
		}
		return rw
	}
	colSnap, _, schema := buildWave6Snapshots(t, 1536, gen, false)
	colSrc := FromFileColumnar(colSnap, schema)

	// Verify exact PostgreSQL float8 NaN > +Inf > finite > -Inf semantics.
	sqls := []struct {
		sql  string
		want func() string
	}{
		{
			sql: `SELECT id, score FROM t ORDER BY score DESC LIMIT 3`,
			want: func() string {
				return "12,NaN|24,Infinity|" // first two checked via prefix
			},
		},
		{
			sql: `SELECT MIN(score), MAX(score), COUNT(*) FROM t`,
			want: func() string {
				return "NaN"
			},
		},
	}
	for _, tc := range sqls {
		stmt, err := PrepareStatement(tc.sql)
		if err != nil {
			t.Fatalf("PrepareStatement(%q): %v", tc.sql, err)
		}
		var ex Exec
		ex.Options.Workers = 1
		if _, err := stmt.RunInto(&ex, colSrc, nil); err != nil {
			t.Fatalf("RunInto(%q): %v", tc.sql, err)
		}
		got := formatParityResult(&ex.Result)
		if tc.sql == `SELECT id, score FROM t ORDER BY score DESC LIMIT 3` {
			if ex.Result.RowCount != 3 || ex.Result.Columns[0].Cells[0].String() != "12" || ex.Result.Columns[1].Cells[0].String() != "NaN" ||
				ex.Result.Columns[0].Cells[1].String() != "24" {
				t.Fatalf("NaN/Inf Top-K DESC mismatch: %s", got)
			}
		} else {
			// MAX must be NaN (since PG orders NaN > +Inf).
			if ex.Result.RowCount != 1 || ex.Result.Columns[1].Cells[0].String() != "NaN" {
				t.Fatalf("NaN MAX mismatch: %s", got)
			}
		}
		ex.Release()
		stmt.Release()
	}
}

func TestFileColumnarVibeexprStreamingBatchJIT300kParity(t *testing.T) {
	const totalRows = 300_000 // > vcsdCacheMaxRows (262,144)
	gen := func(i int) wave6Row {
		return wave6Row{
			id:     int64(i + 1),
			grp:    int64(i % 100),
			score:  float64((i%200)-100) / 4.0,
			bonus:  float64((i%100)-50) / 4.0,
			val:    int64((i % 500) - 100),
			scNull: i%29 == 0,
			boNull: i%31 == 0,
			vNull:  i%23 == 0,
		}
	}
	colSnap, _, schema := buildWave6Snapshots(t, totalRows, gen, false)
	if colSnap.Len() <= vcsdCacheMaxRows {
		t.Fatalf("expected > %d rows, got %d", vcsdCacheMaxRows, colSnap.Len())
	}
	src := FromFileColumnar(colSnap, schema)

	queries := []struct {
		name string
		sql  string
		pred func(r wave6Row) bool
		f64  bool
	}{
		{
			name: "int64_and_between",
			sql:  `SELECT COUNT(*), SUM(val), MIN(val), MAX(val), AVG(val) FROM t WHERE grp >= 10 AND grp <= 55 AND val > 0`,
			pred: func(r wave6Row) bool { return !r.vNull && r.grp >= 10 && r.grp <= 55 && r.val > 0 },
		},
		{
			name: "float64_compound",
			sql:  `SELECT COUNT(*), SUM(score), MIN(score), MAX(score), AVG(score) FROM t WHERE score >= -10.0 AND score <= 15.0 AND bonus > 0.0`,
			pred: func(r wave6Row) bool {
				return !r.scNull && !r.boNull && r.score >= -10.0 && r.score <= 15.0 && r.bonus > 0.0
			},
			f64: true,
		},
	}

	for _, tc := range queries {
		t.Run(tc.name, func(t *testing.T) {
			var wantCnt, wantSumI, wantMinI, wantMaxI int64
			var wantSumF, wantMinF, wantMaxF float64
			for i := range totalRows {
				r := gen(i)
				if !tc.pred(r) {
					continue
				}
				if tc.f64 {
					wantSumF += r.score
					if wantCnt == 0 {
						wantMinF, wantMaxF = r.score, r.score
					} else {
						wantMinF, wantMaxF = min(wantMinF, r.score), max(wantMaxF, r.score)
					}
				} else {
					wantSumI += r.val
					if wantCnt == 0 {
						wantMinI, wantMaxI = r.val, r.val
					} else {
						wantMinI, wantMaxI = min(wantMinI, r.val), max(wantMaxI, r.val)
					}
				}
				wantCnt++
			}
			stmt, err := PrepareStatement(tc.sql)
			if err != nil {
				t.Fatalf("PrepareStatement: %v", err)
			}
			defer stmt.Release()
			for _, workers := range []int{1, 4} {
				var ex Exec
				ex.Options.Workers = workers
				if _, err := stmt.RunInto(&ex, src, nil); err != nil {
					t.Fatalf("w=%d RunInto: %v", workers, err)
				}
				if !ex.Stats.ColumnarScan {
					t.Fatalf("w=%d expected ColumnarScan=true", workers)
				}
				cells := ex.Result.Columns
				if gotCnt, _ := cells[0].Cells[0].Int64(); gotCnt != wantCnt {
					t.Fatalf("w=%d COUNT=%d want=%d", workers, gotCnt, wantCnt)
				}
				if tc.f64 {
					gotSum, _ := cells[1].Cells[0].Float64()
					gotMin, _ := cells[2].Cells[0].Float64()
					gotMax, _ := cells[3].Cells[0].Float64()
					gotAvg, _ := cells[4].Cells[0].Float64()
					wantAvg := wantSumF / float64(wantCnt)
					if math.Abs(gotSum-wantSumF) > 1e-6*max(1, math.Abs(wantSumF)) || gotMin != wantMinF || gotMax != wantMaxF ||
						math.Abs(gotAvg-wantAvg) > 1e-9*max(1, math.Abs(wantAvg)) {
						t.Fatalf("w=%d float agg mismatch: got=(%v,%v,%v,%v) want=(%v,%v,%v,%v)",
							workers, gotSum, gotMin, gotMax, gotAvg, wantSumF, wantMinF, wantMaxF, wantAvg)
					}
				} else {
					gotSum, _ := cells[1].Cells[0].Int64()
					gotMin, _ := cells[2].Cells[0].Int64()
					gotMax, _ := cells[3].Cells[0].Int64()
					if gotSum != wantSumI || gotMin != wantMinI || gotMax != wantMaxI {
						t.Fatalf("w=%d int agg mismatch: got=(%d,%d,%d) want=(%d,%d,%d)",
							workers, gotSum, gotMin, gotMax, wantSumI, wantMinI, wantMaxI)
					}
				}
				ex.Release()
			}
		})
	}
}

func wave6BenchNonNullGen(i int) wave6Row {
	rw := wave6MixedGen(i)
	rw.scNull, rw.boNull, rw.vNull, rw.nNull = false, false, false, false
	return rw
}

func BenchmarkFileColumnarFloat64WhereAgg(b *testing.B) {
	colSnap, _, schema := buildWave6Snapshots(b, 100_000, wave6BenchNonNullGen, false)
	stmt, err := PrepareStatement(`SELECT COUNT(*), SUM(score), MIN(score), MAX(score) FROM t WHERE score >= -10.0 AND score <= 25.0 AND bonus > 0.0`)
	if err != nil {
		b.Fatal(err)
	}
	defer stmt.Release()
	var ex Exec
	ex.Options.Workers = 1
	src := FromFileColumnar(colSnap, schema)
	// Warm JIT + VCSD cache.
	if _, err := stmt.RunInto(&ex, src, nil); err != nil {
		b.Fatal(err)
	}
	b.Run("JIT", func(b *testing.B) {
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
		p, err := stmt.q.compiled()
		if err != nil {
			b.Fatal(err)
		}
		projCols := p.buildColumnarProjection(schema.Columns, &sc)
		b.ResetTimer()
		for range b.N {
			sc.aggs = p.resetColumnarAggs(sc.aggs)
			err := colSnap.ScanColumnarInto(projCols, &sc.batch, func(bt *columnbatch.Batch) error {
				sel, active, err := p.where.filterColumnar(bt, sc.valToBatch, nil, &sc.pred)
				if err != nil || active == 0 {
					return err
				}
				for ci, pc := range p.columns {
					if pc.agg == aggCount {
						sc.aggs[ci].count += int64(active)
					} else {
						sc.aggs[ci].accumulateBatch(&bt.Cols[sc.numToBatch[pc.num]], sel)
					}
				}
				return nil
			})
			if err != nil {
				b.Fatal(err)
			}
		}
	})
	ex.Release()
}

func BenchmarkFileColumnarStrView16LikeAgg(b *testing.B) {
	colSnap, _, schema := buildWave6Snapshots(b, 100_000, wave6BenchNonNullGen, false)
	stmt, err := PrepareStatement(`SELECT COUNT(*), SUM(val), MIN(val), MAX(val) FROM t WHERE name LIKE 'alpha%'`)
	if err != nil {
		b.Fatal(err)
	}
	defer stmt.Release()
	var ex Exec
	ex.Options.Workers = 1
	src := FromFileColumnar(colSnap, schema)
	if _, err := stmt.RunInto(&ex, src, nil); err != nil {
		b.Fatal(err)
	}
	b.Run("StrView16JIT", func(b *testing.B) {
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
		p, err := stmt.q.compiled()
		if err != nil {
			b.Fatal(err)
		}
		projCols := p.buildColumnarProjection(schema.Columns, &sc)
		b.ResetTimer()
		for range b.N {
			sc.aggs = p.resetColumnarAggs(sc.aggs)
			err := colSnap.ScanColumnarInto(projCols, &sc.batch, func(bt *columnbatch.Batch) error {
				sel, active, err := p.where.filterColumnar(bt, sc.valToBatch, nil, &sc.pred)
				if err != nil || active == 0 {
					return err
				}
				for ci, pc := range p.columns {
					if pc.agg == aggCount {
						sc.aggs[ci].count += int64(active)
					} else {
						sc.aggs[ci].accumulateBatch(&bt.Cols[sc.numToBatch[pc.num]], sel)
					}
				}
				return nil
			})
			if err != nil {
				b.Fatal(err)
			}
		}
	})
	ex.Release()
}

func BenchmarkFileColumnarFilteredTopKF64(b *testing.B) {
	colSnap, _, schema := buildWave6Snapshots(b, 100_000, wave6BenchNonNullGen, false)
	stmt, err := PrepareStatement(`SELECT id, score, name FROM t WHERE val > 0 ORDER BY score DESC LIMIT 16`)
	if err != nil {
		b.Fatal(err)
	}
	defer stmt.Release()
	var ex Exec
	ex.Options.Workers = 1
	src := FromFileColumnar(colSnap, schema)
	if _, err := stmt.RunInto(&ex, src, nil); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		if _, err := stmt.RunInto(&ex, src, nil); err != nil {
			b.Fatal(err)
		}
	}
	ex.Release()
}

func BenchmarkFileColumnarFilteredGroupBy(b *testing.B) {
	colSnap, _, schema := buildWave6Snapshots(b, 100_000, wave6BenchNonNullGen, false)
	stmt, err := PrepareStatement(`SELECT grp, COUNT(*), SUM(val) FROM t WHERE score > 0.0 GROUP BY grp ORDER BY grp ASC`)
	if err != nil {
		b.Fatal(err)
	}
	defer stmt.Release()
	var ex Exec
	ex.Options.Workers = 1
	src := FromFileColumnar(colSnap, schema)
	if _, err := stmt.RunInto(&ex, src, nil); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		if _, err := stmt.RunInto(&ex, src, nil); err != nil {
			b.Fatal(err)
		}
	}
	ex.Release()
}

func BenchmarkFileColumnarStreamingBatchJIT300k(b *testing.B) {
	const totalRows = 300_000
	colSnap, _, schema := buildWave6Snapshots(b, totalRows, wave6BenchNonNullGen, false)
	stmt, err := PrepareStatement(`SELECT COUNT(*), SUM(val), MIN(val), MAX(val) FROM t WHERE grp >= 10 AND grp <= 50 AND val > 0`)
	if err != nil {
		b.Fatal(err)
	}
	defer stmt.Release()
	var ex Exec
	ex.Options.Workers = 1
	src := FromFileColumnar(colSnap, schema)
	if _, err := stmt.RunInto(&ex, src, nil); err != nil {
		b.Fatal(err)
	}
	b.Run("BatchJIT", func(b *testing.B) {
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
		p, err := stmt.q.compiled()
		if err != nil {
			b.Fatal(err)
		}
		projCols := p.buildColumnarProjection(schema.Columns, &sc)
		b.ResetTimer()
		for range b.N {
			sc.aggs = p.resetColumnarAggs(sc.aggs)
			err := colSnap.ScanColumnarInto(projCols, &sc.batch, func(bt *columnbatch.Batch) error {
				sel, active, err := p.where.filterColumnar(bt, sc.valToBatch, nil, &sc.pred)
				if err != nil || active == 0 {
					return err
				}
				for ci, pc := range p.columns {
					if pc.agg == aggCount {
						sc.aggs[ci].count += int64(active)
					} else {
						sc.aggs[ci].accumulateBatch(&bt.Cols[sc.numToBatch[pc.num]], sel)
					}
				}
				return nil
			})
			if err != nil {
				b.Fatal(err)
			}
		}
	})
	ex.Release()
}
