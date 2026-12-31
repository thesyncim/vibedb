package query_test

import (
	"encoding/binary"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"testing"

	"github.com/thesyncim/vibecodec/columnbatch"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/store/durable"
)

func buildColAndDocOrders(
	t *testing.T,
	rows int,
	genRow func(id int64) (status int64, statusNull bool, amount int64, amountNull bool),
) (*durable.Table, *durable.Snapshot, *durable.Snapshot, *query.ColumnarSchema) {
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

	docFile, err := os.OpenFile(filepath.Join(dir, "doc.vjc"), os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		t.Fatalf("open doc: %v", err)
	}
	t.Cleanup(func() { _ = docFile.Close() })
	docColl, err := durable.Create(docFile, durable.Options{})
	if err != nil {
		t.Fatalf("create doc: %v", err)
	}
	t.Cleanup(func() { _ = docColl.Close() })

	specs := []columnbatch.ColSpec{
		{Name: "id", Type: columnbatch.TypeInt64},
		{Name: "status", Type: columnbatch.TypeInt64},
		{Name: "amount", Type: columnbatch.TypeInt64},
	}

	b := columnbatch.GetBatch()
	defer columnbatch.PutBatch(b)
	const chunk = 64
	for start := 1; start <= rows; start += chunk {
		end := min(start+chunk-1, rows)
		b.ResetSchema(specs...)
		keys := make([][]byte, 0, end-start+1)
		if err := docColl.Update(func(wb *durable.WriteBatch) error {
			for i := start; i <= end; i++ {
				id := int64(i)
				st, stNull, amt, amtNull := genRow(id)
				var kb [8]byte
				binary.BigEndian.PutUint64(kb[:], uint64(id))
				keys = append(keys, append([]byte(nil), kb[:]...))
				b.Cols[0].AppendInt64(id)
				stJSON := "null"
				if stNull {
					b.Cols[1].AppendNull()
				} else {
					b.Cols[1].AppendInt64(st)
					stJSON = fmt.Sprintf("%d", st)
				}
				amtJSON := "null"
				if amtNull {
					b.Cols[2].AppendNull()
				} else {
					b.Cols[2].AppendInt64(amt)
					amtJSON = fmt.Sprintf("%d", amt)
				}
				doc := fmt.Sprintf(`{"id":%d,"status":%s,"amount":%s}`, id, stJSON, amtJSON)
				if err := wb.Put(kb[:], []byte(doc)); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			t.Fatalf("doc update: %v", err)
		}
		b.Rows = end - start + 1
		if err := colColl.PutColumnarBatches(keys, []*columnbatch.Batch{b}); err != nil {
			t.Fatalf("PutColumnarBatches: %v", err)
		}
	}

	colSnap, err := colColl.Snapshot()
	if err != nil {
		t.Fatalf("colSnap: %v", err)
	}
	t.Cleanup(func() { _ = colSnap.Close() })
	docSnap, err := docColl.Snapshot()
	if err != nil {
		t.Fatalf("docSnap: %v", err)
	}
	t.Cleanup(func() { _ = docSnap.Close() })
	schema := &query.ColumnarSchema{Columns: []string{"id", "status", "amount"}}
	return colColl, colSnap, docSnap, schema
}

func formatTestResult(r *query.Result) string {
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

func TestVCSDFilterAggJITAndDenseGroupParity(t *testing.T) {
	_, colSnap, docSnap, schema := buildColAndDocOrders(t, 2048, func(id int64) (int64, bool, int64, bool) {
		return id % 5, false, id * 10, false
	})
	colSrc := query.FromFileColumnar(colSnap, schema)
	docSrc := query.FromFile(docSnap)

	queries := []string{
		`SELECT SUM(amount), COUNT(*) FROM orders WHERE status = 1`,
		`SELECT SUM(amount), COUNT(*) FROM orders WHERE status != 2`,
		`SELECT SUM(amount), COUNT(*) FROM orders WHERE status < 3`,
		`SELECT SUM(amount), COUNT(*) FROM orders WHERE status <= 3`,
		`SELECT SUM(amount), COUNT(*) FROM orders WHERE status > 2`,
		`SELECT SUM(amount), COUNT(*) FROM orders WHERE status >= 2`,
		`SELECT SUM(amount), COUNT(*) FROM orders WHERE status = 999`,
		`SELECT COUNT(*) FROM orders WHERE status = 1`,
		`SELECT SUM(status), COUNT(*) FROM orders WHERE status >= 2`,
		`SELECT AVG(amount), COUNT(*) FROM orders WHERE status = 1`,
		`SELECT status, SUM(amount), COUNT(*) FROM orders GROUP BY status ORDER BY status ASC`,
		`SELECT status, SUM(amount), COUNT(*) FROM orders GROUP BY status ORDER BY status DESC LIMIT 3`,
		`SELECT status, COUNT(*) FROM orders GROUP BY status ORDER BY status ASC`,
	}

	for _, sql := range queries {
		t.Run(sql, func(t *testing.T) {
			stmt, err := query.PrepareStatement(sql)
			if err != nil {
				t.Fatalf("PrepareStatement: %v", err)
			}
			var got, want query.Exec
			defer got.Release()
			defer want.Release()
			got.Options.Workers = 1
			// Run twice so both cache-build (Layer 1) and cache-hit (Layer 2 JIT/dense) are verified.
			for run := 0; run < 2; run++ {
				if _, err := stmt.RunInto(&got, colSrc, nil); err != nil {
					t.Fatalf("col run %d: %v", run, err)
				}
				if _, err := stmt.RunInto(&want, docSrc, nil); err != nil {
					t.Fatalf("doc run %d: %v", run, err)
				}
				g := formatTestResult(&got.Result)
				w := formatTestResult(&want.Result)
				if g != w {
					t.Fatalf("run %d mismatch:\n got=%s\nwant=%s", run, g, w)
				}
			}
		})
	}
}

func TestVCSDFilterAggJITNullsAndOverflowAndInvalidation(t *testing.T) {
	t.Run("NullFilterAndNullValue", func(t *testing.T) {
		_, colSnap, docSnap, schema := buildColAndDocOrders(t, 512, func(id int64) (int64, bool, int64, bool) {
			return id % 4, id%7 == 0, id * 5, id%11 == 0
		})
		colSrc := query.FromFileColumnar(colSnap, schema)
		docSrc := query.FromFile(docSnap)
		for _, sql := range []string{
			`SELECT SUM(amount), COUNT(*) FROM orders WHERE status = 1`,
			`SELECT SUM(amount), COUNT(*) FROM orders WHERE status != 1`,
			`SELECT SUM(amount) FROM orders WHERE status = 1`,
			`SELECT COUNT(*) FROM orders WHERE status = 1`,
			`SELECT status, SUM(amount), COUNT(*) FROM orders GROUP BY status ORDER BY status ASC`,
		} {
			stmt, err := query.PrepareStatement(sql)
			if err != nil {
				t.Fatal(err)
			}
			var got, want query.Exec
			defer got.Release()
			defer want.Release()
			for run := 0; run < 2; run++ {
				if _, err := stmt.RunInto(&got, colSrc, nil); err != nil {
					t.Fatalf("%s col run %d: %v", sql, run, err)
				}
				if _, err := stmt.RunInto(&want, docSrc, nil); err != nil {
					t.Fatalf("%s doc run %d: %v", sql, run, err)
				}
				if formatTestResult(&got.Result) != formatTestResult(&want.Result) {
					t.Fatalf("%s run %d mismatch: got=%s want=%s", sql, run, formatTestResult(&got.Result), formatTestResult(&want.Result))
				}
			}
		}
	})

	t.Run("Int64OverflowFallsBackExact", func(t *testing.T) {
		_, colSnap, docSnap, schema := buildColAndDocOrders(t, 128, func(id int64) (int64, bool, int64, bool) {
			return id % 3, false, math.MaxInt64 - 10, false
		})
		colSrc := query.FromFileColumnar(colSnap, schema)
		docSrc := query.FromFile(docSnap)
		for _, sql := range []string{
			`SELECT SUM(amount), COUNT(*) FROM orders WHERE status = 1`,
			`SELECT status, SUM(amount), COUNT(*) FROM orders GROUP BY status ORDER BY status ASC`,
		} {
			stmt, err := query.PrepareStatement(sql)
			if err != nil {
				t.Fatal(err)
			}
			var got, want query.Exec
			defer got.Release()
			defer want.Release()
			for run := 0; run < 2; run++ {
				if _, err := stmt.RunInto(&got, colSrc, nil); err != nil {
					t.Fatalf("%s col run %d: %v", sql, run, err)
				}
				if _, err := stmt.RunInto(&want, docSrc, nil); err != nil {
					t.Fatalf("%s doc run %d: %v", sql, run, err)
				}
				if formatTestResult(&got.Result) != formatTestResult(&want.Result) {
					t.Fatalf("%s run %d mismatch: got=%s want=%s", sql, run, formatTestResult(&got.Result), formatTestResult(&want.Result))
				}
			}
		}
	})

	t.Run("MutationInvalidationAndSnapshotIsolation", func(t *testing.T) {
		colColl, snap1, _, schema := buildColAndDocOrders(t, 256, func(id int64) (int64, bool, int64, bool) {
			return id % 5, false, 10, false
		})
		stmtAgg, err := query.PrepareStatement(`SELECT SUM(amount), COUNT(*) FROM orders WHERE status = 1`)
		if err != nil {
			t.Fatal(err)
		}
		stmtGrp, err := query.PrepareStatement(`SELECT status, SUM(amount), COUNT(*) FROM orders GROUP BY status ORDER BY status ASC`)
		if err != nil {
			t.Fatal(err)
		}
		var e1, e2 query.Exec
		defer e1.Release()
		defer e2.Release()
		if _, err := stmtAgg.RunInto(&e1, query.FromFileColumnar(snap1, schema), nil); err != nil {
			t.Fatal(err)
		}
		if _, err := stmtAgg.RunInto(&e1, query.FromFileColumnar(snap1, schema), nil); err != nil {
			t.Fatal(err)
		}
		wantAgg1 := formatTestResult(&e1.Result)
		if _, err := stmtGrp.RunInto(&e1, query.FromFileColumnar(snap1, schema), nil); err != nil {
			t.Fatal(err)
		}
		wantGrp1 := formatTestResult(&e1.Result)

		// Append row id=257 (status=2, amount=100) and id=261 (status=1, amount=1000).
		b := columnbatch.GetBatch()
		defer columnbatch.PutBatch(b)
		b.ResetSchema(
			columnbatch.ColSpec{Name: "id", Type: columnbatch.TypeInt64},
			columnbatch.ColSpec{Name: "status", Type: columnbatch.TypeInt64},
			columnbatch.ColSpec{Name: "amount", Type: columnbatch.TypeInt64},
		)
		var k1, k2 [8]byte
		binary.BigEndian.PutUint64(k1[:], 257)
		binary.BigEndian.PutUint64(k2[:], 261)
		b.Cols[0].AppendInt64(257)
		b.Cols[1].AppendInt64(2)
		b.Cols[2].AppendInt64(100)
		b.Cols[0].AppendInt64(261)
		b.Cols[1].AppendInt64(1)
		b.Cols[2].AppendInt64(1000)
		b.Rows = 2
		if err := colColl.PutColumnarBatches([][]byte{k1[:], k2[:]}, []*columnbatch.Batch{b}); err != nil {
			t.Fatal(err)
		}
		snap2, err := colColl.Snapshot()
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = snap2.Close() }()

		if _, err := stmtAgg.RunInto(&e2, query.FromFileColumnar(snap2, schema), nil); err != nil {
			t.Fatal(err)
		}
		gotAgg2 := formatTestResult(&e2.Result)
		if gotAgg2 == wantAgg1 {
			t.Fatalf("snap2 returned stale cached agg result %s", gotAgg2)
		}
		if _, err := stmtGrp.RunInto(&e2, query.FromFileColumnar(snap2, schema), nil); err != nil {
			t.Fatal(err)
		}
		if formatTestResult(&e2.Result) == wantGrp1 {
			t.Fatalf("snap2 returned stale cached group result %s", wantGrp1)
		}

		// Old pinned snapshot must still return its original answer.
		if _, err := stmtAgg.RunInto(&e1, query.FromFileColumnar(snap1, schema), nil); err != nil {
			t.Fatal(err)
		}
		if formatTestResult(&e1.Result) != wantAgg1 {
			t.Fatalf("snap1 mutated: got=%s want=%s", formatTestResult(&e1.Result), wantAgg1)
		}
	})

	t.Run("WarmZeroAllocsAndConcurrent", func(t *testing.T) {
		snap, schema := setupVCSDOrders20k(t, false)
		src := query.FromFileColumnar(snap, schema)
		stmtAgg, err := query.PrepareStatement(`SELECT SUM(amount), COUNT(*) FROM orders WHERE status = 1`)
		if err != nil {
			t.Fatal(err)
		}
		stmtGrp, err := query.PrepareStatement(`SELECT status, SUM(amount), COUNT(*) FROM orders GROUP BY status`)
		if err != nil {
			t.Fatal(err)
		}
		var ex query.Exec
		defer ex.Release()
		ex.Options.Workers = 1
		if _, err := stmtAgg.RunInto(&ex, src, nil); err != nil {
			t.Fatal(err)
		}
		if _, err := stmtGrp.RunInto(&ex, src, nil); err != nil {
			t.Fatal(err)
		}
		prev := runtime.GOMAXPROCS(1)
		aAgg := testing.AllocsPerRun(50, func() {
			if _, err := stmtAgg.RunInto(&ex, src, nil); err != nil {
				t.Fatal(err)
			}
		})
		aGrp := testing.AllocsPerRun(50, func() {
			if _, err := stmtGrp.RunInto(&ex, src, nil); err != nil {
				t.Fatal(err)
			}
		})
		runtime.GOMAXPROCS(prev)
		if aAgg != 0 {
			t.Fatalf("filter_sum_count warm allocs = %.2f, want 0", aAgg)
		}
		if aGrp != 0 {
			t.Fatalf("groupby_sum_count warm allocs = %.2f, want 0", aGrp)
		}

		// Verify concurrent reads match single-threaded results.
		wantAgg := ""
		if _, err := stmtAgg.RunInto(&ex, src, nil); err != nil {
			t.Fatal(err)
		}
		wantAgg = formatTestResult(&ex.Result)
		wantGrp := ""
		if _, err := stmtGrp.RunInto(&ex, src, nil); err != nil {
			t.Fatal(err)
		}
		wantGrp = formatTestResult(&ex.Result)
		var wg sync.WaitGroup
		for g := 0; g < 4; g++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				var le query.Exec
				defer le.Release()
				for i := 0; i < 20; i++ {
					if _, err := stmtAgg.RunInto(&le, src, nil); err != nil {
						t.Errorf("concurrent agg: %v", err)
						return
					}
					if formatTestResult(&le.Result) != wantAgg {
						t.Errorf("concurrent agg mismatch")
						return
					}
					if _, err := stmtGrp.RunInto(&le, src, nil); err != nil {
						t.Errorf("concurrent grp: %v", err)
						return
					}
					if formatTestResult(&le.Result) != wantGrp {
						t.Errorf("concurrent grp mismatch")
						return
					}
				}
			}()
		}
		wg.Wait()
	})
}

func TestFileColumnarAggInstantJITAndOffHeapCache(t *testing.T) {
	_, colSnap, docSnap, schema := buildColAndDocOrders(t, 2048, func(id int64) (int64, bool, int64, bool) {
		return id % 10, id%13 == 0, id * 7, id%17 == 0
	})
	colSrc := query.FromFileColumnar(colSnap, schema)
	docSrc := query.FromFile(docSnap)

	queries := []string{
		`SELECT MIN(amount), MAX(amount), SUM(amount) FROM orders WHERE status = 1`,
		`SELECT MIN(amount), MAX(amount), SUM(amount) FROM orders WHERE status = 3`,
		`SELECT MIN(amount), MAX(amount), SUM(amount) FROM orders WHERE status = 7`,
		`SELECT MIN(amount), MAX(amount), SUM(amount) FROM orders WHERE status >= 4`,
		`SELECT MIN(amount), MAX(amount), SUM(amount), COUNT(*) FROM orders WHERE status = 2`,
		`SELECT COUNT(*) FROM orders WHERE status = 5`,
		`SELECT COUNT(*) FROM orders WHERE status = 99`,
	}
	for _, sql := range queries {
		stmt, err := query.PrepareStatement(sql)
		if err != nil {
			t.Fatal(err)
		}
		var got, want query.Exec
		defer got.Release()
		defer want.Release()
		for run := range 2 {
			if _, err := stmt.RunInto(&got, colSrc, nil); err != nil {
				t.Fatalf("%s col run %d: %v", sql, run, err)
			}
			if _, err := stmt.RunInto(&want, docSrc, nil); err != nil {
				t.Fatalf("%s doc run %d: %v", sql, run, err)
			}
			if formatTestResult(&got.Result) != formatTestResult(&want.Result) {
				t.Fatalf("%s run %d mismatch: got=%s want=%s", sql, run, formatTestResult(&got.Result), formatTestResult(&want.Result))
			}
		}
	}

	// Concurrent snapshot cache eviction stress (tests refcounted off-heap slice release).
	var wg sync.WaitGroup
	for g := range 4 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			stmt, err := query.PrepareStatement(fmt.Sprintf(`SELECT MIN(amount), MAX(amount), SUM(amount) FROM orders WHERE status = %d`, id))
			if err != nil {
				t.Errorf("prepare: %v", err)
				return
			}
			var ex query.Exec
			defer ex.Release()
			for range 15 {
				if _, err := stmt.RunInto(&ex, colSrc, nil); err != nil {
					t.Errorf("run: %v", err)
					return
				}
			}
		}(g)
	}
	wg.Wait()
}

func TestFileColumnarWaveBCRadixCompoundAndTopK(t *testing.T) {
	_, colSnap, docSnap, schema := buildColAndDocOrders(t, 4096, func(id int64) (int64, bool, int64, bool) {
		return (id - 1000) % 2500, false, (id * 17) % 10000, false
	})
	colSrc := query.FromFileColumnar(colSnap, schema)
	docSrc := query.FromFile(docSnap)

	queries := []string{
		// 3A: Negative keys, >1024 cardinality, MIN/MAX/AVG/SUM/COUNT via off-heap RadixParallelGroupAggExecutor.
		`SELECT status, COUNT(*), SUM(amount), MIN(amount), MAX(amount), AVG(amount) FROM orders GROUP BY status ORDER BY status ASC LIMIT 20`,
		`SELECT status, MIN(amount), MAX(amount) FROM orders GROUP BY status ORDER BY status DESC LIMIT 15`,
		// 3B: Multi-column compound AND/OR/NOT with varying runtime literals via InstantJITExecutor.
		`SELECT MIN(amount), MAX(amount), SUM(amount) FROM orders WHERE status >= 10 AND status <= 200 AND amount > 1000`,
		`SELECT MIN(amount), MAX(amount), SUM(amount) FROM orders WHERE status >= 50 AND status <= 500 AND amount > 2000`,
		`SELECT COUNT(*) FROM orders WHERE (status < 0 OR status > 1000) AND NOT (amount < 500)`,
		`SELECT SUM(amount), COUNT(*) FROM orders WHERE status = 5 OR status = 10 OR status = 15`,
		// 3C: Single-column int64 ORDER BY ... LIMIT K via DynamicTopKExecutor.
		`SELECT id, amount FROM orders ORDER BY amount DESC LIMIT 10`,
		`SELECT id, amount FROM orders ORDER BY amount ASC LIMIT 10`,
	}
	for _, sql := range queries {
		stmt, err := query.PrepareStatement(sql)
		if err != nil {
			t.Fatalf("Prepare %q: %v", sql, err)
		}
		var got, want query.Exec
		defer got.Release()
		defer want.Release()
		for run := range 2 {
			if _, err := stmt.RunInto(&got, colSrc, nil); err != nil {
				t.Fatalf("%s col run %d: %v", sql, run, err)
			}
			if _, err := stmt.RunInto(&want, docSrc, nil); err != nil {
				t.Fatalf("%s doc run %d: %v", sql, run, err)
			}
			// For Top-K ties on amount, compare projected amount values; for exact rows compare full result.
			if formatTestResult(&got.Result) != formatTestResult(&want.Result) {
				if sql == `SELECT id, amount FROM orders ORDER BY amount DESC LIMIT 10` || sql == `SELECT id, amount FROM orders ORDER BY amount ASC LIMIT 10` {
					if got.Result.RowCount != want.Result.RowCount {
						t.Fatalf("%s row count got=%d want=%d", sql, got.Result.RowCount, want.Result.RowCount)
					}
					for r := range got.Result.RowCount {
						if got.Result.Columns[1].Cells[r].String() != want.Result.Columns[1].Cells[r].String() {
							t.Fatalf("%s row %d amount mismatch: got=%s want=%s", sql, r, got.Result.Columns[1].Cells[r].String(), want.Result.Columns[1].Cells[r].String())
						}
					}
				} else {
					t.Fatalf("%s run %d mismatch:\n got=%s\nwant=%s", sql, run, formatTestResult(&got.Result), formatTestResult(&want.Result))
				}
			}
		}
	}

	// Null handling on compound filter-agg.
	_, colNull, docNull, nullSchema := buildColAndDocOrders(t, 2048, func(id int64) (int64, bool, int64, bool) {
		return id % 20, id%9 == 0, id * 3, id%11 == 0
	})
	for _, sql := range []string{
		`SELECT MIN(amount), MAX(amount), SUM(amount) FROM orders WHERE (status >= 2 AND status <= 12) OR amount > 5000`,
		`SELECT COUNT(*) FROM orders WHERE NOT (status = 3 AND amount < 100)`,
	} {
		stmt, err := query.PrepareStatement(sql)
		if err != nil {
			t.Fatal(err)
		}
		var got, want query.Exec
		defer got.Release()
		defer want.Release()
		if _, err := stmt.RunInto(&got, query.FromFileColumnar(colNull, nullSchema), nil); err != nil {
			t.Fatal(err)
		}
		if _, err := stmt.RunInto(&want, query.FromFile(docNull), nil); err != nil {
			t.Fatal(err)
		}
		if formatTestResult(&got.Result) != formatTestResult(&want.Result) {
			t.Fatalf("null %s mismatch: got=%s want=%s", sql, formatTestResult(&got.Result), formatTestResult(&want.Result))
		}
	}
}

func TestFileColumnarStrViewIsNullIsNotNullAnd3VL(t *testing.T) {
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

	docFile, err := os.OpenFile(filepath.Join(dir, "doc.vjc"), os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		t.Fatalf("open doc: %v", err)
	}
	t.Cleanup(func() { _ = docFile.Close() })
	docColl, err := durable.Create(docFile, durable.Options{})
	if err != nil {
		t.Fatalf("create doc: %v", err)
	}
	t.Cleanup(func() { _ = docColl.Close() })

	specs := []columnbatch.ColSpec{
		{Name: "id", Type: columnbatch.TypeInt64},
		{Name: "status", Type: columnbatch.TypeBytes},
		{Name: "region", Type: columnbatch.TypeBytes},
		{Name: "amount", Type: columnbatch.TypeInt64},
		{Name: "price", Type: columnbatch.TypeFloat64},
	}
	statuses := []string{"paid", "void", "pending", "paid_long_settlement_status"}
	regions := []string{"eu-west", "us-east", "ap-south-long-region", "eu-central-long"}

	// > 16384 rows to exercise multi-morsel DynamicTopKExecutor with StrView16 + IsNull/IsNotNull.
	const totalRows = 18000
	const chunk = 64
	b := columnbatch.GetBatch()
	defer columnbatch.PutBatch(b)
	for start := 0; start < totalRows; start += chunk {
		end := min(start+chunk, totalRows)
		b.ResetSchema(specs...)
		keys := make([][]byte, 0, end-start)
		if err := docColl.Update(func(wb *durable.WriteBatch) error {
			for i := start; i < end; i++ {
				id := int64(i + 1)
				var kb [8]byte
				binary.BigEndian.PutUint64(kb[:], uint64(id))
				keys = append(keys, append([]byte(nil), kb[:]...))
				b.Cols[0].AppendInt64(id)
				stJSON := "null"
				if i%7 == 0 {
					b.Cols[1].AppendNull()
				} else {
					st := statuses[i%len(statuses)]
					b.Cols[1].AppendBytes([]byte(st))
					stJSON = fmt.Sprintf("%q", st)
				}
				rgJSON := "null"
				if i%11 == 0 {
					b.Cols[2].AppendNull()
				} else {
					rg := regions[i%len(regions)]
					b.Cols[2].AppendBytes([]byte(rg))
					rgJSON = fmt.Sprintf("%q", rg)
				}
				amt := int64((i*37)%1000 - 200)
				amtJSON := "null"
				if i%13 == 0 {
					b.Cols[3].AppendNull()
				} else {
					b.Cols[3].AppendInt64(amt)
					amtJSON = fmt.Sprintf("%d", amt)
				}
				price := float64(i%500) * 0.5
				b.Cols[4].AppendFloat64(price)
				doc := fmt.Sprintf(`{"id":%d,"status":%s,"region":%s,"amount":%s,"price":%.1f}`, id, stJSON, rgJSON, amtJSON, price)
				if err := wb.Put(kb[:], []byte(doc)); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			t.Fatalf("doc update: %v", err)
		}
		b.Rows = end - start
		if err := colColl.PutColumnarBatches(keys, []*columnbatch.Batch{b}); err != nil {
			t.Fatalf("PutColumnarBatches: %v", err)
		}
	}

	colSnap, err := colColl.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = colSnap.Close() })
	docSnap, err := docColl.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = docSnap.Close() })

	schema := &query.ColumnarSchema{Columns: []string{"id", "status", "region", "amount", "price"}}
	colSrc := query.FromFileColumnar(colSnap, schema)
	docSrc := query.FromFile(docSnap)

	queries := []string{
		// FilterAgg standalone StrOpIsNull / StrOpIsNotNull
		`SELECT COUNT(*) FROM t WHERE status IS NULL`,
		`SELECT COUNT(*) FROM t WHERE status IS NOT NULL`,
		`SELECT SUM(amount), MIN(amount), MAX(amount) FROM t WHERE status IS NULL`,
		`SELECT SUM(price), MIN(price), MAX(price) FROM t WHERE status IS NOT NULL`,
		// 3VL NOT (status = 'void') must exclude NULL status rows!
		`SELECT COUNT(*) FROM t WHERE NOT (status = 'void')`,
		`SELECT SUM(amount), MIN(amount), MAX(amount) FROM t WHERE NOT (status = 'void')`,
		`SELECT COUNT(*) FROM t WHERE status IS NULL OR NOT (status = 'void')`,
		// MultiAgg with StrOpIsNull / StrOpIsNotNull / NOT(status='void')
		`SELECT COUNT(*), COUNT(amount), SUM(amount), SUM(price), MIN(price), MAX(price) FROM t WHERE status IS NULL`,
		`SELECT COUNT(*), COUNT(amount), SUM(amount), SUM(price), MIN(price), MAX(price) FROM t WHERE status IS NOT NULL AND region IS NOT NULL`,
		`SELECT COUNT(*), COUNT(amount), SUM(amount), SUM(price) FROM t WHERE NOT (status = 'void') AND region LIKE 'eu%'`,
		// TopK (multi-morsel > 16384 rows) with StrOpIsNull / StrOpIsNotNull / NOT(status='void')
		`SELECT id, status, price FROM t WHERE status IS NULL ORDER BY id DESC LIMIT 15`,
		`SELECT id, status, price FROM t WHERE status IS NOT NULL AND region LIKE 'eu%' ORDER BY id ASC LIMIT 15`,
		`SELECT id, status, price FROM t WHERE NOT (status = 'void') AND region IS NOT NULL ORDER BY id DESC LIMIT 15`,
		// Projection with StrOpIsNull / StrOpIsNotNull / NOT(status='void')
		`SELECT id, status, region FROM t WHERE status IS NULL AND region IS NULL LIMIT 20`,
		`SELECT id, status, region FROM t WHERE status IS NOT NULL AND NOT (status = 'void') LIMIT 20`,
	}

	formatNumericNormalized := func(r *query.Result) string {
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
				if c.Type() == query.TypeNumber {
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

	for _, sql := range queries {
		t.Run(sql, func(t *testing.T) {
			stmt, err := query.PrepareStatement(sql)
			if err != nil {
				t.Fatalf("PrepareStatement: %v", err)
			}
			defer stmt.Release()
			var got, want query.Exec
			defer got.Release()
			defer want.Release()
			got.Options.Workers = 1
			for run := range 2 {
				if _, err := stmt.RunInto(&got, colSrc, nil); err != nil {
					t.Fatalf("col run %d: %v", run, err)
				}
				if _, err := stmt.RunInto(&want, docSrc, nil); err != nil {
					t.Fatalf("doc run %d: %v", run, err)
				}
				g := formatNumericNormalized(&got.Result)
				w := formatNumericNormalized(&want.Result)
				if g != w {
					t.Fatalf("run %d mismatch:\n got=%s\nwant=%s", run, g, w)
				}
			}
		})
	}
}

func TestVCSDStrViewLikeILikeLargeInAnd3VLParity(t *testing.T) {
	dir := t.TempDir()
	colFile, err := os.OpenFile(filepath.Join(dir, "w13_col.vjc"), os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = colFile.Close() })
	colColl, err := durable.Create(colFile, durable.Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = colColl.Close() })

	docFile, err := os.OpenFile(filepath.Join(dir, "w13_doc.vjc"), os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = docFile.Close() })
	docColl, err := durable.Create(docFile, durable.Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = docColl.Close() })

	specs := []columnbatch.ColSpec{
		{Name: "id", Type: columnbatch.TypeInt64},
		{Name: "tenant_id", Type: columnbatch.TypeInt64},
		{Name: "qty", Type: columnbatch.TypeInt64},
		{Name: "amount", Type: columnbatch.TypeInt64},
		{Name: "label", Type: columnbatch.TypeBytes},
		{Name: "note", Type: columnbatch.TypeBytes},
		{Name: "status", Type: columnbatch.TypeBytes},
		{Name: "score", Type: columnbatch.TypeFloat64},
	}
	labels := []string{
		"Alpha-Node",
		"beta_mid_LONG_SUFFIX_VALUE",
		"Gamma-Core-Segment",
		"alpha-node",
		"DELTA_LONG_ITEM_LABEL_01",
		"x_mid_y",
	}
	notes := []string{
		"café-north",
		"CAFÉ-NORTH",
		"\u017fample-long", // Latin small letter long s folds to 's'
		"\u212aelvin-unit", // Kelvin sign folds to 'k'
		"plain-ascii-note",
		"naïve-long-entry-value",
	}
	statuses := make([]string, 24)
	for i := range statuses {
		statuses[i] = fmt.Sprintf("st_%02d", i)
	}

	const rows = 2048
	b := columnbatch.GetBatch()
	defer columnbatch.PutBatch(b)
	const chunk = 64
	for start := 0; start < rows; start += chunk {
		end := min(start+chunk, rows)
		b.ResetSchema(specs...)
		keys := make([][]byte, 0, end-start)
		if err := docColl.Update(func(wb *durable.WriteBatch) error {
			for i := start; i < end; i++ {
				id := int64(i + 1)
				var kb [8]byte
				binary.BigEndian.PutUint64(kb[:], uint64(id))
				keys = append(keys, append([]byte(nil), kb[:]...))
				b.Cols[0].AppendInt64(id)

				tenNull := i%19 == 0
				ten := int64((i % 120) * 100) // wide span >> 64
				tenJSON := "null"
				if tenNull {
					b.Cols[1].AppendNull()
				} else {
					b.Cols[1].AppendInt64(ten)
					tenJSON = fmt.Sprintf("%d", ten)
				}

				qtyNull := i%11 == 0
				qty := int64((i % 50) * 100)
				qtyJSON := "null"
				if qtyNull {
					b.Cols[2].AppendNull()
				} else {
					b.Cols[2].AppendInt64(qty)
					qtyJSON = fmt.Sprintf("%d", qty)
				}

				amtNull := i%13 == 0
				amt := int64((i*17)%1000 - 300)
				amtJSON := "null"
				if amtNull {
					b.Cols[3].AppendNull()
				} else {
					b.Cols[3].AppendInt64(amt)
					amtJSON = fmt.Sprintf("%d", amt)
				}

				lblNull := i%7 == 0
				lbl := labels[i%len(labels)]
				lblJSON := "null"
				if lblNull {
					b.Cols[4].AppendNull()
				} else {
					b.Cols[4].AppendBytes([]byte(lbl))
					lblJSON = fmt.Sprintf("%q", lbl)
				}

				noteNull := i%17 == 0
				note := notes[i%len(notes)]
				noteJSON := "null"
				if noteNull {
					b.Cols[5].AppendNull()
				} else {
					b.Cols[5].AppendBytes([]byte(note))
					noteJSON = fmt.Sprintf("%q", note)
				}

				st := statuses[i%len(statuses)]
				b.Cols[6].AppendBytes([]byte(st))

				sc := float64(i%200) * 0.25
				b.Cols[7].AppendFloat64(sc)

				doc := fmt.Sprintf(`{"id":%d,"tenant_id":%s,"qty":%s,"amount":%s,"label":%s,"note":%s,"status":%q,"score":%.2f}`,
					id, tenJSON, qtyJSON, amtJSON, lblJSON, noteJSON, st, sc)
				if err := wb.Put(kb[:], []byte(doc)); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			t.Fatalf("doc update: %v", err)
		}
		b.Rows = end - start
		if err := colColl.PutColumnarBatches(keys, []*columnbatch.Batch{b}); err != nil {
			t.Fatalf("PutColumnarBatches: %v", err)
		}
	}

	colSnap, err := colColl.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = colSnap.Close() })
	docSnap, err := docColl.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = docSnap.Close() })

	schema := &query.ColumnarSchema{Columns: []string{"id", "tenant_id", "qty", "amount", "label", "note", "status", "score"}}
	colSrc := query.FromFileColumnar(colSnap, schema)
	docSrc := query.FromFile(docSnap)

	largeIntList := "0"
	for i := 1; i < 25; i++ {
		largeIntList += fmt.Sprintf(", %d", i*300)
	}
	largeStrList := "'st_00'"
	for i := 1; i < 16; i++ {
		largeStrList += fmt.Sprintf(", 'st_%02d'", i)
	}

	queries := []string{
		// Exact, prefix, contains LIKE & ILIKE on ASCII column
		`SELECT COUNT(*) FROM t WHERE label LIKE 'Alpha-Node'`,
		`SELECT COUNT(*), SUM(amount), MIN(amount), MAX(amount) FROM t WHERE label ILIKE 'alpha-node'`,
		`SELECT COUNT(*) FROM t WHERE label LIKE 'Gamma%'`,
		`SELECT COUNT(*), SUM(amount) FROM t WHERE label ILIKE 'gamma%'`,
		`SELECT COUNT(*) FROM t WHERE label LIKE '%mid%'`,
		`SELECT COUNT(*), SUM(amount), SUM(score) FROM t WHERE label ILIKE '%long%'`,
		`SELECT COUNT(*) FROM t WHERE label LIKE '%'`,
		`SELECT COUNT(*) FROM t WHERE label LIKE '%%'`,
		`SELECT COUNT(*) FROM t WHERE NOT (label ILIKE 'alpha%')`,
		// Wildcard forms that must bail out cleanly
		`SELECT COUNT(*) FROM t WHERE label LIKE '%Node'`,
		`SELECT COUNT(*) FROM t WHERE label LIKE 'Alpha_Node'`,
		`SELECT COUNT(*) FROM t WHERE label LIKE 'Alpha%Node'`,
		// Non-ASCII ILIKE must fall back and preserve Unicode simple case folding
		`SELECT COUNT(*) FROM t WHERE note ILIKE 'café-north'`,
		`SELECT COUNT(*) FROM t WHERE note ILIKE 's%'`,
		`SELECT COUNT(*) FROM t WHERE note ILIKE 'k%'`,
		`SELECT COUNT(*) FROM t WHERE note ILIKE '%é%'`,
		`SELECT COUNT(*), SUM(amount) FROM t WHERE note ILIKE 'CAFÉ%'`,
		// Large wide-span int64 IN and NOT IN + 3VL NULL literal
		fmt.Sprintf(`SELECT COUNT(*), SUM(amount), MIN(amount), MAX(amount) FROM t WHERE tenant_id IN (%s)`, largeIntList),
		fmt.Sprintf(`SELECT COUNT(*), SUM(amount) FROM t WHERE NOT (tenant_id IN (%s))`, largeIntList),
		fmt.Sprintf(`SELECT COUNT(*) FROM t WHERE tenant_id IN (%s, NULL)`, largeIntList),
		fmt.Sprintf(`SELECT COUNT(*) FROM t WHERE NOT (tenant_id IN (%s, NULL))`, largeIntList),
		// Dict-backed string IN (non-null) and nullable string IN fallback
		fmt.Sprintf(`SELECT COUNT(*), SUM(amount) FROM t WHERE status IN (%s)`, largeStrList),
		fmt.Sprintf(`SELECT COUNT(*) FROM t WHERE NOT (status IN (%s))`, largeStrList),
		`SELECT COUNT(*) FROM t WHERE label IN ('Alpha-Node', 'alpha-node', 'Gamma-Core-Segment')`,
		// SQL-expanded IS [NOT] DISTINCT FROM over nullable int64 columns
		`SELECT COUNT(*), SUM(amount) FROM t WHERE (tenant_id != qty) OR (tenant_id IS NULL AND qty IS NOT NULL) OR (tenant_id IS NOT NULL AND qty IS NULL)`,
		`SELECT COUNT(*), SUM(amount) FROM t WHERE (tenant_id = qty) OR (tenant_id IS NULL AND qty IS NULL)`,
		// Grouped queries combining ILIKE, large IN, and string IN
		fmt.Sprintf(`SELECT status, COUNT(*), SUM(amount) FROM t WHERE tenant_id IN (%s) AND label ILIKE '%%long%%' GROUP BY status ORDER BY status ASC`, largeIntList),
		fmt.Sprintf(`SELECT status, COUNT(*), SUM(score) FROM t WHERE status IN (%s) AND note ILIKE 's%%' GROUP BY status ORDER BY status ASC`, largeStrList),
	}

	formatNumericNormalized := func(r *query.Result) string {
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
				if c.Type() == query.TypeNumber {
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

	for _, sql := range queries {
		t.Run(sql, func(t *testing.T) {
			stmt, err := query.PrepareStatement(sql)
			if err != nil {
				t.Fatalf("PrepareStatement: %v", err)
			}
			defer stmt.Release()
			var got, want query.Exec
			defer got.Release()
			defer want.Release()
			got.Options.Workers = 1
			if _, err := stmt.RunInto(&got, colSrc, nil); err != nil {
				t.Fatalf("col run: %v", err)
			}
			if _, err := stmt.RunInto(&want, docSrc, nil); err != nil {
				t.Fatalf("doc run: %v", err)
			}
			g := formatNumericNormalized(&got.Result)
			w := formatNumericNormalized(&want.Result)
			if g != w {
				t.Fatalf("mismatch for %q:\n got=%s\nwant=%s", sql, g, w)
			}
		})
	}
}

func TestVCSDWave14MultiKeyNullableTopNParity(t *testing.T) {
	colSrc, docSrc, cleanup := buildVCSDWave14TopNFixture(t, 2048)
	defer cleanup()

	queries := []string{
		`SELECT id, priority, amount FROM t ORDER BY priority ASC, id ASC LIMIT 20`,
		`SELECT id, priority, amount FROM t ORDER BY priority DESC, id ASC LIMIT 20`,
		`SELECT id, priority, amount FROM t ORDER BY priority ASC NULLS FIRST, id ASC LIMIT 20`,
		`SELECT id, priority, amount FROM t ORDER BY priority DESC NULLS LAST, id ASC LIMIT 20`,
		`SELECT id, priority, status, amount FROM t ORDER BY priority DESC NULLS LAST, status ASC NULLS FIRST, amount DESC NULLS LAST, id ASC LIMIT 32`,
		`SELECT id, score, status FROM t ORDER BY score DESC NULLS LAST, status ASC NULLS FIRST, id ASC LIMIT 24`,
		`SELECT id, score FROM t ORDER BY score ASC, id DESC LIMIT 20`,
		`SELECT id, flag, amount FROM t ORDER BY flag DESC NULLS LAST, amount ASC NULLS FIRST, id ASC LIMIT 24`,
		`SELECT id, dec_val, id FROM t ORDER BY dec_val DESC NULLS FIRST, id ASC LIMIT 20`,
		`SELECT id, all_null, status FROM t ORDER BY all_null ASC NULLS LAST, status ASC NULLS FIRST, id DESC LIMIT 12`,
		`SELECT id, all_null, id FROM t ORDER BY all_null DESC NULLS FIRST, id ASC LIMIT 12`,
		`SELECT id, few_nn FROM t ORDER BY few_nn DESC NULLS LAST, id ASC LIMIT 12`,
		`SELECT id, few_nn FROM t ORDER BY few_nn DESC NULLS FIRST, id ASC LIMIT 12`,
		`SELECT id, few_nn FROM t ORDER BY few_nn ASC NULLS LAST, id ASC LIMIT 12`,
		`SELECT id, priority, amount FROM t WHERE status = 'active' AND amount > 10 ORDER BY priority DESC NULLS LAST, amount ASC NULLS FIRST, id ASC LIMIT 16`,
		`SELECT id, priority FROM t ORDER BY priority DESC, id ASC LIMIT 0`,
	}

	formatRows := func(r *query.Result) string {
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
				if c.Type() == query.TypeNumber {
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

	for _, sql := range queries {
		t.Run(sql, func(t *testing.T) {
			stmt, err := query.PrepareStatement(sql)
			if err != nil {
				t.Fatalf("PrepareStatement: %v", err)
			}
			defer stmt.Release()
			var got, want query.Exec
			defer got.Release()
			defer want.Release()
			got.Options.Workers = 1
			if _, err := stmt.RunInto(&got, colSrc, nil); err != nil {
				t.Fatalf("col run: %v", err)
			}
			if _, err := stmt.RunInto(&want, docSrc, nil); err != nil {
				t.Fatalf("doc run: %v", err)
			}
			g, w := formatRows(&got.Result), formatRows(&want.Result)
			if g != w {
				t.Fatalf("mismatch for %q:\n got=%s\nwant=%s", sql, g, w)
			}
		})
	}
}

func buildVCSDWave14TopNFixture(tb testing.TB, rows int) (colSrc, docSrc query.Source, cleanup func()) {
	tb.Helper()
	dir := tb.TempDir()
	colFile, err := os.OpenFile(filepath.Join(dir, "w14_col.vjc"), os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		tb.Fatal(err)
	}
	colColl, err := durable.Create(colFile, durable.Options{})
	if err != nil {
		_ = colFile.Close()
		tb.Fatal(err)
	}
	docFile, err := os.OpenFile(filepath.Join(dir, "w14_doc.vjc"), os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		_ = colColl.Close()
		_ = colFile.Close()
		tb.Fatal(err)
	}
	docColl, err := durable.Create(docFile, durable.Options{})
	if err != nil {
		_ = docFile.Close()
		_ = colColl.Close()
		_ = colFile.Close()
		tb.Fatal(err)
	}
	specs := []columnbatch.ColSpec{
		{Name: "id", Type: columnbatch.TypeInt64},
		{Name: "priority", Type: columnbatch.TypeInt64},
		{Name: "score", Type: columnbatch.TypeFloat64},
		{Name: "amount", Type: columnbatch.TypeInt64},
		{Name: "flag", Type: columnbatch.TypeBool},
		{Name: "status", Type: columnbatch.TypeBytes},
		{Name: "dec_val", Type: columnbatch.TypeDecimal, Scale: 2},
		{Name: "all_null", Type: columnbatch.TypeInt64},
		{Name: "few_nn", Type: columnbatch.TypeInt64},
	}
	statuses := []string{"active", "pending", "paused", "closed"}
	b := columnbatch.GetBatch()
	defer columnbatch.PutBatch(b)
	const chunk = 64
	for start := 0; start < rows; start += chunk {
		end := min(start+chunk, rows)
		b.ResetSchema(specs...)
		keys := make([][]byte, 0, end-start)
		if err := docColl.Update(func(wb *durable.WriteBatch) error {
			for i := start; i < end; i++ {
				id := int64(i + 1)
				var kb [8]byte
				binary.BigEndian.PutUint64(kb[:], uint64(id))
				keys = append(keys, append([]byte(nil), kb[:]...))
				b.Cols[0].AppendInt64(id)

				prioJSON := "null"
				if i%4 != 0 {
					v := int64(i % 5)
					b.Cols[1].AppendInt64(v)
					prioJSON = fmt.Sprintf("%d", v)
				} else {
					b.Cols[1].AppendNull()
				}

				scoreJSON := "null"
				if i%5 != 0 {
					v := float64((i%7)*10) + 0.5
					b.Cols[2].AppendFloat64(v)
					scoreJSON = fmt.Sprintf("%.2f", v)
				} else {
					b.Cols[2].AppendNull()
				}

				amtJSON := "null"
				if i%6 != 0 {
					v := int64((i * 19) % 100)
					b.Cols[3].AppendInt64(v)
					amtJSON = fmt.Sprintf("%d", v)
				} else {
					b.Cols[3].AppendNull()
				}

				flagJSON := "null"
				if i%7 != 0 {
					v := (i % 2) == 0
					b.Cols[4].AppendBool(v)
					flagJSON = fmt.Sprintf("%t", v)
				} else {
					b.Cols[4].AppendNull()
				}

				stJSON := "null"
				if i%8 != 0 {
					st := statuses[i%len(statuses)]
					b.Cols[5].AppendBytes([]byte(st))
					stJSON = fmt.Sprintf("%q", st)
				} else {
					b.Cols[5].AppendNull()
				}

				decJSON := "null"
				if i%9 != 0 {
					v := int64((i%11)*125 - 500)
					b.Cols[6].AppendInt64(v)
					decJSON = fmt.Sprintf("%.2f", float64(v)/100.0)
				} else {
					b.Cols[6].AppendNull()
				}

				b.Cols[7].AppendNull()

				fewJSON := "null"
				if i == 11 || i == 123 || i == 777 {
					v := int64(i)
					b.Cols[8].AppendInt64(v)
					fewJSON = fmt.Sprintf("%d", v)
				} else {
					b.Cols[8].AppendNull()
				}

				doc := fmt.Sprintf(`{"id":%d,"priority":%s,"score":%s,"amount":%s,"flag":%s,"status":%s,"dec_val":%s,"all_null":null,"few_nn":%s}`,
					id, prioJSON, scoreJSON, amtJSON, flagJSON, stJSON, decJSON, fewJSON)
				if err := wb.Put(kb[:], []byte(doc)); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			tb.Fatalf("doc update: %v", err)
		}
		b.Rows = end - start
		if err := colColl.PutColumnarBatches(keys, []*columnbatch.Batch{b}); err != nil {
			tb.Fatalf("PutColumnarBatches: %v", err)
		}
	}
	colSnap, err := colColl.Snapshot()
	if err != nil {
		tb.Fatal(err)
	}
	docSnap, err := docColl.Snapshot()
	if err != nil {
		_ = colSnap.Close()
		tb.Fatal(err)
	}
	schema := &query.ColumnarSchema{Columns: []string{"id", "priority", "score", "amount", "flag", "status", "dec_val", "all_null", "few_nn"}}
	return query.FromFileColumnar(colSnap, schema), query.FromFile(docSnap), func() {
		_ = colSnap.Close()
		_ = docSnap.Close()
		_ = colColl.Close()
		_ = colFile.Close()
		_ = docColl.Close()
		_ = docFile.Close()
	}
}

func BenchmarkVCSDWave14MultiKeyTopN(b *testing.B) {
	colSrc, _, cleanup := buildVCSDWave14TopNFixture(b, 20_000)
	defer cleanup()

	cases := []struct {
		name string
		sql  string
	}{
		{"MultiKey_Nullable_Ties", `SELECT id, priority, status, amount FROM t ORDER BY priority DESC NULLS LAST, status ASC NULLS FIRST, amount DESC NULLS LAST, id ASC LIMIT 32`},
		{"Nullable_NullsFirst", `SELECT id, priority, amount FROM t ORDER BY priority DESC NULLS FIRST, id ASC LIMIT 32`},
		{"Nullable_NullsLast", `SELECT id, priority, amount FROM t ORDER BY priority DESC NULLS LAST, id ASC LIMIT 32`},
		{"Float64_Nullable_TieBreak", `SELECT id, score, status FROM t ORDER BY score DESC NULLS LAST, status ASC NULLS FIRST, id ASC LIMIT 32`},
	}

	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			stmt, err := query.PrepareStatement(tc.sql)
			if err != nil {
				b.Fatal(err)
			}
			defer stmt.Release()
			var ex query.Exec
			defer ex.Release()
			ex.Options.Workers = 1
			if _, err := stmt.RunInto(&ex, colSrc, nil); err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				if _, err := stmt.RunInto(&ex, colSrc, nil); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
