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

func TestVCSBFilterAggJITAndDenseGroupParity(t *testing.T) {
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

func TestVCSBFilterAggJITNullsAndOverflowAndInvalidation(t *testing.T) {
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
		snap, schema := setupVCSBOrders20k(t, false)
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
