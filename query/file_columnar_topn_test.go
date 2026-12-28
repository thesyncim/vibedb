package query_test

import (
	"encoding/binary"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/internal/columnbatch"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/store/durable"
)

func TestFileColumnarTopNAndGroupByOrderAndCountStar(t *testing.T) {
	// Build a 12,000-row columnar table (> columnarParallelMinRows = 8192)
	// with ties, NULLs, composite keys, and >10,000 groups to exercise both
	// single-worker and multi-worker parallel paths under -race.
	const totalRows = 12000
	path := filepath.Join(t.TempDir(), "analytics.vjc")
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		t.Fatalf("os.OpenFile: %v", err)
	}
	t.Cleanup(func() { _ = f.Close() })
	col, err := durable.Create(f, durable.Options{})
	if err != nil {
		t.Fatalf("durable.Create: %v", err)
	}
	t.Cleanup(func() { _ = col.Close() })

	regions := []string{"us-east", "us-west", "eu-west", "ap-south"}
	for start := 0; start < totalRows; start += 2000 {
		end := min(start+2000, totalRows)
		n := end - start
		keys := make([][]byte, n)
		batch := columnbatch.GetBatch()
		batch.ResetSchema(
			columnbatch.ColSpec{Name: "id", Type: columnbatch.TypeInt64},
			columnbatch.ColSpec{Name: "grp", Type: columnbatch.TypeInt64},
			columnbatch.ColSpec{Name: "score", Type: columnbatch.TypeFloat64},
			columnbatch.ColSpec{Name: "region", Type: columnbatch.TypeBytes},
		)
		for i := 0; i < n; i++ {
			id := start + i
			var k [8]byte
			binary.BigEndian.PutUint64(k[:], uint64(id))
			keys[i] = k[:]
			batch.Cols[0].AppendInt64(int64(id))
			if id%100 == 0 {
				batch.Cols[1].AppendNull()
			} else {
				batch.Cols[1].AppendInt64(int64(id % 10500))
			}
			if id%1000 == 0 {
				batch.Cols[2].AppendNull()
			} else {
				// Deliberate ties on score (bucketed by 100).
				batch.Cols[2].AppendFloat64(float64((id*37)%500) / 10.0)
			}
			if id%500 == 0 {
				batch.Cols[3].AppendNull()
			} else {
				batch.Cols[3].AppendBytes([]byte(regions[id%len(regions)]))
			}
		}
		batch.Rows = n
		putErr := col.PutColumnarBatch(keys, batch)
		columnbatch.PutBatch(batch)
		if putErr != nil {
			t.Fatalf("PutColumnarBatch: %v", putErr)
		}
	}

	snap, err := col.Snapshot()
	if err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	defer func() { _ = snap.Close() }()
	schema := &query.ColumnarSchema{Columns: []string{"id", "grp", "score", "region"}}
	src := query.FromFileColumnar(snap, schema)

	queries := []struct {
		name string
		sql  string
	}{
		{"count_all", `SELECT COUNT(*) FROM t`},
		{"top_n_desc_asc_ties", `SELECT id, score, region FROM t ORDER BY score DESC, id ASC LIMIT 15`},
		{"top_n_asc_nulls_last", `SELECT id, score FROM t ORDER BY score ASC NULLS LAST, id ASC LIMIT 15`},
		{"top_n_desc_nulls_first", `SELECT id, score FROM t ORDER BY score DESC NULLS FIRST, id ASC LIMIT 15`},
		{"top_n_where", `SELECT id, score, region FROM t WHERE region = 'us-east' ORDER BY score DESC, id ASC LIMIT 10`},
		{"top_n_limit_zero", `SELECT id, score FROM t ORDER BY score DESC LIMIT 0`},
		{"group_by_low_order", `SELECT region, COUNT(*), SUM(score) FROM t GROUP BY region ORDER BY region ASC NULLS LAST`},
		{"group_by_many_groups", `SELECT grp, COUNT(*), SUM(score) FROM t GROUP BY grp ORDER BY grp ASC NULLS FIRST LIMIT 25`},
	}

	for _, tc := range queries {
		t.Run(tc.name, func(t *testing.T) {
			stmt, err := query.PrepareStatement(tc.sql)
			if err != nil {
				t.Fatalf("PrepareStatement(%q): %v", tc.sql, err)
			}
			var e1, e4 query.Exec
			defer e1.Release()
			defer e4.Release()
			e1.Options.Workers = 1
			e4.Options.Workers = 4

			if _, err := stmt.RunInto(&e1, src, nil); err != nil {
				t.Fatalf("RunInto(w=1): %v", err)
			}
			if _, err := stmt.RunInto(&e4, src, nil); err != nil {
				t.Fatalf("RunInto(w=4): %v", err)
			}
			if !e1.Stats.ColumnarScan || !e4.Stats.ColumnarScan {
				t.Fatalf("expected ColumnarScan=true, got w1=%v w4=%v", e1.Stats.ColumnarScan, e4.Stats.ColumnarScan)
			}
			if e1.Result.RowCount != e4.Result.RowCount {
				t.Fatalf("RowCount mismatch: w1=%d w4=%d", e1.Result.RowCount, e4.Result.RowCount)
			}
			for r := 0; r < e1.Result.RowCount; r++ {
				for c := range e1.Result.Columns {
					c1 := e1.Result.Columns[c].Cells[r]
					c4 := e4.Result.Columns[c].Cells[r]
					if c1.Type() != c4.Type() {
						t.Fatalf("row %d col %d type mismatch: %v vs %v", r, c, c1.Type(), c4.Type())
					}
					switch c1.Type() {
					case query.TypeNumber:
						f1, _ := c1.Float64()
						f4, _ := c4.Float64()
						if math.Abs(f1-f4) > 1e-6 {
							t.Fatalf("row %d col %d float mismatch: %v vs %v", r, c, f1, f4)
						}
					case query.TypeString:
						s1 := c1.String()
						s4 := c4.String()
						if s1 != s4 {
							t.Fatalf("row %d col %d string mismatch: %q vs %q", r, c, s1, s4)
						}
					}
				}
			}
		})
	}
}

func TestFileColumnarGroupByMixedNullLeavesAndTopNEdgeCases(t *testing.T) {
	dir := t.TempDir()
	f, err := os.Create(filepath.Join(dir, "mixed_nulls.vdb"))
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	col, err := durable.Create(f, durable.Options{})
	if err != nil {
		_ = f.Close()
		t.Fatalf("durable.Create: %v", err)
	}
	defer func() {
		_ = col.Close()
		_ = f.Close()
	}()

	// Insert 12,000 rows spanning multiple 64 KiB leaves.
	// Rows 0..11,998 have NO NULLs in grp (values 0..9); row 11,999 has grp=NULL.
	// Thus earlier leaves have !gCol.HasNulls() while the final leaf has gCol.HasNulls().
	// Also include math.NaN() in score on row 100 and a long descending text column.
	const totalRows = 12000
	const batchRows = 2000
	for start := 0; start < totalRows; start += batchRows {
		n := min(batchRows, totalRows-start)
		keys := make([][]byte, n)
		batch := columnbatch.GetBatch()
		batch.ResetSchema(
			columnbatch.ColSpec{Name: "id", Type: columnbatch.TypeInt64},
			columnbatch.ColSpec{Name: "grp", Type: columnbatch.TypeInt64},
			columnbatch.ColSpec{Name: "score", Type: columnbatch.TypeFloat64},
			columnbatch.ColSpec{Name: "label", Type: columnbatch.TypeBytes},
		)
		for i := 0; i < n; i++ {
			id := start + i
			var k [8]byte
			binary.BigEndian.PutUint64(k[:], uint64(id))
			keys[i] = k[:]
			batch.Cols[0].AppendInt64(int64(id))
			if id == totalRows-1 {
				batch.Cols[1].AppendNull()
			} else {
				batch.Cols[1].AppendInt64(int64(id % 10))
			}
			if id == totalRows-1 {
				batch.Cols[2].AppendFloat64(math.NaN())
			} else {
				batch.Cols[2].AppendFloat64(float64(id + 1))
			}
			// Strictly descending strings so ORDER BY label ASC evicts on every row.
			lbl := fmt.Sprintf("%06d-%s", totalRows-id, strings.Repeat("x", 64))
			batch.Cols[3].AppendBytes([]byte(lbl))
		}
		batch.Rows = n
		putErr := col.PutColumnarBatch(keys, batch)
		columnbatch.PutBatch(batch)
		if putErr != nil {
			t.Fatalf("PutColumnarBatch: %v", putErr)
		}
	}

	snap, err := col.Snapshot()
	if err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	defer func() { _ = snap.Close() }()
	schema := &query.ColumnarSchema{Columns: []string{"id", "grp", "score", "label"}}
	src := query.FromFileColumnar(snap, schema)

	// 1. GROUP BY grp across mixed non-null / nullable leaves: must have exactly 11 groups (0..9 + NULL).
	for _, workers := range []int{1, 4} {
		stmt, err := query.PrepareStatement(`SELECT grp, COUNT(*) FROM t GROUP BY grp ORDER BY grp ASC NULLS LAST`)
		if err != nil {
			t.Fatalf("PrepareStatement: %v", err)
		}
		var e query.Exec
		defer e.Release()
		e.Options.Workers = workers
		if _, err := stmt.RunInto(&e, src, nil); err != nil {
			t.Fatalf("RunInto(w=%d): %v", workers, err)
		}
		if e.Result.RowCount != 11 {
			t.Fatalf("GROUP BY mixed-null leaves (w=%d): got %d groups, want 11", workers, e.Result.RowCount)
		}
		var totalCnt int64
		for r := 0; r < e.Result.RowCount; r++ {
			cnt, _ := e.Result.Columns[1].Cells[r].Int64()
			totalCnt += cnt
			if r < 9 {
				want := int64(totalRows / 10)
				if cnt != want {
					t.Fatalf("w=%d group %d count = %d, want %d", workers, r, cnt, want)
				}
			} else if r == 9 {
				// id=11999 (which would be %10 == 9) is NULL instead.
				want := int64(totalRows/10 - 1)
				if cnt != want {
					t.Fatalf("w=%d group 9 count = %d, want %d", workers, cnt, want)
				}
			} else {
				if e.Result.Columns[0].Cells[r].Type() != query.TypeNull || cnt != 1 {
					t.Fatalf("w=%d final group = (%v, %d), want (NULL, 1)", workers, e.Result.Columns[0].Cells[r].Type(), cnt)
				}
			}
		}
		if totalCnt != totalRows {
			t.Fatalf("w=%d totalCnt = %d, want %d", workers, totalCnt, totalRows)
		}
	}

	// 2. Top-N ASC on Float64 containing NaN: NaN must sort AFTER finite values and never win.
	for _, workers := range []int{1, 4} {
		stmt, err := query.PrepareStatement(`SELECT id, score FROM t ORDER BY score ASC, id ASC LIMIT 5`)
		if err != nil {
			t.Fatalf("PrepareStatement: %v", err)
		}
		var e query.Exec
		defer e.Release()
		e.Options.Workers = workers
		if _, err := stmt.RunInto(&e, src, nil); err != nil {
			t.Fatalf("RunInto(w=%d): %v", workers, err)
		}
		if e.Result.RowCount != 5 {
			t.Fatalf("Top-N NaN (w=%d): RowCount = %d, want 5", workers, e.Result.RowCount)
		}
		for r := 0; r < 5; r++ {
			v, _ := e.Result.Columns[1].Cells[r].Float64()
			want := float64(r + 1)
			if math.IsNaN(v) || v != want {
				t.Fatalf("Top-N NaN (w=%d) row %d: got score=%v, want %v", workers, r, v, want)
			}
		}
	}

	// 3. Top-N with ORDER BY column NOT in SELECT list + pathological descending strings.
	for _, workers := range []int{1, 4} {
		stmt, err := query.PrepareStatement(`SELECT id FROM t ORDER BY label ASC LIMIT 5`)
		if err != nil {
			t.Fatalf("PrepareStatement: %v", err)
		}
		var e query.Exec
		defer e.Release()
		e.Options.Workers = workers
		if _, err := stmt.RunInto(&e, src, nil); err != nil {
			t.Fatalf("RunInto(w=%d): %v", workers, err)
		}
		if e.Result.RowCount != 5 {
			t.Fatalf("Top-N non-projected order (w=%d): RowCount = %d, want 5", workers, e.Result.RowCount)
		}
		for r := 0; r < 5; r++ {
			gotID, _ := e.Result.Columns[0].Cells[r].Int64()
			wantID := int64(totalRows - 1 - r)
			if gotID != wantID {
				t.Fatalf("Top-N non-projected order (w=%d) row %d: got id=%d, want %d", workers, r, gotID, wantID)
			}
		}
	}
}
