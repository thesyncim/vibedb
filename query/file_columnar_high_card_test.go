package query_test

import (
	"encoding/binary"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"testing"

	"github.com/thesyncim/vibedb/internal/columnbatch"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/store/durable"
)

func TestFileColumnarHighCardGroupByEdgeCases(t *testing.T) {
	const totalRows = 12000
	const chunk = 2000

	path := filepath.Join(t.TempDir(), "highcard_edges.vjc")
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

	specs := []columnbatch.ColSpec{
		{Name: "id", Type: columnbatch.TypeInt64},
		{Name: "neg_dense", Type: columnbatch.TypeInt64},  // -2500..2499 + NULL
		{Name: "sparse_k", Type: columnbatch.TypeInt64},   // extreme int64s (MinInt64, MaxInt64, sparse) + NULL
		{Name: "spill_k", Type: columnbatch.TypeInt64},    // first 6k dense 0..999, next 6k sparse > 10M
		{Name: "str_k", Type: columnbatch.TypeBytes},      // 2000 distinct strings (exercises general partitioned merge)
		{Name: "all_null_k", Type: columnbatch.TypeInt64}, // all NULL
		{Name: "amt", Type: columnbatch.TypeFloat64},      // non-null float64
		{Name: "qty", Type: columnbatch.TypeInt64},        // non-null int64
		{Name: "null_amt", Type: columnbatch.TypeFloat64}, // non-null in first 6k, nullable in last 6k
	}

	batch := columnbatch.GetBatch()
	defer columnbatch.PutBatch(batch)

	for start := 0; start < totalRows; start += chunk {
		n := min(chunk, totalRows-start)
		batch.ResetSchema(specs...)
		keys := make([][]byte, n)
		for i := 0; i < n; i++ {
			id := int64(start + i)
			k := make([]byte, 8)
			binary.BigEndian.PutUint64(k, uint64(id))
			keys[i] = k

			batch.Cols[0].AppendInt64(id)
			if id%250 == 0 {
				batch.Cols[1].AppendNull()
			} else {
				batch.Cols[1].AppendInt64((id % 5000) - 2500)
			}
			switch {
			case id%300 == 0:
				batch.Cols[2].AppendNull()
			case id%1000 == 1:
				batch.Cols[2].AppendInt64(math.MinInt64)
			case id%1000 == 2:
				batch.Cols[2].AppendInt64(math.MaxInt64)
			default:
				batch.Cols[2].AppendInt64((id % 1500) * 1_000_003)
			}
			if id < 6000 {
				batch.Cols[3].AppendInt64(id % 1000)
			} else {
				batch.Cols[3].AppendInt64(10_000_000 + (id%1000)*100_003)
			}
			batch.Cols[4].AppendString(fmt.Sprintf("k-%04d", id%2000))
			batch.Cols[5].AppendNull()
			batch.Cols[6].AppendFloat64(float64((id%100)+1) * 0.25)
			batch.Cols[7].AppendInt64((id % 50) + 1)
			if id >= 6000 && id%3 == 0 {
				batch.Cols[8].AppendNull()
			} else {
				batch.Cols[8].AppendFloat64(float64((id%20)+1) * 1.5)
			}
		}
		batch.Rows = n
		if err := col.PutColumnarBatch(keys, batch); err != nil {
			t.Fatalf("PutColumnarBatch: %v", err)
		}
	}

	snap, err := col.Snapshot()
	if err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	defer func() { _ = snap.Close() }()

	schema := &query.ColumnarSchema{
		Columns: []string{"id", "neg_dense", "sparse_k", "spill_k", "str_k", "all_null_k", "amt", "qty", "null_amt"},
	}
	src := query.FromFileColumnar(snap, schema)

	cases := []struct {
		name string
		sql  string
	}{
		{"dense_neg_desc_nulls_first", `SELECT neg_dense, COUNT(*), SUM(amt) FROM t GROUP BY neg_dense ORDER BY neg_dense DESC NULLS FIRST LIMIT 20`},
		{"dense_neg_asc_nulls_last", `SELECT neg_dense, COUNT(*), SUM(qty), AVG(qty) FROM t GROUP BY neg_dense ORDER BY neg_dense ASC NULLS LAST LIMIT 20`},
		{"dense_count_only", `SELECT neg_dense, COUNT(*) FROM t GROUP BY neg_dense ORDER BY neg_dense ASC LIMIT 15`},
		{"dense_where_filter", `SELECT neg_dense, COUNT(*), SUM(amt) FROM t WHERE qty > 25 GROUP BY neg_dense ORDER BY neg_dense ASC LIMIT 15`},
		{"dense_where_empty", `SELECT neg_dense, COUNT(*), SUM(amt) FROM t WHERE qty > 9999 GROUP BY neg_dense`},
		{"sparse_extreme_int64", `SELECT sparse_k, COUNT(*), SUM(amt) FROM t GROUP BY sparse_k ORDER BY sparse_k ASC NULLS FIRST LIMIT 20`},
		{"sparse_extreme_desc", `SELECT sparse_k, COUNT(*), SUM(qty) FROM t GROUP BY sparse_k ORDER BY sparse_k DESC NULLS LAST LIMIT 20`},
		{"mixed_dense_to_sparse_spill", `SELECT spill_k, COUNT(*), SUM(amt) FROM t GROUP BY spill_k ORDER BY spill_k ASC LIMIT 25`},
		{"mixed_null_val_spill_to_groups", `SELECT neg_dense, COUNT(*), SUM(null_amt) FROM t GROUP BY neg_dense ORDER BY neg_dense ASC LIMIT 25`},
		{"high_card_string_partitioned_merge", `SELECT str_k, COUNT(*), SUM(amt) FROM t GROUP BY str_k ORDER BY str_k DESC LIMIT 25`},
		{"all_null_group_key", `SELECT all_null_k, COUNT(*), SUM(amt) FROM t GROUP BY all_null_k`},
	}

	for _, tc := range cases {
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
						if c1.String() != c4.String() {
							t.Fatalf("row %d col %d string mismatch: %q vs %q", r, c, c1.String(), c4.String())
						}
					}
				}
			}
		})
	}
}

func TestFileColumnarHighCardGroupByRegressions(t *testing.T) {
	const totalRows = 12000
	const chunk = 2000

	path := filepath.Join(t.TempDir(), "highcard_regressions.vjc")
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

	specs := []columnbatch.ColSpec{
		{Name: "id", Type: columnbatch.TypeInt64},
		{Name: "dense_k", Type: columnbatch.TypeInt64},
		{Name: "sparse_k", Type: columnbatch.TypeInt64},
		{Name: "dec_k", Type: columnbatch.TypeDecimal, Scale: 2},
		{Name: "amt", Type: columnbatch.TypeFloat64},
		{Name: "null_amt", Type: columnbatch.TypeFloat64},
		{Name: "dec_val", Type: columnbatch.TypeDecimal, Scale: 2},
		{Name: "big_i64", Type: columnbatch.TypeInt64},
	}

	batch := columnbatch.GetBatch()
	defer columnbatch.PutBatch(batch)

	const hugeVal = int64(math.MaxInt64 / 2)
	wantNullCount := int64(0)
	wantNullSum := 0.0

	for start := 0; start < totalRows; start += chunk {
		n := min(chunk, totalRows-start)
		batch.ResetSchema(specs...)
		keys := make([][]byte, n)
		for i := 0; i < n; i++ {
			id := int64(start + i)
			k := make([]byte, 8)
			binary.BigEndian.PutUint64(k, uint64(id))
			keys[i] = k

			batch.Cols[0].AppendInt64(id)
			isNullKey := id%250 == 0
			if isNullKey {
				batch.Cols[1].AppendNull()
				batch.Cols[2].AppendNull()
				batch.Cols[3].AppendNull()
			} else {
				batch.Cols[1].AppendInt64(id % 100)
				batch.Cols[2].AppendInt64((id % 100) * 1_000_003)
				batch.Cols[3].AppendInt64((id%100)*100 + 25)
			}
			batch.Cols[4].AppendFloat64(float64((id%10)+1) * 0.5)
			if id >= 6000 && id%3 == 0 {
				batch.Cols[5].AppendNull()
			} else {
				v := float64((id%20)+1) * 1.5
				batch.Cols[5].AppendFloat64(v)
				if isNullKey {
					wantNullSum += v
				}
			}
			if isNullKey {
				wantNullCount++
			}
			batch.Cols[6].AppendInt64((id%50 + 1) * 100)
			if id == 1 || id == 6001 || id == 10001 {
				batch.Cols[7].AppendInt64(hugeVal)
			} else {
				batch.Cols[7].AppendInt64(1)
			}
		}
		batch.Rows = n
		if err := col.PutColumnarBatch(keys, batch); err != nil {
			t.Fatalf("PutColumnarBatch: %v", err)
		}
	}

	snap, err := col.Snapshot()
	if err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	defer func() { _ = snap.Close() }()

	schema := &query.ColumnarSchema{
		Columns: []string{"id", "dense_k", "sparse_k", "dec_k", "amt", "null_amt", "dec_val", "big_i64"},
	}
	src := query.FromFileColumnar(snap, schema)

	// 1. Dense->groups and Sparse->groups spill with NULL keys must NOT produce duplicate NULL groups.
	t.Run("spill_null_key_no_duplicates", func(t *testing.T) {
		for _, keyCol := range []string{"dense_k", "sparse_k"} {
			for _, workers := range []int{1, 4} {
				sql := fmt.Sprintf(`SELECT %s, COUNT(*), SUM(null_amt) FROM t GROUP BY %s ORDER BY %s ASC`, keyCol, keyCol, keyCol)
				stmt, err := query.PrepareStatement(sql)
				if err != nil {
					t.Fatalf("PrepareStatement: %v", err)
				}
				var e query.Exec
				defer e.Release()
				e.Options.Workers = workers
				if _, err := stmt.RunInto(&e, src, nil); err != nil {
					t.Fatalf("RunInto(%s, w=%d): %v", keyCol, workers, err)
				}
				nullGroups := 0
				var gotNullCount int64
				var gotNullSum float64
				for r := 0; r < e.Result.RowCount; r++ {
					if e.Result.Columns[0].Cells[r].Type() == query.TypeNull {
						nullGroups++
						gotNullCount, _ = e.Result.Columns[1].Cells[r].Int64()
						gotNullSum, _ = e.Result.Columns[2].Cells[r].Float64()
					}
				}
				if nullGroups != 1 {
					t.Fatalf("%s spill (w=%d): got %d NULL groups, want 1 (duplicate NULL group bug)", keyCol, workers, nullGroups)
				}
				if gotNullCount != wantNullCount {
					t.Fatalf("%s spill (w=%d): NULL group count = %d, want %d", keyCol, workers, gotNullCount, wantNullCount)
				}
				if math.Abs(gotNullSum-wantNullSum) > 1e-6 {
					t.Fatalf("%s spill (w=%d): NULL group sum = %v, want %v", keyCol, workers, gotNullSum, wantNullSum)
				}
			}
		}
	})

	// 2. Missing aggregate column alongside existing aggregate column must return NULL, not alias the existing column.
	t.Run("missing_agg_col_with_existing_sum", func(t *testing.T) {
		for _, workers := range []int{1, 4} {
			stmt, err := query.PrepareStatement(`SELECT dense_k, SUM(amt), SUM(no_such_col) FROM t GROUP BY dense_k ORDER BY dense_k ASC LIMIT 10`)
			if err != nil {
				t.Fatalf("PrepareStatement: %v", err)
			}
			var e query.Exec
			defer e.Release()
			e.Options.Workers = workers
			if _, err := stmt.RunInto(&e, src, nil); err != nil {
				t.Fatalf("RunInto(missing_col, w=%d): %v", workers, err)
			}
			if e.Result.RowCount != 10 {
				t.Fatalf("missing_col (w=%d): RowCount = %d, want 10", workers, e.Result.RowCount)
			}
			for r := 0; r < e.Result.RowCount; r++ {
				if e.Result.Columns[2].Cells[r].Type() != query.TypeNull {
					t.Fatalf("missing_col (w=%d) row %d: SUM(no_such_col) = %v (type %v), want NULL", workers, r, e.Result.Columns[2].Cells[r], e.Result.Columns[2].Cells[r].Type())
				}
			}
		}
	})

	// 3. TypeDecimal group keys + TypeDecimal SUM/AVG across W=1 vs W=4.
	t.Run("decimal_keys_and_aggs", func(t *testing.T) {
		stmt, err := query.PrepareStatement(`SELECT dec_k, COUNT(*), SUM(dec_val), AVG(dec_val) FROM t GROUP BY dec_k ORDER BY dec_k ASC`)
		if err != nil {
			t.Fatalf("PrepareStatement: %v", err)
		}
		var e1, e4 query.Exec
		defer e1.Release()
		defer e4.Release()
		e1.Options.Workers = 1
		e4.Options.Workers = 4
		if _, err := stmt.RunInto(&e1, src, nil); err != nil {
			t.Fatalf("RunInto(dec, w=1): %v", err)
		}
		if _, err := stmt.RunInto(&e4, src, nil); err != nil {
			t.Fatalf("RunInto(dec, w=4): %v", err)
		}
		if e1.Result.RowCount != 101 || e4.Result.RowCount != 101 {
			t.Fatalf("decimal RowCount: w1=%d w4=%d, want 101", e1.Result.RowCount, e4.Result.RowCount)
		}
		for r := 0; r < e1.Result.RowCount; r++ {
			for c := range e1.Result.Columns {
				c1, c4 := e1.Result.Columns[c].Cells[r], e4.Result.Columns[c].Cells[r]
				if c1.Type() != c4.Type() {
					t.Fatalf("decimal row %d col %d type mismatch: %v vs %v", r, c, c1.Type(), c4.Type())
				}
				if c1.Type() == query.TypeNumber {
					f1, _ := c1.Float64()
					f4, _ := c4.Float64()
					if math.Abs(f1-f4) > 1e-6 {
						t.Fatalf("decimal row %d col %d mismatch: %v vs %v", r, c, f1, f4)
					}
				}
			}
		}
	})

	// 4. Int64 sum overflow during parallel dense merge and parallel sparse merge must fall back cleanly to exact arithmetic.
	t.Run("parallel_merge_int64_overflow", func(t *testing.T) {
		for _, keyCol := range []string{"dense_k", "sparse_k"} {
			sql := fmt.Sprintf(`SELECT %s, COUNT(*), SUM(big_i64) FROM t GROUP BY %s ORDER BY %s ASC`, keyCol, keyCol, keyCol)
			stmt, err := query.PrepareStatement(sql)
			if err != nil {
				t.Fatalf("PrepareStatement: %v", err)
			}
			var e1, e4 query.Exec
			defer e1.Release()
			defer e4.Release()
			e1.Options.Workers = 1
			e4.Options.Workers = 4
			if _, err := stmt.RunInto(&e1, src, nil); err != nil {
				t.Fatalf("RunInto(overflow %s, w=1): %v", keyCol, err)
			}
			if _, err := stmt.RunInto(&e4, src, nil); err != nil {
				t.Fatalf("RunInto(overflow %s, w=4): %v", keyCol, err)
			}
			if e1.Result.RowCount != e4.Result.RowCount {
				t.Fatalf("overflow %s RowCount mismatch: w1=%d w4=%d", keyCol, e1.Result.RowCount, e4.Result.RowCount)
			}
			for r := 0; r < e1.Result.RowCount; r++ {
				c1, c4 := e1.Result.Columns[2].Cells[r], e4.Result.Columns[2].Cells[r]
				if c1.String() != c4.String() {
					t.Fatalf("overflow %s row %d sum mismatch: w1=%q w4=%q", keyCol, r, c1.String(), c4.String())
				}
			}
		}
	})
}

func benchSplitMix64(x uint64) uint64 {
	x += 0x9e3779b97f4a7c15
	x = (x ^ (x >> 30)) * 0xbf58476d1ce4e5b9
	x = (x ^ (x >> 27)) * 0x94d049bb133111eb
	return x ^ (x >> 31)
}

func BenchmarkFileColumnarGroupByHighCard1M(b *testing.B) {
	const totalRows = 1_000_000
	const chunk = 4096

	path := filepath.Join(b.TempDir(), "orders_1m.vjc")
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		b.Fatalf("os.OpenFile: %v", err)
	}
	b.Cleanup(func() { _ = f.Close() })
	col, err := durable.Create(f, durable.Options{})
	if err != nil {
		b.Fatalf("durable.Create: %v", err)
	}
	b.Cleanup(func() { _ = col.Close() })

	specs := []columnbatch.ColSpec{
		{Name: "id", Type: columnbatch.TypeInt64},
		{Name: "status", Type: columnbatch.TypeInt64},
		{Name: "amount", Type: columnbatch.TypeFloat64},
		{Name: "qty", Type: columnbatch.TypeInt64},
		{Name: "region", Type: columnbatch.TypeBytes},
		{Name: "customer_id", Type: columnbatch.TypeInt64},
		{Name: "sparse_id", Type: columnbatch.TypeInt64},
		{Name: "ts", Type: columnbatch.TypeInt64},
	}
	regions := []string{
		"us-east", "us-west", "eu-west", "eu-central",
		"ap-south", "ap-east", "sa-east", "ca-central",
	}

	batch := columnbatch.GetBatch()
	defer columnbatch.PutBatch(batch)
	keys := make([][]byte, chunk)
	keyBuf := make([]byte, chunk*8)
	for i := 0; i < chunk; i++ {
		keys[i] = keyBuf[i*8 : (i+1)*8]
	}

	for start := 0; start < totalRows; start += chunk {
		n := min(chunk, totalRows-start)
		batch.ResetSchema(specs...)
		for i := 0; i < n; i++ {
			id := int64(start + i + 1)
			binary.BigEndian.PutUint64(keys[i], uint64(id))
			h1 := benchSplitMix64(uint64(id) + 0x123456789abcdef0)
			h2 := benchSplitMix64(h1 ^ 0x517cc1b727220a95)
			cents := 100 + (h1 % 99900)
			custID := int64((h2 >> 3) % 10000)

			batch.Cols[0].AppendInt64(id)
			batch.Cols[1].AppendInt64(int64(h1 & 7))
			batch.Cols[2].AppendFloat64(float64(cents) / 100.0)
			batch.Cols[3].AppendInt64(int64(1 + ((h1 >> 3) % 50)))
			batch.Cols[4].AppendString(regions[h2&7])
			batch.Cols[5].AppendInt64(custID)
			batch.Cols[6].AppendInt64(custID * 1_000_003)
			batch.Cols[7].AppendInt64(1700000000 + int64((uint64(id)*7)%31536000))
		}
		batch.Rows = n
		if err := col.PutColumnarBatch(keys[:n], batch); err != nil {
			b.Fatalf("PutColumnarBatch(%d): %v", start, err)
		}
	}

	snap, err := col.Snapshot()
	if err != nil {
		b.Fatalf("Snapshot: %v", err)
	}
	defer func() { _ = snap.Close() }()

	schema := &query.ColumnarSchema{
		Columns: []string{"id", "status", "amount", "qty", "region", "customer_id", "sparse_id", "ts"},
	}
	src := query.FromFileColumnar(snap, schema)

	for _, tc := range []struct {
		name    string
		sql     string
		workers int
		want    int
	}{
		{"Dense10k_W4", `SELECT customer_id, COUNT(*), SUM(amount) FROM orders GROUP BY customer_id`, 4, 10000},
		{"Dense10k_W1", `SELECT customer_id, COUNT(*), SUM(amount) FROM orders GROUP BY customer_id`, 1, 10000},
		{"Sparse10k_W4", `SELECT sparse_id, COUNT(*), SUM(amount) FROM orders GROUP BY sparse_id`, 4, 10000},
		{"HighCardTop20_W4", `SELECT customer_id, COUNT(*), SUM(amount) FROM orders GROUP BY customer_id ORDER BY SUM(amount) DESC, customer_id ASC LIMIT 20`, 4, 20},
		{"LowCardStatusRegion_W4", `SELECT status, region, COUNT(*), SUM(amount), AVG(qty) FROM orders GROUP BY status, region ORDER BY status, region`, 4, 64},
	} {
		b.Run(tc.name, func(b *testing.B) {
			stmt, err := query.PrepareStatement(tc.sql)
			if err != nil {
				b.Fatalf("PrepareStatement: %v", err)
			}
			var exec query.Exec
			defer exec.Release()
			exec.Options.Workers = tc.workers

			// Warm up
			if _, err := stmt.RunInto(&exec, src, nil); err != nil {
				b.Fatalf("warmup RunInto: %v", err)
			}
			if exec.Result.RowCount != tc.want {
				b.Fatalf("RowCount = %d, want %d", exec.Result.RowCount, tc.want)
			}

			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if _, err := stmt.RunInto(&exec, src, nil); err != nil {
					b.Fatalf("RunInto: %v", err)
				}
			}
		})
	}
}
