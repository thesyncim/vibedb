package query_test

import (
	"encoding/binary"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/thesyncim/vibecodec/columnbatch"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/store/durable"
)

func setupVCSDOrders20k(tb testing.TB, wide bool) (*durable.Snapshot, *query.ColumnarSchema) {
	tb.Helper()
	const rows = 20000
	colFile, err := os.OpenFile(filepath.Join(tb.TempDir(), "orders.vjc"), os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		tb.Fatalf("os.OpenFile: %v", err)
	}
	tb.Cleanup(func() { _ = colFile.Close() })
	specs := []columnbatch.ColSpec{
		{Name: "id", Type: columnbatch.TypeInt64},
		{Name: "status", Type: columnbatch.TypeInt64},
		{Name: "amount", Type: columnbatch.TypeInt64},
		{Name: "price", Type: columnbatch.TypeFloat64},
		{Name: "active", Type: columnbatch.TypeBool},
		{Name: "region", Type: columnbatch.TypeBytes},
	}

	opts := durable.Options{}
	if wide {
		opts.ColumnarCols = specs
	}
	coll, err := durable.Create(colFile, opts)
	if err != nil {
		tb.Fatalf("durable.Create: %v", err)
	}
	tb.Cleanup(func() { _ = coll.Close() })

	if wide {
		var wb columnbatch.WideBatch
		wb.ResetSchema(specs...)
		nw := columnbatch.NullWords(rows)
		for i := range wb.Cols {
			wb.Cols[i].Rows = rows
			wb.Cols[i].Nulls = make([]uint64, nw)
		}
		wb.Cols[0].I64 = make([]int64, rows)
		wb.Cols[1].I64 = make([]int64, rows)
		wb.Cols[2].I64 = make([]int64, rows)
		wb.Cols[3].F64 = make([]float64, rows)
		wb.Cols[4].Bools = make([]uint64, nw)
		wb.Cols[5].Refs = make([]uint64, rows)
		keys := make([][]byte, rows)
		for i := 0; i < rows; i++ {
			id := int64(i + 1)
			var kb [8]byte
			binary.BigEndian.PutUint64(kb[:], uint64(id))
			keys[i] = append([]byte(nil), kb[:]...)
			wb.Cols[0].I64[i] = id
			wb.Cols[1].I64[i] = id % 5
			wb.Cols[2].I64[i] = id * 10
			wb.Cols[3].F64[i] = float64(id) * 1.5
			if id%2 == 0 {
				wb.Cols[4].Bools[i>>6] |= 1 << uint(i&63)
			}
			s := fmt.Sprintf("region-%d", id%4)
			off := len(wb.Cols[5].Arena)
			wb.Cols[5].Arena = append(wb.Cols[5].Arena, s...)
			wb.Cols[5].Refs[i] = columnbatch.PackRef(off, len(s))
		}
		wb.Rows = rows
		if err := coll.PutColumnarWideBatch(keys, &wb, nil, nil); err != nil {
			tb.Fatalf("PutColumnarWideBatch: %v", err)
		}
	} else {
		const chunk = 64
		b := columnbatch.GetBatch()
		defer columnbatch.PutBatch(b)
		for start := 1; start <= rows; start += chunk {
			end := start + chunk - 1
			if end > rows {
				end = rows
			}
			b.ResetSchema(specs...)
			keys := make([][]byte, 0, end-start+1)
			for i := start; i <= end; i++ {
				id := int64(i)
				var kb [8]byte
				binary.BigEndian.PutUint64(kb[:], uint64(id))
				keys = append(keys, append([]byte(nil), kb[:]...))
				b.Cols[0].AppendInt64(id)
				b.Cols[1].AppendInt64(id % 5)
				b.Cols[2].AppendInt64(id * 10)
				b.Cols[3].AppendFloat64(float64(id) * 1.5)
				b.Cols[4].AppendBool(id%2 == 0)
				b.Cols[5].AppendString(fmt.Sprintf("region-%d", id%4))
			}
			b.Rows = end - start + 1
			if err := coll.PutColumnarBatches(keys, []*columnbatch.Batch{b}); err != nil {
				tb.Fatalf("PutColumnarBatches(%d..%d): %v", start, end, err)
			}
		}
	}

	snap, err := coll.Snapshot()
	if err != nil {
		tb.Fatalf("Snapshot: %v", err)
	}
	tb.Cleanup(func() { _ = snap.Close() })
	schema := &query.ColumnarSchema{
		Columns: []string{"id", "status", "amount", "price", "active", "region"},
	}
	return snap, schema
}

func BenchmarkVCSDAggAndGroup20k(b *testing.B) {
	cases := []struct {
		name string
		sql  string
	}{
		{"filter_sum_count", `SELECT SUM(amount), COUNT(*) FROM orders WHERE status = 1`},
		{"groupby_sum_count", `SELECT status, SUM(amount), COUNT(*) FROM orders GROUP BY status`},
	}

	for _, layout := range []struct {
		name string
		wide bool
	}{
		{"standard4k", false},
		{"wide20k", true},
	} {
		snap, schema := setupVCSDOrders20k(b, layout.wide)
		src := query.FromFileColumnar(snap, schema)
		for _, tc := range cases {
			stmt, err := query.PrepareStatement(tc.sql)
			if err != nil {
				b.Fatalf("PrepareStatement(%q): %v", tc.sql, err)
			}
			for _, workers := range []int{1, 2} {
				b.Run(fmt.Sprintf("%s/%s/w%d", layout.name, tc.name, workers), func(b *testing.B) {
					var exec query.Exec
					defer exec.Release()
					exec.Options.Workers = workers
					if _, err := stmt.RunInto(&exec, src, nil); err != nil {
						b.Fatalf("warmup RunInto: %v", err)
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
	}
}
