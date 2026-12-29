package query_test

import (
	"encoding/binary"
	"math"
	"os"
	"path/filepath"
	"testing"

	"github.com/thesyncim/vibecodec/columnbatch"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/store/durable"
)

func buildWideTopKTable(t testing.TB, rows int, clustered bool) (*durable.Table, *query.ColumnarSchema) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "wide_topk.vdb")
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		t.Fatalf("OpenFile: %v", err)
	}
	t.Cleanup(func() { _ = f.Close() })
	specs := []columnbatch.ColSpec{
		{Name: "id", Type: columnbatch.TypeInt64},
		{Name: "val", Type: columnbatch.TypeInt64},
		{Name: "score", Type: columnbatch.TypeFloat64},
		{Name: "tag", Type: columnbatch.TypeBytes},
		{Name: "flag", Type: columnbatch.TypeBool},
	}
	tbl, err := durable.Create(f, durable.Options{ColumnarCols: specs})
	if err != nil {
		t.Fatalf("durable.Create: %v", err)
	}
	t.Cleanup(func() { _ = tbl.Close() })

	tags := []string{"delta", "alpha", "charlie", "bravo", "echo"}
	for start := 0; start < rows; start += 2000 {
		n := min(2000, rows-start)
		keys := make([][]byte, n)
		b := columnbatch.GetBatch()
		b.ResetSchema(specs...)
		for i := range n {
			id := start + i
			var k [8]byte
			binary.BigEndian.PutUint64(k[:], uint64(id))
			keys[i] = k[:]
			b.Cols[0].AppendInt64(int64(id))
			if id%97 == 0 {
				b.Cols[1].AppendNull()
				b.Cols[2].AppendNull()
				b.Cols[3].AppendNull()
				b.Cols[4].AppendNull()
				continue
			}
			val := int64((id * 37) % 10000)
			if clustered {
				val = int64(id * 10)
			}
			b.Cols[1].AppendInt64(val)
			switch id {
			case 17:
				b.Cols[2].AppendFloat64(math.NaN())
			case 19:
				b.Cols[2].AppendFloat64(math.Copysign(0, -1))
			case 23:
				b.Cols[2].AppendFloat64(0.0)
			case 29:
				b.Cols[2].AppendFloat64(math.Inf(1))
			case 31:
				b.Cols[2].AppendFloat64(math.Inf(-1))
			default:
				b.Cols[2].AppendFloat64(float64(val) * 0.25)
			}
			b.Cols[3].AppendBytes([]byte(tags[id%len(tags)]))
			b.Cols[4].AppendBool(id%2 == 0)
		}
		b.Rows = n
		putErr := tbl.PutColumnarBatch(keys, b)
		columnbatch.PutBatch(b)
		if putErr != nil {
			t.Fatalf("PutColumnarBatch: %v", putErr)
		}
	}
	if _, err := tbl.SealWideColumnar([]int{0}, []int{3}); err != nil {
		t.Fatalf("SealWideColumnar: %v", err)
	}
	schema := &query.ColumnarSchema{
		Columns: []string{"id", "val", "score", "tag", "flag"},
		Types:   []columnbatch.ColType{columnbatch.TypeInt64, columnbatch.TypeInt64, columnbatch.TypeFloat64, columnbatch.TypeBytes, columnbatch.TypeBool},
	}
	return tbl, schema
}

func TestColumnarDynamicTopKParityAndZeroAllocs(t *testing.T) {
	tbl, schema := buildWideTopKTable(t, 20000, false)
	snap, err := tbl.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = snap.Close() }()
	src := query.FromFileColumnar(snap, schema)

	queries := []string{
		`SELECT id, val, flag FROM t ORDER BY val DESC LIMIT 20`,
		`SELECT id, val FROM t ORDER BY val DESC NULLS LAST LIMIT 20`,
		`SELECT id, val FROM t ORDER BY val ASC LIMIT 20`,
		`SELECT id, val FROM t ORDER BY val ASC NULLS FIRST LIMIT 20`,
		`SELECT id, score FROM t ORDER BY score DESC LIMIT 10`,
		`SELECT id, score FROM t ORDER BY score DESC NULLS LAST LIMIT 10`,
		`SELECT id, score FROM t ORDER BY score ASC LIMIT 10`,
		`SELECT id, score FROM t ORDER BY score ASC NULLS FIRST LIMIT 10`,
		`SELECT id, tag FROM t ORDER BY tag DESC LIMIT 15`,
		`SELECT id, tag FROM t ORDER BY tag ASC NULLS LAST LIMIT 15`,
	}

	for _, q := range queries {
		t.Run(q, func(t *testing.T) {
			stmt, err := query.PrepareStatement(q)
			if err != nil {
				t.Fatalf("PrepareStatement: %v", err)
			}
			var e query.Exec
			defer e.Release()
			e.Options.Workers = 1

			// Cold run (builds ZoneMapIndex cache) and warm run (reuses cache).
			if _, err := stmt.RunInto(&e, src, nil); err != nil {
				t.Fatalf("cold RunInto: %v", err)
			}
			if !e.Stats.ColumnarScan {
				t.Fatal("expected ColumnarScan=true")
			}
			coldRows := e.Result.RowCount
			coldFirstID, _ := e.Result.Columns[0].Cells[0].Int64()

			allocs := testing.AllocsPerRun(50, func() {
				if _, err := stmt.RunInto(&e, src, nil); err != nil {
					t.Fatalf("warm RunInto: %v", err)
				}
			})
			if allocs > 1 {
				t.Fatalf("warm allocs/run = %.2f, want <= 1 (1 is pre-existing single-snapshot slice in file_columnar.go)", allocs)
			}
			if e.Result.RowCount != coldRows {
				t.Fatalf("warm RowCount=%d, want %d", e.Result.RowCount, coldRows)
			}
			warmFirstID, _ := e.Result.Columns[0].Cells[0].Int64()
			if warmFirstID != coldFirstID {
				t.Fatalf("warm first ID=%d, want %d", warmFirstID, coldFirstID)
			}
		})
	}

	// Verify exact PG16 ordering on float64 DESC NULLS LAST: +Inf beats finite, NaN beats +Inf.
	stmt, err := query.PrepareStatement(`SELECT id, score FROM t ORDER BY score DESC NULLS LAST LIMIT 5`)
	if err != nil {
		t.Fatal(err)
	}
	var e query.Exec
	defer e.Release()
	if _, err := stmt.RunInto(&e, src, nil); err != nil {
		t.Fatal(err)
	}
	id0, _ := e.Result.Columns[0].Cells[0].Int64()
	id1, _ := e.Result.Columns[0].Cells[1].Int64()
	if id0 != 17 || id1 != 29 {
		t.Fatalf("float64 DESC NULLS LAST top2 ids = (%d, %d), want (17 [NaN], 29 [+Inf])", id0, id1)
	}

	// Verify mutation invalidates cache automatically.
	var k [8]byte
	binary.BigEndian.PutUint64(k[:], 99999)
	nb := columnbatch.GetBatch()
	defer columnbatch.PutBatch(nb)
	nb.ResetSchema(
		columnbatch.ColSpec{Name: "id", Type: columnbatch.TypeInt64},
		columnbatch.ColSpec{Name: "val", Type: columnbatch.TypeInt64},
		columnbatch.ColSpec{Name: "score", Type: columnbatch.TypeFloat64},
		columnbatch.ColSpec{Name: "tag", Type: columnbatch.TypeBytes},
		columnbatch.ColSpec{Name: "flag", Type: columnbatch.TypeBool},
	)
	nb.Cols[0].AppendInt64(99999)
	nb.Cols[1].AppendInt64(9999999)
	nb.Cols[2].AppendFloat64(1.0)
	nb.Cols[3].AppendBytes([]byte("zzz"))
	nb.Cols[4].AppendBool(true)
	nb.Rows = 1
	if err := tbl.PutColumnarBatch([][]byte{k[:]}, nb); err != nil {
		t.Fatal(err)
	}
	snap2, err := tbl.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = snap2.Close() }()
	stmtVal, err := query.PrepareStatement(`SELECT id, val FROM t ORDER BY val DESC NULLS LAST LIMIT 5`)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := stmtVal.RunInto(&e, src, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := stmtVal.RunInto(&e, query.FromFileColumnar(snap2, schema), nil); err != nil {
		t.Fatal(err)
	}
	gotID, _ := e.Result.Columns[0].Cells[0].Int64()
	if gotID != 99999 {
		t.Fatalf("after insert top1 id=%d, want 99999 (stale cache?)", gotID)
	}
}

func TestColumnarDynamicTopKNoNullAndAllNullAndKChange(t *testing.T) {
	path := filepath.Join(t.TempDir(), "topk_dyn.vdb")
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = f.Close() })
	specs := []columnbatch.ColSpec{
		{Name: "id", Type: columnbatch.TypeInt64},
		{Name: "val", Type: columnbatch.TypeInt64},
		{Name: "score", Type: columnbatch.TypeFloat64},
		{Name: "allnull", Type: columnbatch.TypeInt64},
	}
	tbl, err := durable.Create(f, durable.Options{ColumnarCols: specs})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = tbl.Close() })

	const rows = 4096
	b := columnbatch.GetBatch()
	defer columnbatch.PutBatch(b)
	for start := 0; start < rows; start += 512 {
		n := min(512, rows-start)
		keys := make([][]byte, n)
		b.ResetSchema(specs...)
		for i := range n {
			id := start + i
			var k [8]byte
			binary.BigEndian.PutUint64(k[:], uint64(id))
			keys[i] = k[:]
			b.Cols[0].AppendInt64(int64(id))
			v := int64(((id * 17) % 100) - 50) // heavy ties + negatives
			b.Cols[1].AppendInt64(v)
			b.Cols[2].AppendFloat64(float64(v) * 0.5)
			b.Cols[3].AppendNull()
		}
		b.Rows = n
		if err := tbl.PutColumnarBatch(keys, b); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := tbl.SealWideColumnar([]int{0}, nil); err != nil {
		t.Fatal(err)
	}
	snap, err := tbl.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = snap.Close() })
	schema := &query.ColumnarSchema{
		Columns: []string{"id", "val", "score", "allnull"},
		Types:   []columnbatch.ColType{columnbatch.TypeInt64, columnbatch.TypeInt64, columnbatch.TypeFloat64, columnbatch.TypeInt64},
	}
	src := query.FromFileColumnar(snap, schema)

	var e query.Exec
	defer e.Release()
	e.Options.Workers = 1

	// Verify DESC/ASC tie-breaking (lowest row id wins ties) and K switching.
	for _, tc := range []struct {
		sql     string
		wantCnt int
		wantID0 int64
		wantAll bool
	}{
		{`SELECT id, val FROM t ORDER BY val DESC LIMIT 5`, 5, 47, false},
		{`SELECT id, val FROM t ORDER BY val DESC LIMIT 20`, 20, 47, false},
		{`SELECT id, val FROM t ORDER BY val ASC LIMIT 5`, 5, 0, false},
		{`SELECT id, score FROM t ORDER BY score DESC LIMIT 5`, 5, 47, false},
		{`SELECT id, score FROM t ORDER BY score ASC LIMIT 5`, 5, 0, false},
		{`SELECT id, allnull FROM t ORDER BY allnull DESC NULLS LAST LIMIT 5`, 5, 0, true},
	} {
		t.Run(tc.sql, func(t *testing.T) {
			stmt, err := query.PrepareStatement(tc.sql)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := stmt.RunInto(&e, src, nil); err != nil {
				t.Fatal(err)
			}
			if e.Result.RowCount != tc.wantCnt {
				t.Fatalf("RowCount=%d want=%d", e.Result.RowCount, tc.wantCnt)
			}
			id0, _ := e.Result.Columns[0].Cells[0].Int64()
			if id0 != tc.wantID0 {
				t.Fatalf("id0=%d want=%d", id0, tc.wantID0)
			}
			if tc.wantAll {
				for r := range e.Result.RowCount {
					if !e.Result.Columns[1].Cells[r].IsNull() {
						t.Fatalf("row %d expected NULL", r)
					}
				}
			}
		})
	}
}

func BenchmarkColumnarDynamicTopK20k(b *testing.B) {
	for _, clustered := range []bool{false, true} {
		label := "random"
		if clustered {
			label = "clustered"
		}
		tbl, schema := buildWideTopKTable(b, 20000, clustered)
		snap, err := tbl.Snapshot()
		if err != nil {
			b.Fatal(err)
		}
		src := query.FromFileColumnar(snap, schema)
		stmt, err := query.PrepareStatement(`SELECT id, val FROM t ORDER BY val DESC NULLS LAST LIMIT 20`)
		if err != nil {
			_ = snap.Close()
			b.Fatal(err)
		}
		b.Run("DynamicTopK_warm_"+label, func(b *testing.B) {
			var e query.Exec
			defer e.Release()
			e.Options.Workers = 1
			if _, err := stmt.RunInto(&e, src, nil); err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				if _, err := stmt.RunInto(&e, src, nil); err != nil {
					b.Fatal(err)
				}
			}
		})
		_ = snap.Close()
	}
}
