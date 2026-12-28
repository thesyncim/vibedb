package query_test

import (
	"encoding/binary"
	"encoding/json"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/internal/alloctest"
	"github.com/thesyncim/vibedb/internal/columnbatch"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/store/durable"
)

func buildTestColumnarTable(t testing.TB, rows int) (*durable.Table, *query.ColumnarSchema) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "orders.vjc")
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		t.Fatalf("os.OpenFile: %v", err)
	}
	t.Cleanup(func() { _ = f.Close() })
	col, err := durable.Create(f, durable.Options{})
	if err != nil {
		t.Fatalf("durable.Open: %v", err)
	}
	t.Cleanup(func() { _ = col.Close() })

	specs := []columnbatch.ColSpec{
		{Name: "id", Type: columnbatch.TypeInt64},
		{Name: "status", Type: columnbatch.TypeInt64},
		{Name: "amount", Type: columnbatch.TypeInt64},
		{Name: "price", Type: columnbatch.TypeFloat64},
		{Name: "active", Type: columnbatch.TypeBool},
		{Name: "region", Type: columnbatch.TypeBytes},
		{Name: "tax", Type: columnbatch.TypeDecimal, Scale: 2},
	}

	batch := columnbatch.GetBatch()
	defer columnbatch.PutBatch(batch)

	const chunk = 1024
	for start := 0; start < rows; start += chunk {
		end := start + chunk
		if end > rows {
			end = rows
		}
		n := end - start
		batch.ResetSchema(specs...)
		keys := make([][]byte, n)
		for i := 0; i < n; i++ {
			id := int64(start + i + 1)
			k := make([]byte, 8)
			binary.BigEndian.PutUint64(k, uint64(id))
			keys[i] = k

			batch.Cols[0].AppendInt64(id)
			batch.Cols[1].AppendInt64(id % 5) // status in 0..4
			if id%10 == 0 {
				batch.Cols[2].AppendNull()
			} else {
				batch.Cols[2].AppendInt64(id * 10)
			}
			batch.Cols[3].AppendFloat64(float64(id) * 1.5)
			batch.Cols[4].AppendBool(id%2 == 0)
			batch.Cols[5].AppendString(fmt.Sprintf("region-%d", id%4))
			batch.Cols[6].AppendDecimal(id * 25) // scale 2 -> id * 0.25
		}
		batch.Rows = n
		if err := col.PutColumnarBatch(keys, batch); err != nil {
			t.Fatalf("PutColumnarBatch(%d..%d): %v", start, end, err)
		}
	}

	schema := &query.ColumnarSchema{
		Columns: []string{"id", "status", "amount", "price", "active", "region", "tax"},
	}
	return col, schema
}

func TestFileColumnarAggregatesAndFilters(t *testing.T) {
	const totalRows = 2500
	col, schema := buildTestColumnarTable(t, totalRows)

	snap, err := col.Snapshot()
	if err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	defer func() { _ = snap.Close() }()

	// Expected values for status == 1
	var wantCount, wantCountAmt, wantSumAmt, wantMinAmt, wantMaxAmt int64
	var wantSumPrice float64
	firstAmt := true
	for id := int64(1); id <= totalRows; id++ {
		if id%5 != 1 {
			continue
		}
		wantCount++
		wantSumPrice += float64(id) * 1.5
		if id%10 != 0 {
			amt := id * 10
			wantCountAmt++
			wantSumAmt += amt
			if firstAmt || amt < wantMinAmt {
				wantMinAmt = amt
			}
			if firstAmt || amt > wantMaxAmt {
				wantMaxAmt = amt
			}
			firstAmt = false
		}
	}

	stmt, err := query.PrepareStatement(
		`SELECT COUNT(*), COUNT(amount), SUM(amount), MIN(amount), MAX(amount), AVG(amount), SUM(price) FROM orders WHERE status = 1`,
	)
	if err != nil {
		t.Fatalf("PrepareSQL: %v", err)
	}

	var exec query.Exec
	defer exec.Release()

	// Test both FromFileColumnar (with schema) and plain FromFile (auto-detect)
	for _, tc := range []struct {
		name string
		src  query.Source
	}{
		{"FromFileColumnar", query.FromFileColumnar(snap, schema)},
		{"FromFileAutoDetect", query.FromFile(snap)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := stmt.RunInto(&exec, tc.src, nil); err != nil {
				t.Fatalf("RunInto: %v", err)
			}
			if !exec.Stats.ColumnarScan {
				t.Fatalf("expected ColumnarScan=true")
			}
			if exec.Stats.ColumnarProjectedCols != 3 {
				t.Fatalf("ColumnarProjectedCols = %d, want 3 (status, amount, price)", exec.Stats.ColumnarProjectedCols)
			}
			if exec.Result.RowCount != 1 {
				t.Fatalf("RowCount = %d, want 1", exec.Result.RowCount)
			}
			gotCount, _ := exec.Result.Columns[0].Cells[0].Int64()
			gotCountAmt, _ := exec.Result.Columns[1].Cells[0].Int64()
			gotSumAmt, _ := exec.Result.Columns[2].Cells[0].Int64()
			gotMinAmt, _ := exec.Result.Columns[3].Cells[0].Int64()
			gotMaxAmt, _ := exec.Result.Columns[4].Cells[0].Int64()
			gotAvgAmt, _ := exec.Result.Columns[5].Cells[0].Float64()
			sumPrice := exec.Result.Columns[6].Cells[0]
			if _, integer := sumPrice.Int64(); integer {
				t.Fatal("SUM(float8) returned an integer cell for an integral sum")
			}
			gotSumPrice, ok := sumPrice.Float64()
			if !ok {
				t.Fatal("SUM(float8) did not return a number")
			}

			if gotCount != wantCount {
				t.Fatalf("COUNT(*) = %d, want %d", gotCount, wantCount)
			}
			if gotCountAmt != wantCountAmt {
				t.Fatalf("COUNT(amount) = %d, want %d", gotCountAmt, wantCountAmt)
			}
			if gotSumAmt != wantSumAmt {
				t.Fatalf("SUM(amount) = %d, want %d", gotSumAmt, wantSumAmt)
			}
			if gotMinAmt != wantMinAmt {
				t.Fatalf("MIN(amount) = %d, want %d", gotMinAmt, wantMinAmt)
			}
			if gotMaxAmt != wantMaxAmt {
				t.Fatalf("MAX(amount) = %d, want %d", gotMaxAmt, wantMaxAmt)
			}
			wantAvg := float64(wantSumAmt) / float64(wantCountAmt)
			if math.Abs(gotAvgAmt-wantAvg) > 1e-6 {
				t.Fatalf("AVG(amount) = %v, want %v", gotAvgAmt, wantAvg)
			}
			if math.Abs(gotSumPrice-wantSumPrice) > 1e-6 {
				t.Fatalf("SUM(price) = %v, want %v", gotSumPrice, wantSumPrice)
			}
		})
	}
}

func TestFileColumnarGroupByProjectionFallbackAndExplain(t *testing.T) {
	col, schema := buildTestColumnarTable(t, 500)
	snap, err := col.Snapshot()
	if err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	defer func() { _ = snap.Close() }()

	var exec query.Exec
	defer exec.Release()

	// 1. GROUP BY
	grpStmt, err := query.PrepareStatement(`SELECT region, COUNT(*), SUM(amount) FROM orders WHERE active = true GROUP BY region`)
	if err != nil {
		t.Fatalf("PrepareSQL GROUP BY: %v", err)
	}
	if _, err := grpStmt.RunInto(&exec, query.FromFileColumnar(snap, schema), nil); err != nil {
		t.Fatalf("RunInto GROUP BY: %v", err)
	}
	if !exec.Stats.ColumnarScan {
		t.Fatalf("expected ColumnarScan=true for GROUP BY")
	}
	if exec.Stats.ColumnarProjectedCols != 3 {
		t.Fatalf("GROUP BY ColumnarProjectedCols = %d, want 3 (region, active, amount)", exec.Stats.ColumnarProjectedCols)
	}
	// active = true means even id -> id%4 is 0 or 2 -> 2 groups!
	if exec.Result.RowCount != 2 {
		t.Fatalf("GROUP BY RowCount = %d, want 2", exec.Result.RowCount)
	}

	// 2. Projection + LIMIT
	projStmt, err := query.PrepareStatement(`SELECT id, region FROM orders WHERE status = 2 AND amount > 100 LIMIT 5`)
	if err != nil {
		t.Fatalf("PrepareSQL proj: %v", err)
	}
	if _, err := projStmt.RunInto(&exec, query.FromFileColumnar(snap, schema), nil); err != nil {
		t.Fatalf("RunInto proj: %v", err)
	}
	if !exec.Stats.ColumnarScan || exec.Result.RowCount != 5 {
		t.Fatalf("proj ColumnarScan=%v RowCount=%d, want true, 5", exec.Stats.ColumnarScan, exec.Result.RowCount)
	}

	// 3. General fallback (ORDER BY)
	ordStmt, err := query.PrepareStatement(`SELECT id, amount FROM orders WHERE status = 1 ORDER BY id DESC LIMIT 3`)
	if err != nil {
		t.Fatalf("PrepareSQL order: %v", err)
	}
	if _, err := ordStmt.RunInto(&exec, query.FromFileColumnar(snap, schema), nil); err != nil {
		t.Fatalf("RunInto order: %v", err)
	}
	if exec.Result.RowCount != 3 {
		t.Fatalf("order RowCount = %d, want 3", exec.Result.RowCount)
	}
	topID, _ := exec.Result.Columns[0].Cells[0].Int64()
	if topID != 496 {
		t.Fatalf("top ORDER BY id DESC with status=1 got %d, want 496", topID)
	}

	// 4. EXPLAIN reports columnar_vcsb_scan + columnar_projected_cols
	aggStmt, err := query.PrepareStatement(`SELECT SUM(amount), COUNT(*) FROM orders WHERE status = 1`)
	if err != nil {
		t.Fatalf("PrepareSQL agg: %v", err)
	}
	planJSON, err := aggStmt.ExplainWith(query.ExplainOptions{
		ColumnarStorage: true,
		ColumnarSchema:  schema,
	})
	if err != nil {
		t.Fatalf("ExplainWith: %v", err)
	}
	var doc struct {
		Plan struct {
			AccessPath            string `json:"access_path"`
			ColumnarProjectedCols *int   `json:"columnar_projected_cols"`
		} `json:"plan"`
	}
	if err := json.Unmarshal([]byte(planJSON), &doc); err != nil {
		t.Fatalf("unmarshal explain: %v (%s)", err, planJSON)
	}
	if doc.Plan.AccessPath != "columnar_vcsb_scan" {
		t.Fatalf("access_path = %q, want columnar_vcsb_scan", doc.Plan.AccessPath)
	}
	if doc.Plan.ColumnarProjectedCols == nil || *doc.Plan.ColumnarProjectedCols != 2 {
		t.Fatalf("columnar_projected_cols = %v, want 2", doc.Plan.ColumnarProjectedCols)
	}
}

func TestFileColumnarWarmZeroAllocs(t *testing.T) {
	col, schema := buildTestColumnarTable(t, 4096)
	snap, err := col.Snapshot()
	if err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	defer func() { _ = snap.Close() }()

	stmt, err := query.PrepareStatement(`SELECT SUM(amount), COUNT(*) FROM orders WHERE status = 1`)
	if err != nil {
		t.Fatalf("PrepareSQL: %v", err)
	}
	var exec query.Exec
	defer exec.Release()
	src := query.FromFileColumnar(snap, schema)

	// Warm up
	if _, err := stmt.RunInto(&exec, src, nil); err != nil {
		t.Fatalf("warmup RunInto: %v", err)
	}

	allocs := alloctest.PerRun(50, func() {
		if _, err := stmt.RunInto(&exec, src, nil); err != nil {
			t.Fatalf("RunInto: %v", err)
		}
	})
	if allocs != 0 {
		t.Fatalf("expected 0 allocs/op on warm direct VCSB columnar scan, got %.2f", allocs)
	}
}

func TestFileColumnarEdgeCases(t *testing.T) {
	dir := t.TempDir()
	f, err := os.Create(filepath.Join(dir, "edge.vdb"))
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	col, err := durable.Create(f, durable.Options{})
	if err != nil {
		_ = f.Close()
		t.Fatalf("durable.Create: %v", err)
	}
	t.Cleanup(func() {
		_ = col.Close()
		_ = f.Close()
	})

	specs := []columnbatch.ColSpec{
		{Name: "id", Type: columnbatch.TypeInt64},
		{Name: "status", Type: columnbatch.TypeInt64},
		{Name: "price", Type: columnbatch.TypeDecimal, Scale: 2},
		{Name: "fval", Type: columnbatch.TypeFloat64},
		{Name: "payload", Type: columnbatch.TypeDynamic},
	}
	batch := &columnbatch.Batch{}
	batch.ResetSchema(specs...)
	var keys [][]byte

	type rowData struct {
		id      int64
		status  *int64
		price   int64
		fval    float64
		payload string
	}
	s1, s2, s3 := int64(1), int64(2), int64(3)
	negZero := math.Copysign(0, -1)
	rows := []rowData{
		{id: 1, status: &s1, price: 1000, fval: 0.0, payload: `{"k":"one"}`},
		{id: 2, status: &s2, price: 1001, fval: negZero, payload: `{"k":"two"}`},
		{id: 3, status: &s3, price: 2000, fval: 1.5, payload: `42`},
		{id: 4, status: nil, price: 3000, fval: 1.5, payload: `null`},
		{id: 9007199254740993, status: &s2, price: 1000, fval: 2.5, payload: `10`},
	}
	for i, r := range rows {
		keys = append(keys, []byte(fmt.Sprintf("%016d", i+1)))
		batch.Cols[0].AppendInt64(r.id)
		if r.status == nil {
			batch.Cols[1].AppendNull()
		} else {
			batch.Cols[1].AppendInt64(*r.status)
		}
		batch.Cols[2].AppendInt64(r.price)
		batch.Cols[3].AppendFloat64(r.fval)
		if r.payload == "null" {
			batch.Cols[4].AppendDynamicNull()
		} else {
			batch.Cols[4].AppendDynamicJSON([]byte(r.payload))
		}
	}
	batch.Rows = len(rows)
	if err := col.PutColumnarBatch(keys, batch); err != nil {
		t.Fatalf("PutColumnarBatch: %v", err)
	}

	snap, err := col.Snapshot()
	if err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	defer func() { _ = snap.Close() }()

	schema := &query.ColumnarSchema{Columns: []string{"id", "status", "price", "fval", "payload"}}
	src := query.FromFileColumnar(snap, schema)
	var exec query.Exec
	defer exec.Release()

	// 1. Nested OR predicate must not clobber outer OR accumulation AND must be 0 allocs warm.
	nestedOrStmt, err := query.PrepareStatement(
		`SELECT COUNT(*) FROM orders WHERE status = 1 OR (status = 2 AND (id = 2 OR id = 9007199254740993))`,
	)
	if err != nil {
		t.Fatalf("Prepare nested OR: %v", err)
	}
	if _, err := nestedOrStmt.RunInto(&exec, src, nil); err != nil {
		t.Fatalf("RunInto nested OR: %v", err)
	}
	gotCount, _ := exec.Result.Columns[0].Cells[0].Int64()
	if gotCount != 3 {
		t.Fatalf("nested OR COUNT(*) = %d, want 3", gotCount)
	}
	orAllocs := alloctest.PerRun(50, func() {
		if _, err := nestedOrStmt.RunInto(&exec, src, nil); err != nil {
			t.Fatalf("RunInto nested OR alloc: %v", err)
		}
	})
	if orAllocs != 0 {
		t.Fatalf("nested OR warm allocs = %.2f, want 0", orAllocs)
	}

	// 2. TypeDecimal exact literal comparison: 10.004 must NOT round to 10.00!
	decEqStmt, err := query.PrepareStatement(`SELECT COUNT(*) FROM orders WHERE price = 10.004`)
	if err != nil {
		t.Fatalf("Prepare decEq: %v", err)
	}
	if _, err := decEqStmt.RunInto(&exec, src, nil); err != nil {
		t.Fatalf("RunInto decEq: %v", err)
	}
	decEqCnt, _ := exec.Result.Columns[0].Cells[0].Int64()
	if decEqCnt != 0 {
		t.Fatalf("price = 10.004 matched %d rows, want 0", decEqCnt)
	}

	decGeStmt, err := query.PrepareStatement(`SELECT COUNT(*) FROM orders WHERE price >= 10.004`)
	if err != nil {
		t.Fatalf("Prepare decGe: %v", err)
	}
	if _, err := decGeStmt.RunInto(&exec, src, nil); err != nil {
		t.Fatalf("RunInto decGe: %v", err)
	}
	decGeCnt, _ := exec.Result.Columns[0].Cells[0].Int64()
	if decGeCnt != 3 {
		t.Fatalf("price >= 10.004 matched %d rows, want 3 (10.01, 20.00, 30.00)", decGeCnt)
	}

	// 3. Large int64 vs float64 literal (2^53 + 1 vs 2^53.0) must not lose precision!
	bigIntEq, err := query.PrepareStatement(`SELECT COUNT(*) FROM orders WHERE id = 9007199254740992.0`)
	if err != nil {
		t.Fatalf("Prepare bigIntEq: %v", err)
	}
	if _, err := bigIntEq.RunInto(&exec, src, nil); err != nil {
		t.Fatalf("RunInto bigIntEq: %v", err)
	}
	bigEqCnt, _ := exec.Result.Columns[0].Cells[0].Int64()
	if bigEqCnt != 0 {
		t.Fatalf("id = 9007199254740992.0 matched %d rows, want 0", bigEqCnt)
	}
	bigIntGt, err := query.PrepareStatement(`SELECT COUNT(*) FROM orders WHERE id > 9007199254740992.0`)
	if err != nil {
		t.Fatalf("Prepare bigIntGt: %v", err)
	}
	if _, err := bigIntGt.RunInto(&exec, src, nil); err != nil {
		t.Fatalf("RunInto bigIntGt: %v", err)
	}
	bigGtCnt, _ := exec.Result.Columns[0].Cells[0].Int64()
	if bigGtCnt != 1 {
		t.Fatalf("id > 9007199254740992.0 matched %d rows, want 1", bigGtCnt)
	}

	// 4. TypeDynamic projection must NOT silently return NULL!
	dynProj, err := query.PrepareStatement(`SELECT id, payload FROM orders WHERE id = 1`)
	if err != nil {
		t.Fatalf("Prepare dynProj: %v", err)
	}
	if _, err := dynProj.RunInto(&exec, src, nil); err != nil {
		t.Fatalf("RunInto dynProj: %v", err)
	}
	if exec.Result.RowCount != 1 {
		t.Fatalf("dynProj RowCount = %d, want 1", exec.Result.RowCount)
	}
	if exec.Result.Columns[1].Cells[0].Kind() == query.TypeNull {
		t.Fatalf("TypeDynamic column payload returned NULL, want JSON object")
	}

	// 5. Numeric aggregate over TypeDynamic must NOT silently skip numeric values!
	dynSum, err := query.PrepareStatement(`SELECT SUM(payload) FROM orders`)
	if err != nil {
		t.Fatalf("Prepare dynSum: %v", err)
	}
	if _, err := dynSum.RunInto(&exec, src, nil); err != nil {
		t.Fatalf("RunInto dynSum: %v", err)
	}
	gotDynSum, ok := exec.Result.Columns[0].Cells[0].Int64()
	if !ok || gotDynSum != 52 {
		t.Fatalf("SUM(TypeDynamic payload) = (%d, %v), want (52, true)", gotDynSum, ok)
	}

	// 6. NOT (status = 1): NULL row must NOT match, and EXPLAIN must not claim columnar_vcsb_scan.
	notStmt, err := query.PrepareStatement(`SELECT COUNT(*) FROM orders WHERE NOT (status = 1)`)
	if err != nil {
		t.Fatalf("Prepare NOT: %v", err)
	}
	if _, err := notStmt.RunInto(&exec, src, nil); err != nil {
		t.Fatalf("RunInto NOT: %v", err)
	}
	notCnt, _ := exec.Result.Columns[0].Cells[0].Int64()
	if notCnt != 3 {
		t.Fatalf("NOT (status = 1) matched %d rows, want 3 (excluding status=1 and status IS NULL)", notCnt)
	}
	notExplain, err := notStmt.ExplainWith(query.ExplainOptions{
		ColumnarStorage: true,
		ColumnarSchema:  schema,
	})
	if err != nil {
		t.Fatalf("Explain NOT: %v", err)
	}
	if strings.Contains(notExplain, `"columnar_vcsb_scan"`) {
		t.Fatalf("EXPLAIN for NOT (status = 1) should not claim columnar_vcsb_scan: %s", notExplain)
	}

	// 7. GROUP BY with -0.0 and +0.0 merges into one group.
	grpFloat, err := query.PrepareStatement(`SELECT fval, COUNT(*) FROM orders GROUP BY fval`)
	if err != nil {
		t.Fatalf("Prepare GROUP BY float: %v", err)
	}
	if _, err := grpFloat.RunInto(&exec, src, nil); err != nil {
		t.Fatalf("RunInto GROUP BY float: %v", err)
	}
	if exec.Result.RowCount != 3 {
		t.Fatalf("GROUP BY fval RowCount = %d, want 3 (0.0/-0.0 merged, 1.5, 2.5)", exec.Result.RowCount)
	}
}
