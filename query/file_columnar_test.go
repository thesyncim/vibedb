package query_test

import (
	"encoding/binary"
	"encoding/json"
	"fmt"
	"math"
	"math/big"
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

func TestFileColumnarLocalDenseAndPostOrderEdgeCases(t *testing.T) {
	colFile, err := os.OpenFile(filepath.Join(t.TempDir(), "orders_col.vjc"), os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		t.Fatalf("os.OpenFile(col): %v", err)
	}
	t.Cleanup(func() { _ = colFile.Close() })
	colColl, err := durable.Create(colFile, durable.Options{})
	if err != nil {
		t.Fatalf("durable.Create(col): %v", err)
	}
	t.Cleanup(func() { _ = colColl.Close() })

	docFile, err := os.OpenFile(filepath.Join(t.TempDir(), "orders_doc.vjc"), os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		t.Fatalf("os.OpenFile(doc): %v", err)
	}
	t.Cleanup(func() { _ = docFile.Close() })
	docColl, err := durable.Create(docFile, durable.Options{})
	if err != nil {
		t.Fatalf("durable.Create(doc): %v", err)
	}
	t.Cleanup(func() { _ = docColl.Close() })

	specs := []columnbatch.ColSpec{
		{Name: "id", Type: columnbatch.TypeInt64},
		{Name: "status", Type: columnbatch.TypeInt64},
		{Name: "region", Type: columnbatch.TypeBytes},
		{Name: "customer_id", Type: columnbatch.TypeInt64},
		{Name: "sparse_id", Type: columnbatch.TypeInt64},
		{Name: "amount", Type: columnbatch.TypeFloat64},
		{Name: "qty", Type: columnbatch.TypeInt64},
		{Name: "flag", Type: columnbatch.TypeBool},
	}

	// Build 2 batches with different local region dictionaries, negative int64
	// status keys, NULL keys, and NULL aggregate values so both local-dense and
	// post-order dense/sparse/general paths are exercised thoroughly.
	batchRegions := [][]string{
		{"us-east", "eu-west", "ap-south"},
		{"eu-west", "ca-central", "sa-east"},
	}

	const rowsPerBatch = 150
	var docKeys [][]byte
	var docVals [][]byte
	for bi, regs := range batchRegions {
		b := columnbatch.GetBatch()
		b.ResetSchema(specs...)
		keys := make([][]byte, 0, rowsPerBatch)
		for i := 0; i < rowsPerBatch; i++ {
			id := int64(bi*rowsPerBatch + i + 1)
			var kb [8]byte
			binary.BigEndian.PutUint64(kb[:], uint64(id))
			keys = append(keys, append([]byte(nil), kb[:]...))

			b.Cols[0].AppendInt64(id)
			var statusJSON, regionJSON, custJSON, sparseJSON, amtJSON, qtyJSON, flagJSON string
			if i%23 == 0 {
				b.Cols[1].AppendNull()
				statusJSON = "null"
			} else {
				st := int64((i % 7) - 3) // -3 .. +3
				b.Cols[1].AppendInt64(st)
				statusJSON = fmt.Sprintf("%d", st)
			}
			if i%19 == 0 {
				b.Cols[2].AppendNull()
				regionJSON = "null"
			} else {
				rg := regs[i%len(regs)]
				b.Cols[2].AppendString(rg)
				regionJSON = fmt.Sprintf("%q", rg)
			}
			if i%29 == 0 {
				b.Cols[3].AppendNull()
				b.Cols[4].AppendNull()
				custJSON = "null"
				sparseJSON = "null"
			} else {
				cid := int64(i % 25)
				sid := cid * 50000 // span > columnarDenseMaxSpan -> sparse path
				b.Cols[3].AppendInt64(cid)
				b.Cols[4].AppendInt64(sid)
				custJSON = fmt.Sprintf("%d", cid)
				sparseJSON = fmt.Sprintf("%d", sid)
			}
			if i%31 == 0 {
				b.Cols[5].AppendNull()
				amtJSON = "null"
			} else {
				amt := float64((i*37+bi*13)%500+1) / 4.0 // exact binary fractions (.0, .25, .5, .75)
				b.Cols[5].AppendFloat64(amt)
				amtJSON = fmt.Sprintf("%g", amt)
			}
			if i%37 == 0 {
				b.Cols[6].AppendNull()
				qtyJSON = "null"
			} else {
				qty := int64((i%11 + 1) * (bi + 1))
				b.Cols[6].AppendInt64(qty)
				qtyJSON = fmt.Sprintf("%d", qty)
			}
			fl := i%2 == 0
			b.Cols[7].AppendBool(fl)
			if fl {
				flagJSON = "true"
			} else {
				flagJSON = "false"
			}

			doc := fmt.Sprintf(
				`{"id":%d,"status":%s,"region":%s,"customer_id":%s,"sparse_id":%s,"amount":%s,"qty":%s,"flag":%s}`,
				id, statusJSON, regionJSON, custJSON, sparseJSON, amtJSON, qtyJSON, flagJSON,
			)
			docKeys = append(docKeys, append([]byte(nil), kb[:]...))
			docVals = append(docVals, []byte(doc))
		}
		b.Rows = rowsPerBatch
		if err := colColl.PutColumnarBatches(keys, []*columnbatch.Batch{b}); err != nil {
			columnbatch.PutBatch(b)
			t.Fatalf("PutColumnarBatches(%d): %v", bi, err)
		}
		columnbatch.PutBatch(b)
	}
	for start := 0; start < len(docKeys); start += 64 {
		end := start + 64
		if end > len(docKeys) {
			end = len(docKeys)
		}
		if err := docColl.Update(func(wb *durable.WriteBatch) error {
			for i := start; i < end; i++ {
				if err := wb.Put(docKeys[i], docVals[i]); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			t.Fatalf("docColl.Update(%d..%d): %v", start, end, err)
		}
	}

	colSnap, err := colColl.Snapshot()
	if err != nil {
		t.Fatalf("colColl.Snapshot: %v", err)
	}
	defer func() { _ = colSnap.Close() }()
	docSnap, err := docColl.Snapshot()
	if err != nil {
		t.Fatalf("docColl.Snapshot: %v", err)
	}
	defer func() { _ = docSnap.Close() }()

	schema := &query.ColumnarSchema{
		Columns: []string{"id", "status", "region", "customer_id", "sparse_id", "amount", "qty", "flag"},
	}
	colSrc := query.FromFileColumnar(colSnap, schema)
	docSrc := query.FromFile(docSnap)

	formatResult := func(r *query.Result) (string, [][]string) {
		hdr := ""
		for ci, c := range r.Columns {
			if ci > 0 {
				hdr += ","
			}
			hdr += c.Header
		}
		rows := make([][]string, r.RowCount)
		for row := 0; row < r.RowCount; row++ {
			line := make([]string, len(r.Columns))
			for ci := range r.Columns {
				cell := r.Columns[ci].Cells[row]
				line[ci] = cell.String()
			}
			rows[row] = line
		}
		return hdr, rows
	}

	queries := []struct {
		name string
		sql  string
		args []any
	}{
		{"LowCardStatusRegion", `SELECT status, region, COUNT(*), SUM(amount), AVG(qty), MIN(qty), MAX(qty) FROM orders GROUP BY status, region ORDER BY status, region`, nil},
		{"LowCardFiltered", `SELECT status, region, COUNT(*), SUM(amount), AVG(qty) FROM orders WHERE status >= -1 AND flag = true GROUP BY status, region ORDER BY status, region`, nil},
		{"LowCardPostOrderTop5", `SELECT status, region, COUNT(*), SUM(amount) FROM orders GROUP BY status, region ORDER BY SUM(amount) DESC, status ASC, region ASC LIMIT 5`, nil},
		{"LowCardPostOrderOffset", `SELECT status, region, COUNT(*), SUM(amount) FROM orders GROUP BY status, region ORDER BY SUM(amount) DESC, status ASC, region ASC LIMIT 5 OFFSET 4`, nil},
		{"LowCardAvgI64Order", `SELECT status, region, AVG(qty) FROM orders GROUP BY status, region ORDER BY AVG(qty) DESC, status ASC, region ASC LIMIT 6`, nil},
		{"DensePostOrderTop5", `SELECT customer_id, COUNT(*), SUM(amount) FROM orders GROUP BY customer_id ORDER BY SUM(amount) DESC, customer_id ASC LIMIT 5`, nil},
		{"DensePostOrderAsc", `SELECT customer_id, COUNT(*), SUM(amount) FROM orders GROUP BY customer_id ORDER BY SUM(amount) ASC, customer_id DESC LIMIT 5`, nil},
		{"DensePostOrderCount", `SELECT customer_id, COUNT(*) FROM orders GROUP BY customer_id ORDER BY COUNT(*) DESC, customer_id ASC LIMIT 5`, nil},
		{"DensePostOrderLimit0", `SELECT customer_id, COUNT(*), SUM(amount) FROM orders GROUP BY customer_id ORDER BY SUM(amount) DESC, customer_id ASC LIMIT 0`, nil},
		{"DensePostOrderOffsetPastEnd", `SELECT customer_id, COUNT(*), SUM(amount) FROM orders GROUP BY customer_id ORDER BY SUM(amount) DESC, customer_id ASC LIMIT 5 OFFSET 999`, nil},
		{"DensePostOrderNullsFirst", `SELECT customer_id, SUM(amount) FROM orders GROUP BY customer_id ORDER BY SUM(amount) DESC NULLS FIRST, customer_id ASC NULLS FIRST LIMIT 6`, nil},
		{"DensePostOrderAliasHeaders", `SELECT customer_id AS cid, COUNT(*) AS cnt, SUM(amount) AS total FROM orders GROUP BY customer_id ORDER BY total DESC, cid ASC LIMIT 5`, nil},
		{"SparsePostOrderTop5", `SELECT sparse_id, COUNT(*), SUM(amount) FROM orders GROUP BY sparse_id ORDER BY SUM(amount) DESC, sparse_id ASC LIMIT 5`, nil},
		{"SparsePostOrderOffset", `SELECT sparse_id, COUNT(*), SUM(amount) FROM orders GROUP BY sparse_id ORDER BY SUM(amount) DESC, sparse_id ASC LIMIT 4 OFFSET 3`, nil},
		{"ParamLimitOffset1", `SELECT customer_id, COUNT(*), SUM(amount) FROM orders GROUP BY customer_id ORDER BY SUM(amount) DESC, customer_id ASC LIMIT ? OFFSET ?`, []any{int64(4), int64(2)}},
		{"HavingNotPushedDown", `SELECT customer_id, COUNT(*), SUM(amount) FROM orders GROUP BY customer_id HAVING COUNT(*) > 5 ORDER BY SUM(amount) DESC, customer_id ASC LIMIT 5`, nil},
	}

	for _, tc := range queries {
		t.Run(tc.name, func(t *testing.T) {
			stmt, err := query.PrepareStatement(tc.sql)
			if err != nil {
				t.Fatalf("PrepareStatement: %v", err)
			}
			var colExec, docExec query.Exec
			defer colExec.Release()
			defer docExec.Release()
			colExec.Options.Workers = 4

			if _, err := stmt.RunInto(&colExec, colSrc, tc.args); err != nil {
				t.Fatalf("col RunInto: %v", err)
			}
			if _, err := stmt.RunInto(&docExec, docSrc, tc.args); err != nil {
				t.Fatalf("doc RunInto: %v", err)
			}
			colHdr, colRows := formatResult(&colExec.Result)
			docHdr, docRows := formatResult(&docExec.Result)
			if colHdr != docHdr {
				t.Fatalf("headers mismatch: col=%q doc=%q", colHdr, docHdr)
			}
			if len(colRows) != len(docRows) {
				t.Fatalf("row count mismatch: col=%d doc=%d", len(colRows), len(docRows))
			}
			for i := range colRows {
				for j := range colRows[i] {
					// amount is a float64 column, so its SUM is float8 there and
					// numeric over the JSON documents: equal values, different
					// display scales.
					if colRows[i][j] != docRows[i][j] &&
						!(amountColumn(strings.Split(colHdr, ",")[j]) &&
							sameDecimalValue(colRows[i][j], docRows[i][j])) {
						t.Fatalf("row %d col %d mismatch: col=%q doc=%q\ncolRow=%v\ndocRow=%v",
							i, j, colRows[i][j], docRows[i][j], colRows[i], docRows[i])
					}
				}
			}
		})
	}

	// Verify ResultRows budget enforcement on post-ordered columnar result.
	t.Run("PostOrderResultRowsBudget", func(t *testing.T) {
		stmt, err := query.PrepareStatement(`SELECT customer_id, COUNT(*), SUM(amount) FROM orders GROUP BY customer_id ORDER BY SUM(amount) DESC, customer_id ASC LIMIT 10`)
		if err != nil {
			t.Fatalf("PrepareStatement: %v", err)
		}
		var exec query.Exec
		defer exec.Release()
		exec.Options.ResultRows = 3
		_, err = stmt.RunInto(&exec, colSrc, nil)
		if err == nil {
			t.Fatalf("expected ResultBudgetError when ResultRows=3 and LIMIT=10")
		}
	})

	// Regression test: reusing the same Exec + prepared Statement across a
	// post-ordered columnar source followed by a non-columnar FromFile source
	// must NOT leak Workspace.columnarGroupOrdered into the second run.
	t.Run("ExecReuseColumnarThenDoc", func(t *testing.T) {
		stmt, err := query.PrepareStatement(`SELECT customer_id AS cid, COUNT(*) AS cnt, SUM(amount) AS total FROM orders GROUP BY customer_id ORDER BY total DESC, cid ASC LIMIT 5`)
		if err != nil {
			t.Fatalf("PrepareStatement: %v", err)
		}
		var sharedExec query.Exec
		defer sharedExec.Release()
		sharedExec.Options.Workers = 4

		if _, err := stmt.RunInto(&sharedExec, colSrc, nil); err != nil {
			t.Fatalf("col RunInto: %v", err)
		}
		colHdr, colRows := formatResult(&sharedExec.Result)

		if _, err := stmt.RunInto(&sharedExec, docSrc, nil); err != nil {
			t.Fatalf("doc RunInto on reused Exec: %v", err)
		}
		docHdr, docRows := formatResult(&sharedExec.Result)

		if colHdr != docHdr {
			t.Fatalf("headers mismatch after Exec reuse: col=%q doc=%q", colHdr, docHdr)
		}
		if len(colRows) != len(docRows) {
			t.Fatalf("row count mismatch after Exec reuse: col=%d doc=%d", len(colRows), len(docRows))
		}
		for i := range colRows {
			for j := range colRows[i] {
				// Column 2 is SUM(amount), float8 over the columnar source.
				if colRows[i][j] != docRows[i][j] && !(j == 2 && sameDecimalValue(colRows[i][j], docRows[i][j])) {
					t.Fatalf("row %d col %d mismatch after Exec reuse: col=%q doc=%q", i, j, colRows[i][j], docRows[i][j])
				}
			}
		}
	})
}

func TestFileColumnarLocalDenseOverflowAndFloatSpecials(t *testing.T) {
	t.Run("Int64OverflowSingleAndCrossBatch", func(t *testing.T) {
		dir := t.TempDir()
		colFile, err := os.OpenFile(filepath.Join(dir, "col.vjc"), os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
		if err != nil {
			t.Fatalf("open col: %v", err)
		}
		defer func() { _ = colFile.Close() }()
		colColl, err := durable.Create(colFile, durable.Options{})
		if err != nil {
			t.Fatalf("create col: %v", err)
		}
		defer func() { _ = colColl.Close() }()

		docFile, err := os.OpenFile(filepath.Join(dir, "doc.vjc"), os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
		if err != nil {
			t.Fatalf("open doc: %v", err)
		}
		defer func() { _ = docFile.Close() }()
		docColl, err := durable.Create(docFile, durable.Options{})
		if err != nil {
			t.Fatalf("create doc: %v", err)
		}
		defer func() { _ = docColl.Close() }()

		specs := []columnbatch.ColSpec{
			{Name: "status", Type: columnbatch.TypeInt64},
			{Name: "region", Type: columnbatch.TypeBytes},
			{Name: "qty", Type: columnbatch.TypeInt64},
		}

		type rowSpec struct {
			status int64
			region string
			qty    int64
		}
		batches := [][]rowSpec{
			// Batch 0: group (1, "us") overflows within a single batch; group (2, "eu")
			// stays within int64 in batch 0 and overflows on cross-batch merge in batch 1.
			{
				{1, "us", math.MaxInt64 - 10},
				{1, "us", 100},
				{2, "eu", math.MaxInt64 - 5},
				{3, "ap", 42},
			},
			{
				{2, "eu", 50},
				{3, "ap", 58},
			},
		}

		id := uint64(1)
		for bi, rows := range batches {
			b := columnbatch.GetBatch()
			b.ResetSchema(specs...)
			keys := make([][]byte, 0, len(rows))
			if err := docColl.Update(func(wb *durable.WriteBatch) error {
				for _, r := range rows {
					var kb [8]byte
					binary.BigEndian.PutUint64(kb[:], id)
					id++
					keys = append(keys, append([]byte(nil), kb[:]...))
					b.Cols[0].AppendInt64(r.status)
					b.Cols[1].AppendBytes([]byte(r.region))
					b.Cols[2].AppendInt64(r.qty)
					doc := fmt.Sprintf(`{"status":%d,"region":%q,"qty":%d}`, r.status, r.region, r.qty)
					if err := wb.Put(kb[:], []byte(doc)); err != nil {
						return err
					}
				}
				return nil
			}); err != nil {
				columnbatch.PutBatch(b)
				t.Fatalf("doc update(%d): %v", bi, err)
			}
			b.Rows = len(rows)
			if err := colColl.PutColumnarBatches(keys, []*columnbatch.Batch{b}); err != nil {
				columnbatch.PutBatch(b)
				t.Fatalf("PutColumnarBatches(%d): %v", bi, err)
			}
			columnbatch.PutBatch(b)
		}

		colSnap, err := colColl.Snapshot()
		if err != nil {
			t.Fatalf("colSnap: %v", err)
		}
		defer func() { _ = colSnap.Close() }()
		docSnap, err := docColl.Snapshot()
		if err != nil {
			t.Fatalf("docSnap: %v", err)
		}
		defer func() { _ = docSnap.Close() }()

		schema := &query.ColumnarSchema{Columns: []string{"status", "region", "qty"}}
		stmt, err := query.PrepareStatement(`SELECT status, region, COUNT(*), SUM(qty) FROM orders GROUP BY status, region ORDER BY status ASC, region ASC`)
		if err != nil {
			t.Fatalf("PrepareStatement: %v", err)
		}
		var colExec, docExec query.Exec
		defer colExec.Release()
		defer docExec.Release()
		colExec.Options.Workers = 2

		if _, err := stmt.RunInto(&colExec, query.FromFileColumnar(colSnap, schema), nil); err != nil {
			t.Fatalf("col RunInto: %v", err)
		}
		if _, err := stmt.RunInto(&docExec, query.FromFile(docSnap), nil); err != nil {
			t.Fatalf("doc RunInto: %v", err)
		}
		if colExec.Result.RowCount != docExec.Result.RowCount {
			t.Fatalf("row count mismatch: col=%d doc=%d", colExec.Result.RowCount, docExec.Result.RowCount)
		}
		for row := 0; row < colExec.Result.RowCount; row++ {
			for ci := range colExec.Result.Columns {
				got := colExec.Result.Columns[ci].Cells[row].String()
				want := docExec.Result.Columns[ci].Cells[row].String()
				if got != want {
					t.Fatalf("row %d col %d mismatch: col=%q doc=%q", row, ci, got, want)
				}
			}
		}
	})

	t.Run("PostOrderFloatNaNInfNegZero", func(t *testing.T) {
		dir := t.TempDir()
		colFile, err := os.OpenFile(filepath.Join(dir, "col.vjc"), os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
		if err != nil {
			t.Fatalf("open col: %v", err)
		}
		defer func() { _ = colFile.Close() }()
		colColl, err := durable.Create(colFile, durable.Options{})
		if err != nil {
			t.Fatalf("create col: %v", err)
		}
		defer func() { _ = colColl.Close() }()

		specs := []columnbatch.ColSpec{
			{Name: "customer_id", Type: columnbatch.TypeInt64},
			{Name: "amount", Type: columnbatch.TypeFloat64},
		}
		rows := []struct {
			cid int64
			amt float64
		}{
			{1, math.Copysign(0, -1)}, // -0.0
			{2, 0.0},                  // +0.0
			{3, math.Inf(1)},          // +Inf
			{4, math.Inf(-1)},         // -Inf
			{5, math.NaN()},           // NaN (sorts greatest in ASC, first in DESC)
			{6, 100.5},
		}
		b := columnbatch.GetBatch()
		b.ResetSchema(specs...)
		keys := make([][]byte, 0, len(rows))
		for i, r := range rows {
			var kb [8]byte
			binary.BigEndian.PutUint64(kb[:], uint64(i+1))
			keys = append(keys, append([]byte(nil), kb[:]...))
			b.Cols[0].AppendInt64(r.cid)
			b.Cols[1].AppendFloat64(r.amt)
		}
		b.Rows = len(rows)
		if err := colColl.PutColumnarBatches(keys, []*columnbatch.Batch{b}); err != nil {
			columnbatch.PutBatch(b)
			t.Fatalf("PutColumnarBatches: %v", err)
		}
		columnbatch.PutBatch(b)

		colSnap, err := colColl.Snapshot()
		if err != nil {
			t.Fatalf("colSnap: %v", err)
		}
		defer func() { _ = colSnap.Close() }()
		schema := &query.ColumnarSchema{Columns: []string{"customer_id", "amount"}}

		// DESC LIMIT 3 exercises fastSumDesc fast-reject against NaN / +Inf / finite.
		// Expected DESC order: cid 5 (NaN), cid 3 (+Inf), cid 6 (100.5).
		stmtDesc, err := query.PrepareStatement(`SELECT customer_id, SUM(amount) FROM orders GROUP BY customer_id ORDER BY SUM(amount) DESC, customer_id ASC LIMIT 3`)
		if err != nil {
			t.Fatalf("PrepareStatement DESC: %v", err)
		}
		var exec query.Exec
		defer exec.Release()
		if _, err := stmtDesc.RunInto(&exec, query.FromFileColumnar(colSnap, schema), nil); err != nil {
			t.Fatalf("RunInto DESC: %v", err)
		}
		wantDesc := []string{"5", "3", "6"}
		if exec.Result.RowCount != len(wantDesc) {
			t.Fatalf("DESC row count=%d, want %d", exec.Result.RowCount, len(wantDesc))
		}
		for i, want := range wantDesc {
			if got := exec.Result.Columns[0].Cells[i].String(); got != want {
				t.Fatalf("DESC row %d cid=%q, want %q", i, got, want)
			}
		}

		// ASC LIMIT 3: expected cid 4 (-Inf), cid 1 (-0.0, tie-broken by cid ASC), cid 2 (+0.0).
		stmtAsc, err := query.PrepareStatement(`SELECT customer_id, SUM(amount) FROM orders GROUP BY customer_id ORDER BY SUM(amount) ASC, customer_id ASC LIMIT 3`)
		if err != nil {
			t.Fatalf("PrepareStatement ASC: %v", err)
		}
		if _, err := stmtAsc.RunInto(&exec, query.FromFileColumnar(colSnap, schema), nil); err != nil {
			t.Fatalf("RunInto ASC: %v", err)
		}
		wantAsc := []string{"4", "1", "2"}
		if exec.Result.RowCount != len(wantAsc) {
			t.Fatalf("ASC row count=%d, want %d", exec.Result.RowCount, len(wantAsc))
		}
		for i, want := range wantAsc {
			if got := exec.Result.Columns[0].Cells[i].String(); got != want {
				t.Fatalf("ASC row %d cid=%q, want %q", i, got, want)
			}
		}
	})
}

// amountColumn reports a SUM over the float64 amount column, by header or
// by its alias.
func amountColumn(header string) bool {
	return strings.Contains(header, "amount") || header == "total"
}

func sameDecimalValue(a, b string) bool {
	x, okA := new(big.Rat).SetString(a)
	y, okB := new(big.Rat).SetString(b)
	return okA && okB && x.Cmp(y) == 0
}
