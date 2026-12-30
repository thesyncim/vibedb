package query

import (
	"encoding/json"
	"testing"

	"github.com/thesyncim/vibecodec/columnbatch"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
)

func buildSalesRefSegment(t testing.TB, sales []pipelineSaleRow) *store.Segment {
	t.Helper()
	var seg store.Segment
	for _, r := range sales {
		doc := map[string]any{
			"sku":    r.sku,
			"region": r.region,
			"status": r.status,
			"active": r.active,
			"cents":  r.cents,
			"score":  r.score,
		}
		if r.skuNull {
			doc["sku"] = nil
		}
		if r.regionNull {
			doc["region"] = nil
		}
		if r.centsNull {
			doc["cents"] = nil
		}
		if r.scoreNull {
			doc["score"] = nil
		}
		raw, err := json.Marshal(doc)
		if err != nil {
			t.Fatalf("marshal: %v", err)
		}
		if _, err := seg.Append(raw); err != nil {
			t.Fatalf("append: %v", err)
		}
	}
	return &seg
}

func TestSameColOrCompressedPushdownParity(t *testing.T) {
	sales, _ := makePipelineSalesData(4096, false)
	snap, closeSnap := makePipelineSalesSnap(t, "w6_or_sales", sales)
	defer closeSnap()
	seg := buildSalesRefSegment(t, sales)
	schema := &ColumnarSchema{
		Columns: []string{"sku", "region", "status", "active", "cents", "score"},
		Types:   []columnbatch.ColType{columnbatch.TypeBytes, columnbatch.TypeBytes, columnbatch.TypeBytes, columnbatch.TypeBool, columnbatch.TypeInt64, columnbatch.TypeFloat64},
	}

	cases := []struct {
		name          string
		sql           string
		nCols         int
		expectZeroDec bool
	}{
		{"Or2Bytes_Count", `SELECT COUNT(*) FROM sales WHERE status = 'paid' OR status = 'settled'`, 1, true},
		{"Or3Bytes_Nested_Agg", `SELECT COUNT(*), SUM(cents), MIN(cents), MAX(cents) FROM sales WHERE (status = 'paid' OR status = 'settled') OR status = 'pending'`, 4, true},
		{"OrInt64_Agg", `SELECT COUNT(*), SUM(cents) FROM sales WHERE cents = 100 OR cents = 200 OR cents = 300`, 2, true},
		{"OrBytes_TopK", `SELECT region, cents FROM sales WHERE status = 'paid' OR status = 'settled' ORDER BY cents DESC LIMIT 10`, 2, true},
		{"OrBytes_GroupBy", `SELECT region, COUNT(*), SUM(cents) FROM sales WHERE status = 'paid' OR status = 'settled' GROUP BY region ORDER BY region`, 3, true},
		{"OrMixedCols_Fallback", `SELECT COUNT(*) FROM sales WHERE status = 'paid' OR region = 'eu-west'`, 1, false},
		{"OrWithNull_3VL", `SELECT COUNT(*) FROM sales WHERE status = 'paid' OR status = 'refunded'`, 1, true},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			q, err := PrepareStatement(tc.sql)
			if err != nil {
				t.Fatalf("prepare: %v", err)
			}
			var exCol, exRef Exec
			curCol, err := q.RunInto(&exCol, FromFileColumnar(snap, schema), nil)
			if err != nil {
				t.Fatalf("columnar: %v", err)
			}
			got := topKCollectRows(t, curCol, tc.nCols)
			cs := exCol.ColumnarCompressedStats()
			if tc.expectZeroDec && cs.FullColumnsDecoded != 0 {
				t.Fatalf("expected FullColumnsDecoded==0 for %s, got %+v", tc.name, cs)
			}
			curRef, err := q.RunInto(&exRef, FromSegment(seg), nil)
			if err != nil {
				t.Fatalf("ref: %v", err)
			}
			want := topKCollectRows(t, curRef, tc.nCols)
			if len(got) != len(want) {
				t.Fatalf("rows got=%d want=%d", len(got), len(want))
			}
			for i := range got {
				if tc.name == "OrBytes_TopK" {
					if !topKCellEqual(got[i][1], want[i][1]) {
						t.Fatalf("row %d key got=%v want=%v", i, got[i][1], want[i][1])
					}
					continue
				}
				for c := range tc.nCols {
					if !topKCellEqual(got[i][c], want[i][c]) {
						t.Fatalf("row %d col %d got=%v want=%v", i, c, got[i][c], want[i][c])
					}
				}
			}
		})
	}
}

func TestFusedDict2ColGroupByParity(t *testing.T) {
	sales, _ := makePipelineSalesData(4096, false)
	snap, closeSnap := makePipelineSalesSnap(t, "w6_g2_sales", sales)
	defer closeSnap()
	seg := buildSalesRefSegment(t, sales)
	schema := &ColumnarSchema{
		Columns: []string{"sku", "region", "status", "active", "cents", "score"},
		Types:   []columnbatch.ColType{columnbatch.TypeBytes, columnbatch.TypeBytes, columnbatch.TypeBytes, columnbatch.TypeBool, columnbatch.TypeInt64, columnbatch.TypeFloat64},
	}

	cases := []struct {
		name  string
		sql   string
		nCols int
	}{
		{"GroupBy2Col_MultiAgg", `SELECT region, status, COUNT(*), SUM(cents), AVG(cents), MIN(cents), MAX(cents) FROM sales GROUP BY region, status ORDER BY region, status`, 7},
		{"GroupBy2Col_FilteredOr", `SELECT region, status, COUNT(*), SUM(cents) FROM sales WHERE status = 'paid' OR status = 'settled' GROUP BY region, status ORDER BY region, status`, 4},
		{"Distinct2Col", `SELECT DISTINCT region, status FROM sales ORDER BY region, status`, 2},
		{"Distinct1Col", `SELECT DISTINCT region FROM sales ORDER BY region`, 1},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			q, err := PrepareStatement(tc.sql)
			if err != nil {
				t.Fatalf("prepare: %v", err)
			}
			var exCol, exRef Exec
			exCol.Options.Workers = 1
			curCol, err := q.RunInto(&exCol, FromFileColumnar(snap, schema), nil)
			if err != nil {
				t.Fatalf("columnar: %v", err)
			}
			got := topKCollectRows(t, curCol, tc.nCols)
			cs := exCol.ColumnarCompressedStats()
			if cs.DirectEncodedAggStripes == 0 || cs.FullColumnsDecoded != 0 {
				t.Fatalf("expected fused dict group by (DirectEncodedAggStripes>0, FullColumnsDecoded==0), got %+v", cs)
			}
			curRef, err := q.RunInto(&exRef, FromSegment(seg), nil)
			if err != nil {
				t.Fatalf("ref: %v", err)
			}
			want := topKCollectRows(t, curRef, tc.nCols)
			if len(got) != len(want) {
				t.Fatalf("rows got=%d want=%d", len(got), len(want))
			}
			for i := range got {
				for c := range tc.nCols {
					if !topKCellEqual(got[i][c], want[i][c]) {
						t.Fatalf("row %d col %d got=%v want=%v", i, c, got[i][c], want[i][c])
					}
				}
			}
		})
	}
}

func TestWave6WarmZeroAllocs(t *testing.T) {
	sales, _ := makePipelineSalesData(16384, false)
	snap, closeSnap := makePipelineSalesSnap(t, "w6_zalloc", sales)
	defer closeSnap()
	schema := &ColumnarSchema{
		Columns: []string{"sku", "region", "status", "active", "cents", "score"},
		Types:   []columnbatch.ColType{columnbatch.TypeBytes, columnbatch.TypeBytes, columnbatch.TypeBytes, columnbatch.TypeBool, columnbatch.TypeInt64, columnbatch.TypeFloat64},
	}

	cases := []struct {
		name string
		sql  string
	}{
		{"SameColOr_ScalarAgg", `SELECT COUNT(*) FROM sales WHERE status = 'paid' OR status = 'settled'`},
		{"SameColOr_TopK", `SELECT region, cents FROM sales WHERE status = 'paid' OR status = 'settled' ORDER BY cents DESC LIMIT 10`},
		{"Dict2Col_GroupBy", `SELECT region, status, COUNT(*), SUM(cents), MIN(cents), MAX(cents) FROM sales GROUP BY region, status`},
		{"Distinct_2Col", `SELECT DISTINCT region, status FROM sales`},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			q, err := PrepareStatement(tc.sql)
			if err != nil {
				t.Fatal(err)
			}
			var ex Exec
			defer ex.Release()
			ex.Options.Workers = 1
			cur, err := q.RunInto(&ex, FromFileColumnar(snap, schema), nil)
			if err != nil {
				t.Fatal(err)
			}
			for cur.Next() {
			}
			if cs := ex.ColumnarCompressedStats(); cs.FullColumnsDecoded != 0 {
				t.Fatalf("expected FullColumnsDecoded==0, got %+v", cs)
			}
			allocs := testing.AllocsPerRun(50, func() {
				c, rerr := q.RunInto(&ex, FromFileColumnar(snap, schema), nil)
				if rerr != nil {
					t.Fatal(rerr)
				}
				for c.Next() {
				}
			})
			if allocs != 0 {
				t.Fatalf("%s allocated %.2f allocs/op warm (want 0)", tc.name, allocs)
			}
		})
	}
}

func BenchmarkWave6(b *testing.B) {
	var tb testing.T
	sales, _ := makePipelineSalesData(16384, false)
	salesSnap, closeSales := makePipelineSalesSnap(&tb, "bw6_sales", sales)
	defer closeSales()
	denseSales, _ := makePipelineSalesData(16384, false)
	regs := []string{"eu-west", "eu-central", "us-east", "ap-south"}
	sts := []string{"paid", "settled", "pending", "refunded"}
	for i := range denseSales {
		denseSales[i].regionNull = false
		denseSales[i].centsNull = false
		denseSales[i].region = regs[int((uint64(i)*2654435761)%4)]
		denseSales[i].status = sts[int((uint64(i)*40503)%4)]
		denseSales[i].cents = 100 + int64((uint64(i)*2654435761)%500)
	}
	denseSnap, closeDense := makePipelineSalesSnap(&tb, "bw6_dense", denseSales)
	defer closeDense()
	schema := &ColumnarSchema{
		Columns: []string{"sku", "region", "status", "active", "cents", "score"},
		Types:   []columnbatch.ColType{columnbatch.TypeBytes, columnbatch.TypeBytes, columnbatch.TypeBytes, columnbatch.TypeBool, columnbatch.TypeInt64, columnbatch.TypeFloat64},
	}

	cases := []struct {
		name string
		snap *durable.Snapshot
		sql  string
	}{
		{"SameColOr_FilterAgg_16384", salesSnap, `SELECT COUNT(*) FROM sales WHERE status = 'paid' OR status = 'settled'`},
		{"SameColOr_TopK_Limit10", salesSnap, `SELECT region, cents FROM sales WHERE status = 'paid' OR status = 'settled' ORDER BY cents DESC LIMIT 10`},
		{"Dict2Col_GroupBy_MultiAgg_16384", salesSnap, `SELECT region, status, COUNT(*), SUM(cents), MIN(cents), MAX(cents) FROM sales GROUP BY region, status`},
		{"Dict2Col_Dense_GroupBy_MultiAgg_16384", denseSnap, `SELECT region, status, COUNT(*), SUM(cents), MIN(cents), MAX(cents) FROM sales GROUP BY region, status`},
	}

	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			q, err := PrepareStatement(tc.sql)
			if err != nil {
				b.Fatal(err)
			}
			var ex Exec
			defer ex.Release()
			ex.Options.Workers = 1
			if _, err := q.RunInto(&ex, FromFileColumnar(tc.snap, schema), nil); err != nil {
				b.Fatal(err)
			}
			b.ResetTimer()
			b.ReportAllocs()
			for b.Loop() {
				c, err := q.RunInto(&ex, FromFileColumnar(tc.snap, schema), nil)
				if err != nil {
					b.Fatal(err)
				}
				for c.Next() {
				}
			}
		})
	}
}
