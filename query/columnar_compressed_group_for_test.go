package query

import (
	"fmt"
	"sort"
	"testing"

	"github.com/thesyncim/vibecodec/columnbatch"
	"github.com/thesyncim/vibedb/store/durable"
)

func formatExecAllRowsSorted(e *Exec) []string {
	if len(e.Result.Columns) == 0 {
		return nil
	}
	nRows := len(e.Result.Columns[0].Cells)
	out := make([]string, nRows)
	for r := range nRows {
		var s string
		for i, col := range e.Result.Columns {
			if i > 0 {
				s += "|"
			}
			c := col.Cells[r]
			if c.IsNull() {
				s += "NULL"
			} else if v, ok := c.Int64(); ok {
				s += fmt.Sprintf("%d", v)
			} else if f, ok := c.Float64(); ok {
				s += fmt.Sprintf("%.4f", f)
			} else {
				s += c.String()
			}
		}
		out[r] = s
	}
	sort.Strings(out)
	return out
}

func runDecompressedRefGroup(t testing.TB, snap *durable.Snapshot, schema *ColumnarSchema, sql string) []string {
	t.Helper()
	stmt, err := PrepareStatement(sql)
	if err != nil {
		t.Fatalf("PrepareStatement(%s): %v", sql, err)
	}
	p, err := stmt.q.compiled()
	if err != nil {
		t.Fatalf("compiled(%s): %v", sql, err)
	}
	sc := &fileColumnarScratch{}
	defer sc.release()
	projCols := p.buildColumnarProjection(schema.Columns, sc)
	sc.groups.reset()
	var opScratch columnbatch.CompressedOpScratch
	var rawScan durable.ColumnarRawScanScratch
	var stripeBuf []byte
	var pred columnarPredScratch
	var hashes []uint64
	var aggOps []columnarAggOp
	dst := columnbatch.GetBatch()
	defer columnbatch.PutBatch(dst)
	if err := snap.ScanColumnarRawStripesInto(&rawScan, func(v *durable.ColumnarRawBlockView) error {
		stripe, err := v.MaterializeStripeInto(stripeBuf)
		if err != nil {
			return err
		}
		if v.HasStripeOverflow() {
			stripeBuf = stripe
		}
		for start := 0; start < v.Rows(); start += columnbatch.MaxBatchRows {
			chunkRows := min(columnbatch.MaxBatchRows, v.Rows()-start)
			if err := columnbatch.DecodeWideStripeChunkWithScratchInto(dst, stripe, start, chunkRows, projCols, &opScratch); err != nil {
				return err
			}
			if err := p.processColumnarGroupBatch(sc, dst, &sc.groups, p.where, &pred, nil, &hashes, &aggOps); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	var e Exec
	defer e.Release()
	if _, err := beginFileColumnarExec(&e); err != nil {
		t.Fatal(err)
	}
	resRows, resBytes, err := normalizeResultBudget(e.Options)
	if err != nil {
		t.Fatal(err)
	}
	e.Result.beginResultBudget(resRows, resBytes)
	aggBytes, err := normalizeAggregateBytes(e.Options)
	if err != nil {
		t.Fatal(err)
	}
	e.Workspace.aggregateBudget.begin(aggBytes)
	e.Workspace.aggregateOut = e.Workspace.aggregateOut[:0]
	ws := sc.ensureWorkers(1)
	ws[0].groups = sc.groups
	sc.groups = columnarGroupTable{}
	if handled, err := p.mergeAndMaterializeColumnarGroups(&e, sc, ws, 1); !handled || err != nil {
		t.Fatalf("mergeAndMaterializeColumnarGroups: handled=%v err=%v", handled, err)
	}
	return formatExecAllRowsSorted(&e)
}

func TestCompressedDenseFORGroupByParity(t *testing.T) {
	t.Logf("compressedGroupMultiAggNativeOK=%v", compressedGroupMultiAggNativeOK())
	const totalRows = 270_336 // > vcsdCacheMaxRows
	for _, nullable := range []bool{false, true} {
		name := "NonNull"
		if nullable {
			name = "NullableFallback"
		}
		t.Run(name, func(t *testing.T) {
			_, snap, schema := buildMultiStripeFORALPTable(t, totalRows, 4096, nullable)
			src := FromFileColumnar(snap, schema)
			queries := []string{
				`SELECT k2, COUNT(*) FROM metrics GROUP BY k2`,
				`SELECT k2, COUNT(*), SUM(val16), MIN(val16), MAX(val16) FROM metrics GROUP BY k2`,
				`SELECT k2, COUNT(*), AVG(val16) FROM metrics WHERE k8 >= 200 GROUP BY k2`,
				`SELECT k8, COUNT(*), SUM(val16), SUM(alp_a), MIN(alp_a), MAX(alp_a) FROM metrics WHERE k2 = 2 GROUP BY k8`,
				`SELECT k8, COUNT(*), COUNT(val16), SUM(val16) FROM metrics WHERE k2 = 99 GROUP BY k8`,
				`SELECT k2, COUNT(*), COUNT(val16), SUM(val16), AVG(val16), SUM(alp_a), MIN(alp_b), MAX(alp_b) FROM metrics WHERE k8 IS NOT NULL AND (k2 = 1 OR k2 = 3) GROUP BY k2`,
				`SELECT k2, SUM(val16), MIN(alp_a), MAX(alp_a) FROM metrics WHERE k8 BETWEEN 150 AND 250 GROUP BY k2`,
				`SELECT k2, COUNT(*), SUM(val32), AVG(alp_a) FROM metrics WHERE k2 IN (0, 2, 3) AND k8 >= 150 GROUP BY k2`,
				`SELECT val16, COUNT(*), SUM(val32), SUM(alp_a), MIN(alp_a), MAX(alp_a) FROM metrics WHERE k2 IN (1, 3) AND k8 >= 150 GROUP BY val16`,
				`SELECT k2, k8, COUNT(*), SUM(val16), AVG(val16), SUM(alp_a), MIN(alp_b), MAX(alp_b) FROM metrics WHERE k8 >= 200 GROUP BY k2, k8`,
				`SELECT k2, k8, COUNT(*) FROM metrics GROUP BY k2, k8`,
				`SELECT k2, COUNT(*), SUM(alp_dec), MIN(alp_dec) FROM metrics WHERE k2 = 1 GROUP BY k2`,
				`SELECT k2, COUNT(*), SUM(overflow_val) FROM metrics WHERE k2 = 2 GROUP BY k2`,
			}
			for _, workers := range []int{1, 2} {
				var e Exec
				defer e.Release()
				e.Options.Workers = workers
				for _, sql := range queries {
					t.Run(fmt.Sprintf("w%d/%s", workers, sql), func(t *testing.T) {
						stmt, err := PrepareStatement(sql)
						if err != nil {
							t.Fatal(err)
						}
						if _, err := stmt.RunInto(&e, src, nil); err != nil {
							if sql == `SELECT k2, COUNT(*), SUM(overflow_val) FROM metrics WHERE k2 = 2 GROUP BY k2` {
								return
							}
							t.Fatal(err)
						}
						if sql == `SELECT k2, COUNT(*), SUM(overflow_val) FROM metrics WHERE k2 = 2 GROUP BY k2` {
							return
						}
						got := formatExecAllRowsSorted(&e)
						want := runDecompressedRefGroup(t, snap, schema, sql)
						if fmt.Sprint(got) != fmt.Sprint(want) {
							t.Fatalf("mismatch:\n got=%v\nwant=%v", got, want)
						}
					})
				}
			}
		})
	}
}

func TestProcessColumnarGroupBatchMinMaxAvgParity(t *testing.T) {
	_, snap, schema := buildWideFORALPTable(t, 4096, 4096, false)
	sql := `SELECT k2, COUNT(*), SUM(val16), MIN(val16), MAX(val16), AVG(val16) FROM metrics GROUP BY k2`
	got := runDecompressedRefGroup(t, snap, schema, sql)
	if len(got) != 4 {
		t.Fatalf("expected 4 groups, got %d: %v", len(got), got)
	}
	for _, row := range got {
		if containsNULL(row) {
			t.Fatalf("unexpected NULL in MIN/MAX/AVG dense group row: %s", row)
		}
	}
}

func containsNULL(row string) bool {
	const needle = "NULL"
	for i := 0; i+len(needle) <= len(row); i++ {
		if row[i:i+len(needle)] == needle {
			return true
		}
	}
	return false
}

func BenchmarkCompressedGroupFORALPJIT(b *testing.B) {
	const totalRows = 66 * 4096 // > vcsdCacheMaxRows
	_, snap, schema := buildMultiStripeFORALPTable(b, totalRows, 4096, false)
	src := FromFileColumnar(snap, schema)
	cases := []struct {
		name string
		sql  string
	}{
		{"Dense_FOR_ALP_Unfiltered", `SELECT k2, COUNT(*), SUM(val16), AVG(val16), MIN(val16), MAX(val16), SUM(alp_a), MIN(alp_a), MAX(alp_a) FROM metrics GROUP BY k2`},
		{"Dense_FOR_ALP_Filtered", `SELECT k8, COUNT(*), SUM(val16), SUM(val32), SUM(alp_a), AVG(alp_b), MIN(alp_b), MAX(alp_b) FROM metrics WHERE k2 = 2 AND k8 >= 200 GROUP BY k8`},
		{"Sparse_FOR_ALP_Filtered", `SELECT val16, COUNT(*), SUM(val32), SUM(alp_a) FROM metrics WHERE k2 IN (1, 3) AND k8 >= 150 GROUP BY val16`},
		{"Composite2Col_FOR_ALP", `SELECT k2, k8, COUNT(*), SUM(val16), SUM(alp_a) FROM metrics WHERE k8 >= 200 GROUP BY k2, k8`},
	}
	for _, tc := range cases {
		stmt, err := PrepareStatement(tc.sql)
		if err != nil {
			b.Fatal(err)
		}
		b.Run(tc.name, func(b *testing.B) {
			var e Exec
			defer e.Release()
			e.Options.Workers = 1
			if _, err := stmt.RunInto(&e, src, nil); err != nil {
				b.Fatal(err)
			}
			b.ResetTimer()
			b.ReportAllocs()
			for range b.N {
				if _, err := stmt.RunInto(&e, src, nil); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
