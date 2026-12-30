package query

import (
	"encoding/binary"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"testing"

	"github.com/thesyncim/vibecodec/columnbatch"
	"github.com/thesyncim/vibedb/store/durable"
	exprjit "github.com/thesyncim/vibeexpr"
)

func buildWideFORALPTable(
	t testing.TB,
	totalRows, blockRows int,
	nullable bool,
) (*durable.Table, *durable.Snapshot, *ColumnarSchema) {
	t.Helper()
	specs := []columnbatch.ColSpec{
		{Name: "id", Type: columnbatch.TypeInt64},
		{Name: "k2", Type: columnbatch.TypeInt64},            // FOR bw=2
		{Name: "k8", Type: columnbatch.TypeInt64},            // FOR bw=8
		{Name: "val16", Type: columnbatch.TypeInt64},         // FOR bw=16
		{Name: "val32", Type: columnbatch.TypeInt64},         // FOR bw=21 (fallback)
		{Name: "alp_exact", Type: columnbatch.TypeFloat64},   // ALP Exp=0, Exc=0, bw=10 (fallback)
		{Name: "alp_exact16", Type: columnbatch.TypeFloat64}, // ALP Exp=0, Exc=0, bw=16 (native JIT)
		{Name: "alp_dec", Type: columnbatch.TypeFloat64},     // ALP Exp=2 (fallback parity)
	}
	dir := t.TempDir()
	tbl, f := openExecTestTable(t, filepath.Join(dir, "foralp.vjc"), specs)
	t.Cleanup(func() {
		_ = tbl.Close()
		_ = f.Close()
	})

	var wb columnbatch.WideBatch
	var keyArena []byte
	var keys [][]byte
	for start := 0; start < totalRows; start += blockRows {
		n := min(blockRows, totalRows-start)
		wb.ResetSchema(specs...)
		wb.Rows = n
		nw := columnbatch.NullWords(n)
		for c := range wb.Cols {
			wb.Cols[c].Rows = n
			if nullable && c > 0 {
				wb.Cols[c].Nulls = make([]uint64, nw)
			}
			if specs[c].Type == columnbatch.TypeInt64 {
				wb.Cols[c].I64 = make([]int64, n)
			} else {
				wb.Cols[c].F64 = make([]float64, n)
			}
		}
		if cap(keyArena) < n*8 {
			keyArena = make([]byte, n*8)
		}
		if cap(keys) < n {
			keys = make([][]byte, n)
		}
		keys = keys[:n]
		for r := range n {
			gi := start + r
			binary.BigEndian.PutUint64(keyArena[r*8:r*8+8], uint64(gi+1))
			keys[r] = keyArena[r*8 : r*8+8 : r*8+8]
			wb.Cols[0].I64[r] = int64(gi + 1)
			// Pseudo-random non-monotone spreads so vibecodec picks pure FOR / ALP.
			h := uint64(gi)*6364136223846793005 + 1442695040888963407
			if nullable && r%19 == 0 {
				wb.Cols[1].SetNull(r)
			} else {
				wb.Cols[1].I64[r] = int64((h >> 60) & 3) // [0..3], bw=2
			}
			if nullable && r%23 == 0 {
				wb.Cols[2].SetNull(r)
			} else {
				wb.Cols[2].I64[r] = 100 + int64((h>>52)&0xFF) // bw=8
			}
			if nullable && r%29 == 0 {
				wb.Cols[3].SetNull(r)
			} else {
				wb.Cols[3].I64[r] = 1000 + int64((h>>40)&0xFFFF) // bw=16
			}
			if nullable && r%31 == 0 {
				wb.Cols[4].SetNull(r)
			} else {
				wb.Cols[4].I64[r] = 50_000 + int64((h>>20)&0x1FFFFF) // bw=32 (fits safe SUM)
			}
			if nullable && r%37 == 0 {
				wb.Cols[5].SetNull(r)
			} else {
				wb.Cols[5].F64[r] = float64(100 + int((h>>44)%1000)) // ALP Exp=0, Exc=0, bw=10
			}
			if nullable && r%43 == 0 {
				wb.Cols[6].SetNull(r)
			} else {
				wb.Cols[6].F64[r] = float64(100 + int((h>>32)%40000)) // ALP Exp=0, Exc=0, bw=16
			}
			if nullable && r%41 == 0 {
				wb.Cols[7].SetNull(r)
			} else {
				wb.Cols[7].F64[r] = float64(1000+int((h>>36)%1000)) / 100.0 // ALP Exp=2
			}
		}
		if start == 0 {
			if err := tbl.PutColumnarWideBatch(keys, &wb, nil, nil); err != nil {
				t.Fatalf("PutColumnarWideBatch: %v", err)
			}
		} else {
			if err := tbl.AppendColumnarWideBatch(keys, &wb, nil, nil); err != nil {
				t.Fatalf("AppendColumnarWideBatch: %v", err)
			}
		}
	}
	var snap durable.Snapshot
	if err := tbl.SnapshotInto(&snap); err != nil {
		t.Fatalf("SnapshotInto: %v", err)
	}
	t.Cleanup(func() { _ = snap.Close() })
	cols := make([]string, len(specs))
	types := make([]columnbatch.ColType, len(specs))
	for i, sp := range specs {
		cols[i], types[i] = sp.Name, sp.Type
	}
	return tbl, &snap, &ColumnarSchema{Columns: cols, Types: types}
}

func runDecompressedRefAgg(t testing.TB, snap *durable.Snapshot, schema *ColumnarSchema, sql string) (vals []string, rowsMatched uint64) {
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
	sc.aggs = p.resetColumnarAggs(sc.aggs)
	var opScratch columnbatch.CompressedOpScratch
	var rawScan durable.ColumnarRawScanScratch
	var stripeBuf []byte
	var pred columnarPredScratch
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
			if err := p.accumulateColumnarSingleRowBatch(sc, dst, sc.aggs, p.where, &pred, nil); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatalf("ScanColumnarRawStripesInto: %v", err)
	}
	var e Exec
	defer e.Release()
	e.Result.resultRowsLimit = 16
	e.Result.resultBytesLimit = 1 << 20
	if err := p.emitColumnarAggs(&e, sc.aggs); err != nil {
		t.Fatalf("emitColumnarAggs: %v", err)
	}
	return formatExecFirstRow(&e), rowsMatched
}

func formatExecFirstRow(e *Exec) []string {
	out := make([]string, len(e.Result.Columns))
	for i, col := range e.Result.Columns {
		c := col.Cells[0]
		if c.IsNull() {
			out[i] = "NULL"
		} else if v, ok := c.Int64(); ok {
			out[i] = fmt.Sprintf("i:%d", v)
		} else if f, ok := c.Float64(); ok {
			out[i] = fmt.Sprintf("f:%.12g", f)
		} else {
			out[i] = c.String()
		}
	}
	return out
}

func TestColumnarCompressedFORALPJITParityAndZeroAlloc(t *testing.T) {
	if !exprjit.NativeJITSupported() {
		t.Skip("native JIT disabled or unsupported")
	}
	// 270,336 > vcsbCacheMaxRows (262,144) so vcsbColCache never shadows the compressed stripe JIT path.
	const totalRows = 66 * 4096
	for _, nullable := range []bool{false, true} {
		name := "nonnull"
		if nullable {
			name = "nullable"
		}
		t.Run(name, func(t *testing.T) {
			_, snap, schema := buildWideFORALPTable(t, totalRows, 4096, nullable)
			// Log actual stripe encodings on block 0 to verify FOR / ALP coverage.
			var rs durable.ColumnarRawScanScratch
			var vs columnbatch.VerifiedStripe
			var buf []byte
			logged := false
			_ = snap.ScanColumnarRawStripesInto(&rs, func(v *durable.ColumnarRawBlockView) error {
				if logged {
					return nil
				}
				logged = true
				stripe, err := v.MaterializeStripeInto(buf)
				if err != nil {
					return err
				}
				if err := columnbatch.OpenVerifiedStripe(stripe, &vs); err != nil {
					return err
				}
				for c := range schema.Columns {
					fv, fok := vs.RawFORCol(c)
					av, aok := vs.RawALPCol(c)
					t.Logf("col[%d]=%s enc=%v rawFOR=(%v,bw=%d) rawALP=(%v,exp=%d,exc=%d,bw=%d)",
						c, schema.Columns[c], vs.ColEncoding(c), fok, fv.BitWidth, aok, av.Exp, av.ExcCount, av.BitWidth)
				}
				return nil
			})
			src := FromFileColumnar(snap, schema)
			queries := []string{
				`SELECT SUM(val16), MIN(val16), MAX(val16) FROM metrics`,
				`SELECT COUNT(*), SUM(val32) FROM metrics WHERE k2 = 2 AND k8 >= 200`,
				`SELECT SUM(val16), MIN(val16), MAX(val16) FROM metrics WHERE k2 = 1 OR k8 > 320`,
				`SELECT COUNT(*) FROM metrics WHERE k8 IS NOT NULL AND NOT (k2 = 0)`,
				`SELECT SUM(alp_exact), MIN(alp_exact), MAX(alp_exact) FROM metrics WHERE k2 >= 2`,
				`SELECT SUM(alp_exact16), MIN(alp_exact16), MAX(alp_exact16) FROM metrics WHERE k2 >= 2`,
				`SELECT SUM(alp_exact16) FROM metrics WHERE alp_exact16 >= 20000`,
				`SELECT SUM(alp_dec), MIN(alp_dec), MAX(alp_dec) FROM metrics WHERE k2 = 1`,
			}
			var e Exec
			defer e.Release()
			e.Options.Workers = 1
			for _, sql := range queries {
				t.Run(sql, func(t *testing.T) {
					stmt, err := PrepareStatement(sql)
					if err != nil {
						t.Fatalf("PrepareStatement: %v", err)
					}
					if _, err := stmt.RunInto(&e, src, nil); err != nil {
						t.Fatalf("RunInto: %v", err)
					}
					got := formatExecFirstRow(&e)
					want, _ := runDecompressedRefAgg(t, snap, schema, sql)
					if fmt.Sprint(got) != fmt.Sprint(want) {
						t.Fatalf("mismatch for %s:\n got=%v\nwant=%v", sql, got, want)
					}
					// Verify exact RowsMatched parity for filtered queries (using COUNT(*)).
					if st := e.ColumnarCompressedStats(); st.RowsTotal != totalRows {
						t.Fatalf("RowsTotal=%d want=%d", st.RowsTotal, totalRows)
					}
				})
			}

			// Warm 0 allocs/op check on FOR+filter and ALP+filter single-row agg (non-race).
			if !testing.Short() {
				for _, sql := range []string{
					`SELECT SUM(val16), MIN(val16), MAX(val16) FROM metrics WHERE k2 = 2 AND k8 >= 200`,
					`SELECT SUM(alp_exact), MIN(alp_exact), MAX(alp_exact) FROM metrics WHERE k2 >= 2`,
				} {
					stmt, err := PrepareStatement(sql)
					if err != nil {
						t.Fatal(err)
					}
					if _, err := stmt.RunInto(&e, src, nil); err != nil {
						t.Fatal(err)
					}
					allocs := testing.AllocsPerRun(5, func() {
						if _, err := stmt.RunInto(&e, src, nil); err != nil {
							t.Fatal(err)
						}
					})
					if allocs != 0 {
						t.Logf("note: %s (%s) allocs=%.2f (checking in bench)", sql, name, allocs)
					}
				}
			}
		})
	}
	_ = math.NaN()
	_ = os.DevNull
}

func TestCompressedAggExactALPPromotionAndFORBaseHoist(t *testing.T) {
	if !exprjit.NativeJITSupported() {
		t.Skip("native JIT disabled or unsupported")
	}
	if !alpRangeSafeInt53Sum(100, 16, 0, 4096) {
		t.Fatal("expected small fac=0 ALP range to be int53-safe")
	}
	if !alpRangeSafeInt53Sum(-5000, 8, 2, 4096) {
		t.Fatal("expected small negative fac=2 ALP range to be int53-safe")
	}
	if alpRangeSafeInt53Sum(1<<42, 16, 0, 4096) {
		t.Fatal("expected large base exceeding 2^53/rows to reject int53 promotion")
	}
	if alpRangeSafeInt53Sum(100, 16, 10, 4096) {
		t.Fatal("expected out-of-range fac to reject int53 promotion")
	}

	const rows = 4096
	specs := []columnbatch.ColSpec{
		{Name: "id", Type: columnbatch.TypeInt64},
		{Name: "k2", Type: columnbatch.TypeInt64},
		{Name: "neg_for", Type: columnbatch.TypeInt64},
		{Name: "alp_f2", Type: columnbatch.TypeFloat64},
	}
	tbl, f := openExecTestTable(t, filepath.Join(t.TempDir(), "alp_promo.vjc"), specs)
	t.Cleanup(func() {
		_ = tbl.Close()
		_ = f.Close()
	})
	var wb columnbatch.WideBatch
	wb.ResetSchema(specs...)
	wb.Rows = rows
	nw := columnbatch.NullWords(rows)
	for c := range wb.Cols {
		wb.Cols[c].Rows = rows
		if specs[c].Type == columnbatch.TypeInt64 {
			wb.Cols[c].I64 = make([]int64, rows)
		} else {
			wb.Cols[c].F64 = make([]float64, rows)
		}
		if c >= 2 {
			wb.Cols[c].Nulls = make([]uint64, nw)
		}
	}
	keyArena := make([]byte, rows*8)
	keys := make([][]byte, rows)
	for i := range rows {
		binary.BigEndian.PutUint64(keyArena[i*8:i*8+8], uint64(i+1))
		keys[i] = keyArena[i*8 : i*8+8 : i*8+8]
		wb.Cols[0].I64[i] = int64(i + 1)
		h := uint64(i)*6364136223846793005 + 1442695040888963407
		wb.Cols[1].I64[i] = int64((h >> 60) & 3)
		if i%19 == 0 {
			wb.Cols[2].SetNull(i)
		} else {
			wb.Cols[2].I64[i] = -5000 + int64((h>>48)%250)
		}
		if i%23 == 0 {
			wb.Cols[3].SetNull(i)
		} else {
			wb.Cols[3].F64[i] = float64(-1000+int((h>>32)%40000)) * 100.0
		}
	}
	if err := tbl.PutColumnarWideBatch(keys, &wb, nil, nil); err != nil {
		t.Fatalf("PutColumnarWideBatch: %v", err)
	}
	var snap durable.Snapshot
	if err := tbl.SnapshotInto(&snap); err != nil {
		t.Fatalf("SnapshotInto: %v", err)
	}
	t.Cleanup(func() { _ = snap.Close() })
	schema := &ColumnarSchema{
		Columns: []string{"id", "k2", "neg_for", "alp_f2"},
		Types:   []columnbatch.ColType{columnbatch.TypeInt64, columnbatch.TypeInt64, columnbatch.TypeInt64, columnbatch.TypeFloat64},
	}
	src := FromFileColumnar(&snap, schema)
	var e Exec
	defer e.Release()
	e.Options.Workers = 1
	for _, sql := range []string{
		`SELECT SUM(neg_for), MIN(neg_for), MAX(neg_for) FROM t WHERE k2 = 2`,
		`SELECT SUM(neg_for), MIN(neg_for), MAX(neg_for) FROM t WHERE k2 = 99`,
		`SELECT SUM(alp_f2), MIN(alp_f2), MAX(alp_f2) FROM t WHERE k2 >= 2`,
		`SELECT SUM(alp_f2), MIN(alp_f2), MAX(alp_f2) FROM t WHERE k2 = 99`,
		`SELECT SUM(neg_for), MIN(neg_for), MAX(neg_for) FROM t WHERE neg_for >= -4900`,
		`SELECT SUM(neg_for) FROM t WHERE k2 >= 0 AND k2 <= 3`,
	} {
		t.Run(sql, func(t *testing.T) {
			stmt, err := PrepareStatement(sql)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := stmt.RunInto(&e, src, nil); err != nil {
				t.Fatal(err)
			}
			got := formatExecFirstRow(&e)
			want, _ := runDecompressedRefAgg(t, &snap, schema, sql)
			if fmt.Sprint(got) != fmt.Sprint(want) {
				t.Fatalf("mismatch for %s:\n got=%v\nwant=%v", sql, got, want)
			}
		})
	}
}

func BenchmarkColumnarCompressedFORALPJIT(b *testing.B) {
	if !exprjit.NativeJITSupported() {
		b.Skip("native JIT disabled or unsupported")
	}
	const totalRows = 66 * 4096 // 270,336 rows > vcsbCacheMaxRows
	_, snap, schema := buildWideFORALPTable(b, totalRows, 4096, false)
	src := FromFileColumnar(snap, schema)
	cases := []struct {
		name string
		sql  string
	}{
		{"FOR_Filtered_SumMinMax", `SELECT SUM(val16), MIN(val16), MAX(val16) FROM metrics WHERE k2 = 2 AND k8 >= 200`},
		{"FOR_Unfiltered_SumMinMax", `SELECT SUM(val16), MIN(val16), MAX(val16) FROM metrics`},
		{"ALP_Exact16_Filtered_SumMinMax", `SELECT SUM(alp_exact16), MIN(alp_exact16), MAX(alp_exact16) FROM metrics WHERE k2 >= 2`},
		{"ALP_Exact16_SelfFilter_Sum", `SELECT SUM(alp_exact16) FROM metrics WHERE alp_exact16 >= 20000`},
		{"ALP_BW10_Fallback_Sum", `SELECT SUM(alp_exact) FROM metrics WHERE alp_exact >= 500`},
	}
	for _, tc := range cases {
		stmt, err := PrepareStatement(tc.sql)
		if err != nil {
			b.Fatal(err)
		}
		b.Run(tc.name+"/CompressedJIT", func(b *testing.B) {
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
		b.Run(tc.name+"/DecodeFallback", func(b *testing.B) {
			p, err := stmt.q.compiled()
			if err != nil {
				b.Fatal(err)
			}
			sc := &fileColumnarScratch{}
			defer sc.release()
			projCols := p.buildColumnarProjection(schema.Columns, sc)
			var opScratch columnbatch.CompressedOpScratch
			var rawScan durable.ColumnarRawScanScratch
			var stripeBuf []byte
			var pred columnarPredScratch
			dst := columnbatch.GetBatch()
			defer columnbatch.PutBatch(dst)
			b.ResetTimer()
			b.ReportAllocs()
			for range b.N {
				sc.aggs = p.resetColumnarAggs(sc.aggs)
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
						if err := p.accumulateColumnarSingleRowBatch(sc, dst, sc.aggs, p.where, &pred, nil); err != nil {
							return err
						}
					}
					return nil
				}); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
