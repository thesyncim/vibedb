package query

import (
	"encoding/binary"
	"fmt"
	"math"
	"path/filepath"
	"testing"

	"github.com/thesyncim/vibecodec/columnbatch"
	"github.com/thesyncim/vibedb/store/durable"
	exprjit "github.com/thesyncim/vibeexpr"
)

func buildMultiStripeFORALPTable(
	t testing.TB,
	totalRows, blockRows int,
	nullable bool,
) (*durable.Table, *durable.Snapshot, *ColumnarSchema) {
	t.Helper()
	specs := []columnbatch.ColSpec{
		{Name: "id", Type: columnbatch.TypeInt64},
		{Name: "k2", Type: columnbatch.TypeInt64},           // FOR bw=2
		{Name: "k8", Type: columnbatch.TypeInt64},           // FOR bw=8
		{Name: "val16", Type: columnbatch.TypeInt64},        // FOR bw=16, varying base per stripe
		{Name: "val32", Type: columnbatch.TypeInt64},        // FOR bw=32, varying base per stripe
		{Name: "alp_a", Type: columnbatch.TypeFloat64},      // ALP Exp=0, Exc=0, bw=16, varying base
		{Name: "alp_b", Type: columnbatch.TypeFloat64},      // ALP Exp=0, Exc=0, bw=16, negative base
		{Name: "alp_dec", Type: columnbatch.TypeFloat64},    // ALP Exp=2 (decode fallback parity)
		{Name: "extra_i64", Type: columnbatch.TypeInt64},    // FOR bw=8 (>4 col query coverage)
		{Name: "overflow_val", Type: columnbatch.TypeInt64}, // near MaxInt64 for sum overflow fallback
	}
	dir := t.TempDir()
	tbl, f := openExecTestTable(t, filepath.Join(dir, "multiagg.vjc"), specs)
	t.Cleanup(func() {
		_ = tbl.Close()
		_ = f.Close()
	})

	var wb columnbatch.WideBatch
	var keyArena []byte
	var keys [][]byte
	stripeIdx := 0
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
		baseShift := int64(stripeIdx * 1000)
		for r := range n {
			gi := start + r
			binary.BigEndian.PutUint64(keyArena[r*8:r*8+8], uint64(gi+1))
			keys[r] = keyArena[r*8 : r*8+8 : r*8+8]
			wb.Cols[0].I64[r] = int64(gi + 1)
			h := uint64(gi)*6364136223846793005 + 1442695040888963407
			if nullable && r%17 == 0 {
				wb.Cols[1].SetNull(r)
			} else {
				wb.Cols[1].I64[r] = int64((h >> 60) & 3)
			}
			if nullable && r%19 == 0 {
				wb.Cols[2].SetNull(r)
			} else {
				wb.Cols[2].I64[r] = 100 + int64((h>>52)&0xFF)
			}
			if nullable && r%23 == 0 {
				wb.Cols[3].SetNull(r)
			} else {
				wb.Cols[3].I64[r] = 1000 + baseShift + int64((h>>40)&0xFFFF)
			}
			if nullable && r%29 == 0 {
				wb.Cols[4].SetNull(r)
			} else {
				// Alternate high/low 32-bit halves so vibecodec selects FOR (bw=32) instead of DoD.
				wb.Cols[4].I64[r] = 50_000 + baseShift + int64((h>>20)&0xFFFF) + int64(r&1)*0x80000000
			}
			if nullable && r%31 == 0 {
				wb.Cols[5].SetNull(r)
			} else {
				wb.Cols[5].F64[r] = float64(100 + stripeIdx*500 + int((h>>32)%40000))
			}
			if nullable && r%37 == 0 {
				wb.Cols[6].SetNull(r)
			} else {
				wb.Cols[6].F64[r] = float64(-5000 - stripeIdx*300 + int((h>>30)%35000))
			}
			if nullable && r%41 == 0 {
				wb.Cols[7].SetNull(r)
			} else {
				wb.Cols[7].F64[r] = float64(1000+int((h>>36)%1000)) / 100.0
			}
			if nullable && r%43 == 0 {
				wb.Cols[8].SetNull(r)
			} else {
				wb.Cols[8].I64[r] = 200 + int64(stripeIdx*10) + int64((h>>48)&0xFF)
			}
			wb.Cols[9].I64[r] = (math.MaxInt64 / 2) + int64((h>>56)&0xFF)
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
		stripeIdx++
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

func runDecompressedRefAggWithBudget(t testing.TB, snap *durable.Snapshot, schema *ColumnarSchema, sql string) ([]string, error) {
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
		return nil, err
	}
	var e Exec
	defer e.Release()
	e.Result.resultRowsLimit = 16
	e.Result.resultBytesLimit = 1 << 20
	e.Workspace.aggregateBudget.begin(1 << 20)
	if err := p.emitColumnarAggs(&e, sc.aggs); err != nil {
		return nil, err
	}
	return formatExecFirstRow(&e), nil
}

func TestCompressedStripeMultiAggJITParity(t *testing.T) {
	if !exprjit.NativeJITSupported() {
		t.Skip("native JIT disabled or unsupported")
	}
	t.Logf("compressedMultiAggNativeOK=%v", compressedMultiAggNativeOK())
	// 66 * 4096 = 270,336 > vcsbCacheMaxRows so vcsbColCache never shadows compressed stripe JIT.
	const totalRows = 66 * 4096
	for _, nullable := range []bool{false, true} {
		name := "nonnull"
		if nullable {
			name = "nullable"
		}
		t.Run(name, func(t *testing.T) {
			_, snap, schema := buildMultiStripeFORALPTable(t, totalRows, 4096, nullable)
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
			queries := []struct {
				name      string
				sql       string
				expectJIT bool
			}{
				{
					name:      "FOR_ALP_Unfiltered",
					sql:       `SELECT COUNT(*), SUM(val16), AVG(val16), MIN(val16), MAX(val16), SUM(alp_a), MIN(alp_a), MAX(alp_a) FROM metrics`,
					expectJIT: true,
				},
				{
					name:      "FOR_ALP_Filtered",
					sql:       `SELECT COUNT(*), COUNT(val16), SUM(val16), SUM(val32), SUM(alp_a), AVG(alp_b), MIN(alp_b), MAX(alp_b) FROM metrics WHERE k2 = 2 AND k8 >= 200`,
					expectJIT: true,
				},
				{
					name:      "MoreThan4Cols",
					sql:       `SELECT COUNT(*), SUM(val16), SUM(val32), SUM(alp_a), SUM(alp_b), SUM(extra_i64), MIN(extra_i64), MAX(extra_i64) FROM metrics WHERE k2 IN (1, 3) AND k8 >= 150`,
					expectJIT: true,
				},
				{
					name:      "Max16Aggs",
					sql:       `SELECT COUNT(*), COUNT(val16), SUM(val16), AVG(val16), MIN(val16), MAX(val16), SUM(val32), MIN(val32), MAX(val32), SUM(alp_a), AVG(alp_a), MIN(alp_a), MAX(alp_a), SUM(alp_b), MIN(alp_b), MAX(alp_b) FROM metrics WHERE k2 >= 1`,
					expectJIT: true,
				},
				{
					name:      "FilterORAndNull",
					sql:       `SELECT COUNT(*), COUNT(k8), SUM(val16), SUM(alp_a) FROM metrics WHERE k8 IS NOT NULL AND (k2 = 1 OR k2 = 3)`,
					expectJIT: true,
				},
				{
					name:      "EmptyMatch",
					sql:       `SELECT COUNT(*), COUNT(val16), SUM(val16), MIN(val16), MAX(alp_a) FROM metrics WHERE k2 = 99`,
					expectJIT: true,
				},
				{
					name:      "ALPDecFallback",
					sql:       `SELECT COUNT(*), SUM(val16), SUM(alp_dec), MIN(alp_dec), MAX(alp_dec) FROM metrics WHERE k2 = 1`,
					expectJIT: false,
				},
				{
					name:      "Int64OverflowFallback",
					sql:       `SELECT COUNT(*), SUM(val16), SUM(overflow_val) FROM metrics WHERE k2 = 2`,
					expectJIT: false,
				},
			}
			for _, workers := range []int{1, 2} {
				t.Run(fmt.Sprintf("w%d", workers), func(t *testing.T) {
					var e Exec
					defer e.Release()
					e.Options.Workers = workers
					for _, q := range queries {
						t.Run(q.name, func(t *testing.T) {
							stmt, err := PrepareStatement(q.sql)
							if err != nil {
								t.Fatalf("PrepareStatement(%s): %v", q.sql, err)
							}
							if _, err := stmt.RunInto(&e, src, nil); err != nil {
								if q.name == "Int64OverflowFallback" {
									// Expected overflow decline/error when general fallback hits sum overflow.
									return
								}
								t.Fatalf("RunInto(%s): %v", q.sql, err)
							}
							got := formatExecFirstRow(&e)
							want, rerr := runDecompressedRefAggWithBudget(t, snap, schema, q.sql)
							if rerr != nil {
								if q.name == "Int64OverflowFallback" {
									return
								}
								t.Fatalf("ref(%s): %v", q.sql, rerr)
							}
							if fmt.Sprint(got) != fmt.Sprint(want) {
								t.Fatalf("mismatch for %s:\n got=%v\nwant=%v", q.sql, got, want)
							}
							st := e.ColumnarCompressedStats()
							if st.RowsTotal != totalRows {
								t.Fatalf("RowsTotal=%d want=%d", st.RowsTotal, totalRows)
							}
							if q.expectJIT && q.name != "EmptyMatch" && st.JITHits == 0 {
								t.Fatalf("expected JITHits > 0 for %s, got hits=%d declines=%d", q.name, st.JITHits, st.JITDeclines)
							}
						})
					}
				})
			}
		})
	}
}

func buildJoinI64Tables(
	t testing.TB,
	factRows, dimRows, blockRows int,
	dupDimKeys, nullDimVal, nullFactAmt, nullKeys, overflowDimVal bool,
) (factSnap, dimSnap *durable.Snapshot) {
	t.Helper()
	factSpecs := []columnbatch.ColSpec{
		{Name: "id", Type: columnbatch.TypeInt64},
		{Name: "fk", Type: columnbatch.TypeInt64},
		{Name: "amount", Type: columnbatch.TypeInt64},
	}
	dimSpecs := []columnbatch.ColSpec{
		{Name: "id", Type: columnbatch.TypeInt64},
		{Name: "dk", Type: columnbatch.TypeInt64},
		{Name: "dval", Type: columnbatch.TypeInt64},
	}
	dir := t.TempDir()
	factTbl, ff := openExecTestTable(t, filepath.Join(dir, "fact.vjc"), factSpecs)
	dimTbl, df := openExecTestTable(t, filepath.Join(dir, "dim.vjc"), dimSpecs)
	t.Cleanup(func() {
		_ = factTbl.Close()
		_ = ff.Close()
		_ = dimTbl.Close()
		_ = df.Close()
	})

	fillAndWrite := func(tbl *durable.Table, specs []columnbatch.ColSpec, total int, isDim bool) {
		var wb columnbatch.WideBatch
		var keyArena []byte
		var keys [][]byte
		stripeIdx := 0
		for start := 0; start < total; start += blockRows {
			n := min(blockRows, total-start)
			wb.ResetSchema(specs...)
			wb.Rows = n
			nw := columnbatch.NullWords(n)
			for c := range wb.Cols {
				wb.Cols[c].Rows = n
				wb.Cols[c].I64 = make([]int64, n)
				if c > 0 {
					wb.Cols[c].Nulls = make([]uint64, nw)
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
				h := uint64(gi)*6364136223846793005 + 1442695040888963407
				if isDim {
					if nullKeys && gi%37 == 0 {
						wb.Cols[1].SetNull(r)
					} else {
						k := int64(10_000 + gi*2)
						if dupDimKeys && gi%29 == 0 && gi > 0 {
							k = int64(10_000 + (gi-1)*2)
						}
						wb.Cols[1].I64[r] = k
					}
					if nullDimVal && gi%13 == 0 {
						wb.Cols[2].SetNull(r)
					} else if overflowDimVal {
						wb.Cols[2].I64[r] = (math.MaxInt64 / 2) + int64(gi&0xFF)
					} else {
						wb.Cols[2].I64[r] = -500 + int64((h>>40)%5000)
					}
				} else {
					if nullKeys && gi%31 == 0 {
						wb.Cols[1].SetNull(r)
					} else {
						// Spread keys across a 16-bit span (bw=16) so vibecodec picks pure FOR bw=16.
						// Shift base slightly per stripe to exercise runtime CompressedBase!
						baseKey := int64(10_000)
						span := uint64(0xFFFF)
						if dimRows*2 > 0xFFFF {
							span = 0xFFFFFFFF
						}
						slot := int64((h >> 16) & span)
						if r == 0 {
							slot = 0
						} else if r == 1 {
							slot = int64(span)
						}
						wb.Cols[1].I64[r] = baseKey + slot
					}
					if nullFactAmt && gi%17 == 0 {
						wb.Cols[2].SetNull(r)
					} else {
						amtOff := int64((h >> 44) & 0xFFFF)
						if r == 0 {
							amtOff = 0
						} else if r == 1 {
							amtOff = 0xFFFF
						}
						wb.Cols[2].I64[r] = 100 + int64(stripeIdx*250) + amtOff
					}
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
			stripeIdx++
		}
	}

	fillAndWrite(factTbl, factSpecs, factRows, false)
	if dimRows > 0 {
		fillAndWrite(dimTbl, dimSpecs, dimRows, true)
	}
	var fs, ds durable.Snapshot
	if err := factTbl.SnapshotInto(&fs); err != nil {
		t.Fatalf("fact SnapshotInto: %v", err)
	}
	if err := dimTbl.SnapshotInto(&ds); err != nil {
		t.Fatalf("dim SnapshotInto: %v", err)
	}
	t.Cleanup(func() {
		_ = fs.Close()
		_ = ds.Close()
	})
	return &fs, &ds
}

func refJoinI64Agg(t testing.TB, factSnap, dimSnap *durable.Snapshot, spec CompressedJoinSpec) []string {
	t.Helper()
	type dimRow struct {
		val    int64
		isNull bool
	}
	dimMap := make(map[int64][]dimRow)
	var rs durable.ColumnarRawScanScratch
	var vs columnbatch.VerifiedStripe
	var op columnbatch.CompressedOpScratch
	var buf []byte
	cols := []int{0, 1, 2}
	dst := columnbatch.GetBatch()
	defer columnbatch.PutBatch(dst)
	if dimSnap != nil && dimSnap.Len() > 0 {
		if err := dimSnap.ScanColumnarRawStripesInto(&rs, func(v *durable.ColumnarRawBlockView) error {
			s, err := v.MaterializeStripeInto(buf)
			if err != nil {
				return err
			}
			if v.HasStripeOverflow() {
				buf = s
			}
			if err := columnbatch.OpenVerifiedStripe(s, &vs); err != nil {
				return err
			}
			for start := 0; start < v.Rows(); start += columnbatch.MaxBatchRows {
				n := min(columnbatch.MaxBatchRows, v.Rows()-start)
				if err := vs.DecodeWideChunkWithScratchInto(dst, start, n, cols, &op); err != nil {
					return err
				}
				for r := range n {
					if dst.Cols[1].IsNull(r) {
						continue
					}
					k := dst.Cols[1].I64[r]
					dimMap[k] = append(dimMap[k], dimRow{val: dst.Cols[2].I64[r], isNull: dst.Cols[2].IsNull(r)})
				}
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	aggs := make([]columnarAggState, len(spec.Outputs))
	for i, o := range spec.Outputs {
		aggs[i].reset(joinAggKindToQuery(o.Kind))
	}
	if err := factSnap.ScanColumnarRawStripesInto(&rs, func(v *durable.ColumnarRawBlockView) error {
		s, err := v.MaterializeStripeInto(buf)
		if err != nil {
			return err
		}
		if v.HasStripeOverflow() {
			buf = s
		}
		if err := columnbatch.OpenVerifiedStripe(s, &vs); err != nil {
			return err
		}
		for start := 0; start < v.Rows(); start += columnbatch.MaxBatchRows {
			n := min(columnbatch.MaxBatchRows, v.Rows()-start)
			if err := vs.DecodeWideChunkWithScratchInto(dst, start, n, cols, &op); err != nil {
				return err
			}
			for r := range n {
				if dst.Cols[1].IsNull(r) {
					continue
				}
				matches := dimMap[dst.Cols[1].I64[r]]
				for _, dm := range matches {
					for i, o := range spec.Outputs {
						if o.Kind == JoinOutputCountStar {
							aggs[i].count++
							continue
						}
						var val int64
						var isNull bool
						if o.Side == 1 {
							val, isNull = dm.val, dm.isNull
						} else {
							val, isNull = dst.Cols[o.Col].I64[r], dst.Cols[o.Col].IsNull(r)
						}
						if isNull {
							continue
						}
						st := &aggs[i]
						st.count++
						st.colType = columnbatch.TypeInt64
						if o.Kind == JoinOutputSum || o.Kind == JoinOutputAvg {
							st.sumI64 += val
						} else if o.Kind == JoinOutputMin || o.Kind == JoinOutputMax {
							mergeExtremeI64(&st.hasExtreme, &st.minI64, &st.maxI64, val, val)
						}
					}
				}
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	var e Exec
	defer e.Release()
	e.Result.resultRowsLimit = 16
	e.Result.resultBytesLimit = 1 << 20
	e.Workspace.aggregateBudget.begin(1 << 20)
	out := make([]string, len(aggs))
	for i := range aggs {
		cell, err := aggs[i].finalizeCell(&e.Workspace, &e.Result)
		if err != nil {
			t.Fatal(err)
		}
		if cell.IsNull() {
			out[i] = "NULL"
		} else if v, ok := cell.Int64(); ok {
			out[i] = fmt.Sprintf("i:%d", v)
		} else if f, ok := cell.Float64(); ok {
			out[i] = fmt.Sprintf("f:%.12g", f)
		} else {
			out[i] = cell.String()
		}
	}
	return out
}

func TestCompressedJoinHashProbeI64JITParity(t *testing.T) {
	if !exprjit.NativeJITSupported() {
		t.Skip("native JIT disabled or unsupported")
	}
	cases := []struct {
		name           string
		factRows       int
		dimRows        int
		dupDimKeys     bool
		nullDimVal     bool
		nullFactAmt    bool
		nullKeys       bool
		overflowDimVal bool
		expectHandled  bool
		outputs        []CompressedJoinOutput
	}{
		{
			name:          "Dim_CountSumMinMax",
			factRows:      8 * 4096,
			dimRows:       2048,
			nullKeys:      true,
			expectHandled: true,
			outputs: []CompressedJoinOutput{
				{Header: "cnt", Kind: JoinOutputCountStar},
				{Header: "sum", Kind: JoinOutputSum, Side: 1, Col: 2},
				{Header: "min", Kind: JoinOutputMin, Side: 1, Col: 2},
				{Header: "max", Kind: JoinOutputMax, Side: 1, Col: 2},
			},
		},
		{
			name:          "Dim_CountColAvg",
			factRows:      8 * 4096,
			dimRows:       2048,
			nullKeys:      true,
			expectHandled: true,
			outputs: []CompressedJoinOutput{
				{Header: "cnt", Kind: JoinOutputCountCol, Side: 1, Col: 2},
				{Header: "avg", Kind: JoinOutputAvg, Side: 1, Col: 2},
			},
		},
		{
			name:          "Fact_CountSumMinMaxAvg",
			factRows:      8 * 4096,
			dimRows:       2048,
			nullKeys:      true,
			expectHandled: true,
			outputs: []CompressedJoinOutput{
				{Header: "cnt", Kind: JoinOutputCountStar},
				{Header: "sum", Kind: JoinOutputSum, Side: 0, Col: 2},
				{Header: "min", Kind: JoinOutputMin, Side: 0, Col: 2},
				{Header: "max", Kind: JoinOutputMax, Side: 0, Col: 2},
				{Header: "avg", Kind: JoinOutputAvg, Side: 0, Col: 2},
			},
		},
		{
			name:          "Fact_KeyColSum",
			factRows:      4 * 4096,
			dimRows:       1024,
			expectHandled: true,
			outputs: []CompressedJoinOutput{
				{Header: "sumk", Kind: JoinOutputSum, Side: 0, Col: 1},
			},
		},
		{
			name:          "DupDimKey_Fallback",
			factRows:      4 * 4096,
			dimRows:       1024,
			dupDimKeys:    true,
			expectHandled: true,
			outputs: []CompressedJoinOutput{
				{Header: "cnt", Kind: JoinOutputCountStar},
				{Header: "sum", Kind: JoinOutputSum, Side: 1, Col: 2},
			},
		},
		{
			name:          "NullDimVal_Fallback",
			factRows:      4 * 4096,
			dimRows:       1024,
			nullDimVal:    true,
			expectHandled: true,
			outputs: []CompressedJoinOutput{
				{Header: "cnt", Kind: JoinOutputCountStar},
				{Header: "sum", Kind: JoinOutputSum, Side: 1, Col: 2},
				{Header: "min", Kind: JoinOutputMin, Side: 1, Col: 2},
			},
		},
		{
			name:          "NullFactAmt_WithCountStar_Fallback",
			factRows:      4 * 4096,
			dimRows:       1024,
			nullFactAmt:   true,
			expectHandled: true,
			outputs: []CompressedJoinOutput{
				{Header: "cnt", Kind: JoinOutputCountStar},
				{Header: "sum", Kind: JoinOutputSum, Side: 0, Col: 2},
			},
		},
		{
			name:          "NullFactAmt_NoCountStar_JIT",
			factRows:      4 * 4096,
			dimRows:       1024,
			nullFactAmt:   true,
			expectHandled: true,
			outputs: []CompressedJoinOutput{
				{Header: "cnt", Kind: JoinOutputCountCol, Side: 0, Col: 2},
				{Header: "sum", Kind: JoinOutputSum, Side: 0, Col: 2},
				{Header: "max", Kind: JoinOutputMax, Side: 0, Col: 2},
			},
		},
		{
			name:          "EmptyDim",
			factRows:      4096,
			dimRows:       0,
			expectHandled: true,
			outputs: []CompressedJoinOutput{
				{Header: "cnt", Kind: JoinOutputCountStar},
				{Header: "sum", Kind: JoinOutputSum, Side: 1, Col: 2},
			},
		},
		{
			name:           "OverflowDimVal_Fallback",
			factRows:       4096,
			dimRows:        1024,
			overflowDimVal: true,
			expectHandled:  false,
			outputs: []CompressedJoinOutput{
				{Header: "sum", Kind: JoinOutputSum, Side: 1, Col: 2},
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			factSnap, dimSnap := buildJoinI64Tables(t, tc.factRows, tc.dimRows, 4096, tc.dupDimKeys, tc.nullDimVal, tc.nullFactAmt, tc.nullKeys, tc.overflowDimVal)
			spec := CompressedJoinSpec{
				JoinMode:  columnbatch.JoinInner,
				FactSnaps: []*durable.Snapshot{factSnap},
				FactCol:   1,
				DimSnaps:  []*durable.Snapshot{dimSnap},
				DimCol:    1,
				Outputs:   tc.outputs,
				Workers:   2,
			}
			var e Exec
			defer e.Release()
			e.Workspace.aggregateBudget.begin(1 << 20)
			_, handled, err := CompressedDictEquiJoinInto(&e, spec)
			if err != nil {
				t.Fatalf("CompressedDictEquiJoinInto: %v", err)
			}
			if handled != tc.expectHandled {
				t.Fatalf("handled=%v want=%v", handled, tc.expectHandled)
			}
			if !handled {
				return
			}
			got := formatExecFirstRow(&e)
			want := refJoinI64Agg(t, factSnap, dimSnap, spec)
			if fmt.Sprint(got) != fmt.Sprint(want) {
				t.Fatalf("mismatch for %s:\n got=%v\nwant=%v", tc.name, got, want)
			}
		})
	}
	t.Run("VerifyTryProbeFORAggFires", func(t *testing.T) {
		factSnap, dimSnap := buildJoinI64Tables(t, 4*4096, 1024, 4096, false, false, false, false, false)
		for _, tc := range []struct {
			name    string
			outputs []CompressedJoinOutput
		}{
			{"dim_payload", []CompressedJoinOutput{
				{Header: "cnt", Kind: JoinOutputCountStar},
				{Header: "sum", Kind: JoinOutputSum, Side: 1, Col: 2},
				{Header: "min", Kind: JoinOutputMin, Side: 1, Col: 2},
				{Header: "max", Kind: JoinOutputMax, Side: 1, Col: 2},
			}},
			{"fact_payload", []CompressedJoinOutput{
				{Header: "cnt", Kind: JoinOutputCountStar},
				{Header: "sum", Kind: JoinOutputSum, Side: 0, Col: 2},
				{Header: "min", Kind: JoinOutputMin, Side: 0, Col: 2},
				{Header: "max", Kind: JoinOutputMax, Side: 0, Col: 2},
			}},
		} {
			t.Run(tc.name, func(t *testing.T) {
				spec := CompressedJoinSpec{
					JoinMode:  columnbatch.JoinInner,
					FactSnaps: []*durable.Snapshot{factSnap},
					FactCol:   1,
					DimSnaps:  []*durable.Snapshot{dimSnap},
					DimCol:    1,
					Outputs:   tc.outputs,
					Workers:   1,
				}
				var e Exec
				defer e.Release()
				e.Workspace.aggregateBudget.begin(1 << 20)
				sc := e.file.ensureColumnar()
				join := &sc.cSc.join.active
				*join = compressedJoin{spec: &spec, coord: &sc.cSc.join, cancel: e.Workspace.cancel}
				join.planColumns()
				defer join.coord.releaseDimensions()
				if err := join.buildDimensions(&sc.cSc); err != nil {
					t.Fatal(err)
				}
				ap, ok := join.matchI64HashAggPlan()
				if !ok {
					t.Fatal("expected matchI64HashAggPlan=true")
				}
				if !join.buildInt64DimIndexOpt(&sc.cSc, false) {
					t.Fatal("buildInt64DimIndexOpt failed")
				}
				if !join.initI64HashAggPlan(&ap) {
					t.Fatal("expected initI64HashAggPlan=true")
				}
				join.prepareWorkers(sc)
				hits := 0
				_, err := scanWideBlocksParallel(spec.FactSnaps, 1, nil, join.workers,
					func(worker, rows int, vs *columnbatch.VerifiedStripe, _ []uint32, _ bool, _ []CompressedPredicate) error {
						ok, jerr := join.tryProbeFORAgg(join.workers[worker], vs, rows, &ap)
						if jerr != nil {
							return jerr
						}
						if ok {
							hits++
						}
						return nil
					})
				if err != nil {
					t.Fatal(err)
				}
				if hits != 4 {
					t.Fatalf("expected 4 tryProbeFORAgg hits, got %d", hits)
				}
			})
		}
	})
}

func BenchmarkCompressedStripeMultiAggJIT(b *testing.B) {
	if !exprjit.NativeJITSupported() {
		b.Skip("native JIT disabled or unsupported")
	}
	const totalRows = 66 * 4096
	_, snap, schema := buildMultiStripeFORALPTable(b, totalRows, 4096, false)
	src := FromFileColumnar(snap, schema)
	cases := []struct {
		name string
		sql  string
	}{
		{"FOR_ALP_8Aggs_Filtered", `SELECT COUNT(*), COUNT(val16), SUM(val16), SUM(val32), SUM(alp_a), AVG(alp_b), MIN(alp_b), MAX(alp_b) FROM metrics WHERE k2 = 2 AND k8 >= 200`},
		{"FOR_ALP_8Aggs_Unfiltered", `SELECT COUNT(*), SUM(val16), AVG(val16), MIN(val16), MAX(val16), SUM(alp_a), MIN(alp_a), MAX(alp_a) FROM metrics`},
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
			if st := e.ColumnarCompressedStats(); st.JITHits == 0 {
				b.Fatalf("expected JITHits > 0 for %s, got hits=%d declines=%d", tc.name, st.JITHits, st.JITDeclines)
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

func BenchmarkCompressedJoinHashProbeI64JIT(b *testing.B) {
	if !exprjit.NativeJITSupported() {
		b.Skip("native JIT disabled or unsupported")
	}
	const factRows = 64 * 4096
	const dimRows = 4096
	factSnap, dimSnap := buildJoinI64Tables(b, factRows, dimRows, 4096, false, false, false, false, false)
	cases := []struct {
		name    string
		outputs []CompressedJoinOutput
	}{
		{
			name: "Dim_CountSumMinMax",
			outputs: []CompressedJoinOutput{
				{Header: "cnt", Kind: JoinOutputCountStar},
				{Header: "sum", Kind: JoinOutputSum, Side: 1, Col: 2},
				{Header: "min", Kind: JoinOutputMin, Side: 1, Col: 2},
				{Header: "max", Kind: JoinOutputMax, Side: 1, Col: 2},
			},
		},
		{
			name: "Fact_CountSumMinMax",
			outputs: []CompressedJoinOutput{
				{Header: "cnt", Kind: JoinOutputCountStar},
				{Header: "sum", Kind: JoinOutputSum, Side: 0, Col: 2},
				{Header: "min", Kind: JoinOutputMin, Side: 0, Col: 2},
				{Header: "max", Kind: JoinOutputMax, Side: 0, Col: 2},
			},
		},
	}
	for _, tc := range cases {
		spec := CompressedJoinSpec{
			JoinMode:  columnbatch.JoinInner,
			FactSnaps: []*durable.Snapshot{factSnap},
			FactCol:   1,
			DimSnaps:  []*durable.Snapshot{dimSnap},
			DimCol:    1,
			Outputs:   tc.outputs,
			Workers:   1,
		}
		b.Run(tc.name+"/HashProbeI64JIT", func(b *testing.B) {
			var e Exec
			defer e.Release()
			if _, handled, err := CompressedDictEquiJoinInto(&e, spec); err != nil || !handled {
				b.Fatalf("handled=%v err=%v", handled, err)
			}
			b.ResetTimer()
			b.ReportAllocs()
			for range b.N {
				if _, handled, err := CompressedDictEquiJoinInto(&e, spec); err != nil || !handled {
					b.Fatalf("handled=%v err=%v", handled, err)
				}
			}
		})
		b.Run(tc.name+"/GoProbeFallback", func(b *testing.B) {
			var e Exec
			defer e.Release()
			sc := e.file.ensureColumnar()
			join := &sc.cSc.join.active
			b.ResetTimer()
			b.ReportAllocs()
			for range b.N {
				e.Result.fileData.reset()
				*join = compressedJoin{spec: &spec, coord: &sc.cSc.join, cancel: e.Workspace.cancel}
				join.planColumns()
				if err := join.buildDimensions(&sc.cSc); err != nil {
					b.Fatal(err)
				}
				if !join.buildInt64DimIndexOpt(&sc.cSc, false) {
					b.Fatal("buildInt64DimIndexOpt failed")
				}
				join.prepareWorkers(sc)
				if _, err := scanWideBlocksParallel(spec.FactSnaps, len(join.workers), spec.FactPreds, join.workers, join.probeInt64Stripe); err != nil {
					b.Fatal(err)
				}
				if err := join.merge(&e); err != nil {
					b.Fatal(err)
				}
				join.coord.releaseDimensions()
			}
		})
	}
}

func buildJoinI64RichTables(
	t testing.TB,
	factRows, dimRows, blockRows int,
	dupDimKeys, nullDimVal, nullFactVal, nullGrp, nullPred, nullKeys, overflowDimVal, overflowFactVal bool,
) (factSnap, dimSnap *durable.Snapshot) {
	t.Helper()
	// Fact: 0=id, 1=fk(FOR16/32), 2=amt(FOR16), 3=qty(FOR8), 4=price(ALP exp=0 exc=0), 5=grp_lo(FOR4), 6=grp_hi(FOR16), 7=region(FOR8)
	factSpecs := []columnbatch.ColSpec{
		{Name: "id", Type: columnbatch.TypeInt64},
		{Name: "fk", Type: columnbatch.TypeInt64},
		{Name: "amt", Type: columnbatch.TypeInt64},
		{Name: "qty", Type: columnbatch.TypeInt64},
		{Name: "price", Type: columnbatch.TypeFloat64},
		{Name: "grp_lo", Type: columnbatch.TypeInt64},
		{Name: "grp_hi", Type: columnbatch.TypeInt64},
		{Name: "region", Type: columnbatch.TypeInt64},
	}
	// Dim: 0=id, 1=dk(FOR16/32), 2=dval(FOR16), 3=dval2(FOR8)
	dimSpecs := []columnbatch.ColSpec{
		{Name: "id", Type: columnbatch.TypeInt64},
		{Name: "dk", Type: columnbatch.TypeInt64},
		{Name: "dval", Type: columnbatch.TypeInt64},
		{Name: "dval2", Type: columnbatch.TypeInt64},
	}
	dir := t.TempDir()
	factTbl, ff := openExecTestTable(t, filepath.Join(dir, "fact_rich.vjc"), factSpecs)
	dimTbl, df := openExecTestTable(t, filepath.Join(dir, "dim_rich.vjc"), dimSpecs)
	t.Cleanup(func() {
		_ = factTbl.Close()
		_ = ff.Close()
		_ = dimTbl.Close()
		_ = df.Close()
	})

	fill := func(tbl *durable.Table, specs []columnbatch.ColSpec, total int, isDim bool) {
		var wb columnbatch.WideBatch
		var keyArena []byte
		var keys [][]byte
		stripeIdx := 0
		for start := 0; start < total; start += blockRows {
			n := min(blockRows, total-start)
			wb.ResetSchema(specs...)
			wb.Rows = n
			nw := columnbatch.NullWords(n)
			for c := range wb.Cols {
				wb.Cols[c].Rows = n
				if specs[c].Type == columnbatch.TypeInt64 {
					wb.Cols[c].I64 = make([]int64, n)
				} else {
					wb.Cols[c].F64 = make([]float64, n)
				}
				if c > 0 {
					wb.Cols[c].Nulls = make([]uint64, nw)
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
				h := uint64(gi)*6364136223846793005 + 1442695040888963407
				if isDim {
					if nullKeys && gi%37 == 0 {
						wb.Cols[1].SetNull(r)
					} else {
						k := int64(10_000 + gi*2)
						if dupDimKeys && gi%29 == 0 && gi > 0 {
							k = int64(10_000 + (gi-1)*2)
						}
						wb.Cols[1].I64[r] = k
					}
					if nullDimVal && gi%13 == 0 {
						wb.Cols[2].SetNull(r)
					} else if overflowDimVal {
						wb.Cols[2].I64[r] = (math.MaxInt64 / 2) + int64(gi&0xFF)
					} else {
						wb.Cols[2].I64[r] = -500 + int64((h>>40)%5000)
					}
					if nullDimVal && gi%19 == 0 {
						wb.Cols[3].SetNull(r)
					} else {
						wb.Cols[3].I64[r] = 10 + int64((h>>48)&0xFF)
					}
					continue
				}
				if nullKeys && gi%31 == 0 {
					wb.Cols[1].SetNull(r)
				} else {
					span := uint64(0xFFFF)
					if dimRows*2 > 0xFFFF {
						span = 0xFFFFFFFF
					}
					slot := int64((h >> 16) & span)
					if r == 0 {
						slot = 0
					} else if r == 1 {
						slot = int64(span)
					}
					wb.Cols[1].I64[r] = 10_000 + slot
				}
				if nullFactVal && gi%17 == 0 {
					wb.Cols[2].SetNull(r)
				} else if overflowFactVal {
					wb.Cols[2].I64[r] = (math.MaxInt64 / 2) + int64(r&0xFF)
				} else {
					amtOff := int64((h >> 44) & 0xFFFF)
					if r == 0 {
						amtOff = 0
					} else if r == 1 {
						amtOff = 0xFFFF
					}
					wb.Cols[2].I64[r] = 100 + int64(stripeIdx*250) + amtOff
				}
				if nullFactVal && gi%23 == 0 {
					wb.Cols[3].SetNull(r)
				} else {
					qOff := int64((h >> 52) & 0xFF)
					if r == 0 {
						qOff = 0
					} else if r == 1 {
						qOff = 0xFF
					}
					wb.Cols[3].I64[r] = 50 + int64(stripeIdx*10) + qOff
				}
				if nullFactVal && gi%29 == 0 {
					wb.Cols[4].SetNull(r)
				} else {
					pOff := int((h >> 32) % 40000)
					if r == 0 {
						pOff = 0
					} else if r == 1 {
						pOff = 40000
					}
					wb.Cols[4].F64[r] = float64(1000 + stripeIdx*500 + pOff)
				}
				if nullGrp && gi%11 == 0 {
					wb.Cols[5].SetNull(r)
				} else {
					g := int64((h >> 56) & 0xF)
					if r == 0 {
						g = 0
					} else if r == 1 {
						g = 15
					}
					// Non-zero base varying per stripe exercises base+code merge.
					wb.Cols[5].I64[r] = 100 + g
				}
				if nullGrp && gi%13 == 0 {
					wb.Cols[6].SetNull(r)
				} else {
					// Use high LCG bits so vibecodec selects FOR (bw=16) rather than DoD.
					g := int64((h >> 44) & 0xFFFF)
					if r == 0 {
						g = 0
					} else if r == 1 {
						g = 0xFFFF
					}
					wb.Cols[6].I64[r] = 5000 + g
				}
				if nullPred && gi%7 == 0 {
					wb.Cols[7].SetNull(r)
				} else {
					reg := int64((h >> 24) & 0xFF)
					if r == 0 {
						reg = 0
					} else if r == 1 {
						reg = 255
					}
					wb.Cols[7].I64[r] = 10 + reg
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
			stripeIdx++
		}
	}

	fill(factTbl, factSpecs, factRows, false)
	if dimRows > 0 {
		fill(dimTbl, dimSpecs, dimRows, true)
	}
	var fs, ds durable.Snapshot
	if err := factTbl.SnapshotInto(&fs); err != nil {
		t.Fatalf("fact SnapshotInto: %v", err)
	}
	if err := dimTbl.SnapshotInto(&ds); err != nil {
		t.Fatalf("dim SnapshotInto: %v", err)
	}
	t.Cleanup(func() {
		_ = fs.Close()
		_ = ds.Close()
	})
	return &fs, &ds
}

func refJoinI64Rich(t testing.TB, factSnap, dimSnap *durable.Snapshot, spec CompressedJoinSpec) []string {
	t.Helper()
	type dimRow struct {
		vals  [4]int64
		nulls [4]bool
	}
	dimMap := make(map[int64][]dimRow)
	var rs durable.ColumnarRawScanScratch
	var vs columnbatch.VerifiedStripe
	var op columnbatch.CompressedOpScratch
	var buf []byte
	dimCols := []int{0, 1, 2, 3}
	factCols := []int{0, 1, 2, 3, 4, 5, 6, 7}
	dst := columnbatch.GetBatch()
	defer columnbatch.PutBatch(dst)
	if dimSnap != nil && dimSnap.Len() > 0 {
		if err := dimSnap.ScanColumnarRawStripesInto(&rs, func(v *durable.ColumnarRawBlockView) error {
			s, err := v.MaterializeStripeInto(buf)
			if err != nil {
				return err
			}
			if v.HasStripeOverflow() {
				buf = s
			}
			if err := columnbatch.OpenVerifiedStripe(s, &vs); err != nil {
				return err
			}
			for start := 0; start < v.Rows(); start += columnbatch.MaxBatchRows {
				n := min(columnbatch.MaxBatchRows, v.Rows()-start)
				if err := vs.DecodeWideChunkWithScratchInto(dst, start, n, dimCols, &op); err != nil {
					return err
				}
				for r := range n {
					if dst.Cols[1].IsNull(r) {
						continue
					}
					var dr dimRow
					for c := range 4 {
						dr.vals[c] = dst.Cols[c].I64[r]
						dr.nulls[c] = dst.Cols[c].IsNull(r)
					}
					dimMap[dst.Cols[1].I64[r]] = append(dimMap[dst.Cols[1].I64[r]], dr)
				}
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}

	type grpKey struct {
		isNull bool
		val    int64
	}
	groups := make(map[grpKey][]columnarAggState)
	getAggs := func(gk grpKey) []columnarAggState {
		st, ok := groups[gk]
		if !ok {
			st = make([]columnarAggState, len(spec.Outputs))
			for i, o := range spec.Outputs {
				st[i].reset(joinAggKindToQuery(o.Kind))
			}
			groups[gk] = st
		}
		return st
	}
	if !spec.Grouped {
		_ = getAggs(grpKey{})
	}
	matchPreds := func(r int) bool {
		for _, p := range spec.FactPreds {
			c := &dst.Cols[p.Col]
			if c.IsNull(r) {
				return false
			}
			v := c.I64[r]
			switch p.Kind {
			case PredInt64Range:
				if p.HasLo && ((p.StrictLo && v <= p.LoI64) || (!p.StrictLo && v < p.LoI64)) {
					return false
				}
				if p.HasHi && ((p.StrictHi && v >= p.HiI64) || (!p.StrictHi && v > p.HiI64)) {
					return false
				}
			case PredInt64In:
				found := false
				for _, x := range p.I64In {
					if v == x {
						found = true
						break
					}
				}
				if !found {
					return false
				}
			}
		}
		return true
	}

	if err := factSnap.ScanColumnarRawStripesInto(&rs, func(v *durable.ColumnarRawBlockView) error {
		s, err := v.MaterializeStripeInto(buf)
		if err != nil {
			return err
		}
		if v.HasStripeOverflow() {
			buf = s
		}
		if err := columnbatch.OpenVerifiedStripe(s, &vs); err != nil {
			return err
		}
		for start := 0; start < v.Rows(); start += columnbatch.MaxBatchRows {
			n := min(columnbatch.MaxBatchRows, v.Rows()-start)
			if err := vs.DecodeWideChunkWithScratchInto(dst, start, n, factCols, &op); err != nil {
				return err
			}
			for r := range n {
				if !matchPreds(r) || dst.Cols[spec.FactCol].IsNull(r) {
					continue
				}
				matches := dimMap[dst.Cols[spec.FactCol].I64[r]]
				for _, dm := range matches {
					var gk grpKey
					if spec.Grouped {
						gc := &dst.Cols[spec.GroupCol]
						if gc.IsNull(r) {
							gk = grpKey{isNull: true}
						} else {
							gk = grpKey{val: gc.I64[r]}
						}
					}
					aggs := getAggs(gk)
					for i, o := range spec.Outputs {
						if o.Kind == JoinOutputGroupKey {
							continue
						}
						if o.Kind == JoinOutputCountStar {
							aggs[i].count++
							continue
						}
						var isNull bool
						var isF64 bool
						var vi int64
						var vf float64
						if o.Side == 1 {
							vi, isNull = dm.vals[o.Col], dm.nulls[o.Col]
						} else {
							c := &dst.Cols[o.Col]
							isNull = c.IsNull(r)
							if c.Type == columnbatch.TypeFloat64 {
								isF64 = true
								vf = c.F64[r]
							} else {
								vi = c.I64[r]
							}
						}
						if isNull {
							continue
						}
						st := &aggs[i]
						st.count++
						if isF64 {
							st.colType = columnbatch.TypeFloat64
							if o.Kind == JoinOutputSum || o.Kind == JoinOutputAvg {
								st.sumF64 += vf
							} else if o.Kind == JoinOutputMin || o.Kind == JoinOutputMax {
								mergeExtremeF64(&st.hasExtreme, &st.minF64, &st.maxF64, vf, vf)
							}
						} else {
							st.colType = columnbatch.TypeInt64
							if o.Kind == JoinOutputSum || o.Kind == JoinOutputAvg {
								st.sumI64 += vi
							} else if o.Kind == JoinOutputMin || o.Kind == JoinOutputMax {
								mergeExtremeI64(&st.hasExtreme, &st.minI64, &st.maxI64, vi, vi)
							}
						}
					}
				}
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	var e Exec
	defer e.Release()
	e.Result.resultRowsLimit = 1 << 16
	e.Result.resultBytesLimit = 1 << 24
	e.Workspace.aggregateBudget.begin(1 << 24)
	lines := make([]string, 0, len(groups))
	for gk, aggs := range groups {
		row := make([]string, len(spec.Outputs))
		for i, o := range spec.Outputs {
			if o.Kind == JoinOutputGroupKey {
				if gk.isNull {
					row[i] = "NULL"
				} else {
					row[i] = fmt.Sprintf("i:%d", gk.val)
				}
				continue
			}
			cell, err := aggs[i].finalizeCell(&e.Workspace, &e.Result)
			if err != nil {
				t.Fatal(err)
			}
			if cell.IsNull() {
				row[i] = "NULL"
			} else if v, ok := cell.Int64(); ok {
				row[i] = fmt.Sprintf("i:%d", v)
			} else if f, ok := cell.Float64(); ok {
				row[i] = fmt.Sprintf("f:%.12g", f)
			} else {
				row[i] = cell.String()
			}
		}
		lines = append(lines, fmt.Sprint(row))
	}
	if !spec.Grouped && len(lines) == 0 {
		row := make([]string, len(spec.Outputs))
		for i, o := range spec.Outputs {
			if o.Kind == JoinOutputCountStar || o.Kind == JoinOutputCountCol {
				row[i] = "i:0"
			} else {
				row[i] = "NULL"
			}
		}
		lines = append(lines, fmt.Sprint(row))
	}
	sortStrings(lines)
	return lines
}

func sortStrings(s []string) {
	for i := 1; i < len(s); i++ {
		v := s[i]
		j := i - 1
		for j >= 0 && s[j] > v {
			s[j+1] = s[j]
			j--
		}
		s[j+1] = v
	}
}

func formatJoinRowsSorted(e *Exec) []string {
	lines := make([]string, e.Result.RowCount)
	for r := range e.Result.RowCount {
		row := make([]string, len(e.Result.Columns))
		for c, col := range e.Result.Columns {
			cell := col.Cells[r]
			if cell.IsNull() {
				row[c] = "NULL"
			} else if v, ok := cell.Int64(); ok {
				row[c] = fmt.Sprintf("i:%d", v)
			} else if f, ok := cell.Float64(); ok {
				row[c] = fmt.Sprintf("f:%.12g", f)
			} else {
				row[c] = cell.String()
			}
		}
		lines[r] = fmt.Sprint(row)
	}
	sortStrings(lines)
	return lines
}

func TestCompressedJoinI64ExpandedJITParity(t *testing.T) {
	if !exprjit.NativeJITSupported() {
		t.Skip("native JIT disabled or unsupported")
	}
	multiAggOK := i64JoinMultiAggNativeOK()
	denseGrpOK := i64JoinGroupMultiAggNativeOK(true)
	hashGrpOK := i64JoinGroupMultiAggNativeOK(false)
	t.Logf("i64JoinMultiAggNativeOK=%v denseGroupNativeOK=%v hashGroupNativeOK=%v", multiAggOK, denseGrpOK, hashGrpOK)
	if !multiAggOK || !denseGrpOK || !hashGrpOK {
		t.Fatalf("expected all native join multi-agg paths enabled on vibeexpr v0.6.2: multiAgg=%v denseGroup=%v hashGroup=%v",
			multiAggOK, denseGrpOK, hashGrpOK)
	}

	// Cross-verify AMD64 machine code emitters directly even on ARM64 hosts.
	t.Run("CrossVerifyAMD64Emitters", func(t *testing.T) {
		for _, tc := range []struct {
			name string
			prog exprjit.Program
			fn   func(*exprjit.VerifiedProgram) ([]byte, error)
		}{
			{
				name: "SinkMultiAgg_FOR_ALP_Dim2_Filtered",
				prog: exprjit.Program{
					NumCols: 4,
					Nodes: []exprjit.Node{
						exprjit.ColRefFOR(0, 16, 0),
						exprjit.ColRefFOR(1, 16, 0),
						exprjit.ColRefALP(2, 16, 0),
						exprjit.ColRefFOR(3, 8, 0),
						exprjit.InBitset64(3, 10, 0x15),
						exprjit.BloomProbe(0, 0),
						exprjit.HashProbeSlotExists(0, 0),
						exprjit.Binary(exprjit.OpAnd, 5, 6),
						exprjit.Binary(exprjit.OpAnd, 4, 7),
						exprjit.HashProbeSlotI64(0, 0),
						exprjit.HashProbeSlotI64(1, 0),
					},
					FilterNode: 8, ValueNode: -1, GroupCol: -1, Sink: exprjit.SinkMultiAgg, FloatMode: exprjit.FloatStrict,
					Aggs: []exprjit.AggSpec{
						{Op: exprjit.AggCount, ValueNode: -1},
						{Op: exprjit.AggSumI64, ValueNode: 1},
						{Op: exprjit.AggSumF64, ValueNode: 2},
						{Op: exprjit.AggSumI64, ValueNode: 9},
						{Op: exprjit.AggMaxI64, ValueNode: 10},
					},
				},
				fn: func(vp *exprjit.VerifiedProgram) ([]byte, error) { return vp.EmitAMD64MultiAgg() },
			},
			{
				name: "SinkGroupMultiAgg_FOR_ALP_Dim_Filtered",
				prog: exprjit.Program{
					NumCols: 4,
					Nodes: []exprjit.Node{
						exprjit.ColRefFOR(0, 16, 0),
						exprjit.ColRefALP(2, 16, 0),
						exprjit.ColRefFOR(3, 8, 0),
						exprjit.ConstI64(50),
						exprjit.Binary(exprjit.OpGe, 2, 3),
						exprjit.BloomProbe(0, 0),
						exprjit.HashProbeSlotExists(0, 0),
						exprjit.Binary(exprjit.OpAnd, 5, 6),
						exprjit.Binary(exprjit.OpAnd, 4, 7),
						exprjit.HashProbeSlotI64(0, 0),
					},
					FilterNode: 8, ValueNode: -1, GroupCol: 1, MaxGroups: 16, Sink: exprjit.SinkGroupMultiAgg, FloatMode: exprjit.FloatStrict,
					Aggs: []exprjit.AggSpec{
						{Op: exprjit.AggCount, ValueNode: -1},
						{Op: exprjit.AggSumF64, ValueNode: 1},
						{Op: exprjit.AggSumI64, ValueNode: 9},
					},
				},
				fn: func(vp *exprjit.VerifiedProgram) ([]byte, error) { return vp.EmitAMD64GroupMultiAgg() },
			},
			{
				name: "SinkHashGroupMultiAgg_FOR_ALP_Dim_Filtered",
				prog: exprjit.Program{
					NumCols: 4,
					Nodes: []exprjit.Node{
						exprjit.ColRefFOR(0, 16, 0),
						exprjit.ColRefALP(2, 16, 0),
						exprjit.ColRefFOR(3, 8, 0),
						exprjit.InBitset64(2, 10, 0xF),
						exprjit.BloomProbe(0, 0),
						exprjit.HashProbeSlotExists(0, 0),
						exprjit.Binary(exprjit.OpAnd, 4, 5),
						exprjit.Binary(exprjit.OpAnd, 3, 6),
						exprjit.HashProbeSlotI64(0, 0),
					},
					FilterNode: 7, ValueNode: -1, GroupCol: 1, Sink: exprjit.SinkHashGroupMultiAgg, FloatMode: exprjit.FloatStrict,
					Aggs: []exprjit.AggSpec{
						{Op: exprjit.AggCount, ValueNode: -1},
						{Op: exprjit.AggSumF64, ValueNode: 1},
						{Op: exprjit.AggSumI64, ValueNode: 8},
					},
				},
				fn: func(vp *exprjit.VerifiedProgram) ([]byte, error) { return vp.EmitAMD64HashMultiAgg() },
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				vp, err := exprjit.VerifyIR(&tc.prog)
				if err != nil {
					t.Fatalf("VerifyIR: %v", err)
				}
				code, err := tc.fn(vp)
				if err != nil {
					t.Fatalf("EmitAMD64: %v", err)
				}
				if len(code) == 0 {
					t.Fatal("empty AMD64 code")
				}
			})
		}
	})

	multiColOut := []CompressedJoinOutput{
		{Header: "cnt", Kind: JoinOutputCountStar},
		{Header: "cnt_amt", Kind: JoinOutputCountCol, Side: 0, Col: 2},
		{Header: "sum_amt", Kind: JoinOutputSum, Side: 0, Col: 2},
		{Header: "min_qty", Kind: JoinOutputMin, Side: 0, Col: 3},
		{Header: "max_qty", Kind: JoinOutputMax, Side: 0, Col: 3},
		{Header: "sum_price", Kind: JoinOutputSum, Side: 0, Col: 4},
		{Header: "avg_price", Kind: JoinOutputAvg, Side: 0, Col: 4},
		{Header: "sum_d1", Kind: JoinOutputSum, Side: 1, Col: 2},
		{Header: "min_d2", Kind: JoinOutputMin, Side: 1, Col: 3},
		{Header: "max_d2", Kind: JoinOutputMax, Side: 1, Col: 3},
	}
	groupedOut := func(grpCol int) []CompressedJoinOutput {
		return []CompressedJoinOutput{
			{Header: "g", Kind: JoinOutputGroupKey, Side: 0, Col: grpCol},
			{Header: "cnt", Kind: JoinOutputCountStar},
			{Header: "cnt_amt", Kind: JoinOutputCountCol, Side: 0, Col: 2},
			{Header: "sum_amt", Kind: JoinOutputSum, Side: 0, Col: 2},
			{Header: "sum_price", Kind: JoinOutputSum, Side: 0, Col: 4},
			{Header: "sum_d1", Kind: JoinOutputSum, Side: 1, Col: 2},
			{Header: "max_d2", Kind: JoinOutputMax, Side: 1, Col: 3},
		}
	}

	cases := []struct {
		name            string
		factRows        int
		dimRows         int
		dupDimKeys      bool
		nullDimVal      bool
		nullFactVal     bool
		nullGrp         bool
		nullPred        bool
		nullKeys        bool
		overflowDimVal  bool
		overflowFactVal bool
		grouped         bool
		groupCol        int
		preds           []CompressedPredicate
		outputs         []CompressedJoinOutput
		expectHandled   bool
	}{
		{
			name:          "MultiCol_FactFORALP_Dim2_NonNull",
			factRows:      6 * 4096,
			dimRows:       2048,
			nullKeys:      true,
			outputs:       multiColOut,
			expectHandled: true,
		},
		{
			name:          "MultiCol_FactFORALP_Dim2_NullFact",
			factRows:      6 * 4096,
			dimRows:       2048,
			nullFactVal:   true,
			nullKeys:      true,
			outputs:       multiColOut,
			expectHandled: true,
		},
		{
			name:          "MultiCol_NullDimVal_Fallback",
			factRows:      4 * 4096,
			dimRows:       1024,
			nullDimVal:    true,
			outputs:       multiColOut,
			expectHandled: true,
		},
		{
			name:          "MultiCol_DupDimKey_Fallback",
			factRows:      4 * 4096,
			dimRows:       1024,
			dupDimKeys:    true,
			outputs:       multiColOut,
			expectHandled: true,
		},
		{
			name:          "MultiCol_EmptyDim",
			factRows:      4096,
			dimRows:       0,
			outputs:       multiColOut,
			expectHandled: true,
		},
		{
			name:            "MultiCol_OverflowFactVal_Fallback",
			factRows:        4096,
			dimRows:         1024,
			overflowFactVal: true,
			outputs:         multiColOut,
			expectHandled:   false,
		},
		{
			name:          "Filtered_Range_And_InBitset_MultiCol",
			factRows:      6 * 4096,
			dimRows:       2048,
			nullFactVal:   true,
			nullPred:      true,
			nullKeys:      true,
			preds:         []CompressedPredicate{{Kind: PredInt64Range, Col: 7, LoI64: 20, HiI64: 180, HasLo: true, HasHi: true}, {Kind: PredInt64In, Col: 5, I64In: []int64{101, 103, 105, 109, 115}}},
			outputs:       multiColOut,
			expectHandled: true,
		},
		{
			name:          "Filtered_WideInChain_And_StrictRange",
			factRows:      4 * 4096,
			dimRows:       1024,
			nullPred:      true,
			preds:         []CompressedPredicate{{Kind: PredInt64Range, Col: 7, LoI64: 50, HasLo: true, StrictLo: true}, {Kind: PredInt64In, Col: 6, I64In: []int64{5001, 5100, 5250, 5400}}},
			outputs:       multiColOut,
			expectHandled: true,
		},
		{
			name:          "Filtered_OnJoinKey_Eq",
			factRows:      4 * 4096,
			dimRows:       1024,
			preds:         []CompressedPredicate{{Kind: PredInt64Range, Col: 1, LoI64: 10000, HiI64: 12000, HasLo: true, HasHi: true}},
			outputs:       multiColOut,
			expectHandled: true,
		},
		{
			name:          "Filtered_EmptyIn",
			factRows:      4096,
			dimRows:       1024,
			preds:         []CompressedPredicate{{Kind: PredInt64In, Col: 7, I64In: nil}},
			outputs:       multiColOut,
			expectHandled: true,
		},
		{
			name:          "Filtered_CountStar_RangeIn",
			factRows:      6 * 4096,
			dimRows:       2048,
			nullPred:      true,
			nullKeys:      true,
			preds:         []CompressedPredicate{{Kind: PredInt64Range, Col: 7, LoI64: 15, HiI64: 200, HasLo: true, HasHi: true}, {Kind: PredInt64In, Col: 5, I64In: []int64{100, 102, 104, 108}}},
			outputs:       []CompressedJoinOutput{{Header: "cnt", Kind: JoinOutputCountStar}},
			expectHandled: true,
		},
		{
			name:          "GroupedDense_MultiCol_Filtered",
			factRows:      6 * 4096,
			dimRows:       2048,
			nullFactVal:   true,
			nullPred:      true,
			nullKeys:      true,
			grouped:       true,
			groupCol:      5,
			preds:         []CompressedPredicate{{Kind: PredInt64Range, Col: 7, LoI64: 20, HiI64: 200, HasLo: true, HasHi: true}},
			outputs:       groupedOut(5),
			expectHandled: true,
		},
		{
			name:          "GroupedDense_NullGroupKey",
			factRows:      4 * 4096,
			dimRows:       1024,
			nullGrp:       true,
			nullFactVal:   true,
			grouped:       true,
			groupCol:      5,
			outputs:       groupedOut(5),
			expectHandled: true,
		},
		{
			name:          "GroupedHash_MultiCol_Filtered",
			factRows:      6 * 4096,
			dimRows:       2048,
			nullFactVal:   true,
			nullKeys:      true,
			grouped:       true,
			groupCol:      6,
			preds:         []CompressedPredicate{{Kind: PredInt64In, Col: 5, I64In: []int64{100, 101, 102, 107, 112}}},
			outputs:       groupedOut(6),
			expectHandled: true,
		},
		{
			name:          "GroupedDense_CountStarOnly",
			factRows:      4 * 4096,
			dimRows:       1024,
			grouped:       true,
			groupCol:      5,
			outputs:       []CompressedJoinOutput{{Header: "g", Kind: JoinOutputGroupKey, Side: 0, Col: 5}, {Header: "cnt", Kind: JoinOutputCountStar}},
			expectHandled: true,
		},
		{
			name:          "Grouped_DupDimKey_Fallback",
			factRows:      4 * 4096,
			dimRows:       1024,
			dupDimKeys:    true,
			grouped:       true,
			groupCol:      5,
			outputs:       groupedOut(5),
			expectHandled: true,
		},
		{
			name:          "Grouped_NullDimVal_Fallback",
			factRows:      4 * 4096,
			dimRows:       1024,
			nullDimVal:    true,
			grouped:       true,
			groupCol:      5,
			outputs:       groupedOut(5),
			expectHandled: true,
		},
		{
			name:          "Grouped_OnJoinKey",
			factRows:      4 * 4096,
			dimRows:       1024,
			grouped:       true,
			groupCol:      1,
			preds:         []CompressedPredicate{{Kind: PredInt64Range, Col: 7, LoI64: 20, HiI64: 80, HasLo: true, HasHi: true}},
			outputs:       groupedOut(1),
			expectHandled: true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			factSnap, dimSnap := buildJoinI64RichTables(
				t, tc.factRows, tc.dimRows, 4096,
				tc.dupDimKeys, tc.nullDimVal, tc.nullFactVal, tc.nullGrp, tc.nullPred, tc.nullKeys, tc.overflowDimVal, tc.overflowFactVal,
			)
			spec := CompressedJoinSpec{
				JoinMode:  columnbatch.JoinInner,
				FactSnaps: []*durable.Snapshot{factSnap},
				FactCol:   1,
				FactPreds: tc.preds,
				DimSnaps:  []*durable.Snapshot{dimSnap},
				DimCol:    1,
				Grouped:   tc.grouped,
				GroupSide: 0,
				GroupCol:  tc.groupCol,
				Outputs:   tc.outputs,
				Workers:   2,
			}
			var e Exec
			defer e.Release()
			e.Workspace.aggregateBudget.begin(1 << 24)
			_, handled, err := CompressedDictEquiJoinInto(&e, spec)
			if err != nil {
				t.Fatalf("CompressedDictEquiJoinInto: %v", err)
			}
			if handled != tc.expectHandled {
				t.Fatalf("handled=%v want=%v", handled, tc.expectHandled)
			}
			if !handled {
				return
			}
			got := formatJoinRowsSorted(&e)
			want := refJoinI64Rich(t, factSnap, dimSnap, spec)
			if fmt.Sprint(got) != fmt.Sprint(want) {
				t.Fatalf("mismatch for %s (got %d rows, want %d rows):\n got[:3]=%v\nwant[:3]=%v",
					tc.name, len(got), len(want), got[:min(3, len(got))], want[:min(3, len(want))])
			}
		})
	}

	t.Run("VerifyNewJITPathsFire", func(t *testing.T) {
		factSnap, dimSnap := buildJoinI64RichTables(t, 4*4096, 1024, 4096, false, false, false, false, false, false, false, false)
		for _, tc := range []struct {
			name      string
			grouped   bool
			groupCol  int
			countOnly bool
			preds     []CompressedPredicate
			outputs   []CompressedJoinOutput
		}{
			{
				name:      "count_with_preds",
				countOnly: true,
				preds:     []CompressedPredicate{{Kind: PredInt64Range, Col: 7, LoI64: 20, HiI64: 180, HasLo: true, HasHi: true}, {Kind: PredInt64In, Col: 5, I64In: []int64{101, 103, 105}}},
				outputs:   []CompressedJoinOutput{{Header: "cnt", Kind: JoinOutputCountStar}},
			},
			{
				name:    "multi_col_filtered",
				preds:   []CompressedPredicate{{Kind: PredInt64Range, Col: 7, LoI64: 20, HiI64: 180, HasLo: true, HasHi: true}, {Kind: PredInt64In, Col: 5, I64In: []int64{101, 103, 105}}},
				outputs: multiColOut,
			},
			{
				name:     "grouped_dense_filtered",
				grouped:  true,
				groupCol: 5,
				preds:    []CompressedPredicate{{Kind: PredInt64Range, Col: 7, LoI64: 20, HiI64: 180, HasLo: true, HasHi: true}},
				outputs:  groupedOut(5),
			},
			{
				name:     "grouped_hash_filtered",
				grouped:  true,
				groupCol: 6,
				preds:    []CompressedPredicate{{Kind: PredInt64In, Col: 5, I64In: []int64{100, 102, 104}}},
				outputs:  groupedOut(6),
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				spec := CompressedJoinSpec{
					JoinMode:  columnbatch.JoinInner,
					FactSnaps: []*durable.Snapshot{factSnap},
					FactCol:   1,
					FactPreds: tc.preds,
					DimSnaps:  []*durable.Snapshot{dimSnap},
					DimCol:    1,
					Grouped:   tc.grouped,
					GroupSide: 0,
					GroupCol:  tc.groupCol,
					Outputs:   tc.outputs,
					Workers:   1,
				}
				var e Exec
				defer e.Release()
				e.Workspace.aggregateBudget.begin(1 << 24)
				sc := e.file.ensureColumnar()
				join := &sc.cSc.join.active
				*join = compressedJoin{spec: &spec, coord: &sc.cSc.join, cancel: e.Workspace.cancel}
				join.planColumns()
				defer join.coord.releaseDimensions()
				if err := join.buildDimensions(&sc.cSc); err != nil {
					t.Fatal(err)
				}
				if !join.buildInt64DimIndexOpt(&sc.cSc, false) {
					t.Fatal("buildInt64DimIndexOpt failed")
				}
				join.prepareWorkers(sc)
				hits := 0
				if tc.countOnly {
					_, err := scanJoinI64BlocksParallel(spec.FactSnaps, 1, spec.FactPreds, join.workers,
						func(worker, rows int, vs *columnbatch.VerifiedStripe) (bool, error) {
							_, ok := join.tryProbeFORCountWithPreds(join.workers[worker], vs, rows, spec.FactPreds)
							if ok {
								hits++
							}
							return ok, nil
						}, join.probeInt64Stripe)
					if err != nil {
						t.Fatal(err)
					}
				} else {
					ap, ok := join.matchI64HashAggPlan()
					if !ok {
						t.Fatal("expected matchI64HashAggPlan=true")
					}
					if !join.initI64HashAggPlan(&ap) {
						t.Fatal("expected initI64HashAggPlan=true")
					}
					defer ap.release()
					_, err := scanJoinI64BlocksParallel(spec.FactSnaps, 1, spec.FactPreds, join.workers,
						func(worker, rows int, vs *columnbatch.VerifiedStripe) (bool, error) {
							ok, jerr := join.tryProbeFORAgg(join.workers[worker], vs, rows, &ap)
							if ok {
								hits++
							}
							return ok, jerr
						}, join.probeInt64Stripe)
					if err != nil {
						t.Fatal(err)
					}
				}
				if hits != 4 {
					t.Fatalf("expected 4 JIT hits for %s, got %d", tc.name, hits)
				}
			})
		}
	})

	// Regression tests: exercise evalI64JoinGroupedNative directly across 6 stripes
	// on both AMD64 and ARM64 (vibeexpr v0.6.2 emits native kernels on both) so
	// pooled hash-group buffer clearing is verified across multi-stripe reuse.
	runGroupedNativeMultiStripe := func(t *testing.T, dense bool, groupCol int, preds []CompressedPredicate) {
		t.Helper()
		factSnap, dimSnap := buildJoinI64RichTables(t, 6*4096, 2048, 4096, false, false, true, false, true, true, false, false)
		spec := CompressedJoinSpec{
			JoinMode:  columnbatch.JoinInner,
			FactSnaps: []*durable.Snapshot{factSnap},
			FactCol:   1,
			FactPreds: preds,
			DimSnaps:  []*durable.Snapshot{dimSnap},
			DimCol:    1,
			Grouped:   true,
			GroupSide: 0,
			GroupCol:  groupCol,
			Outputs:   groupedOut(groupCol),
			Workers:   1,
		}
		var e Exec
		defer e.Release()
		e.Workspace.aggregateBudget.begin(1 << 24)
		sc := e.file.ensureColumnar()
		join := &sc.cSc.join.active
		*join = compressedJoin{spec: &spec, coord: &sc.cSc.join, cancel: e.Workspace.cancel}
		join.planColumns()
		defer join.coord.releaseDimensions()
		if err := join.buildDimensions(&sc.cSc); err != nil {
			t.Fatal(err)
		}
		if !join.buildInt64DimIndexOpt(&sc.cSc, false) {
			t.Fatal("buildInt64DimIndexOpt failed")
		}
		ap, ok := join.matchI64HashAggPlan()
		if !ok {
			t.Fatal("expected matchI64HashAggPlan=true")
		}
		if !join.initI64HashAggPlan(&ap) {
			t.Fatal("expected initI64HashAggPlan=true")
		}
		defer ap.release()
		join.prepareWorkers(sc)

		// Pre-poison pooled hash-group buffers so stripe 0 proves every reused slice is cleared.
		if !dense {
			poison := i64JoinAggScratchPool.Get()
			const poisonCap = 8192
			poison.hashKeys = resize(poison.hashKeys, poisonCap)
			poison.hashCounts = resize(poison.hashCounts, poisonCap)
			poison.hashTouched = resize(poison.hashTouched, poisonCap)
			fillSlice(poison.hashKeys, math.MaxInt64/4)
			fillSlice(poison.hashCounts, 0x5555)
			fillSlice(poison.hashTouched, 7)
			for ai := range exprjit.MaxAggs {
				poison.hashAggCnts[ai] = resize(poison.hashAggCnts[ai], poisonCap)
				poison.hashAggVals[ai] = resize(poison.hashAggVals[ai], poisonCap)
				fillSlice(poison.hashAggCnts[ai], 99)
				fillSlice(poison.hashAggVals[ai], math.MaxInt64/8)
			}
			i64JoinAggScratchPool.Put(poison)
		}

		hits := 0
		if _, err := scanJoinI64BlocksParallel(spec.FactSnaps, 1, spec.FactPreds, join.workers,
			func(worker, rows int, vs *columnbatch.VerifiedStripe) (bool, error) {
				grpFV, gok := vs.RawFORCol(ap.groupCol)
				if !gok {
					return false, nil
				}
				ok, jerr := join.evalI64JoinGroupedNative(join.workers[worker], vs, rows, &ap, grpFV, dense)
				if ok {
					hits++
				}
				return ok, jerr
			}, join.probeInt64Stripe); err != nil {
			t.Fatal(err)
		}
		if hits != 6 {
			t.Fatalf("expected 6 evalI64JoinGroupedNative hits (dense=%v), got %d", dense, hits)
		}
		if err := join.merge(&e); err != nil {
			t.Fatal(err)
		}
		join.publish(&e.Result)
		got := formatJoinRowsSorted(&e)
		want := refJoinI64Rich(t, factSnap, dimSnap, spec)
		if fmt.Sprint(got) != fmt.Sprint(want) {
			t.Fatalf("GroupedNativeMultiStripeParity (dense=%v) mismatch:\n got[:3]=%v\nwant[:3]=%v",
				dense, got[:min(3, len(got))], want[:min(3, len(want))])
		}
	}

	t.Run("GroupedDenseNativeMultiStripeParity", func(t *testing.T) {
		runGroupedNativeMultiStripe(t, true, 5, []CompressedPredicate{
			{Kind: PredInt64Range, Col: 7, LoI64: 20, HiI64: 200, HasLo: true, HasHi: true},
		})
	})

	t.Run("GroupedHashNativeMultiStripeParity", func(t *testing.T) {
		if !i64JoinGroupMultiAggNativeOK(false) {
			t.Fatal("expected i64JoinGroupMultiAggNativeOK(false)=true with vibeexpr v0.6.2")
		}
		runGroupedNativeMultiStripe(t, false, 6, []CompressedPredicate{
			{Kind: PredInt64In, Col: 5, I64In: []int64{100, 101, 102, 107, 112}},
		})
	})
}

func BenchmarkCompressedJoinHashProbeI64JITExpanded(b *testing.B) {
	if !exprjit.NativeJITSupported() {
		b.Skip("native JIT disabled or unsupported")
	}
	const factRows = 64 * 4096
	const dimRows = 4096
	factSnap, dimSnap := buildJoinI64RichTables(b, factRows, dimRows, 4096, false, false, false, false, false, false, false, false)
	cases := []struct {
		name     string
		grouped  bool
		groupCol int
		preds    []CompressedPredicate
		outputs  []CompressedJoinOutput
	}{
		{
			name: "MultiCol_FactFORALP_Dim2",
			outputs: []CompressedJoinOutput{
				{Header: "cnt", Kind: JoinOutputCountStar},
				{Header: "sum_amt", Kind: JoinOutputSum, Side: 0, Col: 2},
				{Header: "sum_price", Kind: JoinOutputSum, Side: 0, Col: 4},
				{Header: "sum_d1", Kind: JoinOutputSum, Side: 1, Col: 2},
				{Header: "max_d2", Kind: JoinOutputMax, Side: 1, Col: 3},
			},
		},
		{
			name: "Filtered_RangeIn_MultiCol",
			preds: []CompressedPredicate{
				{Kind: PredInt64Range, Col: 7, LoI64: 20, HiI64: 180, HasLo: true, HasHi: true},
				{Kind: PredInt64In, Col: 5, I64In: []int64{101, 103, 105, 109}},
			},
			outputs: []CompressedJoinOutput{
				{Header: "cnt", Kind: JoinOutputCountStar},
				{Header: "sum_amt", Kind: JoinOutputSum, Side: 0, Col: 2},
				{Header: "sum_price", Kind: JoinOutputSum, Side: 0, Col: 4},
				{Header: "sum_d1", Kind: JoinOutputSum, Side: 1, Col: 2},
				{Header: "max_d2", Kind: JoinOutputMax, Side: 1, Col: 3},
			},
		},
		{
			name: "Filtered_CountStar_RangeIn",
			preds: []CompressedPredicate{
				{Kind: PredInt64Range, Col: 7, LoI64: 20, HiI64: 180, HasLo: true, HasHi: true},
				{Kind: PredInt64In, Col: 5, I64In: []int64{101, 103, 105, 109}},
			},
			outputs: []CompressedJoinOutput{
				{Header: "cnt", Kind: JoinOutputCountStar},
			},
		},
		{
			name:     "GroupedDense_MultiCol",
			grouped:  true,
			groupCol: 5,
			outputs: []CompressedJoinOutput{
				{Header: "g", Kind: JoinOutputGroupKey, Side: 0, Col: 5},
				{Header: "cnt", Kind: JoinOutputCountStar},
				{Header: "sum_amt", Kind: JoinOutputSum, Side: 0, Col: 2},
				{Header: "sum_d1", Kind: JoinOutputSum, Side: 1, Col: 2},
			},
		},
		{
			name:     "GroupedHash_MultiCol",
			grouped:  true,
			groupCol: 6,
			outputs: []CompressedJoinOutput{
				{Header: "g", Kind: JoinOutputGroupKey, Side: 0, Col: 6},
				{Header: "cnt", Kind: JoinOutputCountStar},
				{Header: "sum_amt", Kind: JoinOutputSum, Side: 0, Col: 2},
				{Header: "sum_d1", Kind: JoinOutputSum, Side: 1, Col: 2},
			},
		},
	}
	for _, tc := range cases {
		spec := CompressedJoinSpec{
			JoinMode:  columnbatch.JoinInner,
			FactSnaps: []*durable.Snapshot{factSnap},
			FactCol:   1,
			FactPreds: tc.preds,
			DimSnaps:  []*durable.Snapshot{dimSnap},
			DimCol:    1,
			Grouped:   tc.grouped,
			GroupSide: 0,
			GroupCol:  tc.groupCol,
			Outputs:   tc.outputs,
			Workers:   1,
		}
		b.Run(tc.name+"/JIT", func(b *testing.B) {
			var e Exec
			defer e.Release()
			e.Workspace.aggregateBudget.begin(1 << 24)
			if _, handled, err := CompressedDictEquiJoinInto(&e, spec); err != nil || !handled {
				b.Fatalf("handled=%v err=%v", handled, err)
			}
			b.ResetTimer()
			b.ReportAllocs()
			for range b.N {
				if _, handled, err := CompressedDictEquiJoinInto(&e, spec); err != nil || !handled {
					b.Fatalf("handled=%v err=%v", handled, err)
				}
			}
		})
		b.Run(tc.name+"/GoProbeFallback", func(b *testing.B) {
			var e Exec
			defer e.Release()
			e.Workspace.aggregateBudget.begin(1 << 24)
			sc := e.file.ensureColumnar()
			join := &sc.cSc.join.active
			b.ResetTimer()
			b.ReportAllocs()
			for range b.N {
				e.Result.fileData.reset()
				*join = compressedJoin{spec: &spec, coord: &sc.cSc.join, cancel: e.Workspace.cancel}
				join.planColumns()
				if err := join.buildDimensions(&sc.cSc); err != nil {
					b.Fatal(err)
				}
				if !join.buildInt64DimIndexOpt(&sc.cSc, false) {
					b.Fatal("buildInt64DimIndexOpt failed")
				}
				join.prepareWorkers(sc)
				if _, err := scanWideBlocksParallel(spec.FactSnaps, len(join.workers), spec.FactPreds, join.workers, join.probeInt64Stripe); err != nil {
					b.Fatal(err)
				}
				if err := join.merge(&e); err != nil {
					b.Fatal(err)
				}
				join.coord.releaseDimensions()
			}
		})
	}
}
