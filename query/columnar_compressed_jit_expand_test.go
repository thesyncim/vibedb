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

func TestCompressedJoinInt64GroupedDimPayloadNoBitsetCorruption(t *testing.T) {
	dir := t.TempDir()
	factSpecs := []columnbatch.ColSpec{
		{Name: "id", Type: columnbatch.TypeInt64},
		{Name: "dim_id", Type: columnbatch.TypeInt64},
		{Name: "grp", Type: columnbatch.TypeInt64},
		{Name: "val", Type: columnbatch.TypeInt64},
		{Name: "score", Type: columnbatch.TypeFloat64},
	}
	dimSpecs := []columnbatch.ColSpec{
		{Name: "id", Type: columnbatch.TypeInt64},
		{Name: "code", Type: columnbatch.TypeBytes},
		{Name: "weight", Type: columnbatch.TypeInt64},
	}
	factTbl, ff := openExecTestTable(t, filepath.Join(dir, "items.vjc"), factSpecs)
	dimTbl, df := openExecTestTable(t, filepath.Join(dir, "dims.vjc"), dimSpecs)
	t.Cleanup(func() {
		_ = factTbl.Close()
		_ = ff.Close()
		_ = dimTbl.Close()
		_ = df.Close()
	})

	codes := []string{"alpha", "beta", "gamma", "delta"}
	weights := []int64{10, 25, -5, 100}
	type dimRow struct {
		code   string
		weight int64
	}
	dimByID := make(map[int64]dimRow, 8)
	var dimWB columnbatch.WideBatch
	dimWB.ResetSchema(dimSpecs...)
	dimWB.Rows = 8
	for c := range dimWB.Cols {
		dimWB.Cols[c].Rows = 8
	}
	dimWB.Cols[0].I64 = make([]int64, 8)
	dimWB.Cols[1].Refs = make([]uint64, 8)
	dimWB.Cols[2].I64 = make([]int64, 8)
	dimKeys := make([][]byte, 8)
	var dimKeyArena [64]byte
	for r := range 8 {
		id := int64(r + 1)
		code := codes[r%len(codes)]
		w := weights[r%len(weights)]
		dimByID[id] = dimRow{code: code, weight: w}
		dimWB.Cols[0].I64[r] = id
		off := len(dimWB.Cols[1].Arena)
		dimWB.Cols[1].Arena = append(dimWB.Cols[1].Arena, code...)
		dimWB.Cols[1].Refs[r] = columnbatch.PackRef(off, len(code))
		dimWB.Cols[2].I64[r] = w
		binary.BigEndian.PutUint64(dimKeyArena[r*8:r*8+8], uint64(id))
		dimKeys[r] = dimKeyArena[r*8 : r*8+8 : r*8+8]
	}
	if err := dimTbl.PutColumnarWideBatch(dimKeys, &dimWB, nil, nil); err != nil {
		t.Fatalf("put dims: %v", err)
	}
	var dimSnap durable.Snapshot
	if err := dimTbl.SnapshotInto(&dimSnap); err != nil {
		t.Fatalf("dim snapshot: %v", err)
	}
	defer func() { _ = dimSnap.Close() }()

	const factRows = 64
	type refGroup struct {
		cnt      int64
		sumVal   int64
		minScore float64
		maxW     int64
		init     bool
	}
	want := make(map[string]*refGroup)
	var factWB columnbatch.WideBatch
	factWB.ResetSchema(factSpecs...)
	factWB.Rows = factRows
	for c := range factWB.Cols {
		factWB.Cols[c].Rows = factRows
		if factSpecs[c].Type == columnbatch.TypeInt64 {
			factWB.Cols[c].I64 = make([]int64, factRows)
		} else {
			factWB.Cols[c].F64 = make([]float64, factRows)
		}
	}
	factKeys := make([][]byte, factRows)
	factKeyArena := make([]byte, factRows*8)
	scores := []float64{-20.0, -12.5, 0.5, 10.0, 100.75, 150.0}
	for r := range factRows {
		dimID := int64((r % 8) + 1)
		grp := int64(r % 4)
		val := int64((r - 20) * 3)
		score := scores[r%len(scores)]
		factWB.Cols[0].I64[r] = int64(r + 1)
		factWB.Cols[1].I64[r] = dimID
		factWB.Cols[2].I64[r] = grp
		factWB.Cols[3].I64[r] = val
		factWB.Cols[4].F64[r] = score
		binary.BigEndian.PutUint64(factKeyArena[r*8:r*8+8], uint64(r+1))
		factKeys[r] = factKeyArena[r*8 : r*8+8 : r*8+8]
		if score >= -12.5 && score <= 100.75 && (grp == 1 || grp == 2) {
			dr := dimByID[dimID]
			rg := want[dr.code]
			if rg == nil {
				rg = &refGroup{minScore: score, maxW: dr.weight, init: true}
				want[dr.code] = rg
			}
			rg.cnt++
			rg.sumVal += val
			if score < rg.minScore {
				rg.minScore = score
			}
			if dr.weight > rg.maxW {
				rg.maxW = dr.weight
			}
		}
	}
	if err := factTbl.PutColumnarWideBatch(factKeys, &factWB, nil, nil); err != nil {
		t.Fatalf("put items: %v", err)
	}
	var factSnap durable.Snapshot
	if err := factTbl.SnapshotInto(&factSnap); err != nil {
		t.Fatalf("fact snapshot: %v", err)
	}
	defer func() { _ = factSnap.Close() }()

	preds := []CompressedPredicate{
		{Kind: PredFloat64Range, Col: 4, LoF64: -12.5, HiF64: 100.75, HasLo: true, HasHi: true},
		{Kind: PredInt64In, Col: 2, I64In: []int64{1, 2}},
	}
	spec := CompressedJoinSpec{
		JoinMode:  columnbatch.JoinInner,
		FactSnaps: []*durable.Snapshot{&factSnap},
		FactCol:   1,
		FactPreds: preds,
		DimSnaps:  []*durable.Snapshot{&dimSnap},
		DimCol:    0,
		Grouped:   true,
		GroupSide: 1,
		GroupCol:  1,
		Outputs: []CompressedJoinOutput{
			{Header: "code", Kind: JoinOutputGroupKey, Side: 1, Col: 1},
			{Header: "cnt", Kind: JoinOutputCountStar},
			{Header: "sum_val", Kind: JoinOutputSum, Side: 0, Col: 3},
			{Header: "min_score", Kind: JoinOutputMin, Side: 0, Col: 4},
			{Header: "max_w", Kind: JoinOutputMax, Side: 1, Col: 2},
		},
		Order:   []CompressedJoinOrder{{OutCol: 0, Desc: false}},
		Workers: 1,
	}
	var e Exec
	defer e.Release()
	e.Workspace.aggregateBudget.begin(1 << 20)
	_, handled, err := CompressedDictEquiJoinInto(&e, spec)
	if err != nil {
		t.Fatalf("CompressedDictEquiJoinInto: %v", err)
	}
	if !handled {
		t.Fatalf("expected handled=true")
	}
	if e.file.ensureColumnar().cSc.join.i64UseBitset {
		t.Fatalf("i64UseBitset must be false when dim payload rows are needed")
	}
	if e.Result.RowCount != len(want) {
		t.Fatalf("row count mismatch: got %d want %d", e.Result.RowCount, len(want))
	}
	for row := range e.Result.RowCount {
		code, ok := e.Result.Columns[0].Cells[row].Text()
		if !ok {
			t.Fatalf("expected text group key at row %d, got %v", row, e.Result.Columns[0].Cells[row])
		}
		rg := want[code]
		if rg == nil {
			t.Fatalf("unexpected group %q at row %d", code, row)
		}
		gotCnt, _ := e.Result.Columns[1].Cells[row].Int64()
		gotSum, _ := e.Result.Columns[2].Cells[row].Int64()
		gotMin, _ := e.Result.Columns[3].Cells[row].Float64()
		gotMaxW, _ := e.Result.Columns[4].Cells[row].Int64()
		if gotCnt != rg.cnt || gotSum != rg.sumVal || gotMin != rg.minScore || gotMaxW != rg.maxW {
			t.Fatalf("group %q mismatch: got (%d,%d,%g,%d) want (%d,%d,%g,%d)",
				code, gotCnt, gotSum, gotMin, gotMaxW, rg.cnt, rg.sumVal, rg.minScore, rg.maxW)
		}
		delete(want, code)
	}
	if len(want) != 0 {
		t.Fatalf("missing groups: %v", want)
	}

	// Verify fact-side weighted join with non-dict FOR keys and predicates falls
	// back cleanly from freqWeighted to runInt64HashJoin instead of returning handled=false.
	t.Run("FactNonDictWithPredicatesFallback", func(t *testing.T) {
		factSnap2, dimSnap2 := buildJoinI64Tables(t, 4*4096, 1024, 4096, false, false, false, false, false)
		spec2 := CompressedJoinSpec{
			JoinMode:  columnbatch.JoinInner,
			FactSnaps: []*durable.Snapshot{factSnap2},
			FactCol:   1,
			FactPreds: []CompressedPredicate{{Kind: PredInt64In, Col: 1, I64In: []int64{10_000, 10_002, 10_004}}},
			DimSnaps:  []*durable.Snapshot{dimSnap2},
			DimCol:    1,
			Outputs: []CompressedJoinOutput{
				{Header: "cnt", Kind: JoinOutputCountStar},
				{Header: "sum", Kind: JoinOutputSum, Side: 0, Col: 2},
			},
			Workers: 2,
		}
		var e2 Exec
		defer e2.Release()
		e2.Workspace.aggregateBudget.begin(1 << 20)
		_, handled2, err2 := CompressedDictEquiJoinInto(&e2, spec2)
		if err2 != nil {
			t.Fatalf("CompressedDictEquiJoinInto: %v", err2)
		}
		if !handled2 {
			t.Fatalf("expected handled=true for non-dict fact join with predicates")
		}
	})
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
