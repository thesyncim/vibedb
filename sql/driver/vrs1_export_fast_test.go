package driver

import (
	"bytes"
	"fmt"
	"strconv"
	"testing"

	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/store/durable"
)

func buildVRS1ExportFixture(tb testing.TB, rows int) (*durable.TableVRS1Index, []int, []durable.TypedColumnKind, []string) {
	tb.Helper()
	specs := []durable.TypedColumnSpec{
		{Name: "id", Kind: durable.TypedColInt64},
		{Name: "score", Kind: durable.TypedColFloat64},
		{Name: "active", Kind: durable.TypedColBool},
		{Name: "label", Kind: durable.TypedColText},
		{Name: "ts", Kind: durable.TypedColTimestamp},
	}
	schema, err := durable.CompileTypedTupleSchema(specs)
	if err != nil {
		tb.Fatal(err)
	}
	texts := []string{
		"alpha",
		"beta,gamma",
		`quoted "val"`,
		"line1\nline2",
		"tab\there\\slash",
		"plain-item",
	}
	tuples := make([][]byte, rows)
	vals := make([]durable.TypedValue, len(specs))
	for i := range rows {
		vals[0] = durable.TypedValue{Kind: durable.TypedColInt64, Int64: int64(i + 1)}
		if i%17 == 0 {
			vals[1] = durable.TypedValue{Kind: durable.TypedColFloat64, Null: true}
		} else {
			vals[1] = durable.TypedValue{Kind: durable.TypedColFloat64, Float: float64(i%1000) * 0.25}
		}
		vals[2] = durable.TypedValue{Kind: durable.TypedColBool, Bool: i%2 == 0}
		if i%19 == 0 {
			vals[3] = durable.TypedValue{Kind: durable.TypedColText, Null: true}
		} else {
			vals[3] = durable.TypedValue{Kind: durable.TypedColText, Text: []byte(texts[i%len(texts)])}
		}
		vals[4] = durable.TypedValue{Kind: durable.TypedColTimestamp, Int64: 1735000000000 + int64(i)*1000}
		enc, err := durable.EncodeTypedTupleInto(nil, schema, vals)
		if err != nil {
			tb.Fatal(err)
		}
		tuples[i] = enc
	}
	var sc durable.TypedTupleStripeScratch
	idx, err := durable.BuildTableVRS1FromTuples(durable.SnapshotIdentity{Generation: 1}, schema, 0, tuples, &sc)
	if err != nil {
		tb.Fatal(err)
	}
	colIndices := []int{0, 1, 2, 3, 4}
	colKinds := []durable.TypedColumnKind{
		durable.TypedColInt64,
		durable.TypedColFloat64,
		durable.TypedColBool,
		durable.TypedColText,
		durable.TypedColTimestamp,
	}
	headers := []string{"id", "score", "active", "label", "ts"}
	return idx, colIndices, colKinds, headers
}

func formatMaterializedRef(dst []byte, r *vrs1Rows, fr *fastQueryResult, tsv bool) ([]byte, error) {
	cur, err := r.materializeIntoResult(fr)
	if err != nil {
		return dst, err
	}
	w := cur.Width()
	for cur.Next() {
		for ci := range w {
			if ci > 0 {
				if tsv {
					dst = append(dst, '\t')
				} else {
					dst = append(dst, ',')
				}
			}
			c := cur.Cell(ci)
			switch query.CellKind(&c) {
			case query.TypeNull:
				if tsv {
					dst = append(dst, '\\', 'N')
				}
			case query.TypeNumber:
				if v, ok := query.CellInt64(&c); ok {
					dst = strconv.AppendInt(dst, v, 10)
				} else if fv, ok := query.CellFloat64(&c); ok {
					dst = strconv.AppendFloat(dst, fv, 'g', -1, 64)
				}
			case query.TypeBool:
				v, _ := query.CellBool(&c)
				if v {
					dst = append(dst, 't')
				} else {
					dst = append(dst, 'f')
				}
			case query.TypeString:
				raw, _ := query.CellText(&c)
				if tsv {
					dst = appendTSVBytes(dst, raw)
				} else {
					dst = appendCSVBytes(dst, raw)
				}
			}
		}
		dst = append(dst, '\n')
	}
	return dst, nil
}

func TestVRS1DirectColumnarExportParityAndZeroAllocs(t *testing.T) {
	const rows = 2048
	idx, colIndices, colKinds, headers := buildVRS1ExportFixture(t, rows)
	var sc VRS1ExportScratch

	// Build reference via materializeIntoResult.
	r := &vrs1Rows{
		idx: idx,
		plan: vrs1QueryPlan{
			outHeaders: headers,
			colKinds:   colKinds,
		},
		cur: 0,
		end: rows,
	}
	r.cols = make([]vrs1ColBuf, len(colIndices))
	for i := range colIndices {
		slot, err := r.loadWorkCol(idx, colIndices[i], colKinds[i])
		if err != nil {
			t.Fatal(err)
		}
		r.cols[i] = r.workCols[slot]
	}
	var fr fastQueryResult
	wantCSV, err := formatMaterializedRef(nil, r, &fr, false)
	if err != nil {
		t.Fatal(err)
	}
	wantTSV, err := formatMaterializedRef(nil, r, &fr, true)
	if err != nil {
		t.Fatal(err)
	}

	gotCSV, nCSV, err := FormatVRS1RowsCSVInto(nil, idx, colIndices, colKinds, &sc)
	if err != nil || nCSV != rows || !bytes.Equal(gotCSV, wantCSV) {
		t.Fatalf("CSV mismatch: rows=%d err=%v gotLen=%d wantLen=%d", nCSV, err, len(gotCSV), len(wantCSV))
	}
	gotTSV, nTSV, err := FormatVRS1RowsTSVInto(nil, idx, colIndices, colKinds, &sc)
	if err != nil || nTSV != rows || !bytes.Equal(gotTSV, wantTSV) {
		t.Fatalf("TSV mismatch: rows=%d err=%v gotLen=%d wantLen=%d", nTSV, err, len(gotTSV), len(wantTSV))
	}

	// StreamVRS1TypedRowsInto check.
	var sumID int64
	var nullScore int
	nStr, err := StreamVRS1TypedRowsInto(idx, colIndices, colKinds, &sc, func(batch []VRS1ColumnBatch, n int) error {
		sumID = 0
		nullScore = 0
		for i := range n {
			sumID += batch[0].Ints[i]
			if len(batch[1].Nulls) != 0 && (batch[1].Nulls[i>>3]&(1<<(uint(i)&7))) != 0 {
				nullScore++
			}
		}
		return nil
	})
	wantSumID := int64(rows * (rows + 1) / 2)
	if err != nil || nStr != rows || sumID != wantSumID || nullScore == 0 {
		t.Fatalf("StreamVRS1TypedRowsInto mismatch: rows=%d sum=%d/%d nulls=%d err=%v", nStr, sumID, wantSumID, nullScore, err)
	}

	// Strict warm 0.00 allocs/run gates across all 3 APIs.
	csvBuf := make([]byte, 0, len(gotCSV)+1024)
	tsvBuf := make([]byte, 0, len(gotTSV)+1024)
	if a := testing.AllocsPerRun(50, func() {
		_, _ = StreamVRS1TypedRowsInto(idx, colIndices, colKinds, &sc, func([]VRS1ColumnBatch, int) error { return nil })
	}); a != 0 {
		t.Fatalf("StreamVRS1TypedRowsInto warm allocs = %v, want 0", a)
	}
	if a := testing.AllocsPerRun(50, func() {
		csvBuf, _, _ = FormatVRS1RowsCSVInto(csvBuf[:0], idx, colIndices, colKinds, &sc)
	}); a != 0 {
		t.Fatalf("FormatVRS1RowsCSVInto warm allocs = %v, want 0", a)
	}
	if a := testing.AllocsPerRun(50, func() {
		tsvBuf, _, _ = FormatVRS1RowsTSVInto(tsvBuf[:0], idx, colIndices, colKinds, &sc)
	}); a != 0 {
		t.Fatalf("FormatVRS1RowsTSVInto warm allocs = %v, want 0", a)
	}

	// Fail-closed error checks.
	if _, err := StreamVRS1TypedRowsInto(nil, colIndices, colKinds, &sc, func([]VRS1ColumnBatch, int) error { return nil }); err == nil {
		t.Fatal("expected error for nil idx")
	}
	if _, _, err := FormatVRS1RowsCSVInto(csvBuf[:0], idx, colIndices[:2], colKinds, &sc); err == nil {
		t.Fatal("expected error for mismatched colIndices/colKinds")
	}
}

func BenchmarkVRS1DirectExport100k(b *testing.B) {
	const rows = 100_000
	idx, colIndices, colKinds, headers := buildVRS1ExportFixture(b, rows)
	var sc VRS1ExportScratch
	csvBuf, _, err := FormatVRS1RowsCSVInto(nil, idx, colIndices, colKinds, &sc)
	if err != nil {
		b.Fatal(err)
	}
	tsvBuf, _, err := FormatVRS1RowsTSVInto(nil, idx, colIndices, colKinds, &sc)
	if err != nil {
		b.Fatal(err)
	}
	csvCap := cap(csvBuf)
	tsvCap := cap(tsvBuf)
	csvBytes := int64(len(csvBuf))
	tsvBytes := int64(len(tsvBuf))

	r := &vrs1Rows{
		idx: idx,
		plan: vrs1QueryPlan{
			outHeaders: headers,
			colKinds:   colKinds,
		},
		cur: 0,
		end: rows,
	}
	r.cols = make([]vrs1ColBuf, len(colIndices))
	for i := range colIndices {
		slot, err := r.loadWorkCol(idx, colIndices[i], colKinds[i])
		if err != nil {
			b.Fatal(err)
		}
		r.cols[i] = r.workCols[slot]
	}
	var fr fastQueryResult
	refOut := make([]byte, 0, csvCap)
	csvOut := make([]byte, 0, csvCap)
	tsvOut := make([]byte, 0, tsvCap)

	b.Run("MaterializeCell_CSV_100k", func(b *testing.B) {
		b.SetBytes(csvBytes)
		for range b.N {
			refOut, _ = formatMaterializedRef(refOut[:0], r, &fr, false)
		}
		b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*rows), "ns/row")
	})
	b.Run("DirectStream_TypedCols_100k", func(b *testing.B) {
		b.SetBytes(csvBytes)
		for range b.N {
			_, _ = StreamVRS1TypedRowsInto(idx, colIndices, colKinds, &sc, func(batch []VRS1ColumnBatch, n int) error {
				var sink int64
				for i := range n {
					sink += batch[0].Ints[i]
				}
				_ = sink
				return nil
			})
		}
		b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*rows), "ns/row")
	})
	b.Run("DirectFormat_CSV_100k", func(b *testing.B) {
		b.SetBytes(csvBytes)
		for range b.N {
			csvOut, _, _ = FormatVRS1RowsCSVInto(csvOut[:0], idx, colIndices, colKinds, &sc)
		}
		b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*rows), "ns/row")
	})
	b.Run("DirectFormat_TSV_100k", func(b *testing.B) {
		b.SetBytes(tsvBytes)
		for range b.N {
			tsvOut, _, _ = FormatVRS1RowsTSVInto(tsvOut[:0], idx, colIndices, colKinds, &sc)
		}
		b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*rows), "ns/row")
	})
	_ = fmt.Sprintf("%d", len(refOut)+len(csvOut)+len(tsvOut))
}
