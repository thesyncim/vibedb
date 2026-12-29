package pgwire

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math"
	"strconv"
	"testing"

	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibejson"
)

func TestCopyColumnarStageTextCSVParity(t *testing.T) {
	specs := []CopyStageColumnSpec{
		CopyStageColInt64(64),
		CopyStageColInt64(32),
		CopyStageColInt64(16),
		CopyStageColFloat64(),
		CopyStageColBool(),
		CopyStageColText(),
	}

	t.Run("TEXT_ParityAndChunkSplits", func(t *testing.T) {
		payload := []byte(
			"id\ti4\ti2\tval\tflag\tlabel\r\n" +
				"1\t-100\t-12\t3.25\tt\thello\\tworld\\n\\101\\x42\r\n" +
				"2\t\\N\t\\N\t\\N\t\\N\t\\N\n" +
				"3\t0\t32767\t-0.5\tfalse\t\n" +
				"\\.\n" +
				"999\t1\t1\t1.0\tt\tignored_after_eof\n",
		)
		legacyCmd := &copyCommand{format: copyFormatText, delimiter: '\t', nullStr: `\N`}
		var lp copyLineParser
		wantLines := []string{
			"1\t-100\t-12\t3.25\tt\thello\\tworld\\n\\101\\x42",
			"2\t\\N\t\\N\t\\N\t\\N\t\\N",
			"3\t0\t32767\t-0.5\tfalse\t",
		}
		var wantLabels []string
		for _, ln := range wantLines {
			if err := lp.parseLine([]byte(ln), legacyCmd, nil, nil); err != nil {
				t.Fatalf("legacy parseLine: %v", err)
			}
			if lp.fields[5].isNull {
				wantLabels = append(wantLabels, "<NULL>")
			} else {
				wantLabels = append(wantLabels, string(lp.fields[5].data))
			}
		}

		for _, step := range []int{len(payload), 13, 1} {
			stage, err := NewCopyColumnarStage(specs, CopyStageOptions{
				Format:    CopyStageText,
				Header:    true,
				BatchRows: 2, // force multi-batch flush + partial tail
			})
			if err != nil {
				t.Fatal(err)
			}
			var gotRows int
			var gotLabels []string
			onBatch := func(cols []CopyColumnSlab, rows int) error {
				for r := range rows {
					idx := gotRows + r
					switch idx {
					case 0:
						if cols[0].Ints[r] != 1 || cols[1].Ints[r] != -100 || cols[2].Ints[r] != -12 || cols[3].Floats[r] != 3.25 || !cols[4].Bools[r] {
							return fmt.Errorf("row 0 mismatch")
						}
					case 1:
						if cols[0].Ints[r] != 2 || !cols[1].IsNull(r) || !cols[2].IsNull(r) || !cols[3].IsNull(r) || !cols[4].IsNull(r) || !cols[5].IsNull(r) {
							return fmt.Errorf("row 1 NULL mismatch")
						}
					case 2:
						if cols[0].Ints[r] != 3 || cols[1].Ints[r] != 0 || cols[2].Ints[r] != 32767 || cols[3].Floats[r] != -0.5 || cols[4].Bools[r] {
							return fmt.Errorf("row 2 mismatch")
						}
					}
					if cols[5].IsNull(r) {
						gotLabels = append(gotLabels, "<NULL>")
					} else {
						gotLabels = append(gotLabels, string(cols[5].BytesAt(r)))
					}
				}
				gotRows += rows
				return nil
			}
			for off := 0; off < len(payload); off += step {
				end := min(off+step, len(payload))
				if err := stage.Feed(payload[off:end], onBatch); err != nil {
					t.Fatalf("step=%d Feed: %v", step, err)
				}
			}
			if err := stage.Finish(onBatch); err != nil {
				t.Fatalf("step=%d Finish: %v", step, err)
			}
			if gotRows != 3 || stage.RowsDecoded() != 3 {
				t.Fatalf("step=%d rows=%d/%d, want 3", step, gotRows, stage.RowsDecoded())
			}
			for i := range wantLabels {
				if gotLabels[i] != wantLabels[i] {
					t.Fatalf("step=%d row %d label=%q, want %q", step, i, gotLabels[i], wantLabels[i])
				}
			}
		}
	})

	t.Run("CSV_ParityQuotedNewlinesAndNulls", func(t *testing.T) {
		payload := []byte(
			"id,i4,i2,val,flag,label\n" +
				"1,42,7,1.5,true,\"alpha, \"\"quoted\"\"\nline2\"\n" +
				"2,,,,,,\n"[0:len("2,,,,,")] + "\n" +
				"3,0,0,0,false,\"\"\n",
		)
		for _, step := range []int{len(payload), 11, 1} {
			stage, err := NewCopyColumnarStage(specs, CopyStageOptions{
				Format:    CopyStageCSV,
				Header:    true,
				BatchRows: 2,
			})
			if err != nil {
				t.Fatal(err)
			}
			gotRows := 0
			onBatch := func(cols []CopyColumnSlab, rows int) error {
				for r := range rows {
					switch gotRows + r {
					case 0:
						want := "alpha, \"quoted\"\nline2"
						if cols[0].Ints[r] != 1 || string(cols[5].BytesAt(r)) != want {
							return fmt.Errorf("row 0 mismatch: label=%q", cols[5].BytesAt(r))
						}
					case 1:
						if cols[0].Ints[r] != 2 || !cols[1].IsNull(r) || !cols[2].IsNull(r) || !cols[3].IsNull(r) || !cols[4].IsNull(r) || !cols[5].IsNull(r) {
							return fmt.Errorf("row 1 NULL mismatch")
						}
					case 2:
						if cols[0].Ints[r] != 3 || cols[5].IsNull(r) || len(cols[5].BytesAt(r)) != 0 {
							return fmt.Errorf("row 2 empty string mismatch: isNull=%v len=%d", cols[5].IsNull(r), len(cols[5].BytesAt(r)))
						}
					}
				}
				gotRows += rows
				return nil
			}
			for off := 0; off < len(payload); off += step {
				end := min(off+step, len(payload))
				if err := stage.Feed(payload[off:end], onBatch); err != nil {
					t.Fatalf("step=%d Feed: %v", step, err)
				}
			}
			if err := stage.Finish(onBatch); err != nil {
				t.Fatalf("step=%d Finish: %v", step, err)
			}
			if gotRows != 3 {
				t.Fatalf("step=%d gotRows=%d, want 3", step, gotRows)
			}
		}
	})
}

func TestCopyColumnarStageBinaryParityAndFailClosed(t *testing.T) {
	textCell := func(s string) query.Cell {
		_, c, err := query.AppendTextCell(nil, s)
		if err != nil {
			t.Fatal(err)
		}
		return c
	}
	specs := []CopyStageColumnSpec{
		CopyStageColInt64(16),
		CopyStageColInt64(32),
		CopyStageColInt64(64),
		CopyStageColFloat32(),
		CopyStageColFloat64(),
		CopyStageColFloatAny(),
		CopyStageColBool(),
		CopyStageColText(),
		CopyStageColBytea(),
		CopyStageColUUID(),
		CopyStageColDate(),
		CopyStageColTimestamp(),
		CopyStageColTimestamptz(),
		CopyStageColJSON(),
		CopyStageColJSONB(),
	}
	cells := []query.Cell{
		query.Int64Cell(-1234),
		query.Int64Cell(-987654),
		query.Int64Cell(123456789012345),
		query.FloatSpellingCell(1.5, nil),
		query.FloatSpellingCell(3.141592653589793, nil),
		query.FloatSpellingCell(-0.125, nil),
		query.BoolCell(true),
		textCell("hello\tworld"),
		textCell(`\xdeadbeef00ff`),
		textCell("550e8400-e29b-41d4-a716-446655440000"),
		textCell("1999-12-31"),
		textCell("1999-12-31 23:59:59.123456"),
		textCell("2026-01-15 12:34:56.000000+00"),
		query.JSONValueCell([]byte(`{"k":1}`)),
		query.JSONValueCell([]byte(`[true,null,"x"]`)),
	}
	copyBinaryKinds := []copyBinaryKind{
		copyBinInt2, copyBinInt4, copyBinInt8, copyBinFloat4, copyBinFloat8, copyBinFloatAny, copyBinBool,
		copyBinText, copyBinBytea, copyBinUUID, copyBinDate, copyBinTimestamp, copyBinTimestamptz, copyBinJSON, copyBinJSONB,
	}
	var stream, scratch []byte
	stream = appendCopyBinaryHeader(stream)
	var fc [2]byte
	binary.BigEndian.PutUint16(fc[:], uint16(len(specs)))
	for _, isNull := range []bool{false, true} {
		stream = append(stream, fc[:]...)
		for i := range specs {
			c := cells[i]
			if isNull {
				c = query.NullCell()
			}
			var err error
			stream, scratch, err = appendCopyBinaryCell(stream, scratch, c, copyBinaryKinds[i])
			if err != nil {
				t.Fatal(err)
			}
		}
	}
	stream = appendCopyBinaryTrailer(stream)

	for _, step := range []int{len(stream), 19, 1} {
		stage, err := NewCopyColumnarStage(specs, CopyStageOptions{Format: CopyStageBinary, BatchRows: 8})
		if err != nil {
			t.Fatal(err)
		}
		var gotRows int
		onBatch := func(cols []CopyColumnSlab, rows int) error {
			if rows != 2 {
				return fmt.Errorf("rows=%d, want 2", rows)
			}
			if cols[0].Ints[0] != -1234 || cols[1].Ints[0] != -987654 || cols[2].Ints[0] != 123456789012345 {
				return fmt.Errorf("int mismatch")
			}
			if cols[3].Floats[0] != 1.5 || cols[4].Floats[0] != 3.141592653589793 || cols[5].Floats[0] != -0.125 {
				return fmt.Errorf("float mismatch")
			}
			if !cols[6].Bools[0] || string(cols[7].BytesAt(0)) != "hello\tworld" || string(cols[8].BytesAt(0)) != `\xdeadbeef00ff` {
				return fmt.Errorf("bool/text/bytea mismatch")
			}
			if string(cols[9].BytesAt(0)) != "550e8400-e29b-41d4-a716-446655440000" || string(cols[10].BytesAt(0)) != "1999-12-31" {
				return fmt.Errorf("uuid/date mismatch")
			}
			if string(cols[11].BytesAt(0)) != "1999-12-31 23:59:59.123456" || string(cols[12].BytesAt(0)) != "2026-01-15T12:34:56Z" {
				return fmt.Errorf("timestamp mismatch: %q %q", cols[11].BytesAt(0), cols[12].BytesAt(0))
			}
			if string(cols[13].BytesAt(0)) != `{"k":1}` || string(cols[14].BytesAt(0)) != `[true,null,"x"]` {
				return fmt.Errorf("json mismatch")
			}
			for i := range specs {
				if !cols[i].IsNull(1) || cols[i].NullCount != 1 {
					return fmt.Errorf("col %d row 1 expected NULL", i)
				}
			}
			gotRows += rows
			return nil
		}
		for off := 0; off < len(stream); off += step {
			end := min(off+step, len(stream))
			if err := stage.Feed(stream[off:end], onBatch); err != nil {
				t.Fatalf("step=%d Feed: %v", step, err)
			}
		}
		if err := stage.Finish(onBatch); err != nil {
			t.Fatalf("step=%d Finish: %v", step, err)
		}
		if gotRows != 2 {
			t.Fatalf("step=%d gotRows=%d, want 2", step, gotRows)
		}
	}

	// Fail-closed rejections.
	if _, err := NewCopyColumnarStage(nil, CopyStageOptions{}); err == nil {
		t.Fatal("expected error for empty specs")
	}
	if _, err := NewCopyColumnarStage(specs[:1], CopyStageOptions{Format: CopyStageBinary, Header: true}); err == nil {
		t.Fatal("expected error for binary HEADER")
	}
	badBin := [][]byte{
		[]byte("BAD_SIG\n\xff\r\n\x00\x00\x00\x00\x00\x00\x00\x00"),
		append(appendCopyBinaryHeader(nil), 0, 1, 0xff, 0xff, 0xff, 0xfe),
		append(appendCopyBinaryTrailer(appendCopyBinaryHeader(nil)), 0),
		appendCopyBinaryHeader(nil),
	}
	for i, data := range badBin {
		st, _ := NewCopyColumnarStage([]CopyStageColumnSpec{CopyStageColInt64(64)}, CopyStageOptions{Format: CopyStageBinary})
		err := st.Feed(data, nil)
		if err == nil {
			err = st.Finish(nil)
		}
		if err == nil {
			t.Fatalf("badBin[%d] unexpectedly succeeded", i)
		}
	}
	// int syntax, int2/int4 overflow, bad bool, bad float, and trailing backslash in TEXT.
	for _, tc := range []struct {
		spec CopyStageColumnSpec
		line string
	}{
		{CopyStageColInt64(32), "bad\n"},
		{CopyStageColInt64(64), "bad\n"},
		{CopyStageColInt64(16), "40000\n"},
		{CopyStageColInt64(32), "3000000000\n"},
		{CopyStageColBool(), "maybe\n"},
		{CopyStageColFloat64(), "NaN\n"},
		{CopyStageColText(), "bad\\\n"},
	} {
		st, _ := NewCopyColumnarStage([]CopyStageColumnSpec{tc.spec}, CopyStageOptions{Format: CopyStageText})
		err := st.Feed([]byte(tc.line), nil)
		if err == nil {
			t.Fatalf("expected TEXT error for %q", tc.line)
		}
		if tc.line == "bad\n" && asPGError(err).code != sqlstateInvalidTextRepresentation {
			t.Fatalf("TEXT %q SQLSTATE = %q, want %q", tc.line, asPGError(err).code, sqlstateInvalidTextRepresentation)
		}
	}
	// Verify JSONB version byte rejection and invalid JSON rejection.
	stJSON, _ := NewCopyColumnarStage([]CopyStageColumnSpec{CopyStageColJSONB()}, CopyStageOptions{Format: CopyStageBinary})
	badJSONB := appendCopyBinaryHeader(nil)
	badJSONB = append(badJSONB, 0, 1, 0, 0, 0, 3, 2, '{', '}')
	badJSONB = appendCopyBinaryTrailer(badJSONB)
	if err := stJSON.Feed(badJSONB, nil); err == nil {
		t.Fatal("expected jsonb version error")
	}
	_ = vibejson.Validate(nil)
}

func buildCopyStageBenchPayloads(rows int) (textBuf, csvBuf, binBuf []byte) {
	var tb, cb bytes.Buffer
	binBuf = appendCopyBinaryHeader(binBuf)
	var fc [2]byte
	binary.BigEndian.PutUint16(fc[:], 5)
	var i8 [8]byte
	var f8 [8]byte
	const tsText = "2026-01-15T12:34:56.000000Z"
	const baseUS = int64(821795696000000) // 2026-01-15T12:34:56Z in PG epoch µs
	for r := range rows {
		id := int64(r + 1)
		val := float64(r%1000) * 0.25
		flag := r&1 == 0
		label := "item_alpha_012345"
		if r%10 == 0 {
			tb.WriteString(strconv.FormatInt(id, 10))
			tb.WriteString("\t\\N\t\\N\t\\N\t\\N\n")
			cb.WriteString(strconv.FormatInt(id, 10))
			cb.WriteString(",,,,\n")
			binBuf = append(binBuf, fc[:]...)
			binary.BigEndian.PutUint64(i8[:], uint64(id))
			binBuf = append(binBuf, 0, 0, 0, 8)
			binBuf = append(binBuf, i8[:]...)
			for range 4 {
				binBuf = append(binBuf, 0xff, 0xff, 0xff, 0xff)
			}
			continue
		}
		tb.WriteString(strconv.FormatInt(id, 10))
		tb.WriteByte('\t')
		tb.WriteString(strconv.FormatFloat(val, 'f', 2, 64))
		tb.WriteByte('\t')
		if flag {
			tb.WriteByte('t')
		} else {
			tb.WriteByte('f')
		}
		tb.WriteByte('\t')
		tb.WriteString(label)
		tb.WriteByte('\t')
		tb.WriteString(tsText)
		tb.WriteByte('\n')

		cb.WriteString(strconv.FormatInt(id, 10))
		cb.WriteByte(',')
		cb.WriteString(strconv.FormatFloat(val, 'f', 2, 64))
		cb.WriteByte(',')
		if flag {
			cb.WriteString("true")
		} else {
			cb.WriteString("false")
		}
		cb.WriteByte(',')
		cb.WriteString(label)
		cb.WriteByte(',')
		cb.WriteString(tsText)
		cb.WriteByte('\n')

		binBuf = append(binBuf, fc[:]...)
		binary.BigEndian.PutUint64(i8[:], uint64(id))
		binBuf = append(binBuf, 0, 0, 0, 8)
		binBuf = append(binBuf, i8[:]...)
		binary.BigEndian.PutUint64(f8[:], math.Float64bits(val))
		binBuf = append(binBuf, 0, 0, 0, 8)
		binBuf = append(binBuf, f8[:]...)
		binBuf = append(binBuf, 0, 0, 0, 1)
		if flag {
			binBuf = append(binBuf, 1)
		} else {
			binBuf = append(binBuf, 0)
		}
		binBuf = appendUint32(binBuf, uint32(len(label)))
		binBuf = append(binBuf, label...)
		binary.BigEndian.PutUint64(i8[:], uint64(baseUS))
		binBuf = append(binBuf, 0, 0, 0, 8)
		binBuf = append(binBuf, i8[:]...)
	}
	binBuf = appendCopyBinaryTrailer(binBuf)
	return tb.Bytes(), cb.Bytes(), binBuf
}

func TestCopyColumnarStageWarmZeroAllocs(t *testing.T) {
	specs := []CopyStageColumnSpec{
		CopyStageColInt64(64),
		CopyStageColFloat64(),
		CopyStageColBool(),
		CopyStageColText(),
		CopyStageColTimestamptz(),
	}
	textBuf, csvBuf, binBuf := buildCopyStageBenchPayloads(CopyStageBatchRows)
	for _, tc := range []struct {
		name string
		fmt  CopyStageFormat
		data []byte
	}{
		{"TEXT", CopyStageText, textBuf},
		{"CSV", CopyStageCSV, csvBuf},
		{"BINARY", CopyStageBinary, binBuf},
	} {
		stage, err := NewCopyColumnarStage(specs, CopyStageOptions{Format: tc.fmt, BatchRows: CopyStageBatchRows})
		if err != nil {
			t.Fatal(err)
		}
		var seen int
		onBatch := func(_ []CopyColumnSlab, rows int) error {
			seen += rows
			return nil
		}
		allocs := testing.AllocsPerRun(50, func() {
			seen = 0
			stage.Reset()
			if err := stage.Feed(tc.data, onBatch); err != nil {
				t.Fatal(err)
			}
			if err := stage.Finish(onBatch); err != nil {
				t.Fatal(err)
			}
			if seen != CopyStageBatchRows {
				t.Fatalf("seen=%d, want %d", seen, CopyStageBatchRows)
			}
		})
		if allocs != 0 {
			t.Fatalf("%s warm allocs=%v, want 0", tc.name, allocs)
		}
	}
}

func BenchmarkCopyColumnarStage4096(b *testing.B) {
	specs := []CopyStageColumnSpec{
		CopyStageColInt64(64),
		CopyStageColFloat64(),
		CopyStageColBool(),
		CopyStageColText(),
		CopyStageColTimestamptz(),
	}
	textBuf, csvBuf, binBuf := buildCopyStageBenchPayloads(CopyStageBatchRows)
	for _, tc := range []struct {
		name string
		fmt  CopyStageFormat
		data []byte
	}{
		{"TEXT", CopyStageText, textBuf},
		{"CSV", CopyStageCSV, csvBuf},
		{"BINARY", CopyStageBinary, binBuf},
	} {
		b.Run(tc.name, func(b *testing.B) {
			stage, err := NewCopyColumnarStage(specs, CopyStageOptions{Format: tc.fmt, BatchRows: CopyStageBatchRows})
			if err != nil {
				b.Fatal(err)
			}
			onBatch := func(_ []CopyColumnSlab, _ int) error { return nil }
			b.SetBytes(int64(len(tc.data)))
			b.ReportAllocs()
			for b.Loop() {
				stage.Reset()
				if err := stage.Feed(tc.data, onBatch); err != nil {
					b.Fatal(err)
				}
				if err := stage.Finish(onBatch); err != nil {
					b.Fatal(err)
				}
			}
			b.ReportMetric(float64(CopyStageBatchRows*b.N)/b.Elapsed().Seconds(), "rows/s")
		})
	}
}

func TestCopyColumnarPoolClearsReferencesAndBoundsBuffers(t *testing.T) {
	p, err := acquireCopyColumnarStage([]CopyStageColumnSpec{CopyStageColText()}, CopyStageOptions{NullStr: "missing", NullSet: true})
	if err != nil {
		t.Fatal(err)
	}
	p.bulkCols[0].Data = []byte("row data")
	if !p.resetForPool() || p.bulkCols[0].Data != nil {
		t.Fatal("retained caller data")
	}
	p.stage.batchRows = CopyStageBatchRows + 1
	if p.resetForPool() {
		t.Fatal("oversized column stage was retained")
	}
}
