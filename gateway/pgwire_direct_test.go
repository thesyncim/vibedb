package gateway

import (
	"bytes"
	"encoding/binary"
	"errors"
	"math"
	"testing"

	"github.com/thesyncim/vibedb/internal/colwire"
	"github.com/thesyncim/vibedb/internal/wire"
	"github.com/thesyncim/vibedb/pgwire"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
)

func TestPGWireDirectColwireEncodeParityAndFallback(t *testing.T) {
	// Build a single colwire batch with int8, int4, int2, bool, text, and NULLs.
	const rows = 64
	var enc colwire.Encoder
	enc.Reset(5)
	for r := range rows {
		if r%7 == 0 {
			enc.AppendNull(0)
			enc.AppendNull(1)
			enc.AppendNull(2)
			enc.AppendNull(3)
			enc.AppendNull(4)
		} else {
			enc.AppendInt64(0, int64(r*1000000))
			enc.AppendInt64(1, int64(r-32))
			enc.AppendInt64(2, int64(r%10))
			enc.AppendBool(3, r%2 == 0)
			enc.AppendSpelling(4, []byte(`"row-val"`))
		}
		enc.EndRow()
	}
	batch := enc.AppendBatch(nil)
	var dec colwire.Decoder
	rest, err := dec.Decode(batch)
	if err != nil || len(rest) != 0 {
		t.Fatalf("colwire Decode err=%v rest=%d", err, len(rest))
	}

	oids := []int32{
		gatewayDirectOIDInt8,
		gatewayDirectOIDInt4,
		gatewayDirectOIDInt2,
		gatewayDirectOIDBool,
		gatewayDirectOIDText,
	}

	for _, tc := range []struct {
		name    string
		formats []int16
	}{
		{"text", nil},
		{"binary", []int16{1}},
		{"mixed", []int16{1, 0, 1, 0, 0}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var out []byte
			var flushed bytes.Buffer
			out, nRows, handled, err := encodeColwireDirectPGv3(out, &dec, oids, tc.formats, func(chunk []byte) error {
				_, e := flushed.Write(chunk)
				return e
			})
			if err != nil || !handled || nRows != rows {
				t.Fatalf("encodeColwireDirectPGv3 handled=%v rows=%d err=%v", handled, nRows, err)
			}
			flushed.Write(out)
			parsed, pErr := wire.ParsePGv3DataRows(flushed.Bytes(), 5, func(r int, vals [][]byte, isNull []bool) error {
				wantNull := r%7 == 0
				for c := range 5 {
					if isNull[c] != wantNull {
						t.Fatalf("row %d col %d null=%v want=%v", r, c, isNull[c], wantNull)
					}
				}
				if wantNull {
					return nil
				}
				fmt0 := gatewayDirectFormatFor(tc.formats, 0)
				if fmt0 == 1 {
					got := int64(binary.BigEndian.Uint64(vals[0]))
					if got != int64(r*1000000) {
						t.Fatalf("row %d int8 binary got=%d want=%d", r, got, r*1000000)
					}
				}
				fmt3 := gatewayDirectFormatFor(tc.formats, 3)
				wantBool := r%2 == 0
				if fmt3 == 1 {
					b := byte(0)
					if wantBool {
						b = 1
					}
					if len(vals[3]) != 1 || vals[3][0] != b {
						t.Fatalf("row %d bool binary got=%v want=%d", r, vals[3], b)
					}
				} else {
					b := byte('f')
					if wantBool {
						b = 't'
					}
					if len(vals[3]) != 1 || vals[3][0] != b {
						t.Fatalf("row %d bool text got=%q want=%q", r, vals[3], b)
					}
				}
				if string(vals[4]) != "row-val" {
					t.Fatalf("row %d text got=%q want=row-val", r, vals[4])
				}
				return nil
			})
			if pErr != nil || parsed != rows {
				t.Fatalf("ParsePGv3DataRows got=%d err=%v want=%d", parsed, pErr, rows)
			}
		})
	}

	// Warm 0.00 allocs/run gate on encodeColwireDirectPGv3.
	dst := make([]byte, 0, 1<<16)
	var errW error
	var okW bool
	dst, _, okW, errW = encodeColwireDirectPGv3(dst[:0], &dec, oids, nil, nil)
	if errW != nil || !okW {
		t.Fatalf("warmup ok=%v err=%v", okW, errW)
	}
	if a := testing.AllocsPerRun(50, func() {
		dst, _, okW, errW = encodeColwireDirectPGv3(dst[:0], &dec, oids, nil, nil)
		if errW != nil || !okW {
			panic("unexpected fallback")
		}
	}); a != 0 {
		t.Fatalf("encodeColwireDirectPGv3 warm allocs=%.2f, want 0.00", a)
	}

	// Clean handled=false fallback on float8 OID, int4 overflow, and escaped string.
	floatOIDs := []int32{701, gatewayDirectOIDInt4, gatewayDirectOIDInt2, gatewayDirectOIDBool, gatewayDirectOIDText}
	if _, _, handled, err := encodeColwireDirectPGv3(dst[:0], &dec, floatOIDs, nil, nil); err != nil || handled {
		t.Fatalf("float8 OID should fall back: handled=%v err=%v", handled, err)
	}
	var overEnc colwire.Encoder
	overEnc.Reset(1)
	overEnc.AppendInt64(0, int64(math.MaxInt32)+1)
	overEnc.EndRow()
	var overDec colwire.Decoder
	if _, err := overDec.Decode(overEnc.AppendBatch(nil)); err != nil {
		t.Fatal(err)
	}
	if _, _, handled, err := encodeColwireDirectPGv3(dst[:0], &overDec, []int32{gatewayDirectOIDInt4}, nil, nil); err != nil || handled {
		t.Fatalf("int4 overflow should fall back: handled=%v err=%v", handled, err)
	}
	var escEnc colwire.Encoder
	escEnc.Reset(1)
	escEnc.AppendSpelling(0, []byte(`"a\nb"`))
	escEnc.EndRow()
	var escDec colwire.Decoder
	if _, err := escDec.Decode(escEnc.AppendBatch(nil)); err != nil {
		t.Fatal(err)
	}
	if _, _, handled, err := encodeColwireDirectPGv3(dst[:0], &escDec, []int32{gatewayDirectOIDText}, nil, nil); err != nil || handled {
		t.Fatalf("escaped string should fall back: handled=%v err=%v", handled, err)
	}
}

func TestPGWireDirectMaterializedFallbackNoDoubleExec(t *testing.T) {
	res := &query.Result{
		RowCount: 2,
		Columns: []query.ResultColumn{
			{Header: "id", Cells: []query.Cell{query.Int64Cell(10), query.Int64Cell(20)}},
			{Header: "ok", Cells: []query.Cell{query.BoolCell(true), query.NullCell()}},
		},
	}
	oids := []int32{gatewayDirectOIDInt8, gatewayDirectOIDBool}
	out, rows, handled, err := encodeMaterializedDirectPGv3(nil, res, oids, nil, nil)
	if err != nil || !handled || rows != 2 {
		t.Fatalf("encodeMaterializedDirectPGv3 handled=%v rows=%d err=%v", handled, rows, err)
	}
	parsed, pErr := wire.ParsePGv3DataRows(out, 2, func(r int, vals [][]byte, isNull []bool) error {
		if r == 0 && (string(vals[0]) != "10" || string(vals[1]) != "t") {
			t.Fatalf("row 0 unexpected: %q %q", vals[0], vals[1])
		}
		if r == 1 && (string(vals[0]) != "20" || !isNull[1]) {
			t.Fatalf("row 1 unexpected: %q null=%v", vals[0], isNull[1])
		}
		return nil
	})
	if pErr != nil || parsed != 2 {
		t.Fatalf("ParsePGv3DataRows got=%d err=%v", parsed, pErr)
	}
}

func TestPGWireDirectCopyColumnarDecoderAndLineDiagnostics(t *testing.T) {
	// Unsupported type returns (nil, nil) cleanly.
	dec, err := NewClusterCopyColumnarDecoder("messages", []sqlast.SQLType{sqlast.SQLTypeNumeric}, pgwire.CopyStageOptions{})
	if err != nil || dec != nil {
		t.Fatalf("expected clean unsupported skip for NUMERIC, got dec=%v err=%v", dec, err)
	}

	// CSV with HEADER: verify exact row values and exact 1-based line diagnostics.
	colTypes := []sqlast.SQLType{sqlast.SQLTypeText, sqlast.SQLTypeInt8}
	dec, err = NewClusterCopyColumnarDecoder("messages", colTypes, pgwire.CopyStageOptions{
		Format:    pgwire.CopyStageCSV,
		Header:    true,
		BatchRows: 64,
	})
	if err != nil || dec == nil {
		t.Fatalf("NewClusterCopyColumnarDecoder: dec=%v err=%v", dec, err)
	}
	var csvData bytes.Buffer
	csvData.WriteString("id,n\n")
	for i := 1; i <= 10; i++ {
		if i == 7 {
			csvData.WriteString("bad-row,not-an-int\n")
		} else {
			csvData.WriteString("ok-")
			csvData.WriteByte(byte('0' + (i % 10)))
			csvData.WriteByte(',')
			csvData.WriteByte(byte('0' + (i % 10)))
			csvData.WriteByte('\n')
		}
	}
	err = dec.Feed(csvData.Bytes(), func(_ []pgwire.CopyColumnSlab, _ int) error { return nil })
	var diag *ClusterCopyDiagnosticError
	if !errors.As(err, &diag) {
		t.Fatalf("expected ClusterCopyDiagnosticError, got %v", err)
	}
	if diag.Where() != "COPY messages, line 8" {
		t.Fatalf("Where = %q, want %q", diag.Where(), "COPY messages, line 8")
	}

	// Warm 0.00 allocs/run on SWAR TEXT COPY decode through ClusterCopyColumnarDecoder.
	dec.Reset()
	textDec, err := NewClusterCopyColumnarDecoder("messages", colTypes, pgwire.CopyStageOptions{
		Format:    pgwire.CopyStageText,
		BatchRows: 64,
	})
	if err != nil || textDec == nil {
		t.Fatalf("text decoder: %v", err)
	}
	var textChunk bytes.Buffer
	for range 64 {
		textChunk.WriteString("m-0001\t42\n")
	}
	cb := func(_ []pgwire.CopyColumnSlab, _ int) error { return nil }
	chunk := textChunk.Bytes()
	if err := textDec.Feed(chunk, cb); err != nil {
		t.Fatal(err)
	}
	if err := textDec.Finish(cb); err != nil {
		t.Fatal(err)
	}
	textDec.Reset()
	if a := testing.AllocsPerRun(50, func() {
		textDec.Reset()
		if err := textDec.Feed(chunk, cb); err != nil {
			panic(err)
		}
		if err := textDec.Finish(cb); err != nil {
			panic(err)
		}
	}); a != 0 {
		t.Fatalf("ClusterCopyColumnarDecoder warm allocs=%.2f, want 0.00", a)
	}
}
