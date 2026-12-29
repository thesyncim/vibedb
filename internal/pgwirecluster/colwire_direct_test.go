package pgwirecluster

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"github.com/thesyncim/vibedb/pgwire"
	"math"
	"testing"

	"github.com/thesyncim/vibedb/internal/colwire"
	"github.com/thesyncim/vibedb/internal/pginput"
	"github.com/thesyncim/vibedb/query"
)

type cwFixture struct {
	name    string
	cols    []column
	formats []int16
	wire    []byte
}

func encodeFixtureBatch(t testing.TB, cols []column, rows int, fn func(enc *colwire.Encoder, r int)) []byte {
	t.Helper()
	enc := colwire.NewEncoder(len(cols), colwire.Options{Shred: true})
	for r := range rows {
		fn(enc, r)
		enc.EndRow()
	}
	return enc.AppendBatch(nil)
}

func buildPGDirectFixtures(t testing.TB, rows int) []cwFixture {
	t.Helper()
	statuses := [][]byte{[]byte(`"ok"`), []byte(`"slow"`), []byte(`"error"`), []byte(`"queued"`)}
	regions := [][]byte{[]byte(`"us-east-1"`), []byte(`"us-west-2"`), []byte(`"eu-west-1"`)}
	tsVals := [][]byte{[]byte(`"2026-12-22T12:34:56.789Z"`), []byte(`"2026-12-22T13:00:00Z"`)}
	return []cwFixture{
		{
			name:    "int",
			cols:    []column{{name: "id", typ: typeInt8}, {name: "n", typ: typeInt4}, {name: "s", typ: typeInt2}},
			formats: []int16{formatText, formatText, formatText},
			wire: encodeFixtureBatch(t, []column{{}, {}, {}}, rows, func(enc *colwire.Encoder, r int) {
				enc.AppendCell(0, query.Int64Cell(int64(r)*17-100))
				enc.AppendCell(1, query.Int64Cell(int64(r%10000)))
				enc.AppendCell(2, query.Int64Cell(int64(r%100)))
			}),
		},
		{
			name:    "int_binary",
			cols:    []column{{name: "id", typ: typeInt8}, {name: "n", typ: typeInt4}, {name: "s", typ: typeInt2}},
			formats: []int16{formatBinary, formatBinary, formatBinary},
			wire: encodeFixtureBatch(t, []column{{}, {}, {}}, rows, func(enc *colwire.Encoder, r int) {
				enc.AppendCell(0, query.Int64Cell(int64(r)*17-100))
				enc.AppendCell(1, query.Int64Cell(int64(r%10000)))
				enc.AppendCell(2, query.Int64Cell(int64(r%100)))
			}),
		},
		{
			name: "mixed",
			cols: []column{
				{name: "id", typ: typeInt8},
				{name: "ok", typ: typeBool},
				{name: "status", typ: typeText},
				{name: "price", typ: typeNumeric},
				{name: "opt", typ: typeInt8},
			},
			formats: []int16{formatText, formatText, formatText, formatText, formatText},
			wire: encodeFixtureBatch(t, []column{{}, {}, {}, {}, {}}, rows, func(enc *colwire.Encoder, r int) {
				enc.AppendCell(0, query.Int64Cell(int64(r)))
				if r%2 == 1 {
					enc.AppendCell(1, query.NullCell())
				} else {
					enc.AppendSpelling(1, []byte("true"))
				}
				enc.AppendCell(2, query.QuotedStringCell(statuses[r%len(statuses)]))
				enc.AppendSpelling(3, fmt.Appendf(nil, "%d.%02d", r+1, r%100))
				if r%3 == 0 {
					enc.AppendCell(4, query.NullCell())
				} else {
					enc.AppendCell(4, query.Int64Cell(int64(r*3)))
				}
			}),
		},
		{
			name:    "json_shapes",
			cols:    []column{{name: "doc", typ: typeJSON}},
			formats: []int16{formatText},
			wire: encodeFixtureBatch(t, []column{{}}, rows, func(enc *colwire.Encoder, r int) {
				enc.AppendSpelling(0, fmt.Appendf(nil, `{"id":%d,"ok":%t,"status":%s,"region":%s}`,
					r, r%2 == 0, statuses[r%len(statuses)], regions[r%len(regions)]))
			}),
		},
		{
			name:    "jsonb_binary_shapes",
			cols:    []column{{name: "doc", typ: typeJSONB}},
			formats: []int16{formatBinary},
			wire: encodeFixtureBatch(t, []column{{}}, rows, func(enc *colwire.Encoder, r int) {
				enc.AppendSpelling(0, fmt.Appendf(nil, `{"id":%d,"ok":%t,"status":%s,"region":%s}`,
					r, r%2 == 0, statuses[r%len(statuses)], regions[r%len(regions)]))
			}),
		},
		{
			name:    "count",
			cols:    []column{{name: "count", typ: typeInt8}},
			formats: []int16{formatText},
			wire: encodeFixtureBatch(t, []column{{}}, rows, func(enc *colwire.Encoder, r int) {
				enc.AppendCell(0, query.Int64Cell(int64(42+r)))
			}),
		},
		{
			name:    "timestamp",
			cols:    []column{{name: "ts", typ: typeTimestamptz}},
			formats: []int16{formatText},
			wire: encodeFixtureBatch(t, []column{{}}, rows, func(enc *colwire.Encoder, r int) {
				enc.AppendCell(0, query.QuotedStringCell(tsVals[r%len(tsVals)]))
			}),
		},
		{
			name:    "timestamp_binary",
			cols:    []column{{name: "ts", typ: typeTimestamptz}},
			formats: []int16{formatBinary},
			wire: encodeFixtureBatch(t, []column{{}}, rows, func(enc *colwire.Encoder, r int) {
				enc.AppendCell(0, query.QuotedStringCell(tsVals[r%len(tsVals)]))
			}),
		},
		{
			name:    "two_strings",
			cols:    []column{{name: "status", typ: typeText}, {name: "region", typ: typeText}},
			formats: []int16{formatText, formatText},
			wire: encodeFixtureBatch(t, []column{{}, {}}, rows, func(enc *colwire.Encoder, r int) {
				enc.AppendCell(0, query.QuotedStringCell(statuses[r%len(statuses)]))
				enc.AppendCell(1, query.QuotedStringCell(regions[r%len(regions)]))
			}),
		},
		{
			name: "all_types_text",
			cols: []column{
				{name: "i2", typ: typeInt2},
				{name: "i4", typ: typeInt4},
				{name: "i8", typ: typeInt8},
				{name: "b", typ: typeBool},
				{name: "f8", typ: typeFloat8},
				{name: "u", typ: typeUUID},
				{name: "d", typ: typeDate},
				{name: "ts", typ: typeTimestamp},
				{name: "tsz", typ: typeTimestamptz},
				{name: "txt", typ: typeText},
				{name: "vc", typ: typeVarchar},
				{name: "nm", typ: typeName},
				{name: "bp", typ: typeBPChar},
				{name: "jb", typ: typeJSONB},
			},
			formats: nil, // PGv3 rule: 0 codes = all text
			wire:    buildAllTypesWire(t, rows),
		},
		{
			name: "all_types_binary",
			cols: []column{
				{name: "i2", typ: typeInt2},
				{name: "i4", typ: typeInt4},
				{name: "i8", typ: typeInt8},
				{name: "b", typ: typeBool},
				{name: "f8", typ: typeFloat8},
				{name: "u", typ: typeUUID},
				{name: "d", typ: typeDate},
				{name: "ts", typ: typeTimestamp},
				{name: "tsz", typ: typeTimestamptz},
				{name: "txt", typ: typeText},
				{name: "vc", typ: typeVarchar},
				{name: "nm", typ: typeName},
				{name: "bp", typ: typeBPChar},
				{name: "jb", typ: typeJSONB},
			},
			formats: []int16{formatBinary}, // PGv3 rule: 1 code = all binary
			wire:    buildAllTypesWire(t, rows),
		},
		{
			name: "all_types_mixed_fmt",
			cols: []column{
				{name: "i2", typ: typeInt2},
				{name: "i4", typ: typeInt4},
				{name: "i8", typ: typeInt8},
				{name: "b", typ: typeBool},
				{name: "f8", typ: typeFloat8},
				{name: "u", typ: typeUUID},
				{name: "d", typ: typeDate},
				{name: "ts", typ: typeTimestamp},
				{name: "tsz", typ: typeTimestamptz},
				{name: "txt", typ: typeText},
				{name: "vc", typ: typeVarchar},
				{name: "nm", typ: typeName},
				{name: "bp", typ: typeBPChar},
				{name: "jb", typ: typeJSONB},
			},
			formats: []int16{
				formatBinary, formatText, formatBinary, formatBinary,
				formatBinary, formatBinary, formatBinary, formatText,
				formatBinary, formatText, formatBinary, formatText,
				formatBinary, formatBinary,
			}, // PGv3 rule: N codes = per-column
			wire: buildAllTypesWire(t, rows),
		},
		{
			name:    "multi_json_text",
			cols:    []column{{name: "doc", typ: typeJSON}},
			formats: []int16{formatText},
			wire:    buildMultiShapeJSONWire(t, rows),
		},
		{
			name:    "multi_jsonb_binary",
			cols:    []column{{name: "doc", typ: typeJSONB}},
			formats: []int16{formatBinary},
			wire:    buildMultiShapeJSONWire(t, rows),
		},
		{
			name:    "nested_array_json_text",
			cols:    []column{{name: "doc", typ: typeJSON}},
			formats: []int16{formatText},
			wire:    buildNestedArrayJSONWire(t, rows),
		},
		{
			name:    "nested_array_jsonb_binary",
			cols:    []column{{name: "doc", typ: typeJSONB}},
			formats: []int16{formatBinary},
			wire:    buildNestedArrayJSONWire(t, rows),
		},
		{
			name:    "escaped_text",
			cols:    []column{{name: "msg", typ: typeText}},
			formats: []int16{formatText},
			wire:    buildEscapedTextWire(t, rows, false),
		},
		{
			name:    "escaped_text_mixed_null",
			cols:    []column{{name: "msg", typ: typeText}},
			formats: []int16{formatText},
			wire:    buildEscapedTextWire(t, rows, true),
		},
		{
			name:    "float8_decimal_binary",
			cols:    []column{{name: "f", typ: typeFloat8}},
			formats: []int16{formatBinary},
			wire: encodeFixtureBatch(t, []column{{}}, rows, func(enc *colwire.Encoder, r int) {
				enc.AppendSpelling(0, fmt.Appendf(nil, "%d.%04d", r-50, (r*37)%10000))
			}),
		},
	}
}

func buildAllTypesWire(t testing.TB, rows int) []byte {
	t.Helper()
	uuids := [][]byte{
		[]byte(`"550e8400-e29b-41d4-a716-446655440000"`),
		[]byte(`"00000000-0000-0000-0000-000000000000"`),
		[]byte(`"6ba7b810-9dad-11d1-80b4-00c04fd430c8"`),
	}
	dates := [][]byte{
		[]byte(`"2026-12-22"`),
		[]byte(`"2000-01-01"`), // PG epoch 0
		[]byte(`"1999-12-31"`), // negative -1
		[]byte(`"1970-01-01"`), // negative -10957
	}
	tsVals := [][]byte{
		[]byte(`"2026-12-22T12:34:56.789Z"`),
		[]byte(`"2000-01-01T00:00:00Z"`),        // PG epoch 0
		[]byte(`"1999-12-31T23:59:59.999999Z"`), // negative -1 µs
		[]byte(`"1970-01-01T00:00:00Z"`),
	}
	texts := [][]byte{[]byte(`"ok"`), []byte(`""`), []byte(`"hello-world"`), []byte(`"café"`)}
	return encodeFixtureBatch(t, make([]column, 14), rows, func(enc *colwire.Encoder, r int) {
		enc.AppendCell(0, query.Int64Cell(int64((r%200)-100)))
		enc.AppendCell(1, query.Int64Cell(int64(r*13-5000)))
		enc.AppendCell(2, query.Int64Cell(int64(r)*1000003-999))
		if r%2 == 0 {
			enc.AppendSpelling(3, []byte("true"))
		} else {
			enc.AppendSpelling(3, []byte("false"))
		}
		switch r % 4 {
		case 0:
			enc.AppendSpelling(4, fmt.Appendf(nil, "%d.%02d", r+1, r%100))
		case 1:
			enc.AppendSpelling(4, []byte("-0.0"))
		case 2:
			enc.AppendSpelling(4, []byte("1.25e3"))
		default:
			enc.AppendCell(4, query.NullCell())
		}
		if r%5 == 0 {
			enc.AppendCell(5, query.NullCell())
		} else {
			enc.AppendCell(5, query.QuotedStringCell(uuids[r%len(uuids)]))
		}
		enc.AppendCell(6, query.QuotedStringCell(dates[r%len(dates)]))
		enc.AppendCell(7, query.QuotedStringCell(tsVals[r%len(tsVals)]))
		enc.AppendCell(8, query.QuotedStringCell(tsVals[r%len(tsVals)]))
		enc.AppendCell(9, query.QuotedStringCell(texts[r%len(texts)]))
		enc.AppendCell(10, query.QuotedStringCell(texts[(r+1)%len(texts)]))
		enc.AppendCell(11, query.QuotedStringCell(texts[(r+2)%len(texts)]))
		enc.AppendCell(12, query.QuotedStringCell(texts[(r+3)%len(texts)]))
		enc.AppendSpelling(13, fmt.Appendf(nil, `{"id":%d,"ok":%t}`, r, r%2 == 0))
	})
}

func buildMultiShapeJSONWire(t testing.TB, rows int) []byte {
	t.Helper()
	statuses := [][]byte{[]byte(`"ok"`), []byte(`"slow"`), []byte(`"error"`)}
	return encodeFixtureBatch(t, []column{{}}, rows, func(enc *colwire.Encoder, r int) {
		switch r % 3 {
		case 0:
			enc.AppendSpelling(0, fmt.Appendf(nil, `{"id":%d,"status":%s}`, r, statuses[r%len(statuses)]))
		case 1:
			enc.AppendSpelling(0, fmt.Appendf(nil, `{"id":%d,"ok":%t,"score":%d.%02d}`, r, r%2 == 0, r+1, r%100))
		default:
			enc.AppendSpelling(0, fmt.Appendf(nil, `{"id":%d,"status":%s,"region":"us-east-1"}`, r, statuses[r%len(statuses)]))
		}
	})
}

func buildNestedArrayJSONWire(t testing.TB, rows int) []byte {
	t.Helper()
	return encodeFixtureBatch(t, []column{{}}, rows, func(enc *colwire.Encoder, r int) {
		switch r % 4 {
		case 0:
			enc.AppendSpelling(0, fmt.Appendf(nil, `{"id":%d,"tags":["a","b"]}`, r))
		case 1:
			enc.AppendSpelling(0, fmt.Appendf(nil, `[%d,%d,true]`, r, r+1))
		case 2:
			enc.AppendCell(0, query.NullCell())
		default:
			enc.AppendSpelling(0, fmt.Appendf(nil, `{"id":%d,"meta":{"k":"v"}}`, r))
		}
	})
}

func buildEscapedTextWire(t testing.TB, rows int, mixPlainAndNull bool) []byte {
	t.Helper()
	escaped := [][]byte{
		[]byte(`"line1\nline2\t\"quoted\"\\end"`),
		[]byte(`"slash\/bell\bform\fcr\r"`),
		[]byte(`"unicode \u0041 rocket \uD83D\uDE80"`),
		[]byte(`"plain prefix before one escaped \n at the end"`),
	}
	return encodeFixtureBatch(t, []column{{}}, rows, func(enc *colwire.Encoder, r int) {
		if mixPlainAndNull {
			switch r % 3 {
			case 0:
				enc.AppendCell(0, query.NullCell())
				return
			case 1:
				enc.AppendCell(0, query.QuotedStringCell([]byte(`"plain-ascii"`)))
				return
			}
		}
		enc.AppendSpelling(0, escaped[r%len(escaped)])
	})
}

func encodeViaRowEncoder(t testing.TB, dec *colwire.Decoder, enc *pgwire.CellRowEncoder, dst []byte, cols []column, formats []int16) []byte {
	t.Helper()
	enc.Reset(directCols(cols), formats)
	defer enc.Release()
	for c := range cols {
		cells, err := dec.Column(c)
		if err != nil {
			t.Fatal(err)
		}
		enc.SetColumn(c, cells)
	}
	for r := range dec.Rows() {
		var err error
		if dst, err = enc.AppendRow(dst, r); err != nil {
			t.Fatal(err)
		}
	}
	return dst
}

func TestColwireDirectMatchesRowEncoder(t *testing.T) {
	var dec colwire.Decoder
	var cw ColwireDataRowWriter
	var re pgwire.CellRowEncoder
	var got, want []byte

	for _, rows := range []int{1, 32, 257} {
		for _, fx := range buildPGDirectFixtures(t, rows) {
			t.Run(fmt.Sprintf("%s/rows=%d", fx.name, rows), func(t *testing.T) {
				if _, err := dec.Decode(fx.wire); err != nil {
					t.Fatal(err)
				}
				var err error
				got, err = cw.AppendBatch(got[:0], &dec, directCols(fx.cols), fx.formats)
				if err != nil {
					t.Fatalf("direct: %v", err)
				}
				want = encodeViaRowEncoder(t, &dec, &re, want[:0], fx.cols, fx.formats)
				if !bytes.Equal(got, want) {
					t.Fatalf("DataRow bytes differ:\n got (%d B): %q\nwant (%d B): %q", len(got), got, len(want), want)
				}
			})
		}
	}

	// Verify mid-batch fallback (exponent numeric at row 5) matches pgwire.CellRowEncoder
	// byte-for-byte with zero duplicate rows.
	t.Run("mid_batch_exponent_fallback", func(t *testing.T) {
		cols := []column{{name: "id", typ: typeInt8}, {name: "n", typ: typeNumeric}}
		formats := []int16{formatText, formatText}
		wire := encodeFixtureBatch(t, cols, 12, func(enc *colwire.Encoder, r int) {
			enc.AppendCell(0, query.Int64Cell(int64(r)))
			if r == 5 {
				enc.AppendSpelling(1, []byte(`1.25e3`))
			} else {
				enc.AppendSpelling(1, []byte(`42.50`))
			}
		})
		if _, err := dec.Decode(wire); err != nil {
			t.Fatal(err)
		}
		var err error
		got, err = cw.AppendBatch(got[:0], &dec, directCols(cols), formats)
		if err != nil {
			t.Fatal(err)
		}
		want = encodeViaRowEncoder(t, &dec, &re, want[:0], cols, formats)
		if !bytes.Equal(got, want) {
			t.Fatalf("mid-batch fallback mismatch:\n got (%d B): %q\nwant (%d B): %q", len(got), got, len(want), want)
		}
	})

	// Verify eliminated fallback paths stay strictly on direct modes (never cwModeFallback).
	t.Run("direct_modes_no_fallback", func(t *testing.T) {
		for _, fx := range buildPGDirectFixtures(t, 64) {
			if _, err := dec.Decode(fx.wire); err != nil {
				t.Fatal(err)
			}
			if !cw.planBatch(&dec, directCols(fx.cols), fx.formats) {
				t.Fatalf("%s fell back in planBatch; modes=%v", fx.name, cw.plans)
			}
			switch fx.name {
			case "multi_json_text", "multi_jsonb_binary":
				if cw.plans[0].mode != cwModeMultiFlatJSON {
					t.Fatalf("%s mode = %v, want cwModeMultiFlatJSON", fx.name, cw.plans[0].mode)
				}
			case "escaped_text":
				if cw.plans[0].mode != cwModeUniformSpelled {
					t.Fatalf("%s mode = %v, want cwModeUniformSpelled", fx.name, cw.plans[0].mode)
				}
			case "float8_decimal_binary":
				if cw.plans[0].mode != cwModeUniformDecimal {
					t.Fatalf("%s mode = %v, want cwModeUniformDecimal", fx.name, cw.plans[0].mode)
				}
			case "nested_array_json_text", "nested_array_jsonb_binary":
				if cw.plans[0].mode != cwModeMixed {
					t.Fatalf("%s mode = %v, want cwModeMixed (direct JSON)", fx.name, cw.plans[0].mode)
				}
			}
		}
	})

	// Spot-check PGv3 binary wire encodings for epoch/negative/IEEE-754 edge values.
	t.Run("binary_spec_spot_checks", func(t *testing.T) {
		cols := []column{
			{name: "d", typ: typeDate},
			{name: "ts", typ: typeTimestamptz},
			{name: "f", typ: typeFloat8},
			{name: "jb", typ: typeJSONB},
		}
		formats := []int16{formatBinary}
		wire := encodeFixtureBatch(t, cols, 2, func(enc *colwire.Encoder, r int) {
			if r == 0 {
				enc.AppendCell(0, query.QuotedStringCell([]byte(`"1999-12-31"`)))
				enc.AppendCell(1, query.QuotedStringCell([]byte(`"1999-12-31T23:59:59.999999Z"`)))
				enc.AppendSpelling(2, []byte("-0.0"))
				enc.AppendSpelling(3, []byte(`{"a":1}`))
			} else {
				enc.AppendCell(0, query.QuotedStringCell([]byte(`"2000-01-01"`)))
				enc.AppendCell(1, query.QuotedStringCell([]byte(`"2000-01-01T00:00:00Z"`)))
				enc.AppendCell(2, query.NullCell())
				enc.AppendCell(3, query.NullCell())
			}
		})
		if _, err := dec.Decode(wire); err != nil {
			t.Fatal(err)
		}
		var err error
		got, err = cw.AppendBatch(got[:0], &dec, directCols(cols), formats)
		if err != nil {
			t.Fatal(err)
		}
		// Row 0 layout: 'D' (1) + len (4) + ncols (2) +
		//   date (4+4) + ts (4+8) + float8 (4+8) + jsonb (4+1+7)
		if got[0] != msgDataRow || binary.BigEndian.Uint16(got[5:7]) != 4 {
			t.Fatalf("unexpected header: %x", got[:7])
		}
		if d := int32(binary.BigEndian.Uint32(got[11:15])); d != -1 {
			t.Fatalf("1999-12-31 date days = %d, want -1", d)
		}
		if us := int64(binary.BigEndian.Uint64(got[19:27])); us != -1 {
			t.Fatalf("1999-12-31T23:59:59.999999Z micros = %d, want -1", us)
		}
		if bits := binary.BigEndian.Uint64(got[31:39]); bits != math.Float64bits(math.Copysign(0, -1)) {
			t.Fatalf("-0.0 bits = %016x, want %016x", bits, math.Float64bits(math.Copysign(0, -1)))
		}
		if got[43] != 1 || string(got[44:51]) != `{"a":1}` {
			t.Fatalf("jsonb payload = %x %q", got[43], got[44:51])
		}
		// Row 1 NULLs have length -1 (0xffffffff).
		r1 := 51
		if int32(binary.BigEndian.Uint32(got[r1+11:r1+15])) != 0 {
			t.Fatalf("2000-01-01 date days != 0")
		}
		if int64(binary.BigEndian.Uint64(got[r1+19:r1+27])) != 0 {
			t.Fatalf("2000-01-01T00:00:00Z micros != 0")
		}
		if int32(binary.BigEndian.Uint32(got[r1+27:r1+31])) != -1 || int32(binary.BigEndian.Uint32(got[r1+31:r1+35])) != -1 {
			t.Fatalf("expected NULL (-1) markers on row 1")
		}
	})

	// Check appendDirectRaw float8 text/binary parity for NaN/Inf/-Inf/-0.0.
	t.Run("float8_special_values", func(t *testing.T) {
		specials := []struct {
			raw string
			val float64
		}{
			{"-0.0", math.Copysign(0, -1)},
			{"NaN", math.NaN()},
			{"Infinity", math.Inf(1)},
			{"-Infinity", math.Inf(-1)},
		}
		for _, sp := range specials {
			if sp.raw[0] != '-' && (sp.raw[0] < '0' || sp.raw[0] > '9') {
				continue // non-JSON tokens are rejected by query.ParseJSONCellInto
			}
			gotTxt, err := appendDirectRaw(nil, []byte(sp.raw), pgwire.OpFloat8, 128)
			if err != nil {
				t.Fatalf("%s text: %v", sp.raw, err)
			}
			wantTxt := pginput.AppendFloat8(nil, sp.val)
			if !bytes.Equal(gotTxt[4:], wantTxt) {
				t.Fatalf("%s text = %q, want %q", sp.raw, gotTxt[4:], wantTxt)
			}
			gotBin, err := appendDirectRaw(nil, []byte(sp.raw), pgwire.OpFloat8Binary, 128)
			if err != nil {
				t.Fatalf("%s bin: %v", sp.raw, err)
			}
			if binary.BigEndian.Uint64(gotBin[4:12]) != math.Float64bits(sp.val) {
				t.Fatalf("%s bin bits mismatch", sp.raw)
			}
		}
	})

	// Verify nested/array-only uniform JSON takes cwModeDirectJSON.
	t.Run("uniform_array_direct_json", func(t *testing.T) {
		cols := []column{{name: "arr", typ: typeJSONB}}
		formats := []int16{formatBinary}
		wire := encodeFixtureBatch(t, cols, 16, func(enc *colwire.Encoder, r int) {
			enc.AppendSpelling(0, fmt.Appendf(nil, `[%d,"x",true]`, r))
		})
		if _, err := dec.Decode(wire); err != nil {
			t.Fatal(err)
		}
		if !cw.planBatch(&dec, directCols(cols), formats) || cw.plans[0].mode != cwModeDirectJSON {
			t.Fatalf("uniform array mode = %v, want cwModeDirectJSON", cw.plans[0].mode)
		}
		var err error
		got, err = cw.AppendBatch(got[:0], &dec, directCols(cols), formats)
		if err != nil {
			t.Fatal(err)
		}
		want = encodeViaRowEncoder(t, &dec, &re, want[:0], cols, formats)
		if !bytes.Equal(got, want) {
			t.Fatalf("uniform array mismatch:\n got: %q\nwant: %q", got, want)
		}
	})
}

func TestColwireDirectZeroAllocs(t *testing.T) {
	var dec colwire.Decoder
	var cw ColwireDataRowWriter
	dst := make([]byte, 0, 256<<10)
	for _, fx := range buildPGDirectFixtures(t, 128) {
		t.Run(fx.name, func(t *testing.T) {
			if _, err := dec.Decode(fx.wire); err != nil {
				t.Fatal(err)
			}
			dcols := directCols(fx.cols)
			var err error
			if dst, err = cw.AppendBatch(dst[:0], &dec, dcols, fx.formats); err != nil {
				t.Fatal(err)
			}
			allocs := testing.AllocsPerRun(100, func() {
				if _, err := dec.Decode(fx.wire); err != nil {
					t.Fatal(err)
				}
				dst, err = cw.AppendBatch(dst[:0], &dec, dcols, fx.formats)
				if err != nil {
					t.Fatal(err)
				}
			})
			if allocs != 0 {
				t.Fatalf("%s warm decode+AppendBatch allocs = %v, want 0", fx.name, allocs)
			}
		})
	}
}

func BenchmarkColwireToPGWire(b *testing.B) {
	for _, rows := range []int{1, 32, 1024, 4096} {
		for _, fx := range buildPGDirectFixtures(b, rows) {
			switch fx.name {
			case "int", "int_binary", "mixed", "json_shapes", "jsonb_binary_shapes",
				"all_types_text", "all_types_binary", "all_types_mixed_fmt",
				"multi_json_text", "multi_jsonb_binary",
				"nested_array_json_text", "nested_array_jsonb_binary",
				"escaped_text", "escaped_text_mixed_null",
				"float8_decimal_binary", "timestamp", "timestamp_binary",
				"count", "two_strings":
			default:
				continue
			}
			b.Run(fmt.Sprintf("%s/rows=%d/before", fx.name, rows), func(b *testing.B) {
				var dec colwire.Decoder
				var re pgwire.CellRowEncoder
				dst := make([]byte, 0, 2<<20)
				if _, err := dec.Decode(fx.wire); err != nil {
					b.Fatal(err)
				}
				dst = encodeViaRowEncoder(b, &dec, &re, dst[:0], fx.cols, fx.formats)
				wireBytes := len(dst)
				b.ReportAllocs()
				b.ResetTimer()
				for range b.N {
					if _, err := dec.Decode(fx.wire); err != nil {
						b.Fatal(err)
					}
					dst = encodeViaRowEncoder(b, &dec, &re, dst[:0], fx.cols, fx.formats)
				}
				b.StopTimer()
				b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*rows), "ns/row")
				b.ReportMetric(float64(wireBytes)/float64(rows), "wireB/row")
			})
			b.Run(fmt.Sprintf("%s/rows=%d/after", fx.name, rows), func(b *testing.B) {
				var dec colwire.Decoder
				var cw ColwireDataRowWriter
				dst := make([]byte, 0, 2<<20)
				if _, err := dec.Decode(fx.wire); err != nil {
					b.Fatal(err)
				}
				var err error
				dst, err = cw.AppendBatch(dst[:0], &dec, directCols(fx.cols), fx.formats)
				if err != nil {
					b.Fatal(err)
				}
				wireBytes := len(dst)
				b.ReportAllocs()
				b.ResetTimer()
				for range b.N {
					if _, err := dec.Decode(fx.wire); err != nil {
						b.Fatal(err)
					}
					dst, err = cw.AppendBatch(dst[:0], &dec, directCols(fx.cols), fx.formats)
					if err != nil {
						b.Fatal(err)
					}
				}
				b.StopTimer()
				b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*rows), "ns/row")
				b.ReportMetric(float64(wireBytes)/float64(rows), "wireB/row")
			})
		}
	}
}
