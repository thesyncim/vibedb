package durable

import (
	"bytes"
	"encoding/json"
	"errors"
	"math"
	"testing"

	"github.com/thesyncim/vibedb/internal/alloctest"
)

func testTypedTupleSchema(t testing.TB) *TypedTupleSchema {
	t.Helper()
	schema, err := CompileTypedTupleSchema([]TypedColumnSpec{
		{Name: "id", Kind: TypedColInt64},
		{Name: "score", Kind: TypedColFloat64},
		{Name: "active", Kind: TypedColBool},
		{Name: "name", Kind: TypedColText},
		{Name: "ts", Kind: TypedColTimestamp},
		{Name: "uid", Kind: TypedColUUID},
		{Name: "note", Kind: TypedColText},
	})
	if err != nil {
		t.Fatal(err)
	}
	return schema
}

func testTypedTupleSampleValues() []TypedValue {
	return []TypedValue{
		{Kind: TypedColInt64, Int64: 9876543210123},
		{Kind: TypedColFloat64, Float: 42.75},
		{Kind: TypedColBool, Bool: true},
		{Kind: TypedColText, Text: []byte("alice-42")},
		{Kind: TypedColTimestamp, Int64: 1735000000123456789},
		{Kind: TypedColUUID, UUID: [16]byte{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16}},
		{Kind: TypedColText, Text: []byte("fast-path")},
	}
}

func TestTypedTupleRoundTripAndProjection(t *testing.T) {
	schema := testTypedTupleSchema(t)
	vals := testTypedTupleSampleValues()

	encoded, err := EncodeTypedTupleInto(nil, schema, vals)
	if err != nil {
		t.Fatal(err)
	}
	if err := ValidateTypedTuple(schema, encoded); err != nil {
		t.Fatalf("ValidateTypedTuple: %v", err)
	}
	decoded, err := DecodeTypedTupleInto(nil, schema, encoded)
	if err != nil {
		t.Fatal(err)
	}
	if len(decoded) != len(vals) {
		t.Fatalf("decoded len=%d want=%d", len(decoded), len(vals))
	}
	for i := range vals {
		g, w := decoded[i], vals[i]
		if g.Kind != w.Kind || g.Null != w.Null || g.Int64 != w.Int64 ||
			math.Float64bits(g.Float) != math.Float64bits(w.Float) ||
			g.Bool != w.Bool || g.UUID != w.UUID || !bytes.Equal(g.Text, w.Text) {
			t.Fatalf("col %d mismatch: got=%+v want=%+v", i, g, w)
		}
	}

	if id, isNull, err := ReadTypedInt64(schema, encoded, 0); err != nil || isNull || id != vals[0].Int64 {
		t.Fatalf("ReadTypedInt64 = (%d,%v,%v)", id, isNull, err)
	}
	if fl, isNull, err := ReadTypedFloat64(schema, encoded, 1); err != nil || isNull || fl != vals[1].Float {
		t.Fatalf("ReadTypedFloat64 = (%v,%v,%v)", fl, isNull, err)
	}
	if b, isNull, err := ReadTypedBool(schema, encoded, 2); err != nil || isNull || !b {
		t.Fatalf("ReadTypedBool = (%v,%v,%v)", b, isNull, err)
	}
	if txt, isNull, err := ReadTypedText(schema, encoded, 3); err != nil || isNull || !bytes.Equal(txt, vals[3].Text) {
		t.Fatalf("ReadTypedText(3) = (%q,%v,%v)", txt, isNull, err)
	}
	if ts, isNull, err := ReadTypedInt64(schema, encoded, 4); err != nil || isNull || ts != vals[4].Int64 {
		t.Fatalf("ReadTypedInt64(ts) = (%d,%v,%v)", ts, isNull, err)
	}
	if uid, isNull, err := ReadTypedUUID(schema, encoded, 5); err != nil || isNull || uid != vals[5].UUID {
		t.Fatalf("ReadTypedUUID = (%x,%v,%v)", uid, isNull, err)
	}
	if note, isNull, err := ReadTypedText(schema, encoded, 6); err != nil || isNull || !bytes.Equal(note, vals[6].Text) {
		t.Fatalf("ReadTypedText(6) = (%q,%v,%v)", note, isNull, err)
	}

	// Verify NULL handling across all kinds.
	allNull := make([]TypedValue, schema.ColumnCount())
	for i := range allNull {
		kind, _ := schema.ColumnKind(i)
		allNull[i] = TypedValue{Kind: kind, Null: true}
	}
	nullEnc, err := EncodeTypedTupleInto(nil, schema, allNull)
	if err != nil {
		t.Fatal(err)
	}
	nullDec, err := DecodeTypedTupleInto(decoded[:0], schema, nullEnc)
	if err != nil {
		t.Fatal(err)
	}
	for i, v := range nullDec {
		if !v.Null {
			t.Fatalf("col %d expected NULL, got %+v", i, v)
		}
	}
	if _, isNull, err := ReadTypedText(schema, nullEnc, 6); err != nil || !isNull {
		t.Fatalf("ReadTypedText NULL = (%v,%v)", isNull, err)
	}
}

func TestTypedTupleFailClosedValidation(t *testing.T) {
	schema := testTypedTupleSchema(t)
	encoded, err := EncodeTypedTupleInto(nil, schema, testTypedTupleSampleValues())
	if err != nil {
		t.Fatal(err)
	}

	// Truncated
	if err := ValidateTypedTuple(schema, encoded[:len(encoded)-1]); !errors.Is(err, ErrTypedTupleCorrupt) {
		t.Fatalf("truncated: %v", err)
	}
	// Trailing byte
	trailing := append(append([]byte(nil), encoded...), 0)
	if err := ValidateTypedTuple(schema, trailing); !errors.Is(err, ErrTypedTupleCorrupt) {
		t.Fatalf("trailing: %v", err)
	}
	// Bad magic
	badMagic := append([]byte(nil), encoded...)
	badMagic[0] = 'X'
	if err := ValidateTypedTuple(schema, badMagic); !errors.Is(err, ErrTypedTupleCorrupt) {
		t.Fatalf("bad magic: %v", err)
	}
	// Bad version
	badVer := append([]byte(nil), encoded...)
	badVer[4] = 9
	if err := ValidateTypedTuple(schema, badVer); !errors.Is(err, ErrTypedTupleCorrupt) {
		t.Fatalf("bad version: %v", err)
	}
	// Non-zero flags
	badFlags := append([]byte(nil), encoded...)
	badFlags[5] = 1
	if err := ValidateTypedTuple(schema, badFlags); !errors.Is(err, ErrTypedTupleCorrupt) {
		t.Fatalf("bad flags: %v", err)
	}
	// Non-zero unused NULL bitmap bit (colCount=7 -> bit 7 unused)
	badBmp := append([]byte(nil), encoded...)
	badBmp[typedTupleHeaderBytes] |= 0x80
	if err := ValidateTypedTuple(schema, badBmp); !errors.Is(err, ErrTypedTupleCorrupt) {
		t.Fatalf("bad bitmap: %v", err)
	}
	// Invalid bool byte
	badBool := append([]byte(nil), encoded...)
	badBool[schema.fixedStart+int(schema.cols[2].offset)] = 2
	if err := ValidateTypedTuple(schema, badBool); !errors.Is(err, ErrTypedTupleCorrupt) {
		t.Fatalf("bad bool: %v", err)
	}
	// Non-zero NULL fixed slot
	allNull := make([]TypedValue, schema.ColumnCount())
	for i := range allNull {
		kind, _ := schema.ColumnKind(i)
		allNull[i] = TypedValue{Kind: kind, Null: true}
	}
	nullEnc, err := EncodeTypedTupleInto(nil, schema, allNull)
	if err != nil {
		t.Fatal(err)
	}
	nullEnc[schema.fixedStart] = 1
	if err := ValidateTypedTuple(schema, nullEnc); !errors.Is(err, ErrTypedTupleCorrupt) {
		t.Fatalf("non-zero NULL slot: %v", err)
	}
	// Non-monotonic text offset
	badOff := append([]byte(nil), encoded...)
	badOff[schema.varOffStart] = 0xff
	if err := ValidateTypedTuple(schema, badOff); !errors.Is(err, ErrTypedTupleCorrupt) {
		t.Fatalf("bad text offset: %v", err)
	}
	// Type mismatch
	if _, _, err := ReadTypedInt64(schema, encoded, 3); !errors.Is(err, ErrTypedTupleType) {
		t.Fatalf("type mismatch: %v", err)
	}
}

func TestTypedTupleZeroAllocs(t *testing.T) {
	if raceDetectorEnabled {
		t.Skip("exact zero-alloc gates run without -race")
	}
	schema := testTypedTupleSchema(t)
	vals := testTypedTupleSampleValues()
	encBuf := make([]byte, 0, 128)
	decBuf := make([]TypedValue, 0, schema.ColumnCount())
	var err error
	encBuf, err = EncodeTypedTupleInto(encBuf[:0], schema, vals)
	if err != nil {
		t.Fatal(err)
	}

	if a := alloctest.PerRun(200, func() {
		encBuf, err = EncodeTypedTupleInto(encBuf[:0], schema, vals)
		if err != nil {
			t.Fatal(err)
		}
	}); a != 0 {
		t.Fatalf("EncodeTypedTupleInto allocs=%v want=0", a)
	}
	if a := alloctest.PerRun(200, func() {
		decBuf, err = DecodeTypedTupleInto(decBuf[:0], schema, encBuf)
		if err != nil {
			t.Fatal(err)
		}
	}); a != 0 {
		t.Fatalf("DecodeTypedTupleInto allocs=%v want=0", a)
	}
	if a := alloctest.PerRun(200, func() {
		if _, _, err := ReadTypedInt64(schema, encBuf, 0); err != nil {
			t.Fatal(err)
		}
		if _, _, err := ReadTypedText(schema, encBuf, 6); err != nil {
			t.Fatal(err)
		}
	}); a != 0 {
		t.Fatalf("ReadTyped* allocs=%v want=0", a)
	}
}

type benchJSONRow struct {
	ID     int64   `json:"id"`
	Score  float64 `json:"score"`
	Active bool    `json:"active"`
	Name   string  `json:"name"`
	TS     int64   `json:"ts"`
	UID    string  `json:"uid"`
	Note   string  `json:"note"`
}

func BenchmarkTypedTupleVRT1VsJSON(b *testing.B) {
	schema := testTypedTupleSchema(b)
	vals := testTypedTupleSampleValues()
	jrow := benchJSONRow{
		ID:     vals[0].Int64,
		Score:  vals[1].Float,
		Active: vals[2].Bool,
		Name:   string(vals[3].Text),
		TS:     vals[4].Int64,
		UID:    "01020304-0506-0708-090a-0b0c0d0e0f10",
		Note:   string(vals[6].Text),
	}
	encBuf := make([]byte, 0, 256)
	decBuf := make([]TypedValue, 0, schema.ColumnCount())
	var err error
	vrtBytes, err := EncodeTypedTupleInto(nil, schema, vals)
	if err != nil {
		b.Fatal(err)
	}
	jsonBytes, err := json.Marshal(jrow)
	if err != nil {
		b.Fatal(err)
	}

	b.Run("vrt1_encode", func(b *testing.B) {
		b.ReportMetric(float64(len(vrtBytes)), "encoded-B")
		b.ReportAllocs()
		for b.Loop() {
			encBuf, err = EncodeTypedTupleInto(encBuf[:0], schema, vals)
			if err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("json_encode", func(b *testing.B) {
		b.ReportMetric(float64(len(jsonBytes)), "encoded-B")
		b.ReportAllocs()
		for b.Loop() {
			if _, err := json.Marshal(jrow); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("vrt1_decode", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			decBuf, err = DecodeTypedTupleInto(decBuf[:0], schema, vrtBytes)
			if err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("json_decode", func(b *testing.B) {
		var out benchJSONRow
		b.ReportAllocs()
		for b.Loop() {
			if err := json.Unmarshal(jsonBytes, &out); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("vrt1_project_text", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			txt, isNull, err := ReadTypedText(schema, vrtBytes, 6)
			if err != nil || isNull || len(txt) == 0 {
				b.Fatalf("project = (%q,%v,%v)", txt, isNull, err)
			}
		}
	})
	b.Run("json_project_text", func(b *testing.B) {
		var out struct {
			Note string `json:"note"`
		}
		b.ReportAllocs()
		for b.Loop() {
			if err := json.Unmarshal(jsonBytes, &out); err != nil || len(out.Note) == 0 {
				b.Fatalf("project = (%q,%v)", out.Note, err)
			}
		}
	})
}

func TestTypedTuplesToCompactVRS1StripeBridge(t *testing.T) {
	schema := testTypedTupleSchema(t)
	const rows = 64
	tuples := make([][]byte, rows)
	for r := range rows {
		vals := testTypedTupleSampleValues()
		vals[0].Int64 = int64(1000 + r)
		vals[1].Float = float64(r) * 0.5
		vals[2].Bool = r%2 == 0
		vals[4].Int64 = 1735000000_000_000_000 + int64(r)*1000
		if r%9 == 0 {
			vals[3].Null = true
		}
		enc, err := EncodeTypedTupleInto(nil, schema, vals)
		if err != nil {
			t.Fatal(err)
		}
		tuples[r] = enc
	}
	var scratch TypedTupleStripeScratch
	stripeBytes, err := EncodeTypedTuplesToStripeInto(nil, schema, tuples, &scratch)
	if err != nil {
		t.Fatal(err)
	}
	stripe, err := OpenTypedTupleStripe(stripeBytes, schema)
	if err != nil {
		t.Fatal(err)
	}
	if stripe.RowCount() != rows {
		t.Fatalf("rows=%d want=%d", stripe.RowCount(), rows)
	}
	ids, _, err := stripe.ProjectInt64ColumnInto(nil, nil, 0)
	if err != nil {
		t.Fatal(err)
	}
	for r := range rows {
		if ids[r] != int64(1000+r) {
			t.Fatalf("row %d id=%d want=%d", r, ids[r], 1000+r)
		}
	}
	if !raceDetectorEnabled {
		buf := make([]byte, 0, len(stripeBytes)*2)
		if a := alloctest.PerRun(50, func() {
			buf, err = EncodeTypedTuplesToStripeInto(buf[:0], schema, tuples, &scratch)
			if err != nil {
				t.Fatal(err)
			}
		}); a != 0 {
			t.Fatalf("EncodeTypedTuplesToStripeInto allocs=%v want=0", a)
		}
	}
}
