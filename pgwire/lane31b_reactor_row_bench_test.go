package pgwire

import (
	"bytes"
	"io"
	"testing"

	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/query"
)

func TestLane31BReactorRingPeekPair(t *testing.T) {
	var r reactorRing
	if a, b := r.PeekPair(); a != nil || b != nil {
		t.Fatalf("empty ring PeekPair = (%q, %q)", a, b)
	}
	r.Write(bytes.Repeat([]byte{'a'}, defaultReactorRingCap-10))
	r.Discard(defaultReactorRingCap - 20)
	r.Write([]byte("WRAP-PAYLOAD-1234567890"))
	a, b := r.PeekPair()
	if len(a) != 20 || len(b) != 13 {
		t.Fatalf("PeekPair lens = (%d, %d), want (20, 13)", len(a), len(b))
	}
	if got := append(append([]byte(nil), a...), b...); !bytes.HasSuffix(got, []byte("WRAP-PAYLOAD-1234567890")) {
		t.Fatalf("PeekPair concat = %q", got)
	}
}

func TestLane31BColwireJSONBBinInt(t *testing.T) {
	cases := []int64{0, 1, 9, 10, 99, 100, -1, -42, -9223372036854775808, 9223372036854775807}
	for _, v := range cases {
		got, err := appendDirectInt(make([]byte, 0, 32), v, opJSONBBinary)
		if err != nil {
			t.Fatalf("v=%d err=%v", v, err)
		}
		// Compare against reference: appendIntField + shift for version byte 0x01.
		ref := appendIntField(make([]byte, 0, 32), v)
		ref = append(ref, 0)
		copy(ref[5:], ref[4:len(ref)-1])
		ref[4] = 1
		ref[3]++
		if !bytes.Equal(got, ref) {
			t.Fatalf("v=%d got=%x want=%x", v, got, ref)
		}
	}
}

func TestLane31BRowEncoderFixedBinParity(t *testing.T) {
	const rows = 64
	cols := []column{
		{typ: columnType{oid: oidInt8}},
		{typ: columnType{oid: oidInt4}},
		{typ: columnType{oid: oidInt2}},
		{typ: columnType{oid: oidFloat8}},
		{typ: columnType{oid: oidBool}},
	}
	fmts := []int16{formatBinary}
	var enc rowEncoder
	enc.reset(cols, fmts)
	for c := range cols {
		enc.cols[c].cells = make([]query.Cell, rows)
	}
	for r := range rows {
		enc.cols[0].cells[r] = query.Int64Cell(int64(r * -1000))
		enc.cols[1].cells[r] = query.Int64Cell(int64(r))
		enc.cols[2].cells[r] = query.Int64Cell(int64(r % 120))
		enc.cols[3].cells[r] = query.FloatSpellingCell(float64(r)*1.25, nil)
		enc.cols[4].cells[r] = query.BoolCell(r&1 == 0)
	}
	// Inject a NULL mid-batch to exercise clean fallback boundary.
	enc.cols[1].cells[17] = query.NullCell()

	fast := make([]byte, 0, 8192)
	from := 0
	for from < rows {
		var next int
		var err error
		fast, next, err = enc.appendRows(fast, from, rows, 8192)
		if err != nil {
			t.Fatalf("fast from=%d err: %v", from, err)
		}
		if next == from {
			t.Fatalf("fast made no progress at row %d", from)
		}
		from = next
	}
	var err error
	ref := make([]byte, 0, 8192)
	for r := range rows {
		ref, err = enc.appendRow(ref, r)
		if err != nil {
			t.Fatalf("ref row %d err: %v", r, err)
		}
	}
	if !bytes.Equal(fast, ref) {
		t.Fatalf("fixed binary mismatch: len fast=%d ref=%d", len(fast), len(ref))
	}
}

func BenchmarkLane31BArrayWireUUIDAndNull(b *testing.B) {
	cellUUID := query.JSONValueCell([]byte(`["a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11","b1ffbc99-9c0b-4ef8-bb6d-6bb9bd380a22","c2eebc99-9c0b-4ef8-bb6d-6bb9bd380a33",null]`))
	encBin := newArrayEncoder(2951, formatBinary)
	encTxt := newArrayEncoder(2951, formatText)
	dst := make([]byte, 0, 512)

	b.Run("UUID/Binary", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			var err error
			dst, err = encBin.appendArray(dst[:0], &cellUUID, maxDataRowBytes)
			if err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("UUID/Text", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			var err error
			dst, err = encTxt.appendArray(dst[:0], &cellUUID, maxDataRowBytes)
			if err != nil {
				b.Fatal(err)
			}
		}
	})
}

func BenchmarkLane31BColwireDirectIntJSONBBin(b *testing.B) {
	dst := make([]byte, 0, 64*1024)
	b.ReportAllocs()
	for b.Loop() {
		dst = dst[:0]
		for i := range int64(256) {
			var err error
			dst, err = appendDirectInt(dst, i*1234567-987654, opJSONBBinary)
			if err != nil {
				b.Fatal(err)
			}
		}
	}
}

func BenchmarkLane31BLateMatAppendRow(b *testing.B) {
	cols := []LateMatColumn{
		{OID: oidInt8, Format: formatText},
		{OID: oidText, Format: formatText},
		{OID: oidBool, Format: formatBinary},
		{OID: oidInt4, Format: formatBinary},
		{OID: oidInetLateMat, Format: formatBinary},
	}
	vals := [][]byte{
		[]byte("123456789"),
		[]byte(`"us-east-1"`),
		[]byte("true"),
		[]byte("42"),
		[]byte(`"10.20.30.40"`),
	}
	var w LateMatDataRowWriter
	dst := make([]byte, 0, 64*1024)
	w.Reset(dst[:0], cols)
	b.ReportAllocs()
	for b.Loop() {
		w.Reset(dst[:0], cols)
		for i := range 256 {
			if err := w.AppendRow(i, vals, 0); err != nil {
				b.Fatal(err)
			}
		}
	}
}

func BenchmarkLane31BVZW1DecodePassthrough(b *testing.B) {
	const rows = 1024
	_, _, _, vpcTS, vpcF64, vpcURL, _ := buildTestVZW1Dataset(b, rows)
	view := VZW1FrameView{
		Rows: rows,
		Chunks: []VZW1ChunkView{
			{Kind: VZW1ChunkInt64, Data: vpcTS},
			{Kind: VZW1ChunkFloat64, Data: vpcF64},
			{Kind: VZW1ChunkString, Data: vpcURL},
		},
	}
	var sc storeio.CascadeScratch
	var rowBuf []byte
	var iCols [][]int64
	var fCols [][]float64
	var sCols [][][]byte
	// Warm once.
	if err := decodeVZW1PassthroughToPGDataRows(io.Discard, &view, &sc, &rowBuf, &iCols, &fCols, &sCols); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	for b.Loop() {
		if err := decodeVZW1PassthroughToPGDataRows(io.Discard, &view, &sc, &rowBuf, &iCols, &fCols, &sCols); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkLane31BRowEncoderFixedBin(b *testing.B) {
	const rows = 256
	cols := []column{
		{typ: columnType{oid: oidInt8}},
		{typ: columnType{oid: oidInt4}},
		{typ: columnType{oid: oidFloat8}},
		{typ: columnType{oid: oidBool}},
	}
	fmts := []int16{formatBinary}
	var enc rowEncoder
	enc.reset(cols, fmts)
	for c := range cols {
		enc.cols[c].cells = make([]query.Cell, rows)
	}
	for r := range rows {
		enc.cols[0].cells[r] = query.Int64Cell(int64(r * 1000))
		enc.cols[1].cells[r] = query.Int64Cell(int64(r))
		enc.cols[2].cells[r] = query.FloatSpellingCell(float64(r)*1.25, nil)
		enc.cols[3].cells[r] = query.BoolCell(r&1 == 0)
	}
	dst := make([]byte, 0, 64*1024)
	b.ReportAllocs()
	for b.Loop() {
		enc.largest = 0
		var err error
		dst, _, err = enc.appendRows(dst[:0], 0, rows, 64*1024)
		if err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkLane31BVectoredMixed(b *testing.B) {
	const rows = 4096
	cols := makeVectoredFixture(rows)
	enc := NewVectoredRowBatchEncoder()
	nop := func([]byte) error { return nil }
	mixedFmts := []int16{formatBinary, formatText, formatBinary, formatText, formatText, formatBinary}
	b.ReportAllocs()
	for b.Loop() {
		enc.Reset()
		if err := enc.EncodeBatchFormats(cols, rows, mixedFmts, nop); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkLane31BReactorRingWrappedDrain(b *testing.B) {
	var r reactorRing
	payload := make([]byte, 3000)
	for i := range payload {
		payload[i] = byte(i)
	}
	dst := make([]byte, 0, 4096)
	b.ReportAllocs()
	for b.Loop() {
		r.Reset()
		r.Write(payload[:2500])
		r.Discard(2000)
		r.Write(payload) // wraps across end of 4096 buffer
		dst = r.DrainInto(dst[:0])
	}
	_ = dst
}
