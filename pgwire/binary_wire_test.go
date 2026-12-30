package pgwire

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"github.com/thesyncim/vibekit/pgv3enc"
	"testing"

	"github.com/thesyncim/vibedb/query"
)

func openBinaryWireTestResult(tb testing.TB, nRows int) (query.Cursor, []column) {
	tb.Helper()
	docs := make([]string, nRows)
	for i := range docs {
		if i%11 == 0 {
			docs[i] = fmt.Sprintf(`{"id":%d,"score":%d,"uid":"0193f1a2-7b3c-7000-8000-%012x","name":null}`, i, i*3, i+1)
		} else {
			docs[i] = fmt.Sprintf(`{"id":%d,"score":%d,"uid":"0193f1a2-7b3c-7000-8000-%012x","name":"user-%04d"}`, i, i*3, i+1, i)
		}
	}
	db := testDatabase(tb, "bw_items", docs)
	srv, err := NewServer(db, Options{Auth: Trust()})
	if err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(func() { _ = srv.Close() })
	sess, err := srv.backend.NewSession(context.Background(), SessionIdentity{User: "tester"})
	if err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(func() { _ = sess.Close() })
	stmt, err := sess.Prepare(context.Background(), `SELECT id, score, uid, name FROM bw_items`)
	if err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(func() { _ = stmt.Close() })
	var rows BackendRows
	if err := stmt.QueryInto(context.Background(), nil, &rows); err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(func() { _ = rows.Close() })
	cols := []column{
		{name: "id", typ: typeInt4},
		{name: "score", typ: typeInt8},
		{name: "uid", typ: typeUUID},
		{name: "name", typ: typeText},
	}
	return rows.Snapshot(), cols
}

func TestBinaryUUIDFastPathAndBlitBatch(t *testing.T) {
	// 1. Canonical and non-canonical UUID parity vs parseUUIDBytes.
	valid := []string{
		"0193f1a2-7b3c-7000-8000-000000000042",
		"0193F1A2-7B3C-7000-8000-ABCDEFABCDEF",
		"0193f1a27b3c70008000000000000042",
	}
	for _, s := range valid {
		var want, got [16]byte
		if !pgv3enc.ParseUUIDBytes([]byte(s), &want) {
			t.Fatalf("pgv3enc.ParseUUIDBytes(%q) failed", s)
		}
		if !parseCanonicalUUIDBytes([]byte(s), &got) {
			t.Fatalf("parseCanonicalUUIDBytes(%q) failed", s)
		}
		if got != want {
			t.Fatalf("uuid %q: got %x want %x", s, got, want)
		}
	}
	invalid := []string{
		"",
		"0193f1a2-7b3c-7000-8000-00000000004z",
		"0193f1a2-7b3c-7000-8000-00000000004",
		"0193f1a2+7b3c-7000-8000-000000000042",
	}
	for _, s := range invalid {
		var got [16]byte
		if parseCanonicalUUIDBytes([]byte(s), &got) {
			t.Fatalf("expected invalid uuid %q to be rejected", s)
		}
	}

	// 2. Direct BlitBinaryDataRowsInto parity vs rowEncoder binary output.
	const nRows = 64
	cur, cols := openBinaryWireTestResult(t, nRows)
	n, err := cur.NextRun(nRows, nil)
	if err != nil || n != nRows {
		t.Fatalf("NextRun = (%d, %v)", n, err)
	}
	binFmt := []int16{formatBinary, formatBinary, formatBinary, formatBinary}
	var enc rowEncoder
	enc.reset(cols, binFmt)
	if err := enc.load(&cur, n); err != nil {
		t.Fatal(err)
	}
	want, next, err := enc.appendRows(nil, 0, n, 1<<20)
	if err != nil || next != n {
		t.Fatalf("appendRows = (%d, %v)", next, err)
	}

	// Build matching columnar BlitColumn stripes.
	i32 := make([]int32, n)
	i64 := make([]int64, n)
	uuids := make([]byte, n*16)
	var textData []byte
	textOffs := make([]uint32, n+1)
	nulls := make([]byte, (n+7)/8)
	for r := range n {
		v32, _ := query.CellInt64(&enc.cols[0].cells[r])
		i32[r] = int32(v32)
		v64, _ := query.CellInt64(&enc.cols[1].cells[r])
		i64[r] = v64
		ut, _ := query.CellText(&enc.cols[2].cells[r])
		var u [16]byte
		if !parseCanonicalUUIDBytes(ut, &u) {
			t.Fatalf("bad uuid at row %d", r)
		}
		copy(uuids[r*16:r*16+16], u[:])
		if query.CellKind(&enc.cols[3].cells[r]) == query.TypeNull {
			nulls[r>>3] |= 1 << (uint(r) & 7)
		} else {
			tt, _ := query.CellText(&enc.cols[3].cells[r])
			textData = append(textData, tt...)
		}
		textOffs[r+1] = uint32(len(textData))
	}
	blitCols := []BlitColumn{
		{Kind: BlitInt32, Int32: i32},
		{Kind: BlitInt64, Int64: i64},
		{Kind: BlitUUID, UUIDData: uuids},
		{Kind: BlitText, Nulls: nulls, TextData: textData, TextOffsets: textOffs},
	}
	got, err := enc.appendBlitBatch(nil, blitCols, n)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, want) {
		t.Fatalf("appendBlitBatch differs from appendRows: got %d B want %d B", len(got), len(want))
	}

	// 3. Zero-alloc warm gates for both appendRows (binary with UUID) and appendBlitBatch.
	dst := make([]byte, 0, len(want)+256)
	if allocs := testing.AllocsPerRun(100, func() {
		var aerr error
		dst, _, aerr = enc.appendRows(dst[:0], 0, n, cap(dst))
		if aerr != nil {
			t.Fatal(aerr)
		}
	}); allocs != 0 {
		t.Fatalf("warm binary appendRows allocs = %v, want 0", allocs)
	}
	if allocs := testing.AllocsPerRun(100, func() {
		var aerr error
		dst, aerr = enc.appendBlitBatch(dst[:0], blitCols, n)
		if aerr != nil {
			t.Fatal(aerr)
		}
	}); allocs != 0 {
		t.Fatalf("warm appendBlitBatch allocs = %v, want 0", allocs)
	}
}

func BenchmarkBinaryWireFastPaths(b *testing.B) {
	const nRows = 1000
	cur, cols := openBinaryWireTestResult(b, nRows)
	n, err := cur.NextRun(nRows, nil)
	if err != nil || n != nRows {
		b.Fatalf("NextRun = (%d, %v)", n, err)
	}
	binFmt := []int16{formatBinary, formatBinary, formatBinary, formatBinary}
	txtFmt := []int16{formatText, formatText, formatText, formatText}
	var binEnc, txtEnc rowEncoder
	binEnc.reset(cols, binFmt)
	if err := binEnc.load(&cur, n); err != nil {
		b.Fatal(err)
	}
	txtEnc.reset(cols, txtFmt)
	if err := txtEnc.load(&cur, n); err != nil {
		b.Fatal(err)
	}

	// Prepare packed raw LE stripes for direct BlitBinaryDataRowsInto / BlitFrameInt64LEInto.
	rawI32 := make([]byte, n*4)
	rawI64 := make([]byte, n*8)
	uuids := make([]byte, n*16)
	for r := range n {
		v32, _ := query.CellInt64(&binEnc.cols[0].cells[r])
		binary.LittleEndian.PutUint32(rawI32[r*4:], uint32(v32))
		v64, _ := query.CellInt64(&binEnc.cols[1].cells[r])
		binary.LittleEndian.PutUint64(rawI64[r*8:], uint64(v64))
		ut, _ := query.CellText(&binEnc.cols[2].cells[r])
		parseCanonicalUUIDBytes(ut, (*[16]byte)(uuids[r*16:r*16+16]))
	}
	fixedCols := []BlitColumn{
		{Kind: BlitInt32, Raw: rawI32},
		{Kind: BlitInt64, Raw: rawI64},
		{Kind: BlitUUID, UUIDData: uuids},
	}

	dst := make([]byte, 0, 128<<10)
	b.Run("appendRows_bin_uuid_1000", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			var err error
			dst, _, err = binEnc.appendRows(dst[:0], 0, n, cap(dst))
			if err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("appendRows_txt_1000", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			var err error
			dst, _, err = txtEnc.appendRows(dst[:0], 0, n, cap(dst))
			if err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("appendBlitBatch_fixed_1000", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			var err error
			dst, err = binEnc.appendBlitBatch(dst[:0], fixedCols, n)
			if err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("uuid_decode_old_vs_new", func(b *testing.B) {
		sample := []byte("0193f1a2-7b3c-7000-8000-000000000042")
		var out [16]byte
		_ = hex.DecodedLen(32)
		b.Run("old_parseUUIDBytes", func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				if !pgv3enc.ParseUUIDBytes(sample, &out) {
					b.Fatal("bad")
				}
			}
		})
		b.Run("new_parseCanonicalUUIDBytes", func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				if !parseCanonicalUUIDBytes(sample, &out) {
					b.Fatal("bad")
				}
			}
		})
	})
}
