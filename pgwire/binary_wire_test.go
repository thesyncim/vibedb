package pgwire

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"net"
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
		if !parseUUIDBytes([]byte(s), &want) {
			t.Fatalf("parseUUIDBytes(%q) failed", s)
		}
		if !parseCanonicalUUIDBytes([]byte(s), got[:]) {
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
		if parseCanonicalUUIDBytes([]byte(s), got[:]) {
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
		if !parseCanonicalUUIDBytes(ut, u[:]) {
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
		parseCanonicalUUIDBytes(ut, uuids[r*16:r*16+16])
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
				if !parseUUIDBytes(sample, &out) {
					b.Fatal("bad")
				}
			}
		})
		b.Run("new_parseCanonicalUUIDBytes", func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				if !parseCanonicalUUIDBytes(sample, out[:]) {
					b.Fatal("bad")
				}
			}
		})
	})
}

type trickleConn struct {
	net.Conn
	maxRead int
}

func (c *trickleConn) Read(p []byte) (int, error) {
	if len(p) > c.maxRead {
		p = p[:c.maxRead]
	}
	return c.Conn.Read(p)
}

func TestBinaryDrainInlineAndFragmentedPipeline(t *testing.T) {
	_, srv := setupReactorTestDB(t)
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	go func() { _ = srv.Serve(ln) }()

	// Verify fragmented reads (3 bytes per Read) through ExecInt64Pipeline
	// match unfragmented replies byte-for-byte.
	bcRef, err := DialBinary("tcp", ln.Addr().String(), "alice", "appdb")
	if err != nil {
		t.Fatal(err)
	}
	defer bcRef.Close()
	refID, _, err := bcRef.Prepare(`SELECT id, val FROM items WHERE id = $1`)
	if err != nil {
		t.Fatal(err)
	}
	ids := []int64{1, 2, 3, 42, 99, 100}
	wantRows, wantPayload, err := bcRef.ExecInt64Pipeline(refID, ids, nil)
	if err != nil || wantRows != uint64(len(ids)) {
		t.Fatalf("ref pipeline: rows=%d err=%v", wantRows, err)
	}

	bcFrag, err := DialBinary("tcp", ln.Addr().String(), "alice", "appdb")
	if err != nil {
		t.Fatal(err)
	}
	defer bcFrag.Close()
	fragID, _, err := bcFrag.Prepare(`SELECT id, val FROM items WHERE id = $1`)
	if err != nil {
		t.Fatal(err)
	}
	bcFrag.conn = &trickleConn{Conn: bcFrag.conn, maxRead: 3}
	bcFrag.br.Reset(bcFrag.conn)
	gotRows, gotPayload, err := bcFrag.ExecInt64Pipeline(fragID, ids, nil)
	if err != nil || gotRows != wantRows || !bytes.Equal(gotPayload, wantPayload) {
		t.Fatalf("fragmented pipeline: rows=%d (want %d) err=%v payload match=%v",
			gotRows, wantRows, err, bytes.Equal(gotPayload, wantPayload))
	}

	// Verify drainBinaryInlineFrames handles repeated stmtID cache hits,
	// stmtID switches, mixed binary/text flags, and partial trailing frames.
	sqlSess, err := srv.backend.NewSession(context.Background(), SessionIdentity{User: "alice", Database: "appdb"})
	if err != nil {
		t.Fatal(err)
	}
	defer sqlSess.Close()
	s := &session{server: srv, sql: sqlSess, binaryMode: true, typedResults: true}
	st0, err := s.prepareBinaryStatement(`SELECT id, val FROM items WHERE id = $1`)
	if err != nil {
		t.Fatal(err)
	}
	defer st0.release()
	st1, err := s.prepareBinaryStatement(`SELECT val FROM items WHERE id = $1`)
	if err != nil {
		t.Fatal(err)
	}
	defer st1.release()
	s.binaryStmts = []*prepared{st0, st1}

	encodeReq := func(stmtID uint32, flags byte, id int64) []byte {
		var f [binExecReq1Len]byte
		f[0] = binOpExecInt64
		f[1] = flags
		binary.BigEndian.PutUint16(f[2:4], 1)
		binary.BigEndian.PutUint32(f[4:8], stmtID)
		binary.BigEndian.PutUint64(f[8:16], uint64(id))
		return f[:]
	}
	// Warm both direct read plans.
	warmDst := make([]byte, 0, 512)
	for _, id := range []uint32{0, 1} {
		for range 2 {
			_, _, ok := s.tryBinaryExecInline(encodeReq(id, binFlagBinaryResult, 42), warmDst[:0])
			if !ok {
				t.Fatalf("warm stmt %d failed", id)
			}
		}
	}
	var batch []byte
	batch = append(batch, encodeReq(0, binFlagBinaryResult, 42)...)
	batch = append(batch, encodeReq(0, 0, 42)...)
	batch = append(batch, encodeReq(1, binFlagBinaryResult, 42)...)
	fullLen := len(batch)
	batch = append(batch, encodeReq(1, binFlagBinaryResult, 42)[:7]...) // partial trailing frame

	out, consumed := s.drainBinaryInlineFrames(batch, make([]byte, 0, 1024))
	if consumed != fullLen {
		t.Fatalf("consumed=%d want %d", consumed, fullLen)
	}
	// Decode and confirm 3 complete OK replies.
	off := 0
	for i := range 3 {
		if len(out)-off < binReplyHdrLen || out[off] != binStatusOK {
			t.Fatalf("reply %d bad hdr at %d: %x", i, off, out[off:])
		}
		if rows := binary.BigEndian.Uint32(out[off+1 : off+5]); rows != 1 {
			t.Fatalf("reply %d rows=%d want 1", i, rows)
		}
		plen := int(binary.BigEndian.Uint32(out[off+5 : off+9]))
		off += binReplyHdrLen + plen
	}
	if off != len(out) {
		t.Fatalf("trailing bytes after 3 replies: %d", len(out)-off)
	}
	// Zero-alloc check on warm drainBinaryInlineFrames batch.
	buf := make([]byte, 0, 1024)
	complete := batch[:fullLen]
	if allocs := testing.AllocsPerRun(100, func() {
		var used int
		buf, used = s.drainBinaryInlineFrames(complete, buf[:0])
		if used != fullLen {
			t.Fatalf("used=%d want %d", used, fullLen)
		}
	}); allocs != 0 {
		t.Fatalf("drainBinaryInlineFrames warm allocs = %.2f, want 0", allocs)
	}
}
