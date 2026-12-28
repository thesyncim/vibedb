//go:build darwin || freebsd || netbsd || openbsd || linux

package pgwire

import (
	"bytes"
	"context"
	"encoding/binary"
	"net"
	"testing"
)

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
