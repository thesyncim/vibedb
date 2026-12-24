//go:build darwin || freebsd || netbsd || openbsd || linux

package pgwire

import (
	"bytes"
	"context"
	"fmt"
	"net"
	"testing"
	"time"
)

func TestVRT1UpdateAndDeleteThroughPGWireAndDriver(t *testing.T) {
	db, srv := setupReactorTestDB(t)
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	go func() { _ = srv.Serve(ln) }()

	conn, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(5 * time.Second))

	pgTrustHandshake(t, conn)
	parseTestStmt(t, conn, "pt", `SELECT id, val FROM items WHERE id = $1`)

	hasPGError := func(buf []byte) bool {
		for off := 0; off+5 <= len(buf); {
			kind := buf[off]
			if kind == msgErrorResponse {
				return true
			}
			mlen := int(buf[off+1])<<24 | int(buf[off+2])<<16 | int(buf[off+3])<<8 | int(buf[off+4])
			if mlen < 4 || off+1+mlen > len(buf) {
				return true
			}
			off += 1 + mlen
		}
		return false
	}

	var rbuf [4096]byte
	for i := range 6 {
		sql := fmt.Sprintf(`UPDATE items SET val = %d WHERE id = 2`, 100+i)
		q := appendPGMsg(nil, msgQuery, append([]byte(sql), 0))
		if _, err := conn.Write(q); err != nil {
			t.Fatal(err)
		}
		n := readPGUntilReady(t, conn, rbuf[:])
		if rbuf[0] != msgCommandComplete || hasPGError(rbuf[:n]) || !bytes.Contains(rbuf[:n], []byte("UPDATE 1")) {
			t.Fatalf("update %d reply = %q, want clean UPDATE 1", i, rbuf[:n])
		}
	}

	// Verify both direct sql/driver Query and TCP SimpleQuery observe val=105.
	vs, err := db.NewSession(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer vs.Close()
	cur, err := vs.Query(context.Background(), `SELECT id, val FROM items WHERE id = 2`)
	if err != nil {
		t.Fatal(err)
	}
	if !cur.Next() {
		_ = cur.Close()
		t.Fatal("expected 1 row from driver query")
	}
	if got := fmt.Sprint(cur.Cell(1)); got != "105" {
		_ = cur.Close()
		t.Fatalf("driver query row=(%v, %v), want val=105", cur.Cell(0), cur.Cell(1))
	}
	_ = cur.Close()

	qSel := appendPGMsg(nil, msgQuery, append([]byte(`SELECT id, val FROM items WHERE id = 2`), 0))
	if _, err := conn.Write(qSel); err != nil {
		t.Fatal(err)
	}
	n := readPGUntilReady(t, conn, rbuf[:])
	if hasPGError(rbuf[:n]) || !bytes.Contains(rbuf[:n], []byte("105")) {
		t.Fatalf("SimpleQuery reply = %q, want 105", rbuf[:n])
	}

	// Verify DELETE succeeds cleanly on a compressed StructuralVRT1 leaf.
	qDel := appendPGMsg(nil, msgQuery, append([]byte(`DELETE FROM items WHERE id = 1`), 0))
	if _, err := conn.Write(qDel); err != nil {
		t.Fatal(err)
	}
	n = readPGUntilReady(t, conn, rbuf[:])
	if rbuf[0] != msgCommandComplete || hasPGError(rbuf[:n]) || !bytes.Contains(rbuf[:n], []byte("DELETE 1")) {
		t.Fatalf("delete reply = %q, want clean DELETE 1", rbuf[:n])
	}
}
