package pgwire

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"io"
	"path/filepath"
	"strings"
	"testing"

	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

func buildParseBody(name, sql string, oids []int32) []byte {
	var pb []byte
	pb = append(pb, name...)
	pb = append(pb, 0)
	pb = append(pb, sql...)
	pb = append(pb, 0)
	pb = binary.BigEndian.AppendUint16(pb, uint16(len(oids)))
	for _, oid := range oids {
		pb = binary.BigEndian.AppendUint32(pb, uint32(oid))
	}
	return pb
}

func buildFusedCompBind(stmtName string, tid int64, u1, u2 [16]byte, binRes bool) []byte {
	var tidBuf [8]byte
	binary.BigEndian.PutUint64(tidBuf[:], uint64(tid))
	resFmts := []int16{0}
	if binRes {
		resFmts = []int16{0, 1, 1}
	}
	return buildFusedBES(stmtName, []int16{1, 1, 1}, [][]byte{tidBuf[:], u1[:], u2[:]}, resFmts)
}

func makeUUIDBin(s string) [16]byte {
	var out [16]byte
	_, _ = hex.Decode(out[:], []byte(strings.ReplaceAll(s, "-", "")))
	return out
}

func newFusedSessionTB(tb testing.TB, srv *Server, typed bool) (*session, *x5CountingConn) {
	tb.Helper()
	sqlSess, err := srv.backend.NewSession(context.Background(), SessionIdentity{User: "alice", Database: "appdb"})
	if err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(func() { _ = sqlSess.Close() })
	conn := &x5CountingConn{}
	s := &session{
		server:          srv,
		sql:             sqlSess,
		user:            "alice",
		database:        "appdb",
		sessionSettings: sessionSettings{typedResults: typed},
	}
	s.setTransport(conn)
	tb.Cleanup(func() {
		if p := s.portals.unnamed; p != nil {
			p.release()
		}
		for _, p := range s.portals.eachNamed {
			p.release()
		}
		if st := s.statements.unnamed; st != nil {
			st.release()
		}
		for _, st := range s.statements.eachNamed {
			st.release()
		}
	})
	return s, conn
}

func TestFusedCompositeIntUUIDUUID(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name     string
		columnar bool
	}{
		{"row_store", false},
		{"columnar", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db, err := sqldriver.Open(filepath.Join(t.TempDir(), "fused_comp.vdb"))
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			sess, err := db.NewSession(ctx)
			if err != nil {
				t.Fatal(err)
			}
			defer sess.Close()
			using := ""
			if tc.columnar {
				using = " USING columnar"
			}
			ddl := fmt.Sprintf(`CREATE TABLE edges (tenant_id BIGINT NOT NULL, u1 UUID NOT NULL, u2 UUID NOT NULL, payload TEXT NOT NULL, amount BIGINT NOT NULL, PRIMARY KEY (tenant_id, u1, u2))%s`, using)
			if _, err := sess.Exec(ctx, ddl); err != nil {
				t.Fatal(err)
			}
			u1 := "550e8400-e29b-41d4-a716-446655440001"
			u2 := "6ba7b810-9dad-11d1-80b4-00c04fd430c8"
			u1B, u2B := makeUUIDBin(u1), makeUUIDBin(u2)
			missU1B := makeUUIDBin("550e8400-e29b-41d4-a716-446655449999")
			if _, err := sess.Exec(ctx, fmt.Sprintf(`INSERT INTO edges VALUES (42, '%s', '%s', 'hello-pb', 999)`, u1, u2)); err != nil {
				t.Fatal(err)
			}

			srv, err := NewServer(db, Options{Auth: Trust()})
			if err != nil {
				t.Fatal(err)
			}
			s, conn := newFusedSessionTB(t, srv, true)

			// Prepare named statement "p1" with typed OIDs: [int8, uuid, uuid].
			parseBody := buildParseBody("p1", `SELECT payload, amount, u2 FROM edges WHERE tenant_id = $1 AND u1 = $2 AND u2 = $3`, []int32{oidInt8, oidUUID, oidUUID})
			runSessionSeparateFrames(t, s, conn, appendPGMsg(nil, msgParse, parseBody), appendPGMsg(nil, msgSync, nil))

			hitReq := buildFusedCompBind("p1", 42, u1B, u2B, true)
			missReq := buildFusedCompBind("p1", 42, missU1B, u2B, true)
			out := runSessionBytes(t, s, conn, hitReq)
			if !bytes.Contains(out, []byte("hello-pb")) || !bytes.Contains(out, u2B[:]) || !bytes.Contains(out, []byte("SELECT 1\x00")) {
				t.Fatalf("fused hit mismatch: %q", out)
			}
			outMiss := runSessionBytes(t, s, conn, missReq)
			if !bytes.Contains(outMiss, []byte("SELECT 0\x00")) {
				t.Fatalf("fused miss mismatch: %q", outMiss)
			}

			// 16-frame pipelined burst!
			var burst []byte
			for range 16 {
				burst = append(burst, hitReq...)
			}
			outBurst := runSessionBytes(t, s, conn, burst)
			if bytes.Count(outBurst, []byte("SELECT 1\x00")) != 16 {
				t.Fatalf("burst count=%d, want 16", bytes.Count(outBurst, []byte("SELECT 1\x00")))
			}

			// Verify malformed binary UUID (15 bytes) falls back cleanly with PG SQLSTATE error!
			badReq := buildFusedBES("p1", []int16{1, 1, 1}, [][]byte{make([]byte, 8), u1B[:15], u2B[:]}, []int16{0, 1, 1})
			outBad := runSessionBytes(t, s, conn, badReq)
			if !bytes.Contains(outBad, []byte{msgErrorResponse}) {
				t.Fatalf("expected ErrorResponse on malformed 15-byte UUID, got %q", outBad)
			}

			// Warm 0 allocs/op on tryFusedBindExecuteSyncInline!
			var tidBuf [8]byte
			binary.BigEndian.PutUint64(tidBuf[:], 42)
			bindBody := bindMsg("", "p1", []int16{1, 1, 1}, [][]byte{tidBuf[:], u1B[:], u2B[:]}, []int16{0, 1, 1})
			txBuf := make([]byte, 0, 512)
			if out, ok := s.tryFusedBindExecuteSyncInline(bindBody, txBuf[:0], false); !ok || !bytes.Contains(out, []byte("hello-pb")) {
				t.Fatalf("inline fused hit failed: ok=%v out=%q", ok, out)
			}
			if a := testing.AllocsPerRun(200, func() {
				var ok bool
				txBuf, ok = s.tryFusedBindExecuteSyncInline(bindBody, txBuf[:0], false)
				if !ok {
					t.Fatal("inline fused failed")
				}
			}); a != 0 {
				t.Fatalf("tryFusedBindExecuteSyncInline composite allocs=%.2f, want 0", a)
			}
		})
	}
}

func BenchmarkPGWireFusedCompositeIntUUIDUUID(b *testing.B) {
	ctx := context.Background()
	for _, tc := range []struct {
		name     string
		columnar bool
	}{
		{"RowStore", false},
		{"Columnar", true},
	} {
		b.Run(tc.name, func(b *testing.B) {
			db, err := sqldriver.Open(filepath.Join(b.TempDir(), "bench_fused_comp.vdb"))
			if err != nil {
				b.Fatal(err)
			}
			defer db.Close()
			sess, err := db.NewSession(ctx)
			if err != nil {
				b.Fatal(err)
			}
			defer sess.Close()
			using := ""
			if tc.columnar {
				using = " USING columnar"
			}
			if _, err := sess.Exec(ctx, fmt.Sprintf(`CREATE TABLE edges (tenant_id BIGINT NOT NULL, u1 UUID NOT NULL, u2 UUID NOT NULL, payload TEXT NOT NULL, amount BIGINT NOT NULL, PRIMARY KEY (tenant_id, u1, u2))%s`, using)); err != nil {
				b.Fatal(err)
			}
			var u1B, u2B [16]byte
			const chunk = 64
			for start := 1; start <= 4096; start += chunk {
				end := min(start+chunk-1, 4096)
				var ins strings.Builder
				ins.WriteString(`INSERT INTO edges VALUES `)
				for i := start; i <= end; i++ {
					if i > start {
						ins.WriteByte(',')
					}
					u1 := fmt.Sprintf("%08x-0000-4000-8000-%012x", i, i)
					u2 := fmt.Sprintf("%08x-0000-4000-a000-%012x", i, i*3)
					if i == 2048 {
						u1B, u2B = makeUUIDBin(u1), makeUUIDBin(u2)
					}
					fmt.Fprintf(&ins, "(%d, '%s', '%s', 'payload-%d', %d)", i/64, u1, u2, i, i*10)
				}
				if _, err := sess.Exec(ctx, ins.String()); err != nil {
					b.Fatal(err)
				}
			}

			srv, err := NewServer(db, Options{Auth: Trust()})
			if err != nil {
				b.Fatal(err)
			}
			s, conn := newFusedSessionTB(b, srv, true)
			parseBody := buildParseBody("p1", `SELECT payload, amount, u2 FROM edges WHERE tenant_id = $1 AND u1 = $2 AND u2 = $3`, []int32{oidInt8, oidUUID, oidUUID})
			var sink bytes.Buffer
			conn.out = &sink
			conn.in.Reset(append(appendPGMsg(nil, msgParse, parseBody), appendPGMsg(nil, msgSync, nil)...))
			for i := 0; i < 2; i++ {
				tag, body, err := s.nextMessage(maxMessageBody, 0, waitIdleSession)
				if err != nil {
					b.Fatal(err)
				}
				if err := s.dispatch(tag, body); err != nil {
					b.Fatal(err)
				}
			}
			conn.out = nil

			hitReq := buildFusedCompBind("p1", 2048/64, u1B, u2B, true)
			var tidBuf [8]byte
			binary.BigEndian.PutUint64(tidBuf[:], 2048/64)
			bindBody := bindMsg("", "p1", []int16{1, 1, 1}, [][]byte{tidBuf[:], u1B[:], u2B[:]}, []int16{0, 1, 1})

			b.Run("FullSessionBES_Hit", func(b *testing.B) {
				b.ReportAllocs()
				b.ResetTimer()
				for b.Loop() {
					sink.Reset()
					conn.out = &sink
					conn.in.Reset(hitReq)
					for {
						tag, body, err := s.nextMessage(maxMessageBody, 0, waitIdleSession)
						if err != nil {
							if err == io.EOF {
								break
							}
							b.Fatal(err)
						}
						if err := s.dispatch(tag, body); err != nil {
							b.Fatal(err)
						}
					}
					conn.out = nil
				}
			})

			txBuf := make([]byte, 0, 512)
			if _, ok := s.tryFusedBindExecuteSyncInline(bindBody, txBuf[:0], false); ok {
				b.Run("InlineBES_Hit", func(b *testing.B) {
					b.ReportAllocs()
					b.ResetTimer()
					for b.Loop() {
						var ok bool
						txBuf, ok = s.tryFusedBindExecuteSyncInline(bindBody, txBuf[:0], false)
						if !ok {
							b.Fatal("fused inline failed")
						}
					}
				})
			}
		})
	}
}
