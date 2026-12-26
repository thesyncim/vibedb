package pgwire

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"math"
	"path/filepath"
	"testing"

	sqlast "github.com/thesyncim/vibedb/sql"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

// fuse runs the Bind of the given body with the Execute and Sync after it.
func fuse(s *session, body []byte) (bool, error) {
	if handled, err := s.tryFusedBindExecuteSyncRaw(body); handled {
		return true, err
	}
	return s.tryFusedWrites(body)
}

func buildFusedBES(stmtName string, paramFormats []int16, params [][]byte, resultFormats []int16) []byte {
	var body []byte
	body = append(body, 0) // unnamed portal
	body = append(body, stmtName...)
	body = append(body, 0)
	body = binary.BigEndian.AppendUint16(body, uint16(len(paramFormats)))
	for _, pf := range paramFormats {
		body = binary.BigEndian.AppendUint16(body, uint16(pf))
	}
	body = binary.BigEndian.AppendUint16(body, uint16(len(params)))
	for _, p := range params {
		if p == nil {
			body = binary.BigEndian.AppendUint32(body, 0xffffffff)
		} else {
			body = binary.BigEndian.AppendUint32(body, uint32(len(p)))
			body = append(body, p...)
		}
	}
	body = binary.BigEndian.AppendUint16(body, uint16(len(resultFormats)))
	for _, rf := range resultFormats {
		body = binary.BigEndian.AppendUint16(body, uint16(rf))
	}
	var out []byte
	out = appendPGMsg(out, msgBind, body)
	out = append(out, fusedExecuteSyncBytes[:]...)
	return out
}

func runSessionBytes(t *testing.T, s *session, conn *x5CountingConn, req []byte) []byte {
	t.Helper()
	var sink bytes.Buffer
	conn.out = &sink
	conn.writes.Store(0)
	conn.in.Reset(req)
	for {
		tag, body, err := s.nextMessage(maxMessageBody, 0, waitIdleSession)
		if err != nil {
			if err == io.EOF {
				break
			}
			t.Fatalf("nextMessage: %v", err)
		}
		if err := s.dispatch(tag, body); err != nil {
			t.Fatalf("dispatch(%q): %v", string(tag), err)
		}
	}
	conn.out = nil
	return sink.Bytes()
}

func runSessionSeparateFrames(t *testing.T, s *session, conn *x5CountingConn, frames ...[]byte) []byte {
	t.Helper()
	var sink bytes.Buffer
	conn.out = &sink
	conn.writes.Store(0)
	for _, f := range frames {
		conn.in.Reset(f)
		tag, body, err := s.nextMessage(maxMessageBody, 0, waitIdleSession)
		if err != nil {
			t.Fatalf("nextMessage: %v", err)
		}
		if err := s.dispatch(tag, body); err != nil {
			t.Fatalf("dispatch(%q): %v", string(tag), err)
		}
	}
	conn.out = nil
	return sink.Bytes()
}

func newFusedTestSession(t *testing.T, srv *Server, typed bool) (*session, *x5CountingConn) {
	t.Helper()
	sqlSess, err := srv.backend.NewSession(context.Background(), SessionIdentity{User: "alice", Database: "appdb"})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = sqlSess.Close() })
	conn := &x5CountingConn{}
	s := &session{
		server:       srv,
		sql:          sqlSess,
		user:         "alice",
		database:     "appdb",
		typedResults: typed,
		statements:   make(map[string]*prepared),
		portals:      make(map[string]*portal),
	}
	s.setTransport(conn)
	t.Cleanup(func() {
		if p := s.unnamedPortal; p != nil {
			p.release()
		}
		for _, p := range s.portals {
			p.release()
		}
		if st := s.unnamedStmt; st != nil {
			st.release()
		}
		for _, st := range s.statements {
			st.release()
		}
	})
	return s, conn
}

func TestParseFusedInt64Param(t *testing.T) {
	cases := []struct {
		raw []byte
		fmt int16
		oid int32
		val int64
		ok  bool
	}{
		{[]byte("0"), formatText, 0, 0, true},
		{[]byte("42"), formatText, 0, 42, true},
		{[]byte("-42"), formatText, 0, -42, true},
		{[]byte("9223372036854775807"), formatText, 0, math.MaxInt64, true},
		{[]byte("-9223372036854775808"), formatText, 0, math.MinInt64, true},
		{[]byte("9223372036854775808"), formatText, 0, 0, false},
		{[]byte("-9223372036854775809"), formatText, 0, 0, false},
		{[]byte("-"), formatText, 0, 0, false},
		{[]byte(""), formatText, 0, 0, false},
		{nil, formatText, 0, 0, false},
		{[]byte("12a"), formatText, 0, 0, false},
		{binary.BigEndian.AppendUint64(nil, uint64(123456789012)), formatBinary, 0, 123456789012, true},
		{binary.BigEndian.AppendUint64(nil, uint64(42)), formatBinary, oidInt8, 42, true},
		{binary.BigEndian.AppendUint32(nil, uint32(0xfffffffe)), formatBinary, oidInt4, -2, true},
		{binary.BigEndian.AppendUint32(nil, uint32(0xfffffffe)), formatBinary, oidInt8, 0, false},
		{binary.BigEndian.AppendUint32(nil, uint32(0xfffffffe)), formatBinary, 0, 0, false},
		{binary.BigEndian.AppendUint16(nil, uint16(0xfffc)), formatBinary, oidInt2, -4, true},
		{binary.BigEndian.AppendUint16(nil, uint16(0xfffc)), formatBinary, 0, 0, false},
		{[]byte{1, 2, 3}, formatBinary, oidInt4, 0, false},
	}
	for _, tc := range cases {
		got, ok := parseFusedInt64Param(tc.raw, tc.fmt, tc.oid)
		if ok != tc.ok || got != tc.val {
			t.Fatalf("parseFusedInt64Param(%q, %d, %d) = (%d, %v), want (%d, %v)", tc.raw, tc.fmt, tc.oid, got, ok, tc.val, tc.ok)
		}
	}
}

func TestFusedBESByteForByteParityAndSparsePK(t *testing.T) {
	_, srv := setupVRS1DirectDB(t, 500)

	i64 := func(v int64) []byte { return binary.BigEndian.AppendUint64(nil, uint64(v)) }
	i32 := func(v int32) []byte { return binary.BigEndian.AppendUint32(nil, uint32(v)) }
	i16 := func(v int16) []byte { return binary.BigEndian.AppendUint16(nil, uint16(v)) }

	queries := []struct {
		name  string
		sql   string
		poids []int32
		pf    []int16
		args  [][]byte
		rf    []int16
	}{
		{"count_all", `SELECT COUNT(*) FROM vdirect`, nil, nil, nil, nil},
		{"count_all_bin", `SELECT COUNT(*) FROM vdirect`, nil, nil, nil, []int16{1}},
		{"pt_hit_txt", `SELECT id, grp, score, active, label FROM vdirect WHERE id = $1`, nil, nil, [][]byte{[]byte("42")}, nil},
		{"pt_hit_bin_i64", `SELECT id, grp, score, active, label FROM vdirect WHERE id = $1`, []int32{oidInt8}, []int16{1}, [][]byte{i64(42)}, []int16{1}},
		{"pt_hit_bin_i32", `SELECT id, grp, score, active, label FROM vdirect WHERE id = $1`, []int32{oidInt4}, []int16{1}, [][]byte{i32(42)}, []int16{0, 1, 0, 1, 0}},
		{"pt_hit_bin_i16", `SELECT id, grp, score, active, label FROM vdirect WHERE id = $1`, []int32{oidInt2}, []int16{1}, [][]byte{i16(42)}, nil},
		{"pt_hit_bin_bad_width_fallback", `SELECT id, grp, score, active, label FROM vdirect WHERE id = $1`, []int32{oidInt8}, []int16{1}, [][]byte{i32(42)}, nil},
		{"pt_miss", `SELECT id, grp, score, active, label FROM vdirect WHERE id = $1`, nil, nil, [][]byte{[]byte("99999")}, nil},
		{"pt_null_fallback", `SELECT id, grp, score, active, label FROM vdirect WHERE id = $1`, nil, nil, [][]byte{nil}, nil},
		{"rng_asc_txt", `SELECT id, grp, score, active, label FROM vdirect WHERE id BETWEEN $1 AND $2`, nil, nil, [][]byte{[]byte("100"), []byte("163")}, nil},
		{"rng_asc_bin", `SELECT id, grp, score, active, label FROM vdirect WHERE id BETWEEN $1 AND $2`, []int32{oidInt8, oidInt8}, []int16{1, 1}, [][]byte{i64(100), i64(163)}, []int16{1}},
		{"rng_desc_mixed", `SELECT id, grp, score, active, label FROM vdirect WHERE id BETWEEN $1 AND $2 ORDER BY id DESC`, nil, nil, [][]byte{[]byte("100"), []byte("163")}, []int16{1, 0, 1, 0, 1}},
		{"rng_empty", `SELECT id, grp, score, active, label FROM vdirect WHERE id BETWEEN $1 AND $2`, nil, nil, [][]byte{[]byte("200"), []byte("100")}, nil},
	}

	for _, typed := range []bool{true, false} {
		t.Run(fmt.Sprintf("typed_%t", typed), func(t *testing.T) {
			s, conn := newFusedTestSession(t, srv, typed)
			for i, q := range queries {
				t.Run(q.name, func(t *testing.T) {
					name := fmt.Sprintf("f_%d", i)
					var pb []byte
					pb = append(pb, name...)
					pb = append(pb, 0)
					pb = append(pb, q.sql...)
					pb = append(pb, 0)
					pb = binary.BigEndian.AppendUint16(pb, uint16(len(q.poids)))
					for _, oid := range q.poids {
						pb = binary.BigEndian.AppendUint32(pb, uint32(oid))
					}
					_ = runSessionBytes(t, s, conn, append(appendPGMsg(nil, msgParse, pb), appendPGMsg(nil, msgSync, nil)...))

					fusedReq := buildFusedBES(name, q.pf, q.args, q.rf)
					// Warm VRS1 cache once so the second call hits WriteDirectPGv3Int64.
					_ = runSessionBytes(t, s, conn, fusedReq)
					fusedOut := runSessionBytes(t, s, conn, fusedReq)
					if len(fusedOut) > 0 && fusedOut[0] != msgErrorResponse {
						if gotWrites := conn.writes.Load(); gotWrites != 1 {
							t.Fatalf("fused writes = %d, want 1", gotWrites)
						}
					}

					// Build unfused frames fed one-at-a-time (prevents fusion).
					var bindBody []byte
					bindBody = append(bindBody, 0)
					bindBody = append(bindBody, name...)
					bindBody = append(bindBody, 0)
					bindBody = binary.BigEndian.AppendUint16(bindBody, uint16(len(q.pf)))
					for _, pf := range q.pf {
						bindBody = binary.BigEndian.AppendUint16(bindBody, uint16(pf))
					}
					bindBody = binary.BigEndian.AppendUint16(bindBody, uint16(len(q.args)))
					for _, p := range q.args {
						if p == nil {
							bindBody = binary.BigEndian.AppendUint32(bindBody, 0xffffffff)
						} else {
							bindBody = binary.BigEndian.AppendUint32(bindBody, uint32(len(p)))
							bindBody = append(bindBody, p...)
						}
					}
					bindBody = binary.BigEndian.AppendUint16(bindBody, uint16(len(q.rf)))
					for _, rf := range q.rf {
						bindBody = binary.BigEndian.AppendUint16(bindBody, uint16(rf))
					}
					unfusedOut := runSessionSeparateFrames(t, s, conn,
						appendPGMsg(nil, msgBind, bindBody),
						appendPGMsg(nil, msgExecute, []byte{0, 0, 0, 0, 0}),
						appendPGMsg(nil, msgSync, nil),
					)
					if !bytes.Equal(fusedOut, unfusedOut) {
						t.Fatalf("fused vs unfused byte mismatch:\n  fused  =%x\n  unfused=%x", fusedOut, unfusedOut)
					}
				})
			}
		})
	}

	// Verify sparse PK table (gaps from DELETE) falls back to binary search cleanly.
	db, err := sqldriver.Open(t.TempDir() + "/sparse_pk.vdb")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	sess, err := db.NewSession(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := sess.Exec(context.Background(), `CREATE TABLE spk (id BIGINT PRIMARY KEY, val BIGINT NOT NULL)`); err != nil {
		t.Fatal(err)
	}
	if err := sess.Begin(context.Background(), sqldriver.TxOptions{}); err != nil {
		t.Fatal(err)
	}
	for i := 1; i <= 200; i++ {
		if i%5 == 0 {
			continue // leave gaps so PK is non-dense
		}
		if _, err := sess.Exec(context.Background(), fmt.Sprintf(`INSERT INTO spk (id, val) VALUES (%d, %d)`, i, i*10)); err != nil {
			t.Fatal(err)
		}
	}
	if err := sess.Commit(context.Background()); err != nil {
		t.Fatal(err)
	}
	_ = sess.Close()
	if _, err := db.RefreshTableVRS1("spk"); err != nil {
		t.Fatal(err)
	}
	sparseSrv := newTestServerWithDB(t, db, Options{})
	ss, sconn := newFusedTestSession(t, sparseSrv, true)
	var pb []byte
	pb = append(pb, "sp"...)
	pb = append(pb, 0)
	pb = append(pb, `SELECT id, val FROM spk WHERE id = $1`...)
	pb = append(pb, 0)
	pb = binary.BigEndian.AppendUint16(pb, 0)
	_ = runSessionBytes(t, ss, sconn, append(appendPGMsg(nil, msgParse, pb), appendPGMsg(nil, msgSync, nil)...))
	for _, id := range []string{"1", "5", "7", "10", "199"} {
		_ = runSessionBytes(t, ss, sconn, buildFusedBES("sp", nil, [][]byte{[]byte(id)}, nil))
		fusedOut := runSessionBytes(t, ss, sconn, buildFusedBES("sp", nil, [][]byte{[]byte(id)}, nil))
		var bb []byte
		bb = append(bb, 0)
		bb = append(bb, "sp"...)
		bb = append(bb, 0)
		bb = binary.BigEndian.AppendUint16(bb, 0)
		bb = binary.BigEndian.AppendUint16(bb, 1)
		bb = binary.BigEndian.AppendUint32(bb, uint32(len(id)))
		bb = append(bb, id...)
		bb = binary.BigEndian.AppendUint16(bb, 0)
		unfusedOut := runSessionSeparateFrames(t, ss, sconn,
			appendPGMsg(nil, msgBind, bb),
			appendPGMsg(nil, msgExecute, []byte{0, 0, 0, 0, 0}),
			appendPGMsg(nil, msgSync, nil),
		)
		if !bytes.Equal(fusedOut, unfusedOut) {
			t.Fatalf("sparse PK id=%s mismatch:\n  fused  =%x\n  unfused=%x", id, fusedOut, unfusedOut)
		}
	}
}

func TestFusedBESZeroAllocsAndStats(t *testing.T) {
	_, srv := setupVRS1DirectDB(t, 1000)
	s, conn := newFusedTestSession(t, srv, true)

	cases := []struct {
		name string
		sql  string
		args [][]byte
		want int64
	}{
		{"count_all", `SELECT COUNT(*) FROM vdirect`, nil, 1},
		{"point_pk", `SELECT id, grp, score, active, label FROM vdirect WHERE id = $1`, [][]byte{[]byte("42")}, 1},
		{"range_64", `SELECT id, grp, score, active, label FROM vdirect WHERE id BETWEEN $1 AND $2`, [][]byte{[]byte("100"), []byte("163")}, 64},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var pb []byte
			pb = append(pb, tc.name...)
			pb = append(pb, 0)
			pb = append(pb, tc.sql...)
			pb = append(pb, 0)
			pb = binary.BigEndian.AppendUint16(pb, 0)
			_ = runSessionBytes(t, s, conn, append(appendPGMsg(nil, msgParse, pb), appendPGMsg(nil, msgSync, nil)...))

			req := buildFusedBES(tc.name, nil, tc.args, nil)
			runOnce := func() {
				conn.in.Reset(req)
				for {
					tag, body, err := s.nextMessage(maxMessageBody, 0, waitIdleSession)
					if err != nil {
						break
					}
					if err := s.dispatch(tag, body); err != nil {
						t.Fatal(err)
					}
				}
			}
			runOnce()
			runOnce()
			allocs := testing.AllocsPerRun(500, runOnce)
			if allocs != 0 {
				t.Fatalf("%s fused BES warm allocs = %.2f, want 0", tc.name, allocs)
			}

			var normBuf [256]byte
			_, wantNorm := normalizeSQLForStats(normBuf[:0], tc.sql)
			wantStr := string(wantNorm)
			found := false
			for _, st := range srv.statementStatsSnapshot() {
				if st.query == wantStr {
					found = true
					if st.calls < 502 {
						t.Fatalf("%s stmtStats calls = %d, want >= 502", tc.name, st.calls)
					}
					if st.rows != int64(st.calls)*tc.want {
						t.Fatalf("%s stmtStats rows = %d, want %d", tc.name, st.rows, int64(st.calls)*tc.want)
					}
				}
			}
			if !found {
				t.Fatalf("%s missing from stmtStats", tc.name)
			}
		})
	}
}

func TestFusedBESRawZeroCopyParityAndAllocs(t *testing.T) {
	_, srv := setupVRS1DirectDB(t, 500)
	s, conn := newFusedTestSession(t, srv, true)

	i64 := func(v int64) []byte { return binary.BigEndian.AppendUint64(nil, uint64(v)) }
	i32 := func(v int32) []byte { return binary.BigEndian.AppendUint32(nil, uint32(v)) }

	queries := []struct {
		name  string
		sql   string
		poids []int32
		pf    []int16
		args  [][]byte
		rf    []int16
		wantH bool
	}{
		{"pt_txt", `SELECT id, grp, score, active, label FROM vdirect WHERE id = $1`, nil, nil, [][]byte{[]byte("42")}, nil, true},
		{"pt_bin_i64", `SELECT id, grp, score, active, label FROM vdirect WHERE id = $1`, []int32{oidInt8}, []int16{1}, [][]byte{i64(42)}, []int16{1}, true},
		{"pt_bin_i32", `SELECT id, grp, score, active, label FROM vdirect WHERE id = $1`, []int32{oidInt4}, []int16{1}, [][]byte{i32(42)}, []int16{0, 1, 0, 1, 0}, true},
		{"pt_null_decline", `SELECT id, grp, score, active, label FROM vdirect WHERE id = $1`, nil, nil, [][]byte{nil}, nil, false},
		{"rng_txt", `SELECT id, grp, score, active, label FROM vdirect WHERE id BETWEEN $1 AND $2`, nil, nil, [][]byte{[]byte("100"), []byte("163")}, nil, true},
	}

	for i, q := range queries {
		t.Run(q.name, func(t *testing.T) {
			name := fmt.Sprintf("r_%d", i)
			var pb []byte
			pb = append(pb, name...)
			pb = append(pb, 0)
			pb = append(pb, q.sql...)
			pb = append(pb, 0)
			pb = binary.BigEndian.AppendUint16(pb, uint16(len(q.poids)))
			for _, oid := range q.poids {
				pb = binary.BigEndian.AppendUint32(pb, uint32(oid))
			}
			_ = runSessionBytes(t, s, conn, append(appendPGMsg(nil, msgParse, pb), appendPGMsg(nil, msgSync, nil)...))

			req := buildFusedBES(name, q.pf, q.args, q.rf)
			// Warm VRS1 cache once.
			_ = runSessionBytes(t, s, conn, req)
			wantOut := runSessionBytes(t, s, conn, req)

			var gotBuf bytes.Buffer
			conn.out = &gotBuf
			conn.in.Reset(req)
			tag, body, err := s.nextMessage(maxMessageBody, 0, waitIdleSession)
			if err != nil || tag != msgBind {
				t.Fatalf("nextMessage = (%q, %v)", string(tag), err)
			}
			handled, herr := s.tryFusedBindExecuteSyncRaw(body)
			s.r.discardPending()
			conn.out = nil
			if handled != q.wantH || herr != nil {
				t.Fatalf("tryFusedBindExecuteSyncRaw = (handled=%v, err=%v), want (%v, nil)", handled, herr, q.wantH)
			}
			if q.wantH && !bytes.Equal(gotBuf.Bytes(), wantOut) {
				t.Fatalf("raw vs decoded byte mismatch:\n got=%x\nwant=%x", gotBuf.Bytes(), wantOut)
			}

			if q.name == "pt_txt" {
				runRaw := func() {
					conn.in.Reset(req)
					tag, body, err := s.nextMessage(maxMessageBody, 0, waitIdleSession)
					if err != nil || tag != msgBind {
						t.Fatalf("nextMessage = (%q, %v)", string(tag), err)
					}
					h, herr := s.tryFusedBindExecuteSyncRaw(body)
					s.r.discardPending()
					if !h || herr != nil {
						t.Fatalf("raw handled=%v err=%v", h, herr)
					}
				}
				allocs := testing.AllocsPerRun(500, runRaw)
				if allocs != 0 {
					t.Fatalf("tryFusedBindExecuteSyncRaw warm allocs = %.2f, want 0", allocs)
				}
			}
		})
	}
}

func BenchmarkFusedBESvsUnfused(b *testing.B) {
	db, err := sqldriver.Open(b.TempDir() + "/fused_bench.vdb")
	if err != nil {
		b.Fatal(err)
	}
	defer db.Close()
	sess, err := db.NewSession(context.Background())
	if err != nil {
		b.Fatal(err)
	}
	if _, err := sess.Exec(context.Background(), `CREATE TABLE fb (
		id BIGINT PRIMARY KEY,
		grp BIGINT NOT NULL,
		score DOUBLE PRECISION,
		active BOOLEAN NOT NULL,
		label TEXT
	)`); err != nil {
		b.Fatal(err)
	}
	if err := sess.Begin(context.Background(), sqldriver.TxOptions{}); err != nil {
		b.Fatal(err)
	}
	for start := 0; start < 1000; start += 50 {
		end := min(start+50, 1000)
		q := "INSERT INTO fb (id, grp, score, active, label) VALUES "
		for i := start; i < end; i++ {
			if i > start {
				q += ","
			}
			q += fmt.Sprintf("(%d,%d,%.2f,%t,'row-%04d')", i+1, i%16, float64(i)*1.25, i%2 == 0, i+1)
		}
		if _, err := sess.Exec(context.Background(), q); err != nil {
			b.Fatal(err)
		}
	}
	if err := sess.Commit(context.Background()); err != nil {
		b.Fatal(err)
	}
	_ = sess.Close()
	if idx, err := db.RefreshTableVRS1("fb"); err != nil || idx == nil {
		b.Fatalf("RefreshTableVRS1: idx=%v err=%v", idx, err)
	}
	srv, err := NewServer(db, Options{Auth: Trust()})
	if err != nil {
		b.Fatal(err)
	}
	defer srv.Close()

	sqlSess, err := srv.backend.NewSession(context.Background(), SessionIdentity{User: "alice", Database: "appdb"})
	if err != nil {
		b.Fatal(err)
	}
	defer sqlSess.Close()
	conn := &x5CountingConn{}
	s := &session{
		server:       srv,
		sql:          sqlSess,
		user:         "alice",
		database:     "appdb",
		typedResults: true,
		statements:   make(map[string]*prepared),
		portals:      make(map[string]*portal),
	}
	s.setTransport(conn)

	shapes := []struct {
		name string
		sql  string
		args [][]byte
	}{
		{"point_1", `SELECT id, grp, score, active, label FROM fb WHERE id = $1`, [][]byte{[]byte("42")}},
		{"range_64", `SELECT id, grp, score, active, label FROM fb WHERE id BETWEEN $1 AND $2`, [][]byte{[]byte("100"), []byte("163")}},
	}
	for _, sh := range shapes {
		var pb []byte
		pb = append(pb, sh.name...)
		pb = append(pb, 0)
		pb = append(pb, sh.sql...)
		pb = append(pb, 0)
		pb = binary.BigEndian.AppendUint16(pb, 0)
		conn.in.Reset(append(appendPGMsg(nil, msgParse, pb), appendPGMsg(nil, msgSync, nil)...))
		for {
			tag, body, err := s.nextMessage(maxMessageBody, 0, waitIdleSession)
			if err != nil {
				break
			}
			_ = s.dispatch(tag, body)
		}
		fusedReq := buildFusedBES(sh.name, nil, sh.args, nil)
		var bb []byte
		bb = append(bb, 0)
		bb = append(bb, sh.name...)
		bb = append(bb, 0)
		bb = binary.BigEndian.AppendUint16(bb, 0)
		bb = binary.BigEndian.AppendUint16(bb, uint16(len(sh.args)))
		for _, a := range sh.args {
			bb = binary.BigEndian.AppendUint32(bb, uint32(len(a)))
			bb = append(bb, a...)
		}
		bb = binary.BigEndian.AppendUint16(bb, 0)
		fB := appendPGMsg(nil, msgBind, bb)
		fE := appendPGMsg(nil, msgExecute, []byte{0, 0, 0, 0, 0})
		fS := appendPGMsg(nil, msgSync, nil)

		b.Run(sh.name+"/fused", func(b *testing.B) {
			for range 4 {
				conn.in.Reset(fusedReq)
				for {
					tag, body, err := s.nextMessage(maxMessageBody, 0, waitIdleSession)
					if err != nil {
						break
					}
					if err := s.dispatch(tag, body); err != nil {
						b.Fatal(err)
					}
				}
			}
			// Verify fused direct path handled it!
			conn.in.Reset(fusedReq)
			_, body, err := s.nextMessage(maxMessageBody, 0, waitIdleSession)
			if err != nil {
				b.Fatal(err)
			}
			if h, herr := fuse(s, body); !h || herr != nil {
				b.Fatalf("%s NOT fused! handled=%v err=%v", sh.name, h, herr)
			}
			s.r.discardPending()
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				conn.in.Reset(fusedReq)
				for {
					tag, body, err := s.nextMessage(maxMessageBody, 0, waitIdleSession)
					if err != nil {
						break
					}
					if err := s.dispatch(tag, body); err != nil {
						b.Fatal(err)
					}
				}
			}
		})

		b.Run(sh.name+"/unfused", func(b *testing.B) {
			frames := [3][]byte{fB, fE, fS}
			for range 4 {
				for _, f := range frames {
					conn.in.Reset(f)
					tag, body, err := s.nextMessage(maxMessageBody, 0, waitIdleSession)
					if err != nil {
						b.Fatal(err)
					}
					if err := s.dispatch(tag, body); err != nil {
						b.Fatal(err)
					}
				}
			}
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				for _, f := range frames {
					conn.in.Reset(f)
					tag, body, err := s.nextMessage(maxMessageBody, 0, waitIdleSession)
					if err != nil {
						b.Fatal(err)
					}
					if err := s.dispatch(tag, body); err != nil {
						b.Fatal(err)
					}
				}
			}
		})
	}
}

func TestFusedBindExecuteSyncDirectDML(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "fused_dml.db")
	db, err := sqldriver.Open(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	srv, err := NewServer(db, Options{Auth: Trust(), Database: "test"})
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Close()

	sqlSess, err := srv.backend.NewSession(context.Background(), SessionIdentity{User: "alice", Database: "test"})
	if err != nil {
		t.Fatal(err)
	}
	defer sqlSess.Close()
	conn := &x5CountingConn{}
	s := &session{
		server:       srv,
		sql:          sqlSess,
		user:         "alice",
		database:     "test",
		typedResults: true,
		statements:   make(map[string]*prepared),
		portals:      make(map[string]*portal),
	}
	s.setTransport(conn)

	execSimple := func(q string) {
		t.Helper()
		resp := runSessionBytes(t, s, conn, appendPGMsg(nil, msgQuery, append([]byte(q), 0)))
		if len(resp) > 0 && resp[0] == msgErrorResponse {
			t.Fatalf("execSimple %q error: %q", q, resp)
		}
	}
	execSimple(`CREATE TABLE items (id INT PRIMARY KEY, grp INT NOT NULL, val INT NOT NULL, body TEXT NOT NULL)`)
	execSimple(`CREATE INDEX items_grp_idx ON items (grp)`)
	execSimple(`INSERT INTO items (id, grp, val, body) VALUES (1, 10, 50, 'a'),(2, 20, 60, 'b')`)

	var pb []byte
	pb = append(pb, "upd_one"...)
	pb = append(pb, 0)
	pb = append(pb, `UPDATE items SET val = val + 1 WHERE id = $1`...)
	pb = append(pb, 0)
	pb = binary.BigEndian.AppendUint16(pb, 0)
	_ = runSessionBytes(t, s, conn, append(appendPGMsg(nil, msgParse, pb), appendPGMsg(nil, msgSync, nil)...))

	// Hit -> UPDATE 1.
	var sink bytes.Buffer
	conn.out = &sink
	fusedHit := buildFusedBES("upd_one", nil, [][]byte{[]byte("1")}, nil)
	conn.in.Reset(fusedHit)
	_, body, err := s.nextMessage(maxMessageBody, 0, waitIdleSession)
	if err != nil {
		t.Fatal(err)
	}
	if h, herr := fuse(s, body); !h || herr != nil {
		t.Fatalf("DML hit: handled=%v err=%v", h, herr)
	}
	s.r.discardPending()
	wantHit := append(append([]byte{}, fusedBindCompleteBytes[:]...), fusedUpdate1Bytes[:]...)
	wantHit = append(wantHit, msgReadyForQuery, 0, 0, 0, 5, 'I')
	if !bytes.Equal(sink.Bytes(), wantHit) {
		t.Fatalf("hit wire mismatch:\ngot:  %x\nwant: %x", sink.Bytes(), wantHit)
	}

	// Missing row -> UPDATE 0.
	sink.Reset()
	fusedMiss := buildFusedBES("upd_one", nil, [][]byte{[]byte("999")}, nil)
	conn.in.Reset(fusedMiss)
	_, body, err = s.nextMessage(maxMessageBody, 0, waitIdleSession)
	if err != nil {
		t.Fatal(err)
	}
	if h, herr := fuse(s, body); !h || herr != nil {
		t.Fatalf("tryFusedBindExecuteSync DML miss: handled=%v err=%v", h, herr)
	}
	s.r.discardPending()
	wantMiss := append(append([]byte{}, fusedBindCompleteBytes[:]...), fusedUpdate0Bytes[:]...)
	wantMiss = append(wantMiss, msgReadyForQuery, 0, 0, 0, 5, 'I')
	if !bytes.Equal(sink.Bytes(), wantMiss) {
		t.Fatalf("miss wire mismatch:\ngot:  %x\nwant: %x", sink.Bytes(), wantMiss)
	}

	// Verify 0 allocs warm on tryFusedBindExecuteSyncRaw.
	conn.out = &sink
	allocs := testing.AllocsPerRun(20, func() {
		conn.in.Reset(fusedHit)
		sink.Reset()
		tag, body, nerr := s.nextMessage(maxMessageBody, 0, waitIdleSession)
		if nerr != nil || tag != msgBind {
			t.Fatalf("nextMessage = (%q, %v)", string(tag), nerr)
		}
		h, herr := fuse(s, body)
		s.r.discardPending()
		if !h || herr != nil {
			t.Fatalf("raw fused DML: handled=%v err=%v", h, herr)
		}
	})
	conn.out = nil
	if allocs != 0 {
		t.Fatalf("tryFusedBindExecuteSyncRaw DML warm allocs = %.2f, want 0", allocs)
	}
}

func TestFusedCommandCompleteAndReadyFraming(t *testing.T) {
	wantFrame := func(tag string) []byte {
		out := make([]byte, 0, 6+len(tag))
		out = append(out, msgCommandComplete)
		out = binary.BigEndian.AppendUint32(out, uint32(5+len(tag)))
		out = append(out, tag...)
		return append(out, 0)
	}

	var buf [64]byte
	for _, n := range []int64{0, 1, 2, 9, 10, 42, 100000} {
		got := appendFusedCommandCompleteSelect(buf[:0], n)
		want := wantFrame(fmt.Sprintf("SELECT %d", n))
		if !bytes.Equal(got, want) {
			t.Fatalf("SELECT %d: got %x, want %x", n, got, want)
		}
		got = appendFusedCommandCompleteDML(buf[:0], sqlast.KindInsert, n)
		want = wantFrame(fmt.Sprintf("INSERT 0 %d", n))
		if !bytes.Equal(got, want) {
			t.Fatalf("INSERT 0 %d: got %x, want %x", n, got, want)
		}
		got = appendFusedCommandCompleteDML(buf[:0], sqlast.KindUpdate, n)
		want = wantFrame(fmt.Sprintf("UPDATE %d", n))
		if !bytes.Equal(got, want) {
			t.Fatalf("UPDATE %d: got %x, want %x", n, got, want)
		}
		got = appendFusedCommandCompleteDML(buf[:0], sqlast.KindDelete, n)
		want = wantFrame(fmt.Sprintf("DELETE %d", n))
		if !bytes.Equal(got, want) {
			t.Fatalf("DELETE %d: got %x, want %x", n, got, want)
		}
	}

	for _, st := range []byte{statusIdle, statusInTx, statusFailedT} {
		got := appendReadyForQuery(buf[:0], st)
		want := []byte{msgReadyForQuery, 0, 0, 0, 5, st}
		if !bytes.Equal(got, want) {
			t.Fatalf("ReadyForQuery(%q): got %x, want %x", st, got, want)
		}
	}

	if allocs := testing.AllocsPerRun(200, func() {
		out := appendFusedCommandCompleteSelect(buf[:0], 42)
		out = appendFusedCommandCompleteDML(out[:0], sqlast.KindInsert, 12)
		out = appendFusedCommandCompleteDML(out[:0], sqlast.KindUpdate, 1)
		out = appendFusedCommandCompleteDML(out[:0], sqlast.KindDelete, 0)
		_ = appendReadyForQuery(out, statusIdle)
	}); allocs != 0 {
		t.Fatalf("framing helpers allocated %.2f allocs/op, want 0", allocs)
	}
}
