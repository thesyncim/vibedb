//go:build darwin || freebsd || netbsd || openbsd || linux

package pgwire

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"strconv"
	"sync/atomic"
	"testing"

	"github.com/thesyncim/vibedb/query"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

func buildFusedBDES(stmtName string, paramFormats []int16, params [][]byte, resultFormats []int16) []byte {
	var bind []byte
	bind = append(bind, 0) // unnamed portal
	bind = append(bind, stmtName...)
	bind = append(bind, 0)
	bind = binary.BigEndian.AppendUint16(bind, uint16(len(paramFormats)))
	for _, f := range paramFormats {
		bind = binary.BigEndian.AppendUint16(bind, uint16(f))
	}
	bind = binary.BigEndian.AppendUint16(bind, uint16(len(params)))
	for _, p := range params {
		if p == nil {
			bind = binary.BigEndian.AppendUint32(bind, 0xffffffff)
			continue
		}
		bind = binary.BigEndian.AppendUint32(bind, uint32(len(p)))
		bind = append(bind, p...)
	}
	bind = binary.BigEndian.AppendUint16(bind, uint16(len(resultFormats)))
	for _, f := range resultFormats {
		bind = binary.BigEndian.AppendUint16(bind, uint16(f))
	}
	out := appendPGMsg(nil, msgBind, bind)
	out = append(out, fusedDescribe...)
	out = append(out, fusedExecuteSyncBytes[:]...)
	return out
}

func TestFusedReadBurst16CoalescedSingleWriteZeroAlloc(t *testing.T) {
	_, srv := setupVRS1DirectDB(t, 500)
	s, conn := newFusedTestSession(t, srv, true)

	parse := func(name, sql string) {
		var pb []byte
		pb = append(pb, name...)
		pb = append(pb, 0)
		pb = append(pb, sql...)
		pb = append(pb, 0)
		pb = binary.BigEndian.AppendUint16(pb, 0)
		_ = runSessionBytes(t, s, conn, append(appendPGMsg(nil, msgParse, pb), appendPGMsg(nil, msgSync, nil)...))
	}
	const sqlPt = `SELECT id, grp, score, active, label FROM vdirect WHERE id = $1`
	const sqlPt2 = `SELECT id, label FROM vdirect WHERE id = $1`
	parse("pt1", sqlPt)
	parse("pt2", sqlPt2)

	// Warm VRS1 cache once.
	_ = runSessionBytes(t, s, conn, buildFusedBES("pt1", nil, [][]byte{[]byte("1")}, nil))
	_ = runSessionBytes(t, s, conn, buildFusedBES("pt2", nil, [][]byte{[]byte("1")}, nil))

	var burstBES, burstBDES, wantBES, wantBDES []byte
	var tmp [24]byte
	for i := 1; i <= 16; i++ {
		arg := strconv.AppendInt(tmp[:0], int64(i), 10)
		f1 := buildFusedBES("pt1", nil, [][]byte{arg}, nil)
		f2 := buildFusedBDES("pt1", nil, [][]byte{arg}, nil)
		burstBES = append(burstBES, f1...)
		burstBDES = append(burstBDES, f2...)
		wantBES = append(wantBES, runSessionBytes(t, s, conn, f1)...)
		wantBDES = append(wantBDES, runSessionBytes(t, s, conn, f2)...)
	}

	for _, tc := range []struct {
		name string
		req  []byte
		want []byte
	}{
		{"bes_16", burstBES, wantBES},
		{"bdes_16", burstBDES, wantBDES},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var sink bytes.Buffer
			conn.out = &sink
			conn.writes.Store(0)
			conn.in.Reset(tc.req)
			tag, body, err := s.nextMessage(maxMessageBody, 0, waitIdleSession)
			if err != nil || tag != msgBind {
				t.Fatalf("nextMessage = (%q, %v)", string(tag), err)
			}
			handled, herr := s.tryFusedBindExecuteSyncRaw(body)
			s.r.discardPending()
			conn.out = nil
			if !handled || herr != nil {
				t.Fatalf("tryFusedBindExecuteSyncRaw = (%v, %v)", handled, herr)
			}
			if !bytes.Equal(sink.Bytes(), tc.want) {
				t.Fatalf("burst reply mismatch:\n got len=%d\nwant len=%d", sink.Len(), len(tc.want))
			}
			if w := conn.writes.Load(); w != 1 {
				t.Fatalf("conn.Write calls = %d, want 1", w)
			}
			if rem := s.r.buffered(); rem != 0 {
				t.Fatalf("reader buffered = %d, want 0", rem)
			}

			// Verify 0 B / 0 allocs warm.
			conn.out = &sink
			allocs := testing.AllocsPerRun(200, func() {
				sink.Reset()
				conn.writes.Store(0)
				conn.in.Reset(tc.req)
				tag, body, nerr := s.nextMessage(maxMessageBody, 0, waitIdleSession)
				if nerr != nil || tag != msgBind {
					t.Fatalf("nextMessage = (%q, %v)", string(tag), nerr)
				}
				h, herr := s.tryFusedBindExecuteSyncRaw(body)
				s.r.discardPending()
				if !h || herr != nil {
					t.Fatalf("burst handled=%v err=%v", h, herr)
				}
				if conn.writes.Load() != 1 {
					t.Fatalf("writes=%d want 1", conn.writes.Load())
				}
			})
			conn.out = nil
			if allocs != 0 {
				t.Fatalf("%s burst warm allocs = %.2f, want 0", tc.name, allocs)
			}
		})
	}

	// Verify alternating 2-statement burst + trailing NULL frame declines cleanly.
	var mixed, wantHead []byte
	for i := 1; i <= 4; i++ {
		arg := strconv.AppendInt(tmp[:0], int64(i), 10)
		name := "pt1"
		if i%2 == 0 {
			name = "pt2"
		}
		f := buildFusedBES(name, nil, [][]byte{arg}, nil)
		mixed = append(mixed, f...)
		wantHead = append(wantHead, runSessionBytes(t, s, conn, f)...)
	}
	tailNull := buildFusedBES("pt1", nil, [][]byte{nil}, nil)
	mixed = append(mixed, tailNull...)
	var sink bytes.Buffer
	conn.out = &sink
	conn.writes.Store(0)
	conn.in.Reset(mixed)
	tag, body, err := s.nextMessage(maxMessageBody, 0, waitIdleSession)
	if err != nil || tag != msgBind {
		t.Fatalf("nextMessage = (%q, %v)", string(tag), err)
	}
	handled, herr := s.tryFusedBindExecuteSyncRaw(body)
	s.r.discardPending()
	if !handled || herr != nil {
		t.Fatalf("mixed burst = (%v, %v)", handled, herr)
	}
	if s.r.buffered() != len(tailNull) {
		t.Fatalf("remaining buffered = %d, want %d (trailing NULL frame)", s.r.buffered(), len(tailNull))
	}
	if conn.writes.Load() != 0 {
		// Because a complete message (tailNull) remains buffered, pipelineWait
		// holds the reply in s.w.out so the next write coalesces cleanly.
		t.Fatalf("expected held write with trailing complete frame, got %d writes", conn.writes.Load())
	}
	if err := s.flush(); err != nil {
		t.Fatalf("flush held reply: %v", err)
	}
	conn.out = nil
	if !bytes.Equal(sink.Bytes(), wantHead) {
		t.Fatalf("mixed head reply mismatch:\n got=%x\nwant=%x", sink.Bytes(), wantHead)
	}
	// Verify stmtStats counted all frames executed in the burst tests.
	var normBuf [256]byte
	_, wantNorm := normalizeSQLForStats(normBuf[:0], sqlPt)
	wantStr := string(wantNorm)
	found := false
	for _, st := range srv.statementStatsSnapshot() {
		if st.query == wantStr {
			found = true
			if st.calls < 400*16 {
				t.Fatalf("stmtStats calls = %d, want >= %d", st.calls, 400*16)
			}
			if st.rows != int64(st.calls) {
				t.Fatalf("stmtStats rows = %d, want %d", st.rows, st.calls)
			}
		}
	}
	if !found {
		t.Fatalf("missing stmtStats for %q", wantStr)
	}
}

type spyMultiInsertSession struct {
	spyIdleSession
	multiCalls atomic.Int64
	rows       int64
	handled    bool
	err        error
}

func (m *spyMultiInsertSession) TryExecSimpleMultiInsert(_ context.Context, _ string) (int64, bool, error) {
	m.multiCalls.Add(1)
	return m.rows, m.handled, m.err
}

func TestSimpleMultiInsertFastExecutorWiring(t *testing.T) {
	conn := &x5CountingConn{}
	spy := &spyMultiInsertSession{rows: 12, handled: true}
	s := newSession(nil, conn)
	s.sql = spy
	s.w.beforeWrite = nil
	s.queryCancel = query.CancelFlag{}

	const multiSQL = "INSERT INTO items (id, val) VALUES (1,1),(2,2),(3,3),(4,4),(5,5),(6,6),(7,7),(8,8),(9,9),(10,10),(11,11),(12,12)"
	frame := appendPGMsg(nil, msgQuery, append([]byte(multiSQL), 0))

	// Inline path via tryFusedWritesInline (must format INSERT 0 12 with exact length prefix).
	var sink bytes.Buffer
	conn.out = &sink
	used, ok, alive := s.tryFusedWritesInline(frame)
	if !ok || !alive || used != len(frame) {
		t.Fatalf("tryFusedWritesInline = (used=%d, ok=%v, alive=%v), want (%d, true, true)", used, ok, alive, len(frame))
	}
	wantTag := "INSERT 0 12"
	want := []byte{msgCommandComplete, 0, 0, 0, byte(5 + len(wantTag))}
	want = append(want, wantTag...)
	want = append(want, 0)
	want = append(want, fusedReadyIdle[:]...)
	if !bytes.Equal(sink.Bytes(), want) {
		t.Fatalf("inline multi-insert reply mismatch:\n got=%q\nwant=%q", sink.Bytes(), want)
	}

	// simpleQuery path.
	sink.Reset()
	if err := s.simpleQuery(multiSQL); err != nil {
		t.Fatalf("simpleQuery: %v", err)
	}
	if !bytes.Equal(sink.Bytes(), want) {
		t.Fatalf("simpleQuery multi-insert reply mismatch:\n got=%q\nwant=%q", sink.Bytes(), want)
	}
	if spy.multiCalls.Load() != 2 {
		t.Fatalf("multiCalls = %d, want 2", spy.multiCalls.Load())
	}

	// Error path returns ErrorResponse + ReadyForQuery, keeps session alive.
	spy.err = errors.New("boom")
	sink.Reset()
	used, ok, alive = s.tryFusedWritesInline(frame)
	if !ok || !alive || used != len(frame) || !bytes.Contains(sink.Bytes(), []byte("boom")) {
		t.Fatalf("inline error path = (used=%d, ok=%v, alive=%v, out=%q)", used, ok, alive, sink.Bytes())
	}

	// Declined path returns handled=false.
	spy.err = nil
	spy.handled = false
	used, ok, alive = s.tryFusedWritesInline(frame)
	if ok || !alive || used != 0 {
		t.Fatalf("declined path = (used=%d, ok=%v, alive=%v), want (0, false, true)", used, ok, alive)
	}
}

func TestShapedWriteStringAndCompositePKInline(t *testing.T) {
	db, srv := setupReactorTestDB(t)
	sqlSess, err := db.NewSession(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer sqlSess.Close()
	for _, ddl := range []string{
		`CREATE TABLE cpk (tenant_id BIGINT NOT NULL, item_key TEXT NOT NULL, label TEXT NOT NULL, cnt INT NOT NULL, PRIMARY KEY (tenant_id, item_key))`,
		`INSERT INTO cpk VALUES (1, 'a', 'init-a', 1), (1, 'b', 'init-b', 2), (2, 'a', 'init-2a', 3), (2, 'c', 'init-2c', 4)`,
		`CREATE TABLE cpk_vc (tenant_id BIGINT NOT NULL, item_key TEXT NOT NULL, code VARCHAR(4) NOT NULL, PRIMARY KEY (tenant_id, item_key))`,
		`INSERT INTO cpk_vc VALUES (1, 'a', 'ab')`,
	} {
		if _, err := sqlSess.Exec(context.Background(), ddl); err != nil {
			t.Fatalf("%s: %v", ddl, err)
		}
	}

	s, conn := newFusedTestSession(t, srv, true)
	qFrame := func(q string) []byte {
		return appendPGMsg(nil, msgQuery, append([]byte(q), 0))
	}
	exec := func(q string) string {
		t.Helper()
		return string(runSessionBytes(t, s, conn, qFrame(q)))
	}

	// Warm shapes for composite-PK UPDATE (string + int) and composite-PK DELETE (int + string).
	updFmt := "UPDATE cpk SET label = '%s', cnt = %d WHERE tenant_id = %d AND item_key = '%s'"
	delFmt := "DELETE FROM cpk WHERE tenant_id = %d AND item_key = '%s'"
	vcFmt := "UPDATE cpk_vc SET code = '%s' WHERE tenant_id = %d AND item_key = '%s'"

	for _, q := range []string{
		fmt.Sprintf(updFmt, "u1", 10, 1, "a"),
		fmt.Sprintf(updFmt, "u2", 20, 1, "b"),
		fmt.Sprintf(delFmt, 99, "none"),
		fmt.Sprintf(delFmt, 98, "none"),
		fmt.Sprintf(vcFmt, "cd", 1, "a"),
		fmt.Sprintf(vcFmt, "ef", 1, "a"),
	} {
		if out := exec(q); bytes.Contains([]byte(out), []byte("SERROR")) {
			t.Fatalf("warm %q failed: %q", q, out)
		}
	}

	// Now verify tryFusedWritesInline handles composite-PK string-param UPDATE directly.
	var sink bytes.Buffer
	conn.out = &sink
	updMsg := qFrame(fmt.Sprintf(updFmt, "it''s", 42, 2, "a"))
	used, ok, alive := s.tryFusedWritesInline(updMsg)
	if !ok || !alive || used != len(updMsg) {
		t.Fatalf("inline composite UPDATE = (used=%d, ok=%v, alive=%v), want (%d, true, true)", used, ok, alive, len(updMsg))
	}
	wantUpd := append(append([]byte{}, fusedUpdate1Bytes[:]...), fusedReadyIdle[:]...)
	if !bytes.Equal(sink.Bytes(), wantUpd) {
		t.Fatalf("inline composite UPDATE reply = %q, want %q", sink.Bytes(), wantUpd)
	}

	// Verify tryFusedWritesInline handles composite-PK DELETE directly.
	sink.Reset()
	delMsg := qFrame(fmt.Sprintf(delFmt, 2, "c"))
	used, ok, alive = s.tryFusedWritesInline(delMsg)
	if !ok || !alive || used != len(delMsg) {
		t.Fatalf("inline composite DELETE = (used=%d, ok=%v, alive=%v), want (%d, true, true)", used, ok, alive, len(delMsg))
	}
	wantDel := append(append([]byte{}, fusedDelete1Bytes[:]...), fusedReadyIdle[:]...)
	if !bytes.Equal(sink.Bytes(), wantDel) {
		t.Fatalf("inline composite DELETE reply = %q, want %q", sink.Bytes(), wantDel)
	}

	// Verify fallback bindShape still enforces VARCHAR(4) length error cleanly.
	sink.Reset()
	vcTooLong := qFrame(fmt.Sprintf(vcFmt, "toolong", 1, "a"))
	used, ok, alive = s.tryFusedWritesInline(vcTooLong)
	if !ok || !alive || used != len(vcTooLong) || !bytes.Contains(sink.Bytes(), []byte("C22001")) {
		t.Fatalf("inline VARCHAR overflow = (used=%d, ok=%v, alive=%v, out=%q)", used, ok, alive, sink.Bytes())
	}
	conn.out = nil

	// Verify actual stored state matches expectations.
	got := exec("SELECT tenant_id, item_key, label, cnt FROM cpk ORDER BY tenant_id, item_key")
	for _, want := range []string{"u1", "u2", "it's", "42"} {
		if !bytes.Contains([]byte(got), []byte(want)) {
			t.Fatalf("table missing %q: %q", want, got)
		}
	}
	if bytes.Contains([]byte(got), []byte("init-2c")) {
		t.Fatalf("deleted row still present: %q", got)
	}
}

func newBenchFusedSession(b *testing.B, srv *Server) (*session, *x5CountingConn) {
	b.Helper()
	sqlSess, err := srv.backend.NewSession(context.Background(), SessionIdentity{User: "alice", Database: "appdb"})
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { _ = sqlSess.Close() })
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
	return s, conn
}

func runBenchSessionBytes(b *testing.B, s *session, conn *x5CountingConn, req []byte) []byte {
	b.Helper()
	var sink bytes.Buffer
	conn.out = &sink
	conn.in.Reset(req)
	for {
		tag, body, err := s.nextMessage(maxMessageBody, 0, waitIdleSession)
		if err != nil {
			break
		}
		if err := s.dispatch(tag, body); err != nil {
			b.Fatal(err)
		}
	}
	if err := s.flush(); err != nil {
		b.Fatal(err)
	}
	conn.out = nil
	return sink.Bytes()
}

func BenchmarkFusedReadBurst16(b *testing.B) {
	db, err := sqldriver.Open(b.TempDir() + "/fused_burst.vdb")
	if err != nil {
		b.Fatal(err)
	}
	defer db.Close()
	sess, err := db.NewSession(context.Background())
	if err != nil {
		b.Fatal(err)
	}
	if _, err := sess.Exec(context.Background(), `CREATE TABLE vdirect (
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
	for start := 0; start < 500; start += 50 {
		end := min(start+50, 500)
		q := "INSERT INTO vdirect (id, grp, score, active, label) VALUES "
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
	if idx, err := db.RefreshTableVRS1("vdirect"); err != nil || idx == nil {
		b.Fatalf("RefreshTableVRS1: idx=%v err=%v", idx, err)
	}
	srv, err := NewServer(db, Options{Auth: Trust()})
	if err != nil {
		b.Fatal(err)
	}
	defer srv.Close()
	s, conn := newBenchFusedSession(b, srv)

	var pb []byte
	pb = append(pb, "pt"...)
	pb = append(pb, 0)
	pb = append(pb, `SELECT id, grp, score, active, label FROM vdirect WHERE id = $1`...)
	pb = append(pb, 0)
	pb = binary.BigEndian.AppendUint16(pb, 0)
	_ = runBenchSessionBytes(b, s, conn, append(appendPGMsg(nil, msgParse, pb), appendPGMsg(nil, msgSync, nil)...))
	_ = runBenchSessionBytes(b, s, conn, buildFusedBES("pt", nil, [][]byte{[]byte("1")}, nil))

	var burstBES, burstBDES []byte
	var tmp [24]byte
	for i := 1; i <= 16; i++ {
		arg := strconv.AppendInt(tmp[:0], int64(i), 10)
		burstBES = append(burstBES, buildFusedBES("pt", nil, [][]byte{arg}, nil)...)
		burstBDES = append(burstBDES, buildFusedBDES("pt", nil, [][]byte{arg}, nil)...)
	}

	var sink bytes.Buffer
	for _, tc := range []struct {
		name string
		req  []byte
	}{
		{"bes_16", burstBES},
		{"bdes_16", burstBDES},
	} {
		b.Run(tc.name, func(b *testing.B) {
			conn.out = &sink
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				sink.Reset()
				conn.in.Reset(tc.req)
				tag, body, err := s.nextMessage(maxMessageBody, 0, waitIdleSession)
				if err != nil || tag != msgBind {
					b.Fatalf("nextMessage = (%q, %v)", string(tag), err)
				}
				h, herr := s.tryFusedBindExecuteSyncRaw(body)
				s.r.discardPending()
				if !h || herr != nil {
					b.Fatalf("burst failed: h=%v err=%v", h, herr)
				}
			}
			conn.out = nil
		})
	}
}

func BenchmarkShapedWriteStringAndCompositePK(b *testing.B) {
	db, srv := setupReactorTestDB(b)
	sqlSess, err := db.NewSession(context.Background())
	if err != nil {
		b.Fatal(err)
	}
	defer sqlSess.Close()
	for _, ddl := range []string{
		`CREATE TABLE cpkb (tenant_id BIGINT NOT NULL, item_key TEXT NOT NULL, label TEXT NOT NULL, cnt INT NOT NULL, PRIMARY KEY (tenant_id, item_key))`,
		`INSERT INTO cpkb VALUES (1, 'a', 'init', 1)`,
	} {
		if _, err := sqlSess.Exec(context.Background(), ddl); err != nil {
			b.Fatal(err)
		}
	}
	s, conn := newBenchFusedSession(b, srv)
	qFrame := func(q string) []byte {
		return appendPGMsg(nil, msgQuery, append([]byte(q), 0))
	}
	const q1 = "UPDATE cpkb SET label = 'hello', cnt = 2 WHERE tenant_id = 1 AND item_key = 'a'"
	const q2 = "UPDATE cpkb SET label = 'world', cnt = 3 WHERE tenant_id = 1 AND item_key = 'a'"
	_ = runBenchSessionBytes(b, s, conn, qFrame(q1))
	_ = runBenchSessionBytes(b, s, conn, qFrame(q2))

	f1, f2 := qFrame(q1), qFrame(q2)
	var sink bytes.Buffer
	b.Run("inline", func(b *testing.B) {
		conn.out = &sink
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			sink.Reset()
			f := f1
			if i&1 == 1 {
				f = f2
			}
			used, ok, alive := s.tryFusedWritesInline(f)
			if !ok || !alive || used != len(f) {
				b.Fatalf("inline failed: used=%d ok=%v alive=%v", used, ok, alive)
			}
		}
		conn.out = nil
	})
}
