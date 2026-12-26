//go:build darwin || freebsd || netbsd || openbsd || linux

package pgwire

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

type spyBatchDMLStmt struct {
	kind       sqlast.Kind
	batchCalls atomic.Int64
	singleCall atomic.Int64
	lastBatch  [][2]int64
	handled    bool
	err        error
	affectedFn func(i int, p [2]int64) int64
}

func (s *spyBatchDMLStmt) Kind() sqlast.Kind                                        { return s.kind }
func (s *spyBatchDMLStmt) ReturnsRows() bool                                        { return false }
func (s *spyBatchDMLStmt) NumParams() int                                           { return 1 }
func (s *spyBatchDMLStmt) ParamKind(int) sqldriver.ParamKind                        { return sqldriver.ParamScalar }
func (s *spyBatchDMLStmt) ParamPosition(int) int                                    { return 0 }
func (s *spyBatchDMLStmt) Columns() []string                                        { return nil }
func (s *spyBatchDMLStmt) AppendSchema(c []query.OutputColumn) []query.OutputColumn { return c }
func (s *spyBatchDMLStmt) QueryInto(context.Context, []any, *BackendRows) error {
	return errors.New("not a query")
}
func (s *spyBatchDMLStmt) Exec(context.Context, []any) (sqldriver.Result, error) {
	s.singleCall.Add(1)
	return sqldriver.Result{RowsAffected: 1}, nil
}
func (s *spyBatchDMLStmt) Close() error { return nil }

func (s *spyBatchDMLStmt) ExecDirectPGv3Int64(context.Context, [2]int64, int) (int64, bool, error) {
	s.singleCall.Add(1)
	if s.err != nil {
		return 0, true, s.err
	}
	return 1, true, nil
}

func (s *spyBatchDMLStmt) ExecDirectPGv3Int64Batch(
	_ context.Context,
	params [][2]int64,
	_ int,
	outAffected []int64,
) (bool, error) {
	s.batchCalls.Add(1)
	s.lastBatch = append(s.lastBatch[:0], params...)
	if !s.handled && s.err == nil {
		return false, nil
	}
	if s.err != nil {
		return false, s.err
	}
	for i := range params {
		if s.affectedFn != nil {
			outAffected[i] = s.affectedFn(i, params[i])
		} else {
			outAffected[i] = 1
		}
	}
	return true, nil
}

type spyIdleSession struct{}

func (spyIdleSession) State() sqldriver.SessionState         { return sqldriver.SessionIdle }
func (spyIdleSession) MarkFailed()                           {}
func (spyIdleSession) SetCancelFlag(*query.CancelFlag) error { return nil }
func (spyIdleSession) SetResultLimits(int, int64) error      { return nil }
func (spyIdleSession) SetIntermediateLimit(int64) error      { return nil }
func (spyIdleSession) Prepare(context.Context, string) (BackendStatement, error) {
	return nil, errors.New("unsupported")
}
func (spyIdleSession) Begin(context.Context, sqldriver.TxOptions) error { return nil }
func (spyIdleSession) Commit(context.Context) error                     { return nil }
func (spyIdleSession) Rollback(context.Context) error                   { return nil }
func (spyIdleSession) Savepoint(context.Context, string) error          { return nil }
func (spyIdleSession) ReleaseSavepoint(context.Context, string) error   { return nil }
func (spyIdleSession) RollbackTo(context.Context, string) error         { return nil }
func (spyIdleSession) Tables(context.Context) ([]sqldriver.TableInfo, error) {
	return nil, nil
}
func (spyIdleSession) Close() error { return nil }

func newSpyPipeSession(t *testing.T, spy *spyBatchDMLStmt) (*session, *x5CountingConn) {
	t.Helper()
	conn := &x5CountingConn{}
	s := newSession(nil, conn)
	s.sql = spyIdleSession{}
	s.w.beforeWrite = nil
	st := &prepared{
		sql:        "UPDATE items SET val = val + 1 WHERE id = $1",
		runtime:    spy,
		wireParams: 1,
		paramKinds: []sqldriver.ParamKind{sqldriver.ParamScalar},
		paramTypes: []sqldriver.ParamType{sqldriver.ParamTypeUnspecified},
	}
	s.setStmt("upd", st)
	s.binaryStmts = []*prepared{st}
	return s, conn
}

func buildPGv3PipeUpdates(stmtName string, ids []int64) []byte {
	var out []byte
	var tmp [24]byte
	for _, id := range ids {
		p := strconv.AppendInt(tmp[:0], id, 10)
		out = append(out, buildFusedBES(stmtName, nil, [][]byte{p}, nil)...)
	}
	return out
}

func buildVDB1PipeUpdates(stmtID uint32, ids []int64) []byte {
	out := make([]byte, len(ids)*binExecReq1Len)
	for i, id := range ids {
		off := i * binExecReq1Len
		out[off] = binOpExecInt64
		out[off+1] = binFlagBinaryResult
		binary.BigEndian.PutUint16(out[off+2:off+4], 1)
		binary.BigEndian.PutUint32(out[off+4:off+8], stmtID)
		binary.BigEndian.PutUint64(out[off+8:off+16], uint64(id))
	}
	return out
}

func TestPipeDMLPrebakedReplyTablesExact(t *testing.T) {
	cases := []struct {
		kind sqlast.Kind
		aff  int64
		want []byte
	}{
		{sqlast.KindUpdate, 1, append(append(append([]byte(nil), fusedBindCompleteBytes[:]...), fusedUpdate1Bytes[:]...), fusedReadyIdleBytes[:]...)},
		{sqlast.KindUpdate, 0, append(append(append([]byte(nil), fusedBindCompleteBytes[:]...), fusedUpdate0Bytes[:]...), fusedReadyIdleBytes[:]...)},
		{sqlast.KindDelete, 1, append(append(append([]byte(nil), fusedBindCompleteBytes[:]...), fusedDelete1Bytes[:]...), fusedReadyIdleBytes[:]...)},
		{sqlast.KindDelete, 0, append(append(append([]byte(nil), fusedBindCompleteBytes[:]...), fusedDelete0Bytes[:]...), fusedReadyIdleBytes[:]...)},
	}
	for _, tc := range cases {
		var affs [pipeDMLMaxBatch]int64
		for i := range affs {
			affs[i] = tc.aff
		}
		pre := prebakedPipeDMLReplies(tc.kind, affs[:])
		if len(pre) != pipeDMLMaxBatch*pipeDMLReplyLen {
			t.Fatalf("len=%d want %d", len(pre), pipeDMLMaxBatch*pipeDMLReplyLen)
		}
		for i := range pipeDMLMaxBatch {
			got := pre[i*pipeDMLReplyLen : (i+1)*pipeDMLReplyLen]
			if !bytes.Equal(got, tc.want) {
				t.Fatalf("kind=%v aff=%d slot %d got %x want %x", tc.kind, tc.aff, i, got, tc.want)
			}
		}
	}
	var binAffs [pipeDMLMaxBatch]int64
	for i := range binAffs {
		binAffs[i] = 1
	}
	binPre := prebakedPipeBinDMLReplies(binAffs[:])
	wantBin := []byte{binStatusOK, 0, 0, 0, 1, 0, 0, 0, 0}
	for i := range pipeDMLMaxBatch {
		if !bytes.Equal(binPre[i*binReplyHdrLen:(i+1)*binReplyHdrLen], wantBin) {
			t.Fatalf("vdb1 prebaked slot %d mismatch", i)
		}
	}
}

func TestPipeDMLBatchPGv3ExactAndFailClosed(t *testing.T) {
	ids := make([]int64, 16)
	for i := range ids {
		ids[i] = int64(i + 1)
	}
	req := buildPGv3PipeUpdates("upd", ids)

	t.Run("coalesce_16_single_batch_single_write", func(t *testing.T) {
		spy := &spyBatchDMLStmt{kind: sqlast.KindUpdate, handled: true}
		s, conn := newSpyPipeSession(t, spy)
		got := runSessionBytes(t, s, conn, req)
		if spy.batchCalls.Load() != 1 || spy.singleCall.Load() != 0 {
			t.Fatalf("calls: batch=%d single=%d, want 1/0", spy.batchCalls.Load(), spy.singleCall.Load())
		}
		if len(spy.lastBatch) != 16 {
			t.Fatalf("batch len=%d want 16", len(spy.lastBatch))
		}
		for i, p := range spy.lastBatch {
			if p[0] != int64(i+1) {
				t.Fatalf("param[%d]=%d want %d", i, p[0], i+1)
			}
		}
		if !bytes.Equal(got, pipeUpdate1Replies[:16*pipeDMLReplyLen]) {
			t.Fatalf("reply mismatch: len=%d want %d", len(got), 16*pipeDMLReplyLen)
		}
		if w := conn.writes.Load(); w != 1 {
			t.Fatalf("conn.Write calls=%d want 1", w)
		}
	})

	t.Run("mixed_affected_counts", func(t *testing.T) {
		spy := &spyBatchDMLStmt{
			kind:    sqlast.KindUpdate,
			handled: true,
			affectedFn: func(i int, _ [2]int64) int64 {
				return int64(i % 4)
			},
		}
		s, conn := newSpyPipeSession(t, spy)
		got := runSessionBytes(t, s, conn, req)
		var want []byte
		for i := range 16 {
			want = append(want, fusedBindCompleteBytes[:]...)
			want = appendFusedCommandCompleteDML(want, sqlast.KindUpdate, int64(i%4))
			want = append(want, fusedReadyIdleBytes[:]...)
		}
		if !bytes.Equal(got, want) {
			t.Fatalf("mixed reply mismatch:\ngot:  %q\nwant: %q", got, want)
		}
	})

	t.Run("error_emits_zero_reply_bytes", func(t *testing.T) {
		spy := &spyBatchDMLStmt{kind: sqlast.KindUpdate, err: errors.New("disk full")}
		s, conn := newSpyPipeSession(t, spy)
		var sink bytes.Buffer
		conn.out = &sink
		conn.writes.Store(0)
		conn.in.Reset(req)
		tag, body, err := s.nextMessage(maxMessageBody, 0, waitIdleSession)
		if err != nil {
			t.Fatal(err)
		}
		if derr := s.dispatch(tag, body); derr == nil {
			t.Fatal("expected dispatch error on DataSync failure")
		}
		if sink.Len() != 0 || conn.writes.Load() != 0 {
			t.Fatalf("emitted %d bytes (%d writes) before DataSync success", sink.Len(), conn.writes.Load())
		}
	})

	t.Run("decline_falls_back_per_frame", func(t *testing.T) {
		spy := &spyBatchDMLStmt{kind: sqlast.KindUpdate, handled: false}
		s, conn := newSpyPipeSession(t, spy)
		got := runSessionBytes(t, s, conn, req)
		if spy.singleCall.Load() != 16 {
			t.Fatalf("fallback single calls=%d want 16", spy.singleCall.Load())
		}
		if !bytes.Equal(got, pipeUpdate1Replies[:16*pipeDMLReplyLen]) {
			t.Fatalf("fallback reply mismatch: len=%d", len(got))
		}
	})

	t.Run("stops_at_different_stmt", func(t *testing.T) {
		spy1 := &spyBatchDMLStmt{kind: sqlast.KindUpdate, handled: true}
		spy2 := &spyBatchDMLStmt{kind: sqlast.KindDelete, handled: true}
		s, conn := newSpyPipeSession(t, spy1)
		s.setStmt("del", &prepared{
			sql:        "DELETE FROM items WHERE id = $1",
			runtime:    spy2,
			wireParams: 1,
			paramKinds: []sqldriver.ParamKind{sqldriver.ParamScalar},
			paramTypes: []sqldriver.ParamType{sqldriver.ParamTypeUnspecified},
		})
		combined := append(buildPGv3PipeUpdates("upd", ids[:4]), buildPGv3PipeUpdates("del", ids[:3])...)
		got := runSessionBytes(t, s, conn, combined)
		if spy1.batchCalls.Load() != 1 || len(spy1.lastBatch) != 4 {
			t.Fatalf("upd batch=%d len=%d, want 1/4", spy1.batchCalls.Load(), len(spy1.lastBatch))
		}
		if spy2.batchCalls.Load() != 1 || len(spy2.lastBatch) != 3 {
			t.Fatalf("del batch=%d len=%d, want 1/3", spy2.batchCalls.Load(), len(spy2.lastBatch))
		}
		want := append(append([]byte(nil), pipeUpdate1Replies[:4*pipeDMLReplyLen]...), pipeDelete1Replies[:3*pipeDMLReplyLen]...)
		if !bytes.Equal(got, want) {
			t.Fatalf("combined reply mismatch")
		}
	})
}

func TestPipeDMLBatchVDB1ExactAndFailClosed(t *testing.T) {
	ids := make([]int64, 16)
	for i := range ids {
		ids[i] = int64(100 + i)
	}
	req := buildVDB1PipeUpdates(0, ids)

	t.Run("coalesce_16_single_batch_single_write", func(t *testing.T) {
		spy := &spyBatchDMLStmt{kind: sqlast.KindUpdate, handled: true}
		s, conn := newSpyPipeSession(t, spy)
		var sink bytes.Buffer
		conn.out = &sink
		conn.writes.Store(0)
		conn.in.Reset(req)
		if !s.runOneBinaryTurn() {
			t.Fatal("runOneBinaryTurn returned false")
		}
		if spy.batchCalls.Load() != 1 || spy.singleCall.Load() != 0 {
			t.Fatalf("calls: batch=%d single=%d, want 1/0", spy.batchCalls.Load(), spy.singleCall.Load())
		}
		if !bytes.Equal(sink.Bytes(), pipeBinAffected1Replies[:16*binReplyHdrLen]) {
			t.Fatalf("vdb1 batch reply mismatch: len=%d", sink.Len())
		}
		if w := conn.writes.Load(); w != 1 {
			t.Fatalf("vdb1 conn.Write calls=%d want 1", w)
		}
	})

	t.Run("error_emits_no_ok_replies", func(t *testing.T) {
		spy := &spyBatchDMLStmt{kind: sqlast.KindUpdate, err: errors.New("boom")}
		s, conn := newSpyPipeSession(t, spy)
		var sink bytes.Buffer
		conn.out = &sink
		conn.in.Reset(req)
		if !s.runOneBinaryTurn() {
			t.Fatal("runOneBinaryTurn returned false")
		}
		if sink.Len() == 0 || sink.Bytes()[0] != binStatusError {
			t.Fatalf("expected error reply, got %x", sink.Bytes())
		}
		if bytes.Contains(sink.Bytes(), []byte{binStatusOK, 0, 0, 0, 1}) {
			t.Fatalf("unexpected OK reply emitted on error: %x", sink.Bytes())
		}
	})

	t.Run("decline_falls_back_single", func(t *testing.T) {
		spy := &spyBatchDMLStmt{kind: sqlast.KindUpdate, handled: false}
		s, conn := newSpyPipeSession(t, spy)
		var sink bytes.Buffer
		conn.out = &sink
		conn.in.Reset(req)
		if !s.runOneBinaryTurn() {
			t.Fatal("runOneBinaryTurn returned false")
		}
		if spy.singleCall.Load() != 1 {
			t.Fatalf("expected single fallback call, got %d", spy.singleCall.Load())
		}
		if !bytes.Equal(sink.Bytes(), pipeBinAffected1Replies[:binReplyHdrLen]) {
			t.Fatalf("unexpected single fallback reply: %x", sink.Bytes())
		}
	})
}

func TestPipeDMLReplyStampAndServerZeroAllocsWarm(t *testing.T) {
	var affs1 [pipeDMLMaxBatch]int64
	var affsMix [pipeDMLMaxBatch]int64
	for i := range affs1 {
		affs1[i] = 1
		affsMix[i] = int64(i % 3)
	}
	dst := make([]byte, pipeDMLMaxBatch*pipeDMLReplyLen)
	dst = stampPipeDMLReplies(dst[:0], sqlast.KindUpdate, affs1[:], statusIdle)
	if a := testing.AllocsPerRun(200, func() {
		dst = stampPipeDMLReplies(dst[:0], sqlast.KindUpdate, affs1[:], statusIdle)
	}); a != 0 {
		t.Fatalf("stampPipeDMLReplies prebaked allocs=%.2f want 0", a)
	}
	dst = stampPipeDMLReplies(dst[:0], sqlast.KindUpdate, affsMix[:], statusIdle)
	if a := testing.AllocsPerRun(200, func() {
		dst = stampPipeDMLReplies(dst[:0], sqlast.KindUpdate, affsMix[:], statusIdle)
	}); a != 0 {
		t.Fatalf("stampPipeDMLReplies mixed allocs=%.2f want 0", a)
	}
	if a := testing.AllocsPerRun(200, func() {
		_ = prebakedPipeBinDMLReplies(affs1[:])
	}); a != 0 {
		t.Fatalf("prebakedPipeBinDMLReplies allocs=%.2f want 0", a)
	}

	ids := make([]int64, 16)
	for i := range ids {
		ids[i] = int64(i + 1)
	}
	pgReq := buildPGv3PipeUpdates("upd", ids)
	spyPG := &spyBatchDMLStmt{kind: sqlast.KindUpdate, handled: true}
	sPG, connPG := newSpyPipeSession(t, spyPG)
	connPG.out = io.Discard
	var pgSink []byte
	_ = pgSink
	// Warm once.
	connPG.in.Reset(pgReq)
	tag, body, err := sPG.nextMessage(maxMessageBody, 0, waitIdleSession)
	if err != nil {
		t.Fatal(err)
	}
	if err := sPG.dispatch(tag, body); err != nil {
		t.Fatal(err)
	}
	if a := testing.AllocsPerRun(200, func() {
		connPG.in.Reset(pgReq)
		tg, bd, er := sPG.nextMessage(maxMessageBody, 0, waitIdleSession)
		if er != nil {
			t.Fatal(er)
		}
		if er := sPG.dispatch(tg, bd); er != nil {
			t.Fatal(er)
		}
	}); a != 0 {
		t.Fatalf("PGv3 K=16 pipelined DML batch allocs=%.2f want 0", a)
	}

	binReq := buildVDB1PipeUpdates(0, ids)
	spyBin := &spyBatchDMLStmt{kind: sqlast.KindUpdate, handled: true}
	sBin, connBin := newSpyPipeSession(t, spyBin)
	connBin.out = io.Discard
	connBin.in.Reset(binReq)
	if !sBin.runOneBinaryTurn() {
		t.Fatal("warmup vdb1 batch failed")
	}
	if a := testing.AllocsPerRun(200, func() {
		connBin.in.Reset(binReq)
		if !sBin.runOneBinaryTurn() {
			t.Fatal("vdb1 batch failed")
		}
	}); a != 0 {
		t.Fatalf("VDB1 K=16 pipelined DML batch allocs=%.2f want 0", a)
	}
}

func TestPipeDMLDurableEndToEndAndReopen(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "pipe_dml.vdb")
	openDB := func() (*sqldriver.Database, *Server) {
		db, err := sqldriver.Open(dir)
		if err != nil {
			t.Fatal(err)
		}
		srv, err := NewServer(db, Options{Auth: Trust()})
		if err != nil {
			_ = db.Close()
			t.Fatal(err)
		}
		return db, srv
	}

	db, srv := openDB()
	ctx := context.Background()
	sess, err := db.NewSession(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := sess.Exec(ctx, `CREATE TABLE items (id INT PRIMARY KEY, grp INT NOT NULL, val INT NOT NULL, body TEXT NOT NULL)`); err != nil {
		t.Fatal(err)
	}
	if err := sess.Begin(ctx, sqldriver.TxOptions{}); err != nil {
		t.Fatal(err)
	}
	for id := 1; id <= 64; id++ {
		if _, err := sess.Exec(ctx, fmt.Sprintf(`INSERT INTO items (id, grp, val, body) VALUES (%d, %d, %d, 'row%d')`, id, id%4, id*10, id)); err != nil {
			t.Fatal(err)
		}
	}
	if err := sess.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	_ = sess.Close()

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go func() { _ = srv.Serve(ln) }()

	// PGv3 pipeline K=16 + duplicate PKs (FIFO folding).
	pgc, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	_ = pgc.SetDeadline(time.Now().Add(5 * time.Second))
	pgTrustHandshake(t, pgc)
	parseTestStmt(t, pgc, "upd", `UPDATE items SET val = val + 1 WHERE id = $1`)
	var ids [32]int64
	for i := range ids {
		ids[i] = int64((i % 16) + 1) // every id 1..16 incremented TWICE across 2 waves
	}
	if _, err := pgc.Write(buildPGv3PipeUpdates("upd", ids[:])); err != nil {
		t.Fatal(err)
	}
	var rb [1024]byte
	for i := range 32 {
		n := readPGUntilReady(t, pgc, rb[:])
		if n != pipeDMLReplyLen || rb[0] != msgBindComplete || !bytes.Contains(rb[:n], []byte("UPDATE 1")) {
			t.Fatalf("pgv3 reply %d mismatch: %q", i, rb[:n])
		}
	}
	_ = pgc.Close()

	// VDB1 pipeline over AF_UNIX with duplicate PK in the same batch.
	udir, err := os.MkdirTemp("/tmp", "vpdt")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(udir) })
	sock := filepath.Join(udir, "s")
	uln, err := net.Listen("unix", sock)
	if err != nil {
		t.Fatal(err)
	}
	go func() { _ = srv.Serve(uln) }()
	bc, err := DialBinary("unix", sock, "alice", "appdb")
	if err != nil {
		t.Fatal(err)
	}
	uid, _, err := bc.Prepare(`UPDATE items SET val = val + 1 WHERE id = $1`)
	if err != nil {
		t.Fatal(err)
	}
	vids := make([]int64, 16)
	for i := range vids {
		vids[i] = int64((i % 8) + 1) // ids 1..8 incremented TWICE more in one batch
	}
	total, _, err := bc.ExecInt64Pipeline(uid, vids, nil)
	if err != nil || total != 16 {
		t.Fatalf("vdb1 pipeline: total=%d err=%v, want 16", total, err)
	}
	_ = bc.Close()

	_ = ln.Close()
	_ = uln.Close()
	_ = srv.Close()
	_ = db.Close()

	// Reopen DB from disk and verify exact persisted values.
	db2, srv2 := openDB()
	defer db2.Close()
	defer srv2.Close()
	sess2, err := db2.NewSession(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer sess2.Close()
	for id := 1; id <= 20; id++ {
		want := int64(id * 10)
		if id <= 16 {
			want += 2
		}
		if id <= 8 {
			want += 2
		}
		var cur sqldriver.Cursor
		if err := sess2.QueryInto(ctx, fmt.Sprintf(`SELECT val FROM items WHERE id = %d`, id), nil, &cur); err != nil {
			t.Fatalf("reopen id=%d: %v", id, err)
		}
		if !cur.Next() {
			_ = cur.Close()
			t.Fatalf("reopen id=%d: missing row", id)
		}
		got, ok := cur.Cell(0).Int64()
		_ = cur.Close()
		if !ok {
			t.Fatalf("reopen id=%d: cell not int64", id)
		}
		if got != want {
			t.Fatalf("reopen id=%d val=%d, want %d", id, got, want)
		}
	}
}

func TestPipeDMLRowDescParserPool(t *testing.T) {
	db, srv := setupReactorTestDB(t)
	defer db.Close()
	sqlSess, err := srv.backend.NewSession(context.Background(), SessionIdentity{User: "alice", Database: "appdb"})
	if err != nil {
		t.Fatal(err)
	}
	defer sqlSess.Close()
	s := &session{
		server:       srv,
		sql:          sqlSess,
		typedResults: true,
	}
	p, err := s.prepare("", `SELECT id, val FROM items WHERE id = $1`, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer p.release()
	if s.rowDescParser != nil {
		t.Fatal("expected s.rowDescParser to remain nil when pooled")
	}
	if len(p.cols) != 2 || p.cols[0].tableOID == 0 || p.cols[0].attrNum != 1 {
		t.Fatalf("unexpected enriched metadata: %+v", p.cols)
	}
	s.inferColumnParamOIDs(p, `SELECT id, val FROM items WHERE id = $1`)
	if s.rowDescParser != nil {
		t.Fatal("expected s.rowDescParser to remain nil after inferColumnParamOIDs")
	}
}

func TestReactorInlineRange64AndMutatedCountAll(t *testing.T) {
	db, srv := setupReactorTestDB(t)
	defer db.Close()

	sqlSess, err := srv.backend.NewSession(context.Background(), SessionIdentity{User: "alice", Database: "appdb"})
	if err != nil {
		t.Fatal(err)
	}
	defer sqlSess.Close()
	s := newSession(srv, &x5CountingConn{})
	s.sql = sqlSess
	s.typedResults = true
	s.w.beforeWrite = nil
	defer s.release()

	rngStmt, err := s.prepare("rng", `SELECT id, val FROM items WHERE id BETWEEN $1 AND $2 ORDER BY id`, nil)
	if err != nil {
		t.Fatal(err)
	}
	s.setStmt("rng", rngStmt)
	cntStmt, err := s.prepare("cnt", `SELECT COUNT(*) FROM items`, nil)
	if err != nil {
		t.Fatal(err)
	}
	s.setStmt("cnt", cntStmt)

	// Prime VRS1 caches.
	rngWire := buildFusedBES("rng", nil, [][]byte{[]byte("10"), []byte("73")}, nil)
	rngBodyLen := int(binary.BigEndian.Uint32(rngWire[1:5]))
	rngBody := rngWire[5 : 1+rngBodyLen]
	cntWire := buildFusedBES("cnt", nil, nil, nil)
	cntBodyLen := int(binary.BigEndian.Uint32(cntWire[1:5]))
	cntBody := cntWire[5 : 1+cntBodyLen]

	txBuf := make([]byte, 0, reactorScratchSize)
	out, ok := s.tryFusedBindExecuteSyncInline(rngBody, txBuf[:0], false)
	if !ok {
		// One standard execution warms VRS1 cache; then inline must hit.
		var cur BackendRows
		if qerr := rngStmt.runtime.QueryInto(context.Background(), []any{int64(10), int64(73)}, &cur); qerr != nil {
			t.Fatal(qerr)
		}
		_ = cur.Close()
		out, ok = s.tryFusedBindExecuteSyncInline(rngBody, txBuf[:0], false)
	}
	if !ok || out[0] != msgBindComplete || !bytes.Contains(out, []byte("SELECT 64")) {
		t.Fatalf("inline range64 failed: ok=%v len=%d", ok, len(out))
	}
	if a := testing.AllocsPerRun(200, func() {
		var hit bool
		txBuf, hit = s.tryFusedBindExecuteSyncInline(rngBody, txBuf[:0], false)
		if !hit {
			t.Fatal("inline range64 miss")
		}
	}); a != 0 {
		t.Fatalf("inline range64 allocs=%.2f want 0", a)
	}

	// Mutate table with INSERT + DELETE, then verify inline COUNT(*) stays exact & 0 allocs.
	wSess, err := db.NewSession(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := wSess.Exec(context.Background(), `INSERT INTO items (id, val) VALUES (501, 5010), (502, 5020), (503, 5030)`); err != nil {
		_ = wSess.Close()
		t.Fatal(err)
	}
	if _, err := wSess.Exec(context.Background(), `DELETE FROM items WHERE id = 1`); err != nil {
		_ = wSess.Close()
		t.Fatal(err)
	}
	_ = wSess.Close()

	out, ok = s.tryFusedBindExecuteSyncInline(cntBody, txBuf[:0], false)
	if !ok {
		var cur BackendRows
		if qerr := cntStmt.runtime.QueryInto(context.Background(), nil, &cur); qerr != nil {
			t.Fatal(qerr)
		}
		_ = cur.Close()
		out, ok = s.tryFusedBindExecuteSyncInline(cntBody, txBuf[:0], false)
	}
	if !ok || out[0] != msgBindComplete || !bytes.Contains(out, []byte("202")) {
		t.Fatalf("inline mutated COUNT(*) failed: ok=%v out=%q", ok, out)
	}
	if a := testing.AllocsPerRun(200, func() {
		var hit bool
		txBuf, hit = s.tryFusedBindExecuteSyncInline(cntBody, txBuf[:0], false)
		if !hit {
			t.Fatal("inline mutated COUNT(*) miss")
		}
	}); a != 0 {
		t.Fatalf("inline mutated COUNT(*) allocs=%.2f want 0", a)
	}

	// Live TCP reactor check for Range-64.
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
	parseTestStmt(t, conn, "rng", `SELECT id, val FROM items WHERE id BETWEEN $1 AND $2 ORDER BY id`)
	if _, err := conn.Write(buildFusedBES("rng", nil, [][]byte{[]byte("10"), []byte("73")}, nil)); err != nil {
		t.Fatal(err)
	}
	var rb [8192]byte
	n := readPGUntilReady(t, conn, rb[:])
	if rb[0] != msgBindComplete || !bytes.Contains(rb[:n], []byte("SELECT 64")) {
		t.Fatalf("live TCP reactor range64 mismatch: len=%d", n)
	}
}

func TestPipeInsertPGv3AndVDB1BatchExactAndFailClosed(t *testing.T) {
	// 1. Pre-baked INSERT 0 1 table matches BindComplete + CommandComplete("INSERT 0 1") + ReadyForQuery('I').
	wantOne := append([]byte(nil), fusedBindCompleteBytes[:]...)
	wantOne = append(wantOne, fusedInsert1Bytes[:]...)
	wantOne = append(wantOne, fusedReadyIdleBytes[:]...)
	if len(wantOne) != pipeInsertReplyLen {
		t.Fatalf("pipeInsertReplyLen=%d, want %d", pipeInsertReplyLen, len(wantOne))
	}
	for i := range pipeDMLMaxBatch {
		got := pipeInsert1Replies[i*pipeInsertReplyLen : (i+1)*pipeInsertReplyLen]
		if !bytes.Equal(got, wantOne) {
			t.Fatalf("pipeInsert1Replies[%d] mismatch: got=%x want=%x", i, got, wantOne)
		}
	}

	// 2. End-to-end PGv3 pipelined INSERT batch + VDB1 binOpExecTypedInsert batch.
	db, srv := setupReactorTestDB(t)
	defer db.Close()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	go func() { _ = srv.Serve(ln) }()

	// PGv3: 16 back-to-back Bind+Execute(0)+Sync frames for the same prepared INSERT.
	conn, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
	pgTrustHandshake(t, conn)
	parseTestStmt(t, conn, "ins", `INSERT INTO items (id, val) VALUES ($1, $2)`)
	var wire []byte
	for i := range 16 {
		id := []byte(strconv.Itoa(1000 + i))
		val := []byte(strconv.Itoa((1000 + i) * 7))
		wire = append(wire, buildFusedBES("ins", nil, [][]byte{id, val}, nil)...)
	}
	if _, err := conn.Write(wire); err != nil {
		t.Fatal(err)
	}
	var rb [4096]byte
	for i := range 16 {
		n := readPGUntilReady(t, conn, rb[:])
		if rb[0] != msgBindComplete || !bytes.Contains(rb[:n], []byte("INSERT 0 1")) {
			t.Fatalf("PGv3 pipelined INSERT[%d] mismatch: %q", i, rb[:n])
		}
	}

	// VDB1: 16 back-to-back binOpExecTypedInsert frames.
	bc, err := DialBinary("tcp", ln.Addr().String(), "alice", "appdb")
	if err != nil {
		t.Fatal(err)
	}
	defer bc.Close()
	iid, _, err := bc.Prepare(`INSERT INTO items (id, val) VALUES ($1, $2)`)
	if err != nil {
		t.Fatal(err)
	}
	rows := make([][]BinaryInsertArg, 16)
	for i := range 16 {
		rows[i] = []BinaryInsertArg{
			{IntVal: int64(2000 + i)},
			{IntVal: int64((2000 + i) * 9)},
		}
	}
	total, err := bc.ExecTypedInsertPipeline(iid, rows)
	if err != nil || total != 16 {
		t.Fatalf("VDB1 ExecTypedInsertPipeline: total=%d err=%v, want (16, nil)", total, err)
	}
	// Verify zero allocations warm for binary typed insert frame decoding.
	var frameBuf [32]byte
	frameBuf[0] = binOpExecTypedInsert
	binary.BigEndian.PutUint16(frameBuf[2:4], 2)
	binary.BigEndian.PutUint32(frameBuf[4:8], iid)
	frameBuf[8] = binTypedArgInt64
	binary.BigEndian.PutUint64(frameBuf[9:17], 42)
	frameBuf[17] = binTypedArgInt64
	binary.BigEndian.PutUint64(frameBuf[18:26], 99)
	var dstRow sqldriver.DirectInsertRow
	if a := testing.AllocsPerRun(200, func() {
		_, _, _, ok := decodeBinaryTypedInsertFrame(frameBuf[:26], &dstRow)
		if !ok {
			t.Fatal("decode failed")
		}
	}); a != 0 {
		t.Fatalf("decodeBinaryTypedInsertFrame allocs=%.2f want 0", a)
	}
	// Verify every inserted row is readable via PGv3.
	q := `SELECT COUNT(*) FROM items WHERE id >= 1000`
	qMsg := make([]byte, 5+len(q)+1)
	qMsg[0] = msgQuery
	binary.BigEndian.PutUint32(qMsg[1:5], uint32(4+len(q)+1))
	copy(qMsg[5:], q)
	if _, err := conn.Write(qMsg); err != nil {
		t.Fatal(err)
	}
	n := readPGUntilReady(t, conn, rb[:])
	if !bytes.Contains(rb[:n], []byte("32")) {
		t.Fatalf("inserted row count reply = %q, want containing 32", rb[:n])
	}
}

func TestStickyWorkerInlineDMLLoopPGv3AndVDB1(t *testing.T) {
	db, srv := setupReactorTestDB(t)
	defer db.Close()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	go func() { _ = srv.Serve(ln) }()

	// PGv3: UPDATE (single loop hitting sticky inline DML) -> pipe=8 UPDATE ->
	// SELECT (transitions cleanly back to reactor) -> UPDATE -> Terminate.
	conn, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
	pgTrustHandshake(t, conn)
	parseTestStmt(t, conn, "upd", `UPDATE items SET val = val + 1 WHERE id = $1`)
	parseTestStmt(t, conn, "sel", `SELECT id, val FROM items WHERE id = $1`)

	var rb [4096]byte
	const targetID = 7
	// Send 10 sequential single UPDATEs (op 1 enters worker; ops 2..10 run directly on sticky loop).
	for i := range 10 {
		if _, err := conn.Write(buildFusedBES("upd", nil, [][]byte{[]byte(strconv.Itoa(targetID))}, nil)); err != nil {
			t.Fatal(err)
		}
		n := readPGUntilReady(t, conn, rb[:])
		if rb[0] != msgBindComplete || !bytes.Contains(rb[:n], []byte("UPDATE 1")) {
			t.Fatalf("single UPDATE[%d] reply mismatch: %q", i, rb[:n])
		}
	}
	// Send pipe=8 UPDATE batch on the same sticky worker.
	var batch []byte
	for range 8 {
		batch = append(batch, buildFusedBES("upd", nil, [][]byte{[]byte(strconv.Itoa(targetID))}, nil)...)
	}
	if _, err := conn.Write(batch); err != nil {
		t.Fatal(err)
	}
	for i := range 8 {
		n := readPGUntilReady(t, conn, rb[:])
		if rb[0] != msgBindComplete || !bytes.Contains(rb[:n], []byte("UPDATE 1")) {
			t.Fatalf("pipe=8 UPDATE[%d] reply mismatch: %q", i, rb[:n])
		}
	}
	// Single UPDATE followed immediately by Terminate in the same TCP write.
	var tail []byte
	tail = append(tail, buildFusedBES("upd", nil, [][]byte{[]byte(strconv.Itoa(targetID))}, nil)...)
	tail = append(tail, msgTerminate, 0, 0, 0, 4)

	// Transition from sticky DML loop back to SELECT (7*10 + 18 = 88).
	if _, err := conn.Write(buildFusedBES("sel", nil, [][]byte{[]byte(strconv.Itoa(targetID))}, nil)); err != nil {
		t.Fatal(err)
	}
	n := readPGUntilReady(t, conn, rb[:])
	if rb[0] != msgBindComplete || !bytes.Contains(rb[:n], []byte("SELECT 1")) || !bytes.Contains(rb[:n], []byte("88")) {
		t.Fatalf("SELECT after sticky UPDATEs mismatch: %q", rb[:n])
	}

	// Send trailing UPDATE + Terminate on the same write.
	if _, err := conn.Write(tail); err != nil {
		t.Fatal(err)
	}
	n = readPGUntilReady(t, conn, rb[:])
	if rb[0] != msgBindComplete || !bytes.Contains(rb[:n], []byte("UPDATE 1")) {
		t.Fatalf("trailing UPDATE+Terminate reply mismatch: %q", rb[:n])
	}

	// VDB1: repeated single UPDATEs + pipe=8 UPDATEs + typed INSERTs on sticky loop.
	bc, err := DialBinary("tcp", ln.Addr().String(), "alice", "appdb")
	if err != nil {
		t.Fatal(err)
	}
	defer bc.Close()
	uid, _, err := bc.Prepare(`UPDATE items SET val = val + 1 WHERE id = $1`)
	if err != nil {
		t.Fatal(err)
	}
	iid, _, err := bc.Prepare(`INSERT INTO items (id, val) VALUES ($1, $2)`)
	if err != nil {
		t.Fatal(err)
	}
	sid, _, err := bc.Prepare(`SELECT val FROM items WHERE id = $1`)
	if err != nil {
		t.Fatal(err)
	}
	var dst [128]byte
	for i := range 6 {
		aff, _, err := bc.ExecInt64(uid, targetID, dst[:0])
		if err != nil || aff != 1 {
			t.Fatalf("VDB1 single UPDATE[%d]: aff=%d err=%v", i, aff, err)
		}
	}
	ids := make([]int64, 8)
	for i := range ids {
		ids[i] = targetID
	}
	if total, _, err := bc.ExecInt64Pipeline(uid, ids, dst[:0]); err != nil || total != 8 {
		t.Fatalf("VDB1 pipe=8 UPDATE: total=%d err=%v", total, err)
	}
	insRows := make([][]BinaryInsertArg, 4)
	for i := range insRows {
		insRows[i] = []BinaryInsertArg{{IntVal: int64(3000 + i)}, {IntVal: int64(42 + i)}}
	}
	if total, err := bc.ExecTypedInsertPipeline(iid, insRows); err != nil || total != 4 {
		t.Fatalf("VDB1 pipe=4 INSERT: total=%d err=%v", total, err)
	}
	// Verify final value via VDB1 SELECT: 88 + 1 + 6 + 8 = 103.
	rows, payload, err := bc.ExecInt64(sid, targetID, dst[:0])
	if err != nil || rows != 1 {
		t.Fatalf("VDB1 SELECT after sticky DML: rows=%d err=%v", rows, err)
	}
	// Binary int8 DataRow: 'D'(1)+len(4)+cols(2)+flen(4)+val(8)
	if len(payload) < 19 || int64(binary.BigEndian.Uint64(payload[len(payload)-8:])) != 103 {
		t.Fatalf("VDB1 final val mismatch: payload=%x", payload)
	}

	// Verify prebakedPipeDMLReply1 returns exact 25-byte stamps with 0 allocs.
	for _, tc := range []struct {
		kind sqlast.Kind
		aff  int64
		want string
	}{
		{sqlast.KindUpdate, 1, "UPDATE 1"},
		{sqlast.KindUpdate, 0, "UPDATE 0"},
		{sqlast.KindDelete, 1, "DELETE 1"},
		{sqlast.KindDelete, 0, "DELETE 0"},
	} {
		got := prebakedPipeDMLReply1(tc.kind, tc.aff)
		if len(got) != pipeDMLReplyLen || got[0] != msgBindComplete || !bytes.Contains(got, []byte(tc.want)) {
			t.Fatalf("prebakedPipeDMLReply1(%v,%d) = %q, want %s", tc.kind, tc.aff, got, tc.want)
		}
	}
	if prebakedPipeDMLReply1(sqlast.KindUpdate, 2) != nil {
		t.Fatal("expected nil prebaked reply for affected=2")
	}
}
