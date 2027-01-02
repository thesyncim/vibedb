package pgwire

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"strings"
	"testing"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

type stubDirectAbortStmt struct {
	BackendStatement
	flushPayload []byte
	handled      bool
	retErr       error
}

func (s *stubDirectAbortStmt) Kind() sqlast.Kind { return sqlast.KindSelect }
func (s *stubDirectAbortStmt) ReturnsRows() bool { return true }
func (s *stubDirectAbortStmt) NumParams() int    { return 1 }

func (s *stubDirectAbortStmt) WriteDirectPGv3(
	_ context.Context, dst []byte, _ []int32, _ []int16, _ []any, flush func([]byte) error,
) ([]byte, int64, bool, error) {
	if len(s.flushPayload) > 0 {
		dst = append(dst, s.flushPayload...)
		_ = flush(dst)
		dst = dst[:0]
	}
	return dst, 0, s.handled, s.retErr
}

func (s *stubDirectAbortStmt) WriteDirectPGv3Int64(
	_ context.Context, dst []byte, _ []int32, _ []int16, _ [2]int64, _ int, flush func([]byte) error,
) ([]byte, int64, bool, error) {
	if len(s.flushPayload) > 0 {
		dst = append(dst, s.flushPayload...)
		_ = flush(dst)
		dst = dst[:0]
	}
	return dst, 0, s.handled, s.retErr
}

func (s *stubDirectAbortStmt) WriteDirectPGv3Params(
	_ context.Context, dst []byte, _ []int32, _ []int16, _ *[sqldriver.DirectWireMaxParams]sqldriver.DirectWireParam, _ int, flush func([]byte) error,
) ([]byte, int64, bool, error) {
	if len(s.flushPayload) > 0 {
		dst = append(dst, s.flushPayload...)
		_ = flush(dst)
		dst = dst[:0]
	}
	return dst, 0, s.handled, s.retErr
}

func (s *stubDirectAbortStmt) Close() error { return nil }

func TestPreparedDirectReadLifetime(t *testing.T) {
	st := &stubDirectAbortStmt{}
	p := prepared{runtime: st}
	p.configureDirectReads()
	if p.directWriter != st || p.paramsWriter != st || p.portalWriter != st {
		t.Fatal("direct read capabilities missing")
	}
	p.release()
	if p.runtime != nil || p.directWriter != nil || p.paramsWriter != nil || p.portalWriter != nil {
		t.Fatal("released prepared statement retained a writer")
	}
}

type stubIdleSession struct {
	BackendSession
	tables []sqldriver.TableInfo
}

func (s *stubIdleSession) State() sqldriver.SessionState { return sqldriver.SessionIdle }
func (s *stubIdleSession) Tables(context.Context) ([]sqldriver.TableInfo, error) {
	return s.tables, nil
}

func newPipeTestSession(t *testing.T, sqlSess BackendSession) (*session, net.Conn) {
	t.Helper()
	srvConn, cliConn := net.Pipe()
	t.Cleanup(func() {
		_ = srvConn.Close()
		_ = cliConn.Close()
	})
	s := &session{
		conn: srvConn,
		r:    newReader(srvConn, 4096),
		w:    newWriter(srvConn, 4096),
		sql:  sqlSess,
	}
	return s, cliConn
}

func readPGMessages(t *testing.T, r *bufio.Reader) []backendMessage {
	t.Helper()
	var out []backendMessage
	for {
		tag, err := r.ReadByte()
		if err != nil {
			t.Fatalf("read tag: %v", err)
		}
		var sz [4]byte
		if _, err := io.ReadFull(r, sz[:]); err != nil {
			t.Fatalf("read len: %v", err)
		}
		n := int(binary.BigEndian.Uint32(sz[:])) - 4
		body := make([]byte, n)
		if _, err := io.ReadFull(r, body); err != nil {
			t.Fatalf("read body: %v", err)
		}
		out = append(out, backendMessage{tag: tag, body: body})
		if tag == msgReadyForQuery {
			return out
		}
	}
}

func TestFusedReadReleasesBorrowedParams(t *testing.T) {
	s, _ := newPipeTestSession(t, &stubIdleSession{})
	stmt := &prepared{
		runtime: &stubDirectAbortStmt{handled: true},
		cols:    []column{{name: "x", typ: typeText}}, directColOIDs: []int32{oidText},
		wireParams: 2, paramOIDs: []int32{oidText, oidText},
	}
	stmt.configureDirectReads()
	s.statements.set("text", stmt)
	for _, valid := range []bool{false, true} {
		last := []byte{0xff} // fail after binding the first text span
		if valid {
			last = []byte("valid")
		}
		body := bindMsg("", "text", nil, [][]byte{[]byte("borrowed"), last}, nil)
		_, handled := s.tryFusedBindExecuteSyncInline(body, nil, false)
		if handled != valid {
			t.Fatalf("valid=%t handled=%t", valid, handled)
		}
		for i, arg := range s.fusedFlusher.wireParams {
			if arg.Raw != nil {
				t.Fatalf("valid=%t parameter %d retained input", valid, i)
			}
		}
	}
}

func TestDirectPGv3PartialFlushNeverFallsBack(t *testing.T) {
	t.Run("unhandled_after_flush", func(t *testing.T) {
		s, cli := newPipeTestSession(t, &stubIdleSession{})
		drained := make(chan struct{})
		go func() {
			defer close(drained)
			_, _ = io.ReadAll(cli)
		}()
		stmt := &prepared{
			sql:           "SELECT 1",
			directColOIDs: []int32{oidInt8},
			runtime:       &stubDirectAbortStmt{flushPayload: []byte("D\x00\x00\x00\x06\x00\x00"), handled: false},
		}
		stmt.configureDirectReads()
		p := &portal{stmt: stmt}
		handled, err := s.tryExecuteDirectPGv3(p, sqlast.KindSelect, 0)
		_ = s.conn.Close()
		<-drained
		if !handled {
			t.Fatal("expected handled=true after partial flush")
		}
		var pg *pgError
		if !errors.As(err, &pg) || pg.code != sqlstateInternalError {
			t.Fatalf("err = %v, want %s", err, sqlstateInternalError)
		}
	})

	t.Run("error_after_flush_clears_cancel_and_maps_error", func(t *testing.T) {
		s, cli := newPipeTestSession(t, &stubIdleSession{})
		drained := make(chan struct{})
		go func() {
			defer close(drained)
			_, _ = io.ReadAll(cli)
		}()
		s.queryCancel.Cancel()
		stmt := &prepared{
			sql:           "SELECT 1",
			directColOIDs: []int32{oidInt8},
			runtime:       &stubDirectAbortStmt{flushPayload: []byte("D\x00\x00\x00\x06\x00\x00"), handled: true, retErr: context.Canceled},
		}
		stmt.configureDirectReads()
		p := &portal{stmt: stmt}
		handled, err := s.tryExecuteDirectPGv3(p, sqlast.KindSelect, 0)
		_ = s.conn.Close()
		<-drained
		if !handled || err == nil {
			t.Fatalf("got (handled=%v, err=%v), want (true, non-nil)", handled, err)
		}
		if s.takeCancel() {
			t.Fatal("cancel flag leaked after partial flush error")
		}
	})
}

func TestFusedBESPartialFlushKeepsConnectionAlive(t *testing.T) {
	cases := []struct {
		name     string
		handled  bool
		retErr   error
		wantCode string
	}{
		{"cancel_after_flush", true, context.Canceled, sqlstateQueryCanceled},
		{"unhandled_after_flush", false, nil, sqlstateInternalError},
	}
	for _, tc := range cases {
		for _, mode := range []string{"int64", "params"} {
			t.Run(tc.name+"/"+mode, func(t *testing.T) {
				s, cli := newPipeTestSession(t, &stubIdleSession{})
				st := &stubDirectAbortStmt{
					flushPayload: []byte{msgDataRow, 0, 0, 0, 6, 0, 0},
					handled:      tc.handled,
					retErr:       tc.retErr,
				}
				stmt := &prepared{
					name:          "s1",
					sql:           "SELECT $1",
					cols:          []column{{name: "x", typ: typeInt8}},
					directColOIDs: []int32{oidInt8},
					wireParams:    1,
					paramOIDs:     []int32{oidInt8},
					runtime:       st,
				}
				stmt.configureDirectReads()
				s.statements.set("s1", stmt)

				bindBody := bindMsg("", "s1", nil, [][]byte{[]byte("7")}, nil)
				var raw bytes.Buffer
				raw.WriteByte(msgBind)
				var lenBuf [4]byte
				binary.BigEndian.PutUint32(lenBuf[:], uint32(len(bindBody)+4))
				raw.Write(lenBuf[:])
				raw.Write(bindBody)
				raw.Write(fusedExecuteSyncBytes[:])

				s.r = newReader(bytes.NewReader(raw.Bytes()), 4096)
				_, _, err := s.r.next(4096)
				if err != nil {
					t.Fatal(err)
				}

				done := make(chan []backendMessage, 1)
				go func() {
					done <- readPGMessages(t, bufio.NewReader(cli))
				}()

				var (
					handled bool
					ferr    error
				)
				tail, ok := s.peekFusedTail()
				if !ok {
					t.Fatal("expected buffered fused tail")
				}
				tailLen, desc := fusedSelectTail(tail)
				var view pgBindView
				if !parseBindZeroCopy(bindBody, &view) {
					t.Fatal("parseBindZeroCopy failed")
				}
				if mode == "int64" {
					handled, ferr = s.execFusedReadBurst(tail, tailLen, desc, []byte("s1"), stmt, [2]int64{7}, 1, nil)
				} else {
					var wp [sqldriver.DirectWireMaxParams]sqldriver.DirectWireParam
					s.fusedFlusher.wireParams = wp
					handled, ferr = s.execFusedParamsReadBurst(tail, tailLen, desc, []byte("s1"), stmt, 1, nil)
				}
				msgs := <-done
				if !handled || ferr != nil {
					t.Fatalf("got (handled=%v, err=%v), want (true, nil)", handled, ferr)
				}
				expectError(t, msgs, tc.wantCode)
				if s.r.br.Buffered() != 0 {
					t.Fatalf("reader left %d unconsumed bytes", s.r.br.Buffered())
				}
			})
		}
	}
}

func TestFastDMLRespectsDefaultTransactionReadOnly(t *testing.T) {
	db := testDatabase(t, "ro_items", nil)
	srv, err := NewServer(db, Options{Auth: Trust(), Database: "rodb"})
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Close()

	c := dial(t, srv)
	c.startup(map[string]string{"user": "alice", "database": "rodb"})
	requireWireOK(t, c.query(`CREATE TABLE ro_t (id BIGINT PRIMARY KEY, v TEXT)`))
	requireWireOK(t, c.query(`INSERT INTO ro_t (id, v) VALUES (1, 'seed')`))
	requireWireOK(t, c.query(`SET default_transaction_read_only = on`))

	// Simple INSERT must not bypass default_transaction_read_only via fast/shaped hooks.
	expectError(t, c.query(`INSERT INTO ro_t (id, v) VALUES (2, 'bad')`), sqlstateReadOnlyTransaction)
	expectError(t, c.query(`UPDATE ro_t SET v = 'bad' WHERE id = 1`), sqlstateReadOnlyTransaction)
	expectError(t, c.query(`DELETE FROM ro_t WHERE id = 1`), sqlstateReadOnlyTransaction)

	// Extended DML must also fail with 25006.
	c.send(msgParse, parseMsg("ins_ro", `INSERT INTO ro_t (id, v) VALUES ($1, $2)`, oidInt8, oidText))
	c.send(msgBind, bindMsg("", "ins_ro", nil, [][]byte{[]byte("3"), []byte("bad")}, nil))
	c.send(msgExecute, executeMsg("", 0))
	c.send(msgSync, nil)
	expectError(t, c.until(msgReadyForQuery), sqlstateReadOnlyTransaction)

	// Direct session helper check for isolation level + read_only gating.
	s, _ := newPipeTestSession(t, &stubIdleSession{})
	s.setParamRaw("default_transaction_read_only", "on")
	if s.fusedIdleWrite() {
		t.Fatal("fusedIdleWrite must be false when default_transaction_read_only=on")
	}
	stmt := &prepared{pipelineDeferred: true}
	if s.canDeferPipeline(stmt) {
		t.Fatal("canDeferPipeline must be false when default_transaction_read_only=on")
	}
	s.setParamRaw("default_transaction_read_only", "off")
	s.setParamRaw("default_transaction_isolation", "serializable")
	if s.fusedIdleWrite() {
		t.Fatal("fusedIdleWrite must be false for serializable isolation")
	}
	if s.canDeferPipeline(stmt) {
		t.Fatal("canDeferPipeline must be false for serializable isolation")
	}
}

func TestBinaryWireCursorFallbackAllRowsParamOrderAndRelease(t *testing.T) {
	const nRows = 400
	payload := strings.Repeat("x", 256) // 400 * ~280 bytes > 100 KiB (> 64 KiB retainedBuffer)
	docs := make([]string, nRows)
	for i := range docs {
		docs[i] = `{"id":` + itoa(i) + `,"payload":"` + payload + `"}`
	}
	db := testDatabase(t, "bw_large", docs)
	srv, err := NewServer(db, Options{Auth: Trust()})
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Close()

	sqlSess, err := srv.backend.NewSession(context.Background(), SessionIdentity{User: "u"})
	if err != nil {
		t.Fatal(err)
	}
	defer sqlSess.Close()

	srvConn, cliConn := net.Pipe()
	defer srvConn.Close()
	defer cliConn.Close()

	s := &session{
		conn: srvConn,
		r:    newReader(srvConn, 4096),
		w:    newWriter(srvConn, 4096),
		sql:  sqlSess,
	}
	stmt, err := s.prepare("", `SELECT payload, $2, $1 FROM bw_large WHERE id >= $1 AND id < $2`, []int32{oidInt8, oidInt8})
	if err != nil {
		t.Fatal(err)
	}
	defer stmt.release()
	stmt.directWriter = nil // force cursor fallback path

	done := make(chan []byte, 1)
	go func() {
		var buf bytes.Buffer
		var hdr [binReplyHdrLen]byte
		if _, err := io.ReadFull(cliConn, hdr[:]); err != nil {
			t.Errorf("read hdr: %v", err)
			done <- nil
			return
		}
		buf.Write(hdr[:])
		bodyLen := int(binary.BigEndian.Uint32(hdr[5:9]))
		body := make([]byte, bodyLen)
		if _, err := io.ReadFull(cliConn, body); err != nil {
			t.Errorf("read body: %v", err)
			done <- nil
			return
		}
		buf.Write(body)
		done <- buf.Bytes()
	}()

	if !s.execBinaryWorker(stmt, 0, [2]int64{10, 390}, 2) {
		t.Fatal("execBinaryWorker returned false")
	}
	reply := <-done
	if len(reply) < binReplyHdrLen {
		t.Fatal("short reply")
	}
	if reply[0] != binStatusOK {
		t.Fatalf("status = %d, want OK", reply[0])
	}
	gotRows := binary.BigEndian.Uint32(reply[1:5])
	if gotRows != 380 {
		t.Fatalf("rowCount = %d, want 380 (response bytes=%d)", gotRows, len(reply))
	}
	if len(reply) <= retainedBuffer {
		t.Fatalf("expected reply > %d bytes, got %d", retainedBuffer, len(reply))
	}
	// Check that paramOrder remapping put $2 (390) before $1 (10) in first DataRow.
	off := binReplyHdrLen
	if reply[off] != msgDataRow {
		t.Fatalf("first frame tag = %q, want D", reply[off])
	}
	rowEnd := off + 1 + int(binary.BigEndian.Uint32(reply[off+1:off+5]))
	colOff := off + 7 // skip tag, len, ncols
	col0Len := int(binary.BigEndian.Uint32(reply[colOff : colOff+4]))
	colOff += 4 + col0Len
	col1Len := int(binary.BigEndian.Uint32(reply[colOff : colOff+4]))
	col1 := string(reply[colOff+4 : colOff+4+col1Len])
	colOff += 4 + col1Len
	col2Len := int(binary.BigEndian.Uint32(reply[colOff : colOff+4]))
	col2 := string(reply[colOff+4 : colOff+4+col2Len])
	if col1 != "390" || col2 != "10" || colOff+4+col2Len != rowEnd {
		t.Fatalf("paramOrder mismatch: col1=%q col2=%q, want 390 and 10", col1, col2)
	}
	// Verify s.rows.release() cleared borrowed cell slices.
	for i := range s.rows.cols {
		if s.rows.cols[i].cells != nil {
			t.Fatalf("s.rows.cols[%d].cells not released", i)
		}
	}
}

func itoa(n int) string {
	var buf [20]byte
	i := len(buf)
	if n == 0 {
		return "0"
	}
	for n > 0 {
		i--
		buf[i] = byte('0' + n%10)
		n /= 10
	}
	return string(buf[i:])
}

func TestFusedBESValidation(t *testing.T) {
	if validResultFormats([]int16{0, 1}) != true {
		t.Fatal("0,1 should be valid")
	}
	if validResultFormats([]int16{0, 2}) != false {
		t.Fatal("format code 2 must be rejected")
	}

	// Text out-of-range int2/int4 and disallowed OIDs.
	for _, tc := range []struct {
		name string
		fmts []int16
		raw  []byte
		oid  int32
		want bool
	}{
		{"bin_oid0", []int16{formatBinary}, encodeBinaryInt64(1), 0, false},
		{"text_oidText", []int16{formatText}, []byte("42"), oidText, false},
		{"text_int2_ok", []int16{formatText}, []byte("32767"), oidInt2, true},
		{"text_int2_overflow", []int16{formatText}, []byte("32768"), oidInt2, false},
		{"text_int4_ok", []int16{formatText}, []byte("-2147483648"), oidInt4, true},
		{"text_int4_overflow", []int16{formatText}, []byte("2147483648"), oidInt4, false},
		{"invalid_fmt_code", []int16{2}, []byte("1"), oidInt8, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			body := bindMsg("", "s", tc.fmts, [][]byte{tc.raw}, nil)
			var view pgBindView
			if !parseBindZeroCopy(body, &view) {
				if tc.want {
					t.Fatal("parseBindZeroCopy unexpectedly failed")
				}
				return
			}
			_, _, got := decodeFusedInt64Strict(&view, body, 0, tc.oid)
			if got != tc.want {
				t.Fatalf("decodeFusedInt64Strict = %v, want %v", got, tc.want)
			}
		})
	}

	// decodeFusedInsertArg validation.
	for _, tc := range []struct {
		name string
		fmt  int16
		raw  []byte
		oid  int32
		want bool
	}{
		{"bin_oid0", formatBinary, []byte("abc"), 0, false},
		{"fmt2", 2, []byte("abc"), oidText, false},
		{"invalid_utf8", formatText, []byte{0xff, 0xfe}, oidText, false},
		{"embedded_nul", formatText, []byte{'a', 0, 'b'}, oidVarchar, false},
		{"valid_text", formatText, []byte("hello"), oidText, true},
		{"int2_overflow", formatText, []byte("40000"), oidInt2, false},
		{"bin_text_valid", formatBinary, []byte("hello"), oidText, true},
	} {
		t.Run("insert/"+tc.name, func(t *testing.T) {
			body := bindMsg("", "ins", []int16{tc.fmt}, [][]byte{tc.raw}, nil)
			var view pgBindView
			if !parseBindZeroCopy(body, &view) {
				if tc.want {
					t.Fatal("parseBindZeroCopy unexpectedly failed")
				}
				return
			}
			var out sqldriver.DirectInsertArg
			if got := decodeFusedInsertArg(&view, body, 0, tc.oid, &out); got != tc.want {
				t.Fatalf("decodeFusedInsertArg = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestDirectPipelineDrainSuppressesSameSyncAfterError(t *testing.T) {
	s, cli := newPipeTestSession(t, &stubIdleSession{})
	s.directPool = make(chan *directPooledSession, 4)
	makePooled := func(kind sqlast.Kind, rows int64, err error) *directPooledSession {
		p := &directPooledSession{
			doneCh:  make(chan struct{}, 1),
			resKind: kind,
			resRows: rows,
			resErr:  err,
		}
		p.doneCh <- struct{}{}
		return p
	}
	p1 := makePooled(sqlast.KindInsert, 0, newError(sqlstateUniqueViolation, "dup"))
	p2 := makePooled(sqlast.KindInsert, 1, nil)
	p3 := makePooled(sqlast.KindInsert, 1, nil)
	s.directPending = []pendingDirectExec{
		{kind: pendingDirectParseComplete},
		{kind: pendingDirectBindComplete},
		{kind: pendingDirectNoData},
		{kind: pendingDirectExecResult, pooled: p1, text: "INSERT 1"},
		// Same Sync batch — must be suppressed after p1 fails.
		{kind: pendingDirectParseComplete},
		{kind: pendingDirectBindComplete},
		{kind: pendingDirectNoData},
		{kind: pendingDirectExecResult, pooled: p2, text: "INSERT 2"},
		{kind: pendingDirectReadyForQuery, txStatus: statusIdle},
		// Next Sync batch — must be emitted normally after ReadyForQuery clears failed.
		{kind: pendingDirectParseComplete},
		{kind: pendingDirectBindComplete},
		{kind: pendingDirectNoData},
		{kind: pendingDirectExecResult, pooled: p3, text: "INSERT 3"},
		{kind: pendingDirectReadyForQuery, txStatus: statusIdle},
	}

	gotCh := make(chan []byte, 1)
	go func() {
		r := bufio.NewReader(cli)
		var tags []byte
		rfqs := 0
		for rfqs < 2 {
			tag, err := r.ReadByte()
			if err != nil {
				t.Errorf("read tag: %v", err)
				break
			}
			var sz [4]byte
			if _, err := io.ReadFull(r, sz[:]); err != nil {
				t.Errorf("read len: %v", err)
				break
			}
			n := int(binary.BigEndian.Uint32(sz[:])) - 4
			if _, err := io.CopyN(io.Discard, r, int64(n)); err != nil {
				t.Errorf("read body: %v", err)
				break
			}
			tags = append(tags, tag)
			if tag == msgReadyForQuery {
				rfqs++
			}
		}
		gotCh <- tags
	}()

	if err := s.drainDirectPending(); err != nil {
		t.Fatalf("drainDirectPending: %v", err)
	}
	got := <-gotCh
	want := []byte{
		msgParseComplete, msgBindComplete, msgNoData, msgErrorResponse, msgReadyForQuery,
		msgParseComplete, msgBindComplete, msgNoData, msgCommandComplete, msgReadyForQuery,
	}
	if !bytes.Equal(got, want) {
		t.Fatalf("wire tags = %q, want %q", string(got), string(want))
	}
	if s.failed {
		t.Fatal("s.failed must be cleared after ReadyForQuery")
	}
	if len(s.directPool) != 3 {
		t.Fatalf("directPool len = %d, want 3", len(s.directPool))
	}
}

func TestDirectPipelineConflictAnalysis(t *testing.T) {
	// UPDATE assigning its WHERE column must clear keyCol.
	updKey := analyzeDirectPipelineSpec(`UPDATE items SET id = ? WHERE id = ?`)
	if updKey.keyCol != "" {
		t.Fatalf("UPDATE assigning WHERE column kept keyCol=%q", updKey.keyCol)
	}

	tables := []sqldriver.TableInfo{
		{
			Name:       "solo",
			PrimaryKey: "/id",
		},
		{
			Name:       "with_unique",
			PrimaryKey: "/id",
			Indexes:    []sqldriver.IndexInfo{{Name: "uq_email", Unique: true, Paths: []string{"/email"}}},
		},
		{
			Name:       "parent",
			PrimaryKey: "/id",
		},
		{
			Name:        "child",
			PrimaryKey:  "/id",
			ForeignKeys: []sqldriver.ForeignKeyInfo{{Name: "fk_p", Columns: []string{"pid"}, RefTable: "parent", RefColumns: []string{"id"}}},
		},
		{
			Name:       "triggered",
			PrimaryKey: "/id",
			Triggers:   []sqldriver.TriggerInfo{{Name: "tr1"}},
		},
	}
	s, _ := newPipeTestSession(t, &stubIdleSession{tables: tables})

	// Safe sole PK INSERT/UPDATE.
	if spec := s.refineDirectPipelineSpec(analyzeDirectPipelineSpec(`INSERT INTO solo (id, note) VALUES (?, ?)`)); spec.keyCol != "id" {
		t.Fatalf("solo INSERT keyCol = %q, want id", spec.keyCol)
	}
	// INSERT whose col 0 is not the PK.
	if spec := s.refineDirectPipelineSpec(analyzeDirectPipelineSpec(`INSERT INTO solo (note, id) VALUES (?, ?)`)); spec.keyCol != "" {
		t.Fatalf("non-PK col0 INSERT kept keyCol=%q", spec.keyCol)
	}
	// Secondary unique index.
	if spec := s.refineDirectPipelineSpec(analyzeDirectPipelineSpec(`INSERT INTO with_unique (id, email) VALUES (?, ?)`)); spec.keyCol != "" {
		t.Fatalf("table with secondary unique kept keyCol=%q", spec.keyCol)
	}
	// Table with outgoing FK.
	if spec := s.refineDirectPipelineSpec(analyzeDirectPipelineSpec(`INSERT INTO child (id, pid) VALUES (?, ?)`)); spec.keyCol != "" {
		t.Fatalf("table with outgoing FK kept keyCol=%q", spec.keyCol)
	}
	// Table referenced by another table's FK.
	if spec := s.refineDirectPipelineSpec(analyzeDirectPipelineSpec(`DELETE FROM parent WHERE id = ?`)); spec.keyCol != "" {
		t.Fatalf("table referenced by FK kept keyCol=%q", spec.keyCol)
	}
	// Table with trigger.
	if spec := s.refineDirectPipelineSpec(analyzeDirectPipelineSpec(`INSERT INTO triggered (id, note) VALUES (?, ?)`)); spec.keyCol != "" {
		t.Fatalf("table with trigger kept keyCol=%q", spec.keyCol)
	}
}

func TestCopyExactDecimalAndBinaryTimeGuards(t *testing.T) {
	for _, sqlType := range []string{"NUMERIC", "NUMERIC(18,2)", "DECIMAL", "DECIMAL(10,4)", "MONEY"} {
		info := sqldriver.ColumnInfo{Path: "/v", Types: sqlast.TypeNumber, SQLType: sqlType}
		kind := resolveCopyBinaryKind(info)
		for _, fmtKind := range []copyFormat{copyFormatText, copyFormatCSV, copyFormatBinary} {
			if _, ok := copyStageSpecsForCopy(fmtKind, []copyBinaryKind{kind}, []sqldriver.ColumnInfo{info}); ok {
				t.Fatalf("copyStageSpecsForCopy unexpectedly accepted %s in format %d", sqlType, fmtKind)
			}
		}
	}
	for _, sqlType := range []string{"TIME", "TIME(3)", "TIMETZ", "TIME WITH TIME ZONE"} {
		info := sqldriver.ColumnInfo{Path: "/t", Types: sqlast.TypeString, SQLType: sqlType}
		kind := resolveCopyBinaryKind(info)
		if _, ok := copyStageSpecsForCopy(copyFormatBinary, []copyBinaryKind{kind}, []sqldriver.ColumnInfo{info}); ok {
			t.Fatalf("copyStageSpecsForCopy unexpectedly accepted binary %s", sqlType)
		}
		if _, ok := copyStageSpecsForCopy(copyFormatText, []copyBinaryKind{kind}, []sqldriver.ColumnInfo{info}); !ok {
			t.Fatalf("copyStageSpecsForCopy unexpectedly rejected text %s", sqlType)
		}
	}

	db := testDatabase(t, "copy_time", nil)
	srv, err := NewServer(db, Options{Auth: Trust(), Database: "ct"})
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Close()

	c := dial(t, srv)
	c.startup(map[string]string{"user": "u", "database": "ct"})
	requireWireOK(t, c.query(`CREATE TABLE ct_t (id BIGINT PRIMARY KEY, tm TIME, ttz TIMETZ)`))
	expectError(t, c.query(`COPY ct_t (id, tm) FROM STDIN WITH (FORMAT binary)`), sqlstateFeatureNotSupported)
	expectError(t, c.query(`COPY ct_t (id, ttz) FROM STDIN WITH (FORMAT binary)`), sqlstateFeatureNotSupported)
}

func TestSimpleQueryImplicitTxHoldCursors(t *testing.T) {
	db := testDatabase(t, "hc_items", nil)
	srv, err := NewServer(db, Options{Auth: Trust(), Database: "hcdb"})
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Close()

	c := dial(t, srv)
	c.startup(map[string]string{"user": "u", "database": "hcdb"})

	// Multi-statement implicit simpleQuery that commits should materialize WITH HOLD cursor.
	requireWireOK(t, c.query(`DECLARE c_ok CURSOR WITH HOLD FOR SELECT 42; SELECT 1`))
	rows := rowsOf(t, c.query(`FETCH 1 FROM c_ok`))
	if len(rows) != 1 || string(rows[0][0]) != "42" {
		t.Fatalf("FETCH 1 FROM c_ok = %v, want [[42]]", rows)
	}

	// Multi-statement implicit simpleQuery that rolls back must discard WITH HOLD cursor.
	expectError(t, c.query(`DECLARE c_bad CURSOR WITH HOLD FOR SELECT 99; SELECT 1/0`), sqlstateDivisionByZero)
	expectError(t, c.query(`FETCH 1 FROM c_bad`), sqlstateInvalidCursorName)
}
