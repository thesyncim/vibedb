package pgwire

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"path/filepath"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

// realDriverWireState opens a live sql/driver.Database with nRows in kv(id, val)
// and prepares SELECT val FROM kv WHERE id = $1.
type realDriverWireState struct {
	db   *sqldriver.Database
	sess *sqldriver.Session
	stmt *sqldriver.Prepared
	cur  sqldriver.Cursor
	args [1]any
}

func openRealDriverWireState(tb testing.TB, nRows int) *realDriverWireState {
	tb.Helper()
	db, err := sqldriver.Open(filepath.Join(tb.TempDir(), "sota_wire.vdb"))
	if err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(func() { _ = db.Close() })
	ctx := context.Background()
	sess, err := db.NewSession(ctx)
	if err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(func() { _ = sess.Close() })

	if _, err := sess.Exec(ctx, "CREATE TABLE kv (id INTEGER PRIMARY KEY, val INTEGER)"); err != nil {
		tb.Fatal(err)
	}
	var ins bytes.Buffer
	ins.WriteString("INSERT INTO kv (id, val) VALUES ")
	for i := range nRows {
		if i > 0 {
			ins.WriteByte(',')
		}
		fmt.Fprintf(&ins, "(%d, %d)", i, 10000+i)
	}
	if _, err := sess.Exec(ctx, ins.String()); err != nil {
		tb.Fatal(err)
	}
	stmt, err := sess.Prepare(ctx, "SELECT val FROM kv WHERE id = $1")
	if err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(func() { _ = stmt.Close() })
	return &realDriverWireState{db: db, sess: sess, stmt: stmt}
}

func (s *realDriverWireState) lookup(id int64) (int64, bool, error) {
	s.args[0] = id
	if err := s.stmt.QueryInto(context.Background(), s.args[:], &s.cur); err != nil {
		return 0, false, err
	}
	defer func() { _ = s.cur.Close() }()
	if !s.cur.Next() {
		return 0, false, nil
	}
	v, ok := s.cur.Cell(0).Int64()
	if !ok {
		return 0, false, fmt.Errorf("expected int64 cell, got kind=%v", s.cur.Cell(0).Kind())
	}
	return v, true, nil
}

type driverPipelineExec struct {
	st      *realDriverWireState
	lastID  int64
	numBuf  [32]byte
	cellBuf [1][]byte
	begins  atomic.Int64
	ends    atomic.Int64
}

func (e *driverPipelineExec) Begin() (byte, error) { e.begins.Add(1); return statusIdle, nil }
func (e *driverPipelineExec) End()                 { e.ends.Add(1) }
func (e *driverPipelineExec) Bind(bind *PipelineBind) *PipelineError {
	if len(bind.Params) != 1 || bind.Params[0] == nil {
		return &PipelineError{Code: "22P02", Message: "expected 1 non-null id param"}
	}
	id, err := strconv.ParseInt(string(bind.Params[0]), 10, 64)
	if err != nil {
		return &PipelineError{Code: "22P02", Message: err.Error()}
	}
	e.lastID = id
	return nil
}
func (e *driverPipelineExec) Execute(_ []byte, _ int32, dst []byte) ([]byte, string, *PipelineError) {
	v, found, err := e.st.lookup(e.lastID)
	if err != nil {
		return dst, "", &PipelineError{Code: "XX000", Message: err.Error()}
	}
	if !found {
		return dst, "SELECT 0", nil
	}
	e.cellBuf[0] = strconv.AppendInt(e.numBuf[:0], v, 10)
	dst = AppendPipelineTextDataRow(dst, e.cellBuf[:])
	return dst, "SELECT 1", nil
}
func (e *driverPipelineExec) Describe(byte, []byte, []byte) ([]byte, *PipelineError) {
	return nil, &PipelineError{Code: "0A000", Message: "describe unused"}
}
func (e *driverPipelineExec) Close(byte, []byte) *PipelineError { return nil }
func (e *driverPipelineExec) Sync(bool) byte                    { return statusIdle }

type fastSlicePipelineExec struct {
	data    []int64
	lastID  int64
	numBuf  [32]byte
	cellBuf [1][]byte
}

func (e *fastSlicePipelineExec) Begin() (byte, error) { return statusIdle, nil }
func (e *fastSlicePipelineExec) End()                 {}
func (e *fastSlicePipelineExec) Bind(bind *PipelineBind) *PipelineError {
	var id int64
	for _, b := range bind.Params[0] {
		id = id*10 + int64(b-'0')
	}
	e.lastID = id
	return nil
}
func (e *fastSlicePipelineExec) Execute(_ []byte, _ int32, dst []byte) ([]byte, string, *PipelineError) {
	e.cellBuf[0] = strconv.AppendInt(e.numBuf[:0], e.data[e.lastID], 10)
	dst = AppendPipelineTextDataRow(dst, e.cellBuf[:])
	return dst, "SELECT 1", nil
}
func (e *fastSlicePipelineExec) Describe(byte, []byte, []byte) ([]byte, *PipelineError) {
	return nil, nil
}
func (e *fastSlicePipelineExec) Close(byte, []byte) *PipelineError { return nil }
func (e *fastSlicePipelineExec) Sync(bool) byte                    { return statusIdle }

func startSOTATestServer(tb testing.TB, cfg SOTAWireConfig) (addr string, closeFn func()) {
	tb.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		tb.Fatal(err)
	}
	errCh := make(chan error, 4)
	done := make(chan struct{})
	var conns sync.WaitGroup
	go func() {
		defer close(done)
		for {
			c, aerr := ln.Accept()
			if aerr != nil {
				return
			}
			if tc, ok := c.(*net.TCPConn); ok {
				_ = tc.SetNoDelay(true)
			}
			conns.Add(1)
			go func(conn net.Conn) {
				defer conns.Done()
				defer conn.Close()
				if serr := ServeSOTAWireConn(conn, cfg); serr != nil {
					select {
					case errCh <- serr:
					default:
					}
				}
			}(c)
		}
	}()
	return ln.Addr().String(), func() {
		_ = ln.Close()
		<-done
		conns.Wait()
	}
}

func appendStartupKV(dst []byte, k, v string) []byte {
	dst = append(dst, k...)
	dst = append(dst, 0)
	dst = append(dst, v...)
	dst = append(dst, 0)
	return dst
}

func buildPGv3StartupPacket(mode string) []byte {
	var out []byte
	out = append(out, 0, 0, 0, 0)
	out = binary.BigEndian.AppendUint32(out, protocolVersion30)
	out = appendStartupKV(out, "user", "postgres")
	out = appendStartupKV(out, "database", "test")
	if mode != "" {
		out = appendStartupKV(out, SOTAWireParam, mode)
	}
	out = append(out, 0)
	binary.BigEndian.PutUint32(out[0:4], uint32(len(out)))
	return out
}

func appendPGv3BindExecute(dst []byte, id int64) []byte {
	var num [32]byte
	val := strconv.AppendInt(num[:0], id, 10)
	// Bind ('B'): portal=""\0, stmt=""\0, 0 pf, 1 param (len + val), 0 rf
	bStart := len(dst)
	dst = append(dst, msgBind, 0, 0, 0, 0)
	dst = append(dst, 0, 0)
	dst = binary.BigEndian.AppendUint16(dst, 0)
	dst = binary.BigEndian.AppendUint16(dst, 1)
	dst = binary.BigEndian.AppendUint32(dst, uint32(len(val)))
	dst = append(dst, val...)
	dst = binary.BigEndian.AppendUint16(dst, 0)
	binary.BigEndian.PutUint32(dst[bStart+1:bStart+5], uint32(len(dst)-bStart-1))

	// Execute ('E'): portal=""\0, maxRows=0
	dst = append(dst, msgExecute, 0, 0, 0, 9, 0, 0, 0, 0, 0)
	return dst
}

func appendPGv3Sync(dst []byte) []byte {
	return append(dst, msgSync, 0, 0, 0, 4)
}

func readPGv3UntilReady(conn net.Conn, buf []byte) (total int, dataRows int, errs int, err error) {
	var hdr [5]byte
	for {
		if _, err = io.ReadFull(conn, hdr[:]); err != nil {
			return total, dataRows, errs, err
		}
		tag := hdr[0]
		ml := int(binary.BigEndian.Uint32(hdr[1:5]))
		if ml < 4 {
			return total, dataRows, errs, ErrSOTAWireProtocol
		}
		bodyLen := ml - 4
		total += 5 + bodyLen
		if bodyLen > 0 {
			if cap(buf) < bodyLen {
				buf = make([]byte, bodyLen)
			}
			if _, err = io.ReadFull(conn, buf[:bodyLen]); err != nil {
				return total, dataRows, errs, err
			}
		}
		switch tag {
		case msgDataRow:
			dataRows++
		case msgErrorResponse:
			errs++
		case msgReadyForQuery:
			return total, dataRows, errs, nil
		}
	}
}

func TestSOTAWireNegotiationRejectsUnknownMode(t *testing.T) {
	pExec := &fastSlicePipelineExec{data: []int64{1}}
	addr, closeSrv := startSOTATestServer(t, SOTAWireConfig{
		PipelineExec: pExec,
	})
	defer closeSrv()

	c1, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	defer c1.Close()
	if _, err := c1.Write(buildPGv3StartupPacket("bogus")); err != nil {
		t.Fatal(err)
	}
	var hdr [5]byte
	if _, err := io.ReadFull(c1, hdr[:]); err != nil {
		t.Fatal(err)
	}
	if hdr[0] != msgErrorResponse {
		t.Fatalf("expected ErrorResponse 'E' for bogus mode, got %q", hdr[0])
	}
}

func TestSOTAWirePGv3PipelinedLiveTCPAndSingleWrite(t *testing.T) {
	const n = 64
	st := openRealDriverWireState(t, n)
	pExec := &driverPipelineExec{st: st}
	var srvRespWrites atomic.Int64
	frameSeen := make(chan struct{}, 4)
	addr, closeSrv := startSOTATestServer(t, SOTAWireConfig{
		PipelineExec: pExec,
		OnFrame: func(mode SOTAWireMode, _, _ int) {
			if mode == SOTAWireModePGv3 {
				srvRespWrites.Add(1)
				select {
				case frameSeen <- struct{}{}:
				default:
				}
			}
		},
	})
	defer closeSrv()

	conn, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if _, err := conn.Write(buildPGv3StartupPacket("")); err != nil {
		t.Fatal(err)
	}
	var scratch [512]byte
	if _, _, _, err := readPGv3UntilReady(conn, scratch[:]); err != nil {
		t.Fatal(err)
	}

	// Build pipelined Bind+Execute x N + Sync and send split into 2 chunks.
	var batch []byte
	for i := range n {
		batch = appendPGv3BindExecute(batch, int64(i))
	}
	batch = appendPGv3Sync(batch)
	split := len(batch) / 2
	if _, err := conn.Write(batch[:split]); err != nil {
		t.Fatal(err)
	}
	time.Sleep(2 * time.Millisecond)
	if _, err := conn.Write(batch[split:]); err != nil {
		t.Fatal(err)
	}

	if _, rows, errs, err := readPGv3UntilReady(conn, scratch[:]); err != nil || rows != n || errs != 0 {
		t.Fatalf("pipelined read got rows=%d errs=%d err=%v (want rows=%d errs=0)", rows, errs, err, n)
	}
	// OnFrame runs right after WritePipelineBatch returns on the server goroutine;
	// wait for the signal so reading srvRespWrites does not race the server write.
	select {
	case <-frameSeen:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for server OnFrame callback")
	}
	if pExec.begins.Load() != 1 || pExec.ends.Load() != 1 || srvRespWrites.Load() != 1 {
		t.Fatalf("expected 1 Begin/End/Write for pipelined batch, got %d/%d/%d",
			pExec.begins.Load(), pExec.ends.Load(), srvRespWrites.Load())
	}

	// Verify clean Terminate ('X').
	_, _ = conn.Write([]byte{msgTerminate, 0, 0, 0, 4})
}

func BenchmarkSOTAWireLiveTCP(b *testing.B) {
	const n = 256
	data := make([]int64, n)
	for i := range n {
		data[i] = int64(10000 + i)
	}

	runSuite := func(b *testing.B, name string, pExec PipelineBatchExecutor) {
		addr, closeSrv := startSOTATestServer(b, SOTAWireConfig{
			PipelineExec: pExec,
		})
		defer closeSrv()

		// 1. PG v3 unpipelined (1 query per TCP round-trip).
		b.Run(name+"/pgv3_unpipelined", func(b *testing.B) {
			conn, err := net.Dial("tcp", addr)
			if err != nil {
				b.Fatal(err)
			}
			defer conn.Close()
			if tc, ok := conn.(*net.TCPConn); ok {
				_ = tc.SetNoDelay(true)
			}
			if _, err := conn.Write(buildPGv3StartupPacket("")); err != nil {
				b.Fatal(err)
			}
			var rbuf [1024]byte
			if _, _, _, err := readPGv3UntilReady(conn, rbuf[:]); err != nil {
				b.Fatal(err)
			}
			oneReq := appendPGv3Sync(appendPGv3BindExecute(nil, 42))
			var respBytes int
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				if _, err := conn.Write(oneReq); err != nil {
					b.Fatal(err)
				}
				rb, rows, errs, err := readPGv3UntilReady(conn, rbuf[:])
				if err != nil || rows != 1 || errs != 0 {
					b.Fatalf("unpipelined rows=%d errs=%d err=%v", rows, errs, err)
				}
				respBytes = rb
			}
			nsQ := float64(b.Elapsed().Nanoseconds()) / float64(b.N)
			qps := float64(b.N) / b.Elapsed().Seconds()
			b.ReportMetric(nsQ, "ns/query")
			b.ReportMetric(qps, "queries/s")
			b.ReportMetric(float64(len(oneReq)), "reqB/query")
			b.ReportMetric(float64(respBytes), "respB/query")
		})

		// 2. PG v3 pipelined (N=256 queries per TCP round-trip, 1 write syscall).
		b.Run(name+"/pgv3_pipelined_N256", func(b *testing.B) {
			conn, err := net.Dial("tcp", addr)
			if err != nil {
				b.Fatal(err)
			}
			defer conn.Close()
			if tc, ok := conn.(*net.TCPConn); ok {
				_ = tc.SetNoDelay(true)
			}
			if _, err := conn.Write(buildPGv3StartupPacket("")); err != nil {
				b.Fatal(err)
			}
			var rbuf [1024]byte
			if _, _, _, err := readPGv3UntilReady(conn, rbuf[:]); err != nil {
				b.Fatal(err)
			}
			var batch []byte
			for i := range n {
				batch = appendPGv3BindExecute(batch, int64(i))
			}
			batch = appendPGv3Sync(batch)
			var respBytes int
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				if _, err := conn.Write(batch); err != nil {
					b.Fatal(err)
				}
				rb, rows, errs, err := readPGv3UntilReady(conn, rbuf[:])
				if err != nil || rows != n || errs != 0 {
					b.Fatalf("pipelined rows=%d errs=%d err=%v", rows, errs, err)
				}
				respBytes = rb
			}
			nsQ := float64(b.Elapsed().Nanoseconds()) / float64(b.N*n)
			qps := float64(b.N*n) / b.Elapsed().Seconds()
			b.ReportMetric(nsQ, "ns/query")
			b.ReportMetric(qps, "queries/s")
			b.ReportMetric(float64(len(batch))/float64(n), "reqB/query")
			b.ReportMetric(float64(respBytes)/float64(n), "respB/query")
		})
	}

	// Suite A: pure wire + loopback TCP framing (slice executor).
	runSuite(b, "wire", &fastSlicePipelineExec{data: data})

	// Suite B: real live sql/driver.Database prepared point-select over loopback TCP.
	st := openRealDriverWireState(b, n)
	runSuite(b, "sqldriver", &driverPipelineExec{st: st})
}

func startRealPGWireServer(tb testing.TB, db *sqldriver.Database, opts Options) string {
	tb.Helper()
	if opts.Auth == nil {
		opts.Auth = Trust()
	}
	if opts.Database == "" {
		opts.Database = "test"
	}
	srv, err := NewServer(db, opts)
	if err != nil {
		tb.Fatal(err)
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		_ = srv.Close()
		tb.Fatal(err)
	}
	go func() { _ = srv.Serve(ln) }()
	tb.Cleanup(func() {
		_ = ln.Close()
		_ = srv.Close()
	})
	return ln.Addr().String()
}

func splitKV(body []byte) (key, val string, ok bool) {
	if len(body) == 0 || body[len(body)-1] != 0 {
		return "", "", false
	}
	i := bytes.IndexByte(body, 0)
	if i < 0 || i >= len(body)-1 {
		return "", "", false
	}
	return string(body[:i]), string(body[i+1 : len(body)-1]), true
}

func expectStartupModeOK(t *testing.T, conn net.Conn, wantMode string) bool {
	t.Helper()
	var hdr [5]byte
	var buf [512]byte
	sawParam := false
	for {
		if _, err := io.ReadFull(conn, hdr[:]); err != nil {
			t.Fatalf("read startup response hdr: %v", err)
		}
		tag := hdr[0]
		ml := int(binary.BigEndian.Uint32(hdr[1:5]))
		if ml < 4 {
			t.Fatalf("bad msg len %d", ml)
		}
		body := buf[:0]
		if bl := ml - 4; bl > 0 {
			if bl > len(buf) {
				body = make([]byte, bl)
			} else {
				body = buf[:bl]
			}
			if _, err := io.ReadFull(conn, body); err != nil {
				t.Fatalf("read startup response body: %v", err)
			}
		}
		switch tag {
		case msgParameterStatus:
			k, v, ok := splitKV(body)
			if ok && k == SOTAWireParam {
				sawParam = true
				if wantMode != "" && v != wantMode {
					t.Fatalf("got %s=%q want %q", SOTAWireParam, v, wantMode)
				}
			}
		case msgErrorResponse:
			t.Fatalf("unexpected ErrorResponse: %s", body)
		case msgReadyForQuery:
			return sawParam
		}
	}
}

func TestLiveServerPGv3AndRejectsUnknownMode(t *testing.T) {
	const n = 16
	st := openRealDriverWireState(t, n)
	addr := startRealPGWireServer(t, st.db, Options{})

	// 1. Unmodified PG v3 client: no _vibedb_wire ParameterStatus emitted, standard queries work.
	pgConn, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pgConn.Write(buildPGv3StartupPacket("")); err != nil {
		t.Fatal(err)
	}
	if expectStartupModeOK(t, pgConn, "") {
		t.Fatal("unmodified PG v3 client must not receive _vibedb_wire ParameterStatus")
	}
	// Simple query: SELECT 42
	q := []byte("SELECT 42\x00")
	var qFrame [64]byte
	qFrame[0] = msgQuery
	binary.BigEndian.PutUint32(qFrame[1:5], uint32(4+len(q)))
	copy(qFrame[5:], q)
	if _, err := pgConn.Write(qFrame[:5+len(q)]); err != nil {
		t.Fatal(err)
	}
	var rbuf [512]byte
	if _, rows, errs, err := readPGv3UntilReady(pgConn, rbuf[:]); err != nil || rows != 1 || errs != 0 {
		t.Fatalf("pgv3 simple query got rows=%d errs=%d err=%v", rows, errs, err)
	}
	_, _ = pgConn.Write([]byte{msgTerminate, 0, 0, 0, 4})
	_ = pgConn.Close()

	// 2. Unknown _vibedb_wire=bogus must fail closed with FATAL ErrorResponse 0A000.
	badConn, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	defer badConn.Close()
	if _, err := badConn.Write(buildPGv3StartupPacket("bogus")); err != nil {
		t.Fatal(err)
	}
	var ehdr [5]byte
	if _, err := io.ReadFull(badConn, ehdr[:]); err != nil {
		t.Fatal(err)
	}
	if ehdr[0] != msgErrorResponse {
		t.Fatalf("bogus mode expected ErrorResponse, got %q", ehdr[0])
	}
	ml := int(binary.BigEndian.Uint32(ehdr[1:5]))
	ebody := make([]byte, ml-4)
	if _, err := io.ReadFull(badConn, ebody); err != nil {
		t.Fatal(err)
	}
	if !bytes.Contains(ebody, []byte(sqlstateFeatureNotSupported)) {
		t.Fatalf("bogus mode expected SQLSTATE %s, got %q", sqlstateFeatureNotSupported, ebody)
	}
}
