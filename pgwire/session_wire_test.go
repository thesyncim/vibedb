package pgwire

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"path/filepath"
	"runtime/debug"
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

type driverVBPExec struct {
	mu     sync.Mutex // orders the batches of successive connections
	st     *realDriverWireState
	outVal []int64
	cols   [1]VBPColumn
	begins atomic.Int64
	ends   atomic.Int64
}

func (e *driverVBPExec) Begin() error { e.mu.Lock(); e.begins.Add(1); return nil }
func (e *driverVBPExec) End()         { e.ends.Add(1); e.mu.Unlock() }
func (e *driverVBPExec) Execute(req *VBPRequest, resp *VBPResponse, _ *VBPScratch) error {
	n := int(req.QueryCount)
	if cap(e.outVal) < n {
		e.outVal = make([]int64, n)
	} else {
		e.outVal = e.outVal[:n]
	}
	ids := req.Columns[0].Int64
	for i := range n {
		v, found, err := e.st.lookup(ids[i])
		if err != nil || !found {
			return fmt.Errorf("lookup id=%d found=%v err=%v", ids[i], found, err)
		}
		e.outVal[i] = v
	}
	resp.TotalRows = uint64(n)
	e.cols[0] = VBPColumn{Kind: VBPColInt64, Int64: e.outVal}
	resp.Columns = e.cols[:]
	return nil
}

// fastSliceVBPExec isolates live TCP + VBP wire framing without SQL overhead.
type fastSliceVBPExec struct {
	data   []int64
	outVal []int64
	cols   [1]VBPColumn
}

func (e *fastSliceVBPExec) Begin() error { return nil }
func (e *fastSliceVBPExec) End()         {}
func (e *fastSliceVBPExec) Execute(req *VBPRequest, resp *VBPResponse, _ *VBPScratch) error {
	n := int(req.QueryCount)
	if cap(e.outVal) < n {
		e.outVal = make([]int64, n)
	} else {
		e.outVal = e.outVal[:n]
	}
	ids := req.Columns[0].Int64
	for i := range n {
		e.outVal[i] = e.data[ids[i]]
	}
	resp.TotalRows = uint64(n)
	e.cols[0] = VBPColumn{Kind: VBPColInt64, Int64: e.outVal}
	resp.Columns = e.cols[:]
	return nil
}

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

type sotaWriteCounterConn struct {
	net.Conn
	writes atomic.Int64
}

func (c *sotaWriteCounterConn) Write(p []byte) (int, error) {
	c.writes.Add(1)
	return c.Conn.Write(p)
}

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

func TestSOTAWireNegotiationVBPLiveSQLAndZeroAllocs(t *testing.T) {
	const n = 256
	st := openRealDriverWireState(t, n)
	vExec := &driverVBPExec{st: st}
	pExec := &driverPipelineExec{st: st}

	var serverFrames atomic.Int64
	addr, closeSrv := startSOTATestServer(t, SOTAWireConfig{
		PipelineExec:  pExec,
		VBPExec:       vExec,
		RequireCRC32C: true,
		OnFrame: func(mode SOTAWireMode, _, _ int) {
			if mode == SOTAWireModeVBP {
				serverFrames.Add(1)
			}
		},
	})
	defer closeSrv()

	for _, stateful := range []bool{false, true} {
		vExec.begins.Store(0)
		vExec.ends.Store(0)
		serverFrames.Store(0)
		client, err := DialVBP(addr, VBPClientConfig{
			User:        "postgres",
			Database:    "test",
			ReadTimeout: 5 * time.Second,
			Stateful:    stateful,
		})
		if err != nil {
			t.Fatal(err)
		}
		ids := make([]int64, n)
		for i := range n {
			ids[i] = int64(i)
		}
		req := VBPRequest{
			StmtID:     1,
			QueryCount: n,
			Flags:      VBPFlagCRC32C,
			Columns:    []VBPColumn{{Kind: VBPColInt64, Int64: ids}},
		}
		var encSc, decSc VBPScratch
		resp, err := client.DoBatchInto(&req, &encSc, &decSc)
		if err != nil {
			_ = client.Close()
			t.Fatalf("stateful=%v: %v", stateful, err)
		}
		if resp.QueryCount != n || resp.TotalRows != n || resp.Flags&VBPFlagAllOK == 0 || resp.Flags&VBPFlagAll1Row == 0 {
			_ = client.Close()
			t.Fatalf("stateful=%v unexpected VBP response: flags=%#x q=%d rows=%d", stateful, resp.Flags, resp.QueryCount, resp.TotalRows)
		}
		for i := range n {
			if got := resp.Columns[0].Int64[i]; got != int64(10000+i) {
				_ = client.Close()
				t.Fatalf("stateful=%v row %d got=%d want=%d", stateful, i, got, 10000+i)
			}
		}
		// The server counts the frame after it has sent the response.
		for deadline := time.Now().Add(5 * time.Second); serverFrames.Load() == 0 && time.Now().Before(deadline); {
			time.Sleep(time.Millisecond)
		}
		if vExec.begins.Load() != 1 || vExec.ends.Load() != 1 || serverFrames.Load() != 1 {
			_ = client.Close()
			t.Fatalf("stateful=%v expected 1 Begin/End/Frame, got %d/%d/%d", stateful, vExec.begins.Load(), vExec.ends.Load(), serverFrames.Load())
		}
		if a := testing.AllocsPerRun(50, func() {
			r, e := client.DoBatchInto(&req, &encSc, &decSc)
			if e != nil || r.Columns[0].Int64[n-1] != 10000+n-1 {
				t.Fatalf("stateful=%v warm DoBatchInto failed: %v", stateful, e)
			}
		}); a != 0 && !sotaIsRace() {
			_ = client.Close()
			t.Fatalf("stateful=%v warm VBPClient.DoBatchInto allocated %.2f times, want 0", stateful, a)
		}
		_ = client.Close()
	}
}

func sotaIsRace() bool {
	info, ok := debug.ReadBuildInfo()
	if !ok {
		return false
	}
	for _, s := range info.Settings {
		if s.Key == "-race" && s.Value == "true" {
			return true
		}
	}
	return false
}

func TestSOTAWireNegotiationRejectsUnknownModeAndMissingCRC(t *testing.T) {
	pExec := &fastSlicePipelineExec{data: []int64{1}}
	addr, closeSrv := startSOTATestServer(t, SOTAWireConfig{
		PipelineExec:  pExec,
		VBPExec:       &fastSliceVBPExec{data: []int64{1}},
		RequireCRC32C: true,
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

	vc, err := DialVBP(addr, VBPClientConfig{User: "postgres", Database: "test"})
	if err != nil {
		t.Fatal(err)
	}
	defer vc.Close()
	req := VBPRequest{
		StmtID:     1,
		QueryCount: 1,
		Flags:      0,
		Columns:    []VBPColumn{{Kind: VBPColInt64, Int64: []int64{0}}},
	}
	var encSc, decSc VBPScratch
	if _, err := vc.DoBatchInto(&req, &encSc, &decSc); err == nil {
		t.Fatal("expected error when RequireCRC32C=true and flag omitted")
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

func TestSOTAWireVBPSingleWriteCounter(t *testing.T) {
	c1, c2 := net.Pipe()
	defer c1.Close()
	defer c2.Close()

	cw := &sotaWriteCounterConn{Conn: c1}
	srvErr := make(chan error, 1)
	go func() {
		srvErr <- ServeSOTAWireConn(c2, SOTAWireConfig{
			VBPExec:       &fastSliceVBPExec{data: []int64{42, 43, 44, 45}},
			RequireCRC32C: true,
		})
	}()

	client, err := NewVBPClient(cw, VBPClientConfig{User: "postgres", Database: "test", Stateful: true})
	if err != nil {
		t.Fatal(err)
	}
	before := cw.writes.Load()
	req := VBPRequest{
		StmtID:     1,
		QueryCount: 4,
		Flags:      VBPFlagCRC32C,
		Columns:    []VBPColumn{{Kind: VBPColInt64, Int64: []int64{0, 1, 2, 3}}},
	}
	var encSc, decSc VBPScratch
	resp, err := client.DoBatchInto(&req, &encSc, &decSc)
	if err != nil {
		t.Fatal(err)
	}
	if after := cw.writes.Load(); after-before != 1 {
		t.Fatalf("expected 1 Write() syscall for VBP batch request, got %d", after-before)
	}
	for i := range 4 {
		if resp.Columns[0].Int64[i] != int64(42+i) {
			t.Fatalf("idx %d got=%d want=%d", i, resp.Columns[0].Int64[i], 42+i)
		}
	}
	_ = client.Close()
	if err := <-srvErr; err != nil {
		t.Fatal(err)
	}
}

func BenchmarkSOTAWireLiveTCP(b *testing.B) {
	const n = 256
	ids := make([]int64, n)
	data := make([]int64, n)
	for i := range n {
		ids[i] = int64(i)
		data[i] = int64(10000 + i)
	}

	runSuite := func(b *testing.B, name string, pExec PipelineBatchExecutor, vExec VBPBatchExecutor) {
		addr, closeSrv := startSOTATestServer(b, SOTAWireConfig{
			PipelineExec:  pExec,
			VBPExec:       vExec,
			RequireCRC32C: true,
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

		// 3. VBP live TCP (N=256 queries per round-trip, CRC32C on, 1 write syscall).
		b.Run(name+"/vbp_live_N256", func(b *testing.B) {
			client, err := DialVBP(addr, VBPClientConfig{User: "postgres", Database: "test"})
			if err != nil {
				b.Fatal(err)
			}
			defer client.Close()
			req := VBPRequest{
				StmtID:     1,
				QueryCount: n,
				Flags:      VBPFlagCRC32C,
				Columns:    []VBPColumn{{Kind: VBPColInt64, Int64: ids}},
			}
			var encSc, decSc VBPScratch
			if _, err := client.DoBatchInto(&req, &encSc, &decSc); err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				if _, err := client.DoBatchInto(&req, &encSc, &decSc); err != nil {
					b.Fatal(err)
				}
			}
			nsQ := float64(b.Elapsed().Nanoseconds()) / float64(b.N*n)
			qps := float64(b.N*n) / b.Elapsed().Seconds()
			b.ReportMetric(nsQ, "ns/query")
			b.ReportMetric(qps, "queries/s")
			b.ReportMetric(float64(client.LastReqBytes())/float64(n), "reqB/query")
			b.ReportMetric(float64(client.LastRespBytes())/float64(n), "respB/query")
		})
	}

	// Suite A: pure wire + loopback TCP framing (slice executor).
	runSuite(b, "wire", &fastSlicePipelineExec{data: data}, &fastSliceVBPExec{data: data})

	// Suite B: real live sql/driver.Database prepared point-select over loopback TCP.
	st := openRealDriverWireState(b, n)
	runSuite(b, "sqldriver", &driverPipelineExec{st: st}, &driverVBPExec{st: st})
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

func TestLiveServerAutoNegotiateVBPAndVZW1(t *testing.T) {
	const n = 256
	st := openRealDriverWireState(t, n)
	var vbpClosed atomic.Int64
	var vzw1Ran atomic.Int64
	budget := NewWireMemBudget(1<<20, DefaultMaxConnMemBytes)
	dicts := NewVZW1SharedDictCache()

	addr := startRealPGWireServer(t, st.db, Options{
		RequireVBPCRC32C: true,
		VBPExecFactory: func(id SessionIdentity) (VBPBatchExecutor, error) {
			if id.Database != "test" {
				return nil, fmt.Errorf("unexpected db %q", id.Database)
			}
			return &closableDriverVBPExec{
				driverVBPExec: driverVBPExec{st: st},
				onClose:       func() { vbpClosed.Add(1) },
			}, nil
		},
		VZW1Budget: budget,
		VZW1Dicts:  dicts,
		VZW1Handler: func(conn net.Conn, id SessionIdentity, b *WireMemBudget, d *VZW1SharedDictCache) error {
			vzw1Ran.Add(1)
			if b != budget || d != dicts || id.Database != "test" {
				return fmt.Errorf("unexpected vzw1 handler args")
			}
			cb := b.AcquireConnBudget(DefaultMaxConnMemBytes)
			defer cb.Close()
			var view VZW1FrameView
			fbuf, err := ReadVZW1FrameInto(conn, nil, cb, &view)
			if err != nil {
				return err
			}
			if view.Type != VZW1FramePGWireRaw || string(view.Payload) != "ping-vzw1" {
				return fmt.Errorf("unexpected vzw1 frame: type=%d payload=%q", view.Type, view.Payload)
			}
			out, err := EncodeVZW1SimpleFrameInto(fbuf[:0], VZW1FramePGWireRaw, 1, 0, []byte("pong-vzw1"))
			if err != nil {
				return err
			}
			if err := WriteVZW1Frame(conn, out); err != nil {
				return err
			}
			eof, _ := EncodeVZW1SimpleFrameInto(out[:0], VZW1FrameEndOfStream, 2, 0, nil)
			return WriteVZW1Frame(conn, eof)
		},
	})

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

	// 2. _vibedb_wire=vbp (both stateless & stateful) on the exact same pgwire.Server listener.
	for _, stateful := range []bool{false, true} {
		vc, err := DialVBP(addr, VBPClientConfig{
			User:        "postgres",
			Database:    "test",
			ReadTimeout: 5 * time.Second,
			Stateful:    stateful,
		})
		if err != nil {
			t.Fatalf("stateful=%v DialVBP: %v", stateful, err)
		}
		ids := make([]int64, n)
		for i := range n {
			ids[i] = int64(i)
		}
		req := VBPRequest{
			StmtID:     1,
			QueryCount: n,
			Flags:      VBPFlagCRC32C,
			Columns:    []VBPColumn{{Kind: VBPColInt64, Int64: ids}},
		}
		var encSc, decSc VBPScratch
		resp, err := vc.DoBatchInto(&req, &encSc, &decSc)
		if err != nil {
			_ = vc.Close()
			t.Fatalf("stateful=%v DoBatchInto: %v", stateful, err)
		}
		if resp.Columns[0].Int64[n-1] != 10000+n-1 {
			_ = vc.Close()
			t.Fatalf("stateful=%v value mismatch: got=%d want=%d", stateful, resp.Columns[0].Int64[n-1], 10000+n-1)
		}
		if a := testing.AllocsPerRun(50, func() {
			r, e := vc.DoBatchInto(&req, &encSc, &decSc)
			if e != nil || r.Columns[0].Int64[0] != 10000 {
				t.Fatalf("warm DoBatchInto failed: %v", e)
			}
		}); a != 0 && !sotaIsRace() {
			_ = vc.Close()
			t.Fatalf("stateful=%v warm live Server VBP allocated %.2f times, want 0", stateful, a)
		}
		_ = vc.Close()
	}

	// 3. _vibedb_wire=vzw1 on the exact same pgwire.Server listener.
	zwConn, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := zwConn.Write(buildPGv3StartupPacket(SOTAWireVZW1)); err != nil {
		t.Fatal(err)
	}
	if !expectStartupModeOK(t, zwConn, SOTAWireVZW1) {
		t.Fatal("expected _vibedb_wire=vzw1 ParameterStatus ack")
	}
	var zwBuf [128]byte
	ping, err := EncodeVZW1SimpleFrameInto(zwBuf[:0], VZW1FramePGWireRaw, 1, 0, []byte("ping-vzw1"))
	if err != nil {
		t.Fatal(err)
	}
	if err := WriteVZW1Frame(zwConn, ping); err != nil {
		t.Fatal(err)
	}
	var view VZW1FrameView
	recv, err := ReadVZW1FrameInto(zwConn, nil, nil, &view)
	if err != nil || string(view.Payload) != "pong-vzw1" {
		t.Fatalf("vzw1 pong got=%q err=%v", view.Payload, err)
	}
	if _, err := ReadVZW1FrameInto(zwConn, recv[:0], nil, &view); err != nil || view.Type != VZW1FrameEndOfStream {
		t.Fatalf("vzw1 eof got type=%d err=%v", view.Type, err)
	}
	_ = zwConn.Close()
	if vzw1Ran.Load() != 1 {
		t.Fatalf("expected vzw1 handler to run once, got %d", vzw1Ran.Load())
	}

	// 4. Unknown _vibedb_wire=bogus must fail closed with FATAL ErrorResponse 0A000.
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

	// Wait briefly for server connection teardown defers.
	deadline := time.Now().Add(2 * time.Second)
	for vbpClosed.Load() < 2 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if vbpClosed.Load() != 2 {
		t.Fatalf("expected 2 VBP executor Close calls, got %d", vbpClosed.Load())
	}
}

type closableDriverVBPExec struct {
	driverVBPExec
	onClose func()
}

func (c *closableDriverVBPExec) Close() error {
	if c.onClose != nil {
		c.onClose()
	}
	return nil
}

func BenchmarkLiveServerPGv3VsVBP(b *testing.B) {
	const n = 256
	data := make([]int64, n)
	ids := make([]int64, n)
	for i := range n {
		ids[i] = int64(i)
		data[i] = int64(10000 + i)
	}
	st := openRealDriverWireState(b, n)
	addr := startRealPGWireServer(b, st.db, Options{
		RequireVBPCRC32C: true,
		VBPExec:          &fastSliceVBPExec{data: data},
	})

	// Unmodified PG v3 simple query over real pgwire.Server.
	b.Run("pgv3_simple_SELECT_42", func(b *testing.B) {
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
		var rbuf [512]byte
		if _, _, _, err := readPGv3UntilReady(conn, rbuf[:]); err != nil {
			b.Fatal(err)
		}
		q := []byte("SELECT 42\x00")
		var qFrame [64]byte
		qFrame[0] = msgQuery
		binary.BigEndian.PutUint32(qFrame[1:5], uint32(4+len(q)))
		copy(qFrame[5:], q)
		frame := qFrame[:5+len(q)]
		var respBytes int
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			if _, err := conn.Write(frame); err != nil {
				b.Fatal(err)
			}
			rb, rows, errs, err := readPGv3UntilReady(conn, rbuf[:])
			if err != nil || rows != 1 || errs != 0 {
				b.Fatalf("rows=%d errs=%d err=%v", rows, errs, err)
			}
			respBytes = rb
		}
		b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N), "ns/query")
		b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "queries/s")
		b.ReportMetric(float64(len(frame)), "reqB/query")
		b.ReportMetric(float64(respBytes), "respB/query")
	})

	// Unified VBP (stateless & stateful) over the exact same real pgwire.Server.
	for _, stateful := range []bool{false, true} {
		name := "vbp_stateless_N256"
		if stateful {
			name = "vbp_stateful_N256"
		}
		b.Run(name, func(b *testing.B) {
			vc, err := DialVBP(addr, VBPClientConfig{
				User:     "postgres",
				Database: "test",
				Stateful: stateful,
			})
			if err != nil {
				b.Fatal(err)
			}
			defer vc.Close()
			req := VBPRequest{
				StmtID:     1,
				QueryCount: n,
				Flags:      VBPFlagCRC32C,
				Columns:    []VBPColumn{{Kind: VBPColInt64, Int64: ids}},
			}
			var encSc, decSc VBPScratch
			for range 2 {
				if _, err := vc.DoBatchInto(&req, &encSc, &decSc); err != nil {
					b.Fatal(err)
				}
			}
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				if _, err := vc.DoBatchInto(&req, &encSc, &decSc); err != nil {
					b.Fatal(err)
				}
			}
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*n), "ns/query")
			b.ReportMetric(float64(b.N*n)/b.Elapsed().Seconds(), "queries/s")
			b.ReportMetric(float64(vc.LastReqBytes())/float64(n), "reqB/query")
			b.ReportMetric(float64(vc.LastRespBytes())/float64(n), "respB/query")
		})
	}
}
