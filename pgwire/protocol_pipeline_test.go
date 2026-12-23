package pgwire

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"io"
	"net"
	"sync"
	"testing"
	"time"
)

type countingPipeConn struct {
	net.Conn
	r             *bytes.Reader
	mu            sync.Mutex
	writes        int
	writeBytes    int
	writeBuf      bytes.Buffer
	readDeadlines int
	wrDeadlines   int
}

func (c *countingPipeConn) Read(p []byte) (int, error) { return c.r.Read(p) }
func (c *countingPipeConn) Write(p []byte) (int, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.writes++
	c.writeBytes += len(p)
	return c.writeBuf.Write(p)
}
func (c *countingPipeConn) Close() error                     { return nil }
func (c *countingPipeConn) LocalAddr() net.Addr              { return dummyAddr("local") }
func (c *countingPipeConn) RemoteAddr() net.Addr             { return dummyAddr("remote") }
func (c *countingPipeConn) SetDeadline(time.Time) error      { return nil }
func (c *countingPipeConn) SetReadDeadline(time.Time) error  { c.readDeadlines++; return nil }
func (c *countingPipeConn) SetWriteDeadline(time.Time) error { c.wrDeadlines++; return nil }
func (c *countingPipeConn) resetCounters() {
	c.writes, c.writeBytes, c.readDeadlines, c.wrDeadlines = 0, 0, 0, 0
	c.writeBuf.Reset()
}

type dummyAddr string

func (a dummyAddr) Network() string { return "tcp" }
func (a dummyAddr) String() string  { return string(a) }

func appendFramed(dst []byte, tag byte, body []byte) []byte {
	dst = append(dst, tag)
	dst = binary.BigEndian.AppendUint32(dst, uint32(4+len(body)))
	return append(dst, body...)
}

func buildBindBody(portal, stmt string, paramFmt []int16, params [][]byte, resFmt []int16) []byte {
	var b []byte
	b = append(append(b, portal...), 0)
	b = append(append(b, stmt...), 0)
	b = binary.BigEndian.AppendUint16(b, uint16(len(paramFmt)))
	for _, f := range paramFmt {
		b = binary.BigEndian.AppendUint16(b, uint16(f))
	}
	b = binary.BigEndian.AppendUint16(b, uint16(len(params)))
	for _, p := range params {
		if p == nil {
			b = binary.BigEndian.AppendUint32(b, 0xffffffff)
			continue
		}
		b = binary.BigEndian.AppendUint32(b, uint32(len(p)))
		b = append(b, p...)
	}
	b = binary.BigEndian.AppendUint16(b, uint16(len(resFmt)))
	for _, f := range resFmt {
		b = binary.BigEndian.AppendUint16(b, uint16(f))
	}
	return b
}

func buildExecuteBody(portal string, maxRows int32) []byte {
	var b []byte
	b = append(append(b, portal...), 0)
	return binary.BigEndian.AppendUint32(b, uint32(maxRows))
}

func buildDescribeBody(target byte, name string) []byte {
	var b []byte
	b = append(b, target)
	b = append(append(b, name...), 0)
	return b
}

func buildParseBody(name, sql string, oids []int32) []byte {
	var b []byte
	b = append(append(b, name...), 0)
	b = append(append(b, sql...), 0)
	b = binary.BigEndian.AppendUint16(b, uint16(len(oids)))
	for _, o := range oids {
		b = binary.BigEndian.AppendUint32(b, uint32(o))
	}
	return b
}

func buildPipelineBytes(n int) []byte {
	var wire []byte
	for range n {
		wire = appendFramed(wire, msgBind, buildBindBody("", "s1", nil, nil, []int16{formatBinary}))
		wire = appendFramed(wire, msgDescribe, buildDescribeBody(targetPortal, ""))
		wire = appendFramed(wire, msgExecute, buildExecuteBody("", 0))
		wire = appendFramed(wire, msgSync, nil)
	}
	return wire
}

func TestReaderZeroCopyMatchesReadFull(t *testing.T) {
	wire := buildPipelineBytes(16)
	wire = appendFramed(wire, msgTerminate, nil)

	r := newReader(bytes.NewReader(wire), 16<<10)
	ref := bufio.NewReaderSize(bytes.NewReader(wire), 16<<10)
	var hdr [5]byte
	msgs := 0
	for {
		if _, err := io.ReadFull(ref, hdr[:]); err != nil {
			if err == io.EOF {
				break
			}
			t.Fatal(err)
		}
		wantTag := hdr[0]
		wantLen := int(int32(binary.BigEndian.Uint32(hdr[1:]))) - 4
		wantBody := make([]byte, wantLen)
		if _, err := io.ReadFull(ref, wantBody); err != nil {
			t.Fatal(err)
		}
		gotTag, gotBody, err := r.next(maxMessageBody)
		if err != nil {
			t.Fatalf("msg %d: %v", msgs, err)
		}
		if gotTag != wantTag || !bytes.Equal(gotBody, wantBody) {
			t.Fatalf("msg %d mismatch: got (%q, %x), want (%q, %x)", msgs, gotTag, gotBody, wantTag, wantBody)
		}
		// Check buffered() excludes the borrowed frame.
		if r.buffered() != ref.Buffered() {
			t.Fatalf("msg %d buffered = %d, want %d", msgs, r.buffered(), ref.Buffered())
		}
		msgs++
	}
	if _, _, err := r.next(maxMessageBody); err != io.EOF {
		t.Fatalf("expected EOF, got %v", err)
	}
	if msgs != 65 {
		t.Fatalf("decoded %d messages, want 65", msgs)
	}

	// Verify malformed length checks still reject cleanly on buffered data.
	bad := []byte{msgQuery, 0, 0, 0, 3}
	rb := newReader(bytes.NewReader(bad), 16<<10)
	if _, err := rb.br.Peek(5); err != nil {
		t.Fatal(err)
	}
	if rb.hasCompleteMessage() {
		t.Fatal("hasCompleteMessage should be false for length < 4")
	}
	if _, _, err := rb.next(maxMessageBody); err != errBadLength {
		t.Fatalf("got %v, want errBadLength", err)
	}

	// Verify partial trailing frame returns hasCompleteMessage() == false.
	partial := appendFramed(nil, msgSync, nil)
	partial = append(partial, msgExecute, 0, 0)
	rp := newReader(bytes.NewReader(partial), 16<<10)
	if _, err := rp.br.Peek(len(partial)); err != nil {
		t.Fatal(err)
	}
	if !rp.hasCompleteMessage() {
		t.Fatal("expected complete Sync frame")
	}
	if tag, body, err := rp.next(maxMessageBody); err != nil || tag != msgSync || len(body) != 0 {
		t.Fatalf("got (%q, %d, %v)", tag, len(body), err)
	}
	if rp.hasCompleteMessage() {
		t.Fatal("partial Execute must not report complete")
	}
}

func TestPreparedRowAndParamDescCacheParity(t *testing.T) {
	cols := []column{
		{name: "id", tableOID: 1001, attrNum: 1, typ: typeInt8},
		{name: "name", tableOID: 1001, attrNum: 2, typ: typeText},
		{name: "ok", tableOID: 1001, attrNum: 3, typ: typeBool},
		{name: "doc", tableOID: 1001, attrNum: 4, typ: typeJSONB},
	}
	stmt := &prepared{cols: cols, wireParams: 3, paramOIDs: []int32{oidInt8, oidText, oidBool}}

	formatCases := [][]int16{
		nil,
		{formatText},
		{formatBinary},
		{formatBinary, formatText, formatBinary, formatBinary},
		{formatText, formatBinary, formatText, formatBinary},
	}
	var gotBuf, wantBuf bytes.Buffer
	wg := newWriter(&gotBuf, 16<<10)
	ww := newWriter(&wantBuf, 16<<10)
	for _, fmts := range formatCases {
		gotBuf.Reset()
		wantBuf.Reset()
		if err := wg.preparedRowDescription(stmt, fmts); err != nil {
			t.Fatal(err)
		}
		if err := ww.rowDescription(cols, fmts); err != nil {
			t.Fatal(err)
		}
		_ = wg.flush()
		_ = ww.flush()
		if !bytes.Equal(gotBuf.Bytes(), wantBuf.Bytes()) {
			t.Fatalf("RowDescription mismatch for formats=%v:\n got: %x\nwant: %x", fmts, gotBuf.Bytes(), wantBuf.Bytes())
		}
	}

	// Verify ParameterDescription cache parity.
	gotBuf.Reset()
	wantBuf.Reset()
	wg.parameterDesc(stmt)
	ww.begin(msgParameterDesc)
	ww.int16(stmt.wireParams)
	for i := range stmt.wireParams {
		ww.int32(stmt.parameterOID(i))
	}
	ww.end()
	_ = wg.flush()
	_ = ww.flush()
	if !bytes.Equal(gotBuf.Bytes(), wantBuf.Bytes()) {
		t.Fatalf("ParameterDescription mismatch:\n got: %x\nwant: %x", gotBuf.Bytes(), wantBuf.Bytes())
	}
}

func TestCoalescedPipelineFlushAndDeadlines(t *testing.T) {
	srv := &Server{opts: Options{MessageReadTimeout: time.Second, WriteTimeout: time.Second}}
	wire := buildPipelineBytes(16)
	wire = appendFramed(wire, msgTerminate, nil)
	conn := &countingPipeConn{r: bytes.NewReader(wire)}

	s := newSession(srv, conn)
	s.statements["s1"] = &prepared{
		name: "s1",
		kind: kindSelect,
		fixed: &fixedResult{
			cols: []column{{name: "n", typ: typeInt8}},
			rows: [][]*string{{ptrString("42")}},
			tag:  "SELECT 1",
		},
		cols: []column{{name: "n", typ: typeInt8}},
	}
	if err := s.loop(); err != nil {
		t.Fatalf("session loop: %v", err)
	}
	if conn.writes != 1 {
		t.Fatalf("16-query pipeline issued %d Write syscalls, want 1", conn.writes)
	}
	if conn.wrDeadlines != 1 {
		t.Fatalf("16-query pipeline called SetWriteDeadline %d times, want 1", conn.wrDeadlines)
	}
	// Only 1 SetReadDeadline for the initial Peek(1); zero per-message deadlines
	// for the 64+1 already-buffered pipeline frames!
	if conn.readDeadlines != 1 {
		t.Fatalf("16-query pipeline called SetReadDeadline %d times, want 1", conn.readDeadlines)
	}

	// Verify all 16 ReadyForQuery responses arrived intact.
	out := conn.writeBuf.Bytes()
	readyCount := 0
	for len(out) > 0 {
		if len(out) < 5 {
			t.Fatalf("truncated backend frame: %x", out)
		}
		tag := out[0]
		ln := int(binary.BigEndian.Uint32(out[1:5]))
		if 1+ln > len(out) {
			t.Fatalf("truncated frame body for tag %q", tag)
		}
		if tag == msgReadyForQuery {
			readyCount++
		}
		out = out[1+ln:]
	}
	if readyCount != 16 {
		t.Fatalf("got %d ReadyForQuery messages, want 16", readyCount)
	}
}

func ptrString(s string) *string { return &s }

func TestProtocolPipelineZeroAllocs(t *testing.T) {
	t.Run("reader_decode_16q", func(t *testing.T) {
		wire := buildPipelineBytes(16)
		var msg frontendMessage
		var br bytes.Reader
		r := newReader(&br, 16<<10)
		run := func() {
			br.Reset(wire)
			r.br.Reset(&br)
			r.pending = 0
			for r.buffered() > 0 || r.br.Buffered() == 0 {
				tag, body, err := r.next(maxMessageBody)
				if err == io.EOF {
					break
				}
				if err != nil {
					panic(err)
				}
				if err := decodeFrontend(&msg, tag, body); err != nil {
					panic(err)
				}
				msg.releaseBodyViews()
				r.discardPending()
			}
		}
		run()
		if allocs := testing.AllocsPerRun(100, run); allocs != 0 {
			t.Fatalf("warm reader+decode 16q pipeline allocated %.2f times, want 0", allocs)
		}
	})

	t.Run("control_frames", func(t *testing.T) {
		w := newWriter(io.Discard, 16<<10)
		run := func() {
			w.parseComplete()
			w.bindComplete()
			w.noData()
			w.commandCompleteSelect(42)
			w.closeComplete()
			w.portalSuspended()
			w.readyForQuery(statusIdle)
		}
		run()
		if allocs := testing.AllocsPerRun(100, run); allocs != 0 {
			t.Fatalf("warm control frames allocated %.2f times, want 0", allocs)
		}
	})

	t.Run("cached_rowdesc_and_paramdesc", func(t *testing.T) {
		cols := []column{
			{name: "id", tableOID: 1001, attrNum: 1, typ: typeInt8},
			{name: "name", tableOID: 1001, attrNum: 2, typ: typeText},
			{name: "ok", tableOID: 1001, attrNum: 3, typ: typeBool},
			{name: "doc", tableOID: 1001, attrNum: 4, typ: typeJSONB},
		}
		stmt := &prepared{cols: cols, wireParams: 3, paramOIDs: []int32{oidInt8, oidText, oidBool}}
		binFmt := []int16{formatBinary}
		mixFmt := []int16{formatBinary, formatText, formatBinary, formatText}
		w := newWriter(io.Discard, 16<<10)
		run := func() {
			w.parameterDesc(stmt)
			if err := w.preparedRowDescription(stmt, nil); err != nil {
				panic(err)
			}
			if err := w.preparedRowDescription(stmt, binFmt); err != nil {
				panic(err)
			}
			if err := w.preparedRowDescription(stmt, mixFmt); err != nil {
				panic(err)
			}
		}
		run()
		if allocs := testing.AllocsPerRun(100, run); allocs != 0 {
			t.Fatalf("warm cached RowDesc/ParamDesc allocated %.2f times, want 0", allocs)
		}
	})

	t.Run("bind_recycle_unnamed_portal", func(t *testing.T) {
		srv := &Server{opts: Options{MessageReadTimeout: time.Second, WriteTimeout: time.Second}}
		s := newSession(srv, &countingPipeConn{r: bytes.NewReader(nil)})
		s.w = newWriter(io.Discard, 16<<10)
		stmt := &prepared{
			name:       "s1",
			wireParams: 1,
			paramOIDs:  []int32{oidInt8},
			cols:       []column{{name: "n", typ: typeInt8}},
		}
		s.statements["s1"] = stmt
		bindBody := buildBindBody("", "s1", nil, [][]byte{[]byte("42")}, []int16{formatBinary})
		closeBody := buildDescribeBody(targetPortal, "")
		run := func() {
			if err := decodeFrontend(&s.msg, msgBind, bindBody); err != nil {
				panic(err)
			}
			if err := s.handleBind(); err != nil {
				panic(err)
			}
			s.msg.releaseBodyViews()
			if err := decodeFrontend(&s.msg, msgClose, closeBody); err != nil {
				panic(err)
			}
			if err := s.handleClose(); err != nil {
				panic(err)
			}
			s.msg.releaseBodyViews()
		}
		run()
		if allocs := testing.AllocsPerRun(100, run); allocs != 0 {
			t.Fatalf("warm Bind+Close with sparePortal recycle allocated %.2f times, want 0", allocs)
		}
	})
}

func BenchmarkProtocolPipeline(b *testing.B) {
	b.Run("reader_decode_16q/before_readfull", func(b *testing.B) {
		wire := buildPipelineBytes(16)
		var msg frontendMessage
		var br bytes.Reader
		r := bufio.NewReaderSize(&br, 16<<10)
		buf := make([]byte, retainedBuffer)
		var hdr [5]byte
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			br.Reset(wire)
			r.Reset(&br)
			for {
				if _, err := io.ReadFull(r, hdr[:]); err != nil {
					if err == io.EOF {
						break
					}
					b.Fatal(err)
				}
				size := int(int32(binary.BigEndian.Uint32(hdr[1:]))) - 4
				body := buf[:size]
				if _, err := io.ReadFull(r, body); err != nil {
					b.Fatal(err)
				}
				if err := decodeFrontend(&msg, hdr[0], body); err != nil {
					b.Fatal(err)
				}
				msg.releaseBodyViews()
			}
		}
	})

	b.Run("reader_decode_16q/after_zerocopy", func(b *testing.B) {
		wire := buildPipelineBytes(16)
		var msg frontendMessage
		var br bytes.Reader
		r := newReader(&br, 16<<10)
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			br.Reset(wire)
			r.br.Reset(&br)
			r.pending = 0
			for {
				tag, body, err := r.next(maxMessageBody)
				if err == io.EOF {
					break
				}
				if err != nil {
					b.Fatal(err)
				}
				if err := decodeFrontend(&msg, tag, body); err != nil {
					b.Fatal(err)
				}
				msg.releaseBodyViews()
				r.discardPending()
			}
		}
	})

	cols := make([]column, 16)
	for i := range cols {
		cols[i] = column{name: "column_name_x", tableOID: 1001, attrNum: int16(i + 1), typ: typeInt8}
	}
	stmt := &prepared{cols: cols, wireParams: 4, paramOIDs: []int32{oidInt8, oidText, oidBool, oidJSONB}}
	binFmt := []int16{formatBinary}

	b.Run("rowdesc_16cols/before", func(b *testing.B) {
		w := newWriter(io.Discard, 16<<10)
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			if err := w.rowDescription(cols, binFmt); err != nil {
				b.Fatal(err)
			}
		}
	})

	b.Run("rowdesc_16cols/after_cached", func(b *testing.B) {
		w := newWriter(io.Discard, 16<<10)
		if err := w.preparedRowDescription(stmt, binFmt); err != nil {
			b.Fatal(err)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			if err := w.preparedRowDescription(stmt, binFmt); err != nil {
				b.Fatal(err)
			}
		}
	})

	b.Run("control_frames/before_begin_end", func(b *testing.B) {
		w := newWriter(io.Discard, 16<<10)
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			w.begin(msgParseComplete)
			w.end()
			w.begin(msgBindComplete)
			w.end()
			w.begin(msgNoData)
			w.end()
			w.begin(msgCommandComplete)
			w.buf = append(w.buf, "SELECT "...)
			w.buf = append(w.buf, "42"...)
			w.buf = append(w.buf, 0)
			w.end()
			w.begin(msgReadyForQuery)
			w.byte(statusIdle)
			w.end()
		}
	})

	b.Run("control_frames/after_static", func(b *testing.B) {
		w := newWriter(io.Discard, 16<<10)
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			w.parseComplete()
			w.bindComplete()
			w.noData()
			w.commandCompleteSelect(42)
			w.readyForQuery(statusIdle)
		}
	})

	b.Run("bind_close_unnamed/before_alloc", func(b *testing.B) {
		srv := &Server{opts: Options{MessageReadTimeout: time.Second, WriteTimeout: time.Second}}
		s := newSession(srv, &countingPipeConn{r: bytes.NewReader(nil)})
		s.w = newWriter(io.Discard, 16<<10)
		st := &prepared{name: "s1", wireParams: 1, paramOIDs: []int32{oidInt8}, cols: []column{{name: "n", typ: typeInt8}}}
		s.statements["s1"] = st
		bindBody := buildBindBody("", "s1", nil, [][]byte{[]byte("42")}, []int16{formatBinary})
		closeBody := buildDescribeBody(targetPortal, "")
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			// Simulate pre-PR drop without sparePortal recycling.
			s.sparePortal = nil
			if err := decodeFrontend(&s.msg, msgBind, bindBody); err != nil {
				b.Fatal(err)
			}
			if err := s.handleBind(); err != nil {
				b.Fatal(err)
			}
			s.msg.releaseBodyViews()
			if err := decodeFrontend(&s.msg, msgClose, closeBody); err != nil {
				b.Fatal(err)
			}
			if err := s.handleClose(); err != nil {
				b.Fatal(err)
			}
			s.msg.releaseBodyViews()
		}
	})

	b.Run("bind_close_unnamed/after_recycled", func(b *testing.B) {
		srv := &Server{opts: Options{MessageReadTimeout: time.Second, WriteTimeout: time.Second}}
		s := newSession(srv, &countingPipeConn{r: bytes.NewReader(nil)})
		s.w = newWriter(io.Discard, 16<<10)
		st := &prepared{name: "s1", wireParams: 1, paramOIDs: []int32{oidInt8}, cols: []column{{name: "n", typ: typeInt8}}}
		s.statements["s1"] = st
		bindBody := buildBindBody("", "s1", nil, [][]byte{[]byte("42")}, []int16{formatBinary})
		closeBody := buildDescribeBody(targetPortal, "")
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			if err := decodeFrontend(&s.msg, msgBind, bindBody); err != nil {
				b.Fatal(err)
			}
			if err := s.handleBind(); err != nil {
				b.Fatal(err)
			}
			s.msg.releaseBodyViews()
			if err := decodeFrontend(&s.msg, msgClose, closeBody); err != nil {
				b.Fatal(err)
			}
			if err := s.handleClose(); err != nil {
				b.Fatal(err)
			}
			s.msg.releaseBodyViews()
		}
	})

	b.Run("sync_16q_pipeline/after_coalesced", func(b *testing.B) {
		srv := &Server{opts: Options{MessageReadTimeout: time.Second, WriteTimeout: time.Second}}
		wire := buildPipelineBytes(16)
		wire = appendFramed(wire, msgTerminate, nil)
		conn := &countingPipeConn{r: bytes.NewReader(wire)}
		s := newSession(srv, conn)
		st := &prepared{
			name: "s1",
			kind: kindSelect,
			fixed: &fixedResult{
				cols: []column{{name: "n", typ: typeInt8}},
				rows: [][]*string{{ptrString("42")}},
				tag:  "SELECT 1",
			},
			cols: []column{{name: "n", typ: typeInt8}},
		}
		s.statements["s1"] = st
		// Warm once.
		if err := s.loop(); err != nil {
			b.Fatal(err)
		}
		var totalWrites, totalDeadlines int64
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			conn.r.Reset(wire)
			conn.resetCounters()
			s.terminated = false
			s.failed = false
			s.r.br.Reset(conn)
			s.r.pending = 0
			s.w.bw.Reset(conn)
			s.w.err = nil
			if err := s.loop(); err != nil {
				b.Fatal(err)
			}
			totalWrites += int64(conn.writes)
			totalDeadlines += int64(conn.readDeadlines + conn.wrDeadlines)
		}
		b.StopTimer()
		b.ReportMetric(float64(totalWrites)/float64(b.N), "writes/op")
		b.ReportMetric(float64(totalDeadlines)/float64(b.N), "deadlines/op")
	})
}
