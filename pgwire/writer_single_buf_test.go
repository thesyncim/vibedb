package pgwire

import (
	"bytes"
	"encoding/binary"
	"testing"
	"time"
)

type singleBufCountingWriter struct {
	buf    bytes.Buffer
	writes int
	sizes  []int
}

func (c *singleBufCountingWriter) Write(p []byte) (int, error) {
	c.writes++
	c.sizes = append(c.sizes, len(p))
	return c.buf.Write(p)
}

func TestWriterSingleBufferCoalescesAndFlushesAt64KiB(t *testing.T) {
	var cw singleBufCountingWriter
	w := newWriter(&cw, writeFlushThreshold)
	if cap(w.out) != defaultWriteBufSize {
		t.Fatalf("initial cap(w.out) = %d, want %d", cap(w.out), defaultWriteBufSize)
	}

	cols := []column{
		{name: "id", typ: typeInt8},
		{name: "payload", typ: typeText},
	}
	if err := w.rowDescription(cols, nil); err != nil {
		t.Fatal(err)
	}
	// ~48 KiB response: must flush in exactly 1 Write syscall.
	payload := bytes.Repeat([]byte("x"), 900)
	for range 50 {
		w.begin(msgDataRow)
		w.int16(2)
		w.int32(8)
		w.rawString("12345678")
		w.int32(int32(len(payload)))
		w.raw(payload)
		w.end()
	}
	w.commandCompleteSelect(50)
	w.readyForQuery(statusIdle)
	if cw.writes != 0 {
		t.Fatalf("mid-query flushed early: writes=%d sizes=%v", cw.writes, cw.sizes)
	}
	if err := w.flush(); err != nil {
		t.Fatal(err)
	}
	if cw.writes != 1 {
		t.Fatalf("48 KiB response took %d writes (%v), want 1", cw.writes, cw.sizes)
	}
	if cw.buf.Len() < 45<<10 {
		t.Fatalf("unexpectedly small wire payload: %d bytes", cw.buf.Len())
	}

	// Verify framing integrity across the entire coalesced buffer.
	raw := cw.buf.Bytes()
	pos := 0
	dataRows := 0
	var lastTag byte
	for pos < len(raw) {
		if pos+5 > len(raw) {
			t.Fatalf("truncated frame header at %d/%d", pos, len(raw))
		}
		lastTag = raw[pos]
		n := int(binary.BigEndian.Uint32(raw[pos+1 : pos+5]))
		if n < 4 || pos+1+n > len(raw) {
			t.Fatalf("bad frame len %d at %d/%d", n, pos, len(raw))
		}
		if lastTag == msgDataRow {
			dataRows++
		}
		pos += 1 + n
	}
	if dataRows != 50 || lastTag != msgReadyForQuery {
		t.Fatalf("decoded dataRows=%d lastTag=%q, want 50 and 'Z'", dataRows, lastTag)
	}

	// Exceeding 64 KiB must auto-flush mid-query at a clean message boundary.
	cw.writes = 0
	cw.sizes = nil
	cw.buf.Reset()
	chunk := bytes.Repeat([]byte("y"), 16<<10)
	for range 5 {
		w.begin(msgDataRow)
		w.raw(chunk)
		w.end()
	}
	if cw.writes != 1 {
		t.Fatalf("80 KiB stream auto-flushed %d times (%v), want 1", cw.writes, cw.sizes)
	}
	if cw.sizes[0] < writeFlushThreshold {
		t.Fatalf("auto-flush size = %d, want >= %d", cw.sizes[0], writeFlushThreshold)
	}
	if err := w.flush(); err != nil {
		t.Fatal(err)
	}
	if cw.writes != 2 {
		t.Fatalf("80 KiB stream total writes = %d (%v), want 2", cw.writes, cw.sizes)
	}
}

func TestSessionBeforeWriteSkippedWhenInactive(t *testing.T) {
	srvNoTimeout := newTestServer(t, Options{WriteTimeout: -1})
	c1 := dial(t, srvNoTimeout)
	c1.startup(map[string]string{"user": "tester"})
	srvNoTimeout.mu.Lock()
	s1 := srvNoTimeout.sessions.get(c1.pid)
	srvNoTimeout.mu.Unlock()
	if s1 == nil {
		t.Fatal("missing session s1")
	}
	if s1.w.beforeWrite != nil {
		t.Fatal("expected nil beforeWrite when WriteTimeout <= 0 and replyWaiter == nil")
	}

	s1.replyWaiter = &blockedReply{waiting: make(chan struct{}), release: make(chan struct{})}
	s1.configureBeforeWrite(s1.conn)
	if s1.w.beforeWrite == nil {
		t.Fatal("expected non-nil beforeWrite when replyWaiter != nil")
	}

	srvTimeout := newTestServer(t, Options{WriteTimeout: 2 * time.Second})
	c2 := dial(t, srvTimeout)
	c2.startup(map[string]string{"user": "tester"})
	srvTimeout.mu.Lock()
	s2 := srvTimeout.sessions.get(c2.pid)
	srvTimeout.mu.Unlock()
	if s2 == nil {
		t.Fatal("missing session s2")
	}
	if s2.w.beforeWrite == nil {
		t.Fatal("expected non-nil beforeWrite when WriteTimeout > 0")
	}
}

func TestReactorDirectSimpleQueryBackToBackAndFallback(t *testing.T) {
	srv := newTestServer(t, Options{})
	c := dial(t, srv)
	c.startup(map[string]string{"user": "tester"})

	// Back-to-back simple 'Q' frames over reactor TCP connection.
	for i := range 5 {
		msgs := c.query(`SELECT 1`)
		if has(msgs, msgErrorResponse) || !has(msgs, msgReadyForQuery) {
			t.Fatalf("iter %d failed: %s", i, tags(msgs))
		}
	}

	// State transition to explicit transaction must fall back cleanly to runOneReactorTurn.
	if msgs := c.query(`BEGIN`); has(msgs, msgErrorResponse) {
		t.Fatalf("BEGIN failed: %s", tags(msgs))
	}
	if msgs := c.query(`SELECT 2`); has(msgs, msgErrorResponse) {
		t.Fatalf("SELECT inside tx failed: %s", tags(msgs))
	}
	if msgs := c.query(`COMMIT`); has(msgs, msgErrorResponse) {
		t.Fatalf("COMMIT failed: %s", tags(msgs))
	}

	// Back to idle simple query after COMMIT.
	if msgs := c.query(`SELECT 3`); has(msgs, msgErrorResponse) {
		t.Fatalf("SELECT after COMMIT failed: %s", tags(msgs))
	}

	// Multi-statement simple query.
	msgs := c.query(`SELECT 1; SELECT 2`)
	if has(msgs, msgErrorResponse) || countTag(msgs, msgDataRow) != 2 || countTag(msgs, msgReadyForQuery) != 1 {
		t.Fatalf("multi-statement simple query got: %s", tags(msgs))
	}
}
