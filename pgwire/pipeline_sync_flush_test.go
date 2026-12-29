package pgwire

import (
	"bytes"
	"context"
	"encoding/binary"
	"io"
	"testing"
	"time"
)

func TestReaderHasBufferedSyncOrFlush(t *testing.T) {
	type frameSpec struct {
		tag  byte
		body []byte
	}
	build := func(parts ...frameSpec) []byte {
		var out []byte
		for _, p := range parts {
			out = appendFramed(out, p.tag, p.body)
		}
		return out
	}
	newLoadedReader := func(wire []byte) *reader {
		r := newReader(bytes.NewReader(wire), 4<<10)
		if len(wire) > 0 {
			if _, err := r.br.Peek(len(wire)); err != nil && err != io.EOF {
				t.Fatalf("peek: %v", err)
			}
		}
		return r
	}

	cases := []struct {
		name string
		wire []byte
		want bool
	}{
		{name: "empty", wire: nil, want: false},
		{name: "partial_sync", wire: []byte{msgSync, 0, 0, 0}, want: false},
		{name: "unsynced_parse_bind_exec", wire: build(
			frameSpec{msgParse, parseMsg("", "SELECT $1", oidText)},
			frameSpec{msgBind, bindMsg("", "", nil, [][]byte{[]byte("a")}, nil)},
			frameSpec{msgDescribe, describeMsg(targetPortal, "")},
			frameSpec{msgExecute, executeMsg("", 0)},
		), want: false},
		{name: "trailing_sync", wire: build(
			frameSpec{msgBind, bindMsg("", "", nil, nil, nil)},
			frameSpec{msgExecute, executeMsg("", 0)},
			frameSpec{msgSync, nil},
		), want: true},
		{name: "trailing_flush", wire: build(
			frameSpec{msgBind, bindMsg("", "", nil, nil, nil)},
			frameSpec{msgExecute, executeMsg("", 0)},
			frameSpec{msgFlush, nil},
		), want: true},
		{name: "trailing_terminate", wire: build(
			frameSpec{msgBind, bindMsg("", "", nil, nil, nil)},
			frameSpec{msgTerminate, nil},
		), want: true},
		{name: "malformed_sync_length", wire: []byte{msgSync, 0, 0, 0, 5, 0}, want: false},
		{name: "malformed_preceding_length", wire: []byte{msgParse, 0, 0, 0, 3, msgSync, 0, 0, 0, 4}, want: false},
		{name: "partial_trailing_after_unsynced", wire: append(build(
			frameSpec{msgParse, parseMsg("", "SELECT 1")},
		), msgSync, 0, 0), want: false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r := newLoadedReader(tc.wire)
			if got := r.hasBufferedSyncOrFlush(); got != tc.want {
				t.Fatalf("hasBufferedSyncOrFlush() = %v, want %v", got, tc.want)
			}
		})
	}

	// Verify zero allocations on warm calls.
	wire := build(
		frameSpec{msgBind, bindMsg("", "s1", nil, nil, nil)},
		frameSpec{msgDescribe, describeMsg(targetPortal, "")},
		frameSpec{msgExecute, executeMsg("", 0)},
		frameSpec{msgSync, nil},
	)
	r := newLoadedReader(wire)
	allocs := testing.AllocsPerRun(100, func() {
		if !r.hasBufferedSyncOrFlush() {
			t.Fatal("expected true")
		}
	})
	if allocs != 0 {
		t.Fatalf("hasBufferedSyncOrFlush allocs = %.2f, want 0", allocs)
	}
}

func writeFrame(buf *bytes.Buffer, tag byte, body []byte) {
	buf.WriteByte(tag)
	var lenBuf [4]byte
	binary.BigEndian.PutUint32(lenBuf[:], uint32(len(body)+4))
	buf.Write(lenBuf[:])
	buf.Write(body)
}

func readMessagesUntilReady(ctx context.Context, c *testClient) ([]backendMessage, error) {
	var msgs []backendMessage
	var hdr [5]byte
	for {
		if err := ctx.Err(); err != nil {
			return msgs, err
		}
		if deadline, ok := ctx.Deadline(); ok {
			_ = c.conn.SetReadDeadline(deadline)
		}
		if _, err := io.ReadFull(c.br, hdr[:]); err != nil {
			return msgs, err
		}
		n := int(binary.BigEndian.Uint32(hdr[1:])) - 4
		body := make([]byte, n)
		if _, err := io.ReadFull(c.br, body); err != nil {
			return msgs, err
		}
		m := backendMessage{tag: hdr[0], body: body}
		msgs = append(msgs, m)
		if m.tag == msgReadyForQuery {
			return msgs, nil
		}
	}
}

// TestPipelineSyncFlushesBeforeFollowingUnsyncedQuery reproduces the exact PG
// 18.6 psql_pipeline.sql hang where \syncpipeline is followed immediately by
// another extended-protocol command (with no trailing Sync or Flush) and then
// \getresults waits for the first Sync's ReadyForQuery.
func TestPipelineSyncFlushesBeforeFollowingUnsyncedQuery(t *testing.T) {
	base := atomicTestBackend{embeddedBackend{database: testDatabase(t, "items", nil)}}
	srv, err := NewServerWithBackend(base, Options{Auth: Trust(), Database: "pipetest"})
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Close()

	t.Run("error_before_sync_then_unsynced_select", func(t *testing.T) {
		c := dial(t, srv)
		c.startup(map[string]string{"user": "bob", "database": "pipetest"})

		// Send both the failing INSERT + Sync AND the subsequent unsynced
		// SELECT in a single write so the server's bufio.Reader buffers the
		// follow-up Parse/Bind/Describe/Execute alongside the Sync.
		var pkt bytes.Buffer
		writeFrame(&pkt, msgParse, parseMsg("", `INSERT INTO psql_pipeline_defer VALUES ($1), ($1)`))
		writeFrame(&pkt, msgBind, bindMsg("", "", nil, [][]byte{[]byte("1")}, nil))
		writeFrame(&pkt, msgDescribe, describeMsg(targetPortal, ""))
		writeFrame(&pkt, msgExecute, executeMsg("", 0))
		writeFrame(&pkt, msgSync, nil)

		writeFrame(&pkt, msgParse, parseMsg("", `SELECT $1`, oidText))
		writeFrame(&pkt, msgBind, bindMsg("", "", nil, [][]byte{[]byte("after_sync_1")}, nil))
		writeFrame(&pkt, msgDescribe, describeMsg(targetPortal, ""))
		writeFrame(&pkt, msgExecute, executeMsg("", 0))
		c.sendRaw(pkt.Bytes())

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		msgs, err := readMessagesUntilReady(ctx, c)
		if err != nil {
			t.Fatalf("deadlock/timeout waiting for ReadyForQuery after \\syncpipeline: %v", err)
		}
		var sawError bool
		for _, m := range msgs {
			if m.tag == msgErrorResponse {
				sawError = true
			}
		}
		if !sawError {
			t.Fatalf("expected ErrorResponse before ReadyForQuery, got %v", msgs)
		}

		// Finish the second query with Sync and verify its result arrives cleanly.
		c.send(msgSync, nil)
		msgs2, err := readMessagesUntilReady(ctx, c)
		if err != nil {
			t.Fatalf("timeout waiting for second ReadyForQuery: %v", err)
		}
		var sawRow bool
		for _, m := range msgs2 {
			if m.tag == msgDataRow && bytes.Contains(m.body, []byte("after_sync_1")) {
				sawRow = true
			}
		}
		if !sawRow {
			t.Fatalf("expected DataRow with after_sync_1, got %v", msgs2)
		}
	})

	t.Run("clean_select_before_sync_then_unsynced_select", func(t *testing.T) {
		c := dial(t, srv)
		c.startup(map[string]string{"user": "bob", "database": "pipetest"})

		var pkt bytes.Buffer
		writeFrame(&pkt, msgParse, parseMsg("", `SELECT $1`, oidText))
		writeFrame(&pkt, msgBind, bindMsg("", "", nil, [][]byte{[]byte("before_sync")}, nil))
		writeFrame(&pkt, msgDescribe, describeMsg(targetPortal, ""))
		writeFrame(&pkt, msgExecute, executeMsg("", 0))
		writeFrame(&pkt, msgSync, nil)

		writeFrame(&pkt, msgParse, parseMsg("", `SELECT $1`, oidText))
		writeFrame(&pkt, msgBind, bindMsg("", "", nil, [][]byte{[]byte("after_sync")}, nil))
		writeFrame(&pkt, msgDescribe, describeMsg(targetPortal, ""))
		writeFrame(&pkt, msgExecute, executeMsg("", 0))
		c.sendRaw(pkt.Bytes())

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		msgs, err := readMessagesUntilReady(ctx, c)
		if err != nil {
			t.Fatalf("deadlock/timeout waiting for ReadyForQuery: %v", err)
		}
		var sawBefore bool
		for _, m := range msgs {
			if m.tag == msgDataRow && bytes.Contains(m.body, []byte("before_sync")) {
				sawBefore = true
			}
		}
		if !sawBefore {
			t.Fatalf("expected DataRow with before_sync, got %v", msgs)
		}

		c.send(msgSync, nil)
		msgs2, err := readMessagesUntilReady(ctx, c)
		if err != nil {
			t.Fatalf("timeout waiting for second ReadyForQuery: %v", err)
		}
		var sawAfter bool
		for _, m := range msgs2 {
			if m.tag == msgDataRow && bytes.Contains(m.body, []byte("after_sync")) {
				sawAfter = true
			}
		}
		if !sawAfter {
			t.Fatalf("expected DataRow with after_sync, got %v", msgs2)
		}
	})

	t.Run("direct_pipeline_insert_before_sync_then_unsynced_insert", func(t *testing.T) {
		c := dial(t, srv)
		c.startup(map[string]string{"user": "bob", "database": "pipetest"})
		requireWireOK(t, c.query(`CREATE TABLE pipe_sync_items (id BIGINT PRIMARY KEY, note TEXT)`))

		var pkt bytes.Buffer
		writeFrame(&pkt, msgParse, parseMsg("ins_sync", `INSERT INTO pipe_sync_items (id, note) VALUES ($1, $2)`, oidInt8, oidText))
		writeFrame(&pkt, msgBind, bindMsg("", "ins_sync", nil, [][]byte{[]byte("1"), []byte("a")}, nil))
		writeFrame(&pkt, msgExecute, executeMsg("", 0))
		writeFrame(&pkt, msgSync, nil)

		writeFrame(&pkt, msgBind, bindMsg("", "ins_sync", nil, [][]byte{[]byte("2"), []byte("b")}, nil))
		writeFrame(&pkt, msgExecute, executeMsg("", 0))
		c.sendRaw(pkt.Bytes())

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		msgs, err := readMessagesUntilReady(ctx, c)
		if err != nil {
			t.Fatalf("deadlock/timeout waiting for direct-pipeline ReadyForQuery: %v", err)
		}
		requireWireOK(t, msgs)

		c.send(msgSync, nil)
		msgs2, err := readMessagesUntilReady(ctx, c)
		if err != nil {
			t.Fatalf("timeout waiting for second direct-pipeline ReadyForQuery: %v", err)
		}
		requireWireOK(t, msgs2)

		rows := rowsOf(t, c.query(`SELECT id FROM pipe_sync_items ORDER BY id`))
		if len(rows) != 2 {
			t.Fatalf("expected 2 inserted rows, got %v", rows)
		}
	})
}
