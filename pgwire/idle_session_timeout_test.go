package pgwire

import (
	"encoding/binary"
	"errors"
	"io"
	"net"
	"strings"
	"testing"
	"time"
)

// expectFatalThenEOF reads one FATAL ErrorResponse carrying code and then
// requires the server to have closed the connection.
func expectFatalThenEOF(t *testing.T, c *testClient, code, text string) {
	t.Helper()
	m := c.recv()
	if m.tag != msgErrorResponse {
		t.Fatalf("expected a FATAL ErrorResponse, got %q", m.tag)
	}
	body := string(m.body)
	if !strings.Contains(body, "SFATAL") || !strings.Contains(body, "C"+code) || !strings.Contains(body, text) {
		t.Fatalf("ErrorResponse = %q, want FATAL %s containing %q", body, code, text)
	}
	_ = c.conn.SetReadDeadline(time.Now().Add(2 * time.Second))
	if _, err := c.br.ReadByte(); !errors.Is(err, io.EOF) {
		t.Fatalf("after the FATAL the read returned %v, want EOF", err)
	}
}

func TestIdleSessionStaysOpenByDefault(t *testing.T) {
	// A message bound far shorter than the idle wait proves the wait between
	// statements is not bounded by it.
	c := dial(t, newTestServer(t, Options{MessageReadTimeout: 30 * time.Millisecond}))
	c.startup(map[string]string{"user": "tester"})
	if got := rowsOf(t, c.query(`SHOW idle_session_timeout`)); len(got) != 1 || string(got[0][0]) != "0" {
		t.Fatalf("SHOW idle_session_timeout = %v, want 0", got)
	}
	time.Sleep(300 * time.Millisecond)
	if rows := rowsOf(t, c.query(`SELECT 1`)); len(rows) != 1 {
		t.Fatalf("query after an idle wait returned %v", rows)
	}
	// An open transaction without idle_in_transaction_session_timeout waits
	// indefinitely too.
	if got := commandTagOf(t, c.query(`BEGIN`)); got != "BEGIN" {
		t.Fatalf("BEGIN: %q", got)
	}
	time.Sleep(300 * time.Millisecond)
	if got := commandTagOf(t, c.query(`COMMIT`)); got != "COMMIT" {
		t.Fatalf("COMMIT after an idle wait in a transaction: %q", got)
	}
}

func TestIdleSessionTimeoutSendsFatal57P05(t *testing.T) {
	c := connect(t)
	if got := commandTagOf(t, c.query(`SET idle_session_timeout = '40ms'`)); got != "SET" {
		t.Fatalf("SET idle_session_timeout: %q", got)
	}
	time.Sleep(100 * time.Millisecond)
	expectFatalThenEOF(t, c, sqlstateIdleSessionTimeout, "idle-session timeout")
}

func TestIdleSessionTimeoutServerDefaultShowAndReset(t *testing.T) {
	c := dial(t, newTestServer(t, Options{IdleSessionTimeout: 2 * time.Second}))
	c.startup(map[string]string{"user": "tester"})
	if got := rowsOf(t, c.query(`SHOW idle_session_timeout`)); len(got) != 1 || string(got[0][0]) != "2000ms" {
		t.Fatalf("SHOW idle_session_timeout = %v, want the server default 2000ms", got)
	}
	if got := commandTagOf(t, c.query(`SET idle_session_timeout = 0`)); got != "SET" {
		t.Fatalf("SET idle_session_timeout = 0: %q", got)
	}
	if got := commandTagOf(t, c.query(`RESET idle_session_timeout`)); got != "SET" && got != "RESET" {
		t.Fatalf("RESET idle_session_timeout: %q", got)
	}
	if got := rowsOf(t, c.query(`SHOW idle_session_timeout`)); len(got) != 1 || string(got[0][0]) != "2000ms" {
		t.Fatalf("SHOW after RESET = %v, want the server default 2000ms", got)
	}
	if got := commandTagOf(t, c.query(`SET idle_session_timeout = '40ms'`)); got != "SET" {
		t.Fatalf("SET idle_session_timeout: %q", got)
	}
	time.Sleep(100 * time.Millisecond)
	expectFatalThenEOF(t, c, sqlstateIdleSessionTimeout, "idle-session timeout")
}

func TestIdleSessionTimeoutServerDefaultApplies(t *testing.T) {
	c := dial(t, newTestServer(t, Options{IdleSessionTimeout: 40 * time.Millisecond}))
	c.startup(map[string]string{"user": "tester"})
	time.Sleep(100 * time.Millisecond)
	expectFatalThenEOF(t, c, sqlstateIdleSessionTimeout, "idle-session timeout")
}

func TestIdleSessionTimeoutDoesNotApplyInsideATransaction(t *testing.T) {
	c := connect(t)
	if got := commandTagOf(t, c.query(`SET idle_session_timeout = '40ms'`)); got != "SET" {
		t.Fatalf("SET idle_session_timeout: %q", got)
	}
	if got := commandTagOf(t, c.query(`BEGIN`)); got != "BEGIN" {
		t.Fatalf("BEGIN: %q", got)
	}
	time.Sleep(150 * time.Millisecond)
	if got := commandTagOf(t, c.query(`COMMIT`)); got != "COMMIT" {
		t.Fatalf("COMMIT after waiting in a transaction: %q", got)
	}
}

func TestIdleInTransactionTimeoutStillSendsFatal25P03(t *testing.T) {
	c := connect(t)
	if got := commandTagOf(t, c.query(`SET idle_in_transaction_session_timeout = '40ms'`)); got != "SET" {
		t.Fatalf("SET: %q", got)
	}
	if got := commandTagOf(t, c.query(`BEGIN`)); got != "BEGIN" {
		t.Fatalf("BEGIN: %q", got)
	}
	time.Sleep(100 * time.Millisecond)
	expectFatalThenEOF(t, c, sqlstateIdleInTransactionTimeout, "idle-in-transaction timeout")
}

func TestHalfSentMessageIsCutOffWithFatal(t *testing.T) {
	for _, tc := range []struct {
		name string
		sent []byte
	}{
		{"first byte only", []byte{msgQuery}},
		{"header without body", func() []byte {
			head := []byte{msgQuery, 0, 0, 0, 0}
			binary.BigEndian.PutUint32(head[1:], 4+64)
			return head
		}()},
		{"partial body", func() []byte {
			head := []byte{msgQuery, 0, 0, 0, 0}
			binary.BigEndian.PutUint32(head[1:], 4+64)
			return append(head, "SELECT"...)
		}()},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := dial(t, newTestServer(t, Options{MessageReadTimeout: 50 * time.Millisecond}))
			c.startup(map[string]string{"user": "tester"})
			c.sendRaw(tc.sent)
			expectFatalThenEOF(t, c, sqlstateProtocolViolation, "did not arrive within")
		})
	}
}

func TestStalledCopyStreamIsCutOffWithFatal(t *testing.T) {
	c := dial(t, newTestServer(t, Options{MessageReadTimeout: 50 * time.Millisecond}))
	c.startup(map[string]string{"user": "tester"})
	c.send(msgQuery, append([]byte(`COPY users (name) FROM STDIN`), 0))
	if m := c.recv(); m.tag != msgCopyInResponse {
		t.Fatalf("expected CopyInResponse, got %q: %s", m.tag, formatError(m.body))
	}
	expectFatalThenEOF(t, c, sqlstateProtocolViolation, "no COPY data arrived")
}

// The message wait and the message-read deadline are per-message work; both
// must stay allocation-free with and without an idle bound.
func TestNextMessageIsAllocationFree(t *testing.T) {
	srv := newTestServer(t, Options{})
	// A real socket: net.Pipe arms a timer per deadline and would measure the
	// pipe, not the session.
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	client, err := net.Dial("tcp", listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	server, err := listener.Accept()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Close(); _ = server.Close() })
	s := newSession(srv, server)
	sync := []byte{msgSync, 0, 0, 0, 4}
	go func() {
		for {
			if _, err := client.Write(sync); err != nil {
				return
			}
		}
	}()
	for _, wait := range []time.Duration{0, time.Minute} {
		if _, _, err := s.nextMessage(maxMessageBody, wait, waitIdleSession); err != nil {
			t.Fatal(err)
		}
		allocs := testing.AllocsPerRun(1000, func() {
			if tag, _, err := s.nextMessage(maxMessageBody, wait, waitIdleSession); err != nil || tag != msgSync {
				t.Fatalf("nextMessage = %q, %v", tag, err)
			}
		})
		if allocs != 0 {
			t.Fatalf("nextMessage with wait %v allocs/op = %.1f, want 0", wait, allocs)
		}
	}
}
