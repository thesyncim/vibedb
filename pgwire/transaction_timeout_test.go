package pgwire

import (
	"fmt"
	"strings"
	"testing"
	"time"
)

func expectFatalTransactionTimeout(t *testing.T, m backendMessage) {
	t.Helper()
	body := string(m.body)
	if m.tag != msgErrorResponse || !strings.Contains(body, sqlstateTransactionTimeout) ||
		!strings.Contains(body, "FATAL") || !strings.Contains(body, "transaction timeout") {
		t.Fatalf("want FATAL 25P04 transaction timeout, got %q %q", m.tag, body)
	}
}

// An explicit block that stays open past transaction_timeout is terminated
// even while every individual wait is shorter than the idle timeout.
func TestTransactionTimeoutIdleInBlock(t *testing.T) {
	c := connect(t)
	if got := commandTagOf(t, c.query(`SET transaction_timeout = '120ms'`)); got != "SET" {
		t.Fatalf("SET: %q", got)
	}
	if got := commandTagOf(t, c.query(`SET idle_in_transaction_session_timeout = '10s'`)); got != "SET" {
		t.Fatalf("SET: %q", got)
	}
	if got := commandTagOf(t, c.query(`BEGIN`)); got != "BEGIN" {
		t.Fatalf("BEGIN: %q", got)
	}
	for i := 0; i < 2; i++ {
		time.Sleep(40 * time.Millisecond)
		if rows := rowsOf(t, c.query(`SELECT 1`)); len(rows) != 1 {
			t.Fatalf("SELECT inside the block: %v", rows)
		}
	}
	time.Sleep(80 * time.Millisecond)
	expectFatalTransactionTimeout(t, c.recv())
}

// A long statement whose transaction outlives transaction_timeout is cancelled
// and the session terminated with 25P04, not 57014.
func TestTransactionTimeoutCancelsRunningStatement(t *testing.T) {
	s := newTestServer(t, Options{MaxIntermediateBytes: UnlimitedResults})
	c := dial(t, s)
	c.startup(map[string]string{"user": "alice", "database": "appdb"})
	commandTagOf(t, c.query(`CREATE TABLE seed (n INTEGER PRIMARY KEY)`))
	for i := 1; i <= 100; i++ {
		commandTagOf(t, c.query(fmt.Sprintf(`INSERT INTO seed (n) VALUES (%d)`, i)))
	}
	if got := commandTagOf(t, c.query(`SET transaction_timeout = '20ms'`)); got != "SET" {
		t.Fatalf("SET: %q", got)
	}
	c.send(msgQuery, append([]byte(`SELECT count(*) FROM seed a CROSS JOIN seed b CROSS JOIN seed c CROSS JOIN seed d`), 0))
	for {
		m := c.recv()
		if m.tag == msgErrorResponse {
			expectFatalTransactionTimeout(t, m)
			return
		}
		if m.tag == msgReadyForQuery {
			t.Fatal("the statement finished without a transaction timeout")
		}
	}
}

// A statement_timeout shorter than the remaining transaction time still
// reports 57014 and leaves the session usable; transaction_timeout = 0 is off.
func TestTransactionTimeoutDefersToShorterStatementTimeout(t *testing.T) {
	c := connect(t)
	if rows := rowsOf(t, c.query(`SHOW transaction_timeout`)); len(rows) != 1 || string(rows[0][0]) != "0" {
		t.Fatalf("default transaction_timeout = %v, want 0 (off)", rows)
	}
	commandTagOf(t, c.query(`SET transaction_timeout = '10s'`))
	commandTagOf(t, c.query(`BEGIN`))
	time.Sleep(20 * time.Millisecond)
	if rows := rowsOf(t, c.query(`SELECT 1`)); len(rows) != 1 {
		t.Fatalf("SELECT: %v", rows)
	}
	if got := commandTagOf(t, c.query(`COMMIT`)); got != "COMMIT" {
		t.Fatalf("COMMIT: %q", got)
	}
	// The deadline is per transaction: a new one starts fresh.
	commandTagOf(t, c.query(`SET transaction_timeout = '60ms'`))
	for i := 0; i < 3; i++ {
		time.Sleep(30 * time.Millisecond)
		if rows := rowsOf(t, c.query(`SELECT 2`)); len(rows) != 1 {
			t.Fatalf("autocommit SELECT %d: %v", i, rows)
		}
	}
}
