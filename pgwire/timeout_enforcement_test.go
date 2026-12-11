package pgwire

import (
	"fmt"
	"strings"
	"testing"
	"time"
)

func TestStatementTimeoutEnforcedAndRecoverable(t *testing.T) {
	s := newTestServer(t, Options{MaxIntermediateBytes: UnlimitedResults})
	c := dial(t, s)
	c.startup(map[string]string{"user": "alice", "database": "appdb"})

	if got := commandTagOf(t, c.query(`CREATE TABLE seed (n INTEGER PRIMARY KEY)`)); got != "CREATE TABLE" {
		t.Fatalf("CREATE TABLE seed: %q", got)
	}
	// Populate 100 rows so a 4-way cross join produces 100M combinations without
	// hitting the recursive CTE 1000-iteration cap on fast CPUs.
	for i := 1; i <= 100; i++ {
		msgs := c.query(fmt.Sprintf(`INSERT INTO seed (n) VALUES (%d)`, i))
		if got := commandTagOf(t, msgs); got != "INSERT 0 1" {
			t.Fatalf("INSERT seed %d: %q (msgs=%v)", i, got, msgs)
		}
	}
	if got := commandTagOf(t, c.query(`SET statement_timeout = '5ms'`)); got != "SET" {
		t.Fatalf("SET statement_timeout: %q", got)
	}

	// 4-way cross join (100M rows) exceeds 5ms and must be canceled with
	// SQLSTATE 57014 and a statement-timeout message.
	msgs := c.query(`SELECT count(*) FROM seed a CROSS JOIN seed b CROSS JOIN seed c CROSS JOIN seed d`)
	expectError(t, msgs, sqlstateQueryCanceled)

	foundTimeoutMsg := false
	for _, m := range msgs {
		if m.tag == msgErrorResponse {
			if strings.Contains(string(m.body), "statement timeout") {
				foundTimeoutMsg = true
			}
		}
	}
	if !foundTimeoutMsg {
		t.Fatalf("expected 'statement timeout' in ErrorResponse, got %v", msgs)
	}

	// After resetting statement_timeout, subsequent queries on the same session
	// must succeed cleanly (no leaked cancellation state).
	if got := commandTagOf(t, c.query(`SET statement_timeout = 0`)); got != "SET" {
		t.Fatalf("RESET statement_timeout: %q", got)
	}
	if rows := rowsOf(t, c.query(`SELECT 42`)); len(rows) != 1 || string(rows[0][0]) != "42" {
		t.Fatalf("post-timeout SELECT 42 = %v, want [[42]]", rows)
	}
}

func TestIdleInTransactionSessionTimeoutEnforced(t *testing.T) {
	c := connect(t)

	if got := commandTagOf(t, c.query(`SET idle_in_transaction_session_timeout = '40ms'`)); got != "SET" {
		t.Fatalf("SET idle_in_transaction_session_timeout: %q", got)
	}
	if got := commandTagOf(t, c.query(`BEGIN`)); got != "BEGIN" {
		t.Fatalf("BEGIN: %q", got)
	}

	// Remain idle in the open transaction past the 40ms timeout.
	time.Sleep(80 * time.Millisecond)

	// Server should send a FATAL ErrorResponse with SQLSTATE 25P03 and close.
	m := c.recv()
	if m.tag != msgErrorResponse {
		t.Fatalf("expected ErrorResponse after idle-in-transaction timeout, got %q", m.tag)
	}
	body := string(m.body)
	if !strings.Contains(body, sqlstateIdleInTransactionTimeout) {
		t.Fatalf("expected SQLSTATE %s in ErrorResponse, got %q", sqlstateIdleInTransactionTimeout, body)
	}
	if !strings.Contains(body, "idle-in-transaction timeout") {
		t.Fatalf("expected idle-in-transaction timeout message, got %q", body)
	}
}

func TestIdleInTransactionSessionTimeoutGUCFormatsAndValidation(t *testing.T) {
	c := connect(t)

	if got := rowsOf(t, c.query(`SHOW idle_in_transaction_session_timeout`)); len(got) != 1 || string(got[0][0]) != "0" {
		t.Fatalf("initial SHOW idle_in_transaction_session_timeout = %v, want [[0]]", got)
	}

	// Accept standard PostgreSQL duration units, bare milliseconds, and zero forms.
	for _, tc := range []struct {
		set  string
		show string
	}{
		{`'5s'`, "5s"},
		{`5000`, "5000"},
		{`'5000ms'`, "5000ms"},
		{`'2min'`, "2min"},
		{`'1h'`, "1h"},
		{`'1d'`, "1d"},
		{`0`, "0"},
		{`'0ms'`, "0ms"},
		{`'0s'`, "0s"},
	} {
		if got := commandTagOf(t, c.query(`SET idle_in_transaction_session_timeout = `+tc.set)); got != "SET" {
			t.Fatalf("SET %s: tag = %q, want SET", tc.set, got)
		}
		if got := rowsOf(t, c.query(`SHOW idle_in_transaction_session_timeout`)); len(got) != 1 || string(got[0][0]) != tc.show {
			t.Fatalf("SHOW after SET %s = %q, want %q", tc.set, got, tc.show)
		}
	}

	// SET LOCAL reverts at transaction end (COMMIT or ROLLBACK).
	if got := commandTagOf(t, c.query(`SET idle_in_transaction_session_timeout = '30s'`)); got != "SET" {
		t.Fatalf("SET 30s: %q", got)
	}
	if got := commandTagOf(t, c.query(`BEGIN`)); got != "BEGIN" {
		t.Fatalf("BEGIN: %q", got)
	}
	if got := commandTagOf(t, c.query(`SET LOCAL idle_in_transaction_session_timeout = '2s'`)); got != "SET" {
		t.Fatalf("SET LOCAL: %q", got)
	}
	if got := rowsOf(t, c.query(`SHOW idle_in_transaction_session_timeout`)); len(got) != 1 || string(got[0][0]) != "2s" {
		t.Fatalf("SHOW inside tx = %q, want 2s", got)
	}
	if got := commandTagOf(t, c.query(`COMMIT`)); got != "COMMIT" {
		t.Fatalf("COMMIT: %q", got)
	}
	if got := rowsOf(t, c.query(`SHOW idle_in_transaction_session_timeout`)); len(got) != 1 || string(got[0][0]) != "30s" {
		t.Fatalf("SHOW after COMMIT = %q, want 30s", got)
	}

	if got := commandTagOf(t, c.query(`RESET idle_in_transaction_session_timeout`)); got != "RESET" && got != "SET" {
		t.Fatalf("RESET: %q", got)
	}
	if got := rowsOf(t, c.query(`SHOW idle_in_transaction_session_timeout`)); len(got) != 1 || string(got[0][0]) != "0" {
		t.Fatalf("SHOW after RESET = %q, want 0", got)
	}

	// Invalid and int64-Duration-overflowing values fail closed with SQLSTATE 22023.
	invalidValues := []string{
		`'-1s'`, `-10`, `'abc'`, `'1.5s'`, `''`, `'5sec'`,
		`'9223372036854775807'`, `'9223372036854775s'`, `'106751991167301d'`,
	}
	for _, val := range invalidValues {
		expectError(t, c.query(`SET idle_in_transaction_session_timeout = `+val), sqlstateInvalidParameterValue)
		expectError(t, c.query(`SET statement_timeout = `+val), sqlstateInvalidParameterValue)
	}
}

func TestServerDefaultIdleInTxAndStatementTimeouts(t *testing.T) {
	// Negative server defaults are rejected by NewServer.
	db := testDatabase(t, "users", corpus)
	for _, opts := range []Options{
		{Auth: Trust(), IdleInTransactionSessionTimeout: -time.Millisecond},
		{Auth: Trust(), StatementTimeout: -time.Millisecond},
	} {
		if _, err := NewServer(db, opts); err == nil {
			t.Fatalf("NewServer accepted negative timeout %+v", opts)
		}
	}

	srv := newTestServer(t, Options{
		IdleInTransactionSessionTimeout: 40 * time.Millisecond,
		StatementTimeout:                15 * time.Millisecond,
	})
	c := dial(t, srv)
	c.startup(map[string]string{"user": "alice", "database": "appdb"})

	if got := rowsOf(t, c.query(`SHOW idle_in_transaction_session_timeout`)); len(got) != 1 || string(got[0][0]) != "40ms" {
		t.Fatalf("SHOW idle_in_transaction_session_timeout = %q, want 40ms", got)
	}
	if got := rowsOf(t, c.query(`SHOW statement_timeout`)); len(got) != 1 || string(got[0][0]) != "15ms" {
		t.Fatalf("SHOW statement_timeout = %q, want 15ms", got)
	}

	// Override with 0, then RESET restores server defaults.
	if got := commandTagOf(t, c.query(`SET idle_in_transaction_session_timeout = 0`)); got != "SET" {
		t.Fatalf("SET 0: %q", got)
	}
	if got := commandTagOf(t, c.query(`RESET idle_in_transaction_session_timeout`)); got != "RESET" && got != "SET" {
		t.Fatalf("RESET: %q", got)
	}
	if got := rowsOf(t, c.query(`SHOW idle_in_transaction_session_timeout`)); len(got) != 1 || string(got[0][0]) != "40ms" {
		t.Fatalf("SHOW after RESET = %q, want 40ms", got)
	}

	// Server default idle_in_transaction_session_timeout applies without explicit SET.
	if got := commandTagOf(t, c.query(`BEGIN`)); got != "BEGIN" {
		t.Fatalf("BEGIN: %q", got)
	}
	time.Sleep(80 * time.Millisecond)
	expectFatalThenEOF(t, c, sqlstateIdleInTransactionTimeout, "idle-in-transaction timeout")
}
