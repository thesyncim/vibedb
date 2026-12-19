package gateway

import (
	"fmt"
	"strings"
	"testing"
)

// TestLiveRF3TransactionWriteLimits drives the vibedb.max_transaction_write_*
// settings through pgwire into live RF3 cluster transactions: autocommit and
// explicit transactions fail with SQLSTATE 53400 past the limit, and RESET
// restores the unlimited default.
func TestLiveRF3TransactionWriteLimits(t *testing.T) {
	h := newLiveRF3MultiShardHarness(t)
	c := openSQLDiagnosticWireSession(t, h.server)

	wireRequireOK(t, c.query(t, `SET vibedb.max_transaction_write_keys = 1`), 'I')
	wireRequireOK(t, c.query(t, fmt.Sprintf(`INSERT INTO messages (id, n) VALUES ('%s', 1)`, h.leftKey)), 'I')

	msgs := c.query(t, fmt.Sprintf(`INSERT INTO messages (id, n) VALUES ('%s', 2), ('%s', 3)`, h.leftKey2, h.rightKey))
	if got := wireErrorSQLState(t, msgs); got != "53400" {
		t.Fatalf("autocommit over key limit: SQLSTATE %s, want 53400", got)
	}
	if msg := wireErrorField(t, msgs, 'M'); !strings.Contains(msg, "vibedb.max_transaction_write_keys (1)") {
		t.Fatalf("message = %q", msg)
	}

	wireRequireOK(t, c.query(t, `BEGIN`), 'T')
	wireRequireOK(t, c.query(t, fmt.Sprintf(`INSERT INTO messages (id, n) VALUES ('%s', 2)`, h.leftKey2)), 'T')
	msgs = c.query(t, fmt.Sprintf(`INSERT INTO messages (id, n) VALUES ('%s', 3)`, h.rightKey))
	if got := wireErrorSQLState(t, msgs); got != "53400" {
		t.Fatalf("explicit txn over key limit: SQLSTATE %s, want 53400", got)
	}
	wireRequireOK(t, c.query(t, `ROLLBACK`), 'I')

	wireRequireOK(t, c.query(t, `RESET vibedb.max_transaction_write_keys`), 'I')

	// SET LOCAL inside an open transaction applies to its later writes.
	wireRequireOK(t, c.query(t, `BEGIN`), 'T')
	wireRequireOK(t, c.query(t, `SET LOCAL vibedb.max_transaction_write_keys = 1`), 'T')
	msgs = c.query(t, fmt.Sprintf(`INSERT INTO messages (id, n) VALUES ('%s', 2), ('%s', 3)`, h.leftKey2, h.rightKey))
	if got := wireErrorSQLState(t, msgs); got != "53400" {
		t.Fatalf("SET LOCAL in open txn: SQLSTATE %s, want 53400", got)
	}
	wireRequireOK(t, c.query(t, `ROLLBACK`), 'I')

	wireRequireOK(t, c.query(t, `SET vibedb.max_transaction_write_bytes = 8`), 'I')
	msgs = c.query(t, fmt.Sprintf(`INSERT INTO messages (id, n) VALUES ('%s', 2)`, h.leftKey2))
	if got := wireErrorSQLState(t, msgs); got != "53400" {
		t.Fatalf("over byte limit: SQLSTATE %s, want 53400", got)
	}

	wireRequireOK(t, c.query(t, `RESET vibedb.max_transaction_write_bytes`), 'I')
	wireRequireOK(t, c.query(t, fmt.Sprintf(`INSERT INTO messages (id, n) VALUES ('%s', 2), ('%s', 3)`, h.leftKey2, h.rightKey)), 'I')
	if rows := wireRows(t, c.query(t, `SELECT count(*) FROM messages`)); len(rows) != 1 || rows[0][0] != "3" {
		t.Fatalf("rows = %v, want 3", rows)
	}
}
