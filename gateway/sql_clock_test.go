package gateway

import (
	"fmt"
	"strconv"
	"testing"
	"time"
)

// TestLiveRF3SQLClockIsTransactionStable pins PostgreSQL's value-function
// clock through the RF3 gateway: now() is the transaction start in every
// statement of a block, wherever it is evaluated (gateway projection, shard
// filter, write path, RETURNING), and statement_timestamp() is the arrival of
// the Query message, shared by all of its statements.
func TestLiveRF3SQLClockIsTransactionStable(t *testing.T) {
	h := newLiveRF3MultiShardHarness(t)
	c := openSQLDiagnosticWireSession(t, h.server)
	one := func(sql string) string {
		t.Helper()
		rows := wireRows(t, c.query(t, sql))
		if len(rows) != 1 || len(rows[0]) != 1 {
			t.Fatalf("%s = %v, want one value", sql, rows)
		}
		v, err := strconv.Unquote(rows[0][0])
		if err != nil {
			return rows[0][0]
		}
		return v
	}

	wireRequireOK(t, c.query(t, fmt.Sprintf(`INSERT INTO messages (id, n) VALUES ('%s', 1), ('%s', 2)`, h.leftKey, h.rightKey)), 'I')
	if got := one(`SELECT (now() = statement_timestamp())::text`); got != "true" {
		t.Fatalf("autocommit now() = statement_timestamp() is %s", got)
	}
	stamps := wireRows(t, c.query(t, `SELECT statement_timestamp()::text; SELECT count(*) FROM messages; SELECT statement_timestamp()::text`))
	if len(stamps) != 3 || stamps[0][0] != stamps[2][0] {
		t.Fatalf("statement_timestamp() across one Query message = %v, want the first and last identical", stamps)
	}

	wireRequireOK(t, c.query(t, `BEGIN`), 'T')
	start := one(`SELECT now()::text`)
	pinned := "'" + start + "'::timestamptz"
	time.Sleep(3 * time.Millisecond)
	if got := one(`SELECT (now() = ` + pinned + ` AND transaction_timestamp() = ` + pinned +
		` AND current_timestamp = ` + pinned + ` AND statement_timestamp() > ` + pinned + `)::text`); got != "true" {
		t.Fatalf("gateway-evaluated clock in a block: %s", got)
	}
	if got := one(`SELECT count(*) FROM messages WHERE now() = ` + pinned); got != "2" {
		t.Fatalf("shard-filtered now() matched %s rows, want 2", got)
	}
	time.Sleep(3 * time.Millisecond)
	wireRequireOK(t, c.query(t, `UPDATE messages SET n = n + 10 WHERE now() = `+pinned), 'T')
	if got := one(`SELECT sum(n) FROM messages`); got != "23" {
		t.Fatalf("UPDATE filtered on now() left sum(n) = %s, want 23", got)
	}
	if got := one(fmt.Sprintf(`UPDATE messages SET n = n WHERE id = '%s' RETURNING (now() = %s)::text`, h.leftKey, pinned)); got != "true" {
		t.Fatalf("RETURNING now() = %s", got)
	}
	wireRequireOK(t, c.query(t, `COMMIT`), 'I')
	if got := one(`SELECT (now() > ` + pinned + `)::text`); got != "true" {
		t.Fatalf("now() after COMMIT did not move past the block's start: %s", got)
	}
}
