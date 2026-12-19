package pgwire

import "testing"

// SET TRANSACTION and SET SESSION CHARACTERISTICS AS TRANSACTION admit exactly
// the modes BEGIN admits. SET TRANSACTION changes the open block's isolation
// only before it has run a query; the session form sets the defaults later
// BEGINs use. gateway's TestPostgreSQLSetTransactionStateChecksMatchPostgres
// pins every PostgreSQL state check on both backends.
func TestSetTransactionModesMatchBegin(t *testing.T) {
	c := connect(t)
	show := func(name string) string {
		t.Helper()
		rows := rowsOf(t, c.query(`SHOW `+name))
		if len(rows) != 1 {
			t.Fatalf("SHOW %s = %v", name, rows)
		}
		return string(rows[0][0])
	}

	// Outside a block PostgreSQL warns (25P01) and changes nothing.
	execSimpleExpectTag(t, c, `SET TRANSACTION ISOLATION LEVEL SERIALIZABLE`, "SET")
	if got := show("transaction_isolation"); got != "read committed" {
		t.Fatalf("transaction_isolation after SET TRANSACTION outside a block = %q", got)
	}

	execSimpleExpectTag(t, c, `BEGIN`, "BEGIN")
	execSimpleExpectTag(t, c, `SET TRANSACTION ISOLATION LEVEL SERIALIZABLE, READ ONLY`, "SET")
	if got := show("transaction_isolation"); got != "serializable" {
		t.Fatalf("transaction_isolation after SET TRANSACTION = %q", got)
	}
	expectError(t, c.query(`DELETE FROM users WHERE id = 'nobody'`), sqlstateReadOnlyTransaction)
	execSimpleExpectTag(t, c, `ROLLBACK`, "ROLLBACK")

	execSimpleExpectTag(t, c, `BEGIN`, "BEGIN")
	execSimpleExpectTag(t, c, `SELECT id FROM users LIMIT 1`, "")
	expectError(t, c.query(`SET TRANSACTION ISOLATION LEVEL SERIALIZABLE`), sqlstateActiveSQLTransaction)
	execSimpleExpectTag(t, c, `ROLLBACK`, "ROLLBACK")

	// An extended-protocol statement uses the block too: SET TRANSACTION
	// after it is refused and must not restart the block under it.
	execSimpleExpectTag(t, c, `BEGIN`, "BEGIN")
	c.send(msgParse, parseMsg("del", `DELETE FROM users WHERE id = $1`))
	c.send(msgBind, bindMsg("", "del", nil, [][]byte{[]byte("1")}, nil))
	c.send(msgExecute, executeMsg("", 0))
	c.send(msgSync, nil)
	if got := commandTagOf(t, c.until(msgReadyForQuery)); got != "DELETE 1" {
		t.Fatalf("extended DELETE tag = %q", got)
	}
	expectError(t, c.query(`SET TRANSACTION ISOLATION LEVEL SERIALIZABLE`), sqlstateActiveSQLTransaction)
	execSimpleExpectTag(t, c, `ROLLBACK`, "ROLLBACK")

	for _, refused := range []string{
		`SET TRANSACTION ISOLATION LEVEL READ UNCOMMITTED`,
		`SET TRANSACTION DEFERRABLE`,
		`SET TRANSACTION SNAPSHOT '00000003-0000001B-1'`,
		`SET SESSION CHARACTERISTICS AS TRANSACTION NOT DEFERRABLE`,
	} {
		execSimpleExpectTag(t, c, `BEGIN`, "BEGIN")
		expectError(t, c.query(refused), sqlstateFeatureNotSupported)
		execSimpleExpectTag(t, c, `ROLLBACK`, "ROLLBACK")
	}

	execSimpleExpectTag(t, c, `SET SESSION CHARACTERISTICS AS TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY`, "SET")
	if got := show("default_transaction_isolation"); got != "repeatable read" {
		t.Fatalf("default_transaction_isolation = %q", got)
	}
	if got := show("default_transaction_read_only"); got != "on" {
		t.Fatalf("default_transaction_read_only = %q", got)
	}
	execSimpleExpectTag(t, c, `BEGIN`, "BEGIN")
	if got := show("transaction_isolation"); got != "repeatable read" {
		t.Fatalf("transaction_isolation from session characteristics = %q", got)
	}
	execSimpleExpectTag(t, c, `COMMIT`, "COMMIT")
}
