package gateway

import (
	"fmt"
	"testing"
	"time"
)

func TestDistributedDoBlocks(t *testing.T) {
	h := newDistributedPGWireTestHarness(t)
	var store procedureTestStore
	client := procedureTestClient(t, h, &store)
	reader := procedureTestClient(t, h, &store)

	// Pure scalar DO block.
	procedureTestExec(t, client, `DO $$ DECLARE x INTEGER := 1; BEGIN IF x <> 1 THEN RAISE EXCEPTION 'bad'; END IF; END; $$;`, "DO", 'I')

	// Write-capable DO block across two shards commits atomically.
	procedureTestExec(t, client, fmt.Sprintf(`DO $$
	BEGIN
	  INSERT INTO messages(id, n) VALUES ('%s', 10);
	  INSERT INTO messages(id, n) VALUES ('%s', 20);
	END; $$;`, h.leftKey, h.rightKey), "DO", 'I')
	if rows := wireRows(t, reader.query(t, "SELECT id, n FROM messages ORDER BY id")); len(rows) != 2 {
		t.Fatalf("expected 2 rows from DO block, got %v", rows)
	}

	// Exception inside DO rolls back all writes.
	failed := client.query(t, fmt.Sprintf(`DO $$
	BEGIN
	  INSERT INTO messages(id, n) VALUES ('%s', 30);
	  EXECUTE 'INSERT INTO messages(id, n) VALUES($1, $2)' USING '%s', 40;
	  RAISE EXCEPTION 'rollback do';
	END; $$;`, h.leftKey2, h.rightKey2))
	if state := wireErrorSQLState(t, failed); state != "P0001" {
		t.Fatalf("DO exception SQLSTATE = %s, want P0001", state)
	}
	if rows := wireRows(t, reader.query(t, "SELECT id, n FROM messages ORDER BY id")); len(rows) != 2 || h.coord.ActiveTxnCount() != 0 {
		t.Fatalf("DO rollback leaked rows or txn: %v active=%d", rows, h.coord.ActiveTxnCount())
	}

	// DO inside explicit BEGIN ... ROLLBACK.
	wireRequireOK(t, client.query(t, "BEGIN"), 'T')
	procedureTestExec(t, client, fmt.Sprintf(`DO $$ BEGIN INSERT INTO messages(id, n) VALUES ('%s', 50); END; $$;`, h.leftKey2), "DO", 'T')
	wireRequireOK(t, client.query(t, "ROLLBACK"), 'I')
	if rows := wireRows(t, reader.query(t, "SELECT id, n FROM messages ORDER BY id")); len(rows) != 2 {
		t.Fatalf("DO inside rolled-back tx leaked rows: %v", rows)
	}

	// Read-only transaction refuses write-capable DO.
	wireRequireOK(t, client.query(t, "BEGIN READ ONLY"), 'T')
	ro := client.query(t, fmt.Sprintf(`DO $$ BEGIN INSERT INTO messages(id, n) VALUES ('%s', 60); END; $$;`, h.leftKey2))
	if state := wireErrorSQLState(t, ro); state != "25006" {
		t.Fatalf("read-only DO SQLSTATE = %s, want 25006", state)
	}
	wireRequireOK(t, client.query(t, "ROLLBACK"), 'I')
}

func TestLiveRF3DoDynamicDDL(t *testing.T) {
	c := newLiveRF3AlterCluster(t, "CREATE TABLE items(id TEXT PRIMARY KEY, qty INTEGER)", "CREATE TABLE orders(id TEXT PRIMARY KEY, qty INTEGER)")
	sess := openSQLDiagnosticWireSession(t, c.server)
	q := func(text string) map[byte][][]byte {
		t.Helper()
		return wireQueryWithTimeout(t, sess, text, 30*time.Second)
	}
	wireRequireOK(t, q(`DO $$ BEGIN EXECUTE 'ALTER TABLE items ADD COLUMN note TEXT'; END; $$;`), 'I')
	wireRequireOK(t, q(`INSERT INTO items(id, qty, note) VALUES ('k', 9, 'from_do')`), 'I')
	if rows := wireRows(t, q(`SELECT note FROM items WHERE id = 'k'`)); len(rows) != 1 || rows[0][0] != `"from_do"` {
		t.Fatalf("items.note rows = %v", rows)
	}
}
