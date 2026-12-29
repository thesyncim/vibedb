package gateway

import (
	"fmt"
	"testing"
	"time"
)

func TestDistributedProcedureExecute(t *testing.T) {
	h := newDistributedPGWireTestHarness(t)
	var store procedureTestStore
	owner := procedureTestClient(t, h, &store)
	caller := procedureTestClient(t, h, &store)
	procedureTestExec(t, owner, `CREATE PROCEDURE post_using(a TEXT,b TEXT) LANGUAGE plpgsql AS $$
 BEGIN
 EXECUTE 'INSERT INTO messages(id,n) VALUES($1,$2)' USING a,1;
 EXECUTE 'INSERT INTO messages(id,n) VALUES($2,$1)' USING 2,b;
 END; $$`, "CREATE PROCEDURE", 'I')
	failed := caller.query(t, fmt.Sprintf("CALL post_using('%s','%s')", h.leftKey, h.leftKey))
	if state := wireErrorSQLState(t, failed); state != "23505" {
		t.Fatalf("expected duplicate key, got %s %q", state, failed['E'])
	}
	query := "SELECT id,n FROM messages ORDER BY id"
	if got := wireRows(t, owner.query(t, query)); len(got) != 0 || h.coord.ActiveTxnCount() != 0 {
		t.Fatalf("rollback: %v", got)
	}
	procedureTestExec(t, caller, fmt.Sprintf("CALL post_using('%s','%s')", h.leftKey, h.rightKey), "CALL", 'I')
	if got := wireRows(t, owner.query(t, query)); len(got) != 2 {
		t.Fatalf("commit: %v", got)
	}
}

func TestDistributedProcedureDynamic(t *testing.T) {
	h := newDistributedPGWireTestHarness(t)
	var store procedureTestStore
	owner := procedureTestClient(t, h, &store)
	caller := procedureTestClient(t, h, &store)
	procedureTestExec(t, owner, `CREATE PROCEDURE execute_using(a TEXT,b TEXT,cmd TEXT) LANGUAGE plpgsql AS $$
 BEGIN
 EXECUTE cmd USING a,1;
 EXECUTE cmd || ';' USING b,2;
 END; $$`, "CREATE PROCEDURE", 'I')
	const command = "INSERT INTO messages(id,n) VALUES($1,$2)"
	failed := caller.query(t, fmt.Sprintf("CALL execute_using('%s','%s','%s')", h.leftKey, h.leftKey, command))
	if state := wireErrorSQLState(t, failed); state != "23505" {
		t.Fatalf("expected duplicate key, got %s %q", state, failed['E'])
	}
	query := "SELECT id,n FROM messages ORDER BY id"
	if got := wireRows(t, owner.query(t, query)); len(got) != 0 || h.coord.ActiveTxnCount() != 0 {
		t.Fatalf("rollback: %v", got)
	}
	procedureTestExec(t, caller, fmt.Sprintf("CALL execute_using('%s','%s','%s')", h.leftKey, h.rightKey, command), "CALL", 'I')
	if got := wireRows(t, owner.query(t, query)); len(got) != 2 {
		t.Fatalf("commit: %v", got)
	}
}

func TestLiveRF3ProcedureDynamic(t *testing.T) {
	c := newLiveRF3AlterCluster(t, "CREATE TABLE items(id TEXT PRIMARY KEY,qty INTEGER)", "CREATE TABLE orders(id TEXT PRIMARY KEY,qty INTEGER)")
	sess := openSQLDiagnosticWireSession(t, c.server)
	q := func(text string) map[byte][][]byte {
		t.Helper()
		return wireQueryWithTimeout(t, sess, text, 30*time.Second)
	}
	ok := func(text string) { t.Helper(); wireRequireOK(t, q(text), 'I') }
	ok(`CREATE PROCEDURE post_item(cmd TEXT) LANGUAGE plpgsql AS $$
 BEGIN
 EXECUTE cmd USING 'a', 1;
 END; $$`)
	ok("CREATE ROLE item_writer")
	ok("GRANT INSERT ON items TO item_writer")
	ok("SET ROLE item_writer")
	ok("CALL post_item('INSERT INTO items(id,qty) VALUES($1,$2)')")
	if fields := sqlDiagnosticErrorFields(t, q("CALL post_item('INSERT INTO orders(id,qty) VALUES($1,$2)')")); fields['C'] != "42501" {
		t.Fatalf("expected permission denied, got %v", fields)
	}
	ok("RESET ROLE")
	if rows := wireRows(t, q("SELECT id FROM orders")); len(rows) != 0 {
		t.Fatalf("unprivileged write committed: %v", rows)
	}
}

func TestLiveRF3ProcedureDynamicDDL(t *testing.T) {
	c := newLiveRF3AlterCluster(t, "CREATE TABLE items(id TEXT PRIMARY KEY,qty INTEGER)", "CREATE TABLE orders(id TEXT PRIMARY KEY,qty INTEGER)")
	sess := openSQLDiagnosticWireSession(t, c.server)
	peer := openSQLDiagnosticWireSession(t, c.server)
	q := func(s sqlDiagnosticWireSession, text string) map[byte][][]byte {
		t.Helper()
		return wireQueryWithTimeout(t, s, text, 30*time.Second)
	}
	ok := func(s sqlDiagnosticWireSession, text string) { t.Helper(); wireRequireOK(t, q(s, text), 'I') }

	ok(sess, `CREATE PROCEDURE run_dyn_ddl(ddl TEXT, fail BOOLEAN) LANGUAGE plpgsql AS $$
	BEGIN
	  EXECUTE ddl;
	  IF fail THEN RAISE EXCEPTION 'undo ddl'; END IF;
	END; $$`)

	// Rollback on exception leaves no new column.
	if fields := sqlDiagnosticErrorFields(t, q(sess, "CALL run_dyn_ddl('ALTER TABLE items ADD COLUMN note TEXT', true)")); fields['C'] != "P0001" {
		t.Fatalf("expected P0001, got %v", fields)
	}
	if fields := sqlDiagnosticErrorFields(t, q(peer, "SELECT note FROM items")); fields['C'] != "42703" {
		t.Fatalf("rolled-back dynamic DDL leaked column: %v", fields)
	}

	// Autocommit CALL executes coordinated ALTER TABLE ADD COLUMN visible to peer.
	ok(sess, "CALL run_dyn_ddl('ALTER TABLE items ADD COLUMN note TEXT', false)")
	ok(peer, "INSERT INTO items(id, qty, note) VALUES ('a', 7, 'ok')")
	if rows := wireRows(t, q(peer, "SELECT note FROM items WHERE id = 'a'")); len(rows) != 1 || rows[0][0] != `"ok"` {
		t.Fatalf("items.note rows = %v", rows)
	}

	// CREATE INDEX and DROP INDEX via dynamic DDL.
	ok(sess, "CALL run_dyn_ddl('CREATE INDEX idx_items_note ON items (note)', false)")
	ok(sess, "CALL run_dyn_ddl('DROP INDEX idx_items_note ON items', false)")
}
