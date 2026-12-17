package gateway

import (
	"fmt"
	"testing"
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
