package gateway

import (
	"fmt"
	"testing"
)

func TestDistributedProcedureException(t *testing.T) {
	h := newDistributedPGWireTestHarness(t)
	var store procedureTestStore
	owner := procedureTestClient(t, h, &store)
	caller := procedureTestClient(t, h, &store)
	procedureTestExec(t, owner, `CREATE PROCEDURE guarded_post(a TEXT,b TEXT) LANGUAGE plpgsql AS $$
 BEGIN
 INSERT INTO messages(id,n) VALUES (a,1);
 BEGIN
 INSERT INTO messages(id,n) VALUES (b,2);
 INSERT INTO messages(id,n) VALUES (a,3);
 EXCEPTION WHEN unique_violation THEN
 INSERT INTO messages(id,n) VALUES (b,4);
 END;
 END; $$`, "CREATE PROCEDURE", 'I')
	procedureTestExec(t, caller, fmt.Sprintf("CALL guarded_post('%s','%s')", h.leftKey, h.rightKey), "CALL", 'I')
	if got := wireRows(t, owner.query(t, "SELECT id,n FROM messages ORDER BY id")); len(got) != 2 || h.coord.ActiveTxnCount() != 0 {
		t.Fatalf("rows %v", got)
	}
}
