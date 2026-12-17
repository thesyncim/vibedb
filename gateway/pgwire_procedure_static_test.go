package gateway

import (
	"fmt"
	"testing"
)

func TestDistributedProcedureStaticInto(t *testing.T) {
	h := newDistributedPGWireTestHarness(t)
	var store procedureTestStore
	owner := procedureTestClient(t, h, &store)
	caller := procedureTestClient(t, h, &store)
	procedureTestExec(t, owner, `CREATE PROCEDURE copy_note(a TEXT,b TEXT,fail BOOLEAN) LANGUAGE plpgsql AS $$
 DECLARE v INTEGER;
 BEGIN
 INSERT INTO messages(id,n) VALUES(a,22) RETURNING n INTO STRICT v;
 SELECT n INTO STRICT v FROM messages WHERE id=$1;
 INSERT INTO messages(id,n) VALUES(b,v);
 IF fail THEN DELETE FROM messages WHERE n=22 RETURNING n INTO v; END IF;
 END; $$`, "CREATE PROCEDURE", 'I')
	prefix := fmt.Sprintf("CALL copy_note('%s','%s',", h.leftKey, h.rightKey)
	failed := caller.query(t, prefix+"true)")
	if state := wireErrorSQLState(t, failed); state != "P0003" {
		t.Fatalf("expected P0003, got %s %q", state, failed['E'])
	}
	query := "SELECT n FROM messages ORDER BY id"
	if got := wireRows(t, owner.query(t, query)); len(got) != 0 || h.coord.ActiveTxnCount() != 0 {
		t.Fatalf("rollback: %v", got)
	}
	procedureTestExec(t, caller, prefix+"false)", "CALL", 'I')
	if got := wireRows(t, owner.query(t, query)); len(got) != 2 || got[0][0] != "22" || got[1][0] != "22" {
		t.Fatalf("commit: %v", got)
	}
}
