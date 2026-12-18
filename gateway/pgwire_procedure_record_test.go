package gateway

import (
	"fmt"
	"testing"
)

func TestDistributedProcedureRecord(t *testing.T) {
	h := newDistributedPGWireTestHarness(t)
	var store procedureTestStore
	owner := procedureTestClient(t, h, &store)
	caller := procedureTestClient(t, h, &store)
	procedureTestExec(t, owner, `CREATE PROCEDURE copy_record(a TEXT,b TEXT) LANGUAGE plpgsql AS $$
 DECLARE r RECORD;
 BEGIN
 INSERT INTO messages(id,n) VALUES(a,22) RETURNING n INTO STRICT r;
 ASSERT r.n = 22;
 SELECT n,id INTO STRICT r FROM messages WHERE id=$1;
 ASSERT r.id=a;
 INSERT INTO messages(id,n) VALUES(b,r.n);
 END; $$`, "CREATE PROCEDURE", 'I')
	procedureTestExec(t, caller, fmt.Sprintf("CALL copy_record('%s','%s')", h.leftKey, h.rightKey), "CALL", 'I')
	if got := wireRows(t, owner.query(t, "SELECT n FROM messages ORDER BY id")); len(got) != 2 || got[0][0] != "22" || got[1][0] != "22" {
		t.Fatalf("commit: %v", got)
	}
}
