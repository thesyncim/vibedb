package gateway

import (
	"fmt"
	"testing"
)

func TestDistributedProcedureCursor(t *testing.T) {
	h := newDistributedPGWireTestHarness(t)
	var store procedureTestStore
	owner := procedureTestClient(t, h, &store)
	caller := procedureTestClient(t, h, &store)
	procedureTestExec(t, owner, `CREATE PROCEDURE cursor_copy(a TEXT,b TEXT) LANGUAGE plpgsql AS $$
 DECLARE c REFCURSOR; v INTEGER;
 BEGIN
 INSERT INTO messages(id,n) VALUES(a,22);
 OPEN c FOR SELECT n FROM messages;
 FETCH c INTO v;
 ASSERT FOUND AND v=22;
 INSERT INTO messages(id,n) VALUES(b,v);
 FETCH c INTO v;
 ASSERT NOT FOUND;
 CLOSE c;
 END; $$`, "CREATE PROCEDURE", 'I')
	procedureTestExec(t, caller, fmt.Sprintf("CALL cursor_copy('%s','%s')", h.leftKey, h.rightKey), "CALL", 'I')
	if got := wireRows(t, owner.query(t, "SELECT n FROM messages ORDER BY id")); len(got) != 2 || got[0][0] != "22" || got[1][0] != "22" {
		t.Fatalf("rows: %v", got)
	}
}
