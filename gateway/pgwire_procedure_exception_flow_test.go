package gateway

import (
	"fmt"
	"testing"
)

func TestDistributedProcedureExceptionFlow(t *testing.T) {
	h := newDistributedPGWireTestHarness(t)
	var store procedureTestStore
	owner := procedureTestClient(t, h, &store)
	caller := procedureTestClient(t, h, &store)
	procedureTestExec(t, owner, `CREATE PROCEDURE flow_post(a TEXT,b TEXT) LANGUAGE plpgsql AS $$
 BEGIN
  FOR i IN 1..4 LOOP
   BEGIN
    CONTINUE WHEN i=1;
    INSERT INTO messages(id,n) VALUES(a,1);
    EXIT;
   EXCEPTION WHEN OTHERS THEN RAISE; END;
  END LOOP;
  BEGIN
   INSERT INTO messages(id,n) VALUES(b,2);
   BEGIN INSERT INTO messages(id,n) VALUES(a,3);
   EXCEPTION WHEN unique_violation THEN RAISE; END;
  EXCEPTION WHEN unique_violation THEN
   INSERT INTO messages(id,n) VALUES(b,4);
  END;
 END; $$`, "CREATE PROCEDURE", 'I')
	procedureTestExec(t, caller, fmt.Sprintf("CALL flow_post('%s','%s')", h.leftKey, h.rightKey), "CALL", 'I')
	if got := wireRows(t, owner.query(t, "SELECT n FROM messages ORDER BY n")); len(got) != 2 || got[0][0] != "1" || got[1][0] != "4" || h.coord.ActiveTxnCount() != 0 {
		t.Fatalf("rows %v", got)
	}
}
