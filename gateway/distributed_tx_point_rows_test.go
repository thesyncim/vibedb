package gateway

import (
	"fmt"
	"testing"
)

func TestDistributedPointRows(t *testing.T) {
	h := newDistributedPGWireTestHarness(t)
	c := procedureTestClient(t, h, &procedureTestStore{})
	procedureTestExec(t, c, "BEGIN", "BEGIN", 'T')
	procedureTestExec(t, c, fmt.Sprintf("INSERT INTO messages(id,n) VALUES('%s',42)", h.leftKey), "INSERT 0 1", 'T')
	for _, tc := range []struct{ q, want string }{
		{fmt.Sprintf("SELECT n FROM messages WHERE id='%s'", h.leftKey), "42"},
		{fmt.Sprintf("SELECT count(*) FROM messages WHERE id='%s' AND n=43", h.leftKey), "0"},
		{fmt.Sprintf("SELECT count(*) FROM messages WHERE id='%s'", h.rightKey), "0"},
		{fmt.Sprintf("SELECT count(*) FROM messages WHERE id='%s'", h.leftKey), "1"},
	} {
		msg := c.query(t, tc.q)
		wireRequireOK(t, msg, 'T')
		if got := wireRows(t, msg); len(got) != 1 || got[0][0] != tc.want {
			t.Fatalf("%s = %v want %s", tc.q, got, tc.want)
		}
	}
	procedureTestExec(t, c, "ROLLBACK", "ROLLBACK", 'I')
}
