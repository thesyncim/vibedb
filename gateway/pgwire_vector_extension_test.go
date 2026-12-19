package gateway

import (
	"fmt"
	"testing"
)

// TestClusterVectorDistanceAfterCreateExtension evaluates the vector
// distance operators and functions over the cluster SQL endpoint once
// CREATE EXTENSION vector has run, as an embedded session does.
func TestClusterVectorDistanceAfterCreateExtension(t *testing.T) {
	server, _ := newClusterExtensionTestServer(t, nil, nil)
	c := openSQLDiagnosticWireSession(t, server)

	requireWireSQLState(t, "distance before CREATE EXTENSION",
		c.query(t, `SELECT '[3,4]'::vector <-> '[0,0]'::vector`), "42883")
	if tag := wireCommandTag(t, c.query(t, `CREATE EXTENSION vector`)); tag != "CREATE EXTENSION" {
		t.Fatalf("CREATE EXTENSION tag = %q", tag)
	}
	for _, tc := range []struct{ sql, want string }{
		{`SELECT '[3,4]'::vector <-> '[0,0]'::vector`, "5"},
		{`SELECT l2_distance('[3,4]'::vector, '[0,0]'::vector)`, "5"},
		{`SELECT '[1,0]'::vector <=> '[0,1]'::vector`, "1"},
		{`SELECT '[1,2]'::vector <#> '[3,4]'::vector`, "-11"},
	} {
		rows := wireRows(t, c.query(t, tc.sql))
		if len(rows) != 1 || len(rows[0]) != 1 || rows[0][0] != tc.want {
			t.Fatalf("%s = %v, want [[%s]]", tc.sql, rows, tc.want)
		}
	}
}

// TestClusterVectorDistanceOverTableRows evaluates a distance per row of a
// cluster table, through the distributed transaction read path.
func TestClusterVectorDistanceOverTableRows(t *testing.T) {
	h := newDistributedPGWireTestHarness(t)
	c := openSQLDiagnosticWireSession(t, h.server)
	if tag := wireCommandTag(t, c.query(t, `CREATE EXTENSION vector`)); tag != "CREATE EXTENSION" {
		t.Fatalf("CREATE EXTENSION tag = %q", tag)
	}
	wireRequireOK(t, c.query(t, `BEGIN`), 'T')
	wireRequireOK(t, c.query(t, fmt.Sprintf(`INSERT INTO messages (id, v) VALUES ('%s', '[3,4]')`, h.leftKey)), 'T')
	wireRequireOK(t, c.query(t, fmt.Sprintf(`INSERT INTO messages (id, v) VALUES ('%s', '[1,0]')`, h.rightKey)), 'T')
	rows := wireRows(t, c.query(t, `SELECT v::vector <-> '[0,0]'::vector AS d FROM messages ORDER BY d`))
	if len(rows) != 2 || rows[0][0] != "1" || rows[1][0] != "5" {
		t.Fatalf("distances over cluster rows = %v, want [[1] [5]]", rows)
	}
	wireRequireOK(t, c.query(t, `ROLLBACK`), 'I')
}
