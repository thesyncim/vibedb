package pgwire

import (
	"slices"
	"testing"
)

// TestAutocommitRowLocksReleaseAtStatementEnd pins that a locking SELECT
// outside an explicit transaction holds its row locks only for its own
// implicit transaction, as in PostgreSQL: a later SKIP LOCKED on the same
// session or on another session sees every row, and NOWAIT succeeds.
func TestAutocommitRowLocksReleaseAtStatementEnd(t *testing.T) {
	c, server := connectSQLCatalogWithServer(t)
	requireWireOK(t, c.query(`CREATE TABLE accounts (id STRING PRIMARY KEY)`))
	requireWireOK(t, c.query(`INSERT INTO accounts (id) VALUES ('a1'), ('n1')`))

	for _, q := range []string{
		`SELECT id FROM accounts WHERE id = 'a1' FOR UPDATE`,
		`SELECT id FROM accounts WHERE id = 'a1' FOR SHARE NOWAIT`,
		`SELECT id FROM accounts WHERE id = 'a1' FOR NO KEY UPDATE`,
		`SELECT id FROM accounts WHERE id = 'a1' FOR KEY SHARE`,
	} {
		if got := jsonStringColumn(t, requireSelect(t, c, q)); !slices.Equal(got, []string{"a1"}) {
			t.Fatalf("%s = %v, want [a1]", q, got)
		}
		assertReadyStatus(t, requireQueryReady(t, c, `SELECT 1`), statusIdle)
	}

	other := dial(t, server)
	other.startup(map[string]string{"user": "tester", "database": "app"})
	for _, client := range []*testClient{c, other} {
		for _, q := range []string{
			`SELECT id FROM accounts ORDER BY id FOR NO KEY UPDATE SKIP LOCKED`,
			`SELECT id FROM accounts ORDER BY id FOR UPDATE SKIP LOCKED`,
			`SELECT id FROM accounts ORDER BY id FOR UPDATE NOWAIT`,
		} {
			if got := jsonStringColumn(t, requireSelect(t, client, q)); !slices.Equal(got, []string{"a1", "n1"}) {
				t.Fatalf("%s = %v, want [a1 n1]", q, got)
			}
		}
	}
}
