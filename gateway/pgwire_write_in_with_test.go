package gateway

import (
	"fmt"
	"testing"
)

// A cluster doesn't run a write inside WITH, nor return a FROM table's column
// from UPDATE. Both are refused before anything is written.
func TestPGWireRefusesWritesItWouldLose(t *testing.T) {
	h := newDistributedPGWireTestHarness(t)
	sess := openSQLDiagnosticWireSession(t, h.server)
	wireRequireOK(t, sess.query(t, fmt.Sprintf(`INSERT INTO messages (id, n) VALUES ('%s', 1), ('%s', 2)`, h.leftKey, h.rightKey)), 'I')
	h.resetCounters()

	const gone = `WITH d AS (DELETE FROM messages RETURNING id) SELECT id FROM d`
	for _, q := range []string{
		gone,
		`WITH n AS (INSERT INTO messages (id, n) VALUES ('new', 1) RETURNING id) SELECT id FROM n`,
		`WITH u AS (UPDATE messages SET n = 9 RETURNING id, n) SELECT id, n FROM u`,
		`WITH d AS (DELETE FROM messages) SELECT 1`,
		`EXPLAIN ` + gone,
		`EXPLAIN ANALYZE ` + gone,
		`SELECT * FROM (` + gone + `) q`,
		`SELECT 1 WHERE EXISTS (` + gone + `)`,
		`SELECT id FROM messages WHERE id IN (` + gone + `)`,
		`INSERT INTO messages (id, n) SELECT id, 1 FROM (` + gone + `) q`,
		`INSERT INTO messages (id, n) WITH d AS (DELETE FROM messages RETURNING id) SELECT id, 1 FROM d`,
		`UPDATE messages SET n = 0 WHERE id IN (` + gone + `)`,
		`DELETE FROM messages WHERE id IN (` + gone + `)`,
		`CREATE VIEW lost AS ` + gone,
		`CREATE TABLE lost AS ` + gone,
		`CREATE TEMP TABLE lost AS ` + gone,
		`COPY (` + gone + `) TO STDOUT`,
		`UPDATE messages AS m SET n = s.n FROM messages AS s WHERE s.id = m.id RETURNING m.id, s.n AS other`,
		`UPDATE messages AS m SET n = s.n FROM messages AS s WHERE s.id = m.id RETURNING s.id`,
	} {
		assertWireSQLState(t, q, sess.query(t, q), "0A000")
		assertWireSQLState(t, "extended "+q, sess.extendedQuery(t, q), "0A000")
		wireRequireOK(t, sess.query(t, `BEGIN`), 'T')
		assertWireSQLState(t, "transaction "+q, sess.query(t, q), "0A000")
		wireRequireOK(t, sess.query(t, `ROLLBACK`), 'I')
	}
	for _, q := range []string{
		`WITH d AS (DELETE FROM messages WHERE id = $1 RETURNING id) SELECT id FROM d`,
		`WITH d AS (DELETE FROM messages WHERE id = $1 RETURNING id) SELECT id FROM d WHERE id = $1`,
		`UPDATE messages AS m SET n = s.n FROM messages AS s WHERE s.id = m.id AND m.id = $1 RETURNING m.id, s.n AS other`,
	} {
		assertWireSQLState(t, q, sess.extendedQuery(t, q, h.leftKey), "0A000")
	}
	if n := h.stageCalls.Load() + h.singleHits.Load(); n != 0 {
		t.Fatalf("refused statements wrote %d times", n)
	}
	if rows := wireRows(t, sess.query(t, `SELECT n FROM messages ORDER BY n`)); len(rows) != 2 || rows[0][0] != "1" || rows[1][0] != "2" {
		t.Fatalf("rows afterwards = %v", rows)
	}

	// RETURNING the target's own columns still answers.
	got := wireRows(t, sess.query(t, `UPDATE messages AS m SET n = s.n + 1 FROM messages AS s WHERE s.id = m.id AND m.n = 1 RETURNING m.n`))
	if len(got) != 1 || got[0][0] != "2" {
		t.Fatalf("RETURNING the target's column = %v", got)
	}
}
