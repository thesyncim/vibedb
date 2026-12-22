package gateway

import (
	"context"
	"testing"

	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/pgwire"
	"github.com/thesyncim/vibedb/shardservice"
	driver "github.com/thesyncim/vibedb/sql/driver"
)

// A role without SELECT on messages must not read it from any clause, nor
// through COPY, a prepared statement, a view or a temporary table.
func TestPGWireRBACSubqueriesInEveryClause(t *testing.T) {
	executor, _ := newSQLRF3TestExecutor(t)
	authority := serviceauthz.Authority{Generation: 1}
	authority.Node[0] = 1
	backend := &PostgreSQLBackend{
		Executor: executor,
		Authorize: func(pgwire.SessionIdentity) (serviceauthz.Authority, error) {
			return authority, nil
		},
		Write: func(context.Context, serviceauthz.Authority, Query) (*Result, error) {
			return &Result{Kind: shardservice.ResponseCompletion, RowsAffected: 1}, nil
		},
		DDL:       func(context.Context, serviceauthz.Authority, string) error { return nil },
		RBACStore: driver.NewMemoryRBACStore(),
	}
	srv, err := pgwire.NewServerWithBackend(backend, pgwire.Options{Auth: pgwire.Trust(), Database: "app"})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = srv.Close() })
	sess := openSQLDiagnosticWireSession(t, srv)
	for _, q := range []string{
		`CREATE ROLE writer`,
		`GRANT INSERT, UPDATE, DELETE ON messages TO writer`,
		`GRANT CREATE ON SCHEMA public TO writer`,
		`CREATE TEMP TABLE tmp (a INT)`,
		`INSERT INTO tmp (a) VALUES (1), (2)`,
	} {
		wireRequireOK(t, sess.query(t, q), 'I')
	}
	const windowed = `SELECT sum(g + (SELECT MAX(n) FROM messages)) OVER () FROM generate_series(1, 2) g`
	queries := []string{
		windowed,
		`SELECT row_number() OVER (ORDER BY (SELECT MAX(n) FROM messages)) FROM generate_series(1, 2) g`,
		`SELECT sum(g) OVER w FROM generate_series(1, 2) g WINDOW w AS (PARTITION BY g + (SELECT MAX(n) FROM messages))`,
		`SELECT DISTINCT ON (g + (SELECT MAX(n) FROM messages)) g FROM generate_series(1, 2) g`,
		`SELECT count(*) FROM generate_series(1, 2) g GROUP BY g + (SELECT MAX(n) FROM messages)`,
		`SELECT string_agg('x', ',' ORDER BY g + (SELECT MAX(n) FROM messages)) FROM generate_series(1, 2) g`,
		`WITH c AS (` + windowed + `) SELECT * FROM c`,
		`SELECT * FROM (` + windowed + `) d`,
		`SELECT 1 WHERE EXISTS (` + windowed + `)`,
		`SELECT 1 UNION ALL ` + windowed,
		`EXPLAIN ` + windowed,
		`COPY (` + windowed + `) TO STDOUT`,
		`SELECT sum(a + (SELECT MAX(n) FROM messages)) OVER () FROM tmp`,
		`CREATE TEMP TABLE tmp2 AS SELECT * FROM messages`,
		`CREATE TEMP TABLE tmp3 AS ` + windowed,
		`INSERT INTO tmp (a) ` + windowed,
		`CREATE VIEW leak AS SELECT * FROM messages`,
		`CREATE TABLE leaked AS SELECT * FROM messages`,
		`INSERT INTO messages (id, n) VALUES ('k', 1) RETURNING (SELECT MAX(n) FROM messages)`,
		`INSERT INTO messages (id, n) SELECT 'k', ` + windowed[len(`SELECT `):],
		`UPDATE messages SET n = 1 WHERE n = (SELECT MAX(n) FROM messages)`,
		`UPDATE messages SET n = 1 WHERE id = 'a' RETURNING (SELECT MAX(n) FROM messages)`,
		`DELETE FROM messages WHERE id = 'a' RETURNING (SELECT MAX(n) FROM messages)`,
		`DELETE FROM messages WHERE n = (` + windowed + ` LIMIT 1)`,
		`MERGE INTO messages m USING (SELECT 'a' AS id) s ON m.id = s.id WHEN MATCHED THEN UPDATE SET n = (SELECT MAX(n) FROM messages)`,
		`WITH m AS (DELETE FROM messages WHERE id = 'a' RETURNING (SELECT MAX(n) FROM messages) AS n) SELECT n FROM m`,
	}
	wireRequireOK(t, sess.query(t, `SET ROLE writer`), 'I')
	for _, q := range queries {
		t.Run("", func(t *testing.T) {
			assertWireSQLState(t, q, sess.query(t, q), "42501")
		})
	}
	// The statement's own columns need SELECT too, as in PostgreSQL.
	for _, q := range []string{
		`UPDATE messages SET n = 1 WHERE id = 'a'`,
		`UPDATE messages SET n = n + 1 WHERE id = 'a'`,
		`DELETE FROM messages WHERE id = 'a'`,
		`INSERT INTO messages (id, n) VALUES ('k', 1) RETURNING n`,
		`INSERT INTO messages (id, n) VALUES ('k', 1) ON CONFLICT (id) DO NOTHING`,
	} {
		t.Run("", func(t *testing.T) {
			assertWireSQLState(t, q, sess.query(t, q), "42501")
		})
	}
	wireRequireOK(t, sess.query(t, `INSERT INTO messages (id, n) VALUES ('k', 1)`), 'I')
	t.Run("prepared", func(t *testing.T) {
		if got := sess.query(t, `PREPARE p AS `+windowed); len(got['E']) == 0 {
			assertWireSQLState(t, "EXECUTE", sess.query(t, `EXECUTE p`), "42501")
		}
	})

	// The same statements work for the owner where the cluster supports them.
	wireRequireOK(t, sess.query(t, `RESET ROLE`), 'I')
	for _, q := range append(queries[:8:8], `CREATE TEMP TABLE tmp4 AS SELECT id FROM messages`) {
		got := sess.query(t, q)
		if len(got['E']) != 0 {
			t.Errorf("owner: %s: %q", q, got['E'])
		}
	}
}
