package driver

import (
	"context"
	stdsql "database/sql"
	"errors"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"testing"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
)

func openRBACTestDB(t *testing.T) (*stdsql.DB, string) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "rbac.db")
	db, err := stdsql.Open("vibedb", path)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	db.SetMaxOpenConns(1)
	t.Cleanup(func() { _ = db.Close() })
	return db, path
}

func assertPermissionDenied(t *testing.T, op string, err error) {
	t.Helper()
	if err == nil {
		t.Fatalf("%s: expected ErrPermissionDenied, got nil", op)
	}
	if !errors.Is(err, ErrPermissionDenied) {
		t.Fatalf("%s: err = %v, want ErrPermissionDenied", op, err)
	}
	var pde *PermissionDeniedError
	if !errors.As(err, &pde) || pde.SQLState() != "42501" {
		t.Fatalf("%s: err = %T (%v), want *PermissionDeniedError with SQLSTATE 42501", op, err, err)
	}
}

func openPinnedConn(t *testing.T, db *stdsql.DB) *stdsql.Conn {
	t.Helper()
	cn, err := db.Conn(context.Background())
	if err != nil {
		t.Fatalf("db.Conn: %v", err)
	}
	t.Cleanup(func() { _ = cn.Close() })
	return cn
}

func TestRoleLifecycleAndHierarchy(t *testing.T) {
	pool, _ := openRBACTestDB(t)
	db := openPinnedConn(t, pool)
	ctx := context.Background()

	// CREATE ROLE + IF NOT EXISTS + duplicate rejection + CREATE USER
	if _, err := db.ExecContext(ctx, `CREATE ROLE base_reader`); err != nil {
		t.Fatalf("CREATE ROLE base_reader: %v", err)
	}
	if _, err := db.ExecContext(ctx, `CREATE ROLE base_reader`); !errors.Is(err, ErrRoleExists) {
		t.Fatalf("duplicate CREATE ROLE err = %v, want ErrRoleExists", err)
	}
	if _, err := db.ExecContext(ctx, `CREATE ROLE IF NOT EXISTS base_reader`); err != nil {
		t.Fatalf("CREATE ROLE IF NOT EXISTS: %v", err)
	}
	if _, err := db.ExecContext(ctx, `CREATE USER alice IN ROLE base_reader`); err != nil {
		t.Fatalf("CREATE USER alice: %v", err)
	}
	if _, err := db.ExecContext(ctx, `CREATE ROLE child IN ROLE alice`); err != nil {
		t.Fatalf("CREATE ROLE child: %v", err)
	}

	// ALTER ROLE
	if _, err := db.ExecContext(ctx, `ALTER ROLE alice WITH SUPERUSER CREATEDB`); err != nil {
		t.Fatalf("ALTER ROLE alice: %v", err)
	}
	if _, err := db.ExecContext(ctx, `ALTER ROLE alice NOSUPERUSER`); err != nil {
		t.Fatalf("ALTER ROLE alice NOSUPERUSER: %v", err)
	}
	if _, err := db.ExecContext(ctx, `ALTER ROLE ghost SUPERUSER`); !errors.Is(err, ErrRoleNotFound) {
		t.Fatalf("ALTER ROLE ghost err = %v, want ErrRoleNotFound", err)
	}

	// Cycle detection: self-grant, 2-cycle, 3-cycle
	if _, err := db.ExecContext(ctx, `GRANT base_reader TO base_reader`); !errors.Is(err, ErrRoleCycle) {
		t.Fatalf("self GRANT err = %v, want ErrRoleCycle", err)
	}
	if _, err := db.ExecContext(ctx, `GRANT alice TO base_reader`); !errors.Is(err, ErrRoleCycle) {
		t.Fatalf("2-cycle GRANT err = %v, want ErrRoleCycle", err)
	}
	if _, err := db.ExecContext(ctx, `GRANT child TO base_reader`); !errors.Is(err, ErrRoleCycle) {
		t.Fatalf("3-cycle GRANT err = %v, want ErrRoleCycle", err)
	}

	// Transitive inheritance: grant SELECT to base_reader, verify child inherits it.
	if _, err := db.ExecContext(ctx, `CREATE TABLE docs (id INT PRIMARY KEY, body TEXT)`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO docs (id, body) VALUES (1, 'hello')`); err != nil {
		t.Fatalf("INSERT: %v", err)
	}
	if _, err := db.ExecContext(ctx, `GRANT SELECT ON docs TO base_reader`); err != nil {
		t.Fatalf("GRANT SELECT: %v", err)
	}

	if _, err := db.ExecContext(ctx, `SET ROLE child`); err != nil {
		t.Fatalf("SET ROLE child: %v", err)
	}
	var body string
	if err := db.QueryRowContext(ctx, `SELECT body FROM docs WHERE id = 1`).Scan(&body); err != nil {
		t.Fatalf("inherited SELECT as child: %v", err)
	}
	if body != "hello" {
		t.Fatalf("body = %q, want hello", body)
	}

	// Non-superuser child can SET ROLE to ancestor base_reader, not to unrelated role.
	if _, err := db.ExecContext(ctx, `RESET ROLE`); err != nil {
		t.Fatalf("RESET ROLE: %v", err)
	}
	if _, err := db.ExecContext(ctx, `CREATE ROLE outsider`); err != nil {
		t.Fatalf("CREATE ROLE outsider: %v", err)
	}
	if _, err := db.ExecContext(ctx, `SET ROLE child`); err != nil {
		t.Fatalf("SET ROLE child: %v", err)
	}
	if _, err := db.ExecContext(ctx, `SET ROLE base_reader`); err != nil {
		t.Fatalf("SET ROLE ancestor base_reader: %v", err)
	}
	_, err := db.ExecContext(ctx, `SET ROLE outsider`)
	assertPermissionDenied(t, "SET ROLE outsider", err)
	if _, err := db.ExecContext(ctx, `SET ROLE NONE`); err != nil {
		t.Fatalf("SET ROLE NONE: %v", err)
	}

	// DROP ROLE with dependent grants refused with ErrDependentObjects.
	if _, err := db.ExecContext(ctx, `DROP ROLE base_reader`); !errors.Is(err, ErrDependentObjects) {
		t.Fatalf("DROP ROLE with grants err = %v, want ErrDependentObjects", err)
	}
	if _, err := db.ExecContext(ctx, `REVOKE SELECT ON docs FROM base_reader`); err != nil {
		t.Fatalf("REVOKE SELECT: %v", err)
	}
	if _, err := db.ExecContext(ctx, `DROP ROLE base_reader`); err != nil {
		t.Fatalf("DROP ROLE base_reader after revoke: %v", err)
	}
	if _, err := db.ExecContext(ctx, `DROP ROLE base_reader`); !errors.Is(err, ErrRoleNotFound) {
		t.Fatalf("DROP ROLE missing err = %v, want ErrRoleNotFound", err)
	}
	if _, err := db.ExecContext(ctx, `DROP ROLE IF EXISTS base_reader`); err != nil {
		t.Fatalf("DROP ROLE IF EXISTS: %v", err)
	}
	if _, err := db.ExecContext(ctx, `DROP USER alice`); err != nil {
		t.Fatalf("DROP USER alice: %v", err)
	}
}

func TestGrantRevokeAndEnforcement(t *testing.T) {
	pool, _ := openRBACTestDB(t)
	db := openPinnedConn(t, pool)
	ctx := context.Background()

	for _, ddl := range []string{
		`CREATE TABLE docs (id INT PRIMARY KEY, val TEXT)`,
		`CREATE TABLE src (id INT PRIMARY KEY, val TEXT)`,
		`INSERT INTO docs (id, val) VALUES (1, 'a'), (2, 'b')`,
		`INSERT INTO src (id, val) VALUES (1, 'updated'), (3, 'inserted')`,
		`CREATE VIEW docs_v AS SELECT id, val FROM docs`,
		`CREATE ROLE nopriv`,
		`CREATE ROLE r_sel`,
		`CREATE ROLE r_ins`,
		`CREATE ROLE r_upd`,
		`CREATE ROLE r_del`,
		`CREATE ROLE r_trunc`,
		`CREATE ROLE r_all`,
		`CREATE ROLE r_su SUPERUSER`,
		`GRANT SELECT ON docs TO r_sel`,
		`GRANT SELECT ON docs_v TO r_sel`,
		`GRANT INSERT ON docs TO r_ins`,
		`GRANT UPDATE ON docs TO r_upd`,
		`GRANT DELETE ON docs TO r_del`,
		`GRANT TRUNCATE ON docs TO r_trunc`,
		`GRANT ALL PRIVILEGES ON TABLE docs TO r_all`,
	} {
		if _, err := db.ExecContext(ctx, ddl); err != nil {
			t.Fatalf("setup %q: %v", ddl, err)
		}
	}

	// nopriv role is denied every DML & DDL operation.
	if _, err := db.ExecContext(ctx, `SET ROLE nopriv`); err != nil {
		t.Fatalf("SET ROLE nopriv: %v", err)
	}
	var dummy string
	assertPermissionDenied(t, "SELECT", db.QueryRowContext(ctx, `SELECT val FROM docs WHERE id = 1`).Scan(&dummy))
	_, err := db.ExecContext(ctx, `INSERT INTO docs (id, val) VALUES (99, 'x')`)
	assertPermissionDenied(t, "INSERT", err)
	_, err = db.ExecContext(ctx, `UPDATE docs SET val = 'z' WHERE id = 1`)
	assertPermissionDenied(t, "UPDATE", err)
	_, err = db.ExecContext(ctx, `DELETE FROM docs WHERE id = 1`)
	assertPermissionDenied(t, "DELETE", err)
	_, err = db.ExecContext(ctx, `TRUNCATE TABLE docs`)
	assertPermissionDenied(t, "TRUNCATE", err)
	_, err = db.ExecContext(ctx, `CREATE TABLE sneaky (id INT PRIMARY KEY)`)
	assertPermissionDenied(t, "CREATE TABLE", err)
	_, err = db.ExecContext(ctx, `DROP TABLE docs`)
	assertPermissionDenied(t, "DROP TABLE", err)
	_, err = db.ExecContext(ctx, `CREATE ROLE hacked`)
	assertPermissionDenied(t, "CREATE ROLE", err)
	_, err = db.ExecContext(ctx, `GRANT SELECT ON docs TO nopriv`)
	assertPermissionDenied(t, "GRANT", err)

	// r_sel: SELECT on docs and docs_v succeeds; mutations denied.
	if _, err := db.ExecContext(ctx, `RESET ROLE`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, `SET ROLE r_sel`); err != nil {
		t.Fatal(err)
	}
	if err := db.QueryRowContext(ctx, `SELECT val FROM docs WHERE id = 1`).Scan(&dummy); err != nil || dummy != "a" {
		t.Fatalf("r_sel SELECT docs = (%q, %v)", dummy, err)
	}
	if err := db.QueryRowContext(ctx, `SELECT val FROM docs_v WHERE id = 1`).Scan(&dummy); err != nil || dummy != "a" {
		t.Fatalf("r_sel SELECT docs_v = (%q, %v)", dummy, err)
	}
	_, err = db.ExecContext(ctx, `INSERT INTO docs (id, val) VALUES (10, 'x')`)
	assertPermissionDenied(t, "r_sel INSERT", err)

	// Prepared statement must enforce live REVOKE.
	prepSel, err := db.PrepareContext(ctx, `SELECT val FROM docs WHERE id = 1`)
	if err != nil {
		t.Fatalf("PrepareContext: %v", err)
	}
	defer prepSel.Close()
	if err := prepSel.QueryRowContext(ctx).Scan(&dummy); err != nil {
		t.Fatalf("prepared SELECT before REVOKE: %v", err)
	}
	if _, err := db.ExecContext(ctx, `RESET ROLE`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, `REVOKE SELECT ON docs FROM r_sel`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, `SET ROLE r_sel`); err != nil {
		t.Fatal(err)
	}
	assertPermissionDenied(t, "prepared SELECT after REVOKE", prepSel.QueryRowContext(ctx).Scan(&dummy))

	// r_ins: INSERT succeeds; SELECT/UPDATE/DELETE denied.
	if _, err := db.ExecContext(ctx, `RESET ROLE`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, `SET ROLE r_ins`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO docs (id, val) VALUES (10, 'ins')`); err != nil {
		t.Fatalf("r_ins INSERT: %v", err)
	}
	assertPermissionDenied(t, "r_ins SELECT", db.QueryRowContext(ctx, `SELECT val FROM docs WHERE id = 10`).Scan(&dummy))

	// r_upd: UPDATE succeeds, with SELECT once it reads a column; DELETE denied.
	if _, err := db.ExecContext(ctx, `RESET ROLE`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, `SET ROLE r_upd`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, `UPDATE docs SET val = 'upd'`); err != nil {
		t.Fatalf("r_upd UPDATE: %v", err)
	}
	_, err = db.ExecContext(ctx, `UPDATE docs SET val = 'upd' WHERE id = 10`)
	assertPermissionDenied(t, "r_upd UPDATE WHERE", err)
	_, err = db.ExecContext(ctx, `DELETE FROM docs WHERE id = 10`)
	assertPermissionDenied(t, "r_upd DELETE", err)

	// r_del: DELETE by a condition succeeds with SELECT; UPDATE denied.
	if _, err := db.ExecContext(ctx, `RESET ROLE`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, `SET ROLE r_del`); err != nil {
		t.Fatal(err)
	}
	_, err = db.ExecContext(ctx, `DELETE FROM docs WHERE id = 10`)
	assertPermissionDenied(t, "r_del DELETE WHERE", err)
	if _, err := db.ExecContext(ctx, `RESET ROLE`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, `GRANT SELECT ON docs TO r_del`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, `SET ROLE r_del`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, `DELETE FROM docs WHERE id = 10`); err != nil {
		t.Fatalf("r_del DELETE: %v", err)
	}
	_, err = db.ExecContext(ctx, `UPDATE docs SET val = 'no' WHERE id = 1`)
	assertPermissionDenied(t, "r_del UPDATE", err)

	// r_all: all DML + TRUNCATE succeed; DDL denied.
	if _, err := db.ExecContext(ctx, `RESET ROLE`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, `SET ROLE r_all`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO docs (id, val) VALUES (20, 'all')`); err != nil {
		t.Fatalf("r_all INSERT: %v", err)
	}
	_, err = db.ExecContext(ctx, `CREATE TABLE denied_tbl (id INT PRIMARY KEY)`)
	assertPermissionDenied(t, "r_all DDL", err)

	// r_su: SUPERUSER can run DDL & DML without explicit grants.
	if _, err := db.ExecContext(ctx, `RESET ROLE`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, `SET ROLE r_su`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, `CREATE TABLE su_tbl (id INT PRIMARY KEY)`); err != nil {
		t.Fatalf("r_su CREATE TABLE: %v", err)
	}
	if _, err := db.ExecContext(ctx, `DROP TABLE su_tbl`); err != nil {
		t.Fatalf("r_su DROP TABLE: %v", err)
	}

	// PUBLIC pseudo-role grants SELECT to everyone.
	if _, err := db.ExecContext(ctx, `RESET ROLE`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, `GRANT SELECT ON docs TO PUBLIC`); err != nil {
		t.Fatalf("GRANT TO PUBLIC: %v", err)
	}
	if _, err := db.ExecContext(ctx, `SET ROLE nopriv`); err != nil {
		t.Fatal(err)
	}
	if err := db.QueryRowContext(ctx, `SELECT val FROM docs WHERE id = 1`).Scan(&dummy); err != nil {
		t.Fatalf("nopriv SELECT via PUBLIC: %v", err)
	}
	if _, err := db.ExecContext(ctx, `RESET ROLE`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, `REVOKE SELECT ON docs FROM PUBLIC`); err != nil {
		t.Fatalf("REVOKE FROM PUBLIC: %v", err)
	}
	if _, err := db.ExecContext(ctx, `SET ROLE nopriv`); err != nil {
		t.Fatal(err)
	}
	assertPermissionDenied(t, "nopriv after REVOKE PUBLIC", db.QueryRowContext(ctx, `SELECT val FROM docs WHERE id = 1`).Scan(&dummy))

	// MERGE privilege enforcement: requires INSERT/UPDATE/DELETE per WHEN + SELECT on source.
	if _, err := db.ExecContext(ctx, `RESET ROLE`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, `CREATE ROLE merger`); err != nil {
		t.Fatal(err)
	}
	mergeSQL := `MERGE INTO docs USING src ON docs.id = src.id
		WHEN MATCHED THEN UPDATE SET val = src.val
		WHEN NOT MATCHED THEN INSERT (id, val) VALUES (src.id, src.val)`

	// Only INSERT+UPDATE on target (missing SELECT on src) -> denied.
	if _, err := db.ExecContext(ctx, `GRANT INSERT, UPDATE ON docs TO merger`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, `SET ROLE merger`); err != nil {
		t.Fatal(err)
	}
	_, err = db.ExecContext(ctx, mergeSQL)
	assertPermissionDenied(t, "MERGE missing SELECT on source", err)

	// SELECT on src is not enough: ON reads the target.
	for _, q := range []string{`RESET ROLE`, `GRANT SELECT ON src TO merger`, `SET ROLE merger`} {
		if _, err := db.ExecContext(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	_, err = db.ExecContext(ctx, mergeSQL)
	assertPermissionDenied(t, "MERGE missing SELECT on target", err)

	// Add SELECT on docs -> succeeds!
	if _, err := db.ExecContext(ctx, `RESET ROLE`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, `GRANT SELECT ON docs TO merger`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, `SET ROLE merger`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, mergeSQL); err != nil {
		t.Fatalf("MERGE with INSERT, UPDATE and SELECT on target and SELECT on source: %v", err)
	}

	// MERGE with DELETE clause still denied (merger lacks DELETE).
	mergeDelSQL := `MERGE INTO docs USING src ON docs.id = src.id WHEN MATCHED THEN DELETE`
	_, err = db.ExecContext(ctx, mergeDelSQL)
	assertPermissionDenied(t, "MERGE missing DELETE on target", err)

	// TRUNCATE privilege enforcement.
	if _, err := db.ExecContext(ctx, `RESET ROLE`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, `SET ROLE r_trunc`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, `TRUNCATE TABLE docs`); err != nil {
		t.Fatalf("r_trunc TRUNCATE: %v", err)
	}
}

func TestRBACDurabilityAndDropTableCleanup(t *testing.T) {
	path := filepath.Join(t.TempDir(), "rbac_durable.db")
	ctx := context.Background()

	// Session 1: create tables, views, matviews, roles, hierarchy, and grants.
	db1, err := stdsql.Open("vibedb", path)
	if err != nil {
		t.Fatalf("open1: %v", err)
	}
	db1.SetMaxOpenConns(1)
	for _, stmt := range []string{
		`CREATE TABLE items (id INT PRIMARY KEY, name TEXT)`,
		`INSERT INTO items (id, name) VALUES (1, 'widget')`,
		`CREATE VIEW items_v AS SELECT id, name FROM items`,
		`CREATE MATERIALIZED VIEW items_mv AS SELECT id, name FROM items`,
		`CREATE ROLE team`,
		`CREATE ROLE alice IN ROLE team`,
		`GRANT SELECT, INSERT ON items TO team`,
		`GRANT SELECT ON items_v TO alice`,
		`GRANT SELECT ON items_mv TO alice`,
	} {
		if _, err := db1.ExecContext(ctx, stmt); err != nil {
			t.Fatalf("session1 %q: %v", stmt, err)
		}
	}
	if err := db1.Close(); err != nil {
		t.Fatalf("close1: %v", err)
	}

	// Session 2: reopen and verify durability of roles, inheritance, and grants.
	db2Pool, err := stdsql.Open("vibedb", path)
	if err != nil {
		t.Fatalf("open2: %v", err)
	}
	defer db2Pool.Close()
	db2Pool.SetMaxOpenConns(1)
	db2 := openPinnedConn(t, db2Pool)

	if _, err := db2.ExecContext(ctx, `SET ROLE alice`); err != nil {
		t.Fatalf("SET ROLE alice after reopen: %v", err)
	}
	var name string
	if err := db2.QueryRowContext(ctx, `SELECT name FROM items WHERE id = 1`).Scan(&name); err != nil || name != "widget" {
		t.Fatalf("SELECT items after reopen = (%q, %v)", name, err)
	}
	if err := db2.QueryRowContext(ctx, `SELECT name FROM items_v WHERE id = 1`).Scan(&name); err != nil || name != "widget" {
		t.Fatalf("SELECT items_v after reopen = (%q, %v)", name, err)
	}
	if err := db2.QueryRowContext(ctx, `SELECT name FROM items_mv WHERE id = 1`).Scan(&name); err != nil || name != "widget" {
		t.Fatalf("SELECT items_mv after reopen = (%q, %v)", name, err)
	}
	_, err = db2.ExecContext(ctx, `DELETE FROM items WHERE id = 1`)
	assertPermissionDenied(t, "DELETE after reopen", err)

	// DROP MATERIALIZED VIEW, DROP VIEW, DROP TABLE clean up grants automatically.
	if _, err := db2.ExecContext(ctx, `RESET ROLE`); err != nil {
		t.Fatal(err)
	}
	if _, err := db2.ExecContext(ctx, `DROP MATERIALIZED VIEW items_mv`); err != nil {
		t.Fatalf("DROP MATERIALIZED VIEW: %v", err)
	}
	if _, err := db2.ExecContext(ctx, `DROP VIEW items_v`); err != nil {
		t.Fatalf("DROP VIEW: %v", err)
	}
	if _, err := db2.ExecContext(ctx, `DROP TABLE items`); err != nil {
		t.Fatalf("DROP TABLE: %v", err)
	}

	// Recreate items: stale privileges MUST NOT leak onto the new table.
	if _, err := db2.ExecContext(ctx, `CREATE TABLE items (id INT PRIMARY KEY, name TEXT)`); err != nil {
		t.Fatalf("recreate items: %v", err)
	}
	if _, err := db2.ExecContext(ctx, `SET ROLE alice`); err != nil {
		t.Fatal(err)
	}
	assertPermissionDenied(t, "SELECT recreated items", db2.QueryRowContext(ctx, `SELECT name FROM items WHERE id = 1`).Scan(&name))

	// Both team and alice now have zero remaining grants, so DROP ROLE succeeds.
	if _, err := db2.ExecContext(ctx, `RESET ROLE`); err != nil {
		t.Fatal(err)
	}
	if _, err := db2.ExecContext(ctx, `DROP ROLE team`); err != nil {
		t.Fatalf("DROP ROLE team after table drop: %v", err)
	}
	if _, err := db2.ExecContext(ctx, `DROP ROLE alice`); err != nil {
		t.Fatalf("DROP ROLE alice after table drop: %v", err)
	}
}

func TestRBACSecurityEdgeCases(t *testing.T) {
	path := filepath.Join(t.TempDir(), "rbac_edge.db")
	dbPool, err := stdsql.Open("vibedb", path)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	dbPool.SetMaxOpenConns(1)
	db := openPinnedConn(t, dbPool)
	ctx := context.Background()

	for _, ddl := range []string{
		`CREATE TABLE allowed (id INT PRIMARY KEY, val TEXT)`,
		`CREATE TABLE secrets (id INT PRIMARY KEY, secret TEXT)`,
		`CREATE TABLE src (id INT PRIMARY KEY, val TEXT)`,
		`INSERT INTO allowed (id, val) VALUES (1, 'ok'), (2, 'ok2')`,
		`INSERT INTO secrets (id, secret) VALUES (1, 'top-secret')`,
		`INSERT INTO src (id, val) VALUES (1, 'match')`,
		`CREATE ROLE limited`,
		`GRANT SELECT, INSERT, DELETE ON allowed TO limited`,
		`GRANT SELECT ON src TO limited`,
	} {
		if _, err := db.ExecContext(ctx, ddl); err != nil {
			t.Fatalf("setup %q: %v", ddl, err)
		}
	}

	if _, err := db.ExecContext(ctx, `SET ROLE limited`); err != nil {
		t.Fatalf("SET ROLE limited: %v", err)
	}

	// 1. MERGE ... DO NOTHING [RETURNING] on forbidden target must be denied.
	_, err = db.ExecContext(ctx, `MERGE INTO secrets USING src ON secrets.id = src.id WHEN MATCHED THEN DO NOTHING`)
	assertPermissionDenied(t, "MERGE DO NOTHING on forbidden target", err)

	var leakedID int
	var leakedSecret string
	err = db.QueryRowContext(ctx, `MERGE INTO secrets USING src ON secrets.id = src.id WHEN MATCHED THEN DO NOTHING RETURNING secrets.id, secrets.secret`).Scan(&leakedID, &leakedSecret)
	assertPermissionDenied(t, "MERGE DO NOTHING RETURNING on forbidden target", err)

	// 2. Subquery referencing forbidden table in SELECT WHERE / DELETE WHERE must be denied.
	var flag int
	err = db.QueryRowContext(ctx, `SELECT id FROM allowed WHERE EXISTS (SELECT 1 FROM secrets)`).Scan(&flag)
	assertPermissionDenied(t, "SELECT WHERE EXISTS on forbidden table", err)
	_, err = db.ExecContext(ctx, `DELETE FROM allowed WHERE id IN (SELECT id FROM secrets)`)
	assertPermissionDenied(t, "DELETE WHERE IN forbidden table", err)

	// 3. Mutation CTE with unauthorized outer SELECT must fail BEFORE mutating allowed.
	rows, err := db.QueryContext(ctx, `WITH d AS (DELETE FROM allowed WHERE id = 1 RETURNING id) SELECT d.id, s.secret FROM d JOIN secrets s ON d.id = s.id`)
	if rows != nil {
		_ = rows.Close()
	}
	assertPermissionDenied(t, "mutation CTE with forbidden outer SELECT", err)

	// Verify allowed row 1 was NOT deleted!
	var count int
	if err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM allowed WHERE id = 1`).Scan(&count); err != nil {
		t.Fatalf("verify allowed intact: %v", err)
	}
	if count != 1 {
		t.Fatalf("allowed row 1 was deleted despite denied outer SELECT (count=%d, want 1)", count)
	}

	// 4. Multi-mutation CTE where second CTE is unauthorized must fail BEFORE first CTE mutates allowed.
	rows, err = db.QueryContext(ctx, `WITH a AS (DELETE FROM allowed WHERE id = 2 RETURNING id), b AS (DELETE FROM secrets WHERE id = 1 RETURNING id) SELECT a.id FROM a`)
	if rows != nil {
		_ = rows.Close()
	}
	assertPermissionDenied(t, "multi-mutation CTE with forbidden second CTE", err)

	if err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM allowed WHERE id = 2`).Scan(&count); err != nil {
		t.Fatalf("verify allowed row 2 intact: %v", err)
	}
	if count != 1 {
		t.Fatalf("allowed row 2 was deleted despite denied second mutation CTE (count=%d, want 1)", count)
	}

	// 5. INSERT ... ON CONFLICT DO UPDATE requires both INSERT and UPDATE.
	_, err = db.ExecContext(ctx, `INSERT INTO allowed (id, val) VALUES (1, 'conflict') ON CONFLICT (id) DO UPDATE SET val = 'updated'`)
	assertPermissionDenied(t, "INSERT ON CONFLICT DO UPDATE without UPDATE priv", err)

	// 6. ALTER TABLE RENAME TO preserves grants live and across reopen.
	if _, err := db.ExecContext(ctx, `RESET ROLE`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, `ALTER TABLE allowed RENAME TO allowed_renamed`); err != nil {
		t.Fatalf("ALTER TABLE RENAME TO: %v", err)
	}
	if _, err := db.ExecContext(ctx, `SET ROLE limited`); err != nil {
		t.Fatal(err)
	}
	var val string
	if err := db.QueryRowContext(ctx, `SELECT val FROM allowed_renamed WHERE id = 1`).Scan(&val); err != nil || val != "ok" {
		t.Fatalf("SELECT renamed table live = (%q, %v)", val, err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("close conn before reopen: %v", err)
	}
	if err := dbPool.Close(); err != nil {
		t.Fatalf("close before reopen: %v", err)
	}

	db2Pool, err := stdsql.Open("vibedb", path)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer db2Pool.Close()
	db2Pool.SetMaxOpenConns(1)
	db2 := openPinnedConn(t, db2Pool)
	if _, err := db2.ExecContext(ctx, `SET ROLE limited`); err != nil {
		t.Fatal(err)
	}
	if err := db2.QueryRowContext(ctx, `SELECT val FROM allowed_renamed WHERE id = 1`).Scan(&val); err != nil || val != "ok" {
		t.Fatalf("SELECT renamed table after reopen = (%q, %v)", val, err)
	}
}

func TestRBACConcurrentRace(t *testing.T) {
	path := filepath.Join(t.TempDir(), "rbac_race.db")
	db, err := stdsql.Open("vibedb", path)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer db.Close()
	db.SetMaxOpenConns(8)

	ctx := context.Background()
	for _, s := range []string{
		`CREATE TABLE t (id INT PRIMARY KEY, v INT)`,
		`INSERT INTO t (id, v) VALUES (1, 42)`,
		`CREATE ROLE reader`,
		`GRANT SELECT ON t TO reader`,
	} {
		if _, err := db.ExecContext(ctx, s); err != nil {
			t.Fatalf("setup %q: %v", s, err)
		}
	}

	var stop atomic.Bool
	var wg sync.WaitGroup
	// Concurrent readers holding dedicated connections with SET ROLE reader.
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			conn, err := db.Conn(ctx)
			if err != nil {
				return
			}
			defer conn.Close()
			if _, err := conn.ExecContext(ctx, `SET ROLE reader`); err != nil {
				return
			}
			for !stop.Load() {
				var v int
				err := conn.QueryRowContext(ctx, `SELECT v FROM t WHERE id = 1`).Scan(&v)
				if err != nil && !errors.Is(err, ErrPermissionDenied) {
					t.Errorf("unexpected reader err: %v", err)
					return
				}
			}
		}()
	}

	// Concurrent writer toggling GRANT / REVOKE.
	writerConn, err := db.Conn(ctx)
	if err != nil {
		t.Fatalf("writerConn: %v", err)
	}
	defer writerConn.Close()
	for i := 0; i < 20; i++ {
		if _, err := writerConn.ExecContext(ctx, `REVOKE SELECT ON t FROM reader`); err != nil {
			t.Fatalf("REVOKE %d: %v", i, err)
		}
		if _, err := writerConn.ExecContext(ctx, `GRANT SELECT ON t TO reader`); err != nil {
			t.Fatalf("GRANT %d: %v", i, err)
		}
	}
	stop.Store(true)
	wg.Wait()
}

func BenchmarkRBACCheckParallel(b *testing.B) {
	path := filepath.Join(b.TempDir(), "rbac_bench.db")
	d, err := openDatabase(path)
	if err != nil {
		b.Fatalf("openDatabase: %v", err)
	}
	defer d.closeTerminal()

	d.mu.Lock()
	d.catalog.Roles = testNameTable(map[string]*roleMeta{
		"base":   {Login: false},
		"reader": {Login: true, InRoles: []string{"base"}},
		"admin":  {Superuser: true, Login: true},
	})
	d.catalog.Grants = testGrants(map[string]map[string]uint8{
		"base": {"docs": uint8(sqlast.PrivSelect | sqlast.PrivInsert)},
	})
	d.publishRBACSnapshotLocked()
	d.mu.Unlock()

	b.Run("DefaultSuperuserNoRole", func(b *testing.B) {
		b.ReportAllocs()
		b.RunParallel(func(pb *testing.PB) {
			c := &conn{db: d, activeRole: ""}
			s := &stmt{
				conn:       c,
				rbacChecks: []rbacRequirement{{table: "docs", priv: uint8(sqlast.PrivSelect)}},
			}
			for pb.Next() {
				if err := s.checkRBAC(); err != nil {
					b.Fatal(err)
				}
			}
		})
	})

	b.Run("ActiveRoleInheritedGrant", func(b *testing.B) {
		b.ReportAllocs()
		b.RunParallel(func(pb *testing.PB) {
			c := &conn{db: d, activeRole: "reader"}
			s := &stmt{
				conn:       c,
				rbacChecks: []rbacRequirement{{table: "docs", priv: uint8(sqlast.PrivSelect)}},
			}
			for pb.Next() {
				if err := s.checkRBAC(); err != nil {
					b.Fatal(err)
				}
			}
		})
	})

	b.Run("ActiveRoleSuperuser", func(b *testing.B) {
		b.ReportAllocs()
		b.RunParallel(func(pb *testing.PB) {
			c := &conn{db: d, activeRole: "admin"}
			s := &stmt{
				conn:          c,
				rbacSuperuser: true,
				rbacAction:    "CREATE TABLE",
			}
			for pb.Next() {
				if err := s.checkRBAC(); err != nil {
					b.Fatal(err)
				}
			}
		})
	})
}

func TestRBACApplyCreateRoleInRoles(t *testing.T) {
	base := RBACCatalogSnapshot{
		Generation: 1,
		Roles: []RBACRole{
			{Name: "alpha", Inherit: true, ConnLimit: -1},
			{Name: "beta", Inherit: true, ConnLimit: -1},
		},
	}

	next, changed, err := ApplyCreateRole(base, &sqlast.CreateRoleStmt{
		Name:    "gamma",
		InRoles: []string{"beta", "alpha", "beta"},
	})
	if err != nil || !changed {
		t.Fatalf("ApplyCreateRole(gamma): changed=%v err=%v", changed, err)
	}
	gamma, ok := next.RoleByName("gamma")
	if !ok {
		t.Fatal("missing gamma role")
	}
	want := []string{"alpha", "beta"}
	if !slices.Equal(gamma.MemberOf, want) {
		t.Fatalf("gamma.MemberOf = %v, want %v", gamma.MemberOf, want)
	}

	if _, _, err := ApplyCreateRole(base, &sqlast.CreateRoleStmt{
		Name:    "self",
		InRoles: []string{"self"},
	}); !errors.Is(err, ErrRoleCycle) {
		t.Fatalf("self-reference err = %v, want ErrRoleCycle", err)
	}

	if _, _, err := ApplyCreateRole(base, &sqlast.CreateRoleStmt{
		Name:    "orphan",
		InRoles: []string{"missing"},
	}); !errors.Is(err, ErrRoleNotFound) {
		t.Fatalf("missing parent err = %v, want ErrRoleNotFound", err)
	}
}

func TestRBACNestedMutationCTE(t *testing.T) {
	const nestedSQL = `WITH a AS (INSERT INTO pub WITH b AS (DELETE FROM secret RETURNING *) SELECT * FROM b) SELECT * FROM a`

	// Verify nested MutationSQL privileges are extracted and enforced by checkRBAC.
	tree, err := sqlast.ParseStatement(nestedSQL)
	if err != nil {
		t.Fatalf("ParseStatement: %v", err)
	}
	d, err := openDatabase(filepath.Join(t.TempDir(), "nested_rbac.db"))
	if err != nil {
		t.Fatalf("openDatabase: %v", err)
	}
	defer d.closeTerminal()
	d.mu.Lock()
	d.catalog.Roles = testNameTable(map[string]*roleMeta{
		"writer": {Login: true},
	})
	d.catalog.Grants = testGrants(map[string]map[string]uint8{
		"writer": {"pub": uint8(sqlast.PrivInsert)},
	})
	d.publishRBACSnapshotLocked()
	d.mu.Unlock()
	checkStmt := &stmt{conn: &conn{db: d, activeRole: "writer"}}
	checkStmt.populateRBAC(tree)
	assertPermissionDenied(t, "nested mutation CTE checkRBAC", checkStmt.checkRBAC())

	pool, _ := openRBACTestDB(t)
	db := openPinnedConn(t, pool)
	ctx := context.Background()

	for _, ddl := range []string{
		`CREATE TABLE pub (id INT PRIMARY KEY, val TEXT)`,
		`CREATE TABLE secret (id INT PRIMARY KEY, val TEXT)`,
		`INSERT INTO secret (id, val) VALUES (1, 'sensitive')`,
		`CREATE ROLE writer`,
		`GRANT INSERT ON pub TO writer`,
	} {
		if _, err := db.ExecContext(ctx, ddl); err != nil {
			t.Fatalf("setup %q: %v", ddl, err)
		}
	}

	if _, err := db.ExecContext(ctx, `SET ROLE writer`); err != nil {
		t.Fatalf("SET ROLE writer: %v", err)
	}

	rows, err := db.QueryContext(ctx, nestedSQL)
	if rows != nil {
		_ = rows.Close()
	}
	if err == nil {
		t.Fatalf("nested mutation CTE: expected error, got nil")
	}
	var unsupported *sqlast.FeatureNotSupportedError
	if !errors.Is(err, ErrPermissionDenied) && !errors.As(err, &unsupported) {
		t.Fatalf("nested mutation CTE: err = %T (%v), want ErrPermissionDenied or FeatureNotSupportedError", err, err)
	}

	if _, err := db.ExecContext(ctx, `RESET ROLE`); err != nil {
		t.Fatalf("RESET ROLE: %v", err)
	}
	var secretCount, pubCount int
	if err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM secret`).Scan(&secretCount); err != nil {
		t.Fatalf("count secret: %v", err)
	}
	if secretCount != 1 {
		t.Fatalf("secret row count = %d, want 1", secretCount)
	}
	if err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM pub`).Scan(&pubCount); err != nil {
		t.Fatalf("count pub: %v", err)
	}
	if pubCount != 0 {
		t.Fatalf("pub row count = %d, want 0", pubCount)
	}

	// Verify CASE with array containment in both literal and parameterized forms.
	if _, err := db.ExecContext(ctx, `CREATE TABLE arr_t (id INT PRIMARY KEY, arr INT[])`); err != nil {
		t.Fatalf("create arr_t: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO arr_t (id, arr) VALUES (1, ARRAY[1, 3, 5]), (2, ARRAY[2, 4])`); err != nil {
		t.Fatalf("insert arr_t: %v", err)
	}
	var hit, miss int
	if err := db.QueryRowContext(ctx, `SELECT CASE WHEN arr @> ARRAY[?] THEN 1 ELSE 0 END FROM arr_t WHERE id = 1`, 3).Scan(&hit); err != nil {
		t.Fatalf("CASE array contains (match): %v", err)
	}
	if err := db.QueryRowContext(ctx, `SELECT CASE WHEN arr @> ARRAY[?] THEN 1 ELSE 0 END FROM arr_t WHERE id = 2`, 3).Scan(&miss); err != nil {
		t.Fatalf("CASE array contains (miss): %v", err)
	}
	if hit != 1 || miss != 0 {
		t.Fatalf("CASE array contains = (%d, %d), want (1, 0)", hit, miss)
	}
}
