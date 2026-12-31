package driver

import (
	"context"
	stdsql "database/sql"
	"path/filepath"
	"testing"
)

func TestMergePreservesActiveRole(t *testing.T) {
	path := filepath.Join(t.TempDir(), "merge_rbac.db")
	db, err := stdsql.Open("vibedb", path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	ctx := context.Background()
	for _, q := range []string{
		`CREATE TABLE target (id INT PRIMARY KEY, val TEXT)`,
		`CREATE TABLE src (id INT PRIMARY KEY, val TEXT)`,
		`CREATE TABLE audit_secret (id INT PRIMARY KEY)`,
		`INSERT INTO src (id, val) VALUES (1, 'a')`,
		`INSERT INTO audit_secret (id) VALUES (99)`,
		`CREATE FUNCTION write_audit() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN INSERT INTO audit_secret (id) VALUES (1); RETURN NULL; END; $$`,
		`CREATE TRIGGER tr_before_ins BEFORE INSERT ON target FOR EACH STATEMENT EXECUTE FUNCTION write_audit()`,
		`CREATE ROLE merger`,
		`GRANT SELECT, INSERT, UPDATE ON target TO merger`,
		`GRANT SELECT ON src TO merger`,
	} {
		if _, err := db.ExecContext(ctx, q); err != nil {
			t.Fatalf("setup %q: %v", q, err)
		}
	}

	cn, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer cn.Close()

	if _, err := cn.ExecContext(ctx, `SET ROLE merger`); err != nil {
		t.Fatal(err)
	}

	// 1. BEFORE statement trigger fired by MERGE must NOT bypass RBAC via activeRole="".
	_, err = cn.ExecContext(ctx, `MERGE INTO target USING src ON target.id = src.id
		WHEN NOT MATCHED THEN INSERT (id, val) VALUES (src.id, src.val)`)
	assertPermissionDenied(t, "MERGE BEFORE trigger writing forbidden table", err)

	// 2. User-supplied source query referencing a forbidden table must NOT bypass RBAC.
	_, err = cn.ExecContext(ctx, `MERGE INTO target USING (SELECT id, 'x' AS val FROM audit_secret) s ON target.id = s.id
		WHEN NOT MATCHED THEN INSERT (id, val) VALUES (s.id, s.val)`)
	assertPermissionDenied(t, "MERGE USING forbidden subquery", err)

	if _, err := cn.ExecContext(ctx, `RESET ROLE`); err != nil {
		t.Fatal(err)
	}
	var count int
	if err := cn.QueryRowContext(ctx, `SELECT COUNT(*) FROM audit_secret WHERE id = 1`).Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != 0 {
		t.Fatalf("audit_secret unexpectedly modified by unauthorized MERGE trigger (count=%d)", count)
	}
}
