package driver

import (
	"database/sql"
	"errors"
	"fmt"
	"path/filepath"
	"testing"
)

func openFKTestDB(t *testing.T) (*sql.DB, string) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "fk.vdb")
	db, err := sql.Open("vibedb", path)
	if err != nil {
		t.Fatalf("sql.Open: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db, path
}

func mustExecFK(t *testing.T, db *sql.DB, query string, args ...any) {
	t.Helper()
	if _, err := db.Exec(query, args...); err != nil {
		t.Fatalf("Exec(%q): %v", query, err)
	}
}

func mustCountFK(t *testing.T, db *sql.DB, table string) int {
	t.Helper()
	var n int
	if err := db.QueryRow("SELECT COUNT(*) FROM " + table).Scan(&n); err != nil {
		t.Fatalf("COUNT(%s): %v", table, err)
	}
	return n
}

func TestForeignKeySingleAndNullMatchSimple(t *testing.T) {
	db, _ := openFKTestDB(t)
	mustExecFK(t, db, `CREATE TABLE users (id INTEGER PRIMARY KEY, name STRING)`)
	mustExecFK(t, db, `CREATE TABLE orders (
		id INTEGER PRIMARY KEY,
		user_id INTEGER REFERENCES users(id),
		amount INTEGER
	)`)

	mustExecFK(t, db, `INSERT INTO users (id, name) VALUES (1, 'alice'), (2, 'bob')`)

	// Valid insert.
	mustExecFK(t, db, `INSERT INTO orders (id, user_id, amount) VALUES (10, 1, 100)`)

	// MATCH SIMPLE: NULL FK skips parent check.
	mustExecFK(t, db, `INSERT INTO orders (id, user_id, amount) VALUES (11, NULL, 50)`)

	// Invalid parent rejected.
	if _, err := db.Exec(`INSERT INTO orders (id, user_id, amount) VALUES (12, 999, 10)`); !errors.Is(err, ErrForeignKeyViolation) {
		t.Fatalf("expected ErrForeignKeyViolation, got %v", err)
	}

	// INSERT ... SELECT valid & invalid.
	mustExecFK(t, db, `CREATE TABLE staging (id INTEGER PRIMARY KEY, uid INTEGER, amt INTEGER)`)
	mustExecFK(t, db, `INSERT INTO staging (id, uid, amt) VALUES (20, 2, 200)`)
	mustExecFK(t, db, `INSERT INTO orders (id, user_id, amount) SELECT id, uid, amt FROM staging`)
	if got := mustCountFK(t, db, "orders"); got != 3 {
		t.Fatalf("orders count = %d, want 3", got)
	}
	mustExecFK(t, db, `INSERT INTO staging (id, uid, amt) VALUES (21, 777, 300)`)
	if _, err := db.Exec(`INSERT INTO orders (id, user_id, amount) SELECT id, uid, amt FROM staging WHERE id = 21`); !errors.Is(err, ErrForeignKeyViolation) {
		t.Fatalf("INSERT SELECT invalid FK = %v, want ErrForeignKeyViolation", err)
	}

	// ON CONFLICT DO UPDATE on child: valid update succeeds, invalid fails.
	mustExecFK(t, db, `INSERT INTO orders (id, user_id, amount) VALUES (10, 2, 150) ON CONFLICT (id) DO UPDATE SET user_id = EXCLUDED.user_id, amount = EXCLUDED.amount`)
	if _, err := db.Exec(`INSERT INTO orders (id, user_id, amount) VALUES (10, 999, 150) ON CONFLICT (id) DO UPDATE SET user_id = EXCLUDED.user_id`); !errors.Is(err, ErrForeignKeyViolation) {
		t.Fatalf("ON CONFLICT DO UPDATE invalid FK = %v, want ErrForeignKeyViolation", err)
	}

	// UPDATE child to valid, NULL, and invalid parent.
	mustExecFK(t, db, `UPDATE orders SET user_id = 1 WHERE id = 10`)
	mustExecFK(t, db, `UPDATE orders SET user_id = NULL WHERE id = 10`)
	if _, err := db.Exec(`UPDATE orders SET user_id = 888 WHERE id = 10`); !errors.Is(err, ErrForeignKeyViolation) {
		t.Fatalf("UPDATE invalid FK = %v, want ErrForeignKeyViolation", err)
	}

	// DELETE referenced parent fails (default NO ACTION).
	if _, err := db.Exec(`DELETE FROM users WHERE id = 2`); !errors.Is(err, ErrForeignKeyViolation) {
		t.Fatalf("DELETE referenced parent = %v, want ErrForeignKeyViolation", err)
	}
	// DELETE unreferenced parent succeeds.
	mustExecFK(t, db, `DELETE FROM users WHERE id = 1`)
	if got := mustCountFK(t, db, "users"); got != 1 {
		t.Fatalf("users count = %d, want 1", got)
	}
}

func TestForeignKeyCompositeAndUniqueBacking(t *testing.T) {
	db, _ := openFKTestDB(t)
	mustExecFK(t, db, `CREATE TABLE tenants (
		tenant_id INTEGER NOT NULL,
		region STRING NOT NULL,
		code STRING UNIQUE,
		PRIMARY KEY (tenant_id, region)
	)`)
	// Ref columns omitted -> defaults to parent composite PK (tenant_id, region).
	mustExecFK(t, db, `CREATE TABLE projects (
		id INTEGER PRIMARY KEY,
		t_id INTEGER,
		reg STRING,
		t_code STRING,
		CONSTRAINT fk_proj_tenant FOREIGN KEY (t_id, reg) REFERENCES tenants ON DELETE CASCADE,
		CONSTRAINT fk_proj_code FOREIGN KEY (t_code) REFERENCES tenants (code) ON UPDATE CASCADE
	)`)

	mustExecFK(t, db, `INSERT INTO tenants (tenant_id, region, code) VALUES (1, 'us', 'US-1'), (1, 'eu', 'EU-1')`)

	// Valid composite FK.
	mustExecFK(t, db, `INSERT INTO projects (id, t_id, reg, t_code) VALUES (1, 1, 'us', 'US-1')`)

	// MATCH SIMPLE: partial NULL skips check.
	mustExecFK(t, db, `INSERT INTO projects (id, t_id, reg, t_code) VALUES (2, 1, NULL, NULL)`)
	mustExecFK(t, db, `INSERT INTO projects (id, t_id, reg, t_code) VALUES (3, NULL, 'nonexistent', NULL)`)

	// Invalid composite tuple rejected.
	if _, err := db.Exec(`INSERT INTO projects (id, t_id, reg, t_code) VALUES (4, 1, 'ap', 'US-1')`); !errors.Is(err, ErrForeignKeyViolation) {
		t.Fatalf("invalid composite FK = %v, want ErrForeignKeyViolation", err)
	}
	// Invalid unique-backed FK rejected.
	if _, err := db.Exec(`INSERT INTO projects (id, t_id, reg, t_code) VALUES (5, 1, 'us', 'NOPE')`); !errors.Is(err, ErrForeignKeyViolation) {
		t.Fatalf("invalid unique-backed FK = %v, want ErrForeignKeyViolation", err)
	}

	// ON UPDATE CASCADE via parent UNIQUE column.
	mustExecFK(t, db, `UPDATE tenants SET code = 'US-ONE' WHERE tenant_id = 1 AND region = 'us'`)
	var gotCode string
	if err := db.QueryRow(`SELECT t_code FROM projects WHERE id = 1`).Scan(&gotCode); err != nil {
		t.Fatalf("select cascaded code: %v", err)
	}
	if gotCode != "US-ONE" {
		t.Fatalf("cascaded t_code = %q, want US-ONE", gotCode)
	}

	// ON DELETE CASCADE via composite PK.
	mustExecFK(t, db, `DELETE FROM tenants WHERE tenant_id = 1 AND region = 'us'`)
	if got := mustCountFK(t, db, "projects"); got != 2 {
		t.Fatalf("projects after composite cascade = %d, want 2", got)
	}
}

func TestForeignKeyAllReferentialActions(t *testing.T) {
	t.Run("on_delete_set_null_and_not_null_rejection", func(t *testing.T) {
		db, _ := openFKTestDB(t)
		mustExecFK(t, db, `CREATE TABLE dept (id INTEGER PRIMARY KEY)`)
		mustExecFK(t, db, `CREATE TABLE emp (id INTEGER PRIMARY KEY, dept_id INTEGER REFERENCES dept(id) ON DELETE SET NULL)`)
		mustExecFK(t, db, `CREATE TABLE strict_emp (id INTEGER PRIMARY KEY, dept_id INTEGER NOT NULL REFERENCES dept(id) ON DELETE SET NULL)`)

		mustExecFK(t, db, `INSERT INTO dept (id) VALUES (1), (2)`)
		mustExecFK(t, db, `INSERT INTO emp (id, dept_id) VALUES (10, 1)`)
		mustExecFK(t, db, `INSERT INTO strict_emp (id, dept_id) VALUES (20, 2)`)

		// Nullable SET NULL succeeds.
		mustExecFK(t, db, `DELETE FROM dept WHERE id = 1`)
		var deptID sql.NullInt64
		if err := db.QueryRow(`SELECT dept_id FROM emp WHERE id = 10`).Scan(&deptID); err != nil {
			t.Fatalf("scan emp.dept_id: %v", err)
		}
		if deptID.Valid {
			t.Fatalf("expected NULL dept_id after ON DELETE SET NULL, got %v", deptID)
		}

		// NOT NULL SET NULL fails and leaves parent untouched.
		if _, err := db.Exec(`DELETE FROM dept WHERE id = 2`); err == nil {
			t.Fatal("expected error when ON DELETE SET NULL targets NOT NULL column")
		}
		if got := mustCountFK(t, db, "dept"); got != 1 {
			t.Fatalf("dept count after failed SET NULL = %d, want 1", got)
		}
	})

	t.Run("on_delete_and_update_set_default", func(t *testing.T) {
		db, _ := openFKTestDB(t)
		mustExecFK(t, db, `CREATE TABLE cats (id INTEGER PRIMARY KEY, code STRING UNIQUE)`)
		mustExecFK(t, db, `CREATE TABLE items (
			id INTEGER PRIMARY KEY,
			cat_id INTEGER DEFAULT 0 REFERENCES cats(id) ON DELETE SET DEFAULT,
			cat_code STRING DEFAULT 'DEFAULT' REFERENCES cats(code) ON DELETE SET DEFAULT ON UPDATE SET DEFAULT
		)`)
		mustExecFK(t, db, `INSERT INTO cats (id, code) VALUES (0, 'DEFAULT'), (1, 'A'), (2, 'B')`)
		mustExecFK(t, db, `INSERT INTO items (id, cat_id, cat_code) VALUES (100, 1, 'A')`)

		// Delete cat 1 -> item.cat_id becomes default 0.
		mustExecFK(t, db, `DELETE FROM cats WHERE id = 1`)
		var catID int
		if err := db.QueryRow(`SELECT cat_id FROM items WHERE id = 100`).Scan(&catID); err != nil {
			t.Fatalf("scan cat_id: %v", err)
		}
		if catID != 0 {
			t.Fatalf("cat_id after ON DELETE SET DEFAULT = %d, want 0", catID)
		}

		// Update cat 2 code -> item referencing 'B' gets 'DEFAULT'.
		mustExecFK(t, db, `INSERT INTO items (id, cat_id, cat_code) VALUES (101, 2, 'B')`)
		mustExecFK(t, db, `UPDATE cats SET code = 'B2' WHERE id = 2`)
		var catCode string
		if err := db.QueryRow(`SELECT cat_code FROM items WHERE id = 101`).Scan(&catCode); err != nil {
			t.Fatalf("scan cat_code: %v", err)
		}
		if catCode != "DEFAULT" {
			t.Fatalf("cat_code after ON UPDATE SET DEFAULT = %q, want DEFAULT", catCode)
		}

		// Deleting default parent 0 fails because item 100 would SET DEFAULT -> 0 (which no longer exists!).
		if _, err := db.Exec(`DELETE FROM cats WHERE id = 0`); !errors.Is(err, ErrForeignKeyViolation) {
			t.Fatalf("deleting default parent = %v, want ErrForeignKeyViolation", err)
		}
		if got := mustCountFK(t, db, "cats"); got != 2 {
			t.Fatalf("cats count after failed SET DEFAULT = %d, want 2", got)
		}
	})

	t.Run("on_update_restrict_and_no_action", func(t *testing.T) {
		db, _ := openFKTestDB(t)
		mustExecFK(t, db, `CREATE TABLE p (id INTEGER PRIMARY KEY, u STRING UNIQUE)`)
		mustExecFK(t, db, `CREATE TABLE c (id INTEGER PRIMARY KEY, pu STRING REFERENCES p(u) ON UPDATE RESTRICT ON DELETE RESTRICT)`)
		mustExecFK(t, db, `INSERT INTO p (id, u) VALUES (1, 'k1')`)
		mustExecFK(t, db, `INSERT INTO c (id, pu) VALUES (10, 'k1')`)

		if _, err := db.Exec(`UPDATE p SET u = 'k2' WHERE id = 1`); !errors.Is(err, ErrForeignKeyViolation) {
			t.Fatalf("ON UPDATE RESTRICT = %v, want ErrForeignKeyViolation", err)
		}
		if _, err := db.Exec(`DELETE FROM p WHERE id = 1`); !errors.Is(err, ErrForeignKeyViolation) {
			t.Fatalf("ON DELETE RESTRICT = %v, want ErrForeignKeyViolation", err)
		}
	})
}

func TestForeignKeyMultiLevelCascadeAndAtomicRollback(t *testing.T) {
	db, _ := openFKTestDB(t)
	mustExecFK(t, db, `CREATE TABLE a (id INTEGER PRIMARY KEY)`)
	mustExecFK(t, db, `CREATE TABLE b (id INTEGER PRIMARY KEY, a_id INTEGER REFERENCES a(id) ON DELETE CASCADE)`)
	mustExecFK(t, db, `CREATE TABLE c (id INTEGER PRIMARY KEY, b_id INTEGER REFERENCES b(id) ON DELETE CASCADE)`)
	mustExecFK(t, db, `CREATE TABLE d (id INTEGER PRIMARY KEY, b_id INTEGER REFERENCES b(id) ON DELETE RESTRICT)`)

	mustExecFK(t, db, `INSERT INTO a (id) VALUES (1), (2)`)
	mustExecFK(t, db, `INSERT INTO b (id, a_id) VALUES (10, 1), (20, 2)`)
	mustExecFK(t, db, `INSERT INTO c (id, b_id) VALUES (100, 10), (200, 20)`)
	mustExecFK(t, db, `INSERT INTO d (id, b_id) VALUES (1000, 20)`)

	// Multi-level cascade A(1) -> B(10) -> C(100) succeeds atomically.
	mustExecFK(t, db, `DELETE FROM a WHERE id = 1`)
	if mustCountFK(t, db, "a") != 1 || mustCountFK(t, db, "b") != 1 || mustCountFK(t, db, "c") != 1 {
		t.Fatalf("unexpected counts after A->B->C cascade: a=%d b=%d c=%d",
			mustCountFK(t, db, "a"), mustCountFK(t, db, "b"), mustCountFK(t, db, "c"))
	}

	// Failed mid-cascade: deleting A(2) cascades to B(20) which is RESTRICTed by D(1000).
	// ALL tables (a, b, c, d) MUST remain completely untouched!
	if _, err := db.Exec(`DELETE FROM a WHERE id = 2`); !errors.Is(err, ErrForeignKeyViolation) {
		t.Fatalf("expected mid-cascade RESTRICT violation, got %v", err)
	}
	if mustCountFK(t, db, "a") != 1 || mustCountFK(t, db, "b") != 1 || mustCountFK(t, db, "c") != 1 || mustCountFK(t, db, "d") != 1 {
		t.Fatalf("mid-cascade failure was NOT atomic! a=%d b=%d c=%d d=%d",
			mustCountFK(t, db, "a"), mustCountFK(t, db, "b"), mustCountFK(t, db, "c"), mustCountFK(t, db, "d"))
	}
}

func TestForeignKeySelfReferential(t *testing.T) {
	db, _ := openFKTestDB(t)
	mustExecFK(t, db, `CREATE TABLE nodes (
		id INTEGER PRIMARY KEY,
		parent_id INTEGER REFERENCES nodes(id) ON DELETE CASCADE
	)`)

	// Multi-row INSERT containing parent and child in one statement.
	mustExecFK(t, db, `INSERT INTO nodes (id, parent_id) VALUES (1, NULL), (2, 1), (3, 2)`)

	// Invalid self-ref rejected.
	if _, err := db.Exec(`INSERT INTO nodes (id, parent_id) VALUES (4, 999)`); !errors.Is(err, ErrForeignKeyViolation) {
		t.Fatalf("invalid self-ref = %v, want ErrForeignKeyViolation", err)
	}

	// Recursive self-ref ON DELETE CASCADE removes entire subtree 1 -> 2 -> 3.
	mustExecFK(t, db, `DELETE FROM nodes WHERE id = 1`)
	if got := mustCountFK(t, db, "nodes"); got != 0 {
		t.Fatalf("nodes after self-ref cascade = %d, want 0", got)
	}

	// Self-ref cycle (10 -> 11 -> 10) terminates cleanly on CASCADE.
	mustExecFK(t, db, `INSERT INTO nodes (id, parent_id) VALUES (10, NULL), (11, 10)`)
	mustExecFK(t, db, `UPDATE nodes SET parent_id = 11 WHERE id = 10`)
	mustExecFK(t, db, `DELETE FROM nodes WHERE id = 10`)
	if got := mustCountFK(t, db, "nodes"); got != 0 {
		t.Fatalf("nodes after cyclic self-ref cascade = %d, want 0", got)
	}
}

func TestForeignKeyTransactionReadYourWritesAndRollback(t *testing.T) {
	db, _ := openFKTestDB(t)
	mustExecFK(t, db, `CREATE TABLE parents (id INTEGER PRIMARY KEY)`)
	mustExecFK(t, db, `CREATE TABLE children (id INTEGER PRIMARY KEY, p_id INTEGER REFERENCES parents(id) ON DELETE CASCADE)`)
	mustExecFK(t, db, `INSERT INTO parents (id) VALUES (1)`)
	mustExecFK(t, db, `INSERT INTO children (id, p_id) VALUES (10, 1)`)

	// 1. Read-your-writes inside transaction + COMMIT.
	tx, err := db.Begin()
	if err != nil {
		t.Fatalf("Begin: %v", err)
	}
	if _, err := tx.Exec(`INSERT INTO parents (id) VALUES (2)`); err != nil {
		t.Fatalf("tx insert parent: %v", err)
	}
	if _, err := tx.Exec(`INSERT INTO children (id, p_id) VALUES (20, 2)`); err != nil {
		t.Fatalf("tx insert child referencing staged parent: %v", err)
	}
	if _, err := tx.Exec(`INSERT INTO children (id, p_id) VALUES (21, 999)`); !errors.Is(err, ErrForeignKeyViolation) {
		t.Fatalf("tx insert invalid child = %v, want ErrForeignKeyViolation", err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	if mustCountFK(t, db, "parents") != 2 || mustCountFK(t, db, "children") != 2 {
		t.Fatalf("counts after tx commit: parents=%d children=%d", mustCountFK(t, db, "parents"), mustCountFK(t, db, "children"))
	}

	// 2. Cascade inside transaction + ROLLBACK restores both tables.
	tx2, err := db.Begin()
	if err != nil {
		t.Fatalf("Begin2: %v", err)
	}
	if _, err := tx2.Exec(`DELETE FROM parents WHERE id = 1`); err != nil {
		t.Fatalf("tx2 delete parent cascade: %v", err)
	}
	var childCountInTx int
	if err := tx2.QueryRow(`SELECT COUNT(*) FROM children`).Scan(&childCountInTx); err != nil {
		t.Fatalf("tx2 count children: %v", err)
	}
	if childCountInTx != 1 {
		t.Fatalf("child count inside tx after cascade = %d, want 1", childCountInTx)
	}
	if err := tx2.Rollback(); err != nil {
		t.Fatalf("Rollback: %v", err)
	}
	if mustCountFK(t, db, "parents") != 2 || mustCountFK(t, db, "children") != 2 {
		t.Fatalf("counts after rollback: parents=%d children=%d, want 2/2",
			mustCountFK(t, db, "parents"), mustCountFK(t, db, "children"))
	}
}

func TestForeignKeyDDLValidationAlterDropTruncateAndReopen(t *testing.T) {
	db, path := openFKTestDB(t)
	mustExecFK(t, db, `CREATE TABLE parents (id INTEGER PRIMARY KEY, non_unique INTEGER, uq INTEGER UNIQUE)`)
	mustExecFK(t, db, `CREATE TABLE children (id INTEGER PRIMARY KEY, p_id INTEGER)`)

	// Referencing non-unique column -> ErrInvalidForeignKey (42830).
	if _, err := db.Exec(`CREATE TABLE bad_fk (id INTEGER PRIMARY KEY, x INTEGER REFERENCES parents(non_unique))`); !errors.Is(err, ErrInvalidForeignKey) {
		t.Fatalf("non-unique FK = %v, want ErrInvalidForeignKey", err)
	}
	// Mismatched column count -> ErrInvalidForeignKey.
	if _, err := db.Exec(`CREATE TABLE bad_fk2 (id INTEGER PRIMARY KEY, a INTEGER, b INTEGER, FOREIGN KEY (a, b) REFERENCES parents(id))`); !errors.Is(err, ErrInvalidForeignKey) {
		t.Fatalf("mismatched col count FK = %v, want ErrInvalidForeignKey", err)
	}
	// Missing parent table -> ErrTableNotFound.
	if _, err := db.Exec(`CREATE TABLE bad_fk3 (id INTEGER PRIMARY KEY, a INTEGER REFERENCES ghost(id))`); !errors.Is(err, ErrTableNotFound) {
		t.Fatalf("missing parent FK = %v, want ErrTableNotFound", err)
	}

	// ALTER TABLE ADD CONSTRAINT validates existing rows.
	mustExecFK(t, db, `INSERT INTO parents (id, non_unique, uq) VALUES (1, 10, 100)`)
	mustExecFK(t, db, `INSERT INTO children (id, p_id) VALUES (10, 999)`)
	if _, err := db.Exec(`ALTER TABLE children ADD CONSTRAINT fk_cp FOREIGN KEY (p_id) REFERENCES parents(id) ON DELETE CASCADE`); !errors.Is(err, ErrForeignKeyViolation) {
		t.Fatalf("ALTER ADD FK with orphan row = %v, want ErrForeignKeyViolation", err)
	}
	mustExecFK(t, db, `UPDATE children SET p_id = 1 WHERE id = 10`)
	mustExecFK(t, db, `ALTER TABLE children ADD CONSTRAINT fk_cp FOREIGN KEY (p_id) REFERENCES parents(id) ON DELETE CASCADE`)

	// Verify metadata preservation across CREATE INDEX, ALTER TABLE ADD COLUMN, TRUNCATE child, and reopen.
	mustExecFK(t, db, `CREATE INDEX idx_children_pid ON children (p_id)`)
	mustExecFK(t, db, `ALTER TABLE children ADD COLUMN note STRING`)
	mustExecFK(t, db, `TRUNCATE TABLE children`)
	// TRUNCATE parent refused while referenced by children.
	if _, err := db.Exec(`TRUNCATE TABLE parents`); !errors.Is(err, ErrDependentObjects) {
		t.Fatalf("TRUNCATE referenced parent = %v, want ErrDependentObjects", err)
	}
	// ALTER TABLE DROP COLUMN refused while referenced/part of FK.
	if _, err := db.Exec(`ALTER TABLE children DROP COLUMN p_id`); !errors.Is(err, ErrDependentObjects) {
		t.Fatalf("DROP COLUMN in FK = %v, want ErrDependentObjects", err)
	}

	// Close & reopen database: FK must still be enforced!
	if err := db.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	db2, err := sql.Open("vibedb", path)
	if err != nil {
		t.Fatalf("Reopen: %v", err)
	}
	defer func() { _ = db2.Close() }()

	if _, err := db2.Exec(`INSERT INTO children (id, p_id) VALUES (1, 999)`); !errors.Is(err, ErrForeignKeyViolation) {
		t.Fatalf("FK not preserved after reopen: got %v, want ErrForeignKeyViolation", err)
	}
	mustExecFK(t, db2, `INSERT INTO children (id, p_id) VALUES (1, 1)`)

	// DROP TABLE RESTRICT refused.
	if _, err := db2.Exec(`DROP TABLE parents`); !errors.Is(err, ErrDependentObjects) {
		t.Fatalf("DROP TABLE RESTRICT = %v, want ErrDependentObjects", err)
	}

	// ALTER TABLE DROP CONSTRAINT IF EXISTS missing -> no-op; without IF EXISTS -> ErrConstraintNotFound.
	mustExecFK(t, db2, `ALTER TABLE children DROP CONSTRAINT IF EXISTS no_such_fk`)
	if _, err := db2.Exec(`ALTER TABLE children DROP CONSTRAINT no_such_fk`); !errors.Is(err, ErrConstraintNotFound) {
		t.Fatalf("DROP missing constraint = %v, want ErrConstraintNotFound", err)
	}

	// DROP TABLE CASCADE drops child's FK and drops parents!
	mustExecFK(t, db2, `DROP TABLE parents CASCADE`)
	// Child can now insert any p_id because FK was dropped by CASCADE.
	mustExecFK(t, db2, `INSERT INTO children (id, p_id) VALUES (2, 12345)`)
}

func TestForeignKeyRenameColumnAndRenameTable(t *testing.T) {
	db, _ := openFKTestDB(t)
	mustExecFK(t, db, `CREATE TABLE p_orig (id INTEGER PRIMARY KEY, code STRING UNIQUE)`)
	mustExecFK(t, db, `CREATE TABLE c_orig (id INTEGER PRIMARY KEY, p_code STRING REFERENCES p_orig(code) ON DELETE CASCADE)`)
	mustExecFK(t, db, `INSERT INTO p_orig (id, code) VALUES (1, 'A')`)

	// Rename child FK column and parent table.
	mustExecFK(t, db, `ALTER TABLE c_orig RENAME COLUMN p_code TO ref_code`)
	mustExecFK(t, db, `ALTER TABLE p_orig RENAME TO p_renamed`)

	// FK still enforced against renamed table and renamed column!
	if _, err := db.Exec(`INSERT INTO c_orig (id, ref_code) VALUES (11, 'MISSING')`); !errors.Is(err, ErrForeignKeyViolation) {
		t.Fatalf("insert after rename = %v, want ErrForeignKeyViolation", err)
	}
	mustExecFK(t, db, `INSERT INTO c_orig (id, ref_code) VALUES (10, 'A')`)
	// Delete from renamed parent still cascades to child!
	mustExecFK(t, db, `DELETE FROM p_renamed WHERE id = 1`)
	if got := mustCountFK(t, db, "c_orig"); got != 0 {
		t.Fatalf("c_orig count after cascade on renamed parent = %d, want 0", got)
	}
}

func TestForeignKeyMultiRowParentUpdateCascadeShiftAndSwap(t *testing.T) {
	t.Run("shift_keys", func(t *testing.T) {
		db, _ := openFKTestDB(t)
		mustExecFK(t, db, `CREATE TABLE p (id INTEGER PRIMARY KEY, u INTEGER UNIQUE)`)
		mustExecFK(t, db, `CREATE TABLE c (id INTEGER PRIMARY KEY, pu INTEGER REFERENCES p(u) ON UPDATE CASCADE)`)
		mustExecFK(t, db, `INSERT INTO p (id, u) VALUES (1, 10), (2, 20)`)
		mustExecFK(t, db, `INSERT INTO c (id, pu) VALUES (100, 10), (200, 20)`)

		mustExecFK(t, db, `UPDATE p SET u = u - 10`)

		var pu100, pu200 int
		if err := db.QueryRow(`SELECT pu FROM c WHERE id = 100`).Scan(&pu100); err != nil {
			t.Fatal(err)
		}
		if err := db.QueryRow(`SELECT pu FROM c WHERE id = 200`).Scan(&pu200); err != nil {
			t.Fatal(err)
		}
		if pu100 != 0 || pu200 != 10 {
			t.Fatalf("after shift: c(100).pu=%d, c(200).pu=%d, want 0 and 10", pu100, pu200)
		}
	})

	t.Run("swap_keys", func(t *testing.T) {
		db, _ := openFKTestDB(t)
		mustExecFK(t, db, `CREATE TABLE p (id INTEGER PRIMARY KEY, u INTEGER UNIQUE)`)
		mustExecFK(t, db, `CREATE TABLE c (id INTEGER PRIMARY KEY, pu INTEGER REFERENCES p(u) ON UPDATE CASCADE)`)
		mustExecFK(t, db, `INSERT INTO p (id, u) VALUES (1, 10), (2, 20)`)
		mustExecFK(t, db, `INSERT INTO c (id, pu) VALUES (100, 10), (200, 20)`)

		if _, err := db.Exec(`UPDATE p SET u = CASE WHEN id = 1 THEN 20 ELSE 10 END`); !errors.Is(err, ErrUniqueConstraint) {
			t.Fatalf("swap = %v, want ErrUniqueConstraint", err)
		}

		var pu100, pu200 int
		if err := db.QueryRow(`SELECT pu FROM c WHERE id = 100`).Scan(&pu100); err != nil {
			t.Fatal(err)
		}
		if err := db.QueryRow(`SELECT pu FROM c WHERE id = 200`).Scan(&pu200); err != nil {
			t.Fatal(err)
		}
		if pu100 != 10 || pu200 != 20 {
			t.Fatalf("after a refused swap: c(100).pu=%d, c(200).pu=%d, want 10 and 20", pu100, pu200)
		}
	})

	t.Run("child_pk_shift", func(t *testing.T) {
		db, _ := openFKTestDB(t)
		mustExecFK(t, db, `CREATE TABLE p (id INTEGER PRIMARY KEY, u INTEGER UNIQUE)`)
		mustExecFK(t, db, `CREATE TABLE c (pu INTEGER PRIMARY KEY REFERENCES p(u) ON UPDATE CASCADE, tag STRING)`)
		mustExecFK(t, db, `INSERT INTO p (id, u) VALUES (1, 10), (2, 20)`)
		mustExecFK(t, db, `INSERT INTO c (pu, tag) VALUES (10, 'first'), (20, 'second')`)

		mustExecFK(t, db, `UPDATE p SET u = u - 10`)

		var t0, t10 string
		if err := db.QueryRow(`SELECT tag FROM c WHERE pu = 0`).Scan(&t0); err != nil {
			t.Fatalf("c(0): %v", err)
		}
		if err := db.QueryRow(`SELECT tag FROM c WHERE pu = 10`).Scan(&t10); err != nil {
			t.Fatalf("c(10): %v", err)
		}
		if t0 != "first" || t10 != "second" {
			t.Fatalf("child PK shift: c(0)=%q c(10)=%q, want first/second", t0, t10)
		}
	})
}

func TestForeignKeySavepointRollbackToCascade(t *testing.T) {
	db, _ := openFKTestDB(t)
	mustExecFK(t, db, `CREATE TABLE p (id INTEGER PRIMARY KEY)`)
	mustExecFK(t, db, `CREATE TABLE c (id INTEGER PRIMARY KEY, pid INTEGER REFERENCES p(id) ON DELETE CASCADE)`)
	mustExecFK(t, db, `INSERT INTO p (id) VALUES (1)`)
	mustExecFK(t, db, `INSERT INTO c (id, pid) VALUES (10, 1)`)

	tx, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(`SAVEPOINT sp1`); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(`DELETE FROM p WHERE id = 1`); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(`ROLLBACK TO SAVEPOINT sp1`); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	if got := mustCountFK(t, db, "p"); got != 1 {
		t.Fatalf("p count after ROLLBACK TO = %d, want 1", got)
	}
	if got := mustCountFK(t, db, "c"); got != 1 {
		t.Fatalf("c count after ROLLBACK TO = %d, want 1", got)
	}
}

func TestForeignKeyConcurrentTxParentDeleteVsChildInsert(t *testing.T) {
	db, _ := openFKTestDB(t)
	db.SetMaxOpenConns(4)
	mustExecFK(t, db, `CREATE TABLE p (id INTEGER PRIMARY KEY)`)
	mustExecFK(t, db, `CREATE TABLE c (id INTEGER PRIMARY KEY, pid INTEGER REFERENCES p(id))`)
	mustExecFK(t, db, `INSERT INTO p (id) VALUES (1)`)

	tx1, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	tx2, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx1.Exec(`DELETE FROM p WHERE id = 1`); err != nil {
		t.Fatal(err)
	}
	if _, err := tx2.Exec(`INSERT INTO c (id, pid) VALUES (10, 1)`); err != nil {
		t.Fatal(err)
	}
	if err := tx1.Commit(); err != nil {
		t.Fatalf("tx1 commit: %v", err)
	}
	if err := tx2.Commit(); err == nil {
		t.Fatalf("expected tx2 commit to fail after concurrent parent delete, got nil (broken FK invariant!)")
	}
	if got := mustCountFK(t, db, "p"); got != 0 {
		t.Fatalf("p count = %d, want 0", got)
	}
	if got := mustCountFK(t, db, "c"); got != 0 {
		t.Fatalf("c count = %d, want 0", got)
	}
}

func TestForeignKeyDropBackingUniqueIndexRefused(t *testing.T) {
	db, _ := openFKTestDB(t)
	mustExecFK(t, db, `CREATE TABLE p (id INTEGER PRIMARY KEY, code STRING)`)
	mustExecFK(t, db, `CREATE UNIQUE INDEX idx_p_code ON p (code)`)
	mustExecFK(t, db, `CREATE TABLE c (id INTEGER PRIMARY KEY, pcode STRING REFERENCES p(code))`)

	if _, err := db.Exec(`DROP INDEX idx_p_code ON p`); !errors.Is(err, ErrDependentObjects) {
		t.Fatalf("DROP INDEX on FK-backing unique index = %v, want ErrDependentObjects", err)
	}
}

func TestForeignKeyAlterAddColumnValidatesExistingRows(t *testing.T) {
	db, _ := openFKTestDB(t)
	mustExecFK(t, db, `CREATE TABLE p (id INTEGER PRIMARY KEY)`)
	mustExecFK(t, db, `INSERT INTO p (id) VALUES (1)`)
	mustExecFK(t, db, `CREATE TABLE c (id INTEGER PRIMARY KEY)`)
	mustExecFK(t, db, `INSERT INTO c VALUES ('{"id": 10, "pid": 999}')`)

	if _, err := db.Exec(`ALTER TABLE c ADD COLUMN pid INTEGER REFERENCES p(id)`); !errors.Is(err, ErrForeignKeyViolation) {
		t.Fatalf("ALTER TABLE ADD COLUMN REFERENCES with invalid existing row = %v, want ErrForeignKeyViolation", err)
	}
}

func TestForeignKeyConcurrentTxChildInsertCommitsBeforeParentDelete(t *testing.T) {
	db, _ := openFKTestDB(t)
	db.SetMaxOpenConns(4)
	mustExecFK(t, db, `CREATE TABLE p (id INTEGER PRIMARY KEY)`)
	mustExecFK(t, db, `CREATE TABLE c (id INTEGER PRIMARY KEY, pid INTEGER REFERENCES p(id))`)
	mustExecFK(t, db, `INSERT INTO p (id) VALUES (1)`)

	tx1, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	tx2, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx1.Exec(`DELETE FROM p WHERE id = 1`); err != nil {
		t.Fatal(err)
	}
	if _, err := tx2.Exec(`INSERT INTO c (id, pid) VALUES (10, 1)`); err != nil {
		t.Fatal(err)
	}
	// Child insert commits FIRST.
	if err := tx2.Commit(); err != nil {
		t.Fatalf("tx2 commit: %v", err)
	}
	// Parent delete MUST fail at commit time!
	if err := tx1.Commit(); err == nil {
		t.Fatalf("expected tx1 commit to fail after concurrent child insert, got nil (broken FK invariant!)")
	}
	if got := mustCountFK(t, db, "p"); got != 1 {
		t.Fatalf("p count = %d, want 1", got)
	}
	if got := mustCountFK(t, db, "c"); got != 1 {
		t.Fatalf("c count = %d, want 1", got)
	}
}

func TestForeignKeyParentUpsertOnConflictCascade(t *testing.T) {
	db, _ := openFKTestDB(t)
	mustExecFK(t, db, `CREATE TABLE p (id INTEGER PRIMARY KEY, code STRING UNIQUE)`)
	mustExecFK(t, db, `CREATE TABLE c (id INTEGER PRIMARY KEY, pcode STRING REFERENCES p(code) ON UPDATE CASCADE)`)
	mustExecFK(t, db, `INSERT INTO p (id, code) VALUES (1, 'OLD')`)
	mustExecFK(t, db, `INSERT INTO c (id, pcode) VALUES (10, 'OLD')`)

	mustExecFK(t, db, `INSERT INTO p (id, code) VALUES (1, 'NEW') ON CONFLICT (id) DO UPDATE SET code = EXCLUDED.code`)

	var got string
	if err := db.QueryRow(`SELECT pcode FROM c WHERE id = 10`).Scan(&got); err != nil {
		t.Fatal(err)
	}
	if got != "NEW" {
		t.Fatalf("c(10).pcode after parent ON CONFLICT DO UPDATE = %q, want NEW", got)
	}
}

func TestForeignKeyDiamondCascadeGraph(t *testing.T) {
	db, _ := openFKTestDB(t)
	mustExecFK(t, db, `CREATE TABLE a (id INTEGER PRIMARY KEY)`)
	mustExecFK(t, db, `CREATE TABLE b (id INTEGER PRIMARY KEY, aid INTEGER REFERENCES a(id) ON DELETE CASCADE)`)
	mustExecFK(t, db, `CREATE TABLE c (id INTEGER PRIMARY KEY, aid INTEGER REFERENCES a(id) ON DELETE CASCADE)`)
	mustExecFK(t, db, `CREATE TABLE d (id INTEGER PRIMARY KEY, bid INTEGER REFERENCES b(id) ON DELETE CASCADE, cid INTEGER REFERENCES c(id) ON DELETE CASCADE)`)

	mustExecFK(t, db, `INSERT INTO a (id) VALUES (1)`)
	mustExecFK(t, db, `INSERT INTO b (id, aid) VALUES (10, 1)`)
	mustExecFK(t, db, `INSERT INTO c (id, aid) VALUES (20, 1)`)
	mustExecFK(t, db, `INSERT INTO d (id, bid, cid) VALUES (100, 10, 20)`)

	mustExecFK(t, db, `DELETE FROM a WHERE id = 1`)
	for _, tbl := range []string{"a", "b", "c", "d"} {
		if got := mustCountFK(t, db, tbl); got != 0 {
			t.Fatalf("%s count after diamond cascade = %d, want 0", tbl, got)
		}
	}
}

func BenchmarkForeignKeyInsert(b *testing.B) {
	path := filepath.Join(b.TempDir(), "bench_fk.vdb")
	db, err := sql.Open("vibedb", path)
	if err != nil {
		b.Fatalf("sql.Open: %v", err)
	}
	defer func() { _ = db.Close() }()

	if _, err := db.Exec(`CREATE TABLE parents (id INTEGER PRIMARY KEY, label STRING)`); err != nil {
		b.Fatal(err)
	}
	if _, err := db.Exec(`CREATE TABLE children (id INTEGER PRIMARY KEY, parent_id INTEGER NOT NULL REFERENCES parents(id))`); err != nil {
		b.Fatal(err)
	}
	for batchStart := 1; batchStart <= 1000; batchStart += 50 {
		tx, err := db.Begin()
		if err != nil {
			b.Fatal(err)
		}
		for i := batchStart; i < batchStart+50 && i <= 1000; i++ {
			if _, err := tx.Exec(`INSERT INTO parents (id, label) VALUES (?, ?)`, i, fmt.Sprintf("p%d", i)); err != nil {
				b.Fatal(err)
			}
		}
		if err := tx.Commit(); err != nil {
			b.Fatal(err)
		}
	}

	stmt, err := db.Prepare(`INSERT INTO children (id, parent_id) VALUES (?, ?)`)
	if err != nil {
		b.Fatal(err)
	}
	defer func() { _ = stmt.Close() }()

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := stmt.Exec(i+1, (i%1000)+1); err != nil {
			b.Fatalf("insert %d: %v", i, err)
		}
	}
}

func TestTxDropTableRestrictsAndCascadesOnlyReferencingForeignKeys(t *testing.T) {
	db, _ := openFKTestDB(t)
	mustExecFK(t, db, `CREATE TABLE parents (id INTEGER PRIMARY KEY)`)
	mustExecFK(t, db, `CREATE TABLE owners (id INTEGER PRIMARY KEY)`)
	mustExecFK(t, db, `CREATE TABLE children (
		id INTEGER PRIMARY KEY,
		parent_id INTEGER REFERENCES parents(id),
		owner_id INTEGER REFERENCES owners(id)
	)`)

	restrict, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := restrict.Exec(`DROP TABLE parents`); !errors.Is(err, ErrDependentObjects) {
		t.Errorf("DROP TABLE without CASCADE = %v, want ErrDependentObjects", err)
	}
	if err := restrict.Rollback(); err != nil {
		t.Fatal(err)
	}

	cascade, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	defer cascade.Rollback()
	if _, err := cascade.Exec(`DROP TABLE parents CASCADE`); err != nil {
		t.Fatal(err)
	}
	if err := cascade.Commit(); err != nil {
		t.Fatal(err)
	}
	mustExecFK(t, db, `INSERT INTO children (id, parent_id) VALUES (1, 42)`)
	if _, err := db.Exec(`INSERT INTO children (id, owner_id) VALUES (2, 42)`); !errors.Is(err, ErrForeignKeyViolation) {
		t.Fatalf("unrelated foreign key after CASCADE = %v, want ErrForeignKeyViolation", err)
	}
}

// TestMemoryDropTableCascadeDropsReferencingForeignKeys drops a referenced
// table with CASCADE in a memory session: the child keeps its rows and loses
// only the constraint, and a rolled-back drop keeps both.
func TestMemoryDropTableCascadeDropsReferencingForeignKeys(t *testing.T) {
	db, err := sql.Open("vibedb", ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	db.SetMaxOpenConns(1)
	t.Cleanup(func() { _ = db.Close() })
	mustExecFK(t, db, `CREATE TABLE parent (id INTEGER PRIMARY KEY)`)
	mustExecFK(t, db, `CREATE TABLE child (id INTEGER PRIMARY KEY, parent_id INTEGER REFERENCES parent (id))`)
	mustExecFK(t, db, `INSERT INTO parent (id) VALUES (1)`)
	mustExecFK(t, db, `INSERT INTO child (id, parent_id) VALUES (10, 1)`)

	if _, err := db.Exec(`DROP TABLE parent`); !errors.Is(err, ErrDependentObjects) {
		t.Fatalf("DROP TABLE without CASCADE = %v, want ErrDependentObjects", err)
	}

	tx, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(`DROP TABLE parent CASCADE`); err != nil {
		t.Fatalf("DROP TABLE CASCADE in a transaction: %v", err)
	}
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	if got := mustCountFK(t, db, "parent"); got != 1 {
		t.Fatalf("parent rows after rollback = %d, want 1", got)
	}
	if _, err := db.Exec(`INSERT INTO child (id, parent_id) VALUES (11, 99)`); err == nil {
		t.Fatal("foreign key not enforced after a rolled-back DROP TABLE CASCADE")
	}

	mustExecFK(t, db, `DROP TABLE parent CASCADE`)
	if got := mustCountFK(t, db, "child"); got != 1 {
		t.Fatalf("child rows after DROP TABLE parent CASCADE = %d, want 1", got)
	}
	mustExecFK(t, db, `INSERT INTO child (id, parent_id) VALUES (12, 99)`)
	mustExecFK(t, db, `CREATE TABLE parent (id INTEGER PRIMARY KEY)`)
	mustExecFK(t, db, `DROP TABLE parent`)
}
