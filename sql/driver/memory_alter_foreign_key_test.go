package driver

import (
	"errors"
	"testing"
)

// Expected outcomes were read from PostgreSQL running the same script.
func TestAlterTableAddForeignKeyMatchesFileCatalog(t *testing.T) {
	steps := []struct {
		q    string
		want error
	}{
		{"CREATE TABLE p(id INTEGER PRIMARY KEY, code TEXT UNIQUE)", nil},
		{"CREATE TABLE c(id INTEGER PRIMARY KEY, pid INTEGER, pcode TEXT, parent INTEGER)", nil},
		{"INSERT INTO p VALUES (1, 'a'), (2, 'b'), (3, 'c')", nil},
		{"INSERT INTO c VALUES (10, 1, 'a', NULL), (11, NULL, 'b', 10), (12, 2, NULL, 10), (14, NULL, 'c', NULL)", nil},
		{"ALTER TABLE c ADD FOREIGN KEY (pid) REFERENCES p(id)", nil},
		{"INSERT INTO c VALUES (13, 9, NULL, NULL)", ErrForeignKeyViolation},
		{"ALTER TABLE c ADD CONSTRAINT c_code FOREIGN KEY (pcode) REFERENCES p(code) ON DELETE CASCADE", nil},
		{"DELETE FROM p WHERE id = 3", nil},
		{"ALTER TABLE c ADD FOREIGN KEY (parent) REFERENCES c(id)", nil},
		{"DELETE FROM c WHERE id = 10", ErrForeignKeyViolation},
		{"ALTER TABLE c ADD CONSTRAINT c_code FOREIGN KEY (pid) REFERENCES p(id)", ErrConstraintExists},
		{"CREATE TABLE d(id INTEGER PRIMARY KEY, pid INTEGER)", nil},
		{"INSERT INTO d VALUES (1, 99)", nil},
		{"ALTER TABLE d ADD FOREIGN KEY (pid) REFERENCES p(id)", ErrForeignKeyViolation},
		{"INSERT INTO d VALUES (2, 98)", nil},
		{"ALTER TABLE d ADD COLUMN q INTEGER REFERENCES p(id)", nil},
		{"INSERT INTO d VALUES (3, 1, 5)", ErrForeignKeyViolation},
		{"ALTER TABLE c DROP CONSTRAINT c_pid_fkey", nil},
		{"INSERT INTO c VALUES (15, 77, NULL, NULL)", nil},
		{"DELETE FROM p WHERE id = 2", nil},
		{"ALTER TABLE c DROP CONSTRAINT c_code", nil},
		{"DELETE FROM p WHERE id = 1", nil},
	}
	for _, mode := range []string{"memory", "file"} {
		t.Run(mode, func(t *testing.T) {
			db := openParityDB(t, mode)
			for _, step := range steps {
				_, err := db.Exec(step.q)
				if step.want == nil && err != nil || step.want != nil && !errors.Is(err, step.want) {
					t.Fatalf("%s: got %v, want %v", step.q, err, step.want)
				}
			}
			ids := func(table string) string {
				t.Helper()
				var got string
				if err := db.QueryRow("SELECT string_agg(CAST(id AS TEXT), ',' ORDER BY id) FROM " + table).Scan(&got); err != nil {
					t.Fatal(err)
				}
				return got
			}
			// Deleting p 3 and p 2 cascaded c 14 and c 11 through c_code.
			// c_pid_fkey and c_code were dropped before their parents went.
			if got := ids("c"); got != "10,12,15" {
				t.Fatalf("c ids %s", got)
			}

			tx, err := db.Begin()
			if err != nil {
				t.Fatal(err)
			}
			if _, err := tx.Exec("ALTER TABLE d ADD CONSTRAINT d_r FOREIGN KEY (pid) REFERENCES c(id)"); !errors.Is(err, ErrForeignKeyViolation) {
				t.Fatalf("invalid FK inside a transaction: %v", err)
			}
			if err := tx.Rollback(); err != nil {
				t.Fatal(err)
			}
			parityExec(t, db, "DELETE FROM d WHERE pid = 99", "UPDATE d SET pid = 10")
			tx, err = db.Begin()
			if err != nil {
				t.Fatal(err)
			}
			parityExec(t, tx, "ALTER TABLE d ADD CONSTRAINT d_r FOREIGN KEY (pid) REFERENCES c(id)")
			if _, err := tx.Exec("INSERT INTO d VALUES (4, 404, NULL)"); !errors.Is(err, ErrForeignKeyViolation) {
				t.Fatalf("FK added in the transaction was not enforced: %v", err)
			}
			if err := tx.Rollback(); err != nil {
				t.Fatal(err)
			}
			parityExec(t, db, "INSERT INTO d VALUES (4, 404, NULL)", "DELETE FROM c WHERE id = 15")
			if got := ids("d"); got != "2,4" {
				t.Fatalf("d ids %s", got)
			}
		})
	}
}

// A file session's temporary tables have no foreign key enforcement, so
// declaring one is refused rather than accepted and ignored.
func TestTemporaryTableRefusesForeignKeys(t *testing.T) {
	db := openParityDB(t, "file")
	parityExec(t, db,
		"CREATE TABLE p(id INTEGER PRIMARY KEY)",
		"CREATE TEMP TABLE tc(id INTEGER PRIMARY KEY, pid INTEGER)",
	)
	for _, q := range []string{
		"CREATE TEMP TABLE tp(id INTEGER PRIMARY KEY)",
		"CREATE TEMP TABLE td(id INTEGER PRIMARY KEY, pid INTEGER REFERENCES tp(id))",
		"CREATE TEMP TABLE te(id INTEGER PRIMARY KEY, pid INTEGER, FOREIGN KEY (pid) REFERENCES p(id))",
		"ALTER TABLE tc ADD FOREIGN KEY (pid) REFERENCES p(id)",
		"ALTER TABLE tc ADD COLUMN q INTEGER REFERENCES p(id)",
	} {
		_, err := db.Exec(q)
		if q == "CREATE TEMP TABLE tp(id INTEGER PRIMARY KEY)" {
			if err != nil {
				t.Fatal(err)
			}
			continue
		}
		if !isFeatureNotSupported(err) {
			t.Fatalf("%s: got %v, want feature not supported instead of an unenforced constraint", q, err)
		}
	}
}
