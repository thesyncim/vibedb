package driver

import (
	"context"
	stdsql "database/sql"
	"errors"
	"path/filepath"
	"testing"
)

// A file session binds triggers to its temporary tables. The temporary
// table shadows the durable one of the same name, a failed action undoes
// the temporary rows with the durable writes, and the trigger function
// cannot be dropped while the trigger depends on it. PostgreSQL 16 gives
// the same results and SQLSTATEs.
func TestTemporaryTableTriggersInFileSession(t *testing.T) {
	ctx := context.Background()
	db, err := stdsql.Open("vibedb", filepath.Join(t.TempDir(), "temp-triggers.vdb"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	session, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer session.Close()
	other, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer other.Close()
	exec := func(c *stdsql.Conn, q string) error {
		_, err := c.ExecContext(ctx, q)
		return err
	}
	must := func(c *stdsql.Conn, q string) {
		t.Helper()
		if err := exec(c, q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	ids := func(c *stdsql.Conn, table string) []int64 {
		t.Helper()
		rows, err := c.QueryContext(ctx, "SELECT id FROM "+table+" ORDER BY id")
		if err != nil {
			t.Fatal(err)
		}
		defer rows.Close()
		var out []int64
		for rows.Next() {
			var id int64
			if err := rows.Scan(&id); err != nil {
				t.Fatal(err)
			}
			out = append(out, id)
		}
		if err := rows.Err(); err != nil {
			t.Fatal(err)
		}
		return out
	}
	want := func(c *stdsql.Conn, table string, expected ...int64) {
		t.Helper()
		got := ids(c, table)
		if len(got) != len(expected) {
			t.Fatalf("%s = %v, want %v", table, got, expected)
		}
		for i := range got {
			if got[i] != expected[i] {
				t.Fatalf("%s = %v, want %v", table, got, expected)
			}
		}
	}
	sqlState := func(err error) string {
		var coded interface{ SQLState() string }
		if errors.As(err, &coded) {
			return coded.SQLState()
		}
		return ""
	}

	must(session, "CREATE TABLE audit(id INT PRIMARY KEY)")
	must(session, "CREATE FUNCTION log_it() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN INSERT INTO audit(id) VALUES(NEW.id); RETURN NULL; END; $$")
	must(session, "CREATE TABLE acct(id INT PRIMARY KEY)")
	must(session, "CREATE TEMP TABLE acct(id INT PRIMARY KEY)")
	must(session, "CREATE TRIGGER log_it AFTER INSERT ON acct FOR EACH ROW EXECUTE FUNCTION log_it()")
	must(session, "INSERT INTO acct VALUES (1)")
	must(other, "INSERT INTO acct VALUES (2)")
	want(session, "audit", 1)
	want(other, "acct", 2)

	if err := exec(session, "DROP FUNCTION log_it()"); sqlState(err) != "2BP01" {
		t.Fatalf("DROP FUNCTION with a dependent temporary trigger: %v, want 2BP01", err)
	}
	must(session, "INSERT INTO audit VALUES (3)")
	if err := exec(session, "INSERT INTO acct VALUES (3)"); !errors.Is(err, ErrDuplicatePrimaryKey) {
		t.Fatalf("INSERT whose trigger fails: %v, want 23505", err)
	}
	want(session, "acct", 1)
	want(session, "audit", 1, 3)

	// A rolled-back transaction undoes the temporary row and its audit row.
	tx, err := session.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.ExecContext(ctx, "INSERT INTO acct VALUES (4)"); err != nil {
		t.Fatal(err)
	}
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	want(session, "acct", 1)
	want(session, "audit", 1, 3)

	must(session, "DROP TABLE acct")
	must(session, "DROP FUNCTION log_it()")
}
