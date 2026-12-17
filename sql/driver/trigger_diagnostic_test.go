package driver

import (
	"database/sql"
	"errors"
	"path/filepath"
	"testing"
)

// SQLERRM must own the first duplicate's text while a subsequent INSERT can
// fail with a different key. An escaping error must survive later executions.
func TestTriggerExceptionDiagnosticLifetime(t *testing.T) {
	for _, mode := range []string{"memory", "durable"} {
		t.Run(mode, func(t *testing.T) {
			var db *sql.DB
			if mode == "memory" {
				db = OpenMemory()
			} else {
				var err error
				db, err = sql.Open("vibedb", filepath.Join(t.TempDir(), "diag.vdb"))
				if err != nil {
					t.Fatal(err)
				}
			}
			defer db.Close()
			db.SetMaxOpenConns(1)
			for _, q := range []string{
				"CREATE TABLE incoming(id INTEGER PRIMARY KEY,n INTEGER)",
				"CREATE TABLE taken(id INTEGER PRIMARY KEY)",
				"CREATE TABLE messages(id INTEGER PRIMARY KEY,msg TEXT)",
				"INSERT INTO taken(id) VALUES(10),(20)",
				`CREATE FUNCTION diagnose() RETURNS trigger LANGUAGE plpgsql AS $$
 BEGIN
   BEGIN
     INSERT INTO taken(id) VALUES(NEW.n);
   EXCEPTION WHEN unique_violation THEN
     INSERT INTO messages(id,msg) VALUES(NEW.id,SQLERRM);
   END;
   RETURN NULL;
 END; $$`,
				"CREATE TRIGGER diagnose_row AFTER INSERT ON incoming FOR EACH ROW EXECUTE FUNCTION diagnose()",
			} {
				if _, err := db.Exec(q); err != nil {
					t.Fatal(q, err)
				}
			}
			stmt, err := db.Prepare("INSERT INTO incoming(id,n) VALUES(?,?)")
			if err != nil {
				t.Fatal(err)
			}
			defer stmt.Close()
			var retained error
			var first string
			for _, n := range []int{10, 20} {
				_, direct := db.Exec("INSERT INTO taken(id) VALUES(?)", n)
				if !errors.Is(direct, ErrDuplicatePrimaryKey) {
					t.Fatal(direct)
				}
				if _, err := stmt.Exec(n, n); err != nil {
					t.Fatal(err)
				}
				var msg string
				if err := db.QueryRow("SELECT msg FROM messages WHERE id=?", n).Scan(&msg); err != nil || msg != direct.Error() {
					t.Fatalf("SQLERRM %q want %q err %v", msg, direct, err)
				}
				if _, err := db.Exec("DELETE FROM incoming WHERE id=?", n); err != nil {
					t.Fatal(err)
				}
				_, err := stmt.Exec(n, n)
				if !errors.Is(err, ErrDuplicatePrimaryKey) || err.Error() != direct.Error() {
					t.Fatalf("handler error %v want %v", err, direct)
				}
				if retained == nil {
					retained, first = err, err.Error()
				}
			}
			if retained.Error() != first {
				t.Fatalf("escaped error changed from %q to %q", first, retained)
			}
		})
	}
}
