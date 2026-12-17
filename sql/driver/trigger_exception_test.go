package driver

import (
	"database/sql"
	"path/filepath"
	"testing"
)

const triggerExceptionBody = `BEGIN
 BEGIN
  INSERT INTO audit(id,n) VALUES (NEW.id,1);
  INSERT INTO audit(id,n) VALUES (0,2);
 EXCEPTION WHEN unique_violation THEN
  INSERT INTO audit(id,n) VALUES (NEW.id,3);
 END;
 RETURN NULL;
 END;`

func TestTriggerException(t *testing.T) {
	for _, mode := range []string{"memory", "file"} {
		t.Run(mode, func(t *testing.T) {
			var db *sql.DB
			if mode == "memory" {
				db = OpenMemory()
			} else {
				var e error
				db, e = sql.Open("vibedb", filepath.Join(t.TempDir(), "proc.vdb"))
				if e != nil {
					t.Fatal(e)
				}
			}
			defer db.Close()
			for _, q := range []string{
				"CREATE TABLE source(id INTEGER PRIMARY KEY,n INTEGER)",
				"CREATE TABLE audit(id INTEGER PRIMARY KEY,n INTEGER)",
				"CREATE FUNCTION recover_write() RETURNS trigger LANGUAGE plpgsql AS $$" + triggerExceptionBody + "$$",
				"CREATE TRIGGER record_change AFTER INSERT ON source FOR EACH ROW EXECUTE FUNCTION recover_write()",
				"INSERT INTO audit(id,n) VALUES(0,0)",
				"INSERT INTO source(id,n) VALUES(1,1),(2,2)",
			} {
				if _, e := db.Exec(q); e != nil {
					t.Fatalf("%s: %v", q, e)
				}
			}
			if _, err := db.Exec("INSERT INTO source(id,n) VALUES(3,3),(0,0)"); err == nil {
				t.Fatal("handler duplicate must roll back both rows")
			}
			for q, want := range map[string]int{"SELECT count(*) FROM source": 2, "SELECT count(*) FROM audit": 3, "SELECT n FROM audit WHERE id=1": 3, "SELECT n FROM audit WHERE id=2": 3} {
				var got int
				if err := db.QueryRow(q).Scan(&got); err != nil || got != want {
					t.Fatalf("%s: got %d want %d err %v", q, got, want, err)
				}
			}
		})
	}
}

// Includes transaction start, source mutation, nested audit and rollback.
func BenchmarkTriggerExceptionRollback(b *testing.B) {
	for _, name := range []string{"protected", "caught"} {
		b.Run(name, func(b *testing.B) {
			exec := prepareExceptionRollback(b, name)
			b.ReportAllocs()
			for b.Loop() {
				exec()
			}
		})
	}
}

func prepareExceptionRollback(b testing.TB, name string) func() {
	b.Helper()
	ctx := b.Context()
	db, err := Open(filepath.Join(b.TempDir(), "exception.vdb"))
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { _ = db.Close() })
	s, err := db.NewSession(ctx)
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { s.Close() })
	for _, q := range []string{
		"CREATE TABLE source(id INTEGER PRIMARY KEY,n INTEGER)",
		"CREATE TABLE audit(id INTEGER PRIMARY KEY,n INTEGER)",
		"CREATE FUNCTION recover_write() RETURNS trigger LANGUAGE plpgsql AS $$" + triggerExceptionBody + "$$",
		"CREATE TRIGGER record_change AFTER INSERT ON source FOR EACH ROW EXECUTE FUNCTION recover_write()",
	} {
		if _, err := s.Exec(ctx, q); err != nil {
			b.Fatal(q, err)
		}
	}
	if name == "caught" {
		if _, err := s.Exec(ctx, "INSERT INTO audit(id,n) VALUES(0,0)"); err != nil {
			b.Fatal(err)
		}
	}
	p, err := s.Prepare(ctx, "INSERT INTO source(id,n) VALUES(1,1)")
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { p.Close() })
	exec := func() {
		if err := s.Begin(ctx, TxOptions{}); err != nil {
			b.Fatal(err)
		}
		if _, err := p.Exec(ctx, nil); err != nil {
			b.Fatal(err)
		}
		if err := s.Rollback(ctx); err != nil {
			b.Fatal(err)
		}
	}
	exec()

	return exec
}

func TestTriggerExceptionRollbackZeroAlloc(t *testing.T) {
	exec := prepareExceptionRollback(t, "caught")
	assertZeroAllocs(t, "caught duplicate with trigger audit and rollback", 1000, exec)
}
