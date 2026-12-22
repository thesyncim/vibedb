package driver

import (
	"database/sql"
	"path/filepath"
	"testing"
)

func durableStatementDB(t testing.TB, path string) *sql.DB {
	t.Helper()
	db, err := sql.Open("vibedb", path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	return db
}

const (
	beforeAuditDDL     = "CREATE FUNCTION mark_start() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN INSERT INTO marks(id) VALUES(1); RETURN NULL; END; $$"
	afterAuditDDL      = "CREATE FUNCTION mark_end() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN INSERT INTO marks(id) VALUES(2); RETURN NULL; END; $$"
	beforeAuditBinding = "CREATE TRIGGER mark_before BEFORE INSERT OR UPDATE OR DELETE ON items FOR EACH STATEMENT EXECUTE FUNCTION mark_start()"
	afterAuditBinding  = "CREATE TRIGGER mark_after AFTER INSERT OR UPDATE OR DELETE ON items FOR EACH STATEMENT EXECUTE FUNCTION mark_end()"
)

func TestTriggerDurableStatement(t *testing.T) {
	path := filepath.Join(t.TempDir(), "stmt.vdb")
	db := durableStatementDB(t, path)
	exec := func(q string) {
		t.Helper()
		if _, err := db.Exec(q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	check := func(q string, want int) {
		t.Helper()
		var n int
		if err := db.QueryRow(q).Scan(&n); err != nil || n != want {
			t.Fatalf("%s got %d err %v want %d", q, n, err, want)
		}
	}
	for _, q := range []string{
		"CREATE TABLE items(id INTEGER PRIMARY KEY,qty INTEGER)",
		"CREATE TABLE marks(id INTEGER PRIMARY KEY)",
		"CREATE TABLE history(id INTEGER PRIMARY KEY)",
		beforeAuditDDL, afterAuditDDL, beforeAuditBinding, afterAuditBinding,
		"CREATE FUNCTION record_mark() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN INSERT INTO history(id) VALUES(NEW.id); RETURN NULL; END; $$",
		"CREATE TRIGGER record_mark AFTER INSERT ON marks FOR EACH ROW EXECUTE FUNCTION record_mark()",
	} {
		exec(q)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db = durableStatementDB(t, path)
	verify := func() {
		t.Helper()
		check("SELECT count(*) FROM marks", 2)
		check("SELECT count(*) FROM history", 2)
		exec("DELETE FROM history")
		exec("DELETE FROM marks")
	}
	exec("INSERT INTO items(id,qty) VALUES(1,10),(2,20)")
	verify()
	exec("UPDATE items SET qty=3 WHERE id=9")
	verify()
	exec("DELETE FROM items WHERE id=9")
	verify()
	check("DELETE FROM items WHERE id=2 RETURNING qty", 20)
	verify()

	// A failure in the outer statement must undo both BEFORE writes.
	if _, err := db.Exec("INSERT INTO items(id,qty) VALUES(1,1)"); err == nil {
		t.Fatal("expected duplicate item")
	}
	check("SELECT count(*) FROM marks", 0)
	check("SELECT count(*) FROM history", 0)

	// Fail a nested AFTER insert inside an explicit transaction, then
	// commit the earlier statement. Only the preexisting row may survive.
	tx, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	if _, err = tx.Exec("INSERT INTO history(id) VALUES(2)"); err != nil {
		t.Fatal(err)
	}
	if _, err = tx.Exec("UPDATE items SET qty=33 WHERE id=1"); err == nil {
		t.Fatal("expected duplicate nested audit")
	}
	if err = tx.Commit(); err != nil {
		t.Fatal(err)
	}
	check("SELECT qty FROM items WHERE id=1", 10)
	check("SELECT count(*) FROM marks", 0)
	check("SELECT count(*) FROM history", 1)
}

// Keep storage and row counts fixed. Manual and triggered variants stage
// identical writes, then discard the transaction without a disk commit.
func prepareDurableRollback(b testing.TB, name string) func() {
	ctx := b.Context()
	db, err := Open(filepath.Join(b.TempDir(), "stmt.vdb"))
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { db.Close() })
	s, err := db.NewSession(ctx)
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { s.Close() })
	ddl := []string{"CREATE TABLE items(id INTEGER PRIMARY KEY,qty INTEGER)", "CREATE TABLE marks(id INTEGER PRIMARY KEY)"}
	if name == "before_after" {
		ddl = append(ddl, beforeAuditDDL, afterAuditDDL, beforeAuditBinding, afterAuditBinding)
	}
	for _, q := range ddl {
		if _, err := s.Exec(ctx, q); err != nil {
			b.Fatal(err)
		}
	}
	const batch = "INSERT INTO items(id,qty) VALUES(1,10),(2,20)"
	texts := []string{batch}
	if name == "manual" {
		texts = []string{"INSERT INTO marks(id) VALUES(1)", batch, "INSERT INTO marks(id) VALUES(2)"}
	}
	var steps []*Prepared
	for _, text := range texts {
		p, err := s.Prepare(ctx, text)
		if err != nil {
			b.Fatal(err)
		}
		b.Cleanup(func() { p.Close() })
		steps = append(steps, p)
	}
	exec := func() {
		if err := s.Begin(ctx, TxOptions{}); err != nil {
			b.Fatal(err)
		}
		for _, p := range steps {
			if _, err := p.Exec(ctx, nil); err != nil {
				b.Fatal(err)
			}
		}
		if err := s.Rollback(ctx); err != nil {
			b.Fatal(err)
		}
	}
	exec()
	return exec
}

func TestTriggerDurableStatementRollbackZeroAlloc(t *testing.T) {
	exec := prepareDurableRollback(t, "before_after")
	assertZeroAllocs(t, "durable rollback with statement audits", 1000, exec)
}

// A table without triggers pays nothing for them.
func TestNoTriggerStatementZeroAlloc(t *testing.T) {
	exec := prepareDurableRollback(t, "plain")
	assertZeroAllocs(t, "durable rollback without triggers", 1000, exec)

	ctx := t.Context()
	s := NewMemorySession()
	defer s.Close()
	for _, q := range []string{"CREATE TABLE items(id INTEGER PRIMARY KEY, qty INTEGER)", "INSERT INTO items(id, qty) VALUES (1, 10)"} {
		if _, err := s.Exec(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	for _, q := range []string{"UPDATE items SET qty = 11 WHERE id = 1", "DELETE FROM items WHERE id = 9"} {
		p, err := s.Prepare(ctx, q)
		if err != nil {
			t.Fatal(err)
		}
		defer p.Close()
		exec := func() {
			if _, err := p.Exec(ctx, nil); err != nil {
				t.Fatal(err)
			}
		}
		exec()
		assertZeroAllocs(t, q, 1000, exec)
	}
}

func BenchmarkTriggerDurableStatementRollback(b *testing.B) {
	for _, name := range []string{"plain", "manual", "before_after"} {
		b.Run(name, func(b *testing.B) {
			exec := prepareDurableRollback(b, name)
			b.ReportAllocs()
			for b.Loop() {
				exec()
			}
		})
	}
}
