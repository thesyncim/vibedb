package driver

import (
	"errors"
	"testing"

	sqlstmt "github.com/thesyncim/vibedb/internal/stmt"
)

var nestedHistory = []string{
	"CREATE TABLE history(id INTEGER PRIMARY KEY, amount INTEGER)",
	"CREATE FUNCTION forward_audit() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN INSERT INTO history(id, amount) VALUES(NEW.id, NEW.amount); RETURN NULL; END; $$",
	"CREATE TRIGGER forward_audit AFTER INSERT ON audit FOR EACH ROW EXECUTE FUNCTION forward_audit()",
}

func TestTriggerNestedRollback(t *testing.T) {
	for _, mode := range []string{"memory", "durable"} {
		t.Run(mode, func(t *testing.T) {
			db := openActionDB(t, mode)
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
					t.Fatalf("%s: got %d want %d err %v", q, n, want, err)
				}
			}
			for _, q := range nestedHistory {
				exec(q)
			}
			exec("INSERT INTO history(id,amount) VALUES(3,77)")
			check("INSERT INTO payment(id,amount) VALUES(1,10) RETURNING amount", 11)
			check("SELECT amount FROM history WHERE id=1", 11)
			tx, err := db.Begin()
			if err != nil {
				t.Fatal(err)
			}
			defer tx.Rollback()
			if _, err = tx.Exec("INSERT INTO payment(id,amount) VALUES(4,40)"); err != nil {
				t.Fatal(err)
			}
			if _, err = tx.Exec("INSERT INTO payment(id,amount) VALUES(2,20),(3,30)"); err == nil {
				t.Fatal("expected grandchild uniqueness error")
			}
			if err = tx.Commit(); err != nil {
				t.Fatal(err)
			}
			check("SELECT count(*) FROM payment", 2)
			check("SELECT count(*) FROM audit", 2)
			check("SELECT count(*) FROM history", 3)
			check("SELECT amount FROM history WHERE id=4", 41)
			// Every trip through bump generates a fresh key. No duplicate key
			// can stop the cycle, so the nesting limit must abort all writes.
			exec("CREATE FUNCTION back_to_payment() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN INSERT INTO payment(id, amount) VALUES(NEW.amount, NEW.amount); RETURN NULL; END; $$")
			exec("CREATE TRIGGER back_to_payment AFTER INSERT ON history FOR EACH ROW EXECUTE FUNCTION back_to_payment()")
			if _, err = db.Exec("INSERT INTO payment(id,amount) VALUES(5,50)"); !errors.Is(err, sqlstmt.ErrTriggerDepth) {
				t.Fatalf("expected cycle refusal, got %v", err)
			}
			check("SELECT count(*) FROM payment", 2)
			check("SELECT count(*) FROM audit", 2)
			check("SELECT count(*) FROM history", 3)
		})
	}
}

func TestTriggerMemoryOldAndDelete(t *testing.T) {
	db := openActionDB(t, "memory")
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
			t.Fatalf("%s: got %d want %d err %v", q, n, want, err)
		}
	}
	exec("INSERT INTO payment(id,amount) VALUES(1,20),(2,30)")
	exec("CREATE TABLE edits(id INTEGER PRIMARY KEY, prev INTEGER, curr INTEGER)")
	exec("CREATE FUNCTION note_change() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN INSERT INTO edits(id, prev, curr) VALUES(OLD.id, OLD.amount, NEW.amount); RETURN NULL; END; $$")
	exec("CREATE TRIGGER note_change AFTER UPDATE ON payment FOR EACH ROW EXECUTE FUNCTION note_change()")
	exec("UPDATE payment SET amount=50 WHERE id=1")
	check("SELECT prev FROM edits WHERE id=1", 21)
	check("SELECT curr FROM edits WHERE id=1", 51)
	exec("CREATE TABLE removed(id INTEGER PRIMARY KEY, amount INTEGER)")
	exec("CREATE FUNCTION note_removed() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN INSERT INTO removed(id,amount) VALUES(OLD.id, OLD.amount); RETURN NULL; END; $$")
	exec("CREATE TRIGGER note_removed AFTER DELETE ON payment FOR EACH ROW EXECUTE FUNCTION note_removed()")
	exec("INSERT INTO removed(id,amount) VALUES(2,88)")
	if _, err := db.Exec("DELETE FROM payment"); err == nil {
		t.Fatal("expected audit conflict")
	}
	check("SELECT count(*) FROM payment", 2)
	check("SELECT count(*) FROM removed", 1)
	check("DELETE FROM payment WHERE id=1 RETURNING amount", 51)
	check("SELECT amount FROM removed WHERE id=1", 51)
	check("SELECT count(*) FROM payment", 1)
}

func BenchmarkTriggerNestedPrepared(b *testing.B) {
	ctx := b.Context()
	s := NewMemorySession()
	defer s.Close()
	for _, schema := range [][]string{actionSchema, nestedHistory} {
		for _, q := range schema {
			if _, err := s.Exec(ctx, q); err != nil {
				b.Fatal(err)
			}
		}
	}
	p, err := s.Prepare(ctx, "INSERT INTO payment(id,amount) VALUES($1,20)")
	if err != nil {
		b.Fatal(err)
	}
	defer p.Close()
	var id int64
	args := []any{&id}
	if _, err = p.Exec(ctx, args); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	for b.Loop() {
		id++
		if _, err = p.Exec(ctx, args); err != nil {
			b.Fatal(err)
		}
	}
}
