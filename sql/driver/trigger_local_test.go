package driver

import (
	"database/sql"
	"path/filepath"
	"testing"
)

var actionSchema = []string{
	"CREATE TABLE payment(id INTEGER PRIMARY KEY, amount INTEGER)",
	"CREATE TABLE audit(id INTEGER PRIMARY KEY, amount INTEGER)",
	"CREATE FUNCTION bump() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN NEW.amount := NEW.amount + 1; RETURN NEW; END; $$",
	"CREATE TRIGGER bump BEFORE INSERT OR UPDATE ON payment FOR EACH ROW EXECUTE FUNCTION bump()",
	"CREATE FUNCTION record_payment() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN INSERT INTO audit(id, amount) VALUES(NEW.id, NEW.amount); RETURN NULL; END; $$",
	"CREATE TRIGGER record_payment AFTER INSERT ON payment FOR EACH ROW EXECUTE FUNCTION record_payment()",
}

func openActionDB(t testing.TB, mode string) *sql.DB {
	t.Helper()
	var db *sql.DB
	if mode == "memory" {
		db = OpenMemory()
	} else {
		var err error
		db, err = sql.Open("vibedb", filepath.Join(t.TempDir(), "action.vdb"))
		if err != nil {
			t.Fatal(err)
		}
	}
	t.Cleanup(func() { db.Close() })
	for _, q := range actionSchema {
		if _, err := db.Exec(q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	return db
}

func TestTriggerLocalEffects(t *testing.T) {
	for _, mode := range []string{"memory", "durable"} {
		t.Run(mode, func(t *testing.T) {
			db := openActionDB(t, mode)
			check := func(q string, want int) {
				t.Helper()
				var got int
				if err := db.QueryRow(q).Scan(&got); err != nil || got != want {
					t.Fatalf("%s got %d want %d err %v", q, got, want, err)
				}
			}
			check("INSERT INTO payment(id,amount) VALUES(1,10) RETURNING amount", 11)
			check("SELECT amount FROM audit WHERE id=1", 11)
			check("UPDATE payment SET amount=20 WHERE id=1 RETURNING amount", 21)
			check("SELECT amount FROM audit WHERE id=1", 11)
			if _, err := db.Exec("INSERT INTO audit(id,amount) VALUES(3,5)"); err != nil {
				t.Fatal(err)
			}
			const batch = "INSERT INTO payment(id,amount) VALUES(2,20),(3,30)"
			if _, err := db.Exec(batch); err == nil {
				t.Fatal("expected side effect conflict")
			}
			check("SELECT count(*) FROM payment", 1)
			check("SELECT count(*) FROM audit", 2)
			tx, err := db.Begin()
			if err != nil {
				t.Fatal(err)
			}
			defer tx.Rollback()
			if _, err = tx.Exec("INSERT INTO payment(id,amount) VALUES(4,40)"); err != nil {
				t.Fatal(err)
			}
			if _, err = tx.Exec(batch); err == nil {
				t.Fatal("expected side effect conflict")
			}
			if err = tx.Commit(); err != nil {
				t.Fatal(err)
			}
			check("SELECT count(*) FROM payment", 2)
			check("SELECT count(*) FROM audit", 3)
			check("SELECT amount FROM audit WHERE id=4", 41)
			if _, err := db.Exec("CREATE TRIGGER record_changes AFTER UPDATE ON payment FOR EACH ROW EXECUTE FUNCTION record_payment()"); err != nil {
				t.Fatal(err)
			}
			if _, err := db.Exec("UPDATE payment SET amount=30 WHERE id=1"); err == nil {
				t.Fatal("expected conflicting update audit")
			}
			check("SELECT amount FROM payment WHERE id=1", 21)
			check("SELECT amount FROM audit WHERE id=1", 11)

		})
	}
}

func BenchmarkTriggerPreparedInsert(b *testing.B) {
	for _, tc := range []struct {
		name string
		n    int
	}{{"plain", 2}, {"rewrite", 4}, {"rewrite_audit", 6}} {
		b.Run(tc.name, func(b *testing.B) {
			ctx := b.Context()
			s := NewMemorySession()
			defer s.Close()
			for _, q := range actionSchema[:tc.n] {
				if _, err := s.Exec(ctx, q); err != nil {
					b.Fatal(err)
				}
			}
			p, err := s.Prepare(ctx, "INSERT INTO payment(id,amount) VALUES($1,20)")
			if err != nil {
				b.Fatal(err)
			}
			defer p.Close()
			var n int64
			args := []any{&n}
			if _, err = p.Exec(ctx, args); err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			for b.Loop() {
				n++
				if _, err := p.Exec(ctx, args); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
