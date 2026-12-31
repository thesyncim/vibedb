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

func TestTriggerLocalConflictAndMerge(t *testing.T) {
	for _, mode := range []string{"memory", "durable"} {
		t.Run(mode, func(t *testing.T) {
			var db *sql.DB
			if mode == "memory" {
				db = OpenMemory()
			} else {
				var err error
				db, err = sql.Open("vibedb", filepath.Join(t.TempDir(), "conflict_merge.vdb"))
				if err != nil {
					t.Fatal(err)
				}
			}
			defer db.Close()

			ddl := []string{
				`CREATE TABLE rates(id INTEGER PRIMARY KEY, mult INTEGER)`,
				`INSERT INTO rates(id, mult) VALUES (1, 3), (2, 2), (3, 4)`,
				`CREATE TABLE items(id INTEGER PRIMARY KEY, amount INTEGER)`,
				`CREATE TABLE gen_items(id INTEGER PRIMARY KEY, amount INTEGER, doubled INTEGER GENERATED ALWAYS AS (amount * 2) STORED)`,
				`CREATE TABLE src(id INTEGER PRIMARY KEY, amount INTEGER, op TEXT)`,
				`CREATE TABLE audit(tag TEXT, item_id INTEGER, amount INTEGER)`,
				`CREATE FUNCTION dyn_bi() RETURNS trigger LANGUAGE plpgsql AS $$ DECLARE m INT := 1; BEGIN EXECUTE 'SELECT mult FROM rates WHERE id = $1' INTO m USING NEW.id; NEW.amount := NEW.amount * m; RETURN NEW; END; $$`,
				`CREATE FUNCTION dyn_bu() RETURNS trigger LANGUAGE plpgsql AS $$ DECLARE m INT := 1; BEGIN EXECUTE 'SELECT mult FROM rates WHERE id = $1' INTO m USING NEW.id; NEW.amount := NEW.amount * m + 1; RETURN NEW; END; $$`,
				`CREATE FUNCTION dyn_bd() RETURNS trigger LANGUAGE plpgsql AS $$ DECLARE m INT := 1; BEGIN EXECUTE 'SELECT mult FROM rates WHERE id = $1' INTO m USING OLD.id; IF m <= 0 THEN RAISE EXCEPTION 'locked'; END IF; RETURN OLD; END; $$`,
				`CREATE FUNCTION log_ai() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN INSERT INTO audit(tag, item_id, amount) VALUES('ai', NEW.id, NEW.amount); RETURN NULL; END; $$`,
				`CREATE FUNCTION log_au() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN INSERT INTO audit(tag, item_id, amount) VALUES('au', NEW.id, NEW.amount); RETURN NULL; END; $$`,
				`CREATE FUNCTION log_ad() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN INSERT INTO audit(tag, item_id, amount) VALUES('ad', OLD.id, OLD.amount); RETURN NULL; END; $$`,
				`CREATE TRIGGER tr_bi BEFORE INSERT ON items FOR EACH ROW EXECUTE FUNCTION dyn_bi()`,
				`CREATE TRIGGER tr_bu BEFORE UPDATE ON items FOR EACH ROW EXECUTE FUNCTION dyn_bu()`,
				`CREATE TRIGGER tr_bd BEFORE DELETE ON items FOR EACH ROW EXECUTE FUNCTION dyn_bd()`,
				`CREATE TRIGGER tr_ai AFTER INSERT ON items FOR EACH ROW EXECUTE FUNCTION log_ai()`,
				`CREATE TRIGGER tr_au AFTER UPDATE ON items FOR EACH ROW EXECUTE FUNCTION log_au()`,
				`CREATE TRIGGER tr_ad AFTER DELETE ON items FOR EACH ROW EXECUTE FUNCTION log_ad()`,
				`CREATE TRIGGER tr_g_bd BEFORE DELETE ON gen_items FOR EACH ROW EXECUTE FUNCTION dyn_bd()`,
				`CREATE TRIGGER tr_g_au AFTER UPDATE ON gen_items FOR EACH ROW EXECUTE FUNCTION log_au()`,
			}
			for _, q := range ddl {
				if _, err := db.Exec(q); err != nil {
					t.Fatalf("%s: %v", q, err)
				}
			}

			checkInt := func(q string, want int) {
				t.Helper()
				var got int
				if err := db.QueryRow(q).Scan(&got); err != nil || got != want {
					t.Fatalf("%s: got %d want %d err %v", q, got, want, err)
				}
			}
			checkPair := func(q string, wantA, wantB int) {
				t.Helper()
				var a, b int
				if err := db.QueryRow(q).Scan(&a, &b); err != nil {
					t.Fatalf("%s: %v", q, err)
				}
				if a != wantA || b != wantB {
					t.Fatalf("%s: got (%d, %d), want (%d, %d)", q, a, b, wantA, wantB)
				}
			}

			// Dynamic BEFORE INSERT (*mult).
			if _, err := db.Exec(`INSERT INTO items(id, amount) VALUES (1, 10), (2, 20)`); err != nil {
				t.Fatal(err)
			}
			checkInt(`SELECT amount FROM items WHERE id = 1`, 30)
			checkInt(`SELECT amount FROM items WHERE id = 2`, 40)
			checkInt(`SELECT COUNT(*) FROM audit WHERE tag = 'ai' AND item_id = 1 AND amount = 30`, 1)

			// ON CONFLICT DO UPDATE fires dynamic BEFORE UPDATE (*mult + 1).
			// EXCLUDED.amount saw BEFORE INSERT (*3 => 150), then DO UPDATE BEFORE UPDATE (*3 + 1 => 451).
			if _, err := db.Exec(`INSERT INTO items(id, amount) VALUES (1, 50) ON CONFLICT (id) DO UPDATE SET amount = EXCLUDED.amount`); err != nil {
				t.Fatal(err)
			}
			checkInt(`SELECT amount FROM items WHERE id = 1`, 451)
			checkInt(`SELECT COUNT(*) FROM audit WHERE tag = 'au' AND item_id = 1 AND amount = 451`, 1)

			// MERGE exercises dynamic BEFORE INSERT (*mult), BEFORE UPDATE (*mult + 1), and BEFORE DELETE.
			if _, err := db.Exec(`INSERT INTO src(id, amount, op) VALUES (1, 7, 'u'), (2, 0, 'd'), (3, 10, 'i')`); err != nil {
				t.Fatal(err)
			}
			if _, err := db.Exec(`
				MERGE INTO items AS t USING src AS s ON t.id = s.id
				WHEN MATCHED AND s.op = 'u' THEN UPDATE SET amount = s.amount
				WHEN MATCHED AND s.op = 'd' THEN DELETE
				WHEN NOT MATCHED AND s.op = 'i' THEN INSERT (id, amount) VALUES (s.id, s.amount)
			`); err != nil {
				t.Fatal(err)
			}
			checkInt(`SELECT amount FROM items WHERE id = 1`, 22)
			checkInt(`SELECT COUNT(*) FROM items WHERE id = 2`, 0)
			checkInt(`SELECT amount FROM items WHERE id = 3`, 40)
			checkInt(`SELECT COUNT(*) FROM audit WHERE tag = 'au' AND item_id = 1 AND amount = 22`, 1)
			checkInt(`SELECT COUNT(*) FROM audit WHERE tag = 'ad' AND item_id = 2 AND amount = 40`, 1)
			checkInt(`SELECT COUNT(*) FROM audit WHERE tag = 'ai' AND item_id = 3 AND amount = 40`, 1)
			checkInt(`SELECT COUNT(*) FROM audit`, 6)

			// Generated columns + dynamic trigger runtime on ON CONFLICT DO UPDATE and MERGE.
			if _, err := db.Exec(`INSERT INTO gen_items(id, amount) VALUES (1, 10), (2, 20)`); err != nil {
				t.Fatal(err)
			}
			checkPair(`SELECT amount, doubled FROM gen_items WHERE id = 1`, 10, 20)
			if _, err := db.Exec(`INSERT INTO gen_items(id, amount) VALUES (1, 15) ON CONFLICT (id) DO UPDATE SET amount = EXCLUDED.amount`); err != nil {
				t.Fatal(err)
			}
			checkPair(`SELECT amount, doubled FROM gen_items WHERE id = 1`, 15, 30)
			if _, err := db.Exec(`
				MERGE INTO gen_items AS t USING src AS s ON t.id = s.id
				WHEN MATCHED AND s.op = 'u' THEN UPDATE SET amount = s.amount
				WHEN MATCHED AND s.op = 'd' THEN DELETE
				WHEN NOT MATCHED AND s.op = 'i' THEN INSERT (id, amount) VALUES (s.id, s.amount)
			`); err != nil {
				t.Fatal(err)
			}
			checkPair(`SELECT amount, doubled FROM gen_items WHERE id = 1`, 7, 14)
			checkInt(`SELECT COUNT(*) FROM gen_items WHERE id = 2`, 0)
			checkPair(`SELECT amount, doubled FROM gen_items WHERE id = 3`, 10, 20)
		})
	}
}
