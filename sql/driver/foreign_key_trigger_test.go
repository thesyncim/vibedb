package driver

import (
	"testing"
)

var cascadeSetup = []string{
	"CREATE TABLE p (id INTEGER PRIMARY KEY, code INTEGER UNIQUE)",
	"CREATE TABLE child (id INTEGER PRIMARY KEY, code INTEGER REFERENCES p(code) ON UPDATE CASCADE ON DELETE CASCADE, amount INTEGER)",
	"CREATE TABLE removed (id INTEGER PRIMARY KEY, amount INTEGER)",
	"CREATE TABLE changed (id INTEGER PRIMARY KEY, amount INTEGER)",
	"INSERT INTO p (id,code) VALUES (1,10)",
	"INSERT INTO child(id,code,amount) VALUES (2,10,5),(3,10,6)",
	"CREATE FUNCTION reprice() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN NEW.amount := OLD.amount + 1; RETURN NEW; END; $$",
	"CREATE TRIGGER reprice BEFORE UPDATE ON child FOR EACH ROW EXECUTE FUNCTION reprice()",
	"CREATE FUNCTION log_price() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN INSERT INTO changed(id,amount) VALUES (NEW.id,NEW.amount); RETURN NULL; END; $$",
	"CREATE TRIGGER log_price AFTER UPDATE ON child FOR EACH ROW EXECUTE FUNCTION log_price()",
	"CREATE FUNCTION log_remove() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN INSERT INTO removed(id,amount) VALUES (OLD.id,OLD.amount); RETURN NULL; END; $$",
	"CREATE TRIGGER log_remove AFTER DELETE ON child FOR EACH ROW EXECUTE FUNCTION log_remove()",
}

func TestTriggerCascade(t *testing.T) {
	for _, mode := range []string{"memory", "durable"} {
		t.Run(mode, func(t *testing.T) {
			db, _ := openFKTestDB(t)
			if mode == "memory" {
				db = OpenMemory()
				defer db.Close()
			}
			for _, q := range cascadeSetup {
				mustExecFK(t, db, q)
			}
			check := func(q string, want int) {
				t.Helper()
				var n int
				if err := db.QueryRow(q).Scan(&n); err != nil || n != want {
					t.Fatalf("%s got %d want %d err %v", q, n, want, err)
				}
			}
			mustExecFK(t, db, "CREATE FUNCTION once_each() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN INSERT INTO changed(id,amount) VALUES (10,100); RETURN NULL; END; $$")
			mustExecFK(t, db, "CREATE TRIGGER once_each AFTER UPDATE ON child FOR EACH STATEMENT EXECUTE FUNCTION once_each()")
			mustExecFK(t, db, "UPDATE p SET code=20 WHERE id=1")
			check("SELECT count(*) FROM changed", 3)
			if _, err := db.Exec("UPDATE p SET code=30 WHERE id=1"); err == nil {
				t.Fatal("missing cascade update conflict")
			}
			check("SELECT code FROM p WHERE id=1", 20)
			check("SELECT code FROM child WHERE id=2", 20)
			check("SELECT amount FROM child WHERE id=2", 6)
			check("SELECT amount FROM changed WHERE id=3", 7)
			mustExecFK(t, db, "INSERT INTO removed(id,amount) VALUES(3,100)")
			const del = "DELETE FROM p WHERE id=1"
			if _, err := db.Exec(del); err == nil {
				t.Fatal("missing audit conflict")
			}
			check("SELECT count(*) FROM removed", 1)
			check("SELECT count(*) FROM child", 2)
			check("SELECT count(*) FROM p", 1)
			tx, err := db.Begin()
			if err != nil {
				t.Fatal(err)
			}
			defer tx.Rollback()
			if _, err = tx.Exec(del); err == nil {
				t.Fatal("missing transaction audit conflict")
			}
			if err = tx.Commit(); err != nil {
				t.Fatal(err)
			}
			check("SELECT count(*) FROM removed", 1)
			check("SELECT count(*) FROM child", 2)
			check("SELECT count(*) FROM p", 1)
			mustExecFK(t, db, "DELETE FROM removed WHERE id=3")
			mustExecFK(t, db, del)
			check("SELECT amount FROM removed WHERE id=2", 6)
			check("SELECT count(*) FROM child", 0)
		})
	}
}

func BenchmarkTriggerCascade(b *testing.B) {
	for _, tc := range []struct {
		name string
		n    int
	}{{"plain", 6}, {"rewrite", 8}, {"audit", 10}} {
		b.Run(tc.name, func(b *testing.B) {
			ctx := b.Context()
			s := NewMemorySession()
			defer s.Close()
			for _, q := range cascadeSetup[:tc.n] {
				if _, err := s.Exec(ctx, q); err != nil {
					b.Fatal(err)
				}
			}
			update, err := s.Prepare(ctx, "UPDATE p SET code=$1 WHERE id=1")
			if err != nil {
				b.Fatal(err)
			}
			defer update.Close()
			clearAudit, err := s.Prepare(ctx, "DELETE FROM changed")
			if err != nil {
				b.Fatal(err)
			}
			defer clearAudit.Close()
			args := []any{int64(20)}
			b.ReportAllocs()
			for b.Loop() {
				if _, err = update.Exec(ctx, args); err != nil {
					b.Fatal(err)
				}
				if _, err = clearAudit.Exec(ctx, nil); err != nil {
					b.Fatal(err)
				}
				args[0] = int64(30) - args[0].(int64)
			}
		})
	}
}

// A nested audit can fail after earlier child writes have succeeded. Neither
// the append marks nor the reusable plan may leak state to the next call.
func TestTriggerCascadePreparedRetry(t *testing.T) {
	db := OpenMemory()
	defer db.Close()
	for _, q := range cascadeSetup[:10] {
		mustExecFK(t, db, q)
	}
	for _, q := range []string{
		"CREATE TABLE stamps(id INTEGER PRIMARY KEY)",
		"CREATE FUNCTION stamp() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN INSERT INTO stamps(id) VALUES(NEW.id); RETURN NULL; END; $$",
		"CREATE TRIGGER stamp AFTER INSERT ON changed FOR EACH ROW EXECUTE FUNCTION stamp()",
		"INSERT INTO stamps(id) VALUES(2)",
		"INSERT INTO p(id,code) VALUES(4,40)",
	} {
		mustExecFK(t, db, q)
	}
	stmt, err := db.Prepare("UPDATE p SET code=$1 WHERE id=1")
	if err != nil {
		t.Fatal(err)
	}
	defer stmt.Close()
	check := func(q string, want int) {
		t.Helper()
		var got int
		if err := db.QueryRow(q).Scan(&got); err != nil || got != want {
			t.Fatalf("%s got %d want %d err %v", q, got, want, err)
		}
	}
	for _, code := range []int{20, 40, 30} {
		if _, err := stmt.Exec(code); err == nil {
			t.Fatalf("expected conflict updating to %d", code)
		}
		check("SELECT count(*) FROM changed", 0)
		check("SELECT count(*) FROM stamps", 1)
		check("SELECT code FROM p WHERE id=1", 10)
		check("SELECT amount FROM child WHERE id=3", 6)
	}
	mustExecFK(t, db, "DELETE FROM stamps")
	if _, err := stmt.Exec(20); err != nil {
		t.Fatal(err)
	}
	check("SELECT count(*) FROM stamps", 2)
	check("SELECT code FROM child WHERE id=3", 20)
	check("SELECT amount FROM changed WHERE id=3", 7)
}

func TestTriggerCascadeZeroAlloc(t *testing.T) {
	ctx := t.Context()
	s := NewMemorySession()
	defer s.Close()
	for _, q := range cascadeSetup[:10] {
		if _, err := s.Exec(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	update, err := s.Prepare(ctx, "UPDATE p SET code=$1 WHERE id=1")
	if err != nil {
		t.Fatal(err)
	}
	defer update.Close()
	clearAudit, err := s.Prepare(ctx, "DELETE FROM changed")
	if err != nil {
		t.Fatal(err)
	}
	defer clearAudit.Close()
	args := []any{int64(20)}
	exec := func() {
		if _, err := update.Exec(ctx, args); err != nil {
			t.Fatal(err)
		}
		if _, err := clearAudit.Exec(ctx, nil); err != nil {
			t.Fatal(err)
		}
		args[0] = int64(30) - args[0].(int64)
	}
	// Warm both child orders and the nested prepared statements.
	exec()
	exec()
	assertZeroAllocs(t, "point cascade with two child rewrites and audits", 1000, exec)
}

func TestTriggerCascadePageRollback(t *testing.T) {
	db := OpenMemory()
	defer db.Close()
	for _, q := range cascadeSetup[:10] {
		mustExecFK(t, db, q)
	}
	mustExecFK(t, db, "UPDATE p SET code=20 WHERE id=1")
	tx, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	for _, q := range []string{"DELETE FROM changed", "UPDATE p SET code=30 WHERE id=1"} {
		if _, err := tx.Exec(q); err != nil {
			t.Fatal(err)
		}
	}
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	for q, want := range map[string]int{
		"SELECT code FROM p WHERE id=1":         20,
		"SELECT code FROM child WHERE id=2":     20,
		"SELECT amount FROM child WHERE id=3":   7,
		"SELECT amount FROM changed WHERE id=2": 6,
	} {
		var n int
		if err := db.QueryRow(q).Scan(&n); err != nil || n != want {
			t.Fatalf("%s got %d want %d err %v", q, n, want, err)
		}
	}
}
