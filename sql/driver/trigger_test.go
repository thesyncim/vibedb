package driver

import (
	"database/sql"
	"errors"
	"github.com/thesyncim/vibedb/query"
	"path/filepath"
	"testing"
)

const validateBalance = "CREATE FUNCTION check_amount() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN IF NEW.amount < 0 THEN RAISE EXCEPTION 'negative amount'; END IF; RETURN NEW; END; $$"
const attachBalance = "CREATE TRIGGER amount_guard BEFORE INSERT OR UPDATE ON payment FOR EACH ROW EXECUTE FUNCTION check_amount()"

func TestTriggerRowValidation(t *testing.T) {
	for _, mode := range []string{"memory", "durable"} {
		t.Run(mode, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "trigger.vdb")
			open := func() *sql.DB {
				if mode == "memory" {
					return OpenMemory()
				}
				db, err := sql.Open("vibedb", path)
				if err != nil {
					t.Fatal(err)
				}
				return db
			}
			db := open()
			defer func() { db.Close() }()
			exec := func(q string) {
				if _, err := db.Exec(q); err != nil {
					t.Fatalf("%s: %v", q, err)
				}
			}
			rejected := func(q string) {
				_, err := db.Exec(q)
				var state interface{ SQLState() string }
				if !errors.As(err, &state) || state.SQLState() != "P0001" || err.Error() != "negative amount" {
					t.Fatalf("%s: %v", q, err)
				}
			}
			exec("CREATE TABLE payment (id INTEGER PRIMARY KEY, amount INTEGER)")
			exec("INSERT INTO payment (id,amount) VALUES (1,5)")
			exec(validateBalance)
			exec(attachBalance)
			rejected("INSERT INTO payment (id,amount) VALUES (2,1),(3,-1)")
			rejected("UPDATE payment SET amount=-10 WHERE id=1")
			if _, err := db.Exec(`UPDATE payment SET "$doc"=? WHERE id=1`, []byte(`{"id":1,"amount":-20}`)); err == nil || err.Error() != "negative amount" {
				t.Fatalf("whole-row replacement: %v", err)
			}
			exec("INSERT INTO payment (id,amount) VALUES (2,NULL)")
			if mode == "durable" {
				if err := db.Close(); err != nil {
					t.Fatal(err)
				}
				db = open()
			}
			rejected("INSERT INTO payment (id,amount) VALUES (3,-2)")
			for _, q := range []string{"DROP FUNCTION check_amount()", "ALTER TABLE payment DROP COLUMN amount", attachBalance} {
				if _, err := db.Exec(q); err == nil {
					t.Fatalf("expected rejection of %s", q)
				}
			}
			tx, err := db.Begin()
			if err != nil {
				t.Fatal(err)
			}
			if _, err = tx.Exec("INSERT INTO payment (id,amount) VALUES (4,-1)"); err == nil {
				t.Fatal("transaction bypassed trigger")
			}
			if err = tx.Rollback(); err != nil {
				t.Fatal(err)
			}
			var n int
			if err := db.QueryRow("SELECT amount FROM payment WHERE id=1").Scan(&n); err != nil || n != 5 {
				t.Fatalf("value %d %v", n, err)
			}
			exec("DROP TRIGGER amount_guard ON payment")
			exec("DROP FUNCTION check_amount()")
			exec("UPDATE payment SET amount=-10 WHERE id=1")
		})
	}
}

func BenchmarkTriggerValidator(b *testing.B) {
	for _, mode := range []string{"none", "check", "trigger"} {
		b.Run(mode, func(b *testing.B) {
			m := &tableMeta{}
			switch mode {
			case "check":
				m.Checks = []string{"amount >= 0"}
			case "trigger":
				m.Triggers = []triggerMeta{{Predicate: `"amount" < 0`, Message: "negative amount"}}
			}
			doc := []byte(`{"id":1,"amount":42}`)
			if err := validateCheckConstraints(m, doc, query.Clock{}); err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if err := validateCheckConstraints(m, doc, query.Clock{}); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func TestTriggerRejectsWriterStagedBeforeBinding(t *testing.T) {
	db, err := sql.Open("vibedb", filepath.Join(t.TempDir(), "staged.vdb"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for _, q := range []string{"CREATE TABLE payment (id INTEGER PRIMARY KEY, amount INTEGER)", "INSERT INTO payment (id,amount) VALUES (1,5)", validateBalance} {
		if _, err := db.Exec(q); err != nil {
			t.Fatal(err)
		}
	}
	tx, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	if _, err := tx.Exec("INSERT INTO payment (id,amount) VALUES (2,-1)"); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(attachBalance); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(); !errors.Is(err, ErrTransactionConflict) {
		t.Fatalf("stale transaction commit = %v", err)
	}
	if _, err := db.Exec("INSERT INTO payment (id,amount) VALUES (2,1)"); err != nil {
		t.Fatal(err)
	}
}
