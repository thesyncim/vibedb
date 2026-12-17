package driver

import (
	"database/sql"
	"path/filepath"
	"testing"

	"github.com/thesyncim/vibedb/internal/sqlfunc"
	ast "github.com/thesyncim/vibedb/sql"
)

const deleteGuardBody = "BEGIN IF OLD.amount < 0 THEN RAISE EXCEPTION 'locked'; END IF; RETURN OLD; END;"
const deleteCopyBody = "BEGIN INSERT INTO removed(id,amount) VALUES(OLD.id,OLD.amount); RETURN NULL; END;"

func TestTriggerDeleteDurable(t *testing.T) {
	path := filepath.Join(t.TempDir(), "delete.vdb")
	open := func() *sql.DB {
		db, err := sql.Open("vibedb", path)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { db.Close() })
		return db
	}
	db := open()
	exec := func(q string) {
		if _, err := db.Exec(q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	for _, q := range []string{
		"CREATE TABLE payment(id INTEGER PRIMARY KEY,amount INTEGER)",
		"CREATE TABLE removed(id INTEGER PRIMARY KEY,amount INTEGER)",
		"CREATE FUNCTION guard_del() RETURNS trigger LANGUAGE plpgsql AS $$ " + deleteGuardBody + " $$",
		"CREATE TRIGGER protect BEFORE DELETE ON payment FOR EACH ROW EXECUTE FUNCTION guard_del()",
		"CREATE FUNCTION audit_del() RETURNS trigger LANGUAGE plpgsql AS $$ " + deleteCopyBody + " $$",
		"CREATE TRIGGER copy_removed AFTER DELETE ON payment FOR EACH ROW EXECUTE FUNCTION audit_del()",
		"INSERT INTO payment(id,amount) VALUES (1,10),(2,20),(3,-1)",
	} {
		exec(q)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db = open()
	check := func(q string, want int) {
		t.Helper()
		var n int
		if err := db.QueryRow(q).Scan(&n); err != nil || n != want {
			t.Fatalf("%s: got %d err %v want %d", q, n, err, want)
		}
	}
	if _, err := db.Exec("DELETE FROM payment"); err == nil || err.Error() != "locked" {
		t.Fatalf("expected guard rejection, got %v", err)
	}
	check("SELECT count(*) FROM payment", 3)
	check("SELECT count(*) FROM removed", 0)
	exec("INSERT INTO removed(id,amount) VALUES(2,200)")
	if _, err := db.Exec("DELETE FROM payment WHERE amount > 0"); err == nil {
		t.Fatal("expected duplicate on second audit")
	}
	check("SELECT count(*) FROM payment", 3)
	check("SELECT count(*) FROM removed", 1)
	exec("DELETE FROM removed")
	tx, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	if _, err = tx.Exec("UPDATE payment SET amount=111 WHERE id=1"); err != nil {
		t.Fatal(err)
	}
	var got int
	if err = tx.QueryRow("DELETE FROM payment WHERE id=1 RETURNING amount").Scan(&got); err != nil || got != 111 {
		t.Fatal(got, err)
	}
	if err = tx.Commit(); err != nil {
		t.Fatal(err)
	}
	check("SELECT amount FROM removed WHERE id=1", 111)
	check("SELECT count(*) FROM payment", 2)
}

func TestTriggerEventEncoding(t *testing.T) {
	for mask := uint8(0); mask < 8; mask++ {
		if mask == 3 {
			continue
		}
		for _, after := range []bool{false, true} {
			tr := TriggerInfo{Name: "guard", Function: "guard_fn", Events: mask, After: after, Predicate: `"amount" < 0`, Message: "locked"}
			name, sql, err := ReplicatedTriggerCheck(tr)
			if err != nil {
				t.Fatal(mask, after, err)
			}
			got, ok, err := ParseReplicatedTriggerCheck(name, sql)
			if !ok || err != nil || got != tr {
				t.Fatal(tr, got, err)
			}
		}
	}
}

func BenchmarkTriggerDeleteGuard(b *testing.B) {
	fn, err := sqlfunc.CompileTrigger(deleteGuardBody)
	if err != nil {
		b.Fatal(err)
	}
	tr, err := BindRowTrigger(&ast.CreateTriggerStmt{Name: "protect", Table: "payment", Function: "guard_del", Events: ast.TriggerDelete}, fn, "/id", nil, false)
	if err != nil {
		b.Fatal(err)
	}
	m := &tableMeta{Triggers: []TriggerInfo{tr}}
	old := []byte(`{"id":123,"amount":42}`)
	b.ReportAllocs()
	for b.Loop() {
		if _, err := rewriteTriggerImagesInto(nil, m, nil, old, ast.TriggerDelete, 1024); err != nil {
			b.Fatal(err)
		}
	}
}
