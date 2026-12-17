package driver

import (
	"bytes"
	"database/sql"
	"path/filepath"
	"testing"

	"github.com/thesyncim/vibedb/internal/sqlfunc"
	"github.com/thesyncim/vibedb/query"
	ast "github.com/thesyncim/vibedb/sql"
	"strconv"
)

func testActionBinding(t testing.TB, body string, after bool) TriggerInfo {
	t.Helper()
	fn, err := sqlfunc.CompileTrigger(body)
	if err != nil {
		t.Fatal(err)
	}
	tr, err := BindRowTrigger(&ast.CreateTriggerStmt{Name: "change", Table: "source", Function: "change_fn", After: after, Events: ast.TriggerInsert}, fn, "/id", nil, false)
	if err != nil {
		t.Fatal(err)
	}
	name, predicate, err := ReplicatedTriggerCheck(tr)
	if err != nil {
		t.Fatal(err)
	}
	decoded, ok, err := ParseReplicatedTriggerCheck(name, predicate)
	if err != nil || !ok || decoded != tr {
		t.Fatal(decoded, ok, err)
	}
	return tr
}

const rewriteTestBody = "BEGIN NEW.n := NEW.n + 1; RETURN NEW; END;"
const insertTestBody = "BEGIN INSERT INTO audit (id,n) VALUES (NEW.id,NEW.n); RETURN NULL; END;"

func actionNumber(arg any) int64 {
	switch p := arg.(type) {
	case *int64:
		return *p
	case *query.Number:
		n, _ := strconv.ParseInt(string(*p), 10, 64)
		return n
	}
	return 0
}

func TestTriggerActionBinding(t *testing.T) {
	m := &tableMeta{Triggers: []TriggerInfo{testActionBinding(t, rewriteTestBody, false), testActionBinding(t, insertTestBody, true)}}
	doc := []byte(`{"id":9007199254740993,"n":1}`)
	got, err := rewriteTriggerRow(m, doc, false, 1024)
	if err != nil || string(got) != `{"id":9007199254740993,"n":2}` {
		t.Fatal(string(got), err)
	}
	var count int
	emit := func(stmt *ast.Statement, text string, args []any) error {
		count++
		if stmt.Kind != ast.KindInsert || stmt.Table() != "audit" || len(args) != 2 || actionNumber(args[0]) != int64(9007199254740993) || actionNumber(args[1]) != int64(2) {
			t.Fatalf("%s %#v", text, args)
		}
		return nil
	}
	if err = fireAfterTriggers(m, got, false, emit); err != nil || count != 1 {
		t.Fatal(err, count)
	}
	if err = fireAfterTriggers(m, got, true, emit); err != nil || count != 1 {
		t.Fatal(err, count)
	}
	if out, e := rewriteTriggerRow(m, doc, true, 1024); e != nil || !bytes.Equal(out, doc) {
		t.Fatal(string(out), e)
	}
	if _, e := rewriteTriggerRow(m, doc, false, 8); e == nil {
		t.Fatal("oversized rewrite accepted")
	}
}

func BenchmarkTriggerAction(b *testing.B) {
	doc := []byte(`{"id":9007199254740993,"n":17}`)
	b.Run("rewrite", func(b *testing.B) {
		m := &tableMeta{Triggers: []TriggerInfo{testActionBinding(b, rewriteTestBody, false)}}
		dst := make([]byte, 0, 64)
		b.ReportAllocs()
		for b.Loop() {
			out, err := rewriteTriggerRowInto(dst, m, doc, false, 1024)
			if err != nil || string(out) != `{"id":9007199254740993,"n":18}` {
				b.Fatal(string(out), err)
			}
		}
	})
	b.Run("bindInsert", func(b *testing.B) {
		m := &tableMeta{Triggers: []TriggerInfo{testActionBinding(b, insertTestBody, true)}}
		emit := func(_ *ast.Statement, _ string, args []any) error {
			if actionNumber(args[0]) != int64(9007199254740993) || actionNumber(args[1]) != int64(17) {
				b.Fatal(args)
			}
			return nil
		}
		b.ReportAllocs()
		for b.Loop() {
			if err := fireAfterTriggers(m, doc, false, emit); err != nil {
				b.Fatal(err)
			}
		}
	})
}

// A validator that runs first must never be re-evaluated against the result
// of a later rewrite. An AFTER failure must undo an earlier audit INSERT.
func TestTriggerActionOrderAndRecovery(t *testing.T) {
	path := filepath.Join(t.TempDir(), "ordered.vdb")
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
		"CREATE TABLE payment(id INTEGER PRIMARY KEY, amount INTEGER)",
		"CREATE TABLE audit(id INTEGER PRIMARY KEY, amount INTEGER)",
		validateBalance, attachBalance,
		"CREATE FUNCTION negate() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN NEW.amount := 0 - NEW.amount; RETURN NEW; END; $$",
		"CREATE TRIGGER z_negate BEFORE INSERT ON payment FOR EACH ROW EXECUTE FUNCTION negate()",
		"CREATE FUNCTION copy_row() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN INSERT INTO audit(id, amount) VALUES(NEW.id,NEW.amount); RETURN NULL; END; $$",
		"CREATE TRIGGER a_copy AFTER INSERT ON payment FOR EACH ROW EXECUTE FUNCTION copy_row()",
		"CREATE TRIGGER z_reject AFTER INSERT ON payment FOR EACH ROW EXECUTE FUNCTION check_amount()",
	} {
		exec(q)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db = open()
	insert := "INSERT INTO payment(id,amount) VALUES(1234,20)"
	if _, err := db.Exec(insert); err == nil || err.Error() != "negative amount" {
		t.Fatalf("expected AFTER exception, got %v", err)
	}
	exec("DROP TRIGGER z_reject ON payment")
	exec(insert)
	for _, table := range []string{"payment", "audit"} {
		var got int
		if err := db.QueryRow("SELECT amount FROM " + table + " WHERE id=1234").Scan(&got); err != nil || got != -20 {
			t.Fatalf("%s got %d err %v", table, got, err)
		}
	}
}
