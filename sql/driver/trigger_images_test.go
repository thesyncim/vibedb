package driver

import (
	"testing"

	"github.com/thesyncim/vibedb/internal/sqlfunc"
	ast "github.com/thesyncim/vibedb/sql"
)

func imageBinding(t testing.TB, body string, after bool, events ast.TriggerEvent) TriggerInfo {
	t.Helper()
	fn, err := sqlfunc.CompileTrigger(body)
	if err != nil {
		t.Fatal(err)
	}
	tr, err := BindRowTrigger(&ast.CreateTriggerStmt{Name: "change", Table: "source", Function: "change_fn", After: after, Events: events}, fn, "/id", nil, false)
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

const imageRewrite = "BEGIN NEW.n := OLD.n + NEW.n; RETURN NEW; END;"
const imageInsert = "BEGIN INSERT INTO audit (id,previous,n) VALUES (OLD.id,OLD.n,NEW.n); RETURN NULL; END;"

func TestTriggerRowImages(t *testing.T) {
	old := []byte(`{"id":1234,"n":7}`)
	doc := []byte(`{"id":1234,"n":3}`)
	m := &tableMeta{Triggers: []TriggerInfo{
		imageBinding(t, imageRewrite, false, ast.TriggerUpdate),
		imageBinding(t, "BEGIN IF NEW.n < OLD.n THEN RAISE EXCEPTION 'decreased'; END IF; RETURN NEW; END;", false, ast.TriggerUpdate),
		imageBinding(t, imageInsert, true, ast.TriggerUpdate|ast.TriggerDelete),
		imageBinding(t, "BEGIN IF OLD.n > 5 THEN RAISE EXCEPTION 'blocked'; END IF; RETURN OLD; END;", false, ast.TriggerDelete),
	}}
	got, err := rewriteTriggerImagesInto(nil, m, doc, old, ast.TriggerUpdate, 1024)
	if err != nil || string(got) != `{"id":1234,"n":10}` || string(old) != `{"id":1234,"n":7}` {
		t.Fatal(string(got), err)
	}
	if _, err = rewriteTriggerImagesInto(nil, m, nil, old, ast.TriggerDelete, 1024); err == nil || err.Error() != "blocked" {
		t.Fatalf("delete: %v", err)
	}
	var count int
	emit := func(_ *ast.Statement, _ string, args []any) error {
		count++
		if len(args) != 3 || actionNumber(args[0]) != 1234 || actionNumber(args[1]) != 7 || count == 1 && actionNumber(args[2]) != 10 || count == 2 && args[2] != nil {
			t.Fatalf("unexpected values %#v", args)
		}
		return nil
	}
	if err = fireAfterImages(m, got, old, ast.TriggerUpdate, emit); err != nil {
		t.Fatal(err)
	}
	if err = fireAfterImages(m, nil, old, ast.TriggerDelete, emit); err != nil || count != 2 {
		t.Fatal(err, count)
	}
}
func BenchmarkTriggerImages(b *testing.B) {
	old := []byte(`{"id":1234,"n":7}`)
	doc := []byte(`{"id":1234,"n":3}`)
	m := &tableMeta{Triggers: []TriggerInfo{imageBinding(b, imageRewrite, false, ast.TriggerUpdate), imageBinding(b, imageInsert, true, ast.TriggerUpdate)}}
	emit := func(_ *ast.Statement, _ string, args []any) error {
		if actionNumber(args[0]) != 1234 || actionNumber(args[1]) != 7 || actionNumber(args[2]) != 10 {
			b.Fatal(args)
		}
		return nil
	}
	dst := make([]byte, 0, 64)
	b.ReportAllocs()
	for b.Loop() {
		out, err := rewriteTriggerImagesInto(dst, m, doc, old, ast.TriggerUpdate, 1024)
		if err != nil {
			b.Fatal(err)
		}
		if err = fireAfterImages(m, out, old, ast.TriggerUpdate, emit); err != nil {
			b.Fatal(err)
		}
	}
}
