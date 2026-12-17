package driver

import (
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/internal/sqlfunc"
	ast "github.com/thesyncim/vibedb/sql"
)

func TestTransitionQueryBinding(t *testing.T) {
	const body = "BEGIN INSERT INTO delta(id,n) SELECT n.id,COUNT(o.id) FROM added n LEFT JOIN gone o ON n.id=o.id AND n.qty>o.qty GROUP BY n.id HAVING COUNT(*)>0; RETURN NULL; END;"
	fn, err := sqlfunc.CompileTrigger(body)
	if err != nil {
		t.Fatal(err)
	}
	binding := ast.CreateTriggerStmt{Name: "audit", Function: "summarize", Table: "source_rows", Events: ast.TriggerUpdate, After: true, Statement: true, OldTable: "gone", NewTable: "added"}
	tr, err := BindRowTrigger(&binding, fn, "/id", nil, false)
	if err != nil {
		t.Fatal(err)
	}
	name, predicate, err := ReplicatedTriggerCheck(tr)
	if err != nil {
		t.Fatal(err)
	}
	if got, known, err := ParseReplicatedTriggerCheck(name, predicate); err != nil || !known || got != tr {
		t.Fatalf("round trip: %+v %v %v", got, known, err)
	}
	for _, src := range []string{"gone", "added"} {
		invalid := tr
		image := "old"
		if src == "added" {
			image = "new"
		}
		invalid.Body = strings.Replace(tr.Body, "\""+image+"\"", "\"third_party\"", 1)
		if invalid.Body == tr.Body {
			t.Fatal(tr.Body)
		}
		if _, _, err := ReplicatedTriggerCheck(invalid); err == nil {
			t.Fatal("accepted substituted relation", invalid.Body)
		}
	}
	binding.OldTable = "different"
	if _, err := BindRowTrigger(&binding, fn, "/id", nil, false); err == nil {
		t.Fatal("accepted an unbound transition alias")
	}
	tr.Events = uint8(ast.TriggerInsert)
	if _, _, err := ReplicatedTriggerCheck(tr); err == nil {
		t.Fatal("accepted two transition images for INSERT")
	}
}

func TestTransitionQueryDigest(t *testing.T) {
	tr := TriggerInfo{Name: "rollup", Function: "summarize", Body: strings.Repeat("x", 257), Statement: true, After: true, Transition: true, Events: uint8(ast.TriggerUpdate)}
	m := &tableMeta{Triggers: []TriggerInfo{tr}}
	h := relationDigestPool.Get().(*relationDigestScratch)
	h.writeName("vibedb/sql/trigger-schema/v1")
	base := replicatedSchemaDigest(m.Schema)
	_, _ = h.Write(base[:])
	for _, v := range []string{tr.Name, tr.Function, tr.Predicate, tr.Message, tr.options()} {
		h.writeName(v)
	}
	want := h.finish()
	assertZeroAllocs(t, "trigger schema digest", 500, func() {
		if replicatedTableDigest(m) != want {
			t.Fatal("changed digest")
		}
	})
}
