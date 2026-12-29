package query

import (
	"testing"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
)

// The query that filters by an expression below an aggregate keeps the types
// of the columns, by which the aggregate orders, adds and reports them.
func TestGroupedPredicateStageKeepsTypes(t *testing.T) {
	src := "SELECT max(t), sum(f) FROM x WHERE id + 1 > 1"
	var parser sqlast.Parser
	var tree sqlast.Statement
	if err := parser.ParseStatement(&tree, src); err != nil {
		t.Fatal(err)
	}
	want := []sqlast.SQLType{sqlast.SQLTypeTimestampTZ, sqlast.SQLTypeFloat8}
	for i := range want {
		tree.Select.Columns[i].Path.Type = want[i]
	}
	staged, err := stageGroupedScalarPredicate(src, tree.Select, nil)
	if err != nil || staged == tree.Select {
		t.Fatalf("not staged: %v", err)
	}
	for i := range want {
		if got := staged.Columns[i].Path.Type; got != want[i] {
			t.Errorf("column %d has type %v, want %v", i, got, want[i])
		}
	}
}
