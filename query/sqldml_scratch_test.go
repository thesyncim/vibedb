package query

import (
	"testing"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
)

func TestDMLFilterScratchOwnership(t *testing.T) {
	var scratch DMLScratch
	var saved *Statement
	var e Exec
	defer e.Workspace.Release()
	for i, text := range []string{"DELETE FROM a WHERE id=1", "UPDATE b SET n=4 WHERE other=3", "DELETE FROM c WHERE id=?"} {
		tree, err := sqlast.ParseStatement(text)
		if err != nil {
			t.Fatal(err)
		}
		d, err := scratch.Prepare(text, tree, nil)
		if err != nil {
			t.Fatal(err)
		}
		if d.filter == nil || d.filter.text != text || d.filter.params != tree.Params() || scratch.filter.next != nil || saved != nil && d.filter != saved {
			t.Fatal("filter storage not exclusively reused", text)
		}
		var args []any
		if i == 2 {
			args = []any{int64(2)}
		}
		matches := 0
		f, err := d.Filter(&e, args, func(key, doc []byte) error {
			if len(key) != 1 || int(key[0]) != i {
				t.Fatalf("stale predicate %s: %s", text, doc)
			}
			matches++
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		for j, row := range []string{`{"id":1}`, `{"other":3}`, `{"id":2}`} {
			if err = f.Add([]byte{byte(j)}, []byte(row)); err != nil {
				t.Fatal(err)
			}
		}
		if err = f.Done(); err != nil || matches != 1 {
			t.Fatal(text, matches, err)
		}
		saved = d.filter
		d.Release()
		if scratch.filter.next != saved || saved.tree != nil || saved.text != "" || saved.drivingPredicate != nil {
			t.Fatal("released compiler retained bindings or discarded storage", text)
		}
	}
}
