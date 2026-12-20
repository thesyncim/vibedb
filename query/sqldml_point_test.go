package query

import (
	"strings"
	"testing"
)

func TestMutationFilterPointReuse(t *testing.T) {
	var e Exec
	run := func(want int, rows ...string) {
		t.Helper()
		stmt, err := PrepareDML("DELETE FROM docs WHERE id = 1")
		if err != nil {
			t.Fatal(err)
		}
		defer stmt.Release()
		count := 0
		f, err := stmt.Filter(&e, nil, func(_, _ []byte) error { count++; return nil })
		if err != nil {
			t.Fatal(err)
		}
		for _, row := range rows {
			if err := f.Add(nil, []byte(row)); err != nil {
				t.Fatal(err)
			}
		}
		if err := f.Done(); err != nil {
			t.Fatal(err)
		}
		if count != want {
			t.Fatalf("got %d matches, want %d", count, want)
		}
	}
	const hit = `{"id":1}`
	const miss = `{"id":2}`
	run(1, hit)
	docs := e.Workspace.pointFilterDocs
	if docs == nil {
		t.Fatal("missing point scratch")
	}
	run(0, miss)
	run(1, `{"id":1,"values":[`+strings.Repeat("0,", 100)+"0]}")
	run(1, `{"id":1,"large":"`+strings.Repeat("x", 2048)+`"}`)
	run(2, hit, miss, hit)
	run(0, miss)
	if docs != e.Workspace.pointFilterDocs {
		t.Fatal("point scratch replaced")
	}
	e.Workspace.Release()
	if e.Workspace.pointFilterDocs != nil {
		t.Fatal("point scratch retained")
	}
	run(1, hit)
}
