package sql

import "testing"

func TestJoinedUpdateReturningPaths(t *testing.T) {
	var p Parser
	var stmt Statement
	const joined = "UPDATE dst d SET n=s.n+1 FROM src s WHERE d.id=s.id RETURNING d.id, s.n, s.label, d.n+s.n AS total"
	if err := p.ParseStatement(&stmt, joined); err != nil {
		t.Fatal(err)
	}
	u := stmt.Update
	if len(u.ReturningSources) != 2 || u.ReturningSources[0].Source != 1 || u.ReturningSources[0].Spec() != "n" || u.ReturningSources[1].Spec() != "label" {
		t.Fatal(u.ReturningSources)
	}
	for i, want := range []string{"/0/id", "/1", "/2"} {
		if got := u.Returning.Columns[i].Path.Spec(); got != want {
			t.Fatalf("column %d got %q want %q", i, got, want)
		}
	}
	if err := p.ParseStatement(&stmt, "UPDATE dst d SET n=s.n FROM src s WHERE d.id=s.id RETURNING d.n"); err != nil {
		t.Fatal(err)
	}
	if len(stmt.Update.ReturningSources) != 0 || stmt.Update.Returning.Columns[0].Path.Spec() != "n" {
		t.Fatal("joined state retained by parser")
	}
}
