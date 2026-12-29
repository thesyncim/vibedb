package sql

import (
	"context"
	"testing"
)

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

type stubCatalog struct {
	cols map[string][]string
}

func (c stubCatalog) AppendTableColumns(_ context.Context, dst []string, table string) ([]string, error) {
	return append(dst, c.cols[table]...), nil
}

func (c stubCatalog) LookupColumn(_ context.Context, table, column string) (ColumnDeclaration, error) {
	names, ok := c.cols[table]
	if !ok {
		return ColumnUnchecked, nil
	}
	for _, n := range names {
		if n == column {
			return ColumnDeclared, nil
		}
	}
	return ColumnUndeclared, nil
}

func TestJoinedDeleteReturningAndStars(t *testing.T) {
	cat := stubCatalog{cols: map[string][]string{
		"dst": {"id", "n"},
		"src": {"id", "label"},
	}}
	var p Parser
	var stmt Statement
	ctx := context.Background()

	// DELETE ... USING ... RETURNING with source columns, expressions, aliases.
	if err := p.ParseStatementWithCatalog(ctx, &stmt,
		"DELETE FROM dst d USING src s WHERE d.id=s.id RETURNING d.id, s.label AS lbl, d.n+s.id AS total", cat); err != nil {
		t.Fatal(err)
	}
	d := stmt.Delete
	if len(d.ReturningSources) != 2 || d.ReturningSources[0].Source != 1 || d.ReturningSources[0].Spec() != "label" || d.ReturningSources[1].Spec() != "id" {
		t.Fatalf("DELETE ReturningSources = %+v", d.ReturningSources)
	}
	if d.Returning.Columns[1].Alias != "lbl" || d.Returning.Columns[2].Alias != "total" {
		t.Fatalf("aliases = %q, %q", d.Returning.Columns[1].Alias, d.Returning.Columns[2].Alias)
	}

	// DELETE ... USING ... RETURNING *
	if err := p.ParseStatementWithCatalog(ctx, &stmt,
		"DELETE FROM dst d USING src s WHERE d.id=s.id RETURNING *", cat); err != nil {
		t.Fatal(err)
	}
	if got := len(stmt.Delete.Returning.Columns); got != 4 {
		t.Fatalf("DELETE * col count = %d, want 4", got)
	}
	if len(stmt.Delete.ReturningSources) != 2 {
		t.Fatalf("DELETE * ReturningSources = %+v", stmt.Delete.ReturningSources)
	}

	// UPDATE ... FROM ... RETURNING d.*, s.*
	if err := p.ParseStatementWithCatalog(ctx, &stmt,
		"UPDATE dst d SET n=s.id FROM src s WHERE d.id=s.id RETURNING d.*, s.*", cat); err != nil {
		t.Fatal(err)
	}
	if got := len(stmt.Update.Returning.Columns); got != 4 {
		t.Fatalf("UPDATE d.*, s.* col count = %d, want 4", got)
	}
	for i, want := range []string{"/0/id", "/0/n", "/1", "/2"} {
		if got := stmt.Update.Returning.Columns[i].Path.Spec(); got != want {
			t.Fatalf("col %d = %q, want %q", i, got, want)
		}
	}

	// UPDATE ... FROM ... RETURNING s.* (source star only)
	if err := p.ParseStatementWithCatalog(ctx, &stmt,
		"UPDATE dst d SET n=s.id FROM src s WHERE d.id=s.id RETURNING s.*", cat); err != nil {
		t.Fatal(err)
	}
	if got := len(stmt.Update.Returning.Columns); got != 2 {
		t.Fatalf("UPDATE s.* col count = %d, want 2", got)
	}

	// DELETE ... USING ... RETURNING s.* (source star only)
	if err := p.ParseStatementWithCatalog(ctx, &stmt,
		"DELETE FROM dst d USING src s WHERE d.id=s.id RETURNING s.*", cat); err != nil {
		t.Fatal(err)
	}
	if got := len(stmt.Delete.Returning.Columns); got != 2 {
		t.Fatalf("DELETE s.* col count = %d, want 2", got)
	}

	// Unknown table alias in RETURNING star still fails.
	if err := p.ParseStatementWithCatalog(ctx, &stmt,
		"UPDATE dst d SET n=s.id FROM src s WHERE d.id=s.id RETURNING nope.*", cat); err == nil {
		t.Fatal("expected error for unknown alias star")
	}

	// Unknown column on USING source fails.
	if err := p.ParseStatementWithCatalog(ctx, &stmt,
		"DELETE FROM dst d USING src s WHERE d.id=s.id RETURNING s.missing", cat); err == nil {
		t.Fatal("expected error for undefined USING column")
	}
}
