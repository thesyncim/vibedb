package sql

import "testing"

func TestTableNameCaseFolding(t *testing.T) {
	t.Run("unquoted ddl and dml fold to lowercase", func(t *testing.T) {
		stmt, err := ParseStatement(`CREATE TABLE BOOLTBL3 (d text, b bool, o int)`)
		if err != nil {
			t.Fatal(err)
		}
		if stmt.CreateTable.Table != "booltbl3" {
			t.Fatalf("CREATE TABLE = %q, want %q", stmt.CreateTable.Table, "booltbl3")
		}
		stmt, err = ParseStatement(`INSERT INTO BOOLTBL3 (d, b, o) VALUES ('true', true, 1)`)
		if err != nil {
			t.Fatal(err)
		}
		if stmt.Insert.Table != "booltbl3" {
			t.Fatalf("INSERT INTO = %q, want %q", stmt.Insert.Table, "booltbl3")
		}
		stmt, err = ParseStatement(`DROP TABLE BOOLTBL4`)
		if err != nil {
			t.Fatal(err)
		}
		if stmt.DropTable.Table != "booltbl4" {
			t.Fatalf("DROP TABLE = %q, want %q", stmt.DropTable.Table, "booltbl4")
		}
	})

	t.Run("from folds table name and preserves default alias", func(t *testing.T) {
		sel, err := Parse(`SELECT BOOLTBL1.* FROM BOOLTBL1`)
		if err != nil {
			t.Fatal(err)
		}
		if got := sel.From[0]; got.Name != "booltbl1" || got.Alias != "BOOLTBL1" {
			t.Fatalf("FROM ref = (%q, %q), want (%q, %q)", got.Name, got.Alias, "booltbl1", "BOOLTBL1")
		}
	})

	t.Run("quoted identifiers preserve case", func(t *testing.T) {
		stmt, err := ParseStatement(`CREATE TABLE "BOOLTBL3" (d text)`)
		if err != nil {
			t.Fatal(err)
		}
		if stmt.CreateTable.Table != "BOOLTBL3" {
			t.Fatalf("quoted CREATE TABLE = %q, want %q", stmt.CreateTable.Table, "BOOLTBL3")
		}
		sel, err := Parse(`SELECT * FROM "BOOLTBL3"`)
		if err != nil {
			t.Fatal(err)
		}
		if sel.From[0].Name != "BOOLTBL3" {
			t.Fatalf("quoted FROM = %q, want %q", sel.From[0].Name, "BOOLTBL3")
		}
	})

	t.Run("qualified public and pg_temp follow identifier quoting", func(t *testing.T) {
		cases := []struct {
			query string
			want  string
		}{
			{`SELECT * FROM public.BOOLTBL3`, "booltbl3"},
			{`SELECT * FROM public."BOOLTBL3"`, "BOOLTBL3"},
			{`SELECT * FROM pg_temp.BOOLTBL3`, "pg_temp.booltbl3"},
			{`SELECT * FROM pg_temp."BOOLTBL3"`, "pg_temp.BOOLTBL3"},
		}
		for _, tc := range cases {
			sel, err := Parse(tc.query)
			if err != nil {
				t.Fatalf("%s: %v", tc.query, err)
			}
			if sel.From[0].Name != tc.want {
				t.Fatalf("%s: got %q, want %q", tc.query, sel.From[0].Name, tc.want)
			}
		}
	})

	t.Run("mixed-case cte reference stays bound", func(t *testing.T) {
		sel, err := Parse(`WITH Foo AS (SELECT 1 AS x) SELECT x FROM Foo`)
		if err != nil {
			t.Fatal(err)
		}
		if got := sel.From[0]; got.Kind != RelationCTE || got.Name != "Foo" {
			t.Fatalf("CTE ref = (kind=%v, name=%q), want (CTE, %q)", got.Kind, got.Name, "Foo")
		}
	})
}
