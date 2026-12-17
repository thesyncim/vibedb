package sql

import (
	"errors"
	"testing"
)

const rowTriggerDDL = `CREATE TRIGGER validate_qty BEFORE INSERT OR UPDATE ON public.items FOR EACH ROW EXECUTE FUNCTION public.positive_qty()`

func TestTriggerGrammar(t *testing.T) {
	var parser Parser
	var stmt Statement
	for _, tt := range []struct {
		text    string
		replace bool
	}{
		{rowTriggerDDL, false},
		{`CREATE OR REPLACE TRIGGER "validate_qty" BEFORE UPDATE OR INSERT ON items FOR ROW EXECUTE PROCEDURE "positive_qty"();`, true},
	} {
		if err := parser.ParseStatement(&stmt, tt.text); err != nil {
			t.Fatal(err)
		}
		want := CreateTriggerStmt{Name: "validate_qty", Table: "items", Function: "positive_qty", Events: TriggerInsert | TriggerUpdate, Replace: tt.replace}
		if stmt.Kind != KindCreateTrigger || KindOf(tt.text) != stmt.Kind || stmt.Kind.String() != "CREATE TRIGGER" || stmt.Params() != 0 || stmt.ReturnsRows() || stmt.Table() != want.Table || *stmt.CreateTrigger != want {
			t.Fatalf("statement=%+v trigger=%+v", stmt, stmt.CreateTrigger)
		}
	}
	const drop = "DROP TRIGGER IF EXISTS validate_qty ON public.items RESTRICT;"
	if err := parser.ParseStatement(&stmt, drop); err != nil {
		t.Fatal(err)
	}
	if stmt.Kind != KindDropTrigger || KindOf(drop) != stmt.Kind || stmt.Kind.String() != "DROP TRIGGER" || stmt.Table() != "items" || stmt.Params() != 0 || stmt.ReturnsRows() || *stmt.DropTrigger != (DropTriggerStmt{Name: "validate_qty", Table: "items", IfExists: true}) {
		t.Fatalf("drop=%+v", stmt.DropTrigger)
	}
	const fn = "CREATE OR REPLACE FUNCTION public.positive_qty() RETURNS trigger LANGUAGE plpgsql AS $$BEGIN RETURN NEW; END$$;"
	if err := parser.ParseStatement(&stmt, fn); err != nil {
		t.Fatal(err)
	}
	if stmt.Kind != KindCreateFunction || stmt.CreateFunction.ReturnType != "TRIGGER" || stmt.CreateFunction.Source != "BEGIN RETURN NEW; END" || !stmt.CreateFunction.OrReplace {
		t.Fatalf("function=%+v", stmt.CreateFunction)
	}
}

func TestTriggerUnsupportedForms(t *testing.T) {
	for _, src := range []string{
		"CREATE TRIGGER t INSTEAD OF UPDATE ON items FOR EACH ROW EXECUTE FUNCTION f()",
		"CREATE TRIGGER t BEFORE TRUNCATE ON items FOR EACH ROW EXECUTE FUNCTION f()",
		"CREATE TRIGGER t BEFORE INSERT OR UPDATE OF id ON items FOR EACH ROW EXECUTE FUNCTION f()",
		"CREATE TRIGGER t BEFORE INSERT OR UPDATE ON items FOR ROW WHEN (true) EXECUTE FUNCTION f()",
		"CREATE TRIGGER t BEFORE INSERT OR UPDATE ON items FOR ROW EXECUTE FUNCTION private.f()",
		"CREATE TRIGGER t BEFORE INSERT OR UPDATE ON items FOR ROW EXECUTE FUNCTION f('arg')",
		"CREATE FUNCTION f(x int) RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN NEW; END $$",
		"CREATE FUNCTION f() RETURNS trigger LANGUAGE SQL AS $$ SELECT 1 $$",
		"CREATE FUNCTION f() RETURNS trigger LANGUAGE plpgsql SECURITY DEFINER AS $$ BEGIN RETURN NEW; END $$",
		"DROP TRIGGER t ON items CASCADE",
	} {
		_, err := ParseStatement(src)
		var unsupported *FeatureNotSupportedError
		if !errors.As(err, &unsupported) {
			t.Fatalf("%s: %v", src, err)
		}
	}
}

func BenchmarkTriggerParse(b *testing.B) {
	var parser Parser
	var stmt Statement
	if err := parser.ParseStatement(&stmt, rowTriggerDDL); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	for b.Loop() {
		if err := parser.ParseStatement(&stmt, rowTriggerDDL); err != nil {
			b.Fatal(err)
		}
	}
}

func TestTriggerTimingEvents(t *testing.T) {
	var parser Parser
	var stmt Statement
	for _, tc := range []struct {
		clause string
		after  bool
		events TriggerEvent
	}{
		{"AFTER INSERT", true, TriggerInsert},
		{"BEFORE UPDATE", false, TriggerUpdate},
		{"BEFORE DELETE", false, TriggerDelete},
		{"AFTER UPDATE OR DELETE", true, TriggerDelete | TriggerUpdate},
		{"AFTER DELETE OR INSERT OR UPDATE", true, TriggerInsert | TriggerUpdate | TriggerDelete},
		{"AFTER UPDATE OR INSERT", true, TriggerInsert | TriggerUpdate},
		{"BEFORE INSERT", false, TriggerInsert},
	} {
		if err := parser.ParseStatement(&stmt, "CREATE TRIGGER t "+tc.clause+" ON items FOR EACH ROW EXECUTE FUNCTION f()"); err != nil {
			t.Fatal(err)
		}
		if tr := stmt.CreateTrigger; tr.After != tc.after || tr.Events != tc.events {
			t.Fatalf("%s: %+v", tc.clause, tr)
		}
	}
}

func TestTriggerStatementScope(t *testing.T) {
	var parser Parser
	var stmt Statement
	for _, scope := range []string{"", "FOR EACH STATEMENT", "FOR STATEMENT", "FOR ROW", "FOR EACH ROW", ""} {
		if err := parser.ParseStatement(&stmt, "CREATE TRIGGER t AFTER INSERT ON items "+scope+" EXECUTE FUNCTION effect()"); err != nil {
			t.Fatal(scope, err)
		}
		if stmt.CreateTrigger.Statement != (scope != "FOR ROW" && scope != "FOR EACH ROW") {
			t.Fatal(scope, stmt.CreateTrigger)
		}
	}
}
