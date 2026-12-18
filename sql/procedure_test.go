package sql

import "testing"

func TestProcedureGrammar(t *testing.T) {
	for src, k := range map[string]Kind{
		"CREATE PROCEDURE p(IN v INTEGER) LANGUAGE sql AS $$ DELETE FROM t WHERE k=$1; $$": KindCreateProcedure,
		"CREATE OR REPLACE PROCEDURE public.p() AS 'BEGIN RETURN; END;' LANGUAGE plpgsql":  KindCreateProcedure,
		"CALL public.p(?, NULL, -12, 'a;?')":                                               KindCall,
		"DROP PROCEDURE IF EXISTS public.p(INTEGER, TEXT)":                                 KindDropProcedure,
	} {
		if KindOf(src) != k {
			t.Errorf("%s classified %v", src, KindOf(src))
		}
		st, err := ParseStatement(src)
		if err != nil || st.Kind != k {
			t.Fatalf("%s: %v %v", src, st, err)
		}
		if st.Kind == KindCall && (st.Params() != 1 || st.Call.Args[2].Text != "-12") {
			t.Fatalf("bad CALL %#v", st.Call)
		}
	}
	for _, src := range []string{"CALL p(1); DROP TABLE t", "CREATE PROCEDURE p(OUT v INT) LANGUAGE sql AS 'DELETE FROM t'", "CREATE PROCEDURE p() RETURNS INTEGER LANGUAGE sql AS 'DELETE FROM t'", "CALL p(1,)"} {
		if _, err := ParseStatement(src); err == nil {
			t.Errorf("accepted %q", src)
		}
	}
}

func TestProcedureOutputGrammar(t *testing.T) {
	st, err := ParseStatement("CREATE PROCEDURE p(IN v INTEGER, inout n BIGINT, OUT msg TEXT, OUT BOOLEAN) LANGUAGE plpgsql AS $$ BEGIN RETURN; END $$")
	if err != nil {
		t.Fatal(err)
	}
	for i, mode := range []string{"", "INOUT", "OUT", "OUT"} {
		if got := st.CreateFunction.Params[i].Mode; got != mode {
			t.Fatalf("mode %d = %q", i, got)
		}
	}
	if drop, err := ParseStatement("DROP PROCEDURE p(IN v INTEGER, INOUT n BIGINT, OUT msg TEXT, OUT BOOLEAN)"); err != nil {
		t.Fatal(err)
	} else if drop.DropFunction.Arity != 2 || len(drop.DropFunction.Types) != 2 {
		t.Fatalf("DROP signature includes OUT-only parameters: %+v", drop.DropFunction)
	}
}

func TestProcedureRefcursorGrammar(t *testing.T) {
	st, err := ParseStatement("CREATE PROCEDURE p(INOUT a refcursor, OUT b pg_catalog.refcursor) LANGUAGE plpgsql AS $$ BEGIN OPEN a FOR SELECT 1; OPEN b FOR SELECT 2; END $$")
	if err != nil {
		t.Fatal(err)
	}
	for i, mode := range []string{"INOUT", "OUT"} {
		p := st.CreateFunction.Params[i]
		if p.Mode != mode || p.Type != "REFCURSOR" {
			t.Fatalf("bad param %+v", p)
		}
	}
	drop, err := ParseStatement("DROP PROCEDURE p(INOUT a refcursor, OUT b refcursor)")
	if err != nil {
		t.Fatal(err)
	}
	if sig := drop.DropFunction.Types; len(sig) != 1 || sig[0] != "REFCURSOR" {
		t.Fatalf("DROP signature %v", sig)
	}
	for _, src := range []string{
		"CREATE PROCEDURE p(OUT a refcursor) LANGUAGE sql AS 'DELETE FROM x'",
		"CREATE PROCEDURE p(OUT a refcursor[]) LANGUAGE plpgsql AS 'BEGIN NULL; END'",
		"CREATE FUNCTION p() RETURNS refcursor LANGUAGE plpgsql AS 'BEGIN RETURN NULL; END'",
	} {
		if _, err := ParseStatement(src); err == nil {
			t.Errorf("accepted %q", src)
		}
	}
}
