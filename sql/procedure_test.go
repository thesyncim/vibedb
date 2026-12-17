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
