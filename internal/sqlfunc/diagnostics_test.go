package sqlfunc

import (
	"errors"
	"testing"
)

func TestStackedDiagnostics(t *testing.T) {
	for _, tc := range []struct{ body, state string }{
		{`DECLARE m TEXT; code TEXT; BEGIN
    RAISE EXCEPTION 'duplicate %', 12 USING ERRCODE='unique_violation';
 EXCEPTION WHEN unique_violation THEN
   DECLARE sqlstate TEXT := 'shadow'; BEGIN
     GET STACKED DIAGNOSTICS code := RETURNED_SQLSTATE, m = MESSAGE_TEXT;
     ASSERT m='duplicate 12'; ASSERT code='23505';
   END;
   BEGIN
     RAISE EXCEPTION 'inner' USING ERRCODE='Z9001';
   EXCEPTION WHEN SQLSTATE 'Z9001' THEN
     GET STACKED DIAGNOSTICS m=MESSAGE_TEXT;
     ASSERT m='inner';
   END;
   GET STACKED DIAGNOSTICS m=MESSAGE_TEXT;
   ASSERT m='duplicate 12';
 END`, ""},
		{`DECLARE m TEXT; BEGIN GET STACKED DIAGNOSTICS m=MESSAGE_TEXT; END`, "0Z002"},
		{`BEGIN RAISE EXCEPTION 'x' USING ERRCODE='Z9002'; END`, "Z9002"},
	} {
		fn, err := CompileBlock(tc.body, nil)
		if err != nil {
			t.Fatal(err)
		}
		sc := NewEvalScratch()
		for range 2 {
			err = fn.EvalBlock(t.Context(), sc)
			var diag interface{ SQLState() string }
			if tc.state == "" && err != nil || tc.state != "" && (!errors.As(err, &diag) || diag.SQLState() != tc.state) {
				t.Fatalf("%s got %v want %q", tc.body, err, tc.state)
			}
		}
	}
	for _, bad := range []string{"GET STACKED DIAGNOSTICS missing=MESSAGE_TEXT", "GET STACKED DIAGNOSTICS a=UNKNOWN", "RAISE EXCEPTION 'bad' USING ERRCODE='bad'"} {
		if _, err := CompileBlock("DECLARE a TEXT; BEGIN "+bad+"; END", nil); err == nil {
			t.Fatal(bad)
		}
	}
}

func BenchmarkStackedDiagnostics(b *testing.B) {
	fn, err := CompileBlock("DECLARE m TEXT; BEGIN PERFORM 1/0; EXCEPTION WHEN division_by_zero THEN GET STACKED DIAGNOSTICS m=RETURNED_SQLSTATE; END", nil)
	if err != nil {
		b.Fatal(err)
	}
	sc := NewEvalScratch()
	ctx := b.Context()
	b.ReportAllocs()
	for b.Loop() {
		if err := fn.EvalBlock(ctx, sc); err != nil {
			b.Fatal(err)
		}
	}
}
