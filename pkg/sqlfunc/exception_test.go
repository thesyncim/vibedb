package sqlfunc

import (
	"errors"
	"testing"
)

func TestBlockException(t *testing.T) {
	for _, tt := range []struct{ body, want string }{
		{`BEGIN RAISE EXCEPTION 'expected'; EXCEPTION WHEN raise_exception THEN ASSERT SQLSTATE='P0001'; ASSERT SQLERRM='expected'; END`, ""},
		{`BEGIN PERFORM 1/0; EXCEPTION WHEN data_exception THEN NULL; END`, ""},
		{`BEGIN ASSERT false; EXCEPTION WHEN OTHERS THEN NULL; END`, "P0004"},
		{`BEGIN RAISE EXCEPTION 'first'; EXCEPTION WHEN SQLSTATE 'P0001' THEN RAISE EXCEPTION 'second'; END`, "P0001"},
		{`BEGIN BEGIN RAISE EXCEPTION 'first'; EXCEPTION WHEN OTHERS THEN PERFORM 1/0; END; EXCEPTION WHEN division_by_zero THEN NULL; END`, ""},
	} {
		fn, err := CompileBlock(tt.body, nil)
		if err != nil {
			t.Fatalf("%s: %v", tt.body, err)
		}
		sc := NewEvalScratch()
		for range 2 {
			err = fn.EvalBlock(t.Context(), sc)
			var diag interface{ SQLState() string }
			if tt.want == "" && err != nil || tt.want != "" && (!errors.As(err, &diag) || diag.SQLState() != tt.want) || sc.depth != 0 || len(sc.stack) != 0 || len(sc.locals) != 0 {
				t.Fatalf("%s: %v", tt.body, err)
			}
		}
	}
}
func BenchmarkProcedureException(b *testing.B) {
	for _, tc := range []struct{ name, body string }{{"plain", "BEGIN NULL; END"}, {"guard", "BEGIN NULL; EXCEPTION WHEN OTHERS THEN NULL; END"}, {"caught", "BEGIN PERFORM 1/0; EXCEPTION WHEN division_by_zero THEN NULL; END"}} {
		b.Run(tc.name, func(b *testing.B) {
			fn, err := CompileBlock(tc.body, nil)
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
		})
	}
}
