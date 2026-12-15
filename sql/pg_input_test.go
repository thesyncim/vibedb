package sql

import "testing"

const validationQuery = "SELECT pg_input_is_valid(trim(source), 'int4'), starts_with(lower(name), 'a') FROM entries"

func BenchmarkPGInputParse(b *testing.B) {
	var p Parser
	var st SelectStmt
	b.ReportAllocs()
	for b.Loop() {
		if err := p.Parse(&st, validationQuery); err != nil {
			b.Fatal(err)
		}
	}
}

func TestPGInputNestedArguments(t *testing.T) {
	var p Parser
	var st SelectStmt
	for _, bad := range []string{"SELECT pg_input_is_valid(NULL)", "SELECT pg_input_is_valid('1','int4',NULL)", "SELECT lower(coalesce('x', trim("} {
		if err := p.Parse(&st, bad); err == nil {
			t.Fatalf("accepted %q", bad)
		}
	}
	for range 2 {
		if err := p.Parse(&st, validationQuery); err != nil {
			t.Fatal(err)
		}
		for i, want := range []struct{ name, inner, literal string }{{"pg_input_is_valid", "trim", "int4"}, {"starts_with", "lower", "a"}} {
			fn := st.Columns[i].Scalar
			if fn.Value.Text != want.name || len(fn.Whens) != 2 || fn.Whens[0].Result.Value.Text != want.inner || fn.Whens[1].Result.Value.Text != want.literal {
				t.Fatalf("%s arguments: %+v", want.name, fn.Whens)
			}
		}
	}
	if got := testing.AllocsPerRun(200, func() {
		if err := p.Parse(&st, validationQuery); err != nil {
			t.Fatal(err)
		}
	}); got != 0 {
		t.Fatalf("warm parsing: %v allocations", got)
	}
}
