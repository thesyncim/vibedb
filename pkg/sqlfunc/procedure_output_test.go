package sqlfunc

import "testing"

func compileOutputProcedure(t testing.TB, body string) *CompiledFunc {
	t.Helper()
	fn, err := CompileProcedure(FuncSpec{Name: "bump", Language: "plpgsql", ReturnType: "void", Body: body, Params: []ParamSpec{
		{Name: "v", Type: "int"},
		{Name: "n", Type: "bigint", Mode: "INOUT"},
		{Name: "msg", Type: "text", Mode: "OUT"},
	}}, func(string, []int) error { return nil })
	if err != nil {
		t.Fatal(err)
	}
	return fn
}

const outputProcedure = `BEGIN
  ASSERT msg IS NULL;
  n := n + v;
  msg := 'count ' || n::text;
  RETURN;
END`

func TestProcedureOutputSlots(t *testing.T) {
	fn := compileOutputProcedure(t, outputProcedure)
	sc := NewEvalScratch()
	args := []Value{Int64Value(2), Int64Value(3), Int64Value(7)}
	for _, want := range []string{"count 5", "count 7"} {
		if err := fn.EvalProcedure(t.Context(), args, sc, nil); err != nil {
			t.Fatal(err)
		}
		if args[0].Int64 != 2 || args[2].Text() != want {
			t.Fatalf("arguments %+v", args)
		}
	}
	args[2] = TextStringValue("unchanged")
	fn = compileOutputProcedure(t, `BEGIN n:=99; msg:='bad'; RAISE EXCEPTION 'failure'; END`)
	if err := fn.EvalProcedure(t.Context(), args, sc, nil); err == nil || args[1].Int64 != 7 || args[2].Text() != "unchanged" {
		t.Fatalf("args=%+v err=%v", args, err)
	}
}

func BenchmarkProcedureOutputSlots(b *testing.B) {
	fn := compileOutputProcedure(b, outputProcedure)
	sc := NewEvalScratch()
	args := []Value{Int64Value(2), Int64Value(3), NullValue()}
	ctx := b.Context()
	b.ReportAllocs()
	for b.Loop() {
		if err := fn.EvalProcedure(ctx, args, sc, nil); err != nil {
			b.Fatal(err)
		}
	}
}
