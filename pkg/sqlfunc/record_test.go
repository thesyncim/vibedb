package sqlfunc

import (
	"context"
	"testing"
)

type recordProbe struct {
	fn      *CompiledFunc
	columns []string
}

func (p *recordProbe) ExecMutation(_ context.Context, index int, locals []Value) error {
	return p.fn.IntoTargets(index).StageRecord(locals, p.columns, true, func(i int) (Value, error) { return Int64Value(int64(i) + 41), nil })
}
func prepareRecordProbe(t testing.TB) *recordProbe {
	t.Helper()
	fn, err := CompileProcedure(FuncSpec{Name: "probe", Language: "plpgsql", ReturnType: "void", Body: `DECLARE r RECORD; BEGIN
 SELECT a,b INTO STRICT r FROM items;
 ASSERT r.b=42;
 ASSERT r.a=41;
 END;`}, func(string, []int) error { return nil })
	if err != nil {
		t.Fatal(err)
	}
	return &recordProbe{fn: fn, columns: []string{"a", "b"}}
}
func TestRecordProbe(t *testing.T) {
	p := prepareRecordProbe(t)
	var sc EvalScratch
	if err := p.fn.EvalProcedure(t.Context(), nil, &sc, p); err != nil {
		t.Fatal(err)
	}
	p.columns = []string{"a"}
	if err := p.fn.EvalProcedure(t.Context(), nil, &sc, p); err == nil {
		t.Fatal("missing field reused stale value")
	}
}
func BenchmarkRecordProbe(b *testing.B) {
	p := prepareRecordProbe(b)
	var sc EvalScratch
	ctx := b.Context()
	b.ReportAllocs()
	for b.Loop() {
		if err := p.fn.EvalProcedure(ctx, nil, &sc, p); err != nil {
			b.Fatal(err)
		}
	}
}
