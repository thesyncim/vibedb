package sqlfunc

import (
	"testing"
)

func TestProcedureExecute(t *testing.T) {
	spec := FuncSpec{Name: "post", Language: "plpgsql", ReturnType: "void", Body: `BEGIN
 FOR i IN 1..3 LOOP
 EXECUTE 'INSERT INTO audit(a,b,c,d) VALUES($2,$1,$2,''$1;'');' USING i+10,i;
 END LOOP;
 END;`}
	m := &mutationProbe{}
	fn, err := CompileProcedure(spec, func(sql string, order []int) error {
		if sql != "INSERT INTO audit(a,b,c,d) VALUES(?,?,?,'$1;')" || len(order) != 3 || order[0] != order[2] || order[0] == order[1] {
			t.Fatalf("bad plan %q %v", sql, order)
		}
		m.order = order
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	sc := NewEvalScratch()
	ctx := t.Context()
	if n := testing.AllocsPerRun(100, func() {
		m.sum = 0
		if err := fn.EvalProcedure(ctx, nil, sc, m); err != nil || m.sum != 48 {
			t.Fatalf("sum %d, err %v", m.sum, err)
		}
	}); n != 0 {
		t.Fatalf("%v allocs", n)
	}
	for _, bad := range []string{"$1", "'SELECT 1'", "'DELETE FROM t; DELETE FROM u'", "'DELETE FROM t WHERE id=$2' USING 1", "'DELETE FROM t WHERE id=$1'", "'DELETE FROM t' || $1", "CASE WHEN true THEN 'DELETE FROM t' ELSE $1 END"} {
		spec.Body = "BEGIN EXECUTE " + bad + "; END;"
		if _, err := CompileProcedure(spec, func(string, []int) error { return nil }); err == nil {
			t.Fatalf("accepted %s", bad)
		}
	}
}

func BenchmarkProcedureExecute(b *testing.B) {
	spec := FuncSpec{Name: "post", Language: "plpgsql", ReturnType: "void", Params: []ParamSpec{{Name: "k", Type: "INTEGER"}}}
	for _, tc := range []struct{ name, body string }{
		{"static", "DECLARE v INTEGER := k+1; BEGIN INSERT INTO audit(a,b) VALUES(v,v); END;"},
		{"using", "BEGIN EXECUTE 'INSERT INTO audit(a,b) VALUES($1,$1)' USING k+1; END;"},
	} {
		b.Run(tc.name, func(b *testing.B) {
			spec.Body = tc.body
			m := &mutationProbe{}
			fn, err := CompileProcedure(spec, func(_ string, order []int) error { m.order = order; return nil })
			if err != nil {
				b.Fatal(err)
			}
			sc := NewEvalScratch()
			ctx := b.Context()
			args := []Value{Int64Value(4)}
			b.ReportAllocs()
			for b.Loop() {
				if err := fn.EvalProcedure(ctx, args, sc, m); err != nil {
					b.Fatal(err)
				}
			}
			if m.sum != int64(b.N)*10 {
				b.Fatal(m.sum)
			}
		})
	}
}

func TestProcedureExecuteIntoInvalid(t *testing.T) {
	for _, body := range []string{
		"BEGIN EXECUTE 'SELECT 1' INTO missing; END;",
		"DECLARE v CONSTANT INTEGER := 1; BEGIN EXECUTE 'SELECT 1' INTO v; END;",
		"DECLARE v INTEGER; BEGIN EXECUTE 'SELECT 1' INTO STRICT; END;",
		"DECLARE v INTEGER; BEGIN EXECUTE 'SELECT 1' INTO v INTO v; END;",
		"DECLARE v INTEGER; BEGIN EXECUTE 'SELECT $1' USING 1 USING 2 INTO v; END;",
	} {
		spec := FuncSpec{Name: "lookup", Language: "plpgsql", ReturnType: "void", Body: body}
		if _, err := CompileProcedure(spec, func(string, []int) error { return nil }); err == nil {
			t.Fatalf("accepted %s", body)
		}
	}
}
