package sqlfunc

import (
	"context"
	"errors"
	"slices"
	"testing"
)

type mutationProbe struct {
	hits   int
	sum    int64
	order  []int
	cancel context.CancelFunc
}

func (m *mutationProbe) ExecMutation(_ context.Context, index int, locals []Value) error {
	if index != 0 {
		return errors.New("unexpected statement")
	}
	m.hits++
	for _, slot := range m.order {
		m.sum += locals[slot-1].Int64
	}
	if m.cancel != nil {
		m.cancel()
	}
	return nil
}

func TestProcedureStaticMutation(t *testing.T) {
	spec := FuncSpec{Name: "seed", Params: []ParamSpec{{Name: "k", Type: "INTEGER"}}, Language: "plpgsql", ReturnType: "void", Body: `BEGIN
  FOR k IN 1..3 LOOP
    INSERT INTO log(k, n, str) VALUES(k, $1, 'k; $1');
  END LOOP;
 END;`}
	if _, err := Compile(spec); !errors.Is(err, ErrUnsupportedBlock) {
		t.Fatalf("ordinary function allowed DML: %v", err)
	}
	if _, err := CompileBlock(spec.Body, nil); !errors.Is(err, ErrUnsupportedBlock) {
		t.Fatalf("DO allowed DML: %v", err)
	}
	m := &mutationProbe{}
	fn, err := CompileProcedure(spec, func(sql string, order []int) error {
		if sql != "INSERT INTO log(k, n, str) VALUES(?, ?, 'k; $1')" || len(order) != 2 || order[0] == 1 || order[1] != 1 {
			t.Fatalf("bad plan %q %v", sql, order)
		}
		m.order = slices.Clone(order)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	sc := NewEvalScratch()
	args := []Value{Int64Value(4)}
	ctx := t.Context()
	canceled, cancel := context.WithCancel(ctx)
	defer cancel()
	m.cancel = cancel
	if err := fn.EvalProcedure(canceled, args, sc, m); !errors.Is(err, context.Canceled) || m.hits != 1 || sc.mutation != nil {
		t.Fatalf("interrupted callback: %v %+v", err, m)
	}
	m.cancel = nil
	if n := testing.AllocsPerRun(100, func() {
		m.hits, m.sum = 0, 0
		if err := fn.EvalProcedure(ctx, args, sc, m); err != nil || m.hits != 3 || m.sum != 18 {
			t.Fatalf("execution: %v %+v", err, m)
		}
	}); n != 0 {
		t.Fatalf("VM mutation dispatch allocated %g objects", n)
	}
	if err := fn.EvalBlockArgs(ctx, args, sc); err == nil {
		t.Fatal("stale executor reused")
	}
}

func TestProcedureRejectInvalidMutation(t *testing.T) {
	for _, body := range []string{"DELETE FROM t WHERE id=$2;", "UPDATE t SET v=1 WHERE id=id;", "INSERT INTO t VALUES(1)"} {
		spec := FuncSpec{Name: "bad", Params: []ParamSpec{{Name: "id", Type: "INTEGER"}}, Language: "plpgsql", ReturnType: "void", Body: "BEGIN " + body + " END;"}
		if _, err := CompileProcedure(spec, func(string, []int) error { return nil }); err == nil {
			t.Fatalf("accepted %q", body)
		}
	}
}
