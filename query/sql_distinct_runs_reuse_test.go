package query

import (
	"errors"
	"testing"
)

func TestDistinctOnRunsResultLifetime(t *testing.T) {
	st, err := PrepareStatement(`SELECT DISTINCT ON (g) lower(v) AS label FROM docs ORDER BY g, id DESC`)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Release()
	var first, second Exec
	defer first.Release()
	defer second.Release()
	src := FromSegment(mustSegment(t,
		`{"g":1,"id":1,"v":"skip"}`,
		`{"g":1,"id":2,"v":"A\"B"}`,
		`{"g":2,"id":3,"v":"ALPHA"}`,
	))
	// Warm the payload arena so growth cannot hide accidental reuse.
	if _, err := st.RunInto(&first, src, nil); err != nil {
		t.Fatal(err)
	}
	cur, err := st.RunInto(&first, src, nil)
	if err != nil || !cur.Next() {
		t.Fatalf("first result missing, err %v", err)
	}
	saved := cur.Cell(0)
	if _, err := st.RunInto(&second, FromSegment(mustSegment(t,
		`{"g":1,"id":4,"v":"X\"Y"}`,
		`{"g":2,"id":5,"v":"BRAVO"}`,
	)), nil); err != nil {
		t.Fatal(err)
	}
	if text, ok := saved.Text(); !ok || text != `a"b` || string(saved.JSON()) != `"a\"b"` {
		t.Errorf("statement reuse changed first result to %q (%s)", text, saved.JSON())
	}
	if !cur.Next() || string(cur.Cell(0).JSON()) != `"alpha"` || cur.Next() {
		t.Error("statement reuse changed the remaining cursor rows")
	}
	check := func(e *Exec, want string) {
		t.Helper()
		r := &e.Result
		if r.RowCount != 2 || len(r.Columns) != 1 || r.Columns[0].Header != "label" ||
			len(r.Columns[0].Cells) != 2 || string(r.Columns[0].Cells[1].JSON()) != want {
			t.Errorf("expected two rows ending in %s in Exec.Result", want)
		}
	}
	check(&first, `"alpha"`)
	check(&second, `"bravo"`)
}

func TestDistinctOnRunsIntermediateBudgetRecovery(t *testing.T) {
	st, err := PrepareStatement(`SELECT DISTINCT ON (g) v FROM docs ORDER BY g, id DESC`)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Release()
	src := FromSegment(mustSegment(t,
		`{"g":1,"id":1,"v":"old"}`,
		`{"g":1,"id":2,"v":"new"}`,
		`{"g":2,"id":3,"v":"last"}`,
	))
	var e Exec
	defer e.Release()
	cur, retained, err := st.RunIntermediateInto(&e, src, nil)
	if err != nil || retained <= 0 || cur.countRows() != 2 {
		t.Fatalf("initial execution retained %d, err %v", retained, err)
	}
	if e.Result.RowCount != 2 || e.Result.RetainedBytes() != retained {
		t.Errorf("Exec.Result has %d rows and %d bytes, want 2 rows and %d bytes",
			e.Result.RowCount, e.Result.RetainedBytes(), retained)
	}
	// The first row fits. Rejecting the second must roll back both rows.
	e.Options.ResultBytes = retained - 1
	_, charged, err := st.RunIntermediateInto(&e, src, nil)
	if !errors.Is(err, ErrResultBudget) || charged != 0 || e.Result.RowCount != 0 || e.Result.RetainedBytes() != 0 {
		t.Fatalf("rejected run exposed %d rows, %d bytes, charge %d, err %v",
			e.Result.RowCount, e.Result.RetainedBytes(), charged, err)
	}
	if st.distinctOn.frame.intermediate.used != 0 || e.Result.rootIntermediateActive || e.Result.rootIntermediate != nil {
		t.Fatal("rejected run retained its intermediate budget")
	}
	e.Options.ResultBytes = retained
	cur, charged, err = st.RunIntermediateInto(&e, src, nil)
	if err != nil || charged != retained || e.Result.RetainedBytes() != retained || cur.countRows() != 2 {
		t.Fatalf("retry charged %d and retained %d bytes, want %d, err %v",
			charged, e.Result.RetainedBytes(), retained, err)
	}
}

func TestDistinctOnRunsCancellationAndWindow(t *testing.T) {
	st, err := PrepareStatement(`SELECT DISTINCT ON (g) id FROM docs ORDER BY g, id LIMIT ? OFFSET ?`)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Release()
	src := FromSegment(mustSegment(t,
		`{"g":1,"id":2}`, `{"g":1,"id":1}`, `{"g":2,"id":3}`,
	))
	var cancel CancelFlag
	e := Exec{Options: ExecOptions{ResultRows: 1, Cancel: &cancel}}
	defer e.Release()
	args := []any{int64(1), int64(1)}
	c, admitted, err := st.RunIntermediateInto(&e, src, args)
	if err != nil || !c.Next() || string(c.Cell(0).JSON()) != "3" || admitted != e.Result.RetainedBytes() || e.Options.ResultRows != 1 {
		t.Fatalf("initial window %v bytes %d, err %v", e.Result, admitted, err)
	}
	cancel.Cancel()
	if _, n, err := st.RunIntermediateInto(&e, src, args); !errors.Is(err, ErrCanceled) || n != 0 || e.Result.RowCount != 0 || c.Next() {
		t.Fatalf("canceled result %d bytes, err %v", n, err)
	}
	cancel.Reset()
	args[0] = int64(0)
	c, admitted, err = st.RunIntermediateInto(&e, src, args)
	if err != nil || c.Next() || admitted != resultColumnBytes || e.Result.RetainedBytes() != admitted || len(e.Result.Columns) != 1 {
		t.Fatalf("empty window %v bytes %d, err %v", e.Result, admitted, err)
	}
	e.Options.ResultBytes = admitted - 1
	if _, n, err := st.RunIntermediateInto(&e, src, args); !errors.Is(err, ErrResultBudget) || n != 0 || e.Result.RetainedBytes() != 0 {
		t.Fatalf("rejected empty window %d bytes, err %v", n, err)
	}
}

func TestComputedDistinctPageLifetime(t *testing.T) {
	st, err := PrepareStatement(`SELECT DISTINCT lower(v) AS k FROM docs ORDER BY k`)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Release()
	e := Exec{Options: ExecOptions{ResultRows: 1, SpillDirectory: t.TempDir()}}
	defer e.Release()
	var pages AggregatePages
	defer pages.Close()
	pages.EnableGroupSpill()
	src := mustSegment(t, `{"v":"B"}`, `{"v":"a"}`, `{"v":"A"}`)
	if err := pages.Add(st, &e, src, nil); err != nil {
		t.Fatal(err)
	}
	src.Reset()
	cur, ok, err := pages.Next(st, &e, src, nil, 1)
	if err != nil || !ok || cur.res != &e.Result || e.Result.RowCount != 1 || !cur.Next() || string(cur.Cell(0).JSON()) != `"a"` {
		t.Fatalf("first page %v ok %v err %v", e.Result, ok, err)
	}
	if _, ok, err = pages.Next(st, &e, src, nil, 1); !errors.Is(err, ErrResultBudget) || ok || e.Result.RowCount != 0 || e.Result.RetainedBytes() != 0 {
		t.Fatalf("rejected second page retained %d bytes, ok %v err %v", e.Result.RetainedBytes(), ok, err)
	}
}
