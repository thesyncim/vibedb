package query

import (
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb-ext/alloctest"
)

func TestSQLScalarOrderByTopKBoundedScratch(t *testing.T) {
	const rows, limit, offset = 1024, 5, 3
	const k, workspace = limit + offset, 64 << 10
	// Each row after the first K displaces the worst retained key.
	// Growing suffixes force the executor to reclaim space on replacement.
	docs := make([]string, rows)
	for i := range docs {
		suffix := strings.Repeat("x", 512+i/2)
		docs[i] = fmt.Sprintf(`{"id":%d,"k":"%04d-%s"}`, i, rows-1-i, suffix)
	}
	src := FromSegment(mustSegment(t, docs...))
	var e Exec
	defer e.Release()
	e.Options.Workers = 1

	// Charge the same dependency result the scalar plan consumes. Leave
	// room for K keys and evaluation scratch, well below all 1,024 keys.
	input := scalarOrderInputBytes(t, &e, src)
	stmt, err := PrepareStatement("SELECT id FROM docs ORDER BY k || '' LIMIT 5 OFFSET 3")
	if err != nil {
		t.Fatal(err)
	}
	defer stmt.Release()
	run := func() {
		if _, err := stmt.RunInto(&e, src, nil); err != nil {
			t.Fatal(err)
		}
		if e.Result.RowCount != limit {
			t.Fatalf("got %d rows, want %d", e.Result.RowCount, limit)
		}
		for i, cell := range e.Result.Columns[0].Cells {
			want := int64(rows - 1 - offset - i)
			if got, ok := cell.Int64(); !ok || got != want {
				t.Fatalf("row %d got %d, want %d", i, got, want)
			}
		}
	}
	e.Options.IntermediateBytes = input + workspace
	run()
	r := stmt.scalarStatement()
	ord := r.ordered
	if cap(ord.rows) > 2*(k+1) || cap(ord.values) > 2*(k+1) || ord.arena.cap() > workspace {
		t.Fatalf("top %d retained %d row slots, %d value slots, %d key bytes (%d used)",
			k, cap(ord.rows), cap(ord.values), ord.arena.cap(), ord.arena.len())
	}

	// Even a warm executor must charge live keys against the current limit.
	scratch := scalarExecutionScratchBytes(len(r.state.Nodes), len(r.outputs))
	e.Options.IntermediateBytes = input + scratch + 3<<10
	_, err = stmt.RunInto(&e, src, nil)
	var budget *IntermediateBudgetError
	if !errors.As(err, &budget) || budget.Resource == "scalar dependency result" || e.Result.RowCount != 0 {
		t.Fatalf("tight ordering budget returned %d rows, err %v", e.Result.RowCount, err)
	}
	e.Options.IntermediateBytes = input + workspace
	run()
	if got := alloctest.PerRun(10, run); got != 0 {
		t.Fatalf("warm top-K allocated %v times per run", got)
	}
}

func TestSQLScalarOrderByTopKVariableKeysTightBudget(t *testing.T) {
	// Each winner is slightly too big for the previous span. Unconditional
	// doubling would exhaust the budget even though all three keys fit.
	keys := []string{strings.Repeat("z", 10000), strings.Repeat("m", 10001), strings.Repeat("a", 20001)}
	var docs []string
	for i, k := range keys {
		docs = append(docs, fmt.Sprintf(`{"id":%d,"k":"%s"}`, i, k))
	}
	src := FromSegment(mustSegment(t, docs...))
	var e Exec
	defer e.Release()
	input := scalarOrderInputBytes(t, &e, src)
	stmt, err := PrepareStatement("SELECT id FROM docs ORDER BY k, id + 0 LIMIT 1")
	if err != nil {
		t.Fatal(err)
	}
	defer stmt.Release()
	r := stmt.scalarStatement()
	e.Options.IntermediateBytes = input + scalarExecutionScratchBytes(len(r.state.Nodes), len(r.outputs)) + 42<<10
	if _, err := stmt.RunInto(&e, src, nil); err != nil {
		t.Fatal(err)
	}
	if id, ok := e.Result.Columns[0].Cells[0].Int64(); !ok || id != 2 {
		t.Fatalf("got %d, want the last row", id)
	}
}

func scalarOrderInputBytes(t *testing.T, e *Exec, src Source) int64 {
	t.Helper()
	deps, err := PrepareStatement("SELECT id, k FROM docs")
	if err != nil {
		t.Fatal(err)
	}
	defer deps.Release()
	if _, err := deps.RunInto(e, src, nil); err != nil {
		t.Fatal(err)
	}
	return e.Result.RetainedBytes()
}

func TestSQLScalarOrderModuloZeroAlloc(t *testing.T) {
	stmt, src := newScalarOrderBench(t, "random", 512,
		"WHERE n % 2 = 1 ORDER BY n * 2 DESC OFFSET 7 LIMIT 20")
	exec := Exec{Options: ExecOptions{Workers: 1}}
	defer exec.Release()
	run := func() {
		if _, err := stmt.RunInto(&exec, src, nil); err != nil {
			t.Fatal(err)
		}
	}
	run()
	if got := alloctest.PerRun(10, run); got != 0 {
		t.Fatalf("warm modulo predicate allocated %v times per run", got)
	}
	if exec.Result.RowCount != 20 {
		t.Fatalf("got %d rows, want 20", exec.Result.RowCount)
	}
	for i, cell := range exec.Result.Columns[0].Cells {
		if got, ok := cell.Int64(); !ok || got != int64(497-2*i) {
			t.Fatalf("row %d: got %d, want %d", i, got, 497-2*i)
		}
	}
}
