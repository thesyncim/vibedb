package query

import (
	"testing"

	ext "github.com/thesyncim/vibedb-ext"
)

func TestExtensionBatchTextLifetime(t *testing.T) {
	k := &batchTestProbe{Kernel: ext.TextKernel(func(dst, src []byte) ([]byte, error) {
		return append(dst, src...), nil
	})}
	funcs := batchTestFuncs{"echo_text": k}
	stmt := funcs.prepare(t, "SELECT echo_text(v) FROM docs LIMIT 2 OFFSET 1")
	var first, second Exec
	defer first.Release()
	defer second.Release()
	run := func(e *Exec, plain, escaped string) {
		t.Helper()
		e.Options = ExecOptions{Workers: 1, CustomFuncs: funcs}
		src := FromSegment(mustSegment(t, `{"v":"skip"}`, plain, escaped, `{"v":"tail"}`))
		before := k.calls
		if _, err := stmt.RunInto(e, src, nil); err != nil {
			t.Fatal(err)
		}
		if e.Result.RowCount != 2 || k.calls == before {
			t.Fatalf("got %d rows, %d batch calls", e.Result.RowCount, k.calls-before)
		}
	}
	run(&first, `{"v":"alpha"}`, `{"v":"a\"b"}`)
	cells := first.Result.Columns[0].Cells
	// Compacted output must release any input bytes beyond its new length.
	for _, c := range cells[len(cells):cap(cells)] {
		if c.raw != nil || c.text != "" {
			t.Error("discarded row retains input bytes")
			break
		}
	}
	// Reusing the statement with another Exec cannot invalidate the first result.
	run(&second, `{"v":"bravo"}`, `{"v":"x\"y"}`)
	for i, want := range []string{"alpha", `a"b`} {
		if got, ok := cells[i].Text(); !ok || got != want || string(cells[i].JSON()) != string(appendJSONString(nil, want)) {
			t.Errorf("row %d after reuse: text %q, JSON %s", i, got, cells[i].JSON())
		}
	}
}

func TestScalarProjectionResultLifetime(t *testing.T) {
	for _, order := range []string{"", " ORDER BY lower(v)"} {
		stmt := batchTestFuncs{}.prepare(t, "SELECT lower(v) FROM docs"+order)
		var first, second Exec
		defer first.Release()
		defer second.Release()
		if _, err := stmt.RunInto(&first, FromSegment(mustSegment(t, `{"v":"ALPHA"}`)), nil); err != nil {
			t.Fatal(err)
		}
		if _, err := stmt.RunInto(&second, FromSegment(mustSegment(t, `{"v":"BRAVO"}`)), nil); err != nil {
			t.Fatal(err)
		}
		if got, ok := first.Result.Columns[0].Cells[0].Text(); !ok || got != "alpha" {
			t.Fatalf("order %q: first result changed to %q", order, got)
		}
	}
}
