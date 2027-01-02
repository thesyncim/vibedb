package query

import (
	"errors"
	"fmt"
	"strings"
	"testing"
)

func TestExtAggGroupedPayloadReuseAfterFailure(t *testing.T) {
	st, err := PrepareStatement(`SELECT g, MIN(v), MAX(v), ARRAY_AGG(v), SUM(n)
		FROM docs GROUP BY g ORDER BY g`)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Release()
	var exec Exec
	defer exec.Release()

	// SUM fails only after both groups have populated extrema and array slots.
	many := FromSegment(mustSegment(t,
		`{"g":1,"v":"`+strings.Repeat("z", 4096)+`","n":null}`,
		`{"g":2,"v":"a","n":1}`,
		`{"g":1,"v":"b","n":3}`,
	))
	one := FromSegment(mustSegment(t,
		`{"g":9,"v":"y","n":2}`,
		`{"g":9,"v":"c\"d","n":3}`,
	))
	var cancel CancelFlag
	cancel.Cancel()
	for _, tc := range []struct {
		options ExecOptions
		err     error
	}{
		{ExecOptions{AggregateBytes: aggregateAccBaseBytes}, ErrAggregateBudget},
		{ExecOptions{ResultRows: 1}, ErrResultBudget},
		{ExecOptions{Cancel: &cancel}, ErrCanceled},
	} {
		exec.Options = tc.options
		if _, err := st.RunInto(&exec, many, nil); !errors.Is(err, tc.err) {
			t.Fatalf("got %v, want %v", err, tc.err)
		}
		if exec.Result.RowCount != 0 || st.extAgg.frame.intermediate.used != 0 {
			t.Fatalf("retained rows or intermediate charges after %v", tc.err)
		}
		exec.Options = ExecOptions{}
		cur, err := st.RunInto(&exec, one, nil)
		if err != nil {
			t.Fatal(err)
		}
		if !cur.Next() {
			t.Fatalf("missing group after %v", tc.err)
		}
		for i, want := range []string{"9", `"c\"d"`, `"y"`, `["y","c\"d"]`, "5"} {
			if got := string(cur.Cell(i).JSON()); got != want {
				t.Fatalf("after %v column %d got %s, want %s", tc.err, i, got, want)
			}
		}
		if cur.Next() {
			t.Fatalf("extra group after %v", tc.err)
		}
	}
}

func TestExtAggResultOwnedByExec(t *testing.T) {
	st, err := PrepareStatement("SELECT g, g, MAX(v), STRING_AGG(v, ',') FROM docs GROUP BY g")
	if err != nil {
		t.Fatal(err)
	}
	defer st.Release()
	var a, b Exec
	defer a.Release()
	defer b.Release()
	first := FromSegment(mustSegment(t, `{"g":"old","v":"a"}`, `{"g":"old","v":"b"}`))
	second := FromSegment(mustSegment(t, `{"g":"new","v":"z"}`))
	cur, retained, err := st.RunIntermediateInto(&a, first, nil)
	if err != nil {
		t.Fatal(err)
	}
	if retained != a.Result.RetainedBytes() || retained == 0 || !cur.Next() {
		t.Fatalf("retained %d, published %d bytes in %d groups", retained, a.Result.RetainedBytes(), a.Result.RowCount)
	}
	check := func() {
		for i, want := range []string{`"old"`, `"old"`, `"b"`, `"a,b"`} {
			if got := string(cur.Cell(i).JSON()); got != want {
				t.Fatalf("column %d got %s, want %s", i, got, want)
			}
		}
	}
	if _, err := st.RunInto(&b, second, nil); err != nil {
		t.Fatal(err)
	}
	check()
	b.Options.ResultBytes = 1
	if _, err := st.RunInto(&b, second, nil); !errors.Is(err, ErrResultBudget) {
		t.Fatalf("expected result error, got %v", err)
	}
	check()
}

func TestExtAggDistinctJoinedKeys(t *testing.T) {
	st, e, rows := runRelationJoinSQL(t, relationJoinDatabase(t), `
        SELECT a.zone, b.zone, COUNT(DISTINCT b.label)
        FROM a JOIN b ON a.k = b.k GROUP BY a.zone, b.zone ORDER BY b.zone`)
	defer st.Release()
	defer e.Release()
	if got := strings.Join(rows, ";"); got != `"x","x",1;"x","y",1` {
		t.Fatalf("same-named keys from different sources: %s", got)
	}
}

func TestExtAggDetachesOnlyWinningExtrema(t *testing.T) {
	// Every successive value replaces the current maximum. Retaining those
	// old values would grow the output arena by more than a megabyte.
	var docs []string
	pad := strings.Repeat("x", 4096)
	for i := range 256 {
		docs = append(docs, fmt.Sprintf(`{"v":"%03d%s"}`, i, pad))
	}
	st, err := PrepareStatement("SELECT MIN(v), MAX(v), COUNT(DISTINCT v) FROM docs")
	if err != nil {
		t.Fatal(err)
	}
	defer st.Release()
	var e Exec
	defer e.Release()
	cur, err := st.RunInto(&e, FromSegment(mustSegment(t, docs...)), nil)
	if err != nil {
		t.Fatal(err)
	}
	if !cur.Next() {
		t.Fatal("missing row")
	}
	for i, want := range []string{"000" + pad, "255" + pad} {
		if got, ok := cur.Cell(i).Text(); !ok || got != want {
			t.Fatalf("incorrect winner for column %d", i)
		}
	}
	if n := len(e.Workspace.lateText); n > 3*len(pad) {
		t.Fatalf("retained %d bytes for two winners", n)
	}
}

func TestExtAggOrderKeyBudget(t *testing.T) {
	st, err := PrepareStatement(`SELECT ARRAY_AGG(v ORDER BY k) FROM docs`)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Release()
	src := FromSegment(mustSegment(t, `{"v":1,"k":"z`+strings.Repeat("x", 4096)+`"}`, `{"v":2,"k":"a"}`))
	e := Exec{Options: ExecOptions{IntermediateBytes: 7 << 10}}
	defer e.Release()
	var budget *IntermediateBudgetError
	if _, err := st.RunInto(&e, src, nil); !errors.As(err, &budget) || budget.Resource != "extended aggregate order keys" {
		t.Fatalf("expected ordered-key budget rejection, got %v", err)
	}
	e.Options.IntermediateBytes = 16 << 10
	cur, err := st.RunInto(&e, src, nil)
	if err != nil {
		t.Fatal(err)
	}
	if !cur.Next() || string(cur.Cell(0).JSON()) != "[2,1]" {
		t.Fatal("incorrect order after failed run")
	}
}
