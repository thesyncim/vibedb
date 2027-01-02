package query

import (
	"errors"
	"testing"

	ext "github.com/thesyncim/vibedb-ext"
)

func TestSQLScalarOrderByTopKLaterKeyFailureAndReuse(t *testing.T) {
	var cancel CancelFlag
	funcs := batchTestFuncs{"check_key": ext.Int64Kernel(func(n int64) int64 {
		if n < 0 {
			cancel.Cancel()
		}
		return n
	})}
	stmt := funcs.prepare(t, `SELECT id FROM docs
		ORDER BY lower(name), check_key(n), CAST(v AS NUMERIC) LIMIT 1`)
	exec := Exec{Options: ExecOptions{Workers: 1, Cancel: &cancel, CustomFuncs: funcs}}
	defer exec.Release()
	valid := FromSegment(mustSegment(t,
		`{"id":4,"name":"D","n":1,"v":"8"}`,
		`{"id":5,"name":"d","n":1,"v":"3"}`,
		`{"id":6,"name":"E","n":1,"v":"1"}`,
	))
	// The final row loses on the first key after a winner was replaced.
	// Its remaining keys must still execute before the result is published.
	for _, tc := range []struct {
		last string
		want error
	}{
		{`{"id":3,"name":"Z","n":1,"v":"bad"}`, ErrScalarInvalidText},
		{`{"id":3,"name":"Z","n":-1,"v":"1"}`, ErrCanceled},
	} {
		src := FromSegment(mustSegment(t,
			`{"id":1,"name":"B","n":1,"v":"2"}`,
			`{"id":2,"name":"A","n":1,"v":"1"}`, tc.last,
		))
		if _, err := stmt.RunInto(&exec, src, nil); !errors.Is(err, tc.want) || exec.Result.RowCount != 0 {
			t.Fatalf("got %d rows and %v, want no rows and %v", exec.Result.RowCount, err, tc.want)
		}
		cancel.Reset()
		cur, err := stmt.RunInto(&exec, valid, nil)
		if err != nil {
			t.Fatal(err)
		}
		if !cur.Next() || string(cur.Cell(0).JSON()) != "5" || cur.Next() {
			t.Fatalf("wrong winner after %v", tc.want)
		}
	}
}
