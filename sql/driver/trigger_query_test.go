package driver

import (
	"errors"
	"sync"
	"testing"

	"github.com/thesyncim/vibedb/internal/sqlfunc"
	"github.com/thesyncim/vibedb/query"
	ast "github.com/thesyncim/vibedb/sql"
)

func prepareQueryTrigger(t testing.TB) *compiledCheckConstraint {
	t.Helper()
	fn, err := sqlfunc.CompileTrigger(`BEGIN INSERT INTO summary(id,n,total) SELECT o.id,COUNT(*),SUM(n.qty) FROM gone AS o LEFT JOIN added AS n ON o.team=n.team GROUP BY o.id HAVING COUNT(*)>1; RETURN NULL; END;`)
	if err != nil {
		t.Fatal(err)
	}
	tr, err := BindRowTrigger(&ast.CreateTriggerStmt{Name: "collect", Table: "source_rows", Events: ast.TriggerUpdate, After: true, Statement: true, Function: "summarize", OldTable: "gone", NewTable: "added"}, fn, "/id", nil, false)
	if err != nil {
		t.Fatal(err)
	}
	var check compiledCheckConstraint
	compileRowTrigger(&check, tr, nil)
	if check.runner.compileErr != nil {
		t.Fatal(check.runner.compileErr)
	}
	return &check
}

func TestTriggerTransitionQueryShared(t *testing.T) {
	check := prepareQueryTrigger(t)
	var wg sync.WaitGroup
	for i := range 4 {
		wg.Go(func() {
			var rows transitionQueryRows
			doc := []byte(`{"id":1,"team":5,"qty":2}`)
			stop := errors.New("stop")
			for j := range 8 {
				rows.reset()
				n := i + 2
				for range n {
					if err := rows.observe(doc, doc); err != nil {
						t.Error(err)
						return
					}
				}
				count := 0
				err := rows.emit(check, func(stmt *ast.Statement, _ string, args []any) error {
					if stmt != check.action.insert || *args[1].(*int64) != int64(n*n) {
						t.Errorf("count %v", args)
						return stop
					}
					count++
					if j == 0 {
						return stop
					}
					return nil
				})
				if count != 1 || j == 0 && err != stop || j != 0 && err != nil {
					t.Errorf("%d rows: %v", count, err)
					return
				}
			}
		})
	}
	wg.Wait()
	hot := check.runner.hot.Load()
	if hot == nil || hot.exec.Result.RowCount != 0 {
		t.Fatal("cached runner retained output")
	}
	for _, arg := range hot.trigger.args {
		if arg != nil {
			t.Fatal("retained borrowed argument")
		}
	}

}

func TestTriggerTransitionQueryBudget(t *testing.T) {
	var r transitionQueryRows
	if err := r.observe(nil, []byte(`{"id":1}`)); err != nil {
		t.Fatal(err)
	}
	r.batch.bytes = query.NoByteLimit
	if err := r.observe([]byte(`{"id":2}`), nil); err != errTransitionQueryBudget {
		t.Fatal(err)
	}
	r.reset()
	if r.batch != nil {
		t.Fatal("retained oversized transition query batch")
	}
}

func BenchmarkTriggerTransitionQuery(b *testing.B) {
	check := prepareQueryTrigger(b)
	docs := [][]byte{[]byte(`{"id":1,"team":5,"qty":2}`), []byte(`{"id":2,"team":5,"qty":3}`)}
	var rows transitionQueryRows
	count := 0
	emit := func(_ *ast.Statement, _ string, args []any) error {
		if *args[1].(*int64) != 2 {
			b.Fatal(args)
		}
		count++
		return nil
	}
	for _, doc := range docs {
		if err := rows.observe(doc, doc); err != nil {
			b.Fatal(err)
		}
	}
	if err := rows.emit(check, emit); err != nil || count != 2 {
		b.Fatal(err, count)
	}
	b.ReportAllocs()
	for b.Loop() {
		rows.reset()
		count = 0
		for _, doc := range docs {
			if err := rows.observe(doc, doc); err != nil {
				b.Fatal(err)
			}
		}
		if err := rows.emit(check, emit); err != nil || count != 2 {
			b.Fatal(err, count)
		}
	}
}
