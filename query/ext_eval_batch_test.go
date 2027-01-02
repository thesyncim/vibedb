package query

import (
	"errors"
	"fmt"
	"strings"
	"testing"

	ext "github.com/thesyncim/vibedb-ext"
	"github.com/thesyncim/vibedb-ext/alloctest"
	sqlast "github.com/thesyncim/vibedb-ext/sql"
)

type batchTestFuncs map[string]ext.Kernel

func (f batchTestFuncs) LookupCustomFunc(name string) (CustomFunc, bool) {
	k, ok := f[name]
	return k, ok
}

func (f batchTestFuncs) prepare(t *testing.T, sql string) *Statement {
	t.Helper()
	var parser sqlast.Parser
	parser.SetFuncResolver(func(name string) bool { return f[name] != nil })
	var tree sqlast.Statement
	if err := parser.ParseStatement(&tree, sql); err != nil {
		t.Fatal(err)
	}
	stmt, err := PrepareParsedStatement(sql, tree.Select)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(stmt.Release)
	return stmt
}

type batchTestProbe struct {
	ext.Kernel
	calls, truncateAt int
}

func (k *batchTestProbe) EvalBatch(n int, cols []ext.BatchColumn, out *ext.BatchOutput) error {
	k.calls++
	if err := k.Kernel.EvalBatch(n, cols, out); err != nil {
		return err
	}
	if k.calls == k.truncateAt {
		out.Int64 = out.Int64[:n-1]
	}
	return nil
}

func TestExtensionBatchWideProjection(t *testing.T) {
	const rows = 2051
	docs := make([]string, 2*rows+16)
	for id := range docs {
		if id%7 == 0 {
			docs[id] = fmt.Sprintf(`{"id":%d,"v":null}`, id)
		} else {
			docs[id] = fmt.Sprintf(`{"id":%d,"v":%d}`, id, -id-1)
		}
	}
	src := FromSegment(mustSegment(t, docs...))
	// The first two outputs overwrite the input slots. Later outputs need
	// the original values, including id as both an integer and a float.
	const projections = "mix_values(id,v),mix_values(v,id),mix_values(v,v),half_value(id),id,v"
	columns := strings.Join([]string{projections, projections, projections}, ",")
	for _, tc := range []struct {
		where       string
		first, step int
	}{{"", 3, 1}, {" WHERE id % 2 = 1", 7, 2}} {
		funcs := batchTestFuncs{
			"half_value": ext.Float64Kernel(func(x float64) float64 { return x / 2 }),
		}
		var stmt *Statement
		e := Exec{Options: ExecOptions{Workers: 1, CustomFuncs: funcs}}
		defer e.Release()
		for _, bias := range []int64{0, 100} {
			// A prepared statement must bind the current implementation on every call.
			k := &batchTestProbe{Kernel: ext.Int64PairKernel(func(a, b int64) int64 { return 10*a + b + bias })}
			funcs["mix_values"] = k
			if stmt == nil {
				stmt = funcs.prepare(t, fmt.Sprintf("SELECT %s FROM docs%s LIMIT %d OFFSET 3", columns, tc.where, rows))
			}
			if _, err := stmt.RunInto(&e, src, nil); err != nil {
				t.Fatal(err)
			}
			if k.calls == 0 || e.Result.RowCount != rows || len(e.Result.Columns) != 18 {
				t.Fatalf("batch calls %d, rows %d, columns %d", k.calls, e.Result.RowCount, len(e.Result.Columns))
			}
			for i := range rows {
				id := int64(tc.first + i*tc.step)
				v := -id - 1
				want := [...]float64{
					float64(10*id + v + bias), float64(10*v + id + bias), float64(11*v + bias),
					float64(id) / 2, float64(id), float64(v),
				}
				for j, c := range e.Result.Columns {
					slot := j % len(want)
					cell := c.Cells[i]
					if id%7 == 0 && (slot < 3 || slot == 5) {
						if !cell.IsNull() {
							t.Fatalf("id %d column %d: got %v, want NULL", id, j, cell)
						}
					} else if got, ok := cell.Float64(); !ok || got != want[slot] {
						t.Fatalf("id %d column %d: got %v, want %v", id, j, cell, want[slot])
					}
				}
			}
		}
	}
}

func TestExtensionBatchRejectsShortOutputAndRecovers(t *testing.T) {
	k := &batchTestProbe{Kernel: ext.Int64Kernel(func(x int64) int64 { return x + 1 }), truncateAt: 2}
	funcs := batchTestFuncs{"plus_one": k}
	stmt := funcs.prepare(t, "SELECT plus_one(id), id FROM docs")
	docs := make([]string, 1025)
	for i := range docs {
		docs[i] = `{"id":5}`
	}
	src := FromSegment(mustSegment(t, docs...))
	e := Exec{Options: ExecOptions{Workers: 1, CustomFuncs: funcs}}
	defer e.Release()
	if _, err := stmt.RunInto(&e, src, nil); !errors.Is(err, ErrScalarType) || e.Result.RowCount != 0 {
		t.Fatalf("short output: got %d partial rows, err %v", e.Result.RowCount, err)
	}
	if _, err := stmt.RunInto(&e, src, nil); err != nil {
		t.Fatal(err)
	}
	if e.Result.RowCount != len(docs) {
		t.Fatalf("retry: got %d rows, want %d", e.Result.RowCount, len(docs))
	}
	if got, ok := e.Result.Columns[0].Cells[len(docs)-1].Int64(); !ok || got != 6 {
		t.Fatalf("retry: got last value %d, want 6", got)
	}
}

func TestExtensionBatchCancellation(t *testing.T) {
	var cancel CancelFlag
	funcs := batchTestFuncs{"cancel_me": ext.Int64Kernel(func(v int64) int64 {
		cancel.Cancel()
		return v
	})}
	stmt := funcs.prepare(t, "SELECT cancel_me(id) FROM docs")
	e := Exec{Options: ExecOptions{CustomFuncs: funcs, Cancel: &cancel}}
	defer e.Release()
	if _, err := stmt.RunInto(&e, FromSegment(mustSegment(t, `{"id":7}`)), nil); !errors.Is(err, ErrCanceled) || e.Result.RowCount != 0 {
		t.Fatalf("got %d rows, err %v", e.Result.RowCount, err)
	}
}

func TestExtensionBatchWideZeroAlloc(t *testing.T) {
	k := &batchTestProbe{Kernel: ext.Int64Kernel(func(x int64) int64 { return x * 2 })}
	funcs := batchTestFuncs{"double_it": k}
	// Each of the 24 projections needs the original input from column zero.
	stmt := funcs.prepare(t, "SELECT "+strings.Repeat("double_it(id),", 23)+"double_it(id) FROM docs")
	docs := make([]string, 1025)
	for i := range docs {
		docs[i] = `{"id":7}`
	}
	docs[1024] = `{"id":9}`
	src := FromSegment(mustSegment(t, docs...))
	e := Exec{Options: ExecOptions{Workers: 1, CustomFuncs: funcs}}
	defer e.Release()
	run := func() {
		if _, err := stmt.RunInto(&e, src, nil); err != nil {
			t.Fatal(err)
		}
	}
	run()
	if got := alloctest.PerRun(10, run); got != 0 {
		t.Fatalf("warm wide projection allocated %v times", got)
	}
	if k.calls == 0 || e.Result.RowCount != len(docs) || len(e.Result.Columns) != 24 {
		t.Fatalf("batch calls %d, rows %d, columns %d", k.calls, e.Result.RowCount, len(e.Result.Columns))
	}
	st := stmt.scalarStatement().extState
	if cap(st.staged) != 0 {
		t.Fatal("shared input required output staging")
	}
	for _, p := range st.widePlans {
		if p.fn != nil || p.args != nil {
			t.Fatal("the prepared statement retained a resolved kernel or its arguments")
		}
	}
	for _, column := range e.Result.Columns {
		for i, want := range []int64{14, 18} {
			if got, ok := column.Cells[i*1024].Int64(); !ok || got != want {
				t.Fatalf("chunk %d got %d, want %d", i, got, want)
			}
		}
	}
}

func TestExtensionBatchOverlappingColumns(t *testing.T) {
	// Every computed output would overwrite a later unmodified projection.
	// A full 1024-row copy of those inputs exceeds the retained scratch bound.
	const cols, rows = 32, 1024
	var names, projections, fields []string
	for i := range cols {
		name := fmt.Sprintf("v%d", i)
		names = append(names, name)
		projections = append(projections, "negate_it("+name+")")
		fields = append(fields, fmt.Sprintf(`"%s":%d`, name, i+1))
	}
	funcs := batchTestFuncs{"negate_it": ext.Int64Kernel(func(x int64) int64 { return -x })}
	stmt := funcs.prepare(t, "SELECT "+strings.Join(append(projections, names...), ",")+" FROM docs")
	docs := make([]string, rows)
	doc := "{" + strings.Join(fields, ",") + "}"
	for i := range docs {
		docs[i] = doc
	}
	src := FromSegment(mustSegment(t, docs...))
	e := Exec{Options: ExecOptions{Workers: 1, CustomFuncs: funcs}}
	defer e.Release()
	for range 2 {
		if _, err := stmt.RunInto(&e, src, nil); err != nil {
			t.Fatal(err)
		}
		if e.Result.RowCount != rows || len(e.Result.Columns) != 2*cols {
			t.Fatal("incomplete projection")
		}
		for i := range cols {
			for j, c := range e.Result.Columns[i].Cells {
				x, ok := c.Int64()
				y, original := e.Result.Columns[cols+i].Cells[j].Int64()
				if !ok || !original || x != -int64(i+1) || y != -x {
					t.Fatalf("column %d row %d: projected=%d original=%d", i, j, x, y)
				}
			}
		}
		st := stmt.scalarStatement().extState
		if n := int64(cap(st.staged)) * scalarCellBytes; n == 0 || n > batchStageBytes {
			t.Fatalf("retained staging bytes %d", n)
		}
	}
}
