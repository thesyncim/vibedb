//go:build !race

package driver

import (
	"strings"
	"testing"
)

// Count a complete lifecycle. An individual ns/op sample rounds occasional
// allocations down to zero, including a stray allocation on a page boundary.
func TestMemoryColumnSweepZeroAlloc(t *testing.T) {
	for _, step := range []int64{1, 37} {
		run := memoryColumnSweep(t, step)
		run()
		if got := testing.AllocsPerRun(3, run); got != 0 {
			t.Fatalf("step %d: %g allocations per complete %d-row sweep", step, got, 2*columnPageRows)
		}
	}
}

func BenchmarkMemoryColumnSweep(b *testing.B) {
	for _, test := range []struct {
		name string
		step int64
	}{{"consecutive", 1}, {"sparse", 37}} {
		b.Run(test.name, func(b *testing.B) {
			run := memoryColumnSweep(b, test.step)
			run()
			b.ReportAllocs()
			for b.Loop() {
				run()
			}
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*2*columnPageRows), "ns/row")
		})
	}
}

func memoryColumnSweep(t testing.TB, step int64) func() {
	s := columnSession(t)
	ctx := t.Context()
	const n = 2 * columnPageRows
	const batch = 64
	reset := runtimePrepare(t, s, "TRUNCATE facts")
	insert := runtimePrepare(t, s, insertFact+strings.Repeat(",(?,?,?)", batch-1))
	read := runtimePrepare(t, s, "SELECT label,n FROM facts WHERE id=?")
	update := runtimePrepare(t, s, "UPDATE facts SET n=? WHERE id=?")
	fixture := make([]any, n*3)
	labels := [...]string{"east", "west", "north", "south"}
	for i := range n {
		fixture[3*i], fixture[3*i+1], fixture[3*i+2] = int64(i)*step, int64(i%997), labels[i%4]
	}
	var cur Cursor
	var id, v int64
	args := []any{&v, &id}
	return func() {
		if _, err := reset.Exec(ctx, nil); err != nil {
			t.Fatal(err)
		}
		for i := 0; i < len(fixture); i += batch * 3 {
			if r, err := insert.Exec(ctx, fixture[i:i+batch*3]); err != nil || r.RowsAffected != batch {
				t.Fatalf("load %v %v", r, err)
			}
		}
		for i := range n {
			id = int64(i) * step
			v = -int64(i)
			if r, err := update.Exec(ctx, args); err != nil || r.RowsAffected != 1 {
				t.Fatalf("update %v %v", r, err)
			}
			if err := read.QueryInto(ctx, args[1:], &cur); err != nil || !cur.Next() {
				t.Fatalf("read %d: %v", i, err)
			}
			if label, ok := cur.Cell(0).Text(); !ok || label != labels[i%4] {
				t.Fatalf("label %d %q", i, label)
			}
			if val, ok := cur.Cell(1).Int64(); !ok || val != v {
				t.Fatalf("value %d %d", i, val)
			}
			if err := cur.Close(); err != nil {
				t.Fatal(err)
			}
		}
	}
}
