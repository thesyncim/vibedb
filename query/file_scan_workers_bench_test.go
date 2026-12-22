package query

import (
	"fmt"
	"runtime"
	"testing"
)

// BenchmarkFileScanWorkers reads tables that take more than one batch, or
// just one, with one worker and with all of them.
func BenchmarkFileScanWorkers(b *testing.B) {
	shapes := []struct {
		name string
		q    *Query
	}{
		{"top", Select(Path("id"), Path("label")).Where(Cmp("score", Ge, 0)).OrderBy("label", Desc).Limit(5)},
		{"sum", Select(Count(), Sum("score")).Where(And(Cmp("active", Eq, true), Cmp("bucket", Lt, 7)))},
		{"group", Select(Path("active"), Count(), Sum("score")).GroupBy("active")},
		{"group-many", Select(Path("label"), Count(), Sum("score")).GroupBy("label").OrderBy("label", Asc).Limit(5)},
		{"rare", Select(Path("id"), Path("label")).Where(Cmp("label", Eq, "lbl-00077"))},
	}
	for _, n := range []int{1, 32, 4096, 1 << 20} {
		b.Run(fmt.Sprint(n), func(b *testing.B) {
			snapshot := scanBenchSnapshot(b, n)
			for _, s := range shapes {
				if n > 4096 && s.name == "group-many" {
					continue // a million groups measure the result, not the scan
				}
				for _, workers := range []int{1, runtime.GOMAXPROCS(0)} {
					b.Run(fmt.Sprintf("%s/w%d", s.name, workers), func(b *testing.B) {
						exec := Exec{Options: ExecOptions{Workers: workers}}
						defer exec.Release()
						for range 2 {
							if err := s.q.RunInto(&exec, FromFile(snapshot)); err != nil {
								b.Fatal(err)
							}
						}
						b.ReportAllocs()
						b.ResetTimer()
						for range b.N {
							if err := s.q.RunInto(&exec, FromFile(snapshot)); err != nil {
								b.Fatal(err)
							}
						}
					})
				}
			}
		})
	}
}
