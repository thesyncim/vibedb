package query

import (
	"fmt"
	"os"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/internal/alloctest"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
)

func scanBenchKey(i int) string { return fmt.Sprintf("key-%05d", i) }

func scanBenchDoc(i int) []byte {
	return fmt.Appendf(nil, `{"id":%d,"bucket":%d,"score":%d,"label":"lbl-%05d","active":%t}`,
		i, i%13, i*7%4099, i, i%3 != 0)
}

func scanBenchSnapshot(tb testing.TB, n int) *durable.Snapshot {
	tb.Helper()
	file, err := os.CreateTemp(tb.TempDir(), "query-file-scan-*")
	if err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(func() { _ = file.Close() })
	source := &store.Table{}
	for i := range n {
		if _, err := source.Put([]byte(scanBenchKey(i)), scanBenchDoc(i)); err != nil {
			tb.Fatal(err)
		}
	}
	if _, err := durable.CreateFromPrimary(source, file, durable.Options{}); err != nil {
		tb.Fatal(err)
	}
	table, err := durable.Open(file, durable.Options{})
	if err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(func() { _ = table.Close() })
	snapshot, err := table.Snapshot()
	if err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(func() { _ = snapshot.Close() })
	return snapshot
}

// scanShape is one statement over the general batched path.
type scanShape struct {
	name string
	run  func(*Exec) error
	rows int
}

// scanShapes reads a table of n rows as it is, and with a transaction that
// replaced every eighth row, deleted another eighth and inserted as many.
func scanShapes(tb testing.TB, n int) []scanShape {
	snapshot := scanBenchSnapshot(tb, n)
	overlay := &testFileOverlay{byKey: map[string]testFileOverlayEntry{}}
	write := func(e testFileOverlayEntry) {
		overlay.byKey[e.key] = e
		overlay.entries = append(overlay.entries, e)
	}
	for i := 0; i < n; i += 8 {
		write(testFileOverlayEntry{key: scanBenchKey(i), doc: scanBenchDoc(i), present: true})
		if i+1 < n {
			write(testFileOverlayEntry{key: scanBenchKey(i + 1)})
			overlay.delta--
		}
		write(testFileOverlayEntry{key: scanBenchKey(n + i), doc: scanBenchDoc(n + i), present: true, insert: true})
		overlay.delta++
	}
	holder := NewFileOverlaySource(overlay)
	filter := Select(Path("id"), Path("label")).Where(Cmp("score", Ge, 0)).OrderBy("label", Desc).Limit(5)
	group := Select(Path("bucket"), Count(), Sum("score")).GroupBy("bucket")
	staged := n + int(overlay.delta)
	return []scanShape{
		{"filter", func(e *Exec) error { return filter.RunInto(e, FromFile(snapshot)) }, min(n, 5)},
		{"group", func(e *Exec) error { return group.RunInto(e, FromFile(snapshot)) }, min(n, 13)},
		{"filter-staged", func(e *Exec) error { return filter.RunInto(e, FromFileOverlay(snapshot, &holder)) }, min(staged, 5)},
		{"group-staged", func(e *Exec) error { return group.RunInto(e, FromFileOverlay(snapshot, &holder)) }, min(staged, 13)},
	}
}

func BenchmarkFileScan(b *testing.B) {
	for _, n := range []int{1, 32, 4096} {
		for _, s := range scanShapes(b, n) {
			b.Run(fmt.Sprintf("%s/%d", s.name, n), func(b *testing.B) {
				exec := Exec{Options: ExecOptions{Workers: 1}}
				defer exec.Release()
				for range 8 {
					if err := s.run(&exec); err != nil || exec.Result.RowCount != s.rows {
						b.Fatalf("%d rows, %v", exec.Result.RowCount, err)
					}
				}
				b.ReportAllocs()
				b.ResetTimer()
				for range b.N {
					if err := s.run(&exec); err != nil {
						b.Fatal(err)
					}
				}
			})
		}
	}
}

// A warm scan allocates nothing, per row or per statement, with and without
// a transaction's writes.
func TestFileScanAllocs(t *testing.T) {
	// An idle non-nil CancelFlag keeps unattached scans from triggering
	// PromoteAndRefreshAutoSidecar's debounced background worker, whose
	// allocations would pollute global testing.AllocsPerRun counts.
	var cancel CancelFlag
	for _, n := range []int{1, 32, 4096} {
		for _, s := range scanShapes(t, n) {
			exec := Exec{Options: ExecOptions{Workers: 1, Cancel: &cancel}}
			run := func() {
				if err := s.run(&exec); err != nil || exec.Result.RowCount != s.rows {
					t.Fatalf("%s/%d: %d rows, %v", s.name, n, exec.Result.RowCount, err)
				}
			}
			for range 8 {
				run()
			}
			if allocs := alloctest.PerRun(20, run); allocs != 0 {
				t.Errorf("%s/%d: %.0f allocs per warm run, want 0", s.name, n, allocs)
			}
			exec.Release()
		}
	}
}

// Rows that fit in one batch are reduced on the calling goroutine: no pool is
// started for them, whatever Workers says, and an Exec can go back and forth.
func TestFileScanOneBatchRunsInline(t *testing.T) {
	small, large := scanShapes(t, 32), scanShapes(t, 64)
	exec := Exec{Options: ExecOptions{Workers: 4, BatchRows: 40, BatchBytes: 512}}
	defer exec.Release()
	run := func(s scanShape) string {
		t.Helper()
		if err := s.run(&exec); err != nil || exec.Result.RowCount != s.rows {
			t.Fatalf("%s: %d rows, %v", s.name, exec.Result.RowCount, err)
		}
		return resultKey(exec.Result)
	}
	for range 2 {
		for i, s := range small {
			if s.name == "group" {
				continue // the integer lane answers it
			}
			got := run(s)
			if exec.Stats.Workers != 1 || exec.Stats.Batches < 2 {
				t.Fatalf("%s: %d workers, %d batches", s.name, exec.Stats.Workers, exec.Stats.Batches)
			}
			if len(exec.file.workers) != 1 || exec.file.pool.job.p != nil {
				t.Fatalf("%s: %d workers held", s.name, len(exec.file.workers))
			}
			one := Exec{Options: ExecOptions{Workers: 1, BatchRows: 5}}
			if err := s.run(&one); err != nil || resultKey(one.Result) != got {
				t.Fatalf("%s: inline %s, pooled %s, %v", s.name, got, resultKey(one.Result), err)
			}
			one.Release()
			run(large[i])
			// Column scans wake no more workers than they have batches.
			want := 2
			if strings.HasSuffix(s.name, "-staged") {
				want = 4
			}
			if exec.Stats.Workers != want {
				t.Fatalf("%s: %d workers for the larger table", s.name, exec.Stats.Workers)
			}
		}
	}
}
