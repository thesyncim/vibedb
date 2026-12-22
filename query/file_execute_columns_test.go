package query

import (
	"fmt"
	"math/rand"
	"os"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/store/durable"
)

// columnCorpus stores documents whose members change kind, spelling and
// presence from page to page.
func columnCorpus(t *testing.T, documents int) *durable.Snapshot {
	t.Helper()
	rng := rand.New(rand.NewSource(7))
	values := []func(i int) string{
		func(i int) string { return fmt.Sprint(i % 97) },
		func(i int) string { return "null" },
		func(i int) string { return fmt.Sprintf(`%d.%02d`, i%50, i%7*10) },
		func(i int) string { return fmt.Sprintf(`"%d"`, i%50) },
		func(i int) string { return fmt.Sprintf(`"a\"b\u00e9%d"`, i%9) },
		func(i int) string { return fmt.Sprintf(`"it-%06d"`, i) },
		func(i int) string { return fmt.Sprint(i%2 == 0) },
		func(i int) string { return fmt.Sprintf(`{"k":%d,"s":["x",%d]}`, i%5, i) },
		func(i int) string { return "-0" },
		func(i int) string { return "1e2" },
		func(i int) string { return "9223372036854775807" },
		func(i int) string { return "[]" },
	}
	raw := make([][]byte, documents)
	for i := range documents {
		var b strings.Builder
		fmt.Fprintf(&b, `{"id":%d,"day":"2024-%02d-%02d","cat":"c%d"`, i, 1+i%12, 1+i%28, i%6)
		kinds := 1 + i*len(values)/documents // later pages mix more kinds
		for _, name := range []string{"a", "b"} {
			if rng.Intn(8) != 0 {
				fmt.Fprintf(&b, `,"%s":%s`, name, values[rng.Intn(kinds)](i))
			}
		}
		if i%3 != 0 {
			fmt.Fprintf(&b, `,"o":{"n":%d,"t":"v%d"}`, i%11, i%4)
		}
		if i%701 == 13 {
			fmt.Fprintf(&b, `,"wide":"%s"`, strings.Repeat("out of line ", 3000))
		}
		b.WriteByte('}')
		raw[i] = []byte(b.String())
	}
	file, err := os.CreateTemp(t.TempDir(), "columns-*")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = file.Close() })
	table, err := durable.Create(file, durable.Options{
		ResidentBytes: 64 << 20, Backend: durable.BackendPortable, MaxBatchDocuments: 128,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = table.Close() })
	for at := 0; at < documents; at += 100 {
		if err := table.Update(func(batch *durable.WriteBatch) error {
			for i := at; i < min(at+100, documents); i++ {
				if err := batch.Put(fmt.Appendf(nil, "key-%06d", i), raw[i]); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	snapshot, err := table.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = snapshot.Close() })
	return snapshot
}

// A scan of columns gives exactly what a scan of documents gives.
func TestColumnScanMatchesDocuments(t *testing.T) {
	queries := []*Query{
		Select(Count(), Sum("a"), Min("a"), Max("b"), Avg("b")).Where(Cmp("id", Ge, 100)),
		Select(Count("a"), Sum("id")).Where(Cmp("a", Lt, 40)),
		Select(Count(), Sum("o.n")).Where(And(Cmp("cat", Eq, "c3"), Cmp("day", Gt, "2024-05-01"))),
		Select(Count()).Where(Or(Cmp("a", Eq, "7"), Cmp("b", Eq, true))),
		Select(Path("cat"), Count(), Sum("a"), Max("day")).GroupBy("cat").OrderBy("cat", Asc),
		Select(Path("a"), Count()).GroupBy("a").OrderBy("a", Asc),
		Select(Path("o.t"), Path("b"), Count(), Min("id")).GroupBy("o.t", "b").OrderBy("o.t", Desc).OrderBy("b", Asc),
		Select(Path("id"), Path("a"), Path("b"), Path("o"), Path("day")).Where(Cmp("id", Lt, 900)).OrderBy("id", Desc),
		Select(Path("id"), Path("a")).OrderBy("a", Asc).OrderBy("id", Asc).Limit(50),
		Select(Path("day"), Path("nope")).Limit(9),
		Select(Path("id"), Path("o.t")).Where(Cmp("a", Eq, 13)),
		Select(Path("id"), Path("a")).Where(Cmp("id", Ge, 50)).Limit(20),
		Select(Count(), Sum("a"), Max("b")).Where(Cmp("cat", Eq, "none")),
	}
	for _, documents := range []int{1, 2, 63, 65, 4000} {
		snapshot := columnCorpus(t, documents)
		// A transaction that wrote nothing reads whole documents.
		unchanged := NewFileOverlaySource(&testFileOverlay{byKey: map[string]testFileOverlayEntry{}})
		for _, options := range []ExecOptions{{}, {Workers: 3, BatchRows: 7}} {
			exec := Exec{Options: options}
			for i, q := range queries {
				var documentsOnly Exec
				if err := q.RunInto(&documentsOnly, FromFileOverlay(snapshot, &unchanged)); err != nil {
					t.Fatalf("query %d: %v", i, err)
				}
				want := documentsOnly.Result
				for range 2 {
					if err := q.RunInto(&exec, FromFile(snapshot)); err != nil {
						t.Fatalf("%d documents, query %d: %v", documents, i, err)
					}
					if got, want := resultKey(exec.Result), resultKey(want); got != want {
						t.Fatalf("%d documents, query %d:\n got %.900s\nwant %.900s", documents, i, got, want)
					}
				}
			}
			exec.Release()
		}
	}
}

// Spans whose pages the summaries rule out add nothing to a result.
func TestColumnScanSkipsPages(t *testing.T) {
	file, err := os.CreateTemp(t.TempDir(), "columns-skip-*")
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	table, err := durable.Create(file, durable.Options{
		ResidentBytes: 64 << 20, Backend: durable.BackendPortable, MaxBatchDocuments: 128, SkipIndexes: []string{"/id"},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer table.Close()
	const documents = 6000
	for at := 0; at < documents; at += 100 {
		if err := table.Update(func(batch *durable.WriteBatch) error {
			for i := at; i < at+100; i++ {
				if err := batch.Put(fmt.Appendf(nil, "key-%06d", i), fmt.Appendf(nil, `{"id":%d,"v":"%d"}`, i, i%3)); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	snapshot, err := table.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer snapshot.Close()
	unchanged := NewFileOverlaySource(&testFileOverlay{byKey: map[string]testFileOverlayEntry{}})
	for _, workers := range []int{1, 4} {
		exec := Exec{Options: ExecOptions{Workers: workers, BatchRows: 200}}
		for _, from := range []int{0, 5900, documents} {
			q := Select(Count(), Max("v"), Sum("id")).Where(And(Cmp("id", Ge, from), Cmp("v", Ne, "9")))
			if err := q.RunInto(&exec, FromFile(snapshot)); err != nil {
				t.Fatal(err)
			}
			var want Exec
			if err := q.RunInto(&want, FromFileOverlay(snapshot, &unchanged)); err != nil {
				t.Fatal(err)
			}
			if got, want := resultKey(exec.Result), resultKey(want.Result); got != want {
				t.Fatalf("%d workers from %d: got %s, want %s", workers, from, got, want)
			}
			if total := exec.Stats.RowsScanned + exec.Stats.DataSkippedRows; total != documents ||
				from != 0 && exec.Stats.DataSkippedRows == 0 {
				t.Fatalf("%d workers from %d: scanned %d, skipped %d",
					workers, from, exec.Stats.RowsScanned, exec.Stats.DataSkippedRows)
			}
		}
		exec.Release()
	}
}

// One page can expand to far more than a batch: its rows leave in parts that
// fit, for every worker count, and come out in order.
func TestColumnScanHandsOverFullParts(t *testing.T) {
	file, err := os.CreateTemp(t.TempDir(), "columns-parts-*")
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	table, err := durable.Create(file, durable.Options{
		ResidentBytes: 64 << 20, Backend: durable.BackendPortable, MaxBatchDocuments: 128,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer table.Close()
	wide := strings.Repeat("w", 900)
	for at := 0; at < 6000; at += 100 {
		if err := table.Update(func(batch *durable.WriteBatch) error {
			for i := at; i < at+100; i++ {
				doc := fmt.Appendf(nil, `{"id":%d,"wide":"%s%d"}`, i, wide, i%3)
				if err := batch.Put(fmt.Appendf(nil, "key-%06d", i), doc); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	snapshot, err := table.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer snapshot.Close()
	unchanged := NewFileOverlaySource(&testFileOverlay{byKey: map[string]testFileOverlayEntry{}})
	for i, q := range []*Query{
		Select(Path("id"), Path("wide")),
		Select(Path("id"), Path("wide")).OrderBy("wide", Desc).OrderBy("id", Asc),
		Select(Path("id"), Path("wide")).Where(Cmp("id", Ge, 100)).Limit(3000),
		Select(Path("id"), Path("wide"), Count()).GroupBy("id", "wide").OrderBy("id", Desc).Limit(700),
	} {
		var want Exec
		if err := q.RunInto(&want, FromFileOverlay(snapshot, &unchanged)); err != nil {
			t.Fatal(err)
		}
		for _, workers := range []int{1, 4} {
			exec := Exec{Options: ExecOptions{
				Workers: workers, MemoryBytes: 1 << 20, SpillDirectory: t.TempDir(),
			}}
			for range 2 {
				if err := q.RunInto(&exec, FromFile(snapshot)); err != nil {
					t.Fatalf("query %d, %d workers: %v", i, workers, err)
				}
				if resultKey(exec.Result) != resultKey(want.Result) {
					t.Fatalf("query %d, %d workers: the results differ", i, workers)
				}
				if exec.Stats.Batches < 4 {
					t.Fatalf("query %d, %d workers: %+v", i, workers, exec.Stats)
				}
			}
			exec.Release()
		}
		want.Release()
	}
}

func TestColumnScanIntRawPredicates(t *testing.T) {
	file, err := os.CreateTemp(t.TempDir(), "columns-raw-*")
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	table, err := durable.Create(file, durable.Options{
		ResidentBytes: 64 << 20, Backend: durable.BackendPortable, MaxBatchDocuments: 64,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer table.Close()
	if err := table.Update(func(batch *durable.WriteBatch) error {
		docs := []string{
			`{"id":1,"meta":{"a":1}}`,
			`{"id":2,"meta":{"a":2}}`,
			`{"id":3,"meta":null}`,
			`{"id":4,"meta":{}}`,
			`{"id":5}`,
			`{"id":6,"meta":{"a":1}}`,
		}
		for i, doc := range docs {
			if err := batch.Put(fmt.Appendf(nil, "k-%d", i+1), []byte(doc)); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	snapshot, err := table.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer snapshot.Close()
	unchanged := NewFileOverlaySource(&testFileOverlay{byKey: map[string]testFileOverlayEntry{}})
	for _, q := range []*Query{
		Select(Path("id")).Where(Contains("/meta/a", "1")).OrderBy("id", Asc),
		Select(Path("id")).Where(Not(Contains("/meta/a", "1"))).OrderBy("id", Asc),
		Select(Path("id")).Where(And(Exists("/meta/a"), Not(Contains("/meta/a", "1")))).OrderBy("id", Asc),
	} {
		var got, want Exec
		if err := q.RunInto(&got, FromFile(snapshot)); err != nil {
			t.Fatal(err)
		}
		if err := q.RunInto(&want, FromFileOverlay(snapshot, &unchanged)); err != nil {
			t.Fatal(err)
		}
		if resultKey(got.Result) != resultKey(want.Result) {
			t.Fatalf("got %s, want %s", resultKey(got.Result), resultKey(want.Result))
		}
		got.Release()
		want.Release()
	}
}
