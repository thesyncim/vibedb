package query

import (
	"fmt"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	"os"
	"testing"
)

type evenFileKeyFilter struct{ none bool }

func (f *evenFileKeyFilter) Keep(key []byte) bool { return !f.none && len(key) == 2 && key[1]%2 == 0 }

func TestFileFilterPrecedesCountOrderLimitAndIndexedPredicate(t *testing.T) {
	f, err := os.CreateTemp(t.TempDir(), "filter")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	c, err := durable.Create(f, durable.Options{Table: store.Options{ChunkDocuments: 2}, Indexes: []store.IndexDefinition{{Name: "active", Paths: []string{"/active"}}}})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	for i := 0; i < 6; i++ {
		if _, err := c.Put([]byte(fmt.Sprintf("k%d", i)), []byte(fmt.Sprintf(`{"id":%d,"active":true}`, i))); err != nil {
			t.Fatal(err)
		}
	}
	snap, err := c.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer snap.Close()
	filter := evenFileKeyFilter{}
	source := NewFileFilterSource(&filter)
	for _, test := range []struct{ sql, want string }{
		{`SELECT COUNT(*) FROM docs`, "3"},
		{`SELECT COUNT(*) FROM docs WHERE active = true`, "3"},
		{`SELECT id FROM docs ORDER BY id DESC LIMIT 1`, "4"},
		{`SELECT SUM(id) FROM docs`, "6"},
	} {
		t.Run(test.sql, func(t *testing.T) {
			statement, err := PrepareStatement(test.sql)
			if err != nil {
				t.Fatal(err)
			}
			defer statement.Release()
			var exec Exec
			defer exec.Release()
			cursor, err := statement.RunInto(&exec, FromFileFiltered(snap, &source), nil)
			if err != nil {
				t.Fatal(err)
			}
			if !cursor.Next() || string(cursor.Cell(0).AppendJSON(nil)) != test.want {
				t.Fatalf("unexpected result %v", exec.Result)
			}
			if cursor.Next() {
				t.Fatal("extra row")
			}
		})
	}
	filter.none = true
	var exec Exec
	defer exec.Release()
	q := Select(Count())
	if err := q.RunInto(&exec, FromFileFiltered(snap, &source)); err != nil {
		t.Fatal(err)
	}
	if got := string(exec.Result.Columns[0].Cells[0].AppendJSON(nil)); got != "0" {
		t.Fatalf("empty filtered count=%s", got)
	}
}

// A key filter on a key range hides the rows the reader does not own, also
// when the range goes through the batched executor.
func TestFileRangeKeyFilterInBatches(t *testing.T) {
	snapshot := scanBenchSnapshot(t, 100)
	want, sum := 0, 0
	for i := 11; i < 80; i++ {
		if (oddKeyFilter{}).Keep([]byte(scanBenchKey(i))) {
			want++
			sum += i
		}
	}
	lower, upper := []byte(scanBenchKey(10)), []byte(scanBenchKey(80))
	source := NewFileRangeSource(lower, upper, true)
	source.BindKeyFilter(oddKeyFilter{})
	exec := Exec{Options: ExecOptions{Workers: 2, BatchRows: 4}}
	defer exec.Release()
	if err := Select(Count(), Sum("id")).RunInto(&exec, FromFileRange(snapshot, &source)); err != nil {
		t.Fatal(err)
	}
	if exec.Stats.Batches < 2 {
		t.Fatalf("did not run in batches: %+v", exec.Stats)
	}
	if got := resultKey(exec.Result); exec.Result.Columns[0].Cells[0].String() != fmt.Sprint(want) ||
		exec.Result.Columns[1].Cells[0].String() != fmt.Sprint(sum) {
		t.Fatalf("got %q, want %d rows with sum %d", got, want, sum)
	}
}

type oddKeyFilter struct{}

func (oddKeyFilter) Keep(key []byte) bool { return key[len(key)-1]%2 == 1 }
