package query

import (
	"fmt"
	"runtime"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/storemem"
	"github.com/thesyncim/vibedb/store"
)

// borrowRows is the document count of the borrowed table: enough that its
// anonymous blocks dominate any other mapping the package holds.
const borrowRows = 4096

// runOverDroppedSnapshot builds a heap table whose bytes live in anonymous
// blocks, runs src over it, and returns only the execution: nothing the
// caller holds references the table except what the result keeps.
//
//go:noinline
func runOverDroppedSnapshot(t *testing.T, run func(*Exec, Source) (Cursor, error)) (*Exec, Cursor) {
	t.Helper()
	builder, err := store.NewBuilder(store.Options{})
	if err != nil {
		t.Fatal(err)
	}
	for i := range borrowRows {
		doc := fmt.Sprintf(`{"id":%d,"v":"row-%06d-%0200d"}`, i, i, i)
		if err := builder.Append([]byte(fmt.Sprintf("k%08d", i)), []byte(doc)); err != nil {
			t.Fatal(err)
		}
	}
	collection, err := builder.Build()
	if err != nil {
		t.Fatal(err)
	}
	snapshot, err := collection.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	e := new(Exec)
	cur, err := run(e, FromNamedSnapshots([]NamedSnapshot{{Name: "t", Snapshot: snapshot}}, "t"))
	if err != nil {
		t.Fatal(err)
	}
	return e, cur
}

func collectGarbage() {
	for range 4 {
		runtime.GC()
		time.Sleep(time.Millisecond)
	}
}

// TestResultKeepsBorrowedHeapTableAlive drops every reference to a heap
// table except the result whose cells point into it, then collects garbage.
// The table's anonymous blocks must stay mapped until the result is
// released, and must be unmapped after it.
func TestResultKeepsBorrowedHeapTableAlive(t *testing.T) {
	statement, err := PrepareStatement(`SELECT v FROM t`)
	if err != nil {
		t.Fatal(err)
	}
	query := Select(Path("v"))
	for _, tc := range []struct {
		name string
		run  func(*Exec, Source) (Cursor, error)
	}{
		{"statement", func(e *Exec, src Source) (Cursor, error) { return statement.RunInto(e, src, nil) }},
		{"query", func(e *Exec, src Source) (Cursor, error) {
			if err := query.RunInto(e, src); err != nil {
				return Cursor{}, err
			}
			return Cursor{}, nil
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			collectGarbage()
			before := storemem.MappedBytes()
			e, cur := runOverDroppedSnapshot(t, tc.run)
			live := storemem.MappedBytes()
			if live <= before {
				t.Skip("heap tables are not mapped outside the Go heap on this platform")
			}
			for range 3 {
				collectGarbage()
				if got := storemem.MappedBytes(); got < live {
					t.Fatalf("borrowed table unmapped under a live result: %d -> %d mapped bytes", live, got)
				}
			}
			column := e.Result.Columns[0]
			if e.Result.RowCount != borrowRows {
				t.Fatalf("rows = %d, want %d", e.Result.RowCount, borrowRows)
			}
			for i := range e.Result.RowCount {
				want := fmt.Sprintf("row-%06d-%0200d", i, i)
				if got, _ := column.Cells[i].Text(); got != want {
					t.Fatalf("row %d = %q, want %q", i, got, want)
				}
			}
			_ = cur
			e.Release()
			deadline := time.Now().Add(10 * time.Second)
			for storemem.MappedBytes() >= live {
				if time.Now().After(deadline) {
					t.Fatalf("released result still pins the table: %d mapped bytes", storemem.MappedBytes())
				}
				collectGarbage()
			}
		})
	}
}
