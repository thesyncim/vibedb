package query

import (
	"fmt"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb-ext/alloctest"
)

func TestSQLDistinctOnOrderedRunsWarmZeroAlloc(t *testing.T) {
	const groups, offset, limit = 2048, 2000, 7
	// Each 160-byte key occurs twice. Separate the duplicates and put the
	// larger IDs first so only the ORDER BY tie-breaker selects the winners.
	pad := strings.Repeat("x", 156)
	docs := make([]string, 0, 2*groups)
	for pass := range 2 {
		for g := groups - 1; g >= 0; g-- {
			docs = append(docs, fmt.Sprintf(`{"k":"%04d%s","id":%d}`, g, pad, 2*g+1-pass))
		}
	}
	src := FromSegment(buildTestSegment(t, docs))
	e := Exec{Options: ExecOptions{Workers: 1}}
	defer e.Release()

	// Measure the ordered input, including the hidden key, independently
	// of cell layout. Deduplication needs only the current run.
	input, err := PrepareStatement("SELECT id, k FROM docs ORDER BY k, id")
	if err != nil {
		t.Fatal(err)
	}
	defer input.Release()
	if _, err := input.RunInto(&e, src, nil); err != nil {
		t.Fatal(err)
	}
	inputBytes := e.Result.RetainedBytes()
	stmt, err := PrepareStatement(`SELECT DISTINCT ON (k) id FROM docs ORDER BY k, id LIMIT 7 OFFSET 2000`)
	if err != nil {
		t.Fatal(err)
	}
	defer stmt.Release()
	run := func() {
		cur, err := stmt.RunInto(&e, src, nil)
		if err != nil {
			t.Fatal(err)
		}
		if cur.Width() != 1 {
			t.Fatalf("got %d columns, want only id", cur.Width())
		}
		for i := range limit {
			if !cur.Next() {
				t.Fatalf("missing row %d", i)
			}
			want := int64(2 * (offset + i))
			if got, ok := cur.Cell(0).Int64(); !ok || got != want {
				t.Fatalf("row %d got id=%d, want %d", i, got, want)
			}
		}
		if cur.Next() {
			t.Fatal("extra row after LIMIT")
		}
	}
	run()
	if got := alloctest.PerRun(10, run); got != 0 {
		t.Errorf("warm ordered DISTINCT ON allocated %v times per run", got)
	}
	e.Options.IntermediateBytes = inputBytes + 4<<10
	run()
}
