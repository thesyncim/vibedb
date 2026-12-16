//go:build !race

package driver

import "testing"

func TestMemoryMutationCTEZeroAlloc(t *testing.T) {
	s := memoryViewSession(t)
	ctx := t.Context()
	p, err := s.Prepare(ctx, "WITH bumped AS (UPDATE scores SET score=score+1 WHERE id=2 RETURNING score) SELECT score FROM bumped")
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	var cur Cursor
	want := int64(20)
	run := func() {
		want++
		if err := p.QueryInto(ctx, nil, &cur); err != nil {
			t.Fatal(err)
		}
		if !cur.Next() {
			t.Fatal("no row")
		}
		if got, ok := cur.Cell(0).Int64(); !ok || got != want || cur.Next() {
			t.Fatalf("got %d, want %d", got, want)
		}
		if err := cur.Close(); err != nil {
			t.Fatal(err)
		}
	}
	run()
	if got := testing.AllocsPerRun(1000, run); got != 0 {
		t.Fatalf("warm point UPDATE allocated %g objects", got)
	}
}
