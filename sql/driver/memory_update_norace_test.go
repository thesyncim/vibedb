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

// Count complete sweeps. Per-call rounding would hide one allocation
// whenever a number changes width across different primary keys.
func TestMemoryVariableWidthSweepZeroAlloc(t *testing.T) {
	for _, step := range []int64{1, 37} {
		s := NewMemorySession()
		ctx := t.Context()
		memoryViewExec(t, s, "CREATE TABLE sweep(id INTEGER PRIMARY KEY,score INTEGER NOT NULL)")
		var id, score int64
		insert, err := s.Prepare(ctx, "INSERT INTO sweep(id,score) VALUES (?,?)")
		if err != nil {
			t.Fatal(err)
		}
		args := []any{&id, &score}
		for i := range 256 {
			id = int64(i) * step
			if _, err := insert.Exec(ctx, args); err != nil {
				t.Fatal(err)
			}
		}
		insert.Close()
		update, err := s.Prepare(ctx, "UPDATE sweep SET score=? WHERE id=?")
		if err != nil {
			t.Fatal(err)
		}
		args[0], args[1] = &score, &id
		sweep := func() {
			for round := range 2 {
				score = int64(9999 * round)
				for i := range 256 {
					id = int64(i) * step
					if r, err := update.Exec(ctx, args); err != nil || r.RowsAffected != 1 {
						t.Fatalf("update %d: %v", id, err)
					}
				}
			}
		}
		if n := testing.AllocsPerRun(3, sweep); n != 0 {
			t.Fatalf("step %d: %g allocations per 512 updates", step, n)
		}
		update.Close()
		memoryViewInt(t, s, "SELECT score FROM sweep WHERE id=0", 9999)
		if err := s.Close(); err != nil {
			t.Fatal(err)
		}
	}
}

// A one-row UPDATE of a unique column checks the directory and moves its
// entry without allocating.
func TestMemoryUniqueUpdateZeroAlloc(t *testing.T) {
	s := NewMemorySession()
	defer s.Close()
	ctx := t.Context()
	memoryViewExec(t, s, "CREATE TABLE sweep(id INTEGER PRIMARY KEY,score INTEGER UNIQUE)")
	var id, score int64
	args := []any{&id, &score}
	insert, err := s.Prepare(ctx, "INSERT INTO sweep(id,score) VALUES (?,?)")
	if err != nil {
		t.Fatal(err)
	}
	defer insert.Close()
	for id = range 256 {
		score = id
		if _, err := insert.Exec(ctx, args); err != nil {
			t.Fatal(err)
		}
	}
	update, err := s.Prepare(ctx, "UPDATE sweep SET score=? WHERE id=?")
	if err != nil {
		t.Fatal(err)
	}
	defer update.Close()
	args[0], args[1] = &score, &id
	sweep := func() {
		for round := range int64(2) {
			for id = range 256 {
				score = id + 1000*round
				if r, err := update.Exec(ctx, args); err != nil || r.RowsAffected != 1 {
					t.Fatalf("update %d: %v", id, err)
				}
			}
		}
	}
	sweep()
	if n := testing.AllocsPerRun(3, sweep); n != 0 {
		t.Fatalf("%g allocations per 512 updates", n)
	}
	memoryViewInt(t, s, "SELECT score FROM sweep WHERE id=7", 1007)
}
