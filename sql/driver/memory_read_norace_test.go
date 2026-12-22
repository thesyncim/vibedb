//go:build !race

package driver

import (
	"fmt"
	"strings"
	"testing"
)

func TestMemoryReadZeroAlloc(t *testing.T) {
	s := memoryViewSession(t)
	memoryViewExec(t, s, "CREATE SEQUENCE revisions")
	ctx := t.Context()
	for _, q := range []string{"SELECT score FROM high_scores", "SELECT h.score FROM high_scores h JOIN owners o ON o.item = h.id", "SELECT nextval('revisions')"} {
		t.Run(q, func(t *testing.T) {
			p, err := s.Prepare(ctx, q)
			if err != nil {
				t.Fatal(err)
			}
			defer p.Close()
			var cur Cursor
			run := func() {
				if err := p.QueryInto(ctx, nil, &cur); err != nil {
					t.Fatal(err)
				}
				if !cur.Next() || cur.Next() {
					t.Fatal("expected one row")
				}
				if err := cur.Close(); err != nil {
					t.Fatal(err)
				}
			}
			run()
			if got := testing.AllocsPerRun(1000, run); got != 0 {
				t.Fatalf("warm query allocated %g objects", got)
			}
		})
	}
}

func TestMemoryRefreshZeroAlloc(t *testing.T) {
	s := memoryViewSession(t)
	memoryViewExec(t, s, "CREATE MATERIALIZED VIEW frozen AS SELECT score FROM high_scores")
	ctx := t.Context()
	p, err := s.Prepare(ctx, "REFRESH MATERIALIZED VIEW frozen")
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	run := func() {
		if _, err := p.Exec(ctx, nil); err != nil {
			t.Fatal(err)
		}
	}
	run()
	run()
	if got := testing.AllocsPerRun(1000, run); got != 0 {
		t.Fatalf("warm refresh allocated %g", got)
	}
}

func TestMemoryRankedZeroAlloc(t *testing.T) {
	s := memorySearchSession(t)
	ctx := t.Context()
	var cur Cursor
	args := []any{"quantum"}
	const q = "SELECT id FROM posts WHERE title ==> ? ORDER BY SCORE() DESC LIMIT 1"
	run := func() {
		if err := s.QueryInto(ctx, q, args, &cur); err != nil {
			t.Fatal(err)
		}
		if !cur.Next() {
			t.Fatal("missing row")
		}
		if got, ok := cur.Cell(0).Int64(); !ok || got != 1 {
			t.Fatal(got)
		}
		if err := cur.Close(); err != nil {
			t.Fatal(err)
		}
	}
	run()
	if got := testing.AllocsPerRun(1000, run); got != 0 {
		t.Fatalf("warm ranked lookup allocated %g objects", got)
	}
}

func TestMemoryRankedChangingTermZeroAlloc(t *testing.T) {
	s := memorySearchSession(t)
	memoryViewExec(t, s, "INSERT INTO posts (id,title) VALUES (3,'physics')")
	run := changingTermLookup(t, s)
	run()
	run()
	if got := testing.AllocsPerRun(1000, run); got != 0 {
		t.Fatalf("warm alternating terms allocated %g objects", got)
	}
}

func TestMemoryLargeReadZeroAlloc(t *testing.T) {
	s := NewMemorySession()
	defer s.Close()
	memoryViewExec(t, s, "CREATE TABLE r (id INTEGER PRIMARY KEY, name TEXT)")
	const rows = 5000
	for at := 0; at < rows; at += 500 {
		values := make([]string, 500)
		for i := range values {
			values[i] = fmt.Sprintf("(%d, 'customer number %d')", at+i, at+i)
		}
		memoryViewExec(t, s, "INSERT INTO r VALUES "+strings.Join(values, ", "))
	}
	p, err := s.Prepare(t.Context(), "SELECT id, name FROM r")
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	var cur Cursor
	run := func() {
		if err := p.QueryInto(t.Context(), nil, &cur); err != nil {
			t.Fatal(err)
		}
		n := 0
		for cur.Next() {
			n++
		}
		if err := cur.Close(); err != nil || n != rows {
			t.Fatalf("read %d rows: %v", n, err)
		}
	}
	run()
	run()
	if got := testing.AllocsPerRun(20, run); got != 0 {
		t.Fatalf("a repeated read of %d rows allocated %g objects", rows, got)
	}
}
