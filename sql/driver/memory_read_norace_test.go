//go:build !race

package driver

import "testing"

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
