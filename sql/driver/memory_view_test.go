package driver

import (
	"errors"
	"testing"
)

func memoryViewSession(t testing.TB) *Session {
	t.Helper()
	s := NewMemorySession()
	t.Cleanup(func() {
		if err := s.Close(); err != nil {
			t.Error(err)
		}
	})
	memoryViewExec(t, s,
		"CREATE TABLE scores (id INTEGER PRIMARY KEY, score INTEGER)",
		"CREATE TABLE owners (id INTEGER PRIMARY KEY, item INTEGER)",
		"INSERT INTO scores (id,score) VALUES (1,10),(2,20)",
		"INSERT INTO owners (id,item) VALUES (8,2)",
		"CREATE VIEW high_scores AS SELECT id, score FROM scores WHERE score >= 20",
	)
	return s
}

func memoryViewExec(t testing.TB, s *Session, queries ...string) {
	t.Helper()
	for _, q := range queries {
		if _, err := s.Exec(t.Context(), q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
}

func memoryViewInt(t *testing.T, s *Session, q string, want int64) {
	t.Helper()
	cur, err := s.Query(t.Context(), q)
	if err != nil {
		t.Fatalf("%s: %v", q, err)
	}
	defer cur.Close()
	if !cur.Next() {
		t.Fatalf("%s: missing row", q)
	}
	if got, ok := cur.Cell(0).Int64(); !ok || got != want || cur.Next() {
		t.Fatalf("%s: expected one row with %d, got %d", q, want, got)
	}
}

func TestMemoryViewJoin(t *testing.T) {
	s := memoryViewSession(t)
	memoryViewExec(t, s,
		"CREATE VIEW ranked (item, points) AS SELECT id, score FROM high_scores",
		"CREATE VIEW leaderboard AS SELECT o.id AS owner, h.score AS score FROM owners o JOIN high_scores h ON h.id = o.item",
	)
	memoryViewInt(t, s, "SELECT r.points FROM ranked r JOIN owners o ON o.item = r.item WHERE o.id = 8", 20)
	memoryViewInt(t, s, "SELECT score FROM leaderboard WHERE owner = 8", 20)
	memoryViewExec(t, s, "UPDATE scores SET score = 30 WHERE id = 2")
	memoryViewInt(t, s, "SELECT points FROM ranked", 30)
	memoryViewExec(t, s, "CREATE TABLE copy_scores (id INTEGER PRIMARY KEY, score INTEGER)",
		"INSERT INTO copy_scores (id,score) SELECT id,score FROM high_scores")
	memoryViewInt(t, s, "SELECT score FROM copy_scores", 30)
}

func TestMemoryViewRollback(t *testing.T) {
	s := memoryViewSession(t)
	ctx := t.Context()
	memoryViewExec(t, s, "CREATE VIEW ranked AS SELECT score FROM high_scores")
	p, err := s.Prepare(ctx, "SELECT score FROM ranked")
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	if err := s.Begin(ctx, TxOptions{}); err != nil {
		t.Fatal(err)
	}
	memoryViewExec(t, s, "CREATE OR REPLACE VIEW high_scores AS SELECT id, score FROM scores WHERE score < 20")
	memoryViewInt(t, s, "SELECT score FROM ranked", 10)
	if err := s.Savepoint(ctx, "mark"); err != nil {
		t.Fatal(err)
	}
	memoryViewExec(t, s, "DROP VIEW ranked", "DROP VIEW high_scores", "CREATE VIEW alternate AS SELECT id FROM owners")
	if err := s.RollbackTo(ctx, "mark"); err != nil {
		t.Fatal(err)
	}
	memoryViewInt(t, s, "SELECT score FROM ranked", 10)
	if err := s.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	cur, err := p.Query(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	if !cur.Next() {
		t.Fatal("missing row after rollback")
	}
	if n, ok := cur.Cell(0).Int64(); !ok || n != 20 {
		t.Fatalf("rollback: %d", n)
	}
	if err := cur.Close(); err != nil {
		t.Fatal(err)
	}
	if err := s.Begin(ctx, TxOptions{}); err != nil {
		t.Fatal(err)
	}
	memoryViewExec(t, s, "CREATE OR REPLACE VIEW high_scores AS SELECT id, score FROM scores WHERE score < 20")
	if err := s.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := p.Query(ctx, nil); !errors.Is(err, ErrViewChanged) {
		t.Fatalf("stale plan: %v", err)
	}
	memoryViewInt(t, s, "SELECT score FROM ranked", 10)
}

func TestMemoryViewRestrictions(t *testing.T) {
	s := memoryViewSession(t)
	memoryViewExec(t, s, "CREATE VIEW ranked AS SELECT score FROM high_scores")
	for _, tc := range []struct {
		q    string
		want error
	}{
		{"DROP TABLE scores", ErrDependentObjects},
		{"DROP VIEW high_scores", ErrDependentObjects},
		{"CREATE VIEW ranked AS SELECT id FROM owners", ErrViewExists},
		{"CREATE VIEW scores AS SELECT id FROM owners", ErrViewExists},
		{"CREATE TABLE ranked (id INTEGER PRIMARY KEY)", ErrTableExists},
		{"DROP VIEW IF EXISTS scores", ErrWrongObjectType},
		{"DROP TABLE IF EXISTS ranked", ErrWrongObjectType},
		{"DELETE FROM ranked", ErrWrongObjectType},
		{"CREATE VIEW bad AS SELECT id FROM missing", ErrTableNotFound},
	} {
		if _, err := s.Exec(t.Context(), tc.q); !errors.Is(err, tc.want) {
			t.Errorf("%s: got %v want %v", tc.q, err, tc.want)
		}
	}
	memoryViewInt(t, s, "SELECT score FROM ranked", 20)
	memoryViewExec(t, s, "DROP VIEW ranked", "DROP VIEW IF EXISTS ranked", "DROP VIEW high_scores", "DROP TABLE scores")
}

func BenchmarkMemoryView(b *testing.B) {
	for _, tc := range []struct{ name, q string }{
		{"base", "SELECT score FROM scores WHERE score >= 20"},
		{"view", "SELECT score FROM high_scores"},
		{"join", "SELECT h.score FROM high_scores h JOIN owners o ON o.item = h.id"},
	} {
		b.Run(tc.name, func(b *testing.B) {
			s := memoryViewSession(b)
			ctx := b.Context()
			p, err := s.Prepare(ctx, tc.q)
			if err != nil {
				b.Fatal(err)
			}
			defer p.Close()
			var cur Cursor
			run := func() {
				if err := p.QueryInto(ctx, nil, &cur); err != nil {
					b.Fatal(err)
				}
				if !cur.Next() {
					b.Fatal("no row")
				}
				if n, ok := cur.Cell(0).Int64(); !ok || n != 20 || cur.Next() {
					b.Fatal(n)
				}
				if err := cur.Close(); err != nil {
					b.Fatal(err)
				}
			}
			run()
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				run()
			}
		})
	}
}

func TestMemoryReadSnapshotInvalidation(t *testing.T) {
	s := memoryViewSession(t)
	ctx := t.Context()
	const q = "SELECT score FROM high_scores"
	memoryViewInt(t, s, q, 20)
	if err := s.Begin(ctx, TxOptions{}); err != nil {
		t.Fatal(err)
	}
	memoryViewExec(t, s, "UPDATE scores SET score = 30 WHERE id = 2")
	memoryViewInt(t, s, q, 30)
	if err := s.Savepoint(ctx, "mark"); err != nil {
		t.Fatal(err)
	}
	memoryViewInt(t, s, "UPDATE scores SET score = 40 WHERE id = 2 RETURNING score", 40)
	memoryViewInt(t, s, q, 40)
	if err := s.RollbackTo(ctx, "mark"); err != nil {
		t.Fatal(err)
	}
	memoryViewInt(t, s, q, 30)
	if err := s.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	memoryViewInt(t, s, q, 20)
}

func TestMemoryMaterializedView(t *testing.T) {
	s := memoryViewSession(t)
	ctx := t.Context()
	const q = "SELECT score FROM frozen"
	memoryViewExec(t, s, "CREATE MATERIALIZED VIEW frozen AS SELECT score FROM high_scores WITH NO DATA")
	if _, err := s.Query(ctx, q); !errors.Is(err, ErrMaterializedViewNotPopulated) {
		t.Fatal(err)
	}
	memoryViewExec(t, s, "REFRESH MATERIALIZED VIEW frozen", "UPDATE scores SET score=30 WHERE id=2")
	memoryViewInt(t, s, q, 20)
	if err := s.Begin(ctx, TxOptions{}); err != nil {
		t.Fatal(err)
	}
	memoryViewExec(t, s, "REFRESH MATERIALIZED VIEW frozen")
	memoryViewInt(t, s, q, 30)
	if err := s.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	memoryViewInt(t, s, q, 20)
	for _, cmd := range []string{"DROP VIEW high_scores", "DELETE FROM frozen", "TRUNCATE scores, frozen", "DROP TABLE frozen"} {
		if _, err := s.Exec(ctx, cmd); err == nil {
			t.Fatal(cmd)
		}
	}
	memoryViewExec(t, s, "REFRESH MATERIALIZED VIEW frozen")
	memoryViewInt(t, s, q, 30)
	memoryViewExec(t, s, "DROP MATERIALIZED VIEW frozen", "DROP VIEW high_scores")
}

func BenchmarkMemoryMaterializedRefresh(b *testing.B) {
	s := memoryViewSession(b)
	memoryViewExec(b, s, "CREATE MATERIALIZED VIEW frozen AS SELECT score FROM high_scores")
	ctx := b.Context()
	p, err := s.Prepare(ctx, "REFRESH MATERIALIZED VIEW frozen")
	if err != nil {
		b.Fatal(err)
	}
	defer p.Close()
	for range 2 {
		if _, err := p.Exec(ctx, nil); err != nil {
			b.Fatal(err)
		}
	}
	b.ReportAllocs()
	for b.Loop() {
		r, err := p.Exec(ctx, nil)
		if err != nil || r.RowsAffected != 1 {
			b.Fatal(r, err)
		}
	}
}

func TestMemoryRefreshRebindsDefinition(t *testing.T) {
	s := memoryViewSession(t)
	memoryViewExec(t, s, "CREATE MATERIALIZED VIEW frozen AS SELECT score FROM high_scores")
	p, err := s.Prepare(t.Context(), "REFRESH MATERIALIZED VIEW frozen")
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	refresh := func(want int64) {
		if _, err := p.Exec(t.Context(), nil); err != nil {
			t.Fatal(err)
		}
		memoryViewInt(t, s, "SELECT score FROM frozen", want)
	}
	refresh(20)
	memoryViewExec(t, s, "UPDATE scores SET score=40 WHERE id=2")
	refresh(40)
	memoryViewExec(t, s, "DROP MATERIALIZED VIEW frozen", "CREATE MATERIALIZED VIEW frozen AS SELECT score FROM scores WHERE id=1")
	refresh(10)
}

func TestMemoryRefreshReuseRollback(t *testing.T) {
	s := memoryViewSession(t)
	memoryViewExec(t, s, "CREATE MATERIALIZED VIEW frozen AS SELECT score FROM high_scores")
	ctx := t.Context()
	p, err := s.Prepare(ctx, "REFRESH MATERIALIZED VIEW frozen")
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	refresh := func(want int64) {
		t.Helper()
		for range 3 {
			if _, err := p.Exec(ctx, nil); err != nil {
				t.Fatal(err)
			}
			memoryViewInt(t, s, "SELECT COUNT(*) FROM frozen", want)
		}
	}
	refresh(1)
	if err := s.Begin(ctx, TxOptions{}); err != nil {
		t.Fatal(err)
	}
	memoryViewExec(t, s, "UPDATE scores SET score=1234 WHERE id=1")
	refresh(2)
	memoryViewExec(t, s, "DELETE FROM scores")
	refresh(0)
	if err := s.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	memoryViewInt(t, s, "SELECT score FROM frozen", 20)
	refresh(1)
	memoryViewExec(t, s, "UPDATE scores SET score=321 WHERE id=2")
	refresh(1)
	memoryViewInt(t, s, "SELECT score FROM frozen", 321)
}
