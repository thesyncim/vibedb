package driver

import (
	"errors"
	"testing"
)

func TestMemoryMutationCTE(t *testing.T) {
	s := memoryViewSession(t)
	memoryCTEValue(t, s, "WITH bumped AS (UPDATE scores SET score=score+1 WHERE id=2 RETURNING score) SELECT score FROM bumped", 21)
	memoryViewInt(t, s, "SELECT score FROM high_scores", 21)
	_, err := s.Query(t.Context(), "WITH gone AS (DELETE FROM scores WHERE id=2 RETURNING score), dup AS (INSERT INTO owners (id,item) VALUES (8,1) RETURNING item) SELECT score FROM gone")
	if !errors.Is(err, ErrDuplicatePrimaryKey) {
		t.Fatalf("expected duplicate key, got %v", err)
	}
	memoryViewInt(t, s, "SELECT score FROM high_scores", 21)
	ctx := t.Context()
	if err = s.Begin(ctx, TxOptions{}); err != nil {
		t.Fatal(err)
	}
	memoryCTEValue(t, s, "WITH gone AS (DELETE FROM scores WHERE id=2 RETURNING score) SELECT score FROM gone", 21)
	memoryViewInt(t, s, "SELECT count(*) FROM scores", 1)
	if err = s.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	memoryViewInt(t, s, "SELECT score FROM high_scores", 21)
}

func BenchmarkMemoryMutationCTE(b *testing.B) {
	s := memoryViewSession(b)
	ctx := b.Context()
	p, err := s.Prepare(ctx, "WITH bumped AS (UPDATE scores SET score=score+1 WHERE id=2 RETURNING score) SELECT score FROM bumped")
	if err != nil {
		b.Fatal(err)
	}
	defer p.Close()
	var cur Cursor
	if err = p.QueryInto(ctx, nil, &cur); err != nil {
		b.Fatal(err)
	}
	if err = cur.Close(); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	for b.Loop() {
		if err = p.QueryInto(ctx, nil, &cur); err != nil {
			b.Fatal(err)
		}
		if !cur.Next() {
			b.Fatal("no row")
		}
		if err = cur.Close(); err != nil {
			b.Fatal(err)
		}
	}
}

func memoryCTEValue(t *testing.T, s *Session, text string, want float64) {
	t.Helper()
	cur, err := s.Query(t.Context(), text)
	if err != nil {
		t.Fatal(err)
	}
	defer cur.Close()
	if !cur.Next() {
		t.Fatal("no row")
	}
	got, ok := cur.Cell(0).Float64()
	if n, isInt := cur.Cell(0).Int64(); isInt {
		got, ok = float64(n), true
	}
	if !ok || got != want || cur.Next() {
		t.Fatalf("%s: got %v (%v), want %v", text, got, ok, want)
	}
}

func TestMemoryMutationCTEProjection(t *testing.T) {
	s := memoryViewSession(t)
	ctx := t.Context()
	p, err := s.Prepare(ctx, "WITH bumped AS (UPDATE scores SET score=score+? WHERE id=? RETURNING score) SELECT score FROM bumped")
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	for i := 1; i <= 2; i++ {
		cur, err := p.Query(ctx, []any{1, 2})
		if err != nil {
			t.Fatal(err)
		}
		if !cur.Next() {
			t.Fatal("missing row")
		}
		if got, ok := cur.Cell(0).Int64(); !ok || got != int64(20+i) {
			t.Fatalf("score %d (%v)", got, ok)
		}
		if err = cur.Close(); err != nil {
			t.Fatal(err)
		}
	}
	cur, err := s.Query(ctx, "WITH bumped AS (UPDATE scores SET score=score+1 WHERE id=2 RETURNING score) SELECT score FROM bumped WHERE score>100")
	if err != nil {
		t.Fatal(err)
	}
	if cur.Next() {
		t.Fatal("outer predicate ignored")
	}
	if err = cur.Close(); err != nil {
		t.Fatal(err)
	}
	memoryViewInt(t, s, "SELECT score FROM high_scores", 23)
}

func TestMemoryPointUpdatePublication(t *testing.T) {
	s := memoryViewSession(t)
	ctx := t.Context()
	p, err := s.Prepare(ctx, "UPDATE scores SET score=score+? WHERE id=? RETURNING score")
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	update := func(id, amount, want int64) {
		t.Helper()
		var cur Cursor
		if err := p.QueryInto(ctx, []any{amount, id}, &cur); err != nil {
			t.Fatal(err)
		}
		defer cur.Close()
		if want == 0 {
			if cur.Next() {
				t.Fatal("unexpected match")
			}
			return
		}
		if !cur.Next() {
			t.Fatal("missing row")
		}
		if got, ok := cur.Cell(0).Int64(); !ok || got != want || cur.Next() {
			t.Fatalf("got %d (%v), want %d", got, ok, want)
		}
	}
	update(2, 1, 21)
	update(1, 2, 12)
	update(3, 3, 0)
	if err := s.Begin(ctx, TxOptions{}); err != nil {
		t.Fatal(err)
	}
	update(1, 3, 15)
	if err := s.Savepoint(ctx, "mark"); err != nil {
		t.Fatal(err)
	}
	update(1, 4, 19)
	if err := s.RollbackTo(ctx, "mark"); err != nil {
		t.Fatal(err)
	}
	memoryViewInt(t, s, "SELECT score FROM scores WHERE id=1", 15)
	if err := s.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	memoryViewInt(t, s, "SELECT score FROM scores WHERE id=1", 12)
	if _, err := s.Exec(ctx, "UPDATE scores SET id=2 WHERE id=1"); !errors.Is(err, ErrDuplicatePrimaryKey) {
		t.Fatal(err)
	}
	memoryViewExec(t, s, "UPDATE scores SET id=3 WHERE id=1")
	update(1, 1, 0)
	update(3, 2, 14)
	memoryViewInt(t, s, "SELECT score FROM scores WHERE id=2", 21)
	memoryViewInt(t, s, "SELECT count(*) FROM scores", 2)
}

func TestMemoryGuardedUpdate(t *testing.T) {
	s := memoryViewSession(t)
	ctx := t.Context()
	for _, tc := range []struct {
		sql  string
		want int64
	}{
		{"UPDATE scores SET score=11 WHERE id=1 AND score=20", 0},
		{"UPDATE scores SET score=11 WHERE score=10 AND id=1", 1},
		{"UPDATE scores SET score=12 WHERE id=1 AND id=2", 0},
		{"UPDATE scores SET score=12 WHERE id=1 AND score=11", 1},
		{"UPDATE scores SET score=13 WHERE id=1 OR score=20", 2},
	} {
		r, err := s.Exec(ctx, tc.sql)
		if err != nil || r.RowsAffected != tc.want {
			t.Fatal(tc.sql, r, err)
		}
	}
	memoryViewInt(t, s, "SELECT score FROM scores WHERE id=1", 13)
	memoryViewInt(t, s, "SELECT score FROM scores WHERE id=2", 13)
}

func TestMemoryGuardedDeleteRollback(t *testing.T) {
	s := memoryViewSession(t)
	ctx := t.Context()
	if err := s.Begin(ctx, TxOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := s.Savepoint(ctx, "original"); err != nil {
		t.Fatal(err)
	}
	memoryViewExec(t, s, "DELETE FROM scores WHERE score=20 AND id=2", "INSERT INTO scores (id,score) VALUES (3,30)")
	memoryViewInt(t, s, "SELECT score FROM scores WHERE id=3", 30)
	if err := s.RollbackTo(ctx, "original"); err != nil {
		t.Fatal(err)
	}
	memoryViewInt(t, s, "SELECT score FROM scores WHERE id=2", 20)
	if err := s.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		sql  string
		want int64
	}{
		{"DELETE FROM scores WHERE id=2 AND score=10", 0},
		{"DELETE FROM scores WHERE id=2 AND id=1", 0},
		{"DELETE FROM scores WHERE score=20 AND id=2", 1},
	} {
		r, err := s.Exec(ctx, tc.sql)
		if err != nil || r.RowsAffected != tc.want {
			t.Fatal(tc.sql, r, err)
		}
	}
	memoryViewExec(t, s, "INSERT INTO scores (id,score) VALUES (3,30)")
	memoryViewInt(t, s, "SELECT score FROM scores WHERE id=1", 10)
	memoryViewInt(t, s, "SELECT score FROM scores WHERE id=3", 30)
}

func TestMemoryMutationCTEPreStatementSnapshotVisibility(t *testing.T) {
	s := memoryViewSession(t)
	ctx := t.Context()

	// 1. DELETE CTE: outer query sees pre-DELETE count and value; post-statement sees delete.
	memoryCTEValue(t, s, "WITH d AS (DELETE FROM scores WHERE id=2 RETURNING score) SELECT count(*) FROM scores", 2)
	memoryViewInt(t, s, "SELECT count(*) FROM scores", 1)

	// 2. UPDATE CTE: outer point lookup and scan see pre-UPDATE value.
	memoryCTEValue(t, s, "WITH u AS (UPDATE scores SET score=99 WHERE id=1 RETURNING score) SELECT score FROM scores WHERE id=1", 10)
	memoryViewInt(t, s, "SELECT score FROM scores WHERE id=1", 99)

	// 3. INSERT CTE: outer sees pre-INSERT count.
	memoryCTEValue(t, s, "WITH i AS (INSERT INTO scores (id,score) VALUES (2,20) RETURNING id) SELECT count(*) FROM scores", 1)
	memoryViewInt(t, s, "SELECT count(*) FROM scores", 2)

	// 4. TM_SelfModified: UPDATE+UPDATE, UPDATE+DELETE, DELETE+UPDATE.
	memoryCTEValue(t, s, "WITH u1 AS (UPDATE scores SET score=score+1 WHERE id=2 RETURNING id), u2 AS (UPDATE scores SET score=score+100 WHERE id=2 RETURNING id) SELECT (SELECT count(*) FROM u1) * 10 + (SELECT count(*) FROM u2)", 10)
	memoryViewInt(t, s, "SELECT score FROM scores WHERE id=2", 21)

	memoryCTEValue(t, s, "WITH u AS (UPDATE scores SET score=22 WHERE id=2 RETURNING id), d AS (DELETE FROM scores WHERE id=2 RETURNING id) SELECT (SELECT count(*) FROM u) * 10 + (SELECT count(*) FROM d)", 10)
	memoryViewInt(t, s, "SELECT score FROM scores WHERE id=2", 22)

	memoryCTEValue(t, s, "WITH d AS (DELETE FROM scores WHERE id=2 RETURNING id), u AS (UPDATE scores SET score=999 WHERE id=2 RETURNING id) SELECT (SELECT count(*) FROM d) * 10 + (SELECT count(*) FROM u)", 10)
	memoryViewInt(t, s, "SELECT count(*) FROM scores WHERE id=2", 0)

	// 5. DELETE + INSERT same PK succeeds; outer sees old row.
	memoryCTEValue(t, s, "WITH d AS (DELETE FROM scores WHERE id=1 RETURNING id), i AS (INSERT INTO scores (id,score) VALUES (1,123) RETURNING id) SELECT score FROM scores WHERE id=1", 99)
	memoryViewInt(t, s, "SELECT score FROM scores WHERE id=1", 123)

	// 6. INSERT ... SELECT from same table inside mutation CTE sees pre-statement rows.
	memoryCTEValue(t, s, "WITH i AS (INSERT INTO scores (id,score) SELECT id+10, score+1 FROM scores RETURNING id) SELECT count(*) FROM scores", 1)
	memoryViewInt(t, s, "SELECT count(*) FROM scores", 2)

	// 7. Property graph walk inside memory mutation CTE sees pre-statement edges.
	memoryViewExec(t, s,
		"CREATE TABLE mg_nodes (id INT PRIMARY KEY)",
		"CREATE TABLE mg_edges (id INT PRIMARY KEY, src INT NOT NULL REFERENCES mg_nodes (id), dst INT NOT NULL REFERENCES mg_nodes (id))",
		"CREATE INDEX idx_mg_edges_src ON mg_edges (src)",
		"CREATE INDEX idx_mg_edges_dst ON mg_edges (dst)",
		"INSERT INTO mg_nodes (id) VALUES (1), (2), (3)",
		"INSERT INTO mg_edges (id, src, dst) VALUES (1, 1, 2), (2, 2, 3)",
		"CREATE PROPERTY GRAPH mem_g VERTEX TABLES (mg_nodes) EDGE TABLES (mg_edges SOURCE KEY (src) REFERENCES mg_nodes DESTINATION KEY (dst) REFERENCES mg_nodes)",
	)
	memoryCTEValue(t, s, "WITH d AS (DELETE FROM mg_edges WHERE id=2 RETURNING id) SELECT graph_distance('mem_g', 1, 3)", 2)
	cur, err := s.Query(ctx, "SELECT graph_distance('mem_g', 1, 3)")
	if err != nil {
		t.Fatal(err)
	}
	if !cur.Next() || !cur.Cell(0).IsNull() {
		_ = cur.Close()
		t.Fatalf("expected NULL graph_distance after delete")
	}
	_ = cur.Close()

	// 8. Cursor-close timing: ON COMMIT DELETE ROWS temp table must NOT be truncated until cursor closes.
	memoryViewExec(t, s,
		"CREATE TEMP TABLE scratch (id INT PRIMARY KEY, v INT) ON COMMIT DELETE ROWS",
	)
	// Insert via autocommit mutation CTE and verify applyOnCommit waits for cursor close.
	c, err := s.Query(ctx, "WITH i AS (INSERT INTO scratch (id, v) VALUES (1, 10) RETURNING id) SELECT id FROM i WHERE id = 1")
	if err != nil {
		t.Fatalf("open scratch mutCTE: %v", err)
	}
	if s.conn.temps.tables.get("scratch").rows.count != 1 {
		_ = c.Close()
		t.Fatalf("scratch truncated prematurely before cursor close: count=%d", s.conn.temps.tables.get("scratch").rows.count)
	}
	if !c.Next() {
		_ = c.Close()
		t.Fatal("expected 1 row")
	}
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	if s.conn.temps.tables.get("scratch").rows.count != 0 {
		t.Fatalf("scratch not truncated on cursor close: count=%d", s.conn.temps.tables.get("scratch").rows.count)
	}
}
