package driver

import (
	"context"
	"errors"
	"testing"
)

func TestSessionMutationScratch(t *testing.T) {
	for _, mode := range []string{"memory", "durable"} {
		t.Run(mode, func(t *testing.T) {
			var s *Session
			if mode == "memory" {
				s = NewMemorySession()
			} else {
				var db *Database
				db, s = openRuntimeSession(t)
				defer db.Close()
			}
			defer s.Close()
			ctx := t.Context()
			run := func(text string, args ...any) {
				t.Helper()
				res, err := s.Exec(ctx, text, args...)
				if err != nil || res.RowsAffected != 1 {
					t.Fatalf("%s: %+v %v", text, res, err)
				}
			}
			if _, err := s.Exec(ctx, "CREATE TABLE docs (id STRING PRIMARY KEY, label STRING)"); err != nil {
				t.Fatal(err)
			}
			run("INSERT INTO docs (id,label) VALUES (?,?)", "a", "old")
			first := s.writeScratch
			if first == nil {
				t.Fatal("no reusable parser")
			}
			explicit := runtimePrepare(t, s, "DELETE FROM docs WHERE id = ?")
			defer explicit.Close()
			run("  update docs SET label = ? WHERE id = ? AND label = ?", "new", "a", "old")
			if first != s.writeScratch {
				t.Fatal("scratch not reused")
			}
			canceled, cancel := context.WithCancel(ctx)
			cancel()
			if _, err := s.Exec(canceled, "DELETE FROM docs WHERE id = ?", "a"); !errors.Is(err, context.Canceled) {
				t.Fatal(err)
			}
			run("DELETE FROM docs WHERE id = ? AND label = ?", "a", "new")
			if first != s.writeScratch {
				t.Fatal("scratch lost after cancellation")
			}
			if _, err := s.Exec(ctx, "UPDATE docs SET"); err == nil || s.writeScratch != nil {
				t.Fatal("failed parse kept scratch", err)
			}
			run("INSERT INTO docs (id,label) VALUES (?,?)", "b", "next")
			if r, err := explicit.Exec(ctx, []any{"b"}); err != nil || r.RowsAffected != 1 {
				t.Fatal(r, err)
			}
			if err := s.Close(); err != nil || s.writeScratch != nil {
				t.Fatal("session close", err)
			}
		})
	}
}

func TestTransactionMutationScratch(t *testing.T) {
	for _, mode := range []string{"memory", "durable"} {
		t.Run(mode, func(t *testing.T) {
			var s *Session
			if mode == "memory" {
				s = NewMemorySession()
			} else {
				db, session := openRuntimeSession(t)
				defer db.Close()
				s = session
			}
			defer s.Close()
			ctx := t.Context()
			run := func(text string, args ...any) {
				t.Helper()
				if _, err := s.Exec(ctx, text, args...); err != nil {
					t.Fatal(text, err)
				}
			}
			run("CREATE TABLE a (id BIGINT PRIMARY KEY, label TEXT)")
			run("CREATE TABLE b (id BIGINT PRIMARY KEY, label TEXT)")
			if err := s.Begin(ctx, TxOptions{}); err != nil {
				t.Fatal(err)
			}
			run("INSERT INTO a (id,label) VALUES (?,?)", 1, "kept")
			first := s.writeScratch
			if first == nil {
				t.Fatal("missing transaction parser")
			}
			if err := s.Savepoint(ctx, "before"); err != nil {
				t.Fatal(err)
			}
			run("UPDATE a SET label = ? WHERE id = ?", "gone", 1)
			run("INSERT INTO b (id,label) VALUES (?,?)", 1, "gone")
			if s.writeScratch != first {
				t.Fatal("parser was not reused")
			}
			if err := s.RollbackTo(ctx, "before"); err != nil {
				t.Fatal(err)
			}
			run("INSERT INTO b (id,label) VALUES (?,?)", 1, "other")
			if err := s.Commit(ctx); err != nil {
				t.Fatal(err)
			}
			for name, want := range map[string]string{"a": "kept", "b": "other"} {
				rows, err := s.Query(ctx, "SELECT label FROM "+name+" WHERE id=1")
				if err != nil {
					t.Fatal(err)
				}
				if !rows.Next() {
					t.Fatal("lost row", name)
				}
				got, ok := rows.Cell(0).Text()
				if !ok || got != want {
					t.Fatal(name, got, want)
				}
				if err = rows.Close(); err != nil {
					t.Fatal(err)
				}
			}
			if err := s.Begin(ctx, TxOptions{}); err != nil {
				t.Fatal(err)
			}
			if _, err := s.Exec(ctx, "UPDATE a SET"); err == nil || s.writeScratch != nil || s.state != SessionFailedTransaction {
				t.Fatal(err, s.state)
			}
			if err := s.Rollback(ctx); err != nil {
				t.Fatal(err)
			}
		})
	}
}

// Keep values beyond Go's small integer box cache. A caller-owned slot
// should not force the variadic argument slice onto the heap.
func TestSessionExecBoundMutationAllocs(t *testing.T) {
	s := NewMemorySession()
	defer s.Close()
	ctx := t.Context()
	if _, err := s.Exec(ctx, "CREATE TABLE m (id BIGINT PRIMARY KEY, n BIGINT)"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Exec(ctx, "INSERT INTO m(id,n) VALUES (1,0)"); err != nil {
		t.Fatal(err)
	}
	n := int64(10000)
	run := func() {
		n++
		if r, err := s.Exec(ctx, "UPDATE m SET n=? WHERE id=1", &n); err != nil || r.RowsAffected != 1 {
			t.Fatal(r, err)
		}
	}
	for range 16 {
		run()
	}
	if a := testing.AllocsPerRun(100, run); a != 0 {
		t.Fatalf("bound session update: %g allocations", a)
	}
	rows, err := s.Query(ctx, "SELECT n FROM m WHERE id=1")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	if !rows.Next() {
		t.Fatal("missing row")
	}
	if got, ok := rows.Cell(0).Int64(); !ok || got != n {
		t.Fatalf("got %d, want %d", got, n)
	}
}

func TestSessionExecPointPlanLifetime(t *testing.T) {
	s := NewMemorySession()
	defer s.Close()
	ctx := t.Context()
	const update = "UPDATE m SET n=? WHERE id=?"
	run := func(sql string, args ...any) {
		t.Helper()
		if _, err := s.Exec(ctx, sql, args...); err != nil {
			t.Fatal(err)
		}
	}
	run("CREATE TABLE m (id BIGINT PRIMARY KEY, n BIGINT)")
	run("INSERT INTO m(id,n) VALUES (1,0),(2,0)")
	run(update, 3, 1)
	if s.writeScratch == nil || s.writeScratch.prepared.statement == nil {
		t.Fatal("missing point plan")
	}
	run(update, 4, 2)
	if _, err := s.Exec(ctx, update, 5); err == nil || s.writeScratch != nil {
		t.Fatal("invalid binding kept plan", err)
	}
	run(update, 6, 1)
	if err := s.Begin(ctx, TxOptions{}); err != nil {
		t.Fatal(err)
	}
	run(update, 7, 1)
	if s.writeScratch != nil && s.writeScratch.prepared.statement != nil {
		t.Fatal("transaction retained autocommit plan")
	}
	if err := s.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	rows, err := s.Query(ctx, "SELECT n FROM m ORDER BY id")
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []int64{6, 4} {
		if !rows.Next() {
			t.Fatal("missing row")
		}
		if got, ok := rows.Cell(0).Int64(); !ok || got != want {
			t.Fatal(got, want)
		}
	}
	if err := rows.Close(); err != nil {
		t.Fatal(err)
	}
	run(update, 8, 2)
	run("DROP TABLE m")
	run("CREATE TABLE m (id BIGINT PRIMARY KEY, other BIGINT)")
	if _, err := s.Exec(ctx, update, 9, 2); err == nil {
		t.Fatal("used stale column after drop and recreate")
	}
}

func BenchmarkSessionBoundPointUpdate(b *testing.B) {
	s := NewMemorySession()
	defer s.Close()
	ctx := b.Context()
	for _, q := range []string{"CREATE TABLE m (id BIGINT PRIMARY KEY, n BIGINT)", "INSERT INTO m(id,n) VALUES (1,0)"} {
		if _, err := s.Exec(ctx, q); err != nil {
			b.Fatal(err)
		}
	}
	n := int64(10000)
	run := func() {
		n++
		if r, err := s.Exec(ctx, "UPDATE m SET n=? WHERE id=1", &n); err != nil || r.RowsAffected != 1 {
			b.Fatal(r, err)
		}
	}
	for range 16 {
		run()
	}
	b.ReportAllocs()
	for b.Loop() {
		run()
	}
}
