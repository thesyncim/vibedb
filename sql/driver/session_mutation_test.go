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
