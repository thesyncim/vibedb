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
