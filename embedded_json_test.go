package vibedb_test

import (
	"path/filepath"
	"testing"

	"github.com/thesyncim/vibedb"
)

// Exercise an optional nested JSON column alongside typed data. The timed path
// includes binding, projection, typed access and close, excluding setup.
func mixedRead(t testing.TB, mode string) func() {
	t.Helper()
	path := ":memory:"
	if mode == "file" {
		path = filepath.Join(t.TempDir(), "scores.vdb")
	}
	ctx := t.Context()
	s, err := vibedb.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := s.Close(); err != nil {
			t.Error(err)
		}
	})
	if _, err := s.Exec(ctx, "CREATE TABLE scores (id INTEGER PRIMARY KEY, score INTEGER NOT NULL, profile JSON)"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Exec(ctx, "INSERT INTO scores (id,score,profile) VALUES (?,?,?)", 1, 42, []byte(`{"team":"blue"}`)); err != nil {
		t.Fatal(err)
	}
	var rows vibedb.Cursor
	args := []any{1}
	return func() {
		if err := s.QueryInto(ctx, "SELECT score, profile.team FROM scores WHERE id = ?", args, &rows); err != nil {
			t.Fatal(err)
		}
		if !rows.Next() {
			t.Fatal("missing row")
		}
		if n, ok := rows.Cell(0).Int64(); !ok || n != 42 {
			t.Fatal(n)
		}
		if team, ok := rows.Cell(1).Text(); !ok || team != "blue" {
			t.Fatal(team)
		}
		if err := rows.Close(); err != nil {
			t.Fatal(err)
		}
	}
}

func BenchmarkEmbeddedJSON(b *testing.B) {
	for _, mode := range []string{"memory", "file"} {
		b.Run(mode, func(b *testing.B) {
			run := mixedRead(b, mode)
			run()
			b.ReportAllocs()
			for b.Loop() {
				run()
			}
		})
	}
}
