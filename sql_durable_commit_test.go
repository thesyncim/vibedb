package vibedb_test

import (
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/thesyncim/vibedb"
	"github.com/thesyncim/vibedb/store/durable"
)

func durableScoreTable(t *testing.T, path string) *vibedb.Session {
	t.Helper()
	s, err := vibedb.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	for _, statement := range []string{
		"CREATE TABLE scores (id INTEGER PRIMARY KEY, score INTEGER NOT NULL, team TEXT NOT NULL)",
		"CREATE INDEX scores_by_team ON scores(team)",
	} {
		if _, err := s.Exec(t.Context(), statement); err != nil {
			t.Fatal(err)
		}
	}
	loadNativeRows(t, s, 256, false)
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	s, err = vibedb.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

// The process exits with the last acknowledged updates still in the journal.
// Reopening must recover the same row versions and secondary memberships.
func TestDurablePointCommitRecovery(t *testing.T) {
	const child = "VIBEDB_POINT_COMMIT_CHILD"
	ctx := t.Context()
	if path := os.Getenv(child); path != "" {
		s := durableScoreTable(t, path)
		p, err := s.Prepare(ctx, "UPDATE scores SET team=?, score=? WHERE id=?")
		if err != nil {
			t.Fatal(err)
		}
		var id, score int64
		var team string
		args := []any{&team, &score, &id}
		for i := range 96 {
			id = int64(1 + i%32)
			score = int64(i + 1000)
			team = []string{"blue", "gold", "teal"}[i/32]
			r, err := p.Exec(ctx, args)
			if err != nil || r.RowsAffected != 1 {
				t.Fatalf("write %d: %+v %v", i, r, err)
			}
		}
		os.Exit(29)
	}
	path := filepath.Join(t.TempDir(), "scores.vdb")
	cmd := exec.Command(os.Args[0], "-test.run=^TestDurablePointCommitRecovery$")
	cmd.Env = append(os.Environ(), child+"="+path)
	out, err := cmd.CombinedOutput()
	if status, ok := err.(*exec.ExitError); !ok || status.ExitCode() != 29 {
		t.Fatalf("writer: %v\n%s", err, out)
	}
	// On Linux, kernel I/O can hold the dead writer's file reference
	// briefly after Wait returns. Only retry writer contention, and only
	// after verifying that our child exited at the intended crash point.
	deadline := time.Now().Add(5 * time.Second)
	s, err := vibedb.OpenContext(ctx, path)
	for errors.Is(err, durable.ErrWriterLocked) && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
		s, err = vibedb.OpenContext(ctx, path)
	}
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	assertScalar := func(query string, want int64, args ...any) {
		t.Helper()
		rows, err := s.Query(ctx, query, args...)
		if err != nil {
			t.Fatal(err)
		}
		defer rows.Close()
		if !rows.Next() {
			t.Fatalf("no result for %q", query)
		}
		if got, ok := rows.Cell(0).Int64(); !ok || got != want || rows.Next() {
			t.Fatalf("%q got %d, want %d", query, got, want)
		}
	}
	for i := range 32 {
		assertScalar("SELECT score FROM scores WHERE id=?", int64(1064+i), i+1)
	}
	assertScalar("SELECT count(*) FROM scores WHERE team='teal'", 88)
	assertScalar("SELECT count(*) FROM scores WHERE team='blue'", 56)
	for _, step := range []struct {
		sql string
		n   int64
	}{
		{"UPDATE scores SET team='blue' WHERE id=1", 1},
		{"UPDATE scores SET team='blue' WHERE id=999", 0},
		{"UPDATE scores SET score=9 WHERE id=2", 1},
		{"INSERT INTO scores(id,score,team) VALUES(257,3,'blue')", 1},
		{"UPDATE scores SET score=13 WHERE id=257", 1},
		{"DELETE FROM scores WHERE id=3", 1},
	} {
		r, err := s.Exec(ctx, step.sql)
		if err != nil || r.RowsAffected != step.n {
			t.Fatalf("%s: %+v %v", step.sql, r, err)
		}
	}
	assertScalar("SELECT score FROM scores WHERE id=257", 13)
	assertScalar("SELECT count(*) FROM scores WHERE team='teal'", 86)
	assertScalar("SELECT count(*) FROM scores WHERE team='blue'", 58)
}
