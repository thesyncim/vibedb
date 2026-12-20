//go:build !race

package vibedb_test

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	"github.com/thesyncim/vibedb"
	"github.com/thesyncim/vibedb/internal/benchalloc"
)

func TestSessionQueryIntoZeroAlloc(t *testing.T) {
	for _, path := range []string{":memory:", filepath.Join(t.TempDir(), "test.vdb")} {
		s, err := vibedb.Open(path)
		if err != nil {
			t.Fatal(err)
		}
		defer s.Close()
		for _, q := range []string{"CREATE TABLE scores (id INTEGER PRIMARY KEY, score INTEGER)", "INSERT INTO scores (id,score) VALUES (1,10),(2,20)"} {
			if _, err := s.Exec(t.Context(), q); err != nil {
				t.Fatal(err)
			}
		}
		var cur vibedb.Cursor
		args := []any{1}
		ctx := t.Context()
		run := func() {
			if err := s.QueryInto(ctx, "SELECT score FROM scores WHERE id = ?", args, &cur); err != nil {
				t.Fatal(err)
			}
			if !cur.Next() {
				t.Fatal("no row")
			}
			if n, ok := cur.Cell(0).Int64(); !ok || n != int64(args[0].(int)*10) {
				t.Fatal(n)
			}
			if err := cur.Close(); err != nil {
				t.Fatal(err)
			}
			args[0] = 3 - args[0].(int)
		}
		run()
		if got := testing.AllocsPerRun(1000, run); got != 0 {
			t.Fatalf("%s: %g allocations", path, got)
		}
	}
}

func TestEmbeddedJSONZeroAlloc(t *testing.T) {
	for _, mode := range []string{"memory", "file"} {
		t.Run(mode, func(t *testing.T) {
			run := mixedRead(t, mode)
			run()
			if got := testing.AllocsPerRun(1000, run); got != 0 {
				t.Fatalf("warm typed and nested JSON lookup allocated %g objects", got)
			}
		})
	}
}

func TestEmbeddedRecompileZeroAlloc(t *testing.T) {
	for _, path := range []string{":memory:", filepath.Join(t.TempDir(), "reads.vdb")} {
		s, err := vibedb.Open(path)
		if err != nil {
			t.Fatal(err)
		}
		defer s.Close()
		ctx := t.Context()
		for _, q := range []string{"CREATE TABLE scores (id INTEGER PRIMARY KEY, score INTEGER)", "INSERT INTO scores (id,score) VALUES (1,42)"} {
			if _, err := s.Exec(ctx, q); err != nil {
				t.Fatal(err)
			}
		}
		var cur vibedb.Cursor
		args := []any{1}
		texts := make([]string, 1024)
		for i := range texts {
			texts[i] = fmt.Sprintf("SELECT score FROM scores WHERE id = ? AND score < %d", 10000+i)
		}
		i := 0
		run := func() {
			if err := s.QueryInto(ctx, texts[i], args, &cur); err != nil {
				t.Fatal(err)
			}
			i++
			if !cur.Next() {
				t.Fatal("missing row")
			}
			if v, ok := cur.Cell(0).Int64(); !ok || v != 42 {
				t.Fatal(v)
			}
			if err := cur.Close(); err != nil {
				t.Fatal(err)
			}
		}
		run()
		run()
		if got := testing.AllocsPerRun(1000, run); got != 0 {
			t.Fatalf("%s: %g allocations per distinct SQL text", path, got)
		}
	}
}

func TestEmbeddedGraphZeroAlloc(t *testing.T) {
	for _, mode := range []string{"memory", "file", "remote"} {
		t.Run(mode, func(t *testing.T) {
			s, _ := graphSession(t, mode)
			var c vibedb.Cursor
			ctx := t.Context()
			args := []any{0, 7}
			run := func() {
				if err := s.QueryInto(ctx, "SELECT graph_distance(?, ?)", args, &c); err != nil {
					t.Fatal(err)
				}
				if !c.Next() {
					t.Fatal("missing row")
				}
				if got, ok := c.Cell(0).Int64(); !ok || got != 4 {
					t.Fatal(got, ok)
				}
				if err := c.Close(); err != nil {
					t.Fatal(err)
				}
			}
			run()
			if got := testing.AllocsPerRun(1000, run); got != 0 {
				t.Fatalf("warm graph distance allocated %g objects", got)
			}
		})
	}
}

func TestPreparedRailZeroAlloc(t *testing.T) {
	for _, mode := range []string{"memory", "file"} {
		t.Run(mode, func(t *testing.T) {
			db := openRail(t, mode)
			ctx := t.Context()
			p, err := db.Prepare(ctx, railDistance)
			if err != nil {
				t.Fatal(err)
			}
			defer p.Close()
			var rows vibedb.Cursor
			args := []any{10, 30}
			run := func() {
				if err := p.QueryInto(ctx, args, &rows); err != nil {
					t.Fatal(err)
				}
				if !rows.Next() {
					t.Fatal("no row")
				}
				if n, ok := rows.Cell(0).Int64(); !ok || n != 2 {
					t.Fatal(n, ok)
				}
				if err := rows.Close(); err != nil {
					t.Fatal(err)
				}
			}
			run()
			if got := testing.AllocsPerRun(1000, run); got != 0 {
				t.Fatalf("prepared graph = %v allocations", got)
			}
		})
	}
}

func TestMemoryPointAssignmentsZeroAlloc(t *testing.T) {
	db := vibedb.OpenMemory()
	defer db.Close()
	ctx := t.Context()
	for _, q := range []string{"CREATE TABLE scores (id INTEGER PRIMARY KEY, score INTEGER, rank INTEGER)", "INSERT INTO scores (id,score,rank) VALUES (1,400,700)"} {
		if _, err := db.Exec(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	p, err := db.Prepare(ctx, "UPDATE scores SET score=?,rank=? WHERE id=1")
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	score, rank := int64(400), int64(700)
	args := []any{&score, &rank}
	run := func() {
		score ^= 1
		rank ^= 1
		if r, err := p.Exec(ctx, args); err != nil || r.RowsAffected != 1 {
			t.Fatal(r, err)
		}
	}
	if got := testing.AllocsPerRun(1000, run); got != 0 {
		t.Fatalf("prepared point update = %v allocations", got)
	}
	c, err := db.Query(ctx, "SELECT score,rank FROM scores WHERE id=1")
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if !c.Next() {
		t.Fatal("missing row")
	}
	for i, want := range []int64{score, rank} {
		if got, ok := c.Cell(i).Int64(); !ok || got != want {
			t.Fatal(i, got, want)
		}
	}
}

func TestPreparedRailMoveZeroAlloc(t *testing.T) {
	db := openRail(t, "memory")
	ctx := t.Context()
	p, err := db.Prepare(ctx, "UPDATE services SET destination=? WHERE id=1")
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	if _, err := db.Exec(ctx, "INSERT INTO cities (id,name) VALUES (40,'Braga')"); err != nil {
		t.Fatal(err)
	}
	// Both values are singleton parents. Moving the only child should
	// recycle the old bucket's key as well as the link.
	var target int64 = 20
	args := []any{&target}
	run := func() {
		target = 60 - target
		if r, err := p.Exec(ctx, args); err != nil || r.RowsAffected != 1 {
			t.Fatal(r, err)
		}
	}
	run()
	if got := testing.AllocsPerRun(1000, run); got != 0 {
		t.Fatalf("moving the only child = %v allocations", got)
	}
}

// Measure entire 32-commit windows to catch periodic descriptor allocation.
func TestDurablePointCommitZeroAlloc(t *testing.T) {
	// AllocsPerRun counts the whole process. Isolate the fsync loop from
	// timers and network workers left draining by unrelated integration tests.
	const child = "VIBEDB_POINT_COMMIT_ALLOC_CHILD"
	if os.Getenv(child) == "" {
		cmd := exec.Command(os.Args[0], "-test.run=^TestDurablePointCommitZeroAlloc$")
		cmd.Env = append(os.Environ(), child+"=1", "GOMAXPROCS=1")
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("commit allocation check: %v\n%s", err, out)
		}
		return
	}
	run := durableCommitBlock(t)
	// Warm all four label rotations before testing the full commit block.
	for range 4 {
		run()
	}
	if got := testing.AllocsPerRun(1, run); got != 0 {
		t.Fatalf("32 journaled replacements allocated %g times", got)
	}
}

// One iteration changes all 32 secondary memberships. Report process-wide
// totals so a single allocation over a rotation cannot round down to zero.
func BenchmarkDurablePointCommitBlock(b *testing.B) {
	benchalloc.Run(b, true, durableCommitBlock(b))
}

func durableCommitBlock(t testing.TB) func() {
	ctx := t.Context()
	s := durableScoreTable(t, filepath.Join(t.TempDir(), "scores.vdb"))
	t.Cleanup(func() {
		if err := s.Close(); err != nil {
			t.Error(err)
		}
	})
	p, err := s.Prepare(ctx, "UPDATE scores SET team=?, score=? WHERE id=?")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { p.Close() })
	var id, score int64
	var team string
	args := []any{&team, &score, &id}
	labels := [...]string{"blue", "gold", "teal", "pink"}
	pass := 0
	return func() {
		pass++
		for i := range 32 {
			id = int64(1 + i)
			score = int64(1000 + i + pass)
			team = labels[(int(id)+pass)%4]
			if r, err := p.Exec(ctx, args); err != nil || r.RowsAffected != 1 {
				t.Fatalf("update %d: %v", id, err)
			}
		}
	}
}

func TestPreparedSelfScanZeroAlloc(t *testing.T) {
	ctx := t.Context()
	file := filepath.Join(t.TempDir(), "join")
	db, err := vibedb.Open(file)
	if err != nil {
		t.Fatal(err)
	}
	for _, q := range []string{"CREATE TABLE nums(id INTEGER PRIMARY KEY, score INTEGER)", "INSERT INTO nums(id,score) VALUES (1,7),(2,8),(3,9)"} {
		if _, err = db.Exec(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	if err = db.Close(); err != nil {
		t.Fatal(err)
	}
	db, err = vibedb.Open(file)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	p, err := db.Prepare(ctx, "SELECT b.score FROM nums a JOIN nums b ON a.id=b.id WHERE a.id>=1 AND a.id<3")
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	var rows vibedb.Cursor
	run := func() {
		if err := p.QueryInto(ctx, nil, &rows); err != nil {
			t.Fatal(err)
		}
		var sum int64
		for rows.Next() {
			v, ok := rows.Cell(0).Int64()
			if !ok {
				t.Fatal("expected integer")
			}
			sum += v
		}
		if err := rows.Close(); err != nil || sum != 15 {
			t.Fatal(sum, err)
		}
	}
	run()
	if got := testing.AllocsPerRun(100, run); got != 0 {
		t.Fatalf("got %g allocations", got)
	}
}
