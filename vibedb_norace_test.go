//go:build !race

package vibedb_test

import (
	"fmt"
	"path/filepath"
	"testing"

	"github.com/thesyncim/vibedb"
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
