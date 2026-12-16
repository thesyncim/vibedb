package vibedb_test

import (
	"runtime"
	"testing"

	"github.com/thesyncim/vibedb"
)

func TestPreparedRowGraphProjection(t *testing.T) {
	for _, mode := range []string{"memory", "file", "remote"} {
		t.Run(mode, func(t *testing.T) {
			s, _ := graphSession(t, mode)
			ctx := t.Context()
			if _, err := s.Exec(ctx, "CREATE TABLE routes (id INTEGER PRIMARY KEY, dst INTEGER NOT NULL, label STRING)"); err != nil {
				t.Fatal(err)
			}
			p, err := s.PrepareInsert(ctx, "routes", "label", "dst", "id")
			if err != nil {
				t.Fatal(err)
			}
			defer p.Close()
			if _, err := p.Exec(ctx, []any{"home", 7, 0}); err != nil {
				t.Fatal(err)
			}
			if _, err := p.Exec(ctx, []any{"away", 5, 1}); err != nil {
				t.Fatal(err)
			}
			var rows vibedb.Cursor
			if err := s.QueryInto(ctx, "SELECT label, graph_distance(id, dst) FROM routes ORDER BY id", nil, &rows); err != nil {
				t.Fatal(err)
			}
			for i, label := range []string{"home", "away"} {
				if !rows.Next() {
					t.Fatal("missing row")
				}
				if got, ok := rows.Cell(0).Text(); !ok || got != label {
					t.Fatal(got)
				}
				if d, ok := rows.Cell(1).Int64(); !ok || d != int64(4-2*i) {
					t.Fatal(d, ok)
				}
			}
			if err := rows.Close(); err != nil {
				t.Fatal(err)
			}
			if _, err := s.PrepareInsert(ctx, "routes"); err == nil {
				t.Fatal("empty columns")
			}
		})
	}
}

func BenchmarkPreparedInsert(b *testing.B) {
	for _, mode := range []string{"memory", "file", "memory-bound", "file-bound"} {
		b.Run(mode, func(b *testing.B) {
			path := ":memory:"
			if mode == "file" || mode == "file-bound" {
				path = b.TempDir() + "/data.vdb"
			}
			s, err := vibedb.Open(path)
			if err != nil {
				b.Fatal(err)
			}
			defer s.Close()
			ctx := b.Context()
			if _, err := s.Exec(ctx, "CREATE TABLE scores (id INTEGER PRIMARY KEY, score INTEGER NOT NULL, team STRING)"); err != nil {
				b.Fatal(err)
			}
			p, err := s.PrepareInsert(ctx, "scores", "id", "score", "team")
			if err != nil {
				b.Fatal(err)
			}
			defer p.Close()
			var id int64
			args := []any{&id, 42, "blue"}
			// Grow the initial storage before counting steady inserts.
			if _, err := p.Exec(ctx, args); err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			var before, after runtime.MemStats
			runtime.ReadMemStats(&before)
			for b.Loop() {
				id++
				if mode == "memory" || mode == "file" {
					args[0] = int(id)
				}
				if _, err := p.Exec(ctx, args); err != nil {
					b.Fatal(err)
				}
			}
			runtime.ReadMemStats(&after)
			b.ReportMetric(float64(after.Mallocs-before.Mallocs)/float64(b.N), "mallocs/row")
		})
	}
}
