package sqlgraph_test

import (
	"errors"
	"testing"

	"github.com/thesyncim/vibedb"
	"github.com/thesyncim/vibedb/graph"
	"github.com/thesyncim/vibedb/graph/sqlgraph"
	"github.com/thesyncim/vibedb/sql/driver"
)

func chain(t testing.TB, path string, n int) *driver.Session {
	t.Helper()
	ctx := t.Context()
	db, err := vibedb.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	for _, q := range []string{
		"CREATE TABLE v (id INTEGER PRIMARY KEY)",
		"CREATE TABLE e (id INTEGER PRIMARY KEY,a INTEGER NOT NULL REFERENCES v(id),b INTEGER NOT NULL REFERENCES v(id))",
		"CREATE INDEX outgoing ON e(a)",
		"CREATE INDEX incoming ON e(b)",
		"CREATE TEMP PROPERTY GRAPH roads VERTEX TABLES (v) EDGE TABLES (e SOURCE KEY(a) REFERENCES v DESTINATION KEY(b) REFERENCES v)",
	} {
		if _, err := db.Exec(ctx, q); err != nil {
			t.Fatal(q, err)
		}
	}
	v, err := db.PrepareInsert(ctx, "v", "id")
	if err != nil {
		t.Fatal(err)
	}
	defer v.Close()
	e, err := db.PrepareInsert(ctx, "e", "id", "a", "b")
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	for i := range n {
		if _, err := v.Exec(ctx, []any{i}); err != nil {
			t.Fatal(err)
		}
		if i != 0 {
			if _, err := e.Exec(ctx, []any{i, i - 1, i}); err != nil {
				t.Fatal(err)
			}
		}
	}
	return db
}

func TestFileShardFromTables(t *testing.T) {
	for _, mode := range []string{"memory", "file"} {
		t.Run(mode, func(t *testing.T) {
			ctx := t.Context()
			dir := t.TempDir()
			path := ":memory:"
			if mode == "file" {
				path = dir + "/chain.vdb"
			}
			db := chain(t, path, 6)
			read := func(generation uint64) *graph.DistributedTraversal {
				t.Helper()
				if err := db.Begin(ctx, vibedb.TxOptions{Isolation: vibedb.IsolationRepeatableRead, ReadOnly: true}); err != nil {
					t.Fatal(err)
				}
				var routes []graph.TraversalRoute
				for u := graph.NodeID(0); u < 6; u += 2 {
					owned := graph.TraversalRange{Generation: generation, Start: u, End: u + 2}
					shard, err := sqlgraph.NewFileShard(ctx, dir, db, "roads", owned)
					if err != nil {
						t.Fatal(err)
					}
					t.Cleanup(func() { shard.Close() })
					routes = append(routes, graph.TraversalRoute{Range: owned, Client: shard})
				}
				if err := db.Commit(ctx); err != nil {
					t.Fatal(err)
				}
				d, err := graph.NewDistributedTraversal(generation, 6, routes)
				if err != nil {
					t.Fatal(err)
				}
				return d
			}
			old := read(1)
			if _, err := db.Exec(ctx, "UPDATE e SET b=5 WHERE id=1"); err != nil {
				t.Fatal(err)
			}
			next := read(2)
			for _, tc := range []struct {
				d    *graph.DistributedTraversal
				hops uint32
			}{{old, 5}, {next, 1}} {
				r := tc.d.DistanceReader()
				got, ok, err := r.Distance(ctx, 0, 5)
				r.Close()
				if err != nil || !ok || got != tc.hops {
					t.Fatal(got, ok, err)
				}
			}
			ranks, stats, err := old.PageRank(ctx, graph.PageRankConfig{}, new(graph.AnalysisScratch))
			if err != nil || !stats.Converged || len(ranks) != 6 || ranks[5] <= ranks[0] {
				t.Fatal(ranks, stats, err)
			}
			if _, err := db.Exec(ctx, "INSERT INTO v (id) VALUES (10)"); err != nil {
				t.Fatal(err)
			}
			_, err = sqlgraph.NewFileShard(ctx, dir, db, "roads", graph.TraversalRange{Generation: 3, Start: 0, End: 7})
			if !errors.Is(err, driver.ErrGraphVertex) {
				t.Fatalf("sparse IDs: %v", err)
			}
		})
	}
}

func BenchmarkExportRange(b *testing.B) {
	const n = 4096
	db := chain(b, ":memory:", n)
	dir := b.TempDir()
	owned := graph.TraversalRange{Generation: 1, Start: 0, End: n}
	b.ReportAllocs()
	for b.Loop() {
		s, err := sqlgraph.NewFileShard(b.Context(), dir, db, "roads", owned)
		if err != nil {
			b.Fatal(err)
		}
		if err := s.Close(); err != nil {
			b.Fatal(err)
		}
	}
	b.ReportMetric(16+float64(32*(n-1)+8)/n, "file-B/vertex")
}
