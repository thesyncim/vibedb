package vibedb_test

import (
	"context"
	"errors"
	"net"
	"testing"

	"github.com/thesyncim/vibedb"
	"github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibegraph/graph"
)

func graphFixture(t testing.TB, remote bool) *graph.DistanceReader {
	t.Helper()
	b := graph.NewMemoryBuilder(1)
	for i := range 8 {
		if _, err := b.AddNode(graph.NodeMeta{Tree: graph.TreeLink{Parent: graph.InvalidNodeID, SubtreeEnd: graph.NodeID(i)}}); err != nil {
			t.Fatal(err)
		}
	}
	for _, pair := range [][2]graph.NodeID{{0, 1}, {1, 4}, {4, 5}, {4, 1}, {5, 7}, {0, 2}, {2, 4}} {
		if err := b.AddEdge(pair[0], graph.Edge{Target: pair[1], Span: graph.InvalidSpanID}); err != nil {
			t.Fatal(err)
		}
	}
	v, err := b.Build()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { v.Close() })
	if !remote {
		return graph.NewDistanceReader(v)
	}
	var routes []graph.TraversalRoute
	for i := graph.NodeID(0); i < 8; i += 4 {
		shard, err := graph.NewTraversalShard(v, i, i+4)
		if err != nil {
			t.Fatal(err)
		}
		a, b := net.Pipe()
		go func() { defer a.Close(); _ = shard.ServeTraversal(a) }()
		t.Cleanup(func() { b.Close() })
		routes = append(routes, graph.TraversalRoute{Range: shard.Range(), Client: graph.NewTraversalClient(b)})
	}
	d, err := graph.NewDistributedTraversal(1, 8, routes)
	if err != nil {
		t.Fatal(err)
	}
	return d.DistanceReader()
}

func graphSession(t testing.TB, mode string) (*vibedb.Session, *graph.DistanceReader) {
	t.Helper()
	g := graphFixture(t, mode == "remote")
	if mode != "memory" {
		if err := g.UseFile(t.TempDir()); err != nil {
			t.Fatal(err)
		}
	}
	t.Cleanup(func() {
		if err := g.Close(); err != nil {
			t.Error(err)
		}
	})
	path := ":memory:"
	if mode == "file" {
		path = t.TempDir() + "/data.vdb"
	}
	s, err := vibedb.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	if err := s.BindGraph(g); err != nil {
		t.Fatal(err)
	}
	return s, g
}

func TestEmbeddedGraph(t *testing.T) {
	for _, mode := range []string{"memory", "file", "remote"} {
		t.Run(mode, func(t *testing.T) {
			s, _ := graphSession(t, mode)
			var c vibedb.Cursor
			const q = "SELECT graph_distance(?, ?), graph_node_count(), graph_reachable(7, 0), graph_distance(4, 3)"
			for _, pair := range [][3]int{{0, 7, 4}, {1, 5, 2}, {2, 2, 0}, {7, 0, -1}, {8, 1, -1}, {0, 7, 4}} {
				if err := s.QueryInto(t.Context(), q, []any{pair[0], pair[1]}, &c); err != nil {
					t.Fatal(err)
				}
				if !c.Next() {
					t.Fatal("missing row")
				}
				n, ok := c.Cell(0).Int64()
				if pair[2] < 0 && !c.Cell(0).IsNull() || pair[2] >= 0 && (!ok || n != int64(pair[2])) {
					t.Fatal(pair, n, ok, c.Cell(0), c.Cell(1), c.Cell(2), c.Cell(3))
				}
				if n, ok := c.Cell(1).Int64(); !ok || n != 8 {
					t.Fatal(n)
				}
				if b, ok := c.Cell(2).Bool(); !ok || b || !c.Cell(3).IsNull() {
					t.Fatal("unreachable")
				}
				if err := c.Close(); err != nil {
					t.Fatal(err)
				}
			}
			if err := s.BindGraph(nil); err != nil {
				t.Fatal(err)
			}
			if err := s.QueryInto(t.Context(), q, []any{0, 7}, &c); err == nil {
				t.Fatal("missing graph accepted")
			}
		})
	}
}

func BenchmarkEmbeddedGraph(b *testing.B) {
	for _, mode := range []string{"memory", "file", "remote"} {
		b.Run(mode, func(b *testing.B) {
			s, g := graphSession(b, mode)
			ctx := b.Context()
			b.Run("direct", func(b *testing.B) {
				if _, _, err := g.Distance(ctx, 0, 7); err != nil {
					b.Fatal(err)
				}
				b.ReportAllocs()
				for b.Loop() {
					if d, ok, err := g.Distance(ctx, 0, 7); err != nil || !ok || d != 4 {
						b.Fatal(d, err)
					}
				}
			})
			b.Run("SQL", func(b *testing.B) {
				var c vibedb.Cursor
				args := []any{0, 7}
				if err := s.QueryInto(ctx, "SELECT graph_distance(?, ?)", args, &c); err != nil {
					b.Fatal(err)
				}
				if err := c.Close(); err != nil {
					b.Fatal(err)
				}
				b.ReportAllocs()
				for b.Loop() {
					if err := s.QueryInto(ctx, "SELECT graph_distance(?, ?)", args, &c); err != nil {
						b.Fatal(err)
					}
					if !c.Next() {
						b.Fatal("no row")
					}
					if n, ok := c.Cell(0).Int64(); !ok || n != 4 {
						b.Fatal(n)
					}
					if err := c.Close(); err != nil {
						b.Fatal(err)
					}
				}
			})
		})
	}
}

func TestGraphAdapterReset(t *testing.T) {
	g := graphFixture(t, false)
	defer g.Close()
	db := driver.OpenMemory()
	defer db.Close()
	ctx := t.Context()
	c, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := driver.BindGraph(c, g); err != nil {
		t.Fatal(err)
	}
	var d int64
	if err := c.QueryRowContext(ctx, "SELECT graph_distance(0,7)").Scan(&d); err != nil || d != 4 {
		t.Fatal(d, err)
	}
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	if err := db.QueryRowContext(ctx, "SELECT graph_distance(0,7)").Scan(&d); err == nil {
		t.Fatal("reader leaked across checkout")
	}
}

func TestGraphDistanceErrors(t *testing.T) {
	s, g := graphSession(t, "remote")
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, _, err := g.Distance(ctx, 0, 7); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	var c vibedb.Cursor
	for _, q := range []string{"SELECT graph_distance(-1,1)", "SELECT graph_distance(4294967296,1)", "SELECT graph_distance(0)", "SELECT graph_node_count(0)"} {
		if err := s.QueryInto(t.Context(), q, nil, &c); err == nil {
			t.Fatal(q)
		}
	}
	if err := s.QueryInto(t.Context(), "SELECT graph_distance(NULL,1), graph_reachable(0,7)", nil, &c); err != nil {
		t.Fatal(err)
	}
	if !c.Next() || !c.Cell(0).IsNull() {
		t.Fatal("expected null")
	}
	if v, ok := c.Cell(1).Bool(); !ok || !v {
		t.Fatal(v, ok)
	}
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
}
