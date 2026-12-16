package gateway

import (
	"context"
	"errors"
	"net"
	"testing"

	"github.com/thesyncim/vibedb"
	"github.com/thesyncim/vibedb/graph"
	"github.com/thesyncim/vibedb/graph/sqlgraph"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/pgwire"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/shardservice"
	"github.com/thesyncim/vibedb/sql/driver"
)

var _ vibedb.DB = (*SQLSession)(nil)

func unifiedSession(t testing.TB, mode string) vibedb.DB {
	t.Helper()
	if mode == "network" {
		server := unifiedSession(t, "gateway-shards")
		a, b := net.Pipe()
		done := make(chan error, 1)
		go func() { done <- vibedb.ServeRemote(context.Background(), a, server) }()
		client, err := vibedb.OpenRemote(t.Context(), b)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			client.Close()
			if err := <-done; err != nil {
				t.Error(err)
			}
		})
		return client
	}
	b := graph.NewMemoryBuilder(1)
	for i := range 3 {
		if _, err := b.AddNode(graph.NodeMeta{Tree: graph.TreeLink{Parent: graph.InvalidNodeID, SubtreeEnd: graph.NodeID(i)}}); err != nil {
			t.Fatal(err)
		}
	}
	for i := range 2 {
		if err := b.AddEdge(graph.NodeID(i), graph.Edge{Target: graph.NodeID(i + 1), Span: graph.InvalidSpanID}); err != nil {
			t.Fatal(err)
		}
	}
	view, err := b.Build()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { view.Close() })
	reader := graph.NewDistanceReader(view)
	if mode == "gateway-shards" {
		reader.Close()
		routes := tableShardRoutes(t)
		d, err := graph.NewDistributedTraversal(1, 3, routes)
		if err != nil {
			t.Fatal(err)
		}
		reader = d.DistanceReader()
	}
	t.Cleanup(func() { reader.Close() })
	bound := query.NamedGraph{Name: "rail", GraphReader: reader}
	if mode == "gateway" || mode == "gateway-shards" {
		executor, _ := newSQLRF3TestExecutor(t)
		auth := serviceauthz.Authority{Generation: 1}
		auth.Node[0] = 1
		backend := PostgreSQLBackend{Executor: executor,
			Authorize:       func(pgwire.SessionIdentity) (serviceauthz.Authority, error) { return auth, nil },
			GraphForSession: func(pgwire.SessionIdentity) query.GraphReader { return bound },
			Write: func(_ context.Context, a serviceauthz.Authority, q Query) (*Result, error) {
				if a != auth || len(q.Params) != 2 || string(q.Params[0].Bytes) != "a" || string(q.Params[1].Bytes) != "42" {
					t.Fatalf("write: %+v", q.Params)
				}
				return &Result{Kind: shardservice.ResponseCompletion, RowsAffected: 1}, nil
			}}
		s, err := backend.OpenSession(t.Context(), pgwire.SessionIdentity{})
		if err != nil {
			t.Fatal(err)
		}
		return s
	}
	path := ":memory:"
	if mode == "file" {
		path = t.TempDir() + "/test.vdb"
	}
	s, err := vibedb.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	if err = s.BindGraph(bound); err != nil {
		t.Fatal(err)
	}
	if _, err = s.Exec(t.Context(), "CREATE TABLE messages (id STRING PRIMARY KEY, score INTEGER NOT NULL)"); err != nil {
		t.Fatal(err)
	}
	return s
}

// Export the same three vertices that the embedded reader uses. No builder
// or coordinator adjacency is available to the traversal servers.
func tableShardRoutes(t testing.TB) []graph.TraversalRoute {
	t.Helper()
	ctx := t.Context()
	dir := t.TempDir()
	db, err := vibedb.Open(dir + "/routes.vdb")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for _, q := range []string{
		"CREATE TABLE cities (id INTEGER PRIMARY KEY)",
		"CREATE TABLE services (id INTEGER PRIMARY KEY, src INTEGER NOT NULL REFERENCES cities(id), dst INTEGER NOT NULL REFERENCES cities(id))",
		"CREATE INDEX outgoing ON services(src)",
		"CREATE INDEX incoming ON services(dst)",
		"CREATE TEMP PROPERTY GRAPH rail VERTEX TABLES (cities) EDGE TABLES (services SOURCE KEY (src) REFERENCES cities DESTINATION KEY (dst) REFERENCES cities)",
		"INSERT INTO cities (id) VALUES (0),(1),(2)",
		"INSERT INTO services (id,src,dst) VALUES (1,0,1),(2,1,2)",
	} {
		if _, err := db.Exec(ctx, q); err != nil {
			t.Fatal(q, err)
		}
	}
	if err := db.Begin(ctx, vibedb.TxOptions{Isolation: vibedb.IsolationRepeatableRead, ReadOnly: true}); err != nil {
		t.Fatal(err)
	}
	var routes []graph.TraversalRoute
	for i := graph.NodeID(0); i < 3; i++ {
		shard, err := sqlgraph.NewFileShard(ctx, dir, db, "rail", graph.TraversalRange{Generation: 1, Start: i, End: i + 1})
		if err != nil {
			t.Fatal(err)
		}
		a, b := net.Pipe()
		done := make(chan struct{})
		go func() { defer close(done); defer a.Close(); _ = shard.ServeTraversal(a) }()
		t.Cleanup(func() {
			b.Close()
			<-done
			if err := shard.Close(); err != nil {
				t.Error(err)
			}
		})
		routes = append(routes, graph.TraversalRoute{Range: shard.Range(), Client: graph.NewTraversalClient(b)})
	}
	if err := db.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	return routes
}

func TestUnifiedSQLSession(t *testing.T) {
	for _, mode := range []string{"memory", "file", "gateway", "gateway-shards", "network"} {
		t.Run(mode, func(t *testing.T) {
			db := unifiedSession(t, mode)
			defer db.Close()
			ctx := t.Context()
			w, err := db.PrepareInsert(ctx, "messages", "id", "score")
			if err != nil {
				t.Fatal(err)
			}
			defer w.Close()
			if w.NumParams() != 2 || w.ReturnsRows() {
				t.Fatal("writer metadata")
			}
			if r, err := w.Exec(ctx, []any{"a", 42}); err != nil || r.RowsAffected != 1 {
				t.Fatal(r, err)
			}
			p, err := db.Prepare(ctx, "SELECT graph_distance(?, ?) AS hops")
			if err != nil {
				t.Fatal(err)
			}
			var rows vibedb.Cursor
			for i := range 3 {
				if err := p.QueryInto(ctx, []any{0, i}, &rows); err != nil {
					t.Fatal(err)
				}
				if len(rows.Columns()) != 1 || rows.Columns()[0] != "hops" || len(rows.AppendSchema(nil)) != 1 || !rows.Next() {
					t.Fatal("result metadata")
				}
				if v, ok := rows.Cell(0).Int64(); !ok || v != int64(i) {
					t.Fatal(v, ok)
				}
				if _, err := db.Exec(ctx, "DELETE FROM messages"); !errors.Is(err, driver.ErrCursorOpen) {
					t.Fatal(err)
				}
				if err := rows.Close(); err != nil {
					t.Fatal(err)
				}
			}
			if err := p.Close(); err != nil {
				t.Fatal(err)
			}
			if err := p.QueryInto(ctx, nil, &rows); !errors.Is(err, driver.ErrPreparedClosed) {
				t.Fatal(err)
			}
			if err := vibedb.WithTx(ctx, db, vibedb.TxOptions{ReadOnly: true}, func(tx vibedb.DB) error {
				if err := tx.QueryInto(ctx, "SELECT graph_node_count()", nil, &rows); err != nil {
					return err
				}
				return rows.Close()
			}); err != nil {
				t.Fatal(err)
			}
			abort := errors.New("abort")
			err = vibedb.WithTx(ctx, db, vibedb.TxOptions{ReadOnly: true}, func(tx vibedb.DB) error { return abort })
			if !errors.Is(err, abort) || db.State() != driver.SessionIdle {
				t.Fatal("rollback", err, db.State())
			}
			if err := db.QueryInto(ctx, "SELECT graph_node_count()", nil, &rows); err != nil {
				t.Fatal(err)
			}
			if err := db.Close(); err != nil {
				t.Fatal(err)
			}
			if _, err := db.Prepare(ctx, "SELECT 1"); !errors.Is(err, driver.ErrSessionClosed) {
				t.Fatal(err)
			}
			if rows.Next() {
				t.Fatal("cursor survived close")
			}
		})
	}
}

func BenchmarkUnifiedSQLSession(b *testing.B) {
	benchmarkGraphSQL(b, "SELECT graph_distance(?, ?)")
}

func BenchmarkNamedSQLGraph(b *testing.B) {
	benchmarkGraphSQL(b, "SELECT graph_distance('rail', ?, ?)")
}

func benchmarkGraphSQL(b *testing.B, q string) {
	for _, mode := range []string{"memory", "file", "gateway", "gateway-shards", "network"} {
		b.Run(mode, func(b *testing.B) {
			db := unifiedSession(b, mode)
			defer db.Close()
			ctx := b.Context()

			args := []any{0, 2}
			var rows vibedb.Cursor
			p, err := db.Prepare(ctx, q)
			if err != nil {
				b.Fatal(err)
			}
			defer p.Close()
			for _, prepared := range []bool{false, true} {
				name := "QueryInto"
				if prepared {
					name = "Prepared"
				}
				b.Run(name, func(b *testing.B) {
					run := func() {
						var err error
						if prepared {
							err = p.QueryInto(ctx, args, &rows)
						} else {
							err = db.QueryInto(ctx, q, args, &rows)
						}
						if err != nil {
							b.Fatal(err)
						}
						if !rows.Next() {
							b.Fatal("no row")
						}
						if got, ok := rows.Cell(0).Int64(); !ok || got != 2 {
							b.Fatal(got, ok)
						}
						if err := rows.Close(); err != nil {
							b.Fatal(err)
						}
					}
					run()
					b.ReportAllocs()
					for b.Loop() {
						run()
					}
				})
			}
		})
	}
}

func TestNativeGatewayShardRows(t *testing.T) {
	db := unifiedSession(t, "gateway")
	defer db.Close()
	var c vibedb.Cursor
	for i := range 3 {
		if err := db.QueryInto(t.Context(), "SELECT id FROM messages ORDER BY id DESC LIMIT 1", nil, &c); err != nil {
			t.Fatal(i, err)
		}
		if !c.Next() {
			t.Fatal("missing row")
		}
		if got, ok := c.Cell(0).Text(); !ok || got != "z" {
			t.Fatal(got, ok, c.Cell(0))
		}
		if c.Next() {
			t.Fatal("limit ignored")
		}
		if err := c.Close(); err != nil {
			t.Fatal(err)
		}
	}
}

func TestNamedGraphSQLSession(t *testing.T) {
	for _, mode := range []string{"memory", "file", "gateway", "gateway-shards", "network"} {
		t.Run(mode, func(t *testing.T) {
			db := unifiedSession(t, mode)
			defer db.Close()
			ctx := t.Context()
			p, err := db.Prepare(ctx, "SELECT graph_node_count('rail'),graph_distance('rail',?,?),graph_reachable('rail',2,0)")
			if err != nil {
				t.Fatal(err)
			}
			defer p.Close()
			var rows vibedb.Cursor
			for i := range 3 {
				if err := p.QueryInto(ctx, []any{0, i}, &rows); err != nil {
					t.Fatal(err)
				}
				if !rows.Next() {
					t.Fatal("no row")
				}
				if n, ok := rows.Cell(0).Int64(); !ok || n != 3 {
					t.Fatal(n, ok)
				}
				if n, ok := rows.Cell(1).Int64(); !ok || n != int64(i) {
					t.Fatal(n, ok)
				}
				if v, ok := rows.Cell(2).Bool(); !ok || v {
					t.Fatal(v, ok)
				}
				if err := rows.Close(); err != nil {
					t.Fatal(err)
				}
			}
			if err := db.QueryInto(ctx, "SELECT graph_node_count('other')", nil, &rows); err == nil {
				t.Fatal("unauthorized name fell back to the default graph")
			}
		})
	}
}

func TestClosedGatewayDetachesGraph(t *testing.T) {
	db := unifiedSession(t, "gateway-shards").(*SQLSession)
	session := db.session
	reader := session.graph
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	if session.graph != nil || session.scalarGraph.Reader != nil || session.backend != nil {
		t.Fatal("closed session retained the graph or its owner")
	}
	if _, err := session.Tables(t.Context()); !errors.Is(err, driver.ErrSessionClosed) {
		t.Fatal(err)
	}
	if n, ok, err := reader.Distance(t.Context(), 0, 2); err != nil || !ok || n != 2 {
		t.Fatal("session closed a shared reader", n, ok, err)
	}
}
