package gateway

import (
	"context"
	"errors"
	"net"
	"testing"

	"github.com/thesyncim/vibedb"
	"github.com/thesyncim/vibedb/graph"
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
		var routes []graph.TraversalRoute
		for i := graph.NodeID(0); i < 3; i++ {
			shard, err := graph.NewTraversalShard(view, i, i+1)
			if err != nil {
				t.Fatal(err)
			}
			a, b := net.Pipe()
			go func() { defer a.Close(); _ = shard.ServeTraversal(a) }()
			t.Cleanup(func() { b.Close() })
			routes = append(routes, graph.TraversalRoute{Range: shard.Range(), Client: graph.NewTraversalClient(b)})
		}
		d, err := graph.NewDistributedTraversal(1, 3, routes)
		if err != nil {
			t.Fatal(err)
		}
		reader = d.DistanceReader()
	}
	t.Cleanup(func() { reader.Close() })
	if mode == "gateway" || mode == "gateway-shards" {
		executor, _ := newSQLRF3TestExecutor(t)
		auth := serviceauthz.Authority{Generation: 1}
		auth.Node[0] = 1
		backend := PostgreSQLBackend{Executor: executor,
			Authorize:       func(pgwire.SessionIdentity) (serviceauthz.Authority, error) { return auth, nil },
			GraphForSession: func(pgwire.SessionIdentity) query.GraphReader { return reader },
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
	if err = s.BindGraph(reader); err != nil {
		t.Fatal(err)
	}
	if _, err = s.Exec(t.Context(), "CREATE TABLE messages (id STRING PRIMARY KEY, score INTEGER NOT NULL)"); err != nil {
		t.Fatal(err)
	}
	return s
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
	for _, mode := range []string{"memory", "file", "gateway", "gateway-shards", "network"} {
		b.Run(mode, func(b *testing.B) {
			db := unifiedSession(b, mode)
			defer db.Close()
			ctx := b.Context()
			const q = "SELECT graph_distance(?, ?)"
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
