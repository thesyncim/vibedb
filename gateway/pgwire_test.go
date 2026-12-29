package gateway

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	queryplanner "github.com/thesyncim/vibedb-ext/planner"
	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/pgwire"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/shardservice"
	driver "github.com/thesyncim/vibedb/sql/driver"
)

type postgresBoundProbeTransport struct{ *sqlRF3TestTransport }

func (c *postgresBoundProbeTransport) ProbeReplicated(ctx context.Context, route ReplicatedRoute, endpoint ReplicatedEndpoint,
	capability serviceauthz.Capability,
) (*shardservice.ReplicatedResponse, error) {
	response, err := c.DoReplicated(ctx, endpoint, &shardservice.ReplicatedRequest{
		Operation: shardservice.ReplicatedProbe, Capability: capability,
		Fence: shardservice.ReplicatedFence{Group: route.Group},
	})
	if err == nil {
		_, err = bindReplicatedObservation(route, endpoint, response)
	}
	return response, err
}

func TestPostgreSQLHeldReadRefreshesStaleCatalog(t *testing.T) {
	for _, cold := range []bool{false, true} {
		t.Run(map[bool]string{false: "held-leader", true: "cold-discovery"}[cold], func(t *testing.T) {
			executor, transport := newSQLRF3TestExecutor(t)
			current := executor.catalog.Current()
			descriptors := current.ReplicatedShardDescriptors()
			for i := range descriptors {
				descriptors[i].Command.RouteGeneration++
			}
			fresh, err := NewSnapshotWithReplicatedTableMetadata(cloneConfig(current.config), current.endpoints,
				current.Generation()+1, nil, nil, descriptors, current.ReplicatedTableProfiles())
			if err != nil {
				t.Fatal(err)
			}
			available, refreshes := false, 0
			executor.refresh = func(context.Context, uint64) (*Snapshot, error) {
				refreshes++
				if available {
					return fresh, nil
				}
				return current, nil
			}
			backend := &PostgreSQLBackend{Executor: executor, Authorize: func(pgwire.SessionIdentity) (serviceauthz.Authority, error) {
				return serviceauthz.Authority{Node: [16]byte{1}, Generation: 1}, nil
			}}
			session, err := backend.NewSession(t.Context(), pgwire.SessionIdentity{})
			if err != nil {
				t.Fatal(err)
			}
			defer session.Close()
			statement, err := session.Prepare(t.Context(), `SELECT id FROM messages WHERE id = 'a'`)
			if err != nil {
				t.Fatal(err)
			}
			defer statement.Close()
			var rows pgwire.BackendRows
			defer rows.Close()
			if err := statement.QueryInto(t.Context(), nil, &rows); err != nil {
				t.Fatal(err)
			}
			if err := rows.Close(); err != nil {
				t.Fatal(err)
			}
			for group, route := range transport.routes {
				route.Command.RouteGeneration++
				transport.routes[group] = route
			}
			if cold {
				native, err := NewReplicatedExecutor(&postgresBoundProbeTransport{transport}, 3, time.Second)
				if err != nil {
					t.Fatal(err)
				}
				executor.client = &ReplicatedSQLTransport{Executor: native}
			}
			if err := statement.QueryInto(t.Context(), nil, &rows); !errors.Is(err, ErrStaleGeneration) ||
				!errors.Is(err, driver.ErrTransactionConflict) || rows.Next() || refreshes != 1 {
				t.Fatalf("stale read must abort with no rows: err=%v refreshes=%d", err, refreshes)
			}
			available = true
			if err := statement.QueryInto(t.Context(), nil, &rows); err != nil || !rows.Next() || rows.Next() ||
				executor.catalog.Current().Generation() != fresh.Generation() || refreshes != 2 {
				t.Fatalf("same statement did not recover: err=%v refreshes=%d", err, refreshes)
			}
		})
	}
}

func TestPostgreSQLRF3ReadOnlyStateLimitsAndCancellation(t *testing.T) {
	executor, client := newSQLRF3TestExecutor(t)
	authority := serviceauthz.Authority{Generation: 1}
	authority.Node[0] = 1
	backend := &PostgreSQLBackend{Executor: executor, Authorize: func(pgwire.SessionIdentity) (serviceauthz.Authority, error) { return authority, nil }}
	ctx := context.Background()
	session, err := backend.NewSession(ctx, pgwire.SessionIdentity{})
	if err != nil {
		t.Fatal(err)
	}
	defer session.Close()
	if _, err := session.Prepare(ctx, `DELETE FROM messages WHERE id = 'a'`); !errors.Is(err, driver.ErrReadOnlyTransaction) {
		t.Fatalf("write not refused: %v", err)
	}
	if client.queries != 0 {
		t.Fatal("write dispatched")
	}
	if err := session.Begin(ctx, driver.TxOptions{Isolation: driver.IsolationSerializable}); err == nil {
		t.Fatal("invented serializable isolation")
	}
	if err := session.Begin(ctx, driver.TxOptions{}); err != nil {
		t.Fatal(err)
	}
	session.MarkFailed()
	if _, err := session.Prepare(ctx, `SELECT 1`); !errors.Is(err, driver.ErrTransactionFailed) {
		t.Fatal(err)
	}
	if err := session.Rollback(ctx); err != nil || session.State() != driver.SessionIdle {
		t.Fatal(err)
	}
	statement, err := session.Prepare(ctx, `SELECT id FROM messages`)
	if err != nil {
		t.Fatal(err)
	}
	defer statement.Close()
	if err := session.SetResultLimits(1, 4<<20); err != nil {
		t.Fatal(err)
	}
	var rows pgwire.BackendRows
	defer rows.Close()
	if err := statement.QueryInto(ctx, nil, &rows); !errors.Is(err, ErrResultLimit) {
		t.Fatalf("aggregate row limit not enforced: %v", err)
	}
	if rows.Next() {
		t.Fatal("partial rows escaped")
	}
	var flag query.CancelFlag
	if err := session.SetCancelFlag(&flag); err != nil {
		t.Fatal(err)
	}
	flag.Cancel()
	before := client.queries
	if err := statement.QueryInto(ctx, nil, &rows); !errors.Is(err, query.ErrCanceled) {
		t.Fatal(err)
	}
	if client.queries != before {
		t.Fatal("canceled query dispatched")
	}
	flag.Reset()
	point, err := session.Prepare(ctx, `SELECT id FROM messages WHERE id = 'a'`)
	if err != nil {
		t.Fatal(err)
	}
	defer point.Close()
	client.started = make(chan struct{}, 1)
	done := make(chan error, 1)
	go func() { done <- point.QueryInto(ctx, nil, &rows) }()
	select {
	case <-client.started:
	case <-time.After(5 * time.Second):
		t.Fatal("query did not start")
	}
	flag.Cancel()
	session.(*postgresSession).Cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("lost cancellation: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("in-flight query was not canceled")
	}
	if rows.Next() {
		t.Fatal("canceled query exposed rows")
	}
}

func TestPostgreSQLRF3MaterializesNull(t *testing.T) {
	executor, transport := newSQLRF3TestExecutor(t)
	transport.nullResult = true
	authority := serviceauthz.Authority{Generation: 1}
	authority.Node[0] = 1
	backend := &PostgreSQLBackend{Executor: executor, Authorize: func(pgwire.SessionIdentity) (serviceauthz.Authority, error) { return authority, nil }}
	s, err := backend.NewSession(context.Background(), pgwire.SessionIdentity{})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	p, err := s.Prepare(context.Background(), `SELECT id FROM messages`)
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	var rows pgwire.BackendRows
	defer rows.Close()
	if err := p.QueryInto(context.Background(), nil, &rows); err != nil {
		t.Fatal(err)
	}
	n := 0
	for rows.Next() {
		n++
		if !rows.Cell(0).IsNull() {
			t.Fatalf("native NULL became invalid cell: %+v", rows.Cell(0))
		}
	}
	if n != 2 {
		t.Fatalf("scatter NULL rows=%d", n)
	}
}

func BenchmarkPostgreSQLRF3PreparedPointQuery(b *testing.B) {
	executor, _ := newSQLRF3TestExecutor(b)
	authority := serviceauthz.Authority{Generation: 1}
	authority.Node[0] = 1
	backend := &PostgreSQLBackend{
		Executor: executor,
		Authorize: func(pgwire.SessionIdentity) (serviceauthz.Authority, error) {
			return authority, nil
		},
	}
	session, err := backend.NewSession(b.Context(), pgwire.SessionIdentity{})
	if err != nil {
		b.Fatal(err)
	}
	defer session.Close()
	statement, err := session.Prepare(b.Context(), `SELECT id FROM messages WHERE id = ?`)
	if err != nil {
		b.Fatal(err)
	}
	defer statement.Close()
	args := []any{"a"}
	var rows pgwire.BackendRows
	run := func() {
		if err := statement.QueryInto(b.Context(), args, &rows); err != nil {
			b.Fatal(err)
		}
		for rows.Next() {
			_ = rows.Cell(0)
		}
		if err := rows.Close(); err != nil {
			b.Fatal(err)
		}
	}
	run()
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		run()
	}
}

func TestPostgreSQLPreparedReadReusesPhysicalPlanAndResultStorage(t *testing.T) {
	executor, transport := newSQLRF3TestExecutor(t)
	authority := serviceauthz.Authority{Generation: 1}
	authority.Node[0] = 1
	backend := &PostgreSQLBackend{
		Executor: executor,
		Authorize: func(pgwire.SessionIdentity) (serviceauthz.Authority, error) {
			return authority, nil
		},
	}
	backendSession, err := backend.NewSession(t.Context(), pgwire.SessionIdentity{})
	if err != nil {
		t.Fatal(err)
	}
	defer backendSession.Close()
	statement, err := backendSession.Prepare(t.Context(), `SELECT id FROM messages WHERE id = ?`)
	if err != nil {
		t.Fatal(err)
	}
	defer statement.Close()
	prepared := statement.(*postgresStatement)
	session := backendSession.(*postgresSession)
	snap := executor.catalog.Current()
	manifest, ok := snap.Manifest("data")
	if !ok {
		t.Fatal("missing data manifest")
	}
	mapper := distribution.NewNativeMapper(1)
	sameShardKeys := make([]string, 0, 2)
	for i := 0; i < 10000 && len(sameShardKeys) < 2; i++ {
		candidate := fmt.Sprintf("k%d", i)
		p, err := mapper.PointFor([]distribution.Scalar{distribution.NewString(candidate)})
		if err != nil {
			t.Fatalf("PointFor(%q): %v", candidate, err)
		}
		if id, ok := manifest.ResolvePoint(p); ok && id == "left" {
			sameShardKeys = append(sameShardKeys, candidate)
		}
	}
	if len(sameShardKeys) != 2 {
		t.Fatalf("found %d keys for shard left, want 2", len(sameShardKeys))
	}
	var rows pgwire.BackendRows
	var physical *queryplanner.Plan
	for execution, key := range []string{sameShardKeys[0], sameShardKeys[1], sameShardKeys[0]} {
		if err := statement.QueryInto(t.Context(), []any{key}, &rows); err != nil {
			t.Fatal(err)
		}
		if !rows.Next() || rows.Cell(0).IsNull() || rows.Next() {
			t.Fatalf("point result for %q is incomplete", key)
		}
		if err := rows.Close(); err != nil {
			t.Fatal(err)
		}
		if prepared.execution.physical == nil {
			t.Fatal("prepared execution did not retain its physical plan")
		}
		if execution == 0 {
			physical = prepared.execution.physical
		} else if prepared.execution.physical != physical {
			t.Fatal("identical route shape rebuilt its physical plan")
		}
	}
	if transport.queries != 3 {
		t.Fatalf("dispatched %d queries", transport.queries)
	}
	if cap(session.params) < 1 || cap(session.materialized.Columns) < 1 {
		t.Fatal("session did not retain warmed parameter and column storage")
	}
	// The reply's own cells served the rows, so none may outlive them here.
	if session.materialized.Columns[:1][0].Cells != nil {
		t.Fatal("closed rows retained response cells")
	}
}
