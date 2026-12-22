package gateway

import (
	"context"
	"errors"
	"fmt"
	"net"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/shardservice"
	"github.com/thesyncim/vibedb/shardservice/shardtest"
	sqlast "github.com/thesyncim/vibedb/sql"
)

// shardNode is one in-process shard server plus the ownership and address a
// gateway reaches it by.
type shardNode struct {
	address string
	own     shardservice.Ownership
	server  *shardservice.Server
}

// seedStmt is one setup statement run against a shard before the read.
type seedStmt struct {
	sql    string
	params []shardservice.Param
}

// newShardNode builds a shard server over a fresh durable catalog for own,
// reachable at address.
func newShardNode(t *testing.T, address string, own shardservice.Ownership) shardNode {
	t.Helper()
	db := initializeTestShardStore(
		t, filepath.Join(t.TempDir(), address+".vdb"), own,
	)
	srv, err := shardservice.NewServer(db, own, shardservice.Options{})
	if err != nil {
		t.Fatalf("NewServer %s: %v", address, err)
	}
	t.Cleanup(func() { _ = srv.Close() })
	return shardNode{address: address, own: own, server: srv}
}

// dialer returns a DialFunc that pipes each round-trip to the addressed server.
func dialer(nodes map[string]shardNode) DialFunc {
	return func(_ context.Context, address string) (net.Conn, error) {
		node, ok := nodes[address]
		if !ok {
			return nil, fmt.Errorf("no shard at %q", address)
		}
		client, server := net.Pipe()
		go node.server.ServeConn(server)
		return client, nil
	}
}

// seed runs the setup statements against one node over the wire, admitting
// against its ownership coordinates.
func seed(t *testing.T, c *Client, node shardNode, stmts ...seedStmt) {
	t.Helper()
	for _, s := range stmts {
		req := &shardservice.ShardRequest{
			SQL: s.sql, Params: s.params,
			Distribution:         node.own.Distribution,
			Shard:                node.own.Shard,
			AllocationGeneration: node.own.AllocationGeneration,
			RoutingVersion:       node.own.RoutingVersion,
			OwnershipEpoch:       node.own.Epoch,
			ExecutionMode:        shardservice.ExecutionReadWrite,
		}
		if _, err := c.Do(context.Background(), node.address, req); err != nil {
			t.Fatalf("seed %q on %s: %v", s.sql, node.address, err)
		}
	}
}

// twoShardSnapshot builds a snapshot whose two-shard tenant_data manifest routes
// endpoints ep-a/ep-b to the two node addresses at the given generation and
// manifest routing version.
func twoShardSnapshot(t *testing.T, gen uint64, version distribution.RoutingVersion) *Snapshot {
	t.Helper()
	config := distribution.ClusterConfig{
		Distributions: []distribution.DistributionSpec{{Name: "tenant_data", Arity: 1, MapperVersion: 1}},
		Placements:    []distribution.TablePlacement{{Table: "messages", Distribution: "tenant_data", Columns: []string{"/tenant_id"}}},
		Manifests:     []*distribution.Manifest{testManifest(t, version)},
	}
	snap, err := NewSnapshot(config, map[distribution.EndpointID]string{"ep-a": "shard-a", "ep-b": "shard-b"}, gen)
	if err != nil {
		t.Fatalf("NewSnapshot: %v", err)
	}
	return snap
}

// twoShardSeedKeys returns two keys routed to "-80" (seeded with n=1, n=3) and
// two keys routed to "80-" (seeded with n=2, n=4) under the current native
// mapper. Deriving keys from the live manifest and mapper keeps SQL routing and
// physical shard seeding consistent across tuple-codec changes.
func twoShardSeedKeys(t testing.TB) (shardA [2]string, shardB [2]string) {
	t.Helper()
	manifest := testManifest(t, 1)
	mapper := distribution.NewNativeMapper(1)
	pick := func(want distribution.ShardID, prefix string) [2]string {
		var out [2]string
		found := 0
		for i := 1; i < 10000 && found < 2; i++ {
			key := fmt.Sprintf("%s%d", prefix, i)
			p, err := mapper.PointFor([]distribution.Scalar{distribution.NewString(key)})
			if err != nil {
				t.Fatalf("PointFor(%q): %v", key, err)
			}
			if id, ok := manifest.ResolvePoint(p); ok && id == want {
				out[found] = key
				found++
			}
		}
		if found < 2 {
			t.Fatalf("found %d keys for shard %s, want 2", found, want)
		}
		return out
	}
	return pick("-80", "a"), pick("80-", "b")
}

// newTwoShardCluster wires two shard nodes (owning -80 and 80- at routing
// version) plus a client dialing them, and seeds the messages table on each.
func newTwoShardCluster(t *testing.T, version distribution.RoutingVersion) (*Client, map[string]shardNode) {
	t.Helper()
	shardAKeys, shardBKeys := twoShardSeedKeys(t)
	nodes := map[string]shardNode{
		"shard-a": newShardNode(t, "shard-a", shardservice.Ownership{Distribution: "tenant_data", Shard: "-80", AllocationGeneration: 1, Epoch: 7, RoutingVersion: version}),
		"shard-b": newShardNode(t, "shard-b", shardservice.Ownership{Distribution: "tenant_data", Shard: "80-", AllocationGeneration: 2, Epoch: 9, RoutingVersion: version}),
	}
	c := NewClient(dialer(nodes))
	ddl := seedStmt{sql: `CREATE TABLE messages (tenant_id STRING PRIMARY KEY, n INTEGER NOT NULL)`}
	seed(t, c, nodes["shard-a"], ddl,
		seedStmt{sql: `INSERT INTO messages (tenant_id, n) VALUES (?, ?)`, params: []shardservice.Param{shardservice.StringParam(shardAKeys[0]), shardservice.NumberParam("1")}},
		seedStmt{sql: `INSERT INTO messages (tenant_id, n) VALUES (?, ?)`, params: []shardservice.Param{shardservice.StringParam(shardAKeys[1]), shardservice.NumberParam("3")}},
	)
	seed(t, c, nodes["shard-b"], ddl,
		seedStmt{sql: `INSERT INTO messages (tenant_id, n) VALUES (?, ?)`, params: []shardservice.Param{shardservice.StringParam(shardBKeys[0]), shardservice.NumberParam("2")}},
		seedStmt{sql: `INSERT INTO messages (tenant_id, n) VALUES (?, ?)`, params: []shardservice.Param{shardservice.StringParam(shardBKeys[1]), shardservice.NumberParam("4")}},
	)
	return c, nodes
}

// scatterQuery is a bounded scatter read of the ordered n column across shards.
func scatterQuery() Query {
	return Query{
		SQL:   `SELECT n FROM messages ORDER BY n`,
		Class: ClassBatch,
	}
}

// TestExecutorScatterMerge drives a bounded scatter read across two shards and
// proves the gateway fans out, merges the already-ordered shard rows into one
// globally ordered result, and records the route and fan-out metrics.
func TestExecutorScatterMerge(t *testing.T) {
	c, _ := newTwoShardCluster(t, 3)
	e := NewExecutor(c, NewCatalogHolder(twoShardSnapshot(t, 1, 3)), Options{})

	res, err := e.Query(context.Background(), scatterQuery())
	if err != nil {
		t.Fatalf("Query: %v", err)
	}
	if res.RouteKind != distribution.RouteScatter {
		t.Fatalf("route kind = %v, want Scatter", res.RouteKind)
	}
	if res.ShardsFanned != 2 {
		t.Fatalf("shards fanned = %d, want 2", res.ShardsFanned)
	}
	if got := decodeInts(t, cellsOf(res.Rows)); !equalInts(got, []int64{1, 2, 3, 4}) {
		t.Fatalf("merged rows = %v, want [1 2 3 4]", got)
	}

	m := e.Metrics()
	if m.RouteScatter != 1 || m.ShardsFanned != 2 || m.RowsReturned != 4 {
		t.Fatalf("metrics = %+v, want one scatter fanning 2 shards returning 4 rows", m)
	}
}

// TestExecutorSingleShardPassthrough proves a single-shard route streams the
// shard's own ordered result through unchanged, without a merge pass.
func TestExecutorSingleShardPassthrough(t *testing.T) {
	own := shardservice.Ownership{Distribution: "tenant_data", Shard: "all", AllocationGeneration: 1, Epoch: 11, RoutingVersion: 4}
	nodes := map[string]shardNode{"solo": newShardNode(t, "solo", own)}
	c := NewClient(dialer(nodes))
	seed(t, c, nodes["solo"],
		seedStmt{sql: `CREATE TABLE messages (tenant_id STRING PRIMARY KEY, n INTEGER NOT NULL)`},
		seedStmt{sql: `INSERT INTO messages (tenant_id, n) VALUES ('x', 5)`},
		seedStmt{sql: `INSERT INTO messages (tenant_id, n) VALUES ('y', 1)`},
		seedStmt{sql: `INSERT INTO messages (tenant_id, n) VALUES ('z', 3)`},
	)

	man, err := distribution.NewManifest("tenant_data", 4, []distribution.Shard{{
		ID:                   "all",
		AllocationGeneration: 1,
		Range:                distribution.KeyRange{Start: distribution.KeyspacePoint{}, End: distribution.KeyspaceEnd{Max: true}},
		Leaders:              []distribution.EndpointID{"ep-solo"},
		Epoch:                11,
	}})
	if err != nil {
		t.Fatalf("NewManifest: %v", err)
	}
	config := distribution.ClusterConfig{
		Distributions: []distribution.DistributionSpec{{Name: "tenant_data", Arity: 1, MapperVersion: 1}},
		Placements:    []distribution.TablePlacement{{Table: "messages", Distribution: "tenant_data", Columns: []string{"/tenant_id"}}},
		Manifests:     []*distribution.Manifest{man},
	}
	snap, err := NewSnapshot(config, map[distribution.EndpointID]string{"ep-solo": "solo"}, 1)
	if err != nil {
		t.Fatalf("NewSnapshot: %v", err)
	}
	e := NewExecutor(c, NewCatalogHolder(snap), Options{})

	res, err := e.Query(context.Background(), Query{
		SQL:   `SELECT n FROM messages WHERE tenant_id = 'x' ORDER BY n`,
		Class: ClassInteractive,
	})
	if err != nil {
		t.Fatalf("Query: %v", err)
	}
	if res.RouteKind != distribution.RouteSingle || res.ShardsFanned != 1 {
		t.Fatalf("route = %v fanning %d shards, want Single fanning 1", res.RouteKind, res.ShardsFanned)
	}
	if got := decodeInts(t, cellsOf(res.Rows)); !equalInts(got, []int64{5}) {
		t.Fatalf("rows = %v, want [5]", got)
	}
}

// TestExecutorStaleGenerationRetry proves a shard's stale routing-version
// refusal triggers exactly one retry, and only against a strictly newer
// refreshed generation, which then succeeds.
func TestExecutorStaleGenerationRetry(t *testing.T) {
	// The live shards serve routing version 5; the pinned generation 1 routes at
	// version 3, so the first attempt is refused as stale.
	c, _ := newTwoShardCluster(t, 5)
	holder := NewCatalogHolder(twoShardSnapshot(t, 1, 3))

	refreshed := twoShardSnapshot(t, 2, 5)
	var refreshes int
	e := NewExecutor(c, holder, Options{
		MaxRetries: 2,
		Refresh: func(_ context.Context, staleGen uint64) (*Snapshot, error) {
			refreshes++
			if staleGen != 1 {
				t.Errorf("refresh staleGen = %d, want 1", staleGen)
			}
			return refreshed, nil
		},
	})

	res, err := e.Query(context.Background(), scatterQuery())
	if err != nil {
		t.Fatalf("Query: %v", err)
	}
	if res.Retries != 1 {
		t.Fatalf("retries = %d, want 1", res.Retries)
	}
	if res.Generation != 2 {
		t.Fatalf("served generation = %d, want 2", res.Generation)
	}
	if refreshes != 1 {
		t.Fatalf("refresh count = %d, want 1", refreshes)
	}
	if got := decodeInts(t, cellsOf(res.Rows)); !equalInts(got, []int64{1, 2, 3, 4}) {
		t.Fatalf("rows = %v, want [1 2 3 4]", got)
	}
	if m := e.Metrics(); m.Retries != 1 {
		t.Fatalf("metric retries = %d, want 1", m.Retries)
	}
}

func TestExecutorGlobalDeadlineSpansRetryAndSingleRoute(t *testing.T) {
	blocked := make(chan struct{})
	t.Cleanup(func() { close(blocked) })
	var dials int
	client := NewClient(func(_ context.Context, _ string) (net.Conn, error) {
		dials++
		peer, server := net.Pipe()
		go func() {
			defer server.Close()
			if _, err := shardservice.DecodeRequest(server); err != nil {
				return
			}
			if err := shardservice.EncodeResponse(server,
				shardservice.NewErrorResponse(shardservice.ErrorRoutingVersion, "stale")); err != nil {
				return
			}
			if _, err := shardservice.DecodeRequest(server); err != nil {
				return
			}
			<-blocked
		}()
		return peer, nil
	})
	t.Cleanup(func() { _ = client.Close() })

	profiles := DefaultProfiles()
	interactive := profiles[ClassInteractive]
	interactive.GlobalDeadline = 40 * time.Millisecond
	interactive.PerShardDeadline = time.Second
	profiles[ClassInteractive] = interactive
	executor := NewExecutor(client, NewCatalogHolder(twoShardSnapshot(t, 1, 3)), Options{
		Profiles:   profiles,
		MaxRetries: 1,
		Refresh: func(context.Context, uint64) (*Snapshot, error) {
			return twoShardSnapshot(t, 2, 5), nil
		},
	})

	started := time.Now()
	_, err := executor.Query(context.Background(), Query{
		SQL:   `SELECT n FROM messages WHERE tenant_id = 'a1'`,
		Class: ClassInteractive,
	})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("err = %v, want context.DeadlineExceeded", err)
	}
	if elapsed := time.Since(started); elapsed > 500*time.Millisecond {
		t.Fatalf("operation-wide 40ms deadline returned after %s", elapsed)
	}
	if dials != 1 {
		t.Fatalf("stale connection was not reused for retry: dials = %d, want 1", dials)
	}
}

// TestExecutorStaleWithoutNewerGenerationFails proves a stale refusal with no
// newer generation available fails closed rather than routing against stale
// metadata or mixing generations.
func TestExecutorStaleWithoutNewerGenerationFails(t *testing.T) {
	c, _ := newTwoShardCluster(t, 5) // shards serve version 5
	holder := NewCatalogHolder(twoShardSnapshot(t, 1, 3))
	e := NewExecutor(c, holder, Options{MaxRetries: 2}) // no Refresh: holder never advances

	_, err := e.Query(context.Background(), scatterQuery())
	if !errors.Is(err, ErrStaleGeneration) {
		t.Fatalf("err = %v, want errors.Is ErrStaleGeneration", err)
	}
}

// TestExecutorCatalogMissRefreshIsBounded proves an absent-table prepare
// invokes one authenticated refresh at most, then retains the planner's
// useful missing-table diagnostic when the newer generation still lacks it.
func TestExecutorCatalogMissRefreshIsBounded(t *testing.T) {
	holder := NewCatalogHolder(testSnapshot(t, 1))
	var refreshes atomic.Int32
	e := NewExecutor(NewClient(nil), holder, Options{
		Refresh: func(_ context.Context, stale uint64) (*Snapshot, error) {
			refreshes.Add(1)
			return testSnapshot(t, stale+1), nil
		},
	})
	_, err := e.Query(context.Background(), Query{SQL: `SELECT id FROM absent`})
	if !errors.Is(err, ErrTableNotPlaced) {
		t.Fatalf("err = %v, want errors.Is ErrTableNotPlaced", err)
	}
	if got := refreshes.Load(); got != 1 {
		t.Fatalf("refreshes = %d, want one bounded refresh", got)
	}
}

// TestExecutorFailClosedOnShardError proves a shard's non-retryable error fails
// the whole operation rather than returning a partial result.
func TestExecutorFailClosedOnShardError(t *testing.T) {
	c, _ := newTwoShardCluster(t, 3)
	e := NewExecutor(c, NewCatalogHolder(twoShardSnapshot(t, 1, 3)), Options{})

	q := scatterQuery()
	q.SQL = `SELECT n FROM does_not_exist ORDER BY n`
	res, err := e.Query(context.Background(), q)
	if err == nil {
		t.Fatalf("Query returned a result %+v, want a fail-closed error", res)
	}
	if isStaleErr(err) {
		t.Fatalf("err = %v, want a non-retryable planner error", err)
	}
	if !errors.Is(err, ErrTableNotPlaced) {
		t.Fatalf("err = %v, want errors.Is ErrTableNotPlaced", err)
	}
}

// TestExecutorAggregateRowCap proves the gateway enforces its own aggregate row
// cap across shards, independent of each shard's per-request cap.
func TestExecutorAggregateRowCap(t *testing.T) {
	c, _ := newTwoShardCluster(t, 3)
	profiles := DefaultProfiles()
	batch := profiles[ClassBatch]
	batch.MaxAggregateRows = 1 // each shard alone returns two rows
	profiles[ClassBatch] = batch
	e := NewExecutor(c, NewCatalogHolder(twoShardSnapshot(t, 1, 3)), Options{Profiles: profiles})

	_, err := e.Query(context.Background(), scatterQuery())
	if !errors.Is(err, ErrResultLimit) {
		t.Fatalf("err = %v, want errors.Is ErrResultLimit", err)
	}
}

func TestFanoutGroupedBatchesCombinesMultipleFramesInRouteOrder(t *testing.T) {
	columns := []shardservice.Column{{Name: "k", TypeOID: 114}, {Name: "n", TypeOID: 114}}
	batch := func(sequence uint32, final bool, withSchema bool, rows ...[]shardservice.Cell) *shardservice.ShardResponse {
		var schema []shardservice.Column
		if withSchema {
			schema = columns
		}
		return &shardservice.ShardResponse{
			Kind: shardservice.ResponseRowBatch, Columns: schema, Rows: rowsOfJSON(rows),
			RowBatch: shardservice.RowBatchReply{
				Sequence: sequence, ColumnCount: 2, Final: final,
			},
		}
	}
	row := func(key, count string) []shardservice.Cell {
		return []shardservice.Cell{{Bytes: []byte(key)}, {Bytes: []byte(count)}}
	}
	scripts := map[string][]*shardservice.ShardResponse{
		"s0": {
			batch(0, false, true, row(`"a"`, "1")),
			batch(1, true, false, row(`"b"`, "1")),
		},
		"s1": {
			batch(0, true, true, row(`"a"`, "2"), row(`"c"`, "1")),
		},
	}
	served := make(chan error, len(scripts))
	client := NewClient(func(_ context.Context, address string) (net.Conn, error) {
		peer, server := net.Pipe()
		go func() {
			defer server.Close()
			req, err := shardservice.DecodeRequest(server)
			if err == nil && (req.RowBatch.BatchRows != distributedBatchRows ||
				req.RowBatch.BatchBytes != distributedBatchBytes) {
				err = fmt.Errorf("row batch = %+v", req.RowBatch)
			}
			for _, response := range scripts[address] {
				if err != nil {
					break
				}
				err = shardservice.EncodeResponse(server, response)
			}
			served <- err
		}()
		return peer, nil
	})
	t.Cleanup(func() { _ = client.Close() })

	calls := make([]shardCall, 2)
	for i, address := range []string{"s0", "s1"} {
		calls[i] = shardCall{address: address, req: &shardservice.ShardRequest{
			SQL:              `SELECT k, COUNT(*) FROM docs GROUP BY k`,
			PartialAggregate: true, ExecutionMode: shardservice.ExecutionReadOnly,
			MaxRows: 10_000, MaxResultBytes: 1 << 20,
		}}
	}
	e := &Executor{client: client}
	p := DefaultProfiles()[ClassBatch]
	result, err := e.fanout(context.Background(), &plan{
		calls: calls, aggregates: []sqlast.AggKind{sqlast.AggNone, sqlast.AggCount},
		groupKeys: []int{0},
	}, p)
	if err != nil {
		t.Fatalf("fanout: %v", err)
	}
	for range scripts {
		if err := <-served; err != nil {
			t.Fatalf("scripted shard: %v", err)
		}
	}
	want := [][2]string{{`"a"`, "3"}, {`"b"`, "1"}, {`"c"`, "1"}}
	if result.Rows.Len() != len(want) {
		t.Fatalf("rows = %d, want %d", result.Rows.Len(), len(want))
	}
	for i := range want {
		if gotKey, gotCount := string(shardtest.JSONRow(&result.Rows, i)[0].Bytes), string(shardtest.JSONRow(&result.Rows, i)[1].Bytes); gotKey != want[i][0] || gotCount != want[i][1] {
			t.Fatalf("row %d = (%s,%s), want (%s,%s)",
				i, gotKey, gotCount, want[i][0], want[i][1])
		}
	}
}

// TestExecutorNoCatalog proves an executor with no published generation fails
// closed.
func TestExecutorNoCatalog(t *testing.T) {
	e := NewExecutor(NewClient(nil), NewCatalogHolder(nil), Options{})
	_, err := e.Query(context.Background(), scatterQuery())
	if !errors.Is(err, ErrNoCatalog) {
		t.Fatalf("err = %v, want errors.Is ErrNoCatalog", err)
	}
}

// TestExecutorCanceledBeforePreflight proves a canceled request does not parse,
// pin a catalog, or dial a shard.
func TestExecutorCanceledBeforePreflight(t *testing.T) {
	dials := 0
	client := NewClient(func(context.Context, string) (net.Conn, error) {
		dials++
		return nil, errors.New("unexpected dial")
	})
	e := NewExecutor(client, NewCatalogHolder(nil), Options{})
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := e.Query(ctx, Query{SQL: `SELECT 1`})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v, want context.Canceled", err)
	}
	if dials != 0 {
		t.Fatalf("dials = %d, want zero", dials)
	}
}

func TestExecutorRejectsInvalidParameterBeforeDispatch(t *testing.T) {
	dials := 0
	client := NewClient(func(context.Context, string) (net.Conn, error) {
		dials++
		return nil, errors.New("unexpected dial")
	})
	e := NewExecutor(client, NewCatalogHolder(twoShardSnapshot(t, 1, 3)), Options{})
	_, err := e.Query(context.Background(), Query{
		SQL:    `SELECT n FROM messages WHERE tenant_id = ?`,
		Params: []shardservice.Param{{Kind: shardservice.ParamInvalid}},
	})
	if !errors.Is(err, ErrPlanParameters) {
		t.Fatalf("err = %v, want ErrPlanParameters", err)
	}
	if dials != 0 {
		t.Fatalf("dials = %d, want zero", dials)
	}
}

// equalInts reports whether two int64 slices are element-wise equal.
func equalInts(a, b []int64) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}
