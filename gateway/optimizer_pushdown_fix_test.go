package gateway

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/exchange"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	queryplanner "github.com/thesyncim/vibedb/planner"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/shardservice"
	"github.com/thesyncim/vibedb/shardservice/shardtest"
	sqlast "github.com/thesyncim/vibedb/sql"
	vibejson "github.com/thesyncim/vibejson"
)

// ---------------------------------------------------------------------------
// Fix 1: coordinatorLocalSourceFilters must walk ALL nested subqueries
// ---------------------------------------------------------------------------

func TestCoordinatorLocalFilterSkippedWhenTableReferencedInSubquery(t *testing.T) {
	client, nodes := newTwoShardCluster(t, 3)
	t.Cleanup(func() { _ = client.Close() })

	// Create a two-table catalog on the existing two-shard cluster: items and links.
	config := distribution.ClusterConfig{
		Distributions: []distribution.DistributionSpec{{Name: "tenant_data", Arity: 1, MapperVersion: 1}},
		Placements: []distribution.TablePlacement{
			{Table: "messages", Distribution: "tenant_data", Columns: []string{"/tenant_id"}},
			{Table: "items", Distribution: "tenant_data", Columns: []string{"/tenant_id"}},
			{Table: "links", Distribution: "tenant_data", Columns: []string{"/tenant_id"}},
		},
		Manifests: []*distribution.Manifest{testManifest(t, 3)},
	}
	snap, err := NewSnapshot(config, map[distribution.EndpointID]string{"ep-a": "shard-a", "ep-b": "shard-b"}, 5)
	if err != nil {
		t.Fatal(err)
	}
	executor := NewExecutor(client, NewCatalogHolder(snap), Options{})

	shardAKeys, shardBKeys := twoShardSeedKeys(t)
	ddlItems := seedStmt{sql: `CREATE TABLE items (tenant_id STRING PRIMARY KEY, id INTEGER, k STRING, status STRING, parent_id INTEGER)`}
	ddlLinks := seedStmt{sql: `CREATE TABLE links (tenant_id STRING PRIMARY KEY, id INTEGER, k STRING, tier STRING)`}
	// Seed items and links across both shards:
	// - Shard A has active item id=1 (k='k1') AND inactive item id=10 (parent_id=100)
	// - Shard B has active item id=2 (k='k2') and link id=200 (k='k2'), plus link id=100 (k='k1')
	// Note that link id=100 (k='k1') lives on shard B while active item id=1 and
	// inactive item id=10 live on shard A, forcing coordinator join evaluation.
	seed(t, client, nodes["shard-a"],
		ddlItems,
		ddlLinks,
		seedStmt{sql: `INSERT INTO items (tenant_id, id, k, status, parent_id) VALUES (?, 1, 'k1', 'active', 0)`, params: stringParams(shardAKeys[0])},
		seedStmt{sql: `INSERT INTO items (tenant_id, id, k, status, parent_id) VALUES (?, 10, 'k1', 'inactive', 100)`, params: stringParams(shardAKeys[1])},
	)
	seed(t, client, nodes["shard-b"],
		ddlItems,
		ddlLinks,
		seedStmt{sql: `INSERT INTO items (tenant_id, id, k, status, parent_id) VALUES (?, 2, 'k2', 'active', 0)`, params: stringParams(shardBKeys[0])},
		seedStmt{sql: `INSERT INTO links (tenant_id, id, k, tier) VALUES (?, 100, 'k1', 'gold')`, params: stringParams(shardBKeys[0])},
		seedStmt{sql: `INSERT INTO links (tenant_id, id, k, tier) VALUES (?, 200, 'k2', 'silver')`, params: stringParams(shardBKeys[1])},
	)

	// 1a. Exact multi-table correlated EXISTS from the bug report (plan verification):
	// Outer query filters a.status = 'active', while EXISTS needs a2.status = 'inactive'.
	corrJoinExistsSQL := `SELECT a.id, b.id FROM items AS a JOIN links AS b ON a.k = b.k WHERE a.status = 'active' AND b.tier = 'gold' AND EXISTS (SELECT 1 FROM items AS a2 WHERE a2.status = 'inactive' AND a2.parent_id = b.id)`
	prepared, err := snap.Prepare(t.Context(), corrJoinExistsSQL)
	if err != nil {
		t.Fatalf("Prepare correlated JOIN EXISTS: %v", err)
	}
	filters, _ := coordinatorLocalSourceFilters(prepared.statement.Select, nil)
	if _, pushedItems := lookupCoordinatorLocalFilter(filters, "items"); pushedItems {
		t.Fatalf("items local filter MUST NOT be pushed when referenced in EXISTS subquery: %+v", filters)
	}
	if lf, pushedLinks := lookupCoordinatorLocalFilter(filters, "links"); !pushedLinks || !strings.Contains(lf.sql, `"tier" = ?`) {
		t.Fatalf("single-reference table links should still receive local filter pushdown: %+v", filters)
	}
	spExists, err := executor.planCoordinator(t.Context(), snap, Query{SQL: corrJoinExistsSQL, Class: ClassBatch}, prepared, DefaultProfiles()[ClassBatch], nil)
	if err != nil {
		t.Fatalf("planCoordinator correlated JOIN EXISTS: %v", err)
	}
	for _, call := range spExists.dispatch.calls {
		if strings.Contains(call.req.SQL, `"status" = ?`) {
			t.Fatalf("shard SQL pushed a.status = 'active' onto shared items scan: %s", call.req.SQL)
		}
	}

	// 1b. End-to-end execution: JOIN + EXISTS referencing outer table with opposite filter.
	joinExistsSQL := `SELECT a.id, b.id FROM items AS a JOIN links AS b ON a.k = b.k WHERE a.status = 'active' AND b.tier = 'gold' AND EXISTS (SELECT 1 FROM items AS a2 WHERE a2.status = 'inactive' AND a2.parent_id = 100)`
	res, err := executor.Query(t.Context(), Query{SQL: joinExistsSQL, Class: ClassBatch})
	if err != nil {
		t.Fatalf("Query JOIN EXISTS: %v", err)
	}
	var got []string
	for _, row := range shardtest.JSONRows(&res.Rows) {
		got = append(got, joinedSQLCells(row))
	}
	if !reflect.DeepEqual(got, []string{"1|100"}) {
		t.Fatalf("JOIN EXISTS query rows = %v, want [1|100]", got)
	}

	// 1c. End-to-end execution: correlated self-referencing EXISTS on single outer table.
	corrExistsSQL := `SELECT a.id FROM items AS a WHERE a.status = 'active' AND EXISTS (SELECT 1 FROM items AS a2 WHERE a2.status = 'inactive' AND a2.k = a.k)`
	resCorr, err := executor.Query(t.Context(), Query{SQL: corrExistsSQL, Class: ClassBatch})
	if err != nil {
		t.Fatalf("Query correlated EXISTS: %v", err)
	}
	got = nil
	for _, row := range shardtest.JSONRows(&resCorr.Rows) {
		got = append(got, joinedSQLCells(row))
	}
	if !reflect.DeepEqual(got, []string{"1"}) {
		t.Fatalf("correlated EXISTS rows = %v, want [1]", got)
	}

	itemsFilter := func(stmt *sqlast.SelectStmt) coordinatorLocalFilter {
		filters, _ := coordinatorLocalSourceFilters(stmt, nil)
		filter, _ := lookupCoordinatorLocalFilter(filters, "items")
		return filter
	}

	// 2. Self-referencing IN subquery in WHERE:
	inSQL := `SELECT a.id FROM items AS a WHERE a.status = 'active' AND a.k IN (SELECT a2.k FROM items AS a2 WHERE a2.status = 'inactive')`
	prepIn, err := snap.Prepare(t.Context(), inSQL)
	if err != nil {
		t.Fatalf("Prepare IN: %v", err)
	}
	if lf := itemsFilter(prepIn.statement.Select); lf.sql != "" {
		t.Fatalf("items filter pushed despite IN subquery self-reference: %+v", lf)
	}
	resIn, err := executor.Query(t.Context(), Query{SQL: inSQL, Class: ClassBatch})
	if err != nil {
		t.Fatalf("Query IN: %v", err)
	}
	got = nil
	for _, row := range shardtest.JSONRows(&resIn.Rows) {
		got = append(got, joinedSQLCells(row))
	}
	if !reflect.DeepEqual(got, []string{"1"}) {
		t.Fatalf("IN subquery rows = %v, want [1]", got)
	}

	// 3. End-to-end execution: scalar comparison subquery referencing outer table
	// with opposite status filter. Without the fix, pushing a.status = 'active'
	// hides the inactive row (id=10), causing MAX(a2.id) to evaluate to NULL and
	// returning 0 rows instead of [1, 2].
	scalarSubSQL := `SELECT a.id FROM items AS a WHERE a.status = 'active' AND a.id < (SELECT MAX(a2.id) FROM items AS a2 WHERE a2.status = 'inactive') ORDER BY a.id`
	prepScalar, err := snap.Prepare(t.Context(), scalarSubSQL)
	if err != nil {
		t.Fatalf("Prepare scalar subquery: %v", err)
	}
	if lf := itemsFilter(prepScalar.statement.Select); lf.sql != "" {
		t.Fatalf("items filter pushed despite scalar subquery self-reference: %+v", lf)
	}
	resScalar, err := executor.Query(t.Context(), Query{SQL: scalarSubSQL, Class: ClassBatch})
	if err != nil {
		t.Fatalf("Query scalar subquery: %v", err)
	}
	got = nil
	for _, row := range shardtest.JSONRows(&resScalar.Rows) {
		got = append(got, joinedSQLCells(row))
	}
	if !reflect.DeepEqual(got, []string{"1", "2"}) {
		t.Fatalf("scalar subquery rows = %v, want [1 2]", got)
	}

	// 4. Verify table reference counting also catches SELECT CASE, ORDER BY,
	// UNION, HAVING, and JOIN ON subqueries so none of them push conflicting filters:
	for _, tc := range []struct {
		name string
		sql  string
	}{
		{
			name: "SELECT CASE EXISTS",
			sql:  `SELECT a.id, CASE WHEN EXISTS (SELECT 1 FROM items AS a2 WHERE a2.status = 'inactive' AND a2.k = a.k) THEN 1 ELSE 0 END FROM items AS a WHERE a.status = 'active' ORDER BY a.id`,
		},
		{
			name: "ORDER BY CASE EXISTS",
			sql:  `SELECT a.id FROM items AS a WHERE a.status = 'active' ORDER BY CASE WHEN EXISTS (SELECT 1 FROM items AS a2 WHERE a2.status = 'inactive') THEN a.id ELSE -a.id END`,
		},
		{
			name: "UNION inside EXISTS",
			sql:  `SELECT a.id FROM items AS a WHERE a.status = 'active' AND EXISTS (SELECT 1 FROM links UNION SELECT 1 FROM items AS a2 WHERE a2.status = 'inactive')`,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p, err := snap.Prepare(t.Context(), tc.sql)
			if err != nil {
				t.Fatalf("Prepare %s: %v", tc.name, err)
			}
			var counts coordinatorTableCounter
			coordinatorCountTableRefsInto(p.statement.Select, &counts)
			if got := counts.get("items"); got < 2 {
				t.Fatalf("%s: items reference count = %d, want >= 2", tc.name, got)
			}
			if lf := itemsFilter(p.statement.Select); lf.sql != "" {
				t.Fatalf("%s: items filter must not be pushed: %+v", tc.name, lf)
			}
		})
	}

	// Synthetic AST check for HAVING and JOIN ON subqueries as well:
	subItems := &sqlast.SelectStmt{From: []sqlast.TableRef{{Kind: sqlast.RelationTable, Name: "items"}}}
	whereActive := &sqlast.Expr{
		Kind:  sqlast.ExprCompare,
		Op:    sqlast.OpEq,
		Path:  &sqlast.PathExpr{Source: 0, Segments: []sqlast.Segment{{Key: "status"}}},
		Value: sqlast.Operand{Kind: sqlast.OperandString, Text: "active"},
	}
	havingStmt := &sqlast.SelectStmt{
		From:   []sqlast.TableRef{{Kind: sqlast.RelationTable, Name: "items"}},
		Where:  whereActive,
		Having: &sqlast.Expr{Kind: sqlast.ExprExists, Subquery: subItems},
	}
	if lf := itemsFilter(havingStmt); lf.sql != "" {
		t.Fatalf("HAVING subquery failed to block items filter pushdown: %+v", lf)
	}
	onStmt := &sqlast.SelectStmt{
		From: []sqlast.TableRef{
			{Kind: sqlast.RelationTable, Name: "items"},
			{
				Kind: sqlast.RelationTable,
				Name: "links",
				Join: sqlast.JoinInner,
				On:   &sqlast.JoinCond{Expr: &sqlast.Expr{Kind: sqlast.ExprExists, Subquery: subItems}},
			},
		},
		Where: whereActive,
	}
	if lf := itemsFilter(onStmt); lf.sql != "" {
		t.Fatalf("JOIN ON subquery failed to block items filter pushdown: %+v", lf)
	}
}

// ---------------------------------------------------------------------------
// Fix 2: Enable RF3 Repartition GROUP BY in optimizer + canonical partitioning
// ---------------------------------------------------------------------------

type rf3RepartitionTestTransport struct {
	mu      sync.Mutex
	routes  map[raftmember.GroupKey]ReplicatedRoute
	perRows map[distribution.ShardID][][]shardservice.Cell
	queries int
	partial int
}

func (c *rf3RepartitionTestTransport) DoReplicated(_ context.Context, endpoint ReplicatedEndpoint, req *shardservice.ReplicatedRequest) (*shardservice.ReplicatedResponse, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	route := c.routes[req.Fence.Group]
	state := shardservice.ReplicatedMemberState{
		Fence: shardservice.ReplicatedFence{
			Group:                route.Group,
			AllocationGeneration: route.AllocationGeneration,
			Command:              route.Command,
			MemberID:             endpoint.Member,
			StoreID:              endpoint.StoreID,
			NodeIncarnation:      endpoint.NodeIncarnation,
			Term:                 3,
		},
		LeaderID:          2,
		Applied:           20,
		Commit:            20,
		CheckpointApplied: 1,
	}
	if req.Operation == shardservice.ReplicatedProbe {
		return &shardservice.ReplicatedResponse{Kind: shardservice.ReplicatedHandshake, HasState: true, State: state}, nil
	}
	if req.Operation != shardservice.ReplicatedQueryLeader || req.Capability != serviceauthz.CapabilityDataRead || endpoint.Member != 2 {
		return nil, ErrReplicatedRoute
	}
	inner, err := shardservice.DecodeRequest(bytes.NewReader(req.Query))
	if err != nil {
		return nil, err
	}
	c.queries++
	if inner.PartialAggregate {
		c.partial++
	}
	cols := []shardservice.Column{
		{Name: "grp", TypeOID: 114},
		{Name: "count(*)", TypeOID: 114},
		{Name: "sum(v)", TypeOID: 114},
	}
	rows := c.perRows[route.Shard]
	var encoded bytes.Buffer
	if err := shardservice.EncodeResponse(&encoded, shardservice.RowsResponse(cols, rowsOfJSON(rows))); err != nil {
		return nil, err
	}
	return &shardservice.ReplicatedResponse{
		Kind:        shardservice.ReplicatedQueryResult,
		HasState:    true,
		State:       state,
		ReadApplied: 20,
		Value:       encoded.Bytes(),
	}, nil
}

func newRF3FourShardRepartitionFixture(t testing.TB, stats []TableStatistics) (*Snapshot, *Executor, *rf3RepartitionTestTransport) {
	t.Helper()
	config, endpoints, baseDesc, profile := testReplicatedTableInput(t)
	b1 := distribution.KeyspacePoint{0x40}
	b2 := distribution.KeyspacePoint{0x80}
	b3 := distribution.KeyspacePoint{0xc0}
	leaders := []distribution.EndpointID{"peer-a", "peer-b", "peer-c"}
	shardIDs := []distribution.ShardID{"s0", "s1", "s2", "s3"}
	manifest, err := distribution.NewManifest("data", 3, []distribution.Shard{
		{ID: "s0", AllocationGeneration: 1, Epoch: 7, Leaders: leaders, Range: distribution.KeyRange{End: distribution.KeyspaceEnd{Point: b1}}},
		{ID: "s1", AllocationGeneration: 2, Epoch: 7, Leaders: leaders, Range: distribution.KeyRange{Start: b1, End: distribution.KeyspaceEnd{Point: b2}}},
		{ID: "s2", AllocationGeneration: 3, Epoch: 7, Leaders: leaders, Range: distribution.KeyRange{Start: b2, End: distribution.KeyspaceEnd{Point: b3}}},
		{ID: "s3", AllocationGeneration: 4, Epoch: 7, Leaders: leaders, Range: distribution.KeyRange{Start: b3, End: distribution.KeyspaceEnd{Max: true}}},
	})
	if err != nil {
		t.Fatal(err)
	}
	config.Manifests = []*distribution.Manifest{manifest}
	descriptors := make([]ReplicatedShardDescriptor, 4)
	for i, id := range shardIDs {
		d := baseDesc
		d.Shard = id
		d.AllocationGeneration = distribution.ShardAllocationGeneration(i + 1)
		d.Group.GroupID[0] += byte(i)
		d.Group.ShardIncarnation[0] += byte(i)
		descriptors[i] = d
	}
	snap, err := NewSnapshotWithReplicatedTableMetadata(config, endpoints, 5, nil, stats, descriptors, []ReplicatedTableProfile{profile})
	if err != nil {
		t.Fatal(err)
	}
	transport := &rf3RepartitionTestTransport{
		routes:  make(map[raftmember.GroupKey]ReplicatedRoute, 4),
		perRows: make(map[distribution.ShardID][][]shardservice.Cell, 4),
	}
	for _, id := range shardIDs {
		r, ok := snap.ResolveReplicatedRoute("data", id, nil)
		if !ok {
			t.Fatalf("ResolveReplicatedRoute(%s) failed", id)
		}
		transport.routes[r.Group] = r
	}
	native, err := NewReplicatedExecutor(transport, 3, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	profiles := DefaultProfiles()
	batch := profiles[ClassBatch]
	// 100,000 groups exceed 40 MiB central state cap (~75 MiB), while 4 RF3
	// reducers hold ~26,500 groups (~20 MiB) <= MaxWorkerAggregateBytes (32 MiB).
	batch.MaxAggregateBytes = 40 << 20
	batch.MaxWorkerAggregateBytes = 32 << 20
	profiles[ClassBatch] = batch
	exec := NewExecutor(&ReplicatedSQLTransport{Executor: native}, NewCatalogHolder(snap), Options{Profiles: profiles})
	return snap, exec, transport
}

func TestRF3RepartitionGroupBySelectedAndExecuted(t *testing.T) {
	stats := []TableStatistics{{
		Table:    "messages",
		Rows:     Estimate{Value: 1_000_000, Lower: 800_000, Upper: 1_000_000, Confidence: 0.9},
		RowBytes: Estimate{Value: 128, Lower: 96, Upper: 128, Confidence: 0.9},
		Partitions: []PartitionStatistics{
			{Partition: "s0", Rows: Estimate{Value: 250_000, Lower: 200_000, Upper: 250_000, Confidence: 0.9}},
			{Partition: "s1", Rows: Estimate{Value: 250_000, Lower: 200_000, Upper: 250_000, Confidence: 0.9}},
			{Partition: "s2", Rows: Estimate{Value: 250_000, Lower: 200_000, Upper: 250_000, Confidence: 0.9}},
			{Partition: "s3", Rows: Estimate{Value: 250_000, Lower: 200_000, Upper: 250_000, Confidence: 0.9}},
		},
		Groups: []GroupStatistics{{
			Paths:    []string{"/grp"},
			Distinct: Estimate{Value: 100_000, Lower: 100_000, Upper: 100_000, Confidence: 1},
		}},
	}}
	snap, exec, transport := newRF3FourShardRepartitionFixture(t, stats)

	// Populate per-shard partial aggregates including equivalent numeric spellings
	// ("1" on s0 and "1.0" on s1) to verify canonical JSON group-key partitioning.
	transport.perRows["s0"] = [][]shardservice.Cell{
		{{Bytes: []byte(`1`)}, {Bytes: []byte(`2`)}, {Bytes: []byte(`10`)}},
		{{Bytes: []byte(`"alpha"`)}, {Bytes: []byte(`3`)}, {Bytes: []byte(`30`)}},
	}
	transport.perRows["s1"] = [][]shardservice.Cell{
		{{Bytes: []byte(`1.0`)}, {Bytes: []byte(`5`)}, {Bytes: []byte(`25`)}},
		{{Bytes: []byte(`"beta"`)}, {Bytes: []byte(`1`)}, {Bytes: []byte(`7`)}},
	}
	transport.perRows["s2"] = [][]shardservice.Cell{
		{{Bytes: []byte(`"alpha"`)}, {Bytes: []byte(`4`)}, {Bytes: []byte(`40`)}},
		{{Null: true}, {Bytes: []byte(`2`)}, {Bytes: []byte(`11`)}},
	}
	transport.perRows["s3"] = [][]shardservice.Cell{
		{{Null: true}, {Bytes: []byte(`3`)}, {Bytes: []byte(`9`)}},
		{{Bytes: []byte(`"beta"`)}, {Bytes: []byte(`6`)}, {Bytes: []byte(`13`)}},
	}

	sqlText := `SELECT grp, COUNT(*), SUM(v) FROM messages GROUP BY grp ORDER BY grp`
	q := Query{SQL: sqlText, Class: ClassBatch}
	prepared, err := snap.Prepare(t.Context(), sqlText)
	if err != nil {
		t.Fatal(err)
	}
	bound, err := prepared.Bind(nil)
	if err != nil {
		t.Fatal(err)
	}
	pl, err := exec.route(snap, &q, bound, exec.profileFor(ClassBatch))
	if err != nil {
		t.Fatalf("route RF3 high-cardinality GROUP BY: %v", err)
	}
	if !pl.repartition {
		t.Fatalf("expected pl.repartition == true on RF3 high-cardinality GROUP BY, physical plan:\n%s", pl.physical)
	}
	releasePlan(pl)

	// Verify EXPLAIN selects repartition cleanly (previously failed with ErrNoPlan).
	exp, err := exec.Explain(t.Context(), q)
	if err != nil {
		t.Fatalf("Explain RF3 repartition GROUP BY: %v", err)
	}
	if !strings.Contains(exp.PhysicalPlan, "repartition") {
		t.Fatalf("Explain did not select repartition on RF3:\n%s", exp.PhysicalPlan)
	}

	// Execute end-to-end through ReplicatedSQLTransport -> fanoutReplicatedRepartitionGrouped.
	ctx, err := serviceauthz.WithAuthority(t.Context(), serviceauthz.Authority{
		Node: [16]byte{0x77}, Generation: 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	res, err := exec.Query(ctx, q)
	if err != nil {
		t.Fatalf("Query RF3 repartition GROUP BY: %v", err)
	}
	if transport.queries != 4 || transport.partial != 4 {
		t.Fatalf("RF3 shards queried=%d partial=%d, want 4/4", transport.queries, transport.partial)
	}
	if len(res.Observations) != 4 {
		t.Fatalf("RF3 observations = %d, want 4", len(res.Observations))
	}
	var got []string
	for _, row := range shardtest.JSONRows(&res.Rows) {
		got = append(got, joinedSQLCells(row))
	}
	// Expected merged groups:
	// - null: count=5, sum=20
	// - 1 (merged 1 + 1.0! First-seen numeric spelling may be "1" or "1.0"): count=7, sum=35
	// - "alpha": count=7, sum=70
	// - "beta": count=7, sum=20
	if len(got) != 4 {
		t.Fatalf("expected 4 distinct merged groups (1 and 1.0 merged), got %v", got)
	}
	seenGroups := make(map[string]bool, 4)
	for _, row := range got {
		if row == `1.0|7|35` {
			row = `1|7|35`
		}
		seenGroups[row] = true
	}
	for _, want := range []string{`null|5|20`, `1|7|35`, `"alpha"|7|70`, `"beta"|7|20`} {
		if !seenGroups[want] {
			t.Fatalf("missing merged group %q in %v", want, got)
		}
	}
}

// ---------------------------------------------------------------------------
// Fix 3: Global aggregate plan cache isolation, MaxAggregateRows key, and race
// ---------------------------------------------------------------------------

func TestDistributedPlanCacheIsolationMaxAggregateRowsAndConcurrentPut(t *testing.T) {
	// 1. Two independent clusters in the same process with IDENTICAL generation,
	// table name, shard IDs, and stats MUST NOT share cached plans.
	statsA := gatewayTestStatistics()
	statsA[0].Groups = []GroupStatistics{{Paths: []string{"/n"}, Distinct: queryplanner.ExactEstimate(10)}}
	statsB := gatewayTestStatistics()
	statsB[0].Groups = []GroupStatistics{{Paths: []string{"/n"}, Distinct: queryplanner.ExactEstimate(10)}}

	snapA, err := NewSnapshotWithPlannerMetadata(testConfig(t), testEndpoints(), 42, nil, statsA)
	if err != nil {
		t.Fatal(err)
	}
	snapB, err := NewSnapshotWithPlannerMetadata(testConfig(t), testEndpoints(), 42, nil, statsB)
	if err != nil {
		t.Fatal(err)
	}
	sqlText := `SELECT n, COUNT(*) FROM messages GROUP BY n`
	prepA, err := snapA.Prepare(t.Context(), sqlText)
	if err != nil {
		t.Fatal(err)
	}
	boundA, err := prepA.Bind(nil)
	if err != nil {
		t.Fatal(err)
	}
	routeA := routeBoundPlan(t, boundA)

	prepB, err := snapB.Prepare(t.Context(), sqlText)
	if err != nil {
		t.Fatal(err)
	}
	boundB, err := prepB.Bind(nil)
	if err != nil {
		t.Fatal(err)
	}
	routeB := routeBoundPlan(t, boundB)

	pA1, _, err := optimizeDistributedPlan(t.Context(), snapA, boundA, routeA, DefaultProfiles()[ClassBatch])
	if err != nil {
		t.Fatal(err)
	}
	pA2, _, err := optimizeDistributedPlan(t.Context(), snapA, boundA, routeA, DefaultProfiles()[ClassBatch])
	if err != nil {
		t.Fatal(err)
	}
	if pA1 != pA2 {
		t.Fatal("same cluster + generation should reuse cached aggregate plan")
	}
	pB, _, err := optimizeDistributedPlan(t.Context(), snapB, boundB, routeB, DefaultProfiles()[ClassBatch])
	if err != nil {
		t.Fatal(err)
	}
	if pA1 == pB {
		t.Fatal("cross-cluster collision: two independent clusters at identical generation shared the same cached plan pointer")
	}

	// 2. Profiles differing ONLY in MaxAggregateRows MUST NOT share cached plans
	// when groupedExchangeFeasible depends on MaxAggregateRows.
	repartStats := []TableStatistics{{
		Table:    "messages",
		Rows:     Estimate{Value: 1_000_000, Lower: 800_000, Upper: 1_000_000, Confidence: 0.9},
		RowBytes: Estimate{Value: 128, Lower: 96, Upper: 128, Confidence: 0.9},
		Partitions: []PartitionStatistics{
			{Partition: "s0", Rows: Estimate{Value: 250_000, Lower: 200_000, Upper: 250_000, Confidence: 0.9}},
			{Partition: "s1", Rows: Estimate{Value: 250_000, Lower: 200_000, Upper: 250_000, Confidence: 0.9}},
			{Partition: "s2", Rows: Estimate{Value: 250_000, Lower: 200_000, Upper: 250_000, Confidence: 0.9}},
			{Partition: "s3", Rows: Estimate{Value: 250_000, Lower: 200_000, Upper: 250_000, Confidence: 0.9}},
		},
		Groups: []GroupStatistics{{
			Paths:    []string{"/grp"},
			Distinct: Estimate{Value: 100_000, Lower: 100_000, Upper: 100_000, Confidence: 1},
		}},
	}}
	snap4, _, _ := newRF3FourShardRepartitionFixture(t, repartStats)
	prep4, err := snap4.Prepare(t.Context(), `SELECT grp, COUNT(*) FROM messages GROUP BY grp`)
	if err != nil {
		t.Fatal(err)
	}
	bound4, err := prep4.Bind(nil)
	if err != nil {
		t.Fatal(err)
	}
	route4 := routeBoundPlan(t, bound4)

	feasibleProfile := DefaultProfiles()[ClassBatch]
	feasibleProfile.MaxAggregateBytes = 40 << 20
	feasibleProfile.MaxWorkerAggregateBytes = 32 << 20
	feasibleProfile.MaxAggregateRows = 200_000

	pFeasible, _, err := optimizeDistributedPlan(t.Context(), snap4, bound4, route4, feasibleProfile)
	if err != nil {
		t.Fatalf("feasible MaxAggregateRows plan failed: %v", err)
	}
	if !physicalPlanContains(pFeasible, queryplanner.OpRepartition) {
		t.Fatalf("expected OpRepartition for feasible profile:\n%s", pFeasible)
	}

	infeasibleProfile := feasibleProfile
	infeasibleProfile.MaxAggregateRows = exchange.MaxMailboxRows + 1
	if pBad, _, err := optimizeDistributedPlan(t.Context(), snap4, bound4, route4, infeasibleProfile); !errors.Is(err, queryplanner.ErrNoPlan) {
		t.Fatalf("infeasible MaxAggregateRows profile leaked cached plan: plan=%v err=%v, want ErrNoPlan", pBad, err)
	}

	// 3. Concurrent distributedPlanCache.put / get under -race must never
	// duplicate the same key into multiple ways of a bucket.
	var cache distributedPlanCache
	hotKey := distributedPlanCacheKey{
		catalogDigest:     0xdeadbeef,
		generation:        7,
		table:             "messages",
		maxAggregateRows:  1000,
		maxAggregateBytes: 1 << 20,
	}
	hotPlan := &queryplanner.Plan{Expression: queryplanner.Expression{Op: queryplanner.OpRemoteQuery}}
	var wg sync.WaitGroup
	for g := range 16 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := range 200 {
				cache.put(hotKey, hotPlan, queryplanner.OptimizerStatistics{})
				if got, _, ok := cache.get(hotKey); ok && got != hotPlan {
					t.Errorf("worker %d iter %d got unexpected plan pointer", id, i)
				}
				// Also insert distinct keys to exercise Clock-LRU eviction under concurrency.
				other := hotKey
				other.statDigest = uint64(id*1000 + i)
				cache.put(other, hotPlan, queryplanner.OptimizerStatistics{})
				_, _, _ = cache.get(other)
			}
		}(g)
	}
	wg.Wait()

	// Insert hotKey once more concurrently across 16 goroutines on a fresh cache
	// and assert it occupies strictly 1 way (zero duplicate ways).
	var dedupCache distributedPlanCache
	start := make(chan struct{})
	for range 16 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			dedupCache.put(hotKey, hotPlan, queryplanner.OptimizerStatistics{})
		}()
	}
	close(start)
	wg.Wait()

	bucket := &dedupCache.buckets[hotKey.hash()&(executorPlanCacheBuckets-1)]
	matches := 0
	for way := range executorPlanCacheWays {
		if slot := bucket.ways[way].Load(); slot != nil && slot.key == hotKey {
			matches++
		}
	}
	if matches != 1 {
		t.Fatalf("hotKey occupied %d ways in bucket after concurrent cold put, want exactly 1", matches)
	}
}

// ---------------------------------------------------------------------------
// Fix 4: Path-comparison shard pruning, EquivClasses constant propagation,
//        and prepared pgwire parameter pushdown / JSON escaping
// ---------------------------------------------------------------------------

func TestCoordinatorPathComparisonPruningEquivPropagationAndPreparedPushdown(t *testing.T) {
	client, nodes := newTwoShardCluster(t, 3)
	t.Cleanup(func() { _ = client.Close() })

	config := distribution.ClusterConfig{
		Distributions: []distribution.DistributionSpec{{Name: "tenant_data", Arity: 1, MapperVersion: 1}},
		Placements: []distribution.TablePlacement{
			{Table: "messages", Distribution: "tenant_data", Columns: []string{"/tenant_id"}},
			{Table: "users", Distribution: "tenant_data", Columns: []string{"/tenant_id"}},
		},
		Manifests: []*distribution.Manifest{testManifest(t, 3)},
	}
	snap, err := NewSnapshot(config, map[distribution.EndpointID]string{"ep-a": "shard-a", "ep-b": "shard-b"}, 11)
	if err != nil {
		t.Fatal(err)
	}
	executor := NewExecutor(client, NewCatalogHolder(snap), Options{})

	shardAKeys, shardBKeys := twoShardSeedKeys(t)
	ddlUsers := seedStmt{sql: `CREATE TABLE users (tenant_id STRING PRIMARY KEY, n INTEGER, active BOOLEAN, note STRING)`}
	seed(t, client, nodes["shard-a"],
		ddlUsers,
		seedStmt{sql: `INSERT INTO users (tenant_id, n, active, note) VALUES (?, 1, true, ?)`, params: []shardservice.Param{shardservice.StringParam(shardAKeys[0]), shardservice.StringParam("line1\nline2\t\"q\"")}},
	)
	seed(t, client, nodes["shard-b"],
		ddlUsers,
		seedStmt{sql: `INSERT INTO users (tenant_id, n, active, note) VALUES (?, 4, false, 'other')`, params: []shardservice.Param{shardservice.StringParam(shardBKeys[0])}},
	)

	// 1. Path comparison inside AND (`a.n > b.n`) must NOT wipe shard pruning on `a.tenant_id = ?`.
	andPathSQL := fmt.Sprintf(`SELECT a.n, b.n FROM messages AS a, users AS b WHERE a.tenant_id = '%s' AND a.n >= b.n`, shardAKeys[0])
	prepAndPath, err := snap.Prepare(t.Context(), andPathSQL)
	if err != nil {
		t.Fatal(err)
	}
	constraints, err := coordinatorConstraints(snap, prepAndPath.statement.Select, nil)
	if err != nil {
		t.Fatal(err)
	}
	msgConstraints, _ := constraints.get("messages")
	if msgConstraints[0].Kind != distribution.DomainFinite || len(msgConstraints[0].Values) != 1 {
		t.Fatalf("messages shard pruning wiped by AND path comparison: %+v", msgConstraints)
	}
	userConstraints, _ := constraints.get("users")
	if userConstraints[0].Kind != distribution.DomainUnknown {
		t.Fatalf("users should remain unbounded in inequality path comparison: %+v", userConstraints)
	}

	// 2. Path comparison inside OR (`a.tenant_id = ... OR a.n = b.n`) MUST bail out
	// on the OR so we never over-prune.
	orPathSQL := fmt.Sprintf(`SELECT a.n, b.n FROM messages AS a, users AS b WHERE a.tenant_id = '%s' OR a.n = b.n`, shardAKeys[0])
	prepOrPath, err := snap.Prepare(t.Context(), orPathSQL)
	if err != nil {
		t.Fatal(err)
	}
	orConstraints, err := coordinatorConstraints(snap, prepOrPath.statement.Select, nil)
	if err != nil {
		t.Fatal(err)
	}
	orMsgConstraints, _ := orConstraints.get("messages")
	if orMsgConstraints[0].Kind != distribution.DomainUnknown {
		t.Fatalf("OR with path comparison over-pruned messages: %+v", orMsgConstraints)
	}

	// 3. EquivClasses implied constant propagation:
	// `FROM messages AS a, users AS b WHERE a.tenant_id = b.tenant_id AND a.tenant_id = ?`
	// must prune BOTH `messages` AND `users` to the single shard owning shardAKeys[0]!
	impliedSQL := `SELECT a.n, b.n FROM messages AS a, users AS b WHERE a.tenant_id = b.tenant_id AND a.tenant_id = ?`
	resImplied, err := executor.Query(t.Context(), Query{
		SQL:    impliedSQL,
		Params: []shardservice.Param{shardservice.StringParam(shardAKeys[0])},
		Class:  ClassBatch,
	})
	if err != nil {
		t.Fatalf("Query implied constant: %v", err)
	}
	if resImplied.ShardsFanned != 1 {
		t.Fatalf("implied constant query fanned %d shards, want 1 (both a and b pruned)", resImplied.ShardsFanned)
	}
	if resImplied.Rows.Len() != 1 || joinedSQLCells(shardtest.JSONRow(&resImplied.Rows, 0)) != "1|1" {
		t.Fatalf("implied constant rows = %+v, want [1|1]", resImplied.Rows)
	}

	// 4. Prepared pgwire parameters (`*query.Number`, `*string`, `bool`, `vibejson.RawValue`)
	// must push local filters and detect equivalence contradictions, including
	// strings with `\n`, `\t`, and quotes.
	pgPushSQL := `SELECT a.n, b.n FROM messages AS a JOIN users AS b ON a.tenant_id = b.tenant_id WHERE b.n >= ? AND b.active = ? AND b.note = ?`
	prepPush, err := snap.Prepare(t.Context(), pgPushSQL)
	if err != nil {
		t.Fatal(err)
	}
	rawParams := []shardservice.Param{
		shardservice.NumberParam("1"),
		shardservice.BoolParam(true),
		shardservice.StringParam("line1\nline2\t\"q\""),
	}
	args, _, _, _, err := queryRuntimeArgsRefInto(rawParams, nil, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	spPush, err := executor.planCoordinator(t.Context(), snap, Query{SQL: pgPushSQL, Params: rawParams, Class: ClassBatch}, prepPush, DefaultProfiles()[ClassBatch], args)
	if err != nil {
		t.Fatalf("planCoordinator pgwire params: %v", err)
	}
	pushed := false
	for _, call := range spPush.dispatch.calls {
		if strings.Contains(call.req.SQL, `"n" >= ?`) &&
			strings.Contains(call.req.SQL, `"active" = ?`) &&
			strings.Contains(call.req.SQL, `"note" = ?`) {
			pushed = true
			break
		}
	}
	if !pushed {
		t.Fatalf("expected prepared pgwire Number/Bool/String filters pushed to shard SQL, got %q", spPush.dispatch.calls[0].req.SQL)
	}
	resPush, err := executor.Query(t.Context(), Query{SQL: pgPushSQL, Params: rawParams, Class: ClassBatch})
	if err != nil {
		t.Fatalf("Query pgwire pushed filters: %v", err)
	}
	if resPush.Rows.Len() != 1 || joinedSQLCells(shardtest.JSONRow(&resPush.Rows, 0)) != "1|1" {
		t.Fatalf("pgwire pushed filter rows = %+v, want [1|1]", resPush.Rows)
	}

	// 5. Unit test operandToShardParam & operandCanonicalJSON across all wire types
	// including vibejson.RawValue, query.Number, bool, uint64, and control-char strings.
	numVal := query.Number("42.0")
	intVal := int64(-17)
	floatVal := 0.125
	strVal := "a\nb\tc\"d\\e"
	boolVal := true
	paramOp := sqlast.Operand{Kind: sqlast.OperandParam, Ordinal: 0}

	for _, tc := range []struct {
		name     string
		arg      any
		wantKind shardservice.ParamKind
		wantJSON string
	}{
		{"RawValueNumber", vibejson.RawValue{Src: []byte("42.00")}, shardservice.ParamNumber, "4.2e1"},
		{"RawValueString", vibejson.RawValue{Src: []byte(`"hi\nthere"`)}, shardservice.ParamString, `"hi\nthere"`},
		{"RawValueBool", vibejson.RawValue{Src: []byte("true")}, shardservice.ParamBool, "true"},
		{"QueryNumber", numVal, shardservice.ParamNumber, "4.2e1"},
		{"QueryNumberPtr", &numVal, shardservice.ParamNumber, "4.2e1"},
		{"StringPtrEscaped", &strVal, shardservice.ParamString, `"a\nb\tc\"d\\e"`},
		{"Bool", boolVal, shardservice.ParamBool, "true"},
		{"BoolPtr", &boolVal, shardservice.ParamBool, "true"},
		{"Int64Ptr", &intVal, shardservice.ParamNumber, "-1.7e1"},
		{"Float32", float32(0.1), shardservice.ParamNumber, "1e-1"},
		{"Float64Ptr", &floatVal, shardservice.ParamNumber, "1.25e-1"},
		{"Uint64", uint64(99), shardservice.ParamNumber, "9.9e1"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p, ok := operandToShardParam(paramOp, []any{tc.arg})
			if !ok || p.Kind != tc.wantKind {
				t.Fatalf("operandToShardParam(%T) = (%+v, %v), want kind %v", tc.arg, p, ok, tc.wantKind)
			}
			j, ok := operandCanonicalJSON(paramOp, []any{tc.arg})
			if !ok {
				t.Fatalf("operandCanonicalJSON(%T) failed", tc.arg)
			}
			cmp, err := queryplanner.CompareCanonicalScalarJSON(j, tc.wantJSON)
			if err != nil || cmp != 0 {
				t.Fatalf("operandCanonicalJSON(%T) = %q, want equivalent to %q (cmp=%d err=%v)", tc.arg, j, tc.wantJSON, cmp, err)
			}
		})
	}
	// NaN, Inf, and JSON null must be safely rejected.
	for _, bad := range []any{(*int64)(nil), (*float64)(nil), float32(math.Inf(-1)), math.NaN(), math.Inf(1), vibejson.RawValue{Src: []byte("null")}} {
		if _, ok := operandToShardParam(paramOp, []any{bad}); ok {
			t.Fatalf("operandToShardParam(%v) should fail", bad)
		}
		if _, ok := operandCanonicalJSON(paramOp, []any{bad}); ok {
			t.Fatalf("operandCanonicalJSON(%v) should fail", bad)
		}
	}
	// Literal string with newline & tab must produce valid canonical JSON.
	litJSON, ok := operandCanonicalJSON(sqlast.Operand{Kind: sqlast.OperandString, Text: "x\ny\tz"}, nil)
	if !ok || litJSON != `"x\ny\tz"` {
		t.Fatalf("operandCanonicalJSON(literal newline/tab) = (%q, %v), want (%q, true)", litJSON, ok, `"x\ny\tz"`)
	}

	// 6. Contradiction detection with pgwire *query.Number and multiline string params.
	contraNumSQL := `SELECT a.n FROM messages AS a JOIN users AS b ON a.tenant_id = b.tenant_id WHERE a.n = b.n AND a.n = ? AND b.n = ?`
	prepContra, err := snap.Prepare(t.Context(), contraNumSQL)
	if err != nil {
		t.Fatal(err)
	}
	contraArgs, _, _, _, err := queryRuntimeArgsRefInto([]shardservice.Param{
		shardservice.NumberParam("42"), shardservice.NumberParam("43"),
	}, nil, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if !coordinatorEquivContradictory(prepContra.statement.Select, contraArgs) {
		t.Fatal("expected contradiction on pgwire *query.Number 42 vs 43")
	}
	equalNumArgs, _, _, _, err := queryRuntimeArgsRefInto([]shardservice.Param{
		shardservice.NumberParam("42"), shardservice.NumberParam("42.0"),
	}, nil, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if coordinatorEquivContradictory(prepContra.statement.Select, equalNumArgs) {
		t.Fatal("42 and 42.0 are equal and must not be marked contradictory")
	}
}

// ---------------------------------------------------------------------------
// Fix 5: 1-group fast path parity/allocs + UniqueKeys/Indexes in DPhyp
// ---------------------------------------------------------------------------

func runFullMemoOptimizerForParity(
	ctx context.Context,
	snap *Snapshot,
	bound *BoundPlan,
	route distribution.Route,
	profile Profile,
	logicalAccess, physicalAccess queryplanner.Operator,
	indexLookup bool,
	candidateRows int,
) (*queryplanner.Plan, queryplanner.OptimizerStatistics, error) {
	const privateID queryplanner.PrivateID = 1
	scanRows, scanBytes, outputRows, rowBytes := distributedEstimates(snap, bound, route)
	if indexLookup && candidateRows >= 0 {
		scanRows = float64(candidateRows)
		scanBytes = boundedProduct(scanRows, max(1, rowBytes))
		outputRows = min(outputRows, scanRows)
	}
	metadata := distributedPrivate{
		targets: len(route.Targets), shards: bound.manifest.ShardCount(), profile: profile,
		scanRows: scanRows, scanBytes: scanBytes, outputRows: outputRows, rowBytes: rowBytes,
		order: bound.order, aggregates: bound.aggregates, groupKeys: bound.groupKeys,
		limit: bound.limit, offset: bound.offset, hasLimit: bound.hasLimit, indexLookup: indexLookup,
	}
	if bound.hasLimit && len(bound.aggregates) == 0 {
		perShardCap := boundedAdd(float64(bound.limit), float64(bound.offset))
		metadata.outputRows = min(outputRows, boundedProduct(perShardCap, float64(max(1, len(route.Targets)))))
	}
	metadata.finalRows = metadata.outputRows
	memo := queryplanner.NewMemo(queryplanner.Limits{})
	remoteGroup, err := memo.NewGroup(queryplanner.LogicalProperties{
		Rows:     queryplanner.ExactEstimate(metadata.outputRows),
		RowBytes: queryplanner.ExactEstimate(metadata.rowBytes),
	})
	if err != nil {
		return nil, queryplanner.OptimizerStatistics{}, err
	}
	if _, _, err := memo.Add(remoteGroup, queryplanner.Expression{Op: logicalAccess, Private: privateID}); err != nil {
		return nil, queryplanner.OptimizerStatistics{}, err
	}
	rules := []queryplanner.Rule{
		queryplanner.FuncRule{
			RuleName: "implement-distributed-access", RulePhase: queryplanner.ImplementPhase,
			MatchFunc: func(_ *queryplanner.Memo, _ queryplanner.GroupID, _ queryplanner.ExprID, expr queryplanner.Expression) bool {
				return expr.Op == logicalAccess
			},
			ApplyFunc: func(call *queryplanner.RuleCall) error {
				expr := call.Expr()
				expr.Op = physicalAccess
				_, _, err := call.Yield(expr)
				return err
			},
		},
	}
	required := queryplanner.PhysicalProperties{
		Distribution: queryplanner.Distribution{Kind: queryplanner.DistributionSingleton, Partitions: 1},
		Ordering:     plannerOrdering(bound.order),
	}
	opt := queryplanner.Optimizer{
		Memo:      memo,
		Rules:     rules,
		Model:     &distributedCostModel{private: map[queryplanner.PrivateID]distributedPrivate{privateID: metadata}},
		Objective: queryplanner.Objective{MaxMemory: float64(profile.withDefaults().MaxAggregateBytes)},
	}
	pl, err := opt.Optimize(ctx, remoteGroup, required)
	return pl, opt.Statistics(), err
}

func TestSingleGroupFastPathMatchesMemoExactlyAndAvoidsMemoAllocs(t *testing.T) {
	snap := twoShardSnapshot(t, 1, 3)
	batch := DefaultProfiles()[ClassBatch]
	tight := batch
	tight.MaxAggregateBytes = 1024

	cases := []struct {
		name          string
		sql           string
		profile       Profile
		indexLookup   bool
		candidateRows int
		wantErr       error
	}{
		{"single-shard", `SELECT n FROM messages WHERE tenant_id = 'tenant-1'`, batch, false, -1, nil},
		{"multi-shard-unordered", `SELECT n FROM messages`, batch, false, -1, nil},
		{"multi-shard-ordered", `SELECT n FROM messages ORDER BY n LIMIT 5`, batch, false, -1, nil},
		{"global-index-lookup", `SELECT n FROM messages`, batch, true, 12, nil},
		{"memory-rejected-single", `SELECT n FROM messages WHERE tenant_id = 'tenant-1'`, tight, false, -1, queryplanner.ErrNoPlan},
		{"memory-rejected-multi", `SELECT n FROM messages ORDER BY n`, tight, false, -1, queryplanner.ErrNoPlan},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			prep, err := snap.Prepare(t.Context(), tc.sql)
			if err != nil {
				t.Fatal(err)
			}
			bound, err := prep.Bind(nil)
			if err != nil {
				t.Fatal(err)
			}
			route := routeBoundPlan(t, bound)
			logOp, physOp := queryplanner.OpLogicalRemoteQuery, queryplanner.OpRemoteQuery
			if tc.indexLookup {
				logOp, physOp = queryplanner.OpLogicalScan, queryplanner.OpIndexScan
			}

			gotPlan, gotStats, gotErr := optimizeDistributedAccessPlan(
				t.Context(), snap, bound, route, tc.profile, logOp, physOp, tc.indexLookup, tc.candidateRows,
			)
			wantPlan, wantStats, wantErr := runFullMemoOptimizerForParity(
				t.Context(), snap, bound, route, tc.profile, logOp, physOp, tc.indexLookup, tc.candidateRows,
			)
			if tc.wantErr != nil {
				if !errors.Is(gotErr, tc.wantErr) || !errors.Is(wantErr, tc.wantErr) {
					t.Fatalf("gotErr=%v wantErr=%v expected=%v", gotErr, wantErr, tc.wantErr)
				}
				if gotStats.MemoryRejected != wantStats.MemoryRejected {
					t.Fatalf("MemoryRejected got=%d want=%d", gotStats.MemoryRejected, wantStats.MemoryRejected)
				}
				return
			}
			if gotErr != nil || wantErr != nil {
				t.Fatalf("unexpected error got=%v want=%v", gotErr, wantErr)
			}
			if gotPlan.String() != wantPlan.String() {
				t.Fatalf("Plan.String mismatch:\ngot:\n%s\nwant:\n%s", gotPlan.String(), wantPlan.String())
			}
			if gotPlan.Cost != wantPlan.Cost {
				t.Fatalf("Cost mismatch: got=%+v want=%+v", gotPlan.Cost, wantPlan.Cost)
			}
			if !gotPlan.Provided.Equal(wantPlan.Provided) {
				t.Fatalf("Provided mismatch: got=%+v want=%+v", gotPlan.Provided, wantPlan.Provided)
			}
			if gotStats.Memo.Groups != wantStats.Memo.Groups ||
				gotStats.PhysicalAlternatives != wantStats.PhysicalAlternatives ||
				gotStats.EnforcerPlans != wantStats.EnforcerPlans ||
				gotStats.EnforcerSteps != wantStats.EnforcerSteps ||
				gotStats.PlanNodes != wantStats.PlanNodes {
				t.Fatalf("stats mismatch: got=%+v want=%+v", gotStats, wantStats)
			}
		})
	}

	// Verify 1-group single-shard fast path stays tiny (no Memo/map/maphash allocs).
	prep, err := snap.Prepare(t.Context(), `SELECT n FROM messages WHERE tenant_id = 'tenant-1'`)
	if err != nil {
		t.Fatal(err)
	}
	bound, err := prep.Bind(nil)
	if err != nil {
		t.Fatal(err)
	}
	route := routeBoundPlan(t, bound)
	fastAllocs := testing.AllocsPerRun(200, func() {
		pl, _, err := optimizeDistributedPlan(t.Context(), snap, bound, route, batch)
		if err != nil || pl == nil {
			panic("unexpected")
		}
	})
	memoAllocs := testing.AllocsPerRun(200, func() {
		pl, _, err := runFullMemoOptimizerForParity(
			t.Context(), snap, bound, route, batch,
			queryplanner.OpLogicalRemoteQuery, queryplanner.OpRemoteQuery, false, -1,
		)
		if err != nil || pl == nil {
			panic("unexpected")
		}
	})
	if fastAllocs >= memoAllocs/4 || fastAllocs > 4 {
		t.Fatalf("fast path allocs = %.1f vs memo allocs = %.1f (expected <= 4 and << memo)", fastAllocs, memoAllocs)
	}
}

func TestCoordinatorJoinPlanPopulatesUniqueKeysAndIndexes(t *testing.T) {
	// Build an RF3 catalog with two tables:
	// - orders (small: 10 rows, PK /id)
	// - customers (large: 100,000 rows, PK /id, unique ready global index on /email)
	config, endpoints, desc, ordersProf := testReplicatedTableInput(t)
	config.Placements[0] = distribution.TablePlacement{Table: "orders", Distribution: "data", Columns: []string{"/id"}}
	config.Placements = append(config.Placements,
		distribution.TablePlacement{Table: "customers", Distribution: "data", Columns: []string{"/id"}},
		distribution.TablePlacement{Table: "customers_by_email", Distribution: "data", Columns: []string{"/email"}},
	)
	ordersProf.Table = "orders"
	ordersProf.Relation = 1
	ordersProf.PrimaryKeys = []string{"/id"}

	custProf := ordersProf
	custProf.Table = "customers"
	custProf.Relation = 2
	custProf.PrimaryKeys = []string{"/id"}

	emailIdx := IndexDescriptor{
		IndexID:      1,
		Incarnation:  1,
		Table:        "customers",
		Name:         "by_email",
		Relation:     "customers_by_email",
		Paths:        []string{"/email"},
		LocatorPaths: []string{"/id"},
		PrimaryPaths: []string{"/id"},
		Flags:        IndexGlobal | IndexUnique,
		Lifecycle:    IndexReady,
	}
	// Deliberately give customers low NDV on /id so without UniqueKeys the
	// join cardinality estimator would overestimate orders*customers/ndv > orders.rows!
	stats := []TableStatistics{
		{
			Table:    "orders",
			Rows:     queryplanner.ExactEstimate(10),
			RowBytes: queryplanner.ExactEstimate(64),
			Columns: []ColumnStatistics{
				{Path: "/id", Distinct: queryplanner.ExactEstimate(10)},
				{Path: "/cust_id", Distinct: queryplanner.ExactEstimate(2)},
				{Path: "/cust_email", Distinct: queryplanner.ExactEstimate(10)},
			},
		},
		{
			Table:    "customers",
			Rows:     queryplanner.ExactEstimate(100_000),
			RowBytes: queryplanner.ExactEstimate(128),
			Columns: []ColumnStatistics{
				{Path: "/id", Distinct: queryplanner.ExactEstimate(2)},
				{Path: "/email", Distinct: queryplanner.ExactEstimate(100_000)},
			},
		},
	}
	snap, err := NewSnapshotWithReplicatedTableMetadata(
		config, endpoints, 5,
		[]IndexDescriptor{emailIdx}, stats,
		[]ReplicatedShardDescriptor{desc},
		[]ReplicatedTableProfile{ordersProf, custProf},
		[]ReplicatedTableDeclaration{
			{Table: "orders", CreateTable: `CREATE TABLE orders (id TEXT PRIMARY KEY, cust_id TEXT, cust_email TEXT)`},
			{Table: "customers", CreateTable: `CREATE TABLE customers (id TEXT PRIMARY KEY, email TEXT)`},
		},
	)
	if err != nil {
		t.Fatalf("NewSnapshotWithReplicatedTableMetadata: %v", err)
	}

	// Verify helper populates UniqueKeys and Indexes directly.
	var custSpec queryplanner.JoinRelationSpec
	populateCoordinatorJoinRelationMetadata(snap, "customers", &custSpec)
	hasPK := false
	hasEmailUK := false
	for _, uk := range custSpec.UniqueKeys {
		if slices.Equal(uk, []string{"id"}) {
			hasPK = true
		}
		if slices.Equal(uk, []string{"email"}) {
			hasEmailUK = true
		}
	}
	if !hasPK || !hasEmailUK {
		t.Fatalf("customers UniqueKeys = %v, want both [id] and [email]", custSpec.UniqueKeys)
	}
	hasPKIdx, hasEmailIdx := false, false
	for _, idx := range custSpec.Indexes {
		if slices.Equal(idx.Columns, []string{"id"}) && idx.Unique {
			hasPKIdx = true
		}
		if idx.Name == "by_email" && slices.Equal(idx.Columns, []string{"email"}) && idx.Unique {
			hasEmailIdx = true
		}
	}
	if !hasPKIdx || !hasEmailIdx {
		t.Fatalf("customers Indexes = %+v, want PK [id] and by_email [email]", custSpec.Indexes)
	}

	// Verify DPhyp applies PK-FK cardinality bound (<= 10 rows, not 10*100000/2 = 500,000!)
	// AND recognizes index nested-loop opportunity on large indexed inner table.
	pkJoinSQL := `SELECT orders.id, customers.email FROM orders JOIN customers ON orders.cust_id = customers.id`
	prepPK, err := snap.Prepare(t.Context(), pkJoinSQL)
	if err != nil {
		t.Fatal(err)
	}
	jp, ok := optimizeCoordinatorJoinPlan(snap, prepPK.statement.Select, DefaultProfiles()[ClassBatch])
	if !ok || jp.Root == nil {
		t.Fatal("expected DPhyp JoinTreePlan")
	}
	if jp.Root.EstimatedRows > 10.001 {
		t.Fatalf("PK-FK join EstimatedRows = %.1f, want <= 10 (PK unique-key bound not applied)", jp.Root.EstimatedRows)
	}
	if jp.Root.Strategy != queryplanner.JoinStrategyIndexNestedLoop {
		t.Fatalf("expected index-nested-loop strategy for selective 10-row outer -> 100k indexed inner, got %s", jp.Root.Strategy)
	}
}
