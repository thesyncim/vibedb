package gateway

import (
	"fmt"
	"slices"
	"strings"
	"testing"

	queryplanner "github.com/thesyncim/vibedb-ext/planner"
	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/shardservice"
)

func TestPlanCacheCapacity1024AndAggregatePlanCaching(t *testing.T) {
	if executorPlanCacheMax != 1024 {
		t.Fatalf("executorPlanCacheMax = %d, want 1024", executorPlanCacheMax)
	}
	e := &Executor{}
	aggPlan := &queryplanner.Plan{}
	boundAgg := &BoundPlan{
		groupKeys:  []int{0},
		groupLocal: true,
	}
	execCache := &preparedQueryExecution{
		routeKind:         distribution.RouteScatter,
		targets:           []distribution.Target{{Shard: "-80"}, {Shard: "80-"}},
		maxAggregateBytes: 16 << 20,
		physical:          aggPlan,
	}
	sqlText := "SELECT tenant_id, COUNT(*) FROM messages GROUP BY tenant_id"
	e.publishPhysical(sqlText, 1, boundAgg, execCache)
	entry, ok := e.cachedPhysical(sqlText, 1)
	if !ok || entry.physical != aggPlan || !entry.hasAggregates || !entry.groupLocal {
		t.Fatalf("aggregate plan cache lookup failed: ok=%v entry=%+v", ok, entry)
	}

	// Verify warm aggregate hit is zero-allocation.
	allocs := testing.AllocsPerRun(200, func() {
		if _, ok := e.cachedPhysical(sqlText, 1); !ok {
			t.Fatal("miss")
		}
		e.publishPhysical(sqlText, 1, boundAgg, execCache)
	})
	if allocs != 0 {
		t.Fatalf("warm aggregate plan cache allocs = %v, want 0", allocs)
	}

	// Verify optimizeDistributedPlan reuses cached aggregate plan on repeated calls
	// while still enforcing profile memory caps cleanly.
	stats := gatewayTestStatistics()
	stats[0].Groups = []GroupStatistics{{Paths: []string{"/n"}, Distinct: queryplanner.ExactEstimate(10)}}
	snap, err := NewSnapshotWithPlannerMetadata(testConfig(t), testEndpoints(), 11, nil, stats)
	if err != nil {
		t.Fatal(err)
	}
	prepared, err := snap.Prepare(t.Context(), `SELECT n, COUNT(*) FROM messages GROUP BY n`)
	if err != nil {
		t.Fatal(err)
	}
	bound, err := prepared.Bind(nil)
	if err != nil {
		t.Fatal(err)
	}
	route := routeBoundPlan(t, bound)
	p1, _, err := optimizeDistributedPlan(t.Context(), snap, bound, route, DefaultProfiles()[ClassBatch])
	if err != nil {
		t.Fatal(err)
	}
	p2, _, err := optimizeDistributedPlan(t.Context(), snap, bound, route, DefaultProfiles()[ClassBatch])
	if err != nil {
		t.Fatal(err)
	}
	if p1 != p2 {
		t.Fatal("expected repeated aggregate optimizeDistributedPlan call to reuse cached immutable plan")
	}
}

func TestCoordinatorEquivContradictionLocalPushdownAndDPhypExplain(t *testing.T) {
	client, _ := newTwoShardCluster(t, 3)
	t.Cleanup(func() { _ = client.Close() })
	config := testConfig(t)
	config.Placements = append(config.Placements, distribution.TablePlacement{
		Table: "users", Distribution: "tenant_data", Columns: []string{"/tenant_id"},
	})
	stats := gatewayTestStatistics()
	stats = append(stats, TableStatistics{
		Table:    "users",
		Rows:     Estimate{Value: 100, Lower: 100, Upper: 100, Confidence: 1},
		RowBytes: Estimate{Value: 64, Lower: 64, Upper: 64, Confidence: 1},
		Columns:  []ColumnStatistics{{Path: "/tenant_id", Distinct: queryplanner.ExactEstimate(100)}},
	})
	snap, err := NewSnapshotWithPlannerMetadata(config, testEndpoints(), 9, nil, stats)
	if err != nil {
		t.Fatal(err)
	}
	executor := NewExecutor(client, NewCatalogHolder(snap), Options{})

	// 1. Equivalence-class contradiction across inner join:
	// messages.tenant_id = 'acme' AND users.tenant_id = 'beta' AND messages.tenant_id = users.tenant_id
	// => 0 shards contacted!
	contraSQL := `SELECT messages.n FROM messages JOIN users ON messages.tenant_id = users.tenant_id WHERE messages.tenant_id = 'acme' AND users.tenant_id = 'beta'`
	prepared, err := snap.Prepare(t.Context(), contraSQL)
	if err != nil {
		t.Fatal(err)
	}
	sp, err := executor.planCoordinator(t.Context(), snap, Query{SQL: contraSQL, Class: ClassBatch}, prepared, DefaultProfiles()[ClassBatch], nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(sp.dispatch.calls) != 0 || sp.explanation.RouteKind != distribution.RouteEmpty {
		t.Fatalf("expected contradiction to prune to 0 shards, got calls=%d route=%s", len(sp.dispatch.calls), sp.explanation.RouteKind)
	}

	// 2. Non-key local predicate pushdown + DPhyp JoinPlan in EXPLAIN + live columns.
	joinSQL := `SELECT messages.n, users.name FROM messages JOIN users ON messages.tenant_id = users.tenant_id WHERE messages.n > 2`
	preparedJoin, err := snap.Prepare(t.Context(), joinSQL)
	if err != nil {
		t.Fatal(err)
	}
	spJoin, err := executor.planCoordinator(t.Context(), snap, Query{SQL: joinSQL, Class: ClassBatch}, preparedJoin, DefaultProfiles()[ClassBatch], nil)
	if err != nil {
		t.Fatal(err)
	}
	if spJoin.joinPlan == nil || spJoin.joinPlan.Root == nil {
		t.Fatal("expected DPhyp JoinPlan populated for multi-table coordinator query")
	}
	if !strings.Contains(spJoin.explanation.PhysicalPlan, "JoinPlan algorithm=dphyp") {
		t.Fatalf("expected JoinPlan in EXPLAIN:\n%s", spJoin.explanation.PhysicalPlan)
	}
	// Verify local predicate `n > ?` was pushed into the shard scan SQL for messages!
	pushedFound := false
	for _, call := range spJoin.dispatch.calls {
		if strings.Contains(call.req.SQL, `"n" > ?`) {
			pushedFound = true
			break
		}
	}
	if !pushedFound {
		t.Fatalf("expected non-key local predicate pushed to shard SQL, calls=%v", spJoin.dispatch.calls[0].req.SQL)
	}
	// Verify live column tracking pruned to only referenced columns.
	if got := spJoin.sources.columns[slices.Index(spJoin.tables, "users")]; len(got) != 2 || got[0] != "name" || got[1] != "tenant_id" {
		t.Fatalf("users liveColumns = %v, want [name tenant_id]", got)
	}
	_ = shardservice.Param{}
}

func BenchmarkExecutorPlanCacheColdPublishNoMapCopy(b *testing.B) {
	e := &Executor{}
	plan := &queryplanner.Plan{}
	bound := &BoundPlan{}
	execCache := &preparedQueryExecution{
		routeKind:         distribution.RouteSingle,
		targets:           []distribution.Target{{Shard: "s0"}},
		maxAggregateBytes: 1 << 20,
		physical:          plan,
	}
	sqls := make([]string, 2048)
	for i := range sqls {
		sqls[i] = fmt.Sprintf("SELECT id, name FROM users WHERE tenant_id = 't' AND id = %d", i)
	}
	b.ReportAllocs()
	b.ResetTimer()
	i := 0
	for b.Loop() {
		e.publishPhysical(sqls[i&2047], 1, bound, execCache)
		i++
	}
}
