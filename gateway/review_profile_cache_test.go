package gateway

import (
	"errors"
	"fmt"
	"testing"

	queryplanner "github.com/thesyncim/vibedb-ext/planner"
	"github.com/thesyncim/vibedb/shardservice"
)

func TestReviewSharedPlanProfileAdmission(t *testing.T) {
	shardAKeys, _ := twoShardSeedKeys(t)
	client, _ := newTwoShardCluster(t, 3)
	t.Cleanup(func() { _ = client.Close() })
	profiles := DefaultProfiles()
	low := profiles[ClassInteractive]
	low.MaxAggregateBytes = 1024
	profiles[ClassInteractive] = low
	executor := NewExecutor(
		client, NewCatalogHolder(twoShardSnapshot(t, 1, 3)), Options{Profiles: profiles},
	)
	q := Query{SQL: fmt.Sprintf(`SELECT n FROM messages WHERE tenant_id = '%s'`, shardAKeys[0]), Class: ClassInteractive}
	if _, err := executor.Query(t.Context(), q); !errors.Is(err, queryplanner.ErrNoPlan) {
		t.Fatalf("cold low-profile query error = %v, want planner.ErrNoPlan", err)
	}
	q.Class = ClassBatch
	if _, err := executor.Query(t.Context(), q); err != nil {
		t.Fatalf("batch query: %v", err)
	}
	q.Class = ClassInteractive
	if _, err := executor.Query(t.Context(), q); !errors.Is(err, queryplanner.ErrNoPlan) {
		t.Fatalf("warm low-profile query error = %v, want planner.ErrNoPlan", err)
	}
}

func TestReviewSharedPlanPartitionAdmission(t *testing.T) {
	c := newE2ECluster(t)
	stats := []TableStatistics{{
		Table: "messages", Rows: Estimate{Value: 100000, Upper: 100000},
		RowBytes: Estimate{Value: 128, Upper: 128}, Partitions: []PartitionStatistics{
			{Partition: string(c.shards[0].id), Rows: Estimate{Value: 10, Upper: 10}},
			{Partition: string(c.shards[1].id), Rows: Estimate{Value: 90000, Upper: 90000}},
		},
	}}
	profiles := DefaultProfiles()
	low := profiles[ClassInteractive]
	low.MaxAggregateBytes = 128 << 10
	profiles[ClassInteractive] = low
	executor := NewExecutor(
		c.client,
		NewCatalogHolder(c.snapshotWithStatistics(t, 1, stats)),
		Options{Profiles: profiles},
	)
	q := Query{
		SQL:    `SELECT n FROM messages WHERE tenant_id = ?`,
		Class:  ClassInteractive,
		Params: stringParams(c.shards[1].keys[0]),
	}
	if _, err := executor.Query(t.Context(), q); !errors.Is(err, queryplanner.ErrNoPlan) {
		t.Fatalf("cold large-partition query error = %v, want planner.ErrNoPlan", err)
	}
	q.Params = stringParams(c.shards[0].keys[0])
	if _, err := executor.Query(t.Context(), q); err != nil {
		t.Fatalf("small-partition query: %v", err)
	}
	q.Params = stringParams(c.shards[1].keys[0])
	if _, err := executor.Query(t.Context(), q); !errors.Is(err, queryplanner.ErrNoPlan) {
		t.Fatalf("warm large-partition query error = %v, want planner.ErrNoPlan", err)
	}
}

func TestReviewSharedPlanSameTargetParameterAdmission(t *testing.T) {
	shardAKeys, _ := twoShardSeedKeys(t)
	client, _ := newTwoShardCluster(t, 3)
	t.Cleanup(func() { _ = client.Close() })
	executor := NewExecutor(client, NewCatalogHolder(twoShardSnapshot(t, 1, 3)), Options{})
	q := Query{
		SQL:   `SELECT n FROM messages WHERE tenant_id = ? ORDER BY n LIMIT ?`,
		Class: ClassInteractive,
		Params: []shardservice.Param{
			shardservice.StringParam(shardAKeys[0]), shardservice.NumberParam("1"),
		},
	}
	first, err := executor.Query(t.Context(), q)
	if err != nil {
		t.Fatalf("first query: %v", err)
	}
	if got := decodeInts(t, cellsOf(first.Rows)); !equalInts(got, []int64{1}) {
		t.Fatalf("first rows = %v, want [1]", got)
	}
	executor.planMu.Lock()
	idx, ok := executor.planCacheIdx.GetString(q.SQL)
	var entry executorPlanEntry
	if ok {
		entry = executor.planCache[idx]
	}
	executor.planMu.Unlock()
	if !ok || entry.physical == nil {
		t.Fatal("first query did not publish a physical plan")
	}
	physical := entry.physical

	// Both values route to the same target, while the predicate and LIMIT
	// change the bound execution. The shared physical plan may be reused only
	// after the exact target and admission context have been revalidated.
	q.Params = []shardservice.Param{
		shardservice.StringParam(shardAKeys[1]), shardservice.NumberParam("0"),
	}
	second, err := executor.Query(t.Context(), q)
	if err != nil {
		t.Fatalf("second query: %v", err)
	}
	if got := decodeInts(t, cellsOf(second.Rows)); len(got) != 0 {
		t.Fatalf("second rows = %v, want no rows", got)
	}
	executor.planMu.Lock()
	idx, ok = executor.planCacheIdx.GetString(q.SQL)
	var again executorPlanEntry
	if ok {
		again = executor.planCache[idx]
	}
	executor.planMu.Unlock()
	if !ok || again.physical != physical {
		t.Fatal("same-target predicate/LIMIT query re-optimized instead of reusing the physical plan")
	}
}

func TestReviewSharedPlanWorkerAggregateAdmission(t *testing.T) {
	c := newE2ECluster(t)
	stats := []TableStatistics{{
		Table: "messages", Rows: Estimate{Value: 100000, Upper: 100000},
		RowBytes: Estimate{Value: 128, Upper: 128}, Partitions: []PartitionStatistics{
			{Partition: string(c.shards[0].id), Rows: Estimate{Value: 50000, Upper: 50000}},
			{Partition: string(c.shards[1].id), Rows: Estimate{Value: 50000, Upper: 50000}},
		},
	}}
	snap := c.snapshotWithStatistics(t, 1, stats)

	const sharedMaxAggBytes = 64 << 20
	const looseWorkerBytes = 64 << 20
	const tightWorkerBytes = 1024

	profiles := DefaultProfiles()
	loose := profiles[ClassBatch]
	loose.MaxAggregateBytes = sharedMaxAggBytes
	loose.MaxWorkerAggregateBytes = looseWorkerBytes
	profiles[ClassBatch] = loose

	tight := profiles[ClassBatch]
	tight.MaxAggregateBytes = sharedMaxAggBytes
	tight.MaxWorkerAggregateBytes = tightWorkerBytes
	profiles[ClassInteractive] = tight

	executor := NewExecutor(c.client, NewCatalogHolder(snap), Options{Profiles: profiles})

	// 1. Direct plan-cache check: identical MaxAggregateBytes but distinct
	// MaxWorkerAggregateBytes must not match or short-circuit publishPhysical.
	selSQL := fmt.Sprintf(`SELECT n FROM messages WHERE tenant_id = '%s'`, c.shards[0].keys[0])
	prep, err := snap.Prepare(t.Context(), selSQL)
	if err != nil {
		t.Fatalf("prepare: %v", err)
	}
	bound, err := prep.Bind(nil)
	if err != nil {
		t.Fatalf("bind: %v", err)
	}
	looseCache := &preparedQueryExecution{
		generation: snap.Generation(),
		statsEpoch: snap.StatsEpoch(),
	}
	if _, err := executor.routeContextCached(t.Context(), snap, &Query{SQL: selSQL, Class: ClassBatch}, bound, loose, looseCache); err != nil {
		t.Fatalf("loose routeContextCached: %v", err)
	}
	if looseCache.maxAggregateBytes != sharedMaxAggBytes || looseCache.maxWorkerAggregateBytes != looseWorkerBytes {
		t.Fatalf("loose cache caps = (%d, %d), want (%d, %d)",
			looseCache.maxAggregateBytes, looseCache.maxWorkerAggregateBytes, sharedMaxAggBytes, looseWorkerBytes)
	}
	executor.publishPhysical(selSQL, snap.Generation(), bound, looseCache)
	entry, ok := executor.cachedPhysical(selSQL, snap.Generation())
	if !ok {
		t.Fatal("loose plan not published into shared cache")
	}
	if entry.maxWorkerAggregateBytes != looseWorkerBytes {
		t.Fatalf("published entry maxWorkerAggregateBytes = %d, want %d", entry.maxWorkerAggregateBytes, looseWorkerBytes)
	}

	tightCache := *looseCache
	tightCache.maxWorkerAggregateBytes = tightWorkerBytes
	if entry.matchesPublished(snap.Generation(), snap.StatsEpoch(), &tightCache) {
		t.Fatal("entry admitted under looser MaxWorkerAggregateBytes erroneously matched tighter profile")
	}
	// routeContextCached must bypass the looser cached plan and re-record the
	// tighter worker cap even though MaxAggregateBytes is identical.
	reused := *looseCache
	sentinel := &queryplanner.Plan{}
	reused.physical = sentinel
	if _, err := executor.routeContextCached(t.Context(), snap, &Query{SQL: selSQL, Class: ClassInteractive}, bound, tight, &reused); err != nil {
		t.Fatalf("tight routeContextCached: %v", err)
	}
	if reused.physical == sentinel {
		t.Fatal("routeContextCached reused plan admitted under looser MaxWorkerAggregateBytes for tighter profile")
	}
	if reused.maxWorkerAggregateBytes != tightWorkerBytes {
		t.Fatalf("tight cache maxWorkerAggregateBytes = %d, want %d", reused.maxWorkerAggregateBytes, tightWorkerBytes)
	}
	executor.publishPhysical(selSQL, snap.Generation(), bound, &reused)
	republished, ok := executor.cachedPhysical(selSQL, snap.Generation())
	if !ok || republished.maxWorkerAggregateBytes != tightWorkerBytes {
		t.Fatalf("republished entry = (ok=%v, worker=%d), want (true, %d)", ok, republished.maxWorkerAggregateBytes, tightWorkerBytes)
	}

	// 2. End-to-end GROUP BY query sharing MaxAggregateBytes: the tighter
	// MaxWorkerAggregateBytes profile must be rejected both cold and after the
	// looser profile succeeds and caches its plan.
	groupSQL := `SELECT n, COUNT(*) FROM messages GROUP BY n`
	q := Query{SQL: groupSQL, Class: ClassInteractive}
	if _, err := executor.Query(t.Context(), q); !errors.Is(err, queryplanner.ErrNoPlan) {
		t.Fatalf("cold tight-worker GROUP BY error = %v, want planner.ErrNoPlan", err)
	}
	q.Class = ClassBatch
	if _, err := executor.Query(t.Context(), q); err != nil {
		t.Fatalf("loose-worker GROUP BY query: %v", err)
	}
	q.Class = ClassInteractive
	if _, err := executor.Query(t.Context(), q); !errors.Is(err, queryplanner.ErrNoPlan) {
		t.Fatalf("warm tight-worker GROUP BY error = %v, want planner.ErrNoPlan", err)
	}
}
